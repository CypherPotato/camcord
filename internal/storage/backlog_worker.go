package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"camcord/internal/iotimeout"
	"camcord/internal/llm"
	"camcord/internal/models"
	"camcord/internal/stream"
)

var backlogCompressSem = make(chan struct{}, 1)
var backlogLLMSem = make(chan struct{}, 1)

type backlogTSFailInfo struct {
	attempts    int
	nextAttempt time.Time
}

var backlogTSFailMu sync.Mutex
var backlogTSFail = map[string]backlogTSFailInfo{}

func backlogTSInCooldown(tsPath string, now time.Time) bool {
	backlogTSFailMu.Lock()
	defer backlogTSFailMu.Unlock()
	info, ok := backlogTSFail[tsPath]
	if !ok {
		return false
	}
	return now.Before(info.nextAttempt)
}

func backlogTSMarkFailure(tsPath string, now time.Time) (attempts int, next time.Time) {
	backlogTSFailMu.Lock()
	defer backlogTSFailMu.Unlock()

	info := backlogTSFail[tsPath]
	info.attempts++
	backoff := 2 * time.Minute
	for i := 1; i < info.attempts; i++ {
		backoff *= 2
		if backoff >= 30*time.Minute {
			backoff = 30 * time.Minute
			break
		}
	}

	info.nextAttempt = now.Add(backoff)
	backlogTSFail[tsPath] = info
	return info.attempts, info.nextAttempt
}

func backlogTSClearFailure(tsPath string) {
	backlogTSFailMu.Lock()
	delete(backlogTSFail, tsPath)
	backlogTSFailMu.Unlock()
}

const (
	backlogTick              = 30 * time.Second
	backlogFileQuietPeriod   = 30 * time.Second
	backlogTmpStaleThreshold = 45 * time.Minute
	backlogFFmpegIdleOutput  = 2 * time.Minute
)

type backlogTSItem struct {
	CameraID   string
	TSPath     string
	MP4Path    string
	MP4TmpPath string
	StartTime  time.Time
	ModTime    time.Time
	Size       int64
}

func (m *Manager) backlogLoop() {
	ticker := time.NewTicker(backlogTick)
	defer ticker.Stop()

	m.processBacklogOnce()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.processBacklogOnce()
		}
	}
}

func (m *Manager) processBacklogOnce() {
	if item, ok := m.findPendingTS(); ok {
		m.processBacklogTS(item)
		return
	}

	if rec, ok := m.findPendingMP4Analysis(); ok {
		_ = m.ensureLLMAnalysisForMP4(rec.CameraID, rec.FilePath, rec.FileName)
		return
	}

	if rec, ok := m.findPendingUpload(); ok {
		_ = m.uploadRecordingIfConfigured(rec)
		return
	}
}

func (m *Manager) segmentDuration() time.Duration {
	s := m.db.GetSetting("segment_duration_seconds")
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return 15 * time.Minute
}

func (m *Manager) findPendingTS() (backlogTSItem, bool) {
	entries, err := iotimeout.Do(context.Background(), 10*time.Second, "readdir recordings", func(context.Context) ([]os.DirEntry, error) {
		return os.ReadDir(m.cfg.RecordingsDir)
	})
	if err != nil {
		return backlogTSItem{}, false
	}

	var items []backlogTSItem
	now := time.Now()

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		cameraID := entry.Name()
		camDir := filepath.Join(m.cfg.RecordingsDir, cameraID)

		files, err := iotimeout.Do(context.Background(), 10*time.Second, "readdir cam", func(context.Context) ([]os.DirEntry, error) {
			return os.ReadDir(camDir)
		})
		if err != nil {
			continue
		}

		for _, f := range files {
			if f.IsDir() {
				continue
			}
			name := strings.ToLower(f.Name())
			if !strings.HasSuffix(name, ".ts") {
				continue
			}
			tsPath := filepath.Join(camDir, f.Name())
			st, err := iotimeout.Do(context.Background(), 5*time.Second, "stat ts", func(context.Context) (os.FileInfo, error) {
				return os.Stat(tsPath)
			})
			if err != nil || st.Size() == 0 {
				continue
			}
			if now.Sub(st.ModTime()) < backlogFileQuietPeriod {
				continue
			}

			mp4Path := strings.TrimSuffix(tsPath, filepath.Ext(tsPath)) + ".mp4"
			mp4TmpPath := mp4Path + ".tmp"

			if info, err := os.Stat(mp4Path); err == nil && info.Size() > 0 {
				items = append(items, backlogTSItem{
					CameraID:  cameraID,
					TSPath:    tsPath,
					MP4Path:   mp4Path,
					StartTime: parseRecordingTime(f.Name()),
					ModTime:   st.ModTime(),
					Size:      st.Size(),
				})
				continue
			}

			if backlogTSInCooldown(tsPath, now) {
				continue
			}

			if tmpInfo, err := os.Stat(mp4TmpPath); err == nil {
				if now.Sub(tmpInfo.ModTime()) < backlogTmpStaleThreshold {
					continue
				}
				_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove stale tmp mp4", func(context.Context) error {
					return os.Remove(mp4TmpPath)
				})
			}

			items = append(items, backlogTSItem{
				CameraID:   cameraID,
				TSPath:     tsPath,
				MP4Path:    mp4Path,
				MP4TmpPath: mp4TmpPath,
				StartTime:  parseRecordingTime(f.Name()),
				ModTime:    st.ModTime(),
				Size:       st.Size(),
			})
		}
	}

	if len(items) == 0 {
		return backlogTSItem{}, false
	}

	sort.Slice(items, func(i, j int) bool { return items[i].StartTime.Before(items[j].StartTime) })
	return items[0], true
}

func (m *Manager) processBacklogTS(item backlogTSItem) {
	_ = m.ensureRecordingRow(item.CameraID, item.TSPath, filepath.Base(item.TSPath), item.StartTime, item.Size)

	if info, err := os.Stat(item.MP4Path); err == nil && info.Size() > 0 {
		backlogTSClearFailure(item.TSPath)
		_ = m.finalizeTSAlreadyConverted(item)
		return
	}

	backlogCompressSem <- struct{}{}
	defer func() { <-backlogCompressSem }()

	segDuration := m.segmentDuration()
	targetBytes := int64(60 * 1024 * 1024)
	targetBytes = int64(float64(targetBytes) * (float64(segDuration) / float64(15*time.Minute)))
	if targetBytes < 20*1024*1024 {
		targetBytes = 20 * 1024 * 1024
	}
	bitrateKbps := int(float64(targetBytes*8) / segDuration.Seconds() / 1000.0)
	if bitrateKbps < 250 {
		bitrateKbps = 250
	}
	maxrateKbps := bitrateKbps * 2
	bufsizeKbps := bitrateKbps * 4
	threads := 1
	if n, err := strconv.Atoi(m.db.GetSetting("ffmpeg_threads")); err == nil && n > 0 {
		threads = n
	}

	_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4", func(context.Context) error {
		return os.Remove(item.MP4TmpPath)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()

	copyArgs := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-stats_period", "10",
		"-progress", "pipe:1",
		"-y",
		"-i", item.TSPath,
		"-map", "0:v:0",
		"-c:v", "copy",
		"-movflags", "+faststart",
		"-an",
		"-f", "mp4",
		item.MP4TmpPath,
	}

	transcodeArgs := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-stats_period", "10",
		"-progress", "pipe:1",
		"-y",
		"-i", item.TSPath,
		"-map", "0:v:0",
		"-threads", strconv.Itoa(threads),
		"-vf", "fps=15",
		"-c:v", "libx264",
		"-preset", "ultrafast",
		"-profile:v", "high",
		"-b:v", fmt.Sprintf("%dk", bitrateKbps),
		"-maxrate", fmt.Sprintf("%dk", maxrateKbps),
		"-bufsize", fmt.Sprintf("%dk", bufsizeKbps),
		"-pix_fmt", "yuv420p",
		"-movflags", "+faststart",
		"-an",
		"-f", "mp4",
		item.MP4TmpPath,
	}

	mode := "remux-copy"
	m.log.Infof("storage", "Backlog remux: camera=%s %s -> %s", item.CameraID, filepath.Base(item.TSPath), filepath.Base(item.MP4Path))
	out, err := runCommandWithIdleOutput(ctx, backlogFFmpegIdleOutput, m.cfg.FFmpegPath, copyArgs)
	if err != nil {
		if strings.TrimSpace(out) != "" {
			m.log.Warnf("ffmpeg", "[backlog-remux] %s", out)
		}
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after remux fail", func(context.Context) error {
			return os.Remove(item.MP4TmpPath)
		})

		mode = "transcode-15fps"
		m.log.Warnf("storage", "Backlog remux failed; fallback 15fps transcode: camera=%s file=%s", item.CameraID, filepath.Base(item.TSPath))
		m.log.Infof("storage", "Backlog transcode: camera=%s %s -> %s (target≈%dMB, bitrate≈%dk, threads=%d)", item.CameraID, filepath.Base(item.TSPath), filepath.Base(item.MP4Path), targetBytes/(1024*1024), bitrateKbps, threads)
		out, err = runCommandWithIdleOutput(ctx, backlogFFmpegIdleOutput, m.cfg.FFmpegPath, transcodeArgs)
	}
	if err != nil {
		attempts, next := backlogTSMarkFailure(item.TSPath, time.Now())
		m.log.Warnf("storage", "Backlog conversion failed: camera=%s file=%s mode=%s", item.CameraID, filepath.Base(item.TSPath), mode)
		m.log.Warnf("storage", "Backlog compress will retry later: file=%s attempts=%d next=%s", filepath.Base(item.TSPath), attempts, next.Format(time.RFC3339))
		if strings.TrimSpace(out) != "" {
			m.log.Warnf("ffmpeg", "[backlog-compress] %s", out)
		}
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after ffmpeg fail", func(context.Context) error {
			return os.Remove(item.MP4TmpPath)
		})
		return
	}

	backlogTSClearFailure(item.TSPath)

	tmpInfo, err := iotimeout.Do(context.Background(), 5*time.Second, "stat tmp mp4", func(context.Context) (os.FileInfo, error) {
		return os.Stat(item.MP4TmpPath)
	})
	if err != nil || tmpInfo.Size() == 0 {
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove empty tmp mp4", func(context.Context) error {
			return os.Remove(item.MP4TmpPath)
		})
		return
	}

	if err := iotimeout.DoVoid(context.Background(), 10*time.Second, "rename tmp mp4", func(context.Context) error {
		return os.Rename(item.MP4TmpPath, item.MP4Path)
	}); err != nil {
		m.log.Warnf("storage", "Backlog finalize failed (rename): %s", filepath.Base(item.MP4Path))
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after rename fail", func(context.Context) error {
			return os.Remove(item.MP4TmpPath)
		})
		return
	}

	mp4Info, err := iotimeout.Do(context.Background(), 5*time.Second, "stat mp4", func(context.Context) (os.FileInfo, error) {
		return os.Stat(item.MP4Path)
	})
	if err != nil || mp4Info.Size() == 0 {
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove empty mp4", func(context.Context) error {
			return os.Remove(item.MP4Path)
		})
		return
	}

	updated, err := m.db.UpdateRecordingFileForPath(item.CameraID, item.TSPath, item.MP4Path, filepath.Base(item.MP4Path), mp4Info.Size())
	if err != nil {
		m.log.Warnf("storage", "Backlog mp4 created but DB update failed: camera=%s file=%s", item.CameraID, filepath.Base(item.MP4Path))
		return
	}
	if !updated {
		if _, _, ok, _ := m.db.GetRecordingMetaByPath(item.CameraID, item.MP4Path); !ok {
			_, _ = m.db.InsertRecording(&models.Recording{
				CameraID:  item.CameraID,
				FilePath:  item.MP4Path,
				FileName:  filepath.Base(item.MP4Path),
				StartTime: item.StartTime,
				FileSize:  mp4Info.Size(),
				Synced:    false,
			})
		}
	}

	_ = iotimeout.DoVoid(context.Background(), 10*time.Second, "remove ts after compress", func(context.Context) error {
		return os.Remove(item.TSPath)
	})
	backlogTSClearFailure(item.TSPath)
	m.log.Infof("storage", "Backlog mp4 ready: camera=%s file=%s mode=%s (%dMB)", item.CameraID, filepath.Base(item.MP4Path), mode, mp4Info.Size()/(1024*1024))

	_ = m.ensureLLMAnalysisForMP4(item.CameraID, item.MP4Path, filepath.Base(item.MP4Path))
	_ = m.uploadRecordingIfConfigured(models.Recording{CameraID: item.CameraID, FilePath: item.MP4Path, FileName: filepath.Base(item.MP4Path)})
}

func (m *Manager) finalizeTSAlreadyConverted(item backlogTSItem) error {
	info, err := os.Stat(item.MP4Path)
	if err != nil || info.Size() == 0 {
		return err
	}
	backlogTSClearFailure(item.TSPath)
	updated, _ := m.db.UpdateRecordingFileForPath(item.CameraID, item.TSPath, item.MP4Path, filepath.Base(item.MP4Path), info.Size())
	if !updated {
		if _, _, ok, _ := m.db.GetRecordingMetaByPath(item.CameraID, item.MP4Path); !ok {
			_, _ = m.db.InsertRecording(&models.Recording{
				CameraID:  item.CameraID,
				FilePath:  item.MP4Path,
				FileName:  filepath.Base(item.MP4Path),
				StartTime: item.StartTime,
				FileSize:  info.Size(),
				Synced:    false,
			})
		}
	}
	_ = iotimeout.DoVoid(context.Background(), 10*time.Second, "remove ts already converted", func(context.Context) error {
		return os.Remove(item.TSPath)
	})
	backlogTSClearFailure(item.TSPath)
	return nil
}

func (m *Manager) ensureRecordingRow(cameraID, filePath, fileName string, startTime time.Time, fileSize int64) error {
	_, _, ok, err := m.db.GetRecordingMetaByPath(cameraID, filePath)
	if err == nil && ok {
		return nil
	}
	_, err = m.db.InsertRecording(&models.Recording{
		CameraID:  cameraID,
		FilePath:  filePath,
		FileName:  fileName,
		StartTime: startTime,
		FileSize:  fileSize,
		Synced:    false,
	})
	return err
}

func (m *Manager) findPendingMP4Analysis() (models.Recording, bool) {
	recs, err := m.db.GetRecordingsNeedingAnalysis(25)
	if err != nil {
		return models.Recording{}, false
	}
	for _, rec := range recs {
		st, err := os.Stat(rec.FilePath)
		if err != nil || st.Size() == 0 {
			continue
		}
		if time.Since(st.ModTime()) < backlogFileQuietPeriod {
			continue
		}
		return rec, true
	}
	return models.Recording{}, false
}

func (m *Manager) findPendingUpload() (models.Recording, bool) {
	recs, err := m.db.GetUnsyncedRecordings(50)
	if err != nil {
		return models.Recording{}, false
	}
	for _, rec := range recs {
		if strings.ToLower(filepath.Ext(rec.FileName)) != ".mp4" {
			continue
		}
		st, err := os.Stat(rec.FilePath)
		if err != nil || st.Size() == 0 {
			continue
		}
		if time.Since(st.ModTime()) < backlogFileQuietPeriod {
			continue
		}
		return rec, true
	}
	return models.Recording{}, false
}

func (m *Manager) ensureLLMAnalysisForMP4(cameraID, mp4Path, fileName string) error {
	if m.db.GetSetting("llm_enabled") != "true" {
		return nil
	}

	info, err := iotimeout.Do(context.Background(), 5*time.Second, "stat mp4 for llm", func(context.Context) (os.FileInfo, error) {
		return os.Stat(mp4Path)
	})
	if err != nil || info.Size() == 0 {
		return err
	}
	if info.Size() > 200*1024*1024 {
		return nil
	}

	exists, err := m.db.HasRecordingAnalysisByPath(cameraID, mp4Path)
	if err == nil && exists {
		return nil
	}

	endpoint := m.db.GetSetting("llm_endpoint")
	apiKey := m.db.GetSetting("llm_api_key")
	model := m.db.GetSetting("llm_model")
	maxAttemptsStr := m.db.GetSetting("llm_json_healing_max_attempts")
	maxAttempts := 5
	if n, err := strconv.Atoi(maxAttemptsStr); err == nil {
		maxAttempts = n
	}
	client, ok := llm.New(endpoint, apiKey, model, maxAttempts)
	if !ok {
		return nil
	}

	backlogLLMSem <- struct{}{}
	defer func() { <-backlogLLMSem }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	events, raw, err := stream.AnalyzeMP4WithMotion(ctx, m.cfg.FFmpegPath, mp4Path, client, m.log)
	if err != nil {
		m.log.Warnf("llm", "Backlog LLM analysis failed: camera=%s file=%s err=%v", cameraID, fileName, err)
		return err
	}

	eventTypesSet := map[string]struct{}{}
	for _, e := range events {
		switch e.Type {
		case "Entrega", "Animal", "Pessoa", "Alerta":
			eventTypesSet[e.Type] = struct{}{}
		}
	}
	eventTypes := make([]string, 0, len(eventTypesSet))
	for k := range eventTypesSet {
		eventTypes = append(eventTypes, k)
	}

	if err := m.db.UpsertRecordingAnalysisForPath(cameraID, mp4Path, len(events), eventTypes, raw); err != nil {
		m.log.Warnf("llm", "Backlog failed to store LLM analysis: camera=%s file=%s", cameraID, fileName)
		return err
	}

	m.log.Infof("llm", "Backlog LLM analysis saved: camera=%s file=%s (events=%d)", cameraID, fileName, len(events))
	return nil
}

func runCommandWithIdleOutput(ctx context.Context, idle time.Duration, exe string, args []string) (string, error) {
	cmd := exec.CommandContext(ctx, exe, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return "", err
	}

	if err := cmd.Start(); err != nil {
		return "", err
	}

	tail := newTailBuffer(64 * 1024)
	activity := make(chan struct{}, 200)

	readPipe := func(rc io.ReadCloser) {
		defer rc.Close()
		buf := make([]byte, 4096)
		for {
			n, rerr := rc.Read(buf)
			if n > 0 {
				tail.Write(buf[:n])
				select {
				case activity <- struct{}{}:
				default:
				}
			}
			if rerr != nil {
				return
			}
		}
	}

	go readPipe(stdout)
	go readPipe(stderr)

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	idleTimer := time.NewTimer(idle)
	defer idleTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			select {
			case <-waitCh:
			case <-time.After(5 * time.Second):
			}
			out := tail.String()
			if out == "" {
				out = "(no output)"
			}
			return out, ctx.Err()
		case <-idleTimer.C:
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			select {
			case err := <-waitCh:
				out := tail.String()
				if out == "" {
					out = "(no output)"
				}
				if err == nil {
					return out, fmt.Errorf("stalled: no output for %s", idle)
				}
				return out, fmt.Errorf("stalled: no output for %s: %w", idle, err)
			case <-time.After(5 * time.Second):
				err := <-waitCh
				out := tail.String()
				if out == "" {
					out = "(no output)"
				}
				return out, fmt.Errorf("stalled: no output for %s: %w", idle, err)
			}
		case <-activity:
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(idle)
		case err := <-waitCh:
			return tail.String(), err
		}
	}
}
