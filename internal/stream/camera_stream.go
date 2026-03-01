package stream

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"camcord/internal/config"
	"camcord/internal/database"
	"camcord/internal/iotimeout"
	"camcord/internal/llm"
	"camcord/internal/logger"
	"camcord/internal/models"
)

type CameraStream struct {
	camera      models.Camera
	cfg         *config.Config
	db          *database.DB
	log         *logger.Logger
	cancel      context.CancelFunc
	ctx         context.Context
	mu          sync.RWMutex
	state       string
	lastConn    time.Time
	reconn      int
	errMsg      string
	startedAt   time.Time
	currentFile string
}

var mp4CompressSem = make(chan struct{}, 1)

const ffmpegCompressIdleOutput = 2 * time.Minute

type tailBuffer struct {
	mu  sync.Mutex
	cap int
	b   []byte
}

func newTailBuffer(capacity int) *tailBuffer {
	if capacity <= 0 {
		capacity = 64 * 1024
	}
	return &tailBuffer{cap: capacity}
}

func (t *tailBuffer) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if len(p) >= t.cap {
		t.b = append(t.b[:0], p[len(p)-t.cap:]...)
		return
	}

	need := len(t.b) + len(p) - t.cap
	if need > 0 {
		copy(t.b, t.b[need:])
		t.b = t.b[:len(t.b)-need]
	}
	t.b = append(t.b, p...)
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.b))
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

func newCameraStream(cam models.Camera, cfg *config.Config, db *database.DB, log *logger.Logger) *CameraStream {
	ctx, cancel := context.WithCancel(context.Background())
	return &CameraStream{
		camera: cam,
		cfg:    cfg,
		db:     db,
		log:    log,
		ctx:    ctx,
		cancel: cancel,
		state:  "stopped",
	}
}

func (cs *CameraStream) Status() models.StreamStatus {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	s := models.StreamStatus{
		CameraID:       cs.camera.ID,
		State:          cs.state,
		LastConnected:  cs.lastConn,
		ReconnectCount: cs.reconn,
		ErrorMessage:   cs.errMsg,
	}
	if cs.state == "connected" && !cs.startedAt.IsZero() {
		s.Uptime = time.Since(cs.startedAt).Truncate(time.Second).String()
	}
	return s
}

func (cs *CameraStream) CurrentFile() string {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.currentFile
}

func (cs *CameraStream) setState(state, errMsg string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.state = state
	cs.errMsg = errMsg
}

func (cs *CameraStream) Start() {
	cs.setState("starting", "")
	cs.log.Debugf("stream", "Camera %s (%s) start requested", cs.camera.Name, cs.camera.ID)
	go cs.runLoop()
}

func (cs *CameraStream) Stop() {
	cs.cancel()
	cs.mu.Lock()
	cs.state = "stopped"
	cs.errMsg = ""
	cs.currentFile = ""
	cs.mu.Unlock()
	cs.log.Debugf("stream", "Camera %s (%s) stopped", cs.camera.Name, cs.camera.ID)
}

func (cs *CameraStream) buildRTSPURL() string {
	return cs.camera.RTSPURL
}

func (cs *CameraStream) segmentDuration() time.Duration {
	s := cs.db.GetSetting("segment_duration_seconds")
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return 15 * time.Minute
}

func (cs *CameraStream) runLoop() {
	for {
		if cs.ctx.Err() != nil {
			return
		}
		cs.runSegment()
	}
}

func (cs *CameraStream) runSegment() {
	recDir := filepath.Join(cs.cfg.RecordingsDir, cs.camera.ID)
	if err := iotimeout.DoVoid(cs.ctx, 5*time.Second, "mkdir recordings dir", func(context.Context) error {
		return os.MkdirAll(recDir, 0755)
	}); err != nil {
		cs.setState("error", fmt.Sprintf("Failed to create recordings dir: %v", err))
		cs.log.Error("stream", fmt.Sprintf("Failed to create recordings dir for camera %s", cs.camera.Name), err)
		return
	}

	now := time.Now()
	segStart, segEnd := wallClockWindow(now, cs.segmentDuration())
	fileName := fmt.Sprintf("rec_%s.ts", segStart.Format("2006-01-02_15-04-05"))
	filePath := filepath.Join(recDir, fileName)

	cs.log.Debugf("stream", "Camera %s (%s) segment window start=%s end=%s file=%s", cs.camera.Name, cs.camera.ID, segStart.Format(time.RFC3339), segEnd.Format(time.RFC3339), fileName)

	cs.mu.Lock()
	cs.currentFile = filePath
	cs.mu.Unlock()

	// Create the file early so the live endpoint can open it as soon as we set currentFile.
	f, err := iotimeout.Do(cs.ctx, 5*time.Second, "open segment file", func(context.Context) (*os.File, error) {
		return os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	})
	if err != nil {
		cs.setState("error", fmt.Sprintf("Failed to open segment file: %v", err))
		cs.log.Error("stream", fmt.Sprintf("Failed to open segment file for camera %s", cs.camera.Name), err)
		return
	}
	_ = f.Close()

	rtspURL := cs.buildRTSPURL()
	cs.log.Debugf("stream", "Camera %s (%s) RTSP=%s", cs.camera.Name, cs.camera.ID, sanitizeRTSPCredentials(rtspURL))

	backoff := 2 * time.Second
	maxBackoff := 2 * time.Minute

	for {
		if cs.ctx.Err() != nil {
			return
		}
		if time.Now().After(segEnd) {
			break
		}

		remaining := time.Until(segEnd)
		if remaining <= 0 {
			break
		}

		sessionCtx, sessionCancel := context.WithDeadline(cs.ctx, segEnd)
		err := cs.runRTSPSession(sessionCtx, filePath, rtspURL)
		sessionCancel()

		if cs.ctx.Err() != nil {
			return
		}
		if err == nil {
			break
		}

		cs.mu.Lock()
		cs.reconn++
		cs.state = "reconnecting"
		cs.errMsg = sanitizeRTSPCredentials(err.Error())
		count := cs.reconn
		cs.mu.Unlock()

		cs.log.Warnf("stream", "Camera %s disconnected (attempt %d), reconnecting in %s...", cs.camera.Name, count, backoff)

		select {
		case <-cs.ctx.Done():
			return
		case <-time.After(minDuration(backoff, remaining)):
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}

	go cs.registerRecording(filePath, fileName, segStart)
	cs.compressSegmentToMP4Async(filePath, segEnd.Sub(segStart))
}

func (cs *CameraStream) compressSegmentToMP4Async(tsPath string, segDuration time.Duration) {
	if !strings.HasSuffix(strings.ToLower(tsPath), ".ts") {
		return
	}

	mp4Path := strings.TrimSuffix(tsPath, filepath.Ext(tsPath)) + ".mp4"
	tmpMP4Path := mp4Path + ".tmp"
	if _, err := iotimeout.Do(context.Background(), 3*time.Second, "stat mp4", func(context.Context) (os.FileInfo, error) {
		return os.Stat(mp4Path)
	}); err == nil {
		return
	}
	if err := iotimeout.DoVoid(context.Background(), 3*time.Second, "remove tmp mp4", func(context.Context) error {
		return os.Remove(tmpMP4Path)
	}); err != nil {
		cs.log.Debugf("storage", "Failed to remove tmp mp4 (ignored): %s err=%v", filepath.Base(tmpMP4Path), err)
	}

	go func() {
		info, err := iotimeout.Do(context.Background(), 5*time.Second, "stat ts", func(context.Context) (os.FileInfo, error) {
			return os.Stat(tsPath)
		})
		if err != nil || info.Size() == 0 {
			cs.log.Debugf("storage", "Skipping compress (missing/empty): camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath))
			return
		}

		if segDuration <= 0 {
			segDuration = 15 * time.Minute
		}

		base := 15 * time.Minute
		targetBytes := int64(60 * 1024 * 1024)
		targetBytes = int64(float64(targetBytes) * (float64(segDuration) / float64(base)))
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
		if n, err := strconv.Atoi(cs.db.GetSetting("ffmpeg_threads")); err == nil && n > 0 {
			threads = n
		}

		mp4CompressSem <- struct{}{}
		defer func() { <-mp4CompressSem }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()

		copyArgs := []string{
			"-hide_banner",
			"-loglevel", "error",
			"-stats_period", "10",
			"-progress", "pipe:1",
			"-y",
			"-i", tsPath,
			"-map", "0:v:0",
			"-c:v", "copy",
			"-movflags", "+faststart",
			"-an",
			"-f", "mp4",
			tmpMP4Path,
		}

		transcodeArgs := []string{
			"-hide_banner",
			"-loglevel", "error",
			"-stats_period", "10",
			"-progress", "pipe:1",
			"-y",
			"-i", tsPath,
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
			tmpMP4Path,
		}

		mode := "remux-copy"
		cs.log.Infof("storage", "Remuxing recording: camera=%s (%s) %s -> %s", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath), filepath.Base(mp4Path))
		out, err := runCommandWithIdleOutput(ctx, ffmpegCompressIdleOutput, cs.cfg.FFmpegPath, copyArgs)
		if err != nil {
			if strings.TrimSpace(out) != "" {
				cs.log.Warnf("ffmpeg", "[remux] %s", sanitizeRTSPCredentials(out))
			}
			_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after remux fail", func(context.Context) error {
				return os.Remove(tmpMP4Path)
			})

			mode = "transcode-15fps"
			cs.log.Warnf("storage", "Remux failed; fallback 15fps transcode: camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath))
			cs.log.Infof("storage", "Transcoding recording: camera=%s (%s) %s -> %s (target≈%dMB, bitrate≈%dk, threads=%d)", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath), filepath.Base(mp4Path), targetBytes/(1024*1024), bitrateKbps, threads)
			out, err = runCommandWithIdleOutput(ctx, ffmpegCompressIdleOutput, cs.cfg.FFmpegPath, transcodeArgs)
		}
		if err != nil {
			cs.log.Warnf("storage", "Failed to convert to mp4: camera=%s (%s) file=%s mode=%s", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath), mode)
			if strings.TrimSpace(out) != "" {
				cs.log.Warnf("ffmpeg", "[compress] %s", sanitizeRTSPCredentials(out))
			}
			_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after ffmpeg fail", func(context.Context) error {
				return os.Remove(tmpMP4Path)
			})
			return
		}

		tmpInfo, err := iotimeout.Do(context.Background(), 5*time.Second, "stat tmp mp4", func(context.Context) (os.FileInfo, error) {
			return os.Stat(tmpMP4Path)
		})
		if err != nil || tmpInfo.Size() == 0 {
			_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove empty tmp mp4", func(context.Context) error {
				return os.Remove(tmpMP4Path)
			})
			return
		}

		if err := iotimeout.DoVoid(context.Background(), 10*time.Second, "rename tmp mp4", func(context.Context) error {
			return os.Rename(tmpMP4Path, mp4Path)
		}); err != nil {
			cs.log.Warnf("storage", "Failed to finalize compressed mp4 (rename): %s", filepath.Base(mp4Path))
			_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove tmp mp4 after rename fail", func(context.Context) error {
				return os.Remove(tmpMP4Path)
			})
			return
		}

		mp4Info, err := iotimeout.Do(context.Background(), 5*time.Second, "stat mp4", func(context.Context) (os.FileInfo, error) {
			return os.Stat(mp4Path)
		})
		if err != nil || mp4Info.Size() == 0 {
			_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove empty mp4", func(context.Context) error {
				return os.Remove(mp4Path)
			})
			return
		}

		updated, err := cs.db.UpdateRecordingFileForPath(cs.camera.ID, tsPath, mp4Path, filepath.Base(mp4Path), mp4Info.Size())
		if err != nil {
			cs.log.Warnf("storage", "Compressed mp4 created but DB update failed: camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(mp4Path))
			return
		}
		if !updated {
			startTime := parseRecordingTimeFromName(filepath.Base(mp4Path))
			_, _ = cs.db.InsertRecording(&models.Recording{
				CameraID:  cs.camera.ID,
				FilePath:  mp4Path,
				FileName:  filepath.Base(mp4Path),
				StartTime: startTime,
				FileSize:  mp4Info.Size(),
				Synced:    false,
			})
			cs.log.Debugf("storage", "Inserted recording row (fallback): camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(mp4Path))
		}

		if err := iotimeout.DoVoid(context.Background(), 10*time.Second, "remove ts after compress", func(context.Context) error {
			return os.Remove(tsPath)
		}); err == nil {
			cs.log.Infof("storage", "Recording saved: camera=%s (%s) file=%s mode=%s (%dMB)", cs.camera.Name, cs.camera.ID, filepath.Base(mp4Path), mode, mp4Info.Size()/(1024*1024))
		} else {
			cs.log.Warnf("storage", "Compressed mp4 saved but failed to delete ts: camera=%s (%s) file=%s err=%v", cs.camera.Name, cs.camera.ID, filepath.Base(tsPath), err)
		}

		cs.processWithLLMIfConfigured(mp4Path)
	}()
}

func (cs *CameraStream) processWithLLMIfConfigured(mp4Path string) {
	if cs.db.GetSetting("llm_enabled") != "true" {
		return
	}
	cs.log.Debugf("llm", "LLM processing queued: camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(mp4Path))

	endpoint := cs.db.GetSetting("llm_endpoint")
	apiKey := cs.db.GetSetting("llm_api_key")
	model := cs.db.GetSetting("llm_model")
	maxAttemptsStr := cs.db.GetSetting("llm_json_healing_max_attempts")
	maxAttempts := 5
	if n, err := strconv.Atoi(maxAttemptsStr); err == nil {
		maxAttempts = n
	}

	client, ok := llm.New(endpoint, apiKey, model, maxAttempts)
	if !ok {
		return
	}

	info, err := iotimeout.Do(cs.ctx, 5*time.Second, "stat mp4 for llm", func(context.Context) (os.FileInfo, error) {
		return os.Stat(mp4Path)
	})
	if err != nil {
		cs.log.Warnf("llm", "Skipping LLM processing (stat failed): %s err=%v", filepath.Base(mp4Path), err)
		return
	}
	if info.Size() > 200*1024*1024 {
		cs.log.Warnf("llm", "Skipping LLM processing (file too large): %s", filepath.Base(mp4Path))
		return
	}

	exists, err := cs.db.HasRecordingAnalysisByPath(cs.camera.ID, mp4Path)
	if err == nil && exists {
		return
	}

	go func(path string) {
		llmAnalysisSem <- struct{}{}
		defer func() { <-llmAnalysisSem }()

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		events, raw, err := cs.analyzeRecordingWithMotion(ctx, client, path)
		if err != nil {
			cs.log.Warnf("llm", "LLM analysis failed: camera=%s (%s) file=%s err=%v", cs.camera.Name, cs.camera.ID, filepath.Base(path), err)
			return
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

		if err := cs.db.UpsertRecordingAnalysisForPath(cs.camera.ID, path, len(events), eventTypes, raw); err != nil {
			cs.log.Warnf("llm", "Failed to store LLM analysis: camera=%s (%s) file=%s", cs.camera.Name, cs.camera.ID, filepath.Base(path))
			return
		}

		cs.log.Infof("llm", "LLM analysis saved: camera=%s (%s) file=%s (events=%d)", cs.camera.Name, cs.camera.ID, filepath.Base(path), len(events))
	}(mp4Path)
}

func parseRecordingTimeFromName(filename string) time.Time {
	name := strings.TrimPrefix(filename, "rec_")
	name = strings.TrimSuffix(name, ".mp4")
	name = strings.TrimSuffix(name, ".ts")
	t, err := time.Parse("2006-01-02_15-04-05", name)
	if err != nil {
		return time.Now()
	}
	return t
}

func wallClockWindow(t time.Time, d time.Duration) (start, end time.Time) {
	if d <= 0 {
		start = t
		return start, start
	}

	loc := t.Location()
	midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
	since := t.Sub(midnight)
	if since < 0 {
		start = t
		return start, start.Add(d)
	}

	start = midnight.Add((since / d) * d)
	end = start.Add(d)
	return start, end
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func (cs *CameraStream) registerRecording(filePath, fileName string, startTime time.Time) {
	info, err := iotimeout.Do(cs.ctx, 5*time.Second, "stat segment", func(context.Context) (os.FileInfo, error) {
		return os.Stat(filePath)
	})
	if err != nil || info.Size() == 0 {
		_ = iotimeout.DoVoid(cs.ctx, 5*time.Second, "remove empty segment", func(context.Context) error {
			return os.Remove(filePath)
		})
		return
	}

	id, size, ok, metaErr := cs.db.GetRecordingMetaByPath(cs.camera.ID, filePath)
	if metaErr == nil && ok {
		if size != info.Size() {
			if err := cs.db.UpdateRecordingSize(id, info.Size()); err != nil {
				cs.log.Warnf("storage", "Failed to update recording size: camera=%s (%s) file=%s err=%v", cs.camera.Name, cs.camera.ID, fileName, err)
			}
		}
		return
	}

	rec := &models.Recording{
		CameraID:  cs.camera.ID,
		FilePath:  filePath,
		FileName:  fileName,
		StartTime: startTime,
		FileSize:  info.Size(),
	}
	if _, err := cs.db.InsertRecording(rec); err != nil {
		cs.log.Warnf("storage", "Failed to insert recording: camera=%s (%s) file=%s err=%v", cs.camera.Name, cs.camera.ID, fileName, err)
	}
}

var rtspCredsRegexp = regexp.MustCompile(`rtsp://([^:@/\s]+):([^@/\s]+)@`)

func sanitizeRTSPCredentials(s string) string {
	return rtspCredsRegexp.ReplaceAllString(s, "rtsp://$1:****@")
}
