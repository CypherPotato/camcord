package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"camcord/internal/iotimeout"
	"camcord/internal/models"
)

const (
	// Sliding timeout window for uploads. It is reset whenever rclone emits output.
	rcloneTimeoutCopy = 10 * time.Minute
	rcloneTimeoutLink = 30 * time.Second
	rcloneTimeoutInfo = 30 * time.Second
	rcloneOutputTail  = 64 * 1024
)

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

func runRcloneCopyToWithProgress(srcPath, dest string, rclonePath string) (string, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	args := []string{
		"copyto",
		srcPath,
		dest,
		"--no-traverse",
		"--progress",
		"--ignore-checksum",
		"--stats",
		"10s",
		"--stats-one-line",
		"--retries",
		"5",
		"--low-level-retries",
		"10",
	}

	cmd := exec.CommandContext(ctx, rclonePath, args...)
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

	tail := newTailBuffer(rcloneOutputTail)
	activity := make(chan struct{}, 100)
	lastOutputAt := atomic.Int64{}
	lastOutputAt.Store(time.Now().UnixNano())

	resetTimer := func(timer *time.Timer, timeout time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(timeout)
	}

	readPipe := func(rc io.ReadCloser) {
		defer rc.Close()
		buf := make([]byte, 4096)
		for {
			n, rerr := rc.Read(buf)
			if n > 0 {
				tail.Write(buf[:n])
				lastOutputAt.Store(time.Now().UnixNano())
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

	timeoutTimer := time.NewTimer(rcloneTimeoutCopy)
	defer timeoutTimer.Stop()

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
			return out, fmt.Errorf("rclone copy canceled: %w", ctx.Err())
		case <-timeoutTimer.C:
			last := time.Unix(0, lastOutputAt.Load())
			since := time.Since(last)
			if since < rcloneTimeoutCopy {
				resetTimer(timeoutTimer, rcloneTimeoutCopy-since)
				continue
			}

			cancel()
			select {
			case err := <-waitCh:
				out := tail.String()
				if out == "" {
					out = "(no output)"
				}
				if err == nil {
					return out, fmt.Errorf("rclone stalled: no output for %s", rcloneTimeoutCopy)
				}
				return out, fmt.Errorf("rclone stalled: no output for %s: %w", rcloneTimeoutCopy, err)
			case <-time.After(5 * time.Second):
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
				err := <-waitCh
				out := tail.String()
				if out == "" {
					out = "(no output)"
				}
				return out, fmt.Errorf("rclone stalled: no output for %s: %w", rcloneTimeoutCopy, err)
			}
		case <-activity:
			resetTimer(timeoutTimer, rcloneTimeoutCopy)
		case err := <-waitCh:
			out := tail.String()
			if err != nil {
				if out == "" {
					out = "(no output)"
				}
				return out, err
			}
			return out, nil
		}
	}
}

func normalizeRemotePath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimSuffix(p, "/")
	return p
}

func buildRemoteTarget(remote, remotePath string) string {
	remotePath = normalizeRemotePath(remotePath)
	if remotePath == "" {
		return remote + ":"
	}
	return remote + ":" + remotePath
}

func sanitizeRemotePathComponent(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	out := b.String()
	out = strings.Trim(out, "_-")
	if out == "" {
		return "cam"
	}
	return out
}

func (m *Manager) remoteCameraFolderName(cameraID string) string {
	cam, err := m.db.GetCamera(cameraID)
	if err != nil || cam == nil {
		return cameraID
	}
	name := sanitizeRemotePathComponent(cam.Name)
	if name == "" {
		return cameraID
	}
	return name + "_" + cameraID
}

func (m *Manager) rcloneSyncLoop() {
	for {
		minStr := m.db.GetSetting("rclone_schedule_minutes")
		minutes, err := strconv.Atoi(minStr)
		if err != nil || minutes <= 0 {
			minutes = 60
		}

		ticker := time.NewTicker(time.Duration(minutes) * time.Minute)

		select {
		case <-m.stopCh:
			ticker.Stop()
			return
		case <-ticker.C:
			ticker.Stop()
			m.runRcloneSync()
		}
	}
}

func (m *Manager) runRcloneSync() {
	enabled := m.db.GetSetting("rclone_enabled")
	if enabled != "true" {
		m.log.Debug("rclone", "Sync skipped (disabled)")
		return
	}

	remote := m.db.GetSetting("rclone_remote")
	remotePath := m.db.GetSetting("rclone_remote_path")
	if remote == "" {
		m.log.Debug("rclone", "Sync skipped (no remote configured)")
		return
	}
	remotePath = normalizeRemotePath(remotePath)

	recs, err := m.db.GetUnsyncedRecordings(50)
	if err != nil || len(recs) == 0 {
		m.log.Debug("rclone", "Sync skipped (nothing to upload)")
		return
	}

	m.log.Infof("rclone", "Starting sync of %d recordings to %s:%s", len(recs), remote, remotePath)

	synced := 0
	for _, rec := range recs {
		if err := m.uploadRecordingToRemote(rec, remote, remotePath); err != nil {
			continue
		}
		synced++
	}

	m.log.Infof("rclone", "Sync completed: %d/%d recordings uploaded", synced, len(recs))
}

func (m *Manager) uploadRecordingIfConfigured(rec models.Recording) error {
	enabled := m.db.GetSetting("rclone_enabled")
	if enabled != "true" {
		return nil
	}
	remote := m.db.GetSetting("rclone_remote")
	remotePath := normalizeRemotePath(m.db.GetSetting("rclone_remote_path"))
	if strings.TrimSpace(remote) == "" {
		return nil
	}
	return m.uploadRecordingToRemote(rec, remote, remotePath)
}

func (m *Manager) uploadRecordingToRemote(rec models.Recording, remote, remotePath string) error {
	if strings.ToLower(filepath.Ext(rec.FileName)) != ".mp4" {
		m.log.Debugf("rclone", "Skipping non-mp4: %s", rec.FileName)
		return fmt.Errorf("skip non-mp4")
	}
	st, err := iotimeout.Do(context.Background(), 5*time.Second, "stat upload file", func(context.Context) (os.FileInfo, error) {
		return os.Stat(rec.FilePath)
	})
	if err != nil {
		m.log.Debugf("rclone", "Skipping missing file: %s", rec.FilePath)
		return err
	}
	if st.Size() == 0 {
		m.log.Debugf("rclone", "Skipping empty file: %s", rec.FilePath)
		return fmt.Errorf("empty file")
	}
	if time.Since(st.ModTime()) < backlogFileQuietPeriod {
		m.log.Debugf("rclone", "Skipping still-writing file: %s", rec.FilePath)
		return fmt.Errorf("still writing")
	}

	_ = m.ensureLLMAnalysisForMP4(rec.CameraID, rec.FilePath, rec.FileName)

	camFolder := m.remoteCameraFolderName(rec.CameraID)
	destPath := camFolder + "/" + rec.FileName
	if remotePath != "" {
		destPath = remotePath + "/" + destPath
	}
	dest := remote + ":" + destPath
	m.log.Debugf("rclone", "Uploading %s -> %s", rec.FileName, dest)
	output, err := runRcloneCopyToWithProgress(rec.FilePath, dest, m.cfg.Rclone.Path)
	if err != nil {
		m.log.Errorf("rclone", "Failed to sync %s: %v | %s", rec.FileName, err, output)
		return err
	}

	remoteLink := ""
	{
		ctx, cancel := context.WithTimeout(context.Background(), rcloneTimeoutLink)
		out, err := exec.CommandContext(ctx, m.cfg.Rclone.Path, "link", dest).CombinedOutput()
		cancel()
		if err == nil {
			remoteLink = strings.TrimSpace(string(out))
		}
	}
	if strings.TrimSpace(remoteLink) == "" {
		remoteLink = dest
	}
	if err := m.db.SetRecordingRemoteLinkForPath(rec.CameraID, rec.FilePath, remoteLink); err != nil {
		m.log.Warnf("rclone", "Failed to store remote link in DB for %s: %v", rec.FileName, err)
	}

	if rec.ID == 0 {
		id, _, ok, _ := m.db.GetRecordingMetaByPath(rec.CameraID, rec.FilePath)
		if ok {
			rec.ID = id
		}
	}
	if rec.ID != 0 {
		if err := m.db.MarkRecordingSynced(rec.ID); err != nil {
			m.log.Warnf("rclone", "Failed to mark recording synced in DB for %s: %v", rec.FileName, err)
		}
	}
	if err := iotimeout.DoVoid(context.Background(), 10*time.Second, "remove local after upload", func(context.Context) error {
		return os.Remove(rec.FilePath)
	}); err != nil && !os.IsNotExist(err) {
		m.log.Errorf("rclone", "Failed to delete local file after upload %s: %v", rec.FileName, err)
	}
	return nil
}

func (m *Manager) TestRclone() (string, error) {
	remote := m.db.GetSetting("rclone_remote")
	if remote == "" {
		return "", fmt.Errorf("no rclone remote configured")
	}

	remotePath := m.db.GetSetting("rclone_remote_path")
	target := buildRemoteTarget(remote, remotePath)

	ctx, cancel := context.WithTimeout(context.Background(), rcloneTimeoutInfo)
	cmd := exec.CommandContext(ctx, m.cfg.Rclone.Path, "about", target, "--json")
	output, err := cmd.CombinedOutput()
	cancel()
	if err == nil {
		return string(output), nil
	}

	// Fallback for remotes that don't support about on root (e.g. B2).
	ctx2, cancel2 := context.WithTimeout(context.Background(), rcloneTimeoutInfo)
	cmd2 := exec.CommandContext(ctx2, m.cfg.Rclone.Path, "lsf", target, "--max-depth", "1")
	output2, err2 := cmd2.CombinedOutput()
	cancel2()
	if err2 == nil {
		return "NOTICE: 'about' not supported for this target; listing succeeded:\n" + string(output2), nil
	}

	// If user set a path and it failed, try root listing for basic connectivity.
	if normalizeRemotePath(remotePath) != "" {
		ctx3, cancel3 := context.WithTimeout(context.Background(), rcloneTimeoutInfo)
		cmd3 := exec.CommandContext(ctx3, m.cfg.Rclone.Path, "lsf", remote+":", "--max-depth", "1")
		output3, err3 := cmd3.CombinedOutput()
		cancel3()
		if err3 == nil {
			return "NOTICE: 'about' failed for target; root listing succeeded:\n" + string(output3), nil
		}
	}

	out := strings.TrimSpace(string(output))
	if out == "" {
		out = strings.TrimSpace(string(output2))
	}
	return "", fmt.Errorf("rclone test failed: %s", out)
}

func (m *Manager) ListRcloneRemotes() ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), rcloneTimeoutInfo)
	cmd := exec.CommandContext(ctx, m.cfg.Rclone.Path, "listremotes")
	output, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		return nil, fmt.Errorf("failed to list remotes: %s", strings.TrimSpace(string(output)))
	}

	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	var remotes []string
	for _, line := range lines {
		line = strings.TrimSpace(strings.TrimSuffix(line, ":"))
		if line != "" {
			remotes = append(remotes, line)
		}
	}
	return remotes, nil
}
