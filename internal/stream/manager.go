package stream

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"camcord/internal/camera"
	"camcord/internal/config"
	"camcord/internal/database"
	"camcord/internal/iotimeout"
	"camcord/internal/logger"
	"camcord/internal/models"
)

type Manager struct {
	cfg     *config.Config
	db      *database.DB
	camMgr  *camera.Manager
	log     *logger.Logger
	streams map[string]*CameraStream
	mu      sync.RWMutex
}

func NewManager(cfg *config.Config, db *database.DB, camMgr *camera.Manager, log *logger.Logger) *Manager {
	return &Manager{
		cfg:     cfg,
		db:      db,
		camMgr:  camMgr,
		log:     log,
		streams: make(map[string]*CameraStream),
	}
}

func (m *Manager) StartAll() {
	cameras, err := m.camMgr.ListEnabled()
	if err != nil {
		m.log.Error("stream-mgr", "Failed to list enabled cameras", err)
		return
	}

	m.log.Debugf("stream-mgr", "Starting %d enabled camera streams", len(cameras))

	for _, cam := range cameras {
		m.StartCamera(cam)
	}

	m.log.Infof("stream-mgr", "Started %d camera streams", len(cameras))
}

func (m *Manager) StopAll() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.log.Debugf("stream-mgr", "Stopping %d camera streams", len(m.streams))

	for id, cs := range m.streams {
		cs.Stop()
		delete(m.streams, id)
	}

	m.log.Info("stream-mgr", "All camera streams stopped")
}

func (m *Manager) StartCamera(cam models.Camera) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.streams[cam.ID]; ok {
		m.log.Debugf("stream-mgr", "Restarting camera stream %s (%s)", cam.Name, cam.ID)
		existing.Stop()
	}

	cs := newCameraStream(cam, m.cfg, m.db, m.log)
	m.streams[cam.ID] = cs
	m.log.Infof("stream", "Starting camera stream: %s (%s)", cam.Name, cam.ID)
	cs.Start()
}

func (m *Manager) StopCamera(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if cs, ok := m.streams[id]; ok {
		m.log.Infof("stream", "Stopping camera stream: %s (%s)", cs.camera.Name, cs.camera.ID)
		cs.Stop()
		delete(m.streams, id)
	}
}

func (m *Manager) RestartCamera(id string) {
	cam, err := m.camMgr.Get(id)
	if err != nil {
		return
	}
	m.StopCamera(id)
	if cam.Enabled {
		m.StartCamera(*cam)
	}
}

func (m *Manager) GetStatus(id string) *models.StreamStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if cs, ok := m.streams[id]; ok {
		status := cs.Status()
		return &status
	}
	return &models.StreamStatus{CameraID: id, State: "stopped"}
}

func (m *Manager) GetAllStatuses() map[string]models.StreamStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()

	statuses := make(map[string]models.StreamStatus)
	for id, cs := range m.streams {
		statuses[id] = cs.Status()
	}
	return statuses
}

func (m *Manager) ServeLive(w http.ResponseWriter, r *http.Request) {
	cameraID := strings.TrimPrefix(r.URL.Path, "/live/")

	m.mu.RLock()
	cs, ok := m.streams[cameraID]
	m.mu.RUnlock()

	if !ok {
		http.NotFound(w, r)
		return
	}

	currentFile := cs.CurrentFile()
	if currentFile == "" {
		http.NotFound(w, r)
		return
	}

	flusher, canFlush := w.(http.Flusher)

	w.Header().Set("Content-Type", "video/mp2t")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	f, err := iotimeout.Do(r.Context(), 2*time.Second, "open live ts", func(context.Context) (*os.File, error) {
		return os.Open(currentFile)
	})
	if err != nil {
		http.NotFound(w, r)
		return
	}

	if err := waitForSomeBytes(r.Context(), f); err != nil {
		f.Close()
		return
	}
	seekToLikelyTSSync(f, 2*1024*1024)

	buf := make([]byte, 32*1024)
	for {
		select {
		case <-r.Context().Done():
			f.Close()
			return
		default:
		}

		n, readErr := f.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}

		if readErr != nil {
			newFile := cs.CurrentFile()
			if newFile != currentFile && newFile != "" {
				f.Close()
				f, err = iotimeout.Do(r.Context(), 2*time.Second, "open live ts (switch)", func(context.Context) (*os.File, error) {
					return os.Open(newFile)
				})
				if err != nil {
					f.Close()
					return
				}
				if err := waitForSomeBytes(r.Context(), f); err != nil {
					f.Close()
					return
				}
				seekToLikelyTSSync(f, 2*1024*1024)
				currentFile = newFile
				continue
			}
			if readErr != io.EOF {
				f.Close()
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func waitForSomeBytes(ctx context.Context, f *os.File) error {
	deadline := time.Now().Add(2 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		st, err := f.Stat()
		if err != nil {
			return err
		}
		if st.Size() >= 188*10 {
			return nil
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func seekToLikelyTSSync(f *os.File, tailBytes int64) {
	st, err := f.Stat()
	if err != nil {
		return
	}
	if st.Size() <= 0 {
		return
	}

	if tailBytes <= 0 {
		return
	}
	start := st.Size() - tailBytes
	if start < 0 {
		start = 0
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return
	}

	probe := make([]byte, 188*8)
	n, _ := io.ReadFull(f, probe)
	if n < 188*3 {
		f.Seek(start, io.SeekStart)
		return
	}

	best := -1
	for offset := 0; offset < 188 && offset+188*3 < n; offset++ {
		if probe[offset] != 0x47 {
			continue
		}
		if probe[offset+188] != 0x47 || probe[offset+188*2] != 0x47 {
			continue
		}
		best = offset
		break
	}

	if best >= 0 {
		f.Seek(start+int64(best), io.SeekStart)
		return
	}

	f.Seek(start, io.SeekStart)
}
