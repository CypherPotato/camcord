package storage

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"camcord/internal/config"
	"camcord/internal/database"
	"camcord/internal/iotimeout"
	"camcord/internal/logger"
	"camcord/internal/models"
)

type Manager struct {
	cfg    *config.Config
	db     *database.DB
	log    *logger.Logger
	stopCh chan struct{}
}

func (m *Manager) ScanRecordingsNow() {
	m.scanRecordings()
}

func NewManager(cfg *config.Config, db *database.DB, log *logger.Logger) *Manager {
	return &Manager{
		cfg:    cfg,
		db:     db,
		log:    log,
		stopCh: make(chan struct{}),
	}
}

func (m *Manager) Start() {
	m.log.Debugf("storage", "Storage manager starting (recordingsDir=%s)", m.cfg.RecordingsDir)
	go m.retentionLoop()
	go m.scanRecordingsLoop()
	go m.backlogLoop()
	go m.rcloneSyncLoop()
	m.log.Info("storage", "Storage manager started")
}

func (m *Manager) Stop() {
	close(m.stopCh)
}

func (m *Manager) retentionLoop() {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	m.runRetention()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.runRetention()
		}
	}
}

func (m *Manager) runRetention() {
	m.log.Debug("storage", "Retention loop running")
	daysStr := m.db.GetSetting("retention_days")
	days, err := strconv.Atoi(daysStr)
	if err != nil || days <= 0 {
		days = 30
	}

	cutoff := time.Now().AddDate(0, 0, -days)

	recs, err := m.db.DeleteOldRecordings(cutoff)
	if err != nil {
		m.log.Error("storage", "Failed to delete old recordings from DB", err)
		return
	}

	deleted := 0
	for _, rec := range recs {
		err := iotimeout.DoVoid(context.Background(), 10*time.Second, "remove recording", func(context.Context) error {
			return os.Remove(rec.FilePath)
		})
		if err != nil && !os.IsNotExist(err) {
			m.log.Warnf("storage", "Failed to delete recording file: %s", rec.FilePath)
		} else {
			deleted++
		}
	}

	m.cleanEmptyDirs(m.cfg.RecordingsDir)

	if deleted > 0 {
		m.log.Infof("storage", "Retention cleanup: removed %d recordings older than %d days", deleted, days)
	}

	logDays := days * 2
	logCutoff := time.Now().AddDate(0, 0, -logDays)
	logsDeleted, _ := m.db.DeleteOldLogs(logCutoff)
	if logsDeleted > 0 {
		m.log.Infof("storage", "Cleaned %d old log entries", logsDeleted)
	}
	m.log.Debug("storage", "Retention loop finished")
}

func (m *Manager) scanRecordingsLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.scanRecordings()
		}
	}
}

func (m *Manager) scanRecordings() {
	start := time.Now()
	entries, err := iotimeout.Do(context.Background(), 10*time.Second, "readdir recordings", func(context.Context) ([]os.DirEntry, error) {
		return os.ReadDir(m.cfg.RecordingsDir)
	})
	if err != nil {
		m.log.Warnf("storage", "Scan recordings skipped (readdir failed): %v", err)
		return
	}
	inserted := 0

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		cameraID := entry.Name()
		camDir := filepath.Join(m.cfg.RecordingsDir, cameraID)
		walkCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)

		err := filepath.Walk(camDir, func(path string, info os.FileInfo, err error) error {
			select {
			case <-walkCtx.Done():
				return walkCtx.Err()
			default:
			}
			if err != nil || info.IsDir() {
				return nil
			}
			if !strings.HasSuffix(strings.ToLower(info.Name()), ".mp4") {
				return nil
			}

			if info.Size() == 0 {
				return nil
			}

			id, fileSize, ok, metaErr := m.db.GetRecordingMetaByPath(cameraID, path)
			if metaErr != nil {
				return nil
			}
			if ok {
				if fileSize != info.Size() {
					if err := m.db.UpdateRecordingSize(id, info.Size()); err != nil {
						m.log.Warnf("storage", "Failed to update recording size (id=%d): %v", id, err)
					}
				}
				return nil
			}

			startTime := parseRecordingTime(info.Name())

			rec := &models.Recording{
				CameraID:  cameraID,
				FilePath:  path,
				FileName:  info.Name(),
				StartTime: startTime,
				FileSize:  info.Size(),
			}

			if _, err := m.db.InsertRecording(rec); err != nil {
				m.log.Warnf("storage", "Failed to insert recording during scan: %v", err)
				return nil
			}
			inserted++
			return nil
		})
		cancel()
		if err != nil {
			m.log.Warnf("storage", "Scan recordings walk aborted for camera %s: %v", cameraID, err)
		}
	}
	if inserted > 0 {
		m.log.Debugf("storage", "Scan recordings finished: inserted=%d elapsed=%s", inserted, time.Since(start).Truncate(time.Millisecond))
	}
}

func parseRecordingTime(filename string) time.Time {
	name := strings.TrimPrefix(filename, "rec_")
	name = strings.TrimSuffix(name, ".mp4")
	name = strings.TrimSuffix(name, ".ts")
	t, err := time.Parse("2006-01-02_15-04-05", name)
	if err != nil {
		return time.Now()
	}
	return t
}

func (m *Manager) cleanEmptyDirs(root string) {
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || !info.IsDir() || path == root {
			return nil
		}
		entries, _ := os.ReadDir(path)
		if len(entries) == 0 {
			if err := iotimeout.DoVoid(context.Background(), 10*time.Second, "remove empty dir", func(context.Context) error {
				return os.Remove(path)
			}); err != nil {
				m.log.Debugf("storage", "Failed to remove empty dir (ignored): %s err=%v", path, err)
			}
		}
		return nil
	})
}

func (m *Manager) GetDiskUsage() (int64, int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var totalSize int64
	var fileCount int

	err := filepath.Walk(m.cfg.RecordingsDir, func(path string, info os.FileInfo, err error) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if err != nil || info.IsDir() {
			return nil
		}
		if strings.HasSuffix(info.Name(), ".mp4") || strings.HasSuffix(info.Name(), ".ts") {
			totalSize += info.Size()
			fileCount++
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}

	return totalSize, fileCount, nil
}
