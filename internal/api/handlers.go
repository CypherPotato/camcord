package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"camcord/internal/iotimeout"
	"camcord/internal/models"
)

func jsonResponse(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func jsonError(w http.ResponseWriter, status int, message string) {
	jsonResponse(w, status, map[string]string{"error": message})
}

func (s *Server) listCameras(w http.ResponseWriter, r *http.Request) {
	cameras, err := s.camMgr.List()
	if err != nil {
		s.log.Error("api", "Failed to list cameras", err)
		jsonError(w, 500, "Failed to list cameras")
		return
	}
	if cameras == nil {
		cameras = []models.Camera{}
	}
	jsonResponse(w, 200, cameras)
}

func (s *Server) getCamera(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cam, err := s.camMgr.Get(id)
	if err != nil {
		jsonError(w, 404, "Camera not found")
		return
	}
	jsonResponse(w, 200, cam)
}

func (s *Server) createCamera(w http.ResponseWriter, r *http.Request) {
	var cam models.Camera
	if err := json.NewDecoder(r.Body).Decode(&cam); err != nil {
		jsonError(w, 400, "Invalid request body")
		return
	}

	if err := s.camMgr.Create(&cam); err != nil {
		jsonError(w, 400, err.Error())
		return
	}

	if cam.Enabled {
		s.strMgr.StartCamera(cam)
	}

	jsonResponse(w, 201, cam)
}

func (s *Server) updateCamera(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.camMgr.Get(id)
	if err != nil {
		jsonError(w, 404, "Camera not found")
		return
	}

	var cam models.Camera
	if err := json.NewDecoder(r.Body).Decode(&cam); err != nil {
		jsonError(w, 400, "Invalid request body")
		return
	}
	cam.ID = id
	cam.CreatedAt = existing.CreatedAt

	if err := s.camMgr.Update(&cam); err != nil {
		jsonError(w, 400, err.Error())
		return
	}

	s.strMgr.RestartCamera(id)
	jsonResponse(w, 200, cam)
}

func (s *Server) deleteCamera(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.strMgr.StopCamera(id)

	if err := s.camMgr.Delete(id); err != nil {
		jsonError(w, 400, err.Error())
		return
	}
	jsonResponse(w, 200, map[string]string{"status": "deleted"})
}

func (s *Server) getAllStreamStatus(w http.ResponseWriter, r *http.Request) {
	statuses := s.strMgr.GetAllStatuses()
	jsonResponse(w, 200, statuses)
}

func (s *Server) getStreamStatus(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	status := s.strMgr.GetStatus(id)
	jsonResponse(w, 200, status)
}

func (s *Server) startStream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cam, err := s.camMgr.Get(id)
	if err != nil {
		jsonError(w, 404, "Camera not found")
		return
	}
	s.strMgr.StartCamera(*cam)
	jsonResponse(w, 200, map[string]string{"status": "started"})
}

func (s *Server) stopStream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.strMgr.StopCamera(id)
	jsonResponse(w, 200, map[string]string{"status": "stopped"})
}

func (s *Server) startAllStreams(w http.ResponseWriter, r *http.Request) {
	s.strMgr.StartAll()
	jsonResponse(w, 200, map[string]string{"status": "all started"})
}

func (s *Server) stopAllStreams(w http.ResponseWriter, r *http.Request) {
	s.strMgr.StopAll()
	jsonResponse(w, 200, map[string]string{"status": "all stopped"})
}

func (s *Server) listRecordings(w http.ResponseWriter, r *http.Request) {
	cameraID := r.URL.Query().Get("camera_id")
	fromStr := r.URL.Query().Get("from")
	toStr := r.URL.Query().Get("to")
	limitStr := r.URL.Query().Get("limit")
	offsetStr := r.URL.Query().Get("offset")
	eventsOnlyStr := strings.TrimSpace(strings.ToLower(r.URL.Query().Get("events_only")))
	eventsOnly := eventsOnlyStr == "1" || eventsOnlyStr == "true" || eventsOnlyStr == "yes" || eventsOnlyStr == "on"

	limit := 50
	offset := 0
	if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
		limit = l
	}
	if o, err := strconv.Atoi(offsetStr); err == nil && o >= 0 {
		offset = o
	}

	var from, to time.Time
	if fromStr != "" {
		from, _ = time.Parse("2006-01-02", fromStr)
	}
	if toStr != "" {
		to, _ = time.Parse("2006-01-02", toStr)
		to = to.Add(24*time.Hour - time.Second)
	}

	recs, total, err := s.db.ListRecordings(cameraID, from, to, limit, offset, eventsOnly)
	if err != nil {
		s.log.Error("api", "Failed to list recordings", err)
		jsonError(w, 500, "Failed to list recordings")
		return
	}
	if recs == nil {
		recs = []models.Recording{}
	}

	filtered := make([]models.Recording, 0, len(recs))
	for _, rec := range recs {
		_, stErr := iotimeout.Do(r.Context(), 2*time.Second, "stat recording", func(context.Context) (os.FileInfo, error) {
			return os.Stat(rec.FilePath)
		})
		if stErr == nil {
			filtered = append(filtered, rec)
			continue
		}
		if stErr != nil && (errors.Is(stErr, context.DeadlineExceeded) || errors.Is(stErr, context.Canceled)) {
			s.log.Warnf("api", "Stat timeout for recording path: %s", rec.FilePath)
		}
		if rec.Synced && strings.TrimSpace(rec.RemoteLink) != "" {
			filtered = append(filtered, rec)
			continue
		}
	}
	recs = filtered

	jsonResponse(w, 200, map[string]any{
		"recordings": recs,
		"total":      total,
		"limit":      limit,
		"offset":     offset,
	})
}

func (s *Server) downloadRecording(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		jsonError(w, 400, "Invalid recording ID")
		return
	}

	rec, err := s.db.GetRecording(id)
	if err != nil {
		jsonError(w, 404, "Recording not found")
		return
	}
	if _, err := iotimeout.Do(r.Context(), 2*time.Second, "stat recording", func(context.Context) (os.FileInfo, error) {
		return os.Stat(rec.FilePath)
	}); err != nil {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(rec.RemoteLink)), "http://") || strings.HasPrefix(strings.ToLower(strings.TrimSpace(rec.RemoteLink)), "https://") {
			http.Redirect(w, r, rec.RemoteLink, http.StatusFound)
			return
		}
		jsonError(w, 404, "Recording not available on disk")
		return
	}

	w.Header().Set("Content-Disposition", "attachment; filename=\""+rec.FileName+"\"")
	ext := filepath.Ext(rec.FileName)
	if ext == ".ts" {
		w.Header().Set("Content-Type", "video/mp2t")
	} else {
		w.Header().Set("Content-Type", "video/mp4")
	}
	http.ServeFile(w, r, rec.FilePath)
}

func (s *Server) viewRecording(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		jsonError(w, 400, "Invalid recording ID")
		return
	}

	rec, err := s.db.GetRecording(id)
	if err != nil {
		jsonError(w, 404, "Recording not found")
		return
	}
	if _, err := iotimeout.Do(r.Context(), 2*time.Second, "stat recording", func(context.Context) (os.FileInfo, error) {
		return os.Stat(rec.FilePath)
	}); err != nil {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(rec.RemoteLink)), "http://") || strings.HasPrefix(strings.ToLower(strings.TrimSpace(rec.RemoteLink)), "https://") {
			http.Redirect(w, r, rec.RemoteLink, http.StatusFound)
			return
		}
		jsonError(w, 404, "Recording not available on disk")
		return
	}

	w.Header().Set("Content-Disposition", "inline; filename=\""+rec.FileName+"\"")
	ext := filepath.Ext(rec.FileName)
	if ext == ".ts" {
		w.Header().Set("Content-Type", "video/mp2t")
	} else {
		w.Header().Set("Content-Type", "video/mp4")
	}

	http.ServeFile(w, r, rec.FilePath)
}

func (s *Server) getRecordingEvents(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		jsonError(w, 400, "Invalid recording ID")
		return
	}

	rec, err := s.db.GetRecording(id)
	if err != nil {
		jsonError(w, 404, "Recording not found")
		return
	}

	raw, ok, err := s.db.GetRecordingAnalysisJSONForPath(rec.CameraID, rec.FilePath)
	if err != nil {
		s.log.Error("api", "Failed to get recording events", err)
		jsonError(w, 500, "Failed to get recording events")
		return
	}
	if !ok || strings.TrimSpace(raw) == "" {
		jsonResponse(w, 200, map[string]any{"events": []any{}})
		return
	}

	var parsed struct {
		Events []struct {
			Type        string   `json:"type"`
			TimeSeconds *float64 `json:"time_seconds,omitempty"`
			Summary     string   `json:"summary"`
			Confidence  float64  `json:"confidence"`
			Why         string   `json:"why_relevant,omitempty"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		jsonError(w, 500, "Invalid events JSON")
		return
	}

	jsonResponse(w, 200, parsed)
}

func (s *Server) deleteRecording(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		jsonError(w, 400, "Invalid recording ID")
		return
	}

	rec, err := s.db.GetRecording(id)
	if err != nil {
		jsonError(w, 404, "Recording not found")
		return
	}

	s.db.DeleteRecording(id)

	_ = iotimeout.DoVoid(r.Context(), 5*time.Second, "remove recording", func(context.Context) error {
		return os.Remove(rec.FilePath)
	})

	jsonResponse(w, 200, map[string]string{"status": "deleted"})
}

func (s *Server) openRecordingsFolder(w http.ResponseWriter, r *http.Request) {
	if runtime.GOOS != "windows" {
		jsonError(w, 400, "Not supported on this OS")
		return
	}

	dir := s.cfg.RecordingsDir
	if dir == "" {
		jsonError(w, 500, "Recordings dir not configured")
		return
	}

	if err := exec.Command("explorer.exe", dir).Start(); err != nil {
		jsonError(w, 500, "Failed to open recordings folder")
		return
	}

	jsonResponse(w, 200, map[string]string{"status": "ok"})
}

func (s *Server) getDiskUsage(w http.ResponseWriter, r *http.Request) {
	totalSize, fileCount, err := s.stoMgr.GetDiskUsage()
	if err != nil {
		s.log.Error("api", "Failed to get disk usage", err)
		jsonError(w, 500, "Failed to get disk usage")
		return
	}
	jsonResponse(w, 200, map[string]any{
		"total_size": totalSize,
		"file_count": fileCount,
	})
}

func (s *Server) getLogs(w http.ResponseWriter, r *http.Request) {
	level := r.URL.Query().Get("level")
	source := r.URL.Query().Get("source")
	limitStr := r.URL.Query().Get("limit")
	offsetStr := r.URL.Query().Get("offset")

	limit := 100
	offset := 0
	if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
		limit = l
	}
	if o, err := strconv.Atoi(offsetStr); err == nil && o >= 0 {
		offset = o
	}

	entries, total, err := s.db.QueryLogs(level, source, limit, offset)
	if err != nil {
		s.log.Error("api", "Failed to query logs", err)
		jsonError(w, 500, "Failed to query logs")
		return
	}
	if entries == nil {
		entries = []models.LogEntry{}
	}

	jsonResponse(w, 200, map[string]any{
		"logs":   entries,
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

func (s *Server) clearLogs(w http.ResponseWriter, r *http.Request) {
	deleted, err := s.db.ClearLogs()
	if err != nil {
		s.log.Error("api", "Failed to clear logs", err)
		jsonError(w, 500, "Failed to clear logs")
		return
	}
	s.log.Infof("logs", "Cleared %d log entries via UI", deleted)
	jsonResponse(w, 200, map[string]any{"status": "cleared", "deleted": deleted})
}

func (s *Server) getSettings(w http.ResponseWriter, r *http.Request) {
	settings, err := s.db.GetAllSettings()
	if err != nil {
		s.log.Error("api", "Failed to get settings", err)
		jsonError(w, 500, "Failed to get settings")
		return
	}
	jsonResponse(w, 200, settings)
}

func (s *Server) updateSettings(w http.ResponseWriter, r *http.Request) {
	var settings map[string]string
	if err := json.NewDecoder(r.Body).Decode(&settings); err != nil {
		jsonError(w, 400, "Invalid request body")
		return
	}

	for k, v := range settings {
		if err := s.db.SetSetting(k, v); err != nil {
			s.log.Error("api", "Failed to update setting: "+k, err)
			jsonError(w, 500, "Failed to update setting: "+k)
			return
		}
	}

	if v, ok := settings["log_debug"]; ok {
		vv := strings.TrimSpace(strings.ToLower(v))
		s.log.SetDebugEnabled(vv == "1" || vv == "true" || vv == "yes" || vv == "on")
	}

	s.log.Info("settings", "Settings updated via UI")
	jsonResponse(w, 200, map[string]string{"status": "updated"})
}

func (s *Server) testRclone(w http.ResponseWriter, r *http.Request) {
	result, err := s.stoMgr.TestRclone()
	if err != nil {
		s.log.Error("api", "Rclone test failed", err)
		jsonError(w, 400, err.Error())
		return
	}
	jsonResponse(w, 200, map[string]string{"status": "ok", "details": result})
}

func (s *Server) listRcloneRemotes(w http.ResponseWriter, r *http.Request) {
	remotes, err := s.stoMgr.ListRcloneRemotes()
	if err != nil {
		s.log.Error("api", "Failed to list rclone remotes", err)
		jsonError(w, 400, err.Error())
		return
	}
	if remotes == nil {
		remotes = []string{}
	}
	jsonResponse(w, 200, map[string]any{"remotes": remotes})
}
