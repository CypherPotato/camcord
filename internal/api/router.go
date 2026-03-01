package api

import (
	"io/fs"
	"net/http"
	"time"

	"camcord/internal/camera"
	"camcord/internal/config"
	"camcord/internal/database"
	"camcord/internal/logger"
	"camcord/internal/storage"
	"camcord/internal/stream"
)

type Server struct {
	cfg    *config.Config
	db     *database.DB
	camMgr *camera.Manager
	strMgr *stream.Manager
	stoMgr *storage.Manager
	log    *logger.Logger
}

func NewRouter(cfg *config.Config, db *database.DB, camMgr *camera.Manager, strMgr *stream.Manager, stoMgr *storage.Manager, log *logger.Logger, webFS fs.FS) http.Handler {
	s := &Server{
		cfg:    cfg,
		db:     db,
		camMgr: camMgr,
		strMgr: strMgr,
		stoMgr: stoMgr,
		log:    log,
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/cameras", s.listCameras)
	mux.HandleFunc("POST /api/cameras", s.createCamera)
	mux.HandleFunc("GET /api/cameras/{id}", s.getCamera)
	mux.HandleFunc("PUT /api/cameras/{id}", s.updateCamera)
	mux.HandleFunc("DELETE /api/cameras/{id}", s.deleteCamera)

	mux.HandleFunc("GET /api/streams/status", s.getAllStreamStatus)
	mux.HandleFunc("GET /api/streams/{id}/status", s.getStreamStatus)
	mux.HandleFunc("POST /api/streams/{id}/start", s.startStream)
	mux.HandleFunc("POST /api/streams/{id}/stop", s.stopStream)
	mux.HandleFunc("POST /api/streams/start-all", s.startAllStreams)
	mux.HandleFunc("POST /api/streams/stop-all", s.stopAllStreams)

	mux.HandleFunc("GET /api/recordings", s.listRecordings)
	mux.HandleFunc("POST /api/recordings/open-folder", s.openRecordingsFolder)
	mux.HandleFunc("GET /api/recordings/{id}/events", s.getRecordingEvents)
	mux.HandleFunc("GET /api/recordings/{id}/download", s.downloadRecording)
	mux.HandleFunc("GET /api/recordings/{id}/view", s.viewRecording)
	mux.HandleFunc("DELETE /api/recordings/{id}", s.deleteRecording)
	mux.HandleFunc("GET /api/recordings/disk-usage", s.getDiskUsage)

	mux.HandleFunc("GET /api/logs", s.getLogs)
	mux.HandleFunc("DELETE /api/logs", s.clearLogs)

	mux.HandleFunc("GET /api/settings", s.getSettings)
	mux.HandleFunc("PUT /api/settings", s.updateSettings)
	mux.HandleFunc("POST /api/settings/rclone/test", s.testRclone)
	mux.HandleFunc("GET /api/settings/rclone/remotes", s.listRcloneRemotes)

	mux.HandleFunc("/live/", s.strMgr.ServeLive)

	mux.Handle("/", http.FileServer(http.FS(webFS)))

	h := http.Handler(mux)
	h = loggingMiddleware(h, log)
	h = corsMiddleware(h)
	return h
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += n
	return n, err
}

func loggingMiddleware(next http.Handler, log *logger.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if log == nil || !log.DebugEnabled() {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		log.Debugf("http", "REQ %s %s from=%s", r.Method, r.URL.Path, r.RemoteAddr)
		next.ServeHTTP(sw, r)
		log.Debugf("http", "RES %s %s status=%d bytes=%d elapsed=%s", r.Method, r.URL.Path, sw.status, sw.bytes, time.Since(start).Truncate(time.Millisecond))
	})
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
