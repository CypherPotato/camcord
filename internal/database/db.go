package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"sync"
	"time"

	"camcord/internal/models"

	_ "modernc.org/sqlite"
)

type DB struct {
	conn             *sql.DB
	analysisPathOnce sync.Once
}

const (
	dbTimeoutDDL       = 30 * time.Second
	dbTimeoutRead      = 8 * time.Second
	dbTimeoutHeavyRead = 20 * time.Second
	dbTimeoutWrite     = 8 * time.Second
)

type rowWithCancel struct {
	row    *sql.Row
	cancel context.CancelFunc
}

func (r rowWithCancel) Scan(dest ...any) error {
	defer r.cancel()
	return r.row.Scan(dest...)
}

type rowsWithCancel struct {
	rows   *sql.Rows
	cancel context.CancelFunc
}

func (r rowsWithCancel) Close() error {
	err := r.rows.Close()
	r.cancel()
	return err
}

func (db *DB) exec(timeout time.Duration, query string, args ...any) (sql.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return db.conn.ExecContext(ctx, query, args...)
}

func (db *DB) query(timeout time.Duration, query string, args ...any) (rowsWithCancel, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	rows, err := db.conn.QueryContext(ctx, query, args...)
	if err != nil {
		cancel()
		return rowsWithCancel{}, err
	}
	return rowsWithCancel{rows: rows, cancel: cancel}, nil
}

func (db *DB) queryRow(timeout time.Duration, query string, args ...any) rowWithCancel {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	row := db.conn.QueryRowContext(ctx, query, args...)
	return rowWithCancel{row: row, cancel: cancel}
}

func (db *DB) ensureRecordingAnalysisPathTableOnce() {
	db.analysisPathOnce.Do(func() {
		db.ensureRecordingAnalysisPathTable()
	})
}

func (db *DB) ensureRecordingAnalysisPathTable() {
	_, _ = db.exec(dbTimeoutDDL, `CREATE TABLE IF NOT EXISTS recording_analysis_path (
		camera_id TEXT NOT NULL,
		file_path TEXT NOT NULL,
		event_count INTEGER DEFAULT 0,
		event_types TEXT DEFAULT '[]',
		json TEXT NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		PRIMARY KEY (camera_id, file_path)
	)`)
	_, _ = db.exec(dbTimeoutDDL, `CREATE INDEX IF NOT EXISTS idx_analysis_path ON recording_analysis_path(camera_id, file_path)`)

	// Backfill path-based analysis from legacy recording_id-based table.
	_, _ = db.exec(dbTimeoutDDL, `INSERT OR REPLACE INTO recording_analysis_path (camera_id, file_path, event_count, event_types, json, created_at)
		SELECT r.camera_id, r.file_path, a.event_count, a.event_types, a.json, a.created_at
		FROM recording_analysis a
		JOIN recordings r ON r.id = a.recording_id
		WHERE r.camera_id != '' AND r.file_path != ''`)
}

func New(dataDir string) *DB {
	dbPath := filepath.Join(dataDir, "camcord.db")
	conn, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(wal)&_pragma=busy_timeout(5000)")
	if err != nil {
		panic("failed to open database: " + err.Error())
	}
	conn.SetMaxOpenConns(1)

	db := &DB{conn: conn}
	db.migrate()
	return db
}

func (db *DB) Close() {
	db.conn.Close()
}

func (db *DB) migrate() {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS cameras (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			rtsp_url TEXT NOT NULL,
			enabled INTEGER DEFAULT 1,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS recordings (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			camera_id TEXT NOT NULL,
			file_path TEXT NOT NULL,
			file_name TEXT NOT NULL,
			start_time DATETIME NOT NULL,
			file_size INTEGER DEFAULT 0,
			synced INTEGER DEFAULT 0,
			FOREIGN KEY (camera_id) REFERENCES cameras(id) ON DELETE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
			level TEXT NOT NULL,
			source TEXT DEFAULT '',
			message TEXT NOT NULL,
			details TEXT DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS settings (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS recording_analysis (
			recording_id INTEGER PRIMARY KEY,
			event_count INTEGER DEFAULT 0,
			event_types TEXT DEFAULT '[]',
			json TEXT NOT NULL,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (recording_id) REFERENCES recordings(id) ON DELETE CASCADE
		)`,
		`CREATE INDEX IF NOT EXISTS idx_recordings_camera ON recordings(camera_id)`,
		`CREATE INDEX IF NOT EXISTS idx_recordings_start ON recordings(start_time)`,
		`CREATE INDEX IF NOT EXISTS idx_analysis_recording ON recording_analysis(recording_id)`,
		`CREATE INDEX IF NOT EXISTS idx_analysis_path ON recording_analysis_path(camera_id, file_path)`,
		`CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON logs(timestamp)`,
		`CREATE INDEX IF NOT EXISTS idx_logs_level ON logs(level)`,
	}

	for _, stmt := range statements {
		_, _ = db.exec(dbTimeoutDDL, stmt)
	}

	// Backward-compatible column add (ignore error if it already exists).
	_, _ = db.exec(dbTimeoutDDL, "ALTER TABLE recordings ADD COLUMN remote_link TEXT DEFAULT ''")

	db.ensureRecordingAnalysisPathTableOnce()

	defaults := map[string]string{
		"log_debug":                      "false",
		"rtsp_no_packet_timeout_seconds": "30",
		"retention_days":                 "30",
		"segment_duration_seconds":       "900",
		"ffmpeg_threads":                 "1",
		"rclone_enabled":                 "false",
		"rclone_remote":                  "",
		"rclone_remote_path":             "",
		"rclone_schedule_minutes":        "60",
		"llm_enabled":                    "false",
		"llm_endpoint":                   "https://inference.aivax.net/api/v1/chat/completions",
		"llm_api_key":                    "",
		"llm_model":                      "gpt-5-mini-2025-08-07",
		"llm_json_healing_max_attempts":  "5",
	}
	for k, v := range defaults {
		_, _ = db.exec(dbTimeoutWrite, "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", k, v)
	}
}

func (db *DB) ListCameras() ([]models.Camera, error) {
	rows, err := db.query(dbTimeoutRead, "SELECT id, name, rtsp_url, enabled, created_at, updated_at FROM cameras ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cameras []models.Camera
	for rows.rows.Next() {
		var c models.Camera
		var enabled int
		err := rows.rows.Scan(&c.ID, &c.Name, &c.RTSPURL, &enabled, &c.CreatedAt, &c.UpdatedAt)
		if err != nil {
			continue
		}
		c.Enabled = enabled == 1
		cameras = append(cameras, c)
	}
	return cameras, nil
}

func (db *DB) GetCamera(id string) (*models.Camera, error) {
	var c models.Camera
	var enabled int
	err := db.queryRow(dbTimeoutRead, "SELECT id, name, rtsp_url, enabled, created_at, updated_at FROM cameras WHERE id = ?", id).
		Scan(&c.ID, &c.Name, &c.RTSPURL, &enabled, &c.CreatedAt, &c.UpdatedAt)
	if err != nil {
		return nil, err
	}
	c.Enabled = enabled == 1
	return &c, nil
}

func (db *DB) CreateCamera(c *models.Camera) error {
	_, err := db.exec(
		dbTimeoutWrite,
		"INSERT INTO cameras (id, name, rtsp_url, enabled, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
		c.ID, c.Name, c.RTSPURL, boolToInt(c.Enabled), c.CreatedAt, c.UpdatedAt,
	)
	return err
}

func (db *DB) UpdateCamera(c *models.Camera) error {
	_, err := db.exec(
		dbTimeoutWrite,
		"UPDATE cameras SET name=?, rtsp_url=?, enabled=?, updated_at=? WHERE id=?",
		c.Name, c.RTSPURL, boolToInt(c.Enabled), c.UpdatedAt, c.ID,
	)
	return err
}

func (db *DB) DeleteCamera(id string) error {
	_, err := db.exec(dbTimeoutWrite, "DELETE FROM cameras WHERE id = ?", id)
	return err
}

func (db *DB) InsertLog(entry *models.LogEntry) error {
	_, err := db.exec(
		dbTimeoutWrite,
		"INSERT INTO logs (timestamp, level, source, message, details) VALUES (?, ?, ?, ?, ?)",
		entry.Timestamp, entry.Level, entry.Source, entry.Message, entry.Details,
	)
	return err
}

func (db *DB) QueryLogs(level, source string, limit, offset int) ([]models.LogEntry, int, error) {
	where := "1=1"
	args := []any{}
	if level != "" {
		where += " AND level = ?"
		args = append(args, level)
	}
	if source != "" {
		where += " AND source LIKE ?"
		args = append(args, "%"+source+"%")
	}

	var total int
	countArgs := make([]any, len(args))
	copy(countArgs, args)
	_ = db.queryRow(dbTimeoutRead, "SELECT COUNT(*) FROM logs WHERE "+where, countArgs...).Scan(&total)

	query := "SELECT id, timestamp, level, source, message, details FROM logs WHERE " + where + " ORDER BY timestamp DESC LIMIT ? OFFSET ?"
	args = append(args, limit, offset)

	rows, err := db.query(dbTimeoutHeavyRead, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var entries []models.LogEntry
	for rows.rows.Next() {
		var e models.LogEntry
		rows.rows.Scan(&e.ID, &e.Timestamp, &e.Level, &e.Source, &e.Message, &e.Details)
		entries = append(entries, e)
	}
	return entries, total, nil
}

func (db *DB) DeleteOldLogs(before time.Time) (int64, error) {
	res, err := db.exec(dbTimeoutWrite, "DELETE FROM logs WHERE timestamp < ?", before)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (db *DB) ClearLogs() (int64, error) {
	res, err := db.exec(dbTimeoutWrite, "DELETE FROM logs")
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (db *DB) InsertRecording(r *models.Recording) (int64, error) {
	res, err := db.exec(
		dbTimeoutWrite,
		"INSERT INTO recordings (camera_id, file_path, file_name, start_time, file_size, synced) VALUES (?, ?, ?, ?, ?, ?)",
		r.CameraID, r.FilePath, r.FileName, r.StartTime, r.FileSize, boolToInt(r.Synced),
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (db *DB) GetRecordingMetaByPath(cameraID, filePath string) (id int64, fileSize int64, ok bool, err error) {
	err = db.queryRow(
		dbTimeoutRead,
		"SELECT id, file_size FROM recordings WHERE camera_id = ? AND file_path = ? LIMIT 1",
		cameraID,
		filePath,
	).Scan(&id, &fileSize)
	if err == sql.ErrNoRows {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return id, fileSize, true, nil
}

func (db *DB) ListRecordings(cameraID string, from, to time.Time, limit, offset int, eventsOnly bool) ([]models.Recording, int, error) {
	db.ensureRecordingAnalysisPathTableOnce()

	where := "1=1 AND LOWER(r.file_name) NOT LIKE '%.ts' AND LOWER(r.file_path) NOT LIKE '%.ts'"
	args := []any{}
	if cameraID != "" {
		where += " AND r.camera_id = ?"
		args = append(args, cameraID)
	}
	if !from.IsZero() {
		where += " AND r.start_time >= ?"
		args = append(args, from)
	}
	if !to.IsZero() {
		where += " AND r.start_time <= ?"
		args = append(args, to)
	}

	var total int
	countArgs := make([]any, len(args))
	copy(countArgs, args)
	if !eventsOnly {
		_ = db.queryRow(
			dbTimeoutHeavyRead,
			"SELECT COUNT(*) FROM (SELECT 1 FROM recordings r WHERE "+where+" GROUP BY r.camera_id, r.file_path)",
			countArgs...,
		).Scan(&total)
	} else {
		countQuery := `WITH grouped AS (
			SELECT
				r.camera_id as camera_id,
				r.file_path as file_path
			FROM recordings r
			WHERE ` + where + `
			GROUP BY r.camera_id, r.file_path
		)
		SELECT COUNT(*)
		FROM grouped g
		JOIN recording_analysis_path a ON a.camera_id = g.camera_id AND a.file_path = g.file_path
		WHERE COALESCE(a.event_count, 0) > 0`
		_ = db.queryRow(dbTimeoutHeavyRead, countQuery, countArgs...).Scan(&total)
	}

	query := `WITH grouped AS (
		SELECT
			MAX(r.id) as id,
			r.camera_id as camera_id,
			r.file_path as file_path,
			r.file_name as file_name,
			MIN(r.start_time) as start_time,
			MAX(r.file_size) as file_size,
			MAX(r.synced) as synced,
			MAX(COALESCE(r.remote_link,'')) as remote_link
		FROM recordings r
		WHERE ` + where + `
		GROUP BY r.camera_id, r.file_path
	)
	SELECT
		g.id,
		g.camera_id,
		COALESCE(c.name,''),
		g.file_path,
		g.file_name,
		g.start_time,
		g.file_size,
		g.synced,
		g.remote_link,
		COALESCE(a.event_count, 0) as event_count,
		COALESCE(a.event_types, '[]') as event_types
	FROM grouped g
	LEFT JOIN cameras c ON g.camera_id = c.id
	LEFT JOIN recording_analysis_path a ON a.camera_id = g.camera_id AND a.file_path = g.file_path
	`
	if eventsOnly {
		query += " WHERE COALESCE(a.event_count, 0) > 0"
	}
	query += " ORDER BY g.start_time DESC LIMIT ? OFFSET ?"
	args = append(args, limit, offset)

	rows, err := db.query(dbTimeoutHeavyRead, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var recs []models.Recording
	for rows.rows.Next() {
		var r models.Recording
		var synced int
		var remoteLinkRaw string
		var eventTypesRaw string
		var startTimeRaw string
		if err := rows.rows.Scan(&r.ID, &r.CameraID, &r.CameraName, &r.FilePath, &r.FileName, &startTimeRaw, &r.FileSize, &synced, &remoteLinkRaw, &r.EventCount, &eventTypesRaw); err != nil {
			continue
		}
		t, err := time.Parse("2006-01-02 15:04:05 -0700 MST", startTimeRaw)
		if err != nil {
			t, _ = time.Parse("2006-01-02 15:04:05", startTimeRaw)
		}
		r.StartTime = t
		r.Synced = synced == 1
		r.RemoteLink = remoteLinkRaw
		_ = json.Unmarshal([]byte(eventTypesRaw), &r.EventTypes)
		recs = append(recs, r)
	}
	return recs, total, nil
}

func (db *DB) HasRecordingAnalysisByPath(cameraID, filePath string) (bool, error) {
	db.ensureRecordingAnalysisPathTableOnce()
	var one int
	err := db.queryRow(dbTimeoutRead, "SELECT 1 FROM recording_analysis_path WHERE camera_id = ? AND file_path = ? LIMIT 1", cameraID, filePath).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (db *DB) UpsertRecordingAnalysisForPath(cameraID, filePath string, eventCount int, eventTypes []string, rawJSON string) error {
	db.ensureRecordingAnalysisPathTableOnce()
	b, _ := json.Marshal(eventTypes)
	_, err := db.exec(
		dbTimeoutWrite,
		"INSERT INTO recording_analysis_path (camera_id, file_path, event_count, event_types, json) VALUES (?, ?, ?, ?, ?) "+
			"ON CONFLICT(camera_id, file_path) DO UPDATE SET event_count=excluded.event_count, event_types=excluded.event_types, json=excluded.json, created_at=CURRENT_TIMESTAMP",
		cameraID,
		filePath,
		eventCount,
		string(b),
		rawJSON,
	)
	return err
}

func (db *DB) GetRecordingAnalysisJSONForPath(cameraID, filePath string) (string, bool, error) {
	db.ensureRecordingAnalysisPathTableOnce()
	var raw string
	err := db.queryRow(
		dbTimeoutRead,
		"SELECT json FROM recording_analysis_path WHERE camera_id = ? AND file_path = ? LIMIT 1",
		cameraID,
		filePath,
	).Scan(&raw)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return raw, true, nil
}

func (db *DB) GetRecording(id int64) (*models.Recording, error) {
	var r models.Recording
	var synced int
	err := db.queryRow(
		dbTimeoutRead,
		`SELECT r.id, r.camera_id, COALESCE(c.name,''), r.file_path, r.file_name, r.start_time, r.file_size, r.synced, COALESCE(r.remote_link,'')
		FROM recordings r LEFT JOIN cameras c ON r.camera_id = c.id WHERE r.id = ?`, id,
	).Scan(&r.ID, &r.CameraID, &r.CameraName, &r.FilePath, &r.FileName, &r.StartTime, &r.FileSize, &synced, &r.RemoteLink)
	if err != nil {
		return nil, err
	}
	r.Synced = synced == 1
	return &r, nil
}

func (db *DB) SetRecordingRemoteLinkForPath(cameraID, filePath, remoteLink string) error {
	_, err := db.exec(
		dbTimeoutWrite,
		"UPDATE recordings SET remote_link = ? WHERE camera_id = ? AND file_path = ?",
		remoteLink,
		cameraID,
		filePath,
	)
	return err
}

func (db *DB) DeleteRecording(id int64) error {
	var cameraID, filePath string
	err := db.queryRow(dbTimeoutRead, "SELECT camera_id, file_path FROM recordings WHERE id = ?", id).Scan(&cameraID, &filePath)
	if err != nil {
		return err
	}
	_, err = db.exec(dbTimeoutWrite, "DELETE FROM recordings WHERE camera_id = ? AND file_path = ?", cameraID, filePath)
	return err
}

func (db *DB) DeleteOldRecordings(before time.Time) ([]models.Recording, error) {
	rows, err := db.query(dbTimeoutRead, "SELECT MIN(id) as id, file_path FROM recordings WHERE start_time < ? GROUP BY file_path", before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var recs []models.Recording
	for rows.rows.Next() {
		var r models.Recording
		rows.rows.Scan(&r.ID, &r.FilePath)
		recs = append(recs, r)
	}

	_, err = db.exec(dbTimeoutWrite, "DELETE FROM recordings WHERE start_time < ?", before)
	return recs, err
}

func (db *DB) GetUnsyncedRecordings(limit int) ([]models.Recording, error) {
	rows, err := db.query(dbTimeoutHeavyRead, `SELECT
		MAX(id) as id,
		camera_id,
		file_path,
		file_name,
		MIN(start_time) as start_time,
		MAX(file_size) as file_size
		FROM recordings
		WHERE synced = 0 AND (LOWER(file_name) LIKE '%.mp4' OR LOWER(file_path) LIKE '%.mp4')
		GROUP BY camera_id, file_path
		ORDER BY start_time
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var recs []models.Recording
	for rows.rows.Next() {
		var r models.Recording
		rows.rows.Scan(&r.ID, &r.CameraID, &r.FilePath, &r.FileName, &r.StartTime, &r.FileSize)
		recs = append(recs, r)
	}
	return recs, nil
}

func (db *DB) GetRecordingsNeedingAnalysis(limit int) ([]models.Recording, error) {
	db.ensureRecordingAnalysisPathTableOnce()
	if limit <= 0 {
		limit = 25
	}

	rows, err := db.query(dbTimeoutHeavyRead, `SELECT
		MAX(r.id) as id,
		r.camera_id,
		r.file_path,
		r.file_name,
		MIN(r.start_time) as start_time,
		MAX(r.file_size) as file_size
		FROM recordings r
		LEFT JOIN recording_analysis_path a ON a.camera_id = r.camera_id AND a.file_path = r.file_path
		WHERE (LOWER(r.file_name) LIKE '%.mp4' OR LOWER(r.file_path) LIKE '%.mp4')
		AND a.camera_id IS NULL
		GROUP BY r.camera_id, r.file_path
		ORDER BY start_time
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var recs []models.Recording
	for rows.rows.Next() {
		var r models.Recording
		rows.rows.Scan(&r.ID, &r.CameraID, &r.FilePath, &r.FileName, &r.StartTime, &r.FileSize)
		recs = append(recs, r)
	}
	return recs, nil
}

func (db *DB) MarkRecordingSynced(id int64) error {
	_, err := db.exec(dbTimeoutWrite, "UPDATE recordings SET synced = 1 WHERE id = ?", id)
	return err
}

func (db *DB) UpdateRecordingSize(id int64, size int64) error {
	_, err := db.exec(dbTimeoutWrite, "UPDATE recordings SET file_size = ? WHERE id = ?", size, id)
	return err
}

func (db *DB) UpdateRecordingFileForPath(cameraID, oldFilePath, newFilePath, newFileName string, newFileSize int64) (bool, error) {
	res, err := db.exec(
		dbTimeoutWrite,
		"UPDATE recordings SET file_path = ?, file_name = ?, file_size = ? WHERE camera_id = ? AND file_path = ?",
		newFilePath,
		newFileName,
		newFileSize,
		cameraID,
		oldFilePath,
	)
	if err != nil {
		return false, err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return true, nil
	}
	return aff > 0, nil
}

func (db *DB) GetSetting(key string) string {
	var val string
	_ = db.queryRow(dbTimeoutRead, "SELECT value FROM settings WHERE key = ?", key).Scan(&val)
	return val
}

func (db *DB) SetSetting(key, value string) error {
	_, err := db.exec(dbTimeoutWrite, "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", key, value)
	return err
}

func (db *DB) GetAllSettings() (map[string]string, error) {
	rows, err := db.query(dbTimeoutRead, "SELECT key, value FROM settings")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	settings := map[string]string{}
	for rows.rows.Next() {
		var k, v string
		rows.rows.Scan(&k, &v)
		settings[k] = v
	}
	return settings, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
