package models

import "time"

type Camera struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	RTSPURL     string    `json:"rtsp_url"`
	Enabled     bool      `json:"enabled"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Recording struct {
	ID         int64     `json:"id"`
	CameraID   string    `json:"camera_id"`
	CameraName string    `json:"camera_name,omitempty"`
	FilePath   string    `json:"file_path"`
	FileName   string    `json:"file_name"`
	StartTime  time.Time `json:"start_time"`
	FileSize   int64     `json:"file_size"`
	Synced     bool      `json:"synced"`
	RemoteLink string    `json:"remote_link,omitempty"`
	EventCount int       `json:"event_count,omitempty"`
	EventTypes []string  `json:"event_types,omitempty"`
}

type LogEntry struct {
	ID        int64     `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Level     string    `json:"level"`
	Source    string    `json:"source"`
	Message   string    `json:"message"`
	Details   string    `json:"details,omitempty"`
}

type Setting struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type StreamStatus struct {
	CameraID       string    `json:"camera_id"`
	State          string    `json:"state"`
	LastConnected  time.Time `json:"last_connected,omitempty"`
	ReconnectCount int       `json:"reconnect_count"`
	ErrorMessage   string    `json:"error_message,omitempty"`
	Uptime         string    `json:"uptime,omitempty"`
}
