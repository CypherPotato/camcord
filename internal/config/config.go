package config

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"camcord/internal/iotimeout"
)

type RcloneConfig struct {
	Enabled    bool   `json:"enabled"`
	Path       string `json:"path"`
	Remote     string `json:"remote"`
	RemotePath string `json:"remote_path"`
}

type Config struct {
	Port          int          `json:"port"`
	DataDir       string       `json:"data_dir"`
	RecordingsDir string       `json:"recordings_dir"`
	LogDir        string       `json:"log_dir"`
	FFmpegPath    string       `json:"ffmpeg_path"`
	Rclone        RcloneConfig `json:"rclone"`

	DBPath string `json:"-"`
}

func Load(path string) *Config {
	cfg := &Config{
		Port:          8090,
		DataDir:       "./data",
		RecordingsDir: "./recordings",
		LogDir:        "./logs",
		FFmpegPath:    "ffmpeg",
		Rclone: RcloneConfig{
			Path: "rclone",
		},
	}

	f, err := iotimeout.Do(context.Background(), 5*time.Second, "open config", func(context.Context) (*os.File, error) {
		return os.Open(path)
	})
	if err == nil {
		defer f.Close()
		json.NewDecoder(f).Decode(cfg)
	}

	cfg.DataDir, _ = filepath.Abs(cfg.DataDir)
	cfg.RecordingsDir, _ = filepath.Abs(cfg.RecordingsDir)
	cfg.LogDir, _ = filepath.Abs(cfg.LogDir)
	cfg.DBPath = filepath.Join(cfg.DataDir, "camcord.db")

	os.MkdirAll(cfg.DataDir, 0755)
	os.MkdirAll(cfg.RecordingsDir, 0755)
	os.MkdirAll(cfg.LogDir, 0755)

	return cfg
}

func (c *Config) Save(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(c)
}
