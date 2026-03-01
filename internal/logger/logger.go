package logger

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"camcord/internal/database"
	"camcord/internal/iotimeout"
	"camcord/internal/models"
)

type Logger struct {
	db      *database.DB
	logDir  string
	logFile *os.File
	ownsLog bool
	mu      sync.Mutex
	dbCh    chan *models.LogEntry
	stopCh  chan struct{}
	wg      sync.WaitGroup
	debug   atomic.Bool
}

func New(db *database.DB, logDir string) *Logger {
	os.MkdirAll(logDir, 0755)

	logPath := filepath.Join(logDir, fmt.Sprintf("camcord_%s.log", time.Now().Format("2006-01-02")))
	f, err := iotimeout.Do(context.Background(), 5*time.Second, "open log file", func(context.Context) (*os.File, error) {
		return os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	})
	owns := true
	if err != nil {
		f = os.Stdout
		owns = false
	}

	l := &Logger{
		db:      db,
		logDir:  logDir,
		logFile: f,
		ownsLog: owns,
		dbCh:    make(chan *models.LogEntry, 5000),
		stopCh:  make(chan struct{}),
	}

	if v := db.GetSetting("log_debug"); v == "true" {
		l.debug.Store(true)
	}

	l.wg.Add(1)
	go l.dbLoop()

	return l
}

func (l *Logger) SetDebugEnabled(enabled bool) {
	l.debug.Store(enabled)
	state := "disabled"
	if enabled {
		state = "enabled"
	}
	l.Info("logger", "Debug logging "+state)
}

func (l *Logger) DebugEnabled() bool {
	return l.debug.Load()
}

func (l *Logger) dbLoop() {
	defer l.wg.Done()

	for {
		select {
		case <-l.stopCh:
			for {
				select {
				case entry := <-l.dbCh:
					if entry != nil {
						_ = l.db.InsertLog(entry)
					}
				default:
					return
				}
			}
		case entry := <-l.dbCh:
			if entry != nil {
				_ = l.db.InsertLog(entry)
			}
		}
	}
}

func (l *Logger) rotateIfNeeded() {
	expected := fmt.Sprintf("camcord_%s.log", time.Now().Format("2006-01-02"))
	current := filepath.Base(l.logFile.Name())
	if current != expected {
		if l.ownsLog {
			_ = l.logFile.Close()
		}
		logPath := filepath.Join(l.logDir, expected)
		f, err := iotimeout.Do(context.Background(), 5*time.Second, "rotate log file", func(context.Context) (*os.File, error) {
			return os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		})
		if err == nil {
			l.logFile = f
			l.ownsLog = true
		} else {
			l.logFile = os.Stdout
			l.ownsLog = false
		}
	}
}

func (l *Logger) log(level, source, message, details string) {
	if level == "DEBUG" && !l.debug.Load() {
		return
	}
	now := time.Now()

	entry := &models.LogEntry{
		Timestamp: now,
		Level:     level,
		Source:    source,
		Message:   message,
		Details:   details,
	}
	select {
	case l.dbCh <- entry:
	default:
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.rotateIfNeeded()

	line := fmt.Sprintf("[%s] [%s] [%s] %s", now.Format("2006-01-02 15:04:05"), level, source, message)
	if details != "" {
		line += " | " + details
	}
	l.logFile.WriteString(line + "\n")
}

func (l *Logger) Info(source, message string) {
	l.log("INFO", source, message, "")
}

func (l *Logger) Debug(source, message string) {
	l.log("DEBUG", source, message, "")
}

func (l *Logger) Warn(source, message string) {
	l.log("WARN", source, message, "")
}

func (l *Logger) Error(source, message string, err error) {
	details := ""
	if err != nil {
		details = err.Error()
	}
	l.log("ERROR", source, message, details)
}

func (l *Logger) Infof(source, format string, args ...any) {
	l.log("INFO", source, fmt.Sprintf(format, args...), "")
}

func (l *Logger) Debugf(source, format string, args ...any) {
	l.log("DEBUG", source, fmt.Sprintf(format, args...), "")
}

func (l *Logger) Warnf(source, format string, args ...any) {
	l.log("WARN", source, fmt.Sprintf(format, args...), "")
}

func (l *Logger) Errorf(source, format string, args ...any) {
	l.log("ERROR", source, fmt.Sprintf(format, args...), "")
}

func (l *Logger) Close() {
	select {
	case <-l.stopCh:
	default:
		close(l.stopCh)
	}
	l.wg.Wait()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.logFile != nil {
		if l.ownsLog {
			_ = l.logFile.Close()
		}
	}
}
