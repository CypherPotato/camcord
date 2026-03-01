package camera

import (
	"fmt"
	"time"

	"camcord/internal/database"
	"camcord/internal/logger"
	"camcord/internal/models"

	"github.com/google/uuid"
)

type Manager struct {
	db  *database.DB
	log *logger.Logger
}

func NewManager(db *database.DB, log *logger.Logger) *Manager {
	return &Manager{db: db, log: log}
}

func (m *Manager) List() ([]models.Camera, error) {
	return m.db.ListCameras()
}

func (m *Manager) Get(id string) (*models.Camera, error) {
	return m.db.GetCamera(id)
}

func (m *Manager) Create(c *models.Camera) error {
	c.ID = uuid.New().String()
	c.CreatedAt = time.Now()
	c.UpdatedAt = time.Now()

	if c.Name == "" {
		return fmt.Errorf("camera name is required")
	}
	if c.RTSPURL == "" {
		return fmt.Errorf("RTSP URL is required")
	}

	err := m.db.CreateCamera(c)
	if err != nil {
		m.log.Error("camera", "Failed to create camera", err)
		return err
	}
	m.log.Infof("camera", "Camera created: %s (%s)", c.Name, c.ID)
	return nil
}

func (m *Manager) Update(c *models.Camera) error {
	c.UpdatedAt = time.Now()

	if c.Name == "" {
		return fmt.Errorf("camera name is required")
	}
	if c.RTSPURL == "" {
		return fmt.Errorf("RTSP URL is required")
	}

	err := m.db.UpdateCamera(c)
	if err != nil {
		m.log.Error("camera", "Failed to update camera", err)
		return err
	}
	m.log.Infof("camera", "Camera updated: %s (%s)", c.Name, c.ID)
	return nil
}

func (m *Manager) Delete(id string) error {
	cam, err := m.db.GetCamera(id)
	if err != nil {
		return fmt.Errorf("camera not found")
	}

	err = m.db.DeleteCamera(id)
	if err != nil {
		m.log.Error("camera", "Failed to delete camera", err)
		return err
	}
	m.log.Infof("camera", "Camera deleted: %s (%s)", cam.Name, cam.ID)
	return nil
}

func (m *Manager) ListEnabled() ([]models.Camera, error) {
	cameras, err := m.db.ListCameras()
	if err != nil {
		return nil, err
	}
	var enabled []models.Camera
	for _, c := range cameras {
		if c.Enabled {
			enabled = append(enabled, c)
		}
	}
	return enabled, nil
}
