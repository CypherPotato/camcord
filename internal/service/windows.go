//go:build windows
// +build windows

package service

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/eventlog"
	"golang.org/x/sys/windows/svc/mgr"
)

const serviceName = "Camcord"
const serviceDesc = "Camcord - Camera Monitoring System"

const serviceCmdTimeout = 60 * time.Second

type camcordService struct {
	RunFunc func(configPath string)
}

func (s *camcordService) Execute(args []string, r <-chan svc.ChangeRequest, changes chan<- svc.Status) (bool, uint32) {
	changes <- svc.Status{State: svc.StartPending}

	go s.RunFunc("config.json")

	changes <- svc.Status{State: svc.Running, Accepts: svc.AcceptStop | svc.AcceptShutdown}

	for c := range r {
		switch c.Cmd {
		case svc.Interrogate:
			changes <- c.CurrentStatus
		case svc.Stop, svc.Shutdown:
			changes <- svc.Status{State: svc.StopPending}
			return false, 0
		}
	}
	return false, 0
}

func RunAsService(runFunc func(configPath string)) {
	elog, _ := eventlog.Open(serviceName)
	defer elog.Close()

	err := svc.Run(serviceName, &camcordService{RunFunc: runFunc})
	if err != nil {
		elog.Error(1, fmt.Sprintf("Service failed: %v", err))
	}
}

func IsWindowsService() bool {
	ok, _ := svc.IsWindowsService()
	return ok
}

func Install() error {
	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("failed to get executable path: %w", err)
	}
	exePath, _ = filepath.Abs(exePath)

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("failed to connect to service manager: %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err == nil {
		s.Close()
		return fmt.Errorf("service %s already exists", serviceName)
	}

	s, err = m.CreateService(serviceName, exePath, mgr.Config{
		DisplayName: serviceDesc,
		StartType:   mgr.StartAutomatic,
		Description: "Sistema de monitoramento de cameras RTSP com gravação e armazenamento em nuvem.",
	}, "--service")
	if err != nil {
		return fmt.Errorf("failed to create service: %w", err)
	}
	defer s.Close()

	err = eventlog.InstallAsEventCreate(serviceName, eventlog.Error|eventlog.Warning|eventlog.Info)
	if err != nil {
		s.Delete()
		return fmt.Errorf("failed to setup event log: %w", err)
	}

	fmt.Printf("Service '%s' installed successfully.\n", serviceName)
	fmt.Println("Start with: net start Camcord")
	return nil
}

func Uninstall() error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("failed to connect to service manager: %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(serviceName)
	if err != nil {
		return fmt.Errorf("service %s not found: %w", serviceName, err)
	}
	defer s.Close()

	err = s.Delete()
	if err != nil {
		return fmt.Errorf("failed to delete service: %w", err)
	}

	eventlog.Remove(serviceName)

	fmt.Printf("Service '%s' removed successfully.\n", serviceName)
	return nil
}

func StartService() error {
	ctx, cancel := context.WithTimeout(context.Background(), serviceCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "net", "start", serviceName)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func StopService() error {
	ctx, cancel := context.WithTimeout(context.Background(), serviceCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "net", "stop", serviceName)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
