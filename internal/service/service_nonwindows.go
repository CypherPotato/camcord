//go:build !windows
// +build !windows

package service

import "fmt"

func RunAsService(runFunc func(configPath string)) {
	runFunc("config.json")
}

func IsWindowsService() bool {
	return false
}

func Install() error {
	return fmt.Errorf("install as service is only supported on Windows")
}

func Uninstall() error {
	return fmt.Errorf("uninstall service is only supported on Windows")
}

func StartService() error {
	return fmt.Errorf("start service is only supported on Windows")
}

func StopService() error {
	return fmt.Errorf("stop service is only supported on Windows")
}