package main

import (
	"context"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"camcord/internal/api"
	"camcord/internal/camera"
	"camcord/internal/config"
	"camcord/internal/database"
	"camcord/internal/logger"
	"camcord/internal/service"
	"camcord/internal/storage"
	"camcord/internal/stream"
	"camcord/web"
)

func main() {
	installFlag := flag.Bool("install", false, "Install as Windows service")
	uninstallFlag := flag.Bool("uninstall", false, "Uninstall Windows service")
	serviceFlag := flag.Bool("service", false, "Run as Windows service (internal)")
	configPath := flag.String("config", "config.json", "Path to configuration file")
	flag.Parse()

	if *installFlag {
		if err := service.Install(); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *uninstallFlag {
		if err := service.Uninstall(); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *serviceFlag || service.IsWindowsService() {
		service.RunAsService(run)
		return
	}

	run(*configPath)
}

func run(configPath string) {
	cfg := config.Load(configPath)
	db := database.New(cfg.DataDir)
	defer db.Close()

	log := logger.New(db, cfg.LogDir)
	defer log.Close()

	log.Info("system", "Camcord starting...")

	camMgr := camera.NewManager(db, log)
	strMgr := stream.NewManager(cfg, db, camMgr, log)
	stoMgr := storage.NewManager(cfg, db, log)

	strMgr.StartAll()
	stoMgr.Start()

	webFS, _ := fs.Sub(web.Content, ".")
	handler := api.NewRouter(cfg, db, camMgr, strMgr, stoMgr, log, webFS)

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	go func() {
		log.Infof("system", "Web UI available at http://localhost:%d", cfg.Port)
		fmt.Printf("Camcord running on http://localhost:%d\n", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("system", "HTTP server error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("\nShutting down...")
	log.Info("system", "Camcord shutting down...")

	strMgr.StopAll()
	stoMgr.Stop()
	srv.Shutdown(context.Background())

	log.Info("system", "Camcord stopped")
}
