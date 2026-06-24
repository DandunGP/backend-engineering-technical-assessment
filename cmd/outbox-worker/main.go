package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/concert-platform/config"
	"github.com/concert-platform/internal/client"
	"github.com/concert-platform/internal/repository"
	"github.com/concert-platform/internal/worker"
	"github.com/concert-platform/pkg/database"
	"github.com/concert-platform/pkg/logger"
	"go.uber.org/zap"
)

func main() {
	cfg, err := config.LoadConfig()
	if err != nil {
		println("Failed to load configurations: " + err.Error())
		os.Exit(1)
	}

	logger.InitLogger(cfg.AppEnv)
	log := logger.Log
	defer func() { _ = log.Sync() }()

	log.Info("Starting Outbox Worker Service...")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbCtx, dbCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer dbCancel()
	db, err := database.NewPostgresDB(dbCtx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal("Failed to connect to PostgreSQL", zap.Error(err))
	}

	outboxRepo := repository.NewOutboxRepository(db)

	selfBaseURL := "http://localhost:" + cfg.AppPort
	accountingClient := client.NewAccountingClient(selfBaseURL, log)

	outboxWorker := worker.NewOutboxWorker(outboxRepo, accountingClient, log)

	go outboxWorker.Start(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("Shutting down Outbox Worker...")
	cancel()

	time.Sleep(1 * time.Second)
	log.Info("Outbox Worker exited gracefully")
}
