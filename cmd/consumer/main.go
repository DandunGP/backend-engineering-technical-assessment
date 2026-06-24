package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/concert-platform/config"
	"github.com/concert-platform/internal/consumer"
	"github.com/concert-platform/internal/publisher"
	"github.com/concert-platform/internal/repository"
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

	log.Info("Starting Consumers Service...")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbCtx, dbCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer dbCancel()
	db, err := database.NewPostgresDB(dbCtx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal("Failed to connect to PostgreSQL", zap.Error(err))
	}

	txManager := repository.NewTxManager(db)
	availRepo := repository.NewAvailabilityRepository(db)
	brokers := strings.Split(cfg.KafkaBrokers, ",")

	err = publisher.CreateTopics(brokers, "purchase-requests", "availability-sync")
	if err != nil {
		log.Warn("Could not pre-create Kafka topics (they might already exist)", zap.Error(err))
	}

	batchConsumer := consumer.NewBatchConsumer(brokers, db, txManager, log)
	availConsumer := consumer.NewAvailabilityConsumer(brokers, availRepo, log)

	batchConsumer.Start(ctx)
	availConsumer.Start(ctx)

	log.Info("Consumers started successfully")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("Shutting down Consumers...")
	cancel()

	time.Sleep(1 * time.Second)

	batchConsumer.Close()
	availConsumer.Close()
	log.Info("Consumers exited gracefully")
}
