package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/concert-platform/config"
	"github.com/concert-platform/internal/client"
	"github.com/concert-platform/internal/handler"
	"github.com/concert-platform/internal/publisher"
	"github.com/concert-platform/internal/repository"
	"github.com/concert-platform/internal/usecase"
	"github.com/concert-platform/pkg/cache"
	"github.com/concert-platform/pkg/database"
	"github.com/concert-platform/pkg/lock"
	"github.com/concert-platform/pkg/logger"
	"github.com/concert-platform/pkg/seqgen"
	"github.com/gin-gonic/gin"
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

	log.Info("Starting API Server in environment: " + cfg.AppEnv)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := database.NewPostgresDB(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal("Failed to connect to PostgreSQL", zap.Error(err))
	}
	log.Info("Connected to PostgreSQL successfully")

	err = database.RunSimpleMigrations(ctx, db, "./migrations")
	if err != nil {
		log.Fatal("Failed to run database migrations", zap.Error(err))
	}
	log.Info("Database migrations applied successfully")

	rdb, err := cache.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		log.Fatal("Failed to connect to Redis", zap.Error(err))
	}
	log.Info("Connected to Redis successfully")

	brokers := strings.Split(cfg.KafkaBrokers, ",")

	err = publisher.CreateTopics(brokers, "purchase-requests", "availability-sync")
	if err != nil {
		log.Warn("Could not pre-create Kafka topics (they might already exist or broker is initializing)", zap.Error(err))
	} else {
		log.Info("Kafka topics created/verified successfully")
	}

	kafkaPublisher := publisher.NewKafkaPublisher(brokers)
	log.Info("Kafka Publisher initialized")

	txManager := repository.NewTxManager(db)
	ticketRepo := repository.NewTicketRepository(db)
	txRepo := repository.NewTransactionRepository(db)
	outboxRepo := repository.NewOutboxRepository(db)
	paymentRepo := repository.NewPaymentRepository(db)
	availRepo := repository.NewAvailabilityRepository(db)

	redisLocker := lock.NewRedisLocker(rdb)
	redisSeqGen := seqgen.NewSequenceGenerator(rdb)

	selfBaseURL := "http://localhost:" + cfg.AppPort
	accountingClient := client.NewAccountingClient(selfBaseURL, log)

	purchaseUsecase := usecase.NewPurchaseUsecase(
		ticketRepo,
		txRepo,
		outboxRepo,
		txManager,
		redisLocker,
		kafkaPublisher,
		log,
	)

	purchaseHandler := handler.NewPurchaseHandler(purchaseUsecase, ticketRepo, db)
	outboxHandler := handler.NewOutboxHandler(outboxRepo, purchaseUsecase, accountingClient, db)
	webhookHandler := handler.NewWebhookHandler(paymentRepo, txRepo, txManager, rdb, redisLocker, db, cfg.WebhookSecret, log)
	availHandler := handler.NewAvailabilityHandler(availRepo, kafkaPublisher, redisSeqGen, log)

	if cfg.AppEnv == "production" {
		gin.SetMode(gin.ReleaseMode)
	}
	r := gin.Default()

	r.GET("/ping", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "OK", "timestamp": time.Now()})
	})

	r.GET("/tickets", purchaseHandler.ListTickets)
	r.GET("/tickets/:id", purchaseHandler.GetTicket)
	r.POST("/tickets/:id/purchase", purchaseHandler.PurchaseSync)
	r.POST("/tickets/:id/purchase-async", purchaseHandler.PurchaseAsync)
	r.GET("/transactions/:id/status", purchaseHandler.GetTransactionStatus)

	r.GET("/outbox", outboxHandler.ListOutbox)
	r.GET("/outbox/stats", outboxHandler.GetStats)
	r.POST("/outbox/:id/requeue", outboxHandler.Requeue)

	r.POST("/webhooks/payment", webhookHandler.HandlePaymentWebhook)
	r.GET("/transaction-payments", webhookHandler.ListPayments)
	r.GET("/webhook-logs", webhookHandler.ListLogs)

	r.POST("/availability/update", availHandler.UpdateAvailability)
	r.GET("/availability/:ticket_id", availHandler.GetAvailability)

	r.POST("/transaction", outboxHandler.MockAccountingTransaction)

	r.POST("/demo/race-condition", purchaseHandler.DemoScenario1)
	r.POST("/demo/high-traffic-processing", purchaseHandler.DemoScenario2)
	r.POST("/demo/external-api-integration", outboxHandler.DemoScenario3)
	r.POST("/demo/duplicate-request", webhookHandler.DemoScenario4)
	r.POST("/demo/data-synchronization", availHandler.DemoScenario5)

	srv := &http.Server{
		Addr:    ":" + cfg.AppPort,
		Handler: r,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal("Failed to start HTTP server", zap.Error(err))
		}
	}()

	log.Info("API Server is listening on port: " + cfg.AppPort)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("Shutting down API Server...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("API Server forced to shutdown", zap.Error(err))
	}

	log.Info("API Server exited gracefully")
}
