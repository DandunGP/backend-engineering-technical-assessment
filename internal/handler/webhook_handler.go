package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/internal/repository"
	"github.com/concert-platform/pkg/lock"
	"github.com/concert-platform/pkg/signature"
	"github.com/concert-platform/pkg/utils"
	"github.com/gin-gonic/gin"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type WebhookHandler struct {
	paymentRepo domain.PaymentRepository
	txRepo      domain.TransactionRepository
	txManager   repository.TxManager
	redisClient *redis.Client
	locker      lock.Locker
	db          *sqlx.DB
	secret      string
	logger      *zap.Logger
}

func NewWebhookHandler(
	pr domain.PaymentRepository,
	tr domain.TransactionRepository,
	tm repository.TxManager,
	rdb *redis.Client,
	l lock.Locker,
	db *sqlx.DB,
	secret string,
	logger *zap.Logger,
) *WebhookHandler {
	return &WebhookHandler{
		paymentRepo: pr,
		txRepo:      tr,
		txManager:   tm,
		redisClient: rdb,
		locker:      l,
		db:          db,
		secret:      secret,
		logger:      logger,
	}
}

type WebhookPayload struct {
	EventID          string  `json:"event_id"`
	TransactionID    string  `json:"transaction_id"`
	PaymentReference string  `json:"payment_reference"`
	Amount           float64 `json:"amount"`
	Currency         string  `json:"currency"`
	Status           string  `json:"status"`
}

func (h *WebhookHandler) HandlePaymentWebhook(c *gin.Context) {
	ctx := c.Request.Context()

	bodyBytes, err := io.ReadAll(c.Request.Body)
	if err != nil {
		h.logger.Error("Failed to read webhook body", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "cannot read body"})
		return
	}

	c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))

	sig := c.GetHeader("X-Signature")
	if !signature.VerifyHMAC(bodyBytes, h.secret, sig) {
		h.logger.Warn("Invalid webhook signature", zap.String("signature", sig))
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Invalid signature"})
		return
	}

	var payload WebhookPayload
	if err := json.Unmarshal(bodyBytes, &payload); err != nil {
		h.logger.Error("Failed to unmarshal webhook payload", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}

	eventID := payload.EventID
	h.logger.Info("Received webhook", zap.String("event_id", eventID), zap.String("tx_id", payload.TransactionID))

	seenKey := fmt.Sprintf("webhook:seen:%s", eventID)
	seen, err := h.redisClient.Get(ctx, seenKey).Result()
	if err == nil && seen == "1" {
		h.logger.Info("Seen cache hit, deduplicated sequentially", zap.String("event_id", eventID))
		c.JSON(http.StatusOK, gin.H{"status": "SUCCESS", "message": "Already processed (Seen Cache)"})
		return
	}

	lockKey := fmt.Sprintf("lock:webhook:%s", eventID)
	token, err := h.locker.Acquire(ctx, lockKey, 5*time.Second)
	if err != nil {
		h.logger.Warn("Concurrent duplicate webhook blocked by Redis lock", zap.String("event_id", eventID))
		c.JSON(http.StatusOK, gin.H{"status": "SUCCESS", "message": "Duplicate request in progress"})
		return
	}
	defer func() {
		_, _ = h.locker.Release(ctx, lockKey, token)
	}()

	err = h.txManager.WithTransaction(ctx, func(txCtx context.Context) error {

		ip := c.ClientIP()
		log := &domain.WebhookLog{
			EventID:    eventID,
			RawPayload: string(bodyBytes),
			SourceIP:   ip,
			Action:     "payment_update",
		}
		if err := h.paymentRepo.CreateWebhookLog(txCtx, log); err != nil {
			return fmt.Errorf("failed to create webhook log: %w", err)
		}

		payment := &domain.TransactionPayment{
			EventID:          eventID,
			TransactionID:    payload.TransactionID,
			PaymentReference: payload.PaymentReference,
			Amount:           payload.Amount,
			Currency:         payload.Currency,
			Status:           payload.Status,
		}
		if err := h.paymentRepo.CreatePayment(txCtx, payment); err != nil {

			h.logger.Warn("DB unique constraint hit, deduplicated on DB level", zap.String("event_id", eventID), zap.Error(err))
			return nil
		}

		if payload.Status == "PAID" {
			_ = h.txRepo.UpdateStatus(txCtx, payload.TransactionID, domain.TransactionStatusSuccess)
		}

		return nil
	})

	if err != nil {
		h.logger.Error("Failed to process webhook transaction", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal processing error"})
		return
	}

	err = h.redisClient.Set(ctx, seenKey, "1", 24*time.Hour).Err()
	if err != nil {
		h.logger.Error("Failed to set seen cache in Redis", zap.Error(err))
	}

	c.JSON(http.StatusOK, gin.H{"status": "SUCCESS", "message": "Webhook processed successfully"})
}

func (h *WebhookHandler) ListPayments(c *gin.Context) {
	payments, err := h.paymentRepo.GetPayments(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, payments)
}

func (h *WebhookHandler) ListLogs(c *gin.Context) {
	logs, err := h.paymentRepo.GetWebhookLogs(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, logs)
}

func (h *WebhookHandler) DemoScenario4(c *gin.Context) {
	ctx := c.Request.Context()

	txID := utils.GenerateID("tx_sc4")
	_, err := h.db.ExecContext(ctx, `
		INSERT INTO transactions (id, idempotency_key, user_id, ticket_id, amount, status, created_at, updated_at)
		VALUES ($1, $2, 'user_sc4', 2, 50000.0, 'PENDING', NOW(), NOW())`,
		txID, utils.GenerateID("idemp_sc4"))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to seed transaction: " + err.Error()})
		return
	}

	eventID := utils.GenerateID("evt_sc4")
	payload := WebhookPayload{
		EventID:          eventID,
		TransactionID:    txID,
		PaymentReference: "pay_ref_sc4_xyz",
		Amount:           50000.0,
		Currency:         "IDR",
		Status:           "PAID",
	}

	payloadBytes, _ := json.Marshal(payload)
	sig := signature.GenerateHMAC(payloadBytes, h.secret)

	var wg sync.WaitGroup
	resultsChan := make(chan string, 3)

	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			req, _ := http.NewRequest("POST", "/webhooks/payment", bytes.NewBuffer(payloadBytes))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Signature", sig)

			w := gin.New()
			w.POST("/webhooks/payment", h.HandlePaymentWebhook)

			rec := httptest.NewRecorder()
			w.ServeHTTP(rec, req)

			resultsChan <- fmt.Sprintf("Request %d finished: Code %d, Body %s", workerID, rec.Code, rec.Body.String())
		}(i)
	}

	wg.Wait()
	close(resultsChan)

	var reports []string
	for res := range resultsChan {
		reports = append(reports, res)
	}

	var paymentsCount int
	var logsCount int
	_ = h.db.GetContext(ctx, &paymentsCount, "SELECT COUNT(*) FROM transaction_payment WHERE event_id = $1", eventID)
	_ = h.db.GetContext(ctx, &logsCount, "SELECT COUNT(*) FROM webhook_log WHERE event_id = $1", eventID)

	c.JSON(http.StatusOK, gin.H{
		"scenario":                  "Section 4 - Duplicate Request",
		"event_id":                  eventID,
		"transaction_id":            txID,
		"concurrent_calls":          3,
		"records_saved_in_payments": paymentsCount,
		"records_saved_in_logs":     logsCount,
		"detailed_responses":        reports,
		"message":                   "Check webhook logs and payment status. Only one record is inserted into transaction_payment despite 3 parallel hits.",
		"check_payments_url":        "/transaction-payments",
		"check_logs_url":            "/webhook-logs",
	})
}
