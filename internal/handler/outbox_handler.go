package handler

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/concert-platform/internal/client"
	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/internal/usecase"
	"github.com/gin-gonic/gin"
	"github.com/jmoiron/sqlx"
)

type OutboxHandler struct {
	outboxRepo       domain.OutboxRepository
	purchaseUsecase  usecase.PurchaseUsecase
	accountingClient client.AccountingClient
	db               *sqlx.DB

	mu             sync.Mutex
	failUntil      time.Time
	failureEnabled bool
}

func NewOutboxHandler(
	or domain.OutboxRepository,
	pu usecase.PurchaseUsecase,
	ac client.AccountingClient,
	db *sqlx.DB,
) *OutboxHandler {
	return &OutboxHandler{
		outboxRepo:       or,
		purchaseUsecase:  pu,
		accountingClient: ac,
		db:               db,
	}
}

func (h *OutboxHandler) ListOutbox(c *gin.Context) {
	var list []domain.Outbox

	query := `SELECT id, transaction_id, idempotency_key, payload, status, retry_count, max_retry, next_retry_at, last_error, delivered_at, created_at 
              FROM outbox ORDER BY created_at DESC LIMIT 50`
	err := h.db.SelectContext(c.Request.Context(), &list, query)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, list)
}

func (h *OutboxHandler) GetStats(c *gin.Context) {
	var stats struct {
		Pending   int `db:"pending"`
		Delivered int `db:"delivered"`
		Failed    int `db:"failed"`
	}

	query := `SELECT 
                COUNT(*) FILTER (WHERE status = 'PENDING') as pending,
                COUNT(*) FILTER (WHERE status = 'DELIVERED') as delivered,
                COUNT(*) FILTER (WHERE status = 'FAILED') as failed
              FROM outbox`
	err := h.db.GetContext(c.Request.Context(), &stats, query)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"stats":                 stats,
		"circuit_breaker_state": h.accountingClient.GetBreakerState(),
	})
}

func (h *OutboxHandler) Requeue(c *gin.Context) {
	idStr := c.Param("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid outbox ID"})
		return
	}

	query := `UPDATE outbox SET status = 'PENDING', retry_count = 0, next_retry_at = NOW(), last_error = NULL WHERE id = $1`
	res, err := h.db.ExecContext(c.Request.Context(), query, id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	rows, _ := res.RowsAffected()
	if rows == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "Outbox record not found"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Outbox record successfully re-queued"})
}

func (h *OutboxHandler) MockAccountingTransaction(c *gin.Context) {
	h.mu.Lock()
	isFail := h.failureEnabled && time.Now().Before(h.failUntil)
	h.mu.Unlock()

	if isFail {
		c.JSON(http.StatusInternalServerError, gin.H{
			"status":  "ERROR",
			"message": "Internal Server Error (Simulated Accounting Failure)",
		})
		return
	}

	var req map[string]interface{}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	idempKey := c.GetHeader("Idempotency-Key")

	c.JSON(http.StatusOK, gin.H{
		"status":          "SUCCESS",
		"message":         "Transaction recorded in accounting software",
		"idempotency_key": idempKey,
		"processed_at":    time.Now(),
	})
}

func (h *OutboxHandler) DemoScenario3(c *gin.Context) {
	h.mu.Lock()
	h.failureEnabled = true
	h.failUntil = time.Now().Add(15 * time.Second)
	h.mu.Unlock()

	ctx := c.Request.Context()

	_, _ = h.db.ExecContext(ctx, "UPDATE tickets SET stock = 100 WHERE id = 2")

	var purchaseList []string
	for i := 1; i <= 3; i++ {
		tx, err := h.purchaseUsecase.PurchaseSync(ctx, usecase.PurchaseInput{
			UserID:         fmt.Sprintf("user_sc3_%d", i),
			TicketID:       2,
			Amount:         50000.0,
			IdempotencyKey: fmt.Sprintf("idemp_sc3_%d_%d", i, time.Now().Nanosecond()),
		})
		if err == nil {
			purchaseList = append(purchaseList, tx.ID)
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"scenario":                "Section 3 - External API Integration",
		"message":                 "Accounting software (mock) configured to fail (500) for the next 15 seconds. 3 transactions created and written to Outbox.",
		"triggered_transactions":  purchaseList,
		"circuit_breaker_initial": h.accountingClient.GetBreakerState(),
		"instructions":            "Check /outbox/stats and /outbox repeatedly. You will see the circuit breaker trip to OPEN, and messages will wait. After 15 seconds, they will be processed successfully.",
	})
}
