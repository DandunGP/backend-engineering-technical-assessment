package handler

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/internal/usecase"
	"github.com/gin-gonic/gin"
	"github.com/jmoiron/sqlx"
)

type PurchaseHandler struct {
	usecase    usecase.PurchaseUsecase
	ticketRepo domain.TicketRepository
	db         *sqlx.DB
}

func NewPurchaseHandler(u usecase.PurchaseUsecase, tr domain.TicketRepository, db *sqlx.DB) *PurchaseHandler {
	return &PurchaseHandler{
		usecase:    u,
		ticketRepo: tr,
		db:         db,
	}
}

func (h *PurchaseHandler) ListTickets(c *gin.Context) {
	tickets, err := h.ticketRepo.FindAll(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, tickets)
}

func (h *PurchaseHandler) GetTicket(c *gin.Context) {
	idStr := c.Param("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid ticket ID"})
		return
	}

	ticket, err := h.ticketRepo.FindByID(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if ticket == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Ticket not found"})
		return
	}

	c.JSON(http.StatusOK, ticket)
}

func (h *PurchaseHandler) PurchaseSync(c *gin.Context) {
	idStr := c.Param("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid ticket ID"})
		return
	}

	var req struct {
		UserID         string  `json:"user_id" binding:"required"`
		Amount         float64 `json:"amount" binding:"required"`
		IdempotencyKey string  `json:"idempotency_key"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx, err := h.usecase.PurchaseSync(c.Request.Context(), usecase.PurchaseInput{
		UserID:         req.UserID,
		TicketID:       id,
		Amount:         req.Amount,
		IdempotencyKey: req.IdempotencyKey,
	})
	if err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, tx)
}

func (h *PurchaseHandler) PurchaseAsync(c *gin.Context) {
	idStr := c.Param("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid ticket ID"})
		return
	}

	var req struct {
		UserID         string  `json:"user_id" binding:"required"`
		Amount         float64 `json:"amount" binding:"required"`
		IdempotencyKey string  `json:"idempotency_key"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	txID, err := h.usecase.PurchaseAsync(c.Request.Context(), usecase.PurchaseInput{
		UserID:         req.UserID,
		TicketID:       id,
		Amount:         req.Amount,
		IdempotencyKey: req.IdempotencyKey,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"transaction_id": txID,
		"status":         "PENDING",
		"message":        "Purchase request queued successfully",
	})
}

func (h *PurchaseHandler) GetTransactionStatus(c *gin.Context) {
	txID := c.Param("id")
	tx, err := h.usecase.GetTransactionStatus(c.Request.Context(), txID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, tx)
}

func (h *PurchaseHandler) DemoScenario1(c *gin.Context) {
	ctx := c.Request.Context()

	_, err := h.db.ExecContext(ctx, "UPDATE tickets SET stock = 1, version = 0 WHERE id = 1")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to reset ticket stock: " + err.Error()})
		return
	}

	_, _ = h.db.ExecContext(ctx, "DELETE FROM transactions WHERE ticket_id = 1")

	var wg sync.WaitGroup
	resultsChan := make(chan string, 10)

	for i := 1; i <= 10; i++ {
		wg.Add(1)
		go func(userID int) {
			defer wg.Done()

			time.Sleep(time.Duration(userID*5) * time.Millisecond)

			tx, err := h.usecase.PurchaseSync(context.Background(), usecase.PurchaseInput{
				UserID:         fmt.Sprintf("user_%d", userID),
				TicketID:       1,
				Amount:         100000.0,
				IdempotencyKey: fmt.Sprintf("idemp_sc1_%d", userID),
			})

			if err != nil {
				resultsChan <- fmt.Sprintf("User %d failed: %v", userID, err)
			} else {
				resultsChan <- fmt.Sprintf("User %d SUCCEEDED! Transaction ID: %s", userID, tx.ID)
			}
		}(i)
	}

	wg.Wait()
	close(resultsChan)

	var reports []string
	successCount := 0
	failCount := 0
	for res := range resultsChan {
		reports = append(reports, res)
		if strings.Contains(res, "SUCCEEDED") {
			successCount++
		} else {
			failCount++
		}
	}

	ticket, _ := h.ticketRepo.FindByID(ctx, 1)

	c.JSON(http.StatusOK, gin.H{
		"scenario":            "Section 1 - Race Condition",
		"initial_stock":       1,
		"concurrency_level":   10,
		"success_count":       successCount,
		"failed_count":        failCount,
		"final_stock_in_db":   ticket.Stock,
		"final_version_in_db": ticket.Version,
		"detailed_results":    reports,
	})
}

func (h *PurchaseHandler) DemoScenario2(c *gin.Context) {
	ctx := c.Request.Context()

	_, err := h.db.ExecContext(ctx, "UPDATE tickets SET stock = 10000, version = 0 WHERE id = 2")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to reset ticket stock: " + err.Error()})
		return
	}
	_, _ = h.db.ExecContext(ctx, "DELETE FROM transactions WHERE ticket_id = 2")

	count := 10000
	go func() {
		bgCtx := context.Background()
		var wg sync.WaitGroup
		sem := make(chan struct{}, 100)

		for i := 1; i <= count; i++ {
			wg.Add(1)
			sem <- struct{}{}
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()

				_, _ = h.usecase.PurchaseAsync(bgCtx, usecase.PurchaseInput{
					UserID:         fmt.Sprintf("user_flood_%d", idx),
					TicketID:       2,
					Amount:         50000.0,
					IdempotencyKey: fmt.Sprintf("idemp_sc2_%d", idx),
				})
			}(i)
		}
		wg.Wait()
	}()

	c.JSON(http.StatusOK, gin.H{
		"scenario":          "Section 2 - High Traffic Processing",
		"message":           fmt.Sprintf("Started flooding %d purchase requests to Kafka. Monitor consumer console / check ticket stock in a few seconds.", count),
		"ticket_id":         2,
		"target_throughput": "10,000 requests in queue",
	})
}
