package handler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/concert-platform/internal/consumer"
	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/pkg/seqgen"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

type AvailabilityHandler struct {
	repo           domain.AvailabilityRepository
	eventPublisher domain.EventPublisher
	seqGen         seqgen.SequenceGenerator
	logger         *zap.Logger
}

func NewAvailabilityHandler(
	repo domain.AvailabilityRepository,
	ep domain.EventPublisher,
	sg seqgen.SequenceGenerator,
	logger *zap.Logger,
) *AvailabilityHandler {
	return &AvailabilityHandler{
		repo:           repo,
		eventPublisher: ep,
		seqGen:         sg,
		logger:         logger,
	}
}

func (h *AvailabilityHandler) GetAvailability(c *gin.Context) {
	ticketIDStr := c.Param("ticket_id")
	ticketID, err := strconv.Atoi(ticketIDStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid ticket ID"})
		return
	}

	avail, err := h.repo.FindByTicketID(c.Request.Context(), ticketID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if avail == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Availability records not found for this ticket"})
		return
	}

	c.JSON(http.StatusOK, avail)
}

func (h *AvailabilityHandler) UpdateAvailability(c *gin.Context) {
	var req struct {
		TicketID int `json:"ticket_id" binding:"required"`
		Quantity int `json:"quantity" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	ctx := c.Request.Context()

	seqKey := fmt.Sprintf("ticket_avail_%d", req.TicketID)
	seq, err := h.seqGen.Next(ctx, seqKey)
	if err != nil {
		h.logger.Error("Failed to generate sequence number", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate sequence"})
		return
	}

	payload := consumer.AvailabilityPayload{
		TicketID:       req.TicketID,
		Quantity:       req.Quantity,
		SequenceNumber: seq,
	}

	payloadBytes, _ := json.Marshal(payload)
	partitionKey := fmt.Sprintf("avail_%d", req.TicketID)

	err = h.eventPublisher.PublishAvailabilityUpdate(ctx, partitionKey, payloadBytes)
	if err != nil {
		h.logger.Error("Failed to publish availability update", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to sync update"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"message":         "Availability sync event published",
		"ticket_id":       req.TicketID,
		"quantity":        req.Quantity,
		"sequence_number": seq,
	})
}

func (h *AvailabilityHandler) DemoScenario5(c *gin.Context) {
	ctx := c.Request.Context()
	ticketID := 3

	seqKey := fmt.Sprintf("ticket_avail_%d", ticketID)
	seq1, err := h.seqGen.Next(ctx, seqKey)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "sequence gen error"})
		return
	}
	seq2, err := h.seqGen.Next(ctx, seqKey)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "sequence gen error"})
		return
	}

	payload1 := consumer.AvailabilityPayload{
		TicketID:       ticketID,
		Quantity:       5,
		SequenceNumber: seq1,
	}
	payloadBytes1, _ := json.Marshal(payload1)

	payload2 := consumer.AvailabilityPayload{
		TicketID:       ticketID,
		Quantity:       2,
		SequenceNumber: seq2,
	}
	payloadBytes2, _ := json.Marshal(payload2)

	partitionKey := fmt.Sprintf("avail_%d", ticketID)

	err = h.eventPublisher.PublishAvailabilityUpdate(ctx, partitionKey, payloadBytes2)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed publishing newer update"})
		return
	}

	time.Sleep(2 * time.Second)

	err = h.eventPublisher.PublishAvailabilityUpdate(ctx, partitionKey, payloadBytes1)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed publishing older update"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"scenario":               "Section 5 - Data Synchronization",
		"ticket_id":              ticketID,
		"sent_first":             fmt.Sprintf("Update #2 (Quantity = 2, Sequence = %d)", seq2),
		"sent_second":            fmt.Sprintf("Update #1 (Quantity = 5, Sequence = %d)", seq1),
		"expected_db_quantity":   2,
		"message":                "Update request yang terbaru (qty=2) terlebih dahulu, dan update (qty=5) kedua gagal, karena sequence number update kedua lebih kecil dari sequence number update pertama",
		"check_availability_url": fmt.Sprintf("/availability/%d", ticketID),
	})
}
