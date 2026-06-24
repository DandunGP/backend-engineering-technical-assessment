package consumer

import (
	"context"
	"encoding/json"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type AvailabilityPayload struct {
	TicketID       int   `json:"ticket_id"`
	Quantity       int   `json:"quantity"`
	SequenceNumber int64 `json:"sequence_number"`
}

type AvailabilityConsumer struct {
	reader *kafka.Reader
	repo   domain.AvailabilityRepository
	logger *zap.Logger
}

func NewAvailabilityConsumer(
	brokers []string,
	repo domain.AvailabilityRepository,
	logger *zap.Logger,
) *AvailabilityConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        "availability-sync-group",
		Topic:          "availability-sync",
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 1 * time.Second,
	})

	return &AvailabilityConsumer{
		reader: reader,
		repo:   repo,
		logger: logger,
	}
}

func (c *AvailabilityConsumer) Start(ctx context.Context) {
	c.logger.Info("Starting Availability Sync Kafka Consumer...")

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
				msg, err := c.reader.ReadMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.logger.Error("Failed to read availability message", zap.Error(err))
					time.Sleep(1 * time.Second)
					continue
				}

				var payload AvailabilityPayload
				if err := json.Unmarshal(msg.Value, &payload); err != nil {
					c.logger.Error("Failed to unmarshal availability payload", zap.Error(err))
					continue
				}

				c.logger.Info("Received availability event",
					zap.Int("ticket_id", payload.TicketID),
					zap.Int("quantity", payload.Quantity),
					zap.Int64("sequence", payload.SequenceNumber),
				)

				avail := &domain.TicketAvailability{
					TicketID:       payload.TicketID,
					Quantity:       payload.Quantity,
					SequenceNumber: payload.SequenceNumber,
				}

				updated, err := c.repo.Upsert(ctx, avail)
				if err != nil {
					c.logger.Error("Failed to upsert ticket availability", zap.Error(err))
					continue
				}

				if updated {
					c.logger.Info("Successfully updated availability in database",
						zap.Int("ticket_id", payload.TicketID),
						zap.Int("qty", payload.Quantity),
						zap.Int64("seq", payload.SequenceNumber),
					)
				} else {
					c.logger.Warn("Discarded stale availability update (out-of-order)",
						zap.Int("ticket_id", payload.TicketID),
						zap.Int("qty", payload.Quantity),
						zap.Int64("seq", payload.SequenceNumber),
					)
				}
			}
		}
	}()
}

func (c *AvailabilityConsumer) Close() {
	_ = c.reader.Close()
}
