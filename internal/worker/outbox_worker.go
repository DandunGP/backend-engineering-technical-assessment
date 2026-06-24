package worker

import (
	"context"
	"time"

	"github.com/concert-platform/internal/client"
	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/pkg/backoff"
	"go.uber.org/zap"
)

type OutboxWorker struct {
	repo             domain.OutboxRepository
	accountingClient client.AccountingClient
	backoff          *backoff.Backoff
	logger           *zap.Logger
	pollInterval     time.Duration
}

func NewOutboxWorker(
	repo domain.OutboxRepository,
	accountingClient client.AccountingClient,
	logger *zap.Logger,
) *OutboxWorker {
	return &OutboxWorker{
		repo:             repo,
		accountingClient: accountingClient,
		backoff:          backoff.NewBackoff(1*time.Second, 30*time.Second),
		logger:           logger,
		pollInterval:     2 * time.Second,
	}
}

func (w *OutboxWorker) Start(ctx context.Context) {
	w.logger.Info("Starting Outbox Polling Worker...")
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("Stopping Outbox Polling Worker...")
			return
		case <-ticker.C:
			w.processPendingOutbox(ctx)
		}
	}
}

func (w *OutboxWorker) processPendingOutbox(ctx context.Context) {

	list, err := w.repo.GetPending(ctx, 10)
	if err != nil {
		w.logger.Error("Failed to fetch pending outbox events", zap.Error(err))
		return
	}

	for _, item := range list {
		w.logger.Info("Processing outbox entry", zap.Int("id", item.ID), zap.String("tx_id", item.TransactionID))

		err := w.accountingClient.SendTransaction(ctx, item.TransactionID, item.IdempotencyKey, item.Payload)
		now := time.Now()

		if err != nil {
			item.RetryCount++
			errMsg := err.Error()
			item.LastError = &errMsg

			if item.RetryCount >= item.MaxRetry {
				item.Status = domain.OutboxStatusFailed
				w.logger.Error("Outbox entry exceeded max retries, moved to DLQ status", zap.Int("id", item.ID), zap.Error(err))
			} else {
				delay := w.backoff.Duration(item.RetryCount)
				item.NextRetryAt = now.Add(delay)
				w.logger.Warn("Failed to send outbox entry, scheduled retry", zap.Int("id", item.ID), zap.Duration("delay", delay), zap.Error(err))
			}
		} else {
			item.Status = domain.OutboxStatusDelivered
			item.DeliveredAt = &now
			w.logger.Info("Successfully delivered outbox entry to accounting", zap.Int("id", item.ID))
		}

		if err := w.repo.Update(ctx, &item); err != nil {
			w.logger.Error("Failed to update outbox record status in database", zap.Int("id", item.ID), zap.Error(err))
		}
	}
}
