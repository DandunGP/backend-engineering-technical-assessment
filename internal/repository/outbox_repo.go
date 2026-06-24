package repository

import (
	"context"

	"github.com/concert-platform/internal/domain"
	"github.com/jmoiron/sqlx"
)

type outboxRepository struct {
	db *sqlx.DB
}

func NewOutboxRepository(db *sqlx.DB) domain.OutboxRepository {
	return &outboxRepository{db: db}
}

func (r *outboxRepository) Create(ctx context.Context, outbox *domain.Outbox) error {
	query := `INSERT INTO outbox (transaction_id, idempotency_key, payload, status, retry_count, max_retry, next_retry_at, created_at) 
              VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())`
	_, err := GetQueryer(ctx, r.db).ExecContext(ctx, query, outbox.TransactionID, outbox.IdempotencyKey, outbox.Payload, outbox.Status, outbox.RetryCount, outbox.MaxRetry, outbox.NextRetryAt)
	return err
}

func (r *outboxRepository) GetPending(ctx context.Context, limit int) ([]domain.Outbox, error) {
	var list []domain.Outbox
	query := `SELECT id, transaction_id, idempotency_key, payload, status, retry_count, max_retry, next_retry_at, last_error, delivered_at, created_at 
              FROM outbox 
              WHERE status IN ('PENDING', 'FAILED') AND retry_count < max_retry AND next_retry_at <= NOW()
              ORDER BY created_at ASC LIMIT $1`
	err := GetQueryer(ctx, r.db).SelectContext(ctx, &list, query, limit)
	if err != nil {
		return nil, err
	}
	return list, nil
}

func (r *outboxRepository) Update(ctx context.Context, outbox *domain.Outbox) error {
	query := `UPDATE outbox 
              SET status = $1, retry_count = $2, next_retry_at = $3, last_error = $4, delivered_at = $5 
              WHERE id = $6`
	_, err := GetQueryer(ctx, r.db).ExecContext(ctx, query, outbox.Status, outbox.RetryCount, outbox.NextRetryAt, outbox.LastError, outbox.DeliveredAt, outbox.ID)
	return err
}
