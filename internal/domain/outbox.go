package domain

import (
	"context"
	"time"
)

type OutboxStatus string

const (
	OutboxStatusPending    OutboxStatus = "PENDING"
	OutboxStatusProcessing OutboxStatus = "PROCESSING"
	OutboxStatusDelivered  OutboxStatus = "DELIVERED"
	OutboxStatusFailed     OutboxStatus = "FAILED"
)

type Outbox struct {
	ID             int          `db:"id" json:"id"`
	TransactionID  string       `db:"transaction_id" json:"transaction_id"`
	IdempotencyKey string       `db:"idempotency_key" json:"idempotency_key"`
	Payload        string       `db:"payload" json:"payload"`
	Status         OutboxStatus `db:"status" json:"status"`
	RetryCount     int          `db:"retry_count" json:"retry_count"`
	MaxRetry       int          `db:"max_retry" json:"max_retry"`
	NextRetryAt    time.Time    `db:"next_retry_at" json:"next_retry_at"`
	LastError      *string      `db:"last_error" json:"last_error"`
	DeliveredAt    *time.Time   `db:"delivered_at" json:"delivered_at"`
	CreatedAt      time.Time    `db:"created_at" json:"created_at"`
}

type OutboxRepository interface {
	Create(ctx context.Context, outbox *Outbox) error
	GetPending(ctx context.Context, limit int) ([]Outbox, error)
	Update(ctx context.Context, outbox *Outbox) error
}
