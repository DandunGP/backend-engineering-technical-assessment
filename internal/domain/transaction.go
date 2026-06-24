package domain

import (
	"context"
	"time"
)

type TransactionStatus string

const (
	TransactionStatusPending TransactionStatus = "PENDING"
	TransactionStatusSuccess TransactionStatus = "SUCCESS"
	TransactionStatusFailed  TransactionStatus = "FAILED"
)

type Transaction struct {
	ID             string            `db:"id" json:"id"`
	IdempotencyKey string            `db:"idempotency_key" json:"idempotency_key"`
	UserID         string            `db:"user_id" json:"user_id"`
	TicketID       int               `db:"ticket_id" json:"ticket_id"`
	Amount         float64           `db:"amount" json:"amount"`
	Status         TransactionStatus `db:"status" json:"status"`
	CreatedAt      time.Time         `db:"created_at" json:"created_at"`
	UpdatedAt      time.Time         `db:"updated_at" json:"updated_at"`
}

type TransactionRepository interface {
	Create(ctx context.Context, tx *Transaction) error
	FindByID(ctx context.Context, id string) (*Transaction, error)
	UpdateStatus(ctx context.Context, id string, status TransactionStatus) error
}
