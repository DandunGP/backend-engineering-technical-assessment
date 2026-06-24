package domain

import (
	"context"
	"time"
)

type TransactionPayment struct {
	ID               int       `db:"id" json:"id"`
	EventID          string    `db:"event_id" json:"event_id"`
	TransactionID    string    `db:"transaction_id" json:"transaction_id"`
	PaymentReference string    `db:"payment_reference" json:"payment_reference"`
	Amount           float64   `db:"amount" json:"amount"`
	Currency         string    `db:"currency" json:"currency"`
	Status           string    `db:"status" json:"status"`
	ReceivedAt       time.Time `db:"received_at" json:"received_at"`
	CreatedAt        time.Time `db:"created_at" json:"created_at"`
}

type WebhookLog struct {
	ID         int       `db:"id" json:"id"`
	EventID    string    `db:"event_id" json:"event_id"`
	RawPayload string    `db:"raw_payload" json:"raw_payload"`
	SourceIP   string    `db:"source_ip" json:"source_ip"`
	Action     string    `db:"action" json:"action"`
	CreatedAt  time.Time `db:"created_at" json:"created_at"`
}

type PaymentRepository interface {
	CreatePayment(ctx context.Context, payment *TransactionPayment) error
	CreateWebhookLog(ctx context.Context, log *WebhookLog) error
	GetPayments(ctx context.Context) ([]TransactionPayment, error)
	GetWebhookLogs(ctx context.Context) ([]WebhookLog, error)
}
