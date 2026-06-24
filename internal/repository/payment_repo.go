package repository

import (
	"context"

	"github.com/concert-platform/internal/domain"
	"github.com/jmoiron/sqlx"
)

type paymentRepository struct {
	db *sqlx.DB
}

func NewPaymentRepository(db *sqlx.DB) domain.PaymentRepository {
	return &paymentRepository{db: db}
}

func (r *paymentRepository) CreatePayment(ctx context.Context, p *domain.TransactionPayment) error {
	query := `INSERT INTO transaction_payment (event_id, transaction_id, payment_reference, amount, currency, status, received_at, created_at) 
              VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())`
	_, err := r.db.ExecContext(ctx, query, p.EventID, p.TransactionID, p.PaymentReference, p.Amount, p.Currency, p.Status)
	return err
}

func (r *paymentRepository) CreateWebhookLog(ctx context.Context, l *domain.WebhookLog) error {
	query := `INSERT INTO webhook_log (event_id, raw_payload, source_ip, action, created_at) 
              VALUES ($1, $2, $3, $4, NOW())`
	_, err := r.db.ExecContext(ctx, query, l.EventID, l.RawPayload, l.SourceIP, l.Action)
	return err
}

func (r *paymentRepository) GetPayments(ctx context.Context) ([]domain.TransactionPayment, error) {
	var list []domain.TransactionPayment
	query := `SELECT id, event_id, transaction_id, payment_reference, amount, currency, status, received_at, created_at 
              FROM transaction_payment ORDER BY created_at DESC`
	err := r.db.SelectContext(ctx, &list, query)
	if err != nil {
		return nil, err
	}
	return list, nil
}

func (r *paymentRepository) GetWebhookLogs(ctx context.Context) ([]domain.WebhookLog, error) {
	var list []domain.WebhookLog
	query := `SELECT id, event_id, raw_payload, source_ip, action, created_at 
              FROM webhook_log ORDER BY created_at DESC`
	err := r.db.SelectContext(ctx, &list, query)
	if err != nil {
		return nil, err
	}
	return list, nil
}
