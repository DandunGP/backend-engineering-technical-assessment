package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/concert-platform/internal/domain"
	"github.com/jmoiron/sqlx"
)

type transactionRepository struct {
	db *sqlx.DB
}

func NewTransactionRepository(db *sqlx.DB) domain.TransactionRepository {
	return &transactionRepository{db: db}
}

func (r *transactionRepository) Create(ctx context.Context, tx *domain.Transaction) error {
	query := `INSERT INTO transactions (id, idempotency_key, user_id, ticket_id, amount, status, created_at, updated_at) 
              VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())`
	_, err := GetQueryer(ctx, r.db).ExecContext(ctx, query, tx.ID, tx.IdempotencyKey, tx.UserID, tx.TicketID, tx.Amount, tx.Status)
	return err
}

func (r *transactionRepository) FindByID(ctx context.Context, id string) (*domain.Transaction, error) {
	var tx domain.Transaction
	query := `SELECT id, idempotency_key, user_id, ticket_id, amount, status, created_at, updated_at FROM transactions WHERE id = $1`
	err := GetQueryer(ctx, r.db).GetContext(ctx, &tx, query, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &tx, nil
}

func (r *transactionRepository) UpdateStatus(ctx context.Context, id string, status domain.TransactionStatus) error {
	query := `UPDATE transactions SET status = $1, updated_at = NOW() WHERE id = $2`
	_, err := GetQueryer(ctx, r.db).ExecContext(ctx, query, status, id)
	return err
}
