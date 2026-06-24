package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/concert-platform/internal/domain"
	"github.com/jmoiron/sqlx"
)

type ticketRepository struct {
	db *sqlx.DB
}

func NewTicketRepository(db *sqlx.DB) domain.TicketRepository {
	return &ticketRepository{db: db}
}

func (r *ticketRepository) FindByID(ctx context.Context, id int) (*domain.Ticket, error) {
	var ticket domain.Ticket
	query := `SELECT id, name, stock, version, created_at, updated_at FROM tickets WHERE id = $1`
	err := GetQueryer(ctx, r.db).GetContext(ctx, &ticket, query, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &ticket, nil
}

func (r *ticketRepository) FindAll(ctx context.Context) ([]domain.Ticket, error) {
	var tickets []domain.Ticket
	query := `SELECT id, name, stock, version, created_at, updated_at FROM tickets ORDER BY id`
	err := GetQueryer(ctx, r.db).SelectContext(ctx, &tickets, query)
	if err != nil {
		return nil, err
	}
	return tickets, nil
}

func (r *ticketRepository) UpdateWithOptimisticLock(ctx context.Context, ticket *domain.Ticket) (bool, error) {
	query := `UPDATE tickets SET stock = $1, version = version + 1, updated_at = NOW() 
              WHERE id = $2 AND version = $3`
	res, err := GetQueryer(ctx, r.db).ExecContext(ctx, query, ticket.Stock, ticket.ID, ticket.Version)
	if err != nil {
		return false, err
	}
	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return rowsAffected > 0, nil
}
