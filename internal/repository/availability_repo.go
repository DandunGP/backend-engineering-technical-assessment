package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/concert-platform/internal/domain"
	"github.com/jmoiron/sqlx"
)

type availabilityRepository struct {
	db *sqlx.DB
}

func NewAvailabilityRepository(db *sqlx.DB) domain.AvailabilityRepository {
	return &availabilityRepository{db: db}
}

func (r *availabilityRepository) Upsert(ctx context.Context, avail *domain.TicketAvailability) (bool, error) {

	query := `INSERT INTO ticket_availability (ticket_id, quantity, sequence_number, created_at, updated_at)
              VALUES ($1, $2, $3, NOW(), NOW())
              ON CONFLICT (ticket_id) DO UPDATE 
              SET quantity = EXCLUDED.quantity, 
                  sequence_number = EXCLUDED.sequence_number, 
                  updated_at = NOW()
              WHERE ticket_availability.sequence_number < EXCLUDED.sequence_number`

	res, err := r.db.ExecContext(ctx, query, avail.TicketID, avail.Quantity, avail.SequenceNumber)
	if err != nil {
		return false, err
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}

	return rowsAffected > 0, nil
}

func (r *availabilityRepository) FindByTicketID(ctx context.Context, ticketID int) (*domain.TicketAvailability, error) {
	var avail domain.TicketAvailability
	query := `SELECT ticket_id, quantity, sequence_number, created_at, updated_at 
              FROM ticket_availability WHERE ticket_id = $1`
	err := r.db.GetContext(ctx, &avail, query, ticketID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &avail, nil
}
