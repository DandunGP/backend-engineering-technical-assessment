package domain

import (
	"context"
	"time"
)

type TicketAvailability struct {
	TicketID       int       `db:"ticket_id" json:"ticket_id"`
	Quantity       int       `db:"quantity" json:"quantity"`
	SequenceNumber int64     `db:"sequence_number" json:"sequence_number"`
	CreatedAt      time.Time `db:"created_at" json:"created_at"`
	UpdatedAt      time.Time `db:"updated_at" json:"updated_at"`
}

type AvailabilityRepository interface {
	Upsert(ctx context.Context, avail *TicketAvailability) (bool, error)
	FindByTicketID(ctx context.Context, ticketID int) (*TicketAvailability, error)
}
