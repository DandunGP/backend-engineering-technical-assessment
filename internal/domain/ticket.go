package domain

import (
	"context"
	"time"
)

type Ticket struct {
	ID        int       `db:"id" json:"id"`
	Name      string    `db:"name" json:"name"`
	Stock     int       `db:"stock" json:"stock"`
	Version   int       `db:"version" json:"version"`
	CreatedAt time.Time `db:"created_at" json:"created_at"`
	UpdatedAt time.Time `db:"updated_at" json:"updated_at"`
}

type TicketRepository interface {
	FindByID(ctx context.Context, id int) (*Ticket, error)
	FindAll(ctx context.Context) ([]Ticket, error)
	UpdateWithOptimisticLock(ctx context.Context, ticket *Ticket) (bool, error)
}
