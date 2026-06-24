package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/internal/repository"
	"github.com/concert-platform/pkg/lock"
	"github.com/concert-platform/pkg/utils"
	"go.uber.org/zap"
)

type PurchaseInput struct {
	IdempotencyKey string  `json:"idempotency_key"`
	UserID         string  `json:"user_id"`
	TicketID       int     `json:"ticket_id"`
	Amount         float64 `json:"amount"`
}

type PurchaseUsecase interface {
	PurchaseSync(ctx context.Context, input PurchaseInput) (*domain.Transaction, error)
	PurchaseAsync(ctx context.Context, input PurchaseInput) (string, error)
	GetTransactionStatus(ctx context.Context, txID string) (*domain.Transaction, error)
}

type purchaseUsecase struct {
	ticketRepo     domain.TicketRepository
	txRepo         domain.TransactionRepository
	outboxRepo     domain.OutboxRepository
	txManager      repository.TxManager
	locker         lock.Locker
	eventPublisher domain.EventPublisher
	logger         *zap.Logger
}

func NewPurchaseUsecase(
	ticketRepo domain.TicketRepository,
	txRepo domain.TransactionRepository,
	outboxRepo domain.OutboxRepository,
	txManager repository.TxManager,
	locker lock.Locker,
	eventPublisher domain.EventPublisher,
	logger *zap.Logger,
) PurchaseUsecase {
	return &purchaseUsecase{
		ticketRepo:     ticketRepo,
		txRepo:         txRepo,
		outboxRepo:     outboxRepo,
		txManager:      txManager,
		locker:         locker,
		eventPublisher: eventPublisher,
		logger:         logger,
	}
}

func (u *purchaseUsecase) PurchaseSync(ctx context.Context, input PurchaseInput) (*domain.Transaction, error) {

	lockKey := fmt.Sprintf("lock:ticket:%d", input.TicketID)
	token, err := u.locker.Acquire(ctx, lockKey, 5*time.Second)
	if err != nil {
		u.logger.Warn("Failed to acquire Redis lock", zap.Int("ticket_id", input.TicketID), zap.Error(err))
		return nil, fmt.Errorf("ticket is temporarily locked, please try again: %w", err)
	}
	defer func() {
		_, _ = u.locker.Release(ctx, lockKey, token)
	}()

	var finalTx *domain.Transaction

	err = u.txManager.WithTransaction(ctx, func(txCtx context.Context) error {

		ticket, err := u.ticketRepo.FindByID(txCtx, input.TicketID)
		if err != nil {
			return fmt.Errorf("failed to find ticket: %w", err)
		}
		if ticket == nil {
			return errors.New("ticket not found")
		}

		if ticket.Stock <= 0 {
			return errors.New("ticket is sold out")
		}

		ticket.Stock--

		ok, err := u.ticketRepo.UpdateWithOptimisticLock(txCtx, ticket)
		if err != nil {
			return fmt.Errorf("failed to update ticket stock: %w", err)
		}
		if !ok {
			return errors.New("race condition detected: ticket version mismatch, please retry")
		}

		txID := utils.GenerateID("tx")
		idempotencyKey := input.IdempotencyKey
		if idempotencyKey == "" {
			idempotencyKey = utils.GenerateID("idemp")
		}

		tx := &domain.Transaction{
			ID:             txID,
			IdempotencyKey: idempotencyKey,
			UserID:         input.UserID,
			TicketID:       input.TicketID,
			Amount:         input.Amount,
			Status:         domain.TransactionStatusSuccess,
		}

		if err := u.txRepo.Create(txCtx, tx); err != nil {
			return fmt.Errorf("failed to create transaction: %w", err)
		}

		outboxPayload, err := json.Marshal(tx)
		if err != nil {
			return fmt.Errorf("failed to marshal outbox payload: %w", err)
		}

		outbox := &domain.Outbox{
			TransactionID:  tx.ID,
			IdempotencyKey: tx.IdempotencyKey,
			Payload:        string(outboxPayload),
			Status:         domain.OutboxStatusPending,
			RetryCount:     0,
			MaxRetry:       5,
			NextRetryAt:    time.Now(),
		}

		if err := u.outboxRepo.Create(txCtx, outbox); err != nil {
			return fmt.Errorf("failed to write transactional outbox: %w", err)
		}

		finalTx = tx
		return nil
	})

	if err != nil {
		return nil, err
	}

	return finalTx, nil
}

func (u *purchaseUsecase) PurchaseAsync(ctx context.Context, input PurchaseInput) (string, error) {
	txID := utils.GenerateID("tx")
	idempotencyKey := input.IdempotencyKey
	if idempotencyKey == "" {
		idempotencyKey = utils.GenerateID("idemp")
	}

	payloadMap := map[string]interface{}{
		"id":              txID,
		"idempotency_key": idempotencyKey,
		"user_id":         input.UserID,
		"ticket_id":       input.TicketID,
		"amount":          input.Amount,
	}

	payloadBytes, err := json.Marshal(payloadMap)
	if err != nil {
		return "", fmt.Errorf("failed to marshal purchase event: %w", err)
	}

	partitionKey := fmt.Sprintf("ticket_%d", input.TicketID)
	err = u.eventPublisher.PublishPurchaseRequest(ctx, partitionKey, payloadBytes)
	if err != nil {
		u.logger.Error("Failed to publish purchase event to Kafka", zap.Error(err))
		return "", fmt.Errorf("failed to queue purchase transaction: %w", err)
	}

	return txID, nil
}

func (u *purchaseUsecase) GetTransactionStatus(ctx context.Context, txID string) (*domain.Transaction, error) {
	tx, err := u.txRepo.FindByID(ctx, txID)
	if err != nil {
		return nil, err
	}
	if tx == nil {

		return &domain.Transaction{
			ID:     txID,
			Status: domain.TransactionStatusPending,
		}, nil
	}
	return tx, nil
}
