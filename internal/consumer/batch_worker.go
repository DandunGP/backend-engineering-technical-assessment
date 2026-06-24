package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/concert-platform/internal/repository"
	"github.com/jmoiron/sqlx"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type PurchaseEvent struct {
	ID             string  `json:"id"`
	IdempotencyKey string  `json:"idempotency_key"`
	UserID         string  `json:"user_id"`
	TicketID       int     `json:"ticket_id"`
	Amount         float64 `json:"amount"`
}

type BatchConsumer struct {
	reader    *kafka.Reader
	db        *sqlx.DB
	txManager repository.TxManager
	logger    *zap.Logger
	batchSize int
	timeout   time.Duration
}

func NewBatchConsumer(
	brokers []string,
	db *sqlx.DB,
	txManager repository.TxManager,
	logger *zap.Logger,
) *BatchConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        "purchase-processor-group",
		Topic:          "purchase-requests",
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})

	return &BatchConsumer{
		reader:    reader,
		db:        db,
		txManager: txManager,
		logger:    logger,
		batchSize: 500,
		timeout:   100 * time.Millisecond,
	}
}

func (c *BatchConsumer) Start(ctx context.Context) {
	c.logger.Info("Starting Kafka Batch Consumer...")

	msgChan := make(chan kafka.Message, c.batchSize*2)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
				msg, err := c.reader.FetchMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.logger.Error("Failed to fetch message from Kafka", zap.Error(err))
					time.Sleep(1 * time.Second)
					continue
				}
				msgChan <- msg
			}
		}
	}()

	go func() {
		var batch []kafka.Message
		ticker := time.NewTicker(c.timeout)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():

				if len(batch) > 0 {
					c.processBatch(context.Background(), batch)
				}
				return

			case msg := <-msgChan:
				batch = append(batch, msg)
				if len(batch) >= c.batchSize {
					c.processBatch(ctx, batch)
					batch = nil
					ticker.Reset(c.timeout)
				}

			case <-ticker.C:
				if len(batch) > 0 {
					c.processBatch(ctx, batch)
					batch = nil
				}
			}
		}
	}()
}

func (c *BatchConsumer) processBatch(ctx context.Context, messages []kafka.Message) {
	startTime := time.Now()
	c.logger.Info("Processing batch of messages", zap.Int("batch_size", len(messages)))

	events := make([]PurchaseEvent, 0, len(messages))
	validMessages := make([]kafka.Message, 0, len(messages))

	for _, msg := range messages {
		var event PurchaseEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			c.logger.Error("Failed to unmarshal purchase event, discarding", zap.Error(err))

			validMessages = append(validMessages, msg)
			continue
		}
		events = append(events, event)
		validMessages = append(validMessages, msg)
	}

	if len(events) == 0 {

		c.commitOffsets(ctx, validMessages)
		return
	}

	ticketIDsMap := make(map[int]bool)
	for _, event := range events {
		ticketIDsMap[event.TicketID] = true
	}

	err := c.txManager.WithTransaction(ctx, func(txCtx context.Context) error {

		ticketsMap := make(map[int]*domain.Ticket)
		for tid := range ticketIDsMap {
			var ticket domain.Ticket

			query := `SELECT id, name, stock, version FROM tickets WHERE id = $1 FOR UPDATE`
			err := repository.GetQueryer(txCtx, c.db).GetContext(txCtx, &ticket, query, tid)
			if err != nil {
				return fmt.Errorf("failed to lock ticket %d: %w", tid, err)
			}
			ticketsMap[tid] = &ticket
		}

		type processedTx struct {
			tx        domain.Transaction
			outbox    *domain.Outbox
			success   bool
			stockLeft int
		}

		processed := make([]processedTx, 0, len(events))

		for _, event := range events {
			ticket, ok := ticketsMap[event.TicketID]
			if !ok {
				c.logger.Error("Ticket not found in cache", zap.Int("ticket_id", event.TicketID))
				continue
			}

			tx := domain.Transaction{
				ID:             event.ID,
				IdempotencyKey: event.IdempotencyKey,
				UserID:         event.UserID,
				TicketID:       event.TicketID,
				Amount:         event.Amount,
			}

			var outboxRecord *domain.Outbox
			isSuccess := false

			if ticket.Stock > 0 {
				ticket.Stock--
				tx.Status = domain.TransactionStatusSuccess
				isSuccess = true

				payloadBytes, _ := json.Marshal(tx)
				outboxRecord = &domain.Outbox{
					TransactionID:  tx.ID,
					IdempotencyKey: tx.IdempotencyKey,
					Payload:        string(payloadBytes),
					Status:         domain.OutboxStatusPending,
					RetryCount:     0,
					MaxRetry:       5,
					NextRetryAt:    time.Now(),
				}
			} else {
				tx.Status = domain.TransactionStatusFailed

			}

			processed = append(processed, processedTx{
				tx:        tx,
				outbox:    outboxRecord,
				success:   isSuccess,
				stockLeft: ticket.Stock,
			})
		}

		for tid, ticket := range ticketsMap {
			updateQuery := `UPDATE tickets SET stock = $1, version = version + 1, updated_at = NOW() WHERE id = $2`
			_, err := repository.GetQueryer(txCtx, c.db).ExecContext(txCtx, updateQuery, ticket.Stock, tid)
			if err != nil {
				return fmt.Errorf("failed to update stock for ticket %d: %w", tid, err)
			}
		}

		for _, item := range processed {
			insertTxQuery := `INSERT INTO transactions (id, idempotency_key, user_id, ticket_id, amount, status, created_at, updated_at)
                              VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
                              ON CONFLICT (idempotency_key) DO NOTHING`
			_, err := repository.GetQueryer(txCtx, c.db).ExecContext(txCtx, insertTxQuery,
				item.tx.ID, item.tx.IdempotencyKey, item.tx.UserID, item.tx.TicketID, item.tx.Amount, item.tx.Status)
			if err != nil {
				return fmt.Errorf("failed to insert transaction %s: %w", item.tx.ID, err)
			}

			if item.success && item.outbox != nil {
				insertOutboxQuery := `INSERT INTO outbox (transaction_id, idempotency_key, payload, status, retry_count, max_retry, next_retry_at, created_at)
                                      VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
                                      ON CONFLICT (idempotency_key) DO NOTHING`
				_, err := repository.GetQueryer(txCtx, c.db).ExecContext(txCtx, insertOutboxQuery,
					item.outbox.TransactionID, item.outbox.IdempotencyKey, item.outbox.Payload, item.outbox.Status,
					item.outbox.RetryCount, item.outbox.MaxRetry, item.outbox.NextRetryAt)
				if err != nil {
					return fmt.Errorf("failed to insert outbox for %s: %w", item.tx.ID, err)
				}
			}
		}

		return nil
	})

	if err != nil {
		c.logger.Error("Failed to process batch transaction, will retry offset read", zap.Error(err))

		return
	}

	c.commitOffsets(ctx, validMessages)
	c.logger.Info("Successfully processed batch", zap.Duration("duration", time.Since(startTime)))
}

func (c *BatchConsumer) commitOffsets(ctx context.Context, messages []kafka.Message) {
	for _, msg := range messages {
		err := c.reader.CommitMessages(ctx, msg)
		if err != nil {
			c.logger.Error("Failed to commit offset to Kafka", zap.Error(err))
		}
	}
}

func (c *BatchConsumer) Close() {
	_ = c.reader.Close()
}
