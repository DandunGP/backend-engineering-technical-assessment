package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"go.uber.org/zap"
)

type CircuitState string

const (
	StateClosed   CircuitState = "CLOSED"
	StateOpen     CircuitState = "OPEN"
	StateHalfOpen CircuitState = "HALF_OPEN"
)

type CircuitBreaker struct {
	mu              sync.RWMutex
	state           CircuitState
	failureCount    int
	successCount    int
	threshold       int
	cooldown        time.Duration
	lastStateChange time.Time
}

func NewCircuitBreaker(threshold int, cooldown time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		state:           StateClosed,
		threshold:       threshold,
		cooldown:        cooldown,
		lastStateChange: time.Now(),
	}
}

func (cb *CircuitBreaker) Execute(fn func() error) error {
	cb.mu.Lock()
	now := time.Now()

	if cb.state == StateOpen {
		if now.Sub(cb.lastStateChange) > cb.cooldown {
			cb.state = StateHalfOpen
			cb.lastStateChange = now
			cb.successCount = 0
		} else {
			cb.mu.Unlock()
			return errors.New("circuit breaker is OPEN - request blocked")
		}
	}
	cb.mu.Unlock()

	err := fn()

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		if cb.state == StateClosed {
			cb.failureCount++
			if cb.failureCount >= cb.threshold {
				cb.state = StateOpen
				cb.lastStateChange = time.Now()
			}
		} else if cb.state == StateHalfOpen {
			cb.state = StateOpen
			cb.lastStateChange = time.Now()
		}
		return err
	}

	if cb.state == StateHalfOpen {
		cb.successCount++
		if cb.successCount >= 3 {
			cb.state = StateClosed
			cb.failureCount = 0
		}
	} else if cb.state == StateClosed {
		cb.failureCount = 0
	}

	return nil
}

type AccountingClient interface {
	SendTransaction(ctx context.Context, txID string, idempotencyKey string, payload string) error
	GetBreakerState() CircuitState
}

type accountingClient struct {
	client  *http.Client
	baseURL string
	cb      *CircuitBreaker
	logger  *zap.Logger
}

func NewAccountingClient(baseURL string, logger *zap.Logger) AccountingClient {
	return &accountingClient{
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		baseURL: baseURL,
		cb:      NewCircuitBreaker(3, 10*time.Second),
		logger:  logger,
	}
}

func (c *accountingClient) SendTransaction(ctx context.Context, txID string, idempotencyKey string, payload string) error {
	return c.cb.Execute(func() error {
		url := fmt.Sprintf("%s/transaction", c.baseURL)

		req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer([]byte(payload)))
		if err != nil {
			return err
		}

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idempotencyKey)

		resp, err := c.client.Do(req)
		if err != nil {
			c.logger.Warn("Accounting client network error", zap.Error(err))
			return err
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 500 {
			c.logger.Warn("Accounting server returned server error", zap.Int("status", resp.StatusCode))
			return fmt.Errorf("accounting server error: status code %d", resp.StatusCode)
		}

		if resp.StatusCode >= 400 {
			c.logger.Error("Accounting server returned client error", zap.Int("status", resp.StatusCode))
			return fmt.Errorf("accounting client error: status code %d", resp.StatusCode)
		}

		return nil
	})
}

func (c *accountingClient) GetBreakerState() CircuitState {
	c.cb.mu.RLock()
	defer c.cb.mu.RUnlock()
	return c.cb.state
}
