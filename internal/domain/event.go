package domain

import "context"

type EventPublisher interface {
	PublishPurchaseRequest(ctx context.Context, key string, payload []byte) error
	PublishAvailabilityUpdate(ctx context.Context, key string, payload []byte) error
}
