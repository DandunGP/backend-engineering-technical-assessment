package seqgen

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

type SequenceGenerator interface {
	Next(ctx context.Context, key string) (int64, error)
}

type redisSequenceGenerator struct {
	client *redis.Client
}

func NewSequenceGenerator(client *redis.Client) SequenceGenerator {
	return &redisSequenceGenerator{client: client}
}

func (s *redisSequenceGenerator) Next(ctx context.Context, key string) (int64, error) {
	redisKey := fmt.Sprintf("seq:%s", key)
	return s.client.Incr(ctx, redisKey).Result()
}
