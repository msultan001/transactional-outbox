package queue

import (
	"context"
	"strings"

	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/redis/go-redis/v9"
)

type Redis struct {
	broker *redis.Client
}

func NewRedis(broker *redis.Client) *Redis {
	return &Redis{
		broker: broker,
	}
}

func (r *Redis) CreateGroup(ctx context.Context) error {
	err := r.broker.XGroupCreateMkStream(
		ctx,
		"orders",
		"orders.group",
		"0",
	).Err()

	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}

	return nil
}

func (r *Redis) Publish(ctx context.Context, event *common.OutboxEvent) (string, error) {
	return r.broker.XAdd(ctx, &redis.XAddArgs{
		Stream: "orders",
		Values: map[string]interface{}{
			"id":         event.ID,
			"event_type": event.EventType,
			"payload":    event.Payload,
		},
	}).Result()
}
