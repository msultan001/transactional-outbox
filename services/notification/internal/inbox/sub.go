package inbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/redis/go-redis/v9"
)

type Consumer struct {
	broker *redis.Client
}

func NewConsumer(r *redis.Client) *Consumer {
	return &Consumer{
		broker: r,
	}
}

func (c *Consumer) Listen(ctx context.Context) error {

	for {
		strea, err := c.broker.XRead(ctx, &redis.XReadArgs{
			Streams: []string{"orders", ">"},
			Count:   1,
			Block:   8,
		}).Result()
		if err != nil {
			return err
		}

		for _, x := range strea {
			for _, message := range x.Messages {
				if err := c.handleMessage(message); err != nil {
					continue
				}
				if err := c.broker.XAck(
					ctx,
					"orders",
					"order.group",
					message.ID,
				).Err(); err != nil {
					return err
				}
			}

		}
	}

}

func (c *Consumer) handleMessage(msg redis.XMessage) error {
	eve, ok := msg.Values[msg.ID].(common.OutboxEvent)
	fmt.Println(eve)
	if !ok {
		return errors.New("could not extract event from message")
	}
	return nil
}
