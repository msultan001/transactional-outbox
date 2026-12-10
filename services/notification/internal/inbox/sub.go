package inbox

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"

	"github.com/msultan001/tbx-pattern/services/notification/internal/model"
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

func (c *Consumer) Read(ctx context.Context) (*model.InBoxEvent, error) {
	stream, err := c.broker.XReadGroup(ctx, &redis.XReadGroupArgs{
		Consumer: "consumer-1",
		Streams:  []string{"orders", ">"},
		Count:    1,
		Group:    "orders.group",
		Block:    8 * time.Second,
		NoAck:    false,
	}).Result()
	if err != nil {
		return nil, err
	}
	for _, x := range stream {
		for _, message := range x.Messages {
			inboxEvent, err := c.handleMessage(ctx, message)
			if err != nil {
				log.Println("messaging error:", err)
				return nil, err
			}
			return inboxEvent, nil
		}
	}
	return nil, redis.Nil
}

func (c *Consumer) ClaimPending(ctx context.Context) (*model.InBoxEvent, error) {
	messages, _, err := c.broker.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   "orders",
		Group:    "orders.group",
		Consumer: "consumer-1",
		MinIdle:  30 * time.Second,
		Start:    "0-0",
		Count:    1,
	}).Result()
	if err != nil {
		return nil, err
	}
	if len(messages) == 0 {
		return nil, redis.Nil
	}

	inboxEvent, err := c.handleMessage(ctx, messages[0])
	if err != nil {
		return nil, err
	}
	return inboxEvent, nil
}

func (c *Consumer) handleMessage(ctx context.Context, msg redis.XMessage) (*model.InBoxEvent, error) {
	rawID, ok := msg.Values["id"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid id")
	}

	var eventID uuid.UUID
	var err error
	if len(rawID) == 16 {
		eventID, err = uuid.FromBytes([]byte(rawID))
	} else {
		eventID, err = uuid.Parse(rawID)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid id: %w", err)
	}

	eventType, ok := msg.Values["event_type"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid event_type")
	}

	payloadStr, ok := msg.Values["payload"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid payload")
	}

	event := &model.InBoxEvent{
		EventId:   eventID,
		EventType: eventType,
		Payload:   []byte(payloadStr),
		MessageID: msg.ID,
	}

	return event, nil
}

const (
	ordersStream = "orders"
	ordersGroup  = "orders.group"
	dlqStream    = "orders.dlq"
)

func (c *Consumer) ACK(ctx context.Context, event *model.InBoxEvent) error {
	return c.broker.XAck(ctx, ordersStream, ordersGroup, event.MessageID).Err()
}

// DeliveryCount returns how many times the given message ID has been delivered in the consumer group.
func (c *Consumer) DeliveryCount(ctx context.Context, messageID string) (int64, error) {
	pending, err := c.broker.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: ordersStream,
		Group:  ordersGroup,
		Start:  messageID,
		End:    messageID,
		Count:  1,
	}).Result()
	if err != nil {
		return 0, err
	}
	if len(pending) == 0 {
		return 0, nil
	}
	return pending[0].RetryCount, nil
}

// MoveToDLQ writes a poison message to the dead-letter stream and acknowledges it in the main stream.
func (c *Consumer) MoveToDLQ(ctx context.Context, event *model.InBoxEvent, reason string) error {
	if err := c.broker.XAdd(ctx, &redis.XAddArgs{
		Stream: dlqStream,
		Values: map[string]interface{}{
			"original_stream":     ordersStream,
			"original_message_id": event.MessageID,
			"event_id":            event.EventId.String(),
			"event_type":          event.EventType,
			"payload":             string(event.Payload),
			"error":               reason,
		},
	}).Err(); err != nil {
		return err
	}
	return c.ACK(ctx, event)
}
