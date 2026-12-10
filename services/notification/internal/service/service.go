package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/msultan001/tbx-pattern/services/common/db"
	"github.com/msultan001/tbx-pattern/services/notification/internal/model"
	"github.com/redis/go-redis/v9"
)

const defaultMaxRetries int64 = 5

// EventConsumer abstracts Redis Stream consumption, delivery inspection, DLQ routing, and acking.
type EventConsumer interface {
	ClaimPending(ctx context.Context) (*model.InBoxEvent, error)
	Read(ctx context.Context) (*model.InBoxEvent, error)
	ACK(ctx context.Context, event *model.InBoxEvent) error
	DeliveryCount(ctx context.Context, messageID string) (int64, error)
	MoveToDLQ(ctx context.Context, event *model.InBoxEvent, reason string) error
}

// InboxStore abstracts inbox deduplication and notification persistence.
type InboxStore interface {
	CreateInbox(ctx context.Context, inboxEvent *model.InBoxEvent) (bool, error)
	CreateNotification(ctx context.Context, notification *model.Notification) error
}

type NoitificationService struct {
	Consumer   EventConsumer
	repo       InboxStore
	txmanager  db.Txmanager
	maxRetries int64
}

func NewService(consumer EventConsumer, repo InboxStore, manager db.Txmanager) *NoitificationService {
	return &NoitificationService{
		Consumer:   consumer,
		repo:       repo,
		txmanager:  manager,
		maxRetries: defaultMaxRetries,
	}
}

func (n *NoitificationService) POllRedis(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		event, err := n.Consumer.ClaimPending(ctx)
		if errors.Is(err, redis.Nil) {
			event, err = n.Consumer.Read(ctx)
		}

		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, redis.Nil) {
				continue
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}
		log.Println("Processing event: ", event.EventId)
		if err := n.ProcessEvent(ctx, event); err != nil {
			log.Println("process event error:", err)
			n.handleFailure(ctx, event, err)
			continue
		}
		if err := n.Consumer.ACK(ctx, event); err != nil {
			log.Println("ack error:", err)
			continue
		}
	}
}

func (n *NoitificationService) handleFailure(ctx context.Context, event *model.InBoxEvent, procErr error) {
	retries, err := n.Consumer.DeliveryCount(ctx, event.MessageID)
	if err != nil {
		log.Println("delivery count error:", err)
		return
	}
	if retries >= n.maxRetries {
		if err := n.Consumer.MoveToDLQ(ctx, event, procErr.Error()); err != nil {
			log.Println("move to dlq error:", err)
			return
		}
		log.Printf("moved event %s (message %s) to orders.dlq after %d deliveries", event.EventId, event.MessageID, retries)
	}
}

func (n *NoitificationService) ProcessEvent(ctx context.Context, event *model.InBoxEvent) error {
	return n.txmanager.WithTx(ctx, func(ctx context.Context) error {
		inserted, err := n.repo.CreateInbox(ctx, event)
		if err != nil {
			log.Println(err)
			return err
		}
		if !inserted {
			log.Println("event already exists")
			return nil
		}

		var orderEvent common.OrderEvent
		if err := json.Unmarshal(event.Payload, &orderEvent); err != nil {
			return fmt.Errorf("unmarshal order event payload: %w", err)
		}

		notification := &model.Notification{
			ID:      uuid.New(),
			OrderID: orderEvent.OrderID,
			Message: fmt.Sprintf("Order %s event (%s) processed", orderEvent.OrderID, event.EventType),
		}
		return n.repo.CreateNotification(ctx, notification)
	})
}
