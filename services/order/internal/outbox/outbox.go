package outbox

import (
	"context"
	"log"
	"time"

	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/msultan001/tbx-pattern/services/order/internal/model"
)

const defaultBatchSize = 50

// OutboxStore claims and updates pending outbox events in batches.
type OutboxStore interface {
	ProcessPendingBatch(ctx context.Context, limit int, publish func(ctx context.Context, event *model.OutboxEvent) error) error
}

// EventPublisher publishes an outbox event to a message broker.
type EventPublisher interface {
	Publish(ctx context.Context, event *common.OutboxEvent) (string, error)
}

type OutboxRelay struct {
	repo      OutboxStore
	broker    EventPublisher
	batchSize int
}

func NewOutboxRelay(repo OutboxStore, r EventPublisher) *OutboxRelay {
	return &OutboxRelay{
		repo:      repo,
		broker:    r,
		batchSize: defaultBatchSize,
	}
}

// PollOnce processes a single batch of pending outbox events.
func (o *OutboxRelay) PollOnce(ctx context.Context) error {
	return o.repo.ProcessPendingBatch(ctx, o.batchSize, func(ctx context.Context, outboxEvent *model.OutboxEvent) error {
		_, err := o.broker.Publish(ctx, &common.OutboxEvent{
			ID:        outboxEvent.ID,
			EventType: outboxEvent.EventType,
			Payload:   outboxEvent.Payload,
		})
		return err
	})
}

func (o *OutboxRelay) PollRedis(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := o.PollOnce(ctx); err != nil {
				log.Println("outbox relay error:", err)
			}
		}
	}
}
