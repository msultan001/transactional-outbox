package outbox

import (
	"context"
	"time"

	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/msultan001/tbx-pattern/services/common/queue"
	"github.com/msultan001/tbx-pattern/services/order/internal/repository"
)

type OutboxRelay struct {
	repo   repository.OutBoxRepo
	broker *queue.Redis
}

func NewOutboxRelay(repo repository.OutBoxRepo, r *queue.Redis) *OutboxRelay {
	return &OutboxRelay{
		repo:   repo,
		broker: r,
	}
}

func (o *OutboxRelay) PollRedis(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			oubtoxs := o.repo.PollUnPublished(ctx)

			for _, outboxEvent := range oubtoxs {
				_, err := o.broker.Publish(ctx, &common.OutboxEvent{
					ID:        outboxEvent.ID,
					EventType: outboxEvent.EventType,
					Payload:   outboxEvent.Payload,
				})
				if err != nil {
					return
				}
			}

		}
	}

}
