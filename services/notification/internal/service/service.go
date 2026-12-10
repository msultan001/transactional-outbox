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
	"github.com/msultan001/tbx-pattern/services/notification/internal/inbox"
	"github.com/msultan001/tbx-pattern/services/notification/internal/model"
	"github.com/msultan001/tbx-pattern/services/notification/internal/repository"
	"github.com/redis/go-redis/v9"
)

type NoitificationService struct {
	Consumer  *inbox.Consumer
	repo      *repository.InBox
	txmanager db.Txmanager
}

func NewService(consumer *inbox.Consumer, repo *repository.InBox, manager db.Txmanager) *NoitificationService {
	return &NoitificationService{
		Consumer:  consumer,
		repo:      repo,
		txmanager: manager,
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
			continue
		}
		if err := n.Consumer.ACK(ctx, event); err != nil {
			log.Println("ack error:", err)
			continue
		}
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
