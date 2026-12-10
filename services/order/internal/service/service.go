package service

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/msultan001/tbx-pattern/services/common/db"
	"github.com/msultan001/tbx-pattern/services/order/internal/model"
	"github.com/msultan001/tbx-pattern/services/order/internal/outbox"
	"github.com/msultan001/tbx-pattern/services/order/internal/repository"
)

type OrderService struct {
	repo        repository.Repository
	manager     db.Txmanager
	outboxRelay outbox.OutboxRelay
}

func NewOrderService(repo repository.Repository, m db.Txmanager, relay outbox.OutboxRelay) *OrderService {
	return &OrderService{
		repo:        repo,
		manager:     m,
		outboxRelay: relay,
	}
}

func (o *OrderService) CreateOrderService(ctx context.Context, req model.OrderDTO) error {
	order := &model.Order{

		ID:         uuid.New(),
		CustomerID: req.CustomerID,
		// Status:     req.Status,
	}
	orderEvent := &model.OrderEvent{
		ID:      uuid.New(),
		OrderID: order.ID,
	}
	bytes, err := json.Marshal(orderEvent)
	if err != nil {
		return err
	}
	outbox := &model.OutboxEvent{
		ID:        uuid.New(),
		EventType: "order.created",
		Payload:   bytes,
	}
	if err := o.repo.CreateOrder(ctx, order, outbox); err != nil {
		return err
	}
	fmt.Println("created order and outbox:", order.ID, outbox.EventType)

	return nil
	// return o.manager.WithTx(ctx, func(ctx context.Context) error {
	// 	if err := o.repo.CreateOrder(ctx, order); err != nil {
	// 		return err
	// 	}

	// 	orderEvent := &model.OrderEvent{
	// 		ID:      uuid.New(),
	// 		OrderID: order.ID,
	// 	}
	// 	bytes, err := json.Marshal(orderEvent)
	// 	if err != nil {
	// 		return err
	// 	}
	// 	outbox := &model.OutboxEvent{
	// 		ID:        fmt.Sprintf("e-%s\n", orderEvent.ID),
	// 		EventType: "order.created",
	// 		Payload:   bytes,
	// 	}
	// 	// if err := o.repo.CreateEvent(ctx, outbox); err != nil {
	// 	// 	return err
	// 	// }

	// 	return nil

	// })
}
