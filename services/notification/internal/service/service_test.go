package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/msultan001/tbx-pattern/services/notification/internal/model"
)

type stubTxManager struct{}

func (s *stubTxManager) WithTx(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type stubInboxRepo struct {
	inserted      bool
	notifications []*model.Notification
}

func (r *stubInboxRepo) CreateInbox(_ context.Context, _ *model.InBoxEvent) (bool, error) {
	return r.inserted, nil
}

func (r *stubInboxRepo) CreateNotification(_ context.Context, n *model.Notification) error {
	r.notifications = append(r.notifications, n)
	return nil
}

type stubConsumer struct {
	deliveryCount int64
	dlqEvents     []*model.InBoxEvent
}

func (c *stubConsumer) ClaimPending(_ context.Context) (*model.InBoxEvent, error) {
	return nil, nil
}
func (c *stubConsumer) Read(_ context.Context) (*model.InBoxEvent, error) {
	return nil, nil
}
func (c *stubConsumer) ACK(_ context.Context, _ *model.InBoxEvent) error {
	return nil
}
func (c *stubConsumer) DeliveryCount(_ context.Context, _ string) (int64, error) {
	return c.deliveryCount, nil
}
func (c *stubConsumer) MoveToDLQ(_ context.Context, event *model.InBoxEvent, _ string) error {
	c.dlqEvents = append(c.dlqEvents, event)
	return nil
}

func TestProcessEventCreatesNotificationOnce(t *testing.T) {
	orderID := uuid.New()
	payload, err := json.Marshal(common.OrderEvent{ID: uuid.New(), OrderID: orderID})
	if err != nil {
		t.Fatal(err)
	}

	repo := &stubInboxRepo{inserted: true}
	svc := NewService(&stubConsumer{}, repo, &stubTxManager{})

	ev := &model.InBoxEvent{
		EventId:   uuid.New(),
		EventType: "order.created",
		Payload:   payload,
		MessageID: "1-0",
	}

	if err := svc.ProcessEvent(context.Background(), ev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(repo.notifications) != 1 || repo.notifications[0].OrderID != orderID {
		t.Fatalf("expected 1 notification for order %s, got %+v", orderID, repo.notifications)
	}

	// Duplicate delivery: CreateInbox returns false, so no second notification is created.
	repo.inserted = false
	if err := svc.ProcessEvent(context.Background(), ev); err != nil {
		t.Fatalf("unexpected error on duplicate: %v", err)
	}
	if len(repo.notifications) != 1 {
		t.Fatalf("expected duplicate event to be skipped, got %d notifications", len(repo.notifications))
	}
}

func TestHandleFailureRoutesToDLQAtThreshold(t *testing.T) {
	consumer := &stubConsumer{deliveryCount: defaultMaxRetries - 1}
	svc := NewService(consumer, &stubInboxRepo{}, &stubTxManager{})
	ev := &model.InBoxEvent{EventId: uuid.New(), MessageID: "1-0"}

	svc.handleFailure(context.Background(), ev, errors.New("bad payload"))
	if len(consumer.dlqEvents) != 0 {
		t.Fatalf("expected no DLQ routing below threshold, got %d", len(consumer.dlqEvents))
	}

	consumer.deliveryCount = defaultMaxRetries
	svc.handleFailure(context.Background(), ev, errors.New("bad payload"))
	if len(consumer.dlqEvents) != 1 || consumer.dlqEvents[0].MessageID != "1-0" {
		t.Fatalf("expected event routed to DLQ at threshold, got %+v", consumer.dlqEvents)
	}
}
