package outbox

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/msultan001/tbx-pattern/services/common"
	"github.com/msultan001/tbx-pattern/services/order/internal/model"
)

type stubStore struct {
	events []*model.OutboxEvent
	limit  int
}

func (s *stubStore) ProcessPendingBatch(ctx context.Context, limit int, publish func(context.Context, *model.OutboxEvent) error) error {
	s.limit = limit
	for _, ev := range s.events {
		if err := publish(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

type stubPublisher struct {
	published []*common.OutboxEvent
	err       error
}

func (p *stubPublisher) Publish(_ context.Context, event *common.OutboxEvent) (string, error) {
	if p.err != nil {
		return "", p.err
	}
	p.published = append(p.published, event)
	return "1-0", nil
}

func TestPollOnceSuccess(t *testing.T) {
	evID := uuid.New()
	store := &stubStore{
		events: []*model.OutboxEvent{
			{ID: evID, EventType: "order.created", Payload: []byte(`{"order_id":"123"}`)},
		},
	}
	pub := &stubPublisher{}
	relay := NewOutboxRelay(store, pub)

	if err := relay.PollOnce(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if store.limit != defaultBatchSize {
		t.Fatalf("expected batch size %d, got %d", defaultBatchSize, store.limit)
	}
	if len(pub.published) != 1 || pub.published[0].ID != evID {
		t.Fatalf("expected event %s to be published, got %+v", evID, pub.published)
	}
}

func TestPollOncePublishError(t *testing.T) {
	store := &stubStore{
		events: []*model.OutboxEvent{
			{ID: uuid.New(), EventType: "order.created", Payload: []byte(`{}`)},
		},
	}
	pub := &stubPublisher{err: errors.New("redis down")}
	relay := NewOutboxRelay(store, pub)

	if err := relay.PollOnce(context.Background()); err == nil {
		t.Fatal("expected publish error, got nil")
	}
}
