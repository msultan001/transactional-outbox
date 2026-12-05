package repository

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/order/internal/model"
)

type Repository interface {
	CreateOrder(ctx context.Context, order *model.Order, outbox *model.OutboxEvent) error
	GetOrder(ctx context.Context, id uuid.UUID) (*model.Order, error)
}

type OrderRepo struct {
	db *pgxpool.Pool
}

func NewRepo(pg *pgxpool.Pool) Repository {
	return &OrderRepo{
		db: pg,
	}
}

type OutBoxRepo struct {
	db *pgxpool.Pool
}

func NewOutboxRepo(db *pgxpool.Pool) *OutBoxRepo {
	return &OutBoxRepo{
		db: db,
	}
}

func (o *OrderRepo) CreateOrder(ctx context.Context, order *model.Order, outbox *model.OutboxEvent) error {
	tx, err := o.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	const query = `
	 insert into orders (id, customer_id) values($1, $2)
	`
	row, err := tx.Exec(ctx, query, order.ID, order.CustomerID)
	if err != nil {
		return err
	}
	if row.RowsAffected() == 0 {
		return errors.New("could not insert order")
	}
	const Outboxquery = `
	insert into outbox_events(id, event_type, payload) values()
	`
	rowOutbox, err := tx.Exec(ctx, Outboxquery, outbox.ID, outbox.EventType, outbox.Payload)
	if err != nil {
		return err
	}
	if rowOutbox.RowsAffected() == 0 {
		return errors.New("could not insert outbox events")
	}
	return tx.Commit(ctx)
}

func (o *OrderRepo) GetOrder(ctx context.Context, id uuid.UUID) (*model.Order, error) {
	return nil, nil
}

func (o *OutBoxRepo) CreateEvent(ctx context.Context, event *model.OutboxEvent) error {

	const query = `
	insert into outbox_events(
		id,
		order_id,
		event_type,
		payload
	) values(
		$1,
		$2,
		$3,
		$4
	)
	`

	row, err := o.db.Exec(ctx, query, event.ID, event, event.EventType, event.Payload)
	if err != nil {
		return err
	}
	if row.RowsAffected() == 0 {
		return errors.New("could not insert event")
	}

	return nil
}

func (o *OutBoxRepo) PollUnPublished(ctx context.Context) []*model.OutboxEvent {
	const query = `
	select * from outbox_evens where published=0;
	`
	rows, err := o.db.Query(ctx, query)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var outboxes []*model.OutboxEvent
	for rows.Next() {
		var outbox *model.OutboxEvent
		if err := rows.Scan(&outbox); err != nil {
			return nil
		}
		outboxes = append(outboxes, outbox)
	}

	return outboxes
}
