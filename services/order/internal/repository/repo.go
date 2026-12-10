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
	 returning id
	`
	row := tx.QueryRow(ctx, query, order.ID, order.CustomerID)
	// if err != nil {
	// 	return err
	// }
	var id uuid.UUID

	// if row.RowsAffected() == 0 {
	// 	return errors.New("could not insert order")
	// }
	if err := row.Scan(&id); err != nil {
		return err
	}
	const Outboxquery = `
	insert into outbox_events(id, event_type, order_id,  payload) values($1, $2, $3, $4)
	`
	rowOutbox, err := tx.Exec(ctx, Outboxquery, outbox.ID, outbox.EventType, id, outbox.Payload)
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

// func (o *OutBoxRepo) CreateEvent(ctx context.Context, event *model.OutboxEvent) error {

// 	const query = `
// 	insert into outbox_events(
// 		id,
// 		order_id,
// 		event_type,
// 		payload
// 	) values(
// 		$1,
// 		$2,
// 		$3,
// 		$4
// 	)
// 	`

// 	row, err := o.db.Exec(ctx, query, event.ID, event, event.EventType, event.Payload)
// 	if err != nil {
// 		return err
// 	}
// 	if row.RowsAffected() == 0 {
// 		return errors.New("could not insert event")
// 	}

// 	return nil
// }

func (o *OutBoxRepo) PollUnPublished(ctx context.Context) []*model.OutboxEvent {
	const query = `
	SELECT id, event_type, payload
	FROM outbox_events
	WHERE published = false
	ORDER BY created_at ASC
	`
	rows, err := o.db.Query(ctx, query)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var outboxes []*model.OutboxEvent
	for rows.Next() {
		outbox := new(model.OutboxEvent)
		if err := rows.Scan(&outbox.ID, &outbox.EventType, &outbox.Payload); err != nil {
			return nil
		}
		outboxes = append(outboxes, outbox)
	}
	if err := rows.Err(); err != nil {
		return nil
	}
	return outboxes
}

func (o *OutBoxRepo) UpdateOutbox(ctx context.Context, id uuid.UUID) error {
	const query = `
	update outbox_events set published = true where id = $1
	`
	tag, err := o.db.Exec(ctx, query, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("could not update value for sone reasoon")
	}
	return nil
}

// ProcessPendingBatch locks a batch of unpublished outbox rows using SKIP LOCKED,
// invokes publish for each event, and marks published rows within the same transaction.
func (o *OutBoxRepo) ProcessPendingBatch(
	ctx context.Context,
	limit int,
	publish func(ctx context.Context, event *model.OutboxEvent) error,
) error {
	tx, err := o.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	const selectQuery = `
	SELECT id, event_type, payload
	FROM outbox_events
	WHERE published = false
	ORDER BY created_at ASC
	FOR UPDATE SKIP LOCKED
	LIMIT $1
	`
	rows, err := tx.Query(ctx, selectQuery, limit)
	if err != nil {
		return err
	}

	var events []*model.OutboxEvent
	for rows.Next() {
		ev := new(model.OutboxEvent)
		if err := rows.Scan(&ev.ID, &ev.EventType, &ev.Payload); err != nil {
			rows.Close()
			return err
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	if len(events) == 0 {
		return nil
	}

	const updateQuery = `UPDATE outbox_events SET published = true WHERE id = $1`
	var publishErr error
	for _, ev := range events {
		if err := publish(ctx, ev); err != nil {
			publishErr = err
			break
		}
		tag, err := tx.Exec(ctx, updateQuery, ev.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errors.New("outbox event not found during update")
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return publishErr
}
