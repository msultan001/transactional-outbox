package repository

import (
	"context"
	"errors"
	"log"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/notification/internal/model"
)

type InBox struct {
	db *pgxpool.Pool
}

func NewInBox(pg *pgxpool.Pool) *InBox {
	return &InBox{
		db: pg,
	}
}

func (i *InBox) CreateInbox(ctx context.Context, inboxEvent *model.InBoxEvent) (bool, error) {
	const query = `
	insert into inbox_events (event_id, event_type) values($1, $2)
	on conflict (event_id) do nothing
	`
	row, err := i.db.Exec(ctx, query, inboxEvent.EventId, inboxEvent.EventType)
	if err != nil {
		log.Println("error: ", err)
		return false, err
	}

	return row.RowsAffected() > 0, nil
}

func (i *InBox) CreateNotification(ctx context.Context, notification *model.Notification) error {
	const query = `
	insert into notifications (id, order_id, message) values($1, $2, $3)
	`
	row, err := i.db.Exec(ctx, query, notification.ID, notification.OrderID, notification.Message)
	if err != nil {
		log.Println("error: ", err)
		return err
	}

	if row.RowsAffected() == 0 {
		return errors.New("could not create notification")
	}
	return nil
}

func (i *InBox) GetInBoxEvent(ctx context.Context, eventID uuid.UUID) (bool, error) {
	const query = `
	select exists(
	SELECT 1 FROM inbox_events where event_id = $1
	)	
	`

	var exists bool
	row := i.db.QueryRow(ctx, query, eventID)
	if err := row.Scan(&exists); err != nil {
		return false, err
	}

	return exists, nil
}
