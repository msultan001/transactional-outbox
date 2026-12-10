package model

import (
	"time"

	"github.com/google/uuid"
)

type Order struct {
	ID         uuid.UUID
	CustomerID uuid.UUID
	Status     string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type OrderEvent struct {
	ID      uuid.UUID `json:"id"`
	OrderID uuid.UUID `json:"order_id"`
}

type OutboxEvent struct {
	ID        uuid.UUID
	EventType string
	OrderID   uuid.UUID
	Payload   []byte
}
