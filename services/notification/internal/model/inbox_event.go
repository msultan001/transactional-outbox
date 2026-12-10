package model

import (
	"time"

	"github.com/google/uuid"
)

type InBoxEvent struct {
	EventId     uuid.UUID `json:"event_id"`
	EventType   string    `json:"event_type"`
	Payload     []byte    `json:"payload"`
	ProcessedAt time.Time `json:"processed_at"`
	MessageID   string    `json:"message_id"`
}

type Notification struct {
	ID        uuid.UUID `json:"id"`
	OrderID   uuid.UUID `json:"order_id"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}
