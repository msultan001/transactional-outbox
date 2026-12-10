package model

import "github.com/google/uuid"

type OrderDTO struct {
	CustomerID uuid.UUID
	// Status     string
}
