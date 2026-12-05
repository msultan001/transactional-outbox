package db

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type DB struct {
	db *pgxpool.Pool
}

func NewDB(db *pgxpool.Pool) *DB {
	return &DB{
		db: db,
	}
}

func (d *DB) Ping(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		if err := d.db.Ping(ctx); err != nil {
			return err
		}
		return nil
	}
}
