package repository

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Txmanager interface {
	WithTx(ctx context.Context, fn func(ctx context.Context) error) error
}

type Tx struct {
	db *pgxpool.Pool
}

func NewTx(pg *pgxpool.Pool) *Tx {
	return &Tx{
		db: pg,
	}
}
func (t *Tx) WithTx(ctx context.Context, fn func(ctx context.Context) error) error {
	tx, err := t.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(ctx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
