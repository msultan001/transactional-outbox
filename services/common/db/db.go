package db

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type DBTX interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type txKey struct{}

// Conn returns the active transaction from ctx if present, otherwise fallback.
func Conn(ctx context.Context, fallback DBTX) DBTX {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok && tx != nil {
		return tx
	}
	return fallback
}

type DB struct {
	db *pgxpool.Pool
}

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
	txCtx := context.WithValue(ctx, txKey{}, tx)
	if err := fn(txCtx); err != nil {
		return err
	}
	return tx.Commit(ctx)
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
