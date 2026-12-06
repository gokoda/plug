package pg

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// TxOption configures a transaction started by Tx.
type TxOption func(*pgx.TxOptions)

var (
	// ReadOnly starts a read-only transaction.
	ReadOnly TxOption = func(o *pgx.TxOptions) { o.AccessMode = pgx.ReadOnly }
	// Serializable starts a transaction at the serializable isolation level.
	// Expect errs.KindConflict errors with code "retry_transaction" and retry
	// the whole function when you get one.
	Serializable TxOption = func(o *pgx.TxOptions) { o.IsoLevel = pgx.Serializable }
	// RepeatableRead starts a transaction at the repeatable read isolation level.
	RepeatableRead TxOption = func(o *pgx.TxOptions) { o.IsoLevel = pgx.RepeatableRead }
)

type txKey struct{ db *DB }

func (db *DB) txFrom(ctx context.Context) pgx.Tx {
	tx, _ := ctx.Value(txKey{db}).(pgx.Tx)
	return tx
}

// InTx reports whether ctx carries a transaction of this DB.
func (db *DB) InTx(ctx context.Context) bool { return db.txFrom(ctx) != nil }

// Tx runs fn in a transaction. The context passed to fn carries the
// transaction, so every DB method called with it (and every orm repository
// built on this DB) joins it. Tx commits if fn returns nil and rolls back if
// it returns an error or panics; the panic is re-raised.
//
// If ctx already carries a transaction of this DB, fn simply joins it and
// opts are ignored: the outer Tx decides whether to commit.
func (db *DB) Tx(ctx context.Context, fn func(ctx context.Context) error, opts ...TxOption) (err error) {
	if db.InTx(ctx) {
		return fn(ctx)
	}
	var o pgx.TxOptions
	for _, opt := range opts {
		opt(&o)
	}
	tx, err := db.pool.BeginTx(ctx, o)
	if err != nil {
		return Error(err)
	}
	committed := false
	defer func() {
		if !committed {
			// Roll back even if ctx was cancelled; the connection must be cleaned up.
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err := fn(context.WithValue(ctx, txKey{db}, tx)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return Error(err)
	}
	committed = true
	return nil
}
