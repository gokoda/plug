package pg

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/retry"
)

// TxOption configures a transaction started by Tx.
type TxOption func(*txConfig)

type txConfig struct {
	opts     pgx.TxOptions
	attempts int
}

// DefaultTxAttempts is how many times Tx runs a function whose transaction
// hits a serialization failure or deadlock.
const DefaultTxAttempts = 3

var (
	// ReadOnly starts a read-only transaction.
	ReadOnly TxOption = func(c *txConfig) { c.opts.AccessMode = pgx.ReadOnly }
	// Serializable starts a transaction at the serializable isolation level.
	// Serialization failures are retried by Tx (see Tx).
	Serializable TxOption = func(c *txConfig) { c.opts.IsoLevel = pgx.Serializable }
	// RepeatableRead starts a transaction at the repeatable read isolation level.
	RepeatableRead TxOption = func(c *txConfig) { c.opts.IsoLevel = pgx.RepeatableRead }
	// NoRetry makes Tx return serialization failures and deadlocks instead
	// of re-running the function.
	NoRetry TxOption = func(c *txConfig) { c.attempts = 1 }
)

// Attempts sets how many times Tx runs the function when its transaction
// hits a serialization failure or deadlock (default DefaultTxAttempts).
func Attempts(n int) TxOption { return func(c *txConfig) { c.attempts = max(n, 1) } }

type txKey struct{ db *DB }

func (db *DB) txFrom(ctx context.Context) pgx.Tx {
	tx, _ := ctx.Value(txKey{db}).(pgx.Tx)
	return tx
}

// InTx reports whether ctx carries a transaction of this DB.
func (db *DB) InTx(ctx context.Context) bool { return db.txFrom(ctx) != nil }

// Tx runs fn in a transaction. The context passed to fn carries the
// transaction, so every DB method called with it (and every porm
// repository built on this DB) joins it. Tx commits if fn returns nil and
// rolls back if it returns an error or panics; the panic is re-raised.
//
// A serialization failure or deadlock (an errs.KindConflict error with code
// "retry_transaction", from fn or from the commit) rolls back and runs fn
// again, up to DefaultTxAttempts times with a short backoff. fn must
// therefore be safe to re-run: keep side effects outside the database (such
// as calls to other services) out of it, or use NoRetry.
//
// If ctx already carries a transaction of this DB, Tx starts a nested
// transaction with a savepoint: if fn fails, only its changes are rolled
// back and the error is returned to the outer function, which decides
// whether to continue. Options and retries apply to the outermost Tx only.
func (db *DB) Tx(ctx context.Context, fn func(ctx context.Context) error, opts ...TxOption) error {
	if outer := db.txFrom(ctx); outer != nil {
		return db.savepoint(ctx, outer, fn)
	}
	cfg := txConfig{attempts: DefaultTxAttempts}
	for _, opt := range opts {
		opt(&cfg)
	}
	backoff := retry.Backoff{Initial: 10 * time.Millisecond, Max: 200 * time.Millisecond, Multiplier: 2, Jitter: 0.5}
	for attempt := 1; ; attempt++ {
		err := db.once(ctx, cfg.opts, fn)
		if err == nil || attempt >= cfg.attempts || !retryable(err) || ctx.Err() != nil {
			return err
		}
		db.log.Debug("retrying transaction", "attempt", attempt+1, "err", err)
		t := time.NewTimer(backoff.Delay(attempt))
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
	}
}

func retryable(err error) bool {
	return errs.Is(err, errs.KindConflict) && errs.Code(err) == "retry_transaction"
}

// once runs fn in one top-level transaction.
func (db *DB) once(ctx context.Context, opts pgx.TxOptions, fn func(ctx context.Context) error) (err error) {
	tx, err := db.pool.BeginTx(ctx, opts)
	if err != nil {
		return Error(err)
	}
	return finish(ctx, tx, db, fn)
}

// savepoint runs fn in a nested transaction of outer.
func (db *DB) savepoint(ctx context.Context, outer pgx.Tx, fn func(ctx context.Context) error) error {
	sp, err := outer.Begin(ctx)
	if err != nil {
		return Error(err)
	}
	return finish(ctx, sp, db, fn)
}

// finish runs fn with tx in its context and commits or rolls back.
func finish(ctx context.Context, tx pgx.Tx, db *DB, fn func(ctx context.Context) error) error {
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
