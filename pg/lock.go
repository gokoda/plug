package pg

import (
	"context"
	"hash/fnv"
	"sync"
	"time"

	"github.com/gokoda/core/errs"
)

// lockID hashes a string key to the int64 that Postgres advisory locks use.
func lockID(key string) int64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return int64(h.Sum64())
}

// TryLock tries to take the session-level advisory lock named key without
// waiting, for work that only one replica should do at a time (an outbox
// relay, a scheduled job). It holds one pooled connection until release is
// called.
//
// release is never nil and is safe to call more than once, so
//
//	release, ok, err := db.TryLock(ctx, "outbox-relay")
//	defer release()
//
// is always correct. If unlocking fails, the connection is closed, which
// releases the lock on the server. A lock that is never released keeps its
// connection borrowed, so Stop waits for it until Stop's deadline.
func (db *DB) TryLock(ctx context.Context, key string) (release func(), ok bool, err error) {
	noop := func() {}
	conn, err := db.pool.Acquire(ctx)
	if err != nil {
		return noop, false, Error(err)
	}
	id := lockID(key)
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", id).Scan(&ok); err != nil || !ok {
		conn.Release()
		return noop, false, Error(err)
	}
	release = sync.OnceFunc(func() {
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(uctx, "SELECT pg_advisory_unlock($1)", id).Scan(&unlocked); err != nil || !unlocked {
			db.log.Warn("advisory unlock failed; closing the connection to free the lock", "key", key, "err", err)
			_ = conn.Conn().Close(uctx)
		}
		conn.Release()
	})
	return release, true, nil
}

// TxLock takes the transaction-level advisory lock named key, waiting for
// it if another transaction holds it. Postgres releases it when the
// transaction ends. Use it to serialise work on one entity across replicas:
//
//	err := db.Tx(ctx, func(ctx context.Context) error {
//		if err := db.TxLock(ctx, "employee:"+id); err != nil {
//			return err
//		}
//		…
//	})
//
// ctx must carry a transaction from Tx.
func (db *DB) TxLock(ctx context.Context, key string) error {
	tx := db.txFrom(ctx)
	if tx == nil {
		return errs.New(errs.KindUnknown, "pg: TxLock needs a transaction; call it inside db.Tx")
	}
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockID(key))
	return Error(err)
}
