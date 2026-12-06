package pg

import (
	"context"
	"testing"

	"github.com/gokoda/core/errs"
)

func TestTryLockUnavailable(t *testing.T) {
	db := unreachable(t)
	release, ok, err := db.TryLock(context.Background(), "k")
	if ok || !errs.Is(err, errs.KindUnavailable) || release == nil {
		t.Errorf("TryLock = %v, %v", ok, err)
	}
	release() // always safe
}

func TestTxLockNeedsTransaction(t *testing.T) {
	db := unreachable(t)
	if err := db.TxLock(context.Background(), "k"); err == nil || db.InTx(context.Background()) {
		t.Errorf("TxLock outside Tx = %v", err)
	}
}

func TestLockIDIsStable(t *testing.T) {
	if lockID("outbox-relay") != lockID("outbox-relay") || lockID("a") == lockID("b") {
		t.Error("lockID must be deterministic and distinguish keys")
	}
}
