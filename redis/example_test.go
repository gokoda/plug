package redis_test

import (
	"context"
	"fmt"
	"time"

	"github.com/gokoda/plug/redis/cache"
	"github.com/gokoda/plug/redis/idem"
	"github.com/gokoda/plug/redis/memredis"
)

type Balance struct {
	Minor int64 `json:"minor"`
}

type Transfer struct {
	ID string `json:"id"`
}

func Example() {
	// In production: rdb, _ := redis.Open(ctx, cfg.Redis); a.Add(rdb)
	// In tests, memredis is a drop-in redis.Store:
	rdb := memredis.New()
	ctx := context.Background()

	bal, _ := cache.GetOrLoad(ctx, rdb, "balance:acc_1", time.Minute, func(ctx context.Context) (Balance, error) {
		return Balance{Minor: 500}, nil // e.g. ask the ledger
	})

	create := func(ctx context.Context) (Transfer, error) { return Transfer{ID: "tr_1"}, nil }
	first, _ := idem.Do(ctx, rdb, "transfer:key-123", 24*time.Hour, create)
	retry, _ := idem.Do(ctx, rdb, "transfer:key-123", 24*time.Hour, create) // replayed, not re-run

	fmt.Println(bal.Minor, first.ID, retry.ID)
	// Output: 500 tr_1 tr_1
}
