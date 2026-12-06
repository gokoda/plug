package es

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastic/go-elasticsearch/v8/esutil"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// BulkConfig tunes a Bulk indexer; zero fields take the defaults.
type BulkConfig struct {
	Workers       int           // default 2
	FlushBytes    int           // flush when this much is queued (default 5 MB)
	FlushInterval time.Duration // flush at least this often (default 1s)
	Refresh       Refresh       // per flush (default RefreshNone)
}

// BulkStats counts what a Bulk indexer did.
type BulkStats struct {
	Added, Indexed, Deleted, Failed uint64
}

// BulkOption configures a Bulk indexer.
type BulkOption func(*bulkOptions)

type bulkOptions struct {
	onFailure func(ctx context.Context, id string, err error)
}

// OnFailure is called for each document Elasticsearch rejected, after the
// failure is logged. Use it to retry, dead-letter or count.
func OnFailure(fn func(ctx context.Context, id string, err error)) BulkOption {
	return func(o *bulkOptions) { o.onFailure = fn }
}

// Bulk indexes documents of type T in the background, batching them into
// bulk requests. It is an app.Component: Start begins accepting documents,
// and Stop flushes everything queued before returning. Use it for
// high-volume writes such as reindexing or projecting events; use Index.Put
// when the caller needs to know the write succeeded.
type Bulk[T any] struct {
	c     *Client
	index string
	cfg   BulkConfig
	o     bulkOptions

	mu    sync.Mutex
	bi    esutil.BulkIndexer
	final esutil.BulkIndexerStats // kept after Stop
	bad   atomic.Uint64
}

// NewBulk returns a bulk indexer for the named index.
func NewBulk[T any](c *Client, index string, cfg BulkConfig, opts ...BulkOption) *Bulk[T] {
	if cfg.Workers <= 0 {
		cfg.Workers = 2
	}
	if cfg.FlushBytes <= 0 {
		cfg.FlushBytes = 5 << 20
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}
	b := &Bulk[T]{c: c, index: index, cfg: cfg}
	for _, fn := range opts {
		fn(&b.o)
	}
	return b
}

// Name returns the component name.
func (b *Bulk[T]) Name() string { return "es-bulk:" + b.index }

// Start creates the underlying indexer.
func (b *Bulk[T]) Start(ctx context.Context) error {
	bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Client:        b.c.es,
		Index:         b.index,
		NumWorkers:    b.cfg.Workers,
		FlushBytes:    b.cfg.FlushBytes,
		FlushInterval: b.cfg.FlushInterval,
		Refresh:       string(b.cfg.Refresh),
		OnError: func(ctx context.Context, err error) {
			log.Error(ctx, "bulk indexer error", "index", b.index, "err", err)
		},
	})
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "es: bulk indexer for %s", b.index)
	}
	b.mu.Lock()
	b.bi = bi
	b.mu.Unlock()
	return nil
}

// Stop flushes the queue and waits for it, up to ctx's deadline.
func (b *Bulk[T]) Stop(ctx context.Context) error {
	b.mu.Lock()
	bi := b.bi
	b.bi = nil
	b.mu.Unlock()
	if bi == nil {
		return nil
	}
	err := bi.Close(ctx)
	b.mu.Lock()
	b.final = bi.Stats()
	b.mu.Unlock()
	return err
}

// Index queues doc to be stored under id. It returns before the document is
// written; failures are reported through logs and OnFailure.
func (b *Bulk[T]) Index(ctx context.Context, id string, doc T) error {
	body, err := json.Marshal(doc)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "es: encode document %s", id)
	}
	return b.add(ctx, esutil.BulkIndexerItem{Action: "index", DocumentID: id, Body: bytes.NewReader(body)})
}

// Delete queues the removal of the document with the given id.
func (b *Bulk[T]) Delete(ctx context.Context, id string) error {
	return b.add(ctx, esutil.BulkIndexerItem{Action: "delete", DocumentID: id})
}

func (b *Bulk[T]) add(ctx context.Context, item esutil.BulkIndexerItem) error {
	b.mu.Lock()
	bi := b.bi
	b.mu.Unlock()
	if bi == nil {
		return errs.Unavailable("es: bulk indexer for %s is not running", b.index)
	}
	item.OnFailure = func(ctx context.Context, it esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
		if err == nil {
			err = fmt.Errorf("%s: %s", res.Error.Type, res.Error.Reason)
		}
		if it.Action == "delete" && res.Status == 404 {
			return // already gone
		}
		b.bad.Add(1)
		log.Warn(ctx, "bulk item failed", "index", b.index, "id", it.DocumentID, "action", it.Action, "err", err)
		if b.o.onFailure != nil {
			b.o.onFailure(ctx, it.DocumentID, err)
		}
	}
	if err := bi.Add(ctx, item); err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "es: queue document %s", item.DocumentID)
	}
	return nil
}

// Stats returns counts since Start (final counts after Stop).
func (b *Bulk[T]) Stats() BulkStats {
	b.mu.Lock()
	s := b.final
	if b.bi != nil {
		s = b.bi.Stats()
	}
	b.mu.Unlock()
	return BulkStats{Added: s.NumAdded, Indexed: s.NumIndexed, Deleted: s.NumDeleted, Failed: b.bad.Load()}
}
