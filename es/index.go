package es

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/elastic/go-elasticsearch/v8/esapi"

	"github.com/gokoda/core/errs"
)

// Refresh controls when writes become visible to search.
type Refresh string

const (
	// RefreshNone returns at once; the write is searchable after the next
	// periodic refresh (about a second). The default, and the cheapest.
	RefreshNone Refresh = ""
	// RefreshWaitFor waits until the write is searchable.
	RefreshWaitFor Refresh = "wait_for"
	// RefreshNow forces a refresh; use only in tests.
	RefreshNow Refresh = "true"
)

// IndexOption configures an Index.
type IndexOption func(*indexOptions)

type indexOptions struct{ refresh Refresh }

// WithRefresh sets the refresh policy of Put and Delete (default RefreshNone).
func WithRefresh(r Refresh) IndexOption { return func(o *indexOptions) { o.refresh = r } }

// Index reads and writes documents of type T, encoded as JSON, in one index
// (or alias).
type Index[T any] struct {
	c    *Client
	name string
	o    indexOptions
}

// NewIndex returns typed access to the named index.
func NewIndex[T any](c *Client, name string, opts ...IndexOption) *Index[T] {
	ix := &Index[T]{c: c, name: name}
	for _, fn := range opts {
		fn(&ix.o)
	}
	return ix
}

// Name returns the index name.
func (ix *Index[T]) Name() string { return ix.name }

// Ensure creates the index with the given settings and mappings (any value
// that encodes to the create-index body, or nil) unless it exists.
func (ix *Index[T]) Ensure(ctx context.Context, body any) error {
	var rd *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return errs.Wrap(err, errs.KindInvalid, "es: encode index body")
		}
		rd = bytes.NewReader(b)
	}
	err := ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		opts := []func(*esapi.IndicesCreateRequest){ix.c.es.Indices.Create.WithContext(ctx)}
		if rd != nil {
			opts = append(opts, ix.c.es.Indices.Create.WithBody(rd))
		}
		return ix.c.es.Indices.Create(ix.name, opts...)
	}, nil)
	if re := asResponseError(err); re != nil && re.Type == "resource_already_exists_exception" {
		return nil
	}
	return err
}

// Put stores doc under id, replacing any previous version.
func (ix *Index[T]) Put(ctx context.Context, id string, doc T) error {
	b, err := json.Marshal(doc)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "es: encode document %s", id)
	}
	return ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return esapi.IndexRequest{Index: ix.name, DocumentID: id, Body: bytes.NewReader(b), Refresh: string(ix.o.refresh)}.Do(ctx, ix.c.es)
	}, nil)
}

// Create stores doc under id only if no document has that id yet; an
// existing one is an errs.KindConflict error.
func (ix *Index[T]) Create(ctx context.Context, id string, doc T) error {
	b, err := json.Marshal(doc)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "es: encode document %s", id)
	}
	return ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return esapi.CreateRequest{Index: ix.name, DocumentID: id, Body: bytes.NewReader(b), Refresh: string(ix.o.refresh)}.Do(ctx, ix.c.es)
	}, nil)
}

// Get returns the document with the given id, or an errs.KindNotFound error.
func (ix *Index[T]) Get(ctx context.Context, id string) (T, error) {
	var out struct {
		Found  bool `json:"found"`
		Source T    `json:"_source"`
	}
	err := ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return esapi.GetRequest{Index: ix.name, DocumentID: id}.Do(ctx, ix.c.es)
	}, &out)
	if err != nil {
		var zero T
		if errs.Is(err, errs.KindNotFound) {
			return zero, errs.NotFound("%s document %s not found", ix.name, id)
		}
		return zero, err
	}
	return out.Source, nil
}

// Delete removes the document with the given id, or returns an
// errs.KindNotFound error.
func (ix *Index[T]) Delete(ctx context.Context, id string) error {
	err := ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return esapi.DeleteRequest{Index: ix.name, DocumentID: id, Refresh: string(ix.o.refresh)}.Do(ctx, ix.c.es)
	}, nil)
	if errs.Is(err, errs.KindNotFound) {
		return errs.NotFound("%s document %s not found", ix.name, id)
	}
	return err
}

// Refresh makes every write so far searchable; use it in tests.
func (ix *Index[T]) Refresh(ctx context.Context) error {
	return ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return ix.c.es.Indices.Refresh(ix.c.es.Indices.Refresh.WithContext(ctx), ix.c.es.Indices.Refresh.WithIndex(ix.name))
	}, nil)
}

// Search describes a search. Query may be a Query, a BoolQuery, a
// RangeQuery or any value that encodes to a query clause; nil matches all.
type Search struct {
	Query any
	Sort  []Sort
	Size  int    // default 10
	After string // Result.Next of the previous page (needs Sort)
	// Aggs are aggregations, as in the DSL; results land in Result.Aggs.
	Aggs map[string]any
}

// Result is one page of search results.
type Result[T any] struct {
	Total int64 // matching documents (exact up to 10,000, then a lower bound)
	Hits  []Hit[T]
	// Next is a cursor for the following page (when Sort was given and the
	// page was full); pass it as Search.After.
	Next string
	Aggs map[string]json.RawMessage
}

// Hit is one matching document.
type Hit[T any] struct {
	ID     string
	Score  float64
	Source T
}

// Search runs a query and decodes the hits into T.
func (ix *Index[T]) Search(ctx context.Context, s Search) (Result[T], error) {
	body := map[string]any{}
	if s.Query != nil {
		body["query"] = s.Query
	}
	size := s.Size
	if size <= 0 {
		size = 10
	}
	body["size"] = size
	if len(s.Sort) > 0 {
		body["sort"] = s.Sort
	}
	if s.After != "" {
		after, err := decodeCursor(s.After)
		if err != nil {
			return Result[T]{}, err
		}
		body["search_after"] = after
	}
	if len(s.Aggs) > 0 {
		body["aggs"] = s.Aggs
	}
	b, err := json.Marshal(body)
	if err != nil {
		return Result[T]{}, errs.Wrap(err, errs.KindInvalid, "es: encode search")
	}
	var out struct {
		Hits struct {
			Total struct {
				Value int64 `json:"value"`
			} `json:"total"`
			Hits []struct {
				ID     string          `json:"_id"`
				Score  float64         `json:"_score"`
				Source json.RawMessage `json:"_source"`
				Sort   []any           `json:"sort"`
			} `json:"hits"`
		} `json:"hits"`
		Aggs map[string]json.RawMessage `json:"aggregations"`
	}
	err = ix.c.do(ctx, func(ctx context.Context) (*esapi.Response, error) {
		return ix.c.es.Search(ix.c.es.Search.WithContext(ctx), ix.c.es.Search.WithIndex(ix.name), ix.c.es.Search.WithBody(bytes.NewReader(b)))
	}, &out)
	if err != nil {
		return Result[T]{}, err
	}
	res := Result[T]{Total: out.Hits.Total.Value, Aggs: out.Aggs, Hits: make([]Hit[T], 0, len(out.Hits.Hits))}
	for _, h := range out.Hits.Hits {
		var doc T
		if err := json.Unmarshal(h.Source, &doc); err != nil {
			return Result[T]{}, errs.Wrap(err, errs.KindUnknown, "es: document %s does not decode", h.ID)
		}
		res.Hits = append(res.Hits, Hit[T]{ID: h.ID, Score: h.Score, Source: doc})
	}
	if n := len(out.Hits.Hits); n == size && len(s.Sort) > 0 && len(out.Hits.Hits[n-1].Sort) > 0 {
		next, _ := json.Marshal(out.Hits.Hits[n-1].Sort)
		res.Next = base64.RawURLEncoding.EncodeToString(next)
	}
	return res, nil
}

func decodeCursor(c string) ([]any, error) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	var v []any
	if err == nil {
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.UseNumber()
		err = dec.Decode(&v)
	}
	if err != nil {
		return nil, errs.Invalid("invalid search cursor").WithCode("invalid_cursor")
	}
	return v, nil
}

func asResponseError(err error) *ResponseError {
	if e, ok := errs.As(err); ok {
		if re, ok := e.Err.(*ResponseError); ok {
			return re
		}
	}
	return nil
}
