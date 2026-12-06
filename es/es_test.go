package es

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v8/esapi"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/health"
)

var (
	_ app.Component  = (*Client)(nil)
	_ health.Checker = (*Client)(nil)
	_ app.Component  = (*Bulk[int])(nil)
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func js(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestQueries(t *testing.T) {
	cases := map[string]any{
		`{"match_all":{}}`:                                 MatchAll(),
		`{"match":{"name":"ada"}}`:                         Match("name", "ada"),
		`{"term":{"status":"paid"}}`:                       Term("status", "paid"),
		`{"terms":{"status":["paid","draft"]}}`:            Terms("status", "paid", "draft"),
		`{"exists":{"field":"note"}}`:                      Exists("note"),
		`{"range":{"net":{"gte":100,"lt":500}}}`:           Range("net").Gte(100).Lt(500),
		`{"bool":{"filter":[{"term":{"s":1}}]}}`:           Bool().Filter(Term("s", 1)),
		`[{"at":{"order":"desc"}},{"id":{"order":"asc"}}]`: By(Desc("at"), Asc("id")),
	}
	for want, q := range cases {
		if got := js(t, q); got != want {
			t.Errorf("got %s\nwant %s", got, want)
		}
	}
	b := Bool().Must(Match("n", "x")).Should(Term("a", 1)).MustNot(Exists("d")).Filter(Range("v").Gt(1).Lte(2))
	got := js(t, b)
	for _, part := range []string{`"must":[{"match":{"n":"x"}}]`, `"should":[{"term":{"a":1}}]`, `"must_not":[{"exists":{"field":"d"}}]`, `"filter":[{"range":{"v":{"gt":1,"lte":2}}}]`} {
		if !strings.Contains(got, part) {
			t.Errorf("bool %s misses %s", got, part)
		}
	}
	base := Bool().Filter(Term("a", 1))
	_ = base.Filter(Term("b", 2))
	if js(t, base) != `{"bool":{"filter":[{"term":{"a":1}}]}}` {
		t.Error("builders must not share slices")
	}
}

func response(status int, body string) *esapi.Response {
	return &esapi.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func TestResponseErrors(t *testing.T) {
	for status, kind := range map[int]errs.Kind{
		404: errs.KindNotFound, 409: errs.KindConflict, 400: errs.KindInvalid, 401: errs.KindUnauthenticated,
		403: errs.KindForbidden, 429: errs.KindExhausted, 503: errs.KindUnavailable, 418: errs.KindUnknown,
	} {
		err := responseError(response(status, `{"error":{"type":"some_exception","reason":"because"},"status":1}`))
		if errs.KindOf(err) != kind {
			t.Errorf("%d → %v, want %v", status, errs.KindOf(err), kind)
		}
		var re *ResponseError
		if !errors.As(err, &re) || re.Type != "some_exception" || re.Reason != "because" || re.Status != status {
			t.Errorf("cause = %+v", re)
		}
	}
	if re := asResponseError(responseError(response(404, `{"error":"plain string"}`))); re == nil || re.Reason != "plain string" {
		t.Errorf("string error body: %+v", re)
	}
}

func TestCursor(t *testing.T) {
	if _, err := decodeCursor("!!"); !errs.Is(err, errs.KindInvalid) {
		t.Error("bad cursor")
	}
	v, err := decodeCursor("WzE3MDAwMDAwMDAwMDAsImlkXzEiXQ") // [1700000000000,"id_1"]
	if err != nil || len(v) != 2 || v[0].(json.Number).String() != "1700000000000" {
		t.Errorf("cursor = %v, %v (large numbers must stay exact)", v, err)
	}
}

func TestUnreachableCluster(t *testing.T) {
	c, err := Open(context.Background(), Config{Addresses: []string{"http://127.0.0.1:1"}, MaxRetries: 1, RequestTimeout: time.Second}, quiet, WithName("search"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Name() != "search" || c.Native() == nil {
		t.Error("name/native")
	}
	if err := c.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Start = %v (%v)", err, errs.KindOf(err))
	}
	if _, err := NewIndex[map[string]any](c, "x").Get(context.Background(), "1"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Get = %v", err)
	}
	b := NewBulk[int](c, "x", BulkConfig{})
	if err := b.Index(context.Background(), "1", 1); !errs.Is(err, errs.KindUnavailable) {
		t.Error("Index before Start should fail")
	}
	_ = c.Stop(context.Background())
}

func TestDefaultsAndBadConfig(t *testing.T) {
	c := Config{}.withDefaults()
	if c.Addresses[0] != "http://localhost:9200" || c.MaxRetries != 3 || c.RequestTimeout != 10*time.Second {
		t.Errorf("defaults = %+v", c)
	}
	if _, err := Open(context.Background(), Config{CACertFile: "/nope.pem"}, quiet); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("missing CA file: %v", err)
	}
	if _, err := Open(context.Background(), Config{Addresses: []string{"::not a url"}}, quiet); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad address: %v", err)
	}
}
