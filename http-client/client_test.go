package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/core/retry"
)

var _ app.Component = (*Client)(nil)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
var fast = WithBackoff(retry.Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond})

type balance struct {
	Account string `json:"account"`
	Minor   int64  `json:"minor"`
}

func gokodaError(w http.ResponseWriter, status int, code, msg string, details map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": msg, "details": details}})
}

// ledger is a fake API used through HandlerTransport.
func ledger(t *testing.T) (http.Handler, *atomic.Int32) {
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /balances/{id}", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.PathValue("id") == "missing" {
			gokodaError(w, 404, "account_not_found", "account missing not found", nil)
			return
		}
		_ = json.NewEncoder(w).Encode(balance{Account: r.PathValue("id"), Minor: 500})
	})
	mux.HandleFunc("POST /transfers", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var in map[string]any
		_ = json.NewDecoder(r.Body).Decode(&in)
		if in["amount"].(float64) > 1000 {
			gokodaError(w, 422, "insufficient_funds", "balance too low", map[string]string{"available": "500"})
			return
		}
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "tr_1", "amount": in["amount"], "key": r.Header.Get("Idempotency-Key")})
	})
	mux.HandleFunc("GET /echo", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"request_id": r.Header.Get(meta.HeaderRequestID),
			"caller":     r.Header.Get(meta.HeaderCaller),
			"api_key":    r.Header.Get("X-Api-Key"),
			"q":          r.URL.Query().Get("q"),
		})
	})
	mux.HandleFunc("DELETE /transfers/{id}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	mux.HandleFunc("GET /plain-error", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream exploded", 500)
	})
	mux.HandleFunc("GET /not-json", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("<html>")) })
	return mux, &calls
}

func client(t *testing.T, h http.Handler, opts ...Option) *Client {
	t.Helper()
	return New(Config{BaseURL: "http://ledger.internal/"}, append([]Option{quiet, fast, WithTransport(HandlerTransport(h))}, opts...)...)
}

func TestGetAndPost(t *testing.T) {
	h, _ := ledger(t)
	c := client(t, h)
	ctx := context.Background()

	b, err := Get[balance](ctx, c, "/balances/acc_1")
	if err != nil || b.Account != "acc_1" || b.Minor != 500 {
		t.Fatalf("Get = %+v, %v", b, err)
	}
	type transfer struct {
		ID     string `json:"id"`
		Amount int    `json:"amount"`
		Key    string `json:"key"`
	}
	tr, err := Post[map[string]int, transfer](ctx, c, "transfers", map[string]int{"amount": 50}, Header("Idempotency-Key", "k1"))
	if err != nil || tr.ID != "tr_1" || tr.Amount != 50 || tr.Key != "k1" {
		t.Fatalf("Post = %+v, %v", tr, err)
	}
	if _, err := Delete[struct{}](ctx, c, "/transfers/tr_1"); err != nil {
		t.Errorf("Delete with an empty 204 body: %v", err)
	}
}

func TestErrorsRoundTrip(t *testing.T) {
	h, _ := ledger(t)
	c := client(t, h)
	ctx := context.Background()

	_, err := Get[balance](ctx, c, "/balances/missing")
	if !errs.Is(err, errs.KindNotFound) || errs.Code(err) != "account_not_found" || errs.Message(err) != "account missing not found" {
		t.Errorf("404: kind %v code %s msg %q", errs.KindOf(err), errs.Code(err), errs.Message(err))
	}
	var re *ResponseError
	if !errors.As(err, &re) || re.Status != 404 {
		t.Errorf("ResponseError cause missing: %v", err)
	}

	_, err = Post[map[string]int, balance](ctx, c, "/transfers", map[string]int{"amount": 5000})
	e, _ := errs.As(err)
	if !errs.Is(err, errs.KindPrecondition) || errs.Code(err) != "insufficient_funds" || e.Details["available"] != "500" {
		t.Errorf("422: %v code %s details %v", errs.KindOf(err), errs.Code(err), e.Details)
	}

	_, err = Get[balance](ctx, c, "/plain-error")
	if errs.KindOf(err) != errs.KindUnknown || errs.Message(err) != "internal server error" || !strings.Contains(err.Error(), "upstream exploded") {
		t.Errorf("plain 500: %v / %q", err, errs.Message(err))
	}

	_, err = Get[balance](ctx, c, "/not-json")
	if err == nil || !strings.Contains(err.Error(), "not the expected JSON") {
		t.Errorf("bad JSON: %v", err)
	}
}

func TestKindOf(t *testing.T) {
	for status, kind := range map[int]errs.Kind{
		400: errs.KindInvalid, 401: errs.KindUnauthenticated, 403: errs.KindForbidden, 404: errs.KindNotFound,
		409: errs.KindConflict, 422: errs.KindPrecondition, 429: errs.KindExhausted, 503: errs.KindUnavailable,
		504: errs.KindUnavailable, 500: errs.KindUnknown, 418: errs.KindUnknown,
	} {
		if got := kindOf(status); got != kind {
			t.Errorf("kindOf(%d) = %v, want %v", status, got, kind)
		}
		if kind != errs.KindUnknown && kind != errs.KindUnavailable && errs.HTTPStatus(errs.New(kind, "")) != status {
			t.Errorf("kindOf(%d) is not the inverse of errs.HTTPStatus", status)
		}
	}
}

func TestPropagatesRequestIDCallerAndHeaders(t *testing.T) {
	h, _ := ledger(t)
	c := client(t, h, WithCaller("payrun"), WithHeader("X-Api-Key", "secret"))
	ctx := meta.WithRequestID(context.Background(), "req_abc")
	got, err := Get[map[string]string](ctx, c, "/echo", Query(url.Values{"q": {"x y"}}))
	if err != nil {
		t.Fatal(err)
	}
	if got["request_id"] != "req_abc" || got["caller"] != "payrun" || got["api_key"] != "secret" || got["q"] != "x y" {
		t.Errorf("headers = %v", got)
	}
}

// flaky fails the first n calls with status, then answers 200.
func flaky(n int32, status int) (http.Handler, *atomic.Int32) {
	var calls atomic.Int32
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if calls.Add(1) <= n {
			w.WriteHeader(status)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"body": string(body)})
	}), &calls
}

func TestRetries(t *testing.T) {
	ctx := context.Background()

	h, calls := flaky(2, 503)
	got, err := Get[map[string]string](ctx, client(t, h), "/x")
	if err != nil || calls.Load() != 3 {
		t.Fatalf("GET after two 503s: %v, %v, calls %d", got, err, calls.Load())
	}

	h, calls = flaky(5, 503)
	_, err = Get[map[string]string](ctx, client(t, h), "/x")
	if !errs.Is(err, errs.KindUnavailable) || calls.Load() != 3 {
		t.Errorf("gave up: %v after %d calls, want 3", err, calls.Load())
	}

	h, calls = flaky(1, 503)
	_, err = Post[string, map[string]string](ctx, client(t, h), "/x", "payload")
	if !errs.Is(err, errs.KindUnavailable) || calls.Load() != 1 {
		t.Errorf("POST without Idempotency-Key must not retry: %v, calls %d", err, calls.Load())
	}

	h, calls = flaky(1, 429)
	got, err = Post[string, map[string]string](ctx, client(t, h), "/x", "payload", Header("Idempotency-Key", "k"))
	if err != nil || calls.Load() != 2 || got["body"] != `"payload"` {
		t.Errorf("POST with Idempotency-Key retried with its body: %v, %v, calls %d", got, err, calls.Load())
	}

	h, calls = flaky(1, 404)
	if _, err = Get[map[string]string](ctx, client(t, h), "/x"); !errs.Is(err, errs.KindNotFound) || calls.Load() != 1 {
		t.Errorf("404 must not retry: calls %d", calls.Load())
	}

	h, calls = flaky(1, 503)
	c := New(Config{Retries: -1}, quiet, WithTransport(HandlerTransport(h)))
	if _, err = Get[map[string]string](ctx, c, "http://x/y"); !errs.Is(err, errs.KindUnavailable) || calls.Load() != 1 {
		t.Errorf("Retries -1 disables retries: calls %d", calls.Load())
	}
}

func TestNetworkErrorsAndTimeouts(t *testing.T) {
	ctx := context.Background()
	c := New(Config{BaseURL: "http://127.0.0.1:1", Retries: 1}, quiet, fast)
	if _, err := Get[balance](ctx, c, "/x"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("connection refused: %v (%v)", err, errs.KindOf(err))
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(time.Second):
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	c = New(Config{BaseURL: slow.URL, Timeout: 30 * time.Millisecond, Retries: -1}, quiet)
	start := time.Now()
	if _, err := Get[balance](ctx, c, "/x"); !errs.Is(err, errs.KindUnavailable) || time.Since(start) > 500*time.Millisecond {
		t.Errorf("per-attempt timeout: %v after %v", err, time.Since(start))
	}

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Get[balance](cctx, c, "/x"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled context: %v", err)
	}
}

func TestBodyReadableAfterDo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write([]byte("late body"))
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, Timeout: time.Second}, quiet)
	req, _ := http.NewRequest("GET", c.URL("/x"), nil)
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || string(b) != "late body" {
		t.Errorf("body = %q, %v (the attempt timeout must not cut a body still being read)", b, err)
	}
}

func TestResponseSizeLimit(t *testing.T) {
	big := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`"` + strings.Repeat("x", 100) + `"`))
	})
	c := New(Config{BaseURL: "http://x", MaxResponseBytes: 50}, quiet, WithTransport(HandlerTransport(big)))
	if _, err := Get[string](context.Background(), c, "/"); err == nil || !strings.Contains(err.Error(), "larger than 50") {
		t.Errorf("size limit: %v", err)
	}
}

func TestNewAndURL(t *testing.T) {
	c := New(Config{BaseURL: "https://api.example.com/v1/"})
	if c.URL("payruns") != "https://api.example.com/v1/payruns" || c.URL("/x") != "https://api.example.com/v1/x" || c.URL("http://other/y") != "http://other/y" {
		t.Errorf("URL resolution: %s %s", c.URL("payruns"), c.URL("/x"))
	}
	if New(Config{}).URL("/x") != "/x" {
		t.Error("no base URL")
	}
	if c.Name() != "http-client" || c.Start(context.Background()) != nil || c.Stop(context.Background()) != nil {
		t.Error("component methods")
	}
	defer func() {
		if recover() == nil {
			t.Error("relative BaseURL should panic")
		}
	}()
	New(Config{BaseURL: "ledger:8080"})
}

func TestDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if c.Timeout != 10*time.Second || c.Retries != 2 || c.MaxResponseBytes != 10<<20 || c.MaxIdleConns != 16 {
		t.Errorf("defaults = %+v", c)
	}
	if (Config{Retries: -1}).withDefaults().Retries != 0 {
		t.Error("Retries -1 should become 0")
	}
}
