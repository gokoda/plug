package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/health"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
)

var (
	_ app.Component = (*Engine)(nil)
	_ *Engine       = (*Server)(nil) // the old name still works
)

type errResp struct {
	Error struct {
		Code      string            `json:"code"`
		Message   string            `json:"message"`
		Details   map[string]string `json:"details"`
		RequestID string            `json:"request_id"`
	} `json:"error"`
}

func do(t *testing.T, h http.Handler, method, path string, body string, hdr ...string) (*httptest.ResponseRecorder, errResp) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rd)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var e errResp
	_ = json.Unmarshal(rec.Body.Bytes(), &e)
	return rec, e
}

func quietLogs(buf *bytes.Buffer) Option {
	return WithLogger(log.New(log.Config{Output: buf, Level: "debug"}))
}

type payRun struct {
	ID     string `json:"id"`
	Amount int64  `json:"amount"`
}

func (p payRun) Validate() error {
	if p.Amount <= 0 {
		return errs.Invalid("amount must be positive").WithDetail("field", "amount")
	}
	return nil
}

func newTestServer() *Server {
	s := New(Config{})
	s.HandleFunc("GET /payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
		if r.PathValue("id") == "missing" {
			return errs.NotFound("pay run %s not found", r.PathValue("id")).WithCode("payrun_not_found")
		}
		return JSON(w, http.StatusOK, payRun{ID: r.PathValue("id"), Amount: 5})
	})
	s.HandleFunc("POST /payruns", func(w http.ResponseWriter, r *http.Request) error {
		var p payRun
		if err := Decode(r, &p); err != nil {
			return err
		}
		return JSON(w, http.StatusCreated, p)
	})
	s.HandleFunc("GET /boom", func(w http.ResponseWriter, r *http.Request) error {
		return errors.New("database password is hunter2") // a bug: must not leak
	})
	s.HandleFunc("GET /panic", func(w http.ResponseWriter, r *http.Request) error {
		panic("nil map")
	})
	s.HandleFunc("GET /late", func(w http.ResponseWriter, r *http.Request) error {
		w.WriteHeader(http.StatusAccepted)
		return errs.Invalid("too late to report")
	})
	s.Handle("GET /plain", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hi " + meta.RequestID(r.Context())))
	}))
	return s
}

func TestRoutesAndJSON(t *testing.T) {
	h := newTestServer().Handler()
	rec, _ := do(t, h, "GET", "/payruns/run_1", "")
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("status %d, type %s", rec.Code, rec.Header().Get("Content-Type"))
	}
	var p payRun
	_ = json.Unmarshal(rec.Body.Bytes(), &p)
	if p.ID != "run_1" {
		t.Errorf("body = %s", rec.Body)
	}
}

func TestErrorsBecomeJSON(t *testing.T) {
	h := newTestServer().Handler()

	rec, e := do(t, h, "GET", "/payruns/missing", "", meta.HeaderRequestID, "req_given")
	if rec.Code != 404 || e.Error.Code != "payrun_not_found" || e.Error.Message != "pay run missing not found" || e.Error.RequestID != "req_given" {
		t.Errorf("not found: %d %+v", rec.Code, e)
	}

	rec, e = do(t, h, "GET", "/boom", "")
	if rec.Code != 500 || e.Error.Message != "internal error" || strings.Contains(rec.Body.String(), "hunter2") {
		t.Errorf("unknown error leaked or wrong status: %d %s", rec.Code, rec.Body)
	}

	rec, e = do(t, h, "GET", "/panic", "")
	if rec.Code != 500 || e.Error.Message != "internal error" {
		t.Errorf("panic: %d %s", rec.Code, rec.Body)
	}

	rec, _ = do(t, h, "GET", "/late", "")
	if rec.Code != http.StatusAccepted || rec.Body.Len() != 0 {
		t.Errorf("an error after writing must not write a second response: %d %q", rec.Code, rec.Body)
	}
}

func TestNotFoundAndMethodNotAllowedAreJSON(t *testing.T) {
	h := newTestServer().Handler()
	rec, e := do(t, h, "GET", "/nope", "")
	if rec.Code != 404 || e.Error.Code != "route_not_found" {
		t.Errorf("404: %d %s", rec.Code, rec.Body)
	}
	rec, e = do(t, h, "DELETE", "/payruns/run_1", "")
	if rec.Code != 405 || e.Error.Code != "method_not_allowed" || rec.Header().Get("Allow") == "" {
		t.Errorf("405: %d %s allow=%q", rec.Code, rec.Body, rec.Header().Get("Allow"))
	}
}

func TestDecode(t *testing.T) {
	h := newTestServer().Handler()
	tests := []struct {
		body, code string
		status     int
	}{
		{`{"id":"run_1","amount":5}`, "", 201},
		{`{"id":"run_1","amount":5,"unknown":true}`, "", 201},
		{`{"id":"run_1","amount":0}`, "invalid", 400},
		{`{"id":`, "invalid_json", 400},
		{`not json`, "invalid_json", 400},
		{`{"amount":"five"}`, "invalid_field", 400},
		{``, "body_required", 400},
		{`{"id":"run_1","amount":5} `, "", 201},
		{`{"id":"run_1","amount":5} {"id":"run_2"}`, "invalid_json", 400},
		{`{"id":"run_1","amount":5}x`, "invalid_json", 400},
	}
	for _, tt := range tests {
		rec, e := do(t, h, "POST", "/payruns", tt.body)
		if rec.Code != tt.status || e.Error.Code != tt.code {
			t.Errorf("body %q: %d %s", tt.body, rec.Code, rec.Body)
		}
	}
	_, e := do(t, h, "POST", "/payruns", `{"amount":0}`)
	if e.Error.Details["field"] != "amount" {
		t.Errorf("Validate details lost: %+v", e)
	}

	small := New(Config{MaxBodyBytes: 10})
	small.HandleFunc("POST /x", func(w http.ResponseWriter, r *http.Request) error {
		var v map[string]any
		return Decode(r, &v)
	})
	rec, e := do(t, small.Handler(), "POST", "/x", `{"a":"0123456789"}`)
	if rec.Code != 400 || e.Error.Code != "body_too_large" {
		t.Errorf("body limit: %d %s", rec.Code, rec.Body)
	}
}

func TestRequestIDAndCaller(t *testing.T) {
	var buf bytes.Buffer
	s := New(Config{}, quietLogs(&buf))
	s.HandleFunc("GET /who", func(w http.ResponseWriter, r *http.Request) error {
		log.Info(r.Context(), "inside")
		log.FromContext(r.Context()).Info("without the context") // the logger carries them too
		return JSON(w, 200, map[string]string{"id": meta.RequestID(r.Context()), "caller": meta.Caller(r.Context())})
	})
	ctx := log.WithContext(context.Background(), log.New(log.Config{Output: &buf}))
	h := s.Handler()

	req := httptest.NewRequest("GET", "/who", nil).WithContext(ctx)
	req.Header.Set(meta.HeaderCaller, "ledger")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var got map[string]string
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if !strings.HasPrefix(got["id"], "req_") || rec.Header().Get(meta.HeaderRequestID) != got["id"] || got["caller"] != "ledger" {
		t.Errorf("generated id/caller: %v, header %q", got, rec.Header().Get(meta.HeaderRequestID))
	}
	if !strings.Contains(buf.String(), `"request_id":"`+got["id"]) {
		t.Errorf("handler log line lacks the request id: %s", buf.String())
	}
	if !strings.Contains(buf.String(), `"msg":"http request"`) || !strings.Contains(buf.String(), `"status":200`) {
		t.Errorf("no access log line: %s", buf.String())
	}
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.Count(line, `"request_id"`) != 1 || strings.Count(line, `"caller"`) != 1 {
			t.Errorf("request_id and caller must appear once: %s", line)
		}
	}

	long := strings.Repeat("x", 200)
	rec, _ = do(t, h, "GET", "/who", "", meta.HeaderRequestID, long)
	if rec.Header().Get(meta.HeaderRequestID) == long {
		t.Error("an oversized request id should be replaced")
	}
}

func TestMiddlewareOrder(t *testing.T) {
	var order []string
	mw := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name+":"+meta.RequestID(r.Context())[:4])
				next.ServeHTTP(w, r)
			})
		}
	}
	s := New(Config{}, WithMiddleware(mw("a"), mw("b")))
	s.HandleFunc("GET /x", func(w http.ResponseWriter, r *http.Request) error { return nil })
	do(t, s.Handler(), "GET", "/x", "")
	if strings.Join(order, ",") != "a:req_,b:req_" {
		t.Errorf("order = %v (user middleware must run after the request ID)", order)
	}
}

func TestHealthEndpoints(t *testing.T) {
	s := New(Config{})
	rec, _ := do(t, s.Handler(), "GET", "/healthz", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Errorf("healthz: %d %s", rec.Code, rec.Body)
	}
	rec, _ = do(t, s.Handler(), "GET", "/livez", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Errorf("livez: %d %s", rec.Code, rec.Body)
	}
	rec, _ = do(t, s.Handler(), "GET", "/readyz", "")
	if rec.Code != 200 {
		t.Errorf("readyz without registry: %d", rec.Code)
	}

	var reg health.Registry
	var down atomic.Bool
	reg.Add("db", func(context.Context) error {
		if down.Load() {
			return errors.New("connection refused")
		}
		return nil
	})
	s = New(Config{}, WithHealth(&reg))
	if rec, _ := do(t, s.Handler(), "GET", "/readyz", ""); rec.Code != 200 {
		t.Errorf("ready: %d %s", rec.Code, rec.Body)
	}
	down.Store(true)
	rec, _ = do(t, s.Handler(), "GET", "/readyz", "")
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), "connection refused") {
		t.Errorf("not ready: %d %s", rec.Code, rec.Body)
	}
}

func TestStartServeStop(t *testing.T) {
	var buf bytes.Buffer
	s := New(Config{Addr: "127.0.0.1:0"}, quietLogs(&buf))
	release := make(chan struct{})
	s.HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) error {
		<-release
		return JSON(w, 200, "done")
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	url := "http://" + s.Addr()

	resp, err := http.Get(url + "/healthz")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("healthz over the network: %v %v", resp, err)
	}
	resp.Body.Close()

	// An in-flight request finishes during graceful shutdown.
	result := make(chan int, 1)
	go func() {
		r, err := http.Get(url + "/slow")
		if err != nil {
			result <- -1
			return
		}
		r.Body.Close()
		result <- r.StatusCode
	}()
	time.Sleep(50 * time.Millisecond)
	stopped := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stopped <- s.Stop(ctx)
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	if code := <-result; code != 200 {
		t.Errorf("in-flight request got %d", code)
	}
	if err := <-stopped; err != nil {
		t.Errorf("Stop: %v", err)
	}
	if _, err := http.Get(url + "/healthz"); err == nil {
		t.Error("server still accepting after Stop")
	}
}

func TestStartFailsWhenPortTaken(t *testing.T) {
	a := New(Config{Addr: "127.0.0.1:0"}, quietLogs(&bytes.Buffer{}))
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(context.Background())
	b := New(Config{Addr: a.Addr()}, quietLogs(&bytes.Buffer{}))
	if err := b.Start(context.Background()); err == nil {
		t.Error("second server on the same port should fail to start")
	}
	if err := New(Config{}).Stop(context.Background()); err != nil {
		t.Error("Stop before Start should be a no-op")
	}
}

func TestDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if c.Addr != ":8080" || c.MaxBodyBytes != 1<<20 || c.ReadHeaderTimeout != 10*time.Second || c.IdleTimeout != 2*time.Minute {
		t.Errorf("defaults = %+v", c)
	}
	if s := New(Config{}, WithName("admin")); s.Name() != "admin" || s.Addr() != "" {
		t.Error("name/addr")
	}
}
