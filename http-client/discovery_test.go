package httpclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

type hit struct {
	Server string `json:"server"`
	Host   string `json:"host"`
}

func serve(t *testing.T, name string) (string, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"server":"` + name + `","host":"` + r.Host + `"}`))
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), &calls
}

func register(t *testing.T, reg *discovery.Memory, id, addr string) discovery.Endpoint {
	t.Helper()
	e := discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolHTTP, ID: id, Addr: addr}
	if err := reg.Register(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestDiscoveryBaseURLBalancesAndFollowsChanges(t *testing.T) {
	ctx := context.Background()
	addrA, a := serve(t, "a")
	addrB, b := serve(t, "b")
	reg := discovery.NewMemory()
	epA := register(t, reg, "a", addrA)
	register(t, reg, "b", addrB)
	c := New(Config{BaseURL: "discovery://payroll/api"}, WithResolver(reg))
	defer c.Stop(ctx)

	for range 4 {
		h, err := Get[hit](ctx, c, "/payruns")
		if err != nil {
			t.Fatal(err)
		}
		if h.Host != "payroll" {
			t.Fatalf("Host = %q, want the service name", h.Host)
		}
	}
	if a.Load() != 2 || b.Load() != 2 {
		t.Fatalf("calls a=%d b=%d, want 2 each", a.Load(), b.Load())
	}

	_ = reg.Deregister(ctx, epA)
	// The watch applies the change shortly after; then only b is called.
	for deadline := time.Now().Add(2 * time.Second); len(*c.balancer("payroll").eps.Load()) != 1 && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	for range 4 {
		if h, err := Get[hit](ctx, c, "/payruns"); err != nil || h.Server != "b" {
			t.Fatalf("after deregistering a: %+v, %v", h, err)
		}
	}
}

func TestDiscoveryRetriesOnTheNextEndpoint(t *testing.T) {
	ctx := context.Background()
	addrB, _ := serve(t, "b")
	reg := discovery.NewMemory()
	register(t, reg, "a", "127.0.0.1:1") // nothing listens
	register(t, reg, "b", addrB)
	c := New(Config{BaseURL: "discovery://payroll"}, WithResolver(reg))
	defer c.Stop(ctx)
	for range 4 {
		if h, err := Get[hit](ctx, c, "/"); err != nil || h.Server != "b" {
			t.Fatalf("Get = %+v, %v", h, err)
		}
	}
}

func TestDiscoveryWithoutEndpoints(t *testing.T) {
	c := New(Config{BaseURL: "discovery://payroll", Retries: -1}, WithResolver(discovery.NewMemory()))
	_, err := Get[hit](context.Background(), c, "/")
	if !errs.Is(err, errs.KindUnavailable) || !strings.Contains(err.Error(), "no http endpoints registered for payroll") {
		t.Fatalf("Get = %v", err)
	}
}

func TestDiscoveryNeedsAResolver(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("New must panic for a discovery BaseURL without a resolver")
		}
	}()
	New(Config{BaseURL: "discovery://payroll"})
}

func TestDiscoveryURLInARequestWithoutAResolver(t *testing.T) {
	c := New(Config{Retries: -1})
	if _, err := Get[hit](context.Background(), c, "discovery://payroll/x"); !errs.Is(err, errs.KindInvalid) {
		t.Fatalf("Get = %v, want invalid", err)
	}
}
