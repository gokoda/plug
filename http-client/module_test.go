package httpclient_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/core/health"
	httpclient "github.com/gokoda/plug/http-client"
)

// bankClient is a service's own adapter around the bank's API.
type bankClient struct{ http *httpclient.Client }

func newBankClient(c *httpclient.Client) *bankClient { return &bankClient{http: c} }

func (b *bankClient) Balance(ctx context.Context) (map[string]any, error) {
	return httpclient.Get[map[string]any](ctx, b.http, "/balance")
}

type payouts struct{ Bank *bankClient }

func TestModuleProvidesTheWrapper(t *testing.T) {
	t.Setenv("BANK_HTTP_BASE_URL", "http://bank.test")
	t.Setenv("BANK_HTTP_RETRIES", "-1")
	p := &payouts{}
	_, err := gokoda.New("payroll").
		Modules(httpclient.Module("bank", newBankClient, httpclient.WithTransport(httpclient.HandlerTransport(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host != "bank.test" || r.URL.Path != "/balance" || r.Header.Get("X-Caller") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"minor":500}`))
		}))))).
		Bind(func(b *gokoda.Binder) { b.Use(p) }).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Bank.Balance(context.Background())
	if err != nil || got["minor"] != float64(500) {
		t.Errorf("Balance = %v, %v", got, err)
	}
}

func TestModuleUsesTheServiceResolver(t *testing.T) {
	t.Setenv("BANK_HTTP_BASE_URL", "discovery://bank")
	_, err := gokoda.New("payroll").
		Modules(httpclient.Module("BANK", func(c *httpclient.Client) *httpclient.Client { return c })).
		Bind(func(b *gokoda.Binder) { b.Provide(func() discovery.Resolver { return discovery.NewMemory() }) }).
		Build(context.Background())
	if err != nil {
		t.Fatalf("with a resolver: %v", err)
	}
	_, err = gokoda.New("payroll").
		Modules(httpclient.Module("BANK", func(c *httpclient.Client) *httpclient.Client { return c })).
		Bind(func(b *gokoda.Binder) { b.Use(&bankUser{}) }).
		Build(context.Background())
	if !errs.Is(err, errs.KindInvalid) {
		t.Fatalf("without a resolver: %v, want invalid", err)
	}
}

type bankUser struct{ Bank *httpclient.Client }

// watchRecorder is a resolver that keeps the contexts it watches with.
type watchRecorder struct {
	*discovery.Memory
	ctxs chan context.Context
}

func (w *watchRecorder) Watch(ctx context.Context, service, protocol string) (<-chan []discovery.Endpoint, error) {
	w.ctxs <- ctx
	return w.Memory.Watch(ctx, service, protocol)
}

func TestModuleClientStopsWithTheService(t *testing.T) {
	t.Setenv("BANK_HTTP_BASE_URL", "discovery://bank")
	t.Setenv("BANK_HTTP_RETRIES", "-1")
	t.Setenv("LOG_LEVEL", "error")
	res := &watchRecorder{Memory: discovery.NewMemory(), ctxs: make(chan context.Context, 1)}
	p := &payouts{}
	svc := gokoda.New("payroll").
		Modules(httpclient.Module("BANK", newBankClient)).
		Bind(func(b *gokoda.Binder) {
			b.Provide(func() discovery.Resolver { return res })
			b.Use(p)
		})
	ctx, cancel := context.WithCancel(context.Background())
	a, err := svc.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	for deadline := time.Now().Add(5 * time.Second); a.Health().Check(ctx).Status != health.StatusUp; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the service did not start")
		}
	}
	_, _ = p.Bank.Balance(context.Background()) // no endpoints, but it starts the watch
	watchCtx := <-res.ctxs
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-watchCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("the client's watch outlived the service")
	}
}
