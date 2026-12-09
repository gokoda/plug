package httpclient_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/gokoda"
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
