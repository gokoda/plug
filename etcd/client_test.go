package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

func TestDefaults(t *testing.T) {
	c := Config{Prefix: "services/", TTL: time.Second}.withDefaults()
	if c.Prefix != "/services" || c.TTL != 2*time.Second || c.DialTimeout != 5*time.Second || c.Endpoints[0] != "localhost:2379" {
		t.Fatalf("defaults = %+v", c)
	}
}

func TestKey(t *testing.T) {
	c, err := Open(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	key, err := c.key(discovery.Endpoint{Service: "payroll", Protocol: "grpc", ID: "pod-1"})
	if err != nil || key != "/gokoda/services/payroll/grpc/pod-1" {
		t.Fatalf("key = %q, %v", key, err)
	}
	for _, e := range []discovery.Endpoint{
		{Service: "", Protocol: "grpc", ID: "a"},
		{Service: "pay/roll", Protocol: "grpc", ID: "a"},
		{Service: "payroll", Protocol: "grpc", ID: ""},
	} {
		if _, err := c.key(e); !errs.Is(err, errs.KindInvalid) {
			t.Errorf("key(%+v) = %v, want invalid", e, err)
		}
	}
}

func TestOpenRejects(t *testing.T) {
	if _, err := Open(context.Background(), Config{Endpoints: []string{"a:2379", " "}}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("empty endpoint: %v", err)
	}
	if _, err := Open(context.Background(), Config{TLSCAFile: "/nonexistent.pem"}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("missing CA file: %v", err)
	}
}

func TestNotStarted(t *testing.T) {
	ctx := context.Background()
	c, _ := Open(ctx, Config{})
	e := discovery.Endpoint{Service: "payroll", Protocol: "grpc", ID: "a", Addr: "a:1"}
	if err := c.Register(ctx, e); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Register = %v", err)
	}
	if _, err := c.Resolve(ctx, "payroll", "grpc"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Resolve = %v", err)
	}
	if err := c.Check(ctx); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("Check = %v", err)
	}
	if err := c.Stop(ctx); err != nil {
		t.Errorf("Stop = %v", err)
	}
}

func TestStartFailsWithoutEtcd(t *testing.T) {
	c, _ := Open(context.Background(), Config{Endpoints: []string{"127.0.0.1:1"}, DialTimeout: 300 * time.Millisecond})
	if err := c.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("Start = %v, want unavailable", err)
	}
}
