package httpserver_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/gokoda"
	httpserver "github.com/gokoda/plug/http-server"
)

func TestRegistersWhileRunning(t *testing.T) {
	ctx := context.Background()
	reg := discovery.NewMemory()
	srv := httpserver.New(httpserver.Config{Addr: "127.0.0.1:0"}, httpserver.WithRegistry(reg, "payroll"))
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eps, _ := reg.Resolve(ctx, "payroll", discovery.ProtocolHTTP)
	if len(eps) != 1 || eps[0].Addr != srv.Addr() || eps[0].ID != discovery.InstanceID() {
		t.Fatalf("registered %+v, want %s", eps, srv.Addr())
	}
	if err := srv.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if eps, _ := reg.Resolve(ctx, "payroll", discovery.ProtocolHTTP); len(eps) != 0 {
		t.Fatalf("still registered after Stop: %+v", eps)
	}
}

func TestAdvertiseAddr(t *testing.T) {
	ctx := context.Background()
	reg := discovery.NewMemory()
	srv := httpserver.New(httpserver.Config{Addr: "127.0.0.1:0", AdvertiseAddr: "payroll-1.internal"}, httpserver.WithRegistry(reg, "payroll"))
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop(ctx)
	eps, _ := reg.Resolve(ctx, "payroll", discovery.ProtocolHTTP)
	if _, port, _ := net.SplitHostPort(srv.Addr()); len(eps) != 1 || eps[0].Addr != "payroll-1.internal:"+port {
		t.Fatalf("registered %+v", eps)
	}
}

type failingRegistry struct{ discovery.Registry }

func (failingRegistry) Register(context.Context, discovery.Endpoint) error {
	return errs.Unavailable("registry down")
}

func TestStartFailsWhenRegistrationFails(t *testing.T) {
	srv := httpserver.New(httpserver.Config{Addr: "127.0.0.1:0"}, httpserver.WithRegistry(failingRegistry{}, "payroll"))
	if err := srv.Start(context.Background()); !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("Start = %v", err)
	}
}

func TestModuleRegistersWithTheServiceRegistry(t *testing.T) {
	t.Setenv("HTTP_SERVER_ADDR", "127.0.0.1:0")
	t.Setenv("LOG_LEVEL", "warn")
	reg := discovery.NewMemory()
	ref := &serverRef{}
	svc := gokoda.New("payroll").
		Modules(httpserver.Module()).
		Bind(func(b *gokoda.Binder) {
			b.Provide(func() discovery.Registry { return reg })
			b.Use(ref)
		})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	var eps []discovery.Endpoint
	for deadline := time.Now().Add(5 * time.Second); len(eps) == 0 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		eps, _ = reg.Resolve(ctx, "payroll", discovery.ProtocolHTTP)
	}
	if len(eps) != 1 || eps[0].Addr != ref.Server.Addr() {
		t.Fatalf("registered %+v", eps)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if eps, _ := reg.Resolve(context.Background(), "payroll", discovery.ProtocolHTTP); len(eps) != 0 {
		t.Fatalf("still registered after shutdown: %+v", eps)
	}
}
