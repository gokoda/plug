package grpcclient

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

// countingHealth is a health service that counts the calls it serves.
type countingHealth struct {
	healthpb.UnimplementedHealthServer
	calls atomic.Int64
}

func (h *countingHealth) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	h.calls.Add(1)
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func serveHealth(t *testing.T) (string, *countingHealth) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &countingHealth{}
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, h)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return ln.Addr().String(), h
}

func TestDiscoveryTargetBalancesAndFollowsChanges(t *testing.T) {
	ctx := context.Background()
	addrA, a := serveHealth(t)
	addrB, b := serveHealth(t)
	reg := discovery.NewMemory()
	epA := discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolGRPC, ID: "a", Addr: addrA}
	_ = reg.Register(ctx, epA)
	_ = reg.Register(ctx, discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolGRPC, ID: "b", Addr: addrB})
	_ = reg.Register(ctx, discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolHTTP, ID: "a", Addr: "127.0.0.1:1"}) // not grpc: ignored

	conn, err := Dial(ctx, Config{Target: "discovery:///payroll"}, WithResolver(reg))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Stop(ctx)
	client := healthpb.NewHealthClient(conn)
	call := func() {
		t.Helper()
		if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	// Round-robin reaches both once both are connected.
	for deadline := time.Now().Add(5 * time.Second); (a.calls.Load() == 0 || b.calls.Load() == 0) && time.Now().Before(deadline); {
		call()
	}
	if a.calls.Load() == 0 || b.calls.Load() == 0 {
		t.Fatalf("calls a=%d b=%d, want both", a.calls.Load(), b.calls.Load())
	}

	// Once a deregisters, calls go to b only.
	_ = reg.Deregister(ctx, epA)
	time.Sleep(200 * time.Millisecond)
	before := a.calls.Load()
	for range 20 {
		call()
	}
	if a.calls.Load() != before {
		t.Fatalf("a got %d calls after deregistering", a.calls.Load()-before)
	}
}

func TestDiscoveryTargetWithoutEndpoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	conn, err := Dial(ctx, Config{Target: "discovery:///ledger", Retries: -1}, WithResolver(discovery.NewMemory()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Stop(ctx)
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if !errs.Is(err, errs.KindUnavailable) || !strings.Contains(err.Error(), "no grpc endpoints registered for ledger") {
		t.Fatalf("call with no endpoints = %v", err)
	}
}

func TestDiscoveryTargetNeedsAResolver(t *testing.T) {
	if _, err := Dial(context.Background(), Config{Target: "discovery:///payroll"}); !errs.Is(err, errs.KindInvalid) {
		t.Fatalf("Dial = %v, want invalid", err)
	}
}
