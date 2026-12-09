//go:build integration

package etcd

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gokoda/core/discovery"
)

var endpoint string

func TestMain(m *testing.M) {
	ctx := context.Background()
	server, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "quay.io/coreos/etcd:v3.6.5",
			Cmd: []string{"etcd",
				"--listen-client-urls", "http://0.0.0.0:2379",
				"--advertise-client-urls", "http://0.0.0.0:2379"},
			ExposedPorts: []string{"2379/tcp"},
			WaitingFor:   wait.ForLog("ready to serve client requests").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start etcd:", err)
		os.Exit(1)
	}
	endpoint, err = server.PortEndpoint(ctx, "2379/tcp", "")
	if err != nil {
		fmt.Fprintln(os.Stderr, "etcd endpoint:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = server.Terminate(ctx)
	os.Exit(code)
}

// start returns a started client whose endpoints live under a prefix of
// their own, so tests don't see each other's.
func start(t *testing.T, prefix string) *Client {
	t.Helper()
	c, err := Open(context.Background(), Config{Endpoints: []string{endpoint}, Prefix: prefix, TTL: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return c
}

func addrs(eps []discovery.Endpoint) string {
	var out []string
	for _, e := range eps {
		out = append(out, e.Addr)
	}
	return strings.Join(out, ",")
}

// await reads ch until a list with the given addresses arrives.
func await(t *testing.T, ch <-chan []discovery.Endpoint, want string, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	last := "(nothing)"
	for {
		select {
		case eps, ok := <-ch:
			if !ok {
				t.Fatalf("watch closed waiting for %q", want)
			}
			if last = addrs(eps); last == want {
				return
			}
		case <-deadline:
			t.Fatalf("waiting for %q; last %q", want, last)
		}
	}
}

func TestRegisterResolveWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := start(t, "/t1"), start(t, "/t1")
	if err := client.Check(ctx); err != nil {
		t.Fatal(err)
	}
	ch, err := client.Watch(ctx, "payroll", discovery.ProtocolGRPC)
	if err != nil {
		t.Fatal(err)
	}
	await(t, ch, "", time.Second)

	a := discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolGRPC, ID: "a", Addr: "10.0.0.1:9090", Meta: map[string]string{"version": "1.2.0"}}
	b := discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolGRPC, ID: "b", Addr: "10.0.0.2:9090"}
	h := discovery.Endpoint{Service: "payroll", Protocol: discovery.ProtocolHTTP, ID: "a", Addr: "10.0.0.1:8080"}
	for _, e := range []discovery.Endpoint{a, b, h} {
		if err := server.Register(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	await(t, ch, "10.0.0.1:9090,10.0.0.2:9090", 5*time.Second)

	eps, err := client.Resolve(ctx, "payroll", discovery.ProtocolHTTP)
	if err != nil || addrs(eps) != "10.0.0.1:8080" {
		t.Fatalf("Resolve http = %v, %v", eps, err)
	}
	eps, _ = client.Resolve(ctx, "payroll", discovery.ProtocolGRPC)
	if eps[0].Meta["version"] != "1.2.0" || eps[0].Service != "payroll" {
		t.Fatalf("endpoint = %+v", eps[0])
	}
	// payroll-v2 shares the name's prefix but is another service.
	_ = server.Register(ctx, discovery.Endpoint{Service: "payroll-v2", Protocol: discovery.ProtocolGRPC, ID: "x", Addr: "10.0.0.3:9090"})

	if err := server.Deregister(ctx, a); err != nil {
		t.Fatal(err)
	}
	await(t, ch, "10.0.0.2:9090", 5*time.Second)
}

func TestStopWithdrawsEndpoints(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := start(t, "/t2"), start(t, "/t2")
	_ = server.Register(ctx, discovery.Endpoint{Service: "ledger", Protocol: "grpc", ID: "a", Addr: "10.0.0.1:9090"})
	ch, _ := client.Watch(ctx, "ledger", "grpc")
	await(t, ch, "10.0.0.1:9090", time.Second)
	if err := server.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	await(t, ch, "", time.Second) // revoked, not waiting for the TTL
}

func TestDeadProcessExpires(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := start(t, "/t3"), start(t, "/t3")
	_ = server.Register(ctx, discovery.Endpoint{Service: "ledger", Protocol: "grpc", ID: "a", Addr: "10.0.0.1:9090"})
	ch, _ := client.Watch(ctx, "ledger", "grpc")
	await(t, ch, "10.0.0.1:9090", time.Second)
	// Die without revoking: the keep-alives stop and the lease runs out.
	server.stopLease()
	<-server.leaseDone
	_ = server.cli.Close()
	server.cli = nil
	await(t, ch, "", 6*time.Second)
}

func TestLostLeaseRegistersAgain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client := start(t, "/t4"), start(t, "/t4")
	_ = server.Register(ctx, discovery.Endpoint{Service: "ledger", Protocol: "grpc", ID: "a", Addr: "10.0.0.1:9090"})
	ch, _ := client.Watch(ctx, "ledger", "grpc")
	await(t, ch, "10.0.0.1:9090", time.Second)
	server.mu.Lock()
	lease := server.lease
	server.mu.Unlock()
	if _, err := client.cli.Revoke(ctx, lease); err != nil { // as if etcd had expired it
		t.Fatal(err)
	}
	await(t, ch, "", time.Second)
	await(t, ch, "10.0.0.1:9090", 10*time.Second)
}

func TestStopEndsWatches(t *testing.T) {
	c := start(t, "/t5")
	ch, err := c.Watch(context.Background(), "ledger", "grpc")
	if err != nil {
		t.Fatal(err)
	}
	<-ch // the initial list
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("an update after Stop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the watch outlived the client")
	}
}
