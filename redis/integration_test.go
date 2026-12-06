//go:build integration

package redis_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/redis"
	"github.com/gokoda/plug/redis/cache"
	"github.com/gokoda/plug/redis/idem"
)

var addr string

func TestMain(m *testing.M) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "redis:7-alpine",
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForLog("Ready to accept connections").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start redis container:", err)
		os.Exit(1)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "6379/tcp")
	addr = host + ":" + port.Port()
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

func open(t *testing.T, prefix string) *redis.Client {
	t.Helper()
	c, err := redis.Open(context.Background(), redis.Config{Addrs: []string{addr}, KeyPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return c
}

func TestIntegrationStore(t *testing.T) {
	c := open(t, "t1:")
	ctx := context.Background()
	if _, err := c.Get(ctx, "k"); !errs.Is(err, errs.KindNotFound) {
		t.Fatalf("missing key: %v", err)
	}
	if err := c.Set(ctx, "k", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if b, err := c.Get(ctx, "k"); err != nil || string(b) != "v" {
		t.Errorf("Get = %q, %v", b, err)
	}
	if raw, _ := c.Native().Get(ctx, "t1:k").Result(); raw != "v" {
		t.Error("keys must carry the prefix")
	}
	if ok, err := c.SetNX(ctx, "k", []byte("x"), time.Minute); ok || err != nil {
		t.Errorf("SetNX on existing = %v, %v", ok, err)
	}
	if ok, err := c.SetNX(ctx, "n", []byte("x"), time.Minute); !ok || err != nil {
		t.Errorf("SetNX on new = %v, %v", ok, err)
	}
	time.Sleep(1100 * time.Millisecond)
	if _, err := c.Get(ctx, "k"); !errs.Is(err, errs.KindNotFound) {
		t.Error("TTL not applied")
	}
	if err := c.Delete(ctx, "n", "missing"); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err != nil {
		t.Error(err)
	}
}

type balance struct {
	Minor int64 `json:"minor"`
}

func TestIntegrationCacheAndIdem(t *testing.T) {
	c := open(t, "t2:")
	ctx := context.Background()
	loads := 0
	for range 3 {
		v, err := cache.GetOrLoad(ctx, c, "bal", time.Minute, func(context.Context) (balance, error) {
			loads++
			return balance{42}, nil
		})
		if err != nil || v.Minor != 42 {
			t.Fatal(v, err)
		}
	}
	if loads != 1 {
		t.Errorf("loads = %d", loads)
	}
	runs := 0
	for range 2 {
		v, err := idem.Do(ctx, c, "tr:key1", time.Minute, func(context.Context) (balance, error) { runs++; return balance{7}, nil })
		if err != nil || v.Minor != 7 {
			t.Fatal(v, err)
		}
	}
	if runs != 1 {
		t.Errorf("runs = %d", runs)
	}
}

func TestIntegrationSpans(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	c := open(t, "t3:")
	_, _ = c.Get(context.Background(), "nothing")
	_ = c.Set(context.Background(), "k", []byte("v"), time.Minute)
	var names []string
	for _, s := range spans.Ended() {
		names = append(names, s.Name()+":"+s.Status().Code.String())
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "get:Unset") || !strings.Contains(joined, "set:Unset") {
		t.Errorf("spans = %v (a miss is not an error)", names)
	}
}
