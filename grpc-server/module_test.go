package grpcserver

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/gokoda"
)

type prefixer struct{ Prefix string }

// echoService registers the test echo service; its use case is injected.
type echoService struct {
	Words      *prefixer
	registered bool
}

func (e *echoService) Register(r grpc.ServiceRegistrar) {
	e.registered = e.Words != nil
	r.RegisterService(&echoDesc, e)
}

type grpcRef struct{ Server *Server }

func TestModuleServesServices(t *testing.T) {
	t.Setenv("GRPC_SERVER_ADDR", "127.0.0.1:0")
	t.Setenv("LOG_LEVEL", "warn")
	echo, ref := &echoService{}, &grpcRef{}
	svc := gokoda.New("echo").
		Modules(Module(WithServices(echo))).
		Bind(func(b *gokoda.Binder) { b.Use(ref) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	if _, err := svc.Build(ctx); err != nil {
		t.Fatal(err)
	}
	if !echo.registered {
		t.Fatal("services must be injected before Register")
	}
	go func() { done <- svc.Run(ctx) }()
	var addr string
	for deadline := time.Now().Add(5 * time.Second); addr == "" && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		addr = ref.Server.Addr()
	}
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	resp := new(wrapperspb.StringValue)
	if err := conn.Invoke(ctx, "/test.Echo/Say", wrapperspb.String("hi"), resp); err != nil || resp.Value != "echo:hi" {
		t.Errorf("Say = %q, %v", resp.Value, err)
	}
	var hc *healthpb.HealthCheckResponse
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if hc, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err == nil && hc.Status == healthpb.HealthCheckResponse_SERVING {
			break
		}
	}
	if hc.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("health = %v, %v", hc, err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
