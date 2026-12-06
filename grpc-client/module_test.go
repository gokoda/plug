package grpcclient_test

import (
	"context"
	"testing"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/gokoda/core/gokoda"
	grpcclient "github.com/gokoda/plug/grpc-client"
)

type upstreams struct {
	Payroll healthpb.HealthClient
}

func TestModuleProvidesTheGeneratedClient(t *testing.T) {
	t.Setenv("PAYROLL_GRPC_TARGET", "payroll:9090")
	u := &upstreams{}
	_, err := gokoda.New("search").
		Modules(grpcclient.Module("payroll", healthpb.NewHealthClient)).
		Bind(func(b *gokoda.Binder) { b.Use(u) }).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if u.Payroll == nil {
		t.Fatal("client not injected")
	}
	if _, err := gokoda.New("search").Modules(grpcclient.Module("ledger", healthpb.NewHealthClient)).Build(context.Background()); err == nil {
		t.Error("LEDGER_GRPC_TARGET is required")
	}
}
