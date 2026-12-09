package etcd_test

import (
	"context"
	"testing"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/etcd"
)

type finder struct {
	Registry discovery.Registry
	Resolver discovery.Resolver
	Client   *etcd.Client
}

func TestModuleProvidesRegistryAndResolver(t *testing.T) {
	t.Setenv("ETCD_ENDPOINTS", "etcd-1:2379,etcd-2:2379")
	f := &finder{}
	_, err := gokoda.New("search").
		Modules(etcd.Module()).
		Bind(func(b *gokoda.Binder) { b.Use(f) }).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if f.Client == nil || f.Registry != discovery.Registry(f.Client) || f.Resolver != discovery.Resolver(f.Client) {
		t.Fatalf("injected %+v", f)
	}
}
