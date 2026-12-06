package redis_test

import (
	"context"
	"testing"

	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/redis"
)

type cacheUser struct {
	Store    redis.Store   // the module's client, through the port
	Sessions *redis.Client `inject:"sessions"`
}

func TestModuleWiresFromEnvironment(t *testing.T) {
	t.Setenv("REDIS_ADDRS", "cache:6379")
	t.Setenv("REDIS_KEY_PREFIX", "payroll:")
	t.Setenv("SESSIONS_REDIS_ADDRS", "sessions:6379")
	u := &cacheUser{}
	_, err := gokoda.New("payroll").
		Modules(redis.Module(), redis.Module(redis.Named("sessions"))).
		Bind(func(b *gokoda.Binder) { b.Use(u) }).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c := u.Store.(*redis.Client)
	if c.Key("k") != "payroll:k" || c.Name() != "redis" || u.Sessions.Name() != "sessions-redis" {
		t.Errorf("clients = %s %s, %s", c.Name(), c.Key("k"), u.Sessions.Name())
	}
}
