package httpserver_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/gokoda"
	httpserver "github.com/gokoda/plug/http-server"
)

type greetings struct{ Greeting string }

func (g *greetings) For(name string) string {
	if g.Greeting == "" {
		g.Greeting = "hello"
	}
	return g.Greeting + " " + name
}

type controller struct {
	Greetings *greetings // built automatically
}

func (c *controller) Register(s *httpserver.Server) {
	s.HandleFunc("GET /greet/{name}", func(w http.ResponseWriter, r *http.Request) error {
		return httpserver.JSON(w, http.StatusOK, map[string]string{"text": c.Greetings.For(r.PathValue("name"))})
	})
}

type serverRef struct{ Server *httpserver.Server }

func TestModuleServesControllers(t *testing.T) {
	t.Setenv("HTTP_SERVER_ADDR", "127.0.0.1:0")
	t.Setenv("LOG_LEVEL", "warn")
	ref := &serverRef{}
	svc := gokoda.New("greeter").
		Modules(httpserver.Module(httpserver.WithControllers(&controller{}))).
		Bind(func(b *gokoda.Binder) { b.Use(ref) })
	if _, err := svc.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	var addr string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if addr = ref.Server.Addr(); addr != "" && addr != "127.0.0.1:0" {
			break
		}
	}
	res, err := http.Get("http://" + addr + "/greet/ada")
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]string
	_ = json.NewDecoder(res.Body).Decode(&body)
	res.Body.Close()
	if body["text"] != "hello ada" {
		t.Errorf("body = %v", body)
	}
	ready, _ := http.Get("http://" + addr + "/readyz")
	if ready == nil || ready.StatusCode != 200 {
		t.Errorf("readyz = %v", ready)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type adminController struct{}

func (adminController) Register(e *httpserver.Engine) {
	e.Router().Get("/admin/stats", func(w http.ResponseWriter, r *http.Request) error {
		return httpserver.JSON(w, http.StatusOK, map[string]string{"text": "stats"})
	})
}

type engines struct {
	Public *httpserver.Engine
	Admin  *httpserver.Engine `inject:"ADMIN_HTTP"`
}

func TestModuleWithConfigPrefix(t *testing.T) {
	t.Setenv("HTTP_SERVER_ADDR", "127.0.0.1:0")
	t.Setenv("ADMIN_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("ADMIN_HTTP_API_GENERATION_ENABLED", "false")
	t.Setenv("LOG_LEVEL", "warn")
	reg := discovery.NewMemory()
	ref := &engines{}
	svc := gokoda.New("greeter").
		Modules(
			httpserver.Module(httpserver.WithControllers(&controller{})),
			httpserver.Module(httpserver.WithConfigPrefix("ADMIN_HTTP"), httpserver.WithControllers(adminController{})),
		).
		Bind(func(b *gokoda.Binder) {
			b.Provide(func() discovery.Registry { return reg })
			b.Use(ref)
		})
	if _, err := svc.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ref.Public == ref.Admin || ref.Public.Name() != "http" || ref.Admin.Name() != "admin-http" {
		t.Fatalf("engines %q %q", ref.Public.Name(), ref.Admin.Name())
	}
	if _, err := ref.Admin.OpenAPIYAML(); err == nil {
		t.Error("ADMIN_HTTP_API_GENERATION_ENABLED=false must apply to the admin engine only")
	}
	if _, err := ref.Public.OpenAPIYAML(); err != nil {
		t.Error(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if a, b := ref.Public.Addr(), ref.Admin.Addr(); a != "" && a != "127.0.0.1:0" && b != "" && b != "127.0.0.1:0" {
			break
		}
	}
	for addr, path := range map[string]string{ref.Public.Addr(): "/greet/ada", ref.Admin.Addr(): "/admin/stats"} {
		res, err := http.Get("http://" + addr + path)
		if err != nil || res.StatusCode != 200 {
			t.Errorf("%s%s: %v %v", addr, path, res, err)
		} else {
			res.Body.Close()
		}
	}
	if res, err := http.Get("http://" + ref.Admin.Addr() + "/greet/ada"); err == nil && res.StatusCode != 404 {
		t.Error("each engine serves its own controllers")
	}
	if eps, _ := reg.Resolve(ctx, "greeter", discovery.ProtocolHTTP); len(eps) != 1 || eps[0].Addr != ref.Public.Addr() {
		t.Errorf("only the default engine registers: %+v", eps)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
