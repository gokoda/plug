package httpserver_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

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
