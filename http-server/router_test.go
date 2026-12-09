package httpserver

import (
	"net/http"
	"strings"
	"testing"

	"github.com/gokoda/core/errs"
)

// tag returns middleware that appends name to the X-Trail response header.
func tag(name string) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("X-Trail", name)
			next.ServeHTTP(w, r)
		})
	}
}

func ok(w http.ResponseWriter, r *http.Request) error {
	return JSON(w, http.StatusOK, map[string]string{"pattern": r.Pattern, "id": r.PathValue("id")})
}

func trail(rec interface{ Header() http.Header }) string {
	return strings.Join(rec.Header().Values("X-Trail"), ",")
}

func TestRouterGroupsAndMiddleware(t *testing.T) {
	e := New(Config{})
	root := e.Router()
	root.Get("/ping", ok)
	v1 := root.Group("/v1", tag("auth"))
	v1.Get("/payruns/{id}", ok)
	v1.With(tag("limit")).Post("/payruns", ok)
	admin := v1.Group("admin/", tag("admin"))
	admin.Delete("/payruns/{id}", ok)
	v1.Use(tag("late")) // only routes registered from now on
	v1.Put("/payruns/{id}", ok)
	h := e.Handler()

	for _, tc := range []struct{ method, path, pattern, trail string }{
		{"GET", "/ping", "GET /ping", ""},
		{"GET", "/v1/payruns/run_1", "GET /v1/payruns/{id}", "auth"},
		{"POST", "/v1/payruns", "POST /v1/payruns", "auth,limit"},
		{"DELETE", "/v1/admin/payruns/run_1", "DELETE /v1/admin/payruns/{id}", "auth,admin"},
		{"PUT", "/v1/payruns/run_1", "PUT /v1/payruns/{id}", "auth,late"},
	} {
		rec, _ := do(t, h, tc.method, tc.path, "")
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"pattern":"`+tc.pattern+`"`) || trail(rec) != tc.trail {
			t.Errorf("%s %s: %d %s trail %q, want %s trail %q", tc.method, tc.path, rec.Code, rec.Body, trail(rec), tc.pattern, tc.trail)
		}
	}
	if rec, _ := do(t, h, "GET", "/v1/payruns/run_1", ""); !strings.Contains(rec.Body.String(), `"id":"run_1"`) {
		t.Errorf("path value: %s", rec.Body)
	}
	if v1.Prefix() != "/v1" || admin.Prefix() != "/v1/admin/" {
		t.Errorf("prefixes %q %q", v1.Prefix(), admin.Prefix())
	}
}

func TestRouterMiddlewareSkipsEngineRoutes(t *testing.T) {
	e := New(Config{})
	e.Router().Use(tag("root"))
	e.Router().Group("/", tag("group")).Get("/x", ok)
	h := e.Handler()
	for _, p := range []string{"/healthz", "/livez", "/readyz"} {
		if rec, _ := do(t, h, "GET", p, ""); rec.Code != 200 || trail(rec) != "" {
			t.Errorf("%s: %d trail %q", p, rec.Code, trail(rec))
		}
	}
	if rec, _ := do(t, h, "GET", "/x", ""); trail(rec) != "root,group" {
		t.Errorf("/x trail %q", trail(rec))
	}
}

func TestRouterErrorsAndUnknownRoutes(t *testing.T) {
	e := New(Config{})
	api := e.Router().Group("/v1")
	api.Get("/fail", func(w http.ResponseWriter, r *http.Request) error { return errNotFound })
	api.Handle("", "/any", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	h := e.Handler()
	if rec, e := do(t, h, "GET", "/v1/fail", ""); rec.Code != 404 || e.Error.Code != "payrun_not_found" {
		t.Errorf("handler error: %d %s", rec.Code, rec.Body)
	}
	if rec, e := do(t, h, "POST", "/v1/fail", ""); rec.Code != 405 || e.Error.Code != "method_not_allowed" {
		t.Errorf("wrong method: %d %s", rec.Code, rec.Body)
	}
	if rec, _ := do(t, h, "PATCH", "/v1/any", ""); rec.Code != http.StatusTeapot {
		t.Errorf("method-less route: %d", rec.Code)
	}
}

func TestJoinPaths(t *testing.T) {
	for _, tc := range [][3]string{
		{"", "", "/"}, {"", "/x", "/x"}, {"/v1", "", "/v1"}, {"/v1", "/x", "/v1/x"}, {"/v1/", "x", "/v1/x"},
		{"v1", "x/", "/v1/x/"}, {"/v1", "/", "/v1/"}, {"/v1", "/{id}", "/v1/{id}"},
	} {
		if got := joinPaths(tc[0], tc[1]); got != tc[2] {
			t.Errorf("joinPaths(%q, %q) = %q, want %q", tc[0], tc[1], got, tc[2])
		}
	}
}

var errNotFound = errs.NotFound("pay run not found").WithCode("payrun_not_found")
