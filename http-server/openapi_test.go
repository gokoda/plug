package httpserver_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/gokoda"
	httpserver "github.com/gokoda/plug/http-server"
	"github.com/gokoda/plug/http-server/apispec"
)

type CreatePayRunRequest struct {
	Period string `json:"period" doc:"Month paid, as YYYY-MM" example:"2026-12" validate:"required,len=7"`
}

type PayRunResponse struct {
	ID     string `json:"id"`
	Status string `json:"status" enum:"draft,approved,paid"`
}

// payRuns is a controller in the style the README shows.
type payRuns struct{}

func (c *payRuns) AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			httpserver.Error(w, r, errs.New(errs.KindUnauthenticated, "sign in"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (c *payRuns) create(w http.ResponseWriter, r *http.Request) error {
	var req CreatePayRunRequest
	if err := httpserver.Decode(r, &req); err != nil {
		return err
	}
	return httpserver.JSON(w, http.StatusCreated, PayRunResponse{ID: "pr_1", Status: "draft " + req.Period})
}

func (c *payRuns) get(w http.ResponseWriter, r *http.Request) error {
	return httpserver.JSON(w, http.StatusOK, PayRunResponse{ID: r.PathValue("id"), Status: "draft"})
}

func (c *payRuns) Register(e *httpserver.Engine) {
	router := e.Router().Group("/v1", c.AuthMiddleware)

	router.Post("/payruns", c.create,
		apispec.OperationName[CreatePayRunRequest, PayRunResponse]("Create Pay Run").
			OperationDescription("Creates a new pay run in draft status").
			Summary("Create pay run").
			Tags("PayRuns").
			OperationID("createPayRun").
			Security("bearerAuth").
			QueryParam("dry_run", "boolean", false, "Validate without persisting").
			HeaderParam("Idempotency-Key", "string", false, "Unique idempotency key").
			ErrorResponse(http.StatusConflict, "payrun_already_exists", "Pay run already exists for period").
			Deprecated(false),
	)

	router.Get("/payruns/{id}", c.get,
		apispec.OperationName[apispec.NoBody, PayRunResponse]("Get Pay Run").
			OperationDescription("Fetch a single pay run by ID").
			Tags("PayRuns").
			PathParam("id", "string", "Pay run ID (e.g. pr_123)"),
	)
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	return rec
}

func TestOpenAPIServed(t *testing.T) {
	e := httpserver.New(httpserver.Config{}, httpserver.WithOpenAPI(apispec.Config{
		Title: "Payroll", Version: "1.0.0",
		SecuritySchemes: map[string]apispec.SecurityScheme{"bearerAuth": apispec.BearerAuth("JWT")},
	}))
	(&payRuns{}).Register(e)
	e.HandleFunc("DELETE /v1/payruns/{id}", func(w http.ResponseWriter, r *http.Request) error { return nil }) // raw patterns count too
	h := e.Handler()

	// The group's auth guards its routes, not the document.
	if rec := get(t, h, "/v1/payruns/pr_1"); rec.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated route = %d", rec.Code)
	}
	yml := get(t, h, "/openapi.yml")
	if yml.Code != 200 || yml.Header().Get("Content-Type") != "application/yaml; charset=utf-8" ||
		!strings.HasPrefix(yml.Body.String(), "openapi: \"3.1.0\"\ninfo:\n  title: Payroll\n") {
		t.Fatalf("openapi.yml = %d %q\n%s", yml.Code, yml.Header().Get("Content-Type"), yml.Body)
	}
	js := get(t, h, "/openapi.json")
	var doc struct {
		Paths map[string]map[string]struct {
			OperationID string `json:"operationId"`
			Parameters  []struct {
				Name, In string
			} `json:"parameters"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if js.Header().Get("Content-Type") != "application/json; charset=utf-8" || json.Unmarshal(js.Body.Bytes(), &doc) != nil {
		t.Fatalf("openapi.json = %q %s", js.Header().Get("Content-Type"), js.Body)
	}
	if len(doc.Paths) != 2 || doc.Paths["/v1/payruns"]["post"].OperationID != "createPayRun" ||
		doc.Paths["/v1/payruns/{id}"]["get"].OperationID != "getPayRun" || doc.Paths["/v1/payruns/{id}"]["delete"].Parameters[0].Name != "id" {
		t.Errorf("paths = %+v", doc.Paths)
	}
	for _, name := range []string{"CreatePayRunRequest", "PayRunResponse", "ErrorResponse"} {
		if doc.Components.Schemas[name] == nil {
			t.Errorf("no %s schema", name)
		}
	}
	y, err := e.OpenAPIYAML()
	if err != nil || string(y) != yml.Body.String() {
		t.Errorf("OpenAPIYAML differs from the served document: %v", err)
	}
}

func TestWriteOpenAPIFile(t *testing.T) {
	e := httpserver.New(httpserver.Config{})
	(&payRuns{}).Register(e)
	dir := t.TempDir()
	for _, name := range []string{"openapi.yml", "openapi.json"} {
		path := filepath.Join(dir, name)
		if err := e.WriteOpenAPIFile(path); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(path)
		if strings.HasSuffix(name, ".json") != json.Valid(b) || !strings.Contains(string(b), "createPayRun") {
			t.Errorf("%s:\n%s", name, b)
		}
	}
}

// spy is a route option that counts the routes it is applied to.
type spy struct{ applied int }

func (s *spy) ApplyRoute(*apispec.Route) { s.applied++ }

func TestOpenAPIDisabled(t *testing.T) {
	off := false
	for name, e := range map[string]*httpserver.Engine{
		"config": httpserver.New(httpserver.Config{APIGenerationEnabled: &off}),
		"option": httpserver.New(httpserver.Config{}, httpserver.WithAPIGeneration(false)),
	} {
		t.Run(name, func(t *testing.T) {
			s := &spy{}
			e.Router().Get("/payruns/{id}", (&payRuns{}).get, s)
			h := e.Handler()
			if rec := get(t, h, "/payruns/pr_1"); rec.Code != 200 {
				t.Errorf("route = %d", rec.Code)
			}
			if s.applied != 0 {
				t.Error("route options must not run when generation is disabled")
			}
			for _, p := range []string{"/openapi.yml", "/openapi.json"} {
				if rec := get(t, h, p); rec.Code != 404 || !strings.Contains(rec.Body.String(), "route_not_found") {
					t.Errorf("%s = %d %s", p, rec.Code, rec.Body)
				}
			}
			if _, err := e.OpenAPIYAML(); !errors.Is(err, apispec.ErrDisabled) {
				t.Errorf("OpenAPIYAML = %v", err)
			}
			if err := e.WriteOpenAPIFile(filepath.Join(t.TempDir(), "x.yml")); !errors.Is(err, apispec.ErrDisabled) {
				t.Errorf("WriteOpenAPIFile = %v", err)
			}
		})
	}
	s := &spy{}
	httpserver.New(httpserver.Config{}).Router().Get("/x", (&payRuns{}).get, s)
	if s.applied != 1 {
		t.Error("route options run when generation is enabled")
	}
}

type engineRef struct{ Engine *httpserver.Engine }

func TestModuleOpenAPISettings(t *testing.T) {
	build := func(t *testing.T) *httpserver.Engine {
		ref := &engineRef{}
		if _, err := gokoda.New("payroll").
			Modules(httpserver.Module(httpserver.WithControllers(&payRuns{}))).
			Bind(func(b *gokoda.Binder) { b.Use(ref) }).
			Build(context.Background()); err != nil {
			t.Fatal(err)
		}
		return ref.Engine
	}
	y, err := build(t).OpenAPIYAML()
	if err != nil || !strings.Contains(string(y), "title: payroll\n") {
		t.Errorf("the title defaults to the service name: %v\n%s", err, y)
	}
	t.Setenv("HTTP_SERVER_API_GENERATION_ENABLED", "false")
	if _, err := build(t).OpenAPIYAML(); !errors.Is(err, apispec.ErrDisabled) {
		t.Errorf("HTTP_SERVER_API_GENERATION_ENABLED=false: %v", err)
	}
}
