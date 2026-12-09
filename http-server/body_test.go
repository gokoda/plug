package httpserver

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMaxBody(t *testing.T) {
	e := New(Config{MaxBodyBytes: 10})
	read := func(w http.ResponseWriter, r *http.Request) error {
		var v map[string]any
		if err := Decode(r, &v); err != nil {
			return err
		}
		return JSON(w, http.StatusOK, len(v))
	}
	api := e.Router().Group("/v1")
	api.Post("/small", read)
	api.With(MaxBody(1<<10)).Post("/large", read)
	api.With(MaxBody(4)).Post("/tiny", read)
	h := e.Handler()
	body := `{"a":"0123456789"}` // 18 bytes
	for _, tc := range []struct {
		path string
		code int
	}{{"/v1/small", 400}, {"/v1/large", 200}, {"/v1/tiny", 400}} {
		rec, e := do(t, h, "POST", tc.path, body)
		if rec.Code != tc.code || (tc.code == 400 && e.Error.Code != "body_too_large") {
			t.Errorf("%s: %d %s", tc.path, rec.Code, rec.Body)
		}
	}
	if rec, _ := do(t, h, "POST", "/v1/tiny", `{}`); rec.Code != 200 {
		t.Errorf("a body under the route's limit: %d %s", rec.Code, rec.Body)
	}
}

func TestMaxBodyOutsideAnEngine(t *testing.T) {
	h := MaxBody(4)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		if err == nil {
			t.Error("the body must be limited")
		}
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/", strings.NewReader("0123456789")))
}

func TestMaxBodyRaisesUploadLimit(t *testing.T) {
	e := New(Config{MaxBodyBytes: 64})
	e.Router().With(MaxBody(1<<20)).Post("/uploads", func(w http.ResponseWriter, r *http.Request) error {
		files, _, err := Files(r, FileLimits{})
		if err != nil {
			return err
		}
		return JSON(w, http.StatusOK, len(files))
	})
	req := upload(t, map[string][]byte{"logo.png": append(png, bytes.Repeat([]byte{0}, 512)...)}, nil)
	req.URL.Path = "/uploads"
	rec := httptest.NewRecorder()
	e.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Errorf("upload above MaxBodyBytes on a MaxBody route: %d %s", rec.Code, rec.Body)
	}
}

func TestDecodeJSON(t *testing.T) {
	e := New(Config{})
	e.Router().Post("/payruns", func(w http.ResponseWriter, r *http.Request) error {
		p, err := DecodeJSON[payRun](r)
		if err != nil {
			return err
		}
		return JSON(w, http.StatusCreated, p)
	})
	h := e.Handler()
	if rec, _ := do(t, h, "POST", "/payruns", `{"id":"run_1","amount":5}`); rec.Code != 201 || !strings.Contains(rec.Body.String(), `"id":"run_1"`) {
		t.Errorf("decoded: %d %s", rec.Code, rec.Body)
	}
	if rec, e := do(t, h, "POST", "/payruns", `{"id":"run_1","amount":0}`); rec.Code != 400 || e.Error.Details["field"] != "amount" {
		t.Errorf("Validate runs: %d %s", rec.Code, rec.Body)
	}
	if rec, e := do(t, h, "POST", "/payruns", `{"amount":5}[]`); rec.Code != 400 || e.Error.Code != "invalid_json" {
		t.Errorf("trailing value: %d %s", rec.Code, rec.Body)
	}
}
