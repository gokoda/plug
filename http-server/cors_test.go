package httpserver

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCORSFromConfig(t *testing.T) {
	s := New(Config{CORSOrigins: []string{"https://app.example.com"}, CORSCredentials: true})
	s.HandleFunc("POST /payruns", func(w http.ResponseWriter, r *http.Request) error { return JSON(w, 201, "ok") })
	h := s.Handler()

	pre := httptest.NewRequest("OPTIONS", "/payruns", nil)
	pre.Header.Set("Origin", "https://app.example.com")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, pre)
	if !strings.Contains(rec.Header().Get("Access-Control-Allow-Headers"), "X-Caller") ||
		!strings.Contains(strings.Join(rec.Header().Values("Vary"), ","), "Origin") {
		t.Errorf("preflight headers: %v", rec.Header())
	}
	if rec.Code != 204 || rec.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		!strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), "POST") || rec.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Errorf("preflight: %d %v", rec.Code, rec.Header())
	}

	req := httptest.NewRequest("POST", "/payruns", nil)
	req.Header.Set("Origin", "https://app.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 201 || rec.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		!strings.Contains(rec.Header().Get("Access-Control-Expose-Headers"), "X-Request-ID") {
		t.Errorf("actual request: %d %v", rec.Code, rec.Header())
	}

	evil := httptest.NewRequest("POST", "/payruns", nil)
	evil.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, evil)
	if rec.Header().Get("Access-Control-Allow-Origin") != "" || !strings.Contains(strings.Join(rec.Header().Values("Vary"), ","), "Origin") {
		t.Errorf("other origin got CORS headers: %v", rec.Header())
	}
	plain := httptest.NewRecorder()
	h.ServeHTTP(plain, httptest.NewRequest("POST", "/payruns", nil))
	if plain.Code != 201 || plain.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Error("requests without Origin pass untouched")
	}
}

func TestCORSAnyOrigin(t *testing.T) {
	h := CORS(CORSConfig{Origins: []string{"*"}})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Origin", "https://x")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("Access-Control-Allow-Origin") != "*" || rec.Header().Get("Vary") != "" {
		t.Errorf("any origin: %v (no Vary: Origin, the answer is the same for all)", rec.Header())
	}
	defer func() {
		if recover() == nil {
			t.Error(`"*" with credentials must panic`)
		}
	}()
	CORS(CORSConfig{Origins: []string{"*"}, Credentials: true})
}

func upload(t *testing.T, files map[string][]byte, fields map[string]string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	for name, data := range files {
		fw, _ := mw.CreateFormFile("file", name)
		_, _ = fw.Write(data)
	}
	_ = mw.Close()
	req := httptest.NewRequest("POST", "/upload", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return req
}

var png = append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{0}, 64)...)

func TestFiles(t *testing.T) {
	var got []File
	var gotFields map[string]string
	s := New(Config{})
	s.HandleFunc("POST /upload", func(w http.ResponseWriter, r *http.Request) error {
		files, fields, err := Files(r, FileLimits{MaxFileBytes: 100, MaxFiles: 2, MaxTotalBytes: 300, AllowedTypes: []string{"image/png", "text/plain"}})
		if err != nil {
			return err
		}
		got, gotFields = files, fields
		return JSON(w, 200, len(files))
	})
	h := s.Handler()
	code := func(req *http.Request) (int, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var e errResp
		_ = json.Unmarshal(rec.Body.Bytes(), &e)
		return rec.Code, e.Error.Code
	}

	if c, _ := code(upload(t, map[string][]byte{`C:\fakepath\logo.png`: png}, map[string]string{"payrun": "run_1"})); c != 200 {
		t.Fatalf("upload = %d", c)
	}
	if len(got) != 1 || got[0].Name != "logo.png" || got[0].ContentType != "image/png" || got[0].Field != "file" || gotFields["payrun"] != "run_1" {
		t.Errorf("files = %+v fields = %v", got, gotFields)
	}
	cases := []struct {
		files map[string][]byte
		want  string
	}{
		{map[string][]byte{"big.png": bytes.Repeat([]byte("x"), 101)}, "file_too_large"},
		{map[string][]byte{"a.txt": []byte("a"), "b.txt": []byte("b"), "c.txt": []byte("c")}, "too_many_files"},
		{map[string][]byte{"doc.pdf": []byte("%PDF-1.4\n%binary")}, "file_type_not_allowed"},
	}
	for _, tc := range cases {
		if c, e := code(upload(t, tc.files, nil)); c != 400 || e != tc.want {
			t.Errorf("want %s, got %d %s", tc.want, c, e)
		}
	}
	if c, e := code(upload(t, nil, map[string]string{"blob": strings.Repeat("x", 400)})); c != 400 || e != "upload_too_large" {
		t.Errorf("total limit: %d %s", c, e)
	}
	notMultipart := httptest.NewRequest("POST", "/upload", strings.NewReader("{}"))
	notMultipart.Header.Set("Content-Type", "application/json")
	if c, e := code(notMultipart); c != 400 || e != "not_multipart" {
		t.Errorf("json body: %d %s", c, e)
	}
}
