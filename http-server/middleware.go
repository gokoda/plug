package httpserver

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/ids"
)

// recorder remembers the status and size of a response.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// requestID takes the X-Request-ID header (or makes a req_… ID), puts it in
// the context with meta.WithRequestID and echoes it in the response.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(meta.HeaderRequestID)
		if id == "" || len(id) > 128 {
			id = ids.New("req")
		}
		ctx := meta.WithRequestID(r.Context(), id)
		ctx = meta.WithCaller(ctx, r.Header.Get(meta.HeaderCaller))
		w.Header().Set(meta.HeaderRequestID, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// accessLog logs one line per request: info below 500, error from 500.
// Health probes are logged at debug level.
func accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		level := slog.LevelInfo
		switch {
		case status >= 500:
			level = slog.LevelError
		case r.URL.Path == "/healthz" || r.URL.Path == "/readyz":
			level = slog.LevelDebug
		}
		log.FromContext(r.Context()).Log(r.Context(), level, "http request",
			"method", r.Method, "path", r.URL.Path, "status", status,
			"bytes", rec.bytes, "took", time.Since(start))
	})
}

// recoverer turns a panic into a logged 500 JSON error.
func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w}
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			if p == http.ErrAbortHandler {
				panic(p) // the server's signal to abort the response; let it through
			}
			log.Error(r.Context(), "handler panicked", "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			if rec.status == 0 {
				Error(rec, r, errs.New(errs.KindUnknown, "internal error"))
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

// limitBody caps request bodies; Decode reports bodies above the cap.
func limitBody(next http.Handler, max int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, max)
		}
		next.ServeHTTP(w, r)
	})
}

// jsonNotFound serves the mux, but replaces its plain-text 404 and 405
// responses with JSON errors.
func jsonNotFound(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		// Let the mux decide 404 vs 405 (and set Allow), then rewrite the body.
		cw := &captureWriter{header: http.Header{}}
		h.ServeHTTP(cw, r)
		for k, v := range cw.header {
			if k != "Content-Type" && k != "X-Content-Type-Options" {
				w.Header()[k] = v
			}
		}
		switch cw.status {
		case http.StatusMethodNotAllowed: // errs has no 405 kind, so the status is explicit
			writeError(w, r, http.StatusMethodNotAllowed,
				errs.Invalid("method %s is not allowed on %s", r.Method, r.URL.Path).WithCode("method_not_allowed"))
		case http.StatusNotFound:
			Error(w, r, errs.NotFound("no route for %s %s", r.Method, r.URL.Path).WithCode("route_not_found"))
		default:
			w.WriteHeader(cw.status)
			_, _ = w.Write(cw.body.Bytes())
		}
	})
}

// captureWriter records a response without sending it.
type captureWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (c *captureWriter) Header() http.Header { return c.header }
func (c *captureWriter) WriteHeader(code int) {
	if c.status == 0 {
		c.status = code
	}
}
func (c *captureWriter) Write(b []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	return c.body.Write(b)
}
