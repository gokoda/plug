package httpserver

import (
	"bytes"
	"context"
	"fmt"
	"io"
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
// the context with meta.WithRequestID and echoes it in the response. The
// request's logger (log.FromContext) gets request_id and caller too, so
// lines logged without the context carry them; core/log writes them once
// on lines that have both.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(meta.HeaderRequestID)
		if id == "" || len(id) > 128 {
			id = ids.New("req")
		}
		caller := r.Header.Get(meta.HeaderCaller)
		ctx := meta.WithRequestID(r.Context(), id)
		ctx = meta.WithCaller(ctx, caller)
		attrs := []any{"request_id", id}
		if caller != "" {
			attrs = append(attrs, "caller", caller)
		}
		ctx = log.WithContext(ctx, log.FromContext(ctx).With(attrs...))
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
		case r.URL.Path == "/healthz" || r.URL.Path == "/livez" || r.URL.Path == "/readyz":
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

// limitBody caps request bodies at max (Config.MaxBodyBytes); MaxBody
// changes the cap for a route. Decode and Files report bodies above it.
func limitBody(next http.Handler, max int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			b := &adjustableBody{src: r.Body, w: w, limit: max}
			r.Body = b
			r = r.WithContext(context.WithValue(r.Context(), bodyLimitKey{}, b))
		}
		next.ServeHTTP(w, r)
	})
}

type bodyLimitKey struct{}

// adjustableBody enforces a size limit that MaxBody may change until the
// body is first read.
type adjustableBody struct {
	src   io.ReadCloser
	w     http.ResponseWriter
	limit int64
	r     io.ReadCloser // http.MaxBytesReader, made on the first Read
}

func (b *adjustableBody) Read(p []byte) (int, error) {
	if b.r == nil {
		b.r = http.MaxBytesReader(b.w, b.src, b.limit)
	}
	return b.r.Read(p)
}

func (b *adjustableBody) Close() error {
	if b.r != nil {
		return b.r.Close()
	}
	return b.src.Close()
}

// MaxBody sets the request body limit for the routes it wraps, in place of
// Config.MaxBodyBytes, higher or lower, so an upload route can take more
// without raising the limit everywhere:
//
//	router.With(httpserver.MaxBody(32<<20)).Post("/uploads", c.upload)
//
// It has no effect once the body has been read.
func MaxBody(max int64) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if b, ok := r.Context().Value(bodyLimitKey{}).(*adjustableBody); ok {
				if b.r == nil {
					b.limit = max
				}
			} else if r.Body != nil { // outside an Engine: limit it here
				r.Body = http.MaxBytesReader(w, r.Body, max)
			}
			next.ServeHTTP(w, r)
		})
	}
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
