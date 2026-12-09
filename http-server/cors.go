package httpserver

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gokoda/core/meta"
)

// CORSConfig says which browser origins may call the API.
type CORSConfig struct {
	// Origins allowed to call, such as "https://app.example.com"; "*" allows
	// any origin (and cannot be combined with Credentials).
	Origins []string
	// Methods allowed (default GET, POST, PUT, PATCH, DELETE).
	Methods []string
	// Headers the browser may send (default Content-Type, Authorization,
	// Idempotency-Key, X-Request-ID, X-Caller).
	Headers []string
	// Expose lists response headers scripts may read (X-Request-ID is always exposed).
	Expose []string
	// Credentials allows cookies and HTTP authentication.
	Credentials bool
	// MaxAge is how long browsers may cache a preflight (default 10m).
	MaxAge time.Duration
}

// CORS returns middleware that answers preflight requests and adds CORS
// headers for allowed origins. Requests from other origins get no CORS
// headers, so browsers block them; non-browser clients are unaffected.
// Add it with WithMiddleware, or set Config.CORSOrigins.
func CORS(cfg CORSConfig) func(http.Handler) http.Handler {
	if len(cfg.Methods) == 0 {
		cfg.Methods = []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}
	}
	if len(cfg.Headers) == 0 {
		cfg.Headers = []string{"Content-Type", "Authorization", "Idempotency-Key", meta.HeaderRequestID, meta.HeaderCaller}
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = 10 * time.Minute
	}
	anyOrigin := slices.Contains(cfg.Origins, "*")
	if anyOrigin && cfg.Credentials {
		panic("httpserver.CORS: Origins \"*\" cannot be combined with Credentials")
	}
	methods := strings.Join(cfg.Methods, ", ")
	headers := strings.Join(cfg.Headers, ", ")
	expose := strings.Join(append([]string{"X-Request-ID"}, cfg.Expose...), ", ")
	maxAge := strconv.Itoa(int(cfg.MaxAge.Seconds()))

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin == "" {
				next.ServeHTTP(w, r)
				return
			}
			h := w.Header()
			if !anyOrigin {
				// The answer depends on the origin; with "*" it doesn't.
				h.Add("Vary", "Origin")
			}
			if !anyOrigin && !slices.Contains(cfg.Origins, origin) {
				next.ServeHTTP(w, r)
				return
			}
			if anyOrigin {
				h.Set("Access-Control-Allow-Origin", "*")
			} else {
				h.Set("Access-Control-Allow-Origin", origin)
			}
			if cfg.Credentials {
				h.Set("Access-Control-Allow-Credentials", "true")
			}
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				h.Add("Vary", "Access-Control-Request-Method")
				h.Add("Vary", "Access-Control-Request-Headers")
				h.Set("Access-Control-Allow-Methods", methods)
				h.Set("Access-Control-Allow-Headers", headers)
				h.Set("Access-Control-Max-Age", maxAge)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			h.Set("Access-Control-Expose-Headers", expose)
			next.ServeHTTP(w, r)
		})
	}
}
