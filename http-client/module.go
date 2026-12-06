package httpclient

import (
	"log/slog"
	"strings"

	"github.com/gokoda/core/gokoda"
)

// Module adds a client for an HTTP API to a gokoda service. name picks the
// settings, <NAME>_HTTP_BASE_URL, <NAME>_HTTP_TIMEOUT and the other Config
// fields with the <NAME>_HTTP_ prefix, and wrap turns the *Client into the
// type the service injects, usually its own adapter for that API:
//
//	httpclient.Module("BANK", bankclient.New) // BANK_HTTP_BASE_URL=http://bank:8080
//
//	func New(c *httpclient.Client) *bankclient.Client { return &bankclient.Client{HTTP: c} }
//
// Requests carry the service's name as the caller.
func Module[C any](name string, wrap func(*Client) C, opts ...Option) gokoda.Module {
	prefix := strings.ToUpper(name) + "_HTTP"
	component := strings.ToLower(name) + "-http"
	return gokoda.NewModule(component, func(b *gokoda.Binder) error {
		var cfg Config
		if err := b.Config(prefix, &cfg); err != nil {
			return err
		}
		b.Provide(func(logger *slog.Logger) C {
			return wrap(New(cfg, append([]Option{WithLogger(logger), WithName(component), WithCaller(b.Service())}, opts...)...))
		})
		return nil
	})
}
