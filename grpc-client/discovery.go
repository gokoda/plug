package grpcclient

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/resolver"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

// discoveryScheme is the target scheme served by a discovery.Resolver:
// "discovery:///payroll" reaches the grpc endpoints registered as payroll.
const discoveryScheme = "discovery"

// WithResolver lets the connection use "discovery:///<service>" targets:
// it watches r for the service's grpc endpoints and balances calls over
// them, following changes as they happen. In a gokoda service, Module
// passes the service's discovery.Resolver (such as plug/etcd's) itself.
func WithResolver(r discovery.Resolver) Option { return func(o *options) { o.resolver = r } }

// isDiscovery reports whether target uses the discovery scheme.
func isDiscovery(target string) bool { return strings.HasPrefix(target, discoveryScheme+":") }

// discoveryBuilder builds a gRPC name resolver on a discovery.Resolver.
type discoveryBuilder struct{ r discovery.Resolver }

func (discoveryBuilder) Scheme() string { return discoveryScheme }

func (b discoveryBuilder) Build(t resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	service := t.Endpoint()
	if service == "" || strings.Contains(service, "/") {
		return nil, errs.Invalid("grpcclient: target %q must be discovery:///<service>", t.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	dr := &discoveryResolver{cancel: cancel, done: make(chan struct{})}
	go dr.run(ctx, b.r, service, cc)
	return dr, nil
}

type discoveryResolver struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// run feeds the connection the service's endpoints until Close, watching
// again with backoff if the watch can't start or ends early.
func (dr *discoveryResolver) run(ctx context.Context, r discovery.Resolver, service string, cc resolver.ClientConn) {
	defer close(dr.done)
	wait := time.Second
	for {
		ch, err := r.Watch(ctx, service, discovery.ProtocolGRPC)
		if err == nil {
			for eps := range ch {
				wait = time.Second
				if len(eps) == 0 {
					cc.ReportError(errs.Unavailable("no grpc endpoints registered for %s", service))
					continue
				}
				state := resolver.State{Endpoints: make([]resolver.Endpoint, len(eps))}
				for i, e := range eps {
					state.Endpoints[i] = resolver.Endpoint{Addresses: []resolver.Address{{Addr: e.Addr}}}
				}
				_ = cc.UpdateState(state)
			}
		} else {
			cc.ReportError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, 30*time.Second)
	}
}

// ResolveNow does nothing: changes arrive from the watch.
func (*discoveryResolver) ResolveNow(resolver.ResolveNowOptions) {}

func (dr *discoveryResolver) Close() {
	dr.cancel()
	<-dr.done
}
