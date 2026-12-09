package httpclient

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

// discoveryScheme marks URLs served by a discovery.Resolver:
// "discovery://payroll/payruns" goes to one of the http endpoints
// registered as payroll.
const discoveryScheme = "discovery"

// WithResolver lets the client use "discovery://<service>" URLs, as the
// BaseURL or in a request: each attempt goes to the next of the service's
// registered http endpoints, round-robin, over plain HTTP. In a gokoda
// service, Module passes the service's discovery.Resolver (such as
// plug/etcd's) itself.
func WithResolver(r discovery.Resolver) Option {
	return func(c *Client) { c.resolver = r }
}

// balancers keeps one watch per service a client calls.
type balancers struct {
	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
	by     map[string]*balancer
}

// balancer holds a service's endpoints, kept current by a watch.
type balancer struct {
	service string
	eps     atomic.Pointer[[]discovery.Endpoint]
	next    atomic.Uint64
	ready   chan struct{} // closed once the first list arrived, or the watch failed
	err     error         // why the watch failed, set before ready closes
}

// route points r, a request for a discovery:// URL, at one of the
// service's endpoints. The Host header stays the service's name.
func (c *Client) route(ctx context.Context, r *http.Request) error {
	service := r.URL.Host
	if c.resolver == nil {
		return errs.Invalid("httpclient: %s needs a discovery resolver: add a registry module such as etcd.Module(), or pass WithResolver", r.URL.Redacted())
	}
	b := c.balancer(service)
	select {
	case <-b.ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	if b.err != nil {
		c.lb.forget(b)
		return errs.Wrap(b.err, errs.KindUnavailable, "httpclient: find %s", service)
	}
	eps := *b.eps.Load()
	if len(eps) == 0 {
		return errs.Unavailable("httpclient: no http endpoints registered for %s", service)
	}
	e := eps[int(b.next.Add(1)-1)%len(eps)]
	r.Host = service
	r.URL.Scheme, r.URL.Host = "http", e.Addr
	return nil
}

// balancer returns the service's balancer, starting its watch on first use.
func (c *Client) balancer(service string) *balancer {
	l := &c.lb
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.by == nil {
		l.ctx, l.cancel = context.WithCancel(context.Background())
		l.by = map[string]*balancer{}
	}
	if b, ok := l.by[service]; ok {
		return b
	}
	b := &balancer{service: service, ready: make(chan struct{})}
	empty := []discovery.Endpoint{}
	b.eps.Store(&empty)
	l.by[service] = b
	go c.watch(l.ctx, b)
	return b
}

// watch keeps b's endpoints current until the client stops. If the watch
// can't start, the balancer is dropped, so the next request tries again.
func (c *Client) watch(ctx context.Context, b *balancer) {
	ch, err := c.resolver.Watch(ctx, b.service, discovery.ProtocolHTTP)
	if err != nil {
		b.err = err
		close(b.ready)
		return
	}
	first := true
	for eps := range ch {
		b.eps.Store(&eps)
		if first {
			close(b.ready)
			first = false
		}
	}
	if first {
		b.err = errs.Unavailable("the watch ended")
		close(b.ready)
	}
	c.lb.forget(b) // the client stopped or the watch ended: start afresh next time
}

func (l *balancers) forget(b *balancer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.by[b.service] == b {
		delete(l.by, b.service)
	}
}

func (l *balancers) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cancel != nil {
		l.cancel()
	}
	l.by, l.cancel = nil, nil
}
