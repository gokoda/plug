package etcd

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

// dir is the key prefix of a service's endpoints for a protocol.
func (c *Client) dir(service, protocol string) string {
	return c.cfg.Prefix + "/" + service + "/" + protocol + "/"
}

// key is where e is stored; each part must be one key segment.
func (c *Client) key(e discovery.Endpoint) (string, error) {
	for name, v := range map[string]string{"service": e.Service, "protocol": e.Protocol, "ID": e.ID} {
		if v == "" || strings.Contains(v, "/") {
			return "", errs.Invalid("etcd: endpoint %s %q must be set and contain no '/'", name, v)
		}
	}
	return c.dir(e.Service, e.Protocol) + e.ID, nil
}

func checkStarted(c *Client) error {
	if c.cli == nil {
		return errs.Unavailable("etcd: the client is not started")
	}
	return nil
}

// Register stores e under this client's lease, so it stays while the
// process runs and goes when it stops or dies.
func (c *Client) Register(ctx context.Context, e discovery.Endpoint) error {
	key, err := c.key(e)
	if err != nil {
		return err
	}
	if e.Addr == "" {
		return errs.Invalid("etcd: endpoint %s has no address", key)
	}
	if err := checkStarted(c); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return errs.Wrap(err, errs.KindInvalid, "etcd: encode endpoint")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lease == 0 {
		g, err := c.cli.Grant(ctx, c.ttlSeconds())
		if err != nil {
			return errs.Wrap(err, errs.KindUnavailable, "etcd: grant a lease")
		}
		c.lease = g.ID
		lctx, stop := context.WithCancel(context.WithoutCancel(ctx))
		c.stopLease, c.leaseDone = stop, make(chan struct{})
		go c.keepAlive(lctx, g.ID, c.leaseDone)
	}
	if _, err := c.cli.Put(ctx, key, string(data), clientv3.WithLease(c.lease)); err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "etcd: register %s", key)
	}
	c.registered[key] = e
	c.log.Info("registered with etcd", "component", c.name, "service", e.Service, "protocol", e.Protocol, "addr", e.Addr)
	return nil
}

// Deregister removes e.
func (c *Client) Deregister(ctx context.Context, e discovery.Endpoint) error {
	key, err := c.key(e)
	if err != nil {
		return err
	}
	if err := checkStarted(c); err != nil {
		return err
	}
	c.mu.Lock()
	delete(c.registered, key)
	c.mu.Unlock()
	if _, err := c.cli.Delete(ctx, key); err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "etcd: deregister %s", key)
	}
	c.log.Info("deregistered from etcd", "component", c.name, "service", e.Service, "protocol", e.Protocol)
	return nil
}

func (c *Client) ttlSeconds() int64 { return int64(math.Ceil(c.cfg.TTL.Seconds())) }

// keepAlive keeps the lease alive until ctx ends. When the lease is lost,
// because etcd was out of reach for longer than the TTL, it takes a new
// one and stores the registered endpoints again.
func (c *Client) keepAlive(ctx context.Context, lease clientv3.LeaseID, done chan struct{}) {
	defer close(done)
	for {
		ch, err := c.cli.KeepAlive(ctx, lease)
		if err == nil {
			for range ch { // closes when the lease is gone or ctx ends
			}
		}
		if ctx.Err() != nil {
			return
		}
		c.log.Warn("etcd lease lost; registering again", "component", c.name, "err", err)
		if lease = c.renew(ctx); lease == 0 {
			return
		}
	}
}

// renew takes a new lease and stores the registered endpoints under it,
// trying again with backoff until it works or ctx ends (then it returns 0).
func (c *Client) renew(ctx context.Context) clientv3.LeaseID {
	wait := time.Second
	for {
		if lease, err := c.reregister(ctx); err == nil {
			c.log.Info("registered with etcd again", "component", c.name)
			return lease
		} else if ctx.Err() == nil {
			c.log.Warn("could not register with etcd again; retrying", "component", c.name, "err", err, "in", wait)
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(wait):
		}
		wait = min(2*wait, 30*time.Second)
	}
}

func (c *Client) reregister(ctx context.Context) (clientv3.LeaseID, error) {
	g, err := c.cli.Grant(ctx, c.ttlSeconds())
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, e := range maps.Clone(c.registered) {
		data, _ := json.Marshal(e)
		if _, err := c.cli.Put(ctx, key, string(data), clientv3.WithLease(g.ID)); err != nil {
			_, _ = c.cli.Revoke(context.WithoutCancel(ctx), g.ID)
			return 0, err
		}
	}
	c.lease = g.ID
	return g.ID, nil
}
