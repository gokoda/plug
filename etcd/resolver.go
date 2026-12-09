package etcd

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/gokoda/core/discovery"
	"github.com/gokoda/core/errs"
)

// Resolve returns the endpoints registered for service and protocol.
func (c *Client) Resolve(ctx context.Context, service, protocol string) ([]discovery.Endpoint, error) {
	if err := checkStarted(c); err != nil {
		return nil, err
	}
	state, _, err := c.list(ctx, c.dir(service, protocol))
	if err != nil {
		return nil, err
	}
	return sorted(state), nil
}

// Watch sends the endpoints now and after every change. It keeps watching
// through reconnects, a lost leader or compaction, reading the whole list
// again whenever it can't follow the changes. The channel closes when ctx
// ends or the client stops.
func (c *Client) Watch(ctx context.Context, service, protocol string) (<-chan []discovery.Endpoint, error) {
	if err := checkStarted(c); err != nil {
		return nil, err
	}
	dir := c.dir(service, protocol)
	state, rev, err := c.list(ctx, dir)
	if err != nil {
		return nil, err
	}
	feed := discovery.NewFeed()
	feed.Send(sorted(state))
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.cli.Ctx(), cancel) // the client closing ends every watch
	go func() {
		defer feed.Close()
		defer stop()
		defer cancel()
		for {
			c.follow(ctx, dir, state, rev, feed)
			// The watch ended: read the list again, then follow from there.
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
				if state, rev, err = c.list(ctx, dir); err == nil {
					feed.Send(sorted(state))
					break
				}
				if ctx.Err() == nil {
					c.log.Warn("etcd watch: could not read endpoints; retrying", "component", c.name, "service", service, "err", err)
				}
			}
		}
	}()
	return feed.C(), nil
}

// follow applies changes to state after rev and sends the new list, until
// the watch ends.
func (c *Client) follow(ctx context.Context, dir string, state map[string]discovery.Endpoint, rev int64, feed *discovery.Feed) {
	wctx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	for wr := range c.cli.Watch(wctx, dir, clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := wr.Err(); err != nil {
			if ctx.Err() == nil {
				c.log.Warn("etcd watch interrupted", "component", c.name, "dir", dir, "err", err)
			}
			return
		}
		for _, ev := range wr.Events {
			key := string(ev.Kv.Key)
			switch ev.Type {
			case mvccpb.PUT:
				if e, ok := c.decode(ev.Kv); ok {
					state[key] = e
				}
			case mvccpb.DELETE:
				delete(state, key)
			}
		}
		if len(wr.Events) > 0 {
			feed.Send(sorted(state))
		}
	}
}

// list reads every endpoint under dir and the revision it was read at.
func (c *Client) list(ctx context.Context, dir string) (map[string]discovery.Endpoint, int64, error) {
	resp, err := c.cli.Get(ctx, dir, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, errs.Wrap(err, errs.KindUnavailable, "etcd: read %s", dir)
	}
	state := make(map[string]discovery.Endpoint, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		if e, ok := c.decode(kv); ok {
			state[string(kv.Key)] = e
		}
	}
	return state, resp.Header.Revision, nil
}

// decode reads a stored endpoint, skipping (and logging) one it can't read
// rather than failing the whole list.
func (c *Client) decode(kv *mvccpb.KeyValue) (discovery.Endpoint, bool) {
	var e discovery.Endpoint
	if err := json.Unmarshal(kv.Value, &e); err != nil || e.Addr == "" {
		c.log.Warn("etcd: skipping an endpoint that isn't valid", "component", c.name, "key", string(kv.Key), "err", err)
		return e, false
	}
	return e, true
}

func sorted(state map[string]discovery.Endpoint) []discovery.Endpoint {
	eps := slices.Collect(maps.Values(state))
	slices.SortFunc(eps, func(a, b discovery.Endpoint) int { return strings.Compare(a.ID, b.ID) })
	return eps
}
