package nats

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Config holds the client settings. Load it with github.com/gokoda/core/config
// (Module does, with the NATS_ prefix); zero fields get the defaults shown
// in the tags, except EnsureStreams, which config.Load sets to true.
type Config struct {
	URL               string        `env:"URL" default:"nats://localhost:4222"` // comma-separated for a cluster
	CredsFile         string        `env:"CREDS_FILE"`                          // a .creds file (JWT and NKey)
	Token             string        `env:"TOKEN" secret:"true"`
	NKeySeedFile      string        `env:"NKEY_SEED_FILE"`
	TLSCAFile         string        `env:"TLS_CA_FILE"`
	ConnectionTimeout time.Duration `env:"CONNECTION_TIMEOUT" default:"10s"`
	MaxReconnects     int           `env:"MAX_RECONNECTS" default:"-1"` // -1: forever (0 also means the default)
	ReconnectWait     time.Duration `env:"RECONNECT_WAIT" default:"2s"`

	// EnsureStreams creates each topic's stream at start-up when it is
	// missing, and brings an existing one's settings up to date. Without
	// it, the streams must already exist.
	EnsureStreams   bool          `env:"ENSURE_STREAMS" default:"true"`
	StreamMaxAge    time.Duration `env:"STREAM_MAX_AGE" default:"168h"` // how long messages are kept
	StreamReplicas  int           `env:"STREAM_REPLICAS" default:"1"`
	DuplicateWindow time.Duration `env:"DUPLICATE_WINDOW" default:"2m"` // deduplication by message ID
	// Partitions is how many partitions a new stream's topics get, for
	// per-key ordering (see the package documentation). It is stored on the
	// stream, so publishers and consumers always agree; changing it later
	// only affects streams created afterwards.
	Partitions int `env:"PARTITIONS" default:"8"`
}

func (c Config) withDefaults() Config {
	if c.URL == "" {
		c.URL = "nats://localhost:4222"
	}
	if c.ConnectionTimeout <= 0 {
		c.ConnectionTimeout = 10 * time.Second
	}
	if c.MaxReconnects == 0 {
		c.MaxReconnects = -1
	}
	if c.ReconnectWait <= 0 {
		c.ReconnectWait = 2 * time.Second
	}
	if c.StreamMaxAge <= 0 {
		c.StreamMaxAge = 7 * 24 * time.Hour
	}
	if c.StreamReplicas <= 0 {
		c.StreamReplicas = 1
	}
	if c.DuplicateWindow <= 0 {
		c.DuplicateWindow = 2 * time.Minute
	}
	if c.Partitions <= 0 {
		c.Partitions = 8
	}
	return c
}

// Option configures Open.
type Option func(*Client)

// WithLogger sets the logger used by the client and everything built on it
// (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component name (default "nats").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// Client is a connection to NATS with JetStream, shared by producers,
// publishers and consumers. It is an app.Component: Start connects (failing
// start-up if the server can't be reached), Stop drains. Add it to the app
// before them so it closes after them. If the connection closes for good,
// the app shuts down via app.Fail.
type Client struct {
	cfg  Config
	opts []natsgo.Option
	log  *slog.Logger
	name string

	nc       *natsgo.Conn
	js       jetstream.JetStream
	closed   chan struct{}
	stopping atomic.Bool

	mu     sync.Mutex
	routes map[string]*resolved // by topic
}

// resolved is a route with its stream's partition count.
type resolved struct {
	route
	partitions int
}

// metaPartitions is the stream metadata key holding the partition count.
const metaPartitions = "gokoda.partitions"

// Open checks cfg and returns a client; it connects when started.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.withDefaults()
	for _, u := range strings.Split(cfg.URL, ",") {
		u = strings.TrimSpace(u)
		if !slices.ContainsFunc([]string{"nats://", "tls://", "ws://", "wss://"}, func(p string) bool { return strings.HasPrefix(u, p) }) {
			return nil, errs.Invalid("nats URL %q must start with nats://, tls://, ws:// or wss://", u)
		}
	}
	c := &Client{cfg: cfg, name: "nats", routes: map[string]*resolved{}, closed: make(chan struct{})}
	for _, o := range opts {
		o(c)
	}
	if c.log == nil {
		c.log = log.FromContext(ctx)
	}
	c.opts = []natsgo.Option{
		natsgo.Timeout(cfg.ConnectionTimeout),
		natsgo.MaxReconnects(cfg.MaxReconnects),
		natsgo.ReconnectWait(cfg.ReconnectWait),
	}
	if cfg.CredsFile != "" {
		c.opts = append(c.opts, natsgo.UserCredentials(cfg.CredsFile))
	}
	if cfg.Token != "" {
		c.opts = append(c.opts, natsgo.Token(cfg.Token))
	}
	if cfg.NKeySeedFile != "" {
		o, err := natsgo.NkeyOptionFromSeed(cfg.NKeySeedFile)
		if err != nil {
			return nil, errs.Wrap(err, errs.KindInvalid, "invalid NATS nkey seed file")
		}
		c.opts = append(c.opts, o)
	}
	if cfg.TLSCAFile != "" {
		c.opts = append(c.opts, natsgo.RootCAs(cfg.TLSCAFile))
	}
	return c, nil
}

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start connects. The connection then reconnects by itself; if it closes
// for good (MaxReconnects used up), the app fails.
func (c *Client) Start(ctx context.Context) error {
	opts := append(slices.Clone(c.opts),
		natsgo.DisconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if !c.stopping.Load() {
				c.log.Warn("disconnected from nats", "component", c.name, "err", err)
			}
		}),
		natsgo.ReconnectHandler(func(nc *natsgo.Conn) {
			c.log.Info("reconnected to nats", "component", c.name, "url", nc.ConnectedUrlRedacted())
		}),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
			c.log.Warn("nats error", "component", c.name, "err", err)
		}),
		natsgo.ClosedHandler(func(*natsgo.Conn) {
			close(c.closed)
			if !c.stopping.Load() {
				app.Fail(ctx, errs.Unavailable("the nats connection closed and will not reconnect"))
			}
		}),
	)
	nc, err := natsgo.Connect(c.cfg.URL, opts...)
	if err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "cannot connect to nats")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return errs.Wrap(err, errs.KindUnavailable, "cannot use jetstream")
	}
	c.nc, c.js = nc, js
	c.log.Info("connected to nats", "component", c.name, "url", nc.ConnectedUrlRedacted())
	return nil
}

// Stop drains the connection: pending publishes are flushed and
// subscriptions finish, up to ctx's deadline.
func (c *Client) Stop(ctx context.Context) error {
	if c.nc == nil {
		return nil
	}
	c.stopping.Store(true)
	if err := c.nc.Drain(); err != nil {
		c.nc.Close()
		return nil
	}
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		c.nc.Close()
		return errs.Wrap(ctx.Err(), errs.KindUnavailable, "nats did not drain in time")
	}
}

// Check reports whether the client is connected, for health checks.
func (c *Client) Check(context.Context) error {
	if c.nc == nil || !c.nc.IsConnected() {
		return errs.Unavailable("nats is not connected")
	}
	return nil
}

// Conn returns the underlying connection, for anything this package
// doesn't cover. It is nil until Start.
func (c *Client) Conn() *natsgo.Conn { return c.nc }

// JetStream returns the JetStream API. It is nil until Start.
func (c *Client) JetStream() jetstream.JetStream { return c.js }

// resolve maps topic to its stream, making sure the stream exists, and
// remembers the result.
func (c *Client) resolve(ctx context.Context, topic string) (*resolved, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.routes[topic]; ok {
		return r, nil
	}
	if c.js == nil {
		return nil, errs.Unavailable("nats: the client isn't started")
	}
	rt, err := routeOf(topic)
	if err != nil {
		return nil, err
	}
	n, err := c.stream(ctx, rt)
	if err != nil {
		return nil, err
	}
	r := &resolved{route: rt, partitions: n}
	c.routes[topic] = r
	return r, nil
}

// stream finds or creates rt's stream and returns its partition count.
func (c *Client) stream(ctx context.Context, rt route) (int, error) {
	s, err := c.js.Stream(ctx, rt.stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if !c.cfg.EnsureStreams {
			return 0, errs.Unavailable("nats stream %s for %s doesn't exist: create it, or set NATS_ENSURE_STREAMS=true", rt.stream, rt.topic)
		}
		sc := jetstream.StreamConfig{
			Name:              rt.stream,
			Subjects:          []string{rt.filter},
			Storage:           jetstream.FileStorage,
			Replicas:          c.cfg.StreamReplicas,
			MaxAge:            c.cfg.StreamMaxAge,
			Duplicates:        c.cfg.DuplicateWindow,
			AllowMsgSchedules: true,
			Metadata:          map[string]string{metaPartitions: strconv.Itoa(c.cfg.Partitions)},
		}
		_, err = c.js.CreateStream(ctx, sc)
		if err == nil {
			c.log.Info("created nats stream", "component", c.name, "stream", rt.stream, "subjects", rt.filter, "partitions", c.cfg.Partitions)
			return c.cfg.Partitions, nil
		}
		if !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			return 0, errs.Wrap(err, errs.KindUnavailable, "cannot create nats stream %s", rt.stream)
		}
		s, err = c.js.Stream(ctx, rt.stream) // another replica created it first
	}
	if err != nil {
		return 0, errs.Wrap(err, errs.KindUnavailable, "cannot read nats stream %s", rt.stream)
	}
	sc := s.CachedInfo().Config
	n, err := strconv.Atoi(sc.Metadata[metaPartitions])
	if err != nil || n <= 0 {
		n = c.cfg.Partitions
	}
	if c.cfg.EnsureStreams {
		if err := c.update(ctx, sc, rt, n); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// update brings an existing stream's settings in line with the config,
// keeping its partition count.
func (c *Client) update(ctx context.Context, sc jetstream.StreamConfig, rt route, partitions int) error {
	want := sc
	if !slices.Contains(want.Subjects, rt.filter) {
		want.Subjects = append(slices.Clone(want.Subjects), rt.filter)
	}
	want.MaxAge, want.Duplicates, want.Replicas = c.cfg.StreamMaxAge, c.cfg.DuplicateWindow, c.cfg.StreamReplicas
	want.AllowMsgSchedules = true
	if want.Metadata[metaPartitions] == "" {
		want.Metadata = map[string]string{metaPartitions: strconv.Itoa(partitions)}
		for k, v := range sc.Metadata {
			want.Metadata[k] = v
		}
	}
	if slices.Equal(want.Subjects, sc.Subjects) && want.MaxAge == sc.MaxAge && want.Duplicates == sc.Duplicates &&
		want.Replicas == sc.Replicas && want.AllowMsgSchedules == sc.AllowMsgSchedules && want.Metadata[metaPartitions] == sc.Metadata[metaPartitions] {
		return nil
	}
	if _, err := c.js.UpdateStream(ctx, want); err != nil {
		return errs.Wrap(err, errs.KindUnavailable, "cannot update nats stream %s", rt.stream)
	}
	c.log.Info("updated nats stream", "component", c.name, "stream", rt.stream)
	return nil
}

// publish sends one message to topic and waits for JetStream to store it.
// id deduplicates: JetStream drops a second message with the same ID within
// the duplicate window, so retried sends are safe.
func (c *Client) publish(ctx context.Context, topic, key, id string, data []byte, props map[string]string, at, deliverAt time.Time) error {
	r, err := c.resolve(ctx, topic)
	if err != nil {
		return err
	}
	if at.IsZero() {
		at = time.Now()
	}
	if id == "" {
		id = nuid.Next()
	}
	ctx, span := startSend(ctx, topic)
	defer span.End()
	props = outProperties(ctx, props)
	injectTrace(ctx, props)

	pkey := key
	if pkey == "" {
		pkey = id
	}
	target := r.subject(partitionOf(pkey, r.partitions))
	m := &natsgo.Msg{Subject: target, Data: data, Header: toHeader(props, key, at)}
	opts := []jetstream.PublishOpt{jetstream.WithMsgID(id), jetstream.WithExpectStream(r.stream)}
	if !deliverAt.IsZero() {
		m.Subject = r.scheduleSubject(nuid.Next())
		opts = append(opts, jetstream.WithScheduleAt(deliverAt), jetstream.WithScheduleTarget(target))
	}
	_, err = c.js.PublishMsg(ctx, m, opts...)
	if err != nil {
		failSpan(span, err)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, jetstream.ErrMessageSchedulesDisabled):
			return errs.Wrap(err, errs.KindInvalid, "DeliverAt needs message schedules (NATS 2.12 or later) on stream %s", r.stream)
		}
		return errs.Wrap(err, errs.KindUnavailable, "cannot send to %s", topic)
	}
	return nil
}
