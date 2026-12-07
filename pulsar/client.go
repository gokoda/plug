// Package pulsar connects a service to Apache Pulsar with typed producers
// and consumers, pluggable codecs, dead-lettering and app.App lifecycle.
//
//	client, err := pulsar.Open(ctx, cfg.Pulsar)
//	payslips := pulsar.NewProducer[Payslip](client, "payslips")
//	mailer := pulsar.NewConsumer(client, pulsar.ConsumerConfig{Topic: "payslips", Subscription: "mailer"},
//		func(ctx context.Context, m pulsar.Message[Payslip]) error {
//			return send(ctx, m.Value) // nil acks; an error nacks and redelivers with backoff
//		})
//	a.Add(client, payslips, mailer)
//
// A handler error of kind errs.KindInvalid (and a payload that can't be
// decoded) can never succeed, so the message goes straight to the
// dead-letter topic; other errors nack it, and after MaxRedeliveries it is
// dead-lettered too. Values are JSON by default; use WithCodec for protobuf
// or raw bytes.
//
// Publisher adapts Pulsar to core/event.Publisher, so the porm outbox relay
// publishes domain events through it, and NewEventConsumer feeds them to a
// core/event.Mux. For unit tests, pulsar/membus provides in-memory
// producers, subscriptions and a publisher with the same semantics.
package pulsar

import (
	"context"
	"log/slog"
	"strings"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"
	plog "github.com/apache/pulsar-client-go/pulsar/log"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
)

// Config holds the client settings. Load it with github.com/gokoda/core/config;
// zero fields get the defaults shown in the tags.
type Config struct {
	URL               string        `env:"URL" default:"pulsar://localhost:6650"`
	Token             string        `env:"TOKEN" secret:"true"` // JWT for token authentication
	TLSTrustCertsFile string        `env:"TLS_TRUST_CERTS_FILE"`
	ConnectionTimeout time.Duration `env:"CONNECTION_TIMEOUT" default:"10s"`
	OperationTimeout  time.Duration `env:"OPERATION_TIMEOUT" default:"30s"`

	// CreateTopics creates a topic through the admin API when a producer or
	// consumer finds it missing (TopicNotFound), creating its namespace too
	// if needed; consumers also create their dead-letter topic up front.
	// For clusters that disable automatic topic creation. The token needs
	// permission to create topics (and namespaces, if they may be missing).
	CreateTopics bool `env:"CREATE_TOPICS"`
	// CreateTenants, with CreateTopics, also creates a missing tenant,
	// allowed on every cluster. Creating tenants needs a superuser, so this
	// is for local and test clusters.
	CreateTenants bool `env:"CREATE_TENANTS"`
	// TopicPartitions is the partition count of created topics (default 0:
	// a non-partitioned topic).
	TopicPartitions int `env:"TOPIC_PARTITIONS"`
	// AdminURL is the broker's web service, for creating topics (default:
	// URL's first host on port 8080 over http, or 8443 over https for
	// pulsar+ssl://).
	AdminURL string `env:"ADMIN_URL"`
}

func (c Config) withDefaults() Config {
	if c.URL == "" {
		c.URL = "pulsar://localhost:6650"
	}
	if c.ConnectionTimeout <= 0 {
		c.ConnectionTimeout = 10 * time.Second
	}
	if c.OperationTimeout <= 0 {
		c.OperationTimeout = 30 * time.Second
	}
	return c
}

// Option configures Open.
type Option func(*Client)

// WithLogger sets the logger used by the client and everything built on it
// (default: log.FromContext of Open's context).
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.log = l } }

// WithName sets the component name (default "pulsar").
func WithName(name string) Option { return func(c *Client) { c.name = name } }

// Client is a connection to a Pulsar cluster, shared by producers and
// consumers. Add it to the app before them so it closes after them.
type Client struct {
	c      ap.Client
	cfg    Config
	topics *topicCreator
	log    *slog.Logger
	name   string
}

// Open creates a client. Like the underlying library it connects lazily:
// producers and consumers connect when they start.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Client, error) {
	cfg = cfg.withDefaults()
	if !strings.HasPrefix(cfg.URL, "pulsar://") && !strings.HasPrefix(cfg.URL, "pulsar+ssl://") {
		return nil, errs.Invalid("pulsar URL %q must start with pulsar:// or pulsar+ssl://", cfg.URL)
	}
	if cfg.TopicPartitions < 0 {
		return nil, errs.Invalid("pulsar topic partitions must not be negative, got %d", cfg.TopicPartitions)
	}
	if cfg.CreateTenants && !cfg.CreateTopics {
		return nil, errs.Invalid("pulsar: CREATE_TENANTS needs CREATE_TOPICS")
	}
	if cfg.CreateTopics || cfg.AdminURL != "" {
		if err := cfg.checkAdminURL(); err != nil {
			return nil, err
		}
	}
	c := &Client{name: "pulsar", cfg: cfg, topics: newTopicCreator(cfg)}
	for _, o := range opts {
		o(c)
	}
	if c.log == nil {
		c.log = log.FromContext(ctx)
	}
	c.topics.log = c.log
	o := ap.ClientOptions{
		URL:                   cfg.URL,
		ConnectionTimeout:     cfg.ConnectionTimeout,
		OperationTimeout:      cfg.OperationTimeout,
		TLSTrustCertsFilePath: cfg.TLSTrustCertsFile,
		Logger:                plog.NewLoggerWithSlog(slog.New(minLevel{c.log.Handler(), slog.LevelWarn})),
	}
	if cfg.Token != "" {
		o.Authentication = ap.NewAuthenticationToken(cfg.Token)
	}
	pc, err := ap.NewClient(o)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindInvalid, "invalid pulsar settings")
	}
	c.c = pc
	return c, nil
}

// Native returns the underlying pulsar-client-go client, for anything this
// package doesn't cover.
func (c *Client) Native() ap.Client { return c.c }

// Name returns the component name.
func (c *Client) Name() string { return c.name }

// Start does nothing: connections are made by producers and consumers.
func (c *Client) Start(context.Context) error { return nil }

// Stop closes the client and its connections.
func (c *Client) Stop(context.Context) error {
	c.c.Close()
	return nil
}

// minLevel drops records below a level; the Pulsar client is chatty at info.
type minLevel struct {
	slog.Handler
	min slog.Level
}

func (m minLevel) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= m.min && m.Handler.Enabled(ctx, l)
}

func (m minLevel) WithAttrs(a []slog.Attr) slog.Handler {
	return minLevel{m.Handler.WithAttrs(a), m.min}
}
func (m minLevel) WithGroup(n string) slog.Handler { return minLevel{m.Handler.WithGroup(n), m.min} }
