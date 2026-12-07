package pulsar

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsaradmin"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/rest"
	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/utils"

	"github.com/gokoda/core/errs"
)

// topicCreator creates missing topics (and their namespaces) through the
// admin API when CreateTopics is on.
type topicCreator struct {
	cfg Config
	// retryFor bounds how long a call the server failed with 5xx is
	// retried, starting retryMin apart and doubling up to retryMax.
	retryFor, retryMin, retryMax time.Duration
	log                          *slog.Logger

	once  sync.Once
	admin pulsaradmin.Client
	err   error
}

func newTopicCreator(cfg Config) *topicCreator {
	return &topicCreator{cfg: cfg, retryFor: time.Minute, retryMin: 500 * time.Millisecond, retryMax: 5 * time.Second}
}

// adminURL is AdminURL, or the broker's web service derived from URL:
// pulsar://host:6650 → http://host:8080, pulsar+ssl://host:6651 → https://host:8443.
func (c Config) adminURL() string {
	if c.AdminURL != "" {
		return c.AdminURL
	}
	scheme, port, rest := "http", "8080", strings.TrimPrefix(c.URL, "pulsar://")
	if strings.HasPrefix(c.URL, "pulsar+ssl://") {
		scheme, port, rest = "https", "8443", strings.TrimPrefix(c.URL, "pulsar+ssl://")
	}
	host, _, _ := strings.Cut(rest, ",") // the first of several brokers
	host, _, _ = strings.Cut(host, "/")
	if i := strings.LastIndex(host, ":"); i > strings.LastIndex(host, "]") {
		host = host[:i]
	}
	return scheme + "://" + host + ":" + port
}

// checkAdminURL rejects an admin URL that can't be Pulsar's web service.
func (c Config) checkAdminURL() error {
	u, err := url.Parse(c.adminURL())
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errs.Invalid("pulsar admin URL %q must be http:// or https:// with a host (Pulsar's web service, usually port 8080)", c.adminURL())
	}
	if p := u.Port(); p == "6650" || p == "6651" {
		return errs.Invalid("pulsar admin URL %q uses the broker port %s; the admin API is on the web service port, usually 8080 (8443 for TLS)", c.adminURL(), p)
	}
	return nil
}

func (t *topicCreator) client() (pulsaradmin.Client, error) {
	t.once.Do(func() {
		u := t.cfg.adminURL()
		t.admin, t.err = pulsaradmin.NewClient(&pulsaradmin.Config{
			WebServiceURL:         u,
			Token:                 t.cfg.Token,
			TLSTrustCertsFilePath: t.cfg.TLSTrustCertsFile,
		})
		if t.err != nil {
			t.err = errs.Wrap(t.err, errs.KindInvalid, "invalid pulsar admin settings")
		}
	})
	return t.admin, t.err
}

// create creates topic, and its namespace when that is missing too. A topic
// that already exists is not an error.
func (t *topicCreator) create(ctx context.Context, topic string) (created bool, err error) {
	admin, err := t.client()
	if err != nil {
		return false, err
	}
	name, err := utils.GetTopicName(topic)
	if err != nil {
		return false, errs.Invalid("pulsar topic %q: %v", topic, err)
	}
	err = t.retry(ctx, func() error { return admin.Topics().CreateWithContext(ctx, *name, t.cfg.TopicPartitions) })
	if adminCode(err) == http.StatusNotFound {
		// The namespace is missing, and perhaps its tenant.
		if err := t.createNamespace(ctx, admin, name); err != nil {
			return false, errs.Wrap(err, errs.KindUnavailable, "cannot create the pulsar topic %s", topic)
		}
		err = t.retry(ctx, func() error { return admin.Topics().CreateWithContext(ctx, *name, t.cfg.TopicPartitions) })
	}
	switch {
	case err == nil:
		return true, nil
	case adminCode(err) == http.StatusConflict:
		return false, nil
	default:
		return false, errs.Wrap(t.hint(err), errs.KindUnavailable, "cannot create the pulsar topic %s", topic)
	}
}

func (t *topicCreator) createNamespace(ctx context.Context, admin pulsaradmin.Client, name *utils.TopicName) error {
	ns := name.GetTenant() + "/" + name.GetNamespace()
	err := t.retry(ctx, func() error { return admin.Namespaces().CreateNamespaceWithContext(ctx, ns) })
	if adminCode(err) == http.StatusNotFound { // the tenant is missing
		if !t.cfg.CreateTenants {
			return errs.Wrap(err, errs.KindUnavailable,
				"cannot create the pulsar namespace %s: create the tenant %s, or set CREATE_TENANTS", ns, name.GetTenant())
		}
		if err := t.createTenant(ctx, admin, name.GetTenant()); err != nil {
			return err
		}
		err = t.retry(ctx, func() error { return admin.Namespaces().CreateNamespaceWithContext(ctx, ns) })
	}
	if err != nil && adminCode(err) != http.StatusConflict {
		return errs.Wrap(t.hint(err), errs.KindUnavailable, "cannot create the pulsar namespace %s", ns)
	}
	return nil
}

// createTenant creates a tenant allowed on every cluster of the instance.
func (t *topicCreator) createTenant(ctx context.Context, admin pulsaradmin.Client, tenant string) error {
	var clusters []string
	err := t.retry(ctx, func() (err error) {
		clusters, err = admin.Clusters().ListWithContext(ctx)
		return err
	})
	if err != nil {
		return errs.Wrap(t.hint(err), errs.KindUnavailable, "cannot list the pulsar clusters for the tenant %s", tenant)
	}
	err = t.retry(ctx, func() error {
		return admin.Tenants().CreateWithContext(ctx, utils.TenantData{Name: tenant, AllowedClusters: clusters})
	})
	if err != nil && adminCode(err) != http.StatusConflict {
		return errs.Wrap(t.hint(err), errs.KindUnavailable, "cannot create the pulsar tenant %s", tenant)
	}
	return nil
}

// hint explains errors that aren't answers from the admin API, which
// usually means the admin URL points somewhere else.
func (t *topicCreator) hint(err error) error {
	if err == nil || adminCode(err) != 0 {
		return err
	}
	return fmt.Errorf("%w (is the admin URL %s Pulsar's web service, usually port 8080?)", err, t.cfg.adminURL())
}

// retry runs call again while the server answers 5xx, as a broker that is
// still starting does (a load-balancer leader election that hasn't
// finished, for one), for up to retryFor. Other errors return at once.
func (t *topicCreator) retry(ctx context.Context, call func() error) error {
	deadline := time.Now().Add(t.retryFor)
	wait := t.retryMin
	for {
		err := call()
		if adminCode(err) < 500 || time.Now().Add(wait).After(deadline) {
			return err
		}
		if t.log != nil {
			t.log.Warn("pulsar admin not ready, retrying", "err", err, "in", wait)
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(wait):
		}
		wait = min(wait*2, t.retryMax)
	}
}

func adminCode(err error) int {
	var e rest.Error
	if errors.As(err, &e) {
		return e.Code
	}
	var p *rest.Error
	if errors.As(err, &p) {
		return p.Code
	}
	return 0
}

// isTopicNotFound reports whether a producer or consumer failed because a
// topic doesn't exist and the broker won't create it.
func isTopicNotFound(err error) bool {
	var e *ap.Error
	if errors.As(err, &e) && e.Result() == ap.TopicNotFound {
		return true
	}
	return err != nil && strings.Contains(err.Error(), "TopicNotFound")
}

// withTopics runs open, and when it fails because a topic is missing and
// topic creation is on, creates the topics and runs it once more.
func (c *Client) withTopics(ctx context.Context, topics []string, open func() error) error {
	err := open()
	if !c.cfg.CreateTopics || !isTopicNotFound(err) {
		return err
	}
	if cerr := c.createTopics(ctx, topics...); cerr != nil {
		return errors.Join(err, cerr)
	}
	return open()
}

// createTopics creates the topics that don't exist yet.
func (c *Client) createTopics(ctx context.Context, topics ...string) error {
	for _, topic := range topics {
		created, err := c.topics.create(ctx, topic)
		if err != nil {
			return err
		}
		if created {
			c.log.Info("created pulsar topic", "topic", topic, "partitions", c.topics.cfg.TopicPartitions)
		}
	}
	return nil
}

// CreateTopic creates topic (and its namespace) through the admin API,
// whether or not CreateTopics is set; a topic that exists is left alone.
func (c *Client) CreateTopic(ctx context.Context, topic string) error {
	_, err := c.topics.create(ctx, topic)
	return err
}
