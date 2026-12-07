package pulsar

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ap "github.com/apache/pulsar-client-go/pulsar"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
)

func TestAdminURL(t *testing.T) {
	for in, want := range map[string]string{
		"pulsar://localhost:6650":          "http://localhost:8080",
		"pulsar://broker":                  "http://broker:8080",
		"pulsar+ssl://broker.example:6651": "https://broker.example:8443",
		"pulsar://a:6650,b:6650":           "http://a:8080",
		"pulsar://[::1]:6650":              "http://[::1]:8080",
	} {
		if got := (Config{URL: in}).adminURL(); got != want {
			t.Errorf("adminURL(%q) = %q, want %q", in, got, want)
		}
	}
	if got := (Config{URL: "pulsar://b:6650", AdminURL: "http://admin:9090"}).adminURL(); got != "http://admin:9090" {
		t.Errorf("AdminURL not used: %q", got)
	}
}

func TestIsTopicNotFound(t *testing.T) {
	if !isTopicNotFound(fmt.Errorf("start: %w", ap.ErrTopicNotfound)) {
		t.Error("ErrTopicNotfound not recognised")
	}
	if !isTopicNotFound(errors.New("server error: TopicNotFound: persistent://t/ns/x")) {
		t.Error("a TopicNotFound server error not recognised")
	}
	if isTopicNotFound(errors.New("connection refused")) || isTopicNotFound(nil) {
		t.Error("other errors recognised as TopicNotFound")
	}
}

func TestNegativePartitions(t *testing.T) {
	if _, err := Open(t.Context(), Config{TopicPartitions: -1}, quiet); err == nil {
		t.Error("negative partitions accepted")
	}
}

func TestOpenChecksTopicSettings(t *testing.T) {
	for name, cfg := range map[string]Config{
		"broker port":            {CreateTopics: true, AdminURL: "http://localhost:6650"},
		"pulsar scheme":          {CreateTopics: true, AdminURL: "pulsar://localhost:8080"},
		"tenants without topics": {CreateTenants: true},
	} {
		if _, err := Open(t.Context(), cfg, quiet); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Open(t.Context(), Config{CreateTopics: true, CreateTenants: true}, quiet); err != nil {
		t.Errorf("defaults rejected: %v", err)
	}
}

// fakeAdmin answers topic creation with 500 until fails reaches zero.
func fakeAdmin(t *testing.T, fails int32, status int) (*topicCreator, *atomic.Int32) {
	var calls atomic.Int32
	left := atomic.Int32{}
	left.Store(fails)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPut || !strings.HasPrefix(r.URL.Path, "/admin/v2/persistent/t/ns/x") {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusTeapot)
			return
		}
		if left.Add(-1) >= 0 {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"reason":"Leader election on path /loadbalance/leader did not complete"}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	tc := newTopicCreator(Config{AdminURL: srv.URL})
	tc.retryFor, tc.retryMin, tc.retryMax = 2*time.Second, time.Millisecond, 5*time.Millisecond
	return tc, &calls
}

func TestCreateRetriesServerErrors(t *testing.T) {
	tc, calls := fakeAdmin(t, 3, http.StatusInternalServerError)
	if created, err := tc.create(t.Context(), "persistent://t/ns/x"); err != nil || !created {
		t.Fatalf("create = %v, %v", created, err)
	}
	if calls.Load() != 4 {
		t.Errorf("calls = %d, want 3 failures and a success", calls.Load())
	}
}

func TestCreateGivesUpAfterRetryFor(t *testing.T) {
	tc, _ := fakeAdmin(t, 1<<30, http.StatusServiceUnavailable)
	tc.retryFor = 50 * time.Millisecond
	start := time.Now()
	_, err := tc.create(t.Context(), "persistent://t/ns/x")
	if err == nil || !strings.Contains(err.Error(), "Leader election") {
		t.Errorf("err = %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("took %v", d)
	}
}

func TestCreateDoesNotRetryClientErrors(t *testing.T) {
	tc, calls := fakeAdmin(t, 1<<30, http.StatusForbidden)
	if _, err := tc.create(t.Context(), "persistent://t/ns/x"); err == nil {
		t.Fatal("no error")
	}
	if calls.Load() != 1 {
		t.Errorf("calls = %d, want 1", calls.Load())
	}
}

type namesRouter map[string]string

func (r namesRouter) Route(m event.Message) string { return r[m.Name] }
func (r namesRouter) Topics() []string {
	var out []string
	for _, t := range r {
		out = append(out, t)
	}
	return out
}

func TestPublisherNeedsATopic(t *testing.T) {
	c, err := Open(t.Context(), Config{}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop(t.Context())
	p := NewPublisher(c, "", WithRouter(namesRouter{"a.done": "persistent://t/ns/a"}))
	if p.Name() != "pulsar-publisher" || len(p.known) != 1 {
		t.Errorf("name %q, known %v", p.Name(), p.known)
	}
	err = p.Publish(t.Context(), event.Message{Name: "b.done"})
	if !errs.Is(err, errs.KindInvalid) || !strings.Contains(err.Error(), "no topic for event b.done") {
		t.Errorf("err = %v", err)
	}
}
