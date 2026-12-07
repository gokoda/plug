package pulsar

import (
	"errors"
	"fmt"
	"testing"

	ap "github.com/apache/pulsar-client-go/pulsar"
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
