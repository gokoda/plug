//go:build integration

package es_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/es"
)

var addr string

func TestMain(m *testing.M) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "docker.elastic.co/elasticsearch/elasticsearch:8.12.2",
			ExposedPorts: []string{"9200/tcp"},
			Env: map[string]string{
				"discovery.type":         "single-node",
				"xpack.security.enabled": "false",
				"ES_JAVA_OPTS":           "-Xms512m -Xmx512m",
			},
			WaitingFor: wait.ForHTTP("/_cluster/health?wait_for_status=yellow").WithPort("9200/tcp").
				WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start elasticsearch container:", err)
		os.Exit(1)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "9200/tcp")
	addr = fmt.Sprintf("http://%s:%s", host, port.Port())
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

var mappings = map[string]any{"mappings": map[string]any{"properties": map[string]any{
	"id":       map[string]any{"type": "keyword"},
	"employee": map[string]any{"type": "keyword"},
	"status":   map[string]any{"type": "keyword"},
	"net":      map[string]any{"type": "long"},
	"paid_at":  map[string]any{"type": "date"},
}}}

var n atomic.Int64

func setup(t *testing.T) (*es.Client, *es.Index[Payslip]) {
	t.Helper()
	c, err := es.Open(context.Background(), es.Config{Addresses: []string{addr}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	ix := es.NewIndex[Payslip](c, fmt.Sprintf("payslips-%d", n.Add(1)), es.WithRefresh(es.RefreshWaitFor))
	if err := ix.Ensure(context.Background(), mappings); err != nil {
		t.Fatal(err)
	}
	if err := ix.Ensure(context.Background(), mappings); err != nil {
		t.Fatalf("Ensure must be idempotent: %v", err)
	}
	return c, ix
}

func TestIntegrationDocuments(t *testing.T) {
	c, ix := setup(t)
	ctx := context.Background()
	if err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	slip := Payslip{ID: "ps_1", Employee: "emp_1", Status: "draft", Net: 500, PaidAt: time.Now().UTC().Truncate(time.Millisecond)}
	if err := ix.Put(ctx, slip.ID, slip); err != nil {
		t.Fatal(err)
	}
	got, err := ix.Get(ctx, "ps_1")
	if err != nil || got.Net != 500 || !got.PaidAt.Equal(slip.PaidAt) {
		t.Errorf("Get = %+v, %v", got, err)
	}
	if err := ix.Create(ctx, "ps_1", slip); !errs.Is(err, errs.KindConflict) {
		t.Errorf("Create on an existing id = %v", err)
	}
	if _, err := ix.Get(ctx, "missing"); !errs.Is(err, errs.KindNotFound) {
		t.Errorf("missing = %v", err)
	}
	if err := ix.Delete(ctx, "ps_1"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Delete(ctx, "ps_1"); !errs.Is(err, errs.KindNotFound) {
		t.Errorf("second delete = %v", err)
	}
	bad := es.NewIndex[Payslip](c, "payslips-missing-index")
	if _, err := bad.Search(ctx, es.Search{}); !errs.Is(err, errs.KindNotFound) {
		t.Errorf("search on a missing index = %v", err)
	}
}

func TestIntegrationSearch(t *testing.T) {
	_, ix := setup(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := range 25 {
		status := "paid"
		if i%5 == 0 {
			status = "draft"
		}
		_ = ix.Put(ctx, fmt.Sprintf("ps_%02d", i), Payslip{ID: fmt.Sprintf("ps_%02d", i), Employee: fmt.Sprintf("emp_%d", i%3), Status: status, Net: int64(i * 100), PaidAt: base.Add(time.Duration(i) * time.Hour)})
	}
	q := es.Bool().Filter(es.Term("status", "paid"), es.Range("net").Gte(500))
	var seen []string
	cursor := ""
	pages := 0
	for {
		res, err := ix.Search(ctx, es.Search{Query: q, Sort: es.By(es.Desc("paid_at"), es.Asc("id")), Size: 6, After: cursor})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if pages == 1 && res.Total != 16 {
			t.Errorf("total = %d, want 16", res.Total)
		}
		for _, h := range res.Hits {
			seen = append(seen, h.ID)
		}
		if res.Next == "" {
			break
		}
		cursor = res.Next
	}
	if len(seen) != 16 || seen[0] != "ps_24" || pages != 3 {
		t.Errorf("paged %d results over %d pages, first %s", len(seen), pages, seen[0])
	}

	res, err := ix.Search(ctx, es.Search{Size: 1, Aggs: map[string]any{
		"by_employee": map[string]any{"terms": map[string]any{"field": "employee"}},
		"total_net":   map[string]any{"sum": map[string]any{"field": "net"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var sum struct {
		Value float64 `json:"value"`
	}
	_ = json.Unmarshal(res.Aggs["total_net"], &sum)
	if sum.Value != 30000 || res.Aggs["by_employee"] == nil {
		t.Errorf("aggs = %s / %s", res.Aggs["total_net"], res.Aggs["by_employee"])
	}
	if _, err := ix.Search(ctx, es.Search{Query: es.Query{"nonsense_query": map[string]any{}}}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("bad query = %v", err)
	}
}

func TestIntegrationBulk(t *testing.T) {
	c, ix := setup(t)
	ctx := context.Background()
	var failed []string
	bulk := es.NewBulk[any](c, ix.Name(), es.BulkConfig{FlushBytes: 64 << 10}, es.OnFailure(func(_ context.Context, id string, _ error) {
		failed = append(failed, id)
	}))
	if err := bulk.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		_ = bulk.Index(ctx, fmt.Sprintf("b_%04d", i), Payslip{ID: fmt.Sprintf("b_%04d", i), Status: "paid", Net: int64(i)})
	}
	_ = bulk.Index(ctx, "bad", map[string]any{"net": "not a number"}) // rejected by the long mapping
	_ = bulk.Delete(ctx, "never-existed")                             // ignored
	if err := bulk.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	_ = ix.Refresh(ctx)
	res, err := ix.Search(ctx, es.Search{Size: 1})
	if err != nil || res.Total != 1000 {
		t.Errorf("indexed %d, %v", res.Total, err)
	}
	st := bulk.Stats()
	if st.Indexed != 1000 || st.Failed != 1 || len(failed) != 1 || failed[0] != "bad" {
		t.Errorf("stats = %+v, failed = %v", st, failed)
	}
}
