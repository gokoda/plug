package nats

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gokoda/core/errs"
)

func TestRouteOf(t *testing.T) {
	for topic, want := range map[string]route{
		"persistent://acme/payroll/payroll-events": {topic: "persistent://acme/payroll/payroll-events",
			base: "acme.payroll.payroll-events", stream: "ACME_PAYROLL", filter: "acme.payroll.>", durable: "payroll-events"},
		"non-persistent://acme/payroll/ticks": {topic: "non-persistent://acme/payroll/ticks",
			base: "acme.payroll.ticks", stream: "ACME_PAYROLL", filter: "acme.payroll.>", durable: "ticks"},
		"payslips": {topic: "payslips", base: "payslips", stream: "PAYSLIPS", filter: "payslips.>", durable: "payslips"},
	} {
		got, err := routeOf(topic)
		if err != nil || got != want {
			t.Errorf("routeOf(%q) = %+v, %v\nwant %+v", topic, got, err, want)
		}
	}
	r, _ := routeOf("persistent://acme/payroll/payroll-events")
	if r.subject(3) != "acme.payroll.payroll-events.3" || !strings.HasPrefix(r.scheduleSubject("x"), "acme.payroll.payroll-events.scheduled.") {
		t.Errorf("subjects = %q, %q", r.subject(3), r.scheduleSubject("x"))
	}
	for _, bad := range []string{"", "pay.slips", "pay slips", "a*", "persistent://acme/payroll", "persistent://acme//x", "persistent://a/b/c.d"} {
		if _, err := routeOf(bad); !errs.Is(err, errs.KindInvalid) {
			t.Errorf("routeOf(%q) accepted: %v", bad, err)
		}
	}
}

func TestPartitionOf(t *testing.T) {
	seen := map[int]bool{}
	for i := range 200 {
		key := fmt.Sprintf("emp_%d", i)
		p := partitionOf(key, 8)
		if p != partitionOf(key, 8) || p < 0 || p >= 8 {
			t.Fatalf("partitionOf(%q) = %d, not stable or out of range", key, p)
		}
		seen[p] = true
	}
	if len(seen) != 8 {
		t.Errorf("200 keys used %d of 8 partitions", len(seen))
	}
	if partitionOf("x", 1) != 0 || partitionOf("x", 0) != 0 {
		t.Error("one partition must be 0")
	}
}
