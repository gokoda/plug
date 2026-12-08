package nats

import (
	"context"
	"strings"
	"testing"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
)

var (
	_ app.Component   = (*Publisher)(nil)
	_ event.Publisher = (*Publisher)(nil)
)

func TestPublisherNeedsATopic(t *testing.T) {
	c, _ := Open(context.Background(), Config{}, quiet)
	p := NewPublisher(c, "")
	if p.Name() != "nats-publisher" {
		t.Errorf("name = %q", p.Name())
	}
	err := p.Publish(context.Background(), event.Message{Name: "b.done"})
	if !errs.Is(err, errs.KindInvalid) || !strings.Contains(err.Error(), "no topic for event b.done") {
		t.Errorf("err = %v", err)
	}
}

func TestToEvent(t *testing.T) {
	m := Message[[]byte]{ID: "S:7", Key: "emp_1", Topic: "payroll-events", Value: []byte("{}"),
		Properties: map[string]string{PropEventID: "evt_1", PropEventName: "payroll.hired", "x": "y"}}
	e := ToEvent(m)
	if e.ID != "evt_1" || e.Name != "payroll.hired" || e.Topic != "payroll-events" || e.Key != "emp_1" || e.Headers["x"] != "y" || len(e.Headers) != 1 {
		t.Errorf("event = %+v", e)
	}
	bare := ToEvent(Message[[]byte]{ID: "S:8", Topic: "t"})
	if bare.ID != "S:8" || bare.Name != "t" || bare.Headers != nil {
		t.Errorf("bare = %+v", bare)
	}
}
