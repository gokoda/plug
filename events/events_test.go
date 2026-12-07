package events_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/events"
)

// The publisher's domain events.

type Opened struct {
	Account string `json:"account"`
}

func (Opened) EventName() string { return "bank.opened" }

type Closed struct{ Account string }

func (Closed) EventName() string { return "bank.closed" }

type Audited struct{ Account string }

func (Audited) EventName() string { return "bank.audited" }

// The wire format of the protobuf topic: a string carrying the account,
// standing in for a generated envelope message.

func encode(e ddd.Event) (*wrapperspb.StringValue, error) {
	switch e := e.(type) {
	case Closed:
		return wrapperspb.String(e.Account), nil
	case Audited:
		return nil, nil // not published
	}
	return nil, errors.New("not on this topic")
}

// The consumer's own event type for the same messages.

type AccountGone struct{ ID string }

func (AccountGone) EventName() string { return "ledger.account_gone" }

func decode(m *wrapperspb.StringValue) (ddd.Event, error) {
	if m.Value == "" {
		return nil, events.ErrSkip
	}
	return AccountGone{ID: m.Value}, nil
}

const (
	jsonTopic  = "persistent://acme/bank/opened"
	protoTopic = "persistent://acme/bank/closed"
)

func publisher(t *testing.T) *events.Catalog {
	t.Helper()
	c, err := events.New(
		events.Topic(jsonTopic, events.JSON(), Opened{}),
		events.Topic(protoTopic, events.Proto(encode, nil), Closed{}, Audited{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func envelope(e ddd.Event) ddd.Envelope {
	return ddd.Envelope{ID: "evt_1", Name: e.EventName(), Event: e, AggregateID: "acc_1"}
}

func TestEncodeRoutesAndEncodesPerTopic(t *testing.T) {
	c := publisher(t)
	m, err := c.Encode(envelope(Opened{Account: "acc_1"}))
	if err != nil {
		t.Fatal(err)
	}
	if m.Topic != jsonTopic || string(m.Data) != `{"account":"acc_1"}` || m.Key != "acc_1" ||
		m.Headers[events.HeaderContentType] != "application/json" || c.Route(m) != jsonTopic {
		t.Errorf("JSON message = %+v", m)
	}

	m, err = c.Encode(envelope(Closed{Account: "acc_1"}))
	if err != nil {
		t.Fatal(err)
	}
	if m.Topic != protoTopic || m.Headers[events.HeaderContentType] != "application/x-protobuf" || c.Route(m) != protoTopic {
		t.Errorf("proto message = %+v", m)
	}

	if _, err := c.Encode(envelope(Audited{})); !errors.Is(err, events.ErrSkip) {
		t.Errorf("nil message: %v, want ErrSkip", err)
	}
	if _, err := c.Encode(envelope(AccountGone{})); err == nil || !strings.Contains(err.Error(), "ledger.account_gone is on no topic") {
		t.Errorf("undeclared event: %v", err)
	}
	if got := c.Topics(); len(got) != 2 || got[0] != jsonTopic || got[1] != protoTopic {
		t.Errorf("Topics = %v", got)
	}
}

func TestConsumerDecodesIntoItsOwnTypes(t *testing.T) {
	sent, err := publisher(t).Encode(envelope(Closed{Account: "acc_9"}))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := events.New(
		events.Topic(protoTopic, events.Proto(nil, decode)),
		events.Topic(jsonTopic, events.JSON(), &Opened{}),
	)
	if err != nil {
		t.Fatal(err)
	}

	mux := event.NewMux(event.WithDecoder(consumer))
	var got []string
	event.Handle(mux, func(_ context.Context, e AccountGone) error { got = append(got, "gone:"+e.ID); return nil })
	event.Handle(mux, func(_ context.Context, e *Opened) error { got = append(got, "opened:"+e.Account); return nil })

	ctx := context.Background()
	if err := mux.Dispatch(ctx, sent); err != nil {
		t.Fatal(err)
	}
	opened := event.Message{Name: "bank.opened", Topic: jsonTopic, Data: []byte(`{"account":"acc_2"}`)}
	if err := mux.Dispatch(ctx, opened); err != nil {
		t.Fatal(err)
	}
	empty := event.Message{Name: "bank.closed", Topic: protoTopic}
	if err := mux.Dispatch(ctx, empty); err != nil {
		t.Errorf("skipped message: %v", err)
	}
	garbage := event.Message{Name: "bank.closed", Topic: protoTopic, Data: []byte{0xff, 0xff}}
	if err := mux.Dispatch(ctx, garbage); err == nil {
		t.Error("undecodable message handled")
	}
	if strings.Join(got, ",") != "gone:acc_9,opened:acc_2" {
		t.Errorf("handled %v", got)
	}

	if e, err := consumer.Decode(event.Message{Name: "other.thing", Topic: "persistent://acme/other/x"}); e != nil || err != nil {
		t.Errorf("unknown topic decoded to %v, %v; want nil, nil", e, err)
	}
}

func TestMissingSideOfProto(t *testing.T) {
	consumer, _ := events.New(events.Topic(protoTopic, events.Proto(nil, decode), Closed{}))
	if _, err := consumer.Encode(envelope(Closed{})); err == nil || !strings.Contains(err.Error(), "no encode function") {
		t.Errorf("encode without encoder: %v", err)
	}
	pub := publisher(t)
	if _, err := pub.Decode(event.Message{Name: "bank.closed", Topic: protoTopic}); err == nil || !strings.Contains(err.Error(), "no decode function") {
		t.Errorf("decode without decoder: %v", err)
	}
}

func TestDeclarationMistakes(t *testing.T) {
	for name, opts := range map[string][]events.Option{
		"no name":     {events.Topic("", events.JSON())},
		"no codec":    {events.Topic(jsonTopic, events.Codec{})},
		"twice":       {events.Topic(jsonTopic, events.JSON()), events.Topic(jsonTopic, events.JSON())},
		"event twice": {events.Topic(jsonTopic, events.JSON(), Opened{}), events.Topic(protoTopic, events.JSON(), Opened{})},
		"nil event":   {events.Topic(jsonTopic, events.JSON(), nil)},
	} {
		if _, err := events.New(opts...); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// ports receives what the events module provides.
type ports struct {
	Encoder event.Encoder
	Decoder event.Decoder
	Router  event.Router
}

func TestModuleProvidesThePorts(t *testing.T) {
	t.Setenv("LOG_FORMAT", "json")
	got := &ports{}
	svc := gokoda.New("bank").
		Modules(events.Module(events.Topic(jsonTopic, events.JSON(), Opened{}))).
		Bind(func(b *gokoda.Binder) { b.Use(got) })
	if _, err := svc.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got.Encoder == nil || got.Decoder == nil || got.Router == nil {
		t.Errorf("ports = %+v", got)
	}
}

func TestModuleReportsMistakes(t *testing.T) {
	svc := gokoda.New("bank").Modules(events.Module(events.Topic("", events.JSON())))
	if _, err := svc.Build(context.Background()); err == nil || !strings.Contains(err.Error(), "a topic needs a name") {
		t.Errorf("err = %v", err)
	}
}
