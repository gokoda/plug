package events_test

import (
	"fmt"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/plug/events"
)

// A service's eventapi package declares what it publishes. Here Closed goes
// to one topic as protobuf and Opened to another as JSON; in a real service
// the protobuf message is a generated envelope with a oneof per event.
func Example() {
	catalog, err := events.New(
		events.Topic("persistent://acme/bank/accounts", events.Proto(encodeAccountEvent, nil), Closed{}),
		events.Topic("persistent://acme/bank/openings", events.JSON(), Opened{}),
	)
	if err != nil {
		panic(err)
	}
	m, _ := catalog.Encode(ddd.Envelope{Name: "bank.closed", Event: Closed{Account: "acc_1"}})
	fmt.Println(m.Topic, m.Headers[events.HeaderContentType])
	// Output: persistent://acme/bank/accounts application/x-protobuf
}

func encodeAccountEvent(e ddd.Event) (*wrapperspb.StringValue, error) {
	switch e := e.(type) {
	case Closed:
		return wrapperspb.String(e.Account), nil
	}
	return nil, events.ErrSkip
}
