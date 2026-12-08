package nats_test

import (
	"context"
	"fmt"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/nats"
	"github.com/gokoda/plug/nats/membus"
)

type Payslip struct {
	Employee string `json:"employee"`
	Net      int64  `json:"net"`
}

// mail is the handler: nil acks, errs.Invalid dead-letters, other errors retry.
func mail(ctx context.Context, m nats.Message[Payslip]) error {
	if m.Value.Net < 0 {
		return errs.Invalid("net pay cannot be negative")
	}
	fmt.Println("mailing", m.Value.Employee)
	return nil
}

func Example() {
	// In production:
	//	client, _ := nats.Open(ctx, cfg.NATS)
	//	payslips := nats.NewProducer[Payslip](client, "payslips")
	//	mailer := nats.NewConsumer(client, nats.ConsumerConfig{Topic: "payslips", Subscription: "mailer"}, mail)
	//	a.Add(client, payslips, mailer)
	//
	// In unit tests, membus has the same semantics in memory:
	bus := membus.New()
	payslips := membus.NewProducer[Payslip](bus, "payslips")
	membus.Subscribe(bus, "payslips", "mailer", mail)

	ctx := context.Background()
	_ = payslips.Send(ctx, "emp_1", Payslip{"emp_1", 500})
	_ = payslips.Send(ctx, "emp_2", Payslip{"emp_2", -1})

	for _, d := range bus.DeadLetters("payslips") {
		fmt.Println("dead:", d.Key, d.Properties[nats.PropDeadReason])
	}
	// Output:
	// mailing emp_1
	// dead: emp_2 net pay cannot be negative
}
