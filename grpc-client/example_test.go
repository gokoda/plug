package grpcclient_test

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	grpcclient "github.com/gokoda/plug/grpc-client"
)

func Example() {
	ctx := context.Background()
	conn, err := grpcclient.Dial(ctx, grpcclient.Config{Target: "dns:///ledger:9090"},
		grpcclient.WithCaller("payrun"),
		// Forward the end user's token to the downstream service.
		grpcclient.WithMetadata(func(ctx context.Context) metadata.MD {
			in, _ := metadata.FromIncomingContext(ctx)
			return metadata.MD{"authorization": in.Get("authorization")}
		}))
	if err != nil {
		panic(err)
	}
	a := app.New("payrun")
	a.Add(conn) // connects on Start, closes on Stop

	// ledger := ledgerpb.NewLedgerClient(conn)
	// bal, err := ledger.GetBalance(ctx, &ledgerpb.GetBalanceRequest{Account: id})

	// Every call's error is an errs error:
	err = grpcclient.Error(status.Error(codes.NotFound, "account acc_9 not found"))
	fmt.Println(errs.KindOf(err), errs.Message(err))
	// Output: not_found account acc_9 not found
}
