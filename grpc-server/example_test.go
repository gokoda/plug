package grpcserver_test

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	grpcserver "github.com/gokoda/plug/grpc-server"
)

// checkPermission is an auth hook: BFFs put their permission check here.
func checkPermission(ctx context.Context, fullMethod string) (context.Context, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("authorization")) == 0 {
		return nil, errs.Unauthenticated("missing token")
	}
	if strings.HasSuffix(fullMethod, "/Approve") && md.Get("authorization")[0] != "Bearer manager" {
		return nil, errs.Forbidden("approving pay runs needs payroll:approve")
	}
	return ctx, nil
}

func Example() {
	a := app.New("payrun")
	srv := grpcserver.New(grpcserver.Config{Addr: ":9090"},
		grpcserver.WithHealth(a.Health()),
		grpcserver.WithAuth(checkPermission))

	srv.Register(func(s *grpc.Server) {
		// payrunpb.RegisterPayRunServiceServer(s, handler)
	})
	a.Add(srv) // listens on Start, drains calls on Stop

	fmt.Println(srv.Name(), grpcserver.Status(errs.NotFound("pay run run_9 not found")).Code())
	// Output: grpc NotFound
}
