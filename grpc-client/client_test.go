package grpcclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/meta"
)

var _ app.Component = (*Conn)(nil)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

// testServer is a raw gRPC server whose behaviour is picked by the request.
type testServer struct {
	flaky atomic.Int32 // calls to "flaky" so far
}

func gokodaStatus(code codes.Code, msg, reason string, md map[string]string) error {
	st, _ := status.New(code, msg).WithDetails(&errdetails.ErrorInfo{Domain: "gokoda", Reason: reason, Metadata: md})
	return st.Err()
}

func (s *testServer) say(ctx context.Context, v string) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	get := func(k string) string {
		if vs := md.Get(k); len(vs) > 0 {
			return vs[0]
		}
		return ""
	}
	switch v {
	case "echo":
		dl, ok := ctx.Deadline()
		has := "no-deadline"
		if ok && time.Until(dl) > 0 {
			has = "deadline"
		}
		return strings.Join([]string{get("x-request-id"), get("x-caller"), get("authorization"), has}, "|"), nil
	case "notfound":
		return "", gokodaStatus(codes.NotFound, "account acc_9 not found", "account_not_found", map[string]string{"id": "acc_9"})
	case "precondition":
		return "", gokodaStatus(codes.FailedPrecondition, "balance too low", "insufficient_funds", nil)
	case "plain-kind":
		return "", gokodaStatus(codes.AlreadyExists, "exists", "conflict", nil)
	case "foreign":
		st, _ := status.New(codes.PermissionDenied, "nope").WithDetails(&errdetails.ErrorInfo{Domain: "other.example", Reason: "X"})
		return "", st.Err()
	case "internal":
		return "", status.Error(codes.Internal, "internal error")
	case "flaky":
		if s.flaky.Add(1) <= 2 {
			return "", status.Error(codes.Unavailable, "warming up")
		}
		return "ok after retries", nil
	case "slow":
		<-ctx.Done()
		return "", status.FromContextError(ctx.Err()).Err()
	}
	return "echo:" + v, nil
}

func (s *testServer) desc() *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "test.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "Say", Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			req := new(wrapperspb.StringValue)
			if err := dec(req); err != nil {
				return nil, err
			}
			out, err := s.say(ctx, req.Value)
			if err != nil {
				return nil, err
			}
			return wrapperspb.String(out), nil
		}}},
		Streams: []grpc.StreamDesc{{StreamName: "Count", ServerStreams: true, Handler: func(_ any, ss grpc.ServerStream) error {
			req := new(wrapperspb.StringValue)
			if err := ss.RecvMsg(req); err != nil {
				return err
			}
			md, _ := metadata.FromIncomingContext(ss.Context())
			for i := range 2 {
				if err := ss.SendMsg(wrapperspb.String(md.Get("x-request-id")[0] + string(rune('a'+i)))); err != nil {
					return err
				}
			}
			if req.Value == "fail" {
				return gokodaStatus(codes.NotFound, "gone mid-stream", "stream_gone", nil)
			}
			return nil
		}}},
	}
}

func startServer(t *testing.T) (*testServer, string) {
	t.Helper()
	ts := &testServer{}
	gs := grpc.NewServer()
	gs.RegisterService(ts.desc(), struct{}{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = gs.Serve(ln) }()
	t.Cleanup(gs.Stop)
	return ts, ln.Addr().String()
}

func dial(t *testing.T, cfg Config, opts ...Option) *Conn {
	t.Helper()
	c, err := Dial(context.Background(), cfg, append([]Option{quiet}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return c
}

func say(ctx context.Context, c *Conn, v string) (string, error) {
	out := new(wrapperspb.StringValue)
	err := c.Invoke(ctx, "/test.Echo/Say", wrapperspb.String(v), out)
	return out.Value, err
}

func TestCallsAndErrorMapping(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, Config{Target: addr})
	ctx := context.Background()

	if got, err := say(ctx, c, "hi"); err != nil || got != "echo:hi" {
		t.Fatalf("ok call: %q, %v", got, err)
	}

	_, err := say(ctx, c, "notfound")
	e, _ := errs.As(err)
	if !errs.Is(err, errs.KindNotFound) || errs.Code(err) != "account_not_found" || errs.Message(err) != "account acc_9 not found" || e.Details["id"] != "acc_9" {
		t.Errorf("not found: %v code %s details %v", err, errs.Code(err), e.Details)
	}
	if st, ok := status.FromError(err); !ok || st.Code() != codes.NotFound {
		t.Error("the status should still be reachable")
	}

	_, err = say(ctx, c, "precondition")
	if !errs.Is(err, errs.KindPrecondition) || errs.Code(err) != "insufficient_funds" {
		t.Errorf("precondition: %v %s", err, errs.Code(err))
	}
	_, err = say(ctx, c, "plain-kind")
	if !errs.Is(err, errs.KindConflict) || errs.Code(err) != "conflict" {
		t.Errorf("reason equal to the kind name should not become a code: %s", errs.Code(err))
	}
	_, err = say(ctx, c, "foreign")
	if !errs.Is(err, errs.KindForbidden) || errs.Code(err) != "forbidden" {
		t.Errorf("ErrorInfo from another domain must be ignored: %s", errs.Code(err))
	}
	_, err = say(ctx, c, "internal")
	if errs.KindOf(err) != errs.KindUnknown || errs.Message(err) != "internal error" {
		t.Errorf("internal: %v", err)
	}
}

func TestMetadataPropagation(t *testing.T) {
	_, addr := startServer(t)
	forward := WithMetadata(func(ctx context.Context) metadata.MD {
		return metadata.Pairs("authorization", "Bearer from-hook")
	})
	c := dial(t, Config{Target: addr}, WithCaller("payrun"), forward)

	ctx := meta.WithRequestID(context.Background(), "req_abc")
	got, err := say(ctx, c, "echo")
	if err != nil || got != "req_abc|payrun|Bearer from-hook|deadline" {
		t.Errorf("metadata = %q, %v", got, err)
	}
	explicit := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer explicit", "x-request-id", "req_explicit")
	if got, _ := say(explicit, c, "echo"); got != "req_explicit|payrun|Bearer explicit|deadline" {
		t.Errorf("keys set by the caller must win: %q", got)
	}
}

func TestDefaultDeadlineAndCallerDeadline(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, Config{Target: addr, Timeout: 50 * time.Millisecond})
	start := time.Now()
	_, err := say(context.Background(), c, "slow")
	if !errs.Is(err, errs.KindUnavailable) || time.Since(start) > time.Second {
		t.Errorf("default deadline: %v after %v", err, time.Since(start))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if got, _ := say(ctx, c, "echo"); !strings.HasSuffix(got, "|deadline") {
		t.Errorf("caller deadline not propagated: %q", got)
	}
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if _, err := say(cctx, c, "hi"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}

func TestRetriesUnavailable(t *testing.T) {
	ts, addr := startServer(t)
	c := dial(t, Config{Target: addr})
	got, err := say(context.Background(), c, "flaky")
	if err != nil || got != "ok after retries" || ts.flaky.Load() != 3 {
		t.Errorf("flaky: %q, %v after %d calls", got, err, ts.flaky.Load())
	}

	ts2, addr2 := startServer(t)
	noRetry := dial(t, Config{Target: addr2, Retries: -1})
	if _, err := say(context.Background(), noRetry, "flaky"); !errs.Is(err, errs.KindUnavailable) || ts2.flaky.Load() != 1 {
		t.Errorf("Retries -1: %v after %d calls", err, ts2.flaky.Load())
	}
}

func TestUnreachableServer(t *testing.T) {
	c := dial(t, Config{Target: "127.0.0.1:1", Timeout: 300 * time.Millisecond, Retries: -1})
	if _, err := say(context.Background(), c, "hi"); !errs.Is(err, errs.KindUnavailable) {
		t.Errorf("unreachable: %v (%v)", err, errs.KindOf(err))
	}
}

func TestStreams(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, Config{Target: addr})
	ctx := meta.WithRequestID(context.Background(), "req_s")
	read := func(v string) ([]string, error) {
		cs, err := c.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/test.Echo/Count")
		if err != nil {
			return nil, err
		}
		if err := cs.SendMsg(wrapperspb.String(v)); err != nil {
			return nil, err
		}
		if err := cs.CloseSend(); err != nil {
			return nil, err
		}
		var out []string
		for {
			m := new(wrapperspb.StringValue)
			err := cs.RecvMsg(m)
			if err == io.EOF {
				return out, nil
			}
			if err != nil {
				return out, err
			}
			out = append(out, m.Value)
		}
	}
	got, err := read("ok")
	if err != nil || strings.Join(got, ",") != "req_sa,req_sb" {
		t.Fatalf("stream = %v, %v", got, err)
	}
	got, err = read("fail")
	if len(got) != 2 || !errs.Is(err, errs.KindNotFound) || errs.Code(err) != "stream_gone" {
		t.Errorf("stream error: %v, %v", got, err)
	}
}

func TestDialAndConfig(t *testing.T) {
	if _, err := Dial(context.Background(), Config{}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("empty target: %v", err)
	}
	if _, err := Dial(context.Background(), Config{Target: "dns:///x:1", TLS: true, TLSCAFile: "/nope.pem"}); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("missing CA file: %v", err)
	}
	c, err := Dial(context.Background(), Config{Target: "ledger:9090", TLS: true})
	if err != nil || c.Name() != "grpc-client:ledger:9090" {
		t.Fatalf("TLS dial: %v", err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Error(err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Errorf("second Stop: %v", err)
	}
	named, _ := Dial(context.Background(), Config{Target: "x:1"}, WithName("ledger"))
	if named.Name() != "ledger" {
		t.Error("WithName")
	}
	_ = named.Close()

	d := Config{}.withDefaults()
	if d.Timeout != 10*time.Second || d.Retries != 2 || d.KeepaliveTime != 30*time.Second || d.MaxRecvMsgBytes != 4<<20 {
		t.Errorf("defaults = %+v", d)
	}
	if (Config{Retries: 9}).withDefaults().Retries != 4 || (Config{Retries: -1}).withDefaults().Retries != 0 {
		t.Error("retry bounds")
	}
	if !strings.Contains(serviceConfig(2), `"maxAttempts":3`) || strings.Contains(serviceConfig(0), "retryPolicy") {
		t.Errorf("service config: %s / %s", serviceConfig(2), serviceConfig(0))
	}
}

func TestKindAndError(t *testing.T) {
	for code, kind := range map[codes.Code]errs.Kind{
		codes.InvalidArgument: errs.KindInvalid, codes.OutOfRange: errs.KindInvalid, codes.NotFound: errs.KindNotFound,
		codes.AlreadyExists: errs.KindConflict, codes.Aborted: errs.KindConflict, codes.FailedPrecondition: errs.KindPrecondition,
		codes.Unauthenticated: errs.KindUnauthenticated, codes.PermissionDenied: errs.KindForbidden,
		codes.ResourceExhausted: errs.KindExhausted, codes.Unavailable: errs.KindUnavailable,
		codes.DeadlineExceeded: errs.KindUnavailable, codes.Internal: errs.KindUnknown, codes.Unimplemented: errs.KindUnknown,
	} {
		if Kind(code) != kind {
			t.Errorf("Kind(%v) = %v, want %v", code, Kind(code), kind)
		}
	}
	if Error(nil) != nil || Error(io.EOF) != io.EOF {
		t.Error("nil and EOF must pass through")
	}
	already := errs.Forbidden("x")
	if Error(already) != already {
		t.Error("errs errors must pass through")
	}
	if !errs.Is(Error(errors.New("odd")), errs.KindUnknown) {
		t.Error("non-status errors become unknown")
	}
	if Error(status.Error(codes.Canceled, "x")) != context.Canceled {
		t.Error("Canceled → context.Canceled")
	}
}
