package grpcserver

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/health"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
)

var _ app.Component = (*Server)(nil)

type principalKey struct{}

// say is the test service's unary method; the request picks the behaviour.
func say(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	switch req.Value {
	case "notfound":
		return nil, errs.NotFound("pay run run_9 not found").WithCode("payrun_not_found").WithDetail("id", "run_9")
	case "plain":
		return nil, errors.New("db password hunter2 rejected")
	case "panic":
		panic("nil map")
	case "status":
		return nil, status.Error(codes.Aborted, "custom status")
	case "deadline":
		return nil, context.DeadlineExceeded
	case "who":
		p, _ := ctx.Value(principalKey{}).(string)
		return wrapperspb.String(p + "|" + meta.Caller(ctx) + "|" + meta.RequestID(ctx)), nil
	}
	return wrapperspb.String("echo:" + req.Value), nil
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Say",
		Handler: func(srv any, ctx context.Context, dec func(any) error, in grpc.UnaryServerInterceptor) (any, error) {
			req := new(wrapperspb.StringValue)
			if err := dec(req); err != nil {
				return nil, err
			}
			h := func(ctx context.Context, r any) (any, error) { return say(ctx, r.(*wrapperspb.StringValue)) }
			if in == nil {
				return h(ctx, req)
			}
			return in(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Say"}, h)
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Count",
		ServerStreams: true,
		Handler: func(srv any, ss grpc.ServerStream) error {
			req := new(wrapperspb.StringValue)
			if err := ss.RecvMsg(req); err != nil {
				return err
			}
			if req.Value == "panic" {
				panic("stream bug")
			}
			if req.Value == "forbidden" {
				return errs.Forbidden("not yours")
			}
			for _, s := range []string{"1", "2", "3"} {
				if err := ss.SendMsg(wrapperspb.String(s + meta.RequestID(ss.Context())[:4])); err != nil {
					return err
				}
			}
			return nil
		},
	}},
}

type env struct {
	srv  *Server
	conn *grpc.ClientConn
	logs *bytes.Buffer
}

func start(t *testing.T, cfg Config, opts ...Option) env {
	t.Helper()
	var buf bytes.Buffer
	cfg.Addr = "127.0.0.1:0"
	srv := New(cfg, append([]Option{WithLogger(log.New(log.Config{Output: &buf, Level: "debug"}))}, opts...)...)
	srv.Register(func(s *grpc.Server) { s.RegisterService(&echoDesc, struct{}{}) })
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := srv.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return env{srv: srv, conn: conn, logs: &buf}
}

func (e env) say(ctx context.Context, v string, opts ...grpc.CallOption) (string, error) {
	resp := new(wrapperspb.StringValue)
	err := e.conn.Invoke(ctx, "/test.Echo/Say", wrapperspb.String(v), resp, opts...)
	return resp.Value, err
}

func errorInfo(t *testing.T, err error) *errdetails.ErrorInfo {
	t.Helper()
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info
		}
	}
	return nil
}

func TestUnaryErrorsBecomeStatuses(t *testing.T) {
	e := start(t, Config{})
	ctx := context.Background()

	if got, err := e.say(ctx, "hi"); err != nil || got != "echo:hi" {
		t.Fatalf("ok call: %q, %v", got, err)
	}

	_, err := e.say(ctx, "notfound")
	st := status.Convert(err)
	info := errorInfo(t, err)
	if st.Code() != codes.NotFound || st.Message() != "pay run run_9 not found" || info == nil ||
		info.Reason != "payrun_not_found" || info.Domain != ErrorDomain || info.Metadata["id"] != "run_9" {
		t.Errorf("not found: %v, info %+v", st, info)
	}

	_, err = e.say(ctx, "plain")
	if st := status.Convert(err); st.Code() != codes.Internal || st.Message() != "internal error" || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("plain error leaked or wrong code: %v", err)
	}
	if !strings.Contains(e.logs.String(), "hunter2") {
		t.Error("the cause of an internal error should be logged")
	}

	_, err = e.say(ctx, "panic")
	if st := status.Convert(err); st.Code() != codes.Internal || st.Message() != "internal error" {
		t.Errorf("panic: %v", err)
	}
	if !strings.Contains(e.logs.String(), "grpc handler panicked") {
		t.Error("panic not logged")
	}

	if _, err = e.say(ctx, "status"); status.Code(err) != codes.Aborted || status.Convert(err).Message() != "custom status" {
		t.Errorf("status passthrough: %v", err)
	}
	if _, err = e.say(ctx, "deadline"); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("deadline: %v", err)
	}
}

func TestRequestIDCallerAndLogs(t *testing.T) {
	e := start(t, Config{})
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-request-id", "req_given", "x-caller", "ledger")
	var hdr metadata.MD
	got, err := e.say(ctx, "who", grpc.Header(&hdr))
	if err != nil || got != "|ledger|req_given" {
		t.Fatalf("who = %q, %v", got, err)
	}
	if hdr.Get("x-request-id")[0] != "req_given" {
		t.Errorf("response header = %v", hdr)
	}
	got, _ = e.say(context.Background(), "who", grpc.Header(&hdr))
	if id := strings.Split(got, "|")[2]; !strings.HasPrefix(id, "req_") || hdr.Get("x-request-id")[0] != id {
		t.Errorf("generated id = %q, header %v", id, hdr)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, `"msg":"grpc call"`) || !strings.Contains(logs, `"method":"/test.Echo/Say"`) ||
		!strings.Contains(logs, `"request_id":"req_given"`) || !strings.Contains(logs, `"code":"OK"`) {
		t.Errorf("access log missing fields:\n%s", logs)
	}
}

func TestAuthHook(t *testing.T) {
	var calls atomic.Int32
	auth := func(ctx context.Context, method string) (context.Context, error) {
		calls.Add(1)
		md, _ := metadata.FromIncomingContext(ctx)
		switch token := first(md, "authorization"); token {
		case "":
			return nil, errs.Unauthenticated("missing token")
		case "Bearer guest":
			return nil, errs.Forbidden("%s needs payroll:write", method)
		default:
			return context.WithValue(ctx, principalKey{}, strings.TrimPrefix(token, "Bearer ")), nil
		}
	}
	e := start(t, Config{}, WithAuth(auth))

	if _, err := e.say(context.Background(), "hi"); status.Code(err) != codes.Unauthenticated {
		t.Errorf("no token: %v", err)
	}
	guest := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer guest")
	if _, err := e.say(guest, "hi"); status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "/test.Echo/Say") {
		t.Errorf("forbidden: %v", err)
	}
	ada := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer ada")
	if got, err := e.say(ada, "who"); err != nil || !strings.HasPrefix(got, "ada|") {
		t.Errorf("principal not passed on: %q, %v", got, err)
	}
	before := calls.Load()
	if _, err := healthpb.NewHealthClient(e.conn).Check(context.Background(), &healthpb.HealthCheckRequest{}); err != nil {
		t.Errorf("health must skip auth: %v", err)
	}
	if calls.Load() != before {
		t.Error("auth ran for the health service")
	}
}

func readStream(t *testing.T, conn *grpc.ClientConn, ctx context.Context, v string) ([]string, error) {
	t.Helper()
	cs, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/test.Echo/Count")
	if err != nil {
		return nil, err
	}
	if err := cs.SendMsg(wrapperspb.String(v)); err != nil {
		return nil, err
	}
	_ = cs.CloseSend()
	var out []string
	for {
		m := new(wrapperspb.StringValue)
		if err := cs.RecvMsg(m); err != nil {
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			return out, err
		}
		out = append(out, m.Value)
	}
}

func TestStreams(t *testing.T) {
	denyStreams := func(ctx context.Context, method string) (context.Context, error) {
		if strings.HasSuffix(method, "/Count") {
			md, _ := metadata.FromIncomingContext(ctx)
			if first(md, "authorization") == "" {
				return nil, errs.Unauthenticated("token required")
			}
		}
		return ctx, nil
	}
	e := start(t, Config{}, WithAuth(denyStreams))
	authed := metadata.AppendToOutgoingContext(context.Background(), "authorization", "x")

	got, err := readStream(t, e.conn, authed, "go")
	if err != nil || strings.Join(got, ",") != "1req_,2req_,3req_" {
		t.Fatalf("stream = %v, %v", got, err)
	}
	if _, err := readStream(t, e.conn, authed, "forbidden"); status.Code(err) != codes.PermissionDenied {
		t.Errorf("stream errs mapping: %v", err)
	}
	if _, err := readStream(t, e.conn, authed, "panic"); status.Code(err) != codes.Internal {
		t.Errorf("stream panic: %v", err)
	}
	if _, err := readStream(t, e.conn, context.Background(), "go"); status.Code(err) != codes.Unauthenticated {
		t.Errorf("stream auth: %v", err)
	}
}

func TestHealthService(t *testing.T) {
	var reg health.Registry
	var down atomic.Bool
	reg.Add("postgres", func(context.Context) error {
		if down.Load() {
			return errors.New("connection refused")
		}
		return nil
	})
	old := watchInterval
	watchInterval = 20 * time.Millisecond
	defer func() { watchInterval = old }()

	e := start(t, Config{}, WithHealth(&reg))
	hc := healthpb.NewHealthClient(e.conn)
	ctx := context.Background()
	check := func(service string) (healthpb.HealthCheckResponse_ServingStatus, error) {
		r, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: service})
		return r.GetStatus(), err
	}

	if st, err := check(""); err != nil || st != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("overall = %v, %v", st, err)
	}
	if st, err := check("postgres"); err != nil || st != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("postgres = %v, %v", st, err)
	}
	if _, err := check("nope"); status.Code(err) != codes.NotFound {
		t.Errorf("unknown service: %v", err)
	}

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := hc.Watch(wctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := w.Recv()
	down.Store(true)
	second, err := w.Recv()
	if err != nil || first.GetStatus() != healthpb.HealthCheckResponse_SERVING || second.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Errorf("watch: %v then %v, %v", first.GetStatus(), second.GetStatus(), err)
	}
	if st, _ := check(""); st != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Errorf("overall when down = %v", st)
	}
}

func TestHealthWithoutRegistryAndReflection(t *testing.T) {
	e := start(t, Config{})
	r, err := healthpb.NewHealthClient(e.conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil || r.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("no registry: %v, %v", r.GetStatus(), err)
	}
	if _, ok := e.srv.grpc.GetServiceInfo()["grpc.reflection.v1.ServerReflection"]; ok {
		t.Error("reflection should be off by default")
	}
	on := start(t, Config{Reflection: true})
	if _, ok := on.srv.grpc.GetServiceInfo()["grpc.reflection.v1.ServerReflection"]; !ok {
		t.Error("reflection should be registered when enabled")
	}
}

func TestUserInterceptorsRunInsideAuth(t *testing.T) {
	var order []string
	auth := func(ctx context.Context, _ string) (context.Context, error) {
		order = append(order, "auth")
		return ctx, nil
	}
	user := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		order = append(order, "user:"+meta.RequestID(ctx)[:4])
		return h(ctx, req)
	}
	e := start(t, Config{}, WithAuth(auth), WithUnaryInterceptors(user))
	if _, err := e.say(context.Background(), "hi"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "auth,user:req_" {
		t.Errorf("order = %v", order)
	}
}

func TestStopDrainsThenCancels(t *testing.T) {
	block := make(chan struct{})
	slow := grpc.ServiceDesc{
		ServiceName: "test.Slow",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "Wait", Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			_ = dec(new(wrapperspb.StringValue))
			select {
			case <-block:
			case <-ctx.Done():
			}
			return wrapperspb.String("done"), nil
		}}},
	}
	srv := New(Config{Addr: "127.0.0.1:0"}, WithLogger(log.New(log.Config{Output: io.Discard})))
	srv.Register(func(s *grpc.Server) { s.RegisterService(&slow, struct{}{}) })
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn, _ := grpc.NewClient("passthrough:///"+srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer conn.Close()
	go func() {
		_ = conn.Invoke(context.Background(), "/test.Slow/Wait", wrapperspb.String(""), new(wrapperspb.StringValue))
	}()
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := srv.Stop(ctx)
	if err == nil || time.Since(start) > 2*time.Second {
		t.Errorf("Stop with a stuck call should time out and force-stop: %v after %v", err, time.Since(start))
	}
	close(block)
}

func TestStartErrorsAndDefaults(t *testing.T) {
	e := start(t, Config{})
	other := New(Config{Addr: e.srv.Addr()}, WithLogger(log.New(log.Config{Output: io.Discard})))
	if err := other.Start(context.Background()); err == nil {
		t.Error("second server on the same port should fail to start")
	}
	if err := New(Config{}).Stop(context.Background()); err != nil {
		t.Error("Stop before Start should be a no-op")
	}
	c := Config{}.withDefaults()
	if c.Addr != ":9090" || c.MaxRecvMsgBytes != 4<<20 || c.KeepaliveTime != 20*time.Second || c.MaxConnectionIdle != time.Hour || c.Reflection {
		t.Errorf("defaults = %+v", c)
	}
	if New(Config{}, WithName("admin-grpc")).Name() != "admin-grpc" {
		t.Error("WithName")
	}
	defer func() {
		if recover() == nil {
			t.Error("bad TLS files should panic")
		}
	}()
	New(Config{TLSCertFile: "/nope.crt", TLSKeyFile: "/nope.key"})
}

func TestStatusMapping(t *testing.T) {
	for kind, code := range map[errs.Kind]codes.Code{
		errs.KindInvalid: codes.InvalidArgument, errs.KindNotFound: codes.NotFound, errs.KindConflict: codes.AlreadyExists,
		errs.KindPrecondition: codes.FailedPrecondition, errs.KindUnauthenticated: codes.Unauthenticated,
		errs.KindForbidden: codes.PermissionDenied, errs.KindExhausted: codes.ResourceExhausted,
		errs.KindUnavailable: codes.Unavailable, errs.KindUnknown: codes.Internal,
	} {
		if got := Status(errs.New(kind, "m")).Code(); got != code {
			t.Errorf("%v → %v, want %v", kind, got, code)
		}
	}
	if Status(nil).Code() != codes.OK || Status(context.Canceled).Code() != codes.Canceled {
		t.Error("nil / canceled")
	}
	wrapped := errs.Wrap(status.Error(codes.Unavailable, "upstream"), errs.KindPrecondition, "rule broken")
	if Status(wrapped).Code() != codes.FailedPrecondition {
		t.Error("an errs error wrapping a status error should use the errs kind")
	}
}
