package grpcserver

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
	"github.com/gokoda/ids"
)

var (
	mdRequestID = strings.ToLower(meta.HeaderRequestID)
	mdCaller    = strings.ToLower(meta.HeaderCaller)
)

// The built-in chain, outermost first: request metadata → access log →
// errs to status → panic recovery → auth → user interceptors → handler.

func (s *Server) builtinUnary() []grpc.UnaryServerInterceptor {
	return []grpc.UnaryServerInterceptor{
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			ctx = s.incoming(ctx)
			ctx, span := startSpan(ctx, info.FullMethod)
			start := time.Now()
			resp, err := h(ctx, req)
			s.logCall(ctx, info.FullMethod, err, start)
			endSpan(ctx, span, info.FullMethod, err, start)
			return resp, err
		},
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			resp, err := h(ctx, req)
			if err != nil {
				return resp, s.toStatus(ctx, err)
			}
			return resp, nil
		},
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
			defer s.recover(ctx, info.FullMethod, &err)
			return h(ctx, req)
		},
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			ctx, err := s.authorise(ctx, info.FullMethod)
			if err != nil {
				return nil, err
			}
			return h(ctx, req)
		},
	}
}

func (s *Server) builtinStream() []grpc.StreamServerInterceptor {
	return []grpc.StreamServerInterceptor{
		func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			ctx := s.incoming(ss.Context())
			ctx, span := startSpan(ctx, info.FullMethod)
			start := time.Now()
			err := h(srv, &stream{ServerStream: ss, ctx: ctx})
			s.logCall(ctx, info.FullMethod, err, start)
			endSpan(ctx, span, info.FullMethod, err, start)
			return err
		},
		func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if err := h(srv, ss); err != nil {
				return s.toStatus(ss.Context(), err)
			}
			return nil
		},
		func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
			defer s.recover(ss.Context(), info.FullMethod, &err)
			return h(srv, ss)
		},
		func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			ctx, err := s.authorise(ss.Context(), info.FullMethod)
			if err != nil {
				return err
			}
			return h(srv, &stream{ServerStream: ss, ctx: ctx})
		},
	}
}

// stream replaces a ServerStream's context.
type stream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *stream) Context() context.Context { return s.ctx }

// incoming puts the server's logger, the request ID (from x-request-id or a
// new req_… ID, echoed in the response headers) and the caller in ctx.
func (s *Server) incoming(ctx context.Context) context.Context {
	ctx = log.WithContext(ctx, s.log)
	md, _ := metadata.FromIncomingContext(ctx)
	id := first(md, mdRequestID)
	if id == "" || len(id) > 128 {
		id = ids.New("req")
	}
	ctx = meta.WithRequestID(ctx, id)
	ctx = meta.WithCaller(ctx, first(md, mdCaller))
	_ = grpc.SetHeader(ctx, metadata.Pairs(mdRequestID, id)) // fails harmlessly outside a server call
	return ctx
}

func first(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// logCall logs one line per call: info for OK and client errors, error for
// server-side failures. Health checks are logged at debug level.
func (s *Server) logCall(ctx context.Context, method string, err error, start time.Time) {
	code := status.Code(err)
	level := slog.LevelInfo
	switch {
	case code == codes.Internal || code == codes.Unknown || code == codes.DataLoss || code == codes.Unimplemented:
		level = slog.LevelError
	case isInfra(method):
		level = slog.LevelDebug
	}
	log.FromContext(ctx).Log(ctx, level, "grpc call", "method", method, "code", code.String(), "took", time.Since(start))
}

// toStatus converts a handler error. The cause of a plain error (one
// without an errs kind or a gRPC status) is logged, since the caller only
// sees "internal error".
func (s *Server) toStatus(ctx context.Context, err error) error {
	st := Status(err)
	if _, isStatus := status.FromError(err); !isStatus && !isErrs(err) && st.Code() == codes.Internal {
		log.Error(ctx, "grpc handler failed", "err", err)
	}
	return st.Err()
}

// recover turns a panic into an errs.KindUnknown error, logged with the stack.
func (s *Server) recover(ctx context.Context, method string, err *error) {
	if p := recover(); p != nil {
		log.Error(ctx, "grpc handler panicked", "method", method, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
		*err = errs.New(errs.KindUnknown, "internal error")
	}
}

func (s *Server) authorise(ctx context.Context, method string) (context.Context, error) {
	if s.auth == nil || isInfra(method) {
		return ctx, nil
	}
	return s.auth(ctx, method)
}

// isInfra reports whether method belongs to the health or reflection services.
func isInfra(method string) bool {
	return strings.HasPrefix(method, "/grpc.health.v1.") || strings.HasPrefix(method, "/grpc.reflection.")
}
