package grpcclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/meta"
)

var (
	mdRequestID = strings.ToLower(meta.HeaderRequestID)
	mdCaller    = strings.ToLower(meta.HeaderCaller)
)

// caller holds what the built-in interceptors need.
type caller struct {
	cfg Config
	o   options
}

// outgoing adds the request ID, caller and extra metadata to ctx, without
// overriding keys the caller already set.
func (c *caller) outgoing(ctx context.Context) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	setIfMissing := func(k, v string) {
		if v != "" && len(md.Get(k)) == 0 {
			md.Set(k, v)
		}
	}
	setIfMissing(mdRequestID, meta.RequestID(ctx))
	setIfMissing(mdCaller, c.o.caller)
	if c.o.metadata != nil {
		for k, vs := range c.o.metadata(ctx) {
			if len(md.Get(k)) == 0 {
				md.Set(k, vs...)
			}
		}
	}
	otel.GetTextMapPropagator().Inject(ctx, mdCarrier(md)) // the current span, as traceparent
	return metadata.NewOutgoingContext(ctx, md)
}

func (c *caller) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, span := startSpan(ctx, method)
	ctx = c.outgoing(ctx)
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
	}
	start := time.Now()
	err := invoke(ctx, method, req, reply, cc, opts...)
	c.logCall(ctx, method, err, start)
	endSpan(ctx, span, method, err, start)
	return Error(err)
}

// stream has no default deadline: streams are often long-lived. Errors from
// creating the stream and from RecvMsg/SendMsg are mapped to errs.
func (c *caller) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, span := startSpan(ctx, method)
	ctx = c.outgoing(ctx)
	start := time.Now()
	cs, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		c.logCall(ctx, method, err, start)
		endSpan(ctx, span, method, err, start)
		return nil, Error(err)
	}
	return &clientStream{ClientStream: cs, end: func(err error) { endSpan(ctx, span, method, err, start) }}, nil
}

// clientStream maps errors to errs and ends the call's span when the
// stream finishes (io.EOF or an error from RecvMsg).
type clientStream struct {
	grpc.ClientStream
	end  func(error)
	once sync.Once
}

func (s *clientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil {
		s.once.Do(func() {
			if errors.Is(err, io.EOF) {
				s.end(nil)
			} else {
				s.end(err)
			}
		})
	}
	return Error(err)
}
func (s *clientStream) SendMsg(m any) error { return Error(s.ClientStream.SendMsg(m)) }
func (s *clientStream) CloseSend() error    { return Error(s.ClientStream.CloseSend()) }

// logCall logs at debug for OK and client-side errors, warn when the
// server failed or couldn't be reached.
func (c *caller) logCall(ctx context.Context, method string, err error, start time.Time) {
	code := status.Code(err)
	level := slog.LevelDebug
	switch code {
	case codes.Unavailable, codes.Internal, codes.Unknown, codes.DataLoss, codes.Unimplemented, codes.DeadlineExceeded:
		level = slog.LevelWarn
	}
	c.logger(ctx).Log(ctx, level, "grpc client call", "method", method, "code", code.String(), "took", time.Since(start))
}
