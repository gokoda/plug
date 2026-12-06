package grpcclient

import (
	"context"
	"errors"
	"io"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/errs"
)

// errorDomain is the ErrorInfo domain set by github.com/gokoda/plug/grpc-server.
const errorDomain = "gokoda"

// Kind maps a gRPC code to an errs kind: the inverse of the server's
// mapping, with Aborted and OutOfRange folded into conflict and invalid.
func Kind(code codes.Code) errs.Kind {
	switch code {
	case codes.InvalidArgument, codes.OutOfRange:
		return errs.KindInvalid
	case codes.NotFound:
		return errs.KindNotFound
	case codes.AlreadyExists, codes.Aborted:
		return errs.KindConflict
	case codes.FailedPrecondition:
		return errs.KindPrecondition
	case codes.Unauthenticated:
		return errs.KindUnauthenticated
	case codes.PermissionDenied:
		return errs.KindForbidden
	case codes.ResourceExhausted:
		return errs.KindExhausted
	case codes.Unavailable, codes.DeadlineExceeded:
		return errs.KindUnavailable
	default:
		return errs.KindUnknown
	}
}

// Error turns a gRPC error into an errs error. nil, io.EOF (the end of a
// stream) and errors that already have a kind are returned unchanged;
// Canceled becomes context.Canceled. The status message becomes the safe
// message, and a gokoda ErrorInfo detail supplies the code and details.
// The status error stays the cause, so status.FromError still works.
func Error(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	if _, ok := errs.As(err); ok {
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return errs.Wrap(err, errs.KindUnknown, "grpc call failed")
	}
	if st.Code() == codes.Canceled {
		return context.Canceled
	}
	e := &errs.Error{Kind: Kind(st.Code()), Message: st.Message(), Err: err}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == errorDomain {
			if info.GetReason() != e.Kind.String() {
				e.Code = info.GetReason()
			}
			if len(info.GetMetadata()) > 0 {
				e.Details = info.GetMetadata()
			}
		}
	}
	return e
}
