package grpcserver

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gokoda/core/errs"
)

// ErrorDomain is the ErrorInfo domain on statuses built from errs errors.
// The gokoda gRPC client looks for it to rebuild the errs error.
const ErrorDomain = "gokoda"

// Code maps an errs kind to a gRPC code.
func Code(kind errs.Kind) codes.Code {
	switch kind {
	case errs.KindInvalid:
		return codes.InvalidArgument
	case errs.KindNotFound:
		return codes.NotFound
	case errs.KindConflict:
		return codes.AlreadyExists
	case errs.KindPrecondition:
		return codes.FailedPrecondition
	case errs.KindUnauthenticated:
		return codes.Unauthenticated
	case errs.KindForbidden:
		return codes.PermissionDenied
	case errs.KindExhausted:
		return codes.ResourceExhausted
	case errs.KindUnavailable:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}

// Status converts an error to a gRPC status:
//
//   - a status error (from status.Error) is returned unchanged;
//   - context cancellation and deadlines become Canceled and DeadlineExceeded;
//   - an errs error gets the code for its kind, its safe message, and an
//     ErrorInfo detail with the errs code as Reason and the details as Metadata;
//   - anything else becomes Internal "internal error".
func Status(err error) *status.Status {
	if err == nil {
		return status.New(codes.OK, "")
	}
	if st, ok := status.FromError(err); ok && !isErrs(err) {
		return st
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.New(codes.Canceled, "canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.New(codes.DeadlineExceeded, "deadline exceeded")
	}
	kind := errs.KindOf(err)
	st := status.New(Code(kind), errs.Message(err))
	if kind == errs.KindUnknown {
		return st
	}
	info := &errdetails.ErrorInfo{Reason: errs.Code(err), Domain: ErrorDomain}
	if e, ok := errs.As(err); ok && len(e.Details) > 0 {
		info.Metadata = e.Details
	}
	if withInfo, err := st.WithDetails(info); err == nil {
		return withInfo
	}
	return st
}

// isErrs reports whether err carries an errs.Error. status.FromError also
// unwraps, so an errs error wrapping a status error must prefer errs.
func isErrs(err error) bool {
	_, ok := errs.As(err)
	return ok
}
