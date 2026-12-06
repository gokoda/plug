package pg

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gokoda/core/errs"
)

// Error translates a driver error into an errs kind, keeping the original
// as the cause. DB methods already call it; use it for errors from Pool().
//
//	no rows                                    → not found
//	unique or exclusion violation              → conflict (detail "constraint")
//	serialization failure, deadlock            → conflict (code "retry_transaction")
//	foreign key violation                      → precondition (detail "constraint")
//	not null, check, bad or out-of-range input → invalid
//	connection failures, shutdowns, overload,
//	statement timeout                          → unavailable
//
// Context cancellation and deadline errors, errors that already have a
// kind, and anything else (such as SQL syntax errors, which are bugs) are
// returned unchanged.
func Error(err error) error {
	if err == nil || isContextErr(err) {
		return err
	}
	if _, ok := errs.As(err); ok {
		return err
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return &errs.Error{Kind: errs.KindNotFound, Message: "not found", Err: err}
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fromPgError(pgErr, err)
	}
	var connErr *pgconn.ConnectError
	var netErr net.Error
	if errors.As(err, &connErr) || errors.As(err, &netErr) || pgconn.SafeToRetry(err) {
		return &errs.Error{Kind: errs.KindUnavailable, Message: "database unavailable", Err: err}
	}
	return err
}

func fromPgError(pgErr *pgconn.PgError, err error) error {
	e := &errs.Error{Err: err}
	withConstraint := func() {
		if pgErr.ConstraintName != "" {
			e.Details = map[string]string{"constraint": pgErr.ConstraintName}
		}
	}
	switch code := pgErr.Code; {
	case code == "23505", code == "23P01": // unique_violation, exclusion_violation
		e.Kind, e.Message = errs.KindConflict, "already exists"
		withConstraint()
	case code == "40001", code == "40P01": // serialization_failure, deadlock_detected
		e.Kind, e.Message, e.Code = errs.KindConflict, "concurrent update, try again", "retry_transaction"
	case code == "23503": // foreign_key_violation
		e.Kind, e.Message = errs.KindPrecondition, "a related record is missing or still in use"
		withConstraint()
	case code == "23502", code == "23514", strings.HasPrefix(code, "22"): // not_null, check, data exceptions
		e.Kind, e.Message = errs.KindInvalid, "invalid value"
		withConstraint()
	case code == "57014": // query_canceled (statement_timeout)
		e.Kind, e.Message = errs.KindUnavailable, "database query timed out"
	case strings.HasPrefix(code, "08"), strings.HasPrefix(code, "53"), // connection, insufficient resources
		code == "57P01", code == "57P02", code == "57P03": // admin/crash shutdown, cannot connect now
		e.Kind, e.Message = errs.KindUnavailable, "database unavailable"
	default:
		return err
	}
	return e
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
