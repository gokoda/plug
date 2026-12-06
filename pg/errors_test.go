package pg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gokoda/core/errs"
)

func pgErr(code, constraint string) error {
	return fmt.Errorf("exec: %w", &pgconn.PgError{Code: code, ConstraintName: constraint, Message: "boom"})
}

func TestErrorMapping(t *testing.T) {
	tests := []struct {
		name       string
		in         error
		kind       errs.Kind
		code       string
		constraint string
	}{
		{"no rows", pgx.ErrNoRows, errs.KindNotFound, "not_found", ""},
		{"unique", pgErr("23505", "payruns_ref_key"), errs.KindConflict, "conflict", "payruns_ref_key"},
		{"exclusion", pgErr("23P01", "no_overlap"), errs.KindConflict, "conflict", "no_overlap"},
		{"serialization", pgErr("40001", ""), errs.KindConflict, "retry_transaction", ""},
		{"deadlock", pgErr("40P01", ""), errs.KindConflict, "retry_transaction", ""},
		{"foreign key", pgErr("23503", "payslips_run_fk"), errs.KindPrecondition, "precondition", "payslips_run_fk"},
		{"not null", pgErr("23502", ""), errs.KindInvalid, "invalid", ""},
		{"check", pgErr("23514", "amount_positive"), errs.KindInvalid, "invalid", "amount_positive"},
		{"bad text", pgErr("22P02", ""), errs.KindInvalid, "invalid", ""},
		{"too long", pgErr("22001", ""), errs.KindInvalid, "invalid", ""},
		{"statement timeout", pgErr("57014", ""), errs.KindUnavailable, "unavailable", ""},
		{"admin shutdown", pgErr("57P01", ""), errs.KindUnavailable, "unavailable", ""},
		{"too many connections", pgErr("53300", ""), errs.KindUnavailable, "unavailable", ""},
		{"connection failure", pgErr("08006", ""), errs.KindUnavailable, "unavailable", ""},
		{"net error", &net.OpError{Op: "dial", Err: errors.New("refused")}, errs.KindUnavailable, "unavailable", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Error(tt.in)
			if errs.KindOf(got) != tt.kind || errs.Code(got) != tt.code {
				t.Fatalf("kind = %v, code = %s", errs.KindOf(got), errs.Code(got))
			}
			if !errors.Is(got, tt.in) && !errors.Is(got, errors.Unwrap(tt.in)) {
				t.Error("cause not kept")
			}
			e, _ := errs.As(got)
			if e.Details["constraint"] != tt.constraint {
				t.Errorf("constraint = %q", e.Details["constraint"])
			}
			if errs.Message(got) == "boom" {
				t.Error("driver message leaked into the safe message")
			}
		})
	}
}

func TestErrorPassThrough(t *testing.T) {
	if Error(nil) != nil {
		t.Error("nil should stay nil")
	}
	already := errs.Forbidden("no")
	for _, in := range []error{context.Canceled, fmt.Errorf("q: %w", context.DeadlineExceeded), already, io.EOF, pgErr("42P01", "")} {
		if got := Error(in); got != in {
			t.Errorf("Error(%v) = %v, want unchanged", in, got)
		}
	}
}
