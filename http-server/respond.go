package httpserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/meta"
)

// HandlerFunc is an http.Handler that may return an error. A returned
// error is written with Error, unless the handler already wrote a response.
type HandlerFunc func(w http.ResponseWriter, r *http.Request) error

// ServeHTTP calls f and writes its error, if any.
func (f HandlerFunc) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rw, ok := w.(*recorder)
	if !ok {
		rw = &recorder{ResponseWriter: w}
	}
	if err := f(rw, r); err != nil {
		if rw.status != 0 {
			log.Error(r.Context(), "handler failed after writing a response", "err", err)
			return
		}
		Error(rw, r, err)
	}
}

// JSON writes v as a JSON response with the given status.
func JSON(w http.ResponseWriter, status int, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, err = w.Write(append(b, '\n'))
	return err
}

// Validator is implemented by request types that check themselves; Decode
// calls Validate after decoding. Return errs.Invalid errors.
type Validator interface {
	Validate() error
}

// Decode reads the JSON request body into v and, if v implements
// Validator, validates it. Malformed JSON, anything after the first JSON
// value, a body above the size limit and an empty body are
// errs.KindInvalid errors. Unknown fields are ignored so clients can
// evolve independently.
func Decode(r *http.Request, v any) error {
	if r.Body == nil {
		return errs.Invalid("request body is required").WithCode("body_required")
	}
	dec := json.NewDecoder(r.Body)
	err := dec.Decode(v)
	if err == nil {
		if extra := dec.Decode(&struct{}{}); !errors.Is(extra, io.EOF) {
			var tooBig *http.MaxBytesError
			if errors.As(extra, &tooBig) {
				return errs.Invalid("request body is larger than %d bytes", tooBig.Limit).WithCode("body_too_large")
			}
			return errs.Invalid("request body must hold a single JSON value").WithCode("invalid_json")
		}
	}
	var tooBig *http.MaxBytesError
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	switch {
	case err == nil:
	case errors.Is(err, io.EOF):
		return errs.Invalid("request body is required").WithCode("body_required")
	case errors.As(err, &tooBig):
		return errs.Invalid("request body is larger than %d bytes", tooBig.Limit).WithCode("body_too_large")
	case errors.As(err, &syntax), errors.Is(err, io.ErrUnexpectedEOF):
		return errs.Invalid("request body is not valid JSON").WithCode("invalid_json")
	case errors.As(err, &typ):
		return errs.Invalid("field %q must be a %s", typ.Field, typ.Type).
			WithCode("invalid_field").WithDetail("field", typ.Field)
	default:
		return errs.Wrap(err, errs.KindInvalid, "request body could not be read")
	}
	if val, ok := v.(Validator); ok {
		return val.Validate()
	}
	return nil
}

// DecodeJSON reads the JSON request body as a T, as Decode does:
//
//	req, err := httpserver.DecodeJSON[CreatePayRunRequest](r)
func DecodeJSON[T any](r *http.Request) (T, error) {
	var v T
	err := Decode(r, &v)
	return v, err
}

type errorBody struct {
	Error errorInfo `json:"error"`
}

type errorInfo struct {
	Code      string            `json:"code"`
	Message   string            `json:"message"`
	Details   map[string]string `json:"details,omitempty"`
	RequestID string            `json:"request_id,omitempty"`
}

// Error writes err as a JSON error response. The status comes from the
// errs kind; the body holds the code, the safe message, details and the
// request ID. Errors without a kind (bugs, unexpected failures) are logged
// with their cause and shown as "internal error"; others are logged at
// debug level.
func Error(w http.ResponseWriter, r *http.Request, err error) {
	writeError(w, r, errs.HTTPStatus(err), err)
}

func writeError(w http.ResponseWriter, r *http.Request, status int, err error) {
	if status >= 500 {
		log.Error(r.Context(), "request failed", "status", status, "err", err)
	} else {
		log.Debug(r.Context(), "request rejected", "status", status, "err", err)
	}
	info := errorInfo{Code: errs.Code(err), Message: errs.Message(err), RequestID: meta.RequestID(r.Context())}
	if e, ok := errs.As(err); ok {
		info.Details = e.Details
	}
	_ = JSON(w, status, errorBody{Error: info})
}
