package httpclient

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/gokoda/core/errs"
)

// ResponseError is the cause of an errs error built from a non-2xx
// response; use errors.As to reach the status and raw body.
type ResponseError struct {
	Status int
	Body   []byte
	Header http.Header
}

func (e *ResponseError) Error() string {
	body := strings.TrimSpace(string(e.Body))
	if len(body) > 200 {
		body = body[:200] + "…"
	}
	return fmt.Sprintf("http %d: %s", e.Status, body)
}

// StatusError turns a non-2xx response into an errs error. The kind comes
// from the status; if the body is a Gokoda error ({"error": {"code",
// "message", "details"}}), its code, message and details are kept, so a
// "insufficient_funds" precondition in one service is the same error in the
// next. Other bodies keep a generic message; the raw body is in the
// ResponseError cause.
func StatusError(resp *http.Response, body []byte) error {
	kind := kindOf(resp.StatusCode)
	e := &errs.Error{
		Kind:    kind,
		Message: strings.ToLower(http.StatusText(resp.StatusCode)),
		Err:     &ResponseError{Status: resp.StatusCode, Body: body, Header: resp.Header},
	}
	var g struct {
		Error struct {
			Code    string            `json:"code"`
			Message string            `json:"message"`
			Details map[string]string `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &g) == nil && g.Error.Message != "" {
		e.Message, e.Details = g.Error.Message, g.Error.Details
		if g.Error.Code != kind.String() {
			e.Code = g.Error.Code
		}
	}
	return e
}

// kindOf maps an HTTP status to an errs kind: the inverse of errs.HTTPStatus.
func kindOf(status int) errs.Kind {
	switch status {
	case http.StatusBadRequest, http.StatusMethodNotAllowed, http.StatusNotAcceptable,
		http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType:
		return errs.KindInvalid
	case http.StatusUnauthorized:
		return errs.KindUnauthenticated
	case http.StatusForbidden:
		return errs.KindForbidden
	case http.StatusNotFound, http.StatusGone:
		return errs.KindNotFound
	case http.StatusConflict:
		return errs.KindConflict
	case http.StatusPreconditionFailed, http.StatusUnprocessableEntity:
		return errs.KindPrecondition
	case http.StatusTooManyRequests:
		return errs.KindExhausted
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusRequestTimeout:
		return errs.KindUnavailable
	default:
		return errs.KindUnknown
	}
}
