package httpclient

import (
	"net/http"
	"net/http/httptest"
)

// HandlerTransport returns a RoundTripper that serves requests with h in
// memory, without a network. Use it to test a client against a real
// handler, such as an httpserver.Server's Handler(), or a fake:
//
//	c := httpclient.New(httpclient.Config{BaseURL: "http://ledger"},
//		httpclient.WithTransport(httpclient.HandlerTransport(fakeLedger)))
func HandlerTransport(h http.Handler) http.RoundTripper {
	return handlerTransport{h}
}

type handlerTransport struct{ h http.Handler }

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	rec := httptest.NewRecorder()
	r := req.Clone(req.Context())
	if r.Body == nil {
		r.Body = http.NoBody
	}
	r.RequestURI = req.URL.RequestURI()
	t.h.ServeHTTP(rec, r)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}
