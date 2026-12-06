package httpclient_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/gokoda/core/errs"
	httpclient "github.com/gokoda/plug/http-client"
)

type Balance struct {
	Account string `json:"account"`
	Minor   int64  `json:"minor"`
}

func Example() {
	// A stand-in for the ledger service; in production, BaseURL points at it.
	fake := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/balances/acc_1" {
			_ = json.NewEncoder(w).Encode(Balance{Account: "acc_1", Minor: 500})
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"account_not_found","message":"no such account"}}`))
	})

	ledger := httpclient.New(httpclient.Config{BaseURL: "http://ledger"},
		httpclient.WithCaller("payrun"),
		httpclient.WithTransport(httpclient.HandlerTransport(fake)))

	ctx := context.Background()
	b, err := httpclient.Get[Balance](ctx, ledger, "/balances/acc_1")
	fmt.Println(b.Minor, err)

	_, err = httpclient.Get[Balance](ctx, ledger, "/balances/acc_9")
	fmt.Println(errs.KindOf(err), errs.Code(err), errs.Message(err))
	// Output:
	// 500 <nil>
	// not_found account_not_found no such account
}
