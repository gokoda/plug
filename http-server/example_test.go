package httpserver_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	httpserver "github.com/gokoda/plug/http-server"
)

type PayRun struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type ApproveRequest struct {
	By string `json:"by"`
}

func (r ApproveRequest) Validate() error {
	if r.By == "" {
		return errs.Invalid("by is required").WithDetail("field", "by")
	}
	return nil
}

func Example() {
	a := app.New("payrun")
	srv := httpserver.New(httpserver.Config{Addr: ":8080"}, httpserver.WithHealth(a.Health()))

	srv.HandleFunc("GET /payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
		if r.PathValue("id") != "run_1" {
			return errs.NotFound("pay run %s not found", r.PathValue("id"))
		}
		return httpserver.JSON(w, http.StatusOK, PayRun{ID: "run_1", Status: "draft"})
	})
	srv.HandleFunc("POST /payruns/{id}/approve", func(w http.ResponseWriter, r *http.Request) error {
		var req ApproveRequest
		if err := httpserver.Decode(r, &req); err != nil {
			return err // 400 with code and details
		}
		return httpserver.JSON(w, http.StatusOK, PayRun{ID: r.PathValue("id"), Status: "approved"})
	})
	a.Add(srv) // listens on Start, drains requests on Stop

	// Exercise the routes in memory.
	for _, path := range []string{"/payruns/run_1", "/payruns/run_9"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("X-Request-ID", "req_1")
		srv.Handler().ServeHTTP(rec, req)
		fmt.Print(rec.Code, " ", rec.Body.String())
	}
	// Output:
	// 200 {"id":"run_1","status":"draft"}
	// 404 {"error":{"code":"not_found","message":"pay run run_9 not found","request_id":"req_1"}}
}
