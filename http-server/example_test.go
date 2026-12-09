package httpserver_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/errs"
	httpserver "github.com/gokoda/plug/http-server"
	"github.com/gokoda/plug/http-server/apispec"
)

type PayRun struct {
	ID     string `json:"id" doc:"Pay run ID" example:"run_1"`
	Status string `json:"status" enum:"draft,approved,paid"`
}

type ApproveRequest struct {
	By string `json:"by" validate:"required"`
}

func (r ApproveRequest) Validate() error {
	if r.By == "" {
		return errs.Invalid("by is required").WithDetail("field", "by")
	}
	return nil
}

func Example() {
	a := app.New("payrun")
	e := httpserver.New(httpserver.Config{Addr: ":8080"}, httpserver.WithHealth(a.Health()),
		httpserver.WithOpenAPI(apispec.Config{Title: "Pay runs", Version: "1.0.0"}))

	api := e.Router().Group("/v1")
	api.Get("/payruns/{id}", func(w http.ResponseWriter, r *http.Request) error {
		if r.PathValue("id") != "run_1" {
			return errs.NotFound("pay run %s not found", r.PathValue("id"))
		}
		return httpserver.JSON(w, http.StatusOK, PayRun{ID: "run_1", Status: "draft"})
	}, apispec.OperationName[apispec.NoBody, PayRun]("Get Pay Run").Tags("PayRuns").
		ErrorResponse(http.StatusNotFound, "not_found", "No such pay run"))
	api.Post("/payruns/{id}/approve", func(w http.ResponseWriter, r *http.Request) error {
		req, err := httpserver.DecodeJSON[ApproveRequest](r)
		if err != nil {
			return err // 400 with code and details
		}
		return httpserver.JSON(w, http.StatusOK, PayRun{ID: r.PathValue("id"), Status: "approved by " + req.By})
	}, apispec.OperationName[ApproveRequest, PayRun]("Approve Pay Run").Tags("PayRuns"))
	a.Add(e) // listens on Start, drains requests on Stop

	// Exercise the routes in memory.
	for _, path := range []string{"/v1/payruns/run_1", "/v1/payruns/run_9"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("X-Request-ID", "req_1")
		e.Handler().ServeHTTP(rec, req)
		fmt.Print(rec.Code, " ", rec.Body.String())
	}
	doc, _ := e.OpenAPIYAML()
	fmt.Println(strings.Join(strings.Split(string(doc), "\n")[:4], "\n"))
	// Output:
	// 200 {"id":"run_1","status":"draft"}
	// 404 {"error":{"code":"not_found","message":"pay run run_9 not found","request_id":"req_1"}}
	// openapi: "3.1.0"
	// info:
	//   title: Pay runs
	//   version: "1.0.0"
}
