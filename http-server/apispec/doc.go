// Package apispec describes the routes of an httpserver.Engine as an
// OpenAPI 3.1 document, built from the code: the routes registered, the Go
// types of their request and response bodies, and what each route adds
// inline.
//
//	router.Post("/payruns", c.create,
//		apispec.OperationName[CreatePayRunRequest, PayRunResponse]("Create Pay Run").
//			Tags("PayRuns").
//			Status(http.StatusCreated).
//			ErrorResponse(http.StatusConflict, "payrun_already_exists", "Pay run already exists for period"),
//	)
//
// The engine serves the document at GET /openapi.yml and GET /openapi.json
// and writes it with WriteOpenAPIFile, for CI. Every route is documented,
// options or not: its path parameters, a default response and the error
// body. With API generation disabled (HTTP_SERVER_API_GENERATION_ENABLED=false)
// the options cost nothing: types are reflected only when a document is
// built, and none is.
//
// # Schemas
//
// Request and response types become JSON Schemas under
// #/components/schemas, named after the Go type, following encoding/json:
// json tag names, "-" and unexported fields skipped, embedded structs
// flattened, ",string" as a string. time.Time is a date-time string; types
// that marshal as text (ids.ID, uuid.UUID, netip.Addr…) are strings; []byte
// is base64; recursive types refer to themselves. Field tags add detail:
//
//	Period string `json:"period" doc:"Month paid, as YYYY-MM" example:"2026-12" validate:"required,len=7"`
//	Status string `json:"status" enum:"draft,approved,paid"`
//	Count  int    `json:"count" validate:"min=1,max=100"`
//
// doc (or description) and example describe the field, enum lists its
// values, and validate sets required, min, max, len, gt, gte, lt, lte,
// oneof, email, url and uuid as the matching JSON Schema keywords. Only
// validate:"required" marks a field required.
package apispec
