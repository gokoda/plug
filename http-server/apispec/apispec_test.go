package apispec

import (
	"encoding/json"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"
)

type Money struct {
	Value    int64  `json:"value" doc:"Amount in minor units" example:"297500"`
	Currency string `json:"currency" validate:"required,len=3" example:"SLE"`
}

type Audit struct {
	CreatedAt time.Time `json:"created_at"`
	CreatedBy string    `json:"created_by,omitempty"`
}

type UUID [16]byte

func (u UUID) MarshalText() ([]byte, error) { return []byte("x"), nil }

type Node struct {
	Name     string  `json:"name"`
	Children []*Node `json:"children,omitempty"`
}

type Page[T any] struct {
	Items []T  `json:"items"`
	Next  *int `json:"next,omitempty"`
}

type CreatePayRunRequest struct {
	Period string   `json:"period" doc:"Month paid" example:"2026-12" validate:"required,len=7"`
	Notes  []string `json:"notes,omitempty" validate:"max=5"`
	DryRun bool     `json:"-"`
	secret string   //nolint:unused
}

type PayRunResponse struct {
	Audit                    // flattened
	ID     string            `json:"id"`
	Status string            `json:"status" enum:"draft,approved,paid"`
	Total  Money             `json:"total"`
	Owner  UUID              `json:"owner"`
	Addr   netip.Addr        `json:"addr"`
	Count  int               `json:"count" validate:"gte=1,lte=100" example:"3"`
	Rate   float64           `json:"rate,string"`
	Labels map[string]string `json:"labels,omitempty"`
	Raw    json.RawMessage   `json:"raw,omitempty"`
	Data   []byte            `json:"data,omitempty"`
	Tree   *Node             `json:"tree,omitempty"`
}

func build(t *testing.T, routes ...Route) map[string]any {
	t.Helper()
	d := New(Config{Title: "Payroll", Version: "1.2.0", SecuritySchemes: map[string]SecurityScheme{"bearerAuth": BearerAuth("JWT")}})
	for _, r := range routes {
		d.Add(r)
	}
	b, err := d.JSON()
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, b)
	}
	return out
}

// at walks a decoded document: at(doc, "paths", "/v1/payruns", "post").
func at(t *testing.T, v any, keys ...string) any {
	t.Helper()
	for _, k := range keys {
		switch c := v.(type) {
		case map[string]any:
			var ok bool
			if v, ok = c[k]; !ok {
				t.Fatalf("no %q in %v (path %v)", k, keysOf(c), keys)
			}
		case []any:
			i, err := strconv.Atoi(k)
			if err != nil || i >= len(c) {
				t.Fatalf("no item %q in %v (path %v)", k, c, keys)
			}
			v = c[i]
		default:
			t.Fatalf("can't index %T with %q", v, k)
		}
	}
	return v
}

func keysOf(m map[string]any) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

func TestOperation(t *testing.T) {
	doc := build(t,
		Route{Method: "POST", Path: "/v1/payruns", Operation: OperationName[CreatePayRunRequest, PayRunResponse]("Create Pay Run").
			OperationDescription("Creates a new pay run in draft status").
			Summary("Create pay run").
			Tags("PayRuns").
			Status(http.StatusCreated).
			Security("bearerAuth").
			QueryParam("dry_run", "boolean", false, "Validate without persisting").
			HeaderParam("Idempotency-Key", "string", false, "Unique idempotency key").
			ErrorResponse(http.StatusConflict, "payrun_already_exists", "Pay run already exists for period").
			ErrorResponse(http.StatusConflict, "period_closed", "The period is closed").
			Deprecated(false)},
		Route{Method: "GET", Path: "/v1/payruns/{id}", Operation: OperationName[NoBody, PayRunResponse]("Get Pay Run").
			Tags("PayRuns").PathParam("id", "string", "Pay run ID (e.g. pr_123)")},
		Route{Method: "DELETE", Path: "/v1/payruns/{id}", Operation: Operation[NoBody, NoBody]()},
		Route{Method: "GET", Path: "/files/{path...}"},
		Route{Method: "GET", Path: "/healthz"},
		Route{Method: "GET", Path: "/openapi.json"},
		Route{Method: "", Path: "/any"},
	)
	if at(t, doc, "openapi") != "3.1.0" || at(t, doc, "info", "title") != "Payroll" || at(t, doc, "info", "version") != "1.2.0" {
		t.Errorf("header = %v", doc["info"])
	}
	paths := at(t, doc, "paths").(map[string]any)
	if len(paths) != 3 {
		t.Errorf("paths = %v (health, document and method-less routes must be left out)", keysOf(paths))
	}

	post := at(t, doc, "paths", "/v1/payruns", "post").(map[string]any)
	if post["summary"] != "Create pay run" || post["operationId"] != "createPayRun" || post["description"] != "Creates a new pay run in draft status" {
		t.Errorf("post = %v", post)
	}
	if _, ok := post["deprecated"]; ok {
		t.Error("Deprecated(false) must not be written")
	}
	if at(t, post, "security", "0", "bearerAuth") == nil {
		t.Error("security")
	}
	if at(t, post, "parameters", "0", "name") != "dry_run" || at(t, post, "parameters", "1", "in") != "header" {
		t.Errorf("parameters = %v", post["parameters"])
	}
	if at(t, post, "requestBody", "content", "application/json", "schema", "$ref") != "#/components/schemas/CreatePayRunRequest" {
		t.Error("request body ref")
	}
	if at(t, post, "responses", "201", "content", "application/json", "schema", "$ref") != "#/components/schemas/PayRunResponse" {
		t.Errorf("201 = %v", at(t, post, "responses"))
	}
	conflict := at(t, post, "responses", "409").(map[string]any)
	if conflict["description"] != "Pay run already exists for period; The period is closed" ||
		at(t, conflict, "content", "application/json", "examples", "period_closed", "value", "error", "code") != "period_closed" {
		t.Errorf("409 = %v", conflict)
	}
	if at(t, post, "responses", "default", "content", "application/json", "schema", "$ref") != "#/components/schemas/ErrorResponse" {
		t.Error("default error response")
	}

	get := at(t, doc, "paths", "/v1/payruns/{id}", "get").(map[string]any)
	if get["summary"] != "Get Pay Run" || get["operationId"] != "getPayRun" || get["requestBody"] != nil {
		t.Errorf("get = %v", get)
	}
	if p := at(t, get, "parameters", "0").(map[string]any); p["name"] != "id" || p["in"] != "path" || p["required"] != true || p["description"] != "Pay run ID (e.g. pr_123)" {
		t.Errorf("path param = %v", p)
	}
	del := at(t, doc, "paths", "/v1/payruns/{id}", "delete").(map[string]any)
	if at(t, del, "responses", "204", "description") != "No Content" || at(t, del, "parameters", "0", "name") != "id" {
		t.Errorf("delete = %v (NoBody answers 204; path params come from the path)", del)
	}
	files := at(t, doc, "paths", "/files/{path}", "get").(map[string]any)
	if files["operationId"] != "getFilesPath" || at(t, files, "responses", "200", "description") != "OK" {
		t.Errorf("undocumented route = %v", files)
	}
	if at(t, doc, "tags", "0", "name") != "PayRuns" || at(t, doc, "components", "securitySchemes", "bearerAuth", "bearerFormat") != "JWT" {
		t.Error("tags or security schemes")
	}
}

func TestSchemas(t *testing.T) {
	doc := build(t, Route{Method: "POST", Path: "/x", Operation: Operation[CreatePayRunRequest, Page[PayRunResponse]]()})
	schemas := at(t, doc, "components", "schemas").(map[string]any)

	req := schemas["CreatePayRunRequest"].(map[string]any)
	props := req["properties"].(map[string]any)
	if len(props) != 2 || props["DryRun"] != nil || props["secret"] != nil {
		t.Errorf("request properties = %v (json:\"-\" and unexported fields are skipped)", keysOf(props))
	}
	period := props["period"].(map[string]any)
	if period["description"] != "Month paid" || period["minLength"] != 7.0 || period["maxLength"] != 7.0 || at(t, period, "examples", "0") != "2026-12" {
		t.Errorf("period = %v", period)
	}
	if at(t, props, "notes", "maxItems") != 5.0 || at(t, req, "required", "0") != "period" {
		t.Errorf("notes or required = %v", req)
	}

	if _, ok := schemas["PagePayRunResponse"]; !ok {
		t.Fatalf("generic type name: %v", keysOf(schemas))
	}
	resp := schemas["PayRunResponse"].(map[string]any)
	p := resp["properties"].(map[string]any)
	checks := map[string]map[string]any{
		"created_at": {"type": "string", "format": "date-time"}, // from the embedded Audit
		"status":     {"type": "string"},
		"owner":      {"type": "string", "format": "uuid"},
		"addr":       {"type": "string"},
		"rate":       {"type": "string"},
		"count":      {"type": "integer", "minimum": 1.0, "maximum": 100.0},
		"data":       {"type": "string", "contentEncoding": "base64"},
		"total":      {"$ref": "#/components/schemas/Money"},
		"tree":       {"$ref": "#/components/schemas/Node"},
	}
	for name, want := range checks {
		got, ok := p[name].(map[string]any)
		if !ok {
			t.Errorf("no property %s in %v", name, keysOf(p))
			continue
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s.%s = %v, want %v", name, k, got[k], v)
			}
		}
	}
	if at(t, p, "status", "enum", "2") != "paid" || at(t, p, "count", "examples", "0") != 3.0 {
		t.Errorf("enum/example = %v %v", p["status"], p["count"])
	}
	if at(t, p, "labels", "additionalProperties", "type") != "string" || len(p["raw"].(map[string]any)) != 0 {
		t.Errorf("map or raw = %v %v", p["labels"], p["raw"])
	}
	if at(t, schemas, "Node", "properties", "children", "items", "$ref") != "#/components/schemas/Node" {
		t.Error("recursive types must refer to themselves")
	}
	if at(t, schemas, "Money", "properties", "value", "examples", "0") != 297500.0 {
		t.Error("numeric example")
	}
	if at(t, schemas, "ErrorResponse", "properties", "error", "required", "0") != "code" {
		t.Error("error schema")
	}
}

type other struct{}

func TestNameCollisions(t *testing.T) {
	type Money struct {
		Amount string `json:"amount"`
	}
	doc := build(t,
		Route{Method: "GET", Path: "/a", Operation: Operation[NoBody, PayRunResponse]()},
		Route{Method: "GET", Path: "/b", Operation: Operation[NoBody, Money]()},
	)
	schemas := at(t, doc, "components", "schemas").(map[string]any)
	if _, ok := schemas["apispec.Money"]; !ok {
		t.Errorf("a second Money must get its package name: %v", keysOf(schemas))
	}
	_ = other{}
}

func TestMultipartUpload(t *testing.T) {
	type form struct {
		Kind string `json:"kind"`
	}
	doc := build(t, Route{Method: "POST", Path: "/uploads", Operation: Operation[form, NoBody]().
		Status(http.StatusAccepted).
		MultipartUpload(FileLimits{MaxFiles: 2, AllowedTypes: []string{"image/png"}}, "Payslip scans")})
	body := at(t, doc, "paths", "/uploads", "post", "requestBody").(map[string]any)
	if !strings.HasPrefix(body["description"].(string), "Payslip scans. Up to 2 files of at most 10485760 bytes each") ||
		!strings.Contains(body["description"].(string), "image/png") {
		t.Errorf("description = %v", body["description"])
	}
	schema := at(t, body, "content", "multipart/form-data", "schema")
	if at(t, schema, "allOf", "0", "$ref") != "#/components/schemas/form" ||
		at(t, schema, "allOf", "1", "properties", "file", "items", "format") != "binary" ||
		at(t, schema, "allOf", "1", "properties", "file", "maxItems") != 2.0 {
		t.Errorf("schema = %v", schema)
	}
	if at(t, doc, "paths", "/uploads", "post", "responses", "202", "description") != "Accepted" {
		t.Error("status")
	}
}

func TestUniqueOperationIDs(t *testing.T) {
	doc := build(t,
		Route{Method: "GET", Path: "/a", Operation: OperationName[NoBody, NoBody]("List")},
		Route{Method: "GET", Path: "/b", Operation: OperationName[NoBody, NoBody]("List")},
	)
	if at(t, doc, "paths", "/a", "get", "operationId") != "list" || at(t, doc, "paths", "/b", "get", "operationId") != "list2" {
		t.Error("operation IDs must be unique")
	}
}

func TestYAML(t *testing.T) {
	o := newObj().
		set("openapi", "3.1.0").
		set("info", newObj().set("title", "Pay: roll").set("version", "1.0")).
		set("paths", newObj().set("/v1/payruns/{id}", newObj().set("get", newObj().
			set("tags", []any{"PayRuns"}).
			set("parameters", []any{newObj().set("name", "id").set("required", true), newObj()}).
			set("responses", newObj().set("200", newObj().set("description", "OK")))))).
		set("empty", []any{}).
		set("enum", []any{"true", 3, 1.5, nil, "", "line\nbreak", " lead"}).
		set("nested", []any{[]any{"a"}, []any{}})
	want := `openapi: "3.1.0"
info:
  title: "Pay: roll"
  version: "1.0"
paths:
  /v1/payruns/{id}:
    get:
      tags:
        - PayRuns
      parameters:
        - name: id
          required: true
        - {}
      responses:
        "200":
          description: OK
empty: []
enum:
  - "true"
  - 3
  - 1.5
  - null
  - ""
  - "line\nbreak"
  - " lead"
nested:
  -
    - a
  - []
`
	if got := string(toYAML(o)); got != want {
		t.Errorf("YAML:\n%s\nwant:\n%s", got, want)
	}
}

func TestPlainStrings(t *testing.T) {
	for s, plain := range map[string]bool{
		"OK": true, "Create pay run": true, "/v1/x/{id}": true, "a-b_c.d": true,
		"": false, "yes": false, "No": false, "null": false, "123": false, "1.0": false, "-x": false,
		"a: b": false, "a #b": false, "$ref": false, "it's": false, "{x}": false, "*x": false, "x ": false,
	} {
		if got := plainSafe(s); got != plain {
			t.Errorf("plainSafe(%q) = %v", s, got)
		}
	}
}
