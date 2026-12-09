package apispec

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"
)

// ErrDisabled is returned for a document asked of an engine whose API
// generation is turned off (HTTP_SERVER_API_GENERATION_ENABLED=false).
var ErrDisabled = errors.New("apispec: OpenAPI generation is disabled")

// Config holds the parts of the document that don't come from routes.
type Config struct {
	Title       string // defaults to the service's name, or "API"
	Version     string // defaults to "0.0.0"
	Description string // Markdown
	Servers     []Server
	// SecuritySchemes are the schemes operations name with Security, such
	// as {"bearerAuth": apispec.BearerAuth("JWT")}.
	SecuritySchemes map[string]SecurityScheme
}

// Server is a base URL the API is served at.
type Server struct {
	URL         string
	Description string
}

// SecurityScheme is an OpenAPI security scheme.
type SecurityScheme struct {
	Type         string // "http", "apiKey", "oauth2", "openIdConnect"
	Scheme       string // for http: "bearer", "basic"
	BearerFormat string // for bearer: "JWT"
	In           string // for apiKey: "header", "query", "cookie"
	Name         string // for apiKey: the header, query or cookie name
	Description  string
	// OpenIDConnectURL is the discovery URL, for openIdConnect.
	OpenIDConnectURL string
}

// BearerAuth is an HTTP bearer scheme, with format "JWT" or "" for any.
func BearerAuth(format string) SecurityScheme {
	return SecurityScheme{Type: "http", Scheme: "bearer", BearerFormat: format}
}

// APIKey is an API key carried in a header ("header", "X-API-Key").
func APIKey(in, name string) SecurityScheme {
	return SecurityScheme{Type: "apiKey", In: in, Name: name}
}

// ErrorSchema is the component name of the error body every gokoda
// handler writes: {"error": {"code", "message", "details", "request_id"}}.
const ErrorSchema = "ErrorResponse"

// excluded are the engine's own routes, which aren't part of the API.
var excluded = map[string]bool{"/healthz": true, "/livez": true, "/readyz": true, "/openapi.yml": true, "/openapi.json": true}

// Document collects routes and builds the OpenAPI document. It is safe
// for concurrent use.
type Document struct {
	cfg Config

	mu     sync.Mutex
	routes []Route
}

// New returns an empty document.
func New(cfg Config) *Document {
	if cfg.Title == "" {
		cfg.Title = "API"
	}
	if cfg.Version == "" {
		cfg.Version = "0.0.0"
	}
	return &Document{cfg: cfg}
}

// Add records a route. Routes without a method, and the engine's own
// health and document routes, are left out.
func (d *Document) Add(r Route) {
	r.Path = specPath(r.Path)
	if r.Method == "" || !strings.HasPrefix(r.Path, "/") || excluded[r.Path] {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.routes = append(d.routes, r)
}

// JSON returns the document as indented JSON.
func (d *Document) JSON() ([]byte, error) {
	b, err := marshalJSON(d.build())
	if err != nil {
		return nil, err
	}
	return indentJSON(b)
}

// YAML returns the document as YAML.
func (d *Document) YAML() ([]byte, error) { return toYAML(d.build()), nil }

var (
	wildcard   = regexp.MustCompile(`\{([^{}.]+)(\.\.\.)?\}`)
	exactMatch = "{$}"
)

// specPath turns a ServeMux path into an OpenAPI one: {rest...} becomes
// {rest}, a trailing {$} goes, and a host prefix is dropped.
func specPath(p string) string {
	if i := strings.Index(p, "/"); i > 0 {
		p = p[i:] // "example.com/x" → "/x"
	}
	p = strings.TrimSuffix(p, exactMatch)
	return wildcard.ReplaceAllString(p, "{$1}")
}

func pathParams(p string) []string {
	var names []string
	for _, m := range wildcard.FindAllStringSubmatch(p, -1) {
		names = append(names, m[1])
	}
	return names
}

var methodOrder = []string{"GET", "PUT", "POST", "DELETE", "OPTIONS", "HEAD", "PATCH", "TRACE"}

func (d *Document) build() *obj {
	d.mu.Lock()
	routes := slices.Clone(d.routes)
	d.mu.Unlock()
	slices.SortStableFunc(routes, func(a, b Route) int {
		if c := strings.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		return slices.Index(methodOrder, a.Method) - slices.Index(methodOrder, b.Method)
	})

	s := newSchemas()
	s.taken[ErrorSchema] = true
	s.defs.set(ErrorSchema, errorSchema())

	paths, tags, ids := newObj(), []string{}, map[string]bool{}
	for _, r := range routes {
		item, _ := paths.get(r.Path)
		if item == nil {
			item = newObj()
			paths.set(r.Path, item)
		}
		op := d.operation(r, s, ids)
		item.(*obj).set(strings.ToLower(r.Method), op)
		if r.Operation != nil {
			for _, t := range r.Operation.tags {
				if !slices.Contains(tags, t) {
					tags = append(tags, t)
				}
			}
		}
	}

	info := newObj().set("title", d.cfg.Title).set("version", d.cfg.Version)
	if d.cfg.Description != "" {
		info.set("description", d.cfg.Description)
	}
	doc := newObj().set("openapi", "3.1.0").set("info", info)
	if len(d.cfg.Servers) > 0 {
		var servers []any
		for _, sv := range d.cfg.Servers {
			o := newObj().set("url", sv.URL)
			if sv.Description != "" {
				o.set("description", sv.Description)
			}
			servers = append(servers, o)
		}
		doc.set("servers", servers)
	}
	if len(tags) > 0 {
		var ts []any
		for _, t := range tags {
			ts = append(ts, newObj().set("name", t))
		}
		doc.set("tags", ts)
	}
	doc.set("paths", paths)
	components := newObj().set("schemas", s.defs)
	if len(d.cfg.SecuritySchemes) > 0 {
		components.set("securitySchemes", securitySchemes(d.cfg.SecuritySchemes))
	}
	return doc.set("components", components)
}

// operation builds one operation object.
func (d *Document) operation(r Route, s *schemas, ids map[string]bool) *obj {
	b := r.Operation
	if b == nil {
		b = Operation[NoBody, NoBody]()
		b.resp = nil // undocumented: a plain 200, not a 204
	}
	op := newObj()
	if len(b.tags) > 0 {
		op.set("tags", strs(b.tags))
	}
	if summary := cmpOr(b.summary, b.name); summary != "" {
		op.set("summary", summary)
	}
	if b.description != "" {
		op.set("description", b.description)
	}
	op.set("operationId", uniqueID(ids, cmpOr(b.id, camel(b.name), camel(strings.ToLower(r.Method)+" "+r.Path))))
	if b.deprecated {
		op.set("deprecated", true)
	}
	if b.securitySet {
		reqs := []any{}
		for _, name := range b.security {
			reqs = append(reqs, newObj().set(name, []any{}))
		}
		op.set("security", reqs)
	}
	if ps := parameters(r.Path, b.params); len(ps) > 0 {
		op.set("parameters", ps)
	}
	if body := requestBody(b, s); body != nil {
		op.set("requestBody", body)
	}
	return op.set("responses", responses(b, s))
}

func parameters(path string, given []param) []any {
	var out []any
	add := func(p param) {
		o := newObj().set("name", p.name).set("in", p.in)
		if p.desc != "" {
			o.set("description", p.desc)
		}
		if p.required {
			o.set("required", true)
		}
		out = append(out, o.set("schema", newObj().set("type", cmpOr(p.typ, "string"))))
	}
	for _, name := range pathParams(path) {
		p := param{in: "path", name: name, required: true}
		for _, g := range given {
			if g.in == "path" && g.name == name {
				p.typ, p.desc = g.typ, g.desc
			}
		}
		add(p)
	}
	for _, g := range given {
		if g.in != "path" {
			add(g)
		}
	}
	return out
}

func requestBody(b *OperationBuilder, s *schemas) *obj {
	hasReq := b.req != nil && b.req != noBodyType
	if b.upload != nil {
		l := b.upload.limits.WithDefaults()
		file := newObj().set("type", "string").set("format", "binary")
		files := newObj().set("type", "array").set("items", file).set("maxItems", l.MaxFiles)
		upload := newObj().set("type", "object").set("properties", newObj().set("file", files))
		schema := upload
		if hasReq {
			schema = newObj().set("allOf", []any{s.of(b.req), upload})
		}
		desc := fmt.Sprintf("Up to %d files of at most %d bytes each, %d bytes in all", l.MaxFiles, l.MaxFileBytes, l.MaxTotalBytes)
		if len(l.AllowedTypes) > 0 {
			desc += "; types: " + strings.Join(l.AllowedTypes, ", ")
		}
		if b.upload.desc != "" {
			desc = b.upload.desc + ". " + desc
		}
		return newObj().set("description", desc).set("required", true).
			set("content", newObj().set("multipart/form-data", newObj().set("schema", schema)))
	}
	if !hasReq {
		return nil
	}
	return newObj().set("required", true).set("content", jsonContent(s.of(b.req)))
}

func jsonContent(schema *obj) *obj {
	return newObj().set("application/json", newObj().set("schema", schema))
}

func responses(b *OperationBuilder, s *schemas) *obj {
	out := newObj()
	status := b.status
	switch {
	case status != 0:
	case b.resp == noBodyType:
		status = http.StatusNoContent
	default:
		status = http.StatusOK
	}
	main := newObj().set("description", statusText(status))
	if b.resp != nil && b.resp != noBodyType {
		main.set("content", jsonContent(s.of(b.resp)))
	}
	out.set(strconv.Itoa(status), main)
	for _, r := range b.responses {
		o := newObj().set("description", cmpOr(r.desc, statusText(r.status)))
		if r.body != nil && r.body != noBodyType {
			o.set("content", jsonContent(s.of(r.body)))
		}
		out.set(strconv.Itoa(r.status), o)
	}
	// Errors, grouped by status, each code an example of the error body.
	var statuses []int
	for _, e := range b.errors {
		if !slices.Contains(statuses, e.status) {
			statuses = append(statuses, e.status)
		}
	}
	slices.Sort(statuses)
	for _, st := range statuses {
		var descs []string
		examples := newObj()
		for _, e := range b.errors {
			if e.status != st {
				continue
			}
			descs = append(descs, cmpOr(e.desc, e.code))
			body := newObj().set("error", newObj().set("code", e.code).set("message", cmpOr(e.desc, e.code)))
			ex := newObj()
			if e.desc != "" {
				ex.set("summary", e.desc)
			}
			examples.set(cmpOr(e.code, strconv.Itoa(st)), ex.set("value", body))
		}
		content := newObj().set("application/json", newObj().set("schema", errorRef()).set("examples", examples))
		out.set(strconv.Itoa(st), newObj().set("description", strings.Join(descs, "; ")).set("content", content))
	}
	return out.set("default", newObj().set("description", "Error").set("content", jsonContent(errorRef())))
}

func errorRef() *obj { return newObj().set("$ref", "#/components/schemas/"+ErrorSchema) }

// errorSchema matches the body httpserver.Error writes.
func errorSchema() *obj {
	str := func(desc string) *obj { return newObj().set("type", "string").set("description", desc) }
	inner := newObj().set("type", "object").
		set("properties", newObj().
			set("code", str("Machine-readable error code, such as not_found or payrun_already_exists")).
			set("message", str("Message safe to show to the caller")).
			set("details", newObj().set("type", "object").set("additionalProperties", newObj().set("type", "string")).
				set("description", "More about the error, such as the field at fault")).
			set("request_id", str("The request's X-Request-ID"))).
		set("required", []any{"code", "message"})
	return newObj().set("type", "object").set("properties", newObj().set("error", inner)).set("required", []any{"error"})
}

func securitySchemes(m map[string]SecurityScheme) *obj {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	slices.Sort(names)
	out := newObj()
	for _, n := range names {
		sc := m[n]
		o := newObj().set("type", sc.Type)
		for _, kv := range [][2]string{{"description", sc.Description}, {"scheme", sc.Scheme}, {"bearerFormat", sc.BearerFormat},
			{"in", sc.In}, {"name", sc.Name}, {"openIdConnectUrl", sc.OpenIDConnectURL}} {
			if kv[1] != "" {
				o.set(kv[0], kv[1])
			}
		}
		out.set(n, o)
	}
	return out
}

func statusText(code int) string { return cmpOr(http.StatusText(code), "Status "+strconv.Itoa(code)) }

func strs(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

func cmpOr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// camel makes an identifier from words: "Create Pay Run" → createPayRun,
// "get /v1/payruns/{id}" → getV1PayrunsId.
func camel(s string) string {
	words := strings.FieldsFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	var b strings.Builder
	for i, w := range words {
		rs := []rune(w)
		if i == 0 {
			rs[0] = unicode.ToLower(rs[0])
		} else {
			rs[0] = unicode.ToUpper(rs[0])
		}
		b.WriteString(string(rs))
	}
	return b.String()
}

func uniqueID(ids map[string]bool, id string) string {
	out := id
	for i := 2; ids[out]; i++ {
		out = id + strconv.Itoa(i)
	}
	ids[out] = true
	return out
}
