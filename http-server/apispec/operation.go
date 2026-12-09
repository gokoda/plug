package apispec

import (
	"reflect"
)

// NoBody stands for "no body": as Req, a route that takes none (GET,
// DELETE); as Resp, one that answers without one (204 No Content).
type NoBody struct{}

// FileLimits bound a multipart upload. httpserver.FileLimits is the same
// type, so the limits a handler passes to httpserver.Files can document
// the route with MultipartUpload too.
type FileLimits struct {
	MaxFileBytes  int64    // per file (default 10 MiB)
	MaxFiles      int      // default 10
	MaxTotalBytes int64    // files and fields together (default 32 MiB)
	AllowedTypes  []string // sniffed content types to accept, e.g. "image/png", "application/pdf"; empty accepts any
}

// Route is a route as the engine registers it. Route options, such as an
// *OperationBuilder, fill in what the code can't tell.
type Route struct {
	Method    string // GET, POST…
	Path      string // the full ServeMux path, such as /v1/payruns/{id}
	Operation *OperationBuilder
}

type param struct {
	in, name, typ, desc string
	required            bool
}

type extraResponse struct {
	status int
	body   reflect.Type // nil for none
	desc   string
}

type errorResponse struct {
	status     int
	code, desc string
}

type upload struct {
	limits FileLimits
	desc   string
}

// OperationBuilder describes one route. Build it with Operation or
// OperationName, chain what applies, and pass it to the route:
//
//	router.Get("/payruns/{id}", c.get,
//		apispec.OperationName[apispec.NoBody, PayRunResponse]("Get Pay Run").Tags("PayRuns"))
//
// It only records what it is told; types are reflected when the engine
// builds a document, so it costs nothing when generation is disabled.
type OperationBuilder struct {
	name, summary, description, id string
	tags                           []string
	deprecated                     bool
	security                       []string
	securitySet                    bool
	params                         []param
	status                         int
	req, resp                      reflect.Type
	responses                      []extraResponse
	errors                         []errorResponse
	upload                         *upload
}

// Operation starts describing a route that reads a Req body and answers
// with a Resp body; use NoBody for either when there is none.
func Operation[Req, Resp any]() *OperationBuilder {
	return &OperationBuilder{req: reflect.TypeFor[Req](), resp: reflect.TypeFor[Resp]()}
}

// OperationName is Operation with a name: the summary unless Summary sets
// one, and the source of the operation ID unless OperationID sets one
// ("Create Pay Run" → createPayRun).
func OperationName[Req, Resp any](name string) *OperationBuilder {
	return Operation[Req, Resp]().OperationName(name)
}

// ApplyRoute makes the builder a route option (httpserver.RouteOption).
func (b *OperationBuilder) ApplyRoute(r *Route) { r.Operation = b }

// OperationName sets the operation's name (see OperationName).
func (b *OperationBuilder) OperationName(name string) *OperationBuilder { b.name = name; return b }

// Summary sets the one-line summary.
func (b *OperationBuilder) Summary(s string) *OperationBuilder { b.summary = s; return b }

// OperationDescription sets the longer description (Markdown).
func (b *OperationBuilder) OperationDescription(d string) *OperationBuilder {
	b.description = d
	return b
}

// OperationID sets the operation ID clients generate method names from.
func (b *OperationBuilder) OperationID(id string) *OperationBuilder { b.id = id; return b }

// Tags groups the operation, as in "PayRuns".
func (b *OperationBuilder) Tags(tags ...string) *OperationBuilder {
	b.tags = append(b.tags, tags...)
	return b
}

// Deprecated marks the operation deprecated.
func (b *OperationBuilder) Deprecated(d bool) *OperationBuilder { b.deprecated = d; return b }

// Security names the security schemes (from the document's
// Config.SecuritySchemes) any one of which the operation accepts. With no
// names, it documents the operation as open to anyone.
func (b *OperationBuilder) Security(schemes ...string) *OperationBuilder {
	b.security, b.securitySet = append(b.security, schemes...), true
	return b
}

// PathParam describes a {name} segment of the path. Every segment is
// documented anyway, as a required string; this sets its type
// ("string", "integer"…) and description.
func (b *OperationBuilder) PathParam(name, schemaType, description string) *OperationBuilder {
	b.params = append(b.params, param{in: "path", name: name, typ: schemaType, desc: description, required: true})
	return b
}

// QueryParam documents a query parameter.
func (b *OperationBuilder) QueryParam(name, schemaType string, required bool, description string) *OperationBuilder {
	b.params = append(b.params, param{in: "query", name: name, typ: schemaType, desc: description, required: required})
	return b
}

// HeaderParam documents a request header.
func (b *OperationBuilder) HeaderParam(name, schemaType string, required bool, description string) *OperationBuilder {
	b.params = append(b.params, param{in: "header", name: name, typ: schemaType, desc: description, required: required})
	return b
}

// Status sets the status of the Resp response: 200 by default, 204 when
// Resp is NoBody.
func (b *OperationBuilder) Status(code int) *OperationBuilder { b.status = code; return b }

// Response documents another response, with body's type as its JSON body
// (nil for none), such as a 202 for asynchronous work.
func (b *OperationBuilder) Response(status int, body any, description string) *OperationBuilder {
	var t reflect.Type
	if body != nil {
		t = reflect.TypeOf(body)
	}
	b.responses = append(b.responses, extraResponse{status: status, body: t, desc: description})
	return b
}

// ErrorResponse documents an error the operation returns: the status and
// errs code, with the standard error body. Several codes may share a
// status.
func (b *OperationBuilder) ErrorResponse(status int, code, description string) *OperationBuilder {
	b.errors = append(b.errors, errorResponse{status: status, code: code, desc: description})
	return b
}

// MultipartUpload documents a multipart/form-data body read with
// httpserver.Files and these limits. A Req other than NoBody documents
// the plain form fields.
func (b *OperationBuilder) MultipartUpload(limits FileLimits, description string) *OperationBuilder {
	b.upload = &upload{limits: limits, desc: description}
	return b
}

// WithDefaults returns l with zero limits set to their defaults.
func (l FileLimits) WithDefaults() FileLimits {
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = 10 << 20
	}
	if l.MaxFiles <= 0 {
		l.MaxFiles = 10
	}
	if l.MaxTotalBytes <= 0 {
		l.MaxTotalBytes = 32 << 20
	}
	return l
}
