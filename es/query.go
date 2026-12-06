package es

import "encoding/json"

// Query is an Elasticsearch query clause, as the JSON query DSL. The
// helpers below cover the common clauses; any map works for the rest:
//
//	es.Bool().Filter(es.Term("status", "paid"), es.Range("net").Gte(1000)).Must(es.Match("employee_name", "ada"))
type Query map[string]any

// MatchAll matches every document.
func MatchAll() Query { return Query{"match_all": map[string]any{}} }

// Match is a full-text match on field.
func Match(field string, text any) Query { return Query{"match": map[string]any{field: text}} }

// Term matches an exact value (use keyword fields).
func Term(field string, value any) Query { return Query{"term": map[string]any{field: value}} }

// Terms matches any of the exact values.
func Terms(field string, values ...any) Query { return Query{"terms": map[string]any{field: values}} }

// Exists matches documents that have a value for field.
func Exists(field string) Query { return Query{"exists": map[string]any{"field": field}} }

// RangeQuery bounds a field; build it with Range.
type RangeQuery struct {
	field  string
	bounds map[string]any
}

// Range starts a range query on field.
func Range(field string) RangeQuery { return RangeQuery{field: field, bounds: map[string]any{}} }

func (r RangeQuery) with(op string, v any) RangeQuery {
	b := map[string]any{op: v}
	for k, old := range r.bounds {
		b[k] = old
	}
	return RangeQuery{field: r.field, bounds: b}
}

// Gt, Gte, Lt and Lte add bounds.
func (r RangeQuery) Gt(v any) RangeQuery  { return r.with("gt", v) }
func (r RangeQuery) Gte(v any) RangeQuery { return r.with("gte", v) }
func (r RangeQuery) Lt(v any) RangeQuery  { return r.with("lt", v) }
func (r RangeQuery) Lte(v any) RangeQuery { return r.with("lte", v) }

// Query returns the clause.
func (r RangeQuery) Query() Query { return Query{"range": map[string]any{r.field: r.bounds}} }

// MarshalJSON lets a RangeQuery be used wherever a clause is expected.
func (r RangeQuery) MarshalJSON() ([]byte, error) { return marshal(r.Query()) }

// BoolQuery combines clauses; build it with Bool.
type BoolQuery struct{ must, filter, should, mustNot []any }

// Bool starts a bool query.
func Bool() BoolQuery { return BoolQuery{} }

// Must adds scored clauses that must match.
func (b BoolQuery) Must(q ...any) BoolQuery {
	b.must = append(append([]any{}, b.must...), q...)
	return b
}

// Filter adds unscored clauses that must match (faster, cacheable).
func (b BoolQuery) Filter(q ...any) BoolQuery {
	b.filter = append(append([]any{}, b.filter...), q...)
	return b
}

// Should adds clauses of which at least one should match.
func (b BoolQuery) Should(q ...any) BoolQuery {
	b.should = append(append([]any{}, b.should...), q...)
	return b
}

// MustNot adds clauses that must not match.
func (b BoolQuery) MustNot(q ...any) BoolQuery {
	b.mustNot = append(append([]any{}, b.mustNot...), q...)
	return b
}

// Query returns the clause.
func (b BoolQuery) Query() Query {
	body := map[string]any{}
	for k, v := range map[string][]any{"must": b.must, "filter": b.filter, "should": b.should, "must_not": b.mustNot} {
		if len(v) > 0 {
			body[k] = v
		}
	}
	return Query{"bool": body}
}

// MarshalJSON lets a BoolQuery be used wherever a clause is expected.
func (b BoolQuery) MarshalJSON() ([]byte, error) { return marshal(b.Query()) }

// Sort is one sort key.
type Sort map[string]any

// Asc and Desc sort by a field.
func Asc(field string) []Sort  { return []Sort{{field: map[string]any{"order": "asc"}}} }
func Desc(field string) []Sort { return []Sort{{field: map[string]any{"order": "desc"}}} }

// By combines sort keys: es.By(es.Desc("paid_at"), es.Asc("id")).
func By(keys ...[]Sort) []Sort {
	var out []Sort
	for _, k := range keys {
		out = append(out, k...)
	}
	return out
}

func marshal(v any) ([]byte, error) { return json.Marshal(v) }
