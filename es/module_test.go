package es_test

import (
	"context"
	"testing"

	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/es"
)

type searcher struct{ ES *es.Client }

func TestModuleWiresFromEnvironment(t *testing.T) {
	t.Setenv("ES_ADDRESSES", "http://search:9200")
	s := &searcher{}
	_, err := gokoda.New("search").Modules(es.Module()).Bind(func(b *gokoda.Binder) { b.Use(s) }).Build(context.Background())
	if err != nil || s.ES == nil || s.ES.Name() != "elasticsearch" {
		t.Fatalf("client = %v, %v", s.ES, err)
	}
	t.Setenv("ES_ADDRESSES", "::not a url")
	if _, err := gokoda.New("search").Modules(es.Module()).Bind(func(b *gokoda.Binder) { b.Use(&searcher{}) }).Build(context.Background()); err == nil {
		t.Error("a bad address must fail the service")
	}
}
