package pg_test

import (
	"context"
	"testing"

	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/pg"
)

type repos struct {
	Main      *pg.DB
	Reporting *pg.DB `inject:"reporting"`
}

func TestModuleWiresFromEnvironment(t *testing.T) {
	t.Setenv("POSTGRES_URL", "postgres://u:p@main:5432/payroll")
	t.Setenv("POSTGRES_MAX_CONNS", "7")
	t.Setenv("REPORTING_POSTGRES_URL", "postgres://u:p@replica:5432/payroll")
	r := &repos{}
	_, err := gokoda.New("payroll").
		Modules(pg.Module(), pg.Module(pg.Named("reporting"))).
		Bind(func(b *gokoda.Binder) { b.Use(r) }).
		Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	main, rep := r.Main.Pool().Config(), r.Reporting.Pool().Config()
	if main.ConnConfig.Host != "main" || main.MaxConns != 7 || rep.ConnConfig.Host != "replica" {
		t.Errorf("main %s/%d, reporting %s", main.ConnConfig.Host, main.MaxConns, rep.ConnConfig.Host)
	}
	if main.ConnConfig.RuntimeParams["application_name"] != "payroll" {
		t.Errorf("application_name = %q", main.ConnConfig.RuntimeParams["application_name"])
	}
	if r.Main.Name() != "postgres" || r.Reporting.Name() != "reporting-postgres" {
		t.Errorf("names = %s, %s", r.Main.Name(), r.Reporting.Name())
	}
}

func TestModuleRejectsBadSettings(t *testing.T) {
	t.Setenv("POSTGRES_MAX_CONNS", "lots")
	if _, err := gokoda.New("x").Modules(pg.Module()).Build(context.Background()); err == nil {
		t.Error("a malformed setting must fail the service")
	}
}
