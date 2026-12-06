package pg

import (
	"io/fs"
	"testing"
	"testing/fstest"
)

func TestMigrationsFS(t *testing.T) {
	sql := &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")}
	nested := fstest.MapFS{"migrations/00001_init.sql": sql}
	flat := fstest.MapFS{"00001_init.sql": sql}
	custom := fstest.MapFS{"db/sql/00001_init.sql": sql}

	tests := []struct {
		fsys    fs.FS
		dir     string
		wantDir string
	}{
		{nested, "", "migrations"},
		{flat, "", "."},
		{custom, "db/sql", "db/sql"},
	}
	for _, tt := range tests {
		sub, dir, err := migrationsFS(tt.fsys, tt.dir)
		if err != nil || dir != tt.wantDir {
			t.Fatalf("dir = %q, err = %v", dir, err)
		}
		if _, err := fs.Stat(sub, "00001_init.sql"); err != nil {
			t.Errorf("%s: migration not visible in sub FS: %v", dir, err)
		}
	}
	if _, _, err := migrationsFS(flat, "missing"); err == nil {
		t.Error("missing directory should fail")
	}
}
