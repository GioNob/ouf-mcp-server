package postgres

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// A server started before the migration says so, and is ready as soon as the
// migration has run. The switches do not change which columns the code reads.
func TestReadyNeedsTheWholeSchema(t *testing.T) {
	dsn := os.Getenv("MCP_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MCP_TEST_DATABASE_URL is not set")
	}
	ctx := t.Context()
	admin, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := "ready_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Pool().Exec(ctx, "create database "+name); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Pool().Exec(ctx, "drop database "+name+" with (force)") }()
	own, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	own.Path = "/" + name
	s, err := Open(ctx, own.String())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Ready(ctx); err == nil {
		t.Error("ready without a schema")
	}
	if err = Migrate(ctx, s.Pool()); err != nil {
		t.Fatal(err)
	}
	if err = s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	var last int
	if err = s.Pool().QueryRow(ctx, "select max(version) from ouf_mcp.schema_migration").Scan(&last); err != nil {
		t.Fatal(err)
	}
	for _, missing := range []int{31, 33, last} {
		var checksum string
		if err = s.Pool().QueryRow(ctx, "delete from ouf_mcp.schema_migration where version=$1 returning checksum", missing).Scan(&checksum); err != nil {
			t.Fatal(err)
		}
		if err = s.Ready(ctx); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%03d", missing)) {
			t.Errorf("ready without migration %d: %v", missing, err)
		}
		if _, err = s.Pool().Exec(ctx, "insert into ouf_mcp.schema_migration(version,checksum) values($1,$2)", missing, checksum); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Pool().Exec(ctx, "insert into ouf_mcp.schema_migration(version,checksum) values($1,$2)", last+1, strings.Repeat("0", 64)); err != nil {
		t.Fatal(err)
	}
	if err = s.Ready(ctx); err != nil {
		t.Error("a successor's schema stops this binary", err)
	}
}
