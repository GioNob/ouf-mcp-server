package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

var runMigrationChecksum = migrationChecksum("migrations/030_analysis_run.sql")
var hardeningMigrationChecksum = migrationChecksum("migrations/031_analysis_run_hardening.sql")
var renewalMigrationChecksum = migrationChecksum("migrations/032_analysis_renewal_once.sql")
var proposalMigrationChecksum = migrationChecksum("migrations/033_analysis_renewal_proposal.sql")
var receiptMigrationChecksum = migrationChecksum("migrations/034_analysis_renewal_receipt.sql")

func migrationChecksum(path string) string {
	b, err := migrationFiles.ReadFile(path)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err = conn.Exec(ctx, "select pg_advisory_lock(73012026)"); err != nil {
		return err
	}
	defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), "select pg_advisory_unlock(73012026)") }()
	var schemaExists bool
	if err = conn.QueryRow(ctx, "select exists(select 1 from pg_namespace where nspname='ouf_mcp')").Scan(&schemaExists); err != nil {
		return err
	}
	if !schemaExists {
		if _, err = conn.Exec(ctx, "create schema ouf_mcp"); err != nil {
			return err
		}
	}
	if _, err = conn.Exec(ctx, "create table if not exists ouf_mcp.schema_migration(version integer primary key, checksum char(64) not null check (checksum ~ '^[0-9a-f]{64}$'), applied_at timestamptz not null default transaction_timestamp())"); err != nil {
		return err
	}
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		version, err := strconv.Atoi(strings.SplitN(entry.Name(), "_", 2)[0])
		if err != nil {
			return fmt.Errorf("migration %s: %w", entry.Name(), err)
		}
		body, err := migrationFiles.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return err
		}
		digest := sha256.Sum256(body)
		checksum := hex.EncodeToString(digest[:])
		var existing string
		err = conn.QueryRow(ctx, "select checksum from ouf_mcp.schema_migration where version=$1", version).Scan(&existing)
		if err == nil {
			if existing != checksum {
				return fmt.Errorf("migration %d checksum mismatch", version)
			}
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("read migration %d state: %w", version, err)
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(body)); err == nil {
			_, err = tx.Exec(ctx, "insert into ouf_mcp.schema_migration(version,checksum) values($1,$2)", version, checksum)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migration %d: %w", version, err)
		}
		if err = tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}
