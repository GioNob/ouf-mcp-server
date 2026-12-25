package postgres

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
)

// A file opened again after its first analysis closed has two analyses. A new
// chat must reach the one in use. Two worksheets of one file are two works:
// neither may stand for the other. Another person's work is never found.
func TestNewChatReachesTheAnalysisInUse(t *testing.T) {
	ctx, store, scope, _, _ := analysisFixture(t, 1)
	other := scope
	other.Principal = "actor-" + uuid.NewString()
	add := func(who analysis.Scope, asset, unit string, age time.Duration) string {
		t.Helper()
		id := analysis.Digest(uuid.NewString())
		profile, _ := json.Marshal(map[string]any{"csv": map[string]any{"pin": map[string]any{"assetId": asset, "unitProfileRef": map[string]any{"unitRef": unit}}}})
		if _, err := store.pool.Exec(ctx, `insert into ouf_mcp.profile_analysis(analysis_id,service_principal_id,principal_id,tenant_id,profile,manifest_checksum,created_at)
			values($1,$2,$3,$4,$5,$6,$7)`, id, who.Service, who.Principal, who.Tenant, profile, strings.Repeat("a", 64), time.Now().Add(-age)); err != nil {
			t.Fatal(err)
		}
		return id
	}
	single, reopened, sheets, foreign := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	want := map[string]string{single: add(scope, single, "table:0", time.Hour)}
	for range 3 { // Identifiers are digests: their order says nothing about time.
		add(scope, reopened, "table:0", 48*time.Hour)
	}
	want[reopened] = add(scope, reopened, "table:0", time.Hour)
	add(scope, reopened, "table:0", 24*time.Hour)
	add(scope, sheets, "sheet:0", 2*time.Hour)
	add(scope, sheets, "sheet:1", time.Hour)
	add(other, foreign, "table:0", time.Hour)
	got, err := store.CSVForAssets(ctx, scope, []string{single, reopened, sheets, foreign})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) || got[single] != want[single] || got[reopened] != want[reopened] {
		t.Fatalf("found %v, want %v", got, want)
	}
}
