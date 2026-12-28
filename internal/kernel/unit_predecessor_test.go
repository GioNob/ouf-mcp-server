package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"reflect"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestUnitPredecessorPlan(t *testing.T) { // MCP-62E-07
	var saved struct {
		Scope            analysis.Scope
		Profile          analysis.Profile
		Task             analysis.Task
		AnalysisID       string
		ManifestChecksum string
		Revision         int64
	}
	raw, err := os.ReadFile("testdata/legacy-unit-plan.json")
	if err != nil || json.Unmarshal(raw, &saved) != nil {
		t.Fatal("invalid predecessor fixture", err)
	}
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	checksum, err := m.Checksum()
	if err != nil || manifest.AnalysisCSVWriteManifest(checksum) != saved.ManifestChecksum ||
		analysis.AnalysisID(saved.Scope, saved.Profile) != saved.AnalysisID || saved.Profile.UnitRef != "" {
		t.Fatal("de648f13 plan incompatible", checksum, err)
	}
	t.Run("Postgres", func(t *testing.T) {
		dsn := os.Getenv("MCP_TEST_DATABASE_URL")
		if dsn == "" {
			t.Skip("MCP_TEST_DATABASE_URL required")
		}
		ctx := context.Background()
		db, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := postgres.Migrate(ctx, db.Pool()); err != nil {
			t.Fatal(err)
		}
		// The candidate records its own manifest at startup.
		payload, err := m.CanonicalPayload()
		if err != nil {
			t.Fatal(err)
		}
		if err := db.EnsureManifest(ctx, checksum, m.Version, "mcp-manifest-v1", payload); err != nil {
			t.Fatal(err)
		}
		pin, _ := json.Marshal(saved.Profile)
		task, _ := json.Marshal(saved.Task)
		tx, err := db.Pool().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		_, err = tx.Exec(ctx, `insert into ouf_mcp.profile_analysis
			(analysis_id,service_principal_id,principal_id,tenant_id,profile,manifest_checksum,revision)
			values($1,$2,$3,$4,$5,$6,$7) on conflict do nothing`, saved.AnalysisID, saved.Scope.Service, saved.Scope.Principal, saved.Scope.Tenant, pin, saved.ManifestChecksum, saved.Revision)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, `insert into ouf_mcp.profile_analysis_task(analysis_id,task_id,task) values($1,$2,$3) on conflict do nothing`, saved.AnalysisID, saved.Task.ID, task)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: &unitPageOwner{}, FingerprintKey: make([]byte, 32)}
		c := analysis.Coordinator{Manifest: m, Store: db, Service: service, PreviewPageSize: 1}
		i := orchestration.Identity{ServicePrincipalID: saved.Scope.Service, PrincipalID: saved.Scope.Principal, TenantID: saved.Scope.Tenant, ActorType: "HUMAN", Delegation: "fixture"}
		view, err := c.PlanUnit(ctx, i, fixtureUnit("table:0"), saved.Revision, []analysis.Work{saved.Task.Work})
		if err != nil || view.Revision != saved.Revision || view.Profile != saved.Profile || len(view.Tasks) != 1 || view.Tasks[0].ID != saved.Task.ID {
			t.Fatal("predecessor replay changed the plan", view, err)
		}
		previous, err := db.ReadAnalysis(ctx, saved.Scope, saved.AnalysisID, saved.ManifestChecksum, 0, 1)
		if err != nil || previous.Revision != view.Revision || previous.Profile != view.Profile {
			t.Fatal("predecessor no longer reads its plan", err, previous)
		}
		var stored string
		if err := db.Pool().QueryRow(ctx, "select manifest_checksum from ouf_mcp.profile_analysis where analysis_id=$1", saved.AnalysisID).Scan(&stored); err != nil || stored != saved.ManifestChecksum {
			t.Fatal("stored manifest changed", stored, err)
		}

		// Also exercise rollback of a CSV plan first written by the candidate.
		i.PrincipalID = uuid.NewString()
		fresh, err := c.PlanUnit(ctx, i, fixtureUnit("table:0"), 0, []analysis.Work{saved.Task.Work})
		if err != nil {
			t.Fatal(err)
		}
		scope := analysis.IdentityScope(i)
		before, err := db.ReadAnalysis(ctx, scope, fresh.ID, saved.ManifestChecksum, 0, 1)
		if err != nil {
			t.Fatal(err)
		}
		after, err := db.ReadAnalysis(ctx, scope, fresh.ID, checksum, 0, 1)
		if err != nil || !reflect.DeepEqual(before, after) || after.Revision != 1 {
			t.Fatal("CSV plan changed across manifest versions", before, after, err)
		}
		// Workbook plans bind the specific sheet and remain candidate-owned.
		plans := make(map[string]string)
		for _, name := range []string{"sheet:0", "sheet:1"} {
			ref := fixtureUnit(name)
			unit, err := c.PlanUnit(ctx, i, ref, 0, []analysis.Work{saved.Task.Work})
			if err != nil || unit.Profile.UnitRef != name {
				t.Fatal(name, unit, err)
			}
			plans[name] = unit.ID
			if _, err := db.ReadAnalysis(ctx, scope, unit.ID, saved.ManifestChecksum, 0, 1); !errors.Is(err, analysis.ErrScope) {
				t.Fatal("service predecessor accepted a sheet plan", name, err)
			}
			summary, err := db.ReadSummary(ctx, scope, unit.ID, checksum, analysis.Position{Seq: math.MaxInt64, Last: -1, Limit: 1}, false)
			if err != nil || summary.Hint.UnitProfileRef == nil || *summary.Hint.UnitProfileRef != ref {
				t.Fatal("summary lost the sheet pin", name, summary, err)
			}
		}
		if plans["sheet:0"] == plans["sheet:1"] || plans["sheet:0"] == fresh.ID || plans["sheet:1"] == fresh.ID {
			t.Fatal("profile views reused a plan", plans, fresh.ID)
		}

		// A reformulation charged to one sheet leaves the same ordinal of
		// the other sheet available.
		addDiscovery := func(sheet, term string, rev int64) (analysis.View, error) {
			unit, err := db.ReadAnalysis(ctx, scope, plans[sheet], checksum, 0, 1)
			if err != nil {
				return analysis.View{}, err
			}
			raw, _ := json.Marshal(map[string]any{"intent": term, "preferredLanguages": []string{"it"}, "requestedArtifactType": "PROPERTY"})
			plan, err := analysis.Build(scope, unit.Profile, m, rev, []analysis.Work{{Tool: "semantic.discovery.request", Arguments: raw, Columns: []int{0}}})
			if err != nil {
				return analysis.View{}, err
			}
			plan.MaxColumnReformulations = 1
			return db.PlanAnalysis(ctx, plan)
		}
		for _, sheet := range []string{"sheet:0", "sheet:1"} {
			first, err := addDiscovery(sheet, "nome", 1)
			if err != nil {
				t.Fatal(sheet, err)
			}
			second, err := addDiscovery(sheet, "denominazione", first.Revision)
			if err != nil {
				t.Fatal("first reformulation", sheet, err)
			}
			if _, err = addDiscovery(sheet, "titolo", second.Revision); !errors.Is(err, analysis.ErrReformulationExhausted) {
				t.Fatal("reformulation budget", sheet, err)
			}
		}

		// A batch started on the integration base can finish its verified
		// preview under the candidate without refetching the prefix.
		batchManifest := manifest.AnalysisManifests(checksum)[2]
		batch := analysis.BatchStart{Profile: saved.Profile}
		batch.ID = analysis.BatchAnalysisID(scope, batch.Profile, batch.Epoch)
		if err := db.SaveBatchPreviewPage(ctx, scope, batch.ID, batchManifest, batch.Epoch, batch.Profile, 0,
			[]analysis.BatchPreviewColumn{{Name: "one", Intent: "one"}}); err != nil {
			t.Fatal(err)
		}
		batchPin, offset, err := db.BatchPreviewProgress(ctx, scope, batch.ID, checksum, batch.Epoch)
		if err != nil || offset != 1 || batchPin != batch.Profile {
			t.Fatal("batch checkpoint lost across manifests", batchPin, offset, err)
		}
		if err := db.SaveBatchPreviewPage(ctx, scope, batch.ID, checksum, batch.Epoch, batchPin, offset,
			[]analysis.BatchPreviewColumn{{Name: "two", Intent: "two"}, {Name: "three", Intent: "three"}}); err != nil {
			t.Fatal(err)
		}
		start, err := db.SaveBatchStart(ctx, scope, checksum, uuid.NewString(), analysis.Digest(batch.ID), batch)
		if err != nil || !start.Seeded {
			t.Fatal("batch did not resume and seed", start, err)
		}
	})
}
