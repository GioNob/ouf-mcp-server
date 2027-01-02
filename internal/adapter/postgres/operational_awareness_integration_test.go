package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestTargetIncident48HoursTenantHeadAndRecovery(t *testing.T) {
	ctx, store, scope, _, id, _, _, _ := csvDraftFixture(t, true, true)
	since := time.Now().UTC().Add(-48 * time.Hour)
	check := func(tenant string, want int) {
		t.Helper()
		raw, err := store.SystemStatus(ctx, orchestration.Identity{TenantID: tenant})
		var status selfStatus
		if err != nil || json.Unmarshal(raw, &status) != nil {
			t.Fatal(err)
		}
		count := 0
		for _, item := range status.Incidents {
			if item.DetailCode == "CSV_TARGET_WAIT" {
				count++
			}
		}
		if count != want || want > 0 && (!status.ActionRequired || status.Status != "DEGRADED") || status.SecurityIncidentCount != 0 {
			t.Fatal(string(raw))
		}
	}
	for n := 1; n <= 2; n++ {
		if _, err := store.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint)
  values($1,$2,$3,jsonb_build_object('State','RUNNING','TargetWaitSince',$4::timestamptz,'TargetIncident',true))`, id, n, uuid.New(), since); err != nil {
			t.Fatal(err)
		}
		check(scope.Tenant, 1)
		check(uuid.NewString(), 0)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.csv_row_revision set checkpoint='{}' where analysis_id=$1 and revision=2`, id); err != nil {
		t.Fatal(err)
	}
	check(scope.Tenant, 0)
}

func TestProviderSlowSlotSurvivesRestart(t *testing.T) {
	ctx, store, _, _, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `insert into ouf_mcp.analysis_batch_usage(analysis_id,provider_limit)
		values($1,1) on conflict(analysis_id) do update set provider_limit=1,provider_dispatches=0,provider_after=null`, id); err != nil {
		t.Fatal(err)
	}
	try := func(want error) {
		t.Helper()
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if got := reserveProvider(ctx, tx, id); got != want {
			t.Fatalf("got %v, want %v", got, want)
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	try(nil)
	try(analysis.ErrBatchDispatchBudget)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_usage set provider_after=clock_timestamp()-interval '48 hours' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	try(nil)
	try(analysis.ErrBatchDispatchBudget)
}

func TestSystemStatusIsTenantScopedAndSafe(t *testing.T) {
	dsn := os.Getenv("MCP_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MCP_TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := Migrate(ctx, store.Pool()); err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	tenant := "tenant-self-" + id
	payload := []byte(fmt.Sprintf(`{"capabilities":[],"fixtureId":%q}`, id))
	manifestHash := fmt.Sprintf("%x", sha256.Sum256(payload))
	if err := store.EnsureManifest(ctx, manifestHash, "self-status-v1", "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	session, err := store.CreateSession(ctx, Session{ConversationRef: "self-status", ServicePrincipalID: "service", PrincipalID: "principal", TenantID: tenant, ManifestChecksum: manifestHash, ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := store.Admit(ctx, Admission{SessionID: &session.ID, ServicePrincipalID: "service", PrincipalID: "principal", TenantID: tenant, CapabilityID: "fixture.status", OperationClass: "READ", ManifestChecksum: manifestHash, IdempotencyKey: id, RequestHash: fmt.Sprintf("%x", sha256.Sum256([]byte(id))), CorrelationID: id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool().Exec(ctx, "update ouf_mcp.tool_attempt set state='UNRESOLVED',completed_at=transaction_timestamp() where attempt_id=$1", attempt.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool().Exec(ctx, "insert into ouf_mcp.security_incident(incident_key,attempt_id,category,detail_code,evidence_payload_hash) values($1,$2,'CONTRACT_VIOLATION','SELF_STATUS_FIXTURE',$3)", "self-status-"+id, attempt.ID, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	body, err := store.SystemStatus(ctx, orchestration.Identity{TenantID: tenant})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got["status"] != "DEGRADED" || got["actionRequired"] != true {
		t.Fatalf("unexpected self status: %s", body)
	}
	if strings.Contains(string(body), "evidence_payload_hash") || strings.Contains(string(body), strings.Repeat("a", 64)) {
		t.Fatalf("protected evidence leaked: %s", body)
	}
	// Persist only the redaction decision, not the operational payload.
	if err := store.Audit(ctx, orchestration.AuditEvent{EventType: "PUBLIC_STATUS_FIXTURE", Identity: orchestration.Identity{ActorType: "HUMAN", ServicePrincipalID: "service"}, AttemptID: attempt.ID, ManifestChecksum: manifestHash, OutcomeCode: "SUCCEEDED", AuthorizationDecisionRef: "bundle:1:ouf.system.status", PermittedDetailLevel: "PUBLIC_OPERATIONAL", Redacted: true}); err != nil {
		t.Fatal(err)
	}
	var auditRaw []byte
	if err := store.Pool().QueryRow(ctx, "select safe_detail from ouf_mcp.audit_event where attempt_id=$1 and event_type='PUBLIC_STATUS_FIXTURE'", attempt.ID).Scan(&auditRaw); err != nil {
		t.Fatal(err)
	}
	var detail map[string]any
	if json.Unmarshal(auditRaw, &detail) != nil || len(detail) != 4 || detail["redacted"] != true || detail["permittedDetailLevel"] != "PUBLIC_OPERATIONAL" || detail["authorizationDecisionRef"] != "bundle:1:ouf.system.status" {
		t.Fatalf("redaction audit lost: %s", auditRaw)
	}

	other, err := store.SystemStatus(ctx, orchestration.Identity{TenantID: "other-" + id})
	if err != nil {
		t.Fatal(err)
	}
	var otherStatus map[string]any
	if err := json.Unmarshal(other, &otherStatus); err != nil {
		t.Fatal(err)
	}
	if otherStatus["status"] != "HEALTHY" || otherStatus["securityIncidentCount"] != float64(0) {
		t.Fatalf("tenant isolation failed: %s", other)
	}
}

func TestDraftRetryIncidentWithoutWorker(t *testing.T) {
	ctx, store, scope, _, id, _, _, _ := csvDraftFixture(t, true, true)
	since := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Second)
	check := func(row analysis.TableRowClass, want int) {
		t.Helper()
		if _, err := store.pool.Exec(ctx, "update ouf_mcp.analysis_table_draft set row_class=$2,due_at=null where analysis_id=$1", id, row); err != nil {
			t.Fatal(err)
		}
		for _, tenant := range []string{scope.Tenant, uuid.NewString()} {
			raw, err := store.SystemStatus(ctx, orchestration.Identity{TenantID: tenant})
			var status selfStatus
			if err != nil || json.Unmarshal(raw, &status) != nil {
				t.Fatal(err)
			}
			count := 0
			for _, item := range status.Incidents {
				if item.DetailCode == "MCP_ANALYSIS_WAIT" {
					count++
					if !item.CreatedAt.Equal(since) {
						t.Fatal(item)
					}
				}
			}
			if tenant != scope.Tenant {
				want = 0
			}
			if count != want || count > 0 && !status.ActionRequired {
				t.Fatal(string(raw))
			}
		}
	}
	retry := analysis.CSVMeaningRetry{Started: since, Due: time.Now().Add(-time.Minute), Attempts: 9}
	p := &analysis.CSVPipeline{Stage: 4, Retry: retry}
	check(analysis.TableRowClass{Pipeline: p}, 1)
	check(analysis.TableRowClass{ClassRetry: &retry}, 1)
	check(analysis.TableRowClass{MeaningRetry: &retry}, 1)
	check(analysis.TableRowClass{Pipeline: p, ClassRetry: &retry, MeaningRetry: &retry}, 1)
	p.Stage = 8
	retry.Stop = "MANDATE_REVOKED"
	check(analysis.TableRowClass{Pipeline: p, ClassRetry: &retry}, 0)
	p.Stage = 4
	p.Retry.Attempts = 0
	check(analysis.TableRowClass{Pipeline: p}, 0)
	p.Retry.Started = since.Add(-time.Hour)
	p.Retry.Due = time.Now().Add(48 * time.Hour)
	p.Retry.WaitSince = since
	check(analysis.TableRowClass{Pipeline: p}, 1)
	p.Retry.WaitSince = time.Time{}
	check(analysis.TableRowClass{Pipeline: p}, 0)
}

func TestCSVLiveIncidentScopeAndRecovery(t *testing.T) {
	ctx, store, scope, _, id, _, _, _ := csvDraftFixture(t, true, true)
	incident := uuid.NewString()
	if _, err := store.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,'{"State":"IN_REVIEW"}')`, id, uuid.New()); err != nil {
		t.Fatal(err)
	}
	for _, active := range []bool{true, false} {
		payload := map[string]any{}
		if active {
			payload["METADATA"] = map[string]any{"ID": incident, "Since": time.Now().UTC().Add(-48 * time.Hour), "Failures": 192, "Affected": 512}
		}
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=jsonb_build_object('pipeline',jsonb_build_object('LiveIncidents',$2::jsonb)) where analysis_id=$1`, id, payload); err != nil {
			t.Fatal(err)
		}
		for _, tenant := range []string{scope.Tenant, uuid.NewString()} {
			raw, err := store.SystemStatus(ctx, orchestration.Identity{TenantID: tenant})
			var status selfStatus
			if err != nil || json.Unmarshal(raw, &status) != nil {
				t.Fatal(err)
			}
			found := 0
			for _, i := range status.Incidents {
				if i.IncidentKey == "mcp:"+incident && i.DetailCode == "CSV_DISCOVERY_WAIT" {
					found++
				}
			}
			if (found == 1) != (active && tenant == scope.Tenant) {
				t.Fatal("incident scope", found)
			}
		}
	}
}
