package postgres

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCodelistAbstentionReplay255(t *testing.T) {
	testCodelistReplay(t, nil)
}

func TestCodelistV2AbstentionReplay336(t *testing.T) {
	t.Setenv(manifest.CodelistV2Setting, "true")
	testCodelistReplay(t, []byte(`{"code":"CODELIST_ABSTAIN","next":{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."},"codelistSummaries":[{"contract":"ouf.codelist.summary.v2","field":"f","status":"ABSTAINED","reason":"INCOMPATIBLE","distinct":{"total":1,"matched":0,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"rows":{"total":1,"matched":0,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"route":"OTHER","meaning":"Collegamento al vocabolario","explanation":"Esito aggregato."}]}`))
}

func TestCodelistV3AbstentionReplay357(t *testing.T) {
	t.Setenv(manifest.CodelistV3Setting, "true")
	testCodelistReplay(t, []byte(`{"code":"CODELIST_ABSTAIN","next":{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."},"codelistSummaries":[{"contract":"ouf.codelist.summary.v3","field":"f","status":"ABSTAINED","reason":"INCOMPATIBLE","distinct":{"total":1,"positive":0,"negative":1,"doubt":0,"missing":0},"rows":{"total":1,"positive":0,"negative":1,"doubt":0,"missing":0},"route":"OTHER","meaning":"Collegamento al vocabolario","explanation":"Esito aggregato."}]}`))
}

func testCodelistReplay(t *testing.T, refusal []byte) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	ctx, store, sum := controlStore(t)
	raw, err := os.ReadFile("../../../contracts/ouf.codelist-exchange.v1/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors map[string]struct {
		Abstention struct{ Body json.RawMessage }
	}
	if err = json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if refusal == nil {
		refusal = vectors["PROPOSE"].Abstention.Body
	}
	request := controlRequest(sum, uuid.NewString())
	request.BudgetProfile = ""
	request.CapabilityID, request.Owner, request.OperationClass = "ouf.managed-source.onboarding.review.prepare", "onboarding", "COMMAND"
	first, err := store.Reserve(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Dispatch(ctx, first.AttemptID, uuid.NewString(), time.Second, first.LockVersion); err != nil {
		t.Fatal(err)
	}
	const code = "CODELIST_ABSTAIN"
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, Result: orchestration.Result{
		Observation: orchestration.OwnerObservation{Status: 422, Code: code, Reason: "OWNER_OBSERVATION"}, Problem: &orchestration.Problem{Status: 422, Code: code}, Body: refusal}})
	if decision.Action() != orchestration.Correct {
		t.Fatal(decision.Action())
	}
	if err = store.Reconcile(ctx, first.AttemptID, orchestration.Cost{ToolCalls: 1}, orchestration.AttemptOutcome{Decision: decision, Code: code, CodelistAbstention: refusal}); err != nil {
		t.Fatal(err)
	}
	replay, err := store.Reserve(ctx, request)
	if err != nil || !replay.Replay || replay.AttemptID != first.AttemptID || replay.Observation.Code != code || replay.Observation.Status != 422 || !bytes.Equal(replay.CodelistAbstention, refusal) {
		t.Fatal("missing aggregate on replay", err)
	}
}

func TestMigration255i(t *testing.T) {
	b, err := os.ReadFile("migrations/035_codelist_projection.sql")
	if err != nil || bytes.Contains(bytes.ToLower(b), []byte("update ouf_mcp.analysis_batch_offer")) {
		t.Fatal("migration rewrites offers", err)
	}
}

func TestSameKey255i(t *testing.T)            { sameKeyAfterRefusal(t, "true") }
func TestSameKeyWithoutCodelist(t *testing.T) { sameKeyAfterRefusal(t, "false") }
func sameKeyAfterRefusal(t *testing.T, enabled string) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, enabled)
	ctx, s, sum := controlStore(t)
	in := controlRequest(sum, uuid.NewString())
	in.BudgetProfile, in.Owner, in.CapabilityID, in.OperationClass = "", "semantic", "ouf.semantic.propose", "COMMAND"
	first, err := s.Reserve(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Dispatch(ctx, first.AttemptID, uuid.NewString(), time.Second, first.LockVersion); err != nil {
		t.Fatal(err)
	}
	if err = s.Reconcile(ctx, first.AttemptID, orchestration.Cost{ToolCalls: 1}, orchestration.AttemptOutcome{RetryRefused: true, Code: orchestration.RetryNotExecuted}); err != nil {
		t.Fatal(err)
	}
	in.AttemptID = uuid.New()
	second, err := s.Reserve(ctx, in)
	if err != nil || second.Replay || second.AttemptID != in.AttemptID {
		t.Fatal(second, err)
	}
	if err = s.Dispatch(ctx, second.AttemptID, uuid.NewString(), time.Minute, second.LockVersion); err != nil {
		t.Fatal(err)
	}
	in.AttemptID = uuid.New()
	again, err := s.Reserve(ctx, in)
	if err != nil || !again.Replay || again.AttemptID != second.AttemptID {
		t.Fatal("unconfirmed dispatch", again, err)
	}
}
