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
	refusal := vectors["PROPOSE"].Abstention.Body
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
