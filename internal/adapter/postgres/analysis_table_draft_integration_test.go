package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
)

func TestTableDraftPostgresCASReplayAndCrash(t *testing.T) {
	ctx, store, scope, profile, snapshot := analysisFixture(t, 32)
	profile.UnitRef, profile.Version = "table:0", 1
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	start := analysis.BatchStart{Profile: profile, Epoch: strings.Repeat("a", 64), TableDiscoveryVersion: 1, TableReviewOrigin: "https://ths.example.test", TableCatalogHash: strings.Repeat("b", 64)}
	start.ID = analysis.BatchIDForVersion(scope, profile, start.Epoch, 1)
	saveBatchFixturePreview(t, ctx, store, scope, checksum, start)
	key, mandateRef, startRef := uuid.NewString(), uuid.NewString(), uuid.NewString()
	pending := analysis.BatchMandate{StartRef: startRef, StartBinding: "fixture", CommandKey: key, Generation: 1}
	if _, err = store.SaveBatchMandateStart(ctx, scope, checksum, key, analysis.Digest("dt7"), start, pending); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	m := analysis.BatchMandateView{Ref: mandateRef, Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: start.ID, ExpiresAtMs: now.Add(24 * time.Hour).UnixMilli()}
	raw, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{m, startRef})
	m.MandateBinding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if err = store.CommitBatchMandate(ctx, start.ID, pending, m, now); err != nil {
		t.Fatal(err)
	}
	t0 := time.Now().UTC().Add(time.Second)
	claimed, err := store.ClaimTableWork(ctx, checksum, t0, 8)
	if err != nil || claimed.Fence == "" {
		t.Fatal(claimed, err)
	}
	claimed.Columns[0].State.Attempts = 1
	claimed.Columns[0].State.Started = t0
	if err = store.BeginTableDispatch(ctx, claimed, strings.Repeat("c", 64), t0); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recoveredAt := claimed.Lease.Add(time.Second)
	recovered, err := reopened.ClaimTableWork(ctx, checksum, recoveredAt, 8)
	if err != nil || recovered.Fence == claimed.Fence || recovered.Columns[0].State.Attempts != 1 ||
		!recovered.Columns[0].State.Started.Equal(t0.Truncate(time.Microsecond)) && !recovered.Columns[0].State.Started.Equal(t0) {
		t.Fatal(recovered, err)
	}
	result := []analysis.TableWorkResult{{Ordinal: -1, RowClass: &analysis.TableRowClass{
		Candidates: []analysis.TableClassCandidate{{ClassRef: "urn:school", Definition: json.RawMessage(`"Scuola"`)}},
	}, CatalogHash: start.TableCatalogHash, State: recovered.Columns[0].State}}
	if err = store.FinishTableWork(ctx, claimed, result, recoveredAt); !errors.Is(err, analysis.ErrFenced) {
		t.Fatal("stale worker", err)
	}
	if err = reopened.FinishTableWork(ctx, recovered, result, recoveredAt); err != nil {
		t.Fatal(err)
	}
	draft, err := reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, -1, 0, 0)
	if err != nil || draft.Phase != "CLASS_CHOICE" {
		t.Fatal(draft, err)
	}
	choice := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "decide", Choice: &analysis.TableClassChoice{Action: "ABSTAIN"}}
	receipt, err := reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now())
	if err != nil || receipt.Phase != "DRAFT" {
		t.Fatal(receipt, err)
	}
	var total int
	for after := -1; after < 31; {
		page, err := reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, after, 8, receipt.Revision)
		if err != nil || len(page.Items) != 8 || page.Counts.Total != 32 {
			t.Fatal(len(page.Items), err)
		}
		for _, item := range page.Items {
			if item.Ordinal != total || item.Disposition.Kind != "OPEN" {
				t.Fatal(item)
			}
			total++
		}
		after = page.Items[len(page.Items)-1].Ordinal
	}
	if total != 32 {
		t.Fatal(total)
	}
	responses := make(chan error, 2)
	var wg sync.WaitGroup
	commands := make([]analysis.TableCommand, 2)
	for n := range commands {
		ordinal := n
		commands[n] = analysis.TableCommand{Key: uuid.NewString(), Revision: receipt.Revision, Action: "patch",
			Changes: []analysis.TableChange{{Action: "EXCLUDE", Ordinal: &ordinal, Reason: "Colonna fuori perimetro"}}}
		wg.Go(func() {
			_, err := reopened.ApplyTableCommand(ctx, scope, "", draft.ReviewID, checksum, commands[n], time.Now())
			responses <- err
		})
	}
	wg.Wait()
	close(responses)
	var won, lost int
	for err := range responses {
		switch {
		case err == nil:
			won++
		case errors.Is(err, analysis.ErrConflict):
			lost++
		default:
			t.Fatal(err)
		}
	}
	if won != 1 || lost != 1 {
		t.Fatal(won, lost)
	}
	replay, err := reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now())
	if err != nil || replay.Revision != receipt.Revision {
		t.Fatal(replay, err)
	}
	choice.Choice.Reason = "Contenuto diverso"
	if _, err = reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now()); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal(err)
	}
	if _, err = reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, 7, 8, receipt.Revision); !errors.Is(err, analysis.ErrExpired) {
		t.Fatal("stale cursor", err)
	}
	t.Setenv(analysis.TableCatalogSetting, start.TableCatalogHash)
	testTableReviewResubmit(t, ctx, reopened, scope, start.ID, draft.ReviewID, checksum, recoveredAt)
	revocation := m
	revocation.State = "REVOKED"
	revocation.Version++
	if err = reopened.CommitBatchMandate(ctx, start.ID, recovered.Start.Mandate, revocation, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now()); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("revoked replay", err)
	}
}

func testTableReviewResubmit(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, id, review, checksum string, now time.Time) {
	t.Helper()
	first, successor := uuid.NewString(), uuid.NewString()
	effect := analysis.TableReviewEffect{Stage: "DONE", BatchID: first, Attempts: 5, Started: now.Add(-time.Hour)}
	_, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='SUBMITTED', semantic_required=1,
 semantic_work=$2, review_actor_service=$3 where analysis_id=$1`, id, effect, scope.Service)
	if err != nil {
		t.Fatal(err)
	}
	draft, err := store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || draft.SemanticBatchID != first || !draft.SemanticPrepared {
		t.Fatal(draft, err)
	}
	command := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "submit", ResubmitBatchID: first}
	receipt, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, now)
	if err != nil || receipt.PreviousSemanticBatchID != first || receipt.Revision != draft.Revision+1 {
		t.Fatal(receipt, err)
	}
	competitor := command
	competitor.Key = uuid.NewString()
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, competitor, now); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("concurrent resubmission", err)
	}
	job, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, now)
	if err != nil || job.Fence == "" || job.Effect.Stage != "RESUBMIT" || job.Effect.PreviousBatchID != first ||
		job.Effect.Attempts != effect.Attempts || !job.Effect.Started.Equal(effect.Started) {
		t.Fatal(job, err)
	}
	job.Effect.Sent = true
	job.Effect.Attempts++
	if err := store.BeginTableReviewEffect(ctx, job, now); err != nil {
		t.Fatal(err)
	}
	recoveredAt := job.Until.Add(time.Second)
	recovered, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, recoveredAt)
	if err != nil || recovered.Fence == "" || recovered.Fence == job.Fence || !recovered.Effect.Sent ||
		recovered.Effect.CommandKey != job.Effect.CommandKey || recovered.Effect.Attempts != job.Effect.Attempts {
		t.Fatal(recovered, err)
	}
	if err := store.FinishTableReviewEffect(ctx, job, time.Time{}, recoveredAt, ""); !errors.Is(err, analysis.ErrFenced) {
		t.Fatal("resubmission stale fence", err)
	}
	recovered.Effect.Sent, recovered.Effect.BatchID, recovered.Effect.Stage = false, successor, "DONE"
	if err := store.FinishTableReviewEffect(ctx, recovered, time.Time{}, recoveredAt, ""); err != nil {
		t.Fatal(err)
	}
	draft, err = store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || !draft.SemanticPrepared || draft.SemanticBatchID != successor ||
		len(draft.PriorSemanticBatchIDs) != 1 || draft.PriorSemanticBatchIDs[0] != first {
		t.Fatal(draft, err)
	}
	replayed, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, recoveredAt)
	if err != nil || replayed.Revision != receipt.Revision || replayed.PreviousSemanticBatchID != first {
		t.Fatal(replayed, err)
	}
	command.Revision = draft.Revision
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, recoveredAt); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal("resubmission key reuse", err)
	}
}

func TestTableDraftOrdinalQueryUsesPrimaryKey(t *testing.T) {
	ctx, store, _, _, _ := analysisFixture(t, 32)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, `set local enable_seqscan=off; set local enable_bitmapscan=off`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `explain (costs off) select ordinal,name,metadata,disposition
  from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal>$2 order by ordinal limit 9`, strings.Repeat("b", 64), 7)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	result := strings.Join(plan, "\n")
	if !strings.Contains(result, "analysis_table_item_pkey") || strings.Contains(result, "Sort") || !strings.Contains(result, "Limit") {
		t.Fatal(result)
	}
}
