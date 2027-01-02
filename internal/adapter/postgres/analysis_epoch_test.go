package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
)

func epochRecord(t *testing.T, ctx context.Context, s *Store, id string) (saved struct {
	Opening, Current, Mandate, Phase, Reason string
	Revision                                 int64
}) {
	t.Helper()
	if err := s.pool.QueryRow(ctx, `select p.profile->>'policyEpoch',coalesce(p.profile->>'currentEpoch',''),m.mandate::text,d.phase,d.reason_code,d.revision
 from ouf_mcp.profile_analysis p join (select analysis_id,to_jsonb(x) as mandate from ouf_mcp.analysis_batch_mandate x) m using(analysis_id) join ouf_mcp.analysis_table_draft d using(analysis_id) where analysis_id=$1`, id).
		Scan(&saved.Opening, &saved.Current, &saved.Mandate, &saved.Phase, &saved.Reason, &saved.Revision); err != nil {
		t.Fatal(err)
	}
	return saved
}

func epochFixture(t *testing.T) (context.Context, *Store, analysis.Scope, string, string) {
	t.Helper()
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{authorityBinding}',to_jsonb($2::text)) where analysis_id=$1`, id, analysis.Digest("authority")); err != nil {
		t.Fatal(err)
	}
	return ctx, s, scope, sum, id
}

// Readers that see the new version together write it once. The identity of the
// analysis and its mandate stay those of the opening.
func TestEpochPostgresOneMove(t *testing.T) {
	ctx, s, scope, sum, id := epochFixture(t)
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil || start.Authority == "" || start.Opened != "" && start.Opened != start.Epoch {
		t.Fatal(start.Authority, start.Opened, err)
	}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='BLOCKED',reason_code='POLICY_EPOCH_CHANGED' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	before := epochRecord(t, ctx, s, id)
	next := []string{analysis.Digest("two"), analysis.Digest("three")}
	const readers = 12
	type reply struct {
		moved analysis.BatchStart
		err   error
	}
	replies := make(chan reply, readers)
	for n := range readers {
		go func() {
			moved, err := s.MoveBatchEpoch(ctx, scope, sum, start, next[n%2])
			replies <- reply{moved, err}
		}()
	}
	saved := map[string]bool{}
	for range readers {
		r := <-replies
		if r.err != nil || r.moved.ID != id || r.moved.OpeningEpoch() != start.Epoch || r.moved.Mandate.Ref != start.Mandate.Ref || !slices.Contains(next, r.moved.Epoch) {
			t.Fatal(r.moved.Epoch, r.err)
		}
		saved[r.moved.Epoch] = true
	}
	after := epochRecord(t, ctx, s, id)
	if len(saved) != 1 || !saved[after.Current] {
		t.Fatal("more than one winner", saved, after.Current)
	}
	if after.Opening != before.Opening || after.Mandate != before.Mandate || after.Revision != before.Revision+1 || after.Phase != "DRAFT" || after.Reason != "" {
		t.Fatal(before, after)
	}
	// Somebody else, or another authority of the same person, moves nothing.
	current, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	other := scope
	other.Principal = "another-person"
	if _, err = s.MoveBatchEpoch(ctx, other, sum, current, analysis.Digest("four")); err == nil {
		t.Fatal("another person moved it")
	}
	if _, err = s.ReadEpochStage(ctx, other, id); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("another person read it", err)
	}
	foreign := current
	foreign.Authority = analysis.Digest("another authority")
	if _, err = s.MoveBatchEpoch(ctx, scope, sum, foreign, analysis.Digest("four")); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("another authority moved it", err)
	}
	if got := epochRecord(t, ctx, s, id); got != after {
		t.Fatal(after, got)
	}
	// Saving the start again keeps both versions.
	reread, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil || reread.Epoch != after.Current || reread.OpeningEpoch() != before.Opening {
		t.Fatal(reread.Epoch, reread.Opened, err)
	}
}

// The version and the stops it opens are one write: a failure halfway leaves
// the previous version, and the next read does the whole move.
func TestEpochPostgresHalfway(t *testing.T) {
	ctx, s, scope, sum, id := epochFixture(t)
	head := analysis.CSVRevision{Revision: 1, Serial: 5, State: "HELD", StoppedAt: analysis.CSVUncertain, Reasons: []string{analysis.ErrEpochChanged.Error()}, Delivery: analysis.DeliveryUncertain,
		Reading: &analysis.CSVReading{Grain: "Riga"}, DraftRevision: 2, CommandKey: uuid.NewString(), Started: time.Now().UTC().Truncate(time.Microsecond)}
	if _, err := s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, head.CommandKey, head); err != nil {
		t.Fatal(err)
	}
	stop := &analysis.CSVMeaningRetry{Stop: "POLICY_EPOCH_CHANGED"}
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, id, analysis.TableRowClass{ClassRef: "urn:fixture:Row", State: "SELECT", MeaningRetry: stop}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `create function ouf_mcp.t430_fail() returns trigger language plpgsql as $$ begin raise exception 'stopped halfway'; end $$;
 create trigger t430_fail before update on ouf_mcp.csv_row_revision for each row execute function ouf_mcp.t430_fail()`); err != nil {
		t.Fatal(err)
	}
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	before := epochRecord(t, ctx, s, id)
	if _, err = s.MoveBatchEpoch(ctx, scope, sum, start, analysis.Digest("two")); err == nil {
		t.Fatal("the failure is hidden")
	}
	d, _, saved, err := s.CSVSnapshot(ctx, scope, id, sum)
	if got := epochRecord(t, ctx, s, id); err != nil || got != before || saved.State != "HELD" || d.RowClass.MeaningRetry.Stop == "" {
		t.Fatal("half a move was saved", before, got, err)
	}
	if _, err = s.pool.Exec(ctx, `drop trigger t430_fail on ouf_mcp.csv_row_revision`); err != nil {
		t.Fatal(err)
	}
	moved, err := s.MoveBatchEpoch(ctx, scope, sum, start, analysis.Digest("two"))
	if err != nil || moved.Epoch != analysis.Digest("two") {
		t.Fatal(moved.Epoch, err)
	}
	d, _, saved, err = s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || saved.State != analysis.CSVUncertain || saved.CommandKey != head.CommandKey || saved.Reasons != nil || saved.Reading.Grain != "Riga" || d.RowClass.MeaningRetry.Stop != "" || d.RowClass.ClassRef != "urn:fixture:Row" {
		t.Fatal("not reopened", saved, err)
	}
}

// Only the stops of the policy open again, in the phase that they interrupted.
func TestEpochPostgresReopensPhase(t *testing.T) {
	ctx, s, scope, sum, id := epochFixture(t)
	due := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	for n, c := range []struct {
		reason, class, work, phase string
		pending                    int
		later                      bool
	}{
		{"POLICY_EPOCH_CHANGED", "", `{}`, "ROW_CLASSES", 3, false},
		{"ANALYSIS_POLICY_EPOCH_CHANGED", "urn:fixture:Row", `{}`, "DISCOVERY", 3, true},
		{"RIGHTS_CHANGED", "urn:fixture:Row", `{"classLookup":"sede"}`, "ROW_CLASSES", 3, false},
		{"POLICY_CHANGED", "urn:fixture:Row", `{}`, "DRAFT", 0, false},
		{"POLICY_CHANGED", "urn:fixture:Renew", `{}`, "ROW_CLASSES", 0, false},
		{"POLICY_CHANGED", "urn:fixture:Renew", `{}`, "ROW_CLASSES", 3, false},
		{"CATALOG_REVISION_UNAVAILABLE", "", `{}`, "BLOCKED", 3, false},
	} {
		row := analysis.TableRowClass{ClassRef: c.class}
		if c.class == "urn:fixture:Row" {
			row.State = "SELECT"
			row.Candidates = []analysis.TableClassCandidate{{ClassRef: c.class}}
		}
		interruptedClaim(t, ctx, s, id, time.Now())
		if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='BLOCKED',reason_code=$2,row_class=$3,row_work=$4::jsonb,pending=$5,due_at=null where analysis_id=$1`,
			id, c.reason, row, c.work, c.pending); err != nil {
			t.Fatal(err)
		}
		if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set due_at=$2 where analysis_id=$1`, id, due); err != nil {
			t.Fatal(err)
		}
		start, err := s.ReadBatchStart(ctx, scope, id, sum)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.MoveBatchEpoch(ctx, scope, sum, start, analysis.Digest(n)); err != nil {
			t.Fatal(c.reason, err)
		}
		var phase, reason string
		var at *time.Time
		if err = s.pool.QueryRow(ctx, `select phase,reason_code,due_at from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&phase, &reason, &at); err != nil {
			t.Fatal(err)
		}
		if phase != c.phase || (phase == "BLOCKED") != (reason == c.reason) || (at != nil) != (phase == "ROW_CLASSES" || phase == "DISCOVERY") || at != nil && at.Equal(due) != c.later {
			t.Fatal(c.reason, phase, reason, at)
		}
		if phase != "BLOCKED" {
			requireClearedClaim(t, ctx, s, id)
		}
	}
}

// Work whose mandate is over, opened later or already sent, does not cover the
// work that the person still has open on the same file.
func TestEpochPostgresExpiredWorkHidesNothing(t *testing.T) {
	ctx, s, scope, sum, id := epochFixture(t)
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	view, over := start.Mandate.BoundView(), analysis.Digest(uuid.NewString())
	startRef := uuid.NewString()
	view.Ref, view.AnalysisID, view.ExpiresAtMs = uuid.NewString(), over, time.Now().Add(-time.Minute).UnixMilli()
	raw, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{view, startRef})
	binding := base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	checkpoint, _ := json.Marshal(analysis.CSVRevision{Revision: 1, State: "IN_REVIEW", CommandKey: uuid.NewString(), Reading: &analysis.CSVReading{}})
	for _, copied := range []struct {
		table string
		patch map[string]any
	}{
		{"profile_analysis", map[string]any{"created_at": time.Now().Add(time.Hour)}},
		{"analysis_table_draft", map[string]any{"review_id": uuid.NewString()}},
		{"analysis_batch_mandate", map[string]any{"start_ref": startRef, "mandate_ref": view.Ref, "mandate_binding": binding}},
	} {
		copied.patch["analysis_id"] = over
		patch, _ := json.Marshal(copied.patch)
		if _, err = s.pool.Exec(ctx, `insert into ouf_mcp.`+copied.table+` select (jsonb_populate_record(null::ouf_mcp.`+copied.table+`,to_jsonb(x)||$2::jsonb)).* from ouf_mcp.`+copied.table+` x where analysis_id=$1`, id, patch); err != nil {
			t.Fatal(copied.table, err)
		}
	}
	for _, sent := range []bool{false, true} {
		if sent {
			if _, err = s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, over, uuid.NewString(), checkpoint); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := s.OpenTableAnalysis(ctx, scope, sum, start.Profile, start.Authority); err != nil || got != id {
			t.Fatal("open work hidden", sent, got == over, err)
		}
	}
	if _, err = s.pool.Exec(ctx, `delete from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if got, err := s.OpenTableAnalysis(ctx, scope, sum, start.Profile, start.Authority); err != nil || got != "" {
		t.Fatal("expired work offered", got, err)
	}
}

// The plan on the same file finds only work that this person can go on with.
func TestEpochPostgresFindsOpenWork(t *testing.T) {
	ctx, s, scope, sum, id := epochFixture(t)
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	find := func(scope analysis.Scope, p analysis.Profile, authority string) string {
		t.Helper()
		got, err := s.OpenTableAnalysis(ctx, scope, sum, p, authority)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := find(scope, start.Profile, start.Authority); got != id {
		t.Fatal("open work not found", got)
	}
	other, changed := scope, start.Profile
	other.Principal, changed.SchemaHash = "another-person", analysis.Digest("schema")
	if find(other, start.Profile, start.Authority) != "" || find(scope, changed, start.Authority) != "" || find(scope, start.Profile, analysis.Digest("other")) != "" {
		t.Fatal("somebody else's work, or another file")
	}
	raw, _ := json.Marshal(analysis.CSVRevision{Revision: 1, State: "IN_REVIEW", CommandKey: uuid.NewString(), Reading: &analysis.CSVReading{}})
	if _, err = s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, uuid.NewString(), raw); err != nil {
		t.Fatal(err)
	}
	for state, want := range map[string]string{"IN_REVIEW": id, "RUNNING": id, "VISIBLE": "", "REJECTED": "", "CANCELLED": ""} {
		if _, err = s.pool.Exec(ctx, `update ouf_mcp.csv_row_revision set checkpoint=jsonb_set(checkpoint,'{State}',to_jsonb($2::text)) where analysis_id=$1`, id, state); err != nil {
			t.Fatal(err)
		}
		if got := find(scope, start.Profile, start.Authority); got != want {
			t.Fatal(state, got)
		}
	}

	// Persist and reread the same draft across separate queue lookups.
	for _, tc := range []struct {
		state    string
		terminal bool
		want     string
	}{
		{"VISIBLE", false, id}, {"VISIBLE", true, ""}, {"DRAFT", false, id}, {"DRAFT", true, ""},
	} {
		if _, err = s.pool.Exec(ctx, `update ouf_mcp.csv_row_revision set checkpoint=checkpoint||jsonb_build_object('State',$2::text,'Continuation',jsonb_build_object('terminal',$3::boolean)) where analysis_id=$1`, id, tc.state, tc.terminal); err != nil {
			t.Fatal(err)
		}
		if got := find(scope, start.Profile, start.Authority); got != tc.want {
			t.Fatal(tc.state, tc.terminal, got)
		}
	}
}
