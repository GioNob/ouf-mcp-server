package postgres

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVTermsPostgresClassSearch(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	d, _, _, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	stale := d
	stale.Revision, stale.ConfirmedKey = d.Revision+1, []string{"other"}
	if err = s.SaveCSVKey(ctx, scope, sum, stale); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale key", err)
	}
	if d.ConfirmedKey != nil {
		t.Fatal(d.ConfirmedKey)
	}
	d.ConfirmedKey = []string{"id", "codice «a»"}
	if err = s.SaveCSVKey(ctx, scope, sum, d); err != nil {
		t.Fatal(err)
	}
	if saved, _, _, e := s.CSVSnapshot(ctx, scope, id, sum); e != nil || saved.Revision != d.Revision || !slices.Equal(saved.ConfirmedKey, d.ConfirmedKey) {
		t.Fatal(saved.ConfirmedKey, e)
	}
	// "There is no code" is an answer too, and a missing one is not.
	d.ConfirmedKey = nil
	if err = s.SaveCSVKey(ctx, scope, sum, d); err == nil {
		t.Fatal("no answer was saved as one")
	}
	d.ConfirmedKey = []string{}
	if err = s.SaveCSVKey(ctx, scope, sum, d); err != nil {
		t.Fatal(err)
	}
	if saved, _, _, e := s.CSVSnapshot(ctx, scope, id, sum); e != nil || saved.ConfirmedKey == nil || len(saved.ConfirmedKey) != 0 {
		t.Fatal(saved.ConfirmedKey, e)
	}
	j := analysis.CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", RowClass: "urn:old", Started: time.Now().UTC(), Serial: 1, Command: analysis.CSVCommand{CommandKey: uuid.NewString(), ExpectedRevision: d.Revision}}
	if err = s.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal(err)
	}
	pub := &analysis.PublishedMatch{SemanticID: "urn:prop", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	chosen := analysis.TableDisposition{Kind: "PUBLISHED", Publication: pub, Preferred: &analysis.TableCandidate{TermRef: pub.SemanticID, SubjectRef: j.RowClass, Path: []string{pub.SemanticID}, TableAssessment: analysis.TableAssessment{Verdict: "FIT"}}}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=case when ordinal=0 then $2::jsonb else '{"kind":"EXCLUDE","reason":"technical"}'::jsonb end where analysis_id=$1`, id, chosen); err != nil {
		t.Fatal(err)
	}
	choose := func(choice analysis.TableClassChoice, want string) {
		t.Helper()
		draft, e := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 0, 0)
		if e != nil {
			t.Fatal(e)
		}
		r, e := s.ApplyTableCommand(ctx, scope, id, "", sum, analysis.TableCommand{Key: uuid.NewString(), Action: "decide", Revision: draft.Revision, Choice: &choice}, time.Now())
		if e != nil || r.Phase != want {
			t.Fatal(r.Phase, e)
		}
	}
	choose(analysis.TableClassChoice{Action: "ABSTAIN", Reason: "nuova descrizione"}, "ROW_CLASSES")
	now := time.Now().Add(time.Second)
	job, e := s.ClaimTableWork(ctx, sum, now, 1)
	if e != nil || job.Phase != "ROW_CLASSES" || job.Columns[0].State.Intent != "nuova descrizione" {
		t.Fatal(job.Phase, e)
	}
	if e = s.BeginTableDispatch(ctx, job, strings.Repeat("c", 64), now); e != nil {
		t.Fatal(e)
	}
	cl := analysis.TableClassCandidate{ClassRef: "urn:new", Definition: json.RawMessage(`{"text":"Classe nuova"}`), Published: json.RawMessage("null")}
	result := analysis.TableWorkResult{Ordinal: -1, RowClass: &analysis.TableRowClass{Candidates: []analysis.TableClassCandidate{cl}}, State: job.Columns[0].State, CatalogHash: strings.TrimPrefix(d.Start.CSV.Pin.Catalog.Hash, "sha256:")}
	if e = s.FinishTableWork(ctx, job, []analysis.TableWorkResult{result}, now); e != nil {
		t.Fatal(e)
	}
	head, e := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 0, 0)
	if e != nil || head.Phase != "CLASS_CHOICE" || head.Terms == nil || head.Terms.Serial != j.Serial {
		t.Fatal("checkpoint", head.Phase, e)
	}
	if head.ConfirmedKey == nil || len(head.ConfirmedKey) != 0 {
		t.Fatal("the new class search lost the answer", head.ConfirmedKey)
	}
	if !slices.Equal(head.ConfirmedKey, d.ConfirmedKey) {
		t.Fatal("the class search lost the confirmed key", head.ConfirmedKey)
	}
	choose(analysis.TableClassChoice{Action: "SELECT", ClassRef: cl.ClassRef}, "DISCOVERY")
	job, e = s.ClaimTableWork(ctx, sum, time.Now().Add(time.Second), 3)
	if e != nil || len(job.Columns) != 1 || job.Columns[0].Ordinal != 0 {
		t.Fatal(e)
	}
	w := job.Columns[0].State
	if w.Stage != analysis.TableAssess || len(w.Options) != 1 || w.Options[0].Target == nil || w.Options[0].Target.SubjectRef != cl.ClassRef || w.Options[0].Publication == nil || analysis.Digest(w.Options[0].Publication) != analysis.Digest(pub) {
		t.Fatal("lost property")
	}
}

func TestCSVTermsPostgresBlockedSuccessor(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, false, false)
	d, _, _, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	rev := analysis.CSVRevision{Revision: 1, State: "BLOCKED", Serial: 3, OwnerVersion: 3, Delivery: analysis.CSVReceived, CommandKey: uuid.NewString(), BasisHash: "sha256:" + analysis.Digest(id), Started: time.Now().UTC(), Reading: &analysis.CSVReading{}}
	if _, err = s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, rev.CommandKey, rev); err != nil {
		t.Fatal(err)
	}
	next := analysis.CSVRevision{Revision: 2, State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, OwnerVersion: 4, CommandKey: uuid.NewString(), Started: rev.Started}
	if err = s.SaveCSV(ctx, scope, sum, d, &rev, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("skipped stale reconciliation", err)
	}
	stale := rev
	stale.Serial++
	stale.State, stale.OwnerVersion = "STALE", 4
	if err = s.SaveCSV(ctx, scope, sum, d, &rev, stale); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveCSV(ctx, scope, sum, d, &rev, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale writer", err)
	}
	if err = s.SaveCSV(ctx, scope, sum, d, &stale, next); err != nil {
		t.Fatal(err)
	}
}

func TestCSVTermsPostgresRefusalAndHistory(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, false, false)
	d, _, _, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	prev := analysis.CSVRevision{Revision: 1, Serial: 2, State: analysis.CSVRefused, Delivery: analysis.DeliveryRefused, Reasons: []string{"GROUP_OVERLAP"}, Reading: &analysis.CSVReading{}, OwnerVersion: 3, CommandKey: uuid.NewString(), Started: time.Now().UTC()}
	if _, err = s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, prev.CommandKey, prev); err != nil {
		t.Fatal(err)
	}
	fresh := prev
	fresh.OwnerVersion++
	fresh.Serial++
	if err = s.SaveCSV(ctx, scope, sum, d, &prev, fresh); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveCSV(ctx, scope, sum, d, &prev, fresh); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale writer", err)
	}
	key, batch := uuid.NewString(), uuid.NewString()
	j := analysis.CSVTerms{Stage: "READY", Serial: 7, Started: fresh.Started, OwnerVersion: 4, Command: analysis.CSVCommand{CommandKey: key}, History: map[string]analysis.CSVTermBatch{batch: {State: "EXPIRED", Version: analysis.Digest(batch), Items: []analysis.CSVTermUse{{RevisionID: uuid.NewString(), Outcome: "EXPIRED"}}}}}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, id, j); err != nil {
		t.Fatal(err)
	}
	// Only entering READY installs proofs. A wait there saves its clock.
	d.Terms = &j
	entry := j
	entry.Stage = "ASSESS"
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, id, entry); err != nil {
		t.Fatal(err)
	}
	entry.Stage, entry.Serial = "READY", 8
	if err = s.SaveCSVTerms(ctx, scope, sum, d, entry); !errors.Is(err, analysis.ErrProfile) {
		t.Fatal("READY without proofs", err)
	}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, id, j); err != nil {
		t.Fatal(err)
	}
	j.Serial, j.Attempts, j.Due = 8, 1, time.Now().UTC().Add(time.Minute)
	if err = s.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal("wait in READY", err)
	}
	if d, _, _, err = s.CSVSnapshot(ctx, scope, id, sum); err != nil || d.Terms.Stage != "READY" || !d.Terms.Due.Equal(j.Due.Truncate(time.Microsecond)) && !d.Terms.Due.Equal(j.Due) {
		t.Fatal("READY lost", err)
	}
	d.Terms = nil
	next := analysis.CSVRevision{Revision: 1, State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, OwnerVersion: 4, CommandKey: key, Started: fresh.Started, Attempts: 1}
	if err = s.SaveCSV(ctx, scope, sum, d, &fresh, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("missed newer journal", err)
	}
	d.Terms = &j
	if err = s.SaveCSV(ctx, scope, sum, d, &fresh, next); err != nil {
		t.Fatal(err)
	}
	d, _, head, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || d.Terms != nil || head == nil || head.Revision != 1 || head.TermHistory[batch].Version != j.History[batch].Version || len(head.TermHistory[batch].Items) != 1 {
		t.Fatal("history did not survive journal deletion", err)
	}
}

func TestCSVTermsPostgresClassRefusals(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	rev := analysis.CSVRevision{Revision: 1, State: "CHANGES_REQUESTED", Serial: 3, OwnerVersion: 3, Delivery: analysis.CSVReceived, CommandKey: uuid.NewString(), BasisHash: "sha256:" + analysis.Digest(id), Started: time.Now().UTC(), Reading: &analysis.CSVReading{}}
	if _, err := s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, rev.CommandKey, rev); err != nil {
		t.Fatal(err)
	}
	row := analysis.TableRowClass{ClassRef: "urn:old", State: "SELECT", Candidates: []analysis.TableClassCandidate{{ClassRef: "urn:old", Definition: json.RawMessage(`{"text":"Classe"}`), Published: json.RawMessage("null")}}}
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2,revision=5 where analysis_id=$1`, id, row); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=case when ordinal=1 then '{"kind":"EXCLUDE","reason":"scelta della persona"}'::jsonb else '{"kind":"OPEN"}'::jsonb end where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	read := func() analysis.TableDraft {
		t.Helper()
		d, err := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 8, 0)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	apply := func(key string, revision int64, choice analysis.TableClassChoice) (analysis.TableReceipt, error) {
		return s.ApplyTableCommand(ctx, scope, id, "", sum, analysis.TableCommand{Key: key, Action: "decide", Revision: revision, Choice: &choice}, time.Now())
	}
	before := read()
	if !before.CSVClassSearch() {
		t.Fatal("search refused after requested changes")
	}
	key := uuid.NewString()
	for _, tc := range []struct {
		choice analysis.TableClassChoice
		want   error
	}{
		{analysis.TableClassChoice{Action: "SELECT", ClassRef: "other"}, analysis.ErrCSVClassNotOffered},
		{analysis.TableClassChoice{Action: "ABSTAIN"}, analysis.ErrCSVClassReason},
		{analysis.TableClassChoice{Action: "ABSTAIN", Reason: " \t "}, analysis.ErrCSVClassReason},
		{analysis.TableClassChoice{Action: "ABSTAIN", Reason: strings.Repeat("è", 81)}, analysis.ErrCSVClassReason},
	} {
		if _, err := apply(key, before.Revision, tc.choice); !errors.Is(err, tc.want) || analysis.SafeError(err) != tc.want.Error() {
			t.Fatal(tc.choice, err)
		}
		if after := read(); analysis.Digest(after) != analysis.Digest(before) || after.Revision != before.Revision || after.CSVState != "CHANGES_REQUESTED" {
			t.Fatal("refusal changed the draft")
		}
	}
	search := analysis.TableClassChoice{Action: "ABSTAIN", Reason: strings.Repeat("è", 80)}
	if _, err := apply(key, before.Revision-1, search); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("old revision", err)
	}
	// The refused commands did not consume the key.
	first, err := apply(key, before.Revision, search)
	if err != nil || first.Phase != "ROW_CLASSES" || first.Revision != before.Revision+1 {
		t.Fatal(first, err)
	}
	if again, err := apply(key, before.Revision, search); err != nil || analysis.Digest(again) != analysis.Digest(first) || read().Revision != first.Revision {
		t.Fatal("replay", again, err)
	}
	if _, err = apply(key, before.Revision, analysis.TableClassChoice{Action: "ABSTAIN", Reason: "altro"}); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal("key reuse", err)
	}
	if _, err = apply(uuid.NewString(), first.Revision, search); !errors.Is(err, analysis.ErrConflict) || read().CSVClassSearch() {
		t.Fatal("concurrent search", err)
	}
	now := time.Now().Add(time.Second)
	job, err := s.ClaimTableWork(ctx, sum, now, 1)
	if err != nil || job.Phase != "ROW_CLASSES" {
		t.Fatal(job.Phase, err)
	}
	if err = s.BeginTableDispatch(ctx, job, strings.Repeat("c", 64), now); err != nil {
		t.Fatal(err)
	}
	empty := analysis.TableWorkResult{Ordinal: -1, RowClass: &analysis.TableRowClass{}, State: job.Columns[0].State, CatalogHash: before.CatalogHash}
	if err = s.FinishTableWork(ctx, job, []analysis.TableWorkResult{empty}, now); err != nil {
		t.Fatal(err)
	}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=jsonb_set(row_class,'{hint}',row_work->'intent') where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	// The missing class may have been added since: the draft cannot know.
	after := read()
	if _, err = apply(uuid.NewString(), after.Revision, search); err != nil || read().Phase != "ROW_CLASSES" {
		t.Fatal("same words refused on a catalog that may have changed", err)
	}
	if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DRAFT',due_at=null,pending=0,row_class=jsonb_build_object('hint',row_work->'intent','hintExact',true,'candidates','[]'::jsonb) where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	after = read()
	if _, err = apply(uuid.NewString(), after.Revision, analysis.TableClassChoice{Action: "ABSTAIN", Reason: "  " + strings.ToUpper(search.Reason)}); after.RowClass.Hint != search.Reason || !errors.Is(err, analysis.ErrCSVClassRepeated) || read().Revision != after.Revision {
		t.Fatal("repeated search", after.RowClass.Hint, err)
	}
	if after.Phase != "DRAFT" || !after.CSVClassSearch() || after.Items[0].Disposition.Kind != "OPEN" || after.Items[1].Disposition.Kind != "EXCLUDE" || after.Items[1].Disposition.Reason != "scelta della persona" {
		t.Fatal("lost the exclusion after an empty search", after.Phase, after.Items)
	}
	// Without missing terms the generic answer stays as it was.
	lookup := analysis.TableClassChoice{Action: "SELECT", ClassRef: "urn:other"}
	t.Setenv(manifest.CSVMissingTermsSetting, "false")
	if _, err = apply(uuid.NewString(), after.Revision, lookup); !errors.Is(err, analysis.ErrInvalid) {
		t.Fatal(err)
	}
	// SELECT with an unoffered IRI requests verification before selection.
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	if _, err = apply(uuid.NewString(), after.Revision, lookup); err != nil {
		t.Fatal(err)
	}
	queued := read()
	if queued.Phase != "ROW_CLASSES" || queued.Revision != after.Revision+1 || queued.RowClass.ClassRef != "" {
		t.Fatal("expected verification without selection", queued.Phase, queued.Revision, queued.RowClass.ClassRef)
	}
	var ref string
	if err = s.pool.QueryRow(ctx, `select row_work->>'classLookup' from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&ref); err != nil || ref != lookup.ClassRef {
		t.Fatal("missing class lookup", ref, err)
	}
}

// The saved check keeps its format: the column tells successes from failures.
func TestCSVTermsPostgresCatalogCheckFailures(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	now := time.Now().UTC().Truncate(time.Microsecond)
	state := analysis.TableWorkState{Stage: analysis.TableAssess, Attempts: 10, Started: now.Add(-time.Hour)}
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$2,due_at=$3,disposition='{"kind":"OPEN"}' where analysis_id=$1`, id, state, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DISCOVERY',due_at=$2,pending=(select count(*) from ouf_mcp.analysis_table_item where analysis_id=$1) where analysis_id=$1`, id, now); err != nil {
		t.Fatal(err)
	}
	job, err := s.ClaimTableWork(ctx, sum, now.Add(time.Second), 1)
	if err != nil || len(job.Columns) != 1 || job.Columns[0].State.Attempts != 10 {
		t.Fatal(job.Columns, err)
	}
	if err = s.BeginTableDispatch(ctx, job, strings.Repeat("c", 64), now); err != nil {
		t.Fatal(err)
	}
	result := analysis.TableWorkResult{Ordinal: job.Columns[0].Ordinal, State: state, Due: now, CheckCatalog: true}
	if err = s.FinishTableWork(ctx, job, []analysis.TableWorkResult{result}, now); err != nil {
		t.Fatal(err)
	}
	for failures := range 3 {
		d, err := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 8, 0)
		if err != nil || d.Reason != analysis.CSVCheckCatalog || d.CatalogCheck == nil || d.CatalogCheck.Prior != 10 || d.CatalogCheck.Attempts != 10+failures {
			t.Fatal(failures, d.Reason, d.CatalogCheck, err)
		}
		if failures == 0 && !d.Due.Equal(now) {
			t.Fatal("delayed check", d.Due)
		}
		d.CatalogCheck.Attempts++
		d.Due = now.Add(time.Minute)
		if err = s.SaveCSVCatalogCheck(ctx, scope, sum, d, nil); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCSVTermsPostgresRefusedCandidate(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, mode := range []string{"column", "class", "class during a change"} {
		class, change := mode != "column", mode == "class during a change"
		refusal := &analysis.OwnerRefusal{Status: 409, Code: "OWNER_REQUEST_FAILED"}
		ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
		now := time.Now().UTC().Truncate(time.Microsecond)
		state := analysis.TableWorkState{Stage: analysis.TableAssess, Attempts: 10, Started: now.Add(-time.Hour), Options: []analysis.TableWorkOption{{TermRef: "urn:a", RequestID: uuid.NewString(), CandidateID: uuid.NewString()}}}
		for query, args := range map[string][]any{
			`update ouf_mcp.analysis_table_item set work=$2,due_at=$3,disposition='{"kind":"OPEN"}' where analysis_id=$1 and ordinal=0`:                  {id, state, now},
			`update ouf_mcp.analysis_table_draft set phase='DISCOVERY',due_at=$2,pending=1 where analysis_id=$1`:                                         {id, now},
			`update ouf_mcp.analysis_table_item set disposition='{"kind":"EXCLUDE","reason":"scelta della persona"}' where analysis_id=$1 and ordinal=1`: {id},
		} {
			if _, err := s.pool.Exec(ctx, query, args...); err != nil {
				t.Fatal(err)
			}
		}
		job, err := s.ClaimTableWork(ctx, sum, now.Add(time.Second), 1)
		if err != nil || len(job.Columns) != 1 {
			t.Fatal(job.Columns, err)
		}
		if err = s.BeginTableDispatch(ctx, job, strings.Repeat("c", 64), now); err != nil {
			t.Fatal(err)
		}
		if err = s.FinishTableWork(ctx, job, []analysis.TableWorkResult{{Ordinal: job.Columns[0].Ordinal, State: state, Due: now, CheckCatalog: true, Refusal: refusal}}, now); err != nil {
			t.Fatal(err)
		}
		if class {
			if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_work=jsonb_set(jsonb_set(row_work,'{catalogCheck,Ordinal}','-1'),'{attempts}','4') where analysis_id=$1`, id); err != nil {
				t.Fatal(err)
			}
		}
		if change {
			// The person searches for another class after a refusal in THS.
			if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms='{"Stage":"CHANGE"}' where analysis_id=$1`, id); err != nil {
				t.Fatal(err)
			}
			if _, err = s.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition='{"kind":"CANDIDATE","preferred":{"termRef":"urn:chosen"}}' where analysis_id=$1 and ordinal=0`, id); err != nil {
				t.Fatal(err)
			}
		}
		read := func() analysis.TableDraft {
			d, e := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 8, 0)
			if e != nil {
				t.Fatal(e)
			}
			return d
		}
		d := read()
		if d.CatalogCheck == nil || d.CatalogCheck.Refusal == nil {
			t.Fatal(mode, "the refusal is lost", d.CatalogCheck)
		}
		// A new attempt of the check keeps the refusal too.
		d.CatalogCheck.Attempts++
		d.Due = now
		if err = s.SaveCSVCatalogCheck(ctx, scope, sum, d, nil); err != nil {
			t.Fatal(err)
		}
		d = read()
		before := d.Revision
		if want := map[bool]int{false: 10, true: 4}[class]; d.CatalogCheck == nil || (d.CatalogCheck.Ordinal < 0) != class || d.CatalogCheck.Prior != want {
			t.Fatal(mode, "wrong saved count", d.CatalogCheck)
		}
		d.Phase, d.Reason, d.Due = "DISCOVERY", "", now
		if err = s.SaveCSVCatalogCheck(ctx, scope, sum, d, nil); err != nil {
			t.Fatal(err)
		}
		d = read()
		if d.Phase != "DRAFT" || d.Reason != "" || d.CatalogCheck != nil || d.Revision != before+1 {
			t.Fatal(class, d.Phase, d.Reason, d.CatalogCheck)
		}
		if class {
			if d.RowClass.Reason != analysis.CSVCandidateRefused || d.RowClass.ClassRef != "" || !d.CSVClassSearch() {
				t.Fatalf("no class exit %+v", d.RowClass)
			}
			if d.RowClass.Refusal == nil || *d.RowClass.Refusal != *refusal || d.RowClass.Repeated("lo stesso nome") {
				t.Fatalf("%s: the refusal is lost %+v", mode, d.RowClass)
			}
			if chosen := d.Items[0].Disposition; change && (chosen.Kind != "CANDIDATE" || chosen.Preferred == nil || chosen.Preferred.TermRef != "urn:chosen") || !change && (chosen.Kind != "OPEN" || chosen.ReasonCode != "ROW_CLASS_REQUIRED") {
				t.Fatalf("%s: %+v", mode, chosen)
			}
		} else if d.Items[0].Disposition.Kind != "OPEN" || d.Items[0].Disposition.ReasonCode != analysis.CSVCandidateRefused {
			t.Fatalf("no column exit %+v", d.Items[0].Disposition)
		}
		if d.Items[1].Disposition.Kind != "EXCLUDE" {
			t.Fatal("lost another decision")
		}
	}
}

func TestCSVPostgresRefusesLocalTerm(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	read := func() analysis.TableDraft {
		d, e := s.ReadTableDraft(ctx, scope, id, "", sum, -1, 8, 0)
		if e != nil {
			t.Fatal(e)
		}
		return d
	}
	before, key := read(), uuid.NewString()
	apply := func(c analysis.TableChange) error {
		c.Ordinal = new(int)
		_, err := s.ApplyTableCommand(ctx, scope, id, "", sum, analysis.TableCommand{Key: key, Action: "decide", Revision: before.Revision, Changes: []analysis.TableChange{c}}, time.Now())
		return err
	}
	err := apply(analysis.TableChange{Action: "PROPOSE", Reason: "nuovo", Proposal: json.RawMessage(`{"label":"nuovo"}`)})
	if !errors.Is(err, analysis.ErrCSVLocalTerm) || analysis.Digest(read()) != analysis.Digest(before) {
		t.Fatal("proposal without an approval path", err)
	}
	if err = apply(analysis.TableChange{Action: "EXCLUDE", Reason: "non serve"}); err != nil {
		t.Fatal("the refusal consumed the key", err)
	}
}

// A stopped proposal starts again from PostgreSQL only as it was confirmed.
func TestCSVPostgresResumesStoppedProposal(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	prev := analysis.CSVRevision{Revision: 1, Serial: 5, State: "HELD", StoppedAt: "VERIFYING", Reasons: []string{orchestration.AttemptBudgetCode}, Delivery: analysis.CSVReceived, Reading: &analysis.CSVReading{Grain: "Riga"}, DraftRevision: 2, OwnerVersion: 3, CommandKey: uuid.NewString(), Started: time.Now().UTC().Truncate(time.Microsecond)}
	if _, err := s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, prev.CommandKey, prev); err != nil {
		t.Fatal(err)
	}
	d, _, head, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || head == nil || head.RecoveryKey() == "" {
		t.Fatal("no way out after a restart", err)
	}
	next := *head
	next.State, next.StoppedAt, next.Reasons = "VERIFYING", "", nil
	next.Serial++
	next.Recoveries = []analysis.CSVTermRecovery{{DecisionRef: uuid.NewString(), Actor: "persona", Started: prev.Started, Deadline: prev.Started.Add(time.Hour)}}
	if err = s.SaveCSV(ctx, scope, sum, d, head, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("resumed without the confirmed key", err)
	}
	next.Recoveries[0].DecisionRef = head.RecoveryKey()
	if err = s.SaveCSV(ctx, scope, sum, d, head, next); err != nil {
		t.Fatal(err)
	}
	if _, _, head, err = s.CSVSnapshot(ctx, scope, id, sum); err != nil || head.State != "VERIFYING" || len(head.Recoveries) != 1 || head.CommandKey != prev.CommandKey {
		t.Fatal("resume lost", err)
	}
}

// The search of the key has ended and the process stops before the plan is
// proposed. Only PostgreSQL remembers the plan, and every new process finds it
// until its journal is saved or its last answer is told.
func TestCSVPostgresKeyPlanSurvivesARestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, first, scope, sum, id, _, _, _ := csvDraftFixture(t, false, true)
	read := func() (*Store, analysis.TableDraft, *analysis.CSVCommand) {
		t.Helper()
		s := &Store{pool: first.pool}
		d, _, _, err := s.CSVSnapshot(ctx, scope, id, sum)
		if err != nil {
			t.Fatal(err)
		}
		return s, d, analysis.Coordinator{Store: s}.ResumeCSVPlan(d)
	}
	key := uuid.NewString()
	wait := func() {
		t.Helper()
		s, d, _ := read()
		raw, _ := json.Marshal(map[string]any{"Stage": 8, "Plan": map[string]any{"Received": "a", "Intent": "b", "Columns": []int{0}, "Revision": d.Revision + 1,
			"Command": map[string]any{"analysisId": id, "rowAction": "PROPOSE", "commandKey": key, "expectedRevision": d.Revision, "csvPlan": map[string]any{"grain": "Una riga", "key": []string{"id"}, "reason": "Codice"}}}})
		p := &analysis.CSVPipeline{}
		if err := json.Unmarshal(raw, p); err != nil {
			t.Fatal(err)
		}
		d.RowClass.Pipeline = p
		if err := s.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
			t.Fatal(err)
		}
	}
	wait()
	for range 3 { // Each time the process stops with the command in its hands.
		if _, d, cmd := read(); cmd == nil || cmd.CommandKey != key || cmd.ExpectedRevision != d.Revision || !slices.Equal(cmd.Reading.Key, []string{"id"}) {
			t.Fatal("the plan is lost", cmd)
		}
	}
	s, d, cmd := read()
	j := analysis.CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", RowClass: d.RowClass.ClassRef, Started: time.Now().UTC(), Serial: 1, Intent: "b", Command: *cmd}
	stale := d
	stale.Revision++
	if err := s.SaveCSVTerms(ctx, scope, sum, stale, j); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal(err)
	}
	if _, _, cmd = read(); cmd == nil {
		t.Fatal("a journal that was not saved took the plan")
	}
	if err := s.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal(err)
	}
	if _, saved, cmd := read(); cmd != nil || saved.Terms == nil || saved.Terms.Command.CommandKey != key || saved.RowClass.Pipeline == nil || saved.RowClass.Pipeline.Plan != nil {
		t.Fatal("the plan and its journal are not one step", cmd)
	}
	// A later step of an old journal is not the plan that waits.
	wait()
	s, d, _ = read()
	next := *d.Terms
	next.Serial++
	if err := s.SaveCSVTerms(ctx, scope, sum, d, next); err != nil {
		t.Fatal(err)
	}
	if _, _, cmd = read(); cmd == nil {
		t.Fatal("the journal of an earlier plan took the new one")
	}
	// The last answer was told: the draft is free, with the same revision. Only
	// the reader of this very plan can say so.
	s, d, _ = read()
	plan := analysis.CSVPlanRef{AnalysisID: id, CommandKey: key, Revision: d.Revision}
	before, other := plan, plan
	before.Revision--
	other.CommandKey = uuid.NewString()
	for _, late := range []analysis.CSVPlanRef{before, other} {
		if err := s.DropCSVPlan(ctx, scope, sum, late); err != nil {
			t.Fatal(err)
		}
		if _, _, cmd = read(); cmd == nil {
			t.Fatal("dropped by a late reader", late)
		}
	}
	if err := s.DropCSVPlan(ctx, scope, sum, plan); err != nil {
		t.Fatal(err)
	}
	if _, saved, cmd := read(); cmd != nil || saved.Revision != d.Revision || saved.RowClass.Pipeline == nil || saved.Terms == nil {
		t.Fatal("not dropped", cmd)
	}

	// Confirming numbering and replacing the waiting command share the
	// same fence, even if a stale reader holds the current draft revision.
	wait()
	s, d, cmd = read()
	old := analysis.CSVPlanRef{AnalysisID: id, CommandKey: cmd.CommandKey, Revision: d.Revision}
	replacement := d.RowClass.Pipeline.Plan
	replacement.Command.Reading.Key = nil
	replacement.Command.Reading.RowNumbers = true
	replacement.Command.ExpectedRevision = d.Revision
	replacement.Command.CommandKey = replacement.Command.NoCodeConfirmation()
	replacement.Revision = d.Revision + 1
	d.CSVReplacement = &analysis.CSVPlanReplacement{Before: old, ConfirmedKey: []string{}}
	for _, change := range []func(*analysis.CSVPlanRef){
		func(p *analysis.CSVPlanRef) { p.AnalysisID = uuid.NewString() },
		func(p *analysis.CSVPlanRef) { p.CommandKey = uuid.NewString() },
		func(p *analysis.CSVPlanRef) { p.Revision-- },
	} {
		d.CSVReplacement.Before = old
		change(&d.CSVReplacement.Before)
		if err := s.SaveCSVMeanings(ctx, scope, sum, d, nil); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("stale replacement", err)
		}
		if _, saved, prior := read(); prior == nil || prior.CommandKey != old.CommandKey || saved.Revision != old.Revision || saved.ConfirmedKey != nil {
			t.Fatal("partial replacement", prior, saved.ConfirmedKey)
		}
	}
	d.CSVReplacement.Before = old
	if err := s.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
		t.Fatal(err)
	}
	if _, saved, next := read(); next == nil || next.CommandKey != replacement.Command.CommandKey || !next.Reading.RowNumbers || saved.Revision != old.Revision+1 || saved.ConfirmedKey == nil || len(saved.ConfirmedKey) != 0 {
		t.Fatal("missing replacement or confirmation", next, saved.ConfirmedKey)
	}
}

func TestCSVPostgresCountedKey(t *testing.T) {
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	// Give the isolated two-row fixture a repeated value.
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv,source,observed,columns,sigla,distinctCount}','1'::jsonb) where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	read := func() (analysis.TableDraft, string) {
		t.Helper()
		d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
		if err != nil {
			t.Fatal(err)
		}
		items := []analysis.TableItem{{Name: "sigla"}}
		d.ProjectKeyCounts(items)
		c := items[0].KeyCounts
		if c == nil || c.Rows != 2 || c.Distinct != 1 || c.ConfirmationCommandKey == "" {
			t.Fatal("missing counts or choice", c)
		}
		return d, c.ConfirmationCommandKey
	}
	d, key := read()
	if d.ConfirmedKey != nil {
		t.Fatal("reading counts confirmed a key")
	}
	cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: d.Revision, CommandKey: key, Reading: analysis.CSVReading{Key: []string{"sigla"}}}
	if err := store.SaveCSVTerms(ctx, scope, sum, d, analysis.CSVTerms{Stage: "CHANGE", Serial: 1, Started: time.Now().UTC(), Command: cmd}); err != nil {
		t.Fatal(err)
	}
	saved, again := read()
	if key != again || saved.Terms == nil || saved.Terms.Command.CommandKey != key || !slices.Equal(saved.Terms.Command.Reading.Key, cmd.Reading.Key) {
		t.Fatal("lost counted choice across snapshot")
	}
}
