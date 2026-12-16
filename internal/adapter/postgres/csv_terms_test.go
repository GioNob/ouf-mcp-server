package postgres

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestCSVTermsPostgresClassSearch(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
	d, _, _, err := s.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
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
	next := analysis.CSVRevision{Revision: 1, State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, OwnerVersion: 4, CommandKey: key, Started: fresh.Started}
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
