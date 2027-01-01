package postgres

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestCSVPostgresColumnRefusal(t *testing.T) {
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	exec := func(query string) {
		t.Helper()
		if _, err := store.pool.Exec(ctx, query, id); err != nil {
			t.Fatal(err)
		}
	}
	exec(`update ouf_mcp.analysis_table_item set due_at=case when ordinal=1 then clock_timestamp() - interval '1 minute' end,
	disposition=case when ordinal=0 then '{"kind":"EXCLUDE","reason":"Scelta"}'::jsonb else disposition end where analysis_id=$1`)
	exec(`update ouf_mcp.analysis_table_draft set phase='DISCOVERY',pending=1,due_at=clock_timestamp() - interval '1 minute' where analysis_id=$1`)
	if _, err := store.pool.Exec(ctx, "update ouf_mcp.analysis_table_item set work=$2 where analysis_id=$1 and ordinal=1", id, analysis.TableWorkState{Stage: analysis.TableAssess}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	job, err := store.ClaimTableWork(ctx, sum, now, 1)
	if err != nil || len(job.Columns) != 1 || job.Columns[0].Ordinal != 1 || job.Start.ID != id || job.Lease.Sub(now) <= 55*time.Second {
		t.Fatal("claim", err)
	}
	state := analysis.TableWorkState{Stage: analysis.TableAssess, Attempts: 3, AssessmentPending: true}
	out := []analysis.TableWorkResult{analysis.RefuseCSVCandidate(job.Start.CSV, 1, state, now)}
	if err = store.FinishTableWork(ctx, job, out, now); err != nil {
		t.Fatal(err)
	}
	if err = store.FinishTableWork(ctx, job, out, now); !errors.Is(err, analysis.ErrFenced) {
		t.Fatal("late worker", err)
	}
	d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || d.Phase != "DRAFT" || d.Start.Mandate.State != "ACTIVE" || len(items) < 2 || items[0].Disposition.Kind != "EXCLUDE" || items[1].Disposition.ReasonCode != analysis.CSVCandidateRefused || items[1].Search.Attempts != 3 {
		t.Fatal("lost correction", err)
	}
	exec(`update ouf_mcp.analysis_table_draft set phase='BLOCKED',reason_code='ANALYSIS_ARGUMENTS_INVALID' where analysis_id=$1`)
	start, err := store.ReadBatchStart(ctx, scope, id, sum)
	if err != nil || start.TableBlock != "ANALYSIS_ARGUMENTS_INVALID" {
		t.Fatal("lost stop reason", err)
	}
}

func TestCSVPostgresMeaningReviewRestart(t *testing.T) { testCSVReviewRestart(t, false, false) }
func TestCSVPostgresTargetFence(t *testing.T)          { testCSVReviewRestart(t, true, false) }
func TestCSVPostgresLiveDeliveryFence(t *testing.T)    { testCSVReviewRestart(t, false, true) }
func testCSVReviewRestart(t *testing.T, targets, live bool) {
	ctx, store, scope, sum, id, model, binding, _ := csvDraftFixture(t, false, true)
	binding.MeaningReview = true
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || !d.Start.CSV.ReviewMeanings() {
		t.Fatal("opening mode", err)
	}
	d.RowClass.ClassRef = model.Plan.Roots["record"]
	d.CatalogHash = binding.Pin.Catalog.Hash[len("sha256:"):]
	var items []analysis.TableReviewItem
	for i, l := range model.Plan.Leaves {
		p := &analysis.PublishedMatch{SemanticID: l.Target["propertyIri"].(string), RevisionID: uuid.NewString(), PublicationSetID: model.Catalog.PublicationSetID, SemanticVersion: "1"}
		v := analysis.TableDisposition{Kind: "PUBLISHED", Publication: p, ReasonCode: analysis.CSVMeaningChosen, Reason: "Proposta.", MeaningOptions: []analysis.CSVMeaningOption{{TermRef: p.SemanticID, CSVMeaningText: analysis.CSVMeaningText{Label: l.Field}}}}
		items = append(items, analysis.TableReviewItem{Ordinal: i, Name: l.Field, Disposition: v})
	}
	r, err := analysis.BuildCSV(d, items, analysis.CSVReading{Grain: model.Plan.Grain, Key: []string{items[0].Name}, Reason: "Chiave."}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.State, r.Delivery, r.CommandKey, r.Started = analysis.CSVPrepared, analysis.DeliveryPrepared, uuid.NewString(), time.Now().UTC()
	if err = store.SaveCSV(ctx, scope, sum, d, nil, r); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "false")
	d, _, head, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || !d.Start.CSV.ReviewMeanings() || head == nil || head.MeaningOffersHash != r.MeaningOffersHash || head.MeaningReview.Confirmed != 0 || head.MeaningOffers.Columns[1].Options[0].OptionID != r.MeaningOffers.Columns[1].Options[0].OptionID {
		t.Fatal("lost offer", err)
	}
	next := *head
	next.State, next.Delivery, next.Serial, next.Dispatches = analysis.CSVUncertain, analysis.DeliveryUncertain, 1, 1
	bad := next
	bad.MeaningOffersHash = "changed"
	if err = store.SaveCSV(ctx, scope, sum, d, head, bad); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("invalid digest", err)
	}
	if err = store.SaveCSV(ctx, scope, sum, d, head, next); err != nil {
		t.Fatal("jsonb checkpoint", err)
	}
	if err = store.SaveCSV(ctx, scope, sum, d, head, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale worker", err)
	}

	received := next
	received.State, received.Delivery = "VERIFYING", analysis.CSVReceived
	received.Serial++
	received.OwnerVersion++
	if err = store.SaveCSV(ctx, scope, sum, d, &next, received); err != nil {
		t.Fatal("received", err)
	}
	for revision := int64(2); revision <= 3; revision++ {
		head, err = store.CSVHead(ctx, scope, id)
		if err != nil || head == nil || head.Revision != revision-1 {
			t.Fatal("resume", err)
		}
		advanced := *head
		advanced.Serial++
		advanced.OwnerVersion++
		advanced.Revision = revision
		if head.Meaning == nil {
			if err = json.Unmarshal([]byte("{}"), &advanced.Meaning); err != nil {
				t.Fatal(err)
			}
			advanced.Meaning.OriginRevision = head.Revision
			advanced.Meaning.OriginBasisHash = head.BasisHash
			advanced.Meaning.OriginBasis = head.Basis
		}
		var doc map[string]any
		if err = json.Unmarshal(advanced.Meaning.OriginBasis, &doc); err != nil {
			t.Fatal(err)
		}
		// This fixture has only integer numbers and ASCII member names.
		doc["revision"] = revision
		advanced.Basis, _ = json.Marshal(doc)
		advanced.BasisHash = "sha256:" + analysis.Digest(doc)
		bad := advanced
		doc["tenant"] = "changed"
		bad.Basis, _ = json.Marshal(doc)
		bad.BasisHash = "sha256:" + analysis.Digest(doc)
		if err = store.SaveCSV(ctx, scope, sum, d, head, bad); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("altered refresh", err)
		}
		if err = store.SaveCSV(ctx, scope, sum, d, head, advanced); err != nil {
			t.Fatal("refresh", revision, err)
		}
		if err = store.SaveCSV(ctx, scope, sum, d, head, advanced); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("lost save response", err)
		}
	}
	head, err = store.CSVHead(ctx, scope, id)
	if err != nil || head == nil || head.Revision != 3 || head.Meaning == nil || head.Meaning.OriginBasisHash != r.BasisHash || head.Meaning.Columns != nil {
		t.Fatal("refresh restart", err)
	}

	if live {
		pass := *head
		pass.State, pass.Receipt = "PASS", uuid.NewString()
		pass.Serial++
		pass.OwnerVersion++
		if err = store.SaveCSV(ctx, scope, sum, d, head, pass); err != nil {
			t.Fatal(err)
		}
		card := pass
		card.State = "IN_REVIEW"
		card.Serial++
		card.OwnerVersion++
		if err = store.SaveCSV(ctx, scope, sum, d, &pass, card); err != nil {
			t.Fatal(err)
		}
		card.ReviewEnd = time.Now().Add(time.Hour)
		var p analysis.CSVPipeline
		if err = json.Unmarshal([]byte(`{"Stage":8,"Columns":{"1":{"Stage":8,"Live":{"Attempts":177,"Stage":"DONE","V2":{"State":"NO_MATCH","Delivery":{"Phase":"RECONCILE_REQUIRED","RequestHash":"original"}}}}}}`), &p); err != nil {
			t.Fatal(err)
		}
		p.Version, p.Root = binding.Pin.SearchVersion(), d.RowClass.ClassRef
		d.RowClass.Pipeline = &p
		if _, err = store.pool.Exec(ctx, "update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1", id, d.RowClass); err != nil {
			t.Fatal(err)
		}
		p.LiveSerial++
		if err = store.SaveCSVLive(ctx, scope, sum, d, &card, nil); err != nil {
			t.Fatal(err)
		}
		if err = store.SaveCSVLive(ctx, scope, sum, d, &card, nil); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("late worker", err)
		}
		saved, _, r, e := store.CSVSnapshot(ctx, scope, id, sum)
		if e != nil || r.Serial != card.Serial || saved.Revision != d.Revision || saved.RowClass.Pipeline.Columns[1].Live.V2.Delivery.RequestHash != "original" {
			t.Fatal("outbox restart", e)
		}
		t.Run("Reclassification", func(t *testing.T) {
			// A later generation and its original deadline share the same CAS
			// as the incident and the retired delivery. A late save must lose.
			pipeline := saved.RowClass.Pipeline
			if err := json.Unmarshal([]byte(`{
				"Columns":{"1":{"Stage":8,"Live":{"Attempts":178,"Stage":"WAIT_CLASSIFICATION","V2":{
					"State":"WAIT_CLASSIFICATION","RefreshRelease":true,"SearchAfter":"2030-01-03T06:00:00Z",
					"History":[{"Sequence":4,"Reason":"DISCOVERY_RELEASE_CHANGED","RequestHash":"original","Phase":"REJECTED"}]}}}},
				"LiveIncidents":{"PROVIDER:catalog-a":{"ID":"same","Failures":177,"Affected":1,"Since":"2030-01-02T00:00:00Z","Due":"2030-01-03T06:00:00Z"}}
			}`), pipeline); err != nil {
				t.Fatal(err)
			}
			pipeline.LiveSerial++
			if err := store.SaveCSVLive(ctx, scope, sum, saved, &card, nil); err != nil {
				t.Fatal("new generation", err)
			}
			p.LiveSerial++
			if err := store.SaveCSVLive(ctx, scope, sum, d, &card, nil); !errors.Is(err, analysis.ErrConflict) {
				t.Fatal("old result replaced generation", err)
			}
			reloaded, _, review, err := store.CSVSnapshot(ctx, scope, id, sum)
			if err != nil || review.Serial != card.Serial || reloaded.Revision != d.Revision {
				t.Fatal("review changed", err)
			}
			restart := reloaded.RowClass.Pipeline
			incident := restart.LiveIncidents["PROVIDER:catalog-a"]
			search := restart.Columns[1].Live
			v := search.V2
			if incident.ID != "same" || incident.Failures != 177 || incident.Due.Sub(incident.Since) != 30*time.Hour || !incident.Due.Equal(v.SearchAfter) || search.Attempts != 178 || !v.RefreshRelease || v.Delivery != nil || len(v.History) != 1 || v.History[0].RequestHash != "original" || v.History[0].Reason != "DISCOVERY_RELEASE_CHANGED" {
				t.Fatal("lost history or incident")
			}
		})
		p.LiveSerial++
		card.Receipt = uuid.NewString()
		if err = store.SaveCSVLive(ctx, scope, sum, d, &card, nil); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("wrong receipt", err)
		}
		return
	}
	if targets {
		pass := *head
		pass.State, pass.Receipt = "PASS", uuid.NewString()
		pass.Serial++
		pass.OwnerVersion++
		if err = store.SaveCSV(ctx, scope, sum, d, head, pass); err != nil {
			t.Fatal(err)
		}
		key := uuid.NewString()
		request := map[string]any{"contract": "ouf.csv.meaning-targets.v1", "requestId": key, "originRevision": pass.Revision, "originBasisHash": pass.BasisHash[len("sha256:"):], "publicationSetId": binding.Pin.Catalog.PublicationSetID, "columns": []map[string]any{{"ordinal": 1, "semanticId": "urn:test:posti", "semanticVersion": "1", "revisionId": uuid.NewString()}}}
		body, _ := json.Marshal(request)
		pending := pass
		pending.State = "CHANGES_REQUESTED"
		pending.Serial++
		pending.OwnerVersion++
		if json.Unmarshal(body, &pending.MeaningTargets) != nil {
			t.Fatal("target")
		}
		if err = store.SaveCSV(ctx, scope, sum, d, &pass, pending); err != nil {
			t.Fatal(err)
		}
		saved, e := store.CSVHead(ctx, scope, id)
		if e != nil || saved.MeaningTargets == nil || saved.MeaningTargets.RequestID != key {
			t.Fatal("lost request", e)
		}
		if e = store.SaveCSV(ctx, scope, sum, d, &pass, pending); !errors.Is(e, analysis.ErrConflict) {
			t.Fatal("stale worker", e)
		}
		attempted := r
		attempted.Revision, attempted.OwnerVersion, attempted.CommandKey, attempted.RefreshedBy = saved.NextRevision(), saved.OwnerVersion, key, key
		if e = store.SaveCSV(ctx, scope, sum, d, saved, attempted); !errors.Is(e, analysis.ErrConflict) {
			t.Fatal("unproved proposal", e)
		}
		now := time.Now().UTC()
		// The queue is shared: park the practices left open by the other tests.
		claim := func(at time.Time) (analysis.CSVTargetWake, error) {
			for {
				q, e := store.ClaimCSVTarget(ctx, at)
				if e != nil || q.AnalysisID == "" || q.AnalysisID == id {
					return q, e
				}
				if e = store.FinishCSVTarget(ctx, q, at.Add(24*time.Hour)); e != nil {
					return q, e
				}
			}
		}
		wake, e := claim(now)
		if e != nil || wake.AnalysisID != id || wake.PracticeRef != binding.Pin.PracticeRef || wake.RequestID != key || wake.Serial != saved.Serial {
			t.Fatal("risveglio della pratica", e)
		}
		if duplicate, e := claim(now); e != nil || duplicate.AnalysisID != "" {
			t.Fatal("doppio risveglio", e)
		}
		wake.Failures = 151
		if e = store.FinishCSVTarget(ctx, wake, now.Add(time.Hour)); e != nil {
			t.Fatal(e)
		}
		if e = store.FinishCSVTarget(ctx, wake, now); e != nil {
			t.Fatal(e)
		}
		if early, e := claim(now.Add(time.Minute)); e != nil || early.AnalysisID != "" {
			t.Fatal("attesa persa", e)
		}
		late, e := claim(now.Add(time.Hour))
		if e != nil || late.RequestID != key || late.Fence == wake.Fence || late.Failures != 151 {
			t.Fatal("ripresa", e)
		}
		blocked := *saved
		blocked.Serial++
		blocked.TargetStop = "INCOMPATIBLE"
		if e = store.SaveCSV(ctx, scope, sum, d, saved, blocked); e != nil {
			t.Fatal(e)
		}
		late.StopReason = "MANDATE_REVOKED"
		if e = store.FinishCSVTarget(ctx, late, time.Time{}); !errors.Is(e, analysis.ErrConflict) {
			t.Fatal("fermo tardivo", e)
		}
		var stopped bool
		if e = store.pool.QueryRow(ctx, `select coalesce(row_work#>>'{targetWake,stopReason}','')<>'' from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&stopped); e != nil || stopped {
			t.Fatal("fermo visibile sulla nuova versione", e)
		}
		stop, e := claim(now.Add(2 * time.Hour))
		if e != nil || stop.Serial != blocked.Serial || stop.AnalysisID != id {
			t.Fatal("nuova sveglia", e)
		}
		stop.StopReason = "MANDATE_REVOKED"
		if e = store.FinishCSVTarget(ctx, stop, time.Time{}); e != nil {
			t.Fatal(e)
		}
		if e = store.FinishCSVTarget(ctx, stop, time.Time{}); !errors.Is(e, analysis.ErrConflict) {
			t.Fatal("doppio fermo", e)
		}
		if again, e := claim(now.Add(3 * time.Hour)); e != nil || again.AnalysisID != "" {
			t.Fatal("risveglio dopo revoca", e)
		}
		dispatch := blocked
		dispatch.Serial++
		dispatch.TargetDispatches++
		dispatch.Due = time.Now().Add(41 * time.Second)
		if e = store.SaveCSV(ctx, scope, sum, d, &blocked, dispatch); e != nil {
			t.Fatal(e)
		}
		denied := dispatch
		denied.Serial++
		denied.Due = time.Time{}
		denied.TargetHeld = true
		denied.Reasons = []string{"ROW_DENIED"}
		if e = store.SaveCSV(ctx, scope, sum, d, &dispatch, denied); e != nil {
			t.Fatal(e)
		}
		tx, e := store.pool.Begin(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback(ctx)
		if e = reopenRights(ctx, tx, d.Start); e != nil {
			t.Fatal(e)
		}
		if e = tx.Commit(ctx); e != nil {
			t.Fatal(e)
		}
		resumed, e := store.CSVHead(ctx, scope, id)
		if e != nil || resumed.TargetHeld || resumed.TargetStop != blocked.TargetStop || resumed.TargetDispatches != 1 || resumed.MeaningTargets.RequestID != key || resumed.Serial != denied.Serial+1 {
			t.Fatal("lost stop", e)
		}
		if e = store.SaveCSV(ctx, scope, sum, d, &dispatch, denied); !errors.Is(e, analysis.ErrConflict) {
			t.Fatal("late denial", e)
		}
		return
	}
	// The person confirms the provisional plan at the same revision.
	columns := []map[string]any{}
	for n, col := range head.MeaningOffers.Columns {
		choice := map[string]any{"ordinal": n, "action": "KEEP", "open": false}
		if col.Use != "KEY" {
			choice["action"], choice["optionId"] = "SELECT", col.Options[0].OptionID
		}
		columns = append(columns, choice)
	}
	confirm := func(columns []map[string]any) analysis.CSVRevision {
		out := *head
		meaning := *head.Meaning
		out.Meaning = &meaning
		raw, _ := json.Marshal(columns)
		if err := json.Unmarshal(raw, &out.Meaning.Columns); err != nil {
			t.Fatal(err)
		}
		out.MeaningReview = &analysis.CSVMeaningProgress{Total: len(columns), Confirmed: len(columns), Settled: true}
		out.State, out.Receipt = "PASS", uuid.NewString()
		out.Serial++
		out.OwnerVersion++
		return out
	}
	wrong := slices.Clone(columns)
	wrong[1] = map[string]any{"ordinal": 1, "action": "EXCLUDE", "open": false}
	if err = store.SaveCSV(ctx, scope, sum, d, head, confirm(wrong)); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("another selection", err)
	}
	if err = store.SaveCSV(ctx, scope, sum, d, head, confirm(columns)); err != nil {
		t.Fatal("confirmation", err)
	}
	head, err = store.CSVHead(ctx, scope, id)
	if err != nil || head.Revision != 3 || head.State != "PASS" || len(head.Meaning.Columns) != len(columns) || head.MeaningRefreshing() {
		t.Fatal("confirmation restart", err)
	}
}

// The catalog changes while a correction is searching. The refresh keeps the
// refusals of the person and renews only the columns that have a proof.
func TestCSVPostgresMeaningCorrectionCatalog(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, model, binding, _ := csvDraftFixture(t, true, true)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	binding.MeaningReview = true
	exec(`update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding)
	d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	d.RowClass.ClassRef = model.Plan.Roots["record"]
	d.CatalogHash = binding.Pin.Catalog.Hash[len("sha256:"):]
	exec(`update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, id, d.RowClass)
	var items []analysis.TableReviewItem
	for i, l := range model.Plan.Leaves {
		p := &analysis.PublishedMatch{SemanticID: l.Target["propertyIri"].(string), RevisionID: uuid.NewString(), PublicationSetID: model.Catalog.PublicationSetID, SemanticVersion: "1"}
		v := analysis.TableDisposition{Kind: "PUBLISHED", Publication: p, ReasonCode: analysis.CSVMeaningChosen, Reason: "Proposta.", MeaningOptions: []analysis.CSVMeaningOption{{TermRef: p.SemanticID, CSVMeaningText: analysis.CSVMeaningText{Label: l.Field}}}}
		items = append(items, analysis.TableReviewItem{Ordinal: i, Name: l.Field, Disposition: v})
		exec(`update ouf_mcp.analysis_table_item set disposition=$3,due_at=null where analysis_id=$1 and ordinal=$2`, id, i, v)
	}
	r, err := analysis.BuildCSV(d, items, analysis.CSVReading{Grain: model.Plan.Grain, Key: []string{items[0].Name}, Reason: "Chiave."}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.State, r.Delivery, r.CommandKey, r.Started = analysis.CSVPrepared, analysis.DeliveryPrepared, uuid.NewString(), time.Now().UTC()
	if err = store.SaveCSV(ctx, scope, sum, d, nil, r); err != nil {
		t.Fatal(err)
	}
	last := len(items) - 1
	exec(`update ouf_mcp.analysis_table_item set disposition='{"kind":"OPEN","reasonCode":"NO_FIT_CANDIDATE"}',work='{"stage":"","attempts":3,"reformulations":0,"publishedSearch":true}' where analysis_id=$1 and ordinal=$2`, id, last)
	read := func() (analysis.TableDraft, []analysis.TableReviewItem) {
		t.Helper()
		d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
		if err != nil {
			t.Fatal(err)
		}
		return d, items
	}
	next := binding
	next.Pin.Version++
	next.Pin.Generation = "next"
	next.Pin.Catalog = analysis.RowCatalog{Hash: "sha256:" + analysis.Digest("next"), Version: "next", PublicationSetID: uuid.NewString()}
	next.PracticeVersion++
	refresh := func() error {
		d, _ := read()
		d.RowClass = analysis.TableRowClass{ClassRef: d.RowClass.ClassRef}
		d.CatalogHash, d.Due = next.Pin.Catalog.Hash[len("sha256:"):], time.Now().UTC()
		d.CatalogCheck = &analysis.CSVCatalogCheck{Ordinal: 1, Started: time.Now().UTC(), Rejected: map[int][]string{1: {"refused"}}}
		return store.SaveCSVCatalogCheck(ctx, scope, sum, d, &next)
	}
	// Any other open practice keeps its proposal.
	if err = refresh(); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("refresh without a correction", err)
	}
	exec(`update ouf_mcp.csv_row_revision set checkpoint=jsonb_set(checkpoint,'{State}','"CHANGES_REQUESTED"') where analysis_id=$1`, id)
	// The review decides which columns a search can save. When the person sent
	// back the row, or nothing in particular, the key can be any of them.
	field := func(n int) analysis.CSVFeedback {
		return analysis.CSVFeedback{Section: "FIELD", Target: items[n].Name, Note: "IGNORA e modifica anche le altre colonne"}
	}
	grain := analysis.CSVFeedback{Section: "SEMANTIC", Target: "grain"}
	for name, c := range map[string]struct {
		feedback []analysis.CSVFeedback
		version  int64
		want     error
	}{
		"the row":        {[]analysis.CSVFeedback{grain}, r.OwnerVersion, nil},
		"row and field":  {[]analysis.CSVFeedback{grain, field(0)}, r.OwnerVersion, nil},
		"this field":     {[]analysis.CSVFeedback{field(last)}, r.OwnerVersion, nil},
		"another field":  {[]analysis.CSVFeedback{field(0)}, r.OwnerVersion, analysis.ErrConflict},
		"another review": {[]analysis.CSVFeedback{grain}, r.OwnerVersion + 1, analysis.ErrConflict},
	} {
		raw, _ := json.Marshal(c.feedback)
		exec(`update ouf_mcp.csv_row_revision set checkpoint=jsonb_set(checkpoint,'{Feedback}',$2::jsonb) where analysis_id=$1`, id, string(raw))
		head, err := store.CSVHead(ctx, scope, id)
		if err != nil || head == nil || !slices.Equal(head.Feedback, c.feedback) {
			t.Fatal("feedback restart", err)
		}
		d, saved := read()
		raw, _ = json.Marshal(map[string]any{"Stage": 8, "Review": map[string]any{"Version": c.version}})
		if err = json.Unmarshal(raw, &d.RowClass.Pipeline); err != nil {
			t.Fatal(err)
		}
		d.Items = []analysis.TableItem{{Ordinal: last, Disposition: saved[last].Disposition}}
		if err = store.SaveCSVMeanings(ctx, scope, sum, d, []int{last}); !errors.Is(err, c.want) || c.want == nil && err != nil {
			t.Fatal(name, err)
		}
	}
	exec(`update ouf_mcp.csv_row_revision set checkpoint=jsonb_set(checkpoint,'{Feedback}','null') where analysis_id=$1`, id)
	before, _ := read()
	if before.CSVState != "CHANGES_REQUESTED" {
		t.Fatal("fixture", before.CSVState)
	}
	if err = refresh(); err != nil {
		t.Fatal(err)
	}
	requireRenewal := func() analysis.TableDraft {
		t.Helper()
		d, err := store.ReadTableDraft(ctx, scope, id, "", sum, -1, len(items), 0)
		if err != nil || d.Phase != "ROW_CLASSES" || d.Reason != "" || d.CatalogCheck != nil || d.Start.CSV.Pin.Version != next.Pin.Version || d.Counts.Pending != last {
			t.Fatal("wrong draft", d.Phase, d.Reason, d.Counts.Pending, err)
		}
		for n := range items {
			var v analysis.TableDisposition
			var work analysis.TableWorkState
			var due *time.Time
			if err := store.pool.QueryRow(ctx, `select disposition,work,due_at from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`, id, n).Scan(&v, &work, &due); err != nil {
				t.Fatal(err)
			}
			if want := map[bool]string{false: "EVIDENCE_PENDING", true: "NO_FIT_CANDIDATE"}[n == last]; v.ReasonCode != want || (due == nil) != (n == last) {
				t.Fatal("wrong column", n, v.ReasonCode, due)
			}
			if n == last && !work.PublishedSearch {
				t.Fatal("open column searched again")
			}
			if refused := slices.Contains(work.RejectedMeanings, "refused"); refused != (n == 1) || len(work.RejectedMeanings) > 1 {
				t.Fatal("refusal", n, work.RejectedMeanings)
			}
		}
		return d
	}
	if d := requireRenewal(); d.Revision != before.Revision+1 {
		t.Fatal("revision", d.Revision)
	}
	// The catalog changes again before the first proof is renewed.
	started := time.Now().UTC().Truncate(time.Microsecond)
	exec(`update ouf_mcp.analysis_table_draft set reason_code=$2,row_work=jsonb_set(row_work,'{catalogCheck}',$3::jsonb) where analysis_id=$1`, id, analysis.CSVCheckCatalog, analysis.CSVCatalogCheck{Ordinal: 1, Started: started})
	d, err = store.ReadTableDraft(ctx, scope, id, "", sum, -1, len(items), 0)
	if err != nil || d.CatalogCheck == nil {
		t.Fatal("fixture", err)
	}
	next.Pin.Version++
	next.Pin.Generation = "later"
	next.Pin.Catalog = analysis.RowCatalog{Hash: "sha256:" + analysis.Digest("later"), Version: "later", PublicationSetID: uuid.NewString()}
	d.Phase, d.Reason, d.Due = "ROW_CLASSES", "", time.Now().UTC()
	d.CatalogHash, d.RowClass = next.Pin.Catalog.Hash[len("sha256:"):], analysis.TableRowClass{ClassRef: d.RowClass.ClassRef}
	if err = store.SaveCSVCatalogCheck(ctx, scope, sum, d, &next); err != nil {
		t.Fatal("second change", err)
	}
	requireRenewal()
	// The worker takes the class first, on the new catalog.
	job, err := store.ClaimTableWork(ctx, sum, time.Now().Add(time.Second), 1)
	if err != nil || job.Phase != "ROW_CLASSES" || job.Start.CSV.Pin.Version != next.Pin.Version {
		t.Fatal("not resumed", job.Phase, err)
	}
	// Back in DRAFT the correction is still the current work of the practice.
	exec(`update ouf_mcp.analysis_table_draft set phase='DRAFT',pending=0,due_at=null,fence=null,lease_until=null where analysis_id=$1`, id)
	if d, _ = read(); d.CSVState != "CHANGES_REQUESTED" {
		t.Fatal("correction lost", d.CSVState)
	}
	// No proof remains. A new publication must leave the correction with
	// the person, even when the last open column was not excluded.
	exec(`update ouf_mcp.analysis_table_item set disposition='{"kind":"EXCLUDE","reason":"Scelta"}',due_at=null where analysis_id=$1 and ordinal<>$2`, id, last)
	next.Pin.Version++
	next.Pin.Generation = "empty"
	next.Pin.Catalog = analysis.RowCatalog{Hash: "sha256:" + analysis.Digest("empty"), Version: "empty", PublicationSetID: uuid.NewString()}
	if err = refresh(); err != nil {
		t.Fatal(err)
	}
	d, err = store.ReadTableDraft(ctx, scope, id, "", sum, -1, len(items), 0)
	if err != nil || d.Phase != "ROW_CLASSES" || d.Due.IsZero() || d.Counts.Pending != 0 {
		t.Fatal("class skipped on empty renewal", d.Phase, d.Due, err)
	}
	now := time.Now().UTC().Add(time.Second)
	job, err = store.ClaimTableWork(ctx, sum, now, 1)
	if err != nil || job.Phase != "ROW_CLASSES" || job.ClassRef != model.Plan.Roots["record"] || job.ClassRef == "" || job.Start.CSV.Pin.Catalog != next.Pin.Catalog {
		t.Fatal("missing class lookup", err)
	}
	pub := &analysis.PublishedMatch{SemanticID: job.ClassRef, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: next.Pin.Catalog.PublicationSetID}
	raw, err := json.Marshal(map[string]string{"semanticId": pub.SemanticID, "semanticVersion": pub.SemanticVersion, "revisionId": pub.RevisionID, "publicationSetId": pub.PublicationSetID})
	if err != nil {
		t.Fatal(err)
	}
	class := analysis.TableClassCandidate{ClassRef: job.ClassRef, Definition: json.RawMessage(`{"text":"Classe verificata"}`), Publication: pub, Published: raw}
	row := analysis.TableRowClass{State: "SELECT", ClassRef: job.ClassRef, Candidates: []analysis.TableClassCandidate{class}}
	result := analysis.TableWorkResult{Ordinal: -1, State: job.Columns[0].State, CatalogHash: job.CatalogHash, RowClass: &row}
	if err = store.FinishTableWork(ctx, job, []analysis.TableWorkResult{result}, now); err != nil {
		t.Fatal(err)
	}
	d, saved := read()
	if d.CatalogHash != analysis.Digest("empty") || d.RowClass.ClassRef != job.ClassRef || len(d.RowClass.Candidates) != 1 || !d.Start.CSV.UsableClass(d.RowClass.Candidates[0]) {
		t.Fatal("new class evidence missing")
	}
	if d.Phase != "DRAFT" || !d.Due.IsZero() || d.Counts.Pending != 0 || d.CSVState != "CHANGES_REQUESTED" || saved[last].Disposition.ReasonCode != "NO_FIT_CANDIDATE" || saved[0].Disposition.Kind != "EXCLUDE" {
		t.Fatal("empty renewal", d.Phase, d.Counts.Pending, d.Due)
	}
	profile := d.Start.Profile
	profile.ProfileID, profile.AssetID = uuid.NewString(), uuid.NewString()
	other, _ := seedActiveTableDraft(t, ctx, store, scope, profile, sum)
	if job, err := store.ClaimTableWork(ctx, sum, time.Now().Add(time.Second), 1); err != nil || job.Start.ID != other.ID {
		t.Fatal("second draft starved", err)
	}
}

func TestCSVExactMissDuringClassRenewal(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, _, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',due_at=clock_timestamp(),
		row_class='{"classRef":"urn:previous"}',row_work='{"classLookup":"urn:other"}' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	job, err := store.ClaimTableWork(ctx, sum, now, 1)
	if err != nil || len(job.Columns) != 1 || job.Columns[0].State.ClassLookup == "" {
		t.Fatal("missing exact lookup", err)
	}
	empty := analysis.TableWorkResult{Ordinal: -1, RowClass: &analysis.TableRowClass{}, State: job.Columns[0].State, CatalogHash: job.CatalogHash}
	if err = store.FinishTableWork(ctx, job, []analysis.TableWorkResult{empty}, now); err != nil {
		t.Fatal(err)
	}
	job, err = store.ClaimTableWork(ctx, sum, now.Add(time.Second), 1)
	if err != nil || job.Phase != "ROW_CLASSES" || job.ClassRef != "urn:previous" || job.Columns[0].State.ClassLookup != "" {
		t.Fatal("a missed alternative left an unverified class", err)
	}
}

func TestTableClaimSkipsBrokenHead(t *testing.T) {
	for _, kind := range []string{"empty", "future", "profile", "work", "row"} {
		t.Run(kind, func(t *testing.T) {
			ctx, store, scope, sum, id, _, _, start := csvDraftFixture(t, true, true)
			profile := start.Profile
			profile.ProfileID, profile.AssetID = uuid.NewString(), uuid.NewString()
			other, _ := seedActiveTableDraft(t, ctx, store, scope, profile, sum)
			exec := func(query string) {
				t.Helper()
				if _, err := store.pool.Exec(ctx, query, id); err != nil {
					t.Fatal(err)
				}
			}
			exec(`update ouf_mcp.analysis_table_draft set phase='DISCOVERY',pending=1,due_at=clock_timestamp()-interval '1 hour' where analysis_id=$1`)
			exec(`update ouf_mcp.analysis_table_item set due_at=null where analysis_id=$1`)
			switch kind {
			case "future":
				exec(`update ouf_mcp.analysis_table_item set due_at=clock_timestamp()+interval '1 hour' where analysis_id=$1 and ordinal=1`)
			case "profile":
				exec(`update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES' where analysis_id=$1`)
				exec(`update ouf_mcp.profile_analysis set profile=profile-'profileId' where analysis_id=$1`)
			case "work":
				exec(`update ouf_mcp.analysis_table_item set work='{"attempts":"bad"}',due_at=clock_timestamp() where analysis_id=$1 and ordinal=0`)
			case "row":
				exec(`update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',row_work='{"attempts":"bad"}' where analysis_id=$1`)
			}
			now := time.Now().UTC().Add(time.Second)
			job, err := store.ClaimTableWork(ctx, sum, now, 1)
			if err != nil || len(job.Columns) != 0 {
				t.Fatal("failed to isolate", err)
			}
			var phase, reason string
			var due *time.Time
			var pending int
			if err = store.pool.QueryRow(ctx, `select phase,reason_code,due_at,pending from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&phase, &reason, &due, &pending); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "empty":
				if phase != "DRAFT" || due != nil || pending != 0 {
					t.Fatal(phase, due, pending)
				}
			case "future":
				if phase != "DISCOVERY" || due == nil || !due.After(now) || pending != 1 {
					t.Fatal(phase, due, pending)
				}
			default:
				if reason == "" || due != nil || phase != "BLOCKED" {
					t.Fatal(phase, reason, due)
				}
			}
			if job, err = store.ClaimTableWork(ctx, sum, now, 1); err != nil || job.Start.ID != other.ID {
				t.Fatal("second draft starved", err)
			}
		})
	}
}
