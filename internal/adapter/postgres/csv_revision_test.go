package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestCSVProposalDraftPostgres(t *testing.T) {
	ctx, db, scope, _, id, _, binding, _ := csvDraftFixture(t, false, false)
	p := binding.Pin
	check := func(model bool) {
		t.Helper()
		found, has, err := db.CSVProposalDraft(ctx, scope, p.PracticeRef, p.SourceID, p.ProfileHash)
		if err != nil || found != id || has != model {
			t.Fatal(found, has, err)
		}
		if _, err := db.CSVAnalysis(ctx, scope, p.PracticeRef, p.SourceID); err == nil {
			t.Fatal("draft claims a publication")
		}
	}
	check(false)
	head := analysis.CSVRevision{Revision: 1, CommandKey: uuid.NewString(), State: analysis.CSVRefused, Delivery: analysis.DeliveryRefused}
	if _, err := db.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, head.CommandKey, head); err != nil {
		t.Fatal(err)
	}
	check(true)
	if _, _, err := db.CSVProposalDraft(ctx, scope, p.PracticeRef, p.SourceID, ""); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("foreign profile", err)
	}
	scope.Principal = uuid.NewString()
	if _, _, err := db.CSVProposalDraft(ctx, scope, p.PracticeRef, p.SourceID, p.ProfileHash); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("foreign principal", err)
	}
}

func TestCSVContinuationPostgres(t *testing.T) {
	for _, state := range []string{"IN_REVIEW", "VISIBLE"} {
		t.Run(state, func(t *testing.T) {
			ctx, db, scope, sum, id, _, binding, _ := csvDraftFixture(t, false, false)
			p := binding.Pin
			c := orchestration.CSVContinuation{SourceID: p.SourceID, PracticeRef: p.PracticeRef, OnboardingVersionID: p.PracticeRef, ProfileHash: p.ProfileHash, State: state, Revision: 1, Version: 5, ReceiptRef: uuid.NewString(), BasisHash: "sha256:" + analysis.Digest(id)}
			r := analysis.CSVRevision{State: state, Revision: 1, OwnerVersion: 5, CommandKey: uuid.NewString(), Delivery: analysis.CSVReceived, Receipt: c.ReceiptRef, BasisHash: c.BasisHash, Continuation: &c}
			if state == "VISIBLE" {
				c.Terminal, c.OutcomeReceiptRef = true, uuid.NewString()
				r.PublicationRef, r.CanonicalType = "bundle:one:sha256:"+analysis.Digest(id), "type"
			} else {
				c.Next.Action = "WAIT_FOR_HUMAN"
				r.ReviewURL, r.ReviewEnd = "https://ths.invalid/trusted-human/onboarding/?challenge="+uuid.NewString(), time.Now().UTC().Add(time.Hour)
				r.ReviewLinkHash = analysis.Digest(r.ReviewURL)
			}
			if _, err := db.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, r.CommandKey, r); err != nil {
				t.Fatal(err)
			}
			d, _, prev, err := db.CSVSnapshot(ctx, scope, id, sum)
			if err != nil || prev == nil || prev.ReviewURL != "" {
				t.Fatal(err)
			}
			next := r
			next.Serial++
			if state == "VISIBLE" {
				c.State, c.OutcomeReceiptRef, c.WorkflowState, c.ReasonCode = "HELD", "", "WITHDRAWN", "PUBLICATION_WITHDRAWN"
				c.Next = orchestration.CSVDirective{Action: "BLOCKED", Actor: "HUMAN_THS", Reason: "CSV_WITHDRAWN"}
				next.State, next.LastPublication, next.PublicationRef, next.CanonicalType = "HELD", "VISIBLE", "", ""
			} else {
				c.Next.Reason = orchestration.CSVTermRecheck
			}
			if err = db.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
				t.Fatal(err)
			}
			got, err := db.CSVHead(ctx, scope, id)
			if err != nil || got == nil || got.ReviewURL != "" || analysis.Digest(got) != analysis.Digest(next) {
				t.Fatal("checkpoint", err)
			}
			if err = db.SaveCSV(ctx, scope, sum, d, prev, next); !errors.Is(err, analysis.ErrConflict) {
				t.Fatal("stale writer", err)
			}
		})
	}
}

func TestCSVReasonsPostgres(t *testing.T) {
	ctx, db, scope, sum, id, _, _, _ := csvDraftFixture(t, false, false)
	head := analysis.CSVRevision{Revision: 1, CommandKey: uuid.NewString(), State: analysis.CSVRefused, Delivery: analysis.DeliveryRefused,
		Reasons: []string{analysis.CSVAllRowsQuarantined}, ReasonsURL: "https://review.invalid/card"}
	if _, err := db.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, head.CommandKey, head); err != nil {
		t.Fatal(err)
	}
	fresh, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	_, _, r, err := fresh.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || r == nil || r.ReasonsURL != head.ReasonsURL {
		t.Fatal("missing reasons", err)
	}
	scope.Principal = uuid.NewString()
	if r, err := fresh.CSVHead(ctx, scope, id); r != nil || !errors.Is(err, analysis.ErrScope) {
		t.Fatal("foreign head", err)
	}
	if _, _, r, err := fresh.CSVSnapshot(ctx, scope, id, sum); r != nil || err == nil {
		t.Fatal("foreign snapshot")
	}
}

func TestCSVOfferPostgres(t *testing.T) {
	ctx, db, _, _, _ := analysisFixture(t, 3)
	other, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	key := sha256.Sum256([]byte(uuid.NewString()))
	paused, cancel := context.WithCancel(ctx)
	cancel()
	if first, err := db.ClaimOpenDataOffer(paused, key); err == nil || first {
		t.Fatal("unconfirmed claim")
	}
	results := make(chan bool, 2)
	start := make(chan struct{})
	for _, s := range []*Store{db, other} {
		go func() {
			<-start
			first, err := s.ClaimOpenDataOffer(ctx, key)
			if err != nil {
				t.Error(err)
			}
			results <- first
		}()
	}
	close(start)
	if first := <-results; first == <-results {
		t.Fatal("expected one winner")
	}
	fresh, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if first, err := fresh.ClaimOpenDataOffer(ctx, key); err != nil || first {
		t.Fatal("repeated invitation", err)
	}
}

type csvStateTx struct {
	pgx.Tx
	err error
}

func (tx csvStateTx) QueryRow(context.Context, string, ...any) pgx.Row { return tx }
func (tx csvStateTx) Scan(...any) error                                { return tx.err }
func TestCSVEmptyDraft(t *testing.T) {
	if state, e := csvState(t.Context(), csvStateTx{err: pgx.ErrNoRows}, "batch"); state != "" || e != nil {
		t.Fatal(state, e)
	}
	if _, e := csvState(t.Context(), csvStateTx{err: errors.New("read error")}, "batch"); e == nil {
		t.Fatal("read failure ignored")
	}
}

func TestCSV_N02_ConcurrentCheckpoint(t *testing.T) {
	// Model the locked draft. Both workers read the same snapshot before either
	// acquires the lock. Only the matching checkpoint can advance.
	var mu sync.Mutex
	var head *analysis.CSVRevision
	for _, stage := range []string{analysis.CSVPrepared, analysis.CSVUncertain, "VERIFYING"} {
		prev := head
		result := make(chan bool, 2)
		for range 2 {
			go func() {
				next := analysis.CSVRevision{State: stage, Delivery: analysis.DeliveryPrepared, Revision: 1, CommandKey: "same"}
				if prev != nil {
					next = *prev
					next.State = stage
					next.Serial++
					next.Delivery = analysis.CSVReceived
					if stage == analysis.CSVUncertain {
						next.Delivery = analysis.DeliveryUncertain
						next.Dispatches++
						next.Attempts++
					}
				}
				mu.Lock()
				defer mu.Unlock()
				ok := csvCanSave(head, prev, next)
				if ok {
					head = &next
				}
				result <- ok
			}()
		}
		first, second := <-result, <-result
		if first == second {
			t.Fatal("expected exactly one write", stage)
		}
	}
}

func csvDraftFixture(t *testing.T, isolated, access bool) (context.Context, *Store, analysis.Scope, string, string, analysis.RowModel, analysis.CSVBinding, analysis.BatchStart) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	ctx, store, scope, profile, snap := analysisFixture(t, 3)
	sum, err := snap.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	if isolated {
		store, _ = isolatedTableDraftStore(t, ctx, store, snap, sum)
	}
	// Use the canonical source and a fresh isolated subject, including the
	// immutable unit hashes. Read it back through PostgreSQL jsonb on every step.
	raw, err := os.ReadFile("../../../contracts/ouf.row-model.v2/esempi/liste.json")
	var model analysis.RowModel
	var doc struct{ Source json.RawMessage }
	if err != nil || json.Unmarshal(raw, &model) != nil || json.Unmarshal(raw, &doc) != nil {
		t.Fatal("fixture", err)
	}
	var source struct{ Observed struct{ FileHash string } }
	if json.Unmarshal(doc.Source, &source) != nil {
		t.Fatal("source")
	}
	u := model.Source.UnitProfileRef
	profile.ProfileID, profile.Version, profile.SchemaHash = u.ProfileID, u.Version, u.SchemaHash
	binding := analysis.CSVBinding{ModelID: uuid.NewString(), PracticeVersion: 1, Source: doc.Source, Pin: analysis.CSVPin{Tenant: scope.Tenant, SourceID: model.Source.SourceID, PracticeRef: uuid.NewString(), AssetID: profile.AssetID, Unit: u, ProfileHash: model.Result.Binding.ProfileHash, FileHash: source.Observed.FileHash, Contracts: []string{model.Contract, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}, Catalog: model.Catalog, Generation: "fixture", Version: 1, State: "ACTIVE", EligibleFrom: time.Now().UTC().Add(-time.Hour), Classifications: []json.RawMessage{}, SharedLists: []json.RawMessage{}, Points: []json.RawMessage{}}}
	if access {
		binding.Pin.AccessPolicyRef = "urn:ouf:csv:access:v1"
	}
	start, _ := seedTableDraftWithContracts(t, ctx, store, scope, profile, sum, analysis.RowContracts{Model: model.Contract, Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"})
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, start.ID, binding); err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DRAFT',pending=0,due_at=null where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	return ctx, store, scope, sum, start.ID, model, binding, start
}

func TestCSVPostgresSearchBudgetRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, _, binding, _ := csvDraftFixture(t, false, true)
	d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	var j analysis.CSVTerms
	// Exercise the persisted journal format, including a previous catalog.
	if err := json.Unmarshal([]byte(`{"Frontier":{"Ordinal":1,"Turns":191,"Spent":44000000000,"Renewals":3},
		"PastCatalogs":{"prior":{"Reads":256,"Checks":512,"Columns":{"1":{"Turns":192,"Renewals":4,"Outcome":"CSV_LINK_SEARCH_INCOMPLETE"}}}}}`), &j); err != nil {
		t.Fatal(err)
	}
	j.Started, j.Stage, j.Pin, j.Serial = time.Now().UTC(), "SEARCH", &binding.Pin, 1
	j.Command = analysis.CSVCommand{ExpectedRevision: d.Revision, CommandKey: uuid.NewString()}
	j.Due = time.Now().Add(time.Hour)
	if err := store.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal(err)
	}
	saved, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || saved.Terms == nil || saved.Terms.Frontier == nil || saved.Terms.Frontier.Spent != 44*time.Second || saved.Terms.Frontier.Turns != 191 || saved.Terms.PastCatalogs["prior"].Columns[1].Outcome != analysis.CSVSearchIncomplete || saved.Terms.PastCatalogs["prior"].Reads != 256 {
		t.Fatal("lost budget across restart", err)
	}
	if saved.Terms.Frontier.Renewals != 3 || saved.Terms.PastCatalogs["prior"].Columns[1].Renewals != 4 {
		t.Fatal("lost renewal count")
	}
	if err := store.SaveCSVTerms(ctx, scope, sum, d, j); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale worker", err)
	}
	j.Stage, j.Reason, j.Serial, j.Index = "CHANGE", analysis.CSVSearchIncomplete, 2, 1
	j.Due = time.Time{}
	j.Frontier.Renewals, j.Frontier.Outcome = 4, j.Reason
	// SaveCSVTerms reads the row class from the locked draft.
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`,
		id, analysis.TableRowClass{ClassRef: "urn:fixture:Row", State: "SELECT"}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveCSVTerms(ctx, scope, sum, saved, j); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"EXCLUDE", "REOPEN", "REFORMULATE"} {
		change := analysis.TableChange{Ordinal: new(1), Action: action, Reason: "Scelta esplicita"}
		if action == "REFORMULATE" {
			change.Intent = "sede municipale"
		}
		cmd := analysis.TableCommand{Key: uuid.NewString(), Revision: saved.Revision, Action: "decide", Changes: []analysis.TableChange{change}}
		receipt, err := store.ApplyTableCommand(ctx, scope, id, "", sum, cmd, time.Now())
		if err != nil || len(receipt.Outcomes) != 1 || receipt.Outcomes[0].Status != "RECORDED" {
			t.Fatal(action, receipt, err)
		}
		saved, err = store.ReadTableDraft(ctx, scope, id, "", sum, -1, 3, 0)
		if err != nil || saved.Terms == nil || !saved.Terms.SearchExhausted() {
			t.Fatal("renewal limit lost", action, err)
		}
	}
}

func TestCSVPostgresMeaningAcrossPages(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, _, binding, _ := csvDraftFixture(t, false, true)
	read := func(after int) analysis.TableDraft {
		t.Helper()
		d, err := store.ReadTableDraft(ctx, scope, id, "", sum, after, 1, 0)
		if err != nil || len(d.Items) != 1 {
			t.Fatal("draft page", after, err)
		}
		return d
	}
	d := read(-1)
	last := d.Counts.Total - 1
	if last < 2 {
		t.Fatal("expected at least three columns")
	}
	cmd := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision, Action: "decide"}
	for _, n := range []int{0, 1, last} {
		p := &analysis.PublishedMatch{SemanticID: "urn:fixture:" + uuid.NewString(), RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: binding.Pin.Catalog.PublicationSetID}
		c := &analysis.TableCandidate{TermRef: p.SemanticID, Origin: analysis.TableCandidateRef{TermRef: p.RevisionID}, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString()}}
		opt := analysis.CSVMeaningOption{TermRef: c.TermRef, AssessRef: c.AssessRef, CSVMeaningText: analysis.CSVMeaningText{Label: "Nome", Definition: "Nome ufficiale"}}
		if n == 0 {
			opt.Definition = "RSSMRA80A01H501U"
		}
		v := analysis.TableDisposition{Kind: "CANDIDATE", Preferred: c, Publication: p, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{opt}}
		if n == 1 {
			v.MeaningOptions = nil // neither a proposal nor a decision for this column
		}
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2`, id, n, v); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			cmd.Changes = append(cmd.Changes, analysis.TableChange{Ordinal: new(n), Action: "ADOPT", AssessRef: c.AssessRef, Reason: "Confermato sulla fonte."})
		}
	}
	middle := read(0)
	if len(middle.OtherMeanings) != 2 || middle.OtherMeanings[0].Ordinal != 0 || middle.OtherMeanings[1].Ordinal != last || middle.OtherMeanings[1].Disposition.MeaningOptions[0].Definition != "Nome ufficiale" {
		t.Fatal("incomplete off-page decisions")
	}
	// The catalog worker may save non-contiguous columns at one revision.
	middle.Items = middle.OtherMeanings
	if err := store.SaveCSVMeanings(ctx, scope, sum, middle, []int{0, last}); err != nil {
		t.Fatal(err)
	}
	d = read(last - 1)
	if len(d.OtherMeanings) != 2 || d.OtherMeanings[0].Ordinal != 0 || d.OtherMeanings[1].Ordinal != 1 || d.Revision != cmd.Revision+1 {
		t.Fatal("incorrect last page")
	}
	cmd.Revision = d.Revision
	cmd.Changes[1].Action, cmd.Changes[1].AssessRef = "EXCLUDE", ""
	for range 2 {
		receipt, err := store.ApplyTableCommand(ctx, scope, id, "", sum, cmd, time.Now())
		if err != nil || len(receipt.Outcomes) != 2 || receipt.Revision != d.Revision+1 {
			t.Fatal("mixed decision or replay", err, receipt)
		}
	}
	first, end := read(-1), read(last-1)
	if first.Items[0].Disposition.NeedsMeaning() || first.Items[0].Disposition.ReasonCode != analysis.CSVMeaningChosen || end.Items[0].Disposition.Kind != "EXCLUDE" {
		t.Fatal("incomplete decision")
	}
	if len(end.OtherMeanings) != 1 || end.OtherMeanings[0].Ordinal != 1 || !end.OtherMeanings[0].Disposition.NeedsMeaning() {
		t.Fatal("unnamed column changed")
	}
	if first.Items[0].Disposition.SafeMeanings().MeaningOptions[0].Definition != "" {
		t.Fatal("legacy discovery reason after reload")
	}
	if err := store.SaveCSVMeanings(ctx, scope, sum, middle, []int{0, last}); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale worker", err)
	}
}

func TestCSVPostgresMixedPipelineDecision(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, false, true)
	d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || len(items) != 3 {
		t.Fatal(err)
	}
	// Reload the private checkpoint exactly as the reader would.
	if err = json.Unmarshal([]byte(`{"Stage":8,"Columns":{"0":{"Stage":8,"Reached":4},"1":{"Stage":8,"Reached":4},"2":{"Stage":8,"Reached":5}}}`), &d.RowClass.Pipeline); err != nil {
		t.Fatal(err)
	}
	cmd := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision + 1, Action: "decide"}
	for n := range items {
		const name = "urn:festival:name"
		c := &analysis.TableCandidate{TermRef: name, Path: []string{name}, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString()}}
		action := "ADOPT"
		if n == 2 {
			c.Path = []string{"urn:festival:heldAt", name}
			c.Terms = []analysis.CSVTerm{{Role: "ROW_CLASS"}, {Role: "LINK", SemanticID: c.Path[0]}, {Role: "RANGE_CLASS", SemanticID: "urn:festival:Venue"}, {Role: "COLUMN", SemanticID: name}}
		}
		opt := analysis.CSVMeaningOption{TermRef: name, AssessRef: c.AssessRef, CSVMeaningText: analysis.CSVMeaningText{Label: "Nome"}}
		v := analysis.TableDisposition{Kind: "CANDIDATE", Preferred: c, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{opt}}
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2`, id, n, v); err != nil {
			t.Fatal(err)
		}
		ref := c.AssessRef
		if n == 0 {
			action, ref = "REOPEN", ""
		}
		cmd.Changes = append(cmd.Changes, analysis.TableChange{Ordinal: new(n), Action: action, AssessRef: ref, Reason: "Scelta esplicita."})
	}
	if err = store.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		receipt, err := store.ApplyTableCommand(ctx, scope, id, "", sum, cmd, time.Now())
		if err != nil || len(receipt.Outcomes) != 3 || len(receipt.Repeated) != 0 {
			t.Fatal(err, receipt)
		}
		for _, o := range receipt.Outcomes {
			if o.Status != "RECORDED" {
				t.Fatal(o)
			}
		}
	}
	head, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || head.RowClass.Pipeline.Stage != 5 || len(items[0].Search.RejectedMeanings) != 1 || items[0].Disposition.Kind != "OPEN" || items[1].Disposition.ReasonCode != analysis.CSVMeaningChosen || items[2].Disposition.ReasonCode != analysis.CSVMeaningChosen {
		t.Fatal("mixed decisions did not survive replay", err)
	}
}

func TestCSVPostgresProposalRestartAndCorrection(t *testing.T) {
	testCSVCheckpoint(t, false)
}

func TestCSVPostgresAccessStale(t *testing.T) {
	testCSVCheckpoint(t, true)
}

func TestCSVPostgresLocalKeyRestart(t *testing.T) {
	t.Setenv(manifest.CSVLocalKeySetting, "true")
	testCSVCheckpoint(t, true)
}

func testCSVCheckpoint(t *testing.T, access bool) {
	ctx, store, scope, sum, id, model, binding, start := csvDraftFixture(t, false, access)
	var err error
	read := func() (analysis.TableDraft, *analysis.CSVRevision) {
		d, _, r, e := store.CSVSnapshot(ctx, scope, id, sum)
		if e != nil {
			t.Fatal(e)
		}
		if head, e := store.CSVHead(ctx, scope, id); e != nil || analysis.Digest(head) != analysis.Digest(r) {
			t.Fatal("another proposal", e)
		}
		other := scope
		other.Principal += "-other"
		if head, e := store.CSVHead(ctx, other, id); head != nil || !errors.Is(e, analysis.ErrScope) {
			t.Fatal("proposal of another person", e)
		}
		return d, r
	}
	d, prev := read()
	initial := analysis.CSVRevision{State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, Revision: 1, OwnerVersion: 1, Started: time.Now().UTC(), CommandKey: uuid.NewString(), Basis: json.RawMessage(`{"x":1}`)}
	save := func(next analysis.CSVRevision) {
		if e := store.SaveCSV(ctx, scope, sum, d, prev, next); e != nil {
			t.Fatal(e)
		}
		d, prev = read()
		if prev == nil || prev.Serial != next.Serial || prev.CommandKey != next.CommandKey || prev.State != next.State {
			t.Fatal("lost progress")
		}
	}
	if access {
		d.RowClass.ClassRef = model.Plan.Roots["record"]
		d.CatalogHash = binding.Pin.Catalog.Hash[len("sha256:"):]
		items := make([]analysis.TableReviewItem, len(model.Plan.Leaves))
		for i, leaf := range model.Plan.Leaves {
			items[i] = analysis.TableReviewItem{Ordinal: i, Name: leaf.Field, Disposition: analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: leaf.Target["propertyIri"].(string), RevisionID: uuid.NewString(), PublicationSetID: model.Catalog.PublicationSetID, SemanticVersion: "1"}}}
			items[i].Disposition.ReasonCode, items[i].Disposition.Reason = analysis.CSVMeaningChosen, "Confermato dalla persona."
			items[i].Disposition.MeaningOptions = []analysis.CSVMeaningOption{{TermRef: items[i].Disposition.Publication.SemanticID, CSVMeaningText: analysis.CSVMeaningText{Label: leaf.Field}}}
		}
		reading := analysis.CSVReading{Grain: model.Plan.Grain, Key: []string{items[0].Name}, Reason: "Chiave."}
		if manifest.CSVLocalKeyEnabled() {
			if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set work=jsonb_set(work,'{publishedSearch}','true') where analysis_id=$1 and ordinal=0`, start.ID); err != nil {
				t.Fatal(err)
			}
			_, stored, _, err := store.CSVSnapshot(ctx, scope, start.ID, sum)
			if err != nil || len(stored) != len(items) || !stored[0].Search.PublishedSearch {
				t.Fatal("search checkpoint", err)
			}
			items[0].Search = stored[0].Search
			t.Run("PostgresPreviousPageProperty", func(t *testing.T) {
				preferred := &analysis.TableCandidate{TermRef: items[1].Disposition.Publication.SemanticID}
				preferred.Codelist = &analysis.TableCodelist{Property: items[1].Disposition.Publication}
				candidate := analysis.TableDisposition{Kind: "CANDIDATE", Preferred: preferred}
				if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$2 where analysis_id=$1 and ordinal=1`, start.ID, candidate); err != nil {
					t.Fatal(err)
				}
				page, err := store.ReadTableDraft(ctx, scope, start.ID, "", sum, 1, 2, d.Revision)
				if err != nil || !page.CSVPrevious.HasProperty {
					t.Fatal("lost original value", err)
				}
				// A confirmed discovery candidate keeps its meaning on the last page.
				c := analysis.TableCandidate{TermRef: preferred.TermRef, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString()}, Origin: analysis.TableCandidateRef{TermRef: items[1].Disposition.Publication.RevisionID}}
				chosen := analysis.TableDisposition{Kind: "PUBLISHED", Preferred: &c, Publication: items[1].Disposition.Publication,
					ReasonCode: analysis.CSVMeaningChosen, Reason: "Confermato dalla persona.",
					MeaningOptions: []analysis.CSVMeaningOption{{TermRef: c.TermRef, AssessRef: c.AssessRef, CSVMeaningText: analysis.CSVMeaningText{Label: "nome"}}}}
				if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$2 where analysis_id=$1 and ordinal=1`, start.ID, chosen); err != nil {
					t.Fatal(err)
				}
				page, err = store.ReadTableDraft(ctx, scope, start.ID, "", sum, 1, 2, d.Revision)
				if err != nil || !page.CSVPrevious.HasProperty {
					t.Fatal("lost confirmed meaning", err)
				}
			})
			items[0].Disposition = analysis.TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
			reading.Fields = map[string]analysis.CSVField{items[0].Name: {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
			t.Run("PostgresExcludedColumnChangesClass", func(t *testing.T) {
				tx, err := store.pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				now, ordinal := time.Now().UTC(), 0
				draft := d
				change := func(action string) {
					t.Helper()
					cmd := analysis.TableChange{Ordinal: &ordinal, Action: action, Reason: "Non pertinente.", Intent: "codice"}
					out, err := applyTableChanges(ctx, tx, &draft, nil, []analysis.TableChange{cmd}, now)
					if err != nil || len(out) != 1 || out[0].Status != "RECORDED" {
						t.Fatal(action, err, out)
					}
				}
				change("EXCLUDE")
				pub := analysis.PublishedMatch{SemanticID: "urn:fixture:prisma:Other", SemanticVersion: "1", PublicationSetID: model.Catalog.PublicationSetID, RevisionID: uuid.NewString()}
				draft.RowClass.Candidates = []analysis.TableClassCandidate{{ClassRef: pub.SemanticID, Publication: &pub}}
				if err := applyTableClass(ctx, tx, &draft, analysis.TableClassChoice{Action: "SELECT", ClassRef: pub.SemanticID}, now); err != nil {
					t.Fatal(err)
				}
				readWork := func() analysis.TableWorkState {
					var state analysis.TableWorkState
					if err := tx.QueryRow(ctx, "select work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=0", start.ID).Scan(&state); err != nil {
						t.Fatal(err)
					}
					return state
				}
				if readWork().PublishedSearch {
					t.Error("excluded column retained search in previous domain")
				}
				draft.Phase, draft.Counts.Pending = "DRAFT", 0
				change("REFORMULATE")
				work := readWork()
				if work.Stage != analysis.BatchPublished || work.PublishedSearch || work.Intent != "codice" || work.Reformulations != 1 {
					t.Fatal("new domain search skipped")
				}
				if len(draft.RowClass.TriedClasses) != 1 || draft.RowClass.TriedClasses[0] != d.RowClass.ClassRef {
					t.Fatal("lost previous class")
				}
				duplicate := analysis.TableChange{Ordinal: &ordinal, Action: "REFORMULATE", Intent: "  CODICE "}
				searched := work
				searched.PublishedSearch = true
				searched.SearchedIntents = []string{"codice"}
				if _, err := tx.Exec(ctx, "update ouf_mcp.analysis_table_item set work=$2 where analysis_id=$1 and ordinal=0", start.ID, searched); err != nil {
					t.Fatal(err)
				}
				outcomes, err := applyTableChanges(ctx, tx, &draft, nil, []analysis.TableChange{duplicate}, now)
				if err != nil || len(outcomes) != 1 || outcomes[0].ReasonCode != "CSV_SEARCH_REPEATED" || len(outcomes[0].SearchedIntents) != 1 || readWork().Reformulations != 1 {
					t.Fatal("repeat changed checkpoint", outcomes, err)
				}
				captured, err := tableReviewItems(ctx, tx, start.ID)
				if err != nil || len(captured[0].Search.SearchedIntents) != 1 {
					t.Fatal("history missing from proposal snapshot", err)
				}
				probe := append([]analysis.TableReviewItem(nil), items...)
				probe[0].Search = work
				draft.Phase = "DRAFT"
				if _, err := analysis.BuildCSV(draft, probe, reading, nil); err != analysis.ErrLocalKeyInvalid {
					t.Fatal("unsearched local key", err)
				}
			})
		}
		built, e := analysis.BuildCSV(d, items, reading, nil)
		if e != nil {
			t.Fatal(e)
		}
		initial.Basis, initial.BasisHash = built.Basis, built.BasisHash
		initial.RequestHash, initial.Intent = "request", "intent"
	}
	save(initial)
	stale := prev
	next := *prev
	next.Serial++
	next.Verified = []string{"identity"}
	save(next)
	if err = store.SaveCSV(ctx, scope, sum, d, stale, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("late write", err)
	}
	next = *prev
	next.Serial++
	next.Dispatches++
	next.Delivery, next.State = analysis.DeliveryUncertain, analysis.CSVUncertain
	if _, err := store.CSVAnalysis(ctx, scope, binding.Pin.PracticeRef, binding.Pin.SourceID); err == nil {
		t.Fatal("an unsent proposal claims the publication")
	}
	save(next)
	if found, err := store.CSVAnalysis(ctx, scope, binding.Pin.PracticeRef, binding.Pin.SourceID); err != nil || found != start.ID {
		t.Fatal("sent proposal not found", found, err)
	}
	if access {
		next = *prev
		next.Serial++
		next.Delivery, next.State, next.OwnerVersion = analysis.CSVReceived, "VERIFYING", 2
		save(next)
		next = *prev
		next.Serial++
		next.State, next.OwnerVersion, next.Receipt = "PASS", 3, uuid.NewString()
		save(next)
		next = *prev
		next.Serial++
		next.State, next.OwnerVersion = "IN_REVIEW", 4
		save(next)
		type object = map[string]any
		var basis object
		if json.Unmarshal(prev.Basis, &basis) != nil {
			t.Fatal("basis")
		}
		basis["revision"] = 2
		leaf := basis["plan"].(object)["leaves"].([]any)[1].(object)
		leaf["dataAccessLabel"], leaf["accessReason"] = "OPEN", "Apertura esplicita in THS."
		next = *prev
		next.Serial++
		next.Revision, next.OwnerVersion, next.State, next.Receipt = 2, 6, "STALE", ""
		next.Basis, _ = json.Marshal(basis)
		next.BasisHash = "sha256:" + analysis.Digest(basis)
		history, _ := json.Marshal(object{"Access": object{"Origin": prev.Basis, "Changes": []object{{"PreviousRevision": 1, "PreviousVersion": 4, "PreviousHash": prev.BasisHash, "PreviousReceipt": prev.Receipt, "OpenOrdinals": []int{1}}}}})
		if json.Unmarshal(history, &next) != nil {
			t.Fatal("history")
		}
		next.Access.Origin = prev.Basis
		pin := binding.Pin
		pin.Generation = "successor"
		pin.Version++
		next.PreviousPin, next.ReplacementPin = &binding.Pin, &pin
		if !prev.CanAdvance(next) {
			t.Fatal("stale revision")
		}
		if e := store.SaveCSV(ctx, scope, sum, d, prev, next); e != nil {
			t.Fatal(e)
		}
		var saved analysis.CSVRevision
		var generation, phase string
		if e := store.pool.QueryRow(ctx, `select r.checkpoint,p.profile#>>'{csv,pin,generation}',d.phase from ouf_mcp.csv_row_revision r join ouf_mcp.profile_analysis p using(analysis_id) join ouf_mcp.analysis_table_draft d using(analysis_id) where r.analysis_id=$1`, start.ID).Scan(&saved, &generation, &phase); e != nil || generation != "successor" || phase != "ROW_CLASSES" || saved.BasisHash != next.BasisHash || saved.State != "STALE" || saved.RequestHash != initial.RequestHash {
			t.Fatal("stale checkpoint", e)
		}
		return
	}
	next = *prev
	next.Serial++
	next.Delivery, next.State = analysis.DeliveryRefused, analysis.CSVRefused
	save(next)
	corrected := initial
	corrected.CommandKey = uuid.NewString()
	save(corrected)
	var count int
	if err = store.pool.QueryRow(ctx, `select count(*) from ouf_mcp.csv_row_revision where analysis_id=$1`, id).Scan(&count); err != nil || count != 2 || prev.Revision != 1 {
		t.Fatal("lost refusal", count, err)
	}
}
