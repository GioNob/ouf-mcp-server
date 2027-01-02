package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVMeaningExpired(t *testing.T) {
	w := linkedWorlds()["luogo"]
	r := newLinkedRun(t, w, true)
	item := &r.store.items[0]
	now := time.Now()
	c := *item.Disposition.Preferred
	c.ExpiresAt = now.Add(-time.Hour)
	item.Search.Assessments = []TableCandidate{c}
	d := r.store.draft
	d.Items = []TableItem{{Name: item.Name, Sources: item.Search.Sources, Disposition: TableDisposition{Kind: "CANDIDATE", ReasonCode: CSVMeaningLookup, Preferred: &c}}}
	d.Items[0].Sources = slices.Clone(d.Items[0].Sources)
	d.Items[0].Sources[0].Meaning = &CSVMeaningText{Label: "Codice della fonte"}
	d.lookupMeanings(nil, nil)
	if len(d.Items[0].Disposition.MeaningOptions) != 1 {
		t.Error("expired FIT missing from offer")
	}
	if _, ok := (CSVTerms{}).SelectFIT(item.Search, 0, c.AssessRef, now); ok {
		t.Fatal("ordinary selection accepted expired proof")
	}
	selected, ok := d.Items[0].Disposition.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: c.AssessRef, Reason: "Codice della fonte"}, now)
	if !ok {
		t.Fatal("choice refused")
	}
	item.Disposition = selected
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	fresh := r.store.items[0].Disposition.Preferred
	if fresh.AssessRef == c.AssessRef || !now.Before(fresh.ExpiresAt) || !slices.Contains(r.paths, w.key) || r.proposals != 0 {
		t.Fatal("missing renewal before delivery", r.paths)
	}
	requireMeaningDelivery(t, r, 1)
}

func requireMeaningDelivery(t *testing.T, r *linkedRun, count int) {
	t.Helper()
	for range len(r.store.items) + 15 {
		step, err := r.step(nil)
		if err != nil {
			t.Fatal(err, step.State)
		}
		if step.State == "VERIFYING" && r.proposals == count {
			return
		}
	}
	t.Fatal("proposal missing", r.proposals)
}

func TestCSVMeaningCorrection(t *testing.T) {
	w := linkedWorlds()["luogo"]
	r := newLinkedRun(t, w, true)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage)
	}
	requireMeaningDelivery(t, r, 1)
	d, prev := &r.store.draft, r.store.rev
	if err := prev.verified(d.Start, csvReply(t, d.Start, *prev, true)); err != nil {
		t.Fatal(err)
	}
	p := d.Start.CSV.Pin
	review := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": prev.Revision, "basisHash": prev.BasisHash, "receiptRef": prev.Receipt, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}
	for _, state := range []string{"IN_REVIEW", "CHANGES_REQUESTED"} {
		review["state"], review["version"], review["lockVersion"] = state, prev.OwnerVersion+1, prev.OwnerVersion+1
		if state == "CHANGES_REQUESTED" {
			review["reviewFeedback"] = []CSVFeedback{{Section: "FIELD", Target: "via", Comment: "Verifica la via."}}
		}
		raw, _ := json.Marshal(review)
		if err := prev.review(p, raw); err != nil {
			t.Fatal(state, err)
		}
	}
	if prev.AllowsTableChanges(nil, []TableChange{{Ordinal: new(0), Action: "ADOPT"}}) {
		t.Fatal("unrelated field editable")
	}
	p.Version++
	p.Catalog.PublicationSetID, p.Catalog.Hash = uuid.NewString(), "sha256:"+Digest("advanced")
	for id, pub := range r.active {
		pub.PublicationSetID = p.Catalog.PublicationSetID
		r.active[id] = pub
	}
	d.Start.CSV.Pin, d.Start.CSV.PracticeVersion = p, prev.OwnerVersion
	d.CatalogHash = d.Start.CSV.catalog()
	root := r.active[w.root]
	d.RowClass.Candidates[0].Publication, d.RowClass.Candidates[0].Published = &root, publicationJSON(root)
	for n := range r.store.items {
		item := &r.store.items[n]
		if item.Name == "via" {
			item.Disposition.ReasonCode, item.Disposition.Reason = CSVMeaningChosen, "Motivo precedente."
		}
		state := item.Search.RepinCSV(*item, p)
		old := item.Disposition.Preferred
		a := liveAssessment(w.root, old.TermRef, r.active)
		if n > 0 {
			col := w.columns[n-1]
			part := liveAssessment(col.class, col.link, r.active)
			part.Terms[0].Role, part.Terms[1].Role = "RANGE_CLASS", "LINK"
			a.Terms = []CSVTerm{a.Terms[0], part.Terms[1], part.Terms[0], a.Terms[1]}
		}
		raw, _ := json.Marshal(a)
		got := tableAssessResult(TableWork{ClassRef: w.root, Start: d.Start, CatalogHash: d.CatalogHash}, TableWorkItem{Ordinal: n, State: state}, raw, time.Now())
		if got.Disposition.Kind != "PUBLISHED" || got.Disposition.Preferred.TermRef != old.TermRef {
			t.Fatalf("column %d reopened: %s %s", n, got.BlockCode, got.Disposition.ReasonCode)
		}
		item.Search, item.Disposition = got.State, got.Disposition
	}
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	original := bridge.execute
	var proposal []byte
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case req.RowOperation == orchestration.RowPin:
			return liveResponse(p), nil
		case req.CapabilityID == csvRead:
			return liveResponse(review), nil
		case req.RowOperation == orchestration.RowPropose:
			proposal = req.Arguments
			r.proposals++
			return liveResponse(csvObject{"practiceRef": p.PracticeRef, "state": "VERIFYING", "version": prev.OwnerVersion + 1, "next": review["next"]}), nil
		}
		return original(req)
	}
	cmd := *r.cmd
	const correction = "Indica la via della sede."
	field := cmd.Reading.Fields["via"]
	field.Reason = correction
	cmd.Reading.Fields["via"] = field
	cmd.ExpectedRevision, cmd.CommandKey, cmd.Reading.Answer = d.Revision, uuid.NewString(), "Confermo la via."
	if j := r.assess(t, &cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 2)
	if !slices.ContainsFunc(r.store.items, func(item TableReviewItem) bool {
		return item.Name == "via" && item.Disposition.ReasonCode == CSVMeaningChosen && item.Disposition.Reason == correction
	}) {
		t.Fatal("corrected reason missing from the confirmed decision")
	}
	var sent struct {
		Basis struct{ Plan struct{ Leaves []RowLeaf } }
	}
	if err := json.Unmarshal(proposal, &sent); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(sent.Basis.Plan.Leaves, func(l RowLeaf) bool {
		return l.Field == "via" && l.Reason == "«via» "+correction
	}) {
		t.Fatal("missing corrected field reason")
	}
	if r.store.rev.Revision != prev.Revision+1 || previewObject(r.store.rev.Basis)["plan"].(csvObject)["change"] == nil {
		t.Fatal("missing THS correction")
	}
}

func TestCSVMeaningRefresh(t *testing.T) {
	d, items, _ := csvFixture(t)
	pub := items[0].Disposition.Publication
	c := TableCandidate{TermRef: pub.SemanticID, Origin: TableCandidateRef{TermRef: pub.RevisionID}, TableAssessment: TableAssessment{Verdict: "FIT", ExpiresAt: time.Now().Add(time.Hour)}}
	d.Items = []TableItem{{Name: "nome", Sources: []TableWorkOption{{TermRef: c.TermRef, Publication: pub}}, Disposition: TableDisposition{Kind: "CANDIDATE", ReasonCode: CSVMeaningLookup, Preferred: &c}}}
	calls := 0
	fail := func(csvObject) ([]csvCatalogTerm, error) {
		calls++
		return nil, &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})}
	}
	c.AssessRef = "urn:fit"
	for n := 1; n < 6; n++ {
		item := d.Items[0]
		item.Ordinal = n
		d.Items = append(d.Items, item)
	}
	if len(d.lookupMeanings(fail, nil)) != 0 || calls != 1 {
		t.Fatal("initial lookup", calls)
	}
	for _, item := range d.Items {
		v := item.Disposition
		if v.ReasonCode != CSVMeaningLookup || len(v.MeaningOptions) != 0 {
			t.Fatal(v)
		}
	}
	for _, label := range []string{"altro", "nome"} {
		page := d
		page.RowClass.MeaningCache = nil
		page.Items = slices.Clone(d.Items)
		if label == "nome" && (len(page.lookupMeanings(fail, nil)) != 0 || calls != 2) {
			t.Fatal("unchanged", calls)
		}
		changed := page.lookupMeanings(func(csvObject) ([]csvCatalogTerm, error) {
			return []csvCatalogTerm{testCSVTermDetail(*pub, "PROPERTY", label)}, nil
		}, nil)
		v := page.Items[0].Disposition
		if len(changed) != 6 || v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Label != label {
			t.Fatal(v)
		}
		if len(page.lookupMeanings(fail, nil)) != 0 {
			t.Fatal("completed lookup repeated")
		}
	}
}

func TestCSVMeaningSearchBudget(t *testing.T) {
	outage := &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})}
	for name, tc := range map[string]struct {
		err  error
		want int
	}{"outage": {outage, 1}, "refused query": {ErrProfile, 9}, "ok": {nil, 9}} {
		calls := 0
		search := meaningSearch(context.Background(), func(csvObject) ([]csvCatalogTerm, error) { calls++; return nil, tc.err })
		for range 9 {
			search(nil)
		}
		if calls != tc.want {
			t.Fatal(name, calls)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	search := meaningSearch(ctx, func(csvObject) ([]csvCatalogTerm, error) { cancel(); return nil, nil })
	search(nil)
	if _, err := search(nil); err != ErrUnavailable {
		t.Fatal("budget ignored", err)
	}
}

// Downstream workflow fixtures start after the person confirms the offer.
func matchingLabel(t *testing.T, d TableDraft, name string, disp TableDisposition, sources []TableWorkOption) TableDisposition {
	t.Helper()
	if !disp.NeedsMeaning() {
		return disp
	}
	p := d.Start.CSV.OriginalProperty(*disp.Preferred, sources)
	if p == nil {
		sources = slices.Clone(sources)
		for n := range sources {
			if sources[n].Meaning == nil {
				sources[n].Meaning = &CSVMeaningText{Label: name}
			}
		}
	}
	d.Items = []TableItem{{Name: name, Disposition: disp, Sources: sources}}
	if p != nil {
		d.RowClass.MeaningCache = map[string]CSVMeaningText{meaningKey(*p): {Label: name}}
	}
	d.lookupMeanings(func(csvObject) ([]csvCatalogTerm, error) { t.Fatal("redundant catalog call"); return nil, nil }, nil)
	v := d.Items[0].Disposition
	selected, ok := v.ChooseMeaning(TableWorkState{Sources: sources}, nil, TableChange{Action: "ADOPT", AssessRef: v.Preferred.AssessRef, Reason: "Confermato sulla fonte."}, time.Now())
	if !ok {
		t.Fatal("missing offer", name)
	}
	return selected
}

func TestCSVMeaningGeneric(t *testing.T) {
	d, items, r := csvFixture(t)
	p := items[0].Disposition.Publication
	col := TableWorkItem{Name: "codice_plesso", Metadata: BatchPreviewColumn{Intent: "codice plesso"}, State: TableWorkState{Intent: "identificativo"}}
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, Columns: []TableWorkItem{col}}
	now := time.Now()
	col.State = tablePublishedResults(job, map[int][]PublishedMatch{0: {*p}}, now)[0].State
	fit, _ := json.Marshal(TableAssessment{Verdict: "FIT", AssessRef: "urn:assessment:0", BindingHash: strings.Repeat("c", 64), ExpiresAt: now.Add(time.Hour), Evidence: []json.RawMessage{json.RawMessage(`"verified-range"`)}})
	got := tableAssessResult(job, col, fit, now)
	items[0].Disposition = got.Disposition
	if got.Disposition.Kind != "CANDIDATE" || !d.Start.CSV.Searchable(got.Disposition) {
		t.Fatal(got.Disposition.Kind)
	}
	if _, err := BuildCSV(d, items, r, nil); err == nil {
		t.Fatal("unconfirmed proposal")
	}
	item := TableItem{Name: col.Name, OriginalIntent: col.Metadata.Intent, Disposition: got.Disposition, Sources: got.State.Sources, SearchedIntents: got.State.SearchedIntents}
	d.Items = []TableItem{item, item}
	calls := 0
	search := func(args csvObject) ([]csvCatalogTerm, error) {
		calls++
		if args["q"] != "identificativo" {
			t.Fatal(args)
		}
		term := csvCatalogTerm{SemanticID: p.SemanticID, RevisionID: p.RevisionID, PublicationSetID: p.PublicationSetID, SemanticVersion: p.SemanticVersion, Status: "ACTIVE", ArtifactType: "PROPERTY", Label: map[string]string{"it": "identificativo affiliazione in Scopus"}}
		term.Definition.Text = "Affiliazione in Scopus"
		return []csvCatalogTerm{term}, nil
	}
	if len(d.lookupMeanings(search, nil)) == 0 || calls != 1 || len(d.lookupMeanings(search, nil)) != 0 {
		t.Fatal("lookup replay", calls)
	}
	for _, v := range d.Items {
		if v.Disposition.ReasonCode != CSVMeaningRequired || len(v.Disposition.MeaningOptions) != 1 || v.Disposition.MeaningOptions[0].Definition == "" {
			t.Fatal(v)
		}
	}
	out := TableChangeOutcome{Status: "RECORDED"}
	next := got.State.CSVReformulate(item.Name, "istituto", now, &out)
	if next.Stage != BatchPublished || next.Intent != "istituto" || len(next.Assessments) != 0 {
		t.Fatal(next)
	}
	choice := TableChange{Action: "ADOPT", AssessRef: got.Disposition.Preferred.AssessRef}
	if _, ok := d.Items[0].Disposition.ChooseMeaning(got.State, nil, choice, now); ok {
		t.Fatal("unmotivated")
	}
	choice.Reason = "La fonte documenta il collegamento al registro."
	selected, ok := d.Items[0].Disposition.ChooseMeaning(got.State, nil, choice, now)
	if !ok {
		t.Fatal("choice refused")
	}
	raw, _ := json.Marshal(selected)
	var restored TableDisposition
	if json.Unmarshal(raw, &restored) != nil || restored.NeedsMeaning() || restored.Kind != "PUBLISHED" {
		t.Fatal(restored)
	}
	items[0].Disposition = restored
	recheck := items[0].RecheckClass(d.Start.CSV.Pin, "urn:other-class")
	if recheck.Stage != TableAssess {
		t.Fatal(recheck)
	}
	job.ClassRef = "urn:other-class"
	checkpoint, _ := json.Marshal(recheck)
	var resumed TableWorkState
	if json.Unmarshal(checkpoint, &resumed) != nil {
		t.Fatal("restart")
	}
	fresh := tableAssessResult(job, TableWorkItem{State: resumed}, fit, now)
	if fresh.Disposition.Reason != choice.Reason || fresh.Disposition.Kind != "PUBLISHED" || fresh.Disposition.ReasonCode != CSVMeaningChosen {
		t.Fatal("choice lost", fresh.Disposition)
	}
	changed := *resumed.Options[0].Publication
	changed.SemanticID = "urn:other-property"
	resumed.Options[0].TermRef, resumed.Options[0].Publication = changed.SemanticID, &changed
	if other := tableAssessResult(job, TableWorkItem{State: resumed}, fit, now); other.Disposition.ReasonCode != CSVMeaningLookup {
		t.Fatal("choice transferred to a different property")
	}
	for reason, want := range map[string]string{"": choice.Reason, "  ": choice.Reason, "Motivo aggiornato.": "Motivo aggiornato."} {
		leaf, err := d.Start.CSV.csvLeaf(items[0], CSVField{Reason: reason}, true)
		if err != nil || leaf["reason"] != want {
			t.Fatal(err, leaf["reason"], want)
		}
	}
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache = nil
	if len(d.lookupMeanings(func(csvObject) ([]csvCatalogTerm, error) { return nil, ErrUnavailable }, nil)) != 0 || d.Items[0].Disposition.ReasonCode != CSVMeaningLookup {
		t.Fatal("no label")
	}
	item.Name = "codicePlesso"
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache = map[string]CSVMeaningText{meaningKey(*p): {Label: "Codice plesso"}}
	if len(d.lookupMeanings(search, nil)) == 0 || calls != 1 || d.Items[0].Disposition.ReasonCode != CSVMeaningRequired {
		t.Fatal("matching label")
	}
}

func TestCSVMeaningKeepsAllFits(t *testing.T) {
	d, items, _ := csvFixture(t)
	now := time.Now()
	a, b := *items[0].Disposition.Publication, *items[1].Disposition.Publication
	col := TableWorkItem{Name: "nome", Metadata: BatchPreviewColumn{Intent: "nome"}}
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, Columns: []TableWorkItem{col}}
	col.State = tablePublishedResults(job, map[int][]PublishedMatch{0: {a, b}}, now)[0].State
	var got TableWorkResult
	for _, ref := range []string{"urn:fit:first", "urn:fit:second"} {
		fit, _ := json.Marshal(TableAssessment{Verdict: "FIT", AssessRef: ref, BindingHash: strings.Repeat("c", 64), ExpiresAt: now.Add(time.Hour), Evidence: []json.RawMessage{json.RawMessage(`"verified-range"`)}})
		got = tableAssessResult(job, col, fit, now)
		col.State = got.State
	}
	if len(got.State.Assessments) != 2 || len(got.Disposition.Alternatives) != 1 {
		t.Fatal(got)
	}
	item := TableItem{Name: col.Name, Sources: got.State.Sources, Disposition: got.Disposition}
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache = map[string]CSVMeaningText{meaningKey(a): {Label: "nome di terzi"}, meaningKey(b): {Label: "nome"}}
	d.lookupMeanings(nil, nil)
	if v := d.Items[0].Disposition; v.ReasonCode != CSVMeaningRequired || v.Preferred.TermRef != b.SemanticID || len(v.MeaningOptions) != 2 || len(v.Alternatives) != 1 {
		t.Fatal(v)
	}
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache[meaningKey(a)] = CSVMeaningText{Label: "nome"}
	d.lookupMeanings(nil, nil)
	if v := d.Items[0].Disposition; v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 2 {
		t.Fatal(v)
	}
	state := got.State.CSVReformulate(item.Name, "indirizzo", now, &TableChangeOutcome{})
	state.RejectMeanings(d.Items[0].Disposition)
	col.State = state
	job.Columns = []TableWorkItem{col}
	state = tablePublishedResults(job, map[int][]PublishedMatch{0: {a, b}}, now)[0].State
	item.SearchedIntents = state.SearchedIntents
	item.RejectedMeanings = state.RejectedMeanings
	d.RowClass.MeaningCache[meaningKey(b)] = CSVMeaningText{Label: "indirizzo"}
	d.Items = []TableItem{item}
	d.lookupMeanings(nil, nil)
	if v := d.Items[0].Disposition; v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 0 {
		t.Fatal("rejected meaning offered again")
	}
}
