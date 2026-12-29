package analysis

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type meaningTestStore struct {
	Store
	writes int
}

func (s *meaningTestStore) SaveCSVMeanings(_ context.Context, _ Scope, _ string, _ TableDraft, _ []int) error {
	s.writes++
	return nil
}

func TestCSVMeaningPauseResume(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, "ouf.semantic.consultation.read")
	d.Start.Authority = BatchAuthorityBinding(i)
	p := items[0].Disposition.Publication
	c := TableCandidate{TermRef: p.SemanticID, Origin: TableCandidateRef{TermRef: p.RevisionID}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:fit"}}
	d.Items = []TableItem{{Name: "nome", Disposition: TableDisposition{Kind: "PUBLISHED", Preferred: &c, Publication: p}}}
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	calls := 0
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		if calls == 1 {
			return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
		}
		return liveResponse(testCSVTermDetail(*p, "PROPERTY", "Nome")), nil
	}
	store := &meaningTestStore{}
	coord := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	sum, _ := snap.Checksum()
	read := func() {
		var err error
		d, err = coord.CheckCSVMeanings(ctx, i, sum, d)
		if err != nil {
			t.Fatal(err)
		}
	}
	read()
	retry := d.RowClass.MeaningRetry
	if retry == nil || retry.Stop != "" || !retry.Due.After(time.Now()) || calls != 1 || d.Items[0].Disposition.ReasonCode != CSVMeaningLookup {
		t.Fatal(calls, retry, d.Items[0].Disposition)
	}
	raw, _ := json.Marshal(d.RowClass)
	d.RowClass = TableRowClass{}
	if json.Unmarshal(raw, &d.RowClass) != nil {
		t.Fatal("restart")
	}
	read()
	if calls != 1 || store.writes != 1 {
		t.Fatal("premature retry", calls, store.writes)
	}
	d.RowClass.MeaningRetry.Due = time.Now().Add(-time.Second)
	read()
	if calls != 2 || d.RowClass.MeaningRetry != nil || d.Items[0].Disposition.ReasonCode != CSVMeaningRequired {
		t.Fatal("no recovery", calls, d.RowClass.MeaningRetry, d.Items[0].Disposition)
	}
}

func TestCSVMeaningSingleCatalog(t *testing.T) {
	w := linkedWorlds()["luogo"]
	run := newLinkedRun(t, w, true)
	key := &run.store.items[0]
	key.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	key.Search = TableWorkState{PublishedSearch: true, Started: time.Now()}
	run.catalog = func(args csvObject) []csvCatalogTerm {
		if args["q"] == "codice" {
			return []csvCatalogTerm{testCSVTermDetail(run.active[w.key], "PROPERTY", "Codice catastale")}
		}
		return []csvCatalogTerm{}
	}
	j := run.assess(t, run.cmd)
	v := run.store.items[0].Disposition
	if j.Stage != "CHANGE" || v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Label != "Codice catastale" || run.proposals != 0 {
		t.Fatal(j.Stage, j.Reason, j.CatalogReads, v.ReasonCode)
	}
	selected, ok := v.ChooseMeaning(TableWorkState{}, &j, TableChange{Action: "ADOPT", AssessRef: v.Preferred.AssessRef, Reason: "Il codice catastale identifica la sede."}, time.Now())
	if !ok {
		t.Fatal("choice after persisted proof")
	}
	run.store.items[0].Disposition = selected
	run.store.draft.Revision++
	run.store.restart(t)
	view := run.store.draft.CSVCorrection(run.store.items, nil)
	if view.CSVPlan == nil {
		t.Fatal("missing resumed plan")
	}
	run.cmd.CommandKey, run.cmd.ExpectedRevision, run.cmd.Reading = uuid.NewString(), view.Revision, *view.CSVPlan
	if j = run.assess(t, run.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, run, 1)
	if !strings.Contains(string(run.store.rev.Basis), "Codice catastale") || !strings.Contains(string(run.store.rev.Basis), selected.Reason) {
		t.Fatal("reason lost before THS")
	}
}

func TestCSVMeaningAbsentAfterRestart(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	v := r.store.items[0].Disposition
	r.unverified = v.Preferred.TermRef
	term := testCSVTermDetail(*v.Publication, "PROPERTY", "")
	term.Definition.Text = "Codice attribuito dal comune"
	v = csvChoice(*v.Preferred, v.Publication, nil, term.meaning(), CSVMeaningRequired, "")
	selected, ok := v.ChooseMeaning(TableWorkState{}, nil, TableChange{Action: "ADOPT", AssessRef: v.Preferred.AssessRef, Reason: "Confermo il codice del comune."}, time.Now())
	if !ok || !selected.confirmedAbsent(*v.Publication) {
		t.Fatal("missing confirmation")
	}
	r.store.items[0].Disposition = selected
	j := r.assess(t, r.cmd)
	if j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
	if !strings.Contains(string(r.store.rev.Basis), "Etichetta assente") {
		t.Fatal("absence not disclosed")
	}
}

func TestCSVMeaningPaths(t *testing.T) {
	for _, path := range []string{"batch", "discovery", "legacy", "explicit", "resume", "absent", "outage"} {
		t.Run(path, func(t *testing.T) {
			d, items, reading := csvFixture(t)
			p := items[0].Disposition.Publication
			now := time.Now()
			source := TableWorkOption{TermRef: p.SemanticID, Publication: p}
			if path == "discovery" {
				source = TableWorkOption{TermRef: p.SemanticID, RequestID: uuid.NewString(), CandidateID: uuid.NewString(), Meaning: discoveryMeaning(BatchCandidate{Term: p.SemanticID, Label: "denominazione", Reason: "LEXICAL_MATCH"})}
			}
			state := TableWorkState{Sources: []TableWorkOption{source}, Options: []TableWorkOption{source}}
			raw, _ := json.Marshal(TableAssessment{Verdict: "FIT", AssessRef: "urn:fit", BindingHash: strings.Repeat("c", 64), ExpiresAt: now.Add(time.Hour), Published: publicationJSON(*p), Evidence: []json.RawMessage{json.RawMessage("{}")}})
			got := tableAssessResult(TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef}, TableWorkItem{State: state}, raw, now)
			v := got.Disposition
			if path == "legacy" || path == "resume" {
				v.Kind, v.ReasonCode, v.Publication = "PUBLISHED", "", p
				items[0].Disposition = v
				if path == "resume" {
					d.Terms = &CSVTerms{Stage: "CHANGE", RowClass: d.RowClass.ClassRef, Command: CSVCommand{Reading: reading}}
					if d.resumePlan(items, nil).CSVPlan != nil {
						t.Fatal("plan resumed without a meaning")
					}
					return
				}
			}
			d.Items = []TableItem{{Name: "intitolazione", OriginalIntent: "intitolazione", SearchedIntents: []string{"denominazione"}, Sources: state.Sources, Disposition: v}}
			if path == "outage" {
				d.lookupMeanings(func(csvObject) ([]csvCatalogTerm, error) { return nil, ErrUnavailable }, nil)
				if got := d.Items[0].Disposition; got.ReasonCode != CSVMeaningLookup || len(got.MeaningOptions) != 0 {
					t.Fatal("outage offered a choice", got)
				}
			}
			label := "denominazione"
			if path == "absent" {
				label = ""
			}
			d.lookupMeanings(func(csvObject) ([]csvCatalogTerm, error) {
				if path == "discovery" {
					t.Fatal("owner description lost")
				}
				term := testCSVTermDetail(*p, "PROPERTY", label)
				term.Definition.Text = "Nome ufficiale"
				return []csvCatalogTerm{term}, nil
			}, nil)
			v = d.Items[0].Disposition
			want := "Nome ufficiale"
			if path == "discovery" {
				want = "Corrispondenza lessicale"
			}
			if v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Definition != want {
				t.Fatal("missing question", v)
			}
			selected, ok := v.ChooseMeaning(got.State, nil, TableChange{Action: "ADOPT", AssessRef: "urn:fit", Reason: "Nome verificato dalla persona"}, now)
			if !ok || selected.ReasonCode != CSVMeaningChosen || len(selected.MeaningOptions) != 1 || selected.MeaningOptions[0].Label == "" || selected.Preferred.Origin != got.Disposition.Preferred.Origin {
				t.Fatal("lost meaning", selected)
			}
			data, _ := json.Marshal(selected)
			var restored TableDisposition
			if json.Unmarshal(data, &restored) != nil {
				t.Fatal("restart")
			}
			d.Items[0].Disposition = restored
			if len(d.lookupMeanings(nil, nil)) != 0 {
				t.Fatal("asked twice")
			}
		})
	}
}

func TestCSVMeaningPlanInvariant(t *testing.T) {
	d, items, r := csvFixture(t)
	for n := range items {
		v := &items[n].Disposition
		if v.Publication == nil {
			continue
		}
		p := v.Publication
		v.Preferred = &TableCandidate{TermRef: p.SemanticID, SubjectRef: d.RowClass.ClassRef, Path: []string{p.SemanticID}, Origin: TableCandidateRef{TermRef: p.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash), TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), BindingHash: Digest(p.SemanticID), ExpiresAt: time.Now().Add(time.Hour)}}
		v.Preferred.Transform = TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)}
		v.Reason, v.ReasonCode = "Scelto dalla persona", CSVMeaningChosen
		v.MeaningOptions = []CSVMeaningOption{{TermRef: v.Publication.SemanticID, AssessRef: v.Preferred.AssessRef, CSVMeaningText: CSVMeaningText{Label: items[n].Name}}}
	}
	for mask := 0; mask < 16; mask++ {
		trial := append([]TableReviewItem(nil), items...)
		for n := range 2 {
			v := &trial[n].Disposition
			if mask&(1<<(2*n)) != 0 {
				v.Reason = ""
			}
			if mask&(2<<(2*n)) != 0 {
				v.MeaningOptions = nil
			}
		}
		rev, err := BuildCSV(d, trial, r, nil)
		if err != nil {
			if mask == 0 {
				t.Fatal(err)
			}
			continue
		}
		var basis struct{ Plan struct{ Leaves []RowLeaf } }
		if json.Unmarshal(rev.Basis, &basis) != nil || len(basis.Plan.Leaves) != len(items) {
			t.Fatal("plan")
		}
		for n, l := range basis.Plan.Leaves {
			v := trial[n].Disposition
			if l.Action == "INCLUDE" && l.Target["propertyIri"] != nil && (len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Label == "" || v.Reason == "" || !strings.Contains(l.Reason, v.MeaningOptions[0].Label) || !strings.Contains(l.Reason, v.Reason)) {
				t.Errorf("mask %d field %s", mask, l.Field)
			}
		}
	}
}

func TestCSVMeaningRenewalAndCatalog(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	v := &r.store.items[0].Disposition
	v.ReasonCode, v.Reason = CSVMeaningChosen, "Codice indicato dalla persona"
	j := r.assess(t, r.cmd)
	v = &r.store.items[0].Disposition
	if len(v.MeaningOptions) != 1 || v.MeaningOptions[0].AssessRef != v.Preferred.AssessRef || v.ReasonCode != CSVMeaningChosen {
		t.Error("renewal lost explicit meaning")
	}
	if j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	for _, item := range r.store.items {
		if len(item.Disposition.MeaningOptions) != 1 {
			t.Errorf("ready without label %s", item.Name)
		}
	}
}

func TestCSVLegacyMeaningAtHandoff(t *testing.T) {
	const secret = "RSSMRA80A01H501U"
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	v := &r.store.items[0].Disposition
	v.ReasonCode, v.Reason = CSVMeaningChosen, "Scelta confermata dalla persona"
	v.MeaningOptions[0].Definition = secret
	v.Preferred.Origin = TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
	r.store.restart(t)
	j := r.assess(t, r.cmd)
	r.store.restart(t)
	got := r.store.items[0].Disposition
	if j.Stage != "READY" || got.Preferred.Origin.RequestID != "" || !got.hasMeaning() {
		t.Fatal("missing renewed receipt", j.Stage)
	}
	if got.SafeMeanings().MeaningOptions[0].Definition != "" {
		t.Error("legacy discovery reason after renewal")
	}
	got.Alternatives = []TableCandidate{{TermRef: "urn:fixture:other", TableAssessment: TableAssessment{ReasonCodes: []string{secret, "EXACT_LABEL"}}}}
	r.store.items[0].Disposition = got
	rev, err := BuildCSV(r.store.draft, r.store.items, j.Command.Reading, nil)
	if err != nil || strings.Contains(string(rev.Basis), secret) || !strings.Contains(string(rev.Basis), got.Reason) {
		t.Error("unsafe or incomplete THS handoff", err)
	}
}

func TestCSVTechnicalReasons(t *testing.T) {
	c := TableCandidate{TableAssessment: TableAssessment{ReasonCodes: []string{"RANGE_MISMATCH", "ROSSI_MISMATCH", "DOMAIN_MISMATCH"}}}
	d := TableDisposition{Preferred: &c, Alternatives: []TableCandidate{c}}.SafeMeanings()
	for _, candidate := range []TableCandidate{*d.Preferred, d.Alternatives[0]} {
		if strings.Join(candidate.ReasonCodes, ",") != "RANGE_MISMATCH,DOMAIN_MISMATCH" {
			t.Errorf("unexpected reasons %v", candidate.ReasonCodes)
		}
	}
}

func TestCSVMeaningDiscoveryBank(t *testing.T) {
	w := linkedWorlds()["luogo"]
	run := linkedRunWithKey(t, w, true, "intitolazione")
	d := run.store.draft
	candidate := BatchCandidate{ID: uuid.NewString(), Term: w.key, Label: "denominazione", Reason: "Denominazione ufficiale"}
	source := TableWorkOption{TermRef: w.key, RequestID: uuid.NewString(), CandidateID: candidate.ID, Meaning: discoveryMeaning(candidate)}
	state := TableWorkState{Sources: []TableWorkOption{source}, Options: []TableWorkOption{source}, SearchedIntents: []string{"intitolazione", "denominazione"}}
	raw, _ := json.Marshal(liveAssessment(w.root, w.key, run.active))
	got := tableAssessResult(TableWork{Start: d.Start, ClassRef: w.root, CatalogHash: d.CatalogHash}, TableWorkItem{State: state}, raw, time.Now())
	item := &run.store.items[0]
	item.Search, item.Disposition = got.State, got.Disposition
	if _, err := collectCSVTerms(d, run.store.items, *run.cmd); err != ErrConflict {
		t.Fatal("unconfirmed discovery reached the plan", err)
	}
	d.Items = []TableItem{{Name: item.Name, OriginalIntent: item.Name, SearchedIntents: state.SearchedIntents, Sources: state.Sources, Disposition: got.Disposition}}
	d.lookupMeanings(nil, nil)
	v := d.Items[0].Disposition
	if v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Label != candidate.Label {
		t.Fatal("reformulation counted as original", v)
	}
	reason := "La fonte usa il nome ufficiale."
	selected, ok := v.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: v.Preferred.AssessRef, Reason: reason}, time.Now())
	if !ok {
		t.Fatal("confirmation refused")
	}
	item.Disposition = selected
	j := run.assess(t, run.cmd)
	run.store.restart(t)
	installed := run.store.items[0]
	origin := installed.Search.MeaningOrigin
	if j.Stage != "READY" || origin == nil || origin.RequestID != source.RequestID || origin.CandidateID != candidate.ID || !installed.Disposition.hasMeaning() || installed.Disposition.Reason != reason || installed.Disposition.Preferred.AssessRef == v.Preferred.AssessRef {
		t.Fatal("lost discovery after renewal", j.Stage, origin, installed.Disposition)
	}
	requireMeaningDelivery(t, run, 1)
	if !strings.Contains(string(run.store.rev.Basis), "«denominazione» "+reason) {
		t.Fatal("missing label or reason at handoff")
	}
}
