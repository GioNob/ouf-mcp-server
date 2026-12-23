package analysis

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSV265Group(t *testing.T) {
	d, items, r := repeatedDraft(t)
	c := *items[2].Disposition.Preferred
	c.Group = &TableGroup{Ref: "urn:group"}
	work := TableWorkResult{State: TableWorkState{Assessments: []TableCandidate{c}}}
	choose := func(b *CSVBinding) TableDisposition {
		return tableNextOption(b, work, TableWorkOption{RequestID: uuid.NewString()}, "NO_FIT_CANDIDATE", time.Now()).Disposition
	}
	if v := choose(d.Start.CSV); v.Kind != "OPEN" || len(v.Alternatives) > 0 || choose(nil).Preferred == nil {
		t.Error("wrong group eligibility")
	}
	for n := 1; n <= 2; n++ {
		v := TableDisposition{Kind: "GROUP", Group: c.Group, Preferred: &c}
		items[n].Disposition = v
		d.Items = append(d.Items, TableItem{Ordinal: n, Name: items[n].Name, Disposition: v})
	}
	d.Items = append(d.Items, TableItem{Name: items[0].Name, Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &c, Alternatives: []TableCandidate{c}}})
	d.FilterCSVProperties(items, &CSVRevision{Reading: &r})
	for _, i := range d.Items {
		if v := i.Disposition; v.Kind != "OPEN" || v.Preferred != nil || len(v.Alternatives) > 0 {
			t.Errorf("column %d still grouped: %s", i.Ordinal, v.Kind)
		}
	}
}

func TestCSV265Catalog(t *testing.T) {
	d, items, r := repeatedDraft(t)
	r.Fields, r.Nodes = nil, nil // Both choices refer to the record.
	c := *items[2].Disposition.Preferred
	free := c
	free.TermRef, free.AssessRef = "urn:free", "urn:free:proof"
	j := &CSVTerms{
		ReviewScope: &CSVReviewScope{ordinals: map[int]bool{0: true}},
		Command:     CSVCommand{Reading: r}, Reason: CSVLinkedChoice,
		Frontier: &csvCatalogFrontier{Root: d.RowClass.ClassRef, Column: items[0].Name, Fits: []csvCatalogFit{{Candidate: c, Node: "record"}, {Candidate: free, Node: "record"}}},
	}
	if !j.occupied(r, items, items[0], c.TermRef) {
		t.Error("protected property admitted")
	}
	trial := *j

	if trial.ApplyCatalogChoice(0, c.AssessRef, j.catalogSelection(j.Frontier.Fits[0]), items...) {
		t.Error("protected choice accepted")
	}
	d.Terms = j
	d.ReviewScope = j.ReviewScope
	d.FilterCSVProperties(items, nil)
	choices := d.Terms.CatalogChoices()
	if len(choices) != 1 || choices[0].AssessRef != free.AssessRef || !j.ApplyCatalogChoice(0, free.AssessRef, choices[0].Selection, items...) {
		t.Fatal("protected choice displayed", len(choices))
	}
}

func TestCSV265Protected(t *testing.T) {
	d, items, r := repeatedDraft(t)
	r.Fields, r.Nodes = nil, nil
	c := *items[2].Disposition.Preferred
	free := *items[2].Disposition.Preferred
	free.TermRef, free.AssessRef = "urn:free", uuid.NewString()
	free.Origin = TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
	items[0].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &c, Alternatives: []TableCandidate{c, free}, ReasonCode: CSVMeaningRequired, MeaningOptions: []CSVMeaningOption{{TermRef: c.TermRef, AssessRef: c.AssessRef}, {TermRef: free.TermRef, AssessRef: free.AssessRef, CSVMeaningText: CSVMeaningText{Label: "Libera"}}}}
	d.Items = []TableItem{{Name: items[0].Name, Disposition: items[0].Disposition}}
	d.ReviewScope = &CSVReviewScope{ordinals: map[int]bool{0: true}}
	d.FilterCSVProperties(items, &CSVRevision{Reading: &r})
	if v := d.Items[0].Disposition; len(v.MeaningOptions) != 1 || len(v.Alternatives) != 1 || v.Preferred != nil {
		t.Fatal("protected choice")
	}
	option := d.Items[0].Disposition.MeaningOptions[0]
	change := TableChange{Ordinal: new(0), Action: "ADOPT", AssessRef: MeaningHandle(option.AssessRef), Reason: "Scelta della persona."}
	chosen, ok := items[0].Disposition.ChooseMeaning(items[0].Search, nil, change, time.Now())
	if !ok || chosen.NeedsMeaning() || !d.ReviewScope.AllowsTableChanges(nil, []TableChange{change}) || r.PropertyConflict(items, 0, chosen) != nil {
		t.Fatal("offered choice failed")
	}
	items[0].Disposition.MeaningOptions = items[0].Disposition.MeaningOptions[:1]
	d.Items[0].Disposition = items[0].Disposition
	d.FilterCSVProperties(items, &CSVRevision{Reading: &r})
	if len(d.CSVRepeated) != 2 || d.CSVRepeated[1].Ordinal != 0 {
		t.Fatal("no permitted correction")
	}

}

func TestCSV265Configuration(t *testing.T) {
	for _, code := range []string{"ACCESS_POLICY_REQUIRED", "CSV_ACCESS_LABEL_UNSUPPORTED"} {
		if err := CSVRejection(orchestration.RowPropose, 422, code); err != ErrCSVShape {
			t.Error(code, err)
		}
	}
	for _, code := range []string{"ROW_AUTHORITY_REQUIRED", "ROW_EXECUTION_PINS"} {
		if err := CSVRejection(orchestration.RowPropose, 422, code); err == nil || errors.Is(err, ErrCSVShape) {
			t.Error(code, err)
		}
	}
}

func TestCSV265Legacy(t *testing.T) {
	run := newLinkedRun(t, linkedWorlds()["luogo"], true)
	t.Setenv(manifest.CSVMissingTermsSetting, "false")
	r := CSVRevision{CommandKey: uuid.NewString(), State: CSVUncertain, Delivery: DeliveryUncertain, Dispatches: 1, Serial: 4, Basis: json.RawMessage(`{"contract":"ouf.row-model.v2"}`)}
	r.RequestHash, _ = mutationHash("PROPOSE", r.proposal(run.store.draft.Start))
	r.stop("OWNER_REQUEST_FAILED")
	if key, hash := r.HeldProposalClaim(run.store.draft.Start); key != r.CommandKey || len(hash) != 64 || !r.CanAdvance(r.propertyRefusal()) {
		t.Fatal("missing legacy claim")
	}
	changed := r
	changed.RequestHash = Digest("different")
	if key, _ := changed.HeldProposalClaim(run.store.draft.Start); key != "" {
		t.Fatal("accepted different request")
	}
	run.store.rev = &r
	if got, err := run.step(nil); err != nil || got.State != "HELD" {
		t.Fatal(got.State, err)
	}
	run.store.draft.CSVPropertyRefused = true
	for range 2 {
		got, err := run.step(nil)
		if err != nil || got.State != CSVRefused || got.Serial != 5 || run.proposals != 0 || !CSVEditable(got.State) {
			t.Fatal(got.State, got.Serial, err)
		}
	}
}

func TestCSV265ConstructorDuplicate(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.columns[0] = w.columns[1]
	w.columns[1].name = "lon"
	w.columns[1].fits = nil
	run := newLinkedRun(t, w, true)
	run.store.items[2].OriginalIntent = "lat"
	p := &run.cmd.Reading
	p.Fields["lon"] = p.Fields["lat"]
	*p = p.withoutUnusedNodes(map[string]bool{"n2": true})
	f := p.Fields["lat"]
	f.DependsOn = []string{"lon"}
	f.Constructor = json.RawMessage(`{"constructorId":"POINT_FROM_LAT_LON_V1","params":{},"inputs":[{"role":"lat","fieldName":"lat","reader":"DECIMAL_DOT_V1"},{"role":"lon","fieldName":"lon","reader":"DECIMAL_DOT_V1"}]}`)
	p.Fields["lat"] = f
	if _, err := run.step(run.cmd); !errors.Is(err, ErrCSVPropertyRepeated) {
		t.Fatal(err)
	}
}

func TestCSV265LinkedDelivery(t *testing.T) {
	run := newLinkedRun(t, linkedWorlds()["luogo"], true)
	j := run.assess(t, run.cmd)
	if j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason, run.paths)
	}
	bridge := run.c.Service.Gateway.(*tableAdoptionBridge)
	execute := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPropose {
			return orchestration.GatewayResponse{Status: 422, Problem: &orchestration.Problem{Status: 422, Code: "ROW_AUTHORITY_REQUIRED"}}, nil
		}
		return execute(req)
	}
	rev, err := run.step(nil)
	if err != nil || rev.State != CSVPrepared || !rev.Due.After(time.Now()) || rev.Attempts == 0 || len(rev.Reasons) != 1 || rev.Reasons[0] != orchestration.ErrCSVConfiguration.Error() {
		t.Fatal("wait", rev.State, rev.Reasons, err)
	}
	if got, err := run.step(nil); err != nil || got.Serial != rev.Serial {
		t.Fatal("early retry", err)
	}
	bridge.execute = execute
	run.store.rev.Due = time.Now().Add(-time.Second)
	got, err := run.step(nil)
	if err != nil || got.State != "VERIFYING" || got.RequestHash != rev.RequestHash || got.CommandKey != rev.CommandKey || run.proposals != 1 || len(got.Reasons) != 0 {
		t.Fatal("resume", got.State, got.Reasons, err)
	}
}
