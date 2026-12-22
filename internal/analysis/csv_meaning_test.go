package analysis

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// Downstream workflow fixtures start with a verified, matching published label.
func matchingLabel(t *testing.T, d TableDraft, name string, disp TableDisposition, sources []TableWorkOption) TableDisposition {
	t.Helper()
	if !disp.NeedsMeaning() {
		return disp
	}
	p := d.Start.CSV.OriginalProperty(*disp.Preferred, sources)
	if p == nil {
		t.Fatal("missing publication")
	}
	d.Items = []TableItem{{Name: name, Disposition: disp, Sources: sources}}
	d.RowClass.MeaningCache = map[string]CSVMeaningText{meaningKey(*p): {Label: name}}
	d.resolveMeanings(time.Now(), func(csvObject) ([]csvCatalogTerm, error) { t.Fatal("redundant catalog call"); return nil, nil })
	if d.Items[0].Disposition.Kind != "PUBLISHED" {
		t.Fatal("label not accepted", name)
	}
	return d.Items[0].Disposition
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
	if !d.resolveMeanings(now, search) || calls != 1 || d.resolveMeanings(now, search) {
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
	leaf, err := d.Start.CSV.csvLeaf(items[0], CSVField{Reason: "generico"}, true)
	if err != nil || leaf["reason"] != choice.Reason {
		t.Fatal(err, leaf)
	}
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache = nil
	if !d.resolveMeanings(now, func(csvObject) ([]csvCatalogTerm, error) { return nil, ErrUnavailable }) || d.Items[0].Disposition.ReasonCode != CSVMeaningRequired {
		t.Fatal("no label")
	}
	item.Name = "codicePlesso"
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache = map[string]CSVMeaningText{meaningKey(*p): {Label: "Codice plesso"}}
	if !d.resolveMeanings(now, search) || calls != 1 || d.Items[0].Disposition.Kind != "PUBLISHED" {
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
	d.resolveMeanings(now, nil)
	if v := d.Items[0].Disposition; v.Kind != "PUBLISHED" || v.Preferred.TermRef != b.SemanticID || len(v.Alternatives) != 1 {
		t.Fatal(v)
	}
	d.Items = []TableItem{item}
	d.RowClass.MeaningCache[meaningKey(a)] = CSVMeaningText{Label: "nome"}
	d.resolveMeanings(now, nil)
	if v := d.Items[0].Disposition; v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 2 {
		t.Fatal(v)
	}
}
