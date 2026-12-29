package analysis

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const offerA = `{"rangeIri":"urn:r","schemeIri":"urn:a","label":"Finiture"}`
const offerB = `{"rangeIri":"urn:q","schemeIri":"urn:b","label":"Materiali"}`

func vocabularyAssessment(active map[string]PublishedMatch, offers string) TableAssessment {
	a := liveAssessment("urn:root", "urn:p", active)
	a.Evidence = []json.RawMessage{json.RawMessage(`{"code":"CODELIST_RESOLUTION_REQUIRED","ordinal":1,"details":{"propertyIri":"urn:p","schemes":[` + offers + `],"truncated":false}}`)}
	return a
}
func TestVocabularyEvidence(t *testing.T) {
	d, _, _ := csvFixture(t)
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	var src csvSource
	json.Unmarshal(d.Start.CSV.Source, &src)
	name := src.Projection.Header[1]
	d.Start.CSV.Pin.Extensions = []string{"ouf.codelist.v1"}
	run := func(a TableAssessment) TableWorkResult {
		raw, _ := json.Marshal(a)
		return tableAssessResult(TableWork{ClassRef: "urn:root", Start: d.Start}, TableWorkItem{Name: name, Ordinal: 1, State: TableWorkState{Options: []TableWorkOption{{TermRef: "urn:p", RequestID: "request"}}}}, raw, time.Now())
	}
	t.Setenv(manifest.CodelistSetting, "false")
	off := run(vocabularyAssessment(nil, offerA))
	if wire, _ := json.Marshal(off); strings.Contains(string(wire), "CODELIST_RESOLUTION_REQUIRED") || strings.Contains(string(wire), "Finiture") {
		t.Error("disabled evidence retained")
	}
	if off.Disposition.Preferred != nil {
		t.Error("FIT without extension")
	}
	if run(liveAssessment("urn:root", "urn:p", nil)).Disposition.Preferred == nil {
		t.Error("ordinary FIT lost")
	}
	t.Setenv(manifest.CodelistSetting, "true")
	for _, bad := range []string{"", offerA + "," + offerA, offerB + "," + offerA, strings.Replace(offerA, "Finiture", strings.Repeat("x", 257), 1), strings.Replace(offerA, "urn:a", "bad", 1)} {
		if run(vocabularyAssessment(nil, bad)).BlockCode != InvalidOwner {
			t.Error("accepted malformed schemes")
		}
	}
	a := vocabularyAssessment(nil, offerA)
	for _, pair := range [][2]string{{"urn:p", "urn:z"}, {"ordinal\":1", "ordinal\":0"}, {"false", "null"}, {"truncated", "values"}} {
		b := a
		b.Evidence = []json.RawMessage{json.RawMessage(strings.Replace(string(a.Evidence[0]), pair[0], pair[1], 1))}
		if run(b).BlockCode != InvalidOwner {
			t.Error(pair)
		}
	}
	for _, extra := range []json.RawMessage{a.Evidence[0], json.RawMessage(`{"code":"VERIFIED_OBJECT_VALUE_CLASS"}`)} {
		b := a
		b.Evidence = append(b.Evidence, extra)
		if run(b).BlockCode != InvalidOwner {
			t.Error("conflicting evidence")
		}
	}
	linked := a
	link := liveAssessment("urn:root", "urn:link", nil).Terms[1]
	link.Role = "LINK"
	linked.Terms = []CSVTerm{a.Terms[0], link, a.Terms[1]}
	raw, _ := json.Marshal(linked)
	other := TableCandidate{SubjectRef: "urn:root", TermRef: "urn:p", Path: []string{"urn:link", "urn:p"}}
	if !other.decodeAssessment(raw, d.Start.CSV, 1, name, nil, time.Now()) || other.Verdict == "FIT" || other.Codelist != nil {
		t.Fatal("linked path")
	}
	c := run(a).Disposition.Preferred
	if c == nil || c.Codelist == nil || !c.Codelist.Hypothesis() || previewObject(c.Codelist.Proposal)["field"] != name {
		t.Fatal("missing proposal")
	}
}

func TestVocabularyRenewAndDeliver(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	w := linkedWorld{"urn:root", "urn:key", []linkedColumn{{"finitura", "", "urn:root", []string{"urn:p"}, nil}, {"nome", "", "urn:root", []string{"urn:name"}, nil}}}
	r := newLinkedRun(t, w, true)
	r.alternateKey = "urn:name"
	d := &r.store.draft
	pin := &d.Start.CSV.Pin
	pin.Extensions = []string{"ouf.codelist.v1"}
	pin.FileHash, pin.SharedLists, pin.Points, pin.Generation = "", nil, nil, "urn:release"
	src := previewObject(d.Start.CSV.Source)
	delete(src["observed"].(csvObject), "fileHash")
	for _, v := range src["projection"].(csvObject)["columns"].(csvObject) {
		delete(v.(csvObject), "description")
	}
	for _, v := range src["observed"].(csvObject)["columns"].(csvObject) {
		delete(v.(csvObject), "frequencies")
		delete(v.(csvObject), "frequenciesHash")
	}
	d.Start.CSV.Source, _ = json.Marshal(src)
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	original := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPin {
			raw, _ := json.Marshal(pin)
			p := previewObject(raw)
			delete(p, "fileHash")
			delete(p, "points")
			delete(p, "sharedLists")
			return liveResponse(p), nil
		}
		if req.RowOperation == orchestration.RowPropose && !strings.Contains(string(req.Arguments), "urn:b") {
			t.Fatal("lost selected scheme")
		}
		return original(req)
	}
	assess := func() TableAssessment { return vocabularyAssessment(r.active, offerA+","+offerB) }
	r.refuse = func(term string) *orchestration.GatewayResponse {
		if term == "urn:p" {
			v := liveResponse(assess())
			return &v
		}
		return nil
	}
	item := &r.store.items[1]
	raw, _ := json.Marshal(assess())
	got := tableAssessResult(TableWork{ClassRef: w.root, Start: d.Start, CatalogHash: d.CatalogHash}, TableWorkItem{Name: item.Name, Ordinal: 1, State: TableWorkState{Options: item.Search.Sources, Sources: item.Search.Sources}}, raw, time.Now())
	c := got.Disposition.Preferred
	if c == nil || c.Codelist == nil || !got.Disposition.NeedsMeaning() {
		t.Fatal("missing hypothesis", got.BlockCode)
	}
	item.Search = got.State
	item.Search.Sources[0].Meaning = &CSVMeaningText{Label: "Rivestimento"}
	selected, ok := (CSVTerms{}).SelectFIT(item.Search, 1, c.AssessRef, time.Now())
	if !ok || !selected.NeedsMeaning() {
		t.Fatal("direct ADOPT")
	}
	d.Items = []TableItem{{Ordinal: 1, Name: item.Name, Disposition: selected, Sources: item.Search.Sources}}
	d.RowClass.MeaningCache = nil
	d.lookupMeanings(nil, nil)
	selected = d.Items[0].Disposition
	item.Disposition, ok = selected.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: c.AssessRef, Reason: "Confermo la proprietà."}, time.Now())
	if !ok {
		t.Fatal("meaning")
	}
	plan := &r.cmd.Reading
	plan.Nodes = nil
	plan.Fields = map[string]CSVField{}
	check := func(want error) {
		t.Helper()
		if _, err := BuildCSV(*d, r.store.items, *plan, nil); err != want {
			t.Fatalf("got %v want %v", err, want)
		}
	}
	check(ErrCSVVocabulary)
	t.Run("open neighbour", func(t *testing.T) {
		for _, n := range []int{2, 0} {
			saved := r.store.items[n].Disposition
			r.store.items[n].Disposition = TableDisposition{Kind: "OPEN"}
			_, err := r.step(r.cmd)
			r.store.items[n].Disposition = saved
			item = &r.store.items[1]
			if err != ErrCSVVocabulary || d.Terms != nil {
				t.Fatalf("open column %d: plan admitted before correction: %v", n, err)
			}
		}
	})
	old := item.Disposition
	item.Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Non pertinente."}
	check(nil)
	item.Disposition = old
	proposal := strings.Replace(string(c.Codelist.Proposal), "urn:a", "urn:b", 1)
	plan.Fields[item.Name] = CSVField{Codelist: json.RawMessage(proposal)}
	check(ErrCSVVocabulary)
	proposal = strings.Replace(proposal, `"spaces":"PRESERVE"`, `"spaces":"TRIM_ASCII"`, 1)
	proposal = strings.Replace(proposal, `"criterion":"NOTATION"`, `"criterion":"NOTATION_LEVEL","level":"urn:level"`, 1)
	proposal = strings.Replace(proposal, "urn:r\"", "urn:q\"", 1)
	plan.Fields[item.Name] = CSVField{Codelist: json.RawMessage(proposal)}
	check(nil)
	item.Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Hour)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason, j.Index, r.paths)
	}
	fresh := r.store.items[1].Disposition.Preferred
	if fresh.AssessRef == c.AssessRef || fresh.Codelist == nil {
		t.Fatal("renewal")
	}
	requireMeaningDelivery(t, r, 1)
}
