package analysis

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const frozenDir = "../../contracts/ouf.codelist.v1/"

func frozenBytes(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(frozenDir + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mutateVector(t *testing.T, target any, path []string, set json.RawMessage, remove bool) any {
	t.Helper()
	key := strings.ReplaceAll(strings.ReplaceAll(path[0], "~1", "/"), "~0", "~")
	switch v := target.(type) {
	case csvObject:
		if len(path) > 1 {
			v[key] = mutateVector(t, v[key], path[1:], set, remove)
		} else if remove {
			delete(v, key)
		} else {
			v[key] = set
		}
		return v
	case []any:
		i, err := strconv.Atoi(key)
		if err != nil || i < 0 || i >= len(v) {
			t.Fatal(path)
		}
		if len(path) > 1 {
			v[i] = mutateVector(t, v[i], path[1:], set, remove)
		} else if remove {
			v = append(v[:i], v[i+1:]...)
		} else {
			v[i] = set
		}
		return v
	}
	t.Fatal(path)
	return nil
}

func TestCodelistFrozen(t *testing.T) {
	var index struct{ Files map[string]string }
	if json.Unmarshal(frozenBytes(t, "manifest.json"), &index) != nil || len(index.Files) != 31 {
		t.Fatal("manifest", len(index.Files))
	}
	for name, want := range index.Files {
		raw := frozenBytes(t, name)
		if fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != want {
			t.Fatal(name)
		}
		if !strings.HasPrefix(name, "vectors/") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			var vector struct {
				Proposal, Summary json.RawMessage
				Schema            struct{ Fields []string }
				Reject            []struct {
					Path   string
					Set    json.RawMessage
					Remove bool
				}
			}
			if err := json.Unmarshal(raw, &vector); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(name, "16-legacy") {
				if len(vector.Proposal) != 0 {
					t.Fatal("legacy")
				}
				return
			}
			known := map[string]bool{}
			for _, f := range vector.Schema.Fields {
				known[f] = true
			}
			if !validProposal(vector.Proposal) {
				t.Fatal("proposal")
			}
			if _, err := parseSummary(vector.Summary, known); err != nil {
				t.Fatal(err)
			}
			for _, reject := range vector.Reject {
				path := strings.Split(reject.Path, "/")[1:]
				var doc csvObject
				if err := json.Unmarshal(raw, &doc); err != nil {
					t.Fatal(err)
				}
				mutateVector(t, doc, path, reject.Set, reject.Remove)
				// Other modules own publication, resolution and recovery. Their
				// negative examples must leave the MCP projection unchanged.
				if path[0] != "proposal" && path[0] != "summary" {
					var original csvObject
					if json.Unmarshal(raw, &original) != nil || Digest(doc["proposal"]) != Digest(original["proposal"]) || Digest(doc["summary"]) != Digest(original["summary"]) {
						t.Fatal(reject.Path)
					}
					continue
				}
				bad, _ := json.Marshal(doc[path[0]])
				if path[0] == "proposal" {
					if validProposal(bad) {
						t.Error(reject.Path)
					}
				} else if _, err := parseSummary(bad, known); err == nil {
					t.Error(reject.Path)
				}
			}
		})
	}
}

func confirmProposal(d TableDraft, item *TableReviewItem, proposal csvObject) {
	item.Disposition = TableDisposition{Kind: "PUBLISHED", Publication: &PublishedMatch{
		SemanticID: proposal["propertyIri"].(string), SemanticVersion: "1",
		RevisionID: d.Start.CSV.ModelID, PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID,
	}}
	fixtureMeaning(item)
	item.Disposition.ReasonCode = CSVMeaningChosen
	item.Disposition.Reason = "Confermo la proprietà per la colonna dei codici."
}

func TestCodelistV39(t *testing.T) {
	t.Setenv(localSetting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	d, items, reading := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
	proposal := previewObject(frozenBytes(t, "vectors/01-notation-new-code/case.json"))["proposal"].(csvObject)
	field := items[1].Name
	proposal["field"] = field
	confirmProposal(d, &items[1], proposal)
	raw, _ := json.Marshal(proposal)
	reading.Fields[field] = CSVField{Codelist: raw}
	r, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	leaves := previewObject(r.Basis)["plan"].(csvObject)["leaves"].([]any)
	if leaves[0].(csvObject)["target"].(csvObject)["role"] != "LOCAL_KEY" || leaves[1].(csvObject)["reader"] != "VALUE_MAP_V2" {
		t.Fatal("key changed")
	}
}

func TestCodelistV01V16V37(t *testing.T) {
	d, items, reading := csvFixture(t)
	var v struct{ Proposal, Summary csvObject }
	if err := json.Unmarshal(frozenBytes(t, "vectors/10-partial-coverage/case.json"), &v); err != nil {
		t.Fatal(err)
	}
	name := items[2].Name
	v.Proposal["field"], v.Summary["field"] = name, name
	raw, _ := json.Marshal(v.Proposal)
	reading.Fields = map[string]CSVField{name: {Codelist: raw}}
	t.Setenv(manifest.CodelistSetting, "false")
	if _, err := BuildCSV(d, items, reading, nil); err == nil {
		t.Fatal("disabled")
	}
	t.Setenv(manifest.CodelistSetting, "true")
	if _, err := BuildCSV(d, items, reading, nil); err != ErrConflict {
		t.Fatal("unconfirmed property", err)
	}
	confirmProposal(d, &items[2], v.Proposal)
	r, err := BuildCSV(d, items, reading, nil)
	if err != nil || !r.HasProposals() {
		t.Fatal("proposal", err)
	}
	r.State = "VERIFYING"
	reply := csvObject{"analysisId": d.Start.ID, "practiceRef": d.Start.CSV.Pin.PracticeRef, "state": "PASS", "version": r.OwnerVersion + 1, "next": csvObject{"contract": "ouf.next-step.v1", "action": "POLL"}, "basisHash": r.BasisHash, "revision": r.Revision, "verifiedReceiptRef": d.Start.CSV.Pin.PracticeRef, "verifiedCatalog": d.Start.CSV.Pin.Catalog, "evidenceVerified": true, "codelistSummaries": []csvObject{v.Summary}}
	v.Summary["original"] = "SYNTHETIC_PRIVATE"
	body, _ := json.Marshal(reply)
	if r.verified(d.Start, body) == nil {
		t.Fatal("accepted original")
	}
	delete(v.Summary, "original")
	body, _ = json.Marshal(reply)
	if err := r.verified(d.Start, body); err != nil || r.State != "PASS" || len(r.CodelistSummaries) != 1 {
		t.Fatal(err, r.State)
	}
}

func TestCodelistPropertyChoice(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	var fixture struct{ Proposal json.RawMessage }
	if err := json.Unmarshal(frozenBytes(t, "vectors/01-notation-new-code/case.json"), &fixture); err != nil {
		t.Fatal(err)
	}
	c := TableCandidate{TermRef: previewObject(fixture.Proposal)["propertyIri"].(string), TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:fit", ExpiresAt: time.Now().Add(time.Hour), Codelist: &TableCodelist{Proposal: fixture.Proposal}}}
	got := tableNextOption(&CSVBinding{}, TableWorkResult{State: TableWorkState{Assessments: []TableCandidate{c}}}, TableWorkOption{}, "", time.Now())
	d := got.Disposition
	if !d.NeedsMeaning() {
		t.Fatal("hypothesis skipped property choice")
	}
	d.ReasonCode = CSVMeaningRequired
	d.MeaningOptions = []CSVMeaningOption{{TermRef: c.TermRef, AssessRef: c.AssessRef, CSVMeaningText: CSVMeaningText{Label: "Provincia"}}}
	choice := TableChange{Action: "ADOPT", AssessRef: c.AssessRef}
	if _, ok := d.ChooseMeaning(got.State, nil, choice, time.Now()); ok {
		t.Fatal("no reason")
	}
	choice.Reason = "Confermo la proprietà."
	if selected, ok := d.ChooseMeaning(got.State, nil, choice, time.Now()); !ok || !selected.hasMeaning() {
		t.Fatal("unusable confirmed field")
	}
}

func TestCodelistRowsWithoutDistinct(t *testing.T) {
	s := CodelistSummary{Contract: "ouf.codelist.summary.v1", Field: "f1", Status: "VERIFIED"}
	s.Rows.Total, s.Rows.Matched = 10, 10
	for _, distinct := range []int64{0, 1} {
		s.Distinct.Total, s.Distinct.Matched = distinct, distinct
		raw, _ := json.Marshal(s)
		if _, err := parseSummary(raw, map[string]bool{s.Field: true}); (err == nil) != (distinct > 0) {
			t.Errorf("distinct=%d: %v", distinct, err)
		}
	}
}
