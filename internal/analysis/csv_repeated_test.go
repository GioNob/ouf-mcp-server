package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func repeatedDraft(t *testing.T) (TableDraft, []TableReviewItem, CSVReading) {
	t.Helper()
	d, items, p := csvFixture(t)
	d.ReviewID = uuid.NewString()
	d.Start.CSV.Pin.AccessPolicyRef = csvAccessPolicy
	items[1].Disposition, items[2].Disposition = items[2].Disposition, items[1].Disposition
	pub := items[2].Disposition.Publication
	pub.SemanticID = "urn:prop:voce"
	fit := &TableCandidate{TermRef: pub.SemanticID, SubjectRef: d.RowClass.ClassRef, Path: []string{pub.SemanticID},
		Origin:            TableCandidateRef{TermRef: pub.RevisionID},
		AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash),
		TableAssessment: TableAssessment{
			Verdict: "FIT", AssessRef: "urn:assessment:3", BindingHash: strings.Repeat("a", 64), ExpiresAt: time.Now().Add(time.Hour)}}
	fit.Transform.ID = "IDENTITY"
	items[2].Disposition.Preferred = fit
	fixtureMeaning(&items[2])
	p.Nodes = json.RawMessage(`[{"id":"ente","parent":"record","portion":"","reason":"Ente","evidenceRefs":["file"],"path":[{"propertyIri":"urn:prop:ente","classIri":"urn:class:Ente","direction":"FORWARD","key":["voce"],"optionalKey":true}]}]`)
	p.Fields = map[string]CSVField{"voce": {Node: "ente", Reason: "Nome dell’ente"}}
	return d, items, p
}

func blockedNode(t *testing.T, d *TableDraft, items []TableReviewItem, p CSVReading) CSVRevision {
	t.Helper()
	r, err := BuildCSV(*d, items, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	d.Revision++ // SaveCSV advances the draft when it saves a new proposal.
	r.State = "BLOCKED"
	r.Repeated = []CSVNodeKey{{Node: 1, Step: 1, Columns: []int{3}}}
	return r
}

func TestCSVRepeatedDraftChanges(t *testing.T) {
	d, items, p := repeatedDraft(t)
	items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Motivo A"}
	r := blockedNode(t, &d, items, p)
	if c := r.nodeChoices(d, items); c == nil || c.Separate == nil {
		t.Fatal("missing choice before draft changes")
	}
	items[1].Disposition.Reason = "Motivo B"
	d.Revision++
	if r.nodeChoices(d, items) != nil {
		t.Error("offered stale choices after a reason-only edit")
	}
	items[1].Disposition.Reason = "Motivo A"
	d.Revision++
	if r.nodeChoices(d, items) != nil {
		t.Error("offered stale choices after changing a column back")
	}
}

func TestCSVRepeatedLegacyRevision(t *testing.T) {
	d, items, p := repeatedDraft(t)
	r := blockedNode(t, &d, items, p)
	raw, err := json.Marshal(csvObject{"State": r.State, "Basis": r.Basis, "Repeated": r.Repeated})
	if err != nil {
		t.Fatal(err)
	}
	var saved CSVRevision
	if json.Unmarshal(raw, &saved) != nil || saved.State != r.State || len(saved.Repeated) != 1 || string(saved.Basis) != string(r.Basis) {
		t.Fatal("could not read legacy checkpoint")
	}
	if saved.nodeChoices(d, items) != nil {
		t.Fatal("offered choices without evidence of the original draft revision")
	}
}

func TestCSVRepeatedReasons(t *testing.T) {
	for _, kind := range []string{"OPEN", "EXCLUDE", "CANDIDATE", "PROPOSE"} {
		t.Run(kind, func(t *testing.T) {
			d, items, p := repeatedDraft(t)
			items[1].Disposition = TableDisposition{Kind: kind, Reason: "Motivo della bozza"}
			p.Fields["lista"] = CSVField{Reason: "  Scelta esplicita, già verificata.  "}
			r := blockedNode(t, &d, items, p)
			c := r.nodeChoices(d, items)
			if c == nil || c.Separate == nil || c.Property == nil || !slices.Equal(c.Exclude, []int{2}) {
				t.Fatalf("lost choices: %+v", c)
			}
			for _, candidate := range []*CSVReading{c.Separate, c.Property} {
				if plan, err := d.citedPlan(candidate.cited(), items, &r); err != nil || Digest(plan) != Digest(*candidate) {
					t.Fatal("lost cited choice", err)
				}
				got, err := BuildCSV(d, items, *candidate, &r)
				if err != nil {
					t.Fatal(err)
				}
				before := previewObject(r.Basis)["plan"].(csvObject)
				after := previewObject(got.Basis)["plan"].(csvObject)
				if candidate.Fields["lista"].Reason != p.Fields["lista"].Reason ||
					Digest(before["groups"]) != Digest(after["groups"]) ||
					Digest(before["leaves"].([]any)[:2]) != Digest(after["leaves"].([]any)[:2]) ||
					candidate.Fields["voce"].Reason != p.Fields["voce"].Reason {
					t.Fatal("lost original reasons or unrelated leaves")
				}
			}
			items[1].Disposition = items[0].Disposition
			if r.nodeChoices(d, items) != nil {
				t.Fatal("accepted changed disposition")
			}
		})
	}
}

func TestCSVRepeatedCondition(t *testing.T) {
	for _, action := range []string{"INCLUDE", "EXCLUDE"} {
		t.Run(action, func(t *testing.T) {
			d, items, p := repeatedDraft(t)
			all := CSVGroup{ID: "rest", Action: "INCLUDE", Key: p.Key, Scope: "LOT", ClassIRI: d.RowClass.ClassRef, When: []CSVCondition{}, Reason: p.Reason}
			g := all
			g.ID, g.Action, g.When = "subset", action, []CSVCondition{{Field: "voce", In: []string{"A"}}}
			if action == "EXCLUDE" {
				g.Key, g.Scope, g.ClassIRI = nil, "", ""
			}
			p.Key, p.Groups = nil, []CSVGroup{all, g}
			r := blockedNode(t, &d, items, p)
			c := r.nodeChoices(d, items)
			if c == nil || c.Separate == nil || c.Property == nil || len(c.Exclude) != 0 {
				t.Errorf("EXCLUDED_CONDITION: %+v", c)
			}
			items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVNodeExclusion}
			p.Nodes, p.Fields = nil, nil
			if _, err := BuildCSV(d, items, p, &r); err == nil {
				t.Error("excluded condition accepted")
			}
		})
	}
}

func TestCSVRepeatedReferences(t *testing.T) {
	for _, use := range []string{"dependsOn", "point", "nodeKey", "evidence", "parent", "recordGroup"} {
		t.Run(use, func(t *testing.T) {
			d, items, p := repeatedDraft(t)
			switch use {
			case "dependsOn", "point":
				pub := *items[0].Disposition.Publication
				pub.SemanticID = "urn:prop:position"
				items[1].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: &pub}
				fixtureMeaning(&items[1])
				f := CSVField{DependsOn: []string{"voce"}}
				if use == "point" {
					f.Constructor = json.RawMessage(`{"constructorId":"POINT_FROM_LAT_LON_V1","params":{},"inputs":[{"role":"lat","fieldName":"lista","reader":"DECIMAL_DOT_V1"},{"role":"lon","fieldName":"voce","reader":"DECIMAL_DOT_V1"}]}`)
				}
				p.Fields["lista"] = f
			default:
				var nodes []csvObject
				if err := json.Unmarshal(p.Nodes, &nodes); err != nil {
					t.Fatal(err)
				}
				step := csvObject{"direction": "FORWARD", "propertyIri": "urn:prop:other", "classIri": d.RowClass.ClassRef, "key": []string{}, "optionalKey": false}
				other := csvObject{"id": "other", "parent": "record", "portion": "", "path": []csvObject{step}, "reason": "Altro", "evidenceRefs": []string{"file"}}
				switch use {
				case "nodeKey":
					step["key"] = []string{"voce"}
				case "recordGroup":
					step["key"], step["recordGroup"], step["identityScope"] = []string{"voce"}, "all", "LOT"
				case "evidence":
					other["evidenceRefs"] = []string{"assessment-2"}
				case "parent":
					other["parent"] = "ente"
				}
				p.Nodes, _ = json.Marshal(append(nodes, other))
			}
			r := blockedNode(t, &d, items, p)
			c := r.nodeChoices(d, items)
			if c == nil || c.Separate == nil || len(c.Exclude) != 0 || (c.Property == nil) != (use == "parent") {
				t.Fatalf("unsafe or missing choices: %+v", c)
			}
		})
	}
}

func TestCSVRepeatedKeysAndMaterial(t *testing.T) {
	d, items, p := repeatedDraft(t)
	key := items[0].Disposition
	items[0].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVNodeExclusion}
	if _, err := BuildCSV(d, items, p, nil); SafeError(err) != CSVKeyPropertyRequired {
		t.Fatal("excluded record key", err)
	}
	t.Setenv(localSetting, "true")
	items[0].Disposition = key
	p.Fields["sigla"] = CSVField{Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}
	if _, err := BuildCSV(d, items, p, nil); err != ErrRecordPropertyRequired {
		t.Fatal("only linked property", err)
	}
	p.Fields["lista"] = CSVField{NativeList: json.RawMessage(`{"kind":"LIST"}`)}
	if _, err := BuildCSV(d, items, p, nil); err != ErrRecordPropertyRequired {
		t.Fatal("list identifier counted as record property", err)
	}
	delete(p.Fields, "lista")
	items[1].Disposition = key
	r := blockedNode(t, &d, items, p)
	c := r.nodeChoices(d, items)
	if c == nil || c.Separate == nil || c.Property == nil || !slices.Equal(c.Exclude, []int{2}) {
		t.Fatalf("independent local identity and record property: %+v", c)
	}
}

// The rest of the path accepts a proof that was good when the verification
// started. The choice that keeps the data on the row must not expire earlier.
func TestCSVRepeatedPropertyProofAge(t *testing.T) {
	for _, valid := range []bool{true, false} {
		d, items, p := repeatedDraft(t)
		r := blockedNode(t, &d, items, p)
		r.Started = time.Now().Add(-time.Hour)
		items[2].Disposition.Preferred.ExpiresAt = r.Started.Add(-time.Second)
		if valid {
			items[2].Disposition.Preferred.ExpiresAt = r.Started.Add(time.Minute)
		}
		if c := r.nodeChoices(d, items); c == nil || c.Separate == nil || (c.Property != nil) != valid {
			t.Fatalf("proof valid at the start %v: %+v", valid, c)
		}
	}
}
