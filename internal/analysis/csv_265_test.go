package analysis

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSV265Group(t *testing.T) {
	for _, tc := range []struct{ node, id string }{{"record", "POINT_FROM_LAT_LON_V1"}, {"ente", "POINT_FROM_LAT_LON_V1"}, {"record", "TEXT_JOIN_V1"}} {
		node := tc.node
		t.Run(tc.id+"/"+node, func(t *testing.T) {
			d, items, r := repeatedDraft(t)
			if node == "record" {
				r.Fields = nil
				r.Nodes = nil
			}
			before, err := BuildCSV(d, items, r, nil)
			if err != nil {
				t.Fatal(err)
			}
			before.State, before.Feedback = "CHANGES_REQUESTED", []CSVFeedback{{Section: "SEMANTIC", Comment: "Unisci le colonne."}}
			pub := items[2].Disposition.Publication
			g := &TableGroup{Ref: "urn:group", Kind: "GEOMETRY", SubjectRef: d.RowClass.ClassRef, Path: []string{pub.SemanticID}, Publication: pub, Members: []TableGroupMember{{1, "lat", "DECIMAL_DOT_V1"}, {2, "lon", "DECIMAL_DOT_V1"}}, Transform: TableTransform{ID: "POINT_FROM_LAT_LON_V1", Version: 1}, Evidence: []json.RawMessage{json.RawMessage(`"valid"`)}}
			if tc.id == "TEXT_JOIN_V1" {
				g.Kind = "ADDRESS"
				g.Transform = TableTransform{ID: tc.id, Version: 1, Args: json.RawMessage(`{"separator":" "}`)}
				g.Members = []TableGroupMember{{1, "street", "IDENTITY"}, {2, "number", "IDENTITY"}}
			}
			r.Fields = map[string]CSVField{}
			c := items[2].Disposition.Preferred
			c.Group, c.Transform = g, g.Transform
			for _, m := range g.Members {
				i := &items[m.Ordinal]
				i.Disposition = TableDisposition{Kind: "GROUP", GroupRef: g.Ref, Group: g, Role: m.Role, Preferred: c}
				r.Fields[i.Name] = CSVField{Node: node}
			}
			for _, i := range items {
				d.Items = append(d.Items, TableItem{Ordinal: i.Ordinal, Name: i.Name, Disposition: i.Disposition})
			}
			d.FilterCSVProperties(items, &CSVRevision{Reading: &r})
			if d.CSVRepeated != nil || r.PropertyConflict(items, 1, items[1].Disposition) != nil {
				t.Error("group conflict")
			}
			if _, err := buildCSV(d, items, r, nil, true); err != nil {
				t.Error("preview", err)
			}
			rev, err := BuildCSV(d, items, r, nil)
			if err != nil {
				t.Fatal("plan", err)
			}
			leaves := previewObject(rev.Basis)["plan"].(csvObject)["leaves"].([]any)
			if leaves[1].(csvObject)["constructor"] == nil || leaves[2].(csvObject)["constructor"] != nil {
				t.Fatal(leaves)
			}
			r.Answer = "Un unico valore."
			corrected, err := BuildCSV(d, items, r, &before)
			if err != nil {
				t.Fatal("correction", err)
			}
			change := previewObject(corrected.Basis)["plan"].(csvObject)["change"].(csvObject)
			// RowModel.collisions counts the pair because the targets differed before.
			if want := []any{[]any{items[1].Name, items[2].Name}}; !reflect.DeepEqual(change["newCollisions"], want) {
				t.Errorf("newCollisions = %v, want %v", change["newCollisions"], want)
			}
			items[0].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: pub}
			fixtureMeaning(&items[0])
			if _, err = BuildCSV(d, items, r, nil); !errors.Is(err, ErrCSVPropertyRepeated) {
				t.Fatal("outside", err)
			}
		})
	}
}

func TestCSV265Protected(t *testing.T) {
	d, items, r := repeatedDraft(t)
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
	for _, code := range []string{"ROW_AUTHORITY_REQUIRED", "ROW_EXECUTION_PINS", "ACCESS_POLICY_REQUIRED", "CSV_ACCESS_LABEL_UNSUPPORTED"} {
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

func TestCSV265LinkedDelivery(t *testing.T) {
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

func TestCSV265StoredGroupDelivery(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.columns[0] = w.columns[1]
	w.columns[1].name = "lon"
	w.columns[1].fits = nil
	run := newLinkedRun(t, w, true)
	p := &run.cmd.Reading
	p.Fields["lon"] = p.Fields["lat"]
	*p = p.withoutUnusedNodes(map[string]bool{"n2": true})
	pub := run.active[w.columns[0].found[0]]
	g := &TableGroup{Ref: "urn:group", Kind: "GEOMETRY", SubjectRef: w.root, Path: []string{pub.SemanticID}, Publication: &pub, Members: []TableGroupMember{{1, "lat", "DECIMAL_DOT_V1"}, {2, "lon", "DECIMAL_DOT_V1"}}, Transform: TableTransform{ID: "POINT_FROM_LAT_LON_V1", Version: 1, Args: json.RawMessage(`{}`)}, Evidence: []json.RawMessage{json.RawMessage(`"valid"`)}}
	c := *run.store.items[0].Disposition.Preferred
	c.TableAssessment = liveAssessment(w.root, pub.SemanticID, run.active)
	c.Origin = TableCandidateRef{TermRef: pub.RevisionID}
	c.Group, c.Transform, c.TermRef, c.Path = g, g.Transform, pub.SemanticID, g.Path
	for _, m := range g.Members {
		run.store.items[m.Ordinal].Disposition = TableDisposition{Kind: "GROUP", GroupRef: g.Ref, Group: g, Role: m.Role, Preferred: &c}
	}
	j := run.assess(t, run.cmd)
	if j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason, run.paths)
	}
	requireMeaningDelivery(t, run, 1)
	leaves := previewObject(run.store.rev.Basis)["plan"].(csvObject)["leaves"].([]any)
	if leaves[1].(csvObject)["constructor"] == nil || leaves[2].(csvObject)["constructor"] != nil {
		t.Fatal("lost group")
	}
}
