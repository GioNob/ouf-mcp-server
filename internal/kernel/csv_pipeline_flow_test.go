package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type pipelineJourney struct{ journeyStore }

func (s pipelineJourney) SaveCSVMeanings(_ context.Context, _ analysis.Scope, _ string, d analysis.TableDraft, changed []int) error {
	if d.Revision != s.draft.Revision {
		return analysis.ErrConflict
	}
	for _, item := range d.Items {
		if slices.Contains(changed, item.Ordinal) {
			s.items[item.Ordinal].Disposition = item.Disposition
		}
	}
	if p := d.RowClass.Pipeline; p != nil {
		// Simulate a completed national search with no further candidates.
		for _, n := range p.Dispatch {
			s.items[n].Search.RequestID = uuid.NewString()
		}
	}
	raw, err := json.Marshal(d.RowClass)
	if err != nil {
		return err
	}
	s.draft.RowClass = analysis.TableRowClass{}
	s.draft.Revision++
	return json.Unmarshal(raw, &s.draft.RowClass)
}

func TestPipelineCollectiveDecisionToPlan(t *testing.T) {
	for _, setting := range []string{manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, manifest.RowModelSetting, manifest.RowModelV2Setting, analysis.FileUnitBatchSetting} {
		t.Setenv(setting, "true")
	}
	// Admission budgets follow the calendar minute. Start at every distance
	// from its end that this flow can cross, one owner call (200 ms) apart.
	// The last start leaves the whole flow within one minute.
	for _, enabled := range []string{"false", "true"} {
		for calls := range 8 {
			left := time.Millisecond + time.Duration(calls)*200*time.Millisecond
			t.Run("codelist="+enabled+"/minuteLeft="+left.String(), func(t *testing.T) {
				t.Setenv(manifest.CodelistSetting, enabled)
				synctest.Test(t, func(t *testing.T) {
					time.Sleep(time.Minute - left)
					pipelineCollectiveDecisionToPlan(t)
				})
			})
		}
	}
}

func pipelineCollectiveDecisionToPlan(t *testing.T) {
	type obj = nextstep.Object
	const (
		name      = "urn:specimen:Sede:name"
		at        = "urn:specimen:Sede:at"
		in        = "urn:specimen:Address:in"
		address   = "urn:specimen:Address"
		town      = "urn:specimen:Town"
		text      = "urn:specimen:Address:text"
		universal = "http://www.w3.org/2002/07/owl#Thing"
	)
	table := journeyWithColumns(t, "tutti", []journeyColumn{
		{"matricola", "", 40, 0}, {"nome ente", "name", 25, 0}, {"località", "", 12, 0}, {"recapito", "", 19, 0}, {"appunti", "", 4, 0},
	})
	store := pipelineJourney{table.store}
	owner := table.owner
	for _, id := range []string{address, town, at, in, text} {
		owner.active[id] = analysis.PublishedMatch{SemanticID: id, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: owner.pin.Catalog.PublicationSetID}
	}
	owner.relationships = map[string]bool{at: true, in: true}
	i := table.identity
	i.Scopes = append(i.Scopes, "ouf.semantic.search")
	store.start.Authority = analysis.BatchAuthorityBinding(i)
	store.draft.Start.Authority = store.start.Authority
	ctx := analysis.WithBatchMandateGateway(t.Context(), pathMandate{&mandateTestIssuer{}, store.csvStore})
	ctx = context.WithValue(ctx, identityKey{}, requestIdentity{Identity: i})
	item := &store.items[1]
	item.Disposition.ReasonCode = analysis.CSVMeaningLookup
	item.Disposition.Reason = ""
	item.Disposition.MeaningOptions = nil
	item.Search.Sources = []analysis.TableWorkOption{{TermRef: name, Publication: item.Disposition.Publication}}
	term := func(id, label, domain, target string) obj {
		p := owner.active[id]
		definition := obj{"domainRefs": []string{domain}}
		kind := "PROPERTY"
		if target != "" {
			kind = "RELATIONSHIP"
			definition["rangeRefs"] = []string{target}
		}
		return obj{"semantic_id": id, "semantic_version": p.SemanticVersion, "revision_id": p.RevisionID, "publication_set_id": p.PublicationSetID, "artifact_type": kind, "status": "ACTIVE", "label": obj{"it": label}, "definition": definition}
	}
	table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var a obj
		if err := json.Unmarshal(r.Arguments, &a); err != nil {
			t.Fatal(err)
		}
		if !r.CSVPublication && a["semanticId"] == name && a["revisionId"] == owner.active[name].RevisionID && a["publicationSetId"] == owner.pin.Catalog.PublicationSetID {
			detail := term(name, "nome ente", universal, "")
			detail["definition"].(obj)["text"] = "Nome ufficiale"
			return batchDecisionOwnerReply(detail)
		}
		switch r.CapabilityID {
		case "ouf.semantic.search":
			results := []obj{}
			switch {
			case a["domain"] == nil && a["q"] == "recapito":
				results = append(results, term(at, "recapito", universal, address))
			case a["domain"] == nil && a["q"] == "località":
				results = append(results, term(name, "nome", universal, ""))
			case a["domain"] == address && a["type"] == nil:
				results = append(results, term(text, "testo completo", address, ""), term(in, "città", address, town))
			}
			return batchDecisionOwnerReply(results)
		case "ouf.semantic.discovery.assess":
			path := a["target"].(obj)["path"].([]any)
			leaf := path[len(path)-1].(string)
			proof := owner.assess(leaf)
			terms := proof.Terms[:1:1]
			for _, rel := range path[:len(path)-1] {
				id := rel.(string)
				cl := map[string]string{at: address, in: town}[id]
				if cl == "" {
					t.Fatal(path)
				}
				edge, dest := owner.assess(id).Terms[1], owner.assess(cl).Terms[1]
				edge.Role, edge.ArtifactType = "LINK", "RELATIONSHIP"
				dest.Role, dest.ArtifactType = "RANGE_CLASS", "CLASS"
				terms = append(terms, edge, dest)
			}
			proof.Terms = append(terms, proof.Terms[1])
			return batchDecisionOwnerReply(proof)
		}
		return owner.execute(r)
	})
	server, _, _, _ := csvSearchFixture(t)
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	c := analysis.Coordinator{Manifest: snap, Store: store, Service: table.svc}
	var questions []string
	cursor := ""
	reads := 0
	for reads < 100 {
		reads++
		rev := store.draft.Revision
		res := server.readTableMCP(ctx, c, i, table.id, tableDraftView, cursor)
		if res.IsError {
			t.Fatal(reads, res.StructuredContent)
		}
		next := res.Meta[batchNextMeta].(obj)
		switch next["reasonCode"] {
		case "ANALYSIS_NEXT_PAGE":
			nextCursor := next["arguments"].(obj)["cursor"].(string)
			if nextCursor == cursor {
				t.Fatal("cursor did not advance")
			}
			cursor = nextCursor
			continue
		case analysis.CSVMeaningLookup:
			if rev == store.draft.Revision {
				t.Fatal("stalled", reads, next)
			}
			continue
		case analysis.CSVMeaningRequired:
			questions = append(questions, "meanings")
			if store.draft.RowClass.Pipeline.Pending() {
				t.Fatal("early question")
			}
			args := next["alternatives"].([]obj)[0]["arguments"].(obj)
			if proposed := args["decisions"].([]obj); len(proposed) != 3 {
				t.Fatal("incomplete question", proposed)
			}
			// Choose only from the public, revision-bound offers. The private
			// assessment paths are checked after the decision.
			var rows []analysis.TableItem
			for {
				var page struct{ TableDraft analysis.TableDraft }
				raw, err := json.Marshal(res.StructuredContent)
				if err != nil || res.IsError {
					t.Fatal("draft page", err)
				}
				if err := json.Unmarshal(raw, &page); err != nil {
					t.Fatal(err)
				}
				rows = append(rows, page.TableDraft.Items...)
				if page.TableDraft.NextCursor == "" {
					break
				}
				if page.TableDraft.NextCursor == cursor || reads >= 100 {
					t.Fatal("stalled while reading the offers")
				}
				cursor = page.TableDraft.NextCursor
				reads++
				res = server.readTableMCP(ctx, c, i, table.id, tableDraftView, cursor)
			}
			if len(rows) != 5 {
				t.Fatal("incomplete public draft", len(rows))
			}
			labels := []string{"", "nome ente", "recapito → città → nome", "recapito → testo completo", ""}
			var changes []obj
			for _, row := range rows {
				if len(row.Examples) != 0 {
					t.Fatal("cell values in draft")
				}
				change := obj{"ordinal": row.Ordinal, "action": "EXCLUDE", "reason": "Solo per uso interno"}
				if label := labels[row.Ordinal]; label != "" {
					options := row.Disposition.MeaningOptions
					n := slices.IndexFunc(options, func(o analysis.CSVMeaningOption) bool { return o.Label == label })
					if n < 0 {
						t.Fatal("missing public offer", label, options)
					}
					change = obj{"ordinal": row.Ordinal, "action": "ADOPT", "assessRef": analysis.MeaningHandle(options[n].AssessRef), "reason": "Confermo il significato."}
				}
				changes = append(changes, change)
			}
			args["decisions"] = changes
			raw, err := json.Marshal(args)
			var input obj
			var answer struct{ Decisions []analysis.TableChange }
			if err != nil || json.Unmarshal(raw, &input) != nil || !validBatchDecisionEnvelope(input, raw) || !server.valid("source.analysis.decide", input) || json.Unmarshal(raw, &answer) != nil {
				t.Fatal("collective response rejected")
			}
			reading, items := store.draft.CSVProperties(store.items, nil)
			for n, path := range [][]string{nil, {name}, {at, in, name}, {at, text}, nil} {
				item := &items[n]
				v := item.Disposition
				change := answer.Decisions[n]
				if path == nil {
					if v.Kind != "OPEN" || change.Action != "EXCLUDE" {
						t.Fatal(n, v.Kind)
					}
					item.Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: change.Reason}
					continue
				}
				choice, ok := v.ChooseMeaning(item.Search, nil, change, time.Now())
				if !ok || !slices.Equal(choice.Preferred.Path, path) || reading.PropertyConflict(items, n, choice) != nil {
					t.Fatal(n, path, v.MeaningOptions)
				}
				item.Disposition = choice
			}
			store.draft.Revision++
			cursor = ""
			continue
		case "CSV_PLAN_REQUIRED":
		default:
			t.Fatal(reads, next)
		}
		break
	}
	cmd := analysis.CSVCommand{Action: "PROPOSE", AnalysisID: table.id, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: analysis.CSVReading{Grain: "Una riga per ente", Reason: "La matricola distingue le righe.", Key: []string{"matricola"}}}
	_, err = c.CSVStep(ctx, i, store.start, &cmd)
	var key *analysis.CSVKeyPropertyError
	if !errors.As(err, &key) || key.LocalPlan == nil || store.draft.Terms != nil {
		t.Fatal("no local key offer", err)
	}
	next := server.engine(ctx).CSVKeyDecision(cmd, key, true)
	args := next["alternatives"].([]obj)[0]["arguments"].(obj)
	if args["rowAction"] != manifest.CSVProposeLocal {
		t.Fatal(next)
	}
	questions = append(questions, "key")
	cmd.Action, cmd.CommandKey = manifest.CSVProposeLocal, args["commandKey"].(string)
	rev, err := c.CSVStep(ctx, i, store.start, &cmd)
	turns := 1
	for err == nil && store.head == nil && turns < 35 {
		turns++
		rev, err = c.CSVStep(ctx, i, store.start, nil)
	}
	if err != nil || store.head == nil || !slices.Equal(questions, []string{"meanings", "key"}) {
		t.Fatal(questions, err, rev.State, rev.Reasons)
	}
	var model analysis.RowModel
	if json.Unmarshal(store.head.Basis, &model) != nil || len(model.Plan.Nodes) != 2 || len(model.Plan.Leaves) != 5 {
		t.Fatal("incomplete plan")
	}
	leaves := model.Plan.Leaves
	if leaves[0].Target["role"] != "LOCAL_KEY" || leaves[1].Target["node"] != "record" || leaves[2].Target["node"] == "record" || leaves[2].Target["node"] == leaves[3].Target["node"] || leaves[4].Action != "EXCLUDE" {
		t.Fatal("wrong assignments")
	}
	// The plan is ready before all its terms are verified. Resume at each due
	// time until the proposal leaves with every linked term confirmed.
	for err == nil && owner.proposals == 0 && turns < 35 {
		turns++
		time.Sleep(time.Until(store.head.Due))
		rev, err = c.CSVStep(ctx, i, store.start, nil)
	}
	if err != nil || owner.proposals != 1 {
		t.Fatal("proposal not sent", err, rev.State, rev.Reasons, turns)
	}
	t.Logf("%d reads, %d questions, %d steps after key confirmation", reads, len(questions), turns)
}
