package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const rowNumberSetting = "OUF_ANALYSIS_CSV_ROW_NUMBER_ENABLED"

// A list without a code is asked for by name. A key that is missing stays an
// error, with and without the switch.
func TestCSVRowNumberContract(t *testing.T) {
	type obj = nextstep.Object
	group := func(id string, more obj) obj {
		out := obj{"id": id, "action": "INCLUDE", "when": []any{}, "reason": "Righe", "scope": "LOT", "classIri": "urn:test:Cosa"}
		for k, v := range more {
			out[k] = v
		}
		return out
	}
	skip := obj{"id": "fuori", "action": "EXCLUDE", "when": []any{obj{"field": "a", "in": []any{"x"}}}, "reason": "Non sono dati"}
	keyed, plain := group("a", obj{"key": []any{"a"}}), group("b", nil)
	for _, on := range []bool{false, true} {
		value := "false"
		if on {
			value = "true"
		}
		t.Run(value, func(t *testing.T) {
			t.Setenv(rowNumberSetting, value)
			s, _, _, store := csvSearchFixture(t)
			for _, c := range []struct {
				name string
				plan obj
				want bool
			}{
				{"key", obj{"key": []any{"a"}}, true},
				{"groups with keys", obj{"groups": []any{keyed, skip}}, true},
				{"nothing", obj{}, false},
				{"empty key", obj{"key": []any{}}, false},
				{"group without key", obj{"groups": []any{keyed, plain}}, false},
				{"group with an empty key", obj{"groups": []any{group("a", obj{"key": []any{}})}}, false},
				{"false", obj{"rowNumbers": false}, false},
				{"false and key", obj{"rowNumbers": false, "key": []any{"a"}}, false},
				{"numbers and key", obj{"rowNumbers": true, "key": []any{"a"}}, false},
				{"numbers", obj{"rowNumbers": true}, on},
				{"numbers in every group", obj{"rowNumbers": true, "groups": []any{plain, skip}}, on},
				// The mix gets an answer that says what to correct.
				{"numbers in some groups", obj{"rowNumbers": true, "groups": []any{keyed, plain}}, on},
			} {
				plan := obj{"grain": "Una riga per oggetto", "reason": "Le righe si distinguono così."}
				for k, v := range c.plan {
					plan[k] = v
				}
				args := obj{"analysisId": store.draft.AnalysisID, "commandKey": uuid.NewString(), "expectedRevision": 6, "rowAction": "PROPOSE", "csvPlan": plan}
				if got := s.valid("source.analysis.decide", args); got != c.want {
					t.Error(c.name, got)
				}
			}
		})
	}
}

// The switch changes only the advertised tool, and only when it is on. The
// saved practices are bound to the manifest, so its checksum never moves.
func TestCSVRowNumberSwitch(t *testing.T) {
	read := func(value string) (string, string) {
		t.Helper()
		t.Setenv(rowNumberSetting, value)
		session := newJourney(t, "tutti", 1).connect(t)
		defer session.Close()
		list, err := session.ListTools(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(list.Tools)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, err := snapshot.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		return string(raw), sum
	}
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	missing, sum := read("")
	off, _ := read("false")
	on, same := read("true")
	if missing != off || strings.Contains(off, "rowNumbers") {
		t.Fatal("the switch is off and the tools have changed")
	}
	if sum != same {
		t.Fatal("the manifest has changed", sum, same)
	}
	if !strings.Contains(on, `"rowNumbers"`) || !strings.Contains(on, "Solo se nessuna colonna") {
		t.Fatal("the tool does not say when to use rowNumbers")
	}
	t.Setenv(manifest.RowModelV2Setting, "false")
	if old, _ := read("true"); strings.Contains(old, "rowNumbers") {
		t.Fatal("an older row model offers the numbers")
	}
}

// numberedJourney opens a list whose columns repeat, and the calls of a person
// who can leave the chat and come back between one step and the next.
func numberedJourney(t *testing.T) (*journeyTable, func(nextstep.Object) nextstep.Object) {
	csvOutcomeSettings(t)
	t.Setenv(rowNumberSetting, "true")
	table := journeyWithColumns(t, "tutti", []journeyColumn{{"denominazione", "nome", 38, 0}, {"comune", "comune", 6, 0}, {"nota", "nota", 11, 10}})
	contract := nextContract(t)
	return &table, func(step nextstep.Object) nextstep.Object {
		t.Helper()
		session := table.connect(t)
		defer session.Close()
		if step["tool"] == nil {
			t.Fatal("nothing to call", step)
		}
		if due, err := time.Parse(time.RFC3339Nano, fmt.Sprint(step["notBefore"])); err == nil {
			time.Sleep(time.Until(due))
		}
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: step["tool"].(string), Arguments: step["arguments"]})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !res.IsError {
			return checkNext(t, contract, res)
		}
		raw, _ := json.Marshal(ownerObject(res)["next"])
		var next nextstep.Object
		if json.Unmarshal(raw, &next) != nil || contract.Validate(next) != nil {
			t.Fatal("no way out", ownerObject(res))
		}
		return next
	}
}

func alternativeOf(t *testing.T, step nextstep.Object, words string) nextstep.Object {
	t.Helper()
	options, _ := step["alternatives"].([]any)
	n := slices.IndexFunc(options, func(o any) bool { return strings.Contains(o.(nextstep.Object)["userMessage"].(string), words) })
	if n < 0 {
		t.Fatal("no answer with ", words, step)
	}
	return options[n].(nextstep.Object)
}

type disconnectedStore struct{}

func (disconnectedStore) Error() string    { return "connection lost" }
func (disconnectedStore) SQLState() string { return "08006" }

type observedJourney struct {
	journeyStore
	reads int
}

func (s *observedJourney) ReadOwnerObservation(context.Context, orchestration.Identity, string) (orchestration.OwnerObservation, error) {
	s.reads++
	return orchestration.OwnerObservation{}, nil
}

// From the request of the plan to the published data, with one question. Every
// call opens a new chat, so the answer never lives in the memory of one.
func TestCSVRowNumberJourney(t *testing.T) {
	// Observe the summary's full 15-minute budget before the chat yields.
	t.Setenv("OUF_WAIT_NO_PROGRESS_SECONDS", "901")
	synctest.Test(t, func(t *testing.T) {
		table, call := numberedJourney(t)
		type obj = nextstep.Object
		store, owner := table.store, table.owner
		plan := obj{"grain": "Una riga per sede", "reason": "Nessuna colonna è un codice.", "rowNumbers": true}
		step := call(obj{"tool": "source.analysis.read", "arguments": obj{"analysisId": table.id, "view": "TABLE_DRAFT"}})
		for step["reasonCode"] == "ANALYSIS_NEXT_PAGE" {
			step = call(step)
		}
		if step["reasonCode"] != "CSV_PLAN_REQUIRED" {
			t.Fatal(step)
		}
		first := alternativeOf(t, step, "rowNumbers")
		first["arguments"].(obj)["csvPlan"] = plan

		step = call(first)
		msg := step["userMessage"].(string)
		if step["reasonCode"] != "CSV_KEY_NOT_UNIQUE" && step["reasonCode"] != "CSV_PLAN_REQUIRED" || !strings.Contains(msg, "«denominazione»: 38 valori diversi su 40 righe") || !strings.Contains(msg, "ouf numera le righe") || len(step["alternatives"].([]any)) != 2 {
			t.Fatal(step)
		}
		if store.draft.Terms != nil || owner.proposals != 0 {
			t.Fatal("the work started before the answer")
		}
		step = alternativeOf(t, step, "non c’è un codice")
		step["arguments"].(obj)["csvPlan"] = plan

		questions := 0
		for range 60 {
			step = call(step)
			if step["reasonCode"] == "CSV_REVIEW_WAIT" {
				break
			}
			if step["action"] == "BLOCKED" {
				questions++
				options := step["alternatives"].([]any)
				step = options[0].(obj)
			}
		}
		if step["reasonCode"] != "CSV_REVIEW_WAIT" || questions != 0 || owner.proposals != 1 {
			t.Fatal(questions, owner.proposals, step)
		}
		if basis := string(store.head.Basis); !strings.Contains(basis, `"key":[]`) || strings.Contains(basis, `"role":"IDENTITY"`) || strings.Contains(basis, "LOCAL_KEY") {
			t.Fatal(basis)
		}

		// The person approves, and every row is loaded.
		pin := store.start.CSV.Pin
		practice := practiceReply(*table, store.head.BasisHash, "VISIBLE", store.head.Revision)
		practice["version"], practice["lockVersion"] = owner.version+1, owner.version+1
		practice["receiptRef"] = store.head.Receipt
		link := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		practice["workflowState"], practice["reasonCode"], practice["allowedActions"], practice["publishedDataUrl"] = "ACTIVE", "PUBLICATION_ACTIVE", []string{"NONE"}, link
		practice["rowOutcome"] = obj{"contract": "ouf.csv-row-outcome.v1", "rows": 40, "entered": 40, "held": 0, "identicalCopies": 0, "notRecords": 0, "excluded": 0, "reasons": []any{}, "questionCount": 0, "questions": []any{}}
		store.head.State, store.head.OwnerVersion = "RUNNING", int64(owner.version)
		store.head.PublicationRef, store.head.CanonicalType = practice["publicationRef"].(string), practice["canonicalType"].(string)
		table.scopes = append(table.scopes, "urban.object.search", "ouf.wait")
		store.start.Authority = "" // The fixture binds the mandate again.
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			switch {
			case r.CapabilityID == "urban.object.search":
				return batchDecisionOwnerReply(obj{"publicationRef": practice["publicationRef"], "lotId": uuid.NewString(), "sequenceNo": 1, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("f", 64), "count": 40, "state": "VISIBLE"})
			case r.RowOperation == orchestration.RowRead:
				return batchDecisionOwnerReply(obj{"analysisId": store.start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": practice["version"], "publishedDataUrl": link, "next": owner.done})
			case r.CapabilityID == "ouf.managed-source.onboarding.read":
				return batchDecisionOwnerReply(practice)
			}
			return owner.execute(r)
		})
		clock := &observedJourney{journeyStore: store}
		table.svc.Admission = clock
		for name, start := range map[string]obj{
			"analysis": {"tool": "source.analysis.read", "arguments": obj{"analysisId": table.id, "view": "ROW_MODEL"}},
			"practice": {"tool": "source.onboarding.read", "arguments": obj{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}},
		} {
			time.Sleep(2 * time.Minute)
			step = start
			for range 10 {
				clock.reads = 0
				if step = call(step); step["action"] == "DONE" {
					// Only the admission read, no speculative summary poll.
					if name == "practice" && clock.reads > 1 {
						t.Errorf("successful practice read consulted saved clock %d times", clock.reads)
					}
					break
				}
			}
			msg, _ := step["userMessage"].(string)
			if step["action"] != "DONE" || !strings.Contains(msg, "L’elenco non ha un codice, le righe le numera ouf.") || !strings.Contains(msg, link) {
				t.Error(name, step)
			}
		}

		// Our database is away while the practice is read: the chat waits and
		// then says the same, or ends with what it knows when the wait is over.
		for name, faults := range map[string]int{"for a moment": 2, "too long": 1000} {
			time.Sleep(2 * time.Minute)
			reads, began := 0, time.Now()
			store.savedPlan = func() error {
				if reads++; reads <= faults {
					return disconnectedStore{}
				}
				return nil
			}
			step = call(obj{"tool": "source.onboarding.read", "arguments": obj{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}})
			if msg, _ := step["userMessage"].(string); step["action"] == "DONE" || !strings.Contains(msg, "riprovo da solo") || !strings.Contains(msg, link) {
				t.Error(name, step)
			}
			for range 300 {
				if step["action"] == "DONE" {
					break
				}
				step = call(step)
			}
			msg, _ := step["userMessage"].(string)
			if step["action"] != "DONE" || strings.Contains(msg, "le numera ouf") != (faults == 2) || !strings.Contains(msg, link) || time.Since(began) > 15*time.Minute {
				t.Error(name, time.Since(began), step)
			}
		}
	})
}

// The owner refuses a use of the numbers: the agent is told what to correct.
func TestCSVRowNumberOwnerRefusal(t *testing.T) {
	for code, words := range map[string]string{"CSV_ROW_NUMBER_MIXED": "gruppi con una chiave e gruppi senza", "CSV_ROW_NUMBER_USAGE": "recordGroup"} {
		t.Run(code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				table, call := numberedJourney(t)
				type obj = nextstep.Object
				table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if r.RowOperation == orchestration.RowPropose {
						return orchestration.GatewayResponse{Status: 422, Problem: &orchestration.Problem{Status: 422, Code: code}}, nil
					}
					return table.owner.execute(r)
				})
				cmd := analysis.CSVCommand{AnalysisID: table.id, Action: "PROPOSE", ExpectedRevision: table.store.draft.Revision, Reading: analysis.CSVReading{Grain: "Sede", Reason: "Nessun codice", RowNumbers: true}}
				cmd.CommandKey = cmd.NoCodeConfirmation()
				step := obj{"tool": "source.analysis.decide", "arguments": cmd}
				for range 30 {
					if step = call(step); strings.Contains(fmt.Sprint(step["userMessage"]), words) {
						if step["action"] != "CALL_TOOL" || step["arguments"].(obj)["view"] != "TABLE_DRAFT" {
							t.Fatal(step)
						}
						return
					}
				}
				t.Fatal(step)
			})
		})
	}
}
