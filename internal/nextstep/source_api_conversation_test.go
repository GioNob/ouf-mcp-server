package nextstep

import (
	"encoding/json"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
)

func TestD109TwoCollections(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	inputs := map[string]*jsonschema.Resolved{}
	caps := map[string]manifest.Capability{}
	for _, c := range snapshot.Capabilities {
		if c.ToolName == "" {
			continue
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		inputs[c.ToolName], err = schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		caps[c.ToolName] = c
	}
	contract, err := contracts.NextStepSchema()
	if err != nil {
		t.Fatal(err)
	}
	const reviewURL = "https://ths.fixture.invalid"
	now := time.Now().UTC()
	deadline := now.Add(time.Minute).Format(time.RFC3339Nano)
	signer, _ := NewSigner(make([]byte, 32))
	binding := []byte("authorized human and tenant")
	e := Engine{Now: func() time.Time { return now }, PollIntervalSeconds: 5, BatchActive: true, Signer: signer, Binding: binding,
		Available: func(tool string) bool { return inputs[tool] != nil },
		Valid: func(tool string, args Object) bool {
			wire, _ := json.Marshal(args)
			var v Object
			return inputs[tool] != nil && json.Unmarshal(wire, &v) == nil && v != nil && inputs[tool].Validate(v) == nil
		},
		Issue: func(rule manifest.Rule, args, obs Object) Object {
			return signer.Issue(binding, rule, args, obs, LinkResult{}, now)
		},
		CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() },
	}
	var tool = apiRead
	var input = Object{"view": "OPEN"}
	step := func(obs Object, action, reason, target string) Object {
		t.Helper()
		cap := caps[tool]
		next := e.Evaluate(cap, snapshot.NextPolicies[cap.NextPolicy], input, obs, false)
		wire, _ := json.Marshal(next)
		var decoded Object
		_ = json.Unmarshal(wire, &decoded)
		if err := contract.Validate(decoded); err != nil || next["action"] != action || next["reasonCode"] != reason || target != "" && action != "POLL" && next["tool"] != target {
			t.Fatalf("%s %s -> %s, %v", tool, obs["state"], wire, err)
		}
		if action == "POLL" {
			ref := pollTarget(t, e, next)
			if ref.Read != target || !e.Valid(ref.Read, ref.Args) {
				t.Fatalf("invalid continuation %s %s", target, wire)
			}
			tool, input = ref.Read, ref.Args
		} else if target != "" {
			args, _ := next["arguments"].(Object)
			if !e.Valid(target, args) {
				t.Fatalf("invalid continuation %s %s", target, wire)
			}
			tool, input = target, args
		}
		return next
	}
	owner := func(state string, fields Object) Object {
		out := Object{"schema": apiConversation, "state": state, "practiceRef": "practice-a"}
		maps.Copy(out, fields)
		return out
	}
	wait := func(obs Object, reason, decision, read string) {
		t.Helper()
		maps.Copy(obs, Object{"reviewUrl": reviewURL, "expiresAt": deadline, "observationVersion": uuid.NewString()})
		step(obs, "WAIT_FOR_HUMAN", reason, "ouf.wait")
		ref, err := signer.Open(input["waitRef"].(string), binding)
		if err != nil || ref.Read != read || ref.Decision != decision || ref.Deadline != deadline {
			t.Fatalf("wait reference: %v %v", ref, err)
		}
		if _, err = signer.Open(input["waitRef"].(string), []byte("other principal")); err == nil {
			t.Fatal("wait reference works for a different principal")
		}
		tool, input = ref.Read, ref.Args
	}
	step(owner("EMPTY", nil), "BLOCKED", "SOURCE_API_ENDPOINT_REQUIRED", "")
	practices := owner("PRACTICE_SELECTION_REQUIRED", Object{"hasMore": true, "nextCursor": "next-practices", "practices": []any{
		Object{"practiceRef": "one"}, Object{"practiceRef": "two"}, Object{"practiceRef": "three"}, Object{"practiceRef": "four"},
	}})
	pageChoice := step(practices, "BLOCKED", "SOURCE_API_PRACTICE_SELECTION_REQUIRED", "")
	for _, option := range pageChoice["alternatives"].([]Object) {
		if !e.Valid(apiRead, option["arguments"].(Object)) {
			t.Fatal(option)
		}
	}
	step(owner("FUTURE_OWNER_STATE", nil), "BLOCKED", "OWNER_RESULT_INVALID", "")
	tool, input = apiRegistration, Object{}
	wait(owner("CREDENTIAL_REQUIRED", nil), "SOURCE_API_CREDENTIAL_REQUIRED", "ENTER_SOURCE_CREDENTIAL", apiRead)
	const bindingRef = "gateway://sources/fixture"
	step(owner("BINDING_AVAILABLE", Object{"bindingRef": bindingRef}), "CALL_TOOL", "SOURCE_API_BINDING_AVAILABLE", apiCollections)
	page := step(owner("COLLECTION_SELECTION_REQUIRED", Object{"bindingRef": bindingRef, "hasMore": true, "nextCursor": "page-2"}), "BLOCKED", "SOURCE_API_COLLECTION_SELECTION_REQUIRED", "")
	pageArgs := page["alternatives"].([]Object)[1]["arguments"].(Object)
	if !e.Valid(apiCollections, pageArgs) || pageArgs["practiceRef"] != "practice-a" {
		t.Fatal(page)
	}
	input = pageArgs
	step(owner("COLLECTION_SELECTION_REQUIRED", Object{"bindingRef": bindingRef, "hasMore": false}), "BLOCKED", "SOURCE_API_COLLECTION_SELECTION_REQUIRED", "")
	const ingestion = "ouf.ingestion.status"
	const search = "urban.object.search"
	selected := []any{Object{"collection": "edicole"}, Object{"collection": "cantieri"}}
	tool, input = apiSelect, Object{"collections": []string{"edicole", "cantieri"}}
	for index, collection := range []string{"edicole", "cantieri"} {
		selectionState, selectionReason := "COLLECTION_SELECTED", "SOURCE_API_COLLECTION_AVAILABLE"
		if index == 1 {
			selectionState, selectionReason = "NEXT_COLLECTION", "SOURCE_API_NEXT_COLLECTION"
		}
		prepare := Object{"bindingRef": bindingRef, "collection": collection, "sourceId": collection, "name": collection, "owner": "fixture"}
		step(owner(selectionState, Object{"bindingRef": bindingRef, "currentCollection": collection, "selection": selected, "prepareArguments": prepare}), "CALL_TOOL", selectionReason, apiPrepare)
		if input["collection"] != collection {
			t.Fatal(input)
		}
		profile, version := uuid.NewString(), uuid.NewString()
		hash := "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		ref := Object{"profileId": profile, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": hash}
		step(owner("UNIT_REQUIRED", Object{"unitProfileRef": ref}), "CALL_TOOL", "SOURCE_API_UNIT_REQUIRED", apiRead)
		step(Object{"status": "READY", "profileId": profile, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": hash, "columns": []any{Object{"name": "id"}}}, "CALL_TOOL", "PLAN_COLUMN_DISCOVERY", "source.analysis.plan")
		if input["mode"] != "BATCH_V1" || !reflect.DeepEqual(input["unitProfileRef"], ref) || len(input) != 3 {
			t.Fatalf("expected a batch start bound to the collection profile: %v", input)
		}
		// Analysis results and the draft are owner attestations. Their existing
		// machinery is exercised by the published-batch and onboarding suites.
		tool, input = "source.onboarding.create", Object{"sourceId": collection}
		review := Object{"sourceId": collection, "onboardingVersionId": version, "expectedVersion": 2, "unitProfileRef": ref}
		step(owner("REVIEW_REQUIRED", review), "CALL_TOOL", "PREPARE_SOURCE_REVIEW", "source.onboarding.review.prepare")
		wait(owner("REVIEW_PENDING", review), "SOURCE_REVIEW", "APPROVE_OR_REJECT", apiRead)
		cadence := Object{"collection": collection, "sourceId": collection, "onboardingVersionId": version, "expectedVersion": 3}
		step(owner("CADENCE_REQUIRED", cadence), "BLOCKED", "SOURCE_API_CADENCE_REQUIRED", "")
		tool, input = apiCadence, Object{"pollInterval": "PT1M"}
		correction := step(owner("QUOTA_EXCEEDED", cadence), "BLOCKED", "SOURCE_API_QUOTA_EXCEEDED", "")
		if correction["actor"] != "AGENT" || correction["alternatives"].([]Object)[0]["tool"] != apiCadence {
			t.Fatal(correction)
		}
		timeZero := maps.Clone(cadence)
		maps.Copy(timeZero, Object{"publicationRef": "publication-" + collection, "selection": selected})
		wait(owner("TIME_ZERO_CONFIRMATION_REQUIRED", timeZero), "SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED", "CONFIRM_SOURCE_TIME_ZERO", apiRead)
		tool, input = apiRead, Object{"view": "OPEN"} // new chat, no practice ID
		resumed := owner("TIME_ZERO_CONFIRMATION_REQUIRED", timeZero)
		if !reflect.DeepEqual(resumed["selection"], selected) || resumed["runId"] != nil {
			t.Fatal("changed selection or run before THS confirmation")
		}
		wait(resumed, "SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED", "CONFIRM_SOURCE_TIME_ZERO", apiRead)
		run := maps.Clone(timeZero)
		maps.Copy(run, Object{"runId": "run-" + collection, "deadline": deadline, "pollAfterSeconds": 12})
		poll := step(owner("TIME_ZERO_RUNNING", run), "POLL", "SOURCE_API_TIME_ZERO_RUNNING", ingestion)
		if poll["pollAfterSeconds"] != 12 || poll["deadline"] != deadline {
			t.Fatal(poll)
		}
		maps.Copy(run, Object{"canonicalType": "fixture-type", "positionConfirmed": true})
		step(owner("TIME_ZERO_COMPLETE", run), "BLOCKED", "OWNER_RESULT_INVALID", "")
		run["udpHandoffConfirmed"] = true
		step(owner("TIME_ZERO_COMPLETE", run), "CALL_TOOL", "SOURCE_API_TIME_ZERO_COMPLETE", search)
		partial := step(Object{"publicationRef": run["publicationRef"], "outcome": "PARTIAL", "nextCursor": "page2"}, "CALL_TOOL", "UDP_NEXT_PAGE", search)
		if partial["arguments"].(Object)["publicationRef"] != run["publicationRef"] {
			t.Fatal(partial)
		}
		step(Object{"publicationRef": run["publicationRef"], "outcome": "COMPLETE"}, "CALL_TOOL", "SOURCE_API_OBJECTS_READ", apiRead)
	}
	step(owner("SELECTION_COMPLETE", nil), "DONE", "SOURCE_API_SELECTION_COMPLETE", "")
	tool, input = ingestion, Object{"sourceId": "edicole"}
	delta := Object{"sourceId": "edicole", "collection": "edicole", "publicationRef": "publication-edicole", "runId": "delta-run-1", "deadline": deadline}
	step(owner("DELTA_RUNNING", delta), "POLL", "SOURCE_API_DELTA_RUNNING", ingestion)
	delta["definitive"] = true
	step(owner("DELTA_COMPLETE", delta), "DONE", "SOURCE_API_DELTA_COMPLETE", "")
	tool, input = apiRead, Object{"view": "OPEN"}
	step(owner("SCHEMA_NOTICE_AVAILABLE", delta), "CALL_TOOL", "SCHEMA_CHANGED", apiDelta)
	step(owner("SCHEMA_CHANGED", delta), "BLOCKED", "NEW_PUBLICATION_REQUIRED", "")
	maps.Copy(delta, Object{"incidentKey": "ingestion:tenant-fixture:edicole:incident-a", "observedSchemaRef": "schema-a", "parentVersionId": uuid.NewString(), "expectedVersion": 3,
		"configurationHash": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"unitProfileRef":    Object{"profileId": uuid.NewString(), "profileVersion": 2, "unitRef": "collection:0", "schemaHash": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}})
	step(owner("SCHEMA_CHANGED", delta), "CALL_TOOL", "NEW_PUBLICATION_REQUIRED", "source.onboarding.revision.prepare")
	wait(owner("REVISION_PENDING", delta), "SOURCE_REVIEW", "APPROVE_OR_REJECT", apiDelta)
	step(owner("RESUME_RUNNING", delta), "POLL", "SCHEMA_CHANGED", apiDelta)
	step(owner("POSITION_LOST", delta), "BLOCKED", "POSITION_LOST", "")
	step(owner("DELTA_COMPLETE", delta), "DONE", "SOURCE_API_DELTA_COMPLETE", "")

	// With the deployed capability inactive, a pending review still directs
	// the user to the THS without issuing a token for an inaccessible read.
	delete(inputs, apiDelta)
	tool, input = apiRead, Object{"view": "OPEN"}
	blocked := step(owner("REVISION_PENDING", delta), "BLOCKED", "SOURCE_REVIEW", "")
	if blocked["actor"] != "HUMAN_THS" || blocked["tool"] != nil {
		t.Fatal(blocked)
	}
	step(owner("SCHEMA_NOTICE_AVAILABLE", delta), "BLOCKED", "SCHEMA_CHANGED", "")
}

func TestD109PollKeepsEarlierDeadline(t *testing.T) {
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	e := Engine{Now: func() time.Time { return now }, Valid: func(string, Object) bool { return true }}
	const status = "ouf.ingestion.status"
	for _, tc := range []struct {
		name, tool, state string
		ownerDelay        time.Duration
		previousDelay     time.Duration
		wantDelay         time.Duration
	}{
		{"time zero retains deadline", status, "TIME_ZERO_RUNNING", time.Minute, 30 * time.Second, 30 * time.Second},
		{"delta retains deadline", apiDelta, "RESUME_RUNNING", time.Minute, 30 * time.Second, 30 * time.Second},
		{"shorter owner deadline", status, "TIME_ZERO_RUNNING", 20 * time.Second, time.Minute, 20 * time.Second},
		{"retry does not fit", status, "TIME_ZERO_RUNNING", time.Minute, 5 * time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := Object{"pollDeadline": now.Add(tc.previousDelay).Format(time.RFC3339Nano)}
			obs := Object{"schema": apiConversation, "state": tc.state, "sourceId": "fixture", "runId": "run-a", "publicationRef": "publication-a",
				"deadline": now.Add(tc.ownerDelay).Format(time.RFC3339Nano), "pollAfterSeconds": 5}
			next := e.apiConversationResult(tc.tool, input, obs)
			if tc.wantDelay == 0 {
				if next["action"] != "BLOCKED" || next["reasonCode"] != "RETRY_WINDOW_UNAVAILABLE" {
					t.Fatal(next)
				}
				return
			}
			want := now.Add(tc.wantDelay).Format(time.RFC3339Nano)
			args, _ := next["arguments"].(Object)
			if next["action"] != "POLL" || next["deadline"] != want || args["pollDeadline"] != want {
				t.Fatal(next)
			}
		})
	}
}

func TestD109IngestionStatusRetryKeepsPollDeadline(t *testing.T) {
	const status = "ouf.ingestion.status"
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	var capability manifest.Capability
	for _, c := range snapshot.Capabilities {
		if c.ToolName == status {
			capability = c
			break
		}
	}
	if capability.ToolName == "" {
		t.Fatal("missing ingestion status capability")
	}
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	e := signedEngine(t, Engine{Now: func() time.Time { return now }, Errors: snapshot.NextErrors, Valid: func(string, Object) bool { return true }})
	for _, tc := range []struct {
		name             string
		previousDeadline time.Duration
		ownerDeadline    time.Duration
		wantDeadline     time.Duration
	}{
		{"later owner deadline", 30 * time.Second, time.Minute, 30 * time.Second},
		{"no owner deadline", 30 * time.Second, 0, 30 * time.Second},
		{"earlier owner deadline", time.Minute, 30 * time.Second, 30 * time.Second},
		{"retry after reaches deadline", 12 * time.Second, time.Minute, 0},
		{"expired deadline", -time.Second, time.Minute, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previous := now.Add(tc.previousDeadline).Format(time.RFC3339Nano)
			input := Object{"sourceId": "fixture", "pollDeadline": previous}
			failure := Object{"Status": 503, "RetryAfter": "12"}
			if tc.ownerDeadline != 0 {
				failure["deadline"] = now.Add(tc.ownerDeadline).Format(time.RFC3339Nano)
			}
			next := e.Evaluate(capability, snapshot.NextPolicies[capability.NextPolicy], input, failure, true)
			if tc.wantDeadline == 0 {
				if next["action"] != "BLOCKED" || next["reasonCode"] != "RETRY_WINDOW_UNAVAILABLE" {
					t.Fatal(next)
				}
				return
			}
			want := now.Add(tc.wantDeadline).Format(time.RFC3339Nano)
			ref := pollTarget(t, e, next)
			args := ref.Args
			if ref.Read != status || next["pollAfterSeconds"] != 12 || next["deadline"] != want || args["pollDeadline"] != want || args["sourceId"] != input["sourceId"] || input["pollDeadline"] != previous {
				t.Fatal(next, input)
			}
		})
	}
}

func TestD109LastPracticePageOffersRegistration(t *testing.T) {
	e := Engine{
		Valid: func(tool string, args Object) bool {
			return tool == apiRead && args["view"] == "OPEN" && args["practiceRef"] != nil
		},
		Available: func(tool string) bool { return tool == apiRegistration },
	}
	practices := []any{Object{"practiceRef": "one"}, Object{"practiceRef": "two"}, Object{"practiceRef": "three"}, Object{"practiceRef": "four"}}
	next := e.apiConversationResult(apiRead, Object{"view": "OPEN", "after": "page-cursor"}, Object{
		"schema": apiConversation, "state": "PRACTICE_SELECTION_REQUIRED", "hasMore": false, "practices": practices,
	})
	contract, err := contracts.NextStepSchema()
	if err != nil {
		t.Fatal(err)
	}
	wire, _ := json.Marshal(next)
	var decoded Object
	_ = json.Unmarshal(wire, &decoded)
	if err := contract.Validate(decoded); err != nil {
		t.Fatal(err)
	}
	options, _ := next["alternatives"].([]Object)
	if next["action"] != "BLOCKED" || len(options) != 5 || options[4]["tool"] != apiRegistration || options[4]["arguments"] != nil {
		t.Fatal(next)
	}
	for i, practice := range practices {
		if options[i]["tool"] != apiRead || !reflect.DeepEqual(options[i]["arguments"], apiPracticeRead(practice.(Object))) {
			t.Fatal(next)
		}
	}
}
