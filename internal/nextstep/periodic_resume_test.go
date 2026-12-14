package nextstep

import (
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func periodicResumeFixture(t *testing.T) (map[string]Object, Object, Object, []byte) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.RowModelPeriodicSetting, "true")
	units, err := os.ReadFile("../../contracts/row-units-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(analysis.RowUnitsSetting, string(units))
	t.Setenv(analysis.RowUnitsHashSetting, "sha256:766163f4473697f8f8709908060c0f4653feb007dbd402abd91e33812f60b6ac")
	var profile struct {
		Units []struct {
			Tenant         string
			UnitProfileRef Object
		}
	}
	if err := json.Unmarshal(units, &profile); err != nil || len(profile.Units) == 0 {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/periodic-resume-c8.json")
	if err != nil {
		t.Fatal(err)
	}
	var vector struct {
		Args    map[string]Object
		Receipt Object
	}
	if err := json.Unmarshal(raw, &vector); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		value any
		hash  string
	}{
		{vector.Args, "9235c70ec87c7eeac6ece4719b247cfa3c50f1dd8d8ebb79f95fc8ec1ff2bd76"},
		{vector.Receipt, "a8cbc04dcc7ae24fd553771d3b79b77a2fbbf8b02225f1e0fcf005992b9c7668"},
	} {
		if analysis.Digest(entry.value) != entry.hash {
			t.Fatal("C8 fixture digest mismatch")
		}
	}
	binding, _ := json.Marshal([]string{Contract, "issuer", "audience", "HUMAN", "client", profile.Units[0].Tenant, "user"})
	return vector.Args, vector.Receipt, profile.Units[0].UnitProfileRef, binding
}

func TestPeriodicResumeRowNextAndExplicitChoice(t *testing.T) {
	args, _, _, _ := periodicResumeFixture(t)
	e := Engine{Valid: func(tool string, _ Object) bool { return tool == apiRead }}
	p := analysis.RowProgress{
		PeriodicResume: true,
		PracticeRef:    args["open"]["practiceRef"].(string),
		Current:        analysis.RowReceipt{Station: "ATTESA_LOTTO", Revision: 2},
	}
	if next := e.RowNext("analysis", p, time.Time{}); next["tool"] != apiRead || !sameJSON(next["arguments"], args["open"]) {
		t.Fatal(next)
	}
	other := maps.Clone(args["open"])
	other["practiceRef"] = "other-practice"
	p.PracticeRef = ""
	next := e.RowNext("analysis", p, time.Time{})
	open := next["arguments"].(Object)
	if open["view"] != "OPEN" || len(open) != 1 {
		t.Fatal(next)
	}
	const title = "Collezione omonima"
	next = e.apiConversationResult(apiRead, open, Object{"schema": apiConversation, "state": "PRACTICE_SELECTION_REQUIRED", "hasMore": false,
		"practices": []any{Object{"practiceRef": other["practiceRef"], "title": title}, Object{"practiceRef": args["open"]["practiceRef"], "title": title}}})
	choices := next["alternatives"].([]Object)
	if next["action"] != "BLOCKED" || len(choices) != 2 || !sameJSON(choices[0]["arguments"], other) || !sameJSON(choices[1]["arguments"], args["open"]) {
		t.Fatal(next)
	}
	p.PeriodicResume = false // A CSV or v1 model supplies no periodic authorization.
	if next := e.RowNext("analysis", p, time.Time{}); next["action"] != "DONE" {
		t.Fatal(next)
	}
	p.PeriodicResume = true
	for _, setting := range []string{"", "false"} {
		t.Setenv(manifest.RowModelPeriodicSetting, setting)
		if next := e.RowNext("analysis", p, time.Time{}); next["action"] != "DONE" {
			t.Fatal(setting, next)
		}
	}
}

func TestPeriodicResumeSourceAPINativeReview(t *testing.T) {
	args, _, selected, binding := periodicResumeFixture(t)
	native := maps.Clone(selected)
	native["profileId"] = uuid.NewString()
	now := time.Now().UTC()
	signer, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	e := Engine{Binding: binding, Valid: func(string, Object) bool { return true },
		CommandKey: func(string, Object, Object, Object) string { return key },
		Issue: func(rule manifest.Rule, input, obs Object) Object {
			return signer.Issue(binding, rule, input, obs, LinkResult{}, now)
		},
	}
	const review = "source.onboarding.review.prepare"
	obs := selectFields(args["cadence"], "practiceRef", "sourceId", "onboardingVersionId", "expectedVersion")
	maps.Copy(obs, Object{"schema": apiConversation, "state": "REVIEW_REQUIRED", "unitProfileRef": native})
	create := Object{"sourceId": obs["sourceId"], "analysisId": strings.Repeat("b", 64)}
	prepare := e.apiConversationResult("source.onboarding.create", create, obs)
	want := selectFields(obs, "sourceId", "onboardingVersionId", "expectedVersion", "unitProfileRef")
	want["commandKey"] = key
	if prepare["tool"] != review || !sameJSON(prepare["arguments"], want) {
		t.Errorf("native review preparation: %v", prepare)
	}
	maps.Copy(obs, Object{"state": "REVIEW_PENDING", "reviewUrl": "https://review.invalid/configuration",
		"expiresAt": now.Add(time.Minute).Format(time.RFC3339Nano), "observationVersion": uuid.NewString()})
	wait := e.apiConversationResult(review, want, obs)
	if wait["action"] != "WAIT_FOR_HUMAN" || wait["tool"] != "ouf.wait" {
		t.Fatalf("native review wait: %v", wait)
	}
	ref, err := signer.Open(wait["arguments"].(Object)["waitRef"].(string), binding)
	if err != nil || ref.PeriodicScope != "" || ref.Decision != "APPROVE_OR_REJECT" || ref.Read != apiRead || !sameJSON(ref.Args, args["open"]) {
		t.Fatal("expected a signed native OPEN for the same practice", err)
	}
}

func TestPeriodicResumeSeparateTHSDecisions(t *testing.T) {
	args, _, unit, binding := periodicResumeFixture(t)
	now := time.Now().UTC()
	signer, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	e := Engine{Now: func() time.Time { return now }, Signer: signer, Binding: binding,
		Valid: func(string, Object) bool { return true }, Available: func(string) bool { return true },
		CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() },
		Issue: func(rule manifest.Rule, input, obs Object) Object {
			return signer.Issue(binding, rule, input, obs, LinkResult{}, now)
		},
	}
	obs := selectFields(args["cadence"], "practiceRef", "sourceId", "collection", "onboardingVersionId", "expectedVersion", "commandKey")
	maps.Copy(obs, Object{"schema": apiConversation, "state": "REVIEW_REQUIRED", "analysisId": strings.Repeat("a", 64),
		"unitProfileRef": unit, "reviewUrl": "https://review.invalid/configuration", "expiresAt": now.Add(time.Minute).Format(time.RFC3339Nano)})
	step := func() Object { return e.apiConversationResult(apiRead, args["open"], obs) }
	prepare := step()
	if prepare["tool"] != "source.onboarding.review.prepare" || prepare["arguments"].(Object)["commandKey"] != args["cadence"]["commandKey"] {
		t.Fatal(prepare)
	}
	other := maps.Clone(unit)
	other["profileId"] = uuid.NewString()
	drift := maps.Clone(obs)
	drift["unitProfileRef"] = other
	for _, state := range []string{"REVIEW_REQUIRED", "REVIEW_PENDING"} {
		drift["state"] = state
		if next := e.apiConversationResult(apiRead, args["open"], drift); next["reasonCode"] != "OWNER_RESULT_INVALID" {
			t.Fatal("periodic review accepted a different unit", state, next)
		}
	}
	delete(drift, "analysisId")
	if next := e.apiConversationResult(prepare["tool"].(string), prepare["arguments"].(Object), drift); next["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal("periodic review fell back to a native wait", next)
	}
	if next := e.apiConversationResult(apiRead, Object{"view": "OPEN"}, obs); next["reasonCode"] != "SOURCE_API_PRACTICE_SELECTION_REQUIRED" {
		t.Fatal(next)
	}
	obs["executionProposalRequired"] = true
	if next := step(); next["action"] != "BLOCKED" || next["reasonCode"] != "EXECUTION_PROPOSAL_REQUIRED" {
		t.Fatal(next)
	}
	wait := func(decision string) WaitRef {
		t.Helper()
		next := step()
		if next["action"] != "WAIT_FOR_HUMAN" {
			t.Fatal(next)
		}
		token := next["arguments"].(Object)["waitRef"].(string)
		ref, err := signer.Open(token, binding)
		if err != nil || ref.Decision != decision || !sameJSON(ref.Args, args["open"]) || !ref.MatchesResource(obs) {
			t.Fatalf("invalid wait: %s %v", ref.Decision, err)
		}
		if _, err := signer.Open(token, []byte("other synthetic human")); err == nil {
			t.Fatal("wait transferred to another human")
		}
		drift := maps.Clone(obs)
		drift["onboardingVersionId"] = "other-version"
		if ref.MatchesResource(drift) {
			t.Fatal("wait accepted a different version")
		}
		drift = maps.Clone(obs)
		drift["unitProfileRef"] = Object{"unitRef": "table:0"}
		if ref.MatchesResource(drift) {
			t.Fatal("wait accepted a different unit")
		}
		return ref
	}
	obs["state"] = "REVIEW_PENDING"
	config := wait("APPROVE_OR_REJECT")
	obs["state"] = "CHANGES_REQUESTED"
	if next := step(); next["tool"] != "source.analysis.read" || next["arguments"].(Object)["view"] != "SUMMARY" {
		t.Fatal(next)
	}
	obs["state"] = "REJECTED"
	if next := step(); next["action"] != "BLOCKED" || next["alternatives"].([]Object)[0]["tool"] != apiRead {
		t.Fatal(next)
	}
	obs["state"] = "CADENCE_REQUIRED"
	if next := step(); next["reasonCode"] != "SOURCE_API_CADENCE_REQUIRED" || next["action"] != "BLOCKED" {
		t.Fatal(next)
	}
	obs["state"] = "QUOTA_EXCEEDED"
	if next := e.apiConversationResult(apiCadence, args["cadence"], obs); next["reasonCode"] != "SOURCE_API_QUOTA_EXCEEDED" || next["action"] != "BLOCKED" {
		t.Fatal(next)
	}
	obs["state"] = "TIME_ZERO_CONFIRMATION_REQUIRED"
	obs["publicationRef"], obs["reviewUrl"] = args["status"]["publicationRef"], "https://review.invalid/time-zero"
	timeZero := wait("CONFIRM_SOURCE_TIME_ZERO")
	if config.URL == timeZero.URL || config.PeriodicScope == timeZero.PeriodicScope || config.Version == timeZero.Version {
		t.Fatal("human decisions were combined")
	}
	now = now.Add(2 * time.Minute)
	if next := step(); next["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
		t.Fatal(next)
	}
}

func TestPeriodicResumeLateRunAndPeriodicRead(t *testing.T) {
	args, receipt, unit, binding := periodicResumeFixture(t)
	now := time.Now().UTC()
	const status = "ouf.ingestion.status"
	e := Engine{Binding: binding, Now: func() time.Time { return now }, Valid: func(string, Object) bool { return true }}
	obs := maps.Clone(args["status"])
	obs["unitProfileRef"] = unit
	maps.Copy(obs, Object{"schema": apiConversation, "state": "TIME_ZERO_RUNNING", "deadline": now.Add(time.Minute).Format(time.RFC3339Nano),
		"collection": args["delta"]["collection"], "pollAfterSeconds": 12.0})
	first := e.apiConversationResult(apiRead, args["open"], obs)
	poll, ok := first["arguments"].(Object)
	if !ok || first["tool"] != status || first["pollAfterSeconds"] != 12 || poll["runId"] != nil || poll["publicationRef"] != args["status"]["publicationRef"] {
		t.Fatal(first)
	}
	initialCutoff := poll["pollDeadline"]
	obs["runId"], obs["deadline"] = receipt["runId"], now.Add(2*time.Minute).Format(time.RFC3339Nano)
	later := e.apiConversationResult(status, poll, obs)
	poll = later["arguments"].(Object)
	if poll["runId"] != receipt["runId"] || poll["pollDeadline"] != initialCutoff {
		t.Fatal(later)
	}
	signer, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	e.Signer = signer
	signed := e.ownerNext(later, status, obs)
	if signed["tool"] != "ouf.wait" {
		t.Fatal(signed)
	}
	waitArgs := signed["arguments"].(Object)
	ref, err := signer.Open(waitArgs["waitRef"].(string), binding)
	resume, _ := waitArgs["resumeArguments"].(Object)
	if err != nil || !ref.RestoreArgs(resume) || !ref.MatchesResource(obs) {
		t.Fatal("C8 run selectors did not survive the signed wait", err)
	}
	for k, v := range (Object{"noticeStatus": "OPEN", "incidentKey": "incident", "publicationId": "other", "runId": "other", "unitProfileRef": Object{"unitRef": "table:0"}}) {
		drift := maps.Clone(obs)
		drift[k] = v
		if ref.MatchesResource(drift) {
			t.Fatal("accepted conflicting poll field", k)
		}
	}
	obs["state"], obs["confirmedCheckpointRef"], obs["udpHandoffConfirmed"] = "TIME_ZERO_COMPLETE", receipt["confirmedCheckpointRef"], true
	if next := e.apiConversationResult(status, poll, obs); next["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal(next)
	}
	obs["positionConfirmed"] = true
	complete := e.apiConversationResult(status, poll, obs)
	options := complete["alternatives"].([]Object)
	if len(options) != 2 || options[0]["tool"] != apiDelta || !sameJSON(options[0]["arguments"], args["delta"]) || options[1]["tool"] != "urban.object.search" {
		t.Fatal(complete)
	}
	delete(obs, "collection")
	complete = e.apiConversationResult(status, poll, obs)
	options = complete["alternatives"].([]Object)
	if len(options) != 2 || options[0]["tool"] != apiRead || !sameJSON(options[0]["arguments"], args["open"]) {
		t.Fatal(complete)
	}
	obs["collection"] = args["delta"]["collection"]
	obs["runId"] = "another-run"
	if next := e.apiConversationResult(status, poll, obs); next["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal(next)
	}
	obs["state"] = "DELTA_RUNNING"
	delete(obs, "practiceRef")
	delta := e.apiConversationResult(apiDelta, args["delta"], obs)
	poll = delta["arguments"].(Object)
	if delta["tool"] != status || poll["runId"] != "another-run" || len(poll) != 3 {
		t.Fatal(delta)
	}
	obs["state"] = "DELTA_COMPLETE"
	delete(obs, "confirmedCheckpointRef")
	obs["definitive"] = true
	if next := e.apiConversationResult(status, poll, obs); next["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal(next)
	}
	obs["confirmedCheckpointRef"] = "api-position:scope/4"
	if next := e.apiConversationResult(status, poll, obs); next["action"] != "DONE" {
		t.Fatal(next)
	}
	t.Setenv(analysis.RowUnitsHashSetting, "")
	if next := e.apiConversationResult(status, poll, obs); next["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal(next)
	}
}
