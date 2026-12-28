package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func practiceDone(reason, message string) csvObject {
	return csvObject{"contract": "ouf.next-step.v1", "action": "DONE", "reasonCode": reason, "userMessage": message, "outcome": "SUCCEEDED"}
}

func commandReceipt(fields csvObject) csvObject {
	fields["receiptSemantics"] = "DURABLE_COMMAND_RESULT_NOT_CURRENT_STATE"
	fields["runtimeAuthorityIssued"], fields["notReleaseAcceptance"] = false, true
	return fields
}
func proposalObservation(id, run string) csvObject {
	out := csvObject{"revisionId": id, "rowVersion": 0, "state": "DRAFT", "allowedActions": []string{"PREPARE_REVIEW"}}
	if run != "" {
		out["currentValidationRunId"], out["state"], out["allowedActions"] = run, "VALIDATED", []string{"REQUEST_APPROVAL"}
	}
	out["version"] = Digest(out)
	return out
}
func receiptObservation(stage string, raw json.RawMessage, validation csvObject) csvObject {
	stored := previewObject(raw)
	id, _ := stored["revisionId"].(string)
	run := ""
	if stage == "VALIDATE" {
		stored = validation
		run = stored["validation_run_id"].(string)
	}
	out := proposalObservation(id, run)
	out["operation"], out["historicalSnapshot"], out["ownerStateMustBeRechecked"], out["changed"], out["result"] = stage, true, true, true, stored
	return out
}

// AssessmentRules.check for an identity transform and a direct literal property.
func fitResponse(a TableAssessment, context json.RawMessage) csvObject {
	raw, _ := json.Marshal(a)
	out := previewObject(raw)
	tc := previewObject(context)
	target := tc["targetProfile"].(csvObject)
	rangeType := strings.ToLower(target["dataType"].(string))
	triple := func(code, predicate, object string) csvObject {
		return csvObject{"code": code, "ordinal": nil, "details": csvObject{"triple": csvObject{
			"subject": a.Terms[1].SemanticID, "predicate": predicate, "object": object, "release": "urn:example:release:1",
		}}}
	}
	out["reasonCodes"], out["gaps"] = []string{}, []string{}
	out["evidence"] = []csvObject{
		{"code": "IDENTITY_TRANSFORM", "ordinal": target["ordinal"], "details": csvObject{"version": 1}},
		{"code": "TYPED_TARGET_PROFILE", "ordinal": target["ordinal"], "details": csvObject{
			"dataType": target["dataType"], "nonNullCount": target["nonNullCount"], "invalidCount": target["invalidCount"], "targetContextDigest": tc["targetContextDigest"],
		}},
		triple("ASSERTED_DOMAIN", "http://www.w3.org/2000/01/rdf-schema#domain", a.Terms[0].SemanticID),
		triple("ASSERTED_RANGE", "http://www.w3.org/2000/01/rdf-schema#range", "http://www.w3.org/2001/XMLSchema#"+rangeType),
		triple("ASSERTED_PROPERTY_TYPE", "http://www.w3.org/1999/02/22-rdf-syntax-ns#type", "http://www.w3.org/2002/07/owl#DatatypeProperty"),
	}
	return out
}

func semanticProblem(status int, code string) orchestration.GatewayResponse {
	return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: code}}
}

func (s *liveStore) restart(t *testing.T) {
	t.Helper()
	// Only persistence survives. The owner ledger is separate from the MCP store.
	old := s.items
	defer func() {
		for n := range s.items {
			s.items[n].InvalidCount = old[n].InvalidCount
			raw, err := json.Marshal(old[n].Search)
			if err != nil || json.Unmarshal(raw, &s.items[n].Search) != nil {
				t.Fatal("restart column work")
			}
		}
	}()
	for _, p := range []any{&s.draft.Start.CSV, &s.draft.RowClass, &s.draft.Terms, &s.items, &s.rev} {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal([]byte("null"), p); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(raw, p); err != nil {
			t.Fatal(err)
		}
	}
}
func priorStage(before []byte) string { var j CSVTerms; _ = json.Unmarshal(before, &j); return j.Stage }

// Independent projection of RowCsvTerms.request on the actual proposed basis.
type ownerPlan struct {
	ValueMaps []struct {
		ValueMapRef string
		Definition  struct{ Entries []struct{ Concept string } }
	}
	Roots  map[string]string
	Groups []CSVGroup
	Nodes  []struct {
		Path []struct{ PropertyIri, ClassIri string }
	}
	Leaves []struct {
		Action, PolicyRef string
		Target            struct{ PropertyIri string }
	}
}

func (p ownerPlan) required(set string) ([]string, error) {
	// RowV2.columnPolicy inspects the CSV leaves, not the current flag.
	policy := false
	for _, leaf := range p.Leaves {
		policy = policy || leaf.PolicyRef == testPolicy
	}
	if policy && p.Roots["dataset"] != csvDataset {
		return nil, ErrProfile
	}
	terms := map[string]bool{p.Roots["record"]: true}
	// RowV2.fixedCsvDataset on this governed CSV v2 practice.
	if p.Roots["dataset"] != csvDataset {
		terms[p.Roots["dataset"]] = true
	}
	for _, g := range p.Groups {
		if g.Action == "INCLUDE" {
			terms[g.ClassIRI] = true
		}
	}
	for _, n := range p.Nodes {
		for _, s := range n.Path {
			terms[s.PropertyIri], terms[s.ClassIri] = true, true
		}
	}
	for _, l := range p.Leaves {
		if l.Action == "INCLUDE" {
			terms[l.Target.PropertyIri] = true
		}
	}
	for _, m := range p.ValueMaps {
		at := strings.LastIndexByte(m.ValueMapRef, '@')
		if at <= 0 || m.ValueMapRef[at+1:] != set || set == "" {
			return nil, ErrProfile
		}
		terms[m.ValueMapRef[:at]] = true
		for _, entry := range m.Definition.Entries {
			terms[entry.Concept] = true
		}
	}
	return slices.Sorted(maps.Keys(terms)), nil
}
func termsReply(pin CSVPin, required []string, active map[string]PublishedMatch) (int, csvObject) {
	terms := []csvObject{}
	for _, id := range required {
		p, ok := active[id]
		if !ok || p.PublicationSetID != pin.Catalog.PublicationSetID {
			return 422, csvObject{"code": "SEM_TERM_NOT_IN_RELEASE"}
		}
		v := previewObject(publicationJSON(p))
		v["artifactType"] = "PROPERTY"
		if strings.Count(id, ":") == 2 {
			v["artifactType"] = "CLASS"
		}
		terms = append(terms, v)
	}
	return 200, csvObject{"catalog": pin.Catalog, "generation": pin.Generation, "terms": terms}
}

func liveResponse(v any) orchestration.GatewayResponse {
	raw, _ := json.Marshal(v)
	return orchestration.GatewayResponse{Body: raw, Status: 200}
}
func (s *liveStore) SaveCSVCatalogCheck(_ context.Context, _ Scope, _ string, d TableDraft, b *CSVBinding) error {
	if b != nil {
		d.Start.CSV = b
	}
	d.Revision++
	s.draft = d
	return nil
}

func TestCSVLiveCatalogCheck(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	d.Phase, d.Reason = "DISCOVERY", CSVCheckCatalog
	d.CatalogCheck = &CSVCatalogCheck{Started: time.Now().UTC().Add(-time.Hour), Attempts: 3}
	store := &liveStore{draft: d}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	sum, _ := snap.Checksum()
	pin := d.Start.CSV.Pin
	delay := false
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			if delay {
				return orchestration.GatewayResponse{Status: 503, RetryAfter: "90", Problem: &orchestration.Problem{Status: 503, Code: "ROW_PIN_PENDING"}}, nil
			}
			return liveResponse(pin), nil
		}
		if r.CapabilityID != csvRead {
			t.Fatal(r.CapabilityID)
		}
		return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": 2, "lockVersion": 2, "revision": 0, "state": "STALE", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
	}
	// An unchanged catalog is read twice, then only the candidate is refused.
	d.CatalogCheck.Prior = 3
	again, err := c.ResumeCSVCatalog(ctx, i, sum, d)
	if err != nil || again.Reason != CSVCheckCatalog || again.CatalogCheck.Attempts != 4 || time.Until(again.Due) > 7*time.Second {
		t.Fatal("no second look", again.Phase, again.Reason, err)
	}
	again.Due = time.Time{}
	if again, err = c.ResumeCSVCatalog(ctx, i, sum, again); err != nil || again.Phase != "DISCOVERY" || again.Reason != "" || again.Due.IsZero() {
		t.Fatal("unchanged catalog", again.Phase, again.Reason, err)
	}
	pin.Catalog.Hash = "sha256:" + Digest("other")
	if foreign, err := c.ResumeCSVCatalog(ctx, i, sum, d); err != nil || foreign.Phase != "BLOCKED" || foreign.Reason != ErrEpochChanged.Error() {
		t.Fatal("foreign pin", foreign.Phase, foreign.Reason, err)
	}
	pin = d.Start.CSV.Pin
	d.CatalogCheck = &CSVCatalogCheck{Started: d.CatalogCheck.Started, Attempts: 3}
	delay = true
	wait, err := c.ResumeCSVCatalog(ctx, i, sum, d)
	if err != nil || time.Until(wait.Due) < 85*time.Second || wait.CatalogCheck.Attempts != 4 {
		t.Fatal("pause", err, wait.Due)
	}
	delay = false
	pin.Version++
	pin.Catalog.PublicationSetID = uuid.NewString()
	pin.Catalog.Hash = "sha256:" + Digest("concurrent")
	wait.Due = time.Time{}
	resumed, err := c.ResumeCSVCatalog(ctx, i, sum, wait)
	if err != nil || resumed.Phase != "ROW_CLASSES" || resumed.Start.CSV.PracticeVersion != 2 || resumed.CatalogHash != strings.TrimPrefix(pin.Catalog.Hash, "sha256:") || resumed.RowClass.ClassRef != d.RowClass.ClassRef {
		t.Fatal("resume", err, resumed.Phase, resumed.Reason)
	}
	pub := items[0].Disposition.Publication
	items[0].Disposition.Preferred = &TableCandidate{TermRef: pub.SemanticID, SubjectRef: d.RowClass.ClassRef, Path: []string{pub.SemanticID}, TableAssessment: TableAssessment{Verdict: "FIT"}}
	state := TableWorkState{Started: d.CatalogCheck.Started, Attempts: 3, AssessmentPending: true, AssessmentDigest: Digest("old")}
	renewed := state.RepinCSV(items[0], pin)
	if renewed.Stage != TableAssess || renewed.Attempts != 3 || renewed.Started != state.Started || renewed.AssessmentPending || renewed.AssessmentDigest != "" || renewed.Options[0].Publication.RevisionID != pub.RevisionID || renewed.Options[0].Publication.PublicationSetID != pin.Catalog.PublicationSetID {
		t.Fatal("selection or budget lost")
	}
	for range 5 {
		pin.Version++
		pin.Catalog.PublicationSetID = uuid.NewString()
		raw, _ := json.Marshal(renewed)
		var saved TableWorkState
		if json.Unmarshal(raw, &saved) != nil {
			t.Fatal("reload")
		}
		renewed = saved.RepinCSV(TableReviewItem{Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "EVIDENCE_PENDING"}}, pin)
		if renewed.Stage != TableAssess || len(renewed.Options) != 1 || renewed.Options[0].Publication.PublicationSetID != pin.Catalog.PublicationSetID || renewed.Options[0].Publication.RevisionID != pub.RevisionID || renewed.Options[0].Target == nil || renewed.Attempts != 3 {
			t.Fatal("lost FIT on consecutive successor")
		}
	}
	item := TableReviewItem{Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "EVIDENCE_PENDING"}, Search: renewed}
	retargeted := item.RecheckClass(pin, "urn:other")
	if len(retargeted.Options) != 1 || retargeted.Options[0].Target.SubjectRef != "urn:other" || retargeted.Options[0].Publication.RevisionID != pub.RevisionID || renewed.Options[0].Target.SubjectRef == "urn:other" || retargeted.Attempts != 3 {
		t.Fatal("class change lost or mutated the retained destination")
	}
}

func TestCSVLiveWorkerConflict(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, _, _ := interactiveCSV(t)
	now := time.Now().UTC()
	pub := items[0].Disposition.Publication
	state := TableWorkState{Started: now.Add(-time.Hour), Stage: TableAssess, Attempts: 2, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}
	run := func(response orchestration.GatewayResponse) TableWorkResult {
		job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, CatalogHash: d.CatalogHash, Revision: 4, Phase: "DISCOVERY", Lease: now.Add(BatchLease), Columns: []TableWorkItem{{State: state, Metadata: BatchPreviewColumn{InvalidCount: new(int64)}}}}
		g := csvDispatch{t: t, reply: csvObject{"response": response}, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}
		w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
		results, err := w.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil {
			t.Fatal(err)
		}
		return results[0]
	}
	result := run(orchestration.GatewayResponse{Status: 409})
	if result.BlockCode != "" || !result.CheckCatalog || !result.Due.Equal(now) || result.State.Attempts != 2 || !result.State.Started.Equal(state.Started) {
		t.Fatalf("unrecoverable assessment: %+v", result)
	}
	// The check keeps the answer that started it.
	for _, r := range []orchestration.GatewayResponse{{Status: 409}, semanticProblem(409, TableAssessBindingStale), semanticProblem(404, "SEMANTIC_REFERENCE_NOT_FOUND")} {
		want := "OWNER_REQUEST_FAILED"
		if r.Problem != nil {
			want = r.Problem.Code
		}
		raw, _ := json.Marshal(run(r))
		var saved struct {
			Refusal struct {
				Status int
				Code   string
			}
		}
		if json.Unmarshal(raw, &saved) != nil || saved.Refusal.Status != r.Status || saved.Refusal.Code != want {
			t.Errorf("the refusal %d %s is lost: %+v", r.Status, want, saved)
		}
	}
	for _, r := range []orchestration.GatewayResponse{semanticProblem(403, "FORBIDDEN"), semanticProblem(409, "IDEMPOTENCY_KEY_REUSE")} {
		if result := run(r); result.BlockCode == "" || result.CheckCatalog {
			t.Fatal("unrelated conflict")
		}
	}
}

// Ten successful dispatches on a column are not failures: a proven conflict
// is checked at once and each later failure climbs the ladder by one step.
func TestCSVLiveConflictKeepsTheFailureLadder(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	now := time.Now().UTC()
	pub := items[0].Disposition.Publication
	state := TableWorkState{Started: now.Add(-time.Hour), Stage: TableAssess, Attempts: 10, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, CatalogHash: d.CatalogHash, Revision: 4, Phase: "DISCOVERY", Lease: now.Add(BatchLease), Columns: []TableWorkItem{{State: state, Metadata: BatchPreviewColumn{InvalidCount: new(int64)}}}}
	g := csvDispatch{t: t, reply: csvObject{"response": orchestration.GatewayResponse{Status: 409}}, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}
	w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
	results, err := w.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
	if err != nil || !results[0].CheckCatalog || results[0].State.Attempts != 10 {
		t.Fatal(results, err)
	}
	if !results[0].Due.Equal(now) {
		t.Errorf("the proven conflict waits %v", results[0].Due.Sub(now))
	}

	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	bridge.execute = func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "ROW_PIN_PENDING"}}, nil
	}
	c := Coordinator{Manifest: snap, Store: &liveStore{draft: d}, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	sum, _ := snap.Checksum()
	d.Phase, d.Reason, d.Due = "DISCOVERY", CSVCheckCatalog, now
	d.CatalogCheck = &CSVCatalogCheck{Started: state.Started, Attempts: 10, Prior: 10}
	for n, delay := range []time.Duration{5 * time.Second, 15 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute, 15 * time.Minute} {
		at := time.Now()
		if d, err = c.ResumeCSVCatalog(ctx, i, sum, d); err != nil || d.Phase != "DISCOVERY" {
			t.Fatal(d.Phase, d.Reason, err)
		}
		if got := d.Due.Sub(at); got < delay-time.Second || got > delay+delay/5+2*time.Second {
			t.Errorf("failure %d waits %v, want %v", n+1, got, delay)
		}
		if d.CatalogCheck.Attempts != 11+n {
			t.Fatal("total budget", d.CatalogCheck.Attempts)
		}
		d.Due = time.Now()
	}
	d.CatalogCheck.Attempts = MaxRetryAttempts
	if d, err = c.ResumeCSVCatalog(ctx, i, sum, d); err != nil || d.Phase != "BLOCKED" || d.Reason != orchestration.AttemptBudgetCode {
		t.Fatal("total budget not enforced", d.Phase, d.Reason, err)
	}
}

func TestCSVLiveTwoFullReviews(t *testing.T) {
	d, _, _ := csvFixture(t)
	batch, rest := uuid.NewString(), uuid.NewString()
	j := CSVTerms{Limit: 100, Stage: "CHECK", BatchID: batch}
	for n := range 101 {
		j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:example:p%d", n), ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: n, RevisionID: uuid.NewString(), Version: "1.0.0"})
	}
	if j.Batches() != 2 {
		t.Fatal("missing advance notice")
	}
	end := time.Now().UTC().Add(time.Hour)
	observe := func(body csvObject) {
		t.Helper()
		raw, _ := json.Marshal(body)
		if err := j.observeBatch(d, raw); err != nil {
			t.Fatalf("%s page %d: %v", j.Stage, j.Offset, err)
		}
		raw, _ = json.Marshal(j)
		j = CSVTerms{}
		if err := json.Unmarshal(raw, &j); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{batch, rest} {
		if j.Stage != "CHECK" || j.BatchID != id {
			t.Fatal("wrong residual batch")
		}
		start := j.Submitted
		for offset := 0; offset < len(j.Missing)-start; offset += 10 {
			observe(reviewPage(d.AnalysisID, id, "COLLECTING", "", end, j.Missing[start:], "", offset, 100, "", 0))
		}
		if j.Stage != "SUBMIT" {
			t.Fatal("membership")
		}
		stop := min(start+100, len(j.Missing))
		terms := j.Missing[start:stop]
		remaining := len(j.Missing) - stop
		observe(reviewPage(d.AnalysisID, id, "UNDER_REVIEW", "", end, terms, "", 0, 100, rest, remaining))
		set := uuid.NewString()
		for offset := 0; offset < len(terms); offset += 10 {
			if j.Stage != "REVIEW" {
				t.Fatal("premature decision")
			}
			observe(reviewPage(d.AnalysisID, id, "DECIDED", set, end, terms, "", offset, 100, rest, remaining))
		}
	}
	if j.Stage != "PIN" || j.Submitted != 101 || j.BatchNumber != 2 || !j.AwaitPin {
		t.Fatal("incomplete review")
	}
}
func reviewCounts() csvObject {
	return csvObject{"collected": 0, "underReview": 0, "published": 0, "changesRequested": 0, "rejected": 0, "expired": 0, "notReady": 0}
}

// ReviewBatchObservation.read builds the version and counts over the entire
// observation, then returns at most ten entries (even on ADD and SUBMIT).
func reviewPage(ctx, batch, state, set string, end time.Time, terms []CSVTermUse, rejected string, offset, limit int, rest string, remaining int, successor ...string) csvObject {
	counts := reviewCounts()
	action := map[string]string{"NONE": "NONE", "COLLECTING": "SUBMIT_REVIEW", "UNDER_REVIEW": "WAIT_HUMAN_DECISION", "DECIDED": "NONE", "DISCARDED": "NONE", "EXPIRED": "RESUBMIT_REVIEW"}[state]
	all := []csvObject{}
	for n, t := range terms {
		id := t.RevisionID
		item := csvObject{"revisionId": id, "rowVersion": 0, "currentValidationRunId": csvCommandKey([]any{"run", id}), "discoveryRequestId": csvCommandKey([]any{"request", id}), "semanticId": t.SemanticID, "artifactType": t.ArtifactType}
		status, key := "COLLECTED", "collected"
		if state != "COLLECTING" {
			item["position"] = n + 1
		}
		switch state {
		case "UNDER_REVIEW":
			status, key = "UNDER_REVIEW", "underReview"
		case "EXPIRED":
			status, key = "EXPIRED", "expired"
		case "DECIDED":
			if t.Outcome == "CHANGES_REQUESTED" {
				delete(item, "currentValidationRunId")
				item["rowVersion"] = 1
				item["reviewFeedback"] = csvObject{"decision": "CHANGES_REQUESTED"}
				status, key, action = "CHANGES_REQUESTED", "changesRequested", "REVISE_ITEMS"
			} else if rejected == id {
				delete(item, "currentValidationRunId")
				item["rowVersion"] = 1
				item["reviewFeedback"] = csvObject{"decision": "REJECTED"}
				status, key, action = "REJECTED", "rejected", "REVISE_ITEMS"
			} else {
				status, key = "PUBLISHED", "published"
				item["publication"] = csvObject{"semanticVersion": t.Version, "publicationSetId": set}
			}
		}
		if (state == "COLLECTING" || state == "EXPIRED") && t.Outcome == "NOT_READY" {
			status, key = "NOT_READY", "notReady"
			delete(item, "currentValidationRunId")
			item["notReadyReason"] = "DRAFT_VERSION_CONFLICT"
		}
		item["itemState"] = status
		counts[key] = counts[key].(int) + 1
		all = append(all, item)
	}
	if state == "EXPIRED" && counts["expired"] == 0 {
		action = "NONE"
	}
	b := csvObject{"kind": "REVIEW_BATCH", "state": state, "itemCount": len(all), "reviewContextRef": ctx, "maxItems": limit, "allowedActions": []string{action}, "items": all, "counts": counts}
	if batch != "" {
		b["reviewBatchId"] = batch
	}
	if remaining > 0 {
		b["remainingBatchId"], b["remainingCount"] = rest, remaining
	}
	if state == "DECIDED" && counts["published"].(int) > 0 {
		b["publicationSetId"] = set
	}
	if state == "UNDER_REVIEW" || state == "DECIDED" || state == "EXPIRED" {
		status := state
		if state == "UNDER_REVIEW" {
			status = "OPEN"
			b["pollAfterSeconds"] = 5
		}
		b["currentChallenge"] = csvObject{"challengeId": batch, "challengeStatus": status, "expiresAt": end.UTC()}
	}
	if len(successor) == 1 {
		b["successorBatchId"], b["allowedActions"] = successor[0], []string{"NONE"}
	}
	b["version"] = Digest(b)
	b["itemsOffset"], b["items"] = offset, all[offset:min(offset+10, len(all))]
	if offset+10 < len(all) {
		b["nextItemsOffset"] = offset + 10
	}
	return b
}

func TestCSVLivePartialPages(t *testing.T) {
	d, _, _ := csvFixture(t)
	batch, set := uuid.NewString(), uuid.NewString()
	j := CSVTerms{Stage: "REVIEW", BatchID: batch, Limit: 100}
	for n := range 11 {
		id, iri := uuid.NewString(), fmt.Sprintf("urn:example:p%d", n)
		j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: iri, ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: n, RevisionID: id, Version: "1.0.0"})
	}
	end := time.Now().Add(time.Hour)
	for _, offset := range []int{0, 10} {
		b := reviewPage(d.AnalysisID, batch, "DECIDED", set, end, j.Missing, j.Missing[10].RevisionID, offset, 100, "", 0)
		raw, _ := json.Marshal(b)
		if err := j.observeBatch(d, raw); err != nil {
			t.Fatal(err)
		}
		if offset == 0 && (j.Stage != "REVIEW" || j.Offset != 10 || j.Missing[0].Approved || !j.Partial[0].Approved) {
			t.Fatal("decision before reading every page", j.Stage, j.Offset)
		}
		raw, _ = json.Marshal(j)
		j = CSVTerms{}
		if json.Unmarshal(raw, &j) != nil {
			t.Fatal("restart")
		}
	}
	if j.Stage != "CHANGE" || j.Index != 10 || j.Missing[10].Approved {
		t.Fatal("wrong column", j.Stage, j.Index)
	}
}

func TestCSVLiveOwnerBoundary(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare")
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	p := d.Start.CSV.Pin
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	run := func(j CSVTerms, response orchestration.GatewayResponse, stage string) CSVTerms {
		t.Helper()
		j.Started = time.Now().UTC().Add(-time.Hour)
		j.Pin = &p
		j.Command.CommandKey = uuid.NewString()
		store.draft.Terms = &j
		calls := 0
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.RowOperation == orchestration.RowPin && j.Stage != "PIN" {
				return liveResponse(p), nil
			}
			calls++
			return response, nil
		}
		r, e := c.csvTermsStep(ctx, i, sum, store.draft, items, j, nil)
		if stage == "BLOCKED" {
			if e == nil || calls != 1 || store.draft.Terms.Serial != j.Serial {
				t.Fatal("permanent failure consumed checkpoint", e)
			}
			// A refused mutation stays fenced by its admission after restart.
			// A read can be repeated, but must still leave the checkpoint intact.
			store.restart(t)
			before := Digest(store.draft.Terms)
			_, again := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
			wantCalls := 1
			if j.Stage == "CONTEXT" {
				wantCalls++
			}
			if again == nil || mandateDecision(again).Action() != orchestration.Stop || calls != wantCalls || Digest(store.draft.Terms) != before {
				t.Fatal("refusal did not survive restart", j.Stage, response.Problem.Code, again, calls)
			}
			return j
		}
		if e != nil || calls != 1 || r.Terms == nil || r.Terms.Stage != stage || r.Terms.Serial != j.Serial+1 || !r.Started.Equal(j.Started) {
			t.Fatalf("%s -> %s: %v, %v, calls %d", j.Stage, stage, e, r.Reasons, calls)
		}
		return *r.Terms
	}
	stale := semanticProblem(409, "ROW_STALE_VERSION")
	run(CSVTerms{Stage: "PIN"}, stale, "PIN")
	run(CSVTerms{Stage: "PIN", AwaitPin: true}, semanticProblem(409, "IDEMPOTENCY_KEY_REUSE"), "HELD")
	run(CSVTerms{Stage: "PIN", RequireSuccessor: true}, liveResponse(p), "PIN")
	run(CSVTerms{Stage: "PIN", RequireSuccessor: true, Attempts: MaxRetryAttempts - 1}, stale, "HELD")
	stale.RetryAfter = "90"
	if w := run(CSVTerms{Stage: "PIN", RequireSuccessor: true}, stale, "PIN"); w.Attempts != 1 || time.Until(w.Due) < 85*time.Second || !w.RequireSuccessor {
		t.Fatal("unbounded or shortened hold", w.Attempts, w.Due)
	}
	foreign := p
	foreign.Version++
	foreign.PracticeRef = uuid.NewString()
	run(CSVTerms{Stage: "PIN", AwaitPin: true}, liveResponse(foreign), "HELD")
	term := CSVTermUse{CSVTerm: CSVTerm{SemanticID: "urn:pending", ArtifactType: "PROPERTY", Role: "COLUMN"}, RevisionID: uuid.NewString(), Version: "1"}
	run(CSVTerms{Stage: "VALIDATE", Effect: TableReviewEffect{RevisionID: term.RevisionID}}, liveResponse(commandReceipt(csvObject{"revision_id": term.RevisionID, "status": "FAIL", "error_count": 1, "validation_run_id": uuid.NewString(), "validated_row_version": 0})), "HELD")
	batch := uuid.NewString()
	term.Outcome = "NOT_READY"
	run(CSVTerms{Stage: "CHECK", BatchID: batch, Limit: 100, Missing: []CSVTermUse{term}}, liveResponse(reviewPage(d.AnalysisID, batch, "COLLECTING", "", time.Time{}, []CSVTermUse{term}, "", 0, 100, "", 0)), "HELD")
	run(CSVTerms{Stage: "RESUBMIT", Limit: 100, ExpiredID: batch}, semanticProblem(422, "SEM_REVIEW_BATCH_EMPTY"), "BLOCKED")
	for stage, codes := range map[string][]string{
		"CONTEXT":  {"SEM_REVIEW_BATCH_DISABLED", "SEM_HUMAN_REQUIRED"},
		"VALIDATE": {"REVISION_NOT_FOUND", "DRAFT_VERSION_CONFLICT", "PROPOSAL_RECEIPT_NOT_FOUND"},
		"ADD":      {"SEM_REVIEW_BATCH_ITEM_NOT_OWNED", "SEM_REVIEW_BATCH_ITEM_UNDER_REVIEW", "SEM_REVIEW_BATCH_ITEM_DUPLICATE_ARTIFACT", "SEM_REVIEW_BATCH_COLLECTING_LIMIT", "SEM_REVIEW_BATCH_ITEM_TYPE_UNSUPPORTED", "CURRENT_GREEN_VALIDATION_REQUIRED"},
		"REMOVE":   {"SEM_REVIEW_BATCH_NOT_FOUND", "DRAFT_VERSION_CONFLICT"},
		"SUBMIT":   {"SEM_REVIEW_BATCH_ITEMS_NOT_READY", "SEM_REVIEW_BATCH_EMPTY", "SEM_REVIEW_BATCH_NOT_COLLECTING", "IDEMPOTENCY_KEY_REUSE", "PROPOSAL_RECONCILE_REQUIRED"},
		// EMPTY on RESUBMIT runs through the full correction in TestCSVLiveEmptyRenewal.
		"RESUBMIT": {"SEM_REVIEW_BATCH_NOT_COLLECTING", "CONFLICT"},
	} {
		for _, code := range codes {
			status := 409
			if strings.HasSuffix(code, "NOT_FOUND") {
				status = 404
			}
			if stage == "CONTEXT" || strings.HasSuffix(code, "NOT_OWNED") {
				status = 403
			}
			want := "BLOCKED"
			if code == "SEM_REVIEW_BATCH_NOT_COLLECTING" {
				want = "PIN"
			}
			run(CSVTerms{Stage: stage, Limit: 100, BatchID: uuid.NewString(), ExpiredID: uuid.NewString(), Obsolete: []CSVTermUse{term}, Effect: TableReviewEffect{RevisionID: term.RevisionID, ValidationRun: uuid.NewString()}}, semanticProblem(status, code), want)
		}
	}
	for _, state := range []string{"UNDER_REVIEW", "DISCARDED"} {
		run(CSVTerms{Stage: "CONTEXT"}, liveResponse(reviewPage(d.AnalysisID, uuid.NewString(), state, "", time.Now().Add(time.Hour), []CSVTermUse{term}, "", 0, 100, "", 0)), "HELD")
	}
}

func TestCSVLiveExpiredReadiness(t *testing.T) {
	d, _, _ := csvFixture(t)
	batch := uuid.NewString()
	terms := []CSVTermUse{}
	for n := range 11 {
		terms = append(terms, CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:p%d", n), ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: n, RevisionID: uuid.NewString(), Version: "1"})
	}
	end := time.Now().Add(-time.Hour)
	for _, state := range []string{"NOT_READY", "CHANGES_REQUESTED", "EXPIRED"} {
		j := CSVTerms{Stage: "SUBMIT", Limit: 100, BatchID: batch, Missing: slices.Clone(terms)}
		rows := slices.Clone(terms)
		rows[10].Outcome = state
		for _, off := range []int{0, 10} {
			card := "EXPIRED"
			if state == "CHANGES_REQUESTED" {
				card = "DECIDED"
			}
			page := reviewPage(d.AnalysisID, batch, card, uuid.NameSpaceOID.String(), end, rows, "", off, 100, "", 0)
			raw, _ := json.Marshal(page)
			if err := j.observeBatch(d, raw); err != nil {
				t.Fatal(state, err)
			}
			j = reloadTerms(t, j)
		}
		next := CSVTerms{Stage: "PIN"}
		if err := next.inherit(j); err != nil {
			t.Fatal(err)
		}
		if state == "CHANGES_REQUESTED" {
			if len(next.Refused) != 1 || j.Reason != "CSV_TERMS_REJECTED" {
				t.Fatal("decision lost")
			}
		} else if len(next.Refused) != 0 || len(next.Expired) != 11 || j.Reason != "CSV_TERMS_EXPIRED" {
			t.Fatal("expiry recorded as rejection")
		}
	}
}

func TestCSVLivePracticeEvidence(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	prev := CSVRevision{CommandKey: uuid.NewString(), State: "BLOCKED", Revision: 1, OwnerVersion: 3, Started: time.Now().UTC(), Delivery: CSVReceived, BasisHash: "sha256:" + Digest("blocked")}
	p := d.Start.CSV.Pin
	p.Version++
	p.Catalog.Hash = "sha256:" + Digest("changed")
	p.Catalog.PublicationSetID = uuid.NewString()
	store := &liveStore{draft: d, items: items, rev: &prev}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	head := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": 4, "lockVersion": 4, "revision": 1, "basisHash": prev.BasisHash, "state": "STALE", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		return liveResponse(head), nil
	}
	for _, state := range []string{"PINNED", "DRAFT", "VERIFYING", "VERIFIED", "IN_REVIEW", "BLOCKED", "CHANGES_REQUESTED", "REJECTED", "APPROVED", "HELD", "CANDIDATE_FROZEN", "RESERVED", "PUBLISHED", "INSTALLED", "AUTHORIZED", "OUTCOME_READY", "VISIBLE"} {
		head["state"] = state
		if _, err := c.termsPracticeVersion(ctx, i, sum, d, p, &prev); err == nil || store.rev != &prev {
			t.Fatal("unverified head", state)
		}
	}
	head["state"] = "STALE"
	for k, v := range (csvObject{"revision": 2, "basisHash": "sha256:" + Digest("foreign"), "profileHash": "", "sourceId": "", "onboardingVersionId": uuid.NewString(), "lockVersion": 3}) {
		saved := head[k]
		head[k] = v
		if _, err := c.termsPracticeVersion(ctx, i, sum, d, p, &prev); err == nil || store.rev != &prev {
			t.Fatal("foreign head", k)
		}
		head[k] = saved
	}
	// A prior catalog check can already have installed the new binding.
	d.Start.CSV.Pin = p
	d.Start.CSV.PracticeVersion = 4
	store.draft = d
	j := CSVTerms{Stage: "PIN", Started: prev.Started, Command: CSVCommand{CommandKey: uuid.NewString()}}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			return liveResponse(p), nil
		}
		return liveResponse(head), nil
	}
	ready := bridge.execute
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			return ready(r)
		}
		stale := semanticProblem(409, "ROW_STALE_VERSION")
		stale.RetryAfter = "90"
		return stale, nil
	}
	paused, e := c.csvTermsStep(ctx, i, sum, d, items, j, &prev)
	if e != nil || paused.Terms.Stage != "PIN" || time.Until(paused.Due) < 85*time.Second || paused.Attempts != 1 || store.rev != &prev {
		t.Fatal("practice propagation", e, paused.Reasons)
	}
	j = *store.draft.Terms
	j.Due = time.Time{}
	bridge.execute = ready
	r, err := c.csvTermsStep(ctx, i, sum, d, items, j, &prev)
	if err != nil || r.Terms.Stage != "ASSESS" || store.rev.State != "STALE" || store.rev.Serial != prev.Serial+1 || store.rev.OwnerVersion != 4 {
		t.Fatal("local stale reconciliation", err, store.rev.State)
	}
}

func TestCSVLiveSuccessorPages(t *testing.T) {
	d, _, _ := csvFixture(t)
	end := time.Now().Add(time.Hour)
	j := CSVTerms{Stage: "REVIEW", BatchID: uuid.NewString(), Limit: 100}
	for n := range 11 {
		id := uuid.NewString()
		j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:prop:%d", n), ArtifactType: "PROPERTY"}, RevisionID: id, Version: "1"})
	}
	// The owner clock decides expiry. Do not expose the new challenge with
	// the former card's deadline while its membership is still unverified.
	successorID := uuid.NewString()
	parent, expiredAt, original := j.BatchID, time.Now().Add(-time.Minute), slices.Clone(j.Missing)
	for _, off := range []int{0, 10} {
		expired, _ := json.Marshal(reviewPage(d.AnalysisID, parent, "EXPIRED", "", expiredAt, original, "", off, 100, "", 0, successorID))
		if err := j.observeBatch(d, expired); err != nil {
			t.Fatal("parent", off, err)
		}
		j = reloadTerms(t, j)
	}
	if j.BatchID != successorID || !j.ChallengeEnd.IsZero() || len(j.ReviewIDs) != len(j.Missing) {
		t.Fatal("unverified successor with inherited deadline")
	}
	page := func(off int) []byte {
		raw, _ := json.Marshal(reviewPage(d.AnalysisID, j.BatchID, "UNDER_REVIEW", "", end, j.Missing, "", off, 100, "", 0))
		return raw
	}
	if err := j.observeBatch(d, page(0)); err != nil || !j.ChallengeEnd.IsZero() || j.Offset != 10 {
		t.Fatal("incomplete successor", err)
	}
	j = reloadTerms(t, j)
	foreign := previewObject(page(10))
	foreign["items"].([]any)[0].(csvObject)["revisionId"] = uuid.NewString()
	raw, _ := json.Marshal(foreign)
	wrong := reloadTerms(t, j)
	if wrong.observeBatch(d, raw) == nil {
		t.Fatal("foreign successor")
	}
	if err := j.observeBatch(d, page(10)); err != nil || !j.ChallengeEnd.Equal(end) || j.Offset != 0 || j.Checked != nil {
		t.Fatal("unverified last page", err)
	}
}

func TestCSVLiveSuccessorBetweenPages(t *testing.T) {
	t.Run("live", func(t *testing.T) { successorBetweenPages(t, false) })
	t.Run("already-decided", func(t *testing.T) { successorBetweenPages(t, true) })
}

func successorBetweenPages(t *testing.T, alreadyDecided bool) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.proposal.read")
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	parent, child := uuid.NewString(), uuid.NewString()
	j := CSVTerms{Stage: "REVIEW", BatchID: parent, BatchNumber: 1, Limit: 100, Pin: &d.Start.CSV.Pin, Started: time.Now().UTC(), Command: CSVCommand{CommandKey: uuid.NewString()}}
	for n := range 11 {
		j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:p%d", n), ArtifactType: "PROPERTY"}, RevisionID: uuid.NewString(), Version: "1"})
	}
	store.draft.Terms = &j
	rows := slices.Clone(j.Missing)
	end := time.Now().UTC()
	var offsets []int
	var superseded, decided bool
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			return liveResponse(d.Start.CSV.Pin), nil
		}
		if r.CapabilityID == csvRead {
			p := d.Start.CSV.Pin
			return liveResponse(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": d.Start.CSV.PracticeVersion, "lockVersion": d.Start.CSV.PracticeVersion, "state": "PINNED", "revision": 0, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		}
		if r.CapabilityID != "ouf.semantic.proposal.read" {
			t.Fatal("unexpected effect", r.CapabilityID)
		}
		cur := store.draft.Terms
		if cur.Recheck != nil {
			cur = cur.Recheck
		}
		args := previewObject(r.Arguments)
		if args["reviewBatchId"] == child || args["reviewContextRef"] == d.AnalysisID {
			if decided {
				return liveResponse(reviewPage(d.AnalysisID, child, "DECIDED", uuid.NameSpaceOID.String(), end, rows, rows[0].RevisionID, cur.Offset, 100, "", 0)), nil
			}
			return liveResponse(reviewPage(d.AnalysisID, child, "UNDER_REVIEW", "", end.Add(time.Hour), rows, "", cur.Offset, 100, "", 0)), nil
		}
		if args["reviewBatchId"] != parent {
			t.Fatal("foreign predecessor")
		}
		offsets = append(offsets, cur.Offset)
		var successor []string
		if len(offsets) > 1 {
			successor = []string{child}
		}
		return liveResponse(reviewPage(d.AnalysisID, parent, "EXPIRED", "", end, rows, "", cur.Offset, 100, "", 0, successor...)), nil
	}
	for range 21 {
		store.restart(t)
		rev, err := c.CSVStep(ctx, i, store.draft.Start, nil)
		if err != nil || rev.State == "HELD" {
			t.Fatal(err, rev.Reasons, offsets)
		}
		if decided && rev.Terms.Recheck == nil && rev.Terms.ContextTarget == "" {
			if rev.Terms.Stage != "PIN" || len(rev.Terms.PreviousApprovals) != 10 || len(rev.Terms.Refused) != 1 || len(rev.Terms.History) != 2 || len(rev.Terms.Missing) != 1 {
				t.Fatal("lost successor evidence or current plan")
			}
			return
		}
		if rev.Terms.BatchID == child && !rev.Terms.ChallengeEnd.IsZero() {
			if superseded {
				decided = true
				continue
			}
			if !slices.Equal(offsets, []int{0, 10, 0, 10}) {
				t.Fatal("did not reread parent", offsets)
			}
			// Exercise the same transition after a different proposal has cleared
			// the old journal and only the superseded card survives on the revision.
			superseded = true
			decided = alreadyDecided
			old := rev.Terms.History[parent]
			old.Version, old.Successor = Digest("prior"), ""
			next := CSVTerms{Stage: "CONTEXT", Pin: &d.Start.CSV.Pin, Command: CSVCommand{CommandKey: uuid.NewString()}, Missing: []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:later"}}}}
			next.restoreRevision(CSVRevision{Started: j.Started, TermHistory: map[string]CSVTermBatch{parent: old}})
			store.draft.Terms = &next
		}
	}
	t.Fatal("incomplete successor scan", offsets)
}

// Repeating a candidate that differs from its published term cannot work.
func TestCSVLiveDefinitionConflict(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	now := time.Now().UTC()
	pub := items[0].Disposition.Publication
	first := TableWorkOption{TermRef: pub.SemanticID, RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
	problem := semanticProblem(409, TableAssessBindingStale)
	problem.Problem.ConflictReason = "PUBLISHED_DEFINITION_DIFFERS"
	for _, others := range [][]TableWorkOption{{{TermRef: pub.SemanticID, Publication: pub}}, nil} {
		state := TableWorkState{Started: now, Stage: TableAssess, Attempts: 2, Options: append([]TableWorkOption{first}, others...)}
		job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, CatalogHash: d.CatalogHash, Revision: 4, Phase: "DISCOVERY", Lease: now.Add(BatchLease), Columns: []TableWorkItem{{State: state, Metadata: BatchPreviewColumn{InvalidCount: new(int64)}}}}
		g := csvDispatch{t: t, reply: csvObject{"response": problem}, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}
		w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
		results, err := w.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil {
			t.Fatal(err)
		}
		r := results[0]
		if r.CheckCatalog || r.BlockCode != "" || r.State.AssessmentPending || len(r.State.Options) != len(others) {
			t.Fatalf("repeated candidate %+v", r)
		}
		if len(others) > 0 && (!r.Due.Equal(now) || r.State.Options[0].Publication == nil) || len(others) == 0 && r.Disposition.ReasonCode != CSVCandidateRefused {
			t.Fatalf("no exit %+v", r)
		}
	}

	// The terms journal would otherwise read the same pin and repeat it forever.
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			return liveResponse(d.Start.CSV.Pin), nil
		}
		return problem, nil
	}
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)}
	in.Target.Transform.ID = "IDENTITY"
	_, err := w.AssessTableTarget(ctx, i, "sum", d, TableWorkItem{}, TableWorkOption{TermRef: pub.SemanticID, Publication: pub}, in)
	if !errors.As(err, new(definitionDiffers)) || TableErrorCode(err) != TableAssessBindingStale {
		t.Fatal("lost reason", err)
	}
}
