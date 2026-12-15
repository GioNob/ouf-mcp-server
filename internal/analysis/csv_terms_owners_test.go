package analysis

import (
	"context"
	"encoding/json"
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

func (p ownerPlan) required() ([]string, error) {
	// RowV2.columnPolicy inspects the CSV leaves, not the current flag.
	policy := false
	for _, leaf := range p.Leaves {
		policy = policy || leaf.PolicyRef == testPolicy
	}
	if policy && p.Roots["dataset"] != csvDataset {
		return nil, ErrProfile
	}
	terms := map[string]bool{p.Roots["record"]: true}
	if !policy {
		for _, root := range p.Roots {
			terms[root] = true
		}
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
	blocked, err := c.ResumeCSVCatalog(ctx, i, sum, d)
	if err != nil || blocked.Phase != "BLOCKED" {
		t.Fatal("no successor", blocked.Phase, err)
	}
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
	if result.BlockCode != "" || !result.CheckCatalog || !result.Due.After(now) || result.State.Attempts != 2 || !result.State.Started.Equal(state.Started) {
		t.Fatalf("unrecoverable assessment: %+v", result)
	}
	for _, r := range []orchestration.GatewayResponse{semanticProblem(403, "FORBIDDEN"), semanticProblem(409, "IDEMPOTENCY_KEY_REUSE")} {
		if result := run(r); result.BlockCode == "" || result.CheckCatalog {
			t.Fatal("unrelated conflict")
		}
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
func reviewPage(ctx, batch, state, set string, end time.Time, terms []CSVTermUse, rejected string, offset, limit int, rest string, remaining int) csvObject {
	counts := reviewCounts()
	action := map[string]string{"NONE": "NONE", "COLLECTING": "SUBMIT_REVIEW", "UNDER_REVIEW": "WAIT_HUMAN_DECISION", "DECIDED": "NONE", "EXPIRED": "RESUBMIT_REVIEW"}[state]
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
			if rejected == id {
				delete(item, "currentValidationRunId")
				item["rowVersion"] = 1
				item["reviewFeedback"] = csvObject{"decision": "REJECTED"}
				status, key, action = "REJECTED", "rejected", "REVISE_ITEMS"
			} else {
				status, key = "PUBLISHED", "published"
				item["publication"] = csvObject{"semanticVersion": t.Version, "publicationSetId": set}
			}
		}
		item["itemState"] = status
		counts[key] = counts[key].(int) + 1
		all = append(all, item)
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
		if offset == 0 && (j.Stage != "REVIEW" || j.Offset != 10 || !j.Missing[0].Approved) {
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
