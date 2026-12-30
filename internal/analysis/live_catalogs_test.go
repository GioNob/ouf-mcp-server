package analysis

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func liveFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/d-" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestD2CatalogWait(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	raw := liveFixture(t, "catalog-wait")
	var status struct {
		RequestID     string
		NextAttemptAt time.Time
	}
	if json.Unmarshal(raw, &status) != nil {
		t.Fatal("fixture")
	}
	now := status.NextAttemptAt.Add(-time.Minute)
	r := orchestration.Result{Body: raw, Observation: orchestration.OwnerObservation{At: now, Status: 200}}
	col := BatchWorkColumn{RequestID: status.RequestID}
	got := batchDiscoveryResult(col, BatchStatus, r)
	if got.Due.Before(status.NextAttemptAt) || got.State != "PENDING" {
		t.Fatal("catalog wait lost")
	}
	next := "00000000-0000-4000-8000-000000000033"
	r.Body, _ = json.Marshal(map[string]string{"state": "SUCCEEDED", "requestId": status.RequestID, "continuationRequestId": next})
	got = batchDiscoveryResult(col, BatchStatus, r)
	if got.Stage != BatchStatus || got.Outcome.RequestID != next {
		t.Fatal("continuation lost")
	}
}
func liveStart(t *testing.T) BatchStart {
	var pin CSVPin
	if json.Unmarshal(liveFixture(t, "meaning-metadata"), &pin) != nil {
		t.Fatal("pin")
	}
	return BatchStart{ID: Digest("batch"), CSV: &CSVBinding{Pin: pin, ModelID: "00000000-0000-4000-8000-000000000030", ReaderRevision: new(int64(1))}}
}
func TestD2WindowAndBudget(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	now := time.Now().UTC()
	col := BatchWorkColumn{OwnerEnd: now, RetryStarted: now.Add(-time.Hour), RetryAttempts: 12}
	pause := pauseDiscovery(col, BatchRequest)
	if pause.State != "PENDING" || !pause.Due.IsZero() || pause.RetryAttempts != 12 {
		t.Fatal("expired window closed or resubmitted")
	}
	col.RequestID = "00000000-0000-4000-8000-000000000032"
	pause = pauseDiscovery(col, BatchRequest)
	if pause.Stage != BatchStatus || pause.Outcome.RequestID != col.RequestID {
		t.Fatal("receipt lost")
	}
	start := liveStart(t)
	w := BatchWorker{Now: func() time.Time { return now }}
	i := orchestration.Identity{TenantID: start.CSV.Pin.Tenant, ActorType: "HUMAN", Delegation: "test", Scopes: []string{csvRead, "ouf.semantic.discovery"}}
	d := TableDraft{Start: start}
	for _, l := range []liveCatalogSearch{{Started: now, Attempts: MaxRetryAttempts}, {Started: now.Add(-batchBudget)}} {
		l.step(t.Context(), w, i, "", d, TableReviewItem{}, &csvColumnSearch{}, 1)
		if l.Stage != "PAUSED" {
			t.Fatal("budget")
		}
	}
	p := &CSVPipeline{Columns: map[int]*csvColumnSearch{0: {Fits: []csvCatalogFit{{Label: "Colore"}}}}}
	if p.liveStep(t.Context(), w, i, "", d, []TableReviewItem{{}}) {
		t.Fatal("local result ignored")
	}
}

func TestD2Origin(t *testing.T) {
	start := liveStart(t)
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "false")
	if _, ok := meaningRead(start, 1); ok {
		t.Fatal("disabled read")
	}
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	raw := liveFixture(t, "meaning-metadata")
	m, reason := verifyMeaning(raw, start, 1)
	if m == nil {
		t.Fatal(reason)
	}
	scope := Scope{Tenant: "t1", Principal: "user-a", Service: "mcp"}
	args := m.request(scope, start.CSV.Pin)
	expected := previewObject(liveFixture(t, "discovery-request"))
	key := args["idempotencyKey"]
	args["idempotencyKey"] = expected["idempotencyKey"]
	b, _ := json.Marshal(args)
	if Digest(previewObject(b)) != Digest(expected) {
		t.Fatal("different wire")
	}
	if m.request(scope, start.CSV.Pin)["idempotencyKey"] != key {
		t.Fatal("unstable retry")
	}
	scope.Principal = "user-b"
	if m.request(scope, start.CSV.Pin)["idempotencyKey"] == key {
		t.Fatal("shared admission")
	}
	scope.Principal = "user-a"
	m.Evidence.Revision++
	if m.request(scope, start.CSV.Pin)["idempotencyKey"] == key {
		t.Fatal("reused key")
	}
	for _, code := range []string{"NO_VERIFIED_MEANING", "COLUMN_RESTRICTED", "PROFILE_CLASSIFICATION_PENDING", "UNSAFE_MEANING_TERMS"} {
		local, _ := json.Marshal(csvObject{"contract": "MeaningMetadataV1", "state": "LOCAL_ONLY", "reasonCode": code})
		if m, r := verifyMeaning(local, start, 1); m != nil || r != code {
			t.Fatal("local refusal")
		}
	}
	reject := func(b []byte) {
		t.Helper()
		if m, _ := verifyMeaning(b, start, 1); m != nil {
			t.Fatal("unverified document accepted")
		}
	}
	for _, extra := range []string{`"field":"COLUMN_MEANING_LABEL",`, `"sampleValues":["PRIVATE"],`, `"termsOrigin":"MCP_ONBOARDING_METADATA_V1",`, `"description":"PRIVATE",`} {
		reject([]byte("{" + extra + string(raw[1:])))
	}
	reject(append(raw, '{', '}'))
	for k := range previewObject(raw) {
		doc := previewObject(raw)
		delete(doc, k)
		b, _ := json.Marshal(doc)
		reject(b)
	}
	for k, v := range (csvObject{"ordinal": json.Number("1.0"), "classField": nil, "practiceRef": "invalid", "tenant": "other", "revision": 0, "assetId": start.ID, "evidenceHash": "sha256:0", "field": "SAMPLE", "meaningTerms": []string{"altro"}}) {
		doc := previewObject(raw)
		doc[k] = v
		b, _ := json.Marshal(doc)
		reject(b)
	}
	for _, n := range []int{-1, 0, 2, 512} {
		if m, _ := verifyMeaning(raw, start, n); m != nil {
			t.Fatal("ordinal")
		}
	}
	start.CSV.Pin.Unit.Version++
	reject(raw)
	for _, id := range []string{"00000000-0000-4000-8000-000000000031", strings.ToUpper(start.ID), start.ID[1:], ""} {
		start.ID = id
		if _, ok := meaningRead(start, 1); ok {
			t.Fatal("fabricated opening identifier")
		}
	}
}
func TestD2DelegatedChannel(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	c, store, i, ctx, b := columnRun(t, 2)
	d := store.draft
	start := liveStart(t)
	d.Start.CSV, d.Start.ID = start.CSV, start.ID
	i.TenantID = start.CSV.Pin.Tenant
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.discovery", "ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates")
	sum, _ := c.Manifest.Checksum()
	p := &CSVPipeline{Columns: map[int]*csvColumnSearch{1: {Stage: 8}}}
	w := BatchWorker{Manifest: c.Manifest, Service: c.Service}
	calls := 0
	id := "00000000-0000-4000-8000-000000000032"
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		args := previewObject(r.Arguments)
		if r.Identity.Delegation == "" {
			t.Fatal("missing delegation")
		}
		switch calls {
		case 1:
			query, _ := meaningRead(d.Start, 1)
			if r.CapabilityID != csvRead || r.RowOperation != orchestration.RowRead || Digest(args) != Digest(previewObject(wire255(query))) {
				t.Fatal("read")
			}
			return orchestration.GatewayResponse{Status: 200, Body: liveFixture(t, "meaning-metadata")}, nil
		case 2:
			expected := previewObject(liveFixture(t, "discovery-request"))
			expected["idempotencyKey"] = args["idempotencyKey"]
			if r.CapabilityID != "ouf.semantic.discovery" || Digest(args) != Digest(expected) {
				t.Fatal("request")
			}
			return liveResponse(csvObject{"requestId": id, "state": "SUCCEEDED"}), nil
		case 3:
			if r.CapabilityID != "ouf.semantic.discovery.candidates" || len(args) != 4 || args["projection"] != "COMPACT" || args["requestId"] != id || args["includeState"] != true || args["limit"] != json.Number("16") {
				t.Fatal("compact page")
			}
			return liveResponse(csvObject{"requestId": id, "state": "SUCCEEDED", "candidates": []any{}}), nil
		default:
			t.Fatal("unexpected call")
		}
		return orchestration.GatewayResponse{}, nil
	}
	for n := 0; n < 6; n++ {
		if !p.liveStep(ctx, w, i, sum, d, store.items) {
			break
		}
		// Simulate process replacement after every admission.
		raw, _ := json.Marshal(p)
		p = new(CSVPipeline)
		if json.Unmarshal(raw, p) != nil {
			t.Fatal("checkpoint")
		}
	}
	if calls != 3 || p.Columns[1].Live.Stage != "DONE" {
		t.Fatal("delegated calls", calls, p.Columns[1].Live.Stage, p.Columns[1].Live.LocalOnlyReason)
	}
}

func TestD2PartialAndResume(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	now := time.Date(2026, 12, 30, 9, 4, 0, 0, time.UTC)
	l := liveCatalogSearch{Stage: BatchRequest, Started: now}
	doc := previewObject(liveFixture(t, "catalog-wait"))
	doc["localMatches"] = []any{csvObject{"artifactId": "00000000-0000-4000-8000-000000000033", "revisionId": "00000000-0000-4000-8000-000000000034", "semanticId": "https://v.invalid/ns/colore", "publicationSetId": "00000000-0000-4000-8000-000000000035"}}
	doc["catalogWaits"].(csvObject)["catalog-a"] = "PRIVATE"
	if !l.observe(wire255(doc), now) || len(l.CatalogWaits) != 1 || len(l.LocalMatches) != 1 || l.notice() == "" || strings.Contains(string(wire255(l)), "PRIVATE") {
		t.Fatal("progress or unsafe explanation")
	}
	previous := l.RequestID
	next := "00000000-0000-4000-8000-000000000037"
	if !l.observe(wire255(csvObject{"state": "SUCCEEDED", "requestId": previous, "continuationRequestId": next}), l.Due) || l.RequestID != next || l.Previous[0] != previous || len(l.LocalMatches) != 1 {
		t.Fatal("continuation")
	}
	if l.observe(wire255(csvObject{"state": "SUCCEEDED", "requestId": next, "continuationRequestId": previous}), l.Due) {
		t.Fatal("cycle")
	}
	for _, code := range []string{"LIVE_CATALOG_CONFIGURATION_INVALID", "LIVE_CATALOG_NOT_REGISTERED", "LIVE_TERMS_OR_CATALOG_UNAVAILABLE"} {
		copy := l
		if !copy.observe(wire255(csvObject{"state": "SUCCEEDED", "requestId": next, "localOnlyReason": code}), l.Due) || copy.notice() == "" {
			t.Fatal("missing explanation")
		}
	}
	stale := liveCatalogSearch{Stage: BatchRequest, Started: now, Attempts: 2, Meaning: liveFixture(t, "meaning-metadata")}
	stale.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{At: now, Status: 409}, Problem: &orchestration.Problem{Status: 409, Code: "MEANING_METADATA_STALE"}}, nil, now)
	if stale.Stage != "" || stale.Meaning != nil || stale.Attempts != 2 {
		t.Fatal("stale evidence not refreshed")
	}
	expired := l
	expired.refusal(orchestration.Result{}, context.Canceled, now)
	if expired.Stage != BatchStatus || expired.RequestID != next || !expired.Due.After(now) {
		t.Fatal("lost cancelled read")
	}
	if l.observe(wire255(csvObject{"state": "UNKNOWN", "requestId": next, "continuationRequestId": "00000000-0000-4000-8000-000000000038"}), l.Due) {
		t.Fatal("unknown continuation")
	}
	for _, status := range []int{408, 425, 429, 500, 502, 503, 599} {
		copy := l
		copy.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{At: now, Due: now.Add(3 * time.Hour), Status: status}, Problem: &orchestration.Problem{Status: status}}, nil, now)
		if copy.Due.Before(now.Add(3*time.Hour)) || copy.Stage != BatchStatus || copy.RequestID != next {
			t.Fatal("lost recovery", status)
		}
	}
}

func TestD2ExplicitChoice(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000032"
	const candidate = "00000000-0000-4000-8000-000000000036"
	const term = "https://v.invalid/ns/colore"
	l := &liveCatalogSearch{Stage: BatchCandidates, RequestID: id}
	row := csvObject{"candidateId": candidate, "canonicalUri": term, "providerId": "catalog-a", "providerName": "Catalogo sintetico A", "providerTrust": "HIGH", "term": "colore", "label": "Colore", "score": 5.5, "state": "AVAILABLE", "provenance": []any{csvObject{"providerId": "catalog-a", "providerTrust": "HIGH"}}}
	page := csvObject{"requestId": id, "state": "RUNNING", "candidates": []any{row}, "adoptableCandidateIds": []string{candidate}}
	if l.candidates(wire255(page)) || len(l.Offers) > 0 {
		t.Fatal("early adoption")
	}
	page["state"] = "SUCCEEDED"
	delete(page, "adoptableCandidateIds")
	if !l.candidates(wire255(page)) || len(l.Offers) > 0 {
		t.Fatal("not adoptable")
	}
	page["adoptableCandidateIds"] = []string{candidate}
	row["sampleValues"] = []string{"PRIVATE"}
	if !l.candidates(wire255(page)) || len(l.Offers) != 0 {
		t.Fatal("unclosed candidate")
	}
	delete(row, "sampleValues")
	page["nextCursor"] = "cursor"
	l.Stage = BatchCandidates
	if !l.candidates(wire255(page)) || len(l.Offers) != 1 || l.Cursor != "cursor" {
		t.Fatal("compact candidate")
	}
	delete(page, "nextCursor")
	if !l.candidates(wire255(page)) || len(l.Offers) != 1 || l.Stage != TableAssess {
		t.Fatal("replay")
	}
	s := csvColumnSearch{Live: l}
	ref := TableCandidateRef{RequestID: id, CandidateID: candidate}
	if l.provider(ref) != "" {
		t.Fatal("before assessment")
	}
	l.Checked = 1
	l.finish("")
	s.addFit(TableCandidate{TermRef: term, Path: []string{term}, Origin: ref, TableAssessment: TableAssessment{Verdict: "FIT"}}, "Colore", nil)
	v := s.disposition(TableReviewItem{}).SafeMeanings()
	if v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || !strings.Contains(v.MeaningOptions[0].Definition, "catalog-a") || !strings.Contains(v.MeaningOptions[0].Definition, "HIGH") {
		t.Fatal("no explicit choice or provider")
	}
}

func TestD2Terms(t *testing.T) {
	for _, terms := range [][]string{nil, {}, {"a"}, {"abc123"}, {"testo libero"}, {"uno_due_tre_quattro"}, {"uno", "due", "tre", "alfa"}, {"luna", "ＬＵＮＡ"}, {"e\u0301co"}, {strings.Repeat("a", 33)}, {strings.Repeat("\U00010400", 17)}} {
		if validMeaningTerms(terms, []string{}) {
			t.Fatal("unsafe term")
		}
	}
	if !validMeaningTerms([]string{"data_inizio"}, []string{}) || validMeaningTerms([]string{strings.Repeat("a", 32)}, []string{strings.Repeat("b", 17)}) || !validMeaningTerms([]string{strings.Repeat("a", 32)}, []string{strings.Repeat("b", 16)}) {
		t.Fatal("budget")
	}
}
