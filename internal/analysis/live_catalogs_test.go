package analysis

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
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
func stepLiveFixture(ctx context.Context, p *CSVPipeline, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) bool {
	p.Stage = 8
	p.queueLive(items, w.now())
	n := p.nextLive(items, w.now(), nil)
	if n < 0 {
		return false
	}
	s := p.Columns[n]
	s.Live.step(ctx, w, i, sum, d, items[n], s, p.Journal.AssessmentRevision)
	return true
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
	if stepLiveFixture(t.Context(), p, w, i, "", d, []TableReviewItem{{}}) {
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
		if !stepLiveFixture(ctx, p, w, i, sum, d, store.items) {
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

func TestLiveLocalDraftFirst(t *testing.T) {
	for _, flag := range []string{"false", "true"} {
		t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", flag)
		c, st, i, ctx, g := columnRun(t, 3)
		g.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.CapabilityID != "ouf.semantic.search.batch" {
				t.Fatalf("blocked local draft on %s", r.CapabilityID)
			}
			var q columnRequest
			if json.Unmarshal(r.Arguments, &q) != nil {
				t.Fatal("local search")
			}
			rows := make([]columnResult, len(q.Intents))
			for n, in := range q.Intents {
				rows[n] = columnResult{ID: in.ID, State: "NONE", Complete: true, Hits: []columnHit{}}
			}
			return columnReply(q, rows), nil
		}
		if changed, err := c.AdvanceCSVSearch(ctx, i, "sum", st.draft); !changed || err != nil {
			t.Fatal(err)
		}
		p := restartPipeline(t, st.draft.RowClass.Pipeline)
		check := func(p *CSVPipeline) {
			t.Helper()
			if p.Pending() || p.planPending(st.items) {
				t.Fatal("local proposal blocked")
			}
			for n := range st.items {
				l := p.Columns[n].Live
				if flag == "false" {
					if l != nil || strings.Contains(string(wire255(p)), `"Live`) {
						t.Fatal("disabled bytes")
					}
				} else if l == nil || l.Stage != liveWaiting || l.Attempts != 0 {
					t.Fatal("not deferred")
				}
			}
		}
		check(p)
		// The graph pipeline drains its last frontier before the same handoff.
		for _, s := range p.Columns {
			s.Live = nil
		}
		p.Stage = 7
		changed, err := p.step(ctx, BatchWorker{Manifest: c.Manifest, Service: c.Service}, i, "sum", st.draft, st.items)
		if err != nil || len(changed) != len(st.items) {
			t.Fatal("graph", err)
		}
		check(p)
	}
}

func TestLiveClassificationHandoff(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	c, store, i, ctx, b := columnRun(t, 2)
	d := store.draft
	start := liveStart(t)
	d.Start.CSV, d.Start.ID = start.CSV, start.ID
	i.TenantID = start.CSV.Pin.Tenant
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.discovery.candidates")
	sum, _ := c.Manifest.Checksum()
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{1: {Stage: 8}}}
	w := BatchWorker{Manifest: c.Manifest, Service: c.Service}
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != csvRead {
			t.Fatal("premature discovery")
		}
		return liveResponse(csvObject{"contract": "MeaningMetadataV1", "state": "LOCAL_ONLY", "reasonCode": "PROFILE_CLASSIFICATION_PENDING"}), nil
	}
	stepLiveFixture(ctx, p, w, i, sum, d, store.items)
	l := p.Columns[1].Live
	if l.Stage != "WAIT_CLASSIFICATION" || l.Due.IsZero() || p.Pending() || l.notice() == "" {
		t.Fatalf("local handoff: stage=%s due=%s pending=%v", l.Stage, l.Due, p.Pending())
	}
}

type liveDraftStore struct {
	pipelineStore
	serial      int64
	loseReceipt bool
}

func (s *liveDraftStore) SaveCSVLive(ctx context.Context, scope Scope, sum string, d TableDraft, r *CSVRevision, changed []int) error {
	p := d.RowClass.Pipeline
	if s.loseReceipt && p.Columns[1].Live.Stage == BatchCandidates && p.LiveUntil.IsZero() {
		s.loseReceipt = false
		return errLiveCrash
	}
	if d.Revision != s.draft.Revision || p.LiveSerial != s.serial+1 {
		return ErrConflict
	}
	s.serial++
	if len(changed) > 0 {
		if err := s.SaveCSVMeanings(ctx, scope, sum, d, changed); err != nil {
			return err
		}
	}
	raw, _ := json.Marshal(p)
	s.draft.RowClass.Pipeline = nil
	return json.Unmarshal(raw, &s.draft.RowClass.Pipeline)
}

func TestLiveReviewResume(t *testing.T) {
	for _, result := range []bool{false, true} {
		t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
		c, base, i, ctx, g := columnRun(t, 3)
		st := &liveDraftStore{pipelineStore: base}
		c.Store = st
		d := &st.draft
		b := d.Start.CSV
		src := previewObject(b.Source)
		b.Pin.SourceID = liveStart(t).CSV.Pin.SourceID
		b.MeaningReview, b.Pin.AccessPolicyRef = true, csvAccessPolicy
		src["sourceId"] = b.Pin.SourceID
		b.Source, _ = json.Marshal(src)
		b.Pin.ProfileHash, _ = rowHash(src)
		if err := b.Validate(i.TenantID, d.Start.Profile); err != nil {
			t.Fatal(err)
		}
		i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates")
		d.Start.Authority = BatchAuthorityBinding(i)
		d.CSVState = "IN_REVIEW"
		p := newPipeline(*d, time.Now())
		p.Stage = 8
		d.RowClass.Pipeline = p
		for n := range st.items {
			st.items[n].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: NoFitCandidate}
			p.Columns[n] = &csvColumnSearch{Stage: 8, Reached: 4}
		}
		p.Columns[0].Fits = []csvCatalogFit{{Label: "Colore"}}
		st.items[2].Disposition = TableDisposition{Kind: "CANDIDATE", ReasonCode: CSVMeaningChosen}
		p.queueLive(st.items, time.Now())
		owner := &CSVRevision{State: "IN_REVIEW", Revision: 2, Serial: 4, OwnerVersion: 7, Receipt: "verified", ReviewEnd: time.Now().Add(time.Hour)}
		owner.MeaningOffers = &CSVMeaningOffers{Contract: meaningContract, PublicationSetID: b.Pin.Catalog.PublicationSetID, RuleVersion: b.Pin.SearchVersion(), RowClassRef: p.Root, Columns: []meaningColumn{{Ordinal: 0, Use: "KEY"}, {Ordinal: 1, Use: "VALUE"}, {Ordinal: 2, Use: "VALUE"}}}
		owner.MeaningReview = &CSVMeaningProgress{Total: 3, Confirmed: 3, Settled: true}
		owner.MeaningOffersHash, _ = meaningHash(owner.MeaningOffers)
		owner.Basis = wire255(csvObject{"revision": 2})
		owner.BasisHash, _ = rowHash(previewObject(owner.Basis))
		st.rev = owner
		before, revision := Digest(owner), d.Revision
		doc := previewObject(liveFixture(t, "meaning-metadata"))
		doc["tenant"], doc["sourceId"], doc["practiceRef"], doc["assetId"], doc["unitProfileRef"], doc["revision"] = b.Pin.Tenant, b.Pin.SourceID, b.Pin.PracticeRef, b.Pin.AssetID, previewObject(wire255(b.Pin.Unit)), json.Number("2")
		delete(doc, "evidenceHash")
		doc["evidenceHash"], _ = rowHash(doc)
		const id = "00000000-0000-4000-8000-000000000032"
		const candidate = "00000000-0000-4000-8000-000000000036"
		const term = "https://v.invalid/ns/colore"
		reads, requests, pages, assess, polls := 0, 0, 0, 0, 0
		g.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			args := previewObject(r.Arguments)
			switch r.CapabilityID {
			case csvRead:
				if r.RowOperation == 0 {
					return liveResponse(csvObject{"sourceId": b.Pin.SourceID, "onboardingVersionId": b.Pin.PracticeRef, "state": "IN_REVIEW", "version": 7, "lockVersion": 7, "profileHash": b.Pin.ProfileHash, "revision": 2, "basisHash": owner.BasisHash, "meaningReview": owner.MeaningReview, "receiptRef": owner.Receipt, "challengeStatus": "CREATED", "humanReviewPending": true, "expiresAt": owner.ReviewEnd, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
				}
				if args["ordinal"] != json.Number("1") || args["revision"] != json.Number("2") {
					t.Fatal("wrong owner selector")
				}
				reads++
				if reads == 1 {
					return liveResponse(csvObject{"contract": "MeaningMetadataV1", "state": "LOCAL_ONLY", "reasonCode": "PROFILE_CLASSIFICATION_PENDING"}), nil
				}
				return liveResponse(doc), nil
			case "ouf.semantic.discovery":
				if args["intent"] != "colore" || len(args) != 7 {
					t.Fatal("unsafe request")
				}
				requests++
				return liveResponse(csvObject{"requestId": id, "state": "SUCCEEDED"}), nil
			case "ouf.semantic.discovery.status":
				polls++
				if args["requestId"] != id {
					t.Fatal("lost request identity")
				}
				return liveResponse(csvObject{"requestId": id, "state": "SUCCEEDED"}), nil
			case "ouf.semantic.discovery.candidates":
				pages++
				rows := []any{}
				if result {
					rows = append(rows, csvObject{"candidateId": candidate, "canonicalUri": term, "providerId": "catalog-a", "providerName": "Catalogo", "providerTrust": "HIGH", "term": "colore", "label": "Colore", "score": 5.5, "state": "AVAILABLE", "provenance": []any{csvObject{"providerId": "catalog-a", "providerTrust": "HIGH"}}})
				}
				return liveResponse(csvObject{"requestId": id, "state": "SUCCEEDED", "candidates": rows, "adoptableCandidateIds": []string{candidate}}), nil
			case "ouf.semantic.discovery.assess":
				assess++
				return liveResponse(liveAssessment(d.RowClass.ClassRef, term, nil)), nil
			default:
				t.Fatalf("unexpected %s", r.CapabilityID)
			}
			return orchestration.GatewayResponse{}, ErrProfile
		}
		run := func() {
			t.Helper()
			sum, _ := c.Manifest.Checksum()
			if _, err := c.followTargets(ctx, i, sum, *d, st.items, *owner); err != nil {
				t.Fatal(err)
			}
		}
		run()
		l := d.RowClass.Pipeline.Columns[1].Live
		if reads != 1 || l.Stage != liveWaiting || l.Due.IsZero() || d.Revision != revision || l.Attempts != 1 {
			t.Fatalf("first read %d %+v", reads, l)
		}
		run()
		if reads != 1 {
			t.Fatal("read before due")
		}
		l.Due = time.Now().Add(-time.Second)
		raw := wire255(d.RowClass.Pipeline)
		t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "false")
		run()
		if string(raw) != string(wire255(d.RowClass.Pipeline)) {
			t.Fatal("disabled checkpoint mutated")
		}
		if reads != 1 {
			t.Fatal("disabled read")
		}
		t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
		sum, _ := c.Manifest.Checksum()
		stale := *d
		staleItems := append([]TableReviewItem(nil), st.items...)
		stale.RowClass.Pipeline = restartPipeline(t, d.RowClass.Pipeline)
		if result {
			// Crash after a successful command, before saving its receipt.
			st.loseReceipt = true
			if _, err := c.followTargets(ctx, i, sum, *d, st.items, *owner); err != errLiveCrash {
				t.Fatal("lost receipt", err)
			}
			if requests != 1 || d.RowClass.Pipeline.Columns[1].Live.Stage != BatchRequest {
				t.Fatal("unreserved request")
			}
			run()
			if requests != 1 || polls != 0 {
				t.Fatal("lease bypassed")
			}
			d.RowClass.Pipeline.LiveUntil = time.Now().Add(-time.Second)
		}
		run()
		run()
		if result && polls != 1 {
			t.Fatal("missing reconciliation", polls)
		}
		if _, err := c.advanceLive(ctx, i, sum, stale, staleItems, owner); err != ErrConflict {
			t.Fatal("stale worker", err)
		}
		expired := *owner
		expired.State = "STALE"
		if worked, err := c.advanceLive(ctx, i, sum, *d, st.items, &expired); err != nil || worked {
			t.Fatal("superseded practice")
		}
		l = d.RowClass.Pipeline.Columns[1].Live
		if l.Stage != "DONE" || requests != 1 || reads != 2 || pages != 1 || before != Digest(owner) || st.items[2].Disposition.ReasonCode != CSVMeaningChosen {
			t.Fatalf("calls %d %d %d %d state %+v", reads, requests, pages, assess, l)
		}
		if result {
			v := st.items[1].Disposition
			if assess != 1 || d.Revision != revision+1 || v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || !strings.Contains(v.MeaningOptions[0].Definition, "catalog-a") {
				t.Fatalf("new draft %d %+v %+v", d.Revision, v, l)
			}
		} else if assess != 0 || d.Revision != revision || l.notice() == "" {
			t.Fatal("empty result changed draft")
		}
	}
}

func TestLiveReviewCorrection(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, reading := reviewFixture(t)
	active := map[string]PublishedMatch{}
	for n, s := range d.RowClass.Pipeline.Columns {
		for k := range s.Fits {
			c := &s.Fits[k].Candidate
			for i := range c.Terms {
				term := &c.Terms[i]
				pub, ok := active[term.SemanticID]
				if !ok {
					pub = PublishedMatch{SemanticID: term.SemanticID, RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
					active[term.SemanticID] = pub
				}
				term.Published = publicationJSON(pub)
				if term.Role == "COLUMN" {
					c.Published = term.Published
					c.AssessRef = term.AssessRef
					c.Origin.TermRef = pub.RevisionID
					items[n].Search.Sources[k].Publication = &pub
				}
			}
		}
		items[n].Disposition = s.disposition(items[n])
	}
	prev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.State, prev.OwnerVersion, prev.Reading = "CHANGES_REQUESTED", 9, &reading
	prev.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[1].Name, Comment: "Rivedi questa colonna."}}
	d.CSVState = prev.State
	p := d.RowClass.Pipeline
	col := p.Columns[1]
	const term = "https://v.invalid/ns/colore"
	ref := TableCandidateRef{RequestID: "00000000-0000-4000-8000-000000000032", CandidateID: "00000000-0000-4000-8000-000000000036"}
	col.Live = &liveCatalogSearch{Stage: "DONE", ModelRevision: prev.Revision, Checked: 1, Offers: []liveOffer{{RequestID: ref.RequestID, CandidateID: ref.CandidateID, ProviderID: "catalog-a", ProviderTrust: "HIGH", CanonicalURI: term}}}
	// The standard proposal compiler requires publication. Supply the
	// receipt of an already published result in this catalog.
	pub := PublishedMatch{SemanticID: term, RevisionID: "00000000-0000-4000-8000-000000000033", SemanticVersion: "1", PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	c := TableCandidate{TermRef: term, SubjectRef: p.Root, Path: []string{term}, Origin: ref, TableAssessment: liveAssessment(p.Root, term, map[string]PublishedMatch{term: pub, p.Root: active[p.Root]})}
	col.Live.Proposal = &csvCatalogFit{Candidate: c, Label: "Colore"}
	offer := *col
	offer.Fits = []csvCatalogFit{*col.Live.Proposal}
	items[1].Disposition = offer.disposition(items[1])
	reopened, done, e := p.reopenMeanings(items, &prev)
	if e != nil || done || len(p.Columns[1].Fits) != 1 {
		t.Fatal("lost late alternative", e)
	}
	changed, err := p.scopedStep(t.Context(), BatchWorker{}, orchestration.Identity{}, "", d, reopened, time.Now().Add(time.Second))
	if err != nil || len(changed) != 1 || changed[0] != 1 {
		t.Fatal("scope", err)
	}
	correction := d.WithCSVReviewCorrection(reopened, prev)
	if correction.CSVPlan == nil {
		t.Fatal("no correction")
	}
	next, err := BuildCSV(d, reopened, *correction.CSVPlan, &prev)
	if err != nil {
		t.Fatal(err)
	}
	if next.Revision != prev.Revision+1 || Digest(next.MeaningOffers.Columns[2]) != Digest(prev.MeaningOffers.Columns[2]) || len(next.MeaningOffers.Columns[1].Options) != 1 {
		t.Fatal("wrong revision")
	}
	if iri, _ := next.MeaningOffers.Columns[1].Options[0].propertyPath(); iri != term {
		t.Fatal("external term missing")
	}
}

func TestLiveWaitGates(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	now := time.Now().UTC()
	items := []TableReviewItem{{Disposition: TableDisposition{Kind: "OPEN"}}}
	l := &liveCatalogSearch{Started: now.Add(-3 * time.Hour), Attempts: 9, Stage: "DONE", LocalOnlyReason: classificationPending}
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{0: {Stage: 8, Live: l}}}
	owner := &CSVRevision{MeaningReview: &CSVMeaningProgress{Total: 1}}
	if p.nextLive(items, now, owner) != -1 {
		t.Fatal("unsettled")
	}
	owner.MeaningReview.Settled = true
	if p.nextLive(items, now, owner) != 0 {
		t.Fatal("legacy checkpoint")
	}
	p.LiveUntil = now.Add(time.Minute)
	if p.nextLive(items, now, owner) != -1 {
		t.Fatal("concurrent admission")
	}
	p.LiveUntil = time.Time{}
	for _, reason := range []string{"NO_VERIFIED_MEANING", "COLUMN_RESTRICTED", "UNSAFE_MEANING_TERMS"} {
		l.finish(reason)
		if p.nextLive(items, now, owner) != -1 || l.notice() == "" {
			t.Fatal(reason)
		}
	}
	for _, err := range []error{tls.AlertError(80), tls.RecordHeaderError{}, ErrUnavailable, context.DeadlineExceeded} {
		l.Stage, l.LocalOnlyReason, l.Due = liveWaiting, "", time.Time{}
		l.refusal(orchestration.Result{}, err, now)
		if !l.Due.After(now) || l.Stage != liveWaiting || p.nextLive(items, now, owner) != -1 {
			t.Fatalf("transient %T", err)
		}
	}
	l.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{At: now, Status: 403}, Problem: &orchestration.Problem{Status: 403, Code: "MEANING_ORIGIN_DENIED"}}, nil, now)
	if l.Stage != "DONE" || p.nextLive(items, now.Add(time.Hour), owner) != -1 {
		t.Fatal("revocation")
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
