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

// The owner fixture is the serialized result of Semantic's external release
// assessment. Keep its historical clock, including the actual binding hashes.
func externalDocuments(t *testing.T) (csvObject, csvObject, BatchStart) {
	t.Helper()
	t.Setenv(manifest.LiveCatalogsSetting, "true")
	t.Setenv(manifest.ExternalDiscoverySetting, "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	f, g := previewObject(liveFixture(t, "external-v2")), previewObject(liveFixture(t, "delivery-v2"))
	var pin CSVPin
	if json.Unmarshal(wire255(f["metadata"]), &pin) != nil {
		t.Fatal("pin")
	}
	read := g["read"].(csvObject)
	pin.Verification = "PROFILE_VERIFIED"
	pin.Catalog.PublicationSetID = f["inputs"].(csvObject)["catalog"].(csvObject)["publicationSetId"].(string)
	pin.ProfileHash, _ = rowHash(f["inputs"].(csvObject)["profile"])
	pin.Catalog.Hash, _ = rowHash(f["inputs"].(csvObject)["catalog"])
	b := &CSVBinding{Pin: pin, ModelID: read["analysisId"].(string), ReaderRevision: new(int64(2)), Source: wire255(f["inputs"].(csvObject)["profile"])}
	return f, g, BatchStart{ID: read["batchId"].(string), CSV: b}
}

func TestExternalV2Contract(t *testing.T) {
	f, g, s := externalDocuments(t)
	proof := previewObject(liveFixture(t, "owner-proof-tenant"))
	same := func(got, want any) {
		t.Helper()
		if Digest(previewObject(wire255(got))) != Digest(want) {
			t.Fatalf("wire %s want %s", wire255(got), wire255(want))
		}
	}
	query, ok := meaningReadVersion(s, 1, true)
	if !ok {
		t.Fatal("no read")
	}
	same(query, g["read"])
	if h, err := rowHash(g["batchBasis"]); err != nil || h != "sha256:"+s.ID {
		t.Fatal("batch")
	}
	r := CSVRevision{Revision: 2, Reading: &CSVReading{}, Delivery: CSVReceived, MeaningOffers: &CSVMeaningOffers{Columns: make([]meaningColumn, 2)}}
	r.BasisHash, _ = rowHash(g["originBasis"])
	if err := r.readTargets(wire255(g["targets"]), "CHANGES_REQUESTED", 8); err != nil {
		t.Fatal(err)
	}
	raw := wire255(f["metadata"])
	m, state, _, _ := readMeaningV2(raw, s, 1)
	if m == nil || state != "ALLOWED" {
		t.Fatal(state)
	}
	same(m.request(Scope{}, s.CSV.Pin), g["request"])
	if v, _ := verifyMeaning(raw, s, 1); v != nil {
		t.Fatal("downgrade")
	}
	for key, want := range map[string]string{"human": "WAIT_HUMAN", "classification": liveWaiting, "local": "LOCAL_ONLY", "metadata": "ALLOWED"} {
		doc := g[key].(csvObject)
		if _, got, _, _ := readMeaningV2(wire255(doc), s, 1); got != want {
			t.Fatal(key, got)
		}
		for k := range doc {
			bad := previewObject(wire255(doc))
			delete(bad, k)
			if _, got, _, _ := readMeaningV2(wire255(bad), s, 1); got != "BLOCKED" {
				t.Fatal("missing", k)
			}
		}
		for _, extra := range []string{`"state":"ALLOWED",`, `"text":"private",`, `"SAMPLE":null,`} {
			if _, got, _, _ := readMeaningV2([]byte("{"+extra+string(wire255(doc)[1:])), s, 1); got != "BLOCKED" {
				t.Fatal("open response")
			}
		}
	}
	var in TableAssessInput
	if json.Unmarshal(wire255(f["assessment"]), &in) != nil {
		t.Fatal("assessment")
	}
	opt := TableWorkOption{TermRef: in.Target.Path[0], CandidateID: in.Candidate.CandidateID, RequestID: in.Candidate.RequestID}
	args, tc, err := s.CSV.assessment(in, opt, nil)
	if err != nil {
		t.Fatal(err)
	}
	same(args, f["assessment"])
	same(tc, f["tableContext"])
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	c := TableCandidate{Origin: in.Candidate, TermRef: opt.TermRef, Path: in.Target.Path, SubjectRef: in.Target.SubjectRef, Transform: in.Target.Transform}
	if !c.decodeAssessment(wire255(proof["verified"].(csvObject)["assessment"]), s.CSV, 1, "", nil, now) || !externalFit(c, 1, "catalog-a", s.CSV) || externalFit(c, 1, "catalog-b", s.CSV) {
		t.Fatal("provider evidence")
	}
	card := liveCard{Revision: 2, ExpectedVersion: 7, ConfigurationHash: g["delivery"].(csvObject)["discoveryUpdate"].(csvObject)["configurationHash"].(string), ChallengeID: "00000000-0000-4000-8000-000000000006", PublicationSetID: s.CSV.Pin.Catalog.PublicationSetID}
	if hash, _ := rowHash(g["config"]); hash != card.ConfigurationHash {
		t.Fatal("configuration")
	}
	l := &liveCatalogSearch{Stage: BatchStatus, RequestID: in.Candidate.RequestID, V2: &liveDiscovery{Card: card, Evidence: m.Evidence, Sequence: 3}}
	if !l.observe(wire255(f["waiting"]), now) || l.Due.Before(now.Add(time.Minute)) || l.V2.State != "RETRY_WAIT" {
		t.Fatal("wait")
	}
	if !l.observe(wire255(f["page"]), now) || !l.candidates(wire255(f["page"])) {
		t.Fatal("page")
	}
	l.Checked = 1
	l.Proposal = &csvCatalogFit{Candidate: c}
	l.finish("")
	key := g["delivery"].(csvObject)["commandKey"].(string)
	if !l.prepareDelivery(s, key) {
		t.Fatal("delivery")
	}
	d := l.V2.Delivery
	checkProof := func(update csvObject, query, result string) {
		t.Helper()
		q := csvObject{"contract": "CsvDiscoveryProofV1", "tenantId": s.CSV.Pin.Tenant}
		for _, k := range []string{"operationId", "classificationGeneration", "evidenceHash", "publicationSetId", "state"} {
			q[k] = update[k]
		}
		if offer, ok := update["offer"].(csvObject); ok {
			for _, k := range []string{"requestId", "candidateId", "assessRef", "bindingHash"} {
				q[k] = offer[k]
			}
		}
		same(q, proof[query])
		if h, err := rowHash(previewObject(wire255(q))); err != nil || h != proof[result].(csvObject)["requestHash"] {
			t.Fatal("tenant proof", query, h, err)
		}
	}
	checkProof(d.Arguments["discoveryUpdate"].(csvObject), "query", "verified")
	same(d.Arguments, g["delivery"])
	same(d.query(s), g["reconcile"])
	d.Phase = "RECONCILE_REQUIRED"
	bad := previewObject(wire255(g["recorded"]))
	bad["sequence"] = 5
	if d.accept(wire255(bad), true) || d.accept(wire255(csvObject{"status": "UNKNOWN", "requestHash": d.RequestHash}), true) || d.Phase != "RECONCILE_REQUIRED" {
		t.Fatal("unscoped reconciliation")
	}
	retry := *d
	if !retry.accept(wire255(g["unknown"]), true) || retry.Phase != "PREPARED" || retry.CommandKey != key {
		t.Fatal("owner absence")
	}
	if !d.accept(wire255(g["recorded"]), true) || d.Phase != "RECORDED" {
		t.Fatal("lost response")
	}
	l.Proposal = nil
	l.V2.State = "NO_MATCH"
	if !l.prepareDelivery(s, uuid.NewString()) {
		t.Fatal("no match")
	}
	same(l.V2.Delivery.Arguments["discoveryUpdate"], g["noMatch"])
	checkProof(l.V2.Delivery.Arguments["discoveryUpdate"].(csvObject), "completeQuery", "complete")
}

func TestExternalV2PartialAndPressure(t *testing.T) {
	f, _, _ := externalDocuments(t)
	now := time.Now().UTC()
	for _, k := range []string{"missingProviderIds", "nextCursor", "truncated", "candidateCount", "catalogWaits", "hasMore"} {
		page := previewObject(wire255(f["page"]))
		page[k] = map[string]any{"missingProviderIds": []string{"catalog-a"}, "nextCursor": "page2", "truncated": true, "candidateCount": 2, "catalogWaits": map[string]string{"catalog-a": "private"}, "hasMore": true}[k]
		l := &liveCatalogSearch{RequestID: page["requestId"].(string), Stage: BatchCandidates, V2: &liveDiscovery{}}
		if l.candidates(wire255(page)) && l.Stage == TableAssess {
			l.finish("")
			if l.V2.State == "NO_MATCH" {
				t.Fatal("partial", k)
			}
		}
	}
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{}}
	items := make([]TableReviewItem, 512)
	for n := range items {
		items[n].Ordinal = n
		p.Columns[n] = &csvColumnSearch{Stage: 8}
	}
	p.queueLive(items, now.Add(-48*time.Hour))
	l := p.Columns[0].Live
	l.Attempts = 256
	l.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{Status: 503, Due: now.Add(time.Hour)}}, ErrUnavailable, now)
	p.trackLive(0, "METADATA", l, now)
	p = restartPipeline(t, p)
	p.queueLive(items, now)
	if p.nextLive(items, now, nil) != -1 || len(p.LiveIncidents) != 1 || p.Columns[0].Live.Attempts != 256 || p.Columns[0].Live.Stage == "PAUSED" {
		t.Fatal("restart multiplied retries")
	}
	if p.LiveIncidents["METADATA"].Affected != len(items) {
		t.Fatal("impact")
	}
	if p.nextLive(items, now.Add(2*time.Hour), nil) < 0 {
		t.Fatal("D-155 did not resume")
	}
}
func TestExternalV2HumanAndTargets(t *testing.T) {
	_, _, _ = externalDocuments(t)
	now := time.Now()
	items := []TableReviewItem{{Ordinal: 0}, {Ordinal: 1}}
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{0: {Stage: 8}, 1: {Stage: 8}}}
	p.queueLive(items, now)
	owner := &CSVRevision{MeaningOffers: &CSVMeaningOffers{Columns: []meaningColumn{{Use: "VALUE", State: "EMPTY"}, {Use: "VALUE"}}}, MeaningReview: &CSVMeaningProgress{Total: 2, Confirmed: 1}, Meaning: &csvMeaningHistory{Columns: []meaningSelection{{Ordinal: new(1), Action: "SELECT", Open: new(true)}}}}
	if p.nextLive(items, now, owner) != 0 {
		t.Fatal("empty blocked by other choices")
	}
	owner.Meaning.Columns = append(owner.Meaning.Columns, meaningSelection{Ordinal: new(0), Action: "EXCLUDE", Open: new(false)})
	if p.nextLive(items, now, owner) == 0 {
		t.Fatal("human excluded")
	}
	t.Setenv(manifest.ExternalDiscoverySetting, "false")
	if p.nextLive(items, now, nil) != -1 {
		t.Fatal("V2 fell back to V1")
	}
}

func TestExternalV2ProvisionalFilter(t *testing.T) {
	t.Setenv(manifest.LiveCatalogsSetting, "true")
	t.Setenv(manifest.ExternalDiscoverySetting, "true")
	s := &csvColumnSearch{Stage: 8, Fits: []csvCatalogFit{{Generic: true}}}
	for _, kind := range []string{"CANDIDATE", "PUBLISHED"} {
		item := TableReviewItem{Disposition: TableDisposition{Kind: kind, ReasonCode: csvMeaningProvisional}}
		if !s.eligibleLive(0, item) {
			t.Fatal("generic provisional", kind)
		}
	}
	for _, d := range []TableDisposition{
		{Kind: "PUBLISHED", ReasonCode: CSVMeaningChosen},
		{Kind: "EXCLUDE", Reason: "HUMAN"},
		{Kind: "CANDIDATE", ReasonCode: csvMeaningProvisional, KeyPosition: new(1)},
	} {
		if s.eligibleLive(0, TableReviewItem{Disposition: d}) {
			t.Fatal("protected choice", d)
		}
	}
	item := TableReviewItem{Disposition: TableDisposition{Kind: "PUBLISHED", ReasonCode: csvMeaningProvisional}}
	s.Fits = append(s.Fits, csvCatalogFit{})
	if s.eligibleLive(0, item) {
		t.Fatal("specific fit")
	}
	s.Fits = s.Fits[:1]
	s.Live = &liveCatalogSearch{Stage: liveWaiting}
	if s.eligibleLive(0, item) {
		t.Fatal("legacy search")
	}
	s.Live.V2 = &liveDiscovery{State: liveWaiting}
	p := CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{0: s}}
	owner := &CSVRevision{Meaning: &csvMeaningHistory{Columns: []meaningSelection{{Ordinal: new(0), Action: "SELECT", Open: new(false)}}}}
	if p.nextLive([]TableReviewItem{item}, time.Now(), owner) != -1 {
		t.Fatal("restricted column")
	}
	t.Setenv(manifest.ExternalDiscoverySetting, "false")
	if s.eligibleLive(0, item) {
		t.Fatal("provisional without V2")
	}
}

func TestExternalV2DelegatedDelivery(t *testing.T) {
	for _, mode := range []string{"recorded", "provisional", "response lost", "stale", "empty", "partial save", "not received", "legacy receipt", "replacement", "release", "release empty", "release successor", "release retry", "expired", "lost then replaced", "absent replaced", "release stale pin", "negative expired", "unicode offer"} {
		t.Run(mode, func(t *testing.T) {
			f, g, _ := externalDocuments(t)
			c, base, i, ctx, bridge := columnRun(t, 3)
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
			i.Scopes = append(i.Scopes, csvRead, csvReview, "ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates")
			d.Start.Authority = BatchAuthorityBinding(i)
			d.CSVState = "IN_REVIEW"
			p := newPipeline(*d, time.Now())
			p.Stage = 8
			d.RowClass.Pipeline = p
			for n := range st.items {
				st.items[n].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: NoFitCandidate}
				p.Columns[n] = &csvColumnSearch{Stage: 8, Reached: 4}
			}
			st.items[2].Disposition = TableDisposition{Kind: "CANDIDATE", ReasonCode: CSVMeaningChosen}
			if mode == "provisional" {
				// As installed: the other reads of the practice use the exchange of the vocabularies.
				t.Setenv(manifest.RowModelV2Setting, "true")
				t.Setenv(manifest.CodelistV2Setting, "true")
				if !manifest.CodelistEnabled() {
					t.Fatal("vocabularies off")
				}
				s := p.Columns[1]
				s.Fits = []csvCatalogFit{{Generic: true, Label: "Nome", Candidate: TableCandidate{TermRef: "urn:name", AssessRef: uuid.NewString()}}}
				st.items[1].Disposition = s.disposition(st.items[1])
			}
			p.queueLive(st.items, time.Now())
			if mode == "provisional" {
				item := &st.items[1]
				if item.Disposition.ReasonCode != CSVMeaningRequired || p.Columns[1].Live == nil {
					t.Fatal("not queued")
				}
				candidate := *item.Disposition.Preferred
				pub := &PublishedMatch{SemanticID: candidate.TermRef, RevisionID: uuid.NewString(), SemanticVersion: "1"}
				item.Disposition = csvChoice(candidate, pub, nil, CSVMeaningText{Label: "Nome"}, csvMeaningProvisional, provisionalReason)
				item.Disposition = (CSVTerms{}).installedMeaning(item, candidate, pub, nil)
				raw := wire255(item.Disposition)
				item.Disposition = TableDisposition{}
				if json.Unmarshal(raw, &item.Disposition) != nil || item.Disposition.Kind != "PUBLISHED" || item.Disposition.ReasonCode != csvMeaningProvisional {
					t.Fatal("lost provisional disposition")
				}
			}
			owner := &CSVRevision{State: "IN_REVIEW", Revision: 2, Serial: 4, OwnerVersion: 7, Receipt: "verified", ReviewEnd: time.Now().Add(time.Hour)}
			owner.MeaningOffers = &CSVMeaningOffers{Contract: meaningContract, PublicationSetID: b.Pin.Catalog.PublicationSetID, RuleVersion: b.Pin.SearchVersion(), RowClassRef: p.Root, Columns: []meaningColumn{{Ordinal: 0, Use: "KEY"}, {Ordinal: 1, Use: "VALUE", State: "EMPTY"}, {Ordinal: 2, Use: "VALUE"}}}
			owner.MeaningReview = &CSVMeaningProgress{Total: 3, Confirmed: 1}
			owner.MeaningOffersHash, _ = meaningHash(owner.MeaningOffers)
			owner.Basis = wire255(csvObject{"revision": 2})
			owner.BasisHash, _ = rowHash(previewObject(owner.Basis))
			st.rev = owner
			before, revision, choices := Digest(owner), d.Revision, Digest(st.items)
			doc := g["metadata"].(csvObject)
			doc["tenant"], doc["sourceId"], doc["practiceRef"], doc["assetId"], doc["unitProfileRef"] = b.Pin.Tenant, b.Pin.SourceID, b.Pin.PracticeRef, b.Pin.AssetID, previewObject(wire255(b.Pin.Unit))
			delete(doc, "evidenceHash")
			doc["evidenceHash"], _ = rowHash(doc)
			challenge := uuid.NewString()
			var saved csvObject
			var states []string
			var hash string
			posts, reads, searches, metadataReads := 0, 0, 0, 0
			empty := mode == "empty" || mode == "release empty"
			release := strings.HasPrefix(mode, "release")
			negative := mode == "negative expired"
			count := 1
			if empty {
				count = 0
			} else if negative {
				count = 2
			}
			var longIRI string
			if mode == "unicode offer" {
				longIRI = "urn:" + strings.Repeat("\u00e8", 1022)
				candidate := f["page"].(csvObject)["candidates"].([]any)[0].(csvObject)
				candidate["canonicalUri"], candidate["label"] = longIRI, strings.Repeat("\U00010400", 90)
			}
			replaced := mode == "absent replaced" || mode == "replacement" || mode == "lost then replaced"
			var firstKey string
			assessments, pins := 0, 0
			currentPin := b.Pin
			if mode == "release successor" {
				currentPin.Version++
				currentPin.Generation = "urn:test:next"
				currentPin.Catalog.PublicationSetID = uuid.NewString()
				currentPin.Catalog.Hash = "sha256:" + Digest(currentPin.Generation)
				currentPin.Catalog.Version = "next"
			}
			replace := func() {
				challenge = uuid.NewString()
				owner.OwnerVersion++
				owner.Serial++
				before = Digest(owner)
			}
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(r.Arguments)
				switch r.CapabilityID {
				case pinRead:
					pins++
					if mode == "release stale pin" && pins == 1 {
						return orchestration.GatewayResponse{Status: 409, RetryAfter: "108000", Problem: &orchestration.Problem{Status: 409, Code: "ROW_STALE_VERSION"}, Body: wire255(csvObject{"code": "ROW_STALE_VERSION"})}, nil
					}
					if mode == "release retry" && pins == 1 {
						return orchestration.GatewayResponse{Status: 599, RetryAfter: "108000"}, nil
					}
					return liveResponse(currentPin), nil
				case csvRead:
					if r.RowOperation == 0 {
						return liveResponse(csvObject{"sourceId": b.Pin.SourceID, "onboardingVersionId": b.Pin.PracticeRef, "state": "IN_REVIEW", "version": owner.OwnerVersion, "lockVersion": owner.OwnerVersion, "profileHash": b.Pin.ProfileHash, "revision": 2, "basisHash": owner.BasisHash, "meaningReview": owner.MeaningReview, "receiptRef": owner.Receipt, "challengeStatus": "CREATED", "challengeId": challenge, "configurationHash": owner.BasisHash, "humanReviewPending": true, "expiresAt": owner.ReviewEnd, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
					}
					if r.RowOperation == orchestration.RowReconcile {
						reads++
						if args["requestHash"] != hash || args["commandKey"] != saved["commandKey"] {
							t.Fatal("unbound reconciliation")
						}
						if mode == "absent replaced" {
							return liveResponse(csvObject{"status": "UNKNOWN", "state": "UNKNOWN", "requestHash": hash, "practiceRef": b.Pin.PracticeRef, "onboardingVersionId": b.Pin.PracticeRef, "sourceId": b.Pin.SourceID, "profileHash": b.Pin.ProfileHash, "version": owner.OwnerVersion, "revision": 2, "challengeStatus": "CREATED", "terminal": false,
								"next":   csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "reasonCode": "CSV_COMMAND_UNKNOWN"},
								"resume": csvObject{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "reasonCode": "CSV_READ_PRACTICE", "tool": "source.onboarding.read", "arguments": csvObject{"sourceId": b.Pin.SourceID, "onboardingVersionId": b.Pin.PracticeRef}}}), nil
						}
						if mode == "legacy receipt" {
							return liveResponse(csvObject{"state": "UNKNOWN"}), nil
						}
						if mode == "not received" {
							return liveResponse(csvObject{"contract": discoveryContract, "state": "UNKNOWN", "commandKey": args["commandKey"], "requestHash": hash}), nil
						}
						return liveResponse(saved), nil
					}
					metadataReads++
					if (replaced || release) && metadataReads == 2 {
						if mode == "lost then replaced" && reads != 1 {
							t.Fatal("uncertain delivery not reconciled")
						}
						return liveResponse(g["human"]), nil
					}
					if (replaced || release) && metadataReads == 3 {
						doc["classificationGeneration"], doc["operationId"] = json.Number("4"), uuid.NewString()
						delete(doc, "evidenceHash")
						doc["evidenceHash"], _ = rowHash(doc)
						f["waiting"].(csvObject)["requestId"] = uuid.NewString()
						f["page"].(csvObject)["requestId"] = f["waiting"].(csvObject)["requestId"]
					}
					if r.CodelistExchange {
						t.Fatal("the exchange has no metadata view")
					}
					if args["view"] != "MEANING_METADATA_V2" || args["ordinal"] != json.Number("1") {
						t.Fatal("selector", args)
					}
					return liveResponse(doc), nil
				case "ouf.semantic.discovery":
					searches++
					if searches == 1 {
						firstKey = args["idempotencyKey"].(string)
					} else if metadataReads < 3 || firstKey == args["idempotencyKey"] {
						t.Fatal("reused old authority")
					}
					if args["intent"] != "colore" || len(args) != 7 {
						t.Fatal("projection")
					}
					return liveResponse(f["waiting"]), nil
				case "ouf.semantic.discovery.status":
					return liveResponse(csvObject{"requestId": args["requestId"], "state": "SUCCEEDED", "recoveryState": "ACTIVE", "candidateCount": count}), nil
				case "ouf.semantic.discovery.candidates":
					page := f["page"].(csvObject)
					if negative {
						second := previewObject(wire255(page["candidates"].([]any)[0]))
						second["candidateId"], second["canonicalUri"] = uuid.NewString(), "urn:second"
						page["candidateCount"] = 2
						page["candidates"] = append(page["candidates"].([]any), second)
						page["adoptableCandidateIds"] = append(page["adoptableCandidateIds"].([]any), second["candidateId"])
					}
					if empty {
						page["candidateCount"] = 0
						page["candidates"] = []any{}
						page["adoptableCandidateIds"] = []any{}
					}
					return liveResponse(page), nil
				case "ouf.semantic.discovery.assess":
					assessments++
					if negative {
						return liveResponse(csvObject{"verdict": "INCOMPATIBLE", "reasonCodes": []string{"RANGE_MISMATCH"}}), nil
					}
					fit := previewObject(liveFixture(t, "owner-proof-tenant"))["verified"].(csvObject)["assessment"].(csvObject)
					fit["expiresAt"] = time.Now().UTC().Add(time.Hour)
					root := fit["terms"].([]any)[0].(csvObject)
					root["semanticId"] = p.Root
					root["published"].(csvObject)["semanticId"] = p.Root
					root["published"].(csvObject)["publicationSetId"] = b.Pin.Catalog.PublicationSetID
					if longIRI != "" {
						fit["terms"].([]any)[1].(csvObject)["semanticId"] = longIRI
					}
					if assessments == 2 && release {
						root["published"].(csvObject)["publicationSetId"] = currentPin.Catalog.PublicationSetID
						if previewObject(r.TableContext)["catalogHash"] != strings.TrimPrefix(currentPin.Catalog.Hash, "sha256:") {
							t.Fatal("old assessment catalog")
						}
					}
					if mode == "replacement" && assessments == 1 {
						replace()
					} else if mode == "stale" {
						challenge = uuid.NewString()
					} else if mode == "partial save" {
						owner.OwnerVersion++
						owner.Serial++
						owner.MeaningReview.Confirmed++
						before = Digest(owner)
					}
					return liveResponse(fit), nil
				case csvReview:
					update := args["discoveryUpdate"].(csvObject)
					states = append(states, update["state"].(string))
					if release && metadataReads >= 3 && update["publicationSetId"] != currentPin.Catalog.PublicationSetID {
						t.Fatal("old publication")
					}
					if update["challengeId"] != challenge || args["basis"] != nil || len(args) != 6 {
						t.Fatal("card changed")
					}
					saved = previewObject(wire255(g["recorded"]))
					saved["operationId"] = update["operationId"]
					saved["commandKey"], saved["sequence"], saved["practiceVersion"] = args["commandKey"], update["sequence"], args["expectedVersion"]
					if update["state"] != "CANDIDATE_AVAILABLE" {
						delete(saved, "offerId")
					}
					if update["state"] == "CANDIDATE_AVAILABLE" || update["state"] == "NO_MATCH" {
						posts++
						if longIRI != "" && update["offer"].(csvObject)["semanticId"] != longIRI {
							t.Fatal("IRI changed")
						}
						if posts == 1 && (negative || release || mode == "expired") {
							code := "DISCOVERY_RELEASE_CHANGED"
							if !release {
								code = "ASSESS_RECEIPT_EXPIRED"
							}
							return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: code}, Body: wire255(csvObject{"code": code})}, nil
						}
						if posts == 1 && (mode == "lost then replaced" || mode == "absent replaced") {
							hash, _ = mutationHash("PROPOSE", args)
							replace()
							return orchestration.GatewayResponse{Status: 504}, nil
						}
						if mode == "partial save" && (metadataReads != 2 || args["expectedVersion"] != json.Number("8")) {
							t.Fatal("unverified new version")
						}
						previous := hash
						hash, _ = mutationHash("PROPOSE", args)
						if posts > 1 && !negative && !release && !replaced && mode != "expired" && (reads != 1 || previous != hash) {
							t.Fatal("retry without scoped absence or changed key")
						}
						if mode == "not received" && posts == 1 || mode == "response lost" || mode == "legacy receipt" {
							return orchestration.GatewayResponse{Status: 504}, nil
						}
					}
					return liveResponse(saved), nil
				}
				t.Fatal("unexpected", r.CapabilityID)
				return orchestration.GatewayResponse{}, ErrProfile
			}
			sum, _ := c.Manifest.Checksum()
			for range 24 {
				d.RowClass.Pipeline = restartPipeline(t, d.RowClass.Pipeline)
				l := d.RowClass.Pipeline.Columns[1].Live
				if (mode == "release retry" || mode == "release stale pin") && pins == 1 && l.V2.RefreshRelease && l.Failures > 0 {
					if l.Due.Before(time.Now().Add(29*time.Hour)) || l.V2.State != "RETRY_WAIT" {
						t.Fatal("lost temporary pin delay", l.Due, l.V2.State)
					}
					incident := d.RowClass.Pipeline.LiveIncidents["PIN"]
					incident.Due = time.Time{}
					d.RowClass.Pipeline.LiveIncidents["PIN"] = incident
				}
				l.Due = time.Time{}
				if v := l.V2; v != nil && v.Delivery != nil {
					v.Delivery.Due = time.Time{}
					for k, incident := range d.RowClass.Pipeline.LiveIncidents {
						incident.Due = time.Time{}
						d.RowClass.Pipeline.LiveIncidents[k] = incident
					}
				}
				if _, err := c.followTargets(ctx, i, sum, *d, st.items, *owner); err != nil {
					t.Fatal(err)
				}
				if mode == "provisional" && metadataReads == 0 {
					t.Fatal("no metadata read after installing the generic offer")
				}
			}
			l := d.RowClass.Pipeline.Columns[1].Live
			if len(states) < 3 || strings.Join(states[:3], ",") != "QUEUED,RETRY_WAIT,SEARCHING" {
				t.Fatal("missing progress", states)
			}
			if before != Digest(owner) || d.Revision != revision || choices != Digest(st.items) {
				t.Fatal("changed the review", searches)
			}
			if negative {
				if searches != 1 || assessments != 4 || posts != 2 || !l.V2.noMatchRecorded() {
					t.Fatalf("negative search=%d assessments=%d posts=%d state=%s", searches, assessments, posts, l.V2.State)
				}
				return
			}
			if mode == "absent replaced" && (reads != 1 || len(l.V2.History) != 1 || l.V2.History[0].Phase != "RETIRED") {
				t.Fatal("old delivery not retired")
			}
			if release || replaced || mode == "expired" {
				wantSearches, wantPosts := 2, 2
				if mode == "replacement" {
					wantPosts = 1
				}
				if mode == "expired" {
					wantSearches = 1
				}
				if (release || replaced) && (len(l.V2.History) != 1 || l.V2.History[0].SearchKey != firstKey || l.V2.History[0].RequestID == l.RequestID || l.V2.History[0].Sequence >= l.V2.Sequence || mode == "lost then replaced" && len(l.V2.History[0].Receipt) == 0) {
					t.Fatal("retired generation lost")
				}
				if searches != wantSearches || posts != wantPosts || release && pins == 0 || !empty && assessments != 2 || l.V2.Delivery == nil || l.V2.Delivery.Phase != "RECORDED" || empty && !l.V2.noMatchRecorded() {
					t.Fatalf("state=%s reason=%s stages=%v metadata=%d searches=%d assessments=%d pins=%d posts=%d reads=%d", l.V2.State, l.LocalOnlyReason, states, metadataReads, searches, assessments, pins, posts, reads)
				}
				return
			}
			if searches != 1 {
				t.Fatal("repeated search", searches)
			}
			if mode == "stale" {
				if posts != 0 || l.V2.State != "STALE" {
					t.Fatal("transplant", posts, l.V2.State)
				}
				return
			}
			if mode == "legacy receipt" {
				if posts != 1 || reads != 1 || l.V2.State != "BLOCKED" {
					t.Fatal("unscoped receipt", posts, reads, l.V2.State)
				}
				return
			}
			if posts != map[bool]int{true: 2, false: 1}[mode == "not received"] || l.V2.Delivery == nil || l.V2.Delivery.Phase != "RECORDED" || mode == "response lost" && reads != 1 || mode == "empty" && l.V2.State != "NO_MATCH" {
				t.Fatalf("posts=%d reads=%d search=%+v v2=%+v", posts, reads, l, l.V2)
			}
		})
	}
}

func TestExternalV2WaitPollAndRevoke(t *testing.T) {
	_, g, start := externalDocuments(t)
	now := time.Now().UTC()
	for _, key := range []string{"classification", "human", "local"} {
		card := liveCard{Revision: 2, ExpectedVersion: 7, ChallengeID: g["config"].(csvObject)["challengeId"].(string), PublicationSetID: start.CSV.Pin.Catalog.PublicationSetID}
		card.ConfigurationHash, _ = rowHash(g["config"])
		l := liveCatalogSearch{Stage: liveWaiting, V2: &liveDiscovery{Card: card}, Started: now.Add(-72 * time.Hour), Attempts: 170}
		l.classify(orchestration.Result{Body: wire255(g[key])}, start, 1, now, Scope{})
		if l.prepareDelivery(start, "") || l.Meaning != nil || l.V2.Evidence.OperationID != "" {
			t.Fatal("invented operation", key)
		}
		if key == "local" {
			if l.Stage != "DONE" || l.V2.State != "LOCAL_ONLY" {
				t.Fatal("denial")
			}
			continue
		}
		if l.Due.Before(now.Add(15*time.Second)) || l.exhausted(now) || l.Stage != liveWaiting {
			t.Fatal("lost wait")
		}
		l.classify(orchestration.Result{Body: wire255(g["metadata"])}, start, 1, l.Due, Scope{})
		if !l.prepareDelivery(start, "") || l.Stage != BatchRequest || l.V2.State != "QUEUED" {
			t.Fatal("missing admission")
		}
		l.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{Status: 403}}, nil, now)
		if l.Stage != "DONE" || l.V2.pending() {
			t.Fatal("revocation left a dispatch")
		}
	}
}
func TestExternalV2IncompleteEvidence(t *testing.T) {
	f, _, _ := externalDocuments(t)
	now := time.Now()
	for _, field := range []string{"completedCandidateCount", "reasonCode", "excludedCandidates"} {
		l := &liveCatalogSearch{Stage: BatchStatus, RequestID: f["page"].(csvObject)["requestId"].(string), V2: &liveDiscovery{}}
		state := previewObject(wire255(f["page"]))
		state[field] = map[string]any{"completedCandidateCount": 2, "reasonCode": "SEARCH_INCOMPLETE", "excludedCandidates": map[string]int{"CANDIDATE_RDF_BOUND": 1}}[field]
		if !l.observe(wire255(state), now) || !l.candidates(wire255(f["page"])) {
			t.Fatal("page", field)
		}
		l.Checked = len(l.Offers)
		l.finish("")
		if l.V2.State != "PARTIAL" {
			t.Fatal("unproven completion", field)
		}
	}
}

func TestExternalV2SharedProviderWait(t *testing.T) {
	f, _, _ := externalDocuments(t)
	items := make([]TableReviewItem, 512)
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{}}
	now := time.Now()
	for n := range items {
		items[n].Ordinal = n
		p.Columns[n] = &csvColumnSearch{Stage: 8, Live: &liveCatalogSearch{Stage: BatchStatus, V2: &liveDiscovery{State: "RETRY_WAIT", Missing: []string{"catalog-a"}}}}
	}
	l := p.Columns[0].Live
	if !l.observe(wire255(f["waiting"]), now) {
		t.Fatal("status")
	}
	p.trackLive(0, "STATUS", l, now)
	p = restartPipeline(t, p)
	if p.nextLive(items, now, nil) != -1 || len(p.LiveIncidents) != 1 {
		t.Fatal("synchronized provider polls")
	}
	p.Columns[4].Live.V2.Missing = []string{"catalog-b"}
	if p.nextLive(items, now, nil) != 4 {
		t.Fatal("unrelated provider delayed")
	}
}
