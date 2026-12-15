package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type issueWire struct {
	BatchMandateGateway
	t *testing.T
}

func (g issueWire) Issue(_ context.Context, in BatchMandateIssue) (BatchMandateView, error) {
	raw, _ := json.Marshal(in)
	keys := []string{"mandateRef", "generation", "commandKey", "analysisId", "policyEpoch", "startBinding"}
	if in.StartProof != "" {
		keys = append(keys, "startProof")
	}
	if _, ok := closedFields(raw, keys...); !ok {
		g.t.Error("issue outside §5.2")
	}
	return BatchMandateView{}, ErrInvalid
}
func TestCSVInteractiveCanonical(t *testing.T) {
	d, items, _ := csvFixture(t)
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: orchestration.GatewayResponse{Body: []byte("{}"), Status: 200}}
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "user", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test", Scopes: []string{"ouf.semantic.discovery"}}
	pub := items[0].Disposition.Publication
	in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)}
	in.Target.Transform.ID = "IDENTITY"
	for _, bad := range []TableTransform{
		{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{"label":"Città è 🏙 & Identità"}`)},
		{ID: "IDENTITY", Version: 2, Args: json.RawMessage("{}")},
		{ID: "OTHER", Version: 1, Args: json.RawMessage("{}")},
		{ID: "identity", Version: 1, Args: json.RawMessage("{}")},
	} {
		wrong := in
		wrong.Target.Transform = bad
		if _, _, err := d.Start.CSV.assessment(wrong, TableWorkOption{TermRef: pub.SemanticID, Publication: pub}, nil); err == nil {
			t.Error("non canonical", bad)
		}
	}
	for _, tool := range []string{TableAssess, TableRowClasses} {
		cap, ok := Find(snap, tool)
		if !ok || cap.RequiredAuthorization != cap.CapabilityID {
			t.Error(tool, cap.RequiredAuthorization)
		}
	}
	args, tc, err := d.Start.CSV.assessment(in, TableWorkOption{TermRef: pub.SemanticID, Publication: pub}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = w.callTableReview(t.Context(), i, "checksum", decisionEpoch(bridge.decision), TableAssess, previewObject(args), uuid.NewString(), tc)
	if err != nil || len(bridge.calls) != 1 {
		t.Fatal(err)
	}
	call := bridge.calls[0]
	want, _ := csvArgumentsHash(args)
	if call.RequestHash != want || call.OperationClass != "COMMAND" || call.CapabilityID != "ouf.semantic.discovery.assess" || string(call.TableContext) != string(tc) {
		t.Error("wrong assessment envelope or digest")
	}

	for _, mode := range []string{"rate", "running", "success"} {
		t.Run(mode, func(t *testing.T) {
			bridge.calls = nil
			now := time.Now()
			w.Now = func() time.Time { return now }
			key := uuid.NewString()
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if len(bridge.calls) == 1 {
					switch mode {
					case "rate":
						return orchestration.GatewayResponse{Status: 429, RetryAfter: "90", Problem: &orchestration.Problem{Status: 429, Code: "RATE_LIMITED"}}, nil
					case "running":
						return orchestration.GatewayResponse{}, orchestration.ErrIdempotencyOutcomeUnknown
					}
				}
				return bridge.reply, nil
			}
			run := func() (orchestration.Result, error) {
				return w.callTableReview(t.Context(), i, "checksum", decisionEpoch(bridge.decision), TableAssess, previewObject(args), key, tc)
			}
			first, err := run()
			if len(bridge.calls) != 1 {
				t.Fatal("second dispatch while running", err)
			}
			if mode != "success" {
				var wait *BatchMandateError
				if !errors.As(err, &wait) || !wait.Observation.Due.After(now) {
					t.Fatal("missing wait", err)
				}
				if mode == "rate" && wait.Observation.Due.Before(now.Add(90*time.Second)) {
					t.Fatal("shortened Retry-After")
				}
				due := wait.Observation.Due
				early, err := run()
				if !early.Replay || !errors.As(err, &wait) || len(early.Body) != 0 || len(bridge.calls) != 1 || wait.Observation.Due.Before(due) {
					t.Fatal("early replay", early, err)
				}
				now = due.Add(time.Second)
				if mode == "running" {
					active, err := run()
					if !errors.As(err, &wait) || active.AttemptState != "RUNNING" || len(bridge.calls) != 1 || !wait.Observation.Due.After(now) {
						t.Fatal("active lease", err)
					}
					bridge.Attempt(first.AttemptID).AttemptState = "UNKNOWN"
					now = wait.Observation.Due.Add(time.Second)
				}
			}
			for n := 2; n <= 3; n++ {
				out, err := run()
				if err != nil || len(out.Body) == 0 || len(bridge.calls) != n {
					t.Fatal("recover receipt", n, err, out.AttemptState)
				}
			}
			for _, retry := range bridge.calls {
				if retry.IdempotencyKey != key || retry.RequestHash != call.RequestHash || string(retry.TableContext) != string(call.TableContext) || string(retry.Arguments) != string(call.Arguments) {
					t.Fatal("assessment changed")
				}
			}
			bridge.Attempt(first.AttemptID).Observation.At = now.Add(-25 * time.Hour)
			if _, err := run(); !errors.Is(err, ErrCapacity) || len(bridge.calls) != 3 {
				t.Fatal("renewed budget", err)
			}
		})
	}
}

type historicalPolicy struct {
	authorization.ActivePolicyBundle
}

func (p historicalPolicy) FetchActive(context.Context) (authorization.ActivePolicyBundle, error) {
	return p.ActivePolicyBundle, nil
}

func TestXLSXAssessmentWithV2(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	const id = "ouf.semantic.search"
	policy := authorization.NewCache(historicalPolicy{authorization.ActivePolicyBundle{BundleID: "old", BundleVersion: 1, ActivatedAt: now, Bundle: authorization.PolicyBundle{
		BundleID: "old", Version: 1, PublishedAt: now, Capabilities: []authorization.CapabilityDescriptor{{CapabilityID: id, Operation: "READ", RequiredScope: id, AllowedActors: []string{"HUMAN"}}},
		Grants: []authorization.Grant{{GrantID: "old", CapabilityID: id, SubjectID: "user", TenantID: "tenant", ValidFrom: now.Add(-time.Hour), ValidUntil: now.Add(time.Hour)}},
	}}})
	if err := policy.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	i := orchestration.Identity{Issuer: "issuer", Audience: "gateway", AuthenticationContextRef: "1", ServicePrincipalID: "mcp", PrincipalID: "user", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test", Scopes: []string{id}}
	b := &tableAdoptionBridge{reply: orchestration.GatewayResponse{Status: 200, Body: []byte(`{"verdict":"INCOMPATIBLE","reasonCodes":["NO_FIT"]}`)}}
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: policy, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	catalog := strings.Repeat("c", 64)
	t.Setenv(TableCatalogSetting, catalog)
	d := TableDraft{AnalysisID: strings.Repeat("a", 64), CatalogHash: catalog, RowClass: TableRowClass{ClassRef: "urn:class"}, Start: BatchStart{Epoch: Digest([]any{"old", 1}), Profile: Profile{UnitRef: "sheet:1", Version: 1}}}
	in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: "urn:term"}, Target: tableTarget(0, d.RowClass.ClassRef, "urn:term")}
	_, err = w.AssessTableTarget(t.Context(), i, "sum", d, TableWorkItem{}, TableWorkOption{TermRef: "urn:term"}, in)
	if err != nil || len(b.calls) != 1 || b.calls[0].OperationClass != "READ" || len(b.calls[0].TableContext) != 0 || !strings.Contains(string(b.calls[0].Arguments), `"identity"`) {
		t.Fatal("historical policy", err)
	}
}

func interactiveCSV(t *testing.T) (TableDraft, []TableReviewItem, *manifest.Snapshot, orchestration.Identity, context.Context) {
	t.Helper()
	d, items, _ := csvFixture(t)
	t.Setenv(FileUnitBatchSetting, "true")
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	i := orchestration.Identity{PrincipalID: "user", ServicePrincipalID: "mcp", TenantID: d.Start.CSV.Pin.Tenant, ActorType: "HUMAN", Delegation: "test", Scopes: []string{"ouf.semantic.discovery", "ouf.managed-source.preview"}}
	d.Start.Authority = BatchAuthorityBinding(i)
	m := BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	m.Binding = testCSVActiveBinding(m, d.Start.ID, time.Now())
	raw, _ := json.Marshal(BatchStartBinding{Installation: "fixture", Workload: "mcp", Issuer: "issuer", Scope: i.Scopes, TableDiscoveryVersion: 1, TableMandate: true})
	m.StartBinding = base64.RawURLEncoding.EncodeToString(raw) + "." + strings.Repeat("A", 43)
	d.Start.Mandate = m
	ctx := WithBatchMandateGateway(t.Context(), tableReviewMandateCheck{view: m.BoundView(), onRead: func() {}})
	return d, items, snap, i, ctx
}

func TestCSVAssessmentReceiptAfterRestart(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	pub := items[0].Disposition.Publication
	in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)}
	in.Target.Transform.ID = "IDENTITY"
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	now := time.Now()
	expiry := now.Add(time.Hour)
	want := TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:csv", BindingHash: strings.Repeat("a", 64), ExpiresAt: expiry, Evidence: []json.RawMessage{json.RawMessage("{}")}}
	var requests []orchestration.GatewayRequest
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			body, _ := json.Marshal(d.Start.CSV.Pin)
			return orchestration.GatewayResponse{Body: body, Status: 200}, nil
		}
		requests = append(requests, r)
		if len(requests) == 1 {
			return orchestration.GatewayResponse{Status: 429, RetryAfter: "90", Problem: &orchestration.Problem{Status: 429, Code: "RATE_LIMITED"}}, nil
		}
		body, _ := json.Marshal(want)
		return orchestration.GatewayResponse{Body: body, Status: 200}, nil
	}
	run := func() (TableCandidate, error) {
		w := BatchWorker{Manifest: snap, Now: func() time.Time { return now }, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
		return w.AssessTableTarget(ctx, i, "sum", d, TableWorkItem{}, TableWorkOption{TermRef: pub.SemanticID, Publication: pub}, in)
	}
	for range 2 {
		_, err := run()
		var wait *BatchMandateError
		if !errors.As(err, &wait) || len(requests) != 1 || wait.Observation.Due.Before(now.Add(90*time.Second)) {
			t.Fatal("missing wait", err)
		}
	}
	now = now.Add(91 * time.Second)
	for n := 2; n <= 3; n++ {
		got, err := run()
		if err != nil || len(requests) != n || got.AssessRef != want.AssessRef || !got.ExpiresAt.Equal(expiry) || requests[n-1].IdempotencyKey != requests[0].IdempotencyKey || requests[n-1].RequestHash != requests[0].RequestHash {
			t.Fatal("receipt changed", n, err)
		}
	}
}

func TestCSVAdoptionRefusals(t *testing.T) {
	d, _, snap, i, ctx := interactiveCSV(t)
	candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:1", ExpiresAt: time.Now().Add(time.Hour)}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
	for _, tc := range []struct {
		status int
		want   error
	}{{0, ErrServiceCredential}, {401, ErrServiceCredential}, {400, ErrServiceCredential}, {400, ErrCSVShape}, {404, ErrUnavailable}, {501, ErrUnavailable}} {
		b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
		calls := 0
		b.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.RowOperation == orchestration.RowPin {
				raw, _ := json.Marshal(d.Start.CSV.Pin)
				return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
			}
			if req.CapabilityID != "ouf.semantic.discovery.adopt" {
				t.Fatal("unexpected receipt read", tc.status)
			}
			calls++
			if tc.status == 0 {
				return orchestration.GatewayResponse{}, tc.want
			}
			return orchestration.GatewayResponse{Status: tc.status, Problem: &orchestration.Problem{Status: tc.status, Code: tc.want.Error()}}, nil
		}
		w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
		key := uuid.NewString()
		for range 2 {
			_, err := w.AdoptTableAssessment(ctx, i, "sum", d, 0, candidate, key)
			if !errors.Is(err, tc.want) || TableErrorCode(err) != tc.want.Error() || calls != 1 {
				t.Errorf("%d: %v, %d commands", tc.status, err, calls)
			}
		}
	}
}

func TestCSVExpiredReview(t *testing.T) {
	d, items, reading := csvFixture(t)
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.State = "VERIFYING"
	if err = rev.verified(d.Start, csvReply(t, d.Start, rev, true)); err != nil {
		t.Fatal(err)
	}
	p := d.Start.CSV.Pin
	version := rev.OwnerVersion + 1
	review := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "state": "IN_REVIEW", "lockVersion": version, "version": version, "profileHash": p.ProfileHash, "revision": rev.Revision, "basisHash": rev.BasisHash, "receiptRef": rev.Receipt, "challengeStatus": "EXPIRED", "challengeExpired": true, "challengeRenewable": true, "humanReviewPending": false, "expiresAt": time.Now().UTC().Add(-time.Hour), "next": csvObject{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "tool": "source.onboarding.review.prepare"}}
	raw, _ := json.Marshal(review)
	if err = rev.review(p, raw); err != nil || rev.State != "IN_REVIEW" {
		t.Fatal(err)
	}
	snapshot, _ := json.Marshal(rev)
	var restored CSVRevision
	if json.Unmarshal(snapshot, &restored) != nil || !restored.ChallengeRenewable {
		t.Fatal("renewal not available at restart")
	}
	review["humanReviewPending"] = true
	raw, _ = json.Marshal(review)
	if rev.review(p, raw) == nil {
		t.Fatal("active challenge accepted as renewable")
	}
}

func TestCSVClockAndEvidenceResume(t *testing.T) {
	for _, code := range []string{"ANALYSIS_CLOCK_UNVERIFIED", "ANALYSIS_EVIDENCE_UNVERIFIED"} {
		for _, status := range []int{503, 403, 400} {
			if (orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: orchestration.Result{Observation: orchestration.OwnerObservation{Status: status, Code: code}}}).Action == orchestration.Wait) != (status == 503) {
				t.Error(code, status)
			}
		}
	}
}
func TestCSVCanonicalVector(t *testing.T) {
	raw := []byte(`{"value":"Città è 🏙","header":"Identità"}`)
	got, err := csvArgumentsHash(raw)
	if err != nil || got != BatchEvidenceHash([]byte(`{"header":"Identità","value":"Città è 🏙"}`)) {
		t.Fatal(got, err)
	}
	for _, bad := range []string{`{"x":1.0}`, `{"x":9007199254740992}`, `{"x":"\ud800"}`, `{"x":1,"x":1}`} {
		if _, err := csvArgumentsHash([]byte(bad)); err == nil {
			t.Fatal(bad)
		}
	}
}
func TestCSVGatewayIssue(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"tableDiscoveryVersion": 1, "installation": "i", "workload": "w", "issuer": "i", "scope": []string{"s"}})
	legacy := BatchMandate{StartBinding: base64.RawURLEncoding.EncodeToString(raw) + "." + strings.Repeat("A", 43)}
	if legacy.tableVersion() != 0 {
		t.Error("historic plan promoted without tableMandate")
	}
	for _, proof := range []string{"p", ""} {
		raw, _ := json.Marshal(map[string]any{"tableDiscoveryVersion": 1, "tableMandate": true, "installation": "i", "workload": "w", "issuer": "i", "scope": []string{"s"}})
		s := BatchStart{Mandate: BatchMandate{StartBinding: base64.RawURLEncoding.EncodeToString(raw) + "." + strings.Repeat("A", 43)}}
		if s.Mandate.tableVersion() != 1 {
			t.Fatal("fixture")
		}
		_, _ = (Coordinator{}).issueBatchMandate(t.Context(), nil, issueWire{t: t}, s, proof)
	}
}

type alignmentStore struct {
	*tableWorkerFixtureStore
	hash string
}

func (s *alignmentStore) BeginTableDispatch(_ context.Context, job TableWork, h string, _ time.Time) error {
	s.hash = h
	return nil
}

type alignmentGateway struct {
	BatchMandateGateway
	args []byte
}

func TestCSVGatewayCanonical(t *testing.T) {
	d, _, _ := csvFixture(t)
	s := &alignmentStore{tableWorkerFixtureStore: new(tableWorkerFixtureStore)}
	now := time.Now()
	m := BatchMandate{Ref: uuid.NewString(), StartRef: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	m.Binding = testCSVActiveBinding(m, d.Start.ID, now)
	d.Start.Mandate = m
	job := TableWork{Start: d.Start, ClassRef: "urn:class", CatalogHash: d.CatalogHash, Lease: now.Add(BatchLease), Revision: 1, Columns: []TableWorkItem{{Ordinal: 0, State: TableWorkState{Stage: BatchRequest, Intent: "Identità"}}}}
	g := new(alignmentGateway)
	snap, _ := manifest.Load()
	w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
	job.Columns[0].Metadata.Discovery.Description = "Città è 🏙"
	_, err := w.tableWork(t.Context(), s, job, BatchLimits{Languages: []string{"it"}})
	if err != nil || !strings.Contains(string(g.args), "Identità") || !strings.Contains(string(g.args), "Città è 🏙") {
		t.Fatal(err, string(g.args))
	}
	want, _ := rowHash(previewObject(g.args))
	old, _ := BatchArgumentsHash(g.args)
	if s.hash != strings.TrimPrefix(want, "sha256:") || s.hash == old {
		t.Fatal("non-canonical dispatch", s.hash, want)
	}
}
func testCSVActiveBinding(m BatchMandate, id string, now time.Time) string {
	raw, _ := json.Marshal(map[string]any{"tableMandate": true, "tableDiscoveryVersion": 1, "startRef": m.StartRef, "mandateRef": m.Ref, "generation": 1, "version": 1, "state": "ACTIVE", "analysisId": id, "expiresAtMs": now.Add(time.Hour).UnixMilli()})
	return base64.RawURLEncoding.EncodeToString(raw) + "." + strings.Repeat("A", 43)
}
func (g *alignmentGateway) Dispatch(_ context.Context, r BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	g.args = r.Arguments
	return orchestration.GatewayResponse{Status: 400}, "", ErrInvalid
}

func TestCSVSemanticLimits(t *testing.T) {
	d, items, _ := csvFixture(t)
	b := *d.Start.CSV
	pub := items[0].Disposition.Publication
	option := TableWorkOption{TermRef: pub.SemanticID, Publication: pub}
	in := TableAssessInput{AnalysisID: d.Start.ID, ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)}
	in.Target.Transform.ID = "IDENTITY"
	in.Target.Path = make([]string, 8)
	for n := range in.Target.Path {
		in.Target.Path[n] = pub.SemanticID
	}
	count := int64(2)
	if _, _, err := b.assessment(in, option, &count); err != nil {
		t.Fatal(err)
	}
	count++
	if _, _, err := b.assessment(in, option, &count); err == nil {
		t.Fatal("invalid > nonNull")
	}
	in.Target.Path = append(in.Target.Path, pub.SemanticID)
	if _, _, err := b.assessment(in, option, nil); err == nil {
		t.Fatal("path > 8")
	}
	in.Target.Path = in.Target.Path[:1]
	in.Target.SubjectRef = "urn:" + strings.Repeat("x", 509)
	if _, _, err := b.assessment(in, option, nil); err == nil {
		t.Error("rowClass > 512")
	}
	in.Target.SubjectRef = d.RowClass.ClassRef
	b.Source = []byte(strings.ReplaceAll(string(b.Source), `"type":"string"`, `"type":"custom"`))
	count = 0
	if _, _, err := b.assessment(in, option, &count); err == nil {
		t.Error("invalid assessment type")
	}
	if _, err := b.classes(d.Start.ID); err == nil {
		t.Error("invalid summary type")
	}
}

type csvWindowAdmission struct {
	*tableAdoptionBridge
	remaining int
}

func (a *csvWindowAdmission) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if a.remaining == 0 {
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "TOOL_CALLS", time.Now(), time.Now().Add(time.Minute))
	}
	a.remaining--
	return a.tableAdoptionBridge.Reserve(ctx, in)
}

func TestCSVPublicationWindowResume(t *testing.T) {
	d, items, _ := csvFixture(t)
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	admission := &csvWindowAdmission{bridge, 60}
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: admission, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "user", TenantID: d.Start.CSV.Pin.Tenant, ActorType: "HUMAN", Delegation: "test", Scopes: []string{"ouf.semantic.consultation.read"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	class := *items[0].Disposition.Publication
	class.SemanticID = d.RowClass.ClassRef
	d.RowClass.Candidates = []TableClassCandidate{{ClassRef: class.SemanticID, Publication: &class}}
	var used []TableReviewItem
	for n := range 65 {
		item := items[0]
		item.Ordinal = n
		p := class
		p.SemanticID = "urn:" + uuid.NewString()
		p.RevisionID = uuid.NewString()
		item.Disposition.Publication = &p
		used = append(used, item)
	}
	seen := map[string]bool{}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		v := previewObject(r.Arguments)
		id := v["semanticId"].(string)
		if seen[id] {
			t.Fatal("duplicate verification", id)
		}
		seen[id] = true
		v["artifactType"], v["semanticVersion"], v["status"] = "PROPERTY", class.SemanticVersion, "ACTIVE"
		if id == class.SemanticID {
			v["artifactType"] = "CLASS"
		}
		raw, _ := json.Marshal(v)
		return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
	}
	rev := CSVRevision{State: CSVPrepared, Delivery: DeliveryPrepared, Started: time.Now()}
	run := func() error {
		_, e := w.verifyTableMapping(t.Context(), i, "checksum", d, used, rev.Verified, func(key string) error { rev.Verified = append(rev.Verified, key); return nil })
		return e
	}
	if e := run(); e == nil || len(rev.Verified) != 60 {
		t.Fatal("not checkpointed at window", len(rev.Verified), e)
	}
	raw, _ := json.Marshal(rev)
	rev = CSVRevision{}
	if json.Unmarshal(raw, &rev) != nil {
		t.Fatal("restart")
	}
	admission.remaining = 60
	if e := run(); e != nil || len(seen) != 66 || admission.remaining != 54 {
		t.Fatal(len(seen), e)
	}
}
