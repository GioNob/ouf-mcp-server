package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"testing"
	"time"
)

type fakeAuth struct{ allow bool }

func (f *fakeAuth) Authorize(context.Context, AuthorizationRequest) (AuthorizationDecision, error) {
	code := "ALLOW"
	if !f.allow {
		code = "SCOPE_MISSING"
	}
	return AuthorizationDecision{Allowed: f.allow, DecisionRef: "bundle:17:test", DecisionCode: code}, nil
}

type fakeAdmission struct {
	reserves, running, reconciles int
	err                           error
}

func (f *fakeAdmission) Reserve(context.Context, AdmissionRequest) (AdmissionDecision, error) {
	f.reserves++
	return AdmissionDecision{AttemptID: uuid.New()}, f.err
}
func (f *fakeAdmission) Dispatch(context.Context, uuid.UUID, string, time.Duration, int64) error {
	f.running++
	return nil
}
func (f *fakeAdmission) Reconcile(context.Context, uuid.UUID, Cost, AttemptOutcome) error {
	f.reconciles++
	return nil
}

type fakeGateway struct {
	calls    int
	response GatewayResponse
}

func (f *fakeGateway) Execute(context.Context, GatewayRequest, time.Duration) (GatewayResponse, error) {
	f.calls++
	return f.response, nil
}

type fakeAudit struct{ events []AuditEvent }

type waitClockAdmission struct {
	fakeAdmission
	outcome AttemptOutcome
}

func (a *waitClockAdmission) Reconcile(_ context.Context, _ uuid.UUID, _ Cost, outcome AttemptOutcome) error {
	a.outcome = outcome
	return nil
}

func (a *waitClockAdmission) ReadOwnerObservation(_ context.Context, _ Identity, selector string) (OwnerObservation, error) {
	if selector == a.outcome.ObservationSelector {
		return a.outcome.Observation(), nil
	}
	return OwnerObservation{}, nil
}

func TestWaitHandoffRetryAfterAcrossReplicas(t *testing.T) {
	a := new(waitClockAdmission)
	g := &fakeGateway{response: GatewayResponse{Status: 503, RetryAfter: "60", Problem: &Problem{Status: 503, Code: "UNAVAILABLE"}}}
	s := Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}
	in := invocation()
	in.CapabilityID, in.OperationClass = "ouf.managed-source.file.upload", "COMMAND"
	in.GatewayBindingRef = "capability://" + in.CapabilityID
	in.Arguments = json.RawMessage(`{"handoffId":"11111111-1111-4111-8111-111111111111"}`)
	in.InternalWaitRead = true
	start := time.Now()
	result, err := s.Call(t.Context(), in)
	if err != nil || result.Observation.Due.Before(start.Add(time.Minute)) {
		t.Fatal("missing owner delay", err, result.Observation)
	}
	replica := Service{Admission: a, FingerprintKey: s.FingerprintKey}
	saved, err := replica.SavedObservation(t.Context(), in.Identity, in.CapabilityID, "READ", in.Arguments)
	if err != nil || !saved.Due.Equal(result.Observation.Due) {
		t.Fatal("replica missed Retry-After", err, saved, a.outcome.ObservationSelector)
	}
}

func (f *fakeAudit) Audit(_ context.Context, e AuditEvent) error {
	f.events = append(f.events, e)
	return nil
}

func invocation() Invocation {
	return Invocation{Identity: Identity{ServicePrincipalID: "mcp", PrincipalID: "agent", TenantID: "tenant"}, CapabilityID: "urban.object.related_search", Owner: "udp", OperationClass: "SEARCH", GatewayBindingRef: "capability://urban.object.related_search", ManifestChecksum: "checksum", Arguments: json.RawMessage(`{"targetTypeCodes":["B","A"],"limit":5}`), IdempotencyKey: "idem", CorrelationID: "corr", Window: time.Minute, Timeout: time.Second, RetryThreshold: 3, Maximum: Cost{ToolCalls: 1, ResultBytes: 32}}
}

func TestD2NoSelfAttestation(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	a, g := new(fakeAdmission), new(fakeGateway)
	s := Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}
	in := invocation()
	in.Identity.ActorType, in.Identity.Delegation = "HUMAN", "fixture"
	in.Owner, in.CapabilityID, in.OperationClass = "semantic", "ouf.semantic.discovery", "COMMAND"
	in.GatewayBindingRef = "capability://" + in.CapabilityID
	args := map[string]any{"requestedArtifactType": "PROPERTY", "intent": "colore", "idempotencyKey": "batch:0000000000000001", "preferredLanguages": []string{"it"}, "meaningTerms": []string{"colore"}, "classTerms": []string{}, "meaningEvidence": map[string]string{}}
	in.Arguments, _ = json.Marshal(args)
	if _, err := s.Call(t.Context(), in); err == nil || g.calls != 0 || a.reserves != 0 {
		t.Fatal("free request")
	}
	ctx := WithMeaningRequest(t.Context(), args)
	for _, key := range []string{"intent", "termsOrigin", "meaningEvidence", "classTerms", "sampleValues"} {
		before, present := args[key]
		args[key] = "PRIVATE"
		in.Arguments, _ = json.Marshal(args)
		if _, err := s.Call(ctx, in); err == nil || g.calls != 0 || a.reserves != 0 {
			t.Fatal("altered request")
		}
		if present {
			args[key] = before
		} else {
			delete(args, key)
		}
	}
}
func TestStoredDiscoveryRefusesSamplesBeforeDispatch(t *testing.T) {
	a, g := new(fakeAdmission), new(fakeGateway)
	s := Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}
	in := invocation()
	in.Owner, in.CapabilityID, in.OperationClass = "semantic", "ouf.semantic.discovery", "COMMAND"
	in.GatewayBindingRef = "capability://" + in.CapabilityID
	for _, field := range []string{`"sampleValues":["PRIVATE_SENT_900"]`, `"description":{"sample":"PRIVATE_SENT_900"}`, `"preferredLanguages":[{"value":"PRIVATE_SENT_900"}]`, `"futureField":"PRIVATE_SENT_900"`} {
		in.Arguments = json.RawMessage(`{"intent":"via","idempotencyKey":"same-request-key",` + field + `}`)
		if _, err := s.Call(t.Context(), in); err == nil || err.Error() != "INVALID_DISCOVERY_ARGUMENTS" || a.reserves != 0 || g.calls != 0 {
			t.Fatal("private discovery", err, a.reserves, g.calls)
		}
	}
}

func TestCSVContextAuthority(t *testing.T) {
	a, g := new(fakeAdmission), new(fakeGateway)
	s := Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}
	for _, action := range []string{"assess", "adopt"} {
		in := invocation()
		in.Identity.ActorType = "HUMAN"
		in.Identity.Delegation = "synthetic"
		in.Owner = "semantic"
		in.CapabilityID = "ouf.semantic.discovery." + action
		in.GatewayBindingRef = "capability://" + in.CapabilityID
		in.OperationClass = "COMMAND"
		in.TableContext = json.RawMessage(`{"catalogHash":"test"}`)
		in.AuthorizationCapabilityID = "ouf.semantic.search"
		if _, err := s.Call(t.Context(), in); !errors.Is(err, ErrUnauthorized) || a.reserves != 0 || g.calls != 0 {
			t.Errorf("%s reached admission with search scope", action)
		}
	}
}
func TestAuthorizationDenialPrecedesAdmissionAndGateway(t *testing.T) {
	a := &fakeAdmission{}
	g := &fakeGateway{}
	audit := &fakeAudit{}
	_, err := (Service{Auth: &fakeAuth{}, Admission: a, Gateway: g, Audit: audit, FingerprintKey: make([]byte, 32)}).Call(context.Background(), invocation())
	if !errors.Is(err, ErrUnauthorized) || a.reserves != 0 || g.calls != 0 {
		t.Fatalf("err=%v reserve=%d gateway=%d", err, a.reserves, g.calls)
	}
	if len(audit.events) != 1 {
		t.Fatalf("audit events=%d", len(audit.events))
	}
	e := audit.events[0]
	if e.EventType != "AUTHORIZATION_DENIED_PRE_ADMISSION" || e.OutcomeCode != "SCOPE_MISSING" || e.AuthorizationDecisionRef != "bundle:17:test" || e.AttemptID != uuid.Nil {
		t.Fatalf("unexpected audit event: %+v", e)
	}
}
func TestAdmissionDenialPrecedesGateway(t *testing.T) {
	a := &fakeAdmission{err: ErrToolSelectionStall}
	g := &fakeGateway{}
	_, err := (Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}).Call(context.Background(), invocation())
	if !errors.Is(err, ErrToolSelectionStall) || g.calls != 0 {
		t.Fatalf("err=%v gateway=%d", err, g.calls)
	}
}
func TestGatewayProblemAndRetryAfterArePreserved(t *testing.T) {
	p := &Problem{Type: "urn:problem", Status: 429, Code: "BUDGET_EXHAUSTED", RetryAfter: "17"}
	a := &fakeAdmission{}
	g := &fakeGateway{response: GatewayResponse{Status: 429, Problem: p}}
	got, err := (Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}).Call(context.Background(), invocation())
	if err != nil || got.Problem != p || a.reconciles != 1 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}
func TestResultLimitReconcilesFailure(t *testing.T) {
	a := &fakeAdmission{}
	g := &fakeGateway{response: GatewayResponse{Status: 200, Body: make([]byte, 33)}}
	_, err := (Service{Auth: &fakeAuth{true}, Admission: a, Gateway: g, FingerprintKey: make([]byte, 32)}).Call(context.Background(), invocation())
	if !errors.Is(err, ErrResultLimit) || a.reconciles != 1 {
		t.Fatalf("err=%v reconciles=%d", err, a.reconciles)
	}
}
func TestFingerprintIgnoresCosmeticTargetOrder(t *testing.T) {
	k := make([]byte, 32)
	a, _ := SemanticFingerprint(k, "cap", json.RawMessage(`{"targetTypeCodes":["A","B"],"limit":5}`))
	b, _ := SemanticFingerprint(k, "cap", json.RawMessage(`{"limit":5,"targetTypeCodes":["B","A"]}`))
	if a != b {
		t.Fatalf("fingerprints differ")
	}
	c, _ := SemanticFingerprint(k, "cap", json.RawMessage(`{"targetTypeCodes":["A","C"],"limit":5}`))
	if a == c {
		t.Fatalf("semantic change collapsed")
	}
}
