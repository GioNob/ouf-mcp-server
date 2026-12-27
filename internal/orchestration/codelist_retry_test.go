package orchestration

import (
	"context"
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"io"
	"os"
	"testing"
	"time"
)

type unreadable255 struct{}

func (unreadable255) Authorize(context.Context, AuthorizationRequest) (AuthorizationDecision, error) {
	return AuthorizationDecision{}, io.ErrUnexpectedEOF
}

type replay255 struct {
	fakeAdmission
	last AttemptOutcome
	id   uuid.UUID
}

func (a *replay255) Reserve(context.Context, AdmissionRequest) (AdmissionDecision, error) {
	if a.id == uuid.Nil {
		a.id = uuid.New()
		return AdmissionDecision{AttemptID: a.id}, nil
	}
	d := AdmissionDecision{AttemptID: a.id, Replay: true, AttemptState: "FAILED", Observation: a.last.Observation()}
	raw, _ := json.Marshal(a.last)
	json.Unmarshal(raw, &d)
	return d, nil
}
func (a *replay255) Reconcile(_ context.Context, _ uuid.UUID, _ Cost, v AttemptOutcome) error {
	a.last = v
	return nil
}
func TestResume255(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	raw, err := os.ReadFile("../../contracts/ouf.codelist-exchange.v1/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]struct {
		Request struct {
			Body struct {
				Arguments      json.RawMessage
				IdempotencyKey string
			}
		}
		Abstention struct{ Body json.RawMessage }
	}
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	q := v["PROPOSE"]
	duplicate := append([]byte(`{"code":"X",`), q.Abstention.Body[1:]...)
	if len(aggregateReceipt(duplicate, q.Request.Body.Arguments)) != 0 {
		t.Error("ambiguous receipt stored")
	}
	in := invocation()
	in.CodelistExchange = true
	in.CapabilityID = "ouf.managed-source.onboarding.review.prepare"
	in.Owner = "onboarding"
	in.OperationClass = "COMMAND"
	in.RowOperation = RowPropose
	in.Arguments = q.Request.Body.Arguments
	in.IdempotencyKey = q.Request.Body.IdempotencyKey
	in.Maximum.ResultBytes = 65536
	in.Identity.ActorType = "HUMAN"
	in.Identity.Delegation = "proof"
	g := &fakeGateway{response: GatewayResponse{Status: 422, Body: q.Abstention.Body}}
	s := Service{Auth: unreadable255{}, Gateway: g, Admission: &replay255{}, FingerprintKey: make([]byte, 32)}
	r, err := s.Call(t.Context(), in)
	if d := DecideAttempt(AttemptEvent{Operation: Propose, Result: r, Err: err}); d.Action() != Wait || d.Uncertain() || g.calls != 0 {
		t.Error("IAM", d.Action(), err)
	}
	if d := DecideAttempt(AttemptEvent{Operation: Propose, Result: Result{Observation: OwnerObservation{Status: 502, Code: "ANALYSIS_AUTHORIZATION_RESPONSE_INVALID"}}}); d.Action() != Wait || d.Uncertain() {
		t.Error("unreadable IAM response", d.Action())
	}
	for _, status := range []int{429, 500, 503, 599} {
		reply := exchangeResponse(GatewayResponse{CredentialWait: true, Status: status, RetryAfter: "invalid", Problem: &Problem{Status: status, Code: "ANALYSIS_AUTHORITY_UNAVAILABLE"}})
		obs := ObserveOwner(reply, nil, time.Now())
		if d := DecideAttempt(AttemptEvent{Operation: Propose, Result: Result{Observation: obs, Problem: reply.Problem}}); d.Action() != Wait || d.Uncertain() {
			t.Error("OIDC", status, d.Action())
		}
	}
	at := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	date := exchangeResponse(GatewayResponse{Status: 500, CredentialWait: true, RetryAfter: at.Format("Mon, 02 Jan 2006 15:04:05 GMT")})
	if obs := ObserveOwner(date, nil, time.Now()); !obs.Due.Equal(at) {
		t.Error("valid retry date discarded")
	}
	s.Auth = &fakeAuth{true}
	for n := 0; n < 2; n++ {
		r, err = s.Call(t.Context(), in)
		if err != nil || r.Problem == nil || r.Problem.Code != "CODELIST_ABSTAIN" || len(r.Body) == 0 || g.calls != 1 {
			t.Errorf("422 %d: body %d, calls %d, err %v", n, len(r.Body), g.calls, err)
		}
	}
}

func TestCredential255i(t *testing.T) {
	for _, status := range []int{408, 425, 429, 500, 502, 503, 599} {
		r := exchangeResponse(GatewayResponse{Status: status, CredentialWait: true})
		if !SourceAPITransient(r.Problem) || sourceAPIReceiptUncertain(r) {
			t.Errorf("credential %d", status)
		}
	}
}

func TestRefusal255i(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	in := invocation()
	in.Owner, in.CapabilityID, in.OperationClass = "semantic", "ouf.semantic.propose", "COMMAND"
	in.Arguments = json.RawMessage(`{"artifactType":"VALUE_MAP","commandKey":"idem"}`)
	for _, tc := range []struct {
		status int
		code   string
		retry  bool
	}{
		{429, "RATE_LIMITED", true}, {503, "SOURCE_UNAVAILABLE", true}, {503, "ADMISSION_WINDOW_BUDGET_EXHAUSTED", true}, {503, "", false}, {502, "SOURCE_UNAVAILABLE", false}, {422, "INVALID_VALUE", false},
	} {
		status := tc.status
		a := new(replay255)
		g := &fakeGateway{response: GatewayResponse{Status: status, Problem: &Problem{Status: status, Code: tc.code}}}
		s := Service{Auth: &fakeAuth{true}, Gateway: g, Admission: a, FingerprintKey: make([]byte, 32)}
		_, err := s.Call(t.Context(), in)
		if g.calls != 1 || a.last.RetryRefused != tc.retry || a.last.RetryRefused != (a.last.Code == RetryNotExecuted) {
			t.Errorf("%d: %s %v", status, a.last.Code, err)
		}
	}
}

type api255i struct {
	replay255
	SourceAPIIntents
}

func (a *api255i) Reserve(ctx context.Context, in AdmissionRequest) (AdmissionDecision, error) {
	d, err := a.replay255.Reserve(ctx, in)
	if in.SourceAPIReadKey != "" {
		d.SourceAPIRead = &SourceAPIReadBudget{Attempts: 1, Deadline: time.Now().Add(time.Hour)}
	}
	return d, err
}

func (*api255i) SourceAPIIntent(context.Context, Identity, string, json.RawMessage) (SourceAPIIntent, error) {
	return SourceAPIIntent{AdmissionKey: uuid.NewString(), Deadline: time.Now().Add(time.Hour), Generation: 1}, nil
}

func TestProjectCredential255i(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	in := invocation()
	in.Owner, in.CapabilityID, in.OperationClass = "onboarding", "ouf.source.api.prepare", "COMMAND"
	in.RowOperation, in.CodelistExchange, in.SourceAPIIntent = RowProject, true, new(SourceAPIIntent)
	a := new(api255i)
	g := &fakeGateway{response: GatewayResponse{Status: 500, CredentialWait: true}}
	s := Service{Auth: &fakeAuth{true}, Gateway: g, Admission: a, FingerprintKey: make([]byte, 32)}
	r, err := s.Call(t.Context(), in)
	if err != nil || !SourceAPITransient(r.Problem) || a.last.Code != "SOURCE_UNAVAILABLE" {
		t.Fatal("intent cannot advance", err, a.last.Code)
	}
	in.SourceAPIIntent = nil
	in.OperationClass, in.CapabilityID = "READ", "ouf.source.api.read"
	for _, op := range []RowOperation{RowRead, RowReconcile} {
		in.RowOperation = op
		s.Admission = new(api255i)
		_, err = s.Call(t.Context(), in)
		b, ok := err.(*SourceAPIReadBudget)
		if !ok || b.Exhausted || !b.NotBefore.After(time.Now()) {
			t.Errorf("read %d: %v", op, err)
		}
	}
}

func TestCredentialWaitReopensOnlyUnsentCommand(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "false")
	in := invocation()
	in.Owner, in.CapabilityID, in.OperationClass = "semantic", "ouf.semantic.propose", "COMMAND"
	in.Arguments = json.RawMessage(`{"commandKey":"idem"}`)
	for _, unsent := range []bool{false, true} {
		a := new(replay255)
		g := &fakeGateway{response: GatewayResponse{CredentialWait: unsent, Status: 503, Problem: &Problem{Status: 503, Code: "ANALYSIS_AUTHORITY_UNAVAILABLE"}}}
		s := Service{Auth: &fakeAuth{true}, Gateway: g, Admission: a, FingerprintKey: make([]byte, 32)}
		_, err := s.Call(t.Context(), in)
		if g.calls != 1 || a.last.RetryRefused != unsent || (a.last.Code == RetryNotExecuted) != unsent {
			t.Errorf("unsent=%v code=%s err=%v", unsent, a.last.Code, err)
		}
	}
}
