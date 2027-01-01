package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestTargetRejectsUnsolicitedReuse(t *testing.T) {
	o := newCardOwner(t, false)
	item := o.store.items[1]
	pub := item.Search.Sources[0].Publication
	c := o.candidate(t, 1, pub)
	body := previewObject(o.assessment(1, pub))
	body["reuse"] = csvObject{"reusable": true, "reason": "UNCHANGED"}
	raw, _ := json.Marshal(body)
	if c.decodeAssessment(raw, o.store.draft.Start.CSV, 1, item.Name, pub, time.Now()) {
		t.Fatal("accettato riuso senza prova corrispondente")
	}
}

func reuseAnswer(selector any, pub PublishedMatch, from, to RowCatalog) csvObject {
	basis := func(cat RowCatalog) csvObject {
		return csvObject{"publicationSetId": cat.PublicationSetID, "catalogHash": cat.Hash, "revisionId": pub.RevisionID, "profileHash": Digest("p"), "transformHash": Digest("t"), "pathHash": Digest("a"), "vocabularyHash": Digest("v")}
	}

	return csvObject{"previousProof": selector, "origin": basis(from), "destination": basis(to), "reusable": true, "reason": "UNCHANGED"}
}

func TestTargetSelectiveReuse(t *testing.T) {
	o := newCardOwner(t, false)
	d := o.store.draft
	o.publish()
	o.serve()
	b := *d.Start.CSV
	raw, _ := json.Marshal(o.pin)
	if json.Unmarshal(raw, &b.Pin) != nil {
		t.Fatal("pin")
	}
	items := o.store.items[1:4]
	bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	calls := 0
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID != "ouf.semantic.discovery.assess" {
			return send(req)
		}
		args := previewObject(req.Arguments)
		calls++
		old := reuseChoices(d.RowClass, items[calls-1]).Preferred
		if Digest(args["previousProof"]) != Digest(previousProof{old.AssessRef, old.BindingHash}) {
			t.Fatal("selettore", calls)
		}
		pub := o.active[old.TermRef]
		body := previewObject(o.assessment(calls, &pub))
		body["expiresAt"] = old.ExpiresAt
		reuse := reuseAnswer(args["previousProof"], pub, d.Start.CSV.Pin.Catalog, b.Pin.Catalog)
		dest := reuse["destination"].(csvObject)
		body["reuse"] = reuse
		if calls == 2 {
			reuse["reusable"] = false
			reuse["reason"] = "BASIS_UNAVAILABLE"
			delete(reuse, "origin")
		}
		if calls == 3 {
			dest["pathHash"] = Digest("changed")
		}
		return liveResponse(body), nil
	}
	sum, _ := o.c.Manifest.Checksum()
	var saved CSVRevision
	for range 4 {
		more, err := o.c.advanceReuse(o.ctx, o.i, sum, d, items, &saved, b)
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
		data, _ := json.Marshal(saved)
		saved = CSVRevision{}
		if json.Unmarshal(data, &saved) != nil {
			t.Fatal("ripresa")
		}
	}
	if calls != 3 || len(saved.TargetReuse.Fits) != 1 {
		t.Fatal("prove", calls, saved.TargetReuse)
	}
	for k, item := range items {
		v, ok := saved.ReusedDisposition(d, item, b, time.Now())
		if ok != (k == 0) {
			t.Fatal("coda", k, item.Disposition.Kind)
		}
		if ok && (!v.hasMeaning() || v.ReasonCode == CSVMeaningChosen || v.Preferred.AssessRef == item.Disposition.Preferred.AssessRef || !b.completeTerms(*v.Preferred)) {
			t.Fatal("ricevuta")
		}
		if _, ok = saved.ReusedDisposition(d, item, b, item.Disposition.Preferred.ExpiresAt); ok {
			t.Fatal("scadenza")
		}
	}
}

type wakeGateway struct {
	BatchMandateGateway
	o                        *cardOwner
	mismatch, down           bool
	denied, revoked, expired bool
	advance                  func()
	calls                    int
}

func (g *wakeGateway) Read(ctx context.Context, key BatchMandateKey) (BatchMandateView, error) {
	v, err := g.BatchMandateGateway.Read(ctx, key)
	if g.revoked {
		v.State = "REVOKED"
	}
	return v, err
}

func (g *wakeGateway) CSVTarget(ctx context.Context, key BatchMandateKey, w CSVTargetWake) (orchestration.GatewayResponse, error) {
	g.calls++
	if g.denied {
		if g.advance != nil {
			g.advance()
		}
		return orchestration.GatewayResponse{Status: 403}, nil
	}
	if g.down {
		return orchestration.GatewayResponse{Status: 503, RetryAfter: "77"}, nil
	}
	if g.mismatch {
		w.RequestID = uuid.NewString()
	}
	i := g.o.i
	exp := time.Now().Add(59 * time.Second)
	if g.expired {
		exp = time.Now().Add(-time.Minute)
	}
	payload, _ := json.Marshal(csvObject{"v": 1, "purpose": "mcp-execute", "exp": exp.Unix()})
	return liveResponse(csvObject{"purpose": "csv-target", "servicePrincipalId": i.ServicePrincipalID, "principalId": i.PrincipalID, "tenantId": i.TenantID, "actorType": i.ActorType, "mandateRef": key.Ref, "generation": key.Generation, "analysisId": w.AnalysisID, "practiceRef": w.PracticeRef, "requestId": w.RequestID, "issuer": i.Issuer, "audience": i.Audience, "scopes": i.Scopes, "claims": i.Claims, "authenticationContextRef": i.AuthenticationContextRef, "delegation": base64.RawURLEncoding.EncodeToString(payload) + ".test"}), nil
}

type wakeStore struct {
	*targetWorkerStore
	wake CSVTargetWake
	due  time.Time
}

func (s *wakeStore) ClaimCSVTarget(context.Context, time.Time) (CSVTargetWake, error) {
	return s.wake, nil
}
func (s *wakeStore) FinishCSVTarget(_ context.Context, w CSVTargetWake, due time.Time) error {
	if s.rev.Serial != w.Serial || s.rev.Revision != w.Revision {
		return ErrConflict
	}
	s.wake, s.due = w, due
	return nil
}

func TestTargetMandateWake(t *testing.T) {
	t.Run("rinnovo", func(t *testing.T) { testTargetMandateWake(t, false) })
	t.Run("chat", func(t *testing.T) { testTargetMandateWake(t, true) })
}

func testTargetMandateWake(t *testing.T, chat bool) {
	o := newCardOwner(t, false)
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	m := o.page["meaningRefresh"].(map[string]any)
	key := uuid.NewString()
	o.alternateKey = "urn:test:posti"
	term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.serve()}
	o.active[term.SemanticID] = term
	o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": key, "originRevision": 2, "originBasisHash": strings.TrimPrefix(m["basisHash"].(string), "sha256:"), "publicationSetId": term.PublicationSetID, "columns": []csvObject{{"ordinal": 2, "semanticId": term.SemanticID, "semanticVersion": term.SemanticVersion, "revisionId": term.RevisionID}}}
	if _, err := o.step(nil); err != nil {
		t.Fatal(err)
	}
	o.store.restart(t)
	reader := o.i
	o.i.Delegation = ""
	d, r := o.store.draft, o.store.rev
	store := &wakeStore{targetWorkerStore: &targetWorkerStore{liveStore: o.store}, wake: CSVTargetWake{AnalysisID: d.AnalysisID, PracticeRef: d.Start.CSV.Pin.PracticeRef, RequestID: key, Scope: IdentityScope(o.i), Revision: r.Revision, Serial: r.Serial, Failures: 150}}
	g := &wakeGateway{BatchMandateGateway: o.ctx.Value(batchMandateContextKey{}).(BatchMandateGateway), o: o, down: true}
	step := func() {
		w := BatchWorker{Store: store, Service: o.c.Service, Manifest: o.c.Manifest, Mandates: g}
		if worked, err := w.runSavedTarget(context.Background()); err != nil || !worked {
			t.Fatal(err)
		}
	}
	step()
	if store.due.Before(time.Now().Add(76*time.Second)) || store.wake.Failures != 151 {
		t.Fatal("attesa", store.due, store.wake.Failures)
	}
	g.down = false
	if !chat {
		g.revoked = true
		step()
		if store.wake.StopReason != "MANDATE_REVOKED" || !store.due.IsZero() {
			t.Fatal(store.wake.StopReason, store.due)
		}
		o.store.draft.TargetWake = &CSVWakeStatus{Serial: r.Serial, Revision: r.Revision, StopReason: store.wake.StopReason}
		if got, e := o.c.CSVStep(o.ctx, reader, d.Start, nil); e != nil || got.State != CSVTargetStopped {
			t.Fatal(got.State, e)
		}
		o.store.draft.TargetWake = nil
		g.revoked = false
	}
	g.mismatch = true
	step()
	if o.store.rev.Serial != r.Serial || !store.due.IsZero() {
		t.Fatal("richiesta diversa")
	} else if store.wake.StopReason != SafeError(ErrScope) {
		t.Error("rifiuto non registrato")
	}
	o.store.draft.TargetWake = &CSVWakeStatus{Serial: r.Serial, Revision: r.Revision, StopReason: store.wake.StopReason}
	if got, e := o.c.CSVStep(o.ctx, reader, d.Start, nil); e != nil || got.State != CSVTargetStopped {
		t.Fatal(got.State, e)
	}
	o.store.draft.TargetWake = nil
	g.mismatch = false
	o.i.AuthenticationContextRef = uuid.NewString()
	step()
	if store.wake.StopReason != "" || !store.due.After(time.Now()) {
		t.Fatal("sessione sostituita", store.wake.StopReason)
	}
	o.i.AuthenticationContextRef = reader.AuthenticationContextRef
	g.expired = true
	step()
	if store.wake.StopReason != "" || !store.due.After(time.Now()) {
		t.Fatal("delega scaduta", store.wake.StopReason)
	}
	g.expired, g.denied = false, true
	step()
	if store.wake.StopReason != "" || !store.due.After(time.Now()) {
		t.Fatal("attesa rinnovo", store.wake.StopReason)
	}
	g.denied = chat
	g.advance = func() {
		sum, _ := o.c.Manifest.Checksum()
		if _, err := o.c.followTargets(o.ctx, reader, sum, d, o.store.items, *r); err != nil {
			t.Fatal(err)
		}
	}
	step()
	if len(o.store.rev.TargetFits) != 1 || o.store.rev.TargetStop != "" || store.wake.StopReason != "" {
		t.Fatal("ripresa", o.store.rev.TargetStop, g.calls, store.due)
	}
	g.denied = false
	step()
	if g.calls != 6 {
		t.Fatal("risveglio superato")
	}
}
