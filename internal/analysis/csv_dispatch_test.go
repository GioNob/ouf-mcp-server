package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

type csvDispatch struct {
	BatchMandateGateway
	t       *testing.T
	reply   csvObject
	capture *[]string
}

func (g csvDispatch) Dispatch(_ context.Context, req BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	t := g.t
	if r, ok := g.reply["response"].(orchestration.GatewayResponse); ok {
		return r, "", nil
	}
	if code, ok := g.reply["transient"].(string); ok {
		return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: code}, RetryAfter: "20"}, "", nil
	}
	if req.Operation == TableAssess {
		*g.capture = append(*g.capture, string(req.Arguments)+string(req.TableContext))
		if g.reply == nil {
			return orchestration.GatewayResponse{}, "", context.DeadlineExceeded
		}
	}
	strict := func(raw json.RawMessage, keys ...string) map[string]json.RawMessage {
		fields, ok := closedFields(raw, keys...)
		if !ok || len(fields) != len(keys) {
			t.Fatalf("invalid %s", raw)
		}
		return fields
	}
	wire, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"mandateRef", "generation", "mandateBinding", "analysisId", "operation", "arguments", "attemptId", "correlationId"}
	if req.Operation == TableAssess {
		keys = append(keys, "tableContext")
	}
	strict(wire, keys...)
	switch req.Operation {
	case TableRowClasses:
		if len(req.TableContext) > 0 {
			t.Fatal("unexpected context")
		}
		args := strict(req.Arguments, "profile", "profileSummary", "analysisId", "catalogHash", "hints")
		strict(args["profile"], "profileId", "profileVersion", "unitRef", "schemaHash", "profileDigest")
		summary := strict(args["profileSummary"], "columns", "rowCount")
		var cols []json.RawMessage
		if json.Unmarshal(summary["columns"], &cols) != nil || len(cols) != 3 {
			t.Fatal("summary")
		}
		for _, col := range cols {
			strict(col, "ordinal", "name", "dataType", "nonNullCount")
		}
	case TableAssess:
		args := strict(req.Arguments, "candidate", "target", "analysisId", "expectedRevision")
		candidate := strict(args["candidate"], "termRef")
		target := strict(args["target"], "ordinal", "subjectRef", "path", "transform")
		transform := strict(target["transform"], "id", "version", "args")
		if string(transform["id"]) != `"IDENTITY"` || !CanonicalUUID(strings.Trim(string(candidate["termRef"]), `"`)) {
			t.Fatal("candidate")
		}
		tc := strict(req.TableContext, "profile", "catalogHash", "rowClassRef", "targetContextDigest", "targetProfile")
		strict(tc["targetProfile"], "ordinal", "subjectRef", "dataType", "nonNullCount", "invalidCount")
	default:
		t.Fatal(req.Operation)
	}
	raw, _ := json.Marshal(g.reply)
	return orchestration.GatewayResponse{Body: raw, Status: 200}, "", nil
}

func TestCSVWorkerClassAndAssessment(t *testing.T) {
	d, items, _ := csvFixture(t)
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	m := BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	signed, _ := json.Marshal(map[string]any{"tableDiscoveryVersion": 1, "tableMandate": true, "installation": "i", "workload": "w", "issuer": "i", "scope": []string{"s"}})
	m.StartBinding = base64.RawURLEncoding.EncodeToString(signed) + "." + strings.Repeat("A", 43)
	m.Binding = testCSVActiveBinding(m, d.AnalysisID, now)
	d.Start.Mandate = m
	store := new(tableWorkerFixtureStore)
	job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, ClassRef: d.RowClass.ClassRef, Lease: now.Add(BatchLease), Revision: 1}
	var sent []string
	run := func(col TableWorkItem, reply csvObject) TableWorkResult {
		t.Helper()
		w := BatchWorker{Manifest: snap, Mandates: csvDispatch{t: t, reply: reply, capture: &sent, BatchMandateGateway: &tableWorkerFixtureGateway{view: m.BoundView()}}, Now: func() time.Time { return now }}
		job.Columns = []TableWorkItem{col}
		res, err := w.tableWork(t.Context(), store, job, BatchLimits{})
		if err != nil || len(res) != 1 {
			t.Fatal(err)
		}
		return res[0]
	}
	pub := items[0].Disposition.Publication
	class := csvObject{"semanticId": job.ClassRef, "semanticVersion": "1.0.0", "revisionId": uuid.NewString(), "publicationSetId": pub.PublicationSetID}
	definition := csvObject{"text": "definition", "predicate": "urn:label", "sourceRef": "urn:source", "release": "one", "fileSha256": strings.Repeat("a", 64)}
	reply := csvObject{"catalogHash": d.CatalogHash, "recommendedRef": job.ClassRef, "candidates": []any{csvObject{"classRef": job.ClassRef, "definition": definition, "evidence": []any{}, "gaps": []any{}, "publicationRef": class}}}
	col := TableWorkItem{Ordinal: -1, State: TableWorkState{Stage: TableRowClasses}}
	if denied := run(col, reply); denied.BlockCode != "ANALYSIS_OPERATION_NOT_ALLOWED" || len(sent) != 0 {
		t.Error("row-classes without human discovery scope")
	}
	signed, _ = json.Marshal(map[string]any{"tableDiscoveryVersion": 1, "tableMandate": true, "installation": "i", "workload": "w", "issuer": "i", "scope": []string{"ouf.semantic.discovery", "ouf.managed-source.preview"}})
	job.Start.Mandate.StartBinding = base64.RawURLEncoding.EncodeToString(signed) + "." + strings.Repeat("A", 43)
	sent = nil
	for _, code := range []string{"ANALYSIS_CLOCK_UNVERIFIED", "ANALYSIS_EVIDENCE_UNVERIFIED"} {
		paused := run(col, csvObject{"transient": code})
		if paused.BlockCode != "" || paused.Due.Before(now.Add(20*time.Second)) || paused.State.Attempts < 1 {
			t.Fatal(code, paused.BlockCode, paused.Due)
		}
		raw, _ := json.Marshal(paused.State)
		if err := json.Unmarshal(raw, &col.State); err != nil {
			t.Fatal(err)
		}
		now = paused.Due
		job.Lease = now.Add(BatchLease)
		if again := run(col, reply); again.RowClass == nil || again.BlockCode != "" {
			t.Fatal("failed automatic recovery", again.BlockCode)
		}
	}
	res := run(col, reply)
	if res.RowClass == nil || res.RowClass.Candidates[0].Publication.RevisionID != class["revisionId"] {
		t.Fatal("class", res.BlockCode)
	}
	class["publicationSetId"] = uuid.NewString()
	if run(col, reply).BlockCode == "" {
		t.Fatal("wrong release")
	}
	long := "urn:" + strings.Repeat("x", 509)
	reply["recommendedRef"] = long
	candidate := reply["candidates"].([]any)[0].(csvObject)
	candidate["classRef"] = long
	delete(candidate, "publicationRef")
	if run(col, reply).BlockCode == "" {
		t.Error("oversized rowClass persisted")
	}
	col = TableWorkItem{Ordinal: 0, Name: items[0].Name, State: TableWorkState{Stage: TableAssess, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}}
	for _, tc := range attemptledger.Cases {
		t.Run(tc.Code+tc.After, func(t *testing.T) {
			r := attemptledger.Response(tc.Status, tc.Code, tc.After)
			obs := orchestration.ObserveOwner(r, nil, now)
			for _, op := range []orchestration.AttemptOperation{orchestration.Assess, orchestration.Mandate, orchestration.Adopt, orchestration.Propose} {
				d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Clock: func() time.Time { return now }, Result: orchestration.Result{Observation: obs, Problem: r.Problem}})
				if (d.Action() == orchestration.Wait) != tc.Wait || d.Uncertain() != (op != orchestration.Mandate && tc.Uncertain) {
					t.Errorf("%s: %+v", op, d)
				}
				if op == orchestration.Propose && (tc.Status == 409 && d.Diagnosis() != ErrConflict || tc.Status == 403 && d.Diagnosis() != ErrScope) {
					t.Error("wrong proposal diagnosis", d)
				}
			}
			got := run(col, csvObject{"response": r})
			if got.Due.After(now) != tc.Wait || (got.BlockCode == "") != tc.Wait {
				t.Error("deferred assessment", got.Due, got.BlockCode)
			}
			control := &mandateMatrixStore{}
			gateway := failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}}
			worker := BatchWorker{Manifest: snap, Mandates: gateway, Now: func() time.Time { return now }}
			jobControl := BatchMandateControl{Started: now, Attempts: 1, Mandate: BatchMandate{State: "PENDING"}}
			if err := worker.runMandateControl(t.Context(), control, jobControl); err != nil || control.due.After(now) != tc.Wait {
				t.Errorf("mandate control %s %v", control.due, err)
			}
			paused := col
			paused.State.Started = now
			paused.State.Attempts = 1
			job.Columns = []TableWorkItem{paused}
			out, err := worker.tableWork(t.Context(), store, job, BatchLimits{})
			if err != nil || len(out) != 1 || out[0].Due.After(now) != tc.Wait {
				t.Errorf("mandate read %v %v", out, err)
			}
			var due time.Time
			finishTableReviewFailure(func(d orchestration.Decision) (bool, error) { due = d.Due(); return true, nil }, TableReviewJob{Effect: TableReviewEffect{Attempts: 1, Started: now}}, ownerDecision(orchestration.Mandate, obs, nil, now), nil, now)
			if due.After(now) != tc.Wait {
				t.Error("review", due)
			}
		})
	}
	assessment := csvObject{"verdict": "FIT", "assessRef": uuid.NewString(), "bindingHash": strings.Repeat("f", 64), "expiresAt": now.Add(time.Hour), "evidence": []any{csvObject{"code": "IDENTITY_TRANSFORM", "ordinal": 0, "details": csvObject{"version": 1}}}, "gaps": []any{}, "reasonCodes": []string{}}
	res = run(col, assessment)
	if res.Disposition.Kind != "PUBLISHED" || res.Disposition.Preferred.Origin.TermRef != pub.RevisionID {
		t.Fatal("assessment", res.BlockCode)
	}
	if res.State.AssessmentPending || !store.recorded.Columns[0].State.AssessmentPending {
		t.Fatal("no durable assessment fence")
	}
	crashed := store.recorded.Columns[0]
	lost := run(crashed, nil)
	if lost.BlockCode != "" || !lost.State.AssessmentPending || !lost.Due.After(now) {
		t.Fatal("uncertain assessment", lost.BlockCode)
	}
	now = lost.Due
	job.Lease = now.Add(BatchLease)
	job.Revision++
	crashed.State = lost.State
	recovered := run(crashed, assessment)
	if len(sent) != 3 || sent[0] != sent[1] || sent[1] != sent[2] || recovered.Disposition.Preferred == nil || recovered.Disposition.Preferred.AssessRef != assessment["assessRef"] || !recovered.Disposition.Preferred.ExpiresAt.Equal(res.Disposition.Preferred.ExpiresAt) || recovered.State.AssessmentPending {
		t.Fatal("changed assessment", recovered.BlockCode)
	}
}

func TestCSVVocabularyPropertyFromOrigin(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := items[1].Disposition.Publication
	src := TableWorkOption{TermRef: p.SemanticID, Publication: p}
	col := TableWorkItem{Ordinal: 1, State: TableWorkState{Options: []TableWorkOption{src}, Sources: []TableWorkOption{src}}}
	now := time.Now()
	raw, _ := json.Marshal(csvObject{"verdict": "FIT", "assessRef": uuid.NewString(), "bindingHash": strings.Repeat("a", 64), "expiresAt": now.Add(time.Hour), "evidence": []string{"proof"}, "codelist": csvObject{"codelistRef": "urn:v", "valueMapRef": "urn:m", "matched": 1, "unmatched": 0, "ambiguous": 0, "unmatchedPolicy": "KEEP_RAW"}})
	res := tableAssessResult(TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef}, col, raw, now)
	if res.Disposition.Publication != p {
		t.Fatal("lost published option", res.BlockCode)
	}
}

type mandateMatrixStore struct {
	batchMandateWorkerStore
	busy      bool
	due       time.Time
	last      orchestration.Decision
	committed bool
}

func (s *mandateMatrixStore) FinishBatchMandateControl(_ context.Context, _ BatchMandateControl, d orchestration.Decision) error {
	s.due = d.Due()
	s.last = d
	return nil
}

func (s *mandateMatrixStore) CommitBatchMandate(_ context.Context, _ string, m BatchMandate, _ BatchMandateView, _ time.Time) error {
	if m.ControlFence == "" {
		return ErrFenced
	}
	s.committed = true
	return nil
}

func (s *mandateMatrixStore) ClaimPendingMandate(_ context.Context, start BatchStart, now time.Time, fence string) (BatchMandateControl, error) {
	if s.busy {
		return BatchMandateControl{Fence: fence, Mandate: BatchMandate{ControlFence: fence}}, nil
	}
	m := start.Mandate
	m.ControlFence = fence
	return BatchMandateControl{AnalysisID: start.ID, Mandate: m, Fence: fence, Attempts: 3, Started: now.Add(-time.Hour)}, nil
}

type issueSequence struct {
	BatchMandateGateway
	proofs  []string
	replies []error
}

func (g *issueSequence) Issue(_ context.Context, in BatchMandateIssue) (BatchMandateView, error) {
	g.proofs = append(g.proofs, in.StartProof)
	if len(g.replies) == 0 {
		return BatchMandateView{State: "ACTIVE", AnalysisID: in.AnalysisID, Generation: in.Generation}, nil
	}
	err := g.replies[0]
	g.replies = g.replies[1:]
	return BatchMandateView{}, err
}

func TestMandateIssueReceiptAndResume(t *testing.T) {
	now := time.Now()
	t.Run("worker won", func(t *testing.T) {
		g := &issueSequence{}
		start := BatchStart{ID: "start", CSV: &CSVBinding{}, Mandate: BatchMandate{State: "PENDING", ControlDue: now.Add(-time.Second)}}
		_, err := (Coordinator{}).issueBatchMandate(t.Context(), &mandateMatrixStore{busy: true}, g, start, "fresh")
		if _, ok := err.(*CSVOpeningWait); !ok || len(g.proofs) != 0 {
			t.Fatal("unclaimed interactive issue", err, len(g.proofs))
		}
	})
	failure := func(status int, code, after string) error {
		obs := orchestration.ObserveOwner(attemptledger.Response(status, code, after), nil, now)
		return &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}
	}
	missing := failure(403, "HUMAN_PROOF_REQUIRED", "")
	t.Run("proof required on signed issue is terminal", func(t *testing.T) {
		st := &mandateMatrixStore{}
		g := &issueSequence{replies: []error{missing}}
		_, err := (Coordinator{}).issueBatchMandate(t.Context(), st, g, BatchStart{ID: "start", CSV: &CSVBinding{}}, "original")
		if err == nil || !st.last.Denied() || st.last.Action() != orchestration.Stop || len(g.proofs) != 1 {
			t.Fatal("signed refusal treated as missing receipt")
		}
	})
	t.Run("receipt settles lost issue", func(t *testing.T) {
		st := &mandateMatrixStore{}
		g := &issueSequence{replies: []error{failure(503, "MCP_BATCH_GATEWAY_INTERRUPTED", "")}}
		start := BatchStart{ID: "start", CSV: &CSVBinding{}, Mandate: BatchMandate{State: "PENDING", ControlFence: "initial", Generation: 1}}
		if _, err := (Coordinator{}).issueBatchMandate(t.Context(), st, g, start, "original"); err != nil || !st.committed || st.last.Valid() || len(g.proofs) != 2 {
			t.Fatal("verified receipt ignored", err)
		}
	})
	for _, registered := range []bool{false, true} {
		st := &mandateMatrixStore{}
		start := BatchStart{ID: "start", CSV: &CSVBinding{}, Mandate: BatchMandate{State: "PENDING", ControlFence: "initial"}}
		g := &issueSequence{replies: []error{failure(503, "MCP_BATCH_GATEWAY_INTERRUPTED", "120")}}
		if registered {
			g.replies = append(g.replies, failure(503, "ANALYSIS_AUTHORIZATION_UNAVAILABLE", "5"))
		} else {
			g.replies = append(g.replies, missing, missing)
		}
		_, err := (Coordinator{}).issueBatchMandate(t.Context(), st, g, start, "original")
		wait, ok := err.(*CSVOpeningWait)
		if !ok || wait.Code() != "MCP_BATCH_GATEWAY_INTERRUPTED" || wait.Due() != st.due || st.due.Before(now.Add(120*time.Second)) || len(g.proofs) != 2 || g.proofs[1] != "" {
			t.Errorf("registered=%t: first decision %v, due %v, calls %d", registered, err, st.due, len(g.proofs))
		}
		start.Mandate.ControlFence = ""
		start.Mandate.ControlDue = st.due
		_, _ = (Coordinator{}).issueBatchMandate(t.Context(), st, g, start, "early")
		job := BatchMandateControl{AnalysisID: start.ID, Mandate: start.Mandate, Started: now, Attempts: 2, Fence: "worker"}
		job.Mandate.ControlFence = job.Fence
		w := BatchWorker{Mandates: g, Now: func() time.Time { return now.Add(2 * time.Minute) }}
		if err := w.runMandateControl(t.Context(), st, job); err != nil {
			t.Fatal(err)
		}
		if !registered {
			if st.last.Action() != orchestration.Wait || !st.due.After(w.now()) {
				t.Error("missing receipt held pending mandate")
			}
			start.Mandate.ControlDue = now.Add(-time.Second)
			if _, err := (Coordinator{}).issueBatchMandate(t.Context(), st, g, start, "fresh"); err != nil {
				t.Error(err)
			}
		}
		if !st.committed || strings.Join(g.proofs, ",") != map[bool]string{true: "original,,", false: "original,,,fresh"}[registered] {
			t.Errorf("registered=%t: committed %t calls %v", registered, st.committed, g.proofs)
		}
	}
}

func TestCSVReviewBatchPagePreservesDecision(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120")}
	w := BatchWorker{Manifest: snapshot, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "user", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}
	d := TableDraft{Start: BatchStart{Epoch: decisionEpoch(bridge.decision), CSV: &CSVBinding{}}}
	floor := time.Now().Add(120 * time.Second)
	err = w.tableBatchPublications(t.Context(), i, "checksum", d, uuid.NewString(), map[string]PublishedMatch{})
	if decision := mandateDecision(err); decision.Action() != orchestration.Wait || decision.Due().Before(floor) {
		t.Fatalf("lost review page wait: %v", err)
	}
}

type failedMandate struct {
	BatchMandateGateway
	failure error
}

func TestWrappedAttemptDecisionSurvivesDispatch(t *testing.T) {
	now := time.Now()
	obs := orchestration.ObserveOwner(attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), nil, now)
	first := ownerDecision(orchestration.Mandate, obs, nil, now)
	for _, cause := range []error{&BatchMandateError{first}, &CSVOpeningWait{first}} {
		for _, op := range []orchestration.AttemptOperation{orchestration.Mandate, orchestration.ReadOwner, orchestration.ReviewEffect, orchestration.Assess, orchestration.Propose, orchestration.OpenCSV, orchestration.AdoptionProof} {
			got := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Err: errors.Join(cause), PriorUnknown: true})
			if got.Action() != orchestration.Wait || got.Observation() != first.Observation() || !got.Uncertain() {
				t.Errorf("%s lost %T decision: %v %v", op, cause, got.Action(), got.Observation())
			}
		}
	}
}

func (g failedMandate) Issue(context.Context, BatchMandateIssue) (BatchMandateView, error) {
	return BatchMandateView{}, g.failure
}
func (g failedMandate) Read(context.Context, BatchMandateKey) (BatchMandateView, error) {
	return BatchMandateView{}, g.failure
}

func (g failedMandate) Expire(context.Context, BatchMandateKey, int) (BatchMandateView, error) {
	return BatchMandateView{}, &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 409, Code: "MANDATE_VERSION_CHANGED"}, nil, time.Now())}
}

func TestMandateExpiryFailedReadKeepsVersionConflict(t *testing.T) {
	d, _, _, _, ctx := interactiveCSV(t)
	st := &mandateMatrixStore{}
	w := BatchWorker{Mandates: failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 403, Code: "ACCESS_DENIED"}, nil, time.Now())}}}
	job := BatchMandateControl{AnalysisID: d.Start.ID, Mandate: d.Start.Mandate, Started: time.Now(), Attempts: 1}
	if err := w.runMandateControl(ctx, st, job); err != nil || st.last.Code() != "MANDATE_VERSION_CHANGED" {
		t.Fatal("version conflict replaced by failed lookup", st.last.Code(), err)
	}
}

func TestInitialMandateControl(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		status int
		code   string
		wait   bool
	}{
		{502, "ANALYSIS_AUTHORIZATION_TLS_UNVERIFIED", false},
		{503, "OWNER_REQUEST_FAILED", true},
	} {
		st := &mandateMatrixStore{due: now.Add(65 * time.Second)}
		obs := orchestration.ObserveOwner(attemptledger.Response(tc.status, tc.code, "120"), nil, now)
		gateway := failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}}
		start := BatchStart{ID: "start", Mandate: BatchMandate{State: "PENDING"}}
		_, err := (Coordinator{}).issueBatchMandate(t.Context(), st, gateway, start, "proof")
		if err == nil || !st.due.IsZero() && st.due.Before(now.Add(120*time.Second)) || st.due.IsZero() == tc.wait {
			t.Errorf("%s next claim %v, error %v", tc.code, st.due, err)
		}
	}
}
