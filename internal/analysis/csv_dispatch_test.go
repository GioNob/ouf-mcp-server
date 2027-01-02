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

func (g csvDispatch) Dispatch(ctx context.Context, req BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	t := g.t
	if r, ok := g.reply["response"].(orchestration.GatewayResponse); ok {
		return r, "", nil
	}
	if code, ok := g.reply["transient"].(string); ok {
		return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: code}, RetryAfter: "20"}, "", nil
	}
	if req.Operation == TableAssess {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) < 55*time.Second {
			t.Fatal("assessment cut short by worker", deadline)
		}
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

func TestCSVColumnBackoffAfterRestart(t *testing.T) {
	d, _, snap, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	first := now.Add(-time.Hour)
	job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, ClassRef: d.RowClass.ClassRef, Columns: []TableWorkItem{{}}}
	id := uuid.NewString()
	// Legacy checkpoint after many successful polls, without a failure count.
	raw, _ := json.Marshal(csvObject{"stage": BatchStatus, "requestId": id, "attempts": 80, "started": first})
	outage := attemptledger.Response(503, "OWNER_REQUEST_FAILED", "")
	ok := orchestration.GatewayResponse{Status: 200, Body: []byte(`{"state":"RUNNING","requestId":"` + id + `"}`)}
	for i, step := range []struct {
		response orchestration.GatewayResponse
		delay    time.Duration
	}{
		{outage, 5 * time.Second}, {outage, 15 * time.Second}, {outage, time.Minute},
		{outage, 5 * time.Minute}, {outage, 15 * time.Minute}, {ok, 5 * time.Second},
		{outage, 5 * time.Second}, {attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), 120 * time.Second},
	} {
		var state TableWorkState
		if err := json.Unmarshal(raw, &state); err != nil {
			t.Fatal(err)
		}
		job.Columns[0].State, job.Lease = state, now.Add(BatchLease)
		g := csvDispatch{t: t, reply: csvObject{"response": step.response}, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}
		w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
		out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil || len(out) != 1 || out[0].BlockCode != "" {
			t.Fatal(i, out, err)
		}
		got := out[0]
		if delay := got.Due.Sub(now); delay < step.delay || delay > step.delay+step.delay/5 {
			t.Errorf("step %d: delay %v, want %v with jitter", i, delay, step.delay)
		}
		if got.State.Attempts != 81+i || !got.State.Started.Equal(first) {
			t.Fatal("cumulative budget changed", got.State)
		}
		raw, err = json.Marshal(got.State)
		if err != nil {
			t.Fatal(err)
		}
		now = got.Due
	}
}

func TestCSVColumnMandateBackoffAndBudget(t *testing.T) {
	d, _, snap, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	obs := orchestration.ObserveOwner(attemptledger.Response(503, "OWNER_REQUEST_FAILED", ""), nil, now)
	g := failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}}
	w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
	job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, Lease: now.Add(BatchLease),
		Columns: []TableWorkItem{
			{State: TableWorkState{Stage: BatchPublished, Started: now, Attempts: 70}},
			{State: TableWorkState{Stage: BatchPublished, Started: now, Attempts: 4, ConsecutiveFailures: 1}},
		}}
	out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{})
	if err != nil || len(out) != 2 || out[0].State.Attempts != 71 || out[1].State.Attempts != 5 {
		t.Fatal(out, err)
	}
	for i, delay := range []time.Duration{5 * time.Second, 15 * time.Second} {
		if got := out[i].Due.Sub(now); got < delay || got > delay+delay/5 || out[i].State.ConsecutiveFailures != i+1 {
			t.Errorf("column %d: %v", i, out[i])
		}
	}
	job.Columns = job.Columns[:1]
	for _, state := range []TableWorkState{
		{Stage: BatchPublished, Started: now, Attempts: MaxRetryAttempts - 1},
		{Stage: BatchPublished, Started: now.Add(-48 * time.Hour), Attempts: 1},
	} {
		job.Columns[0].State = state
		out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil || len(out) != 1 || out[0].BlockCode != "" || !out[0].Due.Equal(now.Add(15*time.Minute)) {
			t.Fatal("slow retry lost", out, err)
		}
	}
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
	signed, _ = json.Marshal(map[string]any{"tableDiscoveryVersion": 1, "tableMandate": true, "installation": "i", "workload": "w", "issuer": "i", "unitProfileRef": d.Start.CSV.Pin.Unit, "schemaHash": strings.TrimPrefix(d.Start.Profile.SchemaHash, "sha256:"), "scope": []string{"ouf.semantic.discovery", "ouf.managed-source.preview"}})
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
	job.Lease = now.Add(TableAssessmentLease)
	col = TableWorkItem{Ordinal: 0, Name: items[0].Name, State: TableWorkState{Stage: TableAssess, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}}
	profile := job.Start.Profile
	job.Start.Profile.UnitRef = "other"
	if got := run(col, csvObject{"response": attemptledger.Response(400, "ANALYSIS_ARGUMENTS_INVALID", "")}); got.BlockCode == "" {
		t.Error("profile drift")
	}
	job.Start.Profile = profile
	for _, code := range []string{"ANALYSIS_ARGUMENTS_INVALID", "CSV_READER_PROOF_INVALID", "CSV_READER_CONTEXT_MISMATCH", "UNKNOWN"} {
		got := run(col, csvObject{"response": attemptledger.Response(400, code, "")})
		if code == "ANALYSIS_ARGUMENTS_INVALID" || code == "CSV_READER_PROOF_INVALID" {
			if got.BlockCode != "" || got.Disposition.Kind != "OPEN" || got.Disposition.ReasonCode != CSVCandidateRefused || got.State.AssessmentPending || !got.Due.IsZero() || len(got.State.Options) > 0 {
				t.Errorf("%s: block=%s disposition=%s", code, got.BlockCode, got.Disposition.Kind)
			}
		} else if got.BlockCode == "" {
			t.Error(code)
		}
	}
	for _, tc := range attemptledger.Cases {
		t.Run(tc.Code+tc.After, func(t *testing.T) {
			r := attemptledger.Response(tc.Status, tc.Code, tc.After)
			obs := orchestration.ObserveOwner(r, nil, now)
			for _, op := range []orchestration.AttemptOperation{orchestration.Assess, orchestration.Mandate, orchestration.Adopt, orchestration.Propose} {
				d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Clock: func() time.Time { return now }, Result: orchestration.Result{Observation: obs, Problem: r.Problem}})
				wait, uncertain := tc.Wait, op != orchestration.Mandate && tc.Uncertain
				if op == orchestration.Propose {
					if tc.After == "invalid" {
						wait = true
					}
					if tc.Code == "ANALYSIS_AUTHORIZATION_RESPONSE_INVALID" {
						wait, uncertain = true, false
					}
				}
				if (d.Action() == orchestration.Wait) != wait || d.Uncertain() != uncertain {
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
			finishTableReviewFailure(func(d orchestration.Decision) (bool, error) { due = d.Due(); return true, nil }, &TableReviewJob{Effect: TableReviewEffect{Attempts: 1, Started: now}}, ownerDecision(orchestration.Mandate, obs, nil, now), nil, now)
			if due.After(now) != tc.Wait {
				t.Error("review", due)
			}
		})
	}
	assessment := csvObject{"verdict": "FIT", "assessRef": uuid.NewString(), "bindingHash": strings.Repeat("f", 64), "expiresAt": now.Add(time.Hour), "evidence": []any{csvObject{"code": "IDENTITY_TRANSFORM", "ordinal": 0, "details": csvObject{"version": 1}}}, "gaps": []any{}, "reasonCodes": []string{}}
	res = run(col, assessment)
	if res.Disposition.ReasonCode != CSVMeaningLookup || res.Disposition.Preferred.Origin.TermRef != pub.RevisionID {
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
	job.Lease = now.Add(TableAssessmentLease)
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
	reserveErr   error
	reservations int
	attempts     int
	busy         bool
	due          time.Time
	last         orchestration.Decision
	committed    bool
}

func (s *mandateMatrixStore) ReserveBatchMandateReceipt(_ context.Context, job BatchMandateControl) error {
	if job.Fence == "" || job.Attempts < 1 {
		return ErrFenced
	}
	s.reservations++
	return s.reserveErr
}

func (s *mandateMatrixStore) FinishBatchMandateControl(_ context.Context, job BatchMandateControl, d orchestration.Decision) error {
	s.attempts = job.Attempts
	if job.RefundReceipt(d) {
		s.attempts--
	}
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

type csvReceiptGateway struct {
	issueSequence
	reads int
	view  BatchMandateView
	err   error
}

func (g *csvReceiptGateway) ReadStartReceipt(_ context.Context, in BatchMandateIssue) (BatchMandateView, error) {
	g.reads++
	if in.StartProof != "" || in.Ref == "" || in.CommandKey == "" || in.StartBinding == "" || in.AnalysisID != g.view.AnalysisID || in.Generation != g.view.Generation {
		return BatchMandateView{}, ErrConflict
	}
	return g.view, g.err
}

func TestCSVWorkerPendingReceipt(t *testing.T) {
	d, _, _, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	m := d.Start.Mandate
	view := m.BoundView()
	view.MandateBinding = m.Binding
	m.Ref, m.Binding, m.Version, m.State = "", "", 0, "PENDING"
	m.ControlFence, m.CommandKey = uuid.NewString(), uuid.NewString()
	job := BatchMandateControl{AnalysisID: d.Start.ID, Mandate: m, Started: now.Add(-time.Hour), Attempts: 20, Fence: m.ControlFence, ReceiptOnly: true}
	missing := &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}, nil, now)}
	for _, registered := range []bool{false, true} {
		g := &csvReceiptGateway{view: view}
		if !registered {
			g.err = missing
		}
		st := &mandateMatrixStore{}
		w := BatchWorker{Mandates: g, Now: func() time.Time { return now }}
		if err := w.runMandateControl(ctx, st, job); err != nil || len(g.proofs) != 0 || g.reads != 1 || st.committed != registered {
			t.Errorf("registered=%t: issue=%d reads=%d committed=%t err=%v", registered, len(g.proofs), g.reads, st.committed, err)
		}
		if !registered && (st.attempts != job.Attempts-1 || st.last.Action() != orchestration.AwaitProof || st.last.Code() != "HUMAN_PROOF_REQUIRED" || !st.due.Equal(now)) {
			t.Errorf("missing receipt must allow fresh proof immediately: %s %v", st.last.Code(), st.due)
		}
	}
	g := &csvReceiptGateway{view: view}
	st := &mandateMatrixStore{}
	w := BatchWorker{Mandates: g, Now: func() time.Time { return now }}
	obs := orchestration.ObserveOwner(attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), nil, now)
	g.err = &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}
	job.Attempts = 2 // the lookup has already been charged by the claim
	job.Mandate.StartExpiresAtMs = now.Add(time.Second).UnixMilli()
	if err := w.runMandateControl(ctx, st, job); err != nil || g.reads != 1 || st.attempts != 2 || st.last.Action() != orchestration.Wait || st.due.Before(now.Add(120*time.Second)) {
		t.Fatal("transient lookup lost retry budget or owner floor", err, st.last)
	}
	g.err = nil
	g.view.TableDiscoveryVersion = 0
	if err := w.runMandateControl(ctx, st, job); err != nil || g.reads != 2 || st.committed || st.last.Action() != orchestration.Stop || st.attempts != job.Attempts {
		t.Fatal("mismatched receipt", err, st.last)
	}
	old := job
	old.Started = now.Add(-48 * time.Hour)
	g.view = view
	if err := w.runMandateControl(ctx, st, old); err != nil || g.reads != 3 || len(g.proofs) != 0 || !st.committed {
		t.Fatal("late receipt", err, st.last)
	}
}

func TestCSVExpiredStartReconciliation(t *testing.T) {
	d, _, _, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	m := &d.Start.Mandate
	view := m.BoundView()
	view.MandateBinding = m.Binding
	m.Ref, m.Binding, m.Version, m.State = "", "", 0, "PENDING"
	m.CommandKey, m.ControlDue = uuid.NewString(), now.Add(-time.Second)
	m.StartExpiresAtMs = now.UnixMilli()
	missing := &BatchMandateError{ownerDecision(orchestration.MandateReceipt, orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}, nil, now)}
	transient := &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.ObserveOwner(attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), nil, now), nil, now)}
	for _, path := range []string{"worker", "interactive"} {
		for _, tc := range []struct {
			name   string
			err    error
			action orchestration.AttemptAction
		}{{"granted", nil, ""}, {"absent", missing, orchestration.Stop}, {"unavailable", transient, orchestration.Wait}} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				g := &csvReceiptGateway{view: view, err: tc.err}
				st := &mandateMatrixStore{}
				if path == "worker" {
					job, _ := st.ClaimPendingMandate(ctx, d.Start, now, uuid.NewString())
					job.ReceiptOnly = true
					w := BatchWorker{Mandates: g, Now: func() time.Time { return now }}
					if err := w.runMandateControl(ctx, st, job); err != nil {
						t.Fatal(err)
					}
				} else {
					got, err := (Coordinator{}).issueBatchMandate(ctx, st, g, d.Start, "fresh")
					if (err == nil) != (tc.err == nil) || err == nil && got.Mandate.Ref != view.Ref {
						t.Errorf("unexpected interactive result: %v", err)
					}
				}
				if g.reads != 1 || len(g.proofs) != 0 || st.committed != (tc.err == nil) || st.last.Action() != tc.action ||
					tc.action == orchestration.Stop && (!st.due.IsZero() || st.attempts != 2) ||
					tc.action == orchestration.Wait && (st.due.Before(now.Add(120*time.Second)) || st.attempts != 3) {
					t.Fatalf("reads=%d issues=%d committed=%t decision=%v", g.reads, len(g.proofs), st.committed, st.last)
				}
			})
		}
	}
}

func TestCSVLostIssueProbe(t *testing.T) {
	d, _, _, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	m := &d.Start.Mandate
	view := m.BoundView()
	view.MandateBinding = m.Binding
	m.Ref, m.Binding, m.Version, m.State = "", "", 0, "PENDING"
	m.CommandKey, m.ControlFence = uuid.NewString(), uuid.NewString()
	m.StartExpiresAtMs = now.Add(time.Minute).UnixMilli()
	failure := &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.ObserveOwner(attemptledger.Response(503, "MCP_BATCH_GATEWAY_INTERRUPTED", "120"), nil, now), nil, now)}
	for _, point := range []string{"lost reservation", "lost reply", "absent", "granted"} {
		t.Run(point, func(t *testing.T) {
			st := &mandateMatrixStore{}
			g := &csvReceiptGateway{view: view, issueSequence: issueSequence{replies: []error{failure}}}
			if point == "lost reservation" {
				st.reserveErr = ErrFenced
			}
			if point == "lost reply" {
				g.err = failure
			}
			if point == "absent" {
				g.err = &BatchMandateError{ownerDecision(orchestration.MandateReceipt, orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}, nil, now)}
			}
			_, err := (Coordinator{}).issueBatchMandate(ctx, st, g, d.Start, "original")
			if st.reservations != 1 || len(g.proofs) != 1 || g.proofs[0] != "original" {
				t.Fatalf("reservations=%d issues=%d", st.reservations, len(g.proofs))
			}
			switch point {
			case "lost reservation":
				if !errors.Is(err, ErrFenced) || g.reads != 0 || st.last.Valid() || st.committed {
					t.Fatal("unreserved probe", err)
				}
			case "lost reply", "absent":
				want := 2
				if point == "absent" {
					want = 1
				}
				if g.reads != 1 || st.attempts != want || st.last.Action() != orchestration.Wait || st.due.Before(now.Add(120*time.Second)) {
					t.Fatal("lost attempt or reconciliation window", st.attempts, st.last)
				}
			case "granted":
				if err != nil || g.reads != 1 || !st.committed {
					t.Fatal("lost receipt", err)
				}
			}
		})
	}
}

// Model process loss at the external call and at either side of the fenced write.
// The store carries only the durable count and lease across worker instances.
type interruptedReceiptStore struct {
	mandateMatrixStore
	crash   string
	charged int
}

func (s *interruptedReceiptStore) CommitBatchMandate(context.Context, string, BatchMandate, BatchMandateView, time.Time) error {
	return context.Canceled
}

func (s *interruptedReceiptStore) FinishBatchMandateControl(ctx context.Context, job BatchMandateControl, d orchestration.Decision) error {
	if s.crash == "before checkpoint" {
		return context.Canceled
	}
	if min(job.Attempts, MaxRetryAttempts) != s.charged {
		return ErrFenced
	}
	return s.mandateMatrixStore.FinishBatchMandateControl(ctx, job, d)
}

func TestCSVReceiptInterruptedLastSlot(t *testing.T) {
	d, _, _, _, ctx := interactiveCSV(t)
	now := time.Now().UTC()
	m := d.Start.Mandate
	view := m.BoundView()
	m.Ref, m.Binding, m.Version, m.State = "", "", 0, "PENDING"
	m.CommandKey = uuid.NewString()
	for _, point := range []string{"after claim", "in flight", "before checkpoint", "before refund", "before commit", "after checkpoint"} {
		t.Run(point, func(t *testing.T) {
			st := &interruptedReceiptStore{charged: MaxRetryAttempts - 1, crash: point}
			claim := func() BatchMandateControl {
				ordinal := st.charged + 1
				st.charged = min(ordinal, MaxRetryAttempts)
				m.ControlFence = uuid.NewString()
				return BatchMandateControl{AnalysisID: d.Start.ID, Mandate: m, Fence: m.ControlFence, Started: now, ReceiptOnly: true, Attempts: ordinal}
			}
			g := &csvReceiptGateway{view: view, err: &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 503, Code: "OWNER_REQUEST_FAILED"}, nil, now)}}
			job := claim()
			if point != "after claim" {
				switch point {
				case "in flight":
					g.err = context.Canceled
					st.crash = "before checkpoint"
				case "before refund":
					g.err = &BatchMandateError{ownerDecision(orchestration.MandateReceipt, orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}, nil, now)}
					st.crash = "before checkpoint"
				case "before commit":
					g.err = nil
				}
				err := (BatchWorker{Mandates: g, Now: func() time.Time { return now }}).runMandateControl(ctx, st, job)
				if g.reads != 1 || (point == "after checkpoint" && (err != nil || st.last.Action() != orchestration.Wait)) ||
					(point != "after checkpoint" && !errors.Is(err, context.Canceled)) {
					t.Fatalf("last reservation: reads=%d decision=%v err=%v", g.reads, st.last, err)
				}
			}
			if !st.last.Valid() {
				st.crash = ""
				reads := g.reads
				restart := BatchWorker{Mandates: g, Now: func() time.Time { return now.Add(48 * time.Hour) }}
				g.err = &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 503}, nil, restart.now())}
				err := restart.runMandateControl(ctx, st, claim())
				if err != nil || g.reads != reads+1 || st.last.Action() != orchestration.Wait || st.last.Due().Before(restart.now().Add(15*time.Minute)) {
					t.Fatalf("restart lost receipt: reads=%d err=%v", g.reads, err)
				}
			}
		})
	}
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
