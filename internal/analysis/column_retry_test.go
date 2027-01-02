package analysis

import (
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestBatchInvalidCheckpointSkipsOnlyThatColumn(t *testing.T) {
	now := time.Now().UTC()
	c, _, _, _, _ := columnRun(t, 2)
	w := BatchWorker{Manifest: c.Manifest, Service: c.Service, Now: func() time.Time { return now }}
	job := BatchWork{Stage: BatchPublished, Columns: []BatchWorkColumn{{Ordinal: 0, InvalidCheckpoint: true}, {Ordinal: 1, RetryAttempts: 3, RetryStarted: now.Add(-time.Hour)}}}
	out, _, err := w.execute(t.Context(), orchestration.Identity{}, "", job, BatchLimits{})
	if err != nil || len(out) != 2 || out[0].Outcome.Reason != "ANALYSIS_CHECKPOINT_INVALID" || out[1].State != "PENDING" || out[1].RetryAttempts != 3 || !out[1].Due.Equal(now) {
		t.Fatal("wrong split", err, out)
	}
}

func TestClaimRetryBudget(t *testing.T) {
	start := time.Now().UTC()
	now := start
	for n, delay := range []time.Duration{5 * time.Second, 15 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute, 15 * time.Minute} {
		next := NextClaimRetry(now, n+1)
		if next.Sub(now) < delay || next.Sub(now) > delay*6/5 {
			t.Fatal(n, next.Sub(now))
		}
		now = next
	}
	now = start.Add(25 * time.Hour)
	if delay := NextClaimRetry(now, MaxRetryAttempts).Sub(now); delay < 15*time.Minute || delay > 18*time.Minute {
		t.Fatal("database outage ended the wait", delay)
	}
	if !NextRecoveryRetry(now, MaxRetryAttempts).Equal(now.Add(15*time.Minute)) || NextRecoveryRetry(now, MaxRetryAttempts-1).IsZero() {
		t.Fatal("owner read budget")
	}
}

func TestCorrectionRefusalAdvancesPastOneOption(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 2)
	d := s.draft
	grant, _ := DecodeBatchStartBinding(d.Start.Mandate.StartBinding)
	grant.UnitProfileRef = &d.Start.CSV.Pin.Unit
	grant.SchemaHash = strings.TrimPrefix(grant.UnitProfileRef.SchemaHash, "sha256:")
	d.Start.Mandate.StartBinding = signedStart(grant)
	p := newPipeline(d, time.Now())
	d.RowClass.Pipeline = p
	p.Columns[0] = &csvColumnSearch{}
	item := s.items[0]
	p.startColumn(d, item)
	pub := PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	f := p.Journal.Frontier
	f.Options = []csvCatalogOption{{Property: TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}}}
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.semantic.discovery.assess" {
			t.Fatal("unexpected call")
		}
		return orchestration.GatewayResponse{Status: 400, Problem: &orchestration.Problem{Status: 400, Code: "CSV_READER_PROOF_INVALID"}}, nil
	}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		return w.AssessTableTarget(ctx, i, "sum", d, TableWorkItem{Ordinal: 0, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}, o, in)
	}, d)
	if err != nil || f.Checked != 1 || !f.Truncated {
		t.Fatal("correction stopped", err, f.Checked, f.Truncated)
	}
}

func TestColumnProposalRefusal(t *testing.T) {
	for _, tc := range []struct {
		code        string
		status      int
		drift, stop bool
	}{
		{"ANALYSIS_ARGUMENTS_INVALID", 400, false, false},
		{"CSV_READER_PROOF_INVALID", 400, false, false},
		{"wrong reader", 0, false, false},
		{"CSV_READER_CONTEXT_MISMATCH", 400, false, true},
		{"ANALYSIS_ARGUMENTS_INVALID", 403, false, true},
		{"CSV_READER_PROOF_INVALID", 400, true, true},
	} {
		t.Run(tc.code, func(t *testing.T) {
			c, s, i, ctx, b := columnRun(t, 2)
			start := &s.draft.Start
			grant, ok := DecodeBatchStartBinding(start.Mandate.StartBinding)
			if !ok {
				t.Fatal("fixture")
			}
			unit := start.CSV.Pin.Unit
			grant.UnitProfileRef = &unit
			grant.SchemaHash = strings.TrimPrefix(unit.SchemaHash, "sha256:")
			if tc.drift {
				grant.SchemaHash = Digest("different")
			}
			start.Mandate.StartBinding = signedStart(grant)
			pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: start.CSV.Pin.Catalog.PublicationSetID}
			b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.CapabilityID == "ouf.semantic.search.batch" {
					var q columnRequest
					if json.Unmarshal(r.Arguments, &q) != nil {
						t.Error("query")
					}
					var rows []columnResult
					for n, in := range q.Intents {
						h := columnHit{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: "1", Path: []string{pub.SemanticID}, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL"}, Reader: textReader}
						if n == 0 && tc.status == 0 {
							h.Reader = integerReader
						}
						rows = append(rows, columnResult{ID: in.ID, State: "PROPOSALS", Complete: true, Hits: []columnHit{h}})
					}
					return columnReply(q, rows), nil
				}
				var in TableAssessInput
				if json.Unmarshal(r.Arguments, &in) != nil {
					t.Error("assessment")
				}
				if in.Target.Ordinal == 0 {
					if tc.status == 0 {
						t.Error("unproved reader dispatched")
					}
					return orchestration.GatewayResponse{Status: tc.status, Problem: &orchestration.Problem{Status: tc.status, Code: tc.code}}, nil
				}
				return liveResponse(liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})), nil
			}
			if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
				t.Fatal(err)
			}
			p := restartPipeline(t, s.draft.RowClass.Pipeline)
			if tc.stop {
				if p.Retry.Stop == "" || p.Columns[0].Batch.Checked != 0 {
					t.Fatal("lost refusal")
				}
				return
			}
			bad, good := p.Columns[0], p.Columns[1]
			if p.Retry.Stop != "" || p.Pending() || !bad.Truncated || bad.Batch.Checked != 1 || len(bad.Fits) != 0 || len(good.Fits) != 1 || good.Truncated || s.items[1].Disposition.ReasonCode != CSVMeaningRequired {
				t.Fatal("refusal leaked", p.Retry.Stop, p.Pending(), bad.Batch.Checked, len(good.Fits))
			}
		})
	}
}

func TestColumnMeaningWaitRestart(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 3)
	calls := 0
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		var q columnRequest
		if r.CapabilityID != "ouf.semantic.search.batch" || json.Unmarshal(r.Arguments, &q) != nil {
			t.Fatal("unexpected fallback")
		}
		switch calls {
		case 1:
			return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "INDEX_BUILDING"}, RetryAfter: "172800"}, nil
		case 2:
			return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
		case 3:
			return orchestration.GatewayResponse{Status: 500, Problem: &orchestration.Problem{Status: 500}}, nil
		case 4:
			return orchestration.GatewayResponse{Status: 429, Problem: &orchestration.Problem{Status: 429, RetryAfter: "1800"}}, nil
		}
		if calls == 6 && len(q.Intents) != 1 || calls > 6 {
			t.Fatal("repeated complete results")
		}
		var rows []columnResult
		for n, in := range q.Intents {
			row := columnResult{ID: in.ID, Complete: true, State: "NONE", Hits: []columnHit{}}
			if calls == 5 && n == 1 {
				row.Complete = false
				row.State = "INCOMPLETE"
			}
			rows = append(rows, row)
		}
		return columnReply(q, rows), nil
	}
	for n, wait := range []time.Duration{48 * time.Hour, 15 * time.Second, time.Minute, 1800 * time.Second, 0} {
		before := time.Now()
		changed, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft)
		if err != nil || !changed {
			t.Fatal(n, err)
		}
		p := restartPipeline(t, s.draft.RowClass.Pipeline)
		s.draft.RowClass.Pipeline = p
		want := n + 1
		if wait == 0 {
			// The divided batch finishes without another wait.
			want = 6
		}
		if calls != want || p.Retry.Stop != "" || p.Pending() != (wait != 0) {
			t.Fatal(n, calls, p.Retry.Stop)
		}
		if wait > 0 {
			if p.Retry.Due.Before(before.Add(wait)) {
				t.Fatal(n, "short retry", p.Retry.Due.Sub(before))
			}
			if changed, err = c.AdvanceCSVSearch(ctx, i, "sum", s.draft); changed || err != nil || calls != n+1 {
				t.Fatal("early dispatch")
			}
			p.Retry.Due = time.Time{}
		}
	}
	for _, item := range s.items {
		if item.Disposition.Kind != "OPEN" || item.Disposition.ReasonCode != "NO_FIT_CANDIDATE" || item.Disposition.Preferred != nil {
			t.Fatal("empty result")
		}
	}
	if changed, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil || changed || calls != 6 {
		t.Fatal("fallback after NONE")
	}
}

func TestColumnMeaningLongPauseAndRevocation(t *testing.T) {
	p := &CSVPipeline{Stage: 4}
	now := time.Now()
	for n := range 160 {
		p.columnFailures(now, []error{ErrUnavailable})
		p = restartPipeline(t, p)
		if p.Retry.Attempts != n+1 || p.Retry.Stop != "" || !p.Retry.Due.After(now) {
			t.Fatal(n)
		}
		now = p.Retry.Due
	}
	p.columnFailures(now, []error{orchestration.ErrUnauthorized})
	if p.Retry.Stop == "" {
		t.Fatal("revocation ignored")
	}
}

func TestColumnMeaningPublicationChange(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 3)
	i.Scopes = append(i.Scopes, csvRead, csvOpen)
	s.draft.Start.Authority = BatchAuthorityBinding(i)
	next := s.draft.Start.CSV.Pin
	next.Version++
	next.Catalog.PublicationSetID = uuid.NewString()
	next.Generation = "urn:test:next"
	next.Catalog.Hash = "sha256:" + Digest(next.Generation)
	next.Catalog.Version = "next"
	batches := 0
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.RowOperation {
		case orchestration.RowPin:
			return liveResponse(next), nil
		case 0:
			if r.CapabilityID != csvRead {
				break
			}
			return liveResponse(csvObject{"sourceId": next.SourceID, "onboardingVersionId": next.PracticeRef, "profileHash": next.ProfileHash, "version": 2, "lockVersion": 2, "revision": 0, "state": "DRAFT", "next": csvObject{"action": "WAIT", "contract": "ouf.next-step.v1"}}), nil
		}
		batches++
		return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: TableAssessBindingStale}}, nil
	}
	if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
		t.Fatal(err)
	}
	p := restartPipeline(t, s.draft.RowClass.Pipeline)
	if !p.Journal.CatalogChanged || p.Retry.Stop != "" {
		t.Fatal("missing refresh", p.Retry.Stop)
	}
	p.Retry.Due = time.Time{}
	s.draft.RowClass.Pipeline = p
	changed, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft)
	if !changed || err != nil || batches != 1 || s.draft.Start.CSV.Pin.Catalog != next.Catalog || s.draft.RowClass.Pipeline != nil || s.draft.Start.CSV.ColumnMeaningRule != columnRule {
		t.Fatal("catalog restart", changed, err, batches, p.Retry.Stop)
	}
}

// Seen live: the receipt expired while the practice was stopped. The same
// question finds the same expired receipt, and the catalog had not changed.
func TestAnExpiredProofIsAskedAgain(t *testing.T) {
	for _, forever := range []bool{false, true} {
		c, s, i, ctx, b := columnRun(t, 2)
		i.Scopes = append(i.Scopes, csvRead, csvOpen)
		s.draft.Start.Authority = BatchAuthorityBinding(i)
		root, pub := s.draft.RowClass.ClassRef, PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
		first := int64(0)
		var mutex sync.Mutex
		b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation == orchestration.RowPin {
				return liveResponse(s.draft.Start.CSV.Pin), nil
			}
			if r.CapabilityID == "ouf.semantic.search.batch" {
				var q columnRequest
				if json.Unmarshal(r.Arguments, &q) != nil {
					t.Error("wrong query")
				}
				var rows []columnResult
				for _, in := range q.Intents {
					rows = append(rows, columnResult{ID: in.ID, Complete: true, State: "PROPOSALS", Hits: []columnHit{{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Path: []string{pub.SemanticID}, Score: 100, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL"}, Reader: textReader}}})
				}
				return columnReply(q, rows), nil
			}
			var in TableAssessInput
			if json.Unmarshal(r.Arguments, &in) != nil {
				t.Error("unexpected", r.CapabilityID)
			}
			mutex.Lock()
			defer mutex.Unlock()
			if first == 0 {
				first = in.ExpectedRevision
			}
			if in.Target.Ordinal == 1 && (forever || in.ExpectedRevision == first) {
				return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: TableAssessBindingStale}}, nil
			}
			return liveResponse(liveAssessment(root, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})), nil
		}
		for range 40 {
			if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
				t.Fatal(err)
			}
			p := restartPipeline(t, s.draft.RowClass.Pipeline)
			s.draft.RowClass.Pipeline = p
			if p.Retry.Stop != "" {
				t.Fatal("stopped", p.Retry.Stop)
			}
			if !p.Pending() {
				break
			}
			p.Retry.Due = time.Time{}
		}
		p := s.draft.RowClass.Pipeline
		// An owner that never proves this proposal cannot hold the others.
		want := 1
		if forever {
			want = 0
		}
		if p.Pending() || len(p.Columns[0].Fits) != 1 || len(p.Columns[1].Fits) != want || p.Columns[1].Truncated != forever {
			t.Fatal(forever, p.Pending(), len(p.Columns[0].Fits), len(p.Columns[1].Fits), p.Columns[1].Truncated)
		}
	}
}

func TestColumnMeaningLostAssessment(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 3)
	pub := PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	var previous orchestration.GatewayRequest
	var attempt uuid.UUID
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID == "ouf.semantic.search.batch" {
			var q columnRequest
			_ = json.Unmarshal(r.Arguments, &q)
			rows := make([]columnResult, len(q.Intents))
			for n, in := range q.Intents {
				rows[n] = columnResult{ID: in.ID, State: "NONE", Complete: true, Hits: []columnHit{}}
			}
			rows[0].State = "PROPOSALS"
			rows[0].Hits = []columnHit{{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Path: []string{pub.SemanticID}, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL"}, Reader: textReader}}
			return columnReply(q, rows), nil
		}
		if previous.IdempotencyKey == "" {
			previous = r
			attempt, _ = uuid.Parse(r.AttemptID)
			return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
		}
		if r.IdempotencyKey != previous.IdempotencyKey || r.RequestHash != previous.RequestHash {
			t.Error("new logical command")
		}
		return liveResponse(liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})), nil
	}
	if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
		t.Fatal(err)
	}
	p := restartPipeline(t, s.draft.RowClass.Pipeline)
	if attempt == uuid.Nil || p.Retry.Stop != "" || !p.Pending() || p.Columns[0].Batch.Checked != 0 {
		t.Fatal("uncertain assessment", p.Retry.Stop)
	}
	// Maintenance has reconciled the lost delivery. The ledger has no body.
	a := b.Attempt(attempt)
	a.AttemptState = "SUCCEEDED"
	a.Observation.Due = time.Time{}
	p.Retry.Due = time.Time{}
	s.draft.RowClass.Pipeline = p
	if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil || p.Pending() || len(p.Columns[0].Fits) != 1 || p.Journal.CatalogReads != 1 {
		t.Fatal("resume", err, p.Retry.Stop)
	}
	if s.items[0].Disposition.ReasonCode != CSVMeaningRequired {
		t.Fatal("single fit requires confirmation")
	}
}

// A failed check of our own says nothing about the person's file. The practice
// goes on, and only the column of that answer is left without proposals.
func TestASearchRefusedByOurOwnCheckNeverStopsThePractice(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 1)
	calls := 0
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		var q columnRequest
		if json.Unmarshal(r.Arguments, &q) != nil {
			t.Fatal("wrong query")
		}
		return columnReply(q, []columnResult{{ID: "another", Complete: true, State: "NONE", Hits: []columnHit{}}}), nil
	}
	if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
		t.Fatal(err)
	}
	p := restartPipeline(t, s.draft.RowClass.Pipeline)
	if calls > 6 || p.Retry.Stop != "" || p.Pending() || !p.Columns[0].Truncated || len(p.Columns[0].Fits) != 0 {
		t.Fatal(calls, p.Retry.Stop, p.Pending())
	}
}

// The Gateway refuses an answer as a whole. Only the column that breaks it pays.
func TestAnswerRefusedByTheGatewayIsAskedInSmallerGroups(t *testing.T) {
	for _, problem := range []*orchestration.Problem{{Status: 502, Code: "SEM_BATCH_RESPONSE_INVALID"}, {Status: 422, Code: "SEM_BATCH_RESULT_TOO_LARGE"}, {Status: 422, Code: "SEM_BATCH_REQUEST_TOO_LARGE"}, {Status: 422, Code: "SEM_BATCH_REQUEST_FAILED"}, {Status: 400, Code: "SEM_BATCH_REQUEST_FAILED"}} {
		t.Run(problem.Code, func(t *testing.T) { checkColumnRefusal(t, problem) })
	}
}
func checkColumnRefusal(t *testing.T, problem *orchestration.Problem) {
	c, s, i, ctx, b := columnRun(t, 5)
	calls := 0
	bad := ""
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		var q columnRequest
		if json.Unmarshal(r.Arguments, &q) != nil {
			t.Fatal("wrong query")
		}
		if bad == "" {
			bad = q.Intents[3].ID
		}
		var rows []columnResult
		for _, in := range q.Intents {
			if in.ID == bad {
				return orchestration.GatewayResponse{Status: problem.Status, Problem: problem}, nil
			}
			rows = append(rows, columnResult{ID: in.ID, Complete: true, State: "NONE", Hits: []columnHit{}})
		}
		return columnReply(q, rows), nil
	}
	for n := 0; n < 10 && (s.draft.RowClass.Pipeline == nil || s.draft.RowClass.Pipeline.Pending()); n++ {
		if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
			t.Fatal(err)
		}
		p := restartPipeline(t, s.draft.RowClass.Pipeline)
		if p.Pending() && time.Until(p.Retry.Due) > time.Second {
			t.Fatal("a refusal that never changes is not a wait", time.Until(p.Retry.Due))
		}
		s.draft.RowClass.Pipeline = p
	}
	p := s.draft.RowClass.Pipeline
	if p.Pending() || p.Retry.Stop != "" || calls > 8 {
		t.Fatal(p.Pending(), p.Retry.Stop, calls)
	}
	for n, col := range p.Columns {
		if col.Truncated != (n == 3) {
			t.Fatal("wrong column", n)
		}
	}
}

// Seen live: one path came back to the class it had started from, its terms
// were not acceptable, and the whole practice stopped asking for a person.
func TestOneUnreadableProofLosesOnlyItsProposal(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 2)
	root := s.draft.RowClass.ClassRef
	pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID == "ouf.semantic.search.batch" {
			var q columnRequest
			if json.Unmarshal(r.Arguments, &q) != nil {
				t.Fatal("wrong query")
			}
			var rows []columnResult
			for _, in := range q.Intents {
				row := columnResult{ID: in.ID, Complete: true, State: "PROPOSALS"}
				for k, relation := range []string{"urn:test:back", "urn:test:good"} {
					row.Hits = append(row.Hits, columnHit{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Path: []string{relation, pub.SemanticID}, Score: 100 - k, Label: "Proposta", Reasons: []string{"LINK_LABEL"}, Reader: textReader})
				}
				rows = append(rows, row)
			}
			return columnReply(q, rows), nil
		}
		var in TableAssessInput
		if json.Unmarshal(r.Arguments, &in) != nil {
			t.Fatal("wrong assessment")
		}
		node := "urn:test:node"
		if in.Target.Path[0] == "urn:test:back" {
			node = root
		}
		a := liveAssessment(root, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})
		hop := liveAssessment(node, in.Target.Path[0], nil)
		hop.Terms[1].Role, hop.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], hop.Terms[1], hop.Terms[0], a.Terms[1]}
		return liveResponse(a), nil
	}
	for range 6 {
		if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
			t.Fatal(err)
		}
		s.draft.RowClass.Pipeline = restartPipeline(t, s.draft.RowClass.Pipeline)
	}
	p := s.draft.RowClass.Pipeline
	if p.Retry.Stop != "" || p.Pending() {
		t.Fatal("stopped", p.Retry.Stop)
	}
	for n, column := range p.Columns {
		// The card says that the search is not complete.
		if len(column.Fits) != 1 || column.Fits[0].Candidate.Path[0] != "urn:test:good" || !column.Truncated {
			t.Fatal("proposals", n, len(column.Fits), column.Truncated)
		}
	}
}
