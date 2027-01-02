package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func columnProposal(pub PublishedMatch) columnHit {
	return columnHit{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Path: []string{pub.SemanticID}, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL"}, Reader: textReader}
}

func finishColumns(ctx context.Context, t *testing.T, c Coordinator, s pipelineStore, i orchestration.Identity, check func(*CSVPipeline)) {
	t.Helper()
	for range 40 {
		if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
			t.Fatal(err)
		}
		p := restartPipeline(t, s.draft.RowClass.Pipeline)
		check(p)
		p.Retry.Due = time.Time{}
		s.draft.RowClass.Pipeline = p
		if !p.Pending() {
			return
		}
	}
	t.Fatal("search did not finish")
}

// A bounded search is a final answer. It never holds back its siblings.
func TestColumnMeaningIncomplete(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 10)
	pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	const partial, empty, shared = 1, 2, 9
	asked := map[string]int{}
	var order []string
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.semantic.search.batch" {
			return liveResponse(liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})), nil
		}
		var q columnRequest
		_ = json.Unmarshal(r.Arguments, &q)
		var rows []columnResult
		for _, in := range q.Intents {
			if asked[in.ID] == 0 {
				order = append(order, in.ID)
			}
			n := slices.Index(order, in.ID)
			asked[in.ID]++
			row := columnResult{ID: in.ID, Complete: true, State: "PROPOSALS", Hits: []columnHit{columnProposal(pub)}}
			switch {
			case n == partial, n == shared && len(q.Intents) > 1:
				row.Complete, row.State = false, "INCOMPLETE"
			case n == empty:
				row.Complete, row.State, row.Hits = false, "INCOMPLETE", []columnHit{}
			}
			rows = append(rows, row)
		}
		return columnReply(q, rows), nil
	}
	finishColumns(ctx, t, c, s, i, func(p *CSVPipeline) {
		if p.Retry.Attempts != 0 || p.Retry.Stop != "" || time.Now().Before(p.Retry.Due) {
			t.Fatal("waited for a final answer", p.Retry)
		}
	})
	p := s.draft.RowClass.Pipeline
	for n, item := range s.items {
		want := 1
		if n == partial || n == empty || n == shared {
			want = 2
		}
		v := item.Disposition
		if asked[order[n]] != want {
			t.Fatal("repeated question", n, asked[order[n]])
		}
		if n == empty && (v.Kind != "OPEN" || v.ReasonCode != CSVSearchIncomplete || v.Reason != "Ricerca incompleta") || n != empty && v.ReasonCode != CSVMeaningRequired {
			t.Fatal("lost proposals", n, v)
		}
		choices, complete, err := s.draft.meaningChoices(item, false, nil)
		if err != nil || complete != (n != partial && n != empty) || n != empty && len(choices) != 1 || p.Columns[n].Truncated == complete {
			t.Fatal("wrong completeness", n, complete, err)
		}
	}
}

// Only five proposals travel. The person must know that others exist.
func TestColumnMeaningMoreProposals(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 3)
	pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	calls := 0
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.semantic.search.batch" {
			var in TableAssessInput
			_ = json.Unmarshal(r.Arguments, &in)
			a := liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})
			hop := liveAssessment("urn:test:node", in.Target.Path[0], nil)
			hop.Terms[1].Role, hop.Terms[0].Role = "LINK", "RANGE_CLASS"
			a.Terms = []CSVTerm{a.Terms[0], hop.Terms[1], hop.Terms[0], a.Terms[1]}
			return liveResponse(a), nil
		}
		calls++
		var q columnRequest
		_ = json.Unmarshal(r.Arguments, &q)
		rows := make([]columnResult, len(q.Intents))
		for n, in := range q.Intents {
			rows[n] = columnResult{ID: in.ID, State: "PROPOSALS", Complete: true, More: n == 1}
			for k := range 5 {
				h := columnProposal(pub)
				h.Path, h.Score = []string{fmt.Sprintf("urn:test:r%d", k), pub.SemanticID}, 100-k
				rows[n].Hits = append(rows[n].Hits, h)
			}
		}
		return columnReply(q, rows), nil
	}
	finishColumns(ctx, t, c, s, i, func(*CSVPipeline) {})
	for n, item := range s.items {
		if _, complete, err := s.draft.meaningChoices(item, false, nil); err != nil || complete != (n != 1) || item.Disposition.ReasonCode != CSVMeaningRequired {
			t.Fatal("hidden proposals", n, complete, err)
		}
	}
	if calls != 1 {
		t.Fatal("repeated question", calls)
	}
}

// The owner admits one assessment at a time and refuses its siblings.
func TestColumnMeaningBusyOwner(t *testing.T) {
	for _, delay := range []string{"", "7"} {
		t.Run("retry-after "+delay, func(t *testing.T) {
			c, s, i, ctx, b := columnRun(t, 3)
			pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: s.draft.Start.CSV.Pin.Catalog.PublicationSetID}
			var busy atomic.Bool
			var refused atomic.Int32
			var waits sync.Map
			var wave sync.WaitGroup
			wave.Add(3)
			var started atomic.Int32
			b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.CapabilityID == "ouf.semantic.search.batch" {
					var q columnRequest
					_ = json.Unmarshal(r.Arguments, &q)
					rows := make([]columnResult, len(q.Intents))
					for n, in := range q.Intents {
						rows[n] = columnResult{ID: in.ID, State: "PROPOSALS", Complete: true}
						for k := range 5 {
							h := columnProposal(pub)
							h.Path, h.Score = []string{fmt.Sprintf("urn:test:r%d", k), pub.SemanticID}, 100-k
							rows[n].Hits = append(rows[n].Hits, h)
						}
					}
					return columnReply(q, rows), nil
				}
				if !busy.CompareAndSwap(false, true) {
					refused.Add(1)
					waits.Store(r.AttemptID, true)
					if started.Add(1) <= 3 {
						wave.Done()
					}
					return orchestration.GatewayResponse{Status: 503, RetryAfter: delay, Problem: &orchestration.Problem{Status: 503, RetryAfter: delay}}, nil
				}
				defer busy.Store(false)
				if started.Add(1) <= 3 {
					wave.Done()
					wave.Wait()
				} else {
					time.Sleep(5 * time.Millisecond)
				}
				var in TableAssessInput
				_ = json.Unmarshal(r.Arguments, &in)
				a := liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})
				hop := liveAssessment("urn:test:node", in.Target.Path[0], nil)
				hop.Terms[1].Role, hop.Terms[0].Role = "LINK", "RANGE_CLASS"
				a.Terms = []CSVTerm{a.Terms[0], hop.Terms[1], hop.Terms[0], a.Terms[1]}
				return liveResponse(a), nil
			}
			var waited time.Duration
			finishColumns(ctx, t, c, s, i, func(p *CSVPipeline) {
				if p.Retry.Attempts != 0 || p.Retry.Stop != "" {
					t.Fatal("progress counted as an outage", p.Retry)
				}
				if left := time.Until(p.Retry.Due); left > 0 {
					first := waited == 0
					waited += left
					if first && delay != "" && left < 6*time.Second {
						t.Fatal("ignored the owner's delay", left)
					}
				}
				// Maintenance closes the refused admissions one turn later.
				waits.Range(func(id, seen any) bool {
					a := b.Attempt(uuid.MustParse(id.(string)))
					a.Observation.Due = time.Now().Add(-time.Second)
					if seen == true {
						waits.Store(id, false)
					} else if a.AttemptState == "RUNNING" {
						a.AttemptState = "UNKNOWN"
					}
					return true
				})
			})
			if refused.Load() != 2 || waited == 0 || waited > 30*time.Second {
				t.Fatal("long search", refused.Load(), waited)
			}
			t.Log("total wait", waited)
			for n, col := range s.draft.RowClass.Pipeline.Columns {
				if len(col.Fits) != 5 {
					t.Fatal("lost offer", n, len(col.Fits))
				}
			}
		})
	}
}

// Every round serves one column, whatever the owner did before.
func TestColumnMeaningProgressKeepsShortWait(t *testing.T) {
	p := &CSVPipeline{Stage: 4}
	now := time.Now()
	for range 12 {
		if !p.columnFailures(now, []error{ErrUnavailable, nil, ErrUnavailable}) || p.Retry.Attempts != 0 || p.Retry.Due.Sub(now) > 10*time.Second {
			t.Fatal("growing wait", p.Retry)
		}
		p = restartPipeline(t, p)
		now = p.Retry.Due
	}
	for n := range 3 {
		p.columnFailures(now, []error{ErrUnavailable, ErrUnavailable})
		if p.Retry.Attempts != n+1 {
			t.Fatal("outage not counted")
		}
	}
}

func TestColumnMixedWait(t *testing.T) {
	p := &CSVPipeline{Stage: 4}
	now := time.Now()
	due := now.Add(48 * time.Hour)
	obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Status: 503, RetryAfter: "172800"}, nil, now)
	d := ownerDecision(orchestration.ColumnSearch, obs, nil, now)
	p.columnFailures(now, []error{nil, &BatchMandateError{d}}, 0, 1)
	p = restartPipeline(t, p)
	if !p.Retry.Waiting() || p.Retry.Attempts != 0 || p.Retry.Due.Before(due) {
		t.Fatalf("mixed wait lost %+v", p.Retry)
	}
	p.columnFailures(due, []error{nil}, 2)
	if !p.Retry.WaitSince.Equal(now) {
		t.Fatal("unrelated progress closed the wait")
	}
	p.columnFailures(due, []error{nil}, 1)
	if p.Retry.Waiting() {
		t.Fatal("outage after success")
	}
}

func TestColumnSemanticPermission(t *testing.T) {
	c, s, i, ctx, b := columnRun(t, 3)
	const code = "SEM_READ_RECEIPT_OR_POLICY_DENIED"
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		return semanticProblem(403, code), nil
	}
	if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
		t.Fatal(err)
	}
	r := s.draft.RowClass
	if r.Pipeline.Retry.Stop != code || !r.ReopenRights(time.Now(), s.draft.Start) || r.Pipeline.Retry.Stop != "" {
		t.Fatal("permission lost", r.Pipeline.Retry.Stop)
	}
}

func TestColumnDenialKeepsSiblingWait(t *testing.T) {
	now := time.Now()
	obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Status: 503, RetryAfter: "3600"}, nil, now)
	wait := &BatchMandateError{ownerDecision(orchestration.ColumnSearch, obs, nil, now)}
	denied := &orchestration.AuthorizationDeniedError{Owner: true, ReasonCode: "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED"}
	row := TableRowClass{Pipeline: &CSVPipeline{Stage: 4}}
	p := row.Pipeline
	p.columnFailures(now, []error{denied, wait}, 0, 1)
	if !row.ReopenRights(now, BatchStart{}) || p.Retry.Due.Before(now.Add(time.Hour)) || !p.Retry.Waiting() {
		t.Fatal("sibling wait lost on rights change", p.Retry)
	}
}
