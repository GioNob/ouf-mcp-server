package analysis

import (
	"context"
	"encoding/json"
	"slices"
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
		choices, complete, err := s.draft.meaningChoices(item, false)
		if err != nil || complete != (n != partial && n != empty) || n != empty && len(choices) != 1 || p.Columns[n].Truncated == complete {
			t.Fatal("wrong completeness", n, complete, err)
		}
	}
}
