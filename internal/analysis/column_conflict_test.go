package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The search is refused as if the catalog had moved, but it had not. It is
// asked again with growing pauses and ends as soon as the owner answers.
func TestColumnSearchConflictOnTheSameCatalog(t *testing.T) {
	for name, refusal := range map[string]orchestration.Problem{
		"conflict": {Status: 409, Code: TableAssessBindingStale},
		"gateway":  {Status: 409, Code: "SEM_BATCH_REQUEST_FAILED"},
		"untyped":  {Status: 409},
		"missing":  {Status: 404, Code: "SEMANTIC_REFERENCE_NOT_FOUND"},
	} {
		for _, refused := range []int{1, 4} {
			c, s, i, ctx, b := columnRun(t, 3)
			i.Scopes = append(i.Scopes, csvRead, csvOpen)
			s.draft.Start.Authority = BatchAuthorityBinding(i)
			searches, pins := 0, 0
			b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.RowOperation == orchestration.RowPin {
					pins++
					return liveResponse(s.draft.Start.CSV.Pin), nil
				}
				if searches++; searches <= refused {
					p := refusal
					return orchestration.GatewayResponse{Status: p.Status, Problem: &p}, nil
				}
				var q columnRequest
				if json.Unmarshal(r.Arguments, &q) != nil {
					t.Fatal("unexpected request", r.CapabilityID)
				}
				var rows []columnResult
				for _, in := range q.Intents {
					rows = append(rows, columnResult{ID: in.ID, Complete: true, State: "NONE", Hits: []columnHit{}})
				}
				return columnReply(q, rows), nil
			}
			var last time.Duration
			for round := 0; s.draft.RowClass.Pipeline.Pending() || round == 0; round++ {
				if round > refused {
					t.Fatal(name, "still searching after", round, "rounds and", searches, "searches")
				}
				before := time.Now()
				if _, err := c.AdvanceCSVSearch(ctx, i, "sum", s.draft); err != nil {
					t.Fatal(name, err)
				}
				p := restartPipeline(t, s.draft.RowClass.Pipeline)
				if p.Retry.Stop != "" {
					t.Fatal(name, p.Retry.Stop)
				}
				if p.Pending() {
					pause := p.Retry.Due.Sub(before)
					if pause < last || pause <= 0 {
						t.Fatal(name, "pause does not grow", last, pause)
					}
					last = pause.Truncate(time.Second)
				}
				p.Retry.Due = time.Time{}
				s.draft.RowClass.Pipeline = p
			}
			if searches != refused+1 || pins != refused {
				t.Error(name, "searches", searches, "pins", pins)
			}
		}
	}
}
