package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

type evidenceTx struct {
	pgx.Tx
	phase   string
	ordinal int
	state   analysis.TableWorkState
}

func (tx evidenceTx) QueryRow(context.Context, string, ...any) pgx.Row { return tx }
func (tx evidenceTx) Scan(v ...any) error {
	*v[0].(*string) = tx.phase
	*v[1].(*[]int) = []int{tx.ordinal}
	*v[2].(*time.Time) = time.Now().Add(time.Minute)
	*v[3].(*string) = "urn:row"
	return nil
}

type evidenceRows struct {
	pgx.Rows
	tx   evidenceTx
	done bool
}

func (tx evidenceTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &evidenceRows{tx: tx}, nil
}
func (r *evidenceRows) Next() bool {
	if r.done {
		return false
	}
	r.done = true
	return true
}
func (r *evidenceRows) Close()     {}
func (r *evidenceRows) Err() error { return nil }
func (r *evidenceRows) Scan(v ...any) error {
	*v[0].(*int) = r.tx.ordinal
	*v[1].(*analysis.TableWorkState) = r.tx.state
	return nil
}
func TestCSVDispatchEvidence(t *testing.T) {
	for _, op := range []string{analysis.TableRowClasses, analysis.TableAssess, analysis.BatchTool, "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates"} {
		t.Run(op, func(t *testing.T) {
			q := analysis.BatchEvidenceRequest{TableDiscoveryVersion: 1, AnalysisID: strings.Repeat("a", 64), Operation: op, ArgumentsHash: strings.Repeat("b", 64)}
			tx := evidenceTx{phase: "DISCOVERY", state: analysis.TableWorkState{Stage: analysis.BatchStageForOperation(op)}}
			if op == analysis.TableRowClasses {
				tx.phase = "ROW_CLASSES"
				tx.ordinal = -1
			}
			if tx.state.Stage == analysis.BatchStatus || tx.state.Stage == analysis.BatchCandidates {
				q.RequestID = "10000000-0000-4000-8000-000000000106"
				tx.state.RequestID = q.RequestID
				tx.state.DiscoveryBinding = "signed"
				tx.state.RequestHash = strings.Repeat("a", 64)
			}
			get := func() string {
				p, err := tableDispatchEvidence(t.Context(), tx, q, analysis.BatchEvidence{}, time.Now())
				if err != nil || !p.Bound || !analysis.ValidBatchHash(p.WorkRef) {
					t.Fatal("missing bound workRef", err)
				}
				return p.WorkRef
			}
			first := get()
			op, hash := q.Operation, q.ArgumentsHash
			if q.RequestID != "" {
				op, hash = "semantic.discovery.request", tx.state.RequestHash
			}
			if first != analysis.Digest([]string{q.AnalysisID, op, hash}) {
				t.Fatal("Gateway work identity mismatch")
			}
			q.AttemptID = "another"
			if get() != first {
				t.Fatal("unstable")
			}
			q.ArgumentsHash = strings.Repeat("d", 64)
			if q.RequestID != "" {
				tx.state.RequestHash = q.ArgumentsHash
			}
			if get() == first {
				t.Fatal("unbound hash")
			}
		})
	}
}
