package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

type fault255 struct {
	BatchMandateGateway
	response orchestration.GatewayResponse
	err      error
}

func (g fault255) Dispatch(context.Context, BatchMandateDispatch, int64) (orchestration.GatewayResponse, string, error) {
	return g.response, "", g.err
}
func faults255() map[string]fault255 {
	faults := map[string]fault255{"network": {err: syscall.EHOSTUNREACH}, "iam": {err: &orchestration.AuthorityUnavailable{RetryAfter: "invalid"}}, "policy": {err: fmt.Errorf("cache: %w", authorization.ErrPolicyUnavailable)}}
	for status := 408; status <= 599; status++ {
		if status < 500 && status != 408 && status != 425 && status != 429 {
			continue
		}
		for _, delay := range []string{"", "invalid", "120"} {
			faults[fmt.Sprint(status, delay)] = fault255{response: orchestration.GatewayResponse{Status: status, RetryAfter: delay, Problem: &orchestration.Problem{Status: status, Code: "OWNER_REQUEST_FAILED"}}}
		}
	}
	return faults
}

type unavailable255 struct{ err error }

func (a unavailable255) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{}, a.err
}

func (f fault255) service(b *tableAdoptionBridge, store orchestration.AdmissionPort) *orchestration.Service {
	b.Ledger = attemptledger.Ledger{}
	b.execute = func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) { return f.response, f.err }
	service := &orchestration.Service{Auth: b, Admission: store, Gateway: b, FingerprintKey: make([]byte, 32)}
	if f.err != nil && !errors.Is(f.err, syscall.EHOSTUNREACH) {
		service.Auth = unavailable255{f.err}
	}
	return service
}

func TestTransient255d(t *testing.T) {
	v := owner255(t)
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvOpen, csvRead, csvReview, "ouf.semantic.consultation.read", "ouf.semantic.search")
	sum, _ := snap.Checksum()
	pin := d.Start.CSV.Pin
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "test"}}
	now := time.Now()
	pub := items[0].Disposition.Publication
	faults := faults255()
	for _, route := range []struct {
		name string
		op   orchestration.AttemptOperation
	}{
		{"OPEN", orchestration.OpenCSV},
		{"UNIT", orchestration.ReadOwner},
		{"PIN", orchestration.ReadOwner},
		{"SOURCE_CHAT", orchestration.ReadOwner},
		{"SUMMARY_CSV", orchestration.ReadOwner},
		{"REVISION", orchestration.ReadOwner},
		{"RECONCILE", orchestration.ReadOwner},
		{"PROPOSE", orchestration.Propose},
		{"interactive-assess", orchestration.ReadOwner},
		{"ASSESS", orchestration.Assess},
		{"semantic.get", orchestration.ReadOwner},
		{"semantic.search", orchestration.ReadOwner},
		{"semantic.proposal.read", orchestration.ReadOwner},
		{"semantic.discovery.request", orchestration.Mandate},
		{BatchTool, orchestration.Mandate},
		{"semantic.discovery.status", orchestration.Mandate},
		{"semantic.discovery.candidates", orchestration.Mandate},
		{"semantic.discovery.row-classes", orchestration.Mandate},
	} {
		t.Run(route.name, func(t *testing.T) {
			failed := 0
			for name, f := range faults {
				due := now
				if f.response.RetryAfter == "120" {
					due = now.Add(120 * time.Second)
				}
				if route.op == orchestration.Mandate || route.op == orchestration.Assess {
					stage := map[string]string{BatchTool: BatchPublished, "semantic.discovery.request": BatchRequest, "semantic.discovery.status": BatchStatus, "semantic.discovery.candidates": BatchCandidates, "semantic.discovery.row-classes": TableRowClasses, "ASSESS": TableAssess}[route.name]
					col := TableWorkItem{Name: items[0].Name, State: TableWorkState{Stage: stage, Intent: "sigla", RequestID: uuid.NewString()}}
					if stage == TableRowClasses {
						col.Ordinal = -1
					}
					if stage == TableAssess {
						col.State = TableWorkState{Stage: stage, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}
					}
					w := BatchWorker{Manifest: snap, Mandates: f, Now: func() time.Time { return now }}
					job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, ClassRef: d.RowClass.ClassRef, Lease: now.Add(BatchLease), Revision: 1, Columns: []TableWorkItem{col}}
					out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{Hits: 5, Languages: []string{"it"}, RequestBytes: 65536, ResponseBytes: 1 << 20})
					if err == nil && len(out) == 1 && out[0].BlockCode == "" && out[0].Due.After(now) && !out[0].Due.Before(due) {
						continue
					}
				} else {
					c := Coordinator{Manifest: snap, Service: f.service(bridge, bridge)}
					var err error
					var result orchestration.Result
					switch route.name {
					case "UNIT":
						_, err = c.readOwnedProfilePage(ctx, i, sum, pin.AssetID, pin.Unit.ProfileID, &pin.Unit, 0, 1)
					case "OPEN":
						result, err = c.csvCall(ctx, i, sum, "", csvOpen, 0, csvCreate(d.Start.Profile, i.TenantID))
					case "PIN", "SOURCE_CHAT":
						op := orchestration.RowPin
						if route.name == "SOURCE_CHAT" {
							op = orchestration.RowSource
						}
						result, err = c.csvCall(ctx, i, sum, "", pinRead, op, csvObject{"profileId": pin.Unit.ProfileID, "profileVersion": pin.Unit.Version}, pin)
					case "SUMMARY_CSV", "REVISION", "RECONCILE":
						op := map[string]orchestration.RowOperation{"SUMMARY_CSV": orchestration.RowRead, "RECONCILE": orchestration.RowReconcile}[route.name]
						args := csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
						if op == orchestration.RowReconcile {
							args = CSVRevision{CommandKey: uuid.NewString(), RequestHash: pin.ProfileHash}.reconcileQuery(d.Start)
						}
						result, err = c.csvCall(ctx, i, sum, "", csvRead, op, args, pin)
					case "PROPOSE":
						args := v["PROPOSE"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
						result, err = c.csvAttempt(ctx, i, sum, "", csvReview, orchestration.RowPropose, args, 1, pin)
					default:
						w := BatchWorker{Manifest: snap, Service: c.Service}
						if route.name == "interactive-assess" {
							result, err = w.callTableReview(ctx, i, sum, &d.Start, TableAssess, csvObject{}, uuid.NewString(), json.RawMessage("{}"))
						} else {
							result, err = w.callTableReview(ctx, i, sum, &d.Start, route.name, csvObject{"requestId": uuid.NewString()}, "")
						}
					}
					dec := orchestration.DecisionFromError(err)
					if route.name == "PROPOSE" {
						dec = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: route.op, Err: err, Result: result})
					}
					if failed == 0 && dec.Action() != orchestration.Wait {
						t.Log("failure", err, result.Problem)
					}
					if dec.Action() == orchestration.Wait && dec.Due().After(now) && !dec.Due().Before(due) {
						continue
					}
				}
				failed++
				if failed < 3 {
					t.Log(name)
				}
			}
			if failed > 0 {
				t.Errorf("%d/%d not waiting", failed, len(faults))
			}
		})
	}
}
