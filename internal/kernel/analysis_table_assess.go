package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (s *workflowServer) adoptTableAssessment(ctx context.Context, service *orchestration.Service, args nextstep.Object) *mcp.CallToolResult {
	i, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok || i.ActorType != "HUMAN" || i.Delegation == "" {
		return actorOrDelegationDenial(i, ok)
	}
	id, _ := args["analysisId"].(string)
	ref, _ := args["assessRef"].(string)
	key, _ := args["commandKey"].(string)
	if analysis.ValidateID(id) != nil || !analysis.ValidTableReference(ref) || !analysis.CanonicalUUID(key) {
		return batchReadFailure(id, analysis.ErrInvalid)
	}
	store, ok := service.Admission.(analysis.TableAssessmentStore)
	if !ok {
		return batchUnavailable(id)
	}
	draft, ordinal, candidate, err := store.ReadTableAdoptionCandidate(ctx, analysis.IdentityScope(i.Identity), s.manifestChecksum, id, ref)
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	binding, valid := analysis.DecodeBatchStartBinding(draft.Start.Mandate.StartBinding)
	if !valid || binding.Issuer != i.Issuer {
		return s.tableMCPError(ctx, id, analysis.ErrScope)
	}
	if err = analysis.VerifyTableMandate(ctx, draft.Start); err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	until := time.Now().Add(analysis.BatchLease)
	if expiry := time.UnixMilli(draft.Start.Mandate.BoundView().ExpiresAtMs); expiry.Before(until) {
		until = expiry
	}
	commandBinding := analysis.Digest([]any{"table-adopt.v1", analysis.IdentityScope(i.Identity), key, ref})
	fence, reconcile, err := store.BeginTableAdoption(ctx, draft, commandBinding, until)
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	releaseFence := true
	defer func() {
		if !releaseFence {
			return
		}
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = store.FinishTableAdoption(release, id, fence)
	}()
	call, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	worker := analysis.BatchWorker{Manifest: s.manifest, Service: service}
	var raw json.RawMessage
	if reconcile {
		raw, err = worker.ReconcileTableAdoption(call, i.Identity, s.manifestChecksum, draft, ordinal, candidate, key)
	} else {
		raw, err = worker.AdoptTableAssessment(call, i.Identity, s.manifestChecksum, draft, ordinal, candidate, key)
	}
	if err != nil {
		releaseFence = !errors.Is(err, analysis.ErrTableAdoptionReceiptRequired)
		var retry *analysis.BatchMandateError
		if draft.Start.CSV != nil && errors.As(err, &retry) && retry.Observation.Due.After(time.Now()) && retry.Observation.Reason != "RETRY_WINDOW_UNAVAILABLE" {
			engine := s.engine(ctx)
			engine.Observed = retry.Observation
			return localBatchResult(nextstep.Object{"analysisId": id, "revision": draft.Revision}, engine.TableAdoptNext(args))
		}
		code := analysis.TableErrorCode(err)
		result := markBatchResult(errorResult(code, false))
		switch code {
		case analysis.ErrServiceCredential.Error(), analysis.ErrCSVShape.Error(), analysis.ErrUnavailable.Error():
			result.Meta[batchNextMeta] = nextstep.BatchBlock(code)
		case analysis.TableAssessBindingStale, analysis.ErrTableAssessmentExpired.Error():
			result.Meta[batchNextMeta] = s.tableAssessNext(ctx, candidate.AssessmentInput(id, draft.Revision, ordinal).RecoveryInput())
		case analysis.ErrTableAdoptionReceiptRequired.Error():
			result.Meta[batchNextMeta] = nextstep.ManualBlock(code, "Ripeti semantic.discovery.adopt con la stessa commandKey per leggere la ricevuta.", "HUMAN_THS")
		}
		return result
	}
	var body nextstep.Object
	if json.Unmarshal(raw, &body) != nil {
		return s.tableMCPError(ctx, id, analysis.ErrProfile)
	}
	body["analysisId"] = id
	return localBatchResult(body, s.tableNext(ctx, draft))
}

func registerTableAssess(s *workflowServer, cap manifest.Capability, snapshot *manifest.Snapshot, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(cap.InputSchema, &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(s, &mcp.Tool{Name: cap.ToolName, Description: cap.Description(), InputSchema: &schema},
		func(ctx context.Context, req *mcp.CallToolRequest, in analysis.TableAssessInput) (*mcp.CallToolResult, any, error) {
			i, ok := ctx.Value(identityKey{}).(requestIdentity)
			if !ok || i.ActorType != "HUMAN" || i.Delegation == "" {
				return actorOrDelegationDenial(i, ok), nil, nil
			}
			if !in.Valid() || !validJCSInput(req.Params.Arguments) {
				return batchReadFailure(in.AnalysisID, analysis.ErrInvalid), nil, nil
			}
			access, ok := service.Admission.(analysis.Store)
			store, bound := service.Admission.(analysis.TableAssessmentStore)
			if !ok || !bound {
				return batchUnavailable(in.AnalysisID), nil, nil
			}
			c := analysis.Coordinator{Service: service, Manifest: snapshot, Store: access}
			start, batch, err := batchStartForRead(ctx, c, i.Identity, in.AnalysisID)
			if err != nil || !batch || start.TableDiscoveryVersion != 1 {
				if err == nil {
					err = analysis.ErrScope
				}
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			if start.CSV != nil && in.Target.TargetRef == "" && !in.CSVTransformValid() {
				return batchReadFailure(in.AnalysisID, analysis.ErrInvalid), nil, nil
			}
			scope := analysis.IdentityScope(i.Identity)
			requested := in
			draft, col, option, err := store.ReadTableAssessmentTarget(ctx, scope, s.manifestChecksum, &in)
			if err != nil {
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			if err = analysis.VerifyTableMandate(ctx, draft.Start); err != nil {
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			worker := analysis.BatchWorker{Manifest: snapshot, Service: service}
			assessed, err := worker.AssessTableTarget(ctx, i.Identity, s.manifestChecksum, draft, col, option, in)
			if err != nil {
				var retry *analysis.BatchMandateError
				if draft.Start.CSV != nil && errors.As(err, &retry) && retry.Observation.Due.After(time.Now()) && retry.Observation.Reason != "RETRY_WINDOW_UNAVAILABLE" {
					raw, _ := json.Marshal(requested)
					var args nextstep.Object
					if json.Unmarshal(raw, &args) == nil {
						engine := s.engine(ctx)
						engine.Observed = retry.Observation
						return localBatchResult(nextstep.Object{"analysisId": in.AnalysisID, "revision": draft.Revision}, engine.TableAssessNext("OWNER_TIMEOUT", args)), nil, nil
					}
				}
				if analysis.TableErrorCode(err) == analysis.TableAssessBindingStale {
					result := markBatchResult(errorResult(analysis.TableAssessBindingStale, false))
					next := s.tableAssessNext(ctx, requested)
					if !batchFits(nextstep.Object{"analysisId": in.AnalysisID}, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
						next = s.tableNext(ctx, draft)
					}
					result.Meta[batchNextMeta] = next
					return result, nil, nil
				}
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			draft, err = store.RecordTableAssessment(ctx, scope, s.manifestChecksum, in, assessed, time.Now())
			if err != nil {
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			body := nextstep.Object{"analysisId": draft.AnalysisID, "revision": draft.Revision, "targetOrdinal": in.Target.Ordinal, "assessment": assessed}
			next := s.tableNext(ctx, draft)
			if !batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
				assessed.Evidence, assessed.Gaps = nil, nil
				body["assessment"], body["truncated"] = assessed, true
			}
			return localBatchResult(body, next), nil, nil
		})
}
