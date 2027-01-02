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

func (s *workflowServer) tableAttemptWait(ctx context.Context, draft analysis.TableDraft, args nextstep.Object, d orchestration.Decision, adopt bool) *mcp.CallToolResult {
	if draft.Start.CSV == nil || d.Action() != orchestration.Wait {
		return nil
	}
	next := s.engine(ctx).TableAttemptWait(d, args, adopt)
	return localBatchResult(nextstep.Object{"analysisId": draft.AnalysisID, "revisionScope": "TABLE_DRAFT", "revision": draft.Revision}, next)
}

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
		var failure *analysis.BatchMandateError
		if errors.As(err, &failure) {
			if wait := s.tableAttemptWait(ctx, draft, args, failure.Decision, true); wait != nil {
				return wait
			}
		}
		return s.tableMCPError(ctx, id, err)
	}
	until := time.Now().Add(analysis.BatchLease)
	if expiry := time.UnixMilli(draft.Start.Mandate.BoundView().ExpiresAtMs); expiry.Before(until) {
		until = expiry
	}
	commandBinding := analysis.Digest([]any{"table-adopt.v1", analysis.IdentityScope(i.Identity), key, ref})
	fence, pending, err := store.BeginTableAdoption(ctx, draft, commandBinding, until)
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	hold := true
	defer func() {
		if hold {
			return
		}
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = store.FinishTableAdoption(release, id, fence)
	}()
	call, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	worker := analysis.BatchWorker{Manifest: s.manifest, Service: service, AdoptionLeaseUntil: until}
	raw, decision, err := worker.ResolveTableAdoption(call, i.Identity, s.manifestChecksum, draft, ordinal, candidate, key, pending)
	hold = !decision.Valid() || decision.HoldBinding()
	if err != nil {
		if wait := s.tableAttemptWait(ctx, draft, args, decision, true); wait != nil {
			return wait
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

// Decoration may have converted the typed assessment to a JSON object.
// Measure the final wire with the checked next step still in place.
func fitAssessment(body nextstep.Object, fits func() bool) {
	var c analysis.TableCandidate
	raw, err := json.Marshal(body["assessment"])
	if err != nil || json.Unmarshal(raw, &c) != nil || c.Codelist == nil || len(c.Codelist.Schemes) == 0 {
		return
	}
	c.Evidence, c.Gaps, c.Terms, c.Published = nil, nil, nil, nil
	body["assessment"], body["truncated"] = &c, true
	if fits() || fitSchemes(fits, &c) {
		return
	}
	// Even a single IRI or the proposal may exceed the page. The draft
	// retains the full assessment for paginated TABLE_DETAIL.
	n := c.Codelist.OmittedSchemes + len(c.Codelist.Schemes)
	body["assessment"] = nextstep.Object{"verdict": c.Verdict, "omittedSchemes": n, "notice": omissionNotice(n)}
}

// Only fixed field names and instructions may reach the chat. Never include
// the supplied references, transform arguments or values from the profile.
func assessmentInputError(in analysis.TableAssessInput, field string) *mcp.CallToolResult {
	result := batchReadFailure(in.AnalysisID, analysis.ErrInvalid)
	result.Meta[batchNextMeta] = nextstep.AssessmentCorrection(field)
	return result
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
			if field := in.InvalidField(); field != "" {
				return assessmentInputError(in, field), nil, nil
			}
			if !validJCSInput(req.Params.Arguments) {
				return assessmentInputError(in, "i campi della richiesta"), nil, nil
			}
			access, ok := service.Admission.(analysis.Store)
			store, bound := service.Admission.(analysis.TableAssessmentStore)
			if !ok || !bound {
				return batchUnavailable(in.AnalysisID), nil, nil
			}
			c := analysis.Coordinator{Service: service, Manifest: snapshot, Store: access}
			start, batch, err := s.batchStartForRead(ctx, c, i.Identity, in.AnalysisID)
			if err != nil || !batch || start.TableDiscoveryVersion != 1 {
				if err == nil {
					err = analysis.ErrScope
				}
				return s.startFailure(ctx, in.AnalysisID, err), nil, nil
			}
			if start.CSV != nil && in.Target.TargetRef == "" && !start.CSV.Pin.TransformValid(in) {
				return assessmentInputError(in, "target.transform"), nil, nil
			}
			scope := analysis.IdentityScope(i.Identity)
			requested := in
			draft, col, option, err := store.ReadTableAssessmentTarget(ctx, scope, s.manifestChecksum, &in)
			if errors.Is(err, analysis.ErrInvalid) {
				field := "target.ordinal"
				if requested.Target.TargetRef == "" && draft.RowClass.ClassRef != "" && requested.Target.SubjectRef != draft.RowClass.ClassRef {
					field = "target.subjectRef"
				}
				return assessmentInputError(in, field), nil, nil
			}
			if err != nil {
				return s.tableMCPError(ctx, in.AnalysisID, err), nil, nil
			}
			if draft.Start.CSV != nil && requested.Target.TargetRef == "" && requested.Target.Path[len(requested.Target.Path)-1] != option.TermRef {
				return assessmentInputError(in, "target.path"), nil, nil
			}
			var assessed analysis.TableCandidate
			if err = analysis.VerifyTableMandate(ctx, draft.Start); err == nil {
				if len(draft.CSVRepeated) == 2 {
					step := s.engine(ctx).CSVKeyDecision(analysis.CSVCommand{AnalysisID: draft.AnalysisID, ExpectedRevision: draft.Revision}, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVPropertyRepeated, Repeated: draft.CSVRepeated, ReviewID: draft.ReviewID, ReviewScope: draft.ReviewScope}, false)
					res := localBatchResult(nextstep.Object{"analysisId": draft.AnalysisID, "retryable": false, "code": analysis.ErrCSVPropertyRepeated.Error()}, step)
					res.IsError = true
					return res, nil, nil
				}
				worker := analysis.BatchWorker{Manifest: snapshot, Service: service}
				assessed, err = worker.AssessTableTarget(ctx, i.Identity, s.manifestChecksum, draft, col, option, in)
			}
			if err != nil {
				var failure *analysis.BatchMandateError
				if errors.As(err, &failure) {
					raw, _ := json.Marshal(requested)
					var args nextstep.Object
					if json.Unmarshal(raw, &args) == nil {
						if wait := s.tableAttemptWait(ctx, draft, args, failure.Decision, false); wait != nil {
							return wait, nil, nil
						}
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
			reading := ""
			if draft.Start.CSV != nil && draft.Start.CSV.Pin.TypedColumns != nil {
				item := projectTableItem(draft, analysis.TableItem{Ordinal: in.Target.Ordinal, Disposition: analysis.TableDisposition{Preferred: &assessed}})
				reading = item.Reading
				if item.Disposition.Preferred != nil {
					assessed = *item.Disposition.Preferred
				} else {
					assessed = analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Verdict: assessed.Verdict}}
				}
			}
			body := nextstep.Object{"analysisId": draft.AnalysisID, "revisionScope": "TABLE_DRAFT", "revision": draft.Revision, "targetOrdinal": in.Target.Ordinal, "assessment": assessed}
			if reading != "" {
				body["reading"] = reading
			}
			next := s.tableNext(ctx, draft)
			if !batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
				assessed.Evidence, assessed.Gaps = nil, nil
				body["assessment"], body["truncated"] = assessed, true
				if manifest.CodelistEnabled() && assessed.Codelist != nil && len(assessed.Codelist.Schemes) > 0 && !batchFits(nextstep.Object{"analysisId": draft.AnalysisID}, next, s.batchPageBytes()-summaryEnvelopeReserve) {
					next = s.engine(ctx).BatchPageNext(tableReadArgs(draft.AnalysisID), false)
				}
			}
			return localBatchResult(body, next), nil, nil
		})
}
