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

type planWorkInput struct {
	analysis.Work
	Hint struct{ OriginalName string } `json:"intentHint"`
}

// Extend only the published output, preserving the manifest binding of stored plans.
func scopeAnalysisOutput(schema *jsonschema.Schema) {
	for _, branch := range schema.OneOf {
		scopeAnalysisOutput(branch)
	}
	props := schema.Properties
	if props["revision"] == nil {
		return
	}
	scopes := []any{"ANALYSIS"}
	switch {
	case props["station"] != nil:
		scopes = []any{"TABLE_DRAFT", "ROW_MODEL"}
		if manifest.RowModelV2Enabled() && props["data"] != nil {
			if props["data"].AnyOf == nil {
				props["data"].AnyOf = csvOutputBranches()
			}
			if len(props["station"].Enum) > 0 {
				props["station"].Enum = append(props["station"].Enum, "DONE")
			}
		}
	case props["tableDraft"] != nil || props["tableDetail"] != nil:
		scopes = []any{"TABLE_DRAFT"}
	case props["decisions"] != nil:
		scopes = append(scopes, "TABLE_DRAFT")
	}
	props["revisionScope"] = &jsonschema.Schema{Type: "string", Enum: scopes}
}

// One command may carry other words for many columns, with one outcome each.
func widenDecisions(output *jsonschema.Schema) {
	for _, branch := range output.OneOf {
		widenDecisions(branch)
	}
	if v := output.Properties["decisions"]; v != nil && v.MaxItems != nil {
		v.MaxItems = new(analysis.OtherWordsWidth)
	}
}

func registerAnalysisTool(server *workflowServer, c manifest.Capability, snapshot *manifest.Snapshot, service *orchestration.Service) {
	var schema jsonschema.Schema
	if e := json.Unmarshal(c.InputSchema, &schema); e != nil {
		panic(e)
	}
	if c.ToolName == "source.analysis.decide" && manifest.CSVMissingTermsEnabled() {
		schema.Properties["rowClassChoice"].Description = manifest.CSVClassChoiceGuidance
		// Extend the conversational tool only. Saved drafts bind the owner
		// manifest checksum, including practices opened before this command.
		action := schema.Properties["rowAction"]
		action.Enum = append(action.Enum, manifest.CSVContinueReview)
		schema.OneOf = append(schema.OneOf, &jsonschema.Schema{
			Required: []string{"rowAction", "expectedRevision"}, MaxProperties: new(4),
			Properties: map[string]*jsonschema.Schema{
				"rowAction":        {Const: new(any(manifest.CSVContinueReview))},
				"expectedRevision": {Type: "integer", Minimum: new(1.0), Maximum: new(2147483647.0)},
			},
		})
	}
	if c.ToolName == "source.analysis.plan" {
		// The coordinator validates each task against its own capability.
		// Publish only the union of public fields for the nested work form.
		item := schema.Properties["work"].Items
		hint := item.Properties["intentHint"]
		delete(hint.Properties, "distinctCount")
		delete(hint.Properties, "distinctValues")
		args := item.Properties["arguments"]
		args.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
		for _, name := range item.Properties["tool"].Enum {
			capability, ok := analysis.Find(snapshot, name.(string))
			var task jsonschema.Schema
			if !ok || json.Unmarshal(capability.InputSchema, &task) != nil {
				panic("missing analysis work schema")
			}
			for field := range task.Properties {
				if field != "sampleValues" && field != "idempotencyKey" && args.Properties[field] == nil {
					args.Properties[field] = &jsonschema.Schema{}
				}
			}
		}
	}
	tool := &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: c.ToolName == "source.analysis.read"}}
	if c.ToolName == "source.analysis.read" && analysis.MeaningReviewEnabled() {
		tool.Description += " Riporta i nomi delle colonne pubbliche, riservate ed escluse e i motivi raggruppati delle righe ferme solo quando attestati da next. Non dedurre nomi dai conteggi o dalla proposta iniziale."
	}
	if c.ToolName == "source.analysis.decide" && analysis.MeaningReviewEnabled() {
		tool.Description = meaningReviewGuidance
		schema.Properties["decisions"].MaxItems = new(analysis.OtherWordsWidth)
	}
	if c.ToolName == "source.analysis.decide" && manifest.CSVRowNumberEnabled() {
		manifest.AllowRowNumbers(schema.Properties["csvPlan"])
		tool.Description += " " + manifest.CSVRowNumberGuidance
	}
	if len(c.OutputSchema) > 0 {
		var output jsonschema.Schema
		if err := json.Unmarshal(c.OutputSchema, &output); err != nil {
			panic(err)
		}
		scopeAnalysisOutput(&output)
		if c.ToolName == "source.analysis.decide" && analysis.MeaningReviewEnabled() {
			widenDecisions(&output)
		}
		tool.OutputSchema = &output
	}
	recoverySchema(tool)
	addWorkflowTool(server, tool, func(ctx context.Context, req *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
		i, ok := ctx.Value(identityKey{}).(requestIdentity)
		if !ok || i.Delegation == "" || i.ActorType != "HUMAN" {
			if summaryInput(c.ToolName, input) && !batchInput(c.ToolName, input) {
				return server.summaryFailure(ctx, orchestration.ErrUnauthorized, ""), nil, nil
			}
			return actorOrDelegationDenial(i, ok), nil, nil
		}
		_, railCommand := input["commandKey"]
		key, _ := input["commandKey"].(string)
		replan, _ := input["replanOf"].(string)
		if railCommand && c.ToolName != "source.analysis.decide" {
			delete(input, "commandKey")
			if c.ToolName == "source.analysis.step" && key != server.commandKey(ctx, c.ToolName, input, nil, nil) {
				return errorResult("IDEMPOTENCY_KEY_REUSE", false), nil, nil
			}
		}
		if c.ToolName == "source.analysis.plan" && input["mode"] == analysis.BatchMode && input["tableDiscoveryVersion"] == float64(1) {
			unit, _ := input["unitProfileRef"].(map[string]any)
			ref, _ := unit["unitRef"].(string)
			if !analysis.CSVTable(ref) && !analysis.TableReviewEnabled() {
				return localBatchResult(nextstep.Object{"mode": analysis.BatchMode, "state": "BLOCKED"}, tableReviewDisabled()), nil, nil
			}
		}
		store, ok := service.Admission.(analysis.Store)
		if !ok {
			if summaryInput(c.ToolName, input) {
				return server.summaryFailure(ctx, errors.New("missing analysis store"), ""), nil, nil
			}
			return errorResult("ANALYSIS_STORE_NOT_BOUND", false), nil, nil
		}
		coordinator := analysis.Coordinator{Store: store, Service: service, Manifest: snapshot, Onboarding: railCommand, PreviewPageSize: server.summaryLimits.PreviewPageSize, MaxColumnReformulations: &server.summaryLimits.MaxColumnReformulations,
			BatchProviderDispatchLimit: server.summaryLimits.BatchProviderDispatches}
		if recoveryInput(c.ToolName, input) {
			return server.recoverAnalysis(ctx, coordinator, i, c.ToolName, input), nil, nil
		}
		if c.ToolName == "source.analysis.decide" {
			return server.decideAnalysisBatch(ctx, coordinator, i.Identity, input, req.Params.Arguments), nil, nil
		}
		raw, _ := json.Marshal(input)
		var out any
		var err error
		var successor *analysis.TaskResume
		var successorUnavailable bool
		switch c.ToolName {
		case "source.analysis.plan":
			if input["mode"] == analysis.BatchMode {
				var args struct {
					AssetID, ProfileID, SchemaHash string
					CSVChoice                      string
					Destination                    *analysis.CSVDestination
					UnitProfileRef                 *analysis.UnitProfileRef
					analysis.BatchDiscoveryContext
				}
				if json.Unmarshal(raw, &args) != nil {
					return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
				}
				if args.UnitProfileRef != nil && analysis.FileBatchUnit(args.UnitProfileRef.UnitRef) && !analysis.FileUnitBatchEnabled() {
					return batchUnavailable(""), nil, nil
				}
				coordinator.CSVChoice, coordinator.CSVPage = args.CSVChoice, args.Destination
				start, startErr := coordinator.StartBatch(ctx, i.Identity, args.AssetID, args.ProfileID, args.SchemaHash, key, i.BatchStartProof, args.UnitProfileRef, args.BatchDiscoveryContext)
				if startErr == nil && analysis.FileBatchUnit(start.Profile.UnitRef) {
					startErr = server.recordBatchChatCall(ctx, i.Identity, start.ID, "plan")
				}
				if startErr == nil {
					startErr = csvOver(ctx, coordinator, i.Identity, start)
				}
				if startErr == nil {
					if start.Row != nil {
						return server.rowStation(ctx, coordinator, i.Identity, start, nil, true), nil, nil
					}
					if start.TableDiscoveryVersion == 1 {
						result := server.readTableMCP(ctx, coordinator, i.Identity, start.ID, "STATUS", "")
						return resumedPlan(start, result), nil, nil
					}
					return server.readAnalysisBatch(ctx, coordinator, i.Identity, start.ID, "", ""), nil, nil
				}
				var opening *analysis.CSVOpeningWait
				var question *analysis.CSVQuestion
				var refusal *analysis.CSVVersionRefusal
				switch {
				case errors.Is(startErr, analysis.ErrTableReviewDisabled):
					return localBatchResult(nextstep.Object{"mode": analysis.BatchMode, "state": "BLOCKED"}, tableReviewDisabled()), nil, nil
				case errors.As(startErr, &question):
					input["commandKey"] = key
					return localBatchResult(map[string]any{"mode": analysis.BatchMode, "state": question.State}, nextstep.CSVQuestion(input, *question)), nil, nil
				case errors.As(startErr, &refusal):
					state := "BLOCKED"
					if refusal.Code == "CSV_WITHDRAWN" {
						state = "WITHDRAWN"
					}
					if refusal.Restart != "" {
						if refusal.Code == analysis.CSVOpeningOver || refusal.Code == analysis.CSVOpeningResumed {
							state = "REOPENING"
						}
						return localBatchResult(map[string]any{"mode": analysis.BatchMode, "state": state, "code": refusal.Code}, server.engine(ctx).CSVRestart(input, *refusal)), nil, nil
					}
					return localBatchResult(map[string]any{"mode": analysis.BatchMode, "state": state, "code": refusal.Code}, nextstep.CSVVersionBlock(refusal.Code)), nil, nil
				case errors.Is(startErr, analysis.ErrCSVCurrent):
					return localBatchResult(map[string]any{"mode": analysis.BatchMode, "state": "CURRENT"}, nextstep.CSVCurrent()), nil, nil
				}
				if errors.As(startErr, &opening) {
					input["commandKey"] = key
					if start.Selection != nil {
						delete(input, "destination")
						if start.Selection.Page != nil {
							delete(input, "csvChoice")
						}
					}
					next := server.engine(ctx).CSVOpening(input, opening.Decision)
					if start.Selection != nil && start.Selection.Selected == nil && next["action"] != "BLOCKED" {
						next["userMessage"] = "Attendo che il servizio torni disponibile. Riprenderò la verifica degli elenchi."
					}
					return localBatchResult(map[string]any{"mode": analysis.BatchMode, "code": opening.Error()}, next), nil, nil
				}
				if errors.Is(startErr, analysis.ErrCSVDuplicate) {
					input["commandKey"] = key
					next := server.engine(ctx).CSVOpeningDuplicate(input)
					var duplicate *analysis.CSVDuplicateError
					if errors.As(startErr, &duplicate) {
						nextstep.AddDuplicatePage(next, duplicate.Link)
					}
					return localBatchResult(map[string]any{"mode": analysis.BatchMode, "code": analysis.ErrCSVDuplicate.Error()}, next), nil, nil
				}
				if start.ID != "" {
					startErr = server.csvReopen(ctx, coordinator, i.Identity, start, startErr)
					if errors.As(startErr, new(csvReopening)) || errors.As(startErr, new(*analysis.RightsHeldError)) || start.Started() && orchestration.DecisionFromError(startErr).Action() == orchestration.Wait {
						return server.startFailure(ctx, start.ID, startErr), nil, nil
					}
				}
				err = startErr
				break
			}
			if _, retry := input["requestId"]; retry && replan != "" {
				var r analysis.Reformulation
				if json.Unmarshal(raw, &r) != nil {
					return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
				}
				out, err = coordinator.Reformulate(ctx, i.Identity, replan, key, r, server.summaryLimits.MaxColumnReformulations)
				break
			}
			if replan != "" {
				out, err = coordinator.Replan(ctx, i.Identity, replan, key)
				break
			}
			var args struct {
				UnitProfileRef   *analysis.UnitProfileRef `json:"unitProfileRef"`
				AssetID          string                   `json:"assetId"`
				ProfileID        string                   `json:"profileId"`
				ExpectedRevision int64                    `json:"expectedRevision"`
				Work             []planWorkInput          `json:"work"`
			}
			if json.Unmarshal(raw, &args) != nil {
				return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
			}
			work := make([]analysis.Work, len(args.Work))
			for n, item := range args.Work {
				work[n] = item.Work
				work[n].PreviewName = item.Hint.OriginalName
			}
			coordinator.CommandKey = key
			if args.UnitProfileRef != nil {
				out, err = coordinator.PlanUnit(ctx, i.Identity, *args.UnitProfileRef, args.ExpectedRevision, work)
			} else {
				out, err = coordinator.Plan(ctx, i.Identity, args.AssetID, args.ProfileID, args.ExpectedRevision, work)
			}
		case "source.analysis.read":
			id, _ := input["analysisId"].(string)
			start, batch, batchErr := server.batchStartForRead(ctx, coordinator, i.Identity, id)
			if batch || batchInput(c.ToolName, input) {
				if sent := (csvReopening{}); errors.As(batchErr, &sent) && sent.sent != nil && input["view"] == "ROW_MODEL" {
					return server.csvSentPage(ctx, coordinator, i.Identity, start, *sent.sent, input), nil, nil
				}
				if batchErr != nil {
					return server.startFailure(ctx, id, batchErr), nil, nil
				}
				if !batch {
					return batchReadFailure(id, analysis.ErrScope), nil, nil
				}
				if start.Row != nil {
					return server.rowStation(ctx, coordinator, i.Identity, start, input, false), nil, nil
				}
				if start.CSV != nil && input["view"] == "ROW_MODEL" {
					return server.csvStation(ctx, coordinator, i.Identity, start, nil, input), nil, nil
				}
				if rowView(input["view"]) {
					return batchReadFailure(id, analysis.ErrScope), nil, nil
				}
				if input["offset"] != nil || input["limit"] != nil {
					return markBatchResult(analysisReadError(analysis.ErrInvalid)), nil, nil
				}
				if start.TableDiscoveryVersion == 1 {
					if ctx.Value(internalWaitReadKey{}) != true && ctx.Value(machineWaitReadKey{}) != true {
						if err := server.waits.charge(ctx, i.Identity); err != nil {
							return server.tableMCPError(ctx, id, err), nil, nil
						}
						if err := server.recordBatchChatCall(ctx, i.Identity, id, "read"); err != nil {
							return batchReadFailure(id, err), nil, nil
						}
					}
					view, _ := input["view"].(string)
					cursor, _ := input["cursor"].(string)
					if view == tableDetailView {
						ordinal := -1
						if value, ok := input["ordinal"].(float64); ok {
							ordinal = int(value)
						}
						return server.readTableDetail(ctx, coordinator, i.Identity, id, ordinal, cursor), nil, nil
					}
					if view == "CANDIDATES" {
						return batchReadFailure(id, analysis.ErrInvalid), nil, nil
					}
					return server.readTableMCP(ctx, coordinator, i.Identity, id, view, cursor), nil, nil
				}
				if input["view"] == tableDraftView || input["view"] == tableDetailView {
					return batchReadFailure(id, analysis.ErrScope), nil, nil
				}
				if analysis.FileBatchUnit(start.Profile.UnitRef) {
					internal, _ := ctx.Value(internalWaitReadKey{}).(bool)
					machine, _ := ctx.Value(machineWaitReadKey{}).(bool)
					if !internal && !machine {
						if err := server.recordBatchChatCall(ctx, i.Identity, id, "read"); err != nil {
							return batchReadFailure(id, err), nil, nil
						}
					}
					if input["view"] == nil && (start.CompactSummary || input["cursor"] != nil) {
						input["view"] = "SUMMARY"
					}
				} else if input["view"] == nil && input["cursor"] != nil {
					return batchReadFailure(id, analysis.ErrCursor), nil, nil
				}
				switch input["view"] {
				case nil, "BATCH":
					cursor, _ := input["cursor"].(string)
					return server.readAnalysisBatch(ctx, coordinator, i.Identity, start.ID, "BATCH", cursor), nil, nil
				case "STATUS":
					return server.readAnalysisBatch(ctx, coordinator, i.Identity, start.ID, "STATUS", ""), nil, nil
				case "SUMMARY":
					return server.analysisSummary(ctx, coordinator, i.Identity, input, true), nil, nil
				case "CANDIDATES":
					return server.readBatchCandidates(ctx, coordinator, i.Identity, start, input), nil, nil
				}
				return batchUnavailable(start.ID), nil, nil
			}
			if batchErr != nil {
				if summaryInput(c.ToolName, input) {
					return server.summaryFailure(ctx, batchErr, id), nil, nil
				}
				err = batchErr
				break
			}
			if input["view"] == nil && input["cursor"] != nil {
				return server.summaryFailure(ctx, analysis.ErrCursor, id), nil, nil
			}
			if input["view"] != nil {
				return server.analysisSummary(ctx, coordinator, i.Identity, input), nil, nil
			}
			var args struct {
				AnalysisID string `json:"analysisId"`
				Offset     int    `json:"offset"`
				Limit      int    `json:"limit"`
			}
			if json.Unmarshal(raw, &args) != nil {
				return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
			}
			if args.Limit == 0 {
				args.Limit = 128
			}
			out, err = coordinator.Read(ctx, i.Identity, args.AnalysisID, args.Offset, args.Limit)
		case "source.analysis.step":
			var args struct {
				AnalysisID string `json:"analysisId"`
				TaskID     string `json:"taskId"`
			}
			if json.Unmarshal(raw, &args) != nil {
				return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
			}
			start, batch, batchErr := server.batchStartForRead(ctx, coordinator, i.Identity, args.AnalysisID)
			if batch && analysis.FileBatchUnit(start.Profile.UnitRef) {
				if start.TableDiscoveryVersion == 1 && batchErr == nil {
					if ctx.Value(internalWaitReadKey{}) == true || ctx.Value(machineWaitReadKey{}) == true {
						return server.readTableMCP(ctx, coordinator, i.Identity, start.ID, "STATUS", ""), nil, nil
					}
					batchErr = server.waits.charge(ctx, i.Identity)
				}
				if batchErr == nil {
					batchErr = server.recordBatchChatCall(ctx, i.Identity, start.ID, "step")
				}
				if batchErr != nil {
					return server.startFailure(ctx, start.ID, batchErr), nil, nil
				}
				if start.TableDiscoveryVersion == 1 {
					return server.readTableMCP(ctx, coordinator, i.Identity, start.ID, "STATUS", ""), nil, nil
				}
				return server.readAnalysisBatch(ctx, coordinator, i.Identity, start.ID, "STATUS", ""), nil, nil
			}
			var task analysis.Task
			task, err = coordinator.Step(ctx, i.Identity, args.AnalysisID, args.TaskID)
			successor = task.Successor
			successorUnavailable = task.SuccessorUnavailable
			if task.Code == analysis.InvalidOwner {
				result := errorResult(analysis.InvalidOwner, false)
				result.Meta = mcp.Meta{"ouf/httpStatus": 502}
				return result, nil, nil
			}
			task.Epoch, task.OwnerIntent, task.DiscoveryText = "", "", nil
			if task.Visibility != "" {
				task.Visibility, task.OwnerKey, task.Groups, task.Arguments = "", "", nil, nil
				if task.Tool == analysis.BatchTool {
					task.Result = nil
				}
			}
			out = task
			if task.State == "WAITING" && task.Code == "ADMISSION_WINDOW_WAIT" {
				out = struct {
					analysis.Task
					WindowEndsAt      time.Time `json:"windowEndsAt"`
					RetryAfterSeconds int64     `json:"retryAfterSeconds"`
				}{task, task.NotBefore, max(0, int64((time.Until(task.NotBefore)+time.Second-1)/time.Second))}
			}
		default:
			return errorResult("ANALYSIS_INPUT_INVALID", false), nil, nil
		}
		if err != nil {
			var epoch *analysis.PlanEpochError
			if errors.As(err, &epoch) {
				return workflowError(map[string]any{"code": epoch.Error(), "analysisId": epoch.AnalysisID, "retryable": false}), nil, nil
			}
			var budget *analysis.ReformulationBudgetError
			if errors.As(err, &budget) {
				body := map[string]any{"code": budget.Error(), "analysisId": budget.AnalysisID, "retryable": false}
				if budget.RequestID != "" {
					body["requestId"] = budget.RequestID
				}
				return workflowError(body), nil, nil
			}
			if errors.Is(err, orchestration.ErrUnauthorized) {
				return governedCallErrorResult(err), nil, nil
			}
			var denied *analysis.OwnerDenial
			if errors.As(err, &denied) {
				return ownerDenialResult(&orchestration.Problem{Status: 403, Code: denied.ReasonCode, PolicyVersion: denied.PolicyVersion}, denied.CapabilityID), nil, nil
			}
			if wait := windowAdmissionErrorResult(err); wait != nil {
				return wait, nil, nil
			}
			return errorResult(analysis.SafeError(err), false), nil, nil
		}
		body, err := json.Marshal(out)
		if err != nil || len(body) > 1<<20 {
			return errorResult("ANALYSIS_RESULT_LIMIT", false), nil, nil
		}
		result := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}}
		if successorUnavailable {
			result.Meta = mcp.Meta{"ouf/analysisSuccessorUnavailable": true}
		} else if successor != nil {
			result.Meta = mcp.Meta{"ouf/analysisSuccessor": successor}
		}
		return result, nil, nil
	})
}
