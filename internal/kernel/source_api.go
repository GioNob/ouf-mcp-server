package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func registerSourceAPI(s *workflowServer, c manifest.Capability, snapshot *manifest.Snapshot, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
		panic(err)
	}
	sum, _ := snapshot.Checksum()
	tool := &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: c.OperationClass == "READ"}}
	addWorkflowTool(s, tool, func(ctx context.Context, _ *mcp.CallToolRequest, args nextstep.Object) (*mcp.CallToolResult, any, error) {
		identity, ok := ctx.Value(identityKey{}).(requestIdentity)
		if !ok || identity.ActorType != "HUMAN" || identity.Delegation == "" {
			return actorOrDelegationDenial(identity, ok), nil, nil
		}
		if c.RequiredScope != "" && !slices.Contains(identity.Scopes, c.RequiredScope) {
			return errorResult("NOT_AUTHORIZED", false), nil, nil
		}
		return callSourceAPI(ctx, c, sum, identity, args, service), nil, nil
	})
}

func callSourceAPI(ctx context.Context, c manifest.Capability, sum string, i requestIdentity, args nextstep.Object, service *orchestration.Service) *mcp.CallToolResult {
	if code := sourceAPIArgumentCode(c.ToolName, args); code != "" {
		return errorResult(code, false)
	}
	var cost struct {
		HardMaxResultBytes, HardMaxDistinctObjects int64
		HardMaxElapsedMs                           int
	}
	if json.Unmarshal(c.BaseCostEnvelope, &cost) != nil {
		return errorResult("SOURCE_API_CONFIG_INVALID", false)
	}
	// Cursors are opaque. Request at most the number of rows the rail can
	// offer, so the owner's cursor always follows the last offered row.
	if c.ToolName == "source.api.bindings.read" || c.ToolName == "source.api.collections.read" || args["view"] == "OPEN" && args["practiceRef"] == nil {
		if n, ok := args["limit"].(float64); !ok || n > 4 {
			args["limit"] = 4
		}
	}
	ownerArgs := args
	switch c.ToolName {
	case "ouf.ingestion.delta.read":
		// The predecessor dispatch schema accepts these selectors. The MCP
		// incident selector and poll deadline are local to the continuation.
		ownerArgs = nextstep.Object{"sourceId": args["sourceId"]}
		for _, field := range []string{"collection", "publicationRef"} {
			if args[field] != nil {
				ownerArgs[field] = args[field]
			}
		}
	case sourceNoticesTool:
		ownerArgs = nextstep.Object{"state": "OPEN", "limit": sourceNoticePageSize(args)}
		if args["after"] != nil {
			ownerArgs["after"] = args["after"]
		}
	}
	body, _ := json.Marshal(ownerArgs)
	if exceedsOnboardingArgumentLimit(c, len(body)) {
		return errorResult("INVALID_TOOL_ARGUMENTS", false)
	}
	if i.CorrelationID == "" {
		i.CorrelationID = uuid.NewString()
	}
	in := orchestration.Invocation{Identity: i.Identity, ManifestChecksum: sum, CapabilityID: c.CapabilityID, Owner: c.Owner,
		AuthorizationCapabilityID: c.RequiredAuthorization, OperationClass: c.OperationClass, GatewayBindingRef: c.GatewayBindingRef,
		Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: time.Duration(cost.HardMaxElapsedMs) * time.Millisecond,
		Arguments: body, CorrelationID: i.CorrelationID, IdempotencyKey: uuid.NewString(),
		Maximum: orchestration.Cost{ToolCalls: 1, ResultBytes: cost.HardMaxResultBytes, DistinctObjects: cost.HardMaxDistinctObjects}}
	if args["view"] == "UNIT" {
		in.BudgetProfile = orchestration.ManagedSchemaBudgetProfile
	}
	if c.ToolName == "ouf.ingestion.delta.read" {
		source, _ := args["sourceId"].(string)
		in.Resource = orchestration.ResourceContext{ResourceType: "operational", TenantID: i.TenantID,
			Attributes: map[string]string{"module": "INGESTION", "detailLevel": "TENANT_OPERATIONAL", "sourceRef": source}}
	}
	in.InternalWaitRead, _ = ctx.Value(internalWaitReadKey{}).(bool)
	var intent orchestration.SourceAPIIntent
	key, _ := args["commandKey"].(string)
	intents, _ := service.Admission.(orchestration.SourceAPIIntents)
	prepare := c.ToolName == "source.api.prepare"
	command := c.OperationClass == "COMMAND"
	if prepare {
		in.IdempotencyKey, in.SourceAPIIntent = key, &intent
	} else if command {
		in.IdempotencyKey = key
	} else if key != "" && intents != nil {
		in.CheckDecision = func(orchestration.AuthorizationDecision) error {
			var err error
			intent, err = intents.SourceAPIIntent(ctx, i.Identity, key, nil)
			// Private row commands share admission with prepare. Never expose
			// their payload or let a public receipt lookup renew their budget.
			var fields map[string]json.RawMessage
			if err == nil && intent.Arguments != nil && (json.Unmarshal(intent.Arguments, &fields) != nil || fields["batchId"] != nil) {
				return orchestration.ErrUnauthorized
			}
			return err
		}
	}
	r, err := service.Call(ctx, in)
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return errorResult("ONB_COMMAND_KEY_CONFLICT", false)
	}
	var readBudget *orchestration.SourceAPIReadBudget
	if errors.As(err, &readBudget) {
		return sourceAPIReadPaused(*readBudget)
	}
	if errors.Is(err, orchestration.ErrSourceAPIBudget) {
		if left := time.Until(intent.NotBefore); left > 0 {
			if !intent.NotBefore.Add(in.Timeout).Before(intent.Deadline) {
				intent.Deadline = intent.NotBefore.Add(24 * time.Hour)
			}
			return workflowError(nextstep.Object{"code": "ONB_API_SOURCE_UNAVAILABLE", "retryable": true,
				"retryAfterSeconds": min(3600, int((left+time.Second-1)/time.Second)), "deadline": intent.Deadline.UTC().Format(time.RFC3339Nano)})
		}
		return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
	}
	if command && (r.Replay || errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) || err != nil && r.AttemptID != uuid.Nil) {
		return errorResult("SOURCE_API_RECEIPT_REQUIRED", false)
	}
	if err != nil {
		if c.ToolName == sourceNoticesTool {
			var denied *orchestration.AuthorizationDeniedError
			if errors.As(err, &denied) && denied.ReasonCode == "NO_APPLICABLE_GRANT" {
				return sourceAPIResult(nextstep.Object{"notices": []any{}, "hasMore": false})
			}
		}
		if errors.Is(err, orchestration.ErrUnauthorized) {
			return governedCallErrorResult(err)
		}
		if wait := windowAdmissionErrorResult(err); wait != nil {
			return wait
		}
		return errorResult("SOURCE_API_UNAVAILABLE", false)
	}
	if r.Problem != nil && r.Problem.Code == "SOURCE_BINDING_NOT_ALLOWED" {
		return errorResult(r.Problem.Code, false)
	}
	if denial := ownerDenialResult(r.Problem, c.RequiredAuthorization); denial != nil {
		return denial
	}
	if p := r.Problem; p != nil {
		if projected := apiConversationProblem(p, r.Body, args); projected != nil {
			return projected
		}
		if orchestration.SourceAPITransient(p) {
			if !prepare {
				if command {
					return errorResult("SOURCE_API_RECEIPT_REQUIRED", false)
				}
				return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
			}
			b := orchestration.SourceAPIReadBudget{Attempts: intent.Generation, Deadline: intent.Deadline}
			b.Schedule(time.Now(), in.Timeout, p, r.Body)
			if b.Exhausted || intents.AdvanceSourceAPI(ctx, i.Identity, key, intent.AdmissionKey, b.NotBefore) != nil {
				return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
			}
			return sourceAPIReadPaused(b)
		}
		if p.Status == 404 && p.Code == "ONB_API_COMMAND_NOT_FOUND" && !prepare && key != "" && intent.AdmissionKey != "" {
			decision, err := service.Auth.Authorize(ctx, orchestration.AuthorizationRequest{Identity: i.Identity,
				Resource:     orchestration.ResourceContext{ResourceType: "capability", TenantID: i.TenantID},
				CapabilityID: "ouf.source.api.prepare", Owner: "onboarding", OperationClass: "COMMAND"})
			if err != nil || !decision.Allowed || decision.DecisionRef == "" {
				return governedCallErrorResult(&orchestration.AuthorizationDeniedError{ReasonCode: decision.DecisionCode, CapabilityID: "ouf.source.api.prepare", PolicyVersion: decision.BundleVersion})
			}
			if time.Now().Before(intent.NotBefore) {
				return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
			}
			if intent.HasAttempt && !intent.Recoverable {
				return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
			}
			if intent.HasAttempt {
				if err := intents.AdvanceSourceAPI(ctx, i.Identity, key, intent.AdmissionKey, time.Now()); err != nil {
					return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
				}
			}
			return workflowError(nextstep.Object{"code": p.Code, "prepareArguments": intent.Arguments})
		}
		return errorResult(orchestration.SafeSourceAPIProblem(p.Code), false)
	}
	var out nextstep.Object
	if !analysis.ValidEvidenceJSON(r.Body) || json.Unmarshal(r.Body, &out) != nil || out == nil {
		if command {
			return errorResult("SOURCE_API_RECEIPT_REQUIRED", false)
		}
		return errorResult("OWNER_RESULT_INVALID", false)
	}
	if c.ToolName == sourceNoticesTool {
		out = projectSourceNotices(out, args, time.Now())
		if out == nil {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		return sourceAPIResult(out)
	}
	if c.ToolName == "ouf.ingestion.delta.read" {
		out = nativeAPIIngestion(c.ToolName, args, out, time.Now(), nextstep.DefaultWaitMaxSeconds)
		if out == nil || !apiConversationMatches(args, out) || !apiConversationState(c.ToolName, args, out) {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		return sourceAPIResult(out)
	}
	if out["schema"] == sourceAPIConversation || args["view"] == "OPEN" || command && !prepare {
		out = projectAPIConversation(out)
		if out == nil || !apiConversationMatches(args, out) || !apiConversationState(c.ToolName, args, out) {
			if command {
				return errorResult("SOURCE_API_RECEIPT_REQUIRED", false)
			}
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		return sourceAPIResult(out)
	}
	if !validSourceAPIOutput(c.ToolName, args["view"] == "UNIT", out) {
		return errorResult("OWNER_RESULT_INVALID", false)
	}
	if args["view"] == "UNIT" {
		if args["practiceRef"] != nil && args["practiceRef"] != out["practiceRef"] || out["profileId"] != args["profileId"] || out["unitRef"] != args["unitRef"] {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		projected, err := projectSchemaPreview(body, r.Body, true)
		if err != nil {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		var unit nextstep.Object
		if json.Unmarshal(projected, &unit) != nil || containsCredential(unit) {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(projected)}}}
	}
	if prepare || c.ToolName == "source.api.read" {
		var snapshot struct {
			BindingRef, Collection string
			UnitProfileRef         analysis.UnitProfileRef
		}
		if json.Unmarshal(r.Body, &snapshot) != nil || !snapshot.UnitProfileRef.Valid() || snapshot.UnitProfileRef.UnitRef != "collection:0" || !analysis.ValidCollectionOrigin(snapshot.BindingRef, snapshot.Collection) {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
	}
	if args["sourceId"] != nil && out["sourceId"] != args["sourceId"] || prepare && (out["bindingRef"] != args["bindingRef"] || out["collection"] != args["collection"]) {
		return errorResult("OWNER_RESULT_INVALID", false)
	}
	if c.ToolName == "source.api.collections.read" && args["practiceRef"] != nil {
		conversation, _ := out["sourceAPI"].(nextstep.Object)
		practice := projectAPIConversation(conversation)
		if practice["state"] != "COLLECTION_SELECTION_REQUIRED" || !apiConversationMatches(args, practice) {
			return errorResult("OWNER_RESULT_INVALID", false)
		}
		out = projectSourceAPI(c.ToolName, out)
		if out != nil {
			practice["hasMore"], practice["nextCursor"] = out["hasMore"], out["nextCursor"]
			out["sourceAPI"] = practice
		}
	} else {
		out = projectSourceAPI(c.ToolName, out)
	}
	if out == nil || containsCredential(out) {
		return errorResult("OWNER_RESULT_INVALID", false)
	}
	return sourceAPIResult(out)
}

func sourceAPIResult(out nextstep.Object) *mcp.CallToolResult {
	projected, _ := json.Marshal(out)
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(projected)}}}
}

func sourceAPIReadPaused(b orchestration.SourceAPIReadBudget) *mcp.CallToolResult {
	if b.Exhausted || b.NotBefore.IsZero() || !b.NotBefore.Before(b.Deadline) {
		return errorResult("SOURCE_API_RECOVERY_PAUSED", false)
	}
	// The public poll contract is capped at one hour. An earlier poll only
	// observes the stored pause until the full owner delay has elapsed.
	delay := min(3600, max(1, int((time.Until(b.NotBefore)+time.Second-1)/time.Second)))
	return workflowError(nextstep.Object{"code": b.Code, "retryable": true, "retryAfterSeconds": delay, "deadline": b.Deadline.UTC().Format(time.RFC3339Nano)})
}

// A registration carries no column names. Read a bounded authorized page for
// discovery arguments. The coordinator independently verifies every plan page.
func (s *workflowServer) sourceAPIPlanObservation(ctx context.Context, obs nextstep.Object) nextstep.Object {
	ready, _ := obs["readiness"].(nextstep.Object)
	ref, _ := obs["unitProfileRef"].(nextstep.Object)
	if ready["status"] != "READY" || ref["unitRef"] != "collection:0" {
		return obs
	}
	args := nextstep.Object{"view": "UNIT", "profileId": ref["profileId"], "unitRef": ref["unitRef"], "limit": 1}
	if !s.valid("source.api.read", args) {
		return obs
	}
	identity, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok || identity.ActorType != "HUMAN" || identity.Delegation == "" || s.analysisService == nil {
		return obs
	}
	sum, err := s.manifest.Checksum()
	if err != nil {
		return obs
	}
	page := callSourceAPI(ctx, s.tools["source.api.read"].capability, sum, identity, args, s.analysisService)
	if page.IsError {
		return obs
	}
	unit := ownerObject(page)
	origin, _ := unit["origin"].(nextstep.Object)
	if unit["status"] != "READY" || unit["profileVersion"] != ref["profileVersion"] || unit["schemaHash"] != ref["schemaHash"] || unit["columnCount"] != obs["columnCount"] || origin["bindingRef"] != obs["bindingRef"] || origin["collection"] != obs["collection"] {
		return nil
	}
	out := maps.Clone(obs)
	out["columns"] = chatColumns(unit["columns"])
	return out
}
