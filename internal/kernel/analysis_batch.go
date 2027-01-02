package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type safeBatchProjection struct{}

func freshBatch(result *mcp.CallToolResult) bool {
	_, ok := result.Meta[batchResultMeta].(safeBatchProjection)
	return ok
}

const batchResultMeta = "ouf/internalBatchResult"
const batchNextMeta = "ouf/internalBatchNext"
const batchLimitMeta = "ouf/internalBatchLimit"
const batchResultText = "Il risultato dell’analisi a lotti è in structuredContent."

type boundedBatchWire struct {
	*mcp.CallToolResult
	tool    string
	maximum int
}

// The SDK adds response metadata after receiving middleware returns.
func (r boundedBatchWire) MarshalJSON() ([]byte, error) {
	maximum := r.maximum
	if maximum == 0 {
		maximum = analysis.BatchMaxResultBytes
	}
	if wire, err := r.CallToolResult.MarshalJSON(); err == nil && len(wire) <= maximum {
		return wire, nil
	}
	fallback := batchLimitResult(r.tool, r.CallToolResult)
	// Keep the SDK's completion framing when it fits with the bounded error.
	framed := *r.CallToolResult
	framed.Content, framed.StructuredContent, framed.IsError = fallback.Content, fallback.StructuredContent, true
	framed.InputRequests, framed.RequestState, framed.Meta = nil, "", nil
	if info, ok := r.Meta[mcp.MetaKeyServerInfo]; ok {
		framed.Meta = mcp.Meta{mcp.MetaKeyServerInfo: info}
	}
	if wire, err := framed.MarshalJSON(); err == nil && len(wire) <= maximum {
		return wire, nil
	}
	return fallback.MarshalJSON()
}

func workflowResultWire(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		result, err := next(ctx, method, req)
		out, ok := result.(*mcp.CallToolResult)
		if err != nil || !ok || out == nil {
			return result, err
		}
		if call, ok := req.(*mcp.CallToolRequest); ok && freshBatch(out) {
			maximum, _ := out.Meta[batchLimitMeta].(int)
			delete(out.Meta, batchLimitMeta)
			delete(out.Meta, batchResultMeta)
			return boundedBatchWire{CallToolResult: out, tool: call.Params.Name, maximum: maximum}, nil
		}
		return result, err
	}
}

func batchInput(tool string, args nextstep.Object) bool {
	switch tool {
	case "source.file.preview", "source.analysis.plan":
		return args["mode"] == analysis.BatchMode
	case "source.analysis.decide":
		// A request without a usable analysis selector gets the common tool
		// validation result, including next for clients that only read text.
		id, _ := args["analysisId"].(string)
		return analysis.ValidateID(id) == nil
	case "source.analysis.read":
		return manifest.RowModelEnabled() && rowView(args["view"]) || args["view"] == "BATCH" || args["view"] == "CANDIDATES" || args["view"] == tableDraftView || args["view"] == tableDetailView
	case "semantic.approval.request", "semantic.proposal.read":
		return args["projection"] == analysis.BatchMode
	default:
		return false
	}
}

func legacyInputForms(forms []string) []string {
	var legacy []string
	for _, form := range forms {
		if strings.Contains(form, "mode=BATCH_V1") || strings.Contains(form, "view=BATCH") ||
			strings.Contains(form, "view=CANDIDATES") || strings.Contains(form, "projection=BATCH_V1") {
			continue
		}
		legacy = append(legacy, form)
	}
	return legacy
}

func markBatchResult(result *mcp.CallToolResult) *mcp.CallToolResult {
	if result.Meta == nil {
		result.Meta = mcp.Meta{}
	}
	result.Meta[batchResultMeta] = safeBatchProjection{}
	return result
}

func (s *workflowServer) finalizeBatch(tool string, result *mcp.CallToolResult) *mcp.CallToolResult {
	return s.finalizeBatchFor(context.Background(), tool, result)
}

func (s *workflowServer) finalizeBatchFor(ctx context.Context, tool string, result *mcp.CallToolResult) *mcp.CallToolResult {
	body, _ := result.StructuredContent.(nextstep.Object)
	id, _ := body["analysisId"].(string)
	result = s.validateNextFor(ctx, tool, result)
	if body, ok := result.StructuredContent.(nextstep.Object); ok && analysis.ValidateID(id) == nil {
		body["analysisId"] = id
	}
	if len(result.Meta) == 0 {
		result.Meta = nil
	}
	result.Content = []mcp.Content{&mcp.TextContent{Text: batchResultText}}
	if step, ok := body["next"].(nextstep.Object); ok && step["reasonCode"] == analysis.ErrTableReviewDisabled.Error() {
		result.Content = []mcp.Content{&mcp.TextContent{Text: step["userMessage"].(string)}}
	}
	if body, ok := result.StructuredContent.(nextstep.Object); ok && result.IsError {
		text := batchErrorText(body, func(text string) bool {
			result.Content = []mcp.Content{&mcp.TextContent{Text: text}}
			wire, err := json.Marshal(result)
			return err == nil && len(wire) <= s.batchPageBytes()-summaryEnvelopeReserve
		})
		result.Content = []mcp.Content{&mcp.TextContent{Text: text}}
	}
	fits := func(limit int) bool {
		wire, err := json.Marshal(result)
		return err == nil && len(wire) <= limit
	}
	if tool == "semantic.discovery.assess" && !result.IsError && manifest.CodelistEnabled() {
		// Leave room for the SDK framing added after this middleware.
		withEnvelope := func() bool { return fits(s.batchPageBytes() - summaryEnvelopeReserve) }
		if !withEnvelope() {
			fitAssessment(body, withEnvelope)
		}
	}
	if fits(s.batchPageBytes()) {
		if result.Meta != nil {
			result.Meta[batchLimitMeta] = s.batchPageBytes()
		}
		return result
	}
	return batchLimitResult(tool, result)
}

func (s *workflowServer) batchPageBytes() int {
	if limit := s.summaryLimits.BatchMaxResultBytes; limit != 0 {
		return limit
	}
	return analysis.BatchMaxResultBytes
}

func (s *workflowServer) recordBatchChatCall(ctx context.Context, i orchestration.Identity, id, operation string) error {
	if store, ok := s.analysisService.Admission.(analysis.BatchUsageStore); ok {
		limit := s.summaryLimits.BatchProviderDispatches
		if limit == 0 {
			limit = analysis.DefaultBatchProviderDispatches
		}
		return store.RecordBatchChatCall(ctx, analysis.IdentityScope(i), id, operation, limit)
	}
	return nil
}

func batchLimitResult(tool string, result *mcp.CallToolResult) *mcp.CallToolResult {
	original, _ := result.StructuredContent.(nextstep.Object)
	id, _ := original["analysisId"].(string)
	const code = nextstep.BatchResultLimit
	body := nextstep.Object{"code": code, "retryable": false, "next": nextstep.BatchBlock(code)}
	if analysis.ValidateID(id) == nil {
		body["analysisId"] = id
	}
	if tool == "ouf.wait" {
		body["changed"], body["observation"] = false, nil
	}
	text := batchErrorText(body, func(string) bool { return true })
	return &mcp.CallToolResult{IsError: true, StructuredContent: body, Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}

func batchUnavailable(id string) *mcp.CallToolResult {
	body := nextstep.Object{"code": nextstep.BatchUnavailable, "retryable": false}
	if id != "" {
		body["analysisId"] = id
	}
	return markBatchResult(workflowError(body))
}

func (s *workflowServer) batchPreview(ctx context.Context, c manifest.Capability, checksum string, input nextstep.Object, service *orchestration.Service) (*mcp.CallToolResult, any, error) {
	const limit = 1
	asset, _ := input["assetId"].(string)
	profile, _ := input["profileId"].(string)
	raw, _ := json.Marshal(nextstep.Object{"assetId": asset, "profileId": profile, "view": "COLUMNS", "offset": 0, "limit": limit})
	result, _, err := invoke(ctx, c, checksum, raw, service, 1, 1<<20)
	if err != nil || result == nil || result.IsError {
		return result, nil, err
	}
	if len(result.Content) != 1 {
		return analysisReadError(analysis.ErrProfile), nil, nil
	}
	content, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		return analysisReadError(analysis.ErrProfile), nil, nil
	}
	pin, err := analysis.BatchPreviewProfile([]byte(content.Text), asset, profile, limit)
	if err != nil {
		return analysisReadError(err), nil, nil
	}
	// Only owner-verified immutable profile metadata crosses the MCP boundary.
	result.Content = nil
	result.StructuredContent = pin
	return result, nil, nil
}

// csvReopening is a file work without a live mandate, after a policy change
// that analysis.SettleEpoch could not settle or once its time is over. The old analysis stays closed. A new one
// starts from the file, under the current permissions, unless a proposal was
// already sent. Then only its practice can be read.
type csvReopening struct {
	next nextstep.Object
	sent *analysis.CSVRevision
}

func (csvReopening) Error() string { return analysis.ErrEpochChanged.Error() }
func (csvReopening) Unwrap() error { return analysis.ErrEpochChanged }

func (s *workflowServer) batchStartForRead(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, id string) (analysis.BatchStart, bool, error) {
	store, ok := c.Store.(analysis.BatchStore)
	if !ok || analysis.ValidateID(id) != nil {
		return analysis.BatchStart{}, false, nil
	}
	sum, err := c.Manifest.Checksum()
	if err != nil {
		return analysis.BatchStart{}, false, err
	}
	start, err := store.ReadBatchStart(ctx, analysis.IdentityScope(i), id, sum)
	if errors.Is(err, analysis.ErrScope) {
		return analysis.BatchStart{}, false, nil
	}
	if err != nil {
		return analysis.BatchStart{}, false, err
	}
	if start, err = c.SettleEpoch(ctx, i, start); err == nil {
		err = csvOver(ctx, c, i, start)
	}
	return start, true, s.csvReopen(ctx, c, i, start, err)
}

// csvOver closes a file work whose time is over once its proposal was sent.
// The practice goes on by itself, and a load can be looked for days later.
func csvOver(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, start analysis.BatchStart) error {
	if !start.MandateOver(time.Now()) {
		return nil
	}
	head, err := csvHead(ctx, c, i, start)
	if err == nil && head != nil && (head.Sent() || head.AllRowsQuarantined()) {
		err = analysis.ErrEpochChanged
	}
	return err
}

func csvHead(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, start analysis.BatchStart) (*analysis.CSVRevision, error) {
	store, ok := c.Store.(interface {
		CSVHead(context.Context, analysis.Scope, string) (*analysis.CSVRevision, error)
	})
	if !ok {
		return nil, analysis.ErrEpochChanged
	}
	return store.CSVHead(ctx, analysis.IdentityScope(i), start.ID)
}

// startFailure answers for every caller that could not open an analysis.
func (s *workflowServer) startFailure(ctx context.Context, id string, err error) *mcp.CallToolResult {
	if d := orchestration.DecisionFromError(err); d.Action() == orchestration.Wait {
		return s.tableMCPError(ctx, id, err)
	}
	result := batchReadFailure(id, err)
	if held := (*analysis.RightsHeldError)(nil); errors.As(err, &held) {
		result.Meta[batchNextMeta] = s.engine(ctx).RightsHeld(id, held.CapabilityID, held.Reason)
	}
	return result
}

// resumedPlan tells the person when a plan led to the work already open.
func resumedPlan(start analysis.BatchStart, result *mcp.CallToolResult) *mcp.CallToolResult {
	if start.Resumed {
		nextstep.CSVResumed(result.Meta[batchNextMeta])
	}
	return result
}

// csvReopen gives a closed file work its way out, and leaves any other error.
func (s *workflowServer) csvReopen(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, start analysis.BatchStart, err error) error {
	if !errors.Is(err, analysis.ErrEpochChanged) || start.CSV == nil && !start.ReaderOpening {
		return err
	}
	head, err := csvHead(ctx, c, i, start)
	if err != nil {
		return err
	}
	if head != nil && (head.Sent() || head.AllRowsQuarantined()) {
		return csvReopening{s.engine(ctx).CSVSentRead(start), head}
	}
	return csvReopening{next: s.engine(ctx).CSVReopen(start)}
}

func (s *workflowServer) batchReadSelector(ctx context.Context, tool string, args nextstep.Object) bool {
	if batchInput(tool, args) {
		return true
	}
	id, _ := args["analysisId"].(string)
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	if tool != "source.analysis.read" || s.analysisService == nil || analysis.ValidateID(id) != nil {
		return false
	}
	store, ok := s.analysisService.Admission.(analysis.BatchStore)
	if !ok {
		return false
	}
	sum, err := s.manifest.Checksum()
	if err != nil {
		return false
	}
	_, err = store.ReadBatchStart(ctx, analysis.IdentityScope(i.Identity), id, sum)
	return err == nil
}
