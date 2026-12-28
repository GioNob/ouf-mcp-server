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
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func rowView(v any) bool { return v == "ROW_MODEL" || v == "SEARCH" || v == "COMPARE" }

func (s *workflowServer) rowStation(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, start analysis.BatchStart, input nextstep.Object, plan bool) *mcp.CallToolResult {
	id := start.ID
	var a analysis.RowAction
	raw, err := json.Marshal(input)
	if err != nil || json.Unmarshal(raw, &a) != nil || credentialText(a.Term) || credentialText(a.Reason) || a.Offset < 0 || a.Alternative < 0 || (a.View == "" && a.RowAction == "" && len(input) > 1) {
		return batchReadFailure(id, analysis.ErrInvalid)
	}
	if !plan && start.Row.Contracts.Model != "" && a.RowAction == "" && (a.View == "" || a.View == "ROW_MODEL") {
		a.View = "ROW_MODEL"
		if pending := start.Row.Pending; pending.View != "" && a.Offset == 0 {
			if a.ExpectedRevision != 0 && a.ExpectedRevision != start.Row.Current.Revision {
				return batchReadFailure(id, analysis.ErrConflict)
			}
			a.View, a.Term, a.Offset, a.Alternative = pending.View, pending.Term, pending.Offset, pending.Alternative
			a.ExpectedRevision = start.Row.Current.Revision
		}
	}
	var page *mcp.CallToolResult
	result, err := c.RowStep(ctx, i, start, a, func(r analysis.RowResult) (int, error) {
		page = s.projectRow(ctx, start, a, false, r)
		if page.IsError {
			return 0, analysis.ErrInvalid
		}
		data := page.StructuredContent.(nextstep.Object)["data"].(nextstep.Object)
		if data["hasMore"] == true {
			return a.Offset + len(data["items"].([]map[string]any)), nil
		}
		return 0, nil
	})
	if page != nil && page.IsError {
		return page
	}
	if err != nil {
		if due, end, ok := start.RowWait(err); ok {
			return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode, "state": "RUNNING"}, s.engine(ctx).CSVSentWait(id, due, end))
		}
		var refusal *analysis.CodelistAbstention
		if errors.As(err, &refusal) {
			if refusal.Summary.V2() {
				return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode, "items": []any{chatSummary(refusal.Summary)}}, s.engine(ctx).BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false))
			}
			return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode, "code": refusal.Error(), "items": []analysis.CodelistSummary{refusal.Summary}}, nextstep.ManualBlock(refusal.Error(), "Rivedi la proposta e richiedi una nuova verifica.", "AGENT"))
		}
		result := s.startFailure(ctx, id, err)
		if analysis.ProposalRefused(err) {
			next := s.engine(ctx).BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false)
			next["userMessage"] = "La proposta non è stata accettata. Rileggo la pratica per prepararne un’altra."
			result.Meta[batchNextMeta] = next
		}
		return result
	}
	if page != nil {
		page.StructuredContent.(nextstep.Object)["station"] = result.Progress.Current.Station
		return page
	}
	return s.projectRow(ctx, start, a, plan, result)
}

func (s *workflowServer) projectRow(ctx context.Context, start analysis.BatchStart, a analysis.RowAction, plan bool, result analysis.RowResult) *mcp.CallToolResult {
	id := start.ID
	if result.Model == nil {
		p := result.Progress
		if len(p.CodelistSummaries) > 0 {
			if a.ExpectedRevision != 0 && a.ExpectedRevision != p.Current.Revision || a.Offset < 0 || a.Offset >= len(p.CodelistSummaries) || a.View == "SEARCH" || a.View == "COMPARE" {
				return batchReadFailure(id, analysis.ErrCursor)
			}
			data := nextstep.Object{"status": p.Status, "version": p.OwnerVersion, "readingHash": p.Current.ReadingHash}
			body := nextstep.Object{"mode": analysis.BatchMode, "analysisId": id, "station": p.Current.Station, "revision": p.Current.Revision, "basisHash": p.Current.BasisHash, "data": data}
			engine := s.engine(ctx)
			items := make([]any, len(p.CodelistSummaries))
			for n, summary := range p.CodelistSummaries {
				items[n] = chatSummary(summary)
				if summary.V2() {
					projectVocabularyBasis(ctx, body)
					delete(data, "readingHash")
				}
			}
			for end := min(len(p.CodelistSummaries), a.Offset+analysis.BatchMaxItems); end > a.Offset; end-- {
				next := engine.RowNext(id, p, time.UnixMilli(start.Mandate.BoundView().ExpiresAtMs))
				data["items"], data["hasMore"] = items[a.Offset:end], end < len(p.CodelistSummaries)
				if end < len(p.CodelistSummaries) {
					next = engine.BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL", "offset": end, "expectedRevision": p.Current.Revision}, false)
				}
				if batchFits(body, next, min(analysis.BatchMaxResultBytes, s.batchPageBytes())) {
					return localBatchResult(body, next)
				}
			}
			return batchReadFailure(id, analysis.ErrCapacity)
		}
		body := nextstep.Object{"mode": analysis.BatchMode, "analysisId": id, "station": p.Suspended, "data": nextstep.Object{"state": p.Suspended, "version": p.OwnerVersion}}
		return localBatchResult(body, s.engine(ctx).BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false))
	}
	if plan {
		result.Receipt = result.Progress.Initial
	}
	receipt := result.Receipt
	data := nextstep.Object{}
	body := nextstep.Object{"mode": analysis.BatchMode, "analysisId": id, "revisionScope": "ROW_MODEL", "revision": receipt.Revision, "basisHash": receipt.BasisHash, "station": receipt.Station, "data": data}
	if receipt.ReadingHash != "" {
		data["readingHash"] = receipt.ReadingHash
	}
	e := s.engine(ctx)
	next := e.RowNext(id, result.Progress, time.UnixMilli(start.Mandate.BoundView().ExpiresAtMs))
	if plan || a.RowAction != "" {
		if receipt != result.Progress.Current {
			next = e.BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false)
		}
		return localBatchResult(body, next)
	}
	m, p := result.Model, result.Progress
	data["modelId"], data["status"], data["planHash"] = p.ModelID, m.Result.Status, p.PlanHash
	data["profileHash"], data["schemaHash"], data["catalogHash"] = p.ProfileHash, m.Source.SchemaHash, p.CatalogHash
	data["grain"] = m.Plan.Grain
	if p.Contracts.Model != "" {
		data["contract"] = p.Contracts.Model
	}

	if !manifest.CodelistEnabled() && p.Reason != "" {
		data["proposalComment"] = p.Reason
	}
	if ch := m.Plan.Change; ch != nil {
		data["change"] = nextstep.Object{"previousRevision": ch.PreviousRevision, "kind": ch.Kind, "source": ch.Source}
		if !manifest.CodelistEnabled() {
			change := data["change"].(nextstep.Object)
			change["question"], change["answer"] = ch.Question, ch.Answer
		}
		if p.Contracts.Model != "" {
			change := data["change"].(nextstep.Object)
			change["previousBasisHash"] = ch.PreviousBasisHash
			change["newCollisions"] = ch.NewCollisions
		}
	}
	if m.Result.Approval != nil {
		data["receiptRef"] = m.Result.Approval.ReceiptRef
	}
	var obligations, failures []nextstep.Object
	for _, rule := range m.Result.Rules {
		switch rule.Status {
		case "DEFERRED":
			obligations = append(obligations, nextstep.Object{"owner": rule.Owner, "phase": rule.Phase, "code": rule.Code, "obligation": rule.Obligation})
		case "FAIL":
			failures = append(failures, nextstep.Object{"code": rule.Code})
			if !manifest.CodelistEnabled() {
				failures[len(failures)-1]["counterexample"] = rule.Counterexample
			}
		}
	}
	data["obligations"] = obligations
	if len(failures) > 0 {
		data["failures"] = failures
	}
	if a.View == "STATUS" {
		return localBatchResult(body, next)
	}
	if a.View == "" || a.View == "ROW_MODEL" {
		a.View = "ROW_MODEL"
		a.Alternative = p.Alternative
	}
	if h := m.AlternativeHash(a.Alternative); h != "" {
		data["alternativeHash"] = h
	}
	items := result.Items(a)
	if a.Offset > len(items) || a.Offset != 0 && a.Offset == len(items) {
		return batchReadFailure(id, analysis.ErrInvalid)
	}
	limit := min(len(items), a.Offset+analysis.BatchMaxItems)
	for end := limit; end >= min(a.Offset+1, limit); end-- {
		data["items"], data["offset"], data["hasMore"] = items[a.Offset:end], a.Offset, end < len(items)
		pageNext := next
		if end < len(items) {
			args := nextstep.Object{"analysisId": id, "view": a.View, "expectedRevision": m.Revision, "offset": end}
			if a.Term != "" {
				args["term"] = a.Term
			}
			if a.View == "COMPARE" {
				args["alternative"] = a.Alternative
			}
			pageNext = e.BatchPageNext(args, false)
		}
		if batchFits(body, pageNext, min(analysis.BatchMaxResultBytes, s.batchPageBytes())) {
			return localBatchResult(body, pageNext)
		}
	}
	return markBatchResult(batchLimitResult("source.analysis.read", &mcp.CallToolResult{StructuredContent: body}))
}
