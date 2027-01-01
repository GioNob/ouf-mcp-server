package kernel

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const TableReviewOwnerPath = "/api/internal/v1/mcp/table-review/"
const tableDraftView = "TABLE_DRAFT"
const tableDetailView = "TABLE_DETAIL"

func tableReadArgs(id string) nextstep.Object {
	return nextstep.Object{"analysisId": id, "view": tableDraftView}
}

func tableReviewDisabled() nextstep.Object {
	return nextstep.ManualBlock(analysis.ErrTableReviewDisabled.Error(), "La revisione tabellare non è attiva. Puoi procedere con il caricamento di un file CSV.", "HUMAN_THS")
}

func (s *workflowServer) tableNext(ctx context.Context, d analysis.TableDraft) nextstep.Object {
	if d.Start.CSV == nil && d.Phase != "CONFIRMED" && !analysis.TableReviewEnabled() {
		return tableReviewDisabled()
	}
	engine := s.engine(ctx)
	m := d.Start.Mandate
	if d.Reason == analysis.CSVCheckCatalog {
		return engine.BatchStatusNext(d.AnalysisID, nextstep.AnalysisRunning, d.Created, d.Due)
	}
	if d.Reason != "" {
		if d.Reason == analysis.TableAssessBindingStale {
			if d.StaleAssessment != nil {
				return s.tableAssessNext(ctx, d.StaleAssessment.RecoveryInput())
			}
			if len(d.AllowedActions) == 1 && d.AllowedActions[0] == "submit" {
				d.Reason = ""
				return s.tableNext(ctx, d)
			}
		}
		if d.Reason == analysis.TableBatchDisabled {
			return nextstep.BatchBlock(d.Reason)
		}
		if d.Start.CSV != nil && d.CSVState == "" && d.Start.Opened != "" && analysis.RightsMoved(d.Reason) {
			// The mandate belongs to the previous permissions and nothing was
			// sent: the saved file opens again under the ones of now.
			return engine.CSVReopen(d.Start)
		}
		if d.Start.CSV != nil && d.Phase == "BLOCKED" {
			next := engine.BatchStatusNext(d.AnalysisID, d.Reason, d.Created)
			if next["action"] == "BLOCKED" {
				d.Start.TableBlock = d.Reason
				next["userMessage"] = nextstep.CSVStopReason(d.Start) + "Verifica la pratica nella THS."
			}
			return next
		}
		if d.Reason == "MANDATE_REVOKED" || d.Reason == "MANDATE_EXPIRED" {
			return nextstep.ManualBlock(d.Reason, "Verifica l’autorizzazione della revisione.", "HUMAN_THS")
		}
		return engine.BatchStatusNext(d.AnalysisID, d.Reason, d.Created)
	}
	if d.Phase != "CONFIRMED" && m.State != "PENDING" && (m.State != "ACTIVE" || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs) {
		code := m.Reason
		if code == "" {
			code = "MANDATE_EXPIRED"
		}
		if d.Start.CSV != nil {
			return nextstep.ManualBlock(code, nextstep.CSVStopReason(d.Start)+"Verifica la pratica nella THS.", "HUMAN_THS")
		}
		return nextstep.ManualBlock(code, "Verifica l’autorizzazione della revisione.", "HUMAN_THS")
	}
	switch d.Phase {
	case "ROW_CLASSES", "DISCOVERY":
		return engine.BatchStatusNext(d.AnalysisID, nextstep.AnalysisRunning, d.Created, d.Due)
	case "CLASS_CHOICE":
		if d.Start.CSV != nil {
			return engine.CSVDecision(d)
		}
		return engine.BatchDecisionNext(d.AnalysisID, d.ReviewID, d.Revision, 0, "", "TABLE_ROW_CLASS_REQUIRED")
	case "DRAFT", "SUBMITTED":
		if d.Start.CSV != nil {
			if d.RowClass.ClassRef == "" {
				if len(d.Items) == 0 {
					return engine.BatchPageNext(tableReadArgs(d.AnalysisID), false)
				}
				return engine.CSVDecision(d)
			}
			if d.CSVState != "" && !analysis.CSVEditable(d.CSVState) {
				return engine.BatchPageNext(nextstep.Object{"analysisId": d.AnalysisID, "view": "ROW_MODEL"}, false)
			}
			if len(d.Items) == 0 {
				return engine.BatchPageNext(tableReadArgs(d.AnalysisID), false)
			}
			if d.CSVRepeated != nil && !d.Start.CSV.ReviewMeanings() {
				return engine.CSVKeyDecision(analysis.CSVCommand{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision}, &analysis.CSVKeyPropertyError{ReviewID: d.ReviewID, Cause: analysis.ErrCSVPropertyRepeated, Repeated: d.CSVRepeated, ReviewScope: d.ReviewScope}, false)
			}
			if step := engine.CSVMeaningDecision(d); step != nil {
				return step
			}
			if !d.Start.CSV.ReviewMeanings() && d.Terms != nil && !d.Terms.Active() && (d.Terms.Command.ExpectedRevision == d.Revision || d.Terms.Search != nil || d.Terms.Reason == "CSV_TERM_PROOF_REQUIRED") {
				return engine.CSVTermAlternatives(d)
			}
			return engine.CSVDecision(d)
		}
		pending := d.Phase == "SUBMITTED" && !d.Due.IsZero()
		if pending && (!d.SemanticReviewRequired || s.analysisService != nil && s.analysisService.HasTableReviewProof != nil && s.analysisService.HasTableReviewProof(d.AnalysisID)) {
			return engine.BatchStatusNext(d.AnalysisID, nextstep.AnalysisRunning, d.Created, d.Due)
		}
		link := tableReviewURL(d.ReviewOrigin, d.ReviewID)
		if link == "" || d.ReviewOrigin != analysis.TableReviewOrigin() {
			return nextstep.BatchBlock("TABLE_REVIEW_URL_UNAVAILABLE")
		}
		next := s.waits.signer.TableReview(waitBinding(ctx), d.AnalysisID, d.Revision, d.Phase, link, time.UnixMilli(m.BoundView().ExpiresAtMs))
		if pending && next["actor"] == "HUMAN_THS" {
			next["userMessage"] = "Riapri la revisione nella THS per consentire la prosecuzione della verifica."
		}
		return next
	case "CONFIRMED":
		return nextstep.ManualBlock("SOURCE_METADATA_REQUIRED", "Completa sourceId, name e owner e usa source.onboarding.create con analysisId e commandKey.", "AGENT")
	default:
		return nextstep.BatchBlock("TABLE_DISCOVERY_BLOCKED")
	}
}

func (s *workflowServer) tableAssessNext(ctx context.Context, input analysis.TableAssessInput) nextstep.Object {
	raw, _ := json.Marshal(input)
	var args nextstep.Object
	_ = json.Unmarshal(raw, &args)
	return s.engine(ctx).TableAssessNext(args)
}

func tableReviewURL(configuredOrigin, id string) string {
	origin, err := url.Parse(configuredOrigin)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		(origin.Path != "" && origin.Path != "/") || origin.RawQuery != "" || origin.Fragment != "" || !analysis.CanonicalUUID(id) {
		return ""
	}
	origin.Path = "/trusted-human/table-review/"
	origin.RawQuery = url.Values{"tableReviewId": {id}}.Encode()
	return origin.String()
}

func tableDraftBinding(id, view string) string {
	return analysis.Digest([]any{"ouf.analysis.table-draft.v1", id, view})
}

func (s *workflowServer) tablePage(ctx context.Context, store analysis.TableStore, scope analysis.Scope, id, review, view, cursor string, limit int) (analysis.TableDraft, error) {
	var p analysis.Position
	p.Last = -1
	binding := tableDraftBinding(id+review, view)
	if cursor != "" {
		pos, err := analysis.OpenPosition(cursor, s.key, scope, binding, time.Now())
		if err != nil {
			return analysis.TableDraft{}, err
		}
		if pos.Seq < 1 || pos.Last < 0 || pos.Last >= 1024 || pos.Limit != limit {
			return analysis.TableDraft{}, analysis.ErrCursor
		}
		p = pos
	}
	readLimit := 0
	if limit > 0 {
		readLimit = limit + 1
	}
	return store.ReadTableDraft(ctx, scope, id, review, s.manifestChecksum, p.Last, readLimit, p.Seq)
}

func (s *workflowServer) tableCursor(scope analysis.Scope, id, review, view string, revision int64, last, limit int) string {
	p := analysis.Position{Seq: revision, Last: last, Limit: limit, Expires: time.Now().Add(time.Duration(s.summaryLimits.SummaryCursorSeconds) * time.Second).Unix()}
	return p.Token(s.key, scope, tableDraftBinding(id+review, view))
}

func tableBody(d analysis.TableDraft) nextstep.Object {
	state := d.Phase
	switch state {
	case "ROW_CLASSES", "DISCOVERY":
		state = "RUNNING"
	case "CLASS_CHOICE":
		state = "READY_FOR_DECISION"
	case "SUBMITTED":
		state = "COMPLETE"
		if !d.Due.IsZero() {
			state = "RUNNING"
		}
	case "DRAFT", "CONFIRMED":
		state = "COMPLETE"
	}
	body := nextstep.Object{"analysisId": d.AnalysisID, "mode": analysis.BatchMode, "view": tableDraftView,
		"revisionScope": "TABLE_DRAFT", "revision": d.Revision, "phase": d.Phase, "state": state, "counts": d.Counts, "tableDraft": projectTableDraft(d), "batchId": d.ReviewID,
		"observationVersion": tableObservationVersion(d.AnalysisID, d.Revision, d.Phase)}
	if d.Reason == analysis.TableBatchDisabled {
		body["code"], body["retryable"] = d.Reason, false
	}
	return body
}

func tableObservationVersion(id string, revision int64, phase string) string {
	return nextstep.TableObservationVersion(id, revision, phase)
}

type tableClassProjection struct {
	Preferred      *analysis.TableClassCandidate  `json:"preferred,omitempty"`
	Alternatives   []analysis.TableClassCandidate `json:"alternatives"`
	RecommendedRef string                         `json:"recommendedRef,omitempty"`
	ClassRef       string                         `json:"classRef,omitempty"`
	Status         string                         `json:"status,omitempty"`
	Reason         string                         `json:"reason,omitempty"`
}

func projectTableClass(row analysis.TableRowClass) tableClassProjection {
	out := tableClassProjection{
		Alternatives: []analysis.TableClassCandidate{}, ClassRef: row.ClassRef,
		RecommendedRef: row.RecommendedRef, Status: row.State, Reason: row.Reason,
	}
	preferred := row.ClassRef
	if preferred == "" {
		preferred = row.RecommendedRef
	}
	for _, candidate := range row.Candidates {
		candidate.Evidence, candidate.Gaps, candidate.Published = nil, nil, nil
		if candidate.ClassRef == preferred {
			out.Preferred = &candidate
		}
		if candidate.ClassRef != preferred || row.State == "ABSTAIN" {
			out.Alternatives = append(out.Alternatives, candidate)
		}
	}
	return out
}

// Preview approval alone cannot authorize a CSV sample. D-169 starts every
// leaf restricted and the draft carries no verified THS opening.
func projectTableItem(d analysis.TableDraft, item analysis.TableItem) analysis.TableItem {
	if d.Start.CSV.ReviewMeanings() {
		refused := item.Disposition.ReasonCode == analysis.CSVCandidateRefused
		item.Disposition = analysis.TableDisposition{Kind: "OPEN"}
		if refused {
			item.Disposition.ReasonCode = analysis.CSVCandidateRefused
			item.Disposition.Reason = "Il servizio ha rifiutato la verifica della colonna. Puoi cambiare ricerca o lasciarla fuori dalla scheda."
		}
		item.EvidenceRefs = []string{}
		item.Examples = []json.RawMessage{}
		item.Reading = d.Start.CSV.CSVMissedReading(item.Ordinal)
		item.SearchedIntents = nil
		return item
	}
	if item.Reading == "" {
		item = d.Start.CSV.CSVReadings([]analysis.TableItem{item})[0]
	}
	item = chatTableItem(item)
	if d.Start.CSV != nil && d.Start.CSV.Pin.TypedColumns != nil {
		if p := item.Disposition.Preferred; p != nil {
			p.Transform = analysis.TableTransform{}
		}
		for n := range item.Disposition.Alternatives {
			item.Disposition.Alternatives[n].Transform = analysis.TableTransform{}
		}
	}
	item.Disposition = item.Disposition.SafeMeanings()
	if d.RowClass.Pipeline != nil && manifest.CodelistEnabled() {
		// D-179 asks for the meaning only. Keep the receipt and selector
		// in the private checkpoint, including on TABLE_DETAIL.
		hide := func(c *analysis.TableCandidate) {
			if c == nil {
				return
			}
			c.BindingHash, c.AssessmentBinding = "", analysis.TableAssessmentBinding{}
			if c.Codelist != nil {
				c.Codelist = nil
				item.Disposition.Reason = vocabularyPending
			}
		}
		hide(item.Disposition.Preferred)
		for i := range item.Disposition.Alternatives {
			hide(&item.Disposition.Alternatives[i])
		}
	}
	if stage, cause := d.RowClass.Pipeline.Outcome(item.Ordinal); stage > 0 && cause != "" && (item.Disposition.Kind == "OPEN" || item.Disposition.ReasonCode == analysis.CSVMeaningRequired && item.Disposition.Reason != vocabularyPending) {
		item.Disposition.Reason = fmt.Sprintf("Punto %d · %s", stage, cause)
	}
	if !manifest.CodelistEnabled() {
		// SafeMeanings already cloned the alternatives.
		if p := item.Disposition.Preferred; p != nil {
			c := p.WithoutVocabularyOffer()
			item.Disposition.Preferred = &c
		}
		for i, c := range item.Disposition.Alternatives {
			item.Disposition.Alternatives[i] = c.WithoutVocabularyOffer()
		}
	}
	return item
}

type draftFields analysis.TableDraft

type tableDraftProjection struct {
	draftFields
	RowClass tableClassProjection `json:"rowClass"`
}

func projectTableDraft(d analysis.TableDraft) any {
	if d.Start.CSV != nil && d.Start.CSV.Pin.CodelistV2() {
		d.CatalogHash, d.MappingHash, d.ProfileRef = "", "", nil
	}
	d.Items = slices.Clone(d.Items)
	for n, item := range d.Items {
		d.Items[n] = projectTableItem(d, item)
	}
	return tableDraftProjection{draftFields(d), projectTableClass(d.RowClass)}
}

func compactTableHeader(d *analysis.TableDraft) {
	d.Truncated = true
	d.RowClass.Candidates = slices.Clone(d.RowClass.Candidates)
	for n := range d.RowClass.Candidates {
		candidate := &d.RowClass.Candidates[n]
		candidate.Evidence, candidate.Gaps, candidate.Publication = nil, nil, nil
		var definition string
		if json.Unmarshal(candidate.Definition, &definition) == nil && definition != "" {
			candidate.Definition, _ = json.Marshal(batchTextPrefix(definition, 80))
		} else {
			candidate.Definition = nil
		}
	}
	d.RowClass.Reason = ""
}

func compactTableItem(item *analysis.TableItem, short bool) {
	item.Truncated = true
	item.Examples = []json.RawMessage{}
	item.Disposition.Alternatives = nil
	if p := item.Disposition.Preferred; p != nil {
		copy := *p
		copy.Evidence, copy.Gaps, copy.ReasonCodes = nil, nil, nil
		item.Disposition.Preferred = &copy
	}
	if short {
		// TABLE_DETAIL retains the full history if even one item is too large.
		item.SearchedIntents = nil
		item.Name = batchTextPrefix(item.Name, 160)
		item.Disposition.Reason = batchTextPrefix(item.Disposition.Reason, 120)
		item.Disposition.Proposal = nil
		item.Disposition.Group = nil
		if p := item.Disposition.Preferred; p != nil {
			p.Path = nil
			p.SubjectRef = ""
		}
	}
}

// The key summary in next already repeats the counts of a complete table. They
// must not split in two a page that would otherwise hold every column.
func (s *workflowServer) packTablePage(d analysis.TableDraft, limit int, cursor func(int) string, fits func(analysis.TableDraft) bool) (analysis.TableDraft, error) {
	bare := d
	d.Items = slices.Clone(d.Items)
	d.ProjectKeyCounts(d.Items)
	page, err := s.packTableItems(d, limit, cursor, fits)
	if d.Start.CSV == nil || err == nil && page.NextCursor == "" {
		return page, err
	}
	if short, shortErr := s.packTableItems(bare, limit, cursor, fits); shortErr == nil && (err != nil || short.NextCursor == "") {
		return short, nil
	}
	return page, err
}

func (s *workflowServer) packTableItems(d analysis.TableDraft, limit int, cursor func(int) string, fits func(analysis.TableDraft) bool) (analysis.TableDraft, error) {
	rows := d.Start.CSV.CSVReadings(d.Items)
	d.Items = []analysis.TableItem{}
	setCursor := func(last int) {
		if last < d.Counts.Total-1 {
			d.NextCursor = cursor(last)
		} else {
			d.NextCursor = ""
		}
	}
	compactHead := func() bool {
		if !d.Truncated {
			compactTableHeader(&d)
			return true
		}
		row := projectTableClass(d.RowClass)
		if len(row.Alternatives) > 1 {
			ref := row.Alternatives[len(row.Alternatives)-1].ClassRef
			// When abstaining, keep the recommendation as a selectable option.
			if row.Status == "ABSTAIN" && ref == row.RecommendedRef {
				ref = row.Alternatives[len(row.Alternatives)-2].ClassRef
			}
			d.RowClass.Candidates = slices.DeleteFunc(d.RowClass.Candidates, func(c analysis.TableClassCandidate) bool { return c.ClassRef == ref })
			return true
		}
		if d.RowClass.RecommendedRef != "" && d.RowClass.ClassRef != "" {
			d.RowClass.RecommendedRef = ""
			return true
		}
		if row.Preferred != nil && row.Status != "ABSTAIN" {
			d.RowClass.Candidates = slices.DeleteFunc(d.RowClass.Candidates, func(c analysis.TableClassCandidate) bool {
				return c.ClassRef == row.Preferred.ClassRef
			})
			return true
		}
		if d.RowClass.RecommendedRef != "" {
			d.RowClass.RecommendedRef = ""
			return true
		}
		for n := range d.RowClass.Candidates {
			if d.RowClass.Candidates[n].Definition != nil {
				d.RowClass.Candidates[n].Definition = nil
				return true
			}
		}
		// Once a CSV row class is selected, even the last alternative may
		// fill the page by itself. TABLE_DETAIL retains the class list.
		// The decision was computed from the full snapshot before packing.
		if d.Start.CSV != nil && d.Phase == "DRAFT" && d.RowClass.ClassRef != "" && len(d.RowClass.Candidates) > 0 {
			d.RowClass.Candidates = nil
			return true
		}
		if d.RowClass.ClassRef != "" {
			d.RowClass.ClassRef = ""
			return true
		}
		return false
	}
	for _, item := range rows[:min(limit, len(rows))] {
		// The choice list already carries every selectable reference. Keep
		// full assessment evidence in TABLE_DETAIL, outside the decision page.
		if item.Disposition.ReasonCode == analysis.CSVMeaningRequired {
			// Keep the structural offers beside the corresponding meanings.
			offer := func(c analysis.TableCandidate) bool {
				return manifest.CodelistEnabled() && c.Codelist != nil && len(c.Codelist.Schemes) > 0
			}
			if p := item.Disposition.Preferred; p != nil && !offer(*p) {
				item.Disposition.Preferred = nil
			}
			item.Disposition.Alternatives = slices.DeleteFunc(slices.Clone(item.Disposition.Alternatives), func(c analysis.TableCandidate) bool { return !offer(c) })
			item.EvidenceRefs = []string{}
			item.Truncated = true
		}
		minimalItem := false
		for attempt := 0; ; attempt++ {
			previous := d.NextCursor
			d.Items = append(d.Items, item)
			setCursor(item.Ordinal)
			if fits(d) {
				break
			}
			if len(d.Items) == 1 && attempt == 0 && manifest.CodelistEnabled() {
				d.Items[0] = chatTableItem(item)
				choices := &d.Items[0].Disposition
				candidates := []*analysis.TableCandidate{choices.Preferred}
				for i := range choices.Alternatives {
					candidates = append(candidates, &choices.Alternatives[i])
				}
				if fitSchemes(func() bool { return fits(d) }, candidates...) {
					break
				}
				item = d.Items[0]
			}
			d.Items = d.Items[:len(d.Items)-1]
			d.NextCursor = previous
			if len(d.Items) > 0 {
				return d, nil
			}
			switch {
			case attempt < 2:
				compactTableItem(&item, attempt == 1)
			case compactHead():
			case !minimalItem:
				minimalItem = true
				item.Disposition = analysis.TableDisposition{Kind: item.Disposition.Kind, ReasonCode: item.Disposition.ReasonCode, MeaningOptions: slices.Clone(item.Disposition.MeaningOptions)}
				for n := range item.Disposition.MeaningOptions {
					o := &item.Disposition.MeaningOptions[n]
					o.AssessRef = analysis.MeaningHandle(o.AssessRef)
					o.TermRef = batchTextPrefix(o.TermRef, 48)
					o.Label = batchTextPrefix(o.Label, 20)
					o.Definition = batchTextPrefix(o.Definition, 24)
					o.Truncated = true
				}
				item.EvidenceRefs = []string{}
			default:
				return d, analysis.ErrCapacity
			}
		}
	}
	for !fits(d) {
		if !compactHead() {
			return d, analysis.ErrCapacity
		}
	}
	return d, nil
}

func (s *workflowServer) readTableMCP(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, id, view, cursor string) *mcp.CallToolResult {
	store, ok := c.Store.(analysis.TableStore)
	if !ok {
		return batchUnavailable(id)
	}
	if view == "" {
		view = tableDraftView
	}
	limit := analysis.BatchMaxItems
	if view == "STATUS" {
		limit = 0
	}
	scope := analysis.IdentityScope(i)
	d, err := s.tablePage(ctx, store, scope, id, "", view, cursor, limit)
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	if d.Reason == analysis.CSVCheckCatalog {
		d, err = c.ResumeCSVCatalog(ctx, i, s.manifestChecksum, d)
		if err != nil {
			return s.tableMCPError(ctx, id, err)
		}
		if d.Phase == "DISCOVERY" && d.Reason == "" {
			// Only the refused candidate was dropped. Show the saved draft.
			if d, err = s.tablePage(ctx, store, scope, id, "", view, cursor, limit); err != nil {
				return s.tableMCPError(ctx, id, err)
			}
		}
	}
	if d, err = c.CheckCSVRowRanges(ctx, i, s.manifestChecksum, d); err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	if view == tableDraftView && d.Start.Mandate.State == "ACTIVE" && time.Now().UnixMilli() < d.Start.Mandate.BoundView().ExpiresAtMs {
		pageSize := len(d.Items)
		d.Items = append(d.Items, d.OtherMeanings...)
		if d, err = c.CheckCSVMeanings(ctx, i, s.manifestChecksum, d); err != nil {
			return s.tableMCPError(ctx, id, err)
		}
		d.OtherMeanings, d.Items = d.Items[pageSize:], d.Items[:pageSize]
		if changed, e := c.AdvanceCSVSearch(ctx, i, s.manifestChecksum, d); e != nil {
			return s.tableMCPError(ctx, id, e)
		} else if changed {
			d, err = s.tablePage(ctx, store, scope, id, "", view, "", limit)
			if err != nil {
				return s.tableMCPError(ctx, id, err)
			}
		}
		// The plan that was waiting for its key goes on by itself. The answer
		// is the one that the agent would have had for that command.
		if cmd := c.ResumeCSVPlan(d); cmd != nil {
			return s.csvStation(ctx, c, i, d.Start, cmd, nil)
		}
	}
	if d.Start.CSV != nil && d.Phase == "DRAFT" && d.CSVState != "" && view == "STATUS" {
		return s.csvStation(ctx, c, i, d.Start, nil, nil)
	}
	decision := d
	if len(d.OtherMeanings) > 0 {
		decision.Items = slices.Concat(d.Items, d.OtherMeanings)
		slices.SortFunc(decision.Items, func(a, b analysis.TableItem) int { return a.Ordinal - b.Ordinal })
	}
	if len(d.Items) > limit && d.Terms != nil && !d.Terms.Active() {
		// Reserve room for navigation, never for a page-local subset of
		// decisions that would be replaced by the continuation cursor.
		decision.Terms = nil
	}
	j := d.Terms
	if cursor == "" && j != nil && j.WatchesCatalog(d.Revision) && slices.Contains(i.Scopes, "ouf.semantic.search") {
		progress, e := c.CSVStep(ctx, i, d.Start, nil)
		if e != nil {
			return s.tableMCPError(ctx, id, e)
		}
		if progress.Terms != nil && (progress.Terms.Active() || !progress.Due.IsZero()) {
			return s.csvPage(ctx, d.Start, progress, nil)
		}
	}
	termsCorrection := manifest.CSVMissingTermsEnabled() && j != nil && !j.Active()
	reviewCorrection := d.Start.CSV != nil && d.CSVState == "CHANGES_REQUESTED"
	multiple := d.Counts.Total > 1 || len(decision.Items) > 1 || d.CSVPrevious.HasProperty
	editable := d.CSVState == "" || analysis.CSVEditable(d.CSVState)
	if d.Start.CSV != nil && d.Phase == "DRAFT" && editable && limit > 0 && (termsCorrection || reviewCorrection || (multiple || d.CSVState == "" && d.Start.CSV.ReviewMeanings()) && d.Terms == nil) {
		csv, ok := c.Store.(analysis.CSVStore)
		if !ok {
			return batchUnavailable(id)
		}
		head, items, prev, e := csv.CSVSnapshot(ctx, scope, id, s.manifestChecksum)
		if e != nil {
			return s.tableMCPError(ctx, id, e)
		}
		if head.Revision != d.Revision || (head.Terms == nil) != (j == nil) || termsCorrection && (head.Terms == nil || head.Terms.Serial != j.Serial) || reviewCorrection && prev == nil {
			return s.tableMCPError(ctx, id, analysis.ErrExpired)
		}
		if prev != nil {
			decision.ReviewScope = prev.TableScope()
		}
		if len(d.Items) <= limit && (d.Start.CSV.ReviewMeanings() || !slices.ContainsFunc(decision.Items, func(item analysis.TableItem) bool { return item.Disposition.NeedsMeaning() })) {
			if termsCorrection {
				decision = d.CSVCorrection(items, prev)
			} else if reviewCorrection {
				decision = d.WithCSVReviewCorrection(items, *prev)
			}
		}
		words := head
		words.CSVState = d.CSVState
		words.CSVPlan = d.CSVPlan
		decision.OtherWordsColumns = words.OtherWords(items, time.Now())
		decision.OtherWordsColumns = decision.OtherWordsColumns[:min(len(decision.OtherWordsColumns), analysis.OtherWordsWidth)]
		decision.RefusedColumns = words.Refusals(items)
		decision.FilterCSVProperties(items, prev)
		if len(d.OtherMeanings) > 0 || termsCorrection || reviewCorrection {
			d.FilterCSVProperties(items, prev)
		}
	}
	if decision.Start.CSV != nil && decision.Phase == "DRAFT" {
		decision.ProposalKey = uuid.NewString()
	}
	next := s.tableNext(ctx, decision)
	if next["reasonCode"] == "CSV_PLAN_REQUIRED" || next["reasonCode"] == "CSV_REVIEW_COLUMNS" || next["reasonCode"] == nextstep.CSVOtherWords {
		d.ProposalKey = decision.ProposalKey
	} else if next["reasonCode"] == "CSV_TERM_PROOF_REQUIRED" {
		d.ProposalKey = s.engine(ctx).CSVPlanKey(d)
	}
	pageNext := func(p analysis.TableDraft) nextstep.Object {
		if next["reasonCode"] == analysis.CSVMeaningRequired || next["reasonCode"] == analysis.CSVMeaningLookup || next["reasonCode"] == nextstep.CSVOtherWords {
			return next
		}
		if p.Start.CSV == nil || p.NextCursor == "" {
			return next
		}
		args := tableReadArgs(p.AnalysisID)
		args["cursor"] = p.NextCursor
		return s.engine(ctx).BatchPageNext(args, false)
	}
	pack := func() (analysis.TableDraft, error) {
		return s.packTablePage(d, limit, func(last int) string {
			return s.tableCursor(scope, id, "", view, d.Revision, last, limit)
		}, func(p analysis.TableDraft) bool {
			return batchFits(tableBody(p), pageNext(p), min(analysis.BatchMaxResultBytes, s.batchPageBytes()))
		})
	}
	page, err := pack()
	// First shorten definitions and combine the action templates. Only
	// split the question if even the minimal page exceeds the wire limit.
	for n := analysis.BatchMaxItems; n > 0 && errors.Is(err, analysis.ErrCapacity) && next["reasonCode"] == analysis.CSVMeaningRequired; n-- {
		next = s.engine(ctx).CSVMeaningDecision(decision, n)
		page, err = pack()
	}
	// The columns left out are asked at the next step.
	for errors.Is(err, analysis.ErrCapacity) && next["reasonCode"] == nextstep.CSVOtherWords && len(decision.OtherWordsColumns) > 1 {
		decision.OtherWordsColumns = decision.OtherWordsColumns[:len(decision.OtherWordsColumns)*3/4]
		next = s.tableNext(ctx, decision)
		page, err = pack()
	}
	if errors.Is(err, analysis.ErrCapacity) && nextstep.WithoutClassSearch(next) {
		page, err = pack()
	}
	d = page
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	return localBatchResult(tableBody(d), pageNext(d))
}

func (s *workflowServer) readTableDetail(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, id string, ordinal int, cursor string) *mcp.CallToolResult {
	store, ok := c.Store.(analysis.TableStore)
	if !ok {
		return batchUnavailable(id)
	}
	if ordinal < -1 || ordinal >= 1024 {
		return batchReadFailure(id, analysis.ErrInvalid)
	}
	scope := analysis.IdentityScope(i)
	binding := tableDraftBinding(id, tableDetailView+"/safe-v1/"+strconv.Itoa(ordinal))
	var position analysis.Position
	if cursor != "" {
		var err error
		position, err = analysis.OpenPosition(cursor, s.key, scope, binding, time.Now())
		if err != nil {
			return s.tableMCPError(ctx, id, err)
		}
		if position.Seq < 1 || position.Limit != max(1, ordinal+1) {
			return s.tableMCPError(ctx, id, analysis.ErrCursor)
		}
	}
	after, limit := ordinal-1, 1
	if ordinal == -1 {
		after, limit = -1, 0
	}
	d, err := store.ReadTableDraft(ctx, scope, id, "", s.manifestChecksum, after, limit, position.Seq)
	if err != nil {
		return s.tableMCPError(ctx, id, err)
	}
	var value any = projectTableClass(d.RowClass)
	if ordinal >= 0 {
		if len(d.Items) != 1 || d.Items[0].Ordinal != ordinal {
			return batchReadFailure(id, analysis.ErrInvalid)
		}
		if d.Start.CSV != nil && d.Phase == "DRAFT" && d.Counts.Total > 1 {
			csv, ok := c.Store.(analysis.CSVStore)
			if !ok {
				return batchUnavailable(id)
			}
			head, items, prev, e := csv.CSVSnapshot(ctx, scope, id, s.manifestChecksum)
			if e != nil {
				return s.tableMCPError(ctx, id, e)
			}
			if head.Revision != d.Revision || (head.Terms == nil) != (d.Terms == nil) || d.Terms != nil && head.Terms.Serial != d.Terms.Serial {
				return s.tableMCPError(ctx, id, analysis.ErrExpired)
			}
			d.FilterCSVProperties(items, prev)
		}
		value = projectTableItem(d, d.Items[0])
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return batchReadFailure(id, analysis.ErrProfile)
	}
	rs := []rune(string(raw))
	offset := int(binary.BigEndian.Uint32(position.Snapshot[:4]))
	if offset >= len(rs) {
		return s.tableMCPError(ctx, id, analysis.ErrCursor)
	}
	// A single detail is not evidence about the rest of the draft.
	if d.Start.CSV != nil && d.Phase == "DRAFT" {
		d.Items = nil
	}
	next := s.tableNext(ctx, d)
	for n := min(len(rs)-offset, 1024); n > 0; n /= 2 {
		detail := nextstep.Object{"offset": offset, "text": string(rs[offset : offset+n]), "format": "JSON_FRAGMENT"}
		if ordinal >= 0 {
			detail["ordinal"] = ordinal
		}
		body := nextstep.Object{"analysisId": id, "revisionScope": "TABLE_DRAFT", "revision": d.Revision, "view": tableDetailView, "tableDetail": detail}
		if offset+n < len(rs) {
			p := analysis.Position{Seq: d.Revision, Limit: max(1, ordinal+1),
				Expires: time.Now().Add(time.Duration(s.summaryLimits.SummaryCursorSeconds) * time.Second).Unix()}
			binary.BigEndian.PutUint32(p.Snapshot[:4], uint32(offset+n))
			body["nextCursor"] = p.Token(s.key, scope, binding)
			if d.Start.CSV != nil {
				args := nextstep.Object{"analysisId": id, "view": tableDetailView, "cursor": body["nextCursor"]}
				if ordinal >= 0 {
					args["ordinal"] = ordinal
				}
				next = s.engine(ctx).BatchPageNext(args, false)
				next["userMessage"] = "Sto completando la lettura dei dettagli della voce prima di proporti una scelta."
			}
		}
		if batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
			result := localBatchResult(body, next)
			result.Meta[tableProjectionMeta] = safeTableProjection{}
			return result
		}
	}
	return batchReadFailure(id, analysis.ErrCapacity)
}

func (s *workflowServer) tableMCPError(ctx context.Context, id string, err error) *mcp.CallToolResult {
	if d := orchestration.DecisionFromError(err); d.Action() == orchestration.Wait {
		return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode}, s.engine(ctx).TableReadWait(id, d))
	}
	if errors.Is(err, analysis.ErrCSVVocabulary) {
		result := batchReadFailure(id, err)
		step := s.engine(ctx).BatchPageNext(tableReadArgs(id), false)
		if step["action"] == "CALL_TOOL" {
			step["userMessage"] = "Il vocabolario non è ancora verificato. Rileggo la bozza per mantenere il valore originale della colonna."
			if manifest.CodelistEnabled() {
				step["userMessage"] = nextstep.CSVCorrection(err.Error())
			}
		}
		result.Meta[batchNextMeta] = step
		return result
	}
	if errors.Is(err, analysis.ErrExpired) || errors.Is(err, analysis.ErrCursor) || errors.Is(err, analysis.ErrConflict) {
		result := batchReadFailure(id, err)
		result.Meta[batchNextMeta] = s.engine(ctx).BatchPageNext(tableReadArgs(id), true)
		return result
	}
	return batchReadFailure(id, err)
}

func decodeTableCommand(raw []byte, cmd *analysis.TableCommand) error {
	if !analysis.ValidEvidenceJSON(raw) {
		return analysis.ErrInvalid
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(cmd); err != nil || !analysis.ValidTableCommandKey(cmd.Key) || cmd.Revision < 1 {
		return analysis.ErrInvalid
	}
	return nil
}

func (s *workflowServer) tableDecide(ctx context.Context, c analysis.Coordinator, i orchestration.Identity, start analysis.BatchStart, input nextstep.Object, raw []byte) *mcp.CallToolResult {
	store, ok := c.Store.(analysis.TableStore)
	if !ok {
		return batchUnavailable(start.ID)
	}
	var envelope struct {
		AnalysisID string
		BatchID    string
		Decisions  []analysis.TableChange
		analysis.TableCommand
	}
	if json.Unmarshal(raw, &envelope) != nil || !analysis.ValidTableCommandKey(envelope.Key) || envelope.Revision < 1 {
		return batchReadFailure(start.ID, analysis.ErrInvalid)
	}
	scope := analysis.IdentityScope(i)
	d, err := store.ReadTableDraft(ctx, scope, start.ID, "", s.manifestChecksum, -1, 0, 0)
	if err != nil {
		return s.tableMCPError(ctx, start.ID, err)
	}
	if envelope.BatchID != d.ReviewID {
		return s.tableMCPError(ctx, start.ID, analysis.ErrConflict)
	}
	if err = analysis.VerifyTableMandate(ctx, d.Start); err != nil {
		return s.tableMCPError(ctx, start.ID, err)
	}
	cmd := envelope.TableCommand
	cmd.Changes, cmd.Action = envelope.Decisions, "decide"
	receipt, err := store.ApplyTableCommand(ctx, scope, start.ID, "", s.manifestChecksum, cmd, time.Now())
	if errors.Is(err, analysis.ErrCSVClassNotOffered) || errors.Is(err, analysis.ErrCSVClassReason) || errors.Is(err, analysis.ErrCSVClassRepeated) {
		// The refused command left the draft and its revision unchanged.
		code := err.Error()
		result := localBatchResult(nextstep.Object{"analysisId": start.ID, "retryable": false, "code": code}, s.engine(ctx).CSVClassRefused(d, code))
		result.IsError = true
		return result
	}
	if errors.Is(err, analysis.ErrCSVLocalTerm) {
		ordinal := slices.IndexFunc(cmd.Changes, func(c analysis.TableChange) bool { return c.Action == "PROPOSE" && c.Ordinal != nil })
		result := localBatchResult(nextstep.Object{"analysisId": start.ID, "retryable": false, "code": err.Error()}, s.engine(ctx).CSVColumnRefused(d, *cmd.Changes[ordinal].Ordinal, err.Error()))
		result.IsError = true
		return result
	}
	if err != nil {
		return s.tableMCPError(ctx, start.ID, err)
	}
	d, err = store.ReadTableDraft(ctx, scope, start.ID, "", s.manifestChecksum, -1, 0, 0)
	if err != nil {
		return s.tableMCPError(ctx, start.ID, err)
	}
	body := nextstep.Object{"analysisId": receipt.AnalysisID, "batchId": receipt.ReviewID,
		"revisionScope": "TABLE_DRAFT", "revision": receipt.Revision, "phase": receipt.Phase, "decisions": receipt.Outcomes}
	next := s.tableNext(ctx, d)
	if start.CSV != nil && d.Phase == "DRAFT" && receipt.Revision == d.Revision {
		for _, o := range receipt.Outcomes {
			if o.Status == "REJECTED" && o.ReasonCode == "TABLE_ASSESSMENT_REQUIRED" {
				next = s.engine(ctx).CSVColumnRefused(d, o.Ordinal, o.ReasonCode)
				break
			}
		}
	}
	if len(receipt.Repeated) == 2 && receipt.Revision == d.Revision {
		next = s.engine(ctx).CSVKeyDecision(analysis.CSVCommand{AnalysisID: start.ID, ExpectedRevision: d.Revision}, &analysis.CSVKeyPropertyError{ReviewID: d.ReviewID, Cause: analysis.ErrCSVPropertyRepeated, Repeated: receipt.Repeated, ReviewScope: d.ReviewScope}, false)
	}
	if start.CSV != nil && slices.ContainsFunc(receipt.Outcomes, func(o analysis.TableChangeOutcome) bool { return len(o.SearchedIntents) > 0 }) {
		if next["action"] == "CALL_TOOL" {
			next["userMessage"] = "Alcune ricerche erano già state fatte. Controllo le parole già usate e le possibilità rimaste."
		}
		// Up to eight full histories may exceed a single receipt. Keep the
		// rejection per column and follow the existing paginated draft.
		if !batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
			out := slices.Clone(receipt.Outcomes)
			body["decisions"] = out
			for i := len(out) - 1; i >= 0; i-- {
				if len(out[i].SearchedIntents) == 0 {
					continue
				}
				out[i].SearchedIntents = nil
				out[i].HistoryInDraft = true
				if batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
					break
				}
			}
		}
	}
	if len(receipt.Outcomes) > analysis.BatchMaxItems && !batchFits(body, next, min(s.batchPageBytes(), analysis.BatchMaxResultBytes)) {
		// The command is recorded and the next step reads the columns again.
		body["decisions"] = nil
	}
	return localBatchResult(body, next)
}

func (s *workflowServer) tableReviewHTTP(w http.ResponseWriter, r *http.Request, i requestIdentity) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	fail := func(status int, code string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(nextstep.Object{"code": code, "retryable": false})
	}
	wait := func(err error) bool {
		d := orchestration.DecisionFromError(err)
		if d.Action() != orchestration.Wait {
			return false
		}
		due := d.Due().UTC()
		seconds := (time.Until(due) + time.Second - 1) / time.Second
		w.Header().Set("Retry-After", strconv.FormatInt(max(1, int64(seconds)), 10))
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(nextstep.Object{"code": d.Reason(), "retryable": true, "notBefore": due.Format(time.RFC3339Nano)})
		return true
	}
	failReview := func(status int, err error) {
		if !wait(err) {
			fail(status, analysis.TableErrorCode(err))
		}
	}
	if s.analysisService == nil || i.Delegation == "" || i.ActorType != "HUMAN" {
		fail(http.StatusForbidden, "AUTHORIZATION_DENIED")
		return
	}
	store, ok := s.analysisService.Admission.(analysis.TableStore)
	if !ok {
		fail(http.StatusServiceUnavailable, "ANALYSIS_STORE_NOT_BOUND")
		return
	}
	id, action, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, TableReviewOwnerPath), "/")
	if !analysis.CanonicalUUID(id) {
		fail(http.StatusNotFound, "TABLE_REVIEW_NOT_FOUND")
		return
	}
	if r.Method == http.MethodGet && action == "" {
		action = "read"
	} else if r.Method != http.MethodPost ||
		(action != "patch" && action != "submit" && action != "confirm") {
		fail(http.StatusMethodNotAllowed, "TABLE_REVIEW_ACTION_INVALID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, identityKey{}, i)
	c := analysis.Coordinator{Service: s.analysisService, Manifest: s.manifest}
	if err := c.AuthorizeTableReview(ctx, i.Identity, action); err != nil {
		fail(http.StatusForbidden, "AUTHORIZATION_DENIED")
		return
	}
	scope := analysis.IdentityScope(i.Identity)
	d, err := store.ReadTableDraft(ctx, scope, "", id, s.manifestChecksum, -1, 0, 0)
	if err != nil {
		fail(http.StatusNotFound, "TABLE_REVIEW_NOT_FOUND")
		return
	}
	binding, valid := analysis.DecodeBatchStartBinding(d.Start.Mandate.StartBinding)
	if !valid || binding.Issuer != i.Issuer {
		fail(http.StatusNotFound, "TABLE_REVIEW_NOT_FOUND")
		return
	}
	send := func(value any) { _ = json.NewEncoder(w).Encode(value) }
	if action == "read" {
		limit, maximum := analysis.BatchMaxItems, analysis.BatchMaxResultBytes
		for key, dest := range map[string]*int{"limit": &limit, "maxBytes": &maximum} {
			if param := r.URL.Query().Get(key); param != "" {
				n, e := strconv.Atoi(param)
				if e != nil || n < 1 || n > *dest {
					fail(http.StatusBadRequest, "ANALYSIS_INPUT_INVALID")
					return
				}
				*dest = n
			}
		}
		d, err = s.tablePage(ctx, store, scope, "", id, "THS", r.URL.Query().Get("cursor"), limit)
		if err != nil {
			fail(http.StatusConflict, analysis.SafeError(err))
			return
		}
		if d.SemanticPrepared && d.SemanticBatchID != "" && d.Phase == "SUBMITTED" &&
			c.AuthorizeTableReview(ctx, i.Identity, "submit") == nil {
			if err := analysis.VerifyTableMandate(ctx, d.Start); wait(err) {
				return
			} else if err == nil {
				worker := analysis.BatchWorker{Service: s.analysisService, Manifest: s.manifest}
				canResubmit, err := worker.TableReviewCanResubmit(ctx, i.Identity, s.manifestChecksum, d)
				if wait(err) {
					return
				}
				if canResubmit {
					d.AllowedActions = []string{"submit"}
				}
			}
		}
		if d.Phase == "SUBMITTED" && d.SemanticReviewRequired && d.Reason == "" && s.analysisService.ObserveTableReview != nil && c.AuthorizeTableReview(ctx, i.Identity, "submit") == nil {
			s.analysisService.ObserveTableReview(d.AnalysisID, i.Identity)
		}
		next := s.tableNext(ctx, d)
		response := func(p analysis.TableDraft) nextstep.Object {
			raw, _ := json.Marshal(projectTableDraft(p))
			var card nextstep.Object
			_ = json.Unmarshal(raw, &card)
			card["next"] = next
			if p.Reason == analysis.TableBatchDisabled {
				card["code"], card["retryable"] = p.Reason, false
			}
			return card
		}
		d, err = s.packTablePage(d, limit, func(last int) string {
			return s.tableCursor(scope, "", id, "THS", d.Revision, last, limit)
		}, func(p analysis.TableDraft) bool {
			wire, e := json.Marshal(response(p))
			return e == nil && len(wire)+1 <= maximum
		})
		if err != nil {
			fail(http.StatusRequestEntityTooLarge, "ANALYSIS_BATCH_RESULT_LIMIT")
			return
		}
		send(response(d))
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
	var cmd analysis.TableCommand
	if err != nil || decodeTableCommand(raw, &cmd) != nil || cmd.Choice != nil ||
		(action == "patch") != (len(cmd.Changes) > 0) || (action == "confirm") != (cmd.MappingHash != "") {
		fail(http.StatusBadRequest, "ANALYSIS_INPUT_INVALID")
		return
	}
	if err = analysis.VerifyTableMandate(ctx, d.Start); err != nil && d.Phase != "CONFIRMED" {
		failReview(http.StatusForbidden, err)
		return
	}
	cmd.Action = action
	if action == "submit" && d.Phase == "SUBMITTED" && d.Revision == cmd.Revision {
		worker := analysis.BatchWorker{Service: s.analysisService, Manifest: s.manifest}
		canResubmit, ownerErr := worker.TableReviewCanResubmit(ctx, i.Identity, s.manifestChecksum, d)
		if ownerErr != nil {
			failReview(http.StatusConflict, ownerErr)
			return
		}
		if canResubmit {
			cmd.ResubmitBatchID = d.SemanticBatchID
		}
		if d.Reason == analysis.TableAssessBindingStale && d.StaleAssessment == nil {
			cmd.ResumeVerified = true
		}
	}
	if action == "submit" && d.Phase == "SUBMITTED" && d.Reason == analysis.TableBatchDisabled && d.Revision == cmd.Revision {
		worker := analysis.BatchWorker{Service: s.analysisService, Manifest: s.manifest}
		if err = worker.VerifyTableReviewAvailability(ctx, i.Identity, s.manifestChecksum, d); err != nil {
			failReview(http.StatusConflict, err)
			return
		}
		cmd.ResumeVerified = true
	}
	if action == "confirm" && d.Phase == "SUBMITTED" && d.Revision == cmd.Revision && d.MappingHash == cmd.MappingHash {
		if d.CatalogHash != analysis.TableCatalogHash() {
			fail(http.StatusConflict, "TABLE_CATALOG_CHANGED")
			return
		}
		mappings, ok := store.(analysis.TableMappingStore)
		if !ok {
			fail(http.StatusServiceUnavailable, "ANALYSIS_STORE_NOT_BOUND")
			return
		}
		draft, items, err := mappings.TableConfirmationItems(ctx, scope, id, s.manifestChecksum, cmd.Revision)
		if err != nil {
			failReview(http.StatusConflict, err)
			return
		}
		worker := analysis.BatchWorker{Service: s.analysisService, Manifest: s.manifest}
		cmd.VerifiedPublications, err = worker.VerifyTableMapping(ctx, i.Identity, s.manifestChecksum, draft, items)
		if err != nil {
			failReview(http.StatusConflict, err)
			return
		}
	}
	receipt, err := store.ApplyTableCommand(ctx, scope, "", id, s.manifestChecksum, cmd, time.Now())
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, analysis.ErrInvalid) {
			status = http.StatusBadRequest
		}
		if errors.Is(err, analysis.ErrScope) {
			status = http.StatusForbidden
		}
		failReview(status, err)
		return
	}
	if action == "submit" && receipt.Phase == "SUBMITTED" && s.analysisService.ObserveTableReview != nil {
		s.analysisService.ObserveTableReview(d.AnalysisID, i.Identity)
	}
	send(receipt)
}

func (s *workflowServer) loadConfirmedTableOnboarding(ctx context.Context, service *orchestration.Service, args nextstep.Object) *mcp.CallToolResult {
	id, _ := args["analysisId"].(string)
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	store, ok := service.Admission.(analysis.Store)
	if !ok || analysis.ValidateID(id) != nil {
		return nil
	}
	c := analysis.Coordinator{Service: service, Manifest: s.manifest, Store: store}
	start, batch, err := s.batchStartForRead(ctx, c, i.Identity, id)
	if err != nil && batch {
		return s.startFailure(ctx, id, err)
	}
	if !batch || start.TableDiscoveryVersion != 1 {
		if args["targetClassIri"] == nil {
			return errorResult("TABLE_MAPPING_REQUIRED", false)
		}
		return nil
	}
	mappings, ok := store.(analysis.TableMappingStore)
	if !ok {
		return batchUnavailable(id)
	}
	mapping, err := mappings.ReadConfirmedTableMapping(ctx, analysis.IdentityScope(i.Identity), id, s.manifestChecksum)
	if err != nil {
		return batchReadFailure(id, err)
	}
	var compiled nextstep.Object
	if json.Unmarshal(mapping, &compiled) != nil || compiled == nil {
		return batchReadFailure(id, analysis.ErrProfile)
	}
	for key := range args {
		if key != "analysisId" && key != "sourceId" && key != "name" && key != "owner" && key != "commandKey" {
			delete(args, key)
		}
	}
	for key, value := range compiled {
		args[key] = value
	}
	if !s.valid("source.onboarding.create", args) {
		return batchReadFailure(id, analysis.ErrProfile)
	}
	return nil
}
