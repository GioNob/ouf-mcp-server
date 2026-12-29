package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func (w BatchWorker) RunTableDue(ctx context.Context) (bool, error) {
	store, ok := w.Store.(TableWorkerStore)
	if !ok || w.Mandates == nil {
		return false, ErrUnavailable
	}
	cap, ok := Find(w.Manifest, BatchTool)
	if !ok || cap.PublicationState != "ACTIVE" {
		return false, ErrUnavailable
	}
	limits, err := PublishedLimits(cap)
	if err != nil {
		return false, err
	}
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return false, err
	}
	claim, stop := context.WithTimeout(ctx, 2*time.Second)
	job, err := store.ClaimTableWork(claim, sum, w.now(), min(BatchMaxItems, limits.MaxIntents))
	stop()
	if err != nil || len(job.Columns) == 0 {
		return false, err
	}
	results, err := w.tableWork(ctx, store, job, limits)
	if err != nil {
		return true, err
	}
	checkpoint, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if b := job.Start.CSV; job.BeforePlan && b.ReviewMeanings() && b.Pin.public() && b.ColumnMeaningRule == columnRule && job.Phase == "DISCOVERY" {
		for n := range results {
			r := &results[n]
			if r.State.RequestID != "" && r.BlockCode == "" && r.Due.IsZero() && (r.Disposition.Kind == "OPEN" || r.Disposition.Kind == "CANDIDATE") {
				// Preserve the national receipts in work. Published search adds
				// alternatives and cannot infer a match from their reader alone.
				r.State.PublishedSearch = true
				r.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: CSVLocalMiss}
			}
		}
	}
	return true, store.FinishTableWork(checkpoint, job, results, w.now())
}

func tableBlocked(job TableWork, code string) []TableWorkResult {
	results := make([]TableWorkResult, len(job.Columns))
	for i, col := range job.Columns {
		results[i] = TableWorkResult{Ordinal: col.Ordinal, State: col.State, BlockCode: code}
	}
	return results
}

func (w BatchWorker) tableWork(ctx context.Context, store TableWorkerStore, job TableWork, limits BatchLimits) ([]TableWorkResult, error) {
	now := w.now()
	if !w.currentTableCatalog(job) {
		return tableBlocked(job, "TABLE_CATALOG_CHANGED"), nil
	}
	mandate := job.Start.Mandate
	bound := mandate.BoundView()
	if mandate.State != "ACTIVE" || bound.AnalysisID != job.Start.ID || bound.Version != mandate.Version || now.UnixMilli() >= bound.ExpiresAtMs {
		code := mandate.Reason
		if code == "" {
			code = "MANDATE_EXPIRED"
		}
		return tableBlocked(job, code), nil
	}
	end := time.UnixMilli(bound.ExpiresAtMs)
	if job.BeforePlan && job.Start.CSV != nil && job.Start.CSV.ColumnMeaningRule == columnRule && job.Columns[0].State.Stage == BatchPublished {
		return columnHandoff(job), nil
	}
	for _, col := range job.Columns {
		if col.State.Stage != BatchStatus && col.State.Stage != BatchCandidates && !col.State.OwnerEnd.IsZero() {
			if !now.Before(col.State.OwnerEnd) {
				return tableBlocked(job, "DISCOVERY_WAIT_EXPIRED"), nil
			}
			end = minTime(end, col.State.OwnerEnd)
		}
	}
	budget := batchCallTime
	if job.Start.CSV != nil && job.Columns[0].State.Stage == TableAssess {
		budget = TableAssessmentLease - 3*time.Second
	}
	callCtx, stop := context.WithTimeout(ctx, min(budget, end.Sub(now), job.Lease.Sub(now)))
	defer stop()
	col := job.Columns[0]
	// A paused column can outlive several draft revisions. Semantic
	// deduplicates the original logical assessment, including its revision.
	if col.State.AssessmentPending && (job.Start.CSV == nil || col.State.Stage != TableAssess) {
		return tableBlocked(job, InvalidOwner), nil
	}
	if col.State.Attempts > 0 || col.State.ReplyLooks > 0 {
		if err := verifyTableMandate(callCtx, w.Mandates, job.Start, w.now); err != nil {
			decision := mandateDecision(err)
			if decision.Action() != orchestration.Wait {
				return tableBlocked(job, TableErrorCode(err)), nil
			}
			for n := range job.Columns {
				if job.Start.CSV != nil && job.Columns[n].State.Started.IsZero() {
					job.Columns[n].State.Started = now
				}
				job.Columns[n].State.Attempts++
			}
			return tableRetry(job, decision, w.now()), nil
		}
	}
	var tool string
	var args []byte
	var tableContext json.RawMessage
	csv := job.Start.CSV
	var grant BatchStartBinding
	if csv != nil && (col.State.Stage == TableRowClasses || col.State.Stage == TableAssess) {
		// M8 dispatch has no private bearer. Gateway rechecks the signed
		// HUMAN scope and current mandate on the dedicated mTLS channel.
		var ok bool
		grant, ok = DecodeBatchStartBinding(mandate.StartBinding)
		if !ok || grant.mandateVersion() != 1 || !slices.Contains(grant.Scope, "ouf.semantic.discovery") {
			return tableBlocked(job, "ANALYSIS_OPERATION_NOT_ALLOWED"), nil
		}
	}
	if csv != nil && col.State.Stage != TableRowClasses && !csvRowClass(job.ClassRef) {
		return tableBlocked(job, InvalidOwner), nil
	}
	var task Task
	var limit int64 = 1 << 17
	switch col.State.Stage {
	case TableRowClasses:
		tool = TableRowClasses
		if csv != nil {
			var err error
			args, err = csv.classes(job.Start.ID)
			hint := col.State.Intent
			if col.State.ClassLookup != "" {
				hint = col.State.ClassLookup
			}
			if err == nil && liveCSV(csv) && hint != "" {
				req := previewObject(args)
				req["hints"] = []string{hint}
				args, err = json.Marshal(req)
			}
			if err != nil {
				return tableBlocked(job, InvalidOwner), nil
			}
			break
		}
		items, err := store.TableProfileSummary(callCtx, job)
		if err != nil {
			return nil, err
		}
		summary := make([]map[string]any, 0, len(items))
		for _, item := range items {
			summary = append(summary, map[string]any{"ordinal": item.Ordinal, "name": tablePrefix(item.Name, 160), "dataType": item.Metadata.DataType})
		}
		args, _ = json.Marshal(map[string]any{"analysisId": job.Start.ID, "profileRef": job.Start.Profile.unitProfileRef(), "catalogHash": job.CatalogHash, "summary": summary})
	case BatchPublished:
		tool = BatchTool
		intents := make([]Intent, 0, len(job.Columns))
		groups := make(map[string][]int)
		for _, item := range job.Columns {
			in := Intent{Text: item.Metadata.Intent, Type: "PROPERTY", Languages: limits.Languages, Context: map[string]string{"domain": job.ClassRef}}
			if liveCSV(csv) && csvRowClass(item.State.SearchDomain) {
				in.Context["domain"] = item.State.SearchDomain
			}
			if item.State.Intent != "" {
				in.Text = item.State.Intent
			}
			if in.identify() != nil {
				continue
			}
			if groups[in.ID] == nil {
				intents = append(intents, in)
			}
			groups[in.ID] = append(groups[in.ID], item.Ordinal)
		}
		task = batchTask(intents, limits.Hits, groups, nil, limits.ResponseBytes)
		if liveCSV(csv) {
			req := previewObject(task.Arguments)
			req["publicationSetId"] = csv.Pin.Catalog.PublicationSetID
			task.Arguments, _ = json.Marshal(req)
		}
		if len(intents) == 0 || len(task.Arguments) > limits.RequestBytes {
			return tablePublishedResults(job, nil, now), nil
		}
		args, limit = task.Arguments, task.MaxBytes
	case TableAssess:
		tool = TableAssess
		if len(col.State.Options) == 0 {
			return tableBlocked(job, InvalidOwner), nil
		}
		option := col.State.Options[0]
		candidate := tableWorkCandidateRef(option)
		if csv != nil && option.Publication != nil {
			candidate.TermRef = option.Publication.RevisionID
		}
		input := TableAssessInput{AnalysisID: job.Start.ID, ExpectedRevision: job.Revision, Candidate: candidate,
			Target: col.assessmentTarget(job)}
		if csv != nil {
			var err error
			if col.CSVTextOnly && input.Target.Transform.typedCSV() {
				return tableBlocked(job, InvalidOwner), nil
			}
			if col.State.AssessmentPending && col.State.AssessmentRevision > 0 {
				input.ExpectedRevision = col.State.AssessmentRevision
			}
			args, tableContext, err = csv.assessment(input, option, col.Metadata.InvalidCount)
			if err != nil {
				return tableBlocked(job, InvalidOwner), nil
			}
		} else {
			args, _ = json.Marshal(tableAssessmentArgs(input, job.Start, tableAssessmentBinding(job.Start, job.ClassRef, job.CatalogHash), col))
		}
	case BatchRequest:
		tool = "semantic.discovery.request"
		intent := col.State.Intent
		if intent == "" {
			intent = col.Metadata.Intent
		}
		if !UsableColumnName(intent) {
			return []TableWorkResult{{Ordinal: col.Ordinal, State: col.State, Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "ANALYSIS_COLUMN_INVALID"}}}, nil
		}
		args = csvRemote(job, col, limits.Languages, intent)
	case BatchStatus, BatchCandidates:
		tool = "semantic.discovery." + strings.ToLower(col.State.Stage)
		args, _ = json.Marshal(map[string]string{"requestId": col.State.RequestID})
	default:
		return tableBlocked(job, InvalidOwner), nil
	}
	if _, ok := w.semanticCapability(tool, "HUMAN"); !ok {
		return tableBlocked(job, "ANALYSIS_AUTHORITY_UNAVAILABLE"), nil
	}
	var hash string
	var err error
	if csv != nil {
		hash, err = csvArgumentsHash(args)
	} else {
		hash, err = BatchArgumentsHash(args)
	}
	if err != nil {
		return nil, err
	}
	safe := repeatCSV(col.State.Stage, len(tableContext) > 0)
	if col.State.ReplyDigest != "" && (!safe || col.State.ReplyDigest != hash) {
		return tableBlocked(job, InvalidOwner), nil
	}
	beforeDispatch := slices.Clone(job.Columns)
	for n := range job.Columns {
		state := &job.Columns[n].State
		if csv != nil && tool == TableAssess {
			digest := Digest([]json.RawMessage{args, tableContext})
			if state.AssessmentPending && state.AssessmentDigest != "" && state.AssessmentDigest != digest {
				return tableBlocked(job, InvalidOwner), nil
			}
			if state.AssessmentRevision == 0 {
				state.AssessmentRevision = job.Revision
			}
			state.AssessmentDigest = digest
			state.AssessmentPending = true
		}
		if state.Started.IsZero() {
			state.Started = now
		}
		state.Attempts++
	}
	col = job.Columns[0]
	if err = store.BeginTableDispatch(callCtx, job, hash, now); err != nil {
		if errors.Is(err, ErrBatchDispatchBudget) {
			wait := w.providerWait()
			results := make([]TableWorkResult, 0, len(beforeDispatch))
			for _, item := range beforeDispatch {
				if item.State.Started.IsZero() {
					item.State.Started = now
				}
				results = append(results, TableWorkResult{Ordinal: item.Ordinal, State: item.State, Due: wait.Due()})
			}
			return results, nil
		}
		return nil, err
	}
	if !w.now().Before(end) {
		return tableBlocked(job, "MANDATE_EXPIRED"), nil
	}
	// The private Gateway revalidates the signed mandate and work fence for
	// every attempt. Discovery creates also carry a stable owner dedup key.
	response, binding, callErr := w.Mandates.Dispatch(callCtx, BatchMandateDispatch{
		BatchMandateKey: mandate.Key(), AnalysisID: job.Start.ID, Operation: tool, Arguments: args, TableContext: tableContext,
		AttemptID: job.Fence, CorrelationID: uuid.NewString()}, limit)
	observed := w.now()
	obs := orchestration.ObserveOwner(response, callErr, observed)
	if !w.now().Before(end) {
		return tableBlocked(job, "MANDATE_EXPIRED"), nil
	}
	op := orchestration.Mandate
	if col.State.AssessmentPending {
		op = orchestration.Assess
	}
	var look time.Duration
	if safe {
		look = lookPause(col.State.ReplyLooks + 1)
	}
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, LookBackoff: look, Clock: func() time.Time { return observed }, Err: callErr, Result: orchestration.Result{Observation: obs, Problem: response.Problem, Body: response.Body}})
	var discovery BatchWorkResult
	switch decision.Action() {
	case orchestration.Wait:
		kind := decision.CSVWait()
		if kind == orchestration.CSVLook {
			state := &job.Columns[0].State
			state.Attempts--
			state.ReplyLooks++
			state.ReplyDigest = hash
			next := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return observed }, Deadline: minTime(end, state.Started.Add(batchBudget)), Result: orchestration.Result{Decision: decision}})
			if next.Action() == orchestration.Stop {
				return tableBlocked(job, next.Code()), nil
			}
			return []TableWorkResult{{Ordinal: col.Ordinal, State: *state, Due: next.Due()}}, nil
		}
		if kind == orchestration.CSVFailure {
			job.Columns[0].State.ReplyLooks = 0
		}
		return tableRetry(job, decision, observed), nil
	case orchestration.Accept, orchestration.Proceed:
		if col.State.Stage == BatchStatus || col.State.Stage == BatchRequest {
			state := &job.Columns[0].State
			discovery = batchDiscoveryResult(BatchWorkColumn{Ordinal: col.Ordinal, RequestID: state.RequestID, OwnerEnd: state.OwnerEnd}, state.Stage, orchestration.Result{Body: response.Body, Observation: obs})
			if discovery.RestartDiscovery {
				state.FrameRestarts++
				state.Stage, state.RequestID, state.RequestHash, state.DiscoveryBinding = BatchRequest, "", "", ""
				state.CompletedCount, state.OwnerEnd = nil, discovery.OwnerEnd
				return tableRetry(job, maintenanceDecision(obs), observed), nil
			}
		}
		// A mandate preflight alone does not complete the column's work.
		// Reset every member of a successful published-search batch.
		for i := range job.Columns {
			job.Columns[i].State.ConsecutiveFailures = 0
			job.Columns[i].State.ReplyLooks, job.Columns[i].State.ReplyDigest = 0, ""
		}
		col = job.Columns[0]
		col.State.AssessmentPending = false
		col.State.AssessmentRevision = 0
		col.State.AssessmentDigest = ""
	default:
		col.State.ReplyLooks, col.State.ReplyDigest = 0, ""
		job.Columns[0].State = col.State
		// Gateway also uses ARGUMENTS_INVALID for profile drift. The target
		// and digest were built together by assessment. Check the signed
		// file identity before treating a shape refusal as column-local.
		if tool == TableAssess && len(job.Columns) == 1 && callErr == nil && job.Start.columnRefusal(grant, obs.Status, response.Problem) {
			// The same rejected request shape would be used for every
			// option. Keep prior assessments, without starting a new search.
			state := col.State
			state.Options = nil
			return []TableWorkResult{RefuseCSVCandidate(csv, col.Ordinal, state, observed)}, nil
		}
		// The mandate channel has no HUMAN bearer for Onboarding. Fence
		// the failed read until a delegated call can prove a successor.
		if liveCSV(csv) && (tool == TableAssess || tool == TableRowClasses || tool == BatchTool) && callErr == nil && catalogConflict(obs) {
			if tool == TableAssess && definitionConflict(response.Problem) {
				return []TableWorkResult{RefuseCSVCandidate(csv, col.Ordinal, col.State, observed)}, nil
			}
			// A proven catalog conflict is an answer, not a failed retry: check
			// at once, unless the owner asks to wait. Keep the dispatch usage
			// charge and the original operation deadline.
			results := make([]TableWorkResult, 0, len(job.Columns))
			for _, col := range job.Columns {
				col.State.Attempts--
				col.State.ConsecutiveFailures = 0
				results = append(results, TableWorkResult{Ordinal: col.Ordinal, State: col.State, Due: maxTime(observed, obs.Due), CheckCatalog: true, Refusal: &OwnerRefusal{Status: obs.Status, Code: obs.Code}})
			}
			return results, nil
		}
		if csv != nil && !job.BeforePlan && obs.Status == http.StatusForbidden && RightsMoved(obs.Code) {
			// Choices and proposals depend on this search: keep its place.
			return tableRetry(job, policyMovingDecision(observed), observed), nil
		}
		return tableFailure(job, obs, callErr), nil
	}
	switch tool {
	case TableRowClasses:
		var reply struct {
			TableRowClass
			CatalogHash string `json:"catalogHash"`
		}
		if !ValidEvidenceJSON(response.Body) || json.Unmarshal(response.Body, &reply) != nil ||
			reply.CatalogHash != job.CatalogHash || !validTableClasses(reply.TableRowClass) {
			return tableBlocked(job, InvalidOwner), nil
		}
		if csv != nil {
			for _, c := range reply.Candidates {
				if !liveCSV(csv) && (!csvRowClass(c.ClassRef) || c.Publication != nil && (!csv.accepts(*c.Publication) || c.ClassRef != c.Publication.SemanticID)) {
					return tableBlocked(job, InvalidOwner), nil
				}
			}
			if liveCSV(csv) {
				reply.Pipeline, reply.ClassRetry, reply.Probed = nil, nil, nil
				reply.SearchStage = 1
				slices.SortStableFunc(reply.Candidates, func(a, b TableClassCandidate) int {
					return csvClassPriority(a, col.State.Intent) - csvClassPriority(b, col.State.Intent)
				})
				// One unusable candidate cannot stop the others. The person
				// can repeat the search if none is left.
				reply.Candidates = slices.DeleteFunc(reply.Candidates, func(c TableClassCandidate) bool {
					if col.State.ClassLookup != "" {
						return c.ClassRef != col.State.ClassLookup || !csv.UsableClass(c)
					}
					return !csvRowClass(c.ClassRef) || !csv.UsableClass(c) || c.ClassRef != job.ClassRef && !c.describesCSVRow(col.State.Intent)
				})
				if !slices.ContainsFunc(reply.Candidates, func(c TableClassCandidate) bool { return c.ClassRef == reply.RecommendedRef }) {
					reply.RecommendedRef = ""
				}
			}
		}
		if liveCSV(csv) && len(reply.Candidates) > 3 {
			for n, c := range reply.Candidates {
				if n >= 3 && c.ClassRef == job.ClassRef {
					reply.Candidates[2] = c
					break
				}
			}
			// Reserve a national alternative when no local meaning
			// exactly covers the hint. A page of weak local hits is not a match.
			if job.ClassRef == "" && !slices.ContainsFunc(reply.Candidates[:3], func(c TableClassCandidate) bool {
				return c.Publication == nil || col.State.Intent != "" && c.namedBy(col.State.Intent)
			}) {
				if k := slices.IndexFunc(reply.Candidates[3:], func(c TableClassCandidate) bool { return c.Publication == nil }); k >= 0 {
					reply.Candidates[2] = reply.Candidates[3+k]
				}
			}
			reply.Candidates = reply.Candidates[:3]
			if !slices.ContainsFunc(reply.Candidates, func(c TableClassCandidate) bool { return c.ClassRef == reply.RecommendedRef }) {
				reply.RecommendedRef = ""
			}
		}
		if liveCSV(csv) {
			reply.stageClasses()
		}
		reply.RangesChecked = col.State.ClassLookup != ""
		reply.TriedClasses = nil
		reply.State, reply.ClassRef, reply.Reason = "", "", ""
		reply.Hint, reply.HintExact = "", false
		if liveCSV(csv) && col.State.Intent != "" {
			reply.Hint, reply.HintExact = col.State.Intent, slices.ContainsFunc(reply.Candidates, func(c TableClassCandidate) bool { return c.namedBy(col.State.Intent) })
		}
		if liveCSV(csv) && col.State.ClassLookup != "" {
			reply.HintExact = len(reply.Candidates) == 1
			if reply.HintExact {
				reply.Hint = col.State.ClassLookup
			}
		}
		if liveCSV(csv) && job.ClassRef != "" && slices.ContainsFunc(reply.Candidates, func(c TableClassCandidate) bool { return c.ClassRef == job.ClassRef }) {
			reply.State, reply.ClassRef = "SELECT", job.ClassRef
		}
		return []TableWorkResult{{Ordinal: col.Ordinal, State: col.State, RowClass: &reply.TableRowClass, CatalogHash: reply.CatalogHash}}, nil
	case BatchTool:
		matches, ok := acceptedBatch(task, response.Body, csv)
		if !ok {
			return tableBlocked(job, InvalidOwner), nil
		}
		byOrdinal := map[int][]PublishedMatch{}
		for _, match := range matches {
			for _, ordinal := range task.Groups[match.ID] {
				byOrdinal[ordinal] = match.Hits
			}
		}
		return tablePublishedResults(job, byOrdinal, observed), nil
	case TableAssess:
		return []TableWorkResult{tableAssessResult(job, col, response.Body, observed)}, nil
	case "semantic.discovery.candidates":
		if csv != nil && ValidEvidenceJSON(response.Body) && strings.HasPrefix(strings.TrimSpace(string(response.Body)), "[") {
			response.Body, _ = json.Marshal(map[string]any{"requestId": col.State.RequestID, "state": "SUCCEEDED", "candidates": json.RawMessage(response.Body)})
		}
		parsed := batchCandidateResult(BatchWorkColumn{Ordinal: col.Ordinal, RequestID: col.State.RequestID, CompletedCount: col.State.CompletedCount}, response.Body, observed)
		if parsed.Outcome.State == "BLOCKED" {
			return tableBlocked(job, parsed.Outcome.Reason), nil
		}
		for _, candidate := range parsed.Candidates[:min(5, len(parsed.Candidates))] {
			if ValidTableReference(candidate.Term) && !col.State.excludesCSVTerm(candidate.Term) {
				option := TableWorkOption{TermRef: candidate.Term, RequestID: col.State.RequestID, CandidateID: candidate.ID}
				if csv != nil {
					option.Meaning = discoveryMeaning(candidate)
				}
				col.State.Options = append(col.State.Options, option)
				col.State.Sources = append(col.State.Sources, option)
			}
		}
		if len(col.State.Options) == 0 {
			return []TableWorkResult{{Ordinal: col.Ordinal, State: col.State, Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE", Alternatives: col.State.Assessments}}}, nil
		}
		col.State.Stage = TableAssess
		col.State.OwnerEnd = time.Time{}
		return []TableWorkResult{{Ordinal: col.Ordinal, State: col.State, Due: maxTime(observed, obs.Due)}}, nil
	default:
		parsed := discovery
		if parsed.Outcome.State == "BLOCKED" {
			return tableBlocked(job, parsed.Outcome.Reason), nil
		}
		if col.State.Stage == BatchRequest {
			if binding == "" {
				return tableBlocked(job, InvalidOwner), nil
			}
			col.State.RequestHash, col.State.DiscoveryBinding = hash, binding
		}
		col.State.Stage, col.State.RequestID, col.State.CompletedCount, col.State.OwnerEnd = parsed.Stage, parsed.Outcome.RequestID, parsed.CompletedCount, parsed.OwnerEnd
		due := maxTime(parsed.Due, observed)
		if tool == "semantic.discovery.status" {
			due = maxTime(due, observed.Add(time.Duration(orchestration.PollIntervalSeconds)*time.Second))
		}
		return []TableWorkResult{{Ordinal: col.Ordinal, State: col.State, Due: due}}, nil
	}
}

// DiscoveryWorkRef also binds the dispatch proof. Preserve existing keys until
// the owner confirms the old request has ended.
func (s TableWorkState) DiscoveryWorkRef(id, class string, ordinal int) string {
	parts := []any{"table.v1", id, class, ordinal, s.Reformulations}
	if s.FrameRestarts > 0 {
		parts = append(parts, s.FrameRestarts)
	}
	return Digest(parts)
}

func csvRemote(job TableWork, col TableWorkItem, languages []string, intent string) json.RawMessage {
	key := "batch:" + col.State.DiscoveryWorkRef(job.Start.ID, job.ClassRef, col.Ordinal)
	payload := map[string]any{"intent": intent, "requestedArtifactType": "PROPERTY", "preferredLanguages": languages,
		"idempotencyKey": key, "rowClass": job.ClassRef}
	if col.Metadata.Discovery.Description != "" && (job.Start.CSV == nil || !job.Start.CSV.Pin.public()) {
		payload["description"] = col.Metadata.Discovery.Description
	}
	args, _ := json.Marshal(payload)
	return args
}

func tableRetry(job TableWork, decision orchestration.Decision, now time.Time) []TableWorkResult {
	results := make([]TableWorkResult, 0, len(job.Columns))
	for _, col := range job.Columns {
		delay := firstLook
		if decision.CSVWait() == orchestration.CSVFailure {
			col.State.ConsecutiveFailures++
			delay = batchBackoff(col.State.ConsecutiveFailures)
		} else {
			col.State.Attempts--
		}
		end := minTime(col.State.Started.Add(batchBudget), time.UnixMilli(job.Start.Mandate.BoundView().ExpiresAtMs))
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now }, Backoff: delay, Result: orchestration.Result{Decision: decision}, Number: col.State.Attempts, Limit: MaxRetryAttempts, Deadline: end})
		due := d.Due()
		if d.Action() == orchestration.Stop {
			return tableBlocked(job, d.Code())
		}
		results = append(results, TableWorkResult{Ordinal: col.Ordinal, State: col.State, Due: due})
	}
	return results
}

// Semantic proved that the discovered candidate differs from the term now
// published. Repeating it, or rereading the catalog, cannot succeed. A new
// search finds the published term with its own revision.
func definitionConflict(p *orchestration.Problem) bool {
	return p != nil && p.ConflictReason == "PUBLISHED_DEFINITION_DIFFERS"
}

type definitionDiffers struct{ error }

func (e definitionDiffers) Unwrap() error { return e.error }

// unreadableProof is an answer that arrived but does not prove its candidate.
// The same question has the same answer: the candidate is lost, not the search.
type unreadableProof struct{ error }

func (e unreadableProof) Unwrap() error { return e.error }

// withoutVerdict reports a candidate that cannot be offered, for a reason of its own.
func withoutVerdict(err error) bool {
	return errors.As(err, new(definitionDiffers)) || errors.As(err, new(unreadableProof))
}

func (s BatchStart) columnRefusal(grant BatchStartBinding, status int, problem *orchestration.Problem) bool {
	if s.CSV == nil || status != http.StatusBadRequest || problem == nil || problem.Status != status ||
		(problem.Code != "ANALYSIS_ARGUMENTS_INVALID" && problem.Code != "CSV_READER_PROOF_INVALID") {
		return false
	}
	profile, unit := s.Profile.unitProfileRef(), s.CSV.Pin.Unit
	return profile != nil && *profile == unit && grant.UnitProfileRef != nil && *grant.UnitProfileRef == unit &&
		grant.SchemaHash == strings.TrimPrefix(unit.SchemaHash, "sha256:")
}

func catalogConflict(obs orchestration.OwnerObservation) bool {
	switch obs.Status {
	case http.StatusConflict:
		return obs.Code == "OWNER_REQUEST_FAILED" || obs.Code == TableAssessBindingStale
	case http.StatusNotFound:
		return obs.Code == "SEMANTIC_REFERENCE_NOT_FOUND" || obs.Code == "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND"
	}
	return false
}

func tableFailure(job TableWork, obs orchestration.OwnerObservation, callErr error) []TableWorkResult {
	code := batchOwnerCode(obs, callErr)
	if obs.Status == http.StatusForbidden && code == "OWNER_REQUEST_FAILED" {
		code = "AUTHORIZATION_DENIED"
	}
	return tableBlocked(job, code)
}

func tableTarget(ordinal int, subject, term string) TableTarget {
	return TableTarget{Ordinal: ordinal, SubjectRef: subject, Path: []string{term},
		Transform: TableTransform{ID: "identity", Version: 1, Args: json.RawMessage(`{}`)}}
}

func tablePublishedResults(job TableWork, byOrdinal map[int][]PublishedMatch, now time.Time) []TableWorkResult {
	results := make([]TableWorkResult, 0, len(job.Columns))
	for _, col := range job.Columns {
		col.State.Stage = BatchRequest
		if job.Start.CSV != nil {
			col.State = col.State.onCSVCatalog(job.Start.CSV.Pin)
			_, col.State.PublishedSearch = byOrdinal[col.Ordinal]
			if col.State.PublishedSearch {
				intent := col.State.Intent
				if intent == "" {
					intent = col.Metadata.Intent
				}
				if intent = NormalizeBatchIntent(intent); intent != "" && !col.State.csvRepeated(intent) {
					col.State.SearchedIntents = append(col.State.SearchedIntents, intent)
				}
			}
		}
		for _, match := range byOrdinal[col.Ordinal] {
			if ValidTableReference(match.SemanticID) && !col.State.excludesCSVTerm(match.SemanticID) {
				option := TableWorkOption{TermRef: match.SemanticID, Publication: &match}
				col.State.Options = append(col.State.Options, option)
				col.State.Sources = append(col.State.Sources, option)
			}
		}
		if len(col.State.Options) > 0 {
			col.State.Stage = TableAssess
		}
		results = append(results, TableWorkResult{Ordinal: col.Ordinal, State: col.State, Due: now})
	}
	return results
}

// Use the same target when dispatching and when binding the receipt.
// A retained option already names the exact question, including a text retry.
func (col TableWorkItem) assessmentTarget(job TableWork) TableTarget {
	opt := col.State.Options[0]
	target := tableTarget(col.Ordinal, job.ClassRef, opt.TermRef)
	if b := job.Start.CSV; b != nil {
		if opt.Target != nil && (liveCSV(b) || b.Pin.TypedColumns != nil) {
			return *opt.Target
		}
		target.Transform = b.csvTransform(col.Ordinal, opt, col.CSVTextOnly)
	}
	return target
}

func tableAssessResult(job TableWork, col TableWorkItem, raw []byte, now time.Time) TableWorkResult {
	result := TableWorkResult{Ordinal: col.Ordinal, State: col.State}
	option := col.State.Options[0]
	target := col.assessmentTarget(job)
	candidate := TableCandidate{TermRef: option.TermRef, SubjectRef: target.SubjectRef, Path: target.Path, Transform: target.Transform,
		Origin: tableWorkCandidateRef(option), AssessmentBinding: tableAssessmentBinding(job.Start, job.ClassRef, job.CatalogHash)}
	if job.Start.CSV != nil && option.Publication != nil {
		candidate.Origin.TermRef = option.Publication.RevisionID
	}
	if !candidate.decodeAssessment(raw, job.Start.CSV, col.Ordinal, col.Name, option.Publication, now) {
		result.BlockCode = InvalidOwner
		return result
	}
	if job.Start.CSV != nil && option.Target == nil && candidate.retryAsText() {
		// Checkpoint the second question before dispatch. Retained targets
		// (including renewals) must never be reclassified.
		target.Transform = csvText()
		result.State.Options = slices.Clone(result.State.Options)
		result.State.Options[0].Target = &target
		result.Due = now
		return result
	}
	if list := candidate.Codelist; list != nil && len(list.Schemes) == 0 && list.Hypothesis() {
		var p hypothesis
		if job.Start.CSV == nil || json.Unmarshal(list.Proposal, &p) != nil || p.Field != col.Name || p.PropertyIri != candidate.TermRef {
			result.BlockCode = InvalidOwner
			return result
		}
	}
	result.State.Options = result.State.Options[1:]
	if result.State.excludesCSVTerm(candidate.TermRef) || slices.ContainsFunc(candidate.Terms, func(t CSVTerm) bool { return result.State.excludesCSVTerm(t.SemanticID) }) {
		return tableNextOption(job.Start.CSV, result, option, CSVTermUnverifiable, now)
	}
	result.State.Assessments = append(result.State.Assessments, candidate)
	if job.Start.CSV != nil && option.Publication != nil {
		if selected, ok := option.renewMeaning(candidate); ok {
			result.Disposition = selected
			return result
		}
		// Finish the published batch before choosing among compatible meanings.
		return tableNextOption(job.Start.CSV, result, option, "NO_FIT_CANDIDATE", now)
	}
	if candidate.Verdict == "FIT" && option.Publication != nil && candidate.Group == nil && candidate.Codelist == nil {
		result.Disposition = TableDisposition{Kind: "PUBLISHED", Publication: option.Publication, Preferred: &candidate}
		for _, alternative := range result.State.Options {
			other := tableTarget(col.Ordinal, job.ClassRef, alternative.TermRef)
			result.Disposition.Alternatives = append(result.Disposition.Alternatives, TableCandidate{
				TermRef: alternative.TermRef, SubjectRef: other.SubjectRef, Path: other.Path, Transform: other.Transform,
				TableAssessment: TableAssessment{ReasonCodes: []string{"TABLE_ASSESSMENT_REQUIRED"}},
			})
		}
		return result
	}
	return tableNextOption(job.Start.CSV, result, option, "NO_FIT_CANDIDATE", now)
}

// CSVCandidateRefused marks an assessment refused by Semantic on an unchanged catalog.
const CSVCandidateRefused = "CANDIDATE_ASSESSMENT_REFUSED"

// RefuseCSVCandidate gives up only the refused candidate. The column goes on
// with the next one, or returns to the person with the real reason.
func RefuseCSVCandidate(csv *CSVBinding, ordinal int, state TableWorkState, now time.Time) TableWorkResult {
	state.AssessmentPending, state.AssessmentRevision, state.AssessmentDigest, state.ConsecutiveFailures = false, 0, "", 0
	if state.Stage != TableAssess || len(state.Options) == 0 {
		// The discovery request itself was refused: there is nothing to repeat.
		return TableWorkResult{Ordinal: ordinal, State: state, Disposition: TableDisposition{Kind: "OPEN", ReasonCode: CSVCandidateRefused, Alternatives: state.Assessments}}
	}
	option := state.Options[0]
	state.Options = state.Options[1:]
	return tableNextOption(csv, TableWorkResult{Ordinal: ordinal, State: state}, option, CSVCandidateRefused, now)
}

func tableNextOption(csv *CSVBinding, result TableWorkResult, option TableWorkOption, reason string, now time.Time) TableWorkResult {
	if len(result.State.Options) > 0 {
		result.Due = now
		return result
	}
	assessments := result.State.Assessments
	if csv != nil {
		assessments = slices.DeleteFunc(slices.Clone(assessments), func(c TableCandidate) bool { return c.Group != nil })
	}
	best := slices.IndexFunc(assessments, func(c TableCandidate) bool { return c.Verdict == "FIT" && now.Before(c.ExpiresAt) })
	if csv != nil && best >= 0 {
		// A vocabulary has its own decision path. It must not hide
		// direct published alternatives later in the same ranked batch.
		if plain := slices.IndexFunc(assessments, func(c TableCandidate) bool {
			return c.Verdict == "FIT" && now.Before(c.ExpiresAt) && c.Codelist == nil
		}); plain >= 0 {
			best = plain
		}
	}
	if best < 0 && option.RequestID == "" {
		result.State.Stage, result.Due = BatchRequest, now
		return result
	}
	if best >= 0 {
		preferred := assessments[best]
		options := slices.Delete(slices.Clone(assessments), best, best+1)
		result.Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &preferred, Alternatives: options}
		if csv != nil && preferred.needsPropertyChoice() {
			result.Disposition.ReasonCode = CSVMeaningLookup
		}
		if csv != nil && preferred.Codelist != nil && !preferred.Codelist.Hypothesis() {
			result.Disposition.Publication = csv.OriginalProperty(preferred, result.State.Sources)
		}
	} else {
		result.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: reason, Alternatives: assessments}
		if reason == NoFitCandidate && len(assessments) > 0 {
			if r := refusalOf("", assessments[0].TableAssessment); r != nil {
				result.Disposition.ReasonCode, result.Disposition.Reason = r.Code, r.Text()
			}
		}
	}
	return result
}

func tableWorkCandidateRef(option TableWorkOption) TableCandidateRef {
	if option.RequestID != "" {
		return TableCandidateRef{RequestID: option.RequestID, CandidateID: option.CandidateID}
	}
	return TableCandidateRef{TermRef: option.TermRef}
}

func validTableClasses(c TableRowClass) bool {
	if c.Candidates == nil || len(c.Candidates) > 5 {
		return false
	}
	seen := map[string]bool{}
	for _, candidate := range c.Candidates {
		if !ValidTableReference(candidate.ClassRef) || seen[candidate.ClassRef] || len(candidate.Definition) == 0 ||
			len(candidate.Evidence) > 32 || len(candidate.Gaps) > 32 {
			return false
		}
		seen[candidate.ClassRef] = true
	}
	return c.RecommendedRef == "" || seen[c.RecommendedRef]
}

func validTableAssessment(a TableAssessment, now time.Time) bool {
	switch a.Verdict {
	case "FIT":
		if a.Group != nil && a.Codelist != nil || a.Codelist != nil && !a.Codelist.Valid() && !a.Codelist.Hypothesis() {
			return false
		}
		return ValidTableReference(a.AssessRef) && (unitHash.MatchString(a.BindingHash) || ValidBatchHash(a.BindingHash)) &&
			now.Before(a.ExpiresAt) && len(a.Evidence) > 0
	case "INSUFFICIENT_EVIDENCE", "INCOMPATIBLE":
		return len(a.Gaps) > 0 || len(a.ReasonCodes) > 0
	default:
		return false
	}
}

func tablePrefix(s string, maxRunes int) string {
	for offset := range s {
		if maxRunes == 0 {
			return s[:offset]
		}
		maxRunes--
	}
	return s
}
