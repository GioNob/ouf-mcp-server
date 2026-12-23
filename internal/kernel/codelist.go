package kernel

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Project before making fragments or computing a cursor. Old checkpoints
// may contain samples even when their access label was OPEN.
func chatTableItem(item analysis.TableItem) analysis.TableItem {
	item.Examples = []json.RawMessage{}
	item.EvidenceRefs = []string{}
	d := &item.Disposition
	d.Proposal = nil
	d.Reason = ""
	group := func(g *analysis.TableGroup) *analysis.TableGroup {
		if g == nil {
			return nil
		}
		out := *g
		out.Transform.Args = nil
		out.Evidence = nil
		return &out
	}
	candidate := func(c analysis.TableCandidate) analysis.TableCandidate {
		c.Gaps, c.Evidence, c.Terms, c.Published = nil, nil, nil, nil
		c.Group = group(c.Group)
		c.Transform.Args = nil
		if c.Codelist != nil {
			if c.Codelist.Hypothesis() {
				c.Codelist = &analysis.TableCodelist{Proposal: c.Codelist.Proposal, Schemes: c.Codelist.Schemes, Truncated: c.Codelist.Truncated}
			} else {
				c.Codelist = nil
			}
		}
		return c
	}
	d.Group = group(d.Group)
	if d.Preferred != nil {
		c := candidate(*d.Preferred)
		d.Preferred = &c
	}
	d.Alternatives = slices.Clone(d.Alternatives)
	for n, c := range d.Alternatives {
		d.Alternatives[n] = candidate(c)
	}
	return item
}

// Cached pages have lost the owner types. Rebuild only the structural
// offer, never the evidence, examples or mapping results.
func chatOffers(value any) nextstep.Object {
	if value == nil {
		return nil
	}
	raw, err := json.Marshal(value)
	var d analysis.TableDisposition
	if err != nil || json.Unmarshal(raw, &d) != nil || d.Kind == "EXCLUDE" {
		return nil
	}
	offer := func(c analysis.TableCandidate) nextstep.Object {
		l := c.Codelist
		if l == nil || len(l.Schemes) == 0 || !l.Hypothesis() {
			return nil
		}
		return nextstep.Object{"termRef": c.TermRef, "codelist": nextstep.Object{"proposal": l.Proposal, "schemes": l.Schemes, "truncated": l.Truncated}}
	}
	out := nextstep.Object{}
	if d.Preferred != nil {
		if p := offer(*d.Preferred); p != nil {
			out["preferred"] = p
		}
	}
	var alternatives []nextstep.Object
	for _, c := range d.Alternatives {
		if a := offer(c); a != nil {
			alternatives = append(alternatives, a)
		}
	}
	if len(alternatives) > 0 {
		out["alternatives"] = alternatives
	}
	return out
}

func chatColumns(input any) []any {
	columns, _ := input.([]any)
	out := make([]any, 0, len(columns))
	for _, value := range columns {
		col := unitFields(value, "ordinal name nativeType dataType inferredType inferredDataType type baseType nullable distinctCount nullCount distinctValueCount distinctValuesCount role dataAccessLabel accessLabel redacted")
		if col != nil {
			// Older profiles used the same key for a count and for cell values.
			raw, _ := value.(nextstep.Object)
			if count, ok := raw["distinctValues"].(json.Number); ok && col["distinctCount"] == nil && col["distinctValueCount"] == nil && col["distinctValuesCount"] == nil {
				col["distinctCount"] = count
			}
			for key, val := range col {
				switch val.(type) {
				case []any, nextstep.Object:
					delete(col, key)
				}
			}
			if offers := chatOffers(raw["disposition"]); len(offers) > 0 {
				col["disposition"] = offers
			}
			out = append(out, col)
		}
	}
	return out
}

// Legacy profile pages also occur inside wait observations and layer lists.
// Keep owner data out of both the observation used by next and its text copy.
func projectChatText(result *mcp.CallToolResult) {
	for i, content := range result.Content {
		t, ok := content.(*mcp.TextContent)
		if !ok || !json.Valid([]byte(t.Text)) {
			result.Content[i] = &mcp.TextContent{Text: "{}"}
			continue
		}
		var body any
		decoder := json.NewDecoder(strings.NewReader(t.Text))
		decoder.UseNumber()
		if decoder.Decode(&body) != nil {
			continue
		}
		before, _ := json.Marshal(body)
		chatProjection(body)
		after, _ := json.Marshal(body)
		if !bytes.Equal(before, after) {
			safe := *t
			safe.Text = string(after)
			result.Content[i] = &safe
		}
	}
}

func projectCachedChat(result *mcp.CallToolResult) {
	if !manifest.CodelistEnabled() {
		return
	}
	body := ownerObject(result)
	if body == nil {
		result.StructuredContent = nil
		result.Content = nil
		return
	}
	before, _ := json.Marshal(body)
	structured, _ := result.StructuredContent.(nextstep.Object)
	original, _ := structured["next"].(nextstep.Object)
	_, fresh := result.Meta[waitProjectionMeta].(safeWaitProjection)
	// Local provenance proves the clock, never permission to copy input.
	fresh = fresh && !nextstep.PrivateArguments(original)
	delete(result.Meta, waitProjectionMeta)

	projectChatPage(body, freshTableDetail(result))
	// Rebuild cached observations using closed structures, including nested
	// profile pages. A future field cannot become a channel for examples.
	if _, wait := body["observation"]; wait {
		if fresh {
			delete(body, "next")
		}
		restrictHistory(body, "wait")
		if fresh {
			body["next"] = original
		}
	} else if !freshTableDetail(result) && !freshBatch(result) {
		restrictHistory(body, "page")
	}
	after, _ := json.Marshal(body)
	// A JSON round trip strips the private owner-clock witness. Restore it
	// only from the actual local call and only for unchanged arguments.
	if nextstep.CheckedOwnerCall(original) {
		projected, _ := body["next"].(nextstep.Object)
		if projected != nil {
			proof := projected["contract"]
			projected["contract"] = original["contract"]
			if !nextstep.CheckedOwnerCall(projected) {
				projected["contract"] = proof
			}
		}
	}
	if !bytes.Equal(before, after) {
		result.StructuredContent = body
	}
	result.Content = []mcp.Content{&mcp.TextContent{Text: string(after)}}
}

// Historical JSON does not carry the local producer's Go types. Keep
// containers and scalars separate so a nested value under a scalar key
// cannot evade the projection.
func restrictHistory(obj nextstep.Object, kind string) {
	if kind == "next" {
		controlTypes().next.project(obj)
		return
	}
	if (kind == "page" || kind == "observation" || kind == "summary") && obj["changeSeq"] != nil {
		controlTypes().summary.project(obj)
		return
	}
	const structure = "assetId profileId profileVersion jobId status resultRef errorCode diagnosticCategory format rows recordModel proposalStatus strategy view schemaHash schemaVersion columnCount rowCount nullCount distinctCount offset limit hasMore nextOffset limitsProfile unitRef unitCount layer name field dataType baseType type nullable index ordinal discoveryKind discoveryVersion metadataTruncated kind position required columnName"
	const status = "analysisId batchId state phase version revision revisionScope observationVersion mode station code retryable count total pending completed failed matched ready blocked matchedPublished candidatesReady noCandidates requestId practiceRef sourceId onboardingVersionId lockVersion receiptRef challengeStatus challengeExpired challengeRenewable humanReviewPending expiresAt reviewUrl publicationRef canonicalType nextCursor cursor notBefore pollAfterSeconds retryAfterSeconds reasonCode nextCommandKey hasMore"
	scalars := structure + " " + status
	groups := "origin metadata layers units columns unitProfileRef unitSummary identityProposal diagnostics counts"
	switch kind {
	case "wait":
		scalars = "changed code retryable analysisId"
		groups = "observation next columns"
	case "page", "observation":
		scalars += " workflowState unitKind handoffId nextAfterAssetId taskId changed unchanged historicalSnapshot legacyList partial outcome nextLineageId nextHandoffId lifecycle_state lifecycleState classification" +
			" recoveryState candidateCount completedCandidateCount lifecycleStatus revisionStatus proposalId revisionId commandKey rowVersion row_version expectedRowVersion validated_row_version currentValidationRunId validationRunId validation_run_id" +
			" executionProposalRequired candidateDisposition recoveryAction runState run_state udpHandoffConfirmed source_ref error_code semanticId semantic_id schema basisHash profileHash" +
			" waitUntil deadline decisionDeadline budgetDeadline createdAt startedAt transportNotBefore nextAttemptAt"
		groups += " tableDraft items tasks budget result profile selection activationProgress assets hits candidates readiness data assetRef deferredReaderChecks"
		if kind == "page" {
			groups += " next profileRef summary"
		} else {
			groups += " obligations"
		}
	case "tableDraft":
		scalars, groups = structure+" "+status, "items columns"
	case "items":
		scalars += " semanticId semantic_id revisionId revision_id publicationSetId publication_set_id"
	case "tasks", "predecessor":
		scalars, groups = "taskId state retryable notBefore retryAfterSeconds pollAfterSeconds nextAttemptAt", "predecessor"
	case "budget":
		scalars, groups = "plannedCalls completedTasks", ""
	case "result":
		scalars, groups = "requestId deadline waitUntil expiresAt decisionDeadline budgetDeadline createdAt startedAt", ""
	case "profile", "assetRef":
		scalars, groups = "assetId profileId profileVersion unitRef schemaHash", ""
	case "selection":
		scalars, groups = "", "unitProfileRef"
	case "activationProgress":
		scalars, groups = "readiness_phase requiresAuthenticatedHumanResume humanRecheckAllowed budgetExpiresAt", ""
	case "readiness":
		scalars, groups = "status", ""
	case "data":
		scalars, groups = "modelId batchId status version sourceId practiceRef missingTerms batches batchNumber columnsVerified columnsToVerify", ""
	case "assets", "hits", "candidates", "deferredReaderChecks":
		// Only presence is needed. The payload can include examples or free text.
		_, field := obj["fieldName"]
		clear(obj)
		if kind == "deferredReaderChecks" && field {
			obj["fieldName"] = true
		}
		return
	case "obligations":
		scalars = "owner phase code obligation"
		groups = ""
	case "diagnostics":
		scalars = "code column expected actual"
		groups = ""
	case "columns":
		scalars = "ordinal name nativeType dataType inferredType inferredDataType type baseType nullable distinctCount nullCount distinctValueCount distinctValuesCount role dataAccessLabel accessLabel redacted"
		groups = ""
	case "origin":
		scalars = "assetId"
		groups = ""
	case "unitProfileRef", "profileRef":
		scalars = "assetId profileId profileVersion unitRef schemaHash columnCount"
		groups = ""
	case "unitSummary":
		// The next step after profiling depends on these two fields.
		scalars = structure + " readyUnits singleReadyUnitRef"
	case "metadata", "layers", "units", "identityProposal":
		scalars = structure
	}
	fields := strings.Fields(scalars)
	children := strings.Fields(groups)
	for key, value := range obj {
		if key == "disposition" && (kind == "columns" || kind == "items") {
			if offers := chatOffers(value); len(offers) > 0 {
				obj[key] = offers
			} else {
				delete(obj, key)
			}
			continue
		}
		// Only action codes participate in the policy. Never copy arbitrary lists.
		if key == "allowedActions" && (kind == "page" || kind == "observation") {
			allowed := strings.Fields("CREATE_REVISION REDRAFT_SAME_FILE HUMAN_ACTIVATE HUMAN_GRANT_BUDGET HUMAN_RECHECK LIST_CANDIDATES NONE POLL_DISCOVERY PREPARE_REVIEW READ_AGAIN RENEW_REVIEW REQUEST_APPROVAL REVISE_PROPOSAL WAIT_HUMAN_DECISION WAIT_HUMAN_REVIEW WITHDRAW_CANDIDATE")
			switch actions := value.(type) {
			case []any:
				obj[key] = slices.DeleteFunc(actions, func(v any) bool {
					s, _ := v.(string)
					return !slices.Contains(allowed, s)
				})
			case string:
				if !slices.Contains(allowed, actions) {
					delete(obj, key)
				}
			default:
				delete(obj, key)
			}
			continue
		}
		switch v := value.(type) {
		case nil:
			if !slices.Contains(fields, key) && !slices.Contains(children, key) {
				delete(obj, key)
			}
		case bool, string, json.Number, float64:
			if !slices.Contains(fields, key) {
				delete(obj, key)
			}
		case nextstep.Object:
			if !slices.Contains(children, key) {
				delete(obj, key)
				continue
			}
			restrictHistory(v, key)
		case []any:
			if !slices.Contains(children, key) {
				delete(obj, key)
				continue
			}
			list := []any{}
			for _, raw := range v {
				if child, ok := raw.(nextstep.Object); ok {
					restrictHistory(child, key)
					list = append(list, child)
				}
			}
			obj[key] = list
		default:
			delete(obj, key)
		}
	}
}

// Only the local producer can supply this type. Decoded cache entries cannot.
type safeTableProjection struct{}

const tableProjectionMeta = "ouf/internalTableProjection"

func freshTableDetail(result *mcp.CallToolResult) bool {
	_, ok := result.Meta[tableProjectionMeta].(safeTableProjection)
	return ok
}

func chatProjection(value any) {
	projectChatPage(value, false)
	if body, ok := value.(nextstep.Object); ok {
		if _, wait := body["observation"]; wait {
			restrictHistory(body, "wait")
		}
	}
}

func chatProblemCode(value any) string {
	code, _ := value.(string)
	switch code {
	case "KEY_COMPLETENESS_UNIQUENESS", "VALUE_COVERAGE", "INSTANCE_CARDINALITY", "GRAPH_RECONCILIATION":
		return code
	case "INVALID_VALUE", "SOURCE_UNAVAILABLE", "BAD_GATEWAY", "CODELIST_ABSTAIN", "ANALYSIS_AUTHORITY_UNAVAILABLE", "SEMANTIC_RECEIPT_READ_REQUIRED", "SEMANTIC_VALUE_MAP_INVALID", "IDEMPOTENCY_KEY_REUSE", "ATTEMPT_IN_PROGRESS", "ATTEMPT_FAILED", "TOOL_SELECTION_STALL", "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "SEMANTIC_READ_WINDOW_BUDGET_EXHAUSTED":
		return code
	}
	if _, _, known := nextstep.ClassifyFailure(code); known || orchestration.RecordedAdoptionRefusal(code) != "" {
		return code
	}
	return orchestration.SafeSourceAPIProblem(code)
}

func projectChatPage(value any, freshDetail bool) {
	switch obj := value.(type) {
	case []any:
		for _, child := range obj {
			chatProjection(child)
		}
	case nextstep.Object:
		// The generic owner problem carries only status, approved codes and clocks.
		_, httpStatus := obj["status"].(json.Number)
		if obj["Status"] != nil && obj["Code"] != nil || httpStatus && obj["code"] != nil {
			for key := range obj {
				switch key {
				case "Status", "status", "Code", "code", "RetryAfter", "policyVersion", "retryable", "pollAfterSeconds", "retryAfterSeconds", "notBefore", "nextAttemptAt", "waitUntil", "deadline", "expiresAt", "createdAt", "startedAt", "budgetDeadline", "transportNotBefore", "next":
				default:
					delete(obj, key)
				}
			}
		}
		// Fragments can split a JSON value. Invalidate the page and its cursor together.
		for key, child := range obj {
			detail, ok := child.(nextstep.Object)
			if !ok {
				continue
			}
			field, _ := detail["field"].(string)
			if strings.EqualFold(key, "tableDetail") && !freshDetail ||
				strings.EqualFold(key, "detail") && strings.EqualFold(field, "examples") {
				clear(obj)
				obj["code"] = analysis.ErrCursor.Error()
				return
			}
		}
		if status, _ := obj["status"].(string); strings.EqualFold(status, "unresolved") || obj["unresolved"] == true {
			clear(obj)
			obj["status"] = "unresolved"
			return
		}
		for key, child := range obj {
			switch strings.ToLower(key) {
			case "message", "detail", "error", "title":
				delete(obj, key)
				continue
			case "code", "errorcode":
				obj[key] = chatProblemCode(child)
				continue
			case "diagnostics":
				rows, _ := child.([]any)
				safe := []any{}
				for _, row := range rows {
					if d := unitFields(row, "code column expected actual"); d != nil {
						chatProjection(d)
						safe = append(safe, d)
					}
				}
				obj[key] = safe
				continue
			case "rows":
				if _, ok := child.([]any); ok {
					delete(obj, key)
					continue
				}
			case "disposition":
				if _, ok := child.(nextstep.Object); ok {
					var item analysis.TableItem
					raw, err := json.Marshal(child)
					if err != nil || json.Unmarshal(raw, &item.Disposition) != nil {
						delete(obj, key)
						continue
					}
					obj[key] = chatTableItem(item).Disposition.SafeMeanings()
					continue
				}
			case "model":
				if _, ok := child.(nextstep.Object); ok {
					delete(obj, key)
					continue
				}
			case "examples", "evidencerefs":
				obj[key] = []any{}
				continue
			case "codelistsummaries", "codelistreceipt", "codelistevidence", "codelistverification":
				// Only the typed, revision-bound items from csvPage may carry summaries.
				delete(obj, key)
				continue
			case "columns":
				if cols, ok := child.([]any); ok && len(cols) > 0 {
					if _, structured := cols[0].(nextstep.Object); structured {
						obj[key] = chatColumns(cols)
						continue
					}
				}
			}
			if nextstep.CellField(key) && !strings.EqualFold(key, "rows") {
				delete(obj, key)
				continue
			}
			chatProjection(child)
		}
	}
}
