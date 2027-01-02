package kernel

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const vocabularyPending = "Copertura del vocabolario da verificare."

// projectTableItem has already removed private evidence and consumed the
// catalog provenance. Reapplying SafeMeanings would erase verified definitions.
type publicDisposition analysis.TableDisposition

// Restore only typed local projections lost in the JSON copy. A gateway
// response or a decoded cache entry cannot supply these types.
func retainPublicProjections(original any, copy nextstep.Object) {
	body, _ := original.(nextstep.Object)
	if detail, ok := body["detail"].(batchTextDetail); ok {
		copy["detail"] = detail
	}
	if draft, ok := copy["tableDraft"].(nextstep.Object); ok {
		items, _ := draft["items"].([]any)
		switch original := body["tableDraft"].(type) {
		case tableDraftProjection:
			for i, item := range original.Items {
				items[i].(nextstep.Object)["disposition"] = publicDisposition(item.Disposition)
			}
		case nextstep.Object:
			// A previous pass may have projected other fields on the page.
			rows, _ := original["items"].([]any)
			for i, row := range rows {
				fields, _ := row.(nextstep.Object)
				if d, ok := fields["disposition"].(publicDisposition); ok {
					items[i].(nextstep.Object)["disposition"] = d
				}
			}
		}
	}
	source, _ := body["items"].([]any)
	target, _ := copy["items"].([]any)
	if len(source) == len(target) {
		for i, v := range source {
			if s, ok := v.(codelistv2.PublicSummary); ok {
				target[i] = s
			}
		}
	}
	if data, ok := copy["data"].(nextstep.Object); ok {
		retainPublicProjections(body["data"], data)
	}
}

func chatSummary(s analysis.CodelistSummary) any {
	if s.Public.Contract != "" {
		return s.Public
	}
	if s.V3() {
		return nextstep.Object{"field": s.Field, "status": s.Status, "rows": s.ThreeClasses.Rows, "distinct": s.ThreeClasses.Distinct, "explanation": s.VocabularyMessage()}
	}
	if !s.V2() {
		return s
	}
	return nextstep.Object{"field": s.Field, "status": s.Status, "rows": s.Aggregate.Rows, "distinct": s.Aggregate.Distinct, "explanation": s.VocabularyMessage()}
}

// Project before making fragments or computing a cursor. Old checkpoints
// may contain samples even when their access label was OPEN.
func chatTableItem(item analysis.TableItem) analysis.TableItem {
	item.Examples = []json.RawMessage{}
	item.EvidenceRefs = []string{}
	d := &item.Disposition
	d.Proposal = nil
	if d.AutomaticVocabulary() {
		opts := slices.Clone(d.MeaningOptions)
		for i := range opts {
			opts[i].AssessRef = d.MeaningChoice(i)
			opts[i].TermRef = ""
		}
		*d = analysis.TableDisposition{Kind: d.Kind, ReasonCode: d.ReasonCode, Reason: vocabularyPending, MeaningOptions: opts}
		return item
	}
	// A page can pass through this projection twice. Only fixed public
	// messages survive, never the person's explanation or owner text.
	switch {
	case d.Kind == "EXCLUDE" && d.ReasonCode == analysis.ErrCSVVocabulary.Error():
		d.Reason = "Vocabolario non disponibile."
	case d.Reason == vocabularyPending && (d.ReasonCode == analysis.CSVMeaningRequired || d.ReasonCode == analysis.CSVMeaningChosen):
		d.Reason = vocabularyPending
	default:
		d.Reason = ""
	}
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
			c.BindingHash, c.AssessmentBinding = "", analysis.TableAssessmentBinding{}
			if c.Codelist.Hypothesis() {
				c.Codelist = &analysis.TableCodelist{Proposal: c.Codelist.Proposal, Schemes: c.Codelist.Schemes, Truncated: c.Codelist.Truncated, OmittedSchemes: c.Codelist.OmittedSchemes}
				if n := c.Codelist.OmittedSchemes; n > 0 {
					c.Codelist.Notice = omissionNotice(n)
				}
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

func omissionNotice(n int) string {
	return "Altri elenchi compatibili non mostrati: " + strconv.Itoa(n) + "."
}

// Keep the owner's order and exact IRIs. The caller measures the entire
// response, including the next step and JSON escaping, after each change.
func fitSchemes(fits func() bool, candidates ...*analysis.TableCandidate) bool {
	var lists []*analysis.TableCodelist
	for _, c := range candidates {
		if c == nil || c.Codelist == nil || len(c.Codelist.Schemes) == 0 || !c.Codelist.Hypothesis() {
			continue
		}
		list := *c.Codelist
		list.Schemes = slices.Clone(list.Schemes)
		c.Codelist = &list
		lists = append(lists, &list)
	}
	if len(lists) == 0 {
		return false
	}
	for _, limit := range []int{128, 64, 32, 16, 8, 1} {
		for _, list := range lists {
			for i, s := range list.Schemes {
				runes := []rune(s.Label)
				list.Schemes[i].Label = string(runes[:min(limit, len(runes))])
			}
		}
		if fits() {
			return true
		}
	}
	// Trim alternatives first, retaining the proposed pair for each.
	for _, list := range slices.Backward(lists) {
		for len(list.Schemes) > 1 {
			list.Schemes = list.Schemes[:len(list.Schemes)-1]
			list.Truncated = true
			list.OmittedSchemes++
			list.Notice = omissionNotice(list.OmittedSchemes)
			if fits() {
				return true
			}
		}
	}
	return false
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
		if l == nil || l.Automatic || len(l.Schemes) == 0 || !l.Hypothesis() {
			return nil
		}
		list := nextstep.Object{"proposal": l.Proposal, "schemes": l.Schemes, "truncated": l.Truncated}
		if n := l.OmittedSchemes; n > 0 {
			list["omittedSchemes"], list["notice"] = n, omissionNotice(n)
		}
		return nextstep.Object{"termRef": c.TermRef, "codelist": list}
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
		col := schemaColumn(value)
		if col != nil {
			raw, _ := value.(nextstep.Object)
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
	if (kind == "observation" || kind == "page") && obj["sourceKind"] != "API" {
		if safe, ok := fileprivacy.Cached(obj); ok {
			next := obj["next"]
			clear(obj)
			for key, value := range safe {
				obj[key] = value
			}
			if kind == "page" && next != nil {
				if step, ok := next.(nextstep.Object); ok {
					restrictHistory(step, "next")
					obj["next"] = step
				}
			}
			// The shared filter already closed every field in these file shapes.
			if obj["reasonCode"] != nil && obj["allowedActions"] != nil {
				return
			}
		}
	}
	if kind == "next" {
		controlTypes().next.project(obj)
		return
	}
	if (kind == "page" || kind == "observation" || kind == "summary") && obj["changeSeq"] != nil {
		controlTypes().summary.project(obj)
		return
	}
	const structure = "assetId profileId profileVersion jobId status resultRef errorCode headerConfirmationRequired headerConfirmed format rows recordModel proposalStatus strategy view schemaHash schemaVersion columnCount offset limit hasMore nextOffset limitsProfile unitRef unitCount name field dataType baseType type index ordinal discoveryKind discoveryVersion metadataTruncated kind position required columnName"
	const status = "analysisId batchId state phase version revision revisionScope observationVersion mode station code retryable count total pending completed failed matched ready blocked matchedPublished candidatesReady noCandidates requestId practiceRef sourceId onboardingVersionId lockVersion receiptRef challengeStatus challengeExpired challengeRenewable humanReviewPending expiresAt reviewUrl publicationRef canonicalType nextCursor cursor notBefore pollAfterSeconds retryAfterSeconds reasonCode nextCommandKey hasMore"
	scalars := structure + " " + status
	groups := "origin metadata layers units columns unitProfileRef unitSummary identityProposal diagnostics counts"
	switch kind {
	case "wait":
		scalars = "changed code retryable analysisId"
		groups = "observation next columns"
	case "page", "observation":
		scalars += " Code"
		if text, ok := obj["Status"].(string); ok {
			if n, err := strconv.Atoi(text); err == nil && len(text) == 3 && n >= 100 && n <= 599 {
				obj["Status"] = json.Number(text)
			}
		}
		if _, ok := obj["Status"].(json.Number); ok {
			scalars += " Status"
		}
		if _, ok := obj["applicationRejection"].(bool); ok {
			scalars += " applicationRejection"
		}
		if code, _ := obj["code"].(string); strings.HasPrefix(code, "SEM_REVIEW_BATCH_") {
			// projectChatPage has already validated each row and reference.
			scalars += " reviewContextRef reviewBatchId successorBatchId artifactType"
		}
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
	case "reviewItem":
		scalars, groups = "revisionId validationRunId discoveryRequestId rowVersion expectedRowVersion position itemState reason", ""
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
		if _, ok := obj["terminal"].(bool); ok {
			scalars += " onboardingVersionId profileHash basisHash revision receiptRef state challengeStatus publicationRef canonicalType workflowState reasonCode"
		}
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
		scalars = "code ordinal"
		groups = ""
	case "columns":
		scalars = columnFields
		groups = ""
	case "origin":
		scalars = "assetId"
		groups = ""
	case "unitProfileRef", "profileRef":
		scalars = "assetId profileId profileVersion unitRef schemaHash columnCount"
		groups = ""
	case "unitSummary":
		scalars, groups = unitSummaryFields, ""
	case "units", "layers":
		scalars, groups = inventoryFields, "columns"
	case "metadata", "identityProposal":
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
		if kind == "page" || kind == "observation" || kind == "data" {
			switch key {
			case "rowOutcome", "loadOutcome", "failedRules":
				if !validPublicOutcome(key, value) {
					delete(obj, key)
				}
				continue
			case "resume":
				source, _ := obj["sourceId"].(string)
				practice, _ := obj["practiceRef"].(string)
				raw, _ := json.Marshal(value)
				if resume := orchestration.CSVResume(raw, source, practice); resume != nil && obj["onboardingVersionId"] == practice && obj["terminal"] == false {
					clean, _ := json.Marshal(resume)
					obj[key] = fileprivacy.Decode(clean)
				} else {
					delete(obj, key)
				}
				continue
			case "terminal", "anomalyReviewPending", "changesRequested":
				if _, ok := value.(bool); !ok {
					delete(obj, key)
				}
				continue
			case "meaningReview":
				raw, _ := json.Marshal(value)
				var progress analysis.CSVMeaningProgress
				if json.Unmarshal(raw, &progress) == nil && progress.Valid() {
					obj[key] = progress
				} else {
					delete(obj, key)
				}
				continue
			case "outcomeReceiptRef", "verifiedReceiptRef", "challengeId":
				if id, _ := value.(string); !analysis.CanonicalUUID(id) {
					delete(obj, key)
				}
				continue
			case "missingSections":
				if list, ok := value.([]any); ok {
					obj[key] = nextstep.ProposalSections(list)
				} else {
					delete(obj, key)
				}
				continue
			}
		}
		// Only action codes participate in the policy. Never copy arbitrary lists.
		if key == "allowedActions" && (kind == "page" || kind == "observation" || kind == "data" && obj["terminal"] != nil) {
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
		case bool, string, json.Number, float64, int64:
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
					kind := key
					if code, _ := obj["code"].(string); key == "items" && strings.HasPrefix(code, "SEM_REVIEW_BATCH_") {
						kind = "reviewItem"
					}
					restrictHistory(child, kind)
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

// Only exact rule operands supplement the typed owner registries. A routing
// prefix or suffix alone cannot establish that a value is safe to disclose.
var chatRuleCodes = map[string]struct{}{
	"COLUMN_PAGE":                                 {},
	"CSV_FILE_CHANGED":                            {},
	"CSV_VISIBLE_ANOMALIES":                       {},
	"CSV_PROPOSAL_REQUIRED":                       {},
	"CSV_COMMAND_UNKNOWN":                         {},
	"CSV_READ_PRACTICE":                           {},
	"ROW_MODEL_RECORDED":                          {},
	"PUBLICATION_ACTIVE":                          {},
	"PREPARE_SOURCE_REVIEW":                       {},
	nextstep.BackgroundWait:                       {},
	"ACCESS_POLICY_REQUIRED":                      {},
	"ACTOR_NOT_ALLOWED":                           {},
	"ADMISSION_WINDOW_BUDGET_EXHAUSTED":           {},
	"ADMISSION_WINDOW_WAIT":                       {},
	"ANALYSIS_AUTHORITY_UNAVAILABLE":              {},
	"ANALYSIS_BATCH_NOT_AVAILABLE":                {},
	"ANALYSIS_BATCH_RESULT_LIMIT":                 {},
	"ANALYSIS_OPERATION_NOT_ALLOWED":              {},
	"ANALYSIS_OWNER_OUTCOME_UNCERTAIN":            {},
	"ANALYSIS_OWNER_RESPONSE_INVALID":             {},
	"ANALYSIS_START_PROOF_DENIED":                 {},
	"ASSET_AVAILABLE":                             {},
	"ATTEMPT_FAILED":                              {},
	"ATTEMPT_IN_PROGRESS":                         {},
	"AUTH_GRANT_CONSTRAINTS_INAPPLICABLE":         {},
	"AUTH_ROLE_CAPABILITY_INVALID":                {},
	"BAD_GATEWAY":                                 {},
	"CANDIDATE_ASSESSMENT_REFUSED":                {},
	"CAPABILITY_NOT_DECLARED":                     {},
	"CHANGE_NOT_REQUESTED":                        {},
	"CODELIST_ABSTAIN":                            {},
	"CODELIST_CODES":                              {},
	"CODELIST_COVERAGE":                           {},
	"CODELIST_DECISION_REQUIRED":                  {},
	"CODELIST_PERIOD":                             {},
	"CODELIST_PIN":                                {},
	"CODELIST_REVERIFY_REQUIRED":                  {},
	"CODELIST_UNAVAILABLE":                        {},
	"CONFLICT":                                    {},
	"CONSENT_EXPIRED":                             {},
	"CONTENT_CHANGED":                             {},
	"CSV_ACCESS_LABEL_UNSUPPORTED":                {},
	"CSV_BLOCKED":                                 {},
	"CSV_CONCEPT_REQUIRES_MAP_OR_LIST":            {},
	"CSV_CONFLICT":                                {},
	"CSV_CONSENT_EXPIRED":                         {},
	"CSV_CONSTRUCTOR":                             {},
	"CSV_CONSTRUCTOR_INPUTS":                      {},
	"CSV_CONTENT_CHANGED":                         {},
	"CSV_CSV_INCOMPATIBLE":                        {},
	"CSV_DUPLICATE":                               {},
	"CSV_DUPLICATE_WITHDRAWN":                     {},
	"CSV_GENERATION_CHANGED":                      {},
	"CSV_GENERATION_NOT_VISIBLE":                  {},
	nextstep.CSVHeaderWait:                        {},
	"CSV_INCOMPATIBLE":                            {},
	"CSV_INT32_OUT_OF_RANGE":                      {},
	"CSV_INVALID":                                 {},
	"CSV_KEY_EXCLUDED":                            {},
	"CSV_ALL_ROWS_QUARANTINED":                    {},
	"CSV_KEY_NOT_UNIQUE":                          {},
	"CSV_KEY_PROPERTY_REQUIRED":                   {},
	"CSV_LINKED_PROPERTY_CHOICE":                  {},
	"CSV_LINK_SEARCH_INCOMPLETE":                  {},
	"CSV_LOCAL_KEY_INVALID":                       {},
	"CSV_LOCAL_KEY_USAGE":                         {},
	"CSV_LOCAL_TERM_UNAVAILABLE":                  {},
	"CSV_MEANING_CHOSEN":                          {},
	"CSV_MEANING_LOOKUP":                          {},
	"CSV_MEANING_REQUIRED":                        {},
	"CSV_NATIVE_PROPERTY":                         {},
	"CSV_NATIVE_READER":                           {},
	"CSV_READER_LIMIT":                            {},
	"CSV_OTHER_WORDS":                             {},
	"CSV_OUTCOME_COVERAGE":                        {},
	"CSV_OUTCOME_HASH":                            {},
	"CSV_OUTCOME_INVALID":                         {},
	"CSV_OUTCOME_PENDING_SUMMARY":                 {},
	"CSV_OUTCOME_ROWS":                            {},
	"CSV_OUTCOME_SCHEMA":                          {},
	"CSV_PLAN_REQUIRED":                           {},
	"CSV_POINT_REQUIRES_LAT_LON":                  {},
	"CSV_PROPERTY_ACCESS_CONFLICT":                {},
	"CSV_PROPERTY_REPEATED":                       {},
	"CSV_PROPERTY_RULE_CONFLICT":                  {},
	"CSV_PROPERTY_TYPE_CONFLICT":                  {},
	"CSV_RECORD_PROPERTY_REQUIRED":                {},
	"CSV_REQUEST_SHAPE_REJECTED":                  {},
	"CSV_REQUIREMENTS_COMPILED":                   {},
	"CSV_REQUIREMENTS_REMAIN":                     {},
	"CSV_REVIEW_COLUMNS":                          {},
	"CSV_REVIEW_TERMS_BLOCKED":                    {},
	"CSV_REVISION_REQUIRED":                       {},
	"CSV_REVOKED":                                 {},
	"CSV_ROW_CLASS_REASON_INVALID":                {},
	"CSV_ROW_CLASS_SEARCH_REPEATED":               {},
	"CSV_ROW_NUMBER_MIXED":                        {},
	"CSV_ROW_NUMBER_USAGE":                        {},
	"CSV_SUPERSEDED":                              {},
	"CSV_SUPERSEDED_STOPPED":                      {},
	"CSV_TERMS_EXPIRED":                           {},
	"CSV_TERMS_REJECTED":                          {},
	"CSV_TERM_PROOF_REQUIRED":                     {},
	"CSV_TERM_UNVERIFIABLE":                       {},
	"CSV_VETO_CONFIRMED":                          {},
	"CSV_VISIBLE":                                 {},
	"CSV_VOCABULARY":                              {},
	"CSV_VOCABULARY_UNVERIFIED":                   {},
	"CSV_COMPARISON_ENDED":                        {},
	"CSV_WITHDRAWN":                               {},
	"DATATYPE_RANGE_UNSUPPORTED":                  {},
	"DATA_LABEL_REQUIRED":                         {},
	"DECIMAL_CONSTRAINT":                          {},
	"DELEGATION_REQUIRED":                         {},
	"DISTINCT_VALUES_PAGE":                        {},
	"DOMAIN_NOT_ESTABLISHED":                      {},
	"DUPLICATE":                                   {},
	"DUPLICATE_DEFAULT":                           {},
	"DUPLICATE_WITHDRAWN":                         {},
	"EPOCH_CHANGED":                               {},
	"EXCLUDED_CONDITION":                          {},
	"EXCLUDED_DEPENDENCY":                         {},
	"EXECUTION_PROPOSAL_REQUIRED":                 {},
	"EXPLICIT_DENY":                               {},
	"FAILED":                                      {},
	"FILE_FORMAT_REFUSED":                         {},
	"FILE_SELECTION_PENDING":                      {},
	"FILE_SIZE_REFUSED":                           {},
	"FORMAT_UNSUPPORTED":                          {},
	"GPKG_CRS_UNDECLARED":                         {},
	"GPKG_GEOMETRY_3D":                            {},
	"GPKG_METADATA_MISSING":                       {},
	"GPKG_MULTIPLE_GEOMETRY_COLUMNS":              {},
	"GPKG_PRIMARY_KEY_INVALID":                    {},
	"GRAPH_RECONCILIATION":                        {},
	"GROUP_CONDITION":                             {},
	"GROUP_MISSING":                               {},
	"GROUP_OVERLAP":                               {},
	"GROUP_REASON":                                {},
	"HANDOFF_DEADLINE_REQUIRED":                   {},
	"HUMAN_PROOF_REQUIRED":                        {},
	"HUMAN_REQUIRED":                              {},
	"IDEMPOTENCY_KEY_REUSE":                       {},
	"INCOMPATIBLE":                                {},
	"INPUT_DEPENDENCY":                            {},
	"INSTANCE_CARDINALITY":                        {},
	"INVALID":                                     {},
	"INVALID_TOKEN":                               {},
	"INVALID_VALUE":                               {},
	"JOIN_TYPE":                                   {},
	"KEY_COMPLETENESS_UNIQUENESS":                 {},
	"KEY_INCOMPLETE":                              {},
	"KEY_SCOPE":                                   {},
	"IDENTICAL_ROWS":                              {},
	"KEY_UNIQUENESS_OR_MINIMALITY":                {},
	"LEAF_COVERAGE":                               {},
	"LIST_DEPENDENCY":                             {},
	"LIST_TARGET":                                 {},
	"LIST_TYPE":                                   {},
	"MANDATE_EXPIRED":                             {},
	"MANDATE_GENERATION_CHANGED":                  {},
	"MANDATE_NOT_FOUND":                           {},
	"MANDATE_REVOKED":                             {},
	"MANDATE_VERSION_CHANGED":                     {},
	"NEW_PUBLICATION_REQUIRED":                    {},
	"NODE_CYCLE":                                  {},
	"NODE_KEY":                                    {},
	"NODE_KEY_REPEATED":                           {},
	"NODE_PORTION":                                {},
	"NODE_SCOPE":                                  {},
	"NOT_DISPATCHED":                              {},
	"NO_FIT_CANDIDATE":                            {},
	"NO_OBJECTS":                                  {},
	"NO_POLICY_BUNDLE":                            {},
	"NO_RECORD_GROUP":                             {},
	"OBJECT_RESOLUTION_REQUIRED":                  {},
	"OBSERVATION_INTERVAL":                        {},
	"ONB_ACQUISITION_LIMIT_BELOW_PROFILE":         {},
	"ONB_ACQUISITION_LIMIT_INSTALLATION_EXCEEDED": {},
	"ONB_API_SCHEMA_OBSERVATION_CHANGED":          {},
	"ONB_BAD_REQUEST":                             {},
	"ONB_DATATYPE_UNRESOLVED":                     {},
	"ONB_EXECUTION_PROPOSAL_REQUIRED":             {},
	"ONB_FILE_LIMIT_EXCEEDED":                     {},
	"ONB_FILE_MEDIA_TYPE_MISMATCH":                {},
	"ONB_FILE_MEDIA_TYPE_UNSUPPORTED":             {},
	"ONB_GOVERNED_IDENTITY_INVALID":               {},
	"ONB_HANDOFF_UNKNOWN":                         {},
	"ONB_READER_UNSUPPORTED":                      {},
	"ONB_READ_OPTIONS_UNSUPPORTED":                {},
	"ONB_REVIEW_INTERNAL_ERROR":                   {},
	"ONB_REVISION_PRECONDITION":                   {},
	"REJECTED":                                    {},
	"CANCELLED":                                   {},
	"DESTINATION_REQUIRED":                        {},
	"BASE_CHANGED":                                {},
	orchestration.CodelistInvalid:                 {},
	"ONB_REVIEW_STALE_VERSION":                    {},
	"ONB_REVISION_ASSET_SOURCE_CONFLICT":          {},
	"ONB_REVISION_CSV_INCOMPATIBLE":               {},
	"ONB_REVISION_PARENT_DRIFT":                   {},
	"ONB_SCHEMA_ISSUE_NOT_OPEN":                   {},
	"ONB_SEMANTIC_REF_FORM_INVALID":               {},
	"ONB_SEMANTIC_REF_VERSION_MISMATCH":           {},
	"ONB_UNIT_ASSET_ALREADY_BOUND":                {},
	"ONB_UNIT_FORMAT_UNSUPPORTED":                 {},
	"ONB_UNIT_SELECTION_CHANGED":                  {},
	"OUTCOME_COVERAGE":                            {},
	"OUTCOME_HASH":                                {},
	"OUTCOME_INVALID":                             {},
	"OUTCOME_PENDING_SUMMARY":                     {},
	"OUTCOME_REQUIRES_RECONCILIATION":             {},
	"OUTCOME_ROWS":                                {},
	"OUTCOME_SCHEMA":                              {},
	"OWNER_OUTCOME_UNCERTAIN":                     {},
	"OWNER_MAPPING_INVALID":                       {},
	"ONB_HEADER_NOT_CONFIRMED":                    {},
	"ONB_FILE_PROFILE_FAILED":                     {},
	"ONB_PROFILE_LEASE_EXHAUSTED":                 {},
	"OWNER_REVIEW_LINK_REQUIRED":                  {},
	"OWNER_REVIEW_LINK_UNAVAILABLE":               {},
	"TABLE_REVIEW_DISABLED":                       {},
	"PAIR_FIELD":                                  {},
	"PLAN_COLUMN_DISCOVERY":                       {},
	"PREVIOUS_BASIS":                              {},
	"PROFILE_READY":                               {},
	"PROPOSAL_RECEIPT_NOT_FOUND":                  {},
	"RANGE_TYPE_INCOMPATIBLE":                     {},
	"READ_VERIFIED":                               {},
	"RECHECK_COLLISIONS":                          {},
	"RECHECK_DEPENDENCIES":                        {},
	"RECORD_GROUP_REF":                            {},
	"RECORD_KEY":                                  {},
	"RECOVERY_ROUTE_UNAVAILABLE":                  {},
	"RETRY_BUDGET_EXHAUSTED":                      {},
	"REVOKED":                                     {},
	"ROOT_SHADOW":                                 {},
	"ROW_ARGUMENTS":                               {},
	"ROW_AUTHORITY_REQUIRED":                      {},
	"ROW_DATASET":                                 {},
	"ROW_EXECUTION_PINS":                          {},
	"ROW_ID":                                      {},
	"ROW_LEAF":                                    {},
	"ROW_PENDING_BASIS":                           {},
	"ROW_SIZE":                                    {},
	"ROW_STALE_VERSION":                           {},
	"SCOPE_MISSING":                               {},
	"SEMANTIC_ADOPTION_REJECTED":                  {},
	"SEMANTIC_ADOPTION_UNAVAILABLE":               {},
	"SEMANTIC_IDENTITY_MISMATCH":                  {},
	"SEMANTIC_READ_WINDOW_BUDGET_EXHAUSTED":       {},
	"SEMANTIC_RECEIPT_READ_REQUIRED":              {},
	"SEMANTIC_VALUE_MAP_INVALID":                  {},
	orchestration.ColumnAnswerInvalid:             {},
	"SEM_ASSESS_BINDING_STALE":                    {},
	"SEM_CAPABILITY_REQUIRED:ouf.semantic.discovery.adopt": {},
	"SEM_DISCOVERY_POLICY_DENIED":                          {},
	"SEM_DISCOVERY_RECEIPT_INVALID":                        {},
	"SEM_PROPOSAL_RECEIPT_INVALID":                         {},
	"SEM_READ_POLICY_DENIED":                               {},
	"SEM_READ_RECEIPT_INVALID":                             {},
	"SEM_REVIEW_BATCH_ALREADY_DECIDED":                     {},
	"SEM_REVIEW_BATCH_ALREADY_RESUBMITTED":                 {},
	"SEM_REVIEW_BATCH_COLLECTING_LIMIT":                    {},
	"SEM_REVIEW_BATCH_DECISION_REQUIRED":                   {},
	"SEM_REVIEW_BATCH_DEPENDENCY_NOT_APPROVED":             {},
	"SEM_REVIEW_BATCH_DISABLED":                            {},
	"SEM_REVIEW_BATCH_EMPTY":                               {},
	"SEM_REVIEW_BATCH_ITEMS_NOT_READY":                     {},
	"SEM_REVIEW_BATCH_ITEM_DUPLICATE_ARTIFACT":             {},
	"SEM_REVIEW_BATCH_ITEM_NOT_OWNED":                      {},
	"SEM_REVIEW_BATCH_ITEM_TYPE_UNSUPPORTED":               {},
	"SEM_REVIEW_BATCH_ITEM_UNDER_REVIEW":                   {},
	"SEM_REVIEW_BATCH_NOT_COLLECTING":                      {},
	"SEM_REVIEW_BATCH_NOT_FOUND":                           {},
	"SEM_REVIEW_BATCH_STALE_CARD":                          {},
	"SEM_TERM_NOT_IN_RELEASE":                              {},
	"SIZE_INVALID":                                         {},
	"SOURCE_API_CADENCE_REQUIRED":                          {},
	"SOURCE_API_COLLECTION_SELECTION_REQUIRED":             {},
	"SOURCE_API_ENDPOINT_REQUIRED":                         {},
	"SOURCE_API_PRACTICE_SELECTION_REQUIRED":               {},
	"SOURCE_API_RECEIPT_REQUIRED":                          {},
	"SOURCE_REVIEW_READ_REQUIRED":                          {},
	"SOURCE_UNAVAILABLE":                                   {},
	"SOURCE_UNIT_READY":                                    {},
	"STALE_POLICY_BUNDLE":                                  {},
	"SUCCEEDED":                                            {},
	"SUPERSEDED":                                           {},
	"SUPERSEDED_STOPPED":                                   {},
	"TABLE_ASSESSMENT_EXPIRED":                             {},
	"TABLE_ASSESSMENT_REQUIRED":                            {},
	"TABLE_ROW_CLASS_REQUIRED":                             {},
	"TARGET_VALUES_INVALID":                                {},
	"TENANT_MISMATCH":                                      {},
	"TOOL_SELECTION_STALL":                                 {},
	"TRANSFORM_TYPE":                                       {},
	"UNKNOWN":                                              {},
	"UNKNOWN_CHANGE":                                       {},
	"UNKNOWN_PARENT":                                       {},
	"VALUE_COVERAGE":                                       {},
	"VALUE_EVIDENCE_MISSING":                               {},
	"VETO_CONFIRMED":                                       {},
	"VOCABULARY":                                           {},
	"WAIT_START_UNAVAILABLE":                               {},
	"WITHDRAWN":                                            {},
	"XLSX_CELL_ERROR":                                      {},
	"XLSX_COLUMN_LIMIT":                                    {},
	"XLSX_DATA_OUTSIDE_HEADER":                             {},
	"XLSX_DATE_OUT_OF_RANGE":                               {},
	"XLSX_EMPTY_SHEET":                                     {},
	"XLSX_FORMULA_WITHOUT_CACHED_VALUE":                    {},
	"XLSX_HEADER_INVALID":                                  {},
	"XLSX_MERGED_CELLS":                                    {},
	"XLSX_ROW_LIMIT":                                       {},
	"XLSX_TIME_ZONE_UNDECLARED":                            {},
}

func chatProblemCode(value any) string {
	code, _ := value.(string)
	if manifest.ReferencesEnabled() {
		switch code {
		case "REFERENCE_CURSOR_STALE", "REFERENCE_ARGUMENTS", "REFERENCE_AUTHORITY", "REFERENCE_TARGET_DENIED", "SEMANTIC_REFERENCE_READ":
			return code
		}
	}
	if manifest.CSVVersionEnabled() && (orchestration.CSVVersionCode(code) || code == "BUDGET_EXHAUSTED" || code == analysis.CSVOpeningOver || code == analysis.CSVOpeningResumed) {
		return code
	}
	if code != "CSV_AUTHORITY" && orchestration.ExactDenial(code) {
		return code
	}
	if _, ok := chatRuleCodes[code]; ok {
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
		projectMeaningReview(obj)
		// The generic owner problem carries only status, approved codes and clocks.
		_, httpStatus := obj["status"].(json.Number)
		code, _ := obj["code"].(string)
		if strings.HasPrefix(code, "SEM_REVIEW_BATCH_") && chatProblemCode(code) == code {
			// A cached problem has no owner provenance. Rebuild it with the
			// same closed diagnostic schema as a fresh review response.
			raw, _ := json.Marshal(obj)
			next, _ := obj["next"].(nextstep.Object)
			status := obj["status"]
			clear(obj)
			obj["code"] = code
			switch status.(type) {
			case json.Number, int, float64:
				obj["status"] = status
			}
			if next != nil {
				obj["next"] = next
			}
			projectReviewProblem(obj, raw)
		} else if code == "ONB_UNIT_REJECTED" && httpStatus {
			safe := fileprivacy.Problem(obj, nil, code)
			if n, ok := obj["next"].(nextstep.Object); ok {
				safe["next"] = n
			}
			clear(obj)
			for key, v := range safe {
				obj[key] = v
			}
		} else if obj["Status"] != nil && obj["Code"] != nil || httpStatus && obj["code"] != nil {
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
		if manifest.CodelistV3Enabled() && (obj["contract"] == "ouf.codelist.proposal.v3" || obj["contract"] == "ouf.codelist.summary.v3") || obj["contract"] == "ouf.codelist.proposal.v2" || obj["contract"] == "ouf.codelist.summary.v2" {
			clear(obj)
			return
		}
		if (obj["headerConfirmed"] != nil || obj["headerUncertain"] != nil || obj["headerConfirmationRequired"] != nil || obj["format"] != nil || obj["view"] == "COLUMNS" || obj["view"] == "UNIT" && obj["sourceKind"] != "API") && analysis.HeaderPending(obj) {
			safe := fileprivacy.Profile(obj)
			obj["headerConfirmationRequired"] = true
			delete(obj, "layers")
			for _, key := range []string{"columns", "metadata", "unitSummary"} {
				if safe[key] == nil {
					delete(obj, key)
				} else {
					obj[key] = safe[key]
				}
			}
		}
		for key, child := range obj {
			switch strings.ToLower(key) {
			case "rowoutcome", "loadoutcome", "failedrules":
				stripRowOutcomes(obj)
				continue
			case "detail":
				if _, ok := child.(batchTextDetail); !ok {
					delete(obj, key)
				}
				continue
			case "message", "error", "title":
				if key != "message" || !fileprivacy.LimitReason(obj) {
					delete(obj, key)
				}
				continue
			case "code", "errorcode":
				obj[key] = chatProblemCode(child)
				continue
			case "diagnostics":
				obj[key] = fileprivacy.Diagnostics(child, nil)
				continue
			case "rows":
				switch child.(type) {
				case json.Number, float64, int64, int:
				default:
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
					// A decoded page cannot prove catalog provenance.
					for i := range item.Disposition.MeaningOptions {
						item.Disposition.MeaningOptions[i].FromCatalog = false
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
