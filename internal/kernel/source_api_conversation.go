package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const sourceAPIConversation = "ouf.source-api-conversation.v1"

var sourceAPIRef = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)
var sourceAPICollection = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

func sourceAPIIdentifier(value any, pattern *regexp.Regexp) bool {
	str, ok := value.(string)
	return ok && pattern.MatchString(str) && !credentialText(str)
}

func issueSourceAPICommandKey(body, next nextstep.Object) {
	if body == nil || next["action"] != "BLOCKED" || next["actor"] != "AGENT" {
		return
	}
	switch next["reasonCode"] {
	case "SOURCE_API_CADENCE_REQUIRED", "SOURCE_API_QUOTA_EXCEEDED":
		obs := body
		if nested, ok := body["sourceAPI"].(nextstep.Object); ok {
			obs = nested
		}
		if body["nextCommandKey"] == nil {
			body["nextCommandKey"] = obs["nextCommandKey"]
			if body["nextCommandKey"] == nil {
				body["nextCommandKey"] = uuid.NewString()
			}
		}
		options, _ := next["alternatives"].([]nextstep.Object)
		for _, option := range options {
			if option["tool"] == "source.api.cadence.set" {
				args := unitFields(obs, "practiceRef collection sourceId onboardingVersionId expectedVersion")
				args["commandKey"] = body["nextCommandKey"]
				option["arguments"] = args
			}
		}
	case "SOURCE_API_ENDPOINT_REQUIRED", "SOURCE_API_PRACTICE_SELECTION_REQUIRED", "SOURCE_API_ENDPOINT_INVALID":
		body["nextCommandKey"] = uuid.NewString()
	case "SOURCE_API_COLLECTION_SELECTION_REQUIRED":
		if body["schema"] == sourceAPIConversation || body["sourceAPI"] != nil {
			body["nextCommandKey"] = uuid.NewString()
		}
	}
}

// The owner reports state and evidence. Its messages, endpoints, credential
// references and next blocks never become part of the MCP projection.
func projectAPIConversation(raw nextstep.Object) nextstep.Object {
	if raw["schema"] != sourceAPIConversation || !sourceAPIIdentifier(raw["state"], onboardingReaderCode) {
		return nil
	}
	if runVeto(raw) && (raw["state"] == "TIME_ZERO_COMPLETE" || raw["state"] == "TIME_ZERO_RUNNING" ||
		raw["state"] == "DELTA_COMPLETE" || raw["state"] == "DELTA_RUNNING") {
		return nil
	}
	out := unitFields(raw, "schema state practiceRef bindingRef collection currentCollection sourceId onboardingVersionId parentVersionId publicationId publicationRef runId commandKey nextCommandKey expectedVersion configurationHash analysisId incidentKey observedSchemaRef noticeStatus resolutionReason positionState blockCode positionExpiresAt confirmedCheckpointRef frozenCheckpointRef gapFromCheckpointRef gapToCheckpointRef positionConfirmed udpHandoffConfirmed definitive canonicalType boundSourceId observationVersion comparisonFingerprint expiresAt deadline retryAfterSeconds pollAfterSeconds hasMore nextCursor selectionCount observationPolls executionProposalRequired workflowState reasonCode transportNotBefore")
	if out["frozenCheckpointRef"] == nil && raw["previousCheckpointRef"] != nil {
		out["frozenCheckpointRef"] = raw["previousCheckpointRef"]
	}
	for key, value := range out {
		if value == nil {
			continue
		}
		switch key {
		case "expectedVersion", "selectionCount", "pollAfterSeconds", "retryAfterSeconds", "observationPolls":
			if !safeOwnerInteger(value) {
				return nil
			}
		case "hasMore", "positionConfirmed", "udpHandoffConfirmed", "definitive", "executionProposalRequired":
			if _, ok := value.(bool); !ok {
				return nil
			}
		case "incidentKey":
			if !sourceAPIIdentifier(value, schemaIncidentKey) {
				return nil
			}
		default:
			if v, ok := value.(string); !ok || len(v) == 0 || len(v) > 256 {
				return nil
			}
		}
	}
	for _, key := range []string{"practiceRef", "publicationRef", "observedSchemaRef", "onboardingVersionId", "parentVersionId", "runId", "comparisonFingerprint"} {
		if v := out[key]; v != nil && !sourceAPIIdentifier(v, sourceAPIRef) {
			return nil
		}
	}
	for _, key := range []string{"collection", "currentCollection"} {
		if v := out[key]; v != nil && !sourceAPIIdentifier(v, sourceAPICollection) {
			return nil
		}
	}
	for _, key := range []string{"frozenCheckpointRef", "gapFromCheckpointRef", "gapToCheckpointRef"} {
		if v := out[key]; v != nil && !safeCheckpointRef(v) {
			return nil
		}
	}
	if v := out["confirmedCheckpointRef"]; v != nil && !safeCheckpointRef(v) {
		return nil
	}
	for _, field := range []string{"positionExpiresAt", "transportNotBefore"} {
		if v := out[field]; v != nil {
			if _, err := time.Parse(time.RFC3339Nano, v.(string)); err != nil {
				return nil
			}
		}
	}
	for _, key := range []string{"noticeStatus", "resolutionReason", "positionState", "blockCode", "workflowState", "reasonCode"} {
		if v := out[key]; v != nil && !sourceAPIIdentifier(v, onboardingReaderCode) {
			return nil
		}
	}
	if raw["nextCommandKey"] != nil {
		key := stringField(out, "nextCommandKey")
		parsed, err := uuid.Parse(key)
		if err != nil || parsed.String() != key || parsed.Version() != 4 || parsed.Variant() != uuid.RFC4122 {
			return nil
		}
	}
	if raw["differences"] != nil {
		differences, ok := projectSchemaDifferences(raw["differences"])
		if !ok {
			return nil
		}
		out["differences"] = differences
	}
	for _, key := range []string{"selection", "practices"} {
		if raw[key] == nil {
			continue
		}
		rows, ok := raw[key].([]any)
		if !ok || key == "practices" && len(rows) > 4 || len(rows) > 128 {
			return nil
		}
		items := make([]any, 0, len(rows))
		seen := map[string]bool{}
		for _, item := range rows {
			field, pattern := "practiceRef", sourceAPIRef
			if key == "selection" {
				field, pattern = "collection", sourceAPICollection
			}
			row := unitFields(item, field+" title currentCollection state sourceId")
			if row == nil || !sourceAPIIdentifier(row[field], pattern) {
				return nil
			}
			id := row[field].(string)
			if seen[id] {
				return nil
			}
			seen[id] = true
			for _, value := range row {
				if s, ok := value.(string); !ok || len(s) > 256 {
					return nil
				}
			}
			items = append(items, row)
		}
		out[key] = items
	}
	for key, fields := range map[string]string{
		"unitProfileRef":   "profileId profileVersion unitRef schemaHash",
		"quota":            "limit estimatedLoad minimumPollInterval",
		"schemaDifference": "previousSchemaVersion observedSchemaVersion addedFields changedFields removedFields",
	} {
		if raw[key] != nil {
			out[key] = unitFields(raw[key], fields)
			if out[key] == nil {
				return nil
			}
		}
	}
	if difference, _ := out["schemaDifference"].(nextstep.Object); difference != nil {
		for field, value := range difference {
			switch field {
			case "addedFields", "changedFields", "removedFields":
				rows, ok := value.([]any)
				if !ok || len(rows) > 1024 || slices.ContainsFunc(rows, func(v any) bool { return !safeSchemaText(v, 256) }) {
					return nil
				}
			default:
				if !safeSchemaText(value, 256) {
					return nil
				}
			}
		}
	}
	if raw["prepareArguments"] != nil {
		args := apiPrepareFields(raw["prepareArguments"])
		if args == nil {
			return nil
		}
		out["prepareArguments"] = args
	}
	if raw["reviewUrl"] != nil {
		link, linkOK := raw["reviewUrl"].(string)
		end, endOK := raw["expiresAt"].(string)
		if !linkOK || !endOK || nextstep.OwnerLink(link, end, time.Time{}).Status != nextstep.LinkAvailable {
			return nil
		}
		out["reviewUrl"] = link
	}
	if containsCredential(out) {
		return nil
	}
	return out
}

func safeOwnerInteger(value any) bool {
	n, ok := value.(float64)
	if number, isNumber := value.(json.Number); isNumber {
		var err error
		n, err = number.Float64()
		ok = err == nil
	}
	return ok && n >= 0 && n <= 9007199254740991 && n == float64(int64(n))
}

func apiConversationState(tool string, args, out nextstep.Object) bool {
	state, _ := out["state"].(string)
	var allowed []string
	switch tool {
	case "source.api.registration.prepare":
		allowed = []string{"CREDENTIAL_REQUIRED", "CREDENTIAL_REJECTED"}
	case "source.api.collections.select":
		allowed = []string{"COLLECTION_SELECTED", "NEXT_COLLECTION"}
	case "source.api.cadence.set":
		if state == "QUOTA_EXCEEDED" && args["commandKey"] != nil && args["commandKey"] == out["nextCommandKey"] {
			return false
		}
		allowed = []string{"TIME_ZERO_CONFIRMATION_REQUIRED", "QUOTA_EXCEEDED"}
	case "source.api.prepare":
		allowed = []string{"UNIT_REQUIRED"}
	case "ouf.ingestion.delta.read":
		if out["state"] == "DELTA_RUNNING" {
			return nextstep.PeriodicRunView(tool, args, out)
		}
		allowed = []string{"SCHEMA_CHANGED", "REVISION_PENDING", "RESUME_RUNNING", "DELTA_COMPLETE", "POSITION_LOST", "BLOCKED"}
	case "source.api.read":
		return args["view"] != "UNIT" && state != "" && (args["commandKey"] == nil || args["commandKey"] == out["commandKey"])
	default:
		return false
	}
	return slices.Contains(allowed, state)
}

func apiConversationMatches(args, out nextstep.Object) bool {
	for _, key := range []string{"practiceRef", "sourceId", "bindingRef", "collection", "publicationRef", "publicationId", "onboardingVersionId", "parentVersionId", "incidentKey", "observedSchemaRef", "runId"} {
		if args[key] != nil && args[key] != out[key] {
			return false
		}
	}
	return args["unitProfileRef"] == nil || out["unitProfileRef"] == nil || reflect.DeepEqual(args["unitProfileRef"], out["unitProfileRef"])
}

// Ingestion exposes a bounded authorized row projection, with the decision
// named by reasonCode. Normalize only its documented conversation states.
func nativeAPIIngestion(tool string, args, body nextstep.Object, now time.Time, maximum int) nextstep.Object {
	if body["partial"] == true {
		return nil
	}
	row := nextstep.Observation(tool, args, body)
	if tool == "ouf.ingestion.delta.read" {
		row = deltaObservation(args, body)
		if row["schema"] == sourceAPIConversation {
			return projectDeltaConversation(args, row, now, maximum)
		}
		if conversation, _ := row["sourceAPI"].(nextstep.Object); conversation != nil {
			return projectDeltaConversation(args, conversation, now, maximum)
		}
	}
	state := map[string]string{
		"SOURCE_API_TIME_ZERO_RUNNING": "TIME_ZERO_RUNNING", "SOURCE_API_TIME_ZERO_COMPLETE": "TIME_ZERO_COMPLETE",
		"SOURCE_API_DELTA_RUNNING": "DELTA_RUNNING", "SOURCE_API_DELTA_COMPLETE": "DELTA_COMPLETE",
		"SCHEMA_CHANGED": "SCHEMA_CHANGED", "NEW_PUBLICATION_REQUIRED": "SCHEMA_CHANGED", "POSITION_LOST": "POSITION_LOST",
		"EPOCH_CHANGED": "POSITION_LOST", "REVISION_PENDING": "REVISION_PENDING", "RESUME_RUNNING": "RESUME_RUNNING",
		"SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED": "BLOCKED", "PUBLICATION_NOT_ENABLED": "BLOCKED", "RUN_REVIEW_REQUIRED": "BLOCKED",
	}[stringField(row, "reasonCode")]
	if state == "" || row["sourceId"] == nil || row["sourceId"] != args["sourceId"] {
		return nil
	}
	if state == "SCHEMA_CHANGED" && tool == "ouf.ingestion.status" && row["incidentKey"] == nil && row["reasonCode"] == "NEW_PUBLICATION_REQUIRED" {
		return nil
	}
	out := maps.Clone(row)
	out["schema"], out["state"] = sourceAPIConversation, state
	for _, key := range []string{"practiceRef", "canonicalType"} {
		if args[key] != nil && out[key] == nil {
			out[key] = args[key]
		}
	}
	periodic := nextstep.PeriodicRunView(tool, args, out)
	if state == "TIME_ZERO_COMPLETE" && !periodic && out["positionConfirmed"] == nil {
		out["positionConfirmed"] = sourceAPIIdentifier(out["confirmedCheckpointRef"], checkpointReference)
	}
	if state == "DELTA_COMPLETE" && !periodic && out["definitive"] == nil {
		out["definitive"] = safeCheckpointRef(out["confirmedCheckpointRef"])
	}
	if out["frozenCheckpointRef"] == nil {
		switch state {
		case "SCHEMA_CHANGED":
			out["frozenCheckpointRef"] = row["confirmedCheckpointRef"]
		case "POSITION_LOST":
			out["frozenCheckpointRef"] = row["gapFromCheckpointRef"]
		}
	}
	if row["reasonCode"] == "EPOCH_CHANGED" {
		out["positionState"] = "EPOCH_CHANGED"
	}
	if periodic {
		if runVeto(body) || body["noticeStatus"] != nil || body["incidentKey"] != nil {
			return nil
		}
		if body["items"] != nil {
			due, valid := orchestration.OwnerDue(body, now, time.Time{}, "")
			if !valid {
				return nil
			}
			if !due.IsZero() {
				out["transportNotBefore"] = due.UTC().Format(time.RFC3339Nano)
			}
		}
		return projectPeriodicRun(args, out, now, maximum)
	}
	if tool == "ouf.ingestion.delta.read" && state == "DELTA_RUNNING" {
		out["state"] = "RESUME_RUNNING"
	}
	if tool == "ouf.ingestion.delta.read" {
		return projectDeltaConversation(args, out, now, maximum)
	}
	if row["nextAction"] == "POLL" && !setSourceAPIPollDeadline(args, out, now, maximum) {
		return nil
	}
	return projectAPIConversation(out)
}

func projectDeltaConversation(args, raw nextstep.Object, now time.Time, maximum int) nextstep.Object {
	if nextstep.PeriodicRunView("ouf.ingestion.delta.read", args, raw) {
		return projectPeriodicRun(args, raw, now, maximum)
	}
	out := projectAPIConversation(raw)
	noticeStatus := out["noticeStatus"]
	if (out["incidentKey"] != nil || noticeStatus == "OPEN") && (out["state"] == "RESUME_RUNNING" || out["state"] == "DELTA_COMPLETE") {
		if noticeStatus == "RESOLVED" && out["definitive"] == true && out["confirmedCheckpointRef"] != nil {
			out["state"] = "DELTA_COMPLETE"
		} else {
			out["state"], out["definitive"] = "RESUME_RUNNING", false
		}
	}
	if out["state"] == "RESUME_RUNNING" && !setSourceAPIPollDeadline(args, out, now, maximum) {
		return nil
	}
	return out
}

func runVeto(raw nextstep.Object) bool {
	switch raw["runState"] {
	case "FAILED", "ABORTED", "CANCELLED", "BLOCKED", "DISABLED", "PAUSED", "POSITION_LOST", "SCHEMA_CHANGED":
		return true
	}
	return false
}

func projectPeriodicRun(args, raw nextstep.Object, now time.Time, maximum int) nextstep.Object {
	out := projectAPIConversation(raw)
	if out == nil || !sourceAPIIdentifier(out["publicationId"], sourceAPIRef) {
		return nil
	}
	state := stringField(out, "state")
	reason := "SOURCE_API_" + state
	if out["reasonCode"] != nil && out["reasonCode"] != reason ||
		out["workflowState"] != nil && out["workflowState"] != reason && out["workflowState"] != state {
		return nil
	}
	if state == "TIME_ZERO_RUNNING" || state == "DELTA_RUNNING" {
		if state == "TIME_ZERO_RUNNING" && out["deadline"] == nil && args["pollDeadline"] == nil ||
			!clampSourceAPIPollDeadline(args, out, now, maximum) {
			return nil
		}
	}
	if !nextstep.PeriodicRunProven(args, out, now) {
		return nil
	}
	return out
}

func setSourceAPIPollDeadline(args, out nextstep.Object, now time.Time, maximum int) bool {
	if out["deadline"] != nil {
		return true
	}
	return clampSourceAPIPollDeadline(args, out, now, maximum)
}

func clampSourceAPIPollDeadline(args, out nextstep.Object, now time.Time, maximum int) bool {
	if maximum <= 0 {
		maximum = nextstep.DefaultWaitMaxSeconds
	}
	deadline := now.Add(time.Duration(maximum) * time.Second)
	for _, raw := range []any{out["deadline"], args["pollDeadline"]} {
		if raw == nil {
			continue
		}
		value, _ := raw.(string)
		end, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return false
		}
		if end.Before(deadline) {
			deadline = end
		}
	}
	if !now.Before(deadline) {
		return false
	}
	out["deadline"] = deadline.UTC().Format(time.RFC3339Nano)
	return true
}

func deltaObservation(args, body nextstep.Object) nextstep.Object {
	if body["schema"] == sourceAPIConversation || body["items"] == nil {
		return body
	}
	rows, ok := body["items"].([]any)
	if !ok || body["partial"] == true {
		return nil
	}
	var selected nextstep.Object
	for _, item := range rows {
		row, _ := item.(nextstep.Object)
		if row["sourceId"] != args["sourceId"] || !apiConversationMatches(args, row) {
			continue
		}
		if selected != nil {
			return nil
		}
		selected = row
	}
	return selected
}

var checkpointReference = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,255}$`)

func stringField(o nextstep.Object, field string) string {
	s, _ := o[field].(string)
	return s
}

func apiConversationProblem(p *orchestration.Problem, raw []byte, args nextstep.Object) *mcp.CallToolResult {
	state := map[string]string{
		"SOURCE_CREDENTIAL_REJECTED": "CREDENTIAL_REJECTED", "ONB_API_SOURCE_CREDENTIAL_REJECTED": "CREDENTIAL_REJECTED",
		sourceAPIPlaintext: "CREDENTIAL_REQUIRED", "SOURCE_API_QUOTA_EXCEEDED": "QUOTA_EXCEEDED", "POSITION_LOST": "POSITION_LOST",
	}[p.Code]
	if state == "" {
		return nil
	}
	var body nextstep.Object
	if json.Unmarshal(raw, &body) == nil {
		practice, _ := body["sourceAPI"].(nextstep.Object)
		if state == "POSITION_LOST" && practice == nil {
			practice = body
		}
		out := projectAPIConversation(practice)
		if out["state"] == state && apiConversationMatches(args, out) &&
			(state != "QUOTA_EXCEEDED" || args["commandKey"] == nil || args["commandKey"] != out["nextCommandKey"]) {
			return workflowError(nextstep.Object{"code": p.Code, "sourceAPI": out})
		}
	}
	return errorResult(p.Code, false)
}

func isSourceAPITransitionTool(tool string) bool {
	switch tool {
	case "source.onboarding.create", "source.onboarding.read", "source.onboarding.review.prepare", "source.onboarding.revision.prepare", "source.onboarding.revision.read", "ouf.ingestion.status":
		return true
	}
	return false
}

func projectAPITransition(tool string, request, body []byte) ([]byte, error) {
	var args, out nextstep.Object
	_ = json.Unmarshal(request, &args)
	status := tool == "ouf.ingestion.status"
	if status && !analysis.ValidEvidenceJSON(body) {
		return nil, errors.New("invalid status response")
	}
	// The status handler also accepts native Ingestion rows and checks their selectors after projection.
	exact := tool == "source.onboarding.revision.prepare" && args["incidentKey"] != nil
	if json.Unmarshal(body, &out) != nil {
		if exact {
			return nil, errors.New("invalid source API observation")
		}
		return body, nil // The legacy response handlers own their wire formats.
	}
	selected := nextstep.Observation(tool, args, out)
	raw, hasConversation := selected["sourceAPI"]
	if status && (out["schema"] == sourceAPIConversation || out["sourceAPI"] != nil) &&
		(out["items"] != nil || out["partial"] == true) {
		return nil, errors.New("ambiguous status observation")
	}
	if (exact || status) && selected["schema"] == sourceAPIConversation {
		if hasConversation {
			return nil, errors.New("ambiguous source API observation")
		}
		raw, hasConversation = selected, true
	}
	if !hasConversation {
		if exact {
			return nil, errors.New("missing source API observation")
		}
		if status {
			if rows, ok := out["items"].([]any); ok {
				for _, item := range rows {
					row, _ := item.(nextstep.Object)
					if _, present := row["sourceAPI"]; present || row["schema"] == sourceAPIConversation {
						return nil, errors.New("unselected source API observation")
					}
				}
			}
		}
		return body, nil
	}
	conversation, _ := raw.(nextstep.Object)
	if status {
		switch conversation["state"] {
		case "TIME_ZERO_RUNNING", "TIME_ZERO_COMPLETE", "DELTA_RUNNING", "DELTA_COMPLETE",
			"SCHEMA_CHANGED", "POSITION_LOST", "REVISION_PENDING", "RESUME_RUNNING", "BLOCKED", "FAILED", "ABORTED":
		default:
			return nil, errors.New("unsupported status observation")
		}
		if out["partial"] == true || selected["partial"] == true || conversation["partial"] == true ||
			runVeto(out) || runVeto(selected) || conversation["sourceAPI"] != nil {
			return nil, errors.New("invalid status observation")
		}
	}
	if status && nextstep.PeriodicRunView(tool, args, conversation) {
		if out["noticeStatus"] != nil || out["incidentKey"] != nil || selected["noticeStatus"] != nil || selected["incidentKey"] != nil {
			return nil, errors.New("unexpected recovery observation")
		}
		conversation = projectPeriodicRun(args, conversation, time.Now(), nextstep.DefaultWaitMaxSeconds)
	} else {
		conversation = projectAPIConversation(conversation)
	}
	if conversation == nil || !apiConversationMatches(args, conversation) || exact &&
		(!reflect.DeepEqual(args["unitProfileRef"], conversation["unitProfileRef"]) ||
			(conversation["state"] != "REVISION_PENDING" && conversation["state"] != "RESUME_RUNNING" && conversation["state"] != "POSITION_LOST")) {
		return nil, errors.New("invalid source API observation")
	}
	return json.Marshal(conversation)
}

func (s *workflowServer) sourceAPICredentialRefusal(ctx context.Context, args nextstep.Object) *mcp.CallToolResult {
	i, ok := ctx.Value(identityKey{}).(requestIdentity)
	read := nextstep.Object{"view": "OPEN", "practiceRef": args["practiceRef"]}
	if !ok || i.ActorType != "HUMAN" || i.Delegation == "" || s.analysisService == nil || !s.valid("source.api.read", read) || !sourceAPIIdentifier(read["practiceRef"], sourceAPIRef) {
		return errorResult(sourceAPIPlaintext, false)
	}
	sum, err := s.manifest.Checksum()
	if err != nil {
		return errorResult(sourceAPIPlaintext, false)
	}
	result := callSourceAPI(ctx, s.tools["source.api.read"].capability, sum, i, read, s.analysisService)
	out := ownerObject(result)
	if !result.IsError && (out["state"] == "CREDENTIAL_REQUIRED" || out["state"] == "CREDENTIAL_REJECTED") {
		return workflowError(nextstep.Object{"code": sourceAPIPlaintext, "sourceAPI": out})
	}
	return errorResult(sourceAPIPlaintext, false)
}

func (s *workflowServer) sourceAPIRevisionParent(ctx context.Context, obs nextstep.Object) nextstep.Object {
	if obs["state"] != "SCHEMA_CHANGED" || obs["configurationHash"] != nil && obs["expectedVersion"] != nil {
		return obs
	}
	const read = "source.onboarding.read"
	args := nextstep.Object{"sourceId": obs["sourceId"], "onboardingVersionId": obs["parentVersionId"]}
	if s.analysisService == nil || !s.valid(read, args) || obs["incidentKey"] == nil || obs["observedSchemaRef"] == nil || obs["unitProfileRef"] == nil {
		return obs
	}
	raw, _ := json.Marshal(args)
	sum, err := s.manifest.Checksum()
	if err != nil {
		return obs
	}
	result, _, err := invoke(ctx, s.tools[read].capability, sum, raw, s.analysisService, 1, 65536)
	if err != nil || result == nil || result.IsError {
		return obs
	}
	parent := ownerObject(result)
	if parent["sourceId"] != obs["sourceId"] || parent["onboardingVersionId"] != obs["parentVersionId"] {
		return obs
	}
	out := maps.Clone(obs)
	out["configurationHash"], out["expectedVersion"] = parent["configurationHash"], parent["lockVersion"]
	return out
}
