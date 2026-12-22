package kernel

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"regexp"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// Allow two minutes of inter-host clock skew only at the upper bound.
	updateClockSkew = 2 * time.Minute
	updateList      = "ouf.operations.updates.list"
	updateRead      = "ouf.operations.updates.read"
	updatePrepare   = "ouf.operations.updates.review.prepare"
	updateScope     = "ouf.updates.read"
)

func updatesEnabled(key string) bool { return os.Getenv(key) == "true" }
func isUpdate(name string) bool {
	return name == updateList || name == updateRead || name == updatePrepare
}
func updateReader(i requestIdentity) bool {
	role := os.Getenv("UPDATE_READ_ROLE")
	return i.ActorType == "HUMAN" && i.Delegation != "" && i.TenantID != "" && i.Issuer != "" && i.PrincipalID != "" &&
		i.TenantID == os.Getenv("UPDATE_TENANT") && i.Issuer == os.Getenv("UPDATE_ISSUER") && os.Getenv("UPDATE_INSTALLATION_REF") != "" &&
		role != "" && i.Claims != nil && slices.Contains(i.Claims.ExternalRoleRefs, role) &&
		slices.Contains(i.Scopes, updateScope) && !slices.Contains(i.Scopes, "ouf.updates.confirm")
}

func registerUpdate(s *workflowServer, c manifest.Capability, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(s, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: c.OperationClass == "READ"}}, func(ctx context.Context, _ *mcp.CallToolRequest, input nextstep.Object) (*mcp.CallToolResult, any, error) {
		args, _ := json.Marshal(input)
		limit := 1
		if c.ToolName == updateList {
			limit = 20
		}
		result, _, err := invoke(ctx, c, s.manifestChecksum, args, service, limit, 128<<10)
		if err != nil || result == nil {
			return nil, nil, err
		}
		body := ownerObject(result)
		if c.ToolName == updatePrepare && body["replay"] == true {
			return sourceAPIResult(nextstep.Object{"noticeId": input["noticeId"], "reconcile": true}), nil, nil
		}
		if result.IsError {
			return result, nil, nil
		}
		projected := projectUpdate(c.ToolName, input, body, time.Now())
		if projected == nil {
			return errorResult("UPDATE_PROJECTION_INVALID", false), nil, nil
		}
		out := sourceAPIResult(projected)
		out.Meta = result.Meta
		return out, nil, nil
	})
}

// The incident projection never authorizes or supplies administrative counts.
// Read a separate page through the same admission, grant and owner checks.
func (s *workflowServer) updateSummary(ctx context.Context, result *mcp.CallToolResult) *mcp.CallToolResult {
	body := ownerObject(result)
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	tool, ok := s.tools[updateList]
	enabled := ok && updatesEnabled("UPDATE_SUMMARY_ENABLED") && updateReader(i)
	if body == nil {
		return errorResult("OWNER_RESULT_INVALID", false)
	}
	if _, present := body["updates"]; !present && !enabled {
		return result
	}
	delete(body, "updates")
	if enabled {
		i.IdempotencyKey = ""
		child := context.WithValue(ctx, identityKey{}, i)
		page, err := tool.run(child, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: updateList, Arguments: json.RawMessage(`{"limit":20}`)}})
		if err == nil && page != nil && !page.IsError {
			data := ownerObject(page)
			rows, _ := data["notices"].([]any)
			body["updates"] = nextstep.Object{"pageCount": len(rows), "hasMore": data["hasMore"], "partial": data["partial"]}
			if data["partial"] == true {
				body["partial"] = true
			}
		} else {
			// Do not reveal whether a denied principal has any notices.
			body["partial"] = true
		}
	}
	out := sourceAPIResult(body)
	out.Meta = result.Meta
	return out
}

var updateID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,255}$`)
var updateCursor = regexp.MustCompile(`^[0-9]{1,8}$`)

func projectUpdate(name string, input, body nextstep.Object, now time.Time) nextstep.Object {
	if name == updateList {
		rows, ok := body["notices"].([]any)
		more, paged := body["hasMore"].(bool)
		_, covered := body["partial"].(bool)
		limit, _ := input["limit"].(float64)
		if !ok || !paged || !covered || len(rows) > 20 || limit > 0 && float64(len(rows)) > limit {
			return nil
		}
		out := unitFields(body, "partial hasMore")
		if more {
			cursor := stringField(body, "nextCursor")
			if len(rows) == 0 || !updateCursor.MatchString(cursor) || cursor == input["cursor"] {
				return nil
			}
			out["nextCursor"] = cursor
		}
		seen := map[string]bool{}
		notices := make([]any, 0, len(rows))
		for _, raw := range rows {
			row, _ := raw.(nextstep.Object)
			notice := updateFields(row)
			id := stringField(row, "noticeId")
			if notice == nil || seen[id] {
				return nil
			}
			seen[id] = true
			notices = append(notices, notice)
		}
		out["notices"] = notices
		return out
	}
	out := updateFields(body)
	if out == nil || body["noticeId"] != input["noticeId"] || name == updatePrepare && out["revision"] != input["expectedRevision"] {
		return nil
	}
	switch body["state"] {
	case "IN_REVIEW":
		challenge := stringField(body, "challengeId")
		if uuid.Validate(challenge) != nil || len(challenge) != 36 {
			return nil
		}
		end, err := time.Parse(time.RFC3339Nano, stringField(body, "expiresAt"))
		if err != nil || !end.After(now) || end.After(now.Add(8*time.Hour+updateClockSkew)) {
			return nil
		}
		// Reconstruct from the installed public origin. Never follow an owner URL.
		origin, err := url.Parse(os.Getenv("UPDATE_THS_ORIGIN"))
		if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" || origin.Path != "" && origin.Path != "/" {
			return nil
		}
		origin.Path = "/trusted-human/updates/"
		origin.RawQuery = url.Values{"challenge": {challenge}}.Encode()
		out["reviewUrl"], out["expiresAt"], out["challengeId"] = origin.String(), body["expiresAt"], challenge
	case "APPROVED", "DISPATCH_PENDING", "RELEASE_RUNNING":
		if _, err := time.Parse(time.RFC3339Nano, stringField(body, "candidateExpiresAt")); err != nil {
			return nil
		}
		out["deadline"] = body["candidateExpiresAt"]
		out["pollAfterSeconds"] = 15
	case "INSTALLED":
		if !safeSchemaText(body["receiptRef"], 256) {
			return nil
		}
		out["receiptRef"] = body["receiptRef"]
	}
	return out
}

func updateFields(row nextstep.Object) nextstep.Object {
	number, ok := row["revision"].(json.Number)
	rev, err := number.Int64()
	if !ok || err != nil || rev < 1 || rev > 2147483647 || !updateID.MatchString(stringField(row, "noticeId")) {
		return nil
	}
	switch row["state"] {
	case "DETECTED", "PREPARING", "BLOCKED", "READY_FOR_REVIEW", "IN_REVIEW", "CHANGES_REQUESTED", "REJECTED", "EXPIRED", "APPROVED", "DISPATCH_PENDING", "RELEASE_RUNNING", "INSTALLED", "RECOVERED", "RELEASE_FAILED", "SUPERSEDED", "EXCEPTED":
	default:
		return nil
	}
	out := unitFields(row, "noticeId revision severity state")
	out["revision"] = float64(rev)
	switch row["severity"] {
	case "HIGH", "CRITICAL":
		if _, err := time.Parse(time.RFC3339Nano, stringField(row, "dueAt")); err != nil {
			return nil
		}
		out["dueAt"] = row["dueAt"]
	case "MEDIUM":
	default:
		return nil
	}
	for _, k := range []string{"componentRef", "type", "firstSeenAt", "lastSeenAt", "currentVersion", "targetVersion", "candidateExpiresAt", "releaseRunRef"} {
		if safeSchemaText(row[k], 256) {
			out[k] = row[k]
		}
	}
	data := nextstep.Object{}
	var omitted []string
	for _, k := range []string{"title", "reason", "severityReason", "expectedImpact", "serviceInterruption", "compatibility", "migrationSummary", "recoveryStrategy"} {
		if safeSchemaText(row[k], 2048) {
			data[k] = row[k]
		} else if row[k] != nil {
			omitted = append(omitted, k)
		}
	}
	for _, k := range []string{"advisoryRefs", "affectedDependencies"} {
		values, _ := row[k].([]any)
		var safe []string
		for _, v := range values[:min(len(values), 32)] {
			if safeSchemaText(v, 256) {
				safe = append(safe, v.(string))
			}
		}
		if len(safe) > 0 {
			data[k] = safe
		}
		if len(safe) != len(values) {
			omitted = append(omitted, k)
		}
	}
	if row["state"] == "CHANGES_REQUESTED" {
		comments, _ := row["comments"].(nextstep.Object)
		safe := nextstep.Object{}
		for field, comment := range comments {
			if len(safe) < 32 && updateID.MatchString(field) && safeSchemaText(comment, 2048) {
				safe[field] = comment
			}
		}
		data["comments"] = safe
		if len(safe) != len(comments) {
			omitted = append(omitted, "comments")
		}
	}
	if len(omitted) > 0 {
		data["omittedFields"] = omitted
	}
	out["untrustedData"] = data
	return out
}
