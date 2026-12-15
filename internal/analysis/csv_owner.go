package analysis

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const pinRead = "ouf.onboarding.row-model.pin.read"
const csvReview = "ouf.managed-source.onboarding.review.prepare"
const csvRead = "ouf.managed-source.onboarding.read"
const csvOpen = "ouf.managed-source.onboarding.create"

// Use the same evidence for a fresh reply and a replay from the admission
// ledger. A generic 422 might be returned after the revision was inserted.
func CSVRejection(op orchestration.RowOperation, status int, code string) error {
	switch status {
	case 400, 413:
		return ErrCSVShape
	case 422:
		if op == orchestration.RowPropose {
			switch code {
			case "DUPLICATE_DEFAULT", "GROUP_REASON", "GROUP_MISSING", "GROUP_OVERLAP", "NO_RECORD_GROUP",
				"RECORD_KEY", "KEY_INCOMPLETE", "KEY_UNIQUENESS_OR_MINIMALITY", "CSV_VOCABULARY_UNVERIFIED",
				"CHANGE_NOT_REQUESTED", "RECHECK_DEPENDENCIES", "ROW_ARGUMENTS", "CSV_REQUEST_SHAPE_REJECTED":
				return ErrCSVShape
			}
		}
	case 401:
		return ErrServiceCredential
	case 403:
		if code == "SERVICE_CREDENTIAL_REJECTED" || code == "INVALID_TOKEN" {
			return ErrServiceCredential
		}
	case 404, 405, 501:
		return ErrUnavailable
	}
	return nil
}

// A deterministic, purpose-separated command identity also survives a crash
// before the first local batch checkpoint.
func csvCommandKey(intent any) string {
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(Digest([]any{rowV2, intent})), 5).String()
}
func csvCreate(p Profile, tenant string) map[string]any {
	return map[string]any{"assetId": p.AssetID, "contract": rowV2, "unitProfileRef": p.unitProfileRef(), "commandKey": csvCommandKey([]any{csvOpen, tenant, p.AssetID, p.unitProfileRef()})}
}

type CSVOpeningWait struct{ Due time.Time }

func (*CSVOpeningWait) Error() string { return "CSV_OPENING_WAIT" }

// Walk the durable admissions in order, never issuing a new owner key.
// A call returning uncertainty always checkpoints a delay before another
// attempt. A RUNNING lease is never permission to dispatch.
func (c Coordinator) openCSVCommand(ctx context.Context, in orchestration.Invocation) (orchestration.Result, error) {
	deadline := time.Now().Add(batchBudget)
	for n := 1; n <= MaxRetryAttempts; n++ {
		in.CSVCreateAttempt = n
		in.CSVCreateBackoff = batchBackoff(n)
		result, err := c.Service.Call(ctx, in)
		obs := result.Observation
		if n == 1 && !obs.At.IsZero() {
			deadline = obs.At.Add(batchBudget)
		}
		active := result.Replay && (result.AttemptState == "RUNNING" || result.AttemptState == "ADMITTED")
		due := obs.Due
		var window *orchestration.WindowBudgetExhaustedError
		switch {
		case errors.As(err, &window):
			due = window.BudgetWindowEnd()
		case active:
			due = maxTime(due, time.Now().Add(15*time.Second))
		case errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) || obs.Reason == "OWNER_TIMEOUT" || mandateTransient(obs):
			if obs.Reason == "RETRY_WINDOW_UNAVAILABLE" || result.AttemptID == uuid.Nil {
				return result, ErrConflict
			}
			if n == MaxRetryAttempts {
				return result, ErrCapacity
			}
		default:
			return result, err
		}
		now := time.Now()
		if !maxTime(now, due).Add(in.Timeout).Before(deadline) {
			return result, ErrCapacity
		}
		if due.After(now) {
			return result, &CSVOpeningWait{Due: due}
		}
		if window != nil {
			return result, err
		}
		in.CSVCreateReceipt = result.AttemptID
		in.CorrelationID = uuid.NewString()
	}
	return orchestration.Result{}, ErrCapacity
}

func (c Coordinator) csvCall(ctx context.Context, i orchestration.Identity, checksum, epoch, id string, op orchestration.RowOperation, args map[string]any, pins ...CSVPin) (orchestration.Result, error) {
	return c.csvAttempt(ctx, i, checksum, epoch, id, op, args, 0, pins...)
}
func (c Coordinator) csvAttempt(ctx context.Context, i orchestration.Identity, checksum, epoch, id string, op orchestration.RowOperation, args map[string]any, attempt int, pins ...CSVPin) (orchestration.Result, error) {
	var zero orchestration.Result
	// Keep the HUMAN profile authorization and the service-only dispatch separate.
	authorization := id
	if id == pinRead {
		if op != orchestration.RowPin && op != orchestration.RowSource {
			return zero, ErrScope
		}
		authorization = "ouf.managed-source.preview"
	}
	if !manifest.RowModelV2Enabled() || i.ActorType != "HUMAN" || i.PrincipalID == "" || i.TenantID == "" || i.Delegation == "" || id != pinRead && !slices.Contains(i.Scopes, id) {
		return zero, ErrScope
	}
	class, key := "READ", uuid.NewString()
	if id == csvOpen || id == csvReview {
		class = "COMMAND"
		key, _ = args["commandKey"].(string)
		if !CanonicalUUID(key) {
			return zero, ErrInvalid
		}
	}
	resource := orchestration.ResourceContext{TenantID: i.TenantID}
	if id == csvRead || id == csvReview || op == orchestration.RowSource {
		if len(pins) != 1 || pins[0].Tenant != i.TenantID || pins[0].SourceID == "" || !CanonicalUUID(pins[0].PracticeRef) {
			return zero, ErrScope
		}
		resource.ResourceType, resource.ResourceID = "source", pins[0].SourceID
		resource.Attributes = map[string]string{"onboardingVersionId": pins[0].PracticeRef}
		if op == orchestration.RowSource && (id != pinRead || len(args) != 2 || args["profileId"] != pins[0].Unit.ProfileID || args["profileVersion"] != pins[0].Unit.Version) {
			return zero, ErrScope
		}
	}
	correlation := uuid.NewString()
	binding := "capability://" + id
	if id != pinRead {
		tool := map[string]string{csvOpen: "source.onboarding.create", csvReview: "source.onboarding.review.prepare", csvRead: "source.onboarding.read"}[id]
		cap, ok := Find(c.Manifest, tool)
		if !ok || cap.PublicationState != "ACTIVE" {
			slog.WarnContext(ctx, ErrUnavailable.Error(), "capability", id, "route", binding, "status", 0, "correlationId", correlation)
			return zero, ErrUnavailable
		}
		if cap.Owner != "onboarding" || cap.OperationClass != class || cap.CapabilityID != id || cap.RequiredAuthorization != id {
			return zero, ErrScope
		}
		binding = cap.GatewayBindingRef
	}
	raw, err := json.Marshal(args)
	if op == orchestration.RowPropose && err == nil {
		raw, err = canonicalCSVArguments(raw)
	}
	if err != nil || len(raw) > 2<<20 || !ValidEvidenceJSON(raw) {
		return zero, ErrInvalid
	}
	maxBytes := int64(65536)
	if op == orchestration.RowRead || op == orchestration.RowReconcile || op == orchestration.RowSource {
		maxBytes = 2 << 20
	}
	timeout := 3 * time.Second
	if class == "COMMAND" {
		timeout = 10 * time.Second
	}
	invocation := orchestration.Invocation{
		AuthorizationCapabilityID: authorization,
		CSVProposalAttempt:        attempt, Resource: resource, Identity: i, CapabilityID: id, Owner: "onboarding", OperationClass: class, RowOperation: op, GatewayBindingRef: binding, ManifestChecksum: checksum,
		Arguments: raw, IdempotencyKey: key, CorrelationID: correlation, Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: timeout,
		Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: maxBytes},
		CheckDecision: func(d orchestration.AuthorizationDecision) error {
			if decisionEpoch(d) != epoch {
				return ErrEpochChanged
			}
			return nil
		},
	}
	var result orchestration.Result
	if id == csvOpen {
		result, err = c.openCSVCommand(ctx, invocation)
	} else {
		result, err = c.Service.Call(ctx, invocation)
	}
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return zero, ErrKeyReuse
	}
	if err != nil {
		return result, err
	}
	if result.Replay && result.AttemptState == "FAILED" {
		if refusal := CSVRejection(op, result.Observation.Status, result.Observation.Code); refusal != nil {
			return result, refusal
		}
	}
	if p := result.Problem; p != nil {
		if refusal := CSVRejection(op, p.Status, p.Code); refusal != nil {
			return result, refusal
		}
		switch p.Status {
		case 403:
			return zero, ErrScope
		case 409:
			return result, ErrConflict
		default:
			return result, &BatchMandateError{Observation: result.Observation}
		}
	}
	if !result.Replay && (!ValidEvidenceJSON(result.Body) || int64(len(result.Body)) > maxBytes) {
		return zero, ErrProfile
	}
	return result, nil
}

func (c Coordinator) csvPin(ctx context.Context, i orchestration.Identity, p Profile, epoch, sum string) (CSVPin, error) {
	var pin CSVPin
	res, err := c.csvCall(ctx, i, sum, epoch, pinRead, orchestration.RowPin, map[string]any{"profileId": p.ProfileID, "profileVersion": p.Version})
	if err != nil {
		return pin, err
	}
	fields, ok := closedFields(res.Body, "tenant", "sourceId", "practiceRef", "assetId", "unitProfileRef", "profileHash", "fileHash", "contracts", "catalog", "generation", "version", "state", "eligibleFrom", "classifications", "sharedLists", "points")
	if !ok || json.Unmarshal(res.Body, &pin) != nil {
		return pin, ErrProfile
	}
	if _, ok = closedFields(fields["unitProfileRef"], "profileId", "profileVersion", "unitRef", "schemaHash"); !ok {
		return pin, ErrProfile
	}
	if _, ok = closedFields(fields["catalog"], "hash", "version", "publicationSetId"); !ok || !pin.validFor(i.TenantID, p) {
		return CSVPin{}, ErrProfile
	}
	return pin, nil
}
func (c Coordinator) openCSV(ctx context.Context, i orchestration.Identity, p Profile, epoch, sum string) (*CSVBinding, error) {
	args := csvCreate(p, i.TenantID)
	result, err := c.csvCall(ctx, i, sum, epoch, csvOpen, 0, args)
	if err != nil {
		return nil, err
	}
	var draft struct {
		SourceID, OnboardingVersionID, State, ProfileHash string
		Version                                           int64
		Next                                              json.RawMessage
	}
	direct := !result.Replay
	if direct {
		_, ok := closedFields(result.Body, "sourceId", "onboardingVersionId", "version", "state", "profileHash", "next")
		if !ok || json.Unmarshal(result.Body, &draft) != nil || draft.Version != 1 || draft.State != "DRAFT" || !rowOwnerNext(draft.Next) {
			return nil, ErrProfile
		}
	} else if result.AttemptState != "SUCCEEDED" || result.ResultID == nil {
		return nil, ErrConflict
	}
	// The pin read is scoped by the immutable owner profile and delegation.
	// Never allocate a replacement key on an ambiguous create.
	pin, err := c.csvPin(ctx, i, p, epoch, sum)
	if err != nil {
		return nil, err
	}
	if !direct && result.ResultID != nil && result.ResultID.String() != pin.PracticeRef {
		return nil, ErrConflict
	}
	if direct && (pin.SourceID != draft.SourceID || pin.PracticeRef != draft.OnboardingVersionID || pin.ProfileHash != draft.ProfileHash) {
		return nil, ErrConflict
	}
	if !direct {
		actual, e := c.csvCall(ctx, i, sum, epoch, csvRead, 0, csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}, pin)
		if e != nil {
			return nil, e
		}
		if json.Unmarshal(actual.Body, &draft) != nil || draft.Version != 1 || draft.ProfileHash != pin.ProfileHash || draft.State != "DRAFT" || draft.SourceID != pin.SourceID || draft.OnboardingVersionID != pin.PracticeRef || !rowOwnerNext(draft.Next) {
			return nil, ErrConflict
		}
	}
	body, err := c.readOwnedProfilePage(ctx, i, sum, p.AssetID, p.ProfileID, p.unitProfileRef(), 0, 1)
	if err != nil {
		return nil, err
	}
	page, _, err := verifiedProfilePage(body, p.AssetID, p.ProfileID, p.unitProfileRef(), Profile{}, 0, 1, true)
	if err != nil || !matchesBatchProfile(page, p) {
		return nil, ErrProfile
	}
	frozen, err := c.csvCall(ctx, i, sum, epoch, pinRead, orchestration.RowSource, map[string]any{"profileId": p.ProfileID, "profileVersion": p.Version}, pin)
	if err != nil {
		return nil, err
	}
	b := &CSVBinding{PracticeVersion: draft.Version, Pin: pin, ModelID: uuid.NewString(), Source: frozen.Body}
	if err = b.Validate(i.TenantID, page); err != nil {
		return nil, err
	}
	return b, nil
}
