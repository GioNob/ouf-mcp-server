package analysis

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

var ErrCSVFileChanged = errors.New("CSV_FILE_CHANGED")

const pinRead = "ouf.onboarding.row-model.pin.read"
const csvReview = "ouf.managed-source.onboarding.review.prepare"
const csvRead = "ouf.managed-source.onboarding.read"
const csvOpen = "ouf.managed-source.onboarding.create"

func CSVRejection(op orchestration.RowOperation, status int, code string) error {
	return orchestration.CSVRejection(op, status, code)
}

// A deterministic, purpose-separated command identity also survives a crash
// before the first local batch checkpoint.
func csvCommandKey(intent any) string {
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(Digest([]any{rowV2, intent})), 5).String()
}

// csvAnswerKey is the same identity for an answer that the chat sends back.
// The contract of the tools accepts only the form of version 4.
func csvAnswerKey(intent any) string {
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(Digest([]any{rowV2, intent})), 4).String()
}

func csvCreate(p Profile, tenant string, selected ...CSVDestination) map[string]any {
	intent := []any{csvOpen, tenant, p.AssetID, p.unitProfileRef()}
	args := map[string]any{"assetId": p.AssetID, "contract": rowV2, "unitProfileRef": p.unitProfileRef()}
	if len(selected) == 1 {
		args["destination"] = selected[0]
		intent = append(intent, selected[0])
	}
	args["commandKey"] = csvCommandKey(intent)
	return args
}

type CSVOpeningWait struct{ orchestration.Decision }

func (*CSVOpeningWait) Error() string { return "CSV_OPENING_WAIT" }

// ErrCSVDuplicate stops the opening before any search: the person has already
// published the content of this file. Nothing is saved, so the same command
// goes on by itself once the earlier publication is withdrawn.
var ErrCSVDuplicate = errors.New("CSV_DUPLICATE")

func csvDuplicate(next json.RawMessage) bool {
	return csvExecutionReason(next, "") == ErrCSVDuplicate.Error()
}

func openingFailure(err error, managed bool) error {
	if errors.Is(err, ErrCSVDuplicate) {
		return err
	}
	if managed {
		// A managed API profile read has already consumed and scheduled its
		// admission. Forward the same due time without resampling the backoff.
		var budget *orchestration.SourceAPIReadBudget
		if errors.As(err, &budget) {
			if budget.Exhausted || budget.NotBefore.IsZero() || !budget.NotBefore.Before(budget.Deadline) {
				return err
			}
			d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: budget.NotBefore, Deadline: budget.Deadline})
			if d.Action() == orchestration.Wait {
				return &CSVOpeningWait{d}
			}
			return err
		}
		// openCSVCommand already stored the jittered clock on this admission.
		var saved *CSVOpeningWait
		if errors.As(err, &saved) {
			return saved
		}
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Backoff: batchBackoff(1), Result: orchestration.Result{Decision: mandateDecision(err)}})
		if d.Action() == orchestration.Wait {
			return &CSVOpeningWait{d}
		}
	}
	return err
}

// Walk the durable admissions in order, never issuing a new owner key.
// A call returning uncertainty always checkpoints a delay before another
// attempt. A RUNNING lease is never permission to dispatch.
func (c Coordinator) openCSVCommand(ctx context.Context, in orchestration.Invocation) (orchestration.Result, error) {
	deadline := time.Now().Add(batchBudget)
	var admissions csvAdmissions
	for n := 1; ; n++ {
		in.CSVCreateAttempt = n
		in.CSVCreateBackoff = admissions.prepare(&in, n)
		result, err := c.Service.Call(ctx, in)
		if in.LookupOnly && errors.Is(err, orchestration.ErrAttemptNotFound) {
			return result, err // Nothing more was sent.
		}
		obs := result.Observation
		if n == 1 && !obs.At.IsZero() {
			deadline = obs.At.Add(batchBudget)
		}
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.OpenCSV, Reopening: in.LookupOnly, Clock: time.Now, Number: n - admissions.Free, LookBackoff: in.CSVLookBackoff, Limit: MaxRetryAttempts, Deadline: deadline, Timeout: in.Timeout, Result: result, Err: passing(result, err)})
		switch d.Action() {
		case orchestration.Wait:
			return result, &CSVOpeningWait{d}
		case orchestration.Lookup, orchestration.Retry:
			admissions.record(d.CSVWait() == orchestration.CSVLook)
		case orchestration.Accept:
			return result, nil
		default:
			return result, attemptFailure(d, err)
		}
		in.CSVCreateReceipt = result.AttemptID
		in.CorrelationID = uuid.NewString()
	}
}

func (c Coordinator) csvCall(ctx context.Context, i orchestration.Identity, checksum, epoch, id string, op orchestration.RowOperation, args map[string]any, pins ...CSVPin) (orchestration.Result, error) {
	return c.csvAttempt(ctx, i, checksum, epoch, id, op, args, 0, pins...)
}
func (c Coordinator) csvAttempt(ctx context.Context, i orchestration.Identity, checksum, epoch, id string, op orchestration.RowOperation, args map[string]any, attempt int, pins ...CSVPin) (orchestration.Result, error) {
	return c.csvRequest(ctx, i, checksum, epoch, id, op, args, attempt, false, false, pins...)
}

// A practice with column choices may carry the entire attested basis.
func (c Coordinator) csvPracticeRead(ctx context.Context, i orchestration.Identity, sum, epoch string, p CSVPin, meanings bool) (orchestration.Result, error) {
	return c.csvRequest(ctx, i, sum, epoch, csvRead, 0, csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}, 0, meanings, false, p)
}

func (c Coordinator) csvRequest(ctx context.Context, i orchestration.Identity, checksum, epoch, id string, op orchestration.RowOperation, args map[string]any, attempt int, meanings, lookup bool, pins ...CSVPin) (orchestration.Result, error) {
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
	if id == csvRead && !op.DestinationRead() || id == csvReview || op == orchestration.RowSource {
		if len(pins) != 1 || pins[0].Tenant != i.TenantID || pins[0].SourceID == "" || !CanonicalUUID(pins[0].PracticeRef) {
			return zero, ErrScope
		}
		resource.ResourceType, resource.ResourceID = "source", pins[0].SourceID
		resource.Attributes = map[string]string{"onboardingVersionId": pins[0].PracticeRef}
		if op == orchestration.RowReconcile {
			batch, _ := args["batchId"].(string)
			model, _ := args["analysisId"].(string)
			key, _ := args["commandKey"].(string)
			hash, _ := args["requestHash"].(string)
			if len(args) != 6 || args["operation"] != "PROPOSE" || args["practiceRef"] != pins[0].PracticeRef ||
				!ValidBatchHash(batch) || !CanonicalUUID(model) || !CanonicalUUID(key) || !unitHash.MatchString(hash) {
				return zero, ErrInvalid
			}
		}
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
			slog.WarnContext(ctx, ErrOnboardingBinding.Error(), "capability", id, "route", binding, "status", 0, "correlationId", correlation)
			return zero, ErrOnboardingBinding
		}
		if cap.Owner != "onboarding" || cap.OperationClass != class || cap.CapabilityID != id || cap.RequiredAuthorization != id {
			return zero, ErrScope
		}
		binding = cap.GatewayBindingRef
	}
	raw, err := json.Marshal(args)
	if (op == orchestration.RowPropose || manifest.CodelistEnabled() && (op == orchestration.RowRead || id == csvOpen)) && err == nil {
		raw, err = canonicalCSVArguments(raw)
	}
	if err != nil || len(raw) > 2<<20 || !ValidEvidenceJSON(raw) {
		return zero, ErrInvalid
	}
	v2 := len(pins) == 1 && pins[0].CodelistV2()
	maxBytes := csvResultLimit(id, op, v2 || meanings, len(args))
	// Only the private row route knows the two metadata views. The exchange accepts the row model alone.
	view, _ := args["view"].(string)
	metadata := op == orchestration.RowRead && strings.HasPrefix(view, "MEANING_METADATA_")
	invocation := orchestration.Invocation{
		InternalControl:           true,
		CodelistV2:                v2,
		CodelistExchange:          manifest.CodelistEnabled() && (op != 0 && !op.DestinationRead() && !metadata || id == csvOpen),
		AuthorizationCapabilityID: authorization,
		CSVProposalAttempt:        attempt, Resource: resource, Identity: i, CapabilityID: id, Owner: "onboarding", OperationClass: class, RowOperation: op, GatewayBindingRef: binding, ManifestChecksum: checksum,
		Arguments: raw, IdempotencyKey: key, CorrelationID: correlation, Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: manifest.OwnerTimeout(id, true),
		Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: maxBytes},
		// The public preparation is dispatched only by BindFileReview's caller.
		CheckDecision: steadyDecision(epoch), LookupOnly: lookup || id == csvOpen && c.savedOpening || id == csvReview && op == 0,
	}
	// Only the coordinator constructs these reads. The public practice tool,
	// frozen source, destination selection and mutations retain their budgets.
	if id == pinRead && op == orchestration.RowPin || id == csvRead &&
		(op == orchestration.RowRead || op == orchestration.RowReconcile ||
			op == 0 && len(args) == 2 && args["sourceId"] == pins[0].SourceID && args["onboardingVersionId"] == pins[0].PracticeRef) {
		invocation.ServerCheck = true
		invocation.BudgetProfile = orchestration.CSVControlBudgetProfile
	}
	if op == orchestration.RowPropose && args["discoveryUpdate"] != nil {
		ctx = orchestration.WithDiscoveryUpdate(ctx, raw)
	}
	var result orchestration.Result
	if id == csvOpen {
		result, err = c.openCSVCommand(ctx, invocation)
	} else {
		result, err = c.Service.Call(ctx, invocation)
	}
	if result.Problem != nil && result.Problem.Code == "CSV_FILE_CHANGED" {
		return result, ErrCSVFileChanged
	}
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return zero, ErrKeyReuse
	}
	if id == csvReview || id == csvOpen && err != nil {
		return result, err
	}
	if op == orchestration.RowDestinations && errors.Is(err, orchestration.ErrResultLimit) {
		return result, err
	}
	if err != nil || result.Problem != nil || result.Replay && result.AttemptState == "FAILED" {
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReadOwner, Result: result, Err: passing(result, err)})
		return result, attemptFailure(d, err)
	}
	if !result.Replay && (!ValidEvidenceJSON(result.Body) || int64(len(result.Body)) > maxBytes) {
		return zero, ErrProfile
	}
	return result, nil
}

// The public capability routes accept at most 1 MiB. Only the private row
// exchange, which also carries the opening, accepts 2 MiB.
func csvResultLimit(id string, op orchestration.RowOperation, v2 bool, args int) int64 {
	if v2 && op == 0 && id != csvOpen {
		return 1 << 20
	}
	if v2 || op == orchestration.RowRead || op == orchestration.RowReconcile || op == orchestration.RowSource || op == orchestration.RowPin && manifest.CodelistEnabled() && args == 2 {
		return 2 << 20
	}
	return 65536
}

// Bind the owner's stale-version evidence and Retry-After to the error.
// Both the pin and practice reads may race the publication outbox.
func csvVersionError(obs orchestration.OwnerObservation, err error) error {
	if manifest.CSVMissingTermsEnabled() && obs.Status == 409 && obs.Code == "ROW_STALE_VERSION" && obs.Reason != orchestration.InvalidWindow && errors.Is(err, ErrConflict) {
		return &staleCSVPin{error: err, due: obs.Due}
	}
	return err
}

func (c Coordinator) csvPin(ctx context.Context, i orchestration.Identity, p Profile, epoch, sum string, starts ...BatchStart) (CSVPin, error) {
	var pin CSVPin
	args := csvObject{"profileId": p.ProfileID, "profileVersion": p.Version}
	typed := len(starts) == 1 && starts[0].CSV != nil && starts[0].CSV.ReaderRevision != nil
	if typed {
		for k, v := range starts[0].CSV.readerContext(starts[0].ID) {
			args[k] = v
		}
	}
	var frozen []CSVPin
	if len(starts) == 1 && starts[0].CSV != nil {
		frozen = []CSVPin{starts[0].CSV.Pin}
	}
	res, err := c.csvCall(ctx, i, sum, epoch, pinRead, orchestration.RowPin, args, frozen...)
	if err != nil {
		return pin, csvVersionError(res.Observation, err)
	}
	keys := []string{"tenant", "sourceId", "practiceRef", "assetId", "unitProfileRef", "profileHash", "contracts", "catalog", "generation", "version", "state", "eligibleFrom", "classifications", "verification", "columnCount", "keyDecisions"}
	if !ValidEvidenceJSON(res.Body) || json.Unmarshal(res.Body, &pin) != nil {
		return CSVPin{}, ErrProfile
	}
	// A historical checkpoint may be rechecked only against its own
	// original shape. New openings and public pins cannot downgrade.
	if !pin.public() {
		if len(frozen) != 1 || frozen[0].public() || frozen[0].ProfileHash == "" || pin.ProfileHash != frozen[0].ProfileHash || pin.PracticeRef != frozen[0].PracticeRef || !slices.Equal(pin.Extensions, frozen[0].Extensions) {
			return CSVPin{}, ErrProfile
		}
		keys = keys[:13]
		if pin.Extensions == nil {
			keys = append(keys, "fileHash", "sharedLists", "points")
		}
	}
	if pin.Extensions != nil {
		keys = append(keys, "extensions")
	}
	if len(frozen) > 0 && frozen[0].public() && (!slices.Equal(frozen[0].Extensions, pin.Extensions) || !slices.Equal(frozen[0].KeyDecisions, pin.KeyDecisions) || frozen[0].ProfileHash != pin.ProfileHash || frozen[0].PracticeRef != pin.PracticeRef) {
		return CSVPin{}, ErrEpochChanged
	}
	if typed {
		if pin.TypedColumns == nil || pin.TypedColumns.Contract != starts[0].CSV.Pin.readerContract() || !unitHash.MatchString(pin.TypedColumns.ProofHash) || !pin.CodelistV2() && len(res.Body) > 65536 {
			return CSVPin{}, ErrProfile
		}
		keys = append(keys, "typedColumns")
	}
	if pin.AccessPolicyRef != "" {
		keys = append(keys, "accessPolicyRef")
	}
	fields, ok := closedFields(res.Body, keys...)
	if !ok {
		return pin, ErrProfile
	}
	var decisions []json.RawMessage
	if pin.public() && json.Unmarshal(fields["keyDecisions"], &decisions) != nil {
		return CSVPin{}, ErrProfile
	}
	for _, item := range decisions {
		if _, ok := closedFields(item, "ordinal", "code"); !ok || previewObject(item)["ordinal"] == nil {
			return CSVPin{}, ErrProfile
		}
	}
	if typed {
		if _, ok = closedFields(fields["typedColumns"], "contract", "proofHash"); !ok {
			return CSVPin{}, ErrProfile
		}
	}
	if _, ok = closedFields(fields["unitProfileRef"], "profileId", "profileVersion", "unitRef", "schemaHash"); !ok {
		return pin, ErrProfile
	}
	// An untyped opening knows the unit but not its width until the first
	// page. Validate the decision vector now and bind it to that page below.
	if pin.public() && p.ColumnCount == 0 && len(starts) == 1 && starts[0].CSV != nil && starts[0].CSV.Pin.ProfileHash == "" {
		p.ColumnCount = pin.ColumnCount
	}
	if _, ok = closedFields(fields["catalog"], "hash", "version", "publicationSetId"); !ok || !pin.validFor(i.TenantID, p) {
		return CSVPin{}, ErrProfile
	}
	return pin, nil
}

// openingCommand is the whole create command. The same opening always builds
// the same one, so its answer can be looked up in the ledger.
func openingCommand(tenant, batch string, p Profile, contract string, selected ...CSVDestination) (csvObject, *CSVBinding, error) {
	if len(selected) > 1 || len(selected) == 1 && (!manifest.CSVVersionEnabled() || !selected[0].valid()) {
		return nil, nil, ErrProfile
	}
	args := csvCreate(p, tenant, selected...)
	b := &CSVBinding{MeaningReview: MeaningReviewEnabled()}
	if len(selected) == 1 {
		b.Destination = &selected[0]
	}
	if manifest.ColumnMeaningEnabled() {
		b.ColumnMeaningRule = columnRule
	}
	if contract != "" {
		if !negotiateReaders() || csvReaders[contract] == nil {
			return nil, nil, ErrProfile
		}
		// The owner must answer in the version it was asked for.
		b.Pin.TypedColumns = &readerPin{Contract: contract}
		b.ModelID = csvCommandKey([]any{contract, batch, p.unitProfileRef()})
		// The typed assess schema starts at one. Semantic binds all typed
		// receipts to this same OPEN selector, independently of draft edits.
		b.ReaderRevision = new(int64(1))
		args["readerProofsContract"] = contract
		args["batchId"], args["analysisId"], args["expectedRevision"] = batch, b.ModelID, *b.ReaderRevision
		args["commandKey"] = csvCommandKey([]any{csvOpen, contract, args["commandKey"], batch, b.ModelID, *b.ReaderRevision})
	}
	return args, b, nil
}

// openingOutcome tells the final answers that leave no practice to go on with.
func openingOutcome(result orchestration.Result, err error, d CSVDestination) error {
	if refusal := versionRefusal(result); refusal != nil {
		return refusal
	}
	if (err == nil || result.Replay) && currentCSV(result, d) {
		return ErrCSVCurrent
	}
	return nil
}

// openCSV asks for typed columns under the given contract, or for none.
func (c Coordinator) openCSV(ctx context.Context, i orchestration.Identity, batch string, p Profile, epoch, sum, contract string, selected ...CSVDestination) (*CSVBinding, error) {
	args, b, err := openingCommand(i.TenantID, batch, p, contract, selected...)
	if err != nil {
		return nil, err
	}
	result, err := c.csvCall(ctx, i, sum, epoch, csvOpen, 0, args)
	if b.Destination != nil {
		if final := openingOutcome(result, err, *b.Destination); final != nil {
			return nil, final
		}
	}
	if err != nil {
		return nil, err
	}
	var draft struct {
		SourceID, OnboardingVersionID, State, ProfileHash, WorkflowState string
		Version, LockVersion                                             int64
		Revision                                                         *int64
		Next                                                             json.RawMessage
	}
	direct := !result.Replay
	if direct {
		_, ok := closedFields(result.Body, "sourceId", "onboardingVersionId", "version", "state", "profileHash", "next")
		continuation, valid := orchestration.ReadCSVContinuation(result.Body)
		if !valid || continuation != nil && (continuation.Terminal || continuation.Revision != 0 || !continuation.IsPracticeRead(continuation.Next)) || continuation == nil && !ok || json.Unmarshal(result.Body, &draft) != nil || draft.Version != 1 || draft.State != "DRAFT" || !rowOwnerNext(draft.Next) {
			return nil, ErrProfile
		}
	}
	// The pin read is scoped by the immutable owner profile and delegation.
	// Never allocate a replacement key on an ambiguous create.
	if b.ReaderRevision != nil {
		b.Pin.PracticeRef = draft.OnboardingVersionID
		if !direct && result.ResultID != nil {
			b.Pin.PracticeRef = result.ResultID.String()
		}
		if !CanonicalUUID(b.Pin.PracticeRef) {
			return nil, ErrConflict
		}
	}
	pin, err := c.csvPin(ctx, i, p, epoch, sum, BatchStart{ID: batch, CSV: b})
	if err != nil {
		return nil, err
	}
	if !direct && result.ResultID != nil && result.ResultID.String() != pin.PracticeRef {
		return nil, ErrConflict
	}
	if d := b.Destination; d != nil && (!csvSourceID(pin.SourceID) || d.Mode == "REPLACE" && (pin.SourceID != d.SourceID || pin.PracticeRef == d.BasePracticeRef) || !direct && result.ResultID == nil) {
		return nil, ErrConflict
	}
	if direct && (pin.SourceID != draft.SourceID || pin.PracticeRef != draft.OnboardingVersionID || pin.ProfileHash != draft.ProfileHash) {
		return nil, ErrConflict
	}
	// The opening answer is closed and never tells about earlier publications.
	// The practice does, so read it before the profile and before any search.
	actual, err := c.csvCall(ctx, i, sum, epoch, csvRead, 0, csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}, pin)
	if err != nil {
		return nil, err
	}
	draft.Version, draft.State, draft.SourceID, draft.OnboardingVersionID, draft.ProfileHash, draft.Next = 0, "", "", "", "", nil
	if !ValidEvidenceJSON(actual.Body) || json.Unmarshal(actual.Body, &draft) != nil || draft.ProfileHash != pin.ProfileHash || draft.SourceID != pin.SourceID || draft.OnboardingVersionID != pin.PracticeRef || !rowOwnerNext(draft.Next) {
		return nil, ErrConflict
	}
	// The owner closes a practice whose content is already published. Tell the
	// person before refusing a closed practice, which no analysis can continue.
	if csvDuplicate(draft.Next) {
		return nil, &CSVDuplicateError{Link: duplicatePage(actual.Body)}
	}
	if !csvDraftContinuation(actual.Body, pin) {
		return nil, ErrConflict
	}
	if draft.Version < 1 || draft.LockVersion != draft.Version || draft.Revision == nil || *draft.Revision != 0 || draft.WorkflowState != "DRAFT" || !csvDraftState(draft.State, 0) {
		return nil, ErrConflict
	}
	body, err := c.readOwnedProfilePage(ctx, i, sum, p.AssetID, p.ProfileID, p.unitProfileRef(), 0, 1)
	if err != nil {
		return nil, err
	}
	page, first, err := verifiedProfilePage(body, p.AssetID, p.ProfileID, p.unitProfileRef(), Profile{}, 0, 1, true)
	if err != nil || !matchesBatchProfile(page, p) || pin.public() && page.ColumnCount != pin.ColumnCount {
		return nil, ErrProfile
	}
	frozen, err := c.csvCall(ctx, i, sum, epoch, pinRead, orchestration.RowSource, map[string]any{"profileId": p.ProfileID, "profileVersion": p.Version}, pin)
	if err != nil {
		return nil, err
	}
	b.PracticeVersion, b.Pin, b.Source = draft.Version, pin, frozen.Body
	if b.ReaderRevision != nil {
		f, ok := closedFields(frozen.Body, "contract", "source", "readerProofs")
		var version string
		if !ok || json.Unmarshal(f["contract"], &version) != nil || version != contract {
			return nil, ErrProfile
		}
		b.Source, b.ReaderProofs = f["source"], f["readerProofs"]
	} else {
		b.ModelID = uuid.NewString()
	}
	if err = b.Validate(i.TenantID, page); err != nil {
		return nil, err
	}
	if len(first) != 1 || first[0].Name != b.snapshot().Projection.Header[0] {
		return nil, ErrProfile
	}
	return b, nil
}

func csvDraftState(state string, revision int64) bool {
	return state == "STALE" || revision == 0 && (state == "PINNED" || state == "DRAFT")
}

// Pin version and practice lock version have independent sequences.
func (c Coordinator) csvPracticeVersion(ctx context.Context, i orchestration.Identity, sum string, s BatchStart, p CSVPin) (int64, error) {
	result, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, p, s.CSV.ReviewMeanings())
	if err != nil {
		return 0, err
	}
	var draft struct {
		SourceID, OnboardingVersionID, ProfileHash, State string
		Version, LockVersion                              int64
		Revision                                          *int64
		Next                                              json.RawMessage
	}
	if !csvDraftContinuation(result.Body, p) || json.Unmarshal(result.Body, &draft) != nil || draft.SourceID != p.SourceID || draft.OnboardingVersionID != p.PracticeRef || draft.ProfileHash != p.ProfileHash || draft.Version < s.CSV.PracticeVersion || draft.LockVersion != draft.Version || !rowOwnerNext(draft.Next) || draft.Revision == nil || !csvDraftState(draft.State, *draft.Revision) && !(s.CSV.ReviewMeanings() && draft.State == "CHANGES_REQUESTED") {
		return 0, ErrConflict
	}
	return draft.Version, nil
}
