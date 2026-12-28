package analysis

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const BatchMandateContract = "ouf.analysis.batch.mandate.v1"
const BatchStartHeader = "X-OUF-Analysis-Batch-Start"
const BatchDiscoveryBindingHeader = "X-OUF-Analysis-Discovery-Binding"

type BatchMandateView struct {
	TableDiscoveryVersion int    `json:"tableDiscoveryVersion,omitempty"`
	Ref                   string `json:"mandateRef"`
	Generation            int    `json:"generation"`
	Version               int    `json:"version"`
	State                 string `json:"state"`
	AnalysisID            string `json:"analysisId"`
	ExpiresAtMs           int64  `json:"expiresAtMs"`
	StartBinding          string `json:"startBinding"`
	MandateBinding        string `json:"mandateBinding"`
}

// BatchMandate holds the Gateway bindings and MCP's checkpoint for their use.
// Start proofs and interactive credentials are never part of this record.
type BatchMandate struct {
	StartRef, StartBinding, Ref, Binding, CommandKey string
	State, Reason, ControlFence                      string
	ControlDue                                       time.Time
	StartExpiresAtMs                                 int64
	Generation, Version                              int
}

type BatchMandateKey struct {
	Ref        string `json:"mandateRef"`
	Generation int    `json:"generation"`
	Binding    string `json:"mandateBinding"`
}

func (m BatchMandate) Key() BatchMandateKey {
	return BatchMandateKey{m.Ref, m.Generation, m.Binding}
}

type BatchMandateIssue struct {
	Ref          string `json:"mandateRef"`
	Generation   int    `json:"generation"`
	CommandKey   string `json:"commandKey"`
	AnalysisID   string `json:"analysisId"`
	PolicyEpoch  string `json:"policyEpoch"`
	StartBinding string `json:"startBinding"`
	StartProof   string `json:"startProof,omitempty"`
}

type BatchMandateDispatch struct {
	TableContext json.RawMessage `json:"tableContext,omitempty"`
	BatchMandateKey
	AnalysisID    string          `json:"analysisId"`
	Operation     string          `json:"operation"`
	Arguments     json.RawMessage `json:"arguments"`
	AttemptID     string          `json:"attemptId"`
	CorrelationID string          `json:"correlationId"`
}

type BatchStartBinding struct {
	TableMandate                                                      bool   `json:"tableMandate,omitempty"`
	DiscoveryKind                                                     string `json:"discoveryKind,omitempty"`
	DiscoveryVersion                                                  int    `json:"discoveryVersion,omitempty"`
	TableDiscoveryVersion                                             int    `json:"tableDiscoveryVersion,omitempty"`
	Installation, Issuer, Audience, Workload, Tenant, Subject, Client string
	StartRef, Mode, AssetID, ProfileID, SchemaHash, CommandKey        string
	Scope                                                             []string
	UnitProfileRef                                                    *UnitProfileRef `json:"unitProfileRef,omitempty"`
}

// The signature is verified by the Gateway. MCP compares the authenticated
// prepare response and the stored payload to the work it has verified locally.
func DecodeBatchStartBinding(binding string) (BatchStartBinding, bool) {
	var start BatchStartBinding
	ok := decodeBatchBinding(binding, &start) &&
		start.Installation != "" && start.Workload != "" && start.Issuer != "" && len(start.Scope) != 0
	return start, ok
}

func decodeBatchBinding(binding string, target any) bool {
	payload, signature, found := strings.Cut(binding, ".")
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	mac, macErr := base64.RawURLEncoding.DecodeString(signature)
	return found && err == nil && macErr == nil && len(mac) == 32 && json.Unmarshal(raw, target) == nil
}

func (m BatchMandate) BoundView() BatchMandateView {
	var payload struct {
		BatchMandateView
		StartRef string
	}
	if !decodeBatchBinding(m.Binding, &payload) || payload.StartRef != m.StartRef ||
		payload.Ref != m.Ref || payload.Generation != m.Generation || payload.Version < 1 || payload.State != "ACTIVE" {
		return BatchMandateView{}
	}
	return payload.BatchMandateView
}

func (b BatchStartBinding) matches(i orchestration.Identity, ref, asset, profile, hash, key string) bool {
	scopes := slices.Clone(i.Scopes)
	slices.Sort(scopes)
	return b.StartRef == ref && b.Mode == BatchMode && b.AssetID == asset && b.ProfileID == profile &&
		b.SchemaHash == hash && b.CommandKey == key && b.Subject == i.PrincipalID && b.Tenant == i.TenantID &&
		b.Client == i.ServicePrincipalID && b.Issuer == i.Issuer && slices.Contains(strings.Fields(i.Audience), b.Audience) &&
		slices.Equal(b.Scope, slices.Compact(scopes))
}

type BatchMandateGateway interface {
	Prepare(context.Context, string) (BatchMandateView, error)
	Issue(context.Context, BatchMandateIssue) (BatchMandateView, error)
	ReadStartReceipt(context.Context, BatchMandateIssue) (BatchMandateView, error)
	Read(context.Context, BatchMandateKey) (BatchMandateView, error)
	Expire(context.Context, BatchMandateKey, int) (BatchMandateView, error)
	Dispatch(context.Context, BatchMandateDispatch, int64) (orchestration.GatewayResponse, string, error)
}

type BatchMandateError struct{ orchestration.Decision }

func (e *BatchMandateError) Error() string {
	if err := e.Diagnosis(); err != nil {
		return err.Error()
	}
	return e.Code()
}
func (e *BatchMandateError) Unwrap() error {
	if err := e.Diagnosis(); err != nil {
		return err
	}
	if e.Denied() {
		return orchestration.ErrUnauthorized
	}
	if e.Action() == orchestration.Stop {
		// A stopped checkpoint alone says nothing about route availability.
		return ErrAttemptStopped
	}
	return nil
}

func attemptFailure(d orchestration.Decision, cause error) error {
	if cause != nil && d.Diagnosis() == nil && d.Action() != orchestration.Wait {
		return cause
	}
	return &BatchMandateError{d}
}

func mandateDecision(err error) orchestration.Decision {
	return ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Code: "ANALYSIS_MANDATE_OUTCOME_UNVERIFIED"}, err, time.Now())
}

type batchMandateContextKey struct{}

func WithBatchMandateGateway(ctx context.Context, gateway BatchMandateGateway) context.Context {
	return context.WithValue(ctx, batchMandateContextKey{}, gateway)
}

type BatchMandateStartStore interface {
	ClaimPendingMandate(context.Context, BatchStart, time.Time, string) (BatchMandateControl, error)
	ReserveBatchMandateReceipt(context.Context, BatchMandateControl) error
	SaveBatchMandateStart(context.Context, Scope, string, string, string, BatchStart, BatchMandate) (BatchStart, error)
	CommitBatchMandate(context.Context, string, BatchMandate, BatchMandateView, time.Time) error
	FinishBatchMandateControl(context.Context, BatchMandateControl, orchestration.Decision) error
}

type BatchMandateControl struct {
	AnalysisID, Epoch, Fence string
	Mandate                  BatchMandate
	Started                  time.Time
	Attempts                 int // Claim ordinal. An ordinal above the limit owns no slot.
	ReceiptOnly              bool
	probeAbsent              bool
}

// An inline lookup can confirm absence while the original signed call still
// imposes a wait. Only the lookup reservation is refundable in that case.
func (job BatchMandateControl) RefundReceipt(d orchestration.Decision) bool {
	return job.probeAbsent || job.ReceiptOnly && d.ReceiptAbsent()
}

func (job BatchMandateControl) deadline() time.Time {
	return job.Started.Add(batchBudget)
}

func (job BatchMandateControl) issueDeadline() time.Time {
	end := job.deadline()
	if job.Mandate.State == "PENDING" && job.Mandate.StartExpiresAtMs > 0 {
		end = minTime(end, time.UnixMilli(job.Mandate.StartExpiresAtMs))
	}
	return end
}

// The CSV reservation already includes this call. Scheduling the next call
// uses the full count, admission of this one checks the preceding count.
func (job BatchMandateControl) admission(clock func() time.Time, csv bool) orchestration.Decision {
	used := job.Attempts
	if csv {
		used--
	}
	return attemptBudget(clock, used, job.deadline())
}

func (job BatchMandateControl) readReceipt(ctx context.Context, gateway BatchMandateGateway) (BatchMandateView, error) {
	m := job.Mandate
	view, err := gateway.ReadStartReceipt(ctx, BatchMandateIssue{m.StartRef, m.Generation, m.CommandKey, job.AnalysisID, job.Epoch, m.StartBinding, ""})
	if err == nil && (view.TableDiscoveryVersion != 1 || m.tableVersion() != 1 || view.AnalysisID != job.AnalysisID || view.Generation != m.Generation ||
		(view.State != "ACTIVE" && view.State != "EXPIRED" && view.State != "REVOKED")) {
		return BatchMandateView{}, ErrConflict
	}
	return view, err
}

func (job BatchMandateControl) receiptDecision(clock func() time.Time, err error) orchestration.Decision {
	prior := orchestration.DecideAttempt(orchestration.AttemptEvent{
		Operation: orchestration.MandateReceipt, Clock: clock, Deadline: job.deadline(), IssueDeadline: job.issueDeadline(),
		Result: orchestration.Result{Decision: mandateDecision(err)},
	})
	return orchestration.DecideAttempt(orchestration.AttemptEvent{
		Operation: orchestration.Schedule, Clock: clock, Backoff: batchBackoff(job.Attempts), Number: job.Attempts,
		Limit: MaxRetryAttempts, Deadline: job.deadline(), Result: orchestration.Result{Decision: prior},
	})
}

type BatchEvidenceRequest struct {
	TableDiscoveryVersion int      `json:"tableDiscoveryVersion,omitempty"`
	DiscoveryKind         string   `json:"discoveryKind,omitempty"`
	DiscoveryVersion      int      `json:"discoveryVersion,omitempty"`
	Contract              string   `json:"contract"`
	Action                string   `json:"action"`
	Installation          string   `json:"installation"`
	Issuer                string   `json:"issuer"`
	Tenant                string   `json:"tenant"`
	Subject               string   `json:"subject"`
	Client                string   `json:"client"`
	Workload              string   `json:"workload"`
	AnalysisID            string   `json:"analysisId"`
	StartRef              string   `json:"startRef"`
	Mode                  string   `json:"mode"`
	AssetID               string   `json:"assetId"`
	ProfileID             string   `json:"profileId"`
	SchemaHash            string   `json:"schemaHash"`
	CommandKey            string   `json:"commandKey"`
	Scope                 []string `json:"scope"`
	Generation            int      `json:"generation"`
	Version               int      `json:"version"`
	Nonce                 string   `json:"nonce"`
	Operation             string   `json:"operation,omitempty"`
	ArgumentsHash         string   `json:"argumentsHash,omitempty"`
	AttemptID             string   `json:"attemptId,omitempty"`
	RequestID             string   `json:"requestId,omitempty"`
}

type BatchEvidence struct {
	Bound                  bool      `json:"bound"`
	AnalysisID             string    `json:"analysisId,omitempty"`
	PolicyEpoch            string    `json:"policyEpoch,omitempty"`
	Phase                  string    `json:"phase,omitempty"`
	WorkRef                string    `json:"workRef,omitempty"`
	DiscoveryArgumentsHash string    `json:"discoveryArgumentsHash,omitempty"`
	DiscoveryBinding       string    `json:"discoveryBinding,omitempty"`
	LeaseUntil             time.Time `json:"-"`
}

func (q BatchEvidenceRequest) Matches(start BatchStart, scope Scope) bool {
	b, ok := DecodeBatchStartBinding(start.Mandate.StartBinding)
	if b.TableMandate != (start.CSV != nil || start.ReaderOpening) || b.TableMandate && b.TableDiscoveryVersion != 1 ||
		q.TableDiscoveryVersion != b.mandateVersion() || b.TableDiscoveryVersion != 0 && (b.TableDiscoveryVersion != 1 || start.TableDiscoveryVersion != 1 || b.UnitProfileRef == nil || start.Profile.unitProfileRef() == nil || *b.UnitProfileRef != *start.Profile.unitProfileRef()) || q.Action == "dispatch" && !mandateOperation(q.TableDiscoveryVersion, q.Operation) {
		return false
	}
	if start.Row != nil {
		if start.Profile.UnitRef != "collection:0" || b.DiscoveryKind != SchemaDiscovery || b.DiscoveryVersion != 1 || b.TableDiscoveryVersion != 0 || b.UnitProfileRef == nil || *b.UnitProfileRef != *start.Profile.unitProfileRef() || q.Action == "dispatch" {
			return false
		}
	} else if b.DiscoveryKind != "" || b.DiscoveryVersion != 0 {
		return false
	}
	return ok && q.DiscoveryKind == b.DiscoveryKind && q.DiscoveryVersion == b.DiscoveryVersion && q.StartRef == b.StartRef && q.Generation == start.Mandate.Generation &&
		q.CommandKey == start.Mandate.CommandKey && q.CommandKey == b.CommandKey && q.Mode == b.Mode && q.Mode == BatchMode &&
		q.Installation == b.Installation && q.Workload == b.Workload && q.Issuer == b.Issuer &&
		q.Client == b.Client && q.Client == scope.Service && q.Tenant == b.Tenant && q.Tenant == scope.Tenant &&
		q.Subject == b.Subject && q.Subject == scope.Principal && slices.Equal(q.Scope, b.Scope) &&
		q.AssetID == b.AssetID && q.AssetID == start.Profile.AssetID &&
		q.ProfileID == b.ProfileID && q.ProfileID == start.Profile.ProfileID &&
		q.SchemaHash == b.SchemaHash && "sha256:"+q.SchemaHash == start.Profile.SchemaHash
}

func mandateOperation(version int, operation string) bool {
	if version != 0 && version != 1 {
		return false
	}
	switch BatchStageForOperation(operation) {
	case TableRowClasses, TableAssess:
		return version == 1
	case BatchPublished, BatchRequest, BatchStatus, BatchCandidates:
		return true
	}
	return false
}

// A historical table plan may already have tableDiscoveryVersion=1.
// Only the signed Gateway marker grants the two extra operations.
func (b BatchStartBinding) mandateVersion() int {
	if !b.TableMandate {
		return 0
	}
	return b.TableDiscoveryVersion
}
func (m BatchMandate) tableVersion() int {
	b, ok := DecodeBatchStartBinding(m.StartBinding)
	if !ok {
		return 0
	}
	return b.mandateVersion()
}
func BatchStageForOperation(operation string) string {
	switch operation {
	case TableRowClasses, TableAssess:
		return operation
	case BatchTool:
		return BatchPublished
	case "semantic.discovery.request":
		return BatchRequest
	case "semantic.discovery.status":
		return BatchStatus
	case "semantic.discovery.candidates":
		return BatchCandidates
	default:
		return ""
	}
}

func BatchDiscoveryWorkRef(id string, ordinal int) string {
	return Digest([]any{BatchMandateContract, id, ordinal})
}

func ValidBatchAttempt(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id.String() == value && id.Version() == 4 && id.Variant() == uuid.RFC4122
}

func ValidBatchHash(value string) bool {
	_, err := hex.DecodeString(value)
	return err == nil && len(value) == 64 && strings.ToLower(value) == value
}

func BatchEvidenceHash(raw []byte) string { return fmt.Sprintf("%x", sha256.Sum256(raw)) }

// Gateway 67a uses Python's compact sorted-key ASCII JSON. The four operation
// schemas have only integer numbers and fixed ASCII object keys.
func BatchArgumentsHash(raw []byte) (string, error) {
	var value map[string]any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !json.Valid(raw) || d.Decode(&value) != nil || value == nil {
		return "", ErrInvalid
	}
	var encoded bytes.Buffer
	e := json.NewEncoder(&encoded)
	e.SetEscapeHTML(false)
	if err := e.Encode(value); err != nil {
		return "", err
	}
	var wire bytes.Buffer
	for _, r := range strings.TrimSuffix(encoded.String(), "\n") {
		switch {
		case r < 127:
			wire.WriteByte(byte(r))
		case r <= 0xffff:
			fmt.Fprintf(&wire, "\\u%04x", r)
		default:
			high, low := utf16.EncodeRune(r)
			fmt.Fprintf(&wire, "\\u%04x\\u%04x", high, low)
		}
	}
	return BatchEvidenceHash(wire.Bytes()), nil
}

func (c Coordinator) issueBatchMandate(ctx context.Context, store BatchMandateStartStore, gateway BatchMandateGateway, start BatchStart, proof string) (BatchStart, error) {
	csv := start.CSV != nil || start.ReaderOpening
	m := start.Mandate
	if m.Ref != "" {
		if m.State == "ACTIVE" {
			return start, nil
		}
		return start, batchMandateStateError(m.State)
	}
	if m.State == "HELD" {
		return start, ErrUnavailable
	}
	now := time.Now().UTC()
	job := BatchMandateControl{AnalysisID: start.ID, Epoch: start.OpeningEpoch(), Mandate: m, Fence: m.ControlFence, Attempts: 1, Started: now}
	if !m.ControlDue.IsZero() && m.ControlFence == "" {
		gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: m.ControlDue})
		if gate.Action() == orchestration.Proceed && proof != "" {
			var err error
			job, err = store.ClaimPendingMandate(ctx, start, now, uuid.NewString())
			if err != nil {
				return start, err
			}
			if job.AnalysisID == start.ID && job.Fence != "" && job.Mandate.ControlFence == job.Fence {
				m = job.Mandate
			}
		}
		if m.ControlFence == "" {
			// A competing worker may have replaced the observed checkpoint.
			if gate.Action() != orchestration.Wait {
				gate = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})
			}
			if csv {
				return start, &CSVOpeningWait{gate}
			}
			return start, ErrUnavailable
		}
	}
	finish := func(d orchestration.Decision, cause error) (BatchStart, error) {
		checkpoint, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		if saveErr := store.FinishBatchMandateControl(checkpoint, job, d); saveErr != nil {
			return start, saveErr
		}
		if d.Action() == orchestration.Wait && csv {
			return start, &CSVOpeningWait{d}
		}
		return start, attemptFailure(d, cause)
	}
	end := job.deadline()
	if gate := job.admission(time.Now, csv); gate.Action() == orchestration.Stop {
		return finish(gate, nil)
	}
	issueEnd := job.issueDeadline()
	in := BatchMandateIssue{m.StartRef, m.Generation, m.CommandKey, start.ID, start.OpeningEpoch(), m.StartBinding, proof}
	var view BatchMandateView
	var err error
	if csv && !time.Now().Before(issueEnd) {
		job.ReceiptOnly = true
		call, cancel := context.WithDeadline(ctx, end)
		view, err = job.readReceipt(call, gateway)
		cancel()
		if err != nil {
			return finish(job.receiptDecision(time.Now, err), nil)
		}
	} else {
		call, cancel := context.WithDeadline(ctx, issueEnd)
		view, err = gateway.Issue(call, in)
		cancel()
	}
	if err != nil {
		first := mandateDecision(err)
		var floor time.Time
		probe := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateIssue, Result: orchestration.Result{Decision: first}, Err: err})
		if proof != "" && probe.Action() == orchestration.ReadReceipt && ctx.Err() == nil && attemptBudget(time.Now, job.Attempts, end).Action() == orchestration.Proceed {
			call, cancel := context.WithDeadline(ctx, end)
			defer cancel()
			// A proofless probe cannot create a mandate. Only an owner receipt
			// settles the issue. A failed probe can extend, never erase, its wait.
			var receipt BatchMandateView
			var readErr error
			if csv && m.tableVersion() == 1 {
				if reserveErr := store.ReserveBatchMandateReceipt(call, job); reserveErr != nil {
					return start, reserveErr
				}
				job.Attempts++
				receipt, readErr = job.readReceipt(call, gateway)
				if readErr != nil {
					lookup := job.receiptDecision(time.Now, readErr)
					job.probeAbsent = lookup.ReceiptAbsent()
					if lookup.Action() == orchestration.Stop {
						return finish(lookup, nil)
					}
					floor = lookup.Due()
				}
			} else {
				in.StartProof = ""
				receipt, readErr = gateway.Issue(call, in)
				if readErr != nil {
					floor = mandateDecision(readErr).Due()
				}
			}
			if readErr == nil &&
				receipt.AnalysisID == start.ID && receipt.Generation == m.Generation && receipt.TableDiscoveryVersion == m.tableVersion() &&
				(receipt.State == "ACTIVE" || receipt.State == "EXPIRED" || receipt.State == "REVOKED") {
				view, err = receipt, nil
			}
		}
		if err != nil {
			charged := job.Attempts
			if job.probeAbsent {
				charged--
			}
			d := orchestration.DecideAttempt(orchestration.AttemptEvent{
				Operation: orchestration.Schedule, SavedDue: floor, Result: orchestration.Result{Decision: first},
				Backoff: batchBackoff(charged), Number: charged, Limit: MaxRetryAttempts, Deadline: end,
			})
			return finish(d, err)
		}
	}
	if view.TableDiscoveryVersion != m.tableVersion() {
		return start, ErrConflict
	}
	if err = store.CommitBatchMandate(ctx, start.ID, m, view, time.Now().UTC()); err != nil {
		return start, err
	}
	if view.State != "ACTIVE" {
		return start, batchMandateStateError(view.State)
	}
	start.Mandate.Ref, start.Mandate.Binding, start.Mandate.Version, start.Mandate.State =
		view.Ref, view.MandateBinding, view.Version, view.State
	return start, nil
}

func batchMandateStateError(state string) error {
	switch state {
	case "REVOKED", "EXPIRED":
		return &BatchMandateError{ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 403, Code: "MANDATE_" + state}, nil, time.Now())}
	default:
		return ErrUnavailable
	}
}
