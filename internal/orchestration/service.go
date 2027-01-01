package orchestration

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/reprocessing"
	"github.com/GioNob/ouf-mcp-server/internal/statusview"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
	"github.com/google/uuid"
)

var (
	ErrIdempotencyConflict       = errors.New("idempotency key reused with different request")
	ErrIdempotencyOutcomeUnknown = errors.New("idempotency outcome unknown")
)

var (
	ErrUnauthorized       = errors.New("authorization denied")
	ErrResultLimit        = errors.New("gateway result exceeds governed byte limit")
	ErrToolSelectionStall = errors.New("tool selection stalled")
)

// AuthorizationDeniedError preserves the local decision without making it an
// authority, a retry instruction, or a container for principal/credential data.
// Error and Unwrap preserve existing errors.Is and generic-tool contracts.
type AuthorizationDeniedError struct {
	Owner         bool
	ReasonCode    string
	PolicyVersion int64
	CapabilityID  string
}

func (e *AuthorizationDeniedError) Error() string { return ErrUnauthorized.Error() }
func (e *AuthorizationDeniedError) Unwrap() error { return ErrUnauthorized }

// Owner problem codes on the managed file, row, vocabulary and published
// data routes. A status alone (notably Semantic RowModelApi:331,339) is
// not evidence of a permission decision.
func OwnerDenial(code string) bool { return slices.Contains(ownerDenials, code) }

// OwnerDenials is the same list for the stores that query by reason.
func OwnerDenials() []string { return slices.Clone(ownerDenials) }

var ownerDenials = []string{
	"ROW_DENIED", "CSV_AUTHORITY", "AUTHORIZATION_DENIED", "PERMISSION_DENIED",
	"CURRENT_RIGHTS_DENIED", "OPERATION_DENIED", "PRINCIPAL_INACTIVE",
	"ONB_ACTOR_TYPE_DENIED", "ONB_AUTHORIZATION_DENIED", "ONB_CAPABILITY_DENIED",
	"ONB_FILE_OWNER_DENIED", "ONB_FILE_OWNER_SCOPE_UNPROVEN", "ONB_MANAGED_FILE_RECEIPT_INVALID",
	"ONB_REVIEW_AUTHORIZATION_DENIED", "ONB_REVIEW_HUMAN_DELEGATION_REQUIRED", "ONB_REVIEW_OWNER_SCOPE_UNPROVEN",
	"ONB_REVISION_AUTHORIZATION_DENIED", "ONB_REVISION_RECEIPT_INVALID", "ONB_REVISION_SOURCE_SCOPE_UNPROVEN",
	"ONB_API_AUTHORIZATION_DENIED", "ONB_API_SCOPE_UNPROVEN", "ONB_SOURCE_API_RECEIPT_INVALID",
	"ONB_COMPATIBILITY_AUTHORIZATION_DENIED", "ONB_INGESTION_CONFIGURATION_DENIED",
	"ONB_RUNTIME_PUBLICATION_DENIED", "ONB_SEMANTIC_PROPOSAL_DENIED", "SOURCE_ADMISSION_DENIED",
	"SEM_READ_RECEIPT_OR_POLICY_DENIED", "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED", "SEM_DISCOVERY_OPERATIONS_SCOPE_DENIED",
	"ING_ACQUISITION_NOT_AUTHORIZED",
	"UDP_AUTHORIZATION_DENIED", "UDP_READ_NOT_AUTHORIZED", "UDP_ACQUISITION_NOT_AUTHORIZED", "UDP_OBJECT_NOT_AUTHORIZED",
	"UDP_RESOURCE_NOT_AUTHORIZED", "UDP_GEOMETRY_NOT_AUTHORIZED", "UDP_GEOMETRY_PROFILE_LABEL_DENIED",
	"UDP_PROPERTY_PROFILE_LABEL_DENIED", "UDP_PUBLICATION_ACCESS_DENIED", "UDP_RUNTIME_INTAKE_DENIED",
	"UDP_VERIFIED_RECEIPT_REQUIRED", "INVALID_UDP_SEARCH_RECEIPT_OR_POLICY",
}

// ExactDenial is also safe in chat history, where the original route
// is no longer available to validate a Semantic code prefix.
func ExactDenial(code string) bool {
	switch code {
	// AnalysisMandate.java:58-62. Preserve binding and revocation stops
	// separately: a new policy cannot renew an expired or revoked mandate.
	case "GATEWAY_WORKLOAD_DENIED", "MANDATE_BINDING_MISMATCH", "HUMAN_PROOF_REQUIRED",
		"HUMAN_PROOF_INVALID", "REAUTHENTICATION_REQUIRED", "RIGHTS_CHANGED", "POLICY_EPOCH_CHANGED",
		"POLICY_CHANGED", "MANDATE_REVOKED", "MANDATE_EXPIRED", "REVOCATION_DENIED",
		"DELEGATION_REQUIRED", "TENANT_MISMATCH", "CAPABILITY_NOT_DECLARED",
		"ACTOR_NOT_ALLOWED", "SCOPE_MISSING", "DATA_LABEL_REQUIRED", "HUMAN_REQUIRED",
		"EXPLICIT_DENY", "NO_APPLICABLE_GRANT", "SEM_READ_RECEIPT_INVALID", "SEM_DISCOVERY_RECEIPT_INVALID",
		"SEM_READ_POLICY_DENIED", "SEM_DISCOVERY_POLICY_DENIED", "STALE_POLICY_BUNDLE", "NO_POLICY_BUNDLE":
		return true
	}
	return OwnerDenial(code)
}

func SafeDenialReason(code, fallback string) string {
	if ExactDenial(code) {
		return code
	}
	for _, prefix := range []string{"SEM_REVIEW_BATCH_", "SEM_PROPOSAL_"} {
		if len(code) <= len(prefix) || len(code) > 80 || code[:len(prefix)] != prefix {
			continue
		}
		for _, c := range code[len(prefix):] {
			if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
				return fallback
			}
		}
		return code
	}
	return fallback
}

type IdentityClaims struct {
	ExternalRoleRefs []string  `json:"externalRoleRefs"`
	Acr              string    `json:"acr"`
	Amr              []string  `json:"amr"`
	AuthenticatedAt  time.Time `json:"authenticatedAt"`
}

type Identity struct {
	// Opaque Gateway-signed delegation, kept only in memory until its signed expiry.
	Delegation                                                                     string          `json:"-"`
	Claims                                                                         *IdentityClaims `json:"-"`
	ServicePrincipalID, PrincipalID, TenantID, ActorType, AuthenticationContextRef string
	Issuer, Audience                                                               string   `json:"-"`
	Scopes                                                                         []string `json:"-"`
}

type ResourceContext struct {
	ResourceType   string            `json:"-"`
	ResourceID     string            `json:"-"`
	TenantID       string            `json:"-"`
	OrganizationID string            `json:"-"`
	Attributes     map[string]string `json:"-"`
	// The request names no resource: the owner filters each one. Resource limits of a grant are left to it.
	OwnerFiltered bool `json:"-"`
}

type AuthorizationRequest struct {
	Identity                            Identity
	Resource                            ResourceContext
	CapabilityID, Owner, OperationClass string
}
type AuthorizationDecision struct {
	PermittedDetailLevel string
	ResourceScope        map[string]string
	Allowed              bool
	DecisionRef          string
	DecisionCode         string
	BundleID             string
	BundleVersion        int64
}
type AuthorizationPort interface {
	Authorize(context.Context, AuthorizationRequest) (AuthorizationDecision, error)
}

type Cost struct{ ToolCalls, DistinctObjects, ResultBytes int64 }
type AdmissionRequest struct {
	InternalControl                                                                 bool
	ServerCheck                                                                     bool
	RowOperation                                                                    RowOperation
	LookupOnly                                                                      bool
	BatchDiscovery                                                                  bool
	ColumnDecision                                                                  *ColumnDecision
	SourceAPIReadKey                                                                string
	CallsPerMinute                                                                  int
	StatusRead                                                                      bool
	InternalWaitRead                                                                bool
	Reprocessing                                                                    *reprocessing.VerifiedPermit
	AttemptTimeout                                                                  time.Duration
	BudgetProfile                                                                   string
	AttemptID                                                                       uuid.UUID
	Identity                                                                        Identity
	CapabilityID, Owner, OperationClass, ManifestChecksum, AuthorizationDecisionRef string
	IdempotencyKey, RequestHash, SemanticFingerprint, FingerprintVersion            string
	CorrelationID                                                                   string
	Window                                                                          time.Duration
	RetryThreshold                                                                  int
	Maximum                                                                         Cost
}
type AdmissionDecision struct {
	CSVRefusal          []byte
	CodelistAbstention  []byte
	SourceAPIRead       *SourceAPIReadBudget
	Observation         OwnerObservation
	AdoptionRefusalCode string
	AttemptState        string
	ResultID            *uuid.UUID
	AttemptID           uuid.UUID
	LockVersion         int64
	Replay              bool
}

const RetryNotExecuted = "RETRY_NOT_EXECUTED"

type AttemptOutcome struct {
	RetryRefused        bool
	CSVRefusal          []byte
	CodelistAbstention  []byte
	SourceAPIRead       *SourceAPIReadBudget
	legacyObservation   OwnerObservation
	BatchRoute          string
	Decision            Decision
	ObservationSelector string
	ColumnDecision      *ColumnDecision
	AdoptionRefusalCode string
	ResultID            *uuid.UUID
	Code                string
	Success             bool
	BackendRequestID    string
}

func (o AttemptOutcome) Observation() OwnerObservation {
	if o.Decision.Valid() {
		return o.Decision.Observation()
	}
	return o.legacyObservation
}

type AdmissionPort interface {
	Reserve(context.Context, AdmissionRequest) (AdmissionDecision, error)
	Dispatch(context.Context, uuid.UUID, string, time.Duration, int64) error
	Reconcile(context.Context, uuid.UUID, Cost, AttemptOutcome) error
}

// IsValueMapProposal identifies the proposal variant with its own transport profile.
func IsValueMapProposal(capabilityID string, args json.RawMessage) bool {
	if capabilityID != "ouf.semantic.propose" {
		return false
	}
	var proposal struct {
		ArtifactType string `json:"artifactType"`
	}
	return json.Unmarshal(args, &proposal) == nil && proposal.ArtifactType == "VALUE_MAP"
}

type GatewayRequest struct {
	CSVReceiptRead                                                                  bool            `json:"-"`
	CodelistV2                                                                      bool            `json:"-"`
	CodelistExchange                                                                bool            `json:"-"`
	CSVPublication                                                                  bool            `json:"-"`
	TableContext                                                                    json.RawMessage `json:"TableContext,omitempty"`
	RowOperation                                                                    RowOperation    `json:"-"`
	MaxRequestBytes                                                                 int             `json:"-"`
	GatewayBindingRef, CapabilityID, Owner, OperationClass                          string
	Arguments                                                                       json.RawMessage
	Identity                                                                        Identity
	AuthorizationDecisionRef, CorrelationID, IdempotencyKey, AttemptID, RequestHash string
	MaxResultBytes                                                                  int64
	Upload                                                                          *UploadStream `json:"-"`
}

// UploadStream is consumed only after authorization and admission. Its bytes
// never enter the JSON envelope, fingerprint, database or audit event.
type UploadStream struct {
	Reader         io.Reader
	Size           int64
	SHA256, FileID string
}
type Problem struct {
	exchange                  bool `json:"-"`
	Type, Title, Code, Detail string
	Status                    int
	RetryAfter                string
	PolicyVersion             *int64 `json:"policyVersion,omitempty"`
	// Closed diagnosis of an owner conflict. Never part of a tool result.
	ConflictReason string `json:"-"`
}

// ConflictReason keeps only a stable code from an owner problem.
func ConflictReason(status int, reason string) string {
	if status == http.StatusConflict && observationCode.MatchString(reason) {
		return reason
	}
	return ""
}

type GatewayResponse struct {
	// Local transport evidence only. Never inferred from an owner problem code.
	CredentialWait   bool
	RetryAfter       string
	Status           int
	Body             []byte
	BackendRequestID string
	Problem          *Problem
}
type GatewayPort interface {
	Execute(context.Context, GatewayRequest, time.Duration) (GatewayResponse, error)
}
type AuditEvent struct {
	AuthorizationDecisionRef, PermittedDetailLevel string
	Redacted                                       bool
	EventType, ManifestChecksum, OutcomeCode       string
	Identity                                       Identity
	AttemptID                                      uuid.UUID
}
type AuditPort interface {
	Audit(context.Context, AuditEvent) error
}

const HandoffIssueCapability = "ouf.managed-source.file.handoff-issue"

// The issue route shares the upload grant. Its only dispatch argument is the
// MCP-generated idempotency key for this invocation.
func ValidHandoffIssue(identity Identity, operation, key string, raw json.RawMessage) bool {
	var args map[string]string
	return identity.ActorType == "HUMAN" && identity.Delegation != "" && operation == "COMMAND" &&
		len(key) == 36 && uuid.Validate(key) == nil && json.Unmarshal(raw, &args) == nil && len(args) == 1 && args["commandKey"] == key
}

const csvReviewSlots = 128

// Keep historic recovery namespaces stable. After the last recorded
// recovery the ordinal keeps increasing within that same namespace.
func CSVReviewSlot(position, recoveries int) (number, session int, ok bool) {
	session = min(position/csvReviewSlots, recoveries)
	return position - session*csvReviewSlots + 1, session, position >= 0 && recoveries >= 0
}

type Invocation struct {
	CSVReceiptRead     bool
	CodelistV2         bool
	CodelistExchange   bool
	LookupOnly         bool
	CSVPublication     bool
	CSVProposalAttempt int
	CSVCreateReceipt   uuid.UUID
	CSVCreateAttempt   int
	CSVCreateBackoff   time.Duration
	CSVLookBackoff     time.Duration
	CSVLookSlots       int
	CSVSemanticAttempt int
	CSVReviewAttempt   int
	CSVReviewRecovery  string
	CSVSemanticBackoff time.Duration
	TableContext       json.RawMessage
	ProjectRevision    func([]byte) ([]byte, error)
	BindFileReview     func(json.RawMessage) (json.RawMessage, error)
	// Validate the projection receipt before recording its UUID for replay.
	RowProjectRef    func([]byte) *uuid.UUID
	RowOperation     RowOperation
	SourceAPIIntent  *SourceAPIIntent
	MaxRequestBytes  int
	CheckDecision    func(AuthorizationDecision) error
	InternalWaitRead bool
	// Diagnostic origin only. Internal searches retain the equivalent-query guard.
	InternalControl bool
	// ServerCheck marks a read that the server repeats before one of its own
	// steps, and that no tool exposes. It is charged as any call, but it is not
	// an agent that asks the same question again.
	ServerCheck     bool
	MachineWaitRead bool

	// DiscoveryAdmissionKey identifies one fenced worker attempt at MCP.
	// Semantic still receives the stable key carried by the discovery command.
	DiscoveryAdmissionKey string
	// BatchEffectFence reserves one MCP attempt for the worker. Semantic
	// receives the stable effect identity in IdempotencyKey and commandKey.
	BatchEffectFence string
	// BatchRoute identifies the worker route sharing the owner retry clock.
	BatchRoute string

	// Trusted manifest binding, never taken from tool arguments. Transport,
	// fingerprints and budget identity continue to use CapabilityID.
	AuthorizationCapabilityID                                                string
	BudgetProfile                                                            string
	ReadPositionRef                                                          string
	Identity                                                                 Identity
	Resource                                                                 ResourceContext
	CapabilityID, Owner, OperationClass, GatewayBindingRef, ManifestChecksum string
	Arguments                                                                json.RawMessage
	IdempotencyKey, CorrelationID                                            string
	Window, Timeout                                                          time.Duration
	RetryThreshold                                                           int
	Maximum                                                                  Cost
	Upload                                                                   *UploadStream
}
type Result struct {
	// Display only. The normalized problem governs admission and retries.
	OnboardingReason    string `json:"-"`
	CSVSemanticAttempt  int    // last admission visited in a Semantic attempt chain
	Decision            Decision
	Observation         OwnerObservation
	RetryAfter          string
	AdoptionRefusalCode string
	AttemptState        string
	ResultID            *uuid.UUID
	Body                []byte
	Problem             *Problem
	AttemptID           uuid.UUID
	Replay              bool
}

type Service struct {
	PickerURL               string
	ObserveBatchDecision    func(string, Identity)
	ObserveTableReview      func(string, Identity)
	HasTableReviewProof     func(string) bool
	AdmissionCallsPerMinute int
	ReprocessingGuard       func() error
	Reprocessing            *reprocessing.VerifiedPermit
	RequireDelegation       bool
	Auth                    AuthorizationPort
	Admission               AdmissionPort
	Gateway                 GatewayPort
	Audit                   AuditPort
	FingerprintKey          []byte
}

func (s Service) Call(ctx context.Context, in Invocation) (Result, error) {
	in.BudgetProfile = in.budgetProfile()
	if _, _, err := AdmissionWindowBudget(AdmissionRequest{
		BudgetProfile: in.BudgetProfile, CapabilityID: in.CapabilityID, OperationClass: in.OperationClass,
		ServerCheck: in.ServerCheck, RowOperation: in.RowOperation, Owner: in.Owner, InternalWaitRead: in.InternalWaitRead,
		ManifestChecksum: in.ManifestChecksum, Window: in.Window, RetryThreshold: in.RetryThreshold, Maximum: in.Maximum,
	}); err != nil {
		return Result{}, err
	}

	if in.Identity.ServicePrincipalID == "" || in.Identity.PrincipalID == "" || in.Identity.TenantID == "" || in.CapabilityID == "" || in.Owner == "" || in.GatewayBindingRef == "" {
		return Result{}, fmt.Errorf("invalid governed invocation")
	}
	if s.RequireDelegation && in.Identity.Delegation == "" {
		return Result{}, &AuthorizationDeniedError{ReasonCode: "DELEGATION_REQUIRED"}
	}
	if in.CapabilityID == HandoffIssueCapability && (in.AuthorizationCapabilityID != "ouf.managed-source.file.upload" || !ValidHandoffIssue(in.Identity, in.OperationClass, in.IdempotencyKey, in.Arguments)) {
		return Result{}, errors.New("INVALID_HANDOFF_ISSUE")
	}
	if in.Upload != nil && (in.CapabilityID != "ouf.managed-source.file.upload" || in.Upload.Reader == nil || in.Upload.Size < 1 || in.Upload.Size > 10*1024*1024) {
		return Result{}, fmt.Errorf("invalid governed upload")
	}
	if in.CapabilityID == "ouf.managed-source.file.upload" && in.Upload == nil {
		var args map[string]string
		if json.Unmarshal(in.Arguments, &args) != nil || len(args) != 1 || uuid.Validate(args["handoffId"]) != nil {
			return Result{}, fmt.Errorf("invalid managed upload handoff")
		}
	}
	resource := in.Resource
	if resource.TenantID == "" {
		resource.TenantID = in.Identity.TenantID
	}
	if resource.ResourceType == "" {
		resource.ResourceType = "capability"
	}
	publicStatus := in.CapabilityID == statusview.Capability
	if publicStatus {
		// This capability has a fixed public response contract. No tool argument
		// or caller-provided attribute may raise that disclosure ceiling.
		if detail := resource.Attributes["detailLevel"]; detail != "" && detail != statusview.Public {
			return Result{}, ErrUnauthorized
		}
		resource.Attributes = maps.Clone(resource.Attributes)
		if resource.Attributes == nil {
			resource.Attributes = make(map[string]string)
		}
		resource.Attributes["detailLevel"] = statusview.Public
	}
	authorizationCapability := in.CapabilityID
	if in.AuthorizationCapabilityID != "" {
		authorizationCapability = in.AuthorizationCapabilityID
	}
	decision, err := s.Auth.Authorize(ctx, AuthorizationRequest{Identity: in.Identity, Resource: resource, CapabilityID: authorizationCapability, Owner: in.Owner, OperationClass: in.OperationClass})
	if err != nil {
		if in.CodelistExchange || manifest.CodelistEnabled() && (in.Owner == "semantic" || in.Owner == "onboarding") {
			if obs, ok := authorizationWait(err); ok {
				return Result{Observation: obs}, err
			}
		}
		return Result{}, err
	}
	if !decision.Allowed || decision.DecisionRef == "" {
		if s.Audit != nil {
			_ = s.Audit.Audit(ctx, AuditEvent{
				EventType:                "AUTHORIZATION_DENIED_PRE_ADMISSION",
				Identity:                 in.Identity,
				ManifestChecksum:         in.ManifestChecksum,
				OutcomeCode:              decision.DecisionCode,
				AuthorizationDecisionRef: decision.DecisionRef,
			})
		}
		return Result{}, &AuthorizationDeniedError{ReasonCode: decision.DecisionCode, PolicyVersion: decision.BundleVersion, CapabilityID: authorizationCapability}
	}
	if publicStatus && (decision.PermittedDetailLevel != statusview.Public || decision.ResourceScope["tenantId"] != in.Identity.TenantID || decision.ResourceScope["resourceType"] != "capability") {
		return Result{}, ErrUnauthorized
	}
	discoveryCommand := in.CapabilityID == "ouf.semantic.discovery" && in.OperationClass == "COMMAND"
	if in.DiscoveryAdmissionKey != "" && (!discoveryCommand || in.Owner != "semantic" || in.Identity.ActorType != "HUMAN" || uuid.Validate(in.DiscoveryAdmissionKey) != nil) {
		return Result{}, errors.New("INVALID_DISCOVERY_ADMISSION_KEY")
	}
	if in.BatchEffectFence != "" {
		var command struct{ CommandKey string }
		if in.Owner != "semantic" || in.OperationClass != "COMMAND" || in.Identity.ActorType != "HUMAN" ||
			(in.CapabilityID != "ouf.semantic.discovery.adopt" && in.CapabilityID != "ouf.semantic.propose" &&
				in.CapabilityID != "ouf.semantic.review.prepare" && in.CapabilityID != "ouf.semantic.approval.request") ||
			uuid.Validate(in.BatchEffectFence) != nil || uuid.Validate(in.IdempotencyKey) != nil ||
			json.Unmarshal(in.Arguments, &command) != nil || command.CommandKey != in.IdempotencyKey {
			return Result{}, errors.New("INVALID_BATCH_EFFECT_BINDING")
		}
	}
	verifiedMeaning := false
	if discoveryCommand {
		// Also guard stored plans and non-SDK callers before fingerprinting or dispatch.
		var fields map[string]any
		if !strictjson.Valid(in.Arguments) || json.Unmarshal(in.Arguments, &fields) != nil {
			return Result{}, errors.New("INVALID_DISCOVERY_ARGUMENTS")
		}
		verifiedMeaning = boundMeaningRequest(ctx, in, fields)
		for key, value := range fields {
			switch key {
			case "meaningTerms", "classTerms", "meaningEvidence":
				if !verifiedMeaning {
					return Result{}, errors.New("INVALID_DISCOVERY_ARGUMENTS")
				}
			case "requestedArtifactType", "intent", "description", "rowClass", "idempotencyKey":
				if _, ok := value.(string); !ok {
					return Result{}, errors.New("INVALID_DISCOVERY_ARGUMENTS")
				}
			case "preferredLanguages":
				list, ok := value.([]any)
				if !ok || slices.ContainsFunc(list, func(v any) bool { _, ok := v.(string); return !ok }) {
					return Result{}, errors.New("INVALID_DISCOVERY_ARGUMENTS")
				}
			default:
				return Result{}, errors.New("INVALID_DISCOVERY_ARGUMENTS")
			}
		}
		key, _ := fields["idempotencyKey"].(string)
		if key == "" {
			return Result{}, errors.New("SEMANTIC_DISCOVERY_KEY_REQUIRED")
		}
		in.IdempotencyKey = key
	}
	if in.CheckDecision != nil {
		if err := in.CheckDecision(decision); err != nil {
			return Result{}, err
		}
	}
	if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" || in.CapabilityID == "ouf.managed-source.onboarding.read" {
		in.Arguments, err = withoutDraftContext(in.Arguments)
		if err != nil {
			return Result{}, err
		}
		if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && in.BindFileReview != nil {
			in.Arguments, err = in.BindFileReview(in.Arguments)
			if err != nil {
				return Result{}, err
			}
		}
	}
	requestHash := sha256.Sum256(in.Arguments)
	fingerprintArguments := in.Arguments
	// Private pin and source use the same permission and query, but read
	// different documents. Distinguish them only in local admission.
	if in.RowOperation == RowSource {
		fingerprintArguments, _ = json.Marshal(map[string]json.RawMessage{"source": in.Arguments})
	}
	if len(in.TableContext) != 0 {
		expectedAuth := "ouf.semantic.discovery"
		if in.CapabilityID == "ouf.semantic.discovery.assess" {
			expectedAuth = in.CapabilityID
		}
		if in.AuthorizationCapabilityID != expectedAuth || !slices.Contains(in.Identity.Scopes, "ouf.semantic.discovery") || in.OperationClass != "COMMAND" || in.Owner != "semantic" || in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "" || (in.CapabilityID != "ouf.semantic.discovery.assess" && in.CapabilityID != "ouf.semantic.discovery.adopt") || !json.Valid(in.TableContext) {
			return Result{}, ErrUnauthorized
		}
		fingerprintArguments, _ = json.Marshal(map[string]json.RawMessage{"Arguments": in.Arguments, "TableContext": in.TableContext})
	}
	if in.ReadPositionRef != "" {
		if !IsOperationalProducerRead(in.CapabilityID, in.OperationClass) || in.BudgetProfile != OperationalControlBudgetProfile {
			return Result{}, errors.New("unreviewed operational read position")
		}
		position, parseErr := uuid.Parse(in.ReadPositionRef)
		if parseErr != nil || position == uuid.Nil {
			return Result{}, errors.New("invalid operational read position")
		}
		fingerprintArguments, _ = json.Marshal(struct {
			Arguments json.RawMessage `json:"arguments"`
			Position  string          `json:"position"`
		}{in.Arguments, in.ReadPositionRef})
	}
	fingerprint, err := SemanticFingerprint(s.FingerprintKey, in.CapabilityID, fingerprintArguments)
	if err != nil {
		return Result{}, err
	}
	var permit *reprocessing.VerifiedPermit
	if s.Reprocessing.Matches(in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, in.CapabilityID, in.Owner, in.OperationClass, in.IdempotencyKey) {
		permit = s.Reprocessing
		if s.ReprocessingGuard == nil {
			return Result{}, reprocessing.ErrPermit
		}
		if err := s.ReprocessingGuard(); err != nil {
			return Result{}, err
		}
	}
	admissionKey := in.IdempotencyKey
	linkSlot, link := ctx.Value(csvLinkSlot{}).(int)
	if link {
		if !discoveryCommand || in.Owner != "semantic" || in.Identity.ActorType != "HUMAN" ||
			in.Identity.Delegation == "" || in.DiscoveryAdmissionKey != "" || permit != nil ||
			(!verifiedMeaning && (!strings.HasPrefix(admissionKey, "csv-link:") || uuid.Validate(strings.TrimPrefix(admissionKey, "csv-link:")) != nil)) || linkSlot < 1 {
			return Result{}, ErrUnauthorized
		}
		if linkSlot > 1 {
			admissionKey = "csv-link-retry:" + strconv.Itoa(linkSlot) + ":" + admissionKey
		}
	}
	if n := in.CSVReviewAttempt; n != 0 {
		var a struct{ CommandKey string }
		if n < 1 || in.Owner != "semantic" || in.OperationClass != "COMMAND" || in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "" || json.Unmarshal(in.Arguments, &a) != nil || a.CommandKey != in.IdempotencyKey || uuid.Validate(a.CommandKey) != nil {
			return Result{}, ErrUnauthorized
		}
		if in.CSVReviewRecovery != "" {
			if uuid.Validate(in.CSVReviewRecovery) != nil {
				return Result{}, ErrUnauthorized
			}
			admissionKey = "csv-review:" + in.CSVReviewRecovery + ":" + strconv.Itoa(n) + ":" + a.CommandKey
		} else if n > 1 {
			admissionKey = "csv-review:" + strconv.Itoa(n) + ":" + a.CommandKey
		}
	}
	if in.CSVProposalAttempt != 0 || in.RowOperation == RowPropose && PrivateProposal(in.Arguments) {
		// This local admission identifies a fenced transport attempt. The owner
		// key and fingerprint on the wire remain identical across attempts.
		var proposal struct {
			CommandKey string
			Basis      struct{ Contract string }
		}
		if in.CSVProposalAttempt < 1 || in.RowOperation != RowPropose || in.CapabilityID != "ouf.managed-source.onboarding.review.prepare" || in.Owner != "onboarding" || in.OperationClass != "COMMAND" || in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "" || json.Unmarshal(in.Arguments, &proposal) != nil || !validBoundProposal(ctx, in, proposal.Basis.Contract) || proposal.CommandKey != in.IdempotencyKey || uuid.Validate(proposal.CommandKey) != nil {
			return Result{}, ErrUnauthorized
		}
		if in.CSVProposalAttempt > 1 {
			admissionKey = "csv-propose:" + strconv.Itoa(in.CSVProposalAttempt) + ":" + in.IdempotencyKey
		}
	}
	if n := in.CSVSemanticAttempt; n != 0 {
		// Slot two retains the pre-existing receipt key. These local keys
		// never replace the owner key or the canonical fingerprint.
		charged := n
		if in.CapabilityID == "ouf.semantic.discovery.assess" {
			charged -= in.CSVLookSlots
		}
		if charged < 1 || len(in.TableContext) == 0 || in.IdempotencyKey == "" {
			return Result{}, ErrUnauthorized
		}
		if n > 1 {
			prefix := "csv-assess-receipt:"
			if in.CapabilityID == "ouf.semantic.discovery.adopt" {
				prefix = "csv-adopt-retry:"
			}
			admissionKey = prefix + in.IdempotencyKey
			if n > 2 {
				admissionKey += ":" + strconv.Itoa(n)
			}
		}
	}
	if in.CSVCreateReceipt != uuid.Nil {
		// Local slots fence retries. The owner always gets the original key.
		var create struct{ CommandKey, Contract string }
		if in.CapabilityID != "ouf.managed-source.onboarding.create" || in.Owner != "onboarding" || in.OperationClass != "COMMAND" || in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "" || json.Unmarshal(in.Arguments, &create) != nil || create.Contract != "ouf.row-model.v2" || create.CommandKey != in.IdempotencyKey {
			return Result{}, ErrUnauthorized
		}
		charged := in.CSVCreateAttempt - in.CSVLookSlots
		// Receipt slots include free looks. Only dispatch needs a charge budget.
		if in.CSVCreateAttempt < 2 || charged < 1 {
			return Result{}, ErrUnauthorized
		}
		admissionKey = "csv-create-receipt:" + in.IdempotencyKey
		if in.CSVCreateAttempt > 2 {
			admissionKey += ":" + strconv.Itoa(in.CSVCreateAttempt)
		}
	}
	if in.CapabilityID == "ouf.source.api.prepare" {
		intents, ok := s.Admission.(SourceAPIIntents)
		if !ok || in.SourceAPIIntent == nil {
			return Result{}, errors.New("source API intent store unavailable")
		}
		// A crash before Reserve leaves the original payload and key recoverable.
		intent, err := intents.SourceAPIIntent(ctx, in.Identity, in.IdempotencyKey, in.Arguments)
		if err != nil {
			return Result{}, err
		}
		*in.SourceAPIIntent = intent
		if time.Now().Before(intent.NotBefore) {
			return Result{}, ErrSourceAPIBudget
		}
		admissionKey = intent.AdmissionKey
	}
	var readKey string
	if IsSourceAPIRead(in.CapabilityID) {
		readKey, err = sourceAPIReadKey(in.Arguments)
		if err != nil {
			return Result{}, err
		}
	}
	statusRead := isPollRead(in)
	// The outer wait already paid the ordinary call charge. Dedicated owner
	// budgets still apply independently, including the discovery window.
	if in.MachineWaitRead && statusRead && in.BudgetProfile == "" {
		in.InternalWaitRead = true
	}
	if in.InternalWaitRead && !statusRead {
		return Result{}, errors.New("invalid internal wait read")
	}
	choice := columnDecision(in)
	if in.DiscoveryAdmissionKey != "" {
		admissionKey = "analysis-batch:" + in.DiscoveryAdmissionKey
	}
	if in.BatchEffectFence != "" {
		admissionKey = "analysis-batch-effect:" + in.BatchEffectFence
	}
	admitted, err := s.Admission.Reserve(ctx, AdmissionRequest{
		LookupOnly: in.LookupOnly, SourceAPIReadKey: readKey,
		BatchDiscovery: in.DiscoveryAdmissionKey != "" || linkSlot > 1,
		CallsPerMinute: s.AdmissionCallsPerMinute, InternalWaitRead: in.InternalWaitRead,
		StatusRead:  statusRead || in.ServerCheck && in.OperationClass == "READ",
		ServerCheck: in.ServerCheck, RowOperation: in.RowOperation, InternalControl: in.InternalControl || in.MachineWaitRead || in.BatchEffectFence != "",
		Reprocessing: permit, AttemptTimeout: in.Timeout, ColumnDecision: choice,
		BudgetProfile: in.BudgetProfile,
		AttemptID:     uuid.New(), Identity: in.Identity, CapabilityID: in.CapabilityID, Owner: in.Owner,
		OperationClass: in.OperationClass, ManifestChecksum: in.ManifestChecksum, AuthorizationDecisionRef: decision.DecisionRef,
		IdempotencyKey: admissionKey, RequestHash: hex.EncodeToString(requestHash[:]), SemanticFingerprint: fingerprint,
		FingerprintVersion: "v1", CorrelationID: in.CorrelationID, Window: in.Window, RetryThreshold: in.RetryThreshold, Maximum: in.Maximum,
	})
	projectFileAdmission(in, &admitted)
	if err != nil {
		return Result{AttemptState: admitted.AttemptState, Observation: admitted.Observation, AttemptID: admitted.AttemptID}, err
	}
	if admitted.Replay {
		result := Result{Observation: admitted.Observation, AttemptID: admitted.AttemptID, Replay: true, AttemptState: admitted.AttemptState, ResultID: admitted.ResultID, AdoptionRefusalCode: admitted.AdoptionRefusalCode}
		if in.RowOperation == RowPropose && admitted.AttemptState == "FAILED" && admitted.Observation.Status == 422 {
			result.Body = admitted.CSVRefusal
		}
		if in.CodelistExchange && admitted.AttemptState == "FAILED" && admitted.Observation.Status == 422 && admitted.Observation.Code == "CODELIST_ABSTAIN" {
			result.Problem = &Problem{Status: 422, Code: "CODELIST_ABSTAIN"}
			result.Body = aggregateReceipt(admitted.CodelistAbstention, in.Arguments)
		}
		return result, nil
	}
	if in.LookupOnly {
		return Result{}, ErrAttemptNotFound
	}
	if readKey != "" && admitted.SourceAPIRead == nil {
		return Result{}, ErrSourceAPIBudget
	}
	if permit != nil {
		if err := s.ReprocessingGuard(); err != nil {
			return Result{}, err
		}
		if err := permit.CheckTime(time.Now(), in.Timeout+time.Second); err != nil {
			return Result{}, err
		}
	}
	backendRequestID := uuid.NewString()
	dispatchCtx := ctx
	// Bound dispatch before claiming it, including for non-HTTP transports.
	// On a tie the caller owns the deadline. Two timers for the same instant
	// can fire in either order, so ctx.Err() cannot tell us which limit applied.
	callerEnd, callerLimited := ctx.Deadline()
	if ownerEnd := time.Now().Add(in.Timeout); in.Timeout > 0 && (!callerLimited || ownerEnd.Before(callerEnd)) {
		var cancel context.CancelFunc
		dispatchCtx, cancel = context.WithDeadline(ctx, ownerEnd)
		defer cancel()
		callerLimited = false
	}
	err = s.Admission.Dispatch(ctx, admitted.AttemptID, backendRequestID, in.Timeout+time.Second, admitted.LockVersion)
	if err != nil {
		return Result{}, err
	}
	response, callErr := s.Gateway.Execute(dispatchCtx, GatewayRequest{
		CSVReceiptRead: in.CSVReceiptRead, CodelistV2: in.CodelistV2, CodelistExchange: in.CodelistExchange, RowOperation: in.RowOperation, TableContext: in.TableContext, CSVPublication: in.CSVPublication,
		GatewayBindingRef: in.GatewayBindingRef, CapabilityID: in.CapabilityID, Owner: in.Owner, OperationClass: in.OperationClass,
		Arguments: in.Arguments, Identity: in.Identity, AuthorizationDecisionRef: decision.DecisionRef,
		CorrelationID: in.CorrelationID, IdempotencyKey: in.IdempotencyKey, AttemptID: admitted.AttemptID.String(), RequestHash: hex.EncodeToString(requestHash[:]),
		MaxResultBytes: in.Maximum.ResultBytes, MaxRequestBytes: in.MaxRequestBytes,
		Upload: in.Upload,
	}, in.Timeout)
	clockErr := callErr
	if callerLimited && errors.Is(callErr, context.DeadlineExceeded) && !time.Now().Before(callerEnd) && !errors.Is(callErr, ErrTransportPermanent) {
		// Only the saved clock changes. The original error still drives
		// delivery uncertainty and receipt reconciliation.
		clockErr = errCallerDeadline
	}
	// Only the original typed refusal can attest non-delivery. Normalization
	// maps even an ambiguous upstream failure to SOURCE_UNAVAILABLE.
	originalProblem := response.Problem
	var onboardingReason string
	if in.Owner == "onboarding" && originalProblem != nil && response.Status >= 400 && strictjson.Valid(response.Body) {
		var envelope map[string]json.RawMessage
		var reason string
		if json.Unmarshal(response.Body, &envelope) == nil && json.Unmarshal(envelope["code"], &reason) == nil && reason == originalProblem.Code && observationCode.MatchString(reason) {
			onboardingReason = reason
		}
	}
	csvRoute := in.CodelistExchange || in.CSVReceiptRead || in.Owner == "onboarding" && (in.RowOperation != 0 || in.CapabilityID == "ouf.managed-source.onboarding.create" || in.CapabilityID == "ouf.managed-source.onboarding.read")
	technicalForbidden := response.Status == 403 && (response.Problem == nil || response.Problem.Code == "")
	if callErr == nil && (in.CodelistV2 && in.CodelistExchange || csvRoute && technicalForbidden) {
		response = vocabularyAvailability(response)
	}
	if CSVVersionRequest(in.RowOperation, in.CapabilityID, in.Arguments) {
		if in.RowOperation == RowDestinationSelection && ExchangeTransient(response.Status, nil) {
			// A temporary selection failure has no authoritative receipt.
			response.Body = nil
		}
		response = csvOpeningReceipt(in, CSVVersionResponse(response))
	} else if in.CodelistExchange {
		response = presentationRefusal(in, exchangeResponse(response))
	} else if in.CapabilityID == "ouf.semantic.search.batch" && response.Problem != nil && response.Problem.Code == ColumnAnswerInvalid && callErr == nil {
		// The Gateway rejected a complete answer. Preserve its code for
		// column splitting even when the codelist exchange is enabled.
		response.Body = nil
	} else if (manifest.CodelistEnabled() && (in.Owner == "semantic" || in.Owner == "onboarding") || in.CSVReceiptRead || in.RowOperation != 0 || in.CapabilityID == "ouf.managed-source.onboarding.read") && ExchangeTransient(response.Status, nil) {
		// Keep the native wire protocol for UNIT, REVISION and Semantic.
		response = exchangeResponse(response)
	}
	receivedBytes := int64(len(response.Body))
	// Compute the clock from all the original timing constraints, including
	// nested receipts. Only the normalized problem can supply its code.
	clockBody := response.Body
	response = projectFileResponse(in, response, s.PickerURL)
	clockResponse := response
	clockResponse.Body = clockBody
	observation := ObserveOwner(clockResponse, clockErr, time.Now())
	if clockErr != errCallerDeadline && (link || ctx.Value(csvSearchRetry{}) == true) {
		// Persist the usable delay before a read or assessment can replay it.
		op := CSVSearch
		if ctx.Value(columnSearchKey{}) == true {
			op = ColumnSearch
		}
		search := DecideAttempt(AttemptEvent{Operation: op, Result: Result{Observation: observation}, Err: callErr})
		if search.Action() == Wait {
			observation = search.Observation()
		}
	}
	// A status read can use a public COMMAND envelope (picker handoff).
	// Match the wait lookup without changing authorization or dispatch.
	observationClass := in.OperationClass
	if statusRead {
		observationClass = "READ"
	}
	selector := observationSelector(s.FingerprintKey, in.CapabilityID, observationClass, in.Arguments)
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	csvMutation := in.RowOperation == RowPropose && in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" || len(in.TableContext) != 0 && in.CapabilityID == "ouf.semantic.discovery.assess"
	if in.CapabilityID == "ouf.managed-source.onboarding.create" {
		var create struct{ Contract string }
		csvMutation = json.Unmarshal(in.Arguments, &create) == nil && create.Contract == "ouf.row-model.v2"
	}
	uncertainCommand := csvMutation || in.CapabilityID == "ouf.semantic.discovery.adopt" || in.CapabilityID == HandoffIssueCapability || in.BatchEffectFence != ""
	conversationCommand := sourceAPIConversationCommand(in.CapabilityID)
	if csvMutation && (errors.Is(callErr, io.ErrUnexpectedEOF) || errors.Is(callErr, io.EOF)) {
		callErr = ErrIdempotencyOutcomeUnknown
	}
	// Use the very same delivery evidence for the durable ledger and for
	// the consumer. A service-token 503 never opens a RUNNING owner lease.
	var delivery Decision
	if csvMutation || in.CapabilityID == "ouf.semantic.discovery.adopt" {
		op := Propose
		backoff := in.CSVSemanticBackoff
		switch in.CapabilityID {
		case "ouf.semantic.discovery.adopt":
			op = Adopt
		case "ouf.semantic.discovery.assess":
			op = Assess
		case "ouf.managed-source.onboarding.create":
			op, backoff = OpenCSV, in.CSVCreateBackoff
		}
		clock := time.Now
		if in.CSVLookBackoff > 0 {
			clock = func() time.Time { return observation.At }
		}
		delivery = DecideAttempt(AttemptEvent{Operation: op, Clock: clock, LookBackoff: in.CSVLookBackoff, Err: callErr, Backoff: backoff, Historical: len(in.TableContext) == 0,
			Result: Result{AttemptID: admitted.AttemptID, Observation: observation, Problem: response.Problem, Body: response.Body}})
		observation = delivery.Observation()
		if delivery.Uncertain() {
			if callErr == nil {
				callErr = ErrIdempotencyOutcomeUnknown
			}
		} else if callErr != nil && delivery.Diagnosis() != nil {
			status := delivery.Observation().Status
			response = GatewayResponse{Status: status, Problem: &Problem{Status: status, Code: delivery.Diagnosis().Error()}}
			callErr = nil
		}
	} else if uncertainCommand && callErr == nil && response.Status >= 500 && !response.CredentialWait {
		callErr = ErrIdempotencyOutcomeUnknown
	}
	if (in.CapabilityID == "ouf.source.api.prepare" || conversationCommand) && sourceAPIReceiptUncertain(response) {
		callErr = ErrIdempotencyOutcomeUnknown
	}
	if in.CapabilityID == "ouf.source.api.prepare" && callErr != nil {
		// Keep the lease and reservation for native recovery. A later receipt
		// lookup can now distinguish this returned call from an active worker.
		if in.RowOperation != 0 && !errors.Is(callErr, ErrTransportPermanent) && !errors.Is(callErr, ErrResultLimit) {
			if store, ok := s.Admission.(interface {
				PauseRowProject(context.Context, uuid.UUID, time.Time) error
			}); ok {
				b := &SourceAPIReadBudget{Attempts: in.SourceAPIIntent.Generation, Deadline: in.SourceAPIIntent.Deadline}
				b.Schedule(time.Now(), in.Timeout, &Problem{Status: response.Status, RetryAfter: response.RetryAfter}, nil)
				if b.Exhausted {
					b.NotBefore = b.Deadline
				}
				if e := store.PauseRowProject(finishCtx, admitted.AttemptID, b.NotBefore); e != nil {
					return Result{}, e
				}
				return Result{AttemptID: admitted.AttemptID}, b
			}
		}
		err := s.Admission.(SourceAPIIntents).SourceAPIDispatchReturned(finishCtx, admitted.AttemptID)
		if err != nil {
			return Result{AttemptID: admitted.AttemptID}, err
		}
		if in.CodelistExchange && errors.Is(callErr, ErrTransportPermanent) {
			return Result{AttemptID: admitted.AttemptID}, ErrTransportPermanent
		}
		return Result{AttemptID: admitted.AttemptID}, ErrIdempotencyOutcomeUnknown
	}
	if (permit != nil || uncertainCommand || conversationCommand) && callErr != nil {
		// Dispatch may have reached the owner. Preserve the finite lease and
		// reservation for native UNKNOWN recovery; never infer a known failure
		// or make this one-use session available for another dispatch.
		if permit != nil && s.Audit != nil {
			_ = s.Audit.Audit(ctx, AuditEvent{EventType: "SEMANTIC_REPROCESSING_OUTCOME_UNCERTAIN", Identity: in.Identity, AttemptID: admitted.AttemptID, ManifestChecksum: in.ManifestChecksum, OutcomeCode: "OWNER_OUTCOME_UNCERTAIN", AuthorizationDecisionRef: decision.DecisionRef, PermittedDetailLevel: decision.PermittedDetailLevel})
		}
		if csvMutation || in.CapabilityID == "ouf.semantic.discovery.adopt" || in.BatchEffectFence != "" {
			if !delivery.Valid() {
				delivery = DecideAttempt(AttemptEvent{Operation: ReviewEffect, PriorUnknown: true, Result: Result{Observation: observation}, Err: callErr})
			}
			if err := s.Admission.Reconcile(finishCtx, admitted.AttemptID, Cost{}, AttemptOutcome{Decision: delivery, ObservationSelector: selector, BatchRoute: in.BatchRoute}); err != nil {
				return Result{Observation: observation, AttemptID: admitted.AttemptID}, err
			}
		}
		return Result{Decision: delivery, Observation: observation, AttemptID: admitted.AttemptID}, callErr
	}
	outcome := AttemptOutcome{Decision: delivery, legacyObservation: observation, BatchRoute: in.BatchRoute, ObservationSelector: selector, Code: "UPSTREAM_ERROR", BackendRequestID: response.BackendRequestID}
	if response.BackendRequestID == "" {
		outcome.BackendRequestID = backendRequestID
	}
	if response.Problem != nil && response.Problem.Code != "" {
		outcome.Code = response.Problem.Code
		if (IsSourceAPIRead(in.CapabilityID) || conversationCommand || in.CapabilityID == "ouf.source.api.prepare") && !typedSourceAPIProblem(outcome.Code) {
			outcome.Code = "SOURCE_API_OWNER_ERROR"
		}
	}
	if in.SourceAPIIntent != nil && response.CredentialWait {
		// Nothing left MCP. The intent may move on without a receipt.
		outcome.Code = "SOURCE_UNAVAILABLE"
	}
	if in.CapabilityID == "ouf.semantic.discovery.adopt" && response.Problem != nil {
		outcome.Code = adoptionProblemCode(response.Problem.Code)
		if response.Status == 403 && outcome.Code == "SEMANTIC_ADOPTION_REJECTED" {
			outcome.Code = SafeDenialReason(response.Problem.Code, "OWNER_AUTHORIZATION_DENIED")
		}
		response.Problem = &Problem{Status: response.Status, Code: outcome.Code}
	}
	actual := Cost{ToolCalls: 1, ResultBytes: receivedBytes}
	if in.BudgetProfile == CSVControlBudgetProfile {
		actual.DistinctObjects = 1
	}
	if in.CapabilityID == "ouf.semantic.search.batch" && callErr == nil && response.Problem == nil {
		actual.DistinctObjects = publishedRevisionCount(response.Body)
		if actual.DistinctObjects > in.Maximum.DistinctObjects {
			// Reject the whole response and consume the full reservation.
			// No excess revisions are admitted as evidence.
			actual.DistinctObjects = in.Maximum.DistinctObjects
			callErr, outcome.Code = ErrResultLimit, "PUBLISHED_OBJECT_LIMIT_EXCEEDED"
		}
	}
	if in.InternalWaitRead {
		actual.ToolCalls = 0
	}
	redacted := false
	if publicStatus && callErr == nil && response.Problem == nil && response.Status >= 200 && response.Status < 300 && actual.ResultBytes <= in.Maximum.ResultBytes {
		response.Body, callErr = statusview.Project(response.Body)
		redacted = callErr == nil
		if callErr != nil {
			outcome.Code = "INVALID_PUBLIC_STATUS"
		}
	}
	if publicStatus && (response.Problem != nil || response.Status < 200 || response.Status >= 300) {
		code := "STATUS_UNAVAILABLE"
		if response.Status == 401 || response.Status == 403 {
			code = "NOT_AUTHORIZED"
			if response.Problem != nil && response.Problem.Code == "NO_APPLICABLE_GRANT" {
				code = "NO_APPLICABLE_GRANT"
			}
		}
		response.Body = nil
		response.Problem = &Problem{Status: response.Status, Code: code, Title: code, RetryAfter: response.RetryAfter}
	}
	if callErr == nil && response.Problem == nil && response.Status >= 200 && response.Status < 300 {
		outcome.Success, outcome.Code = true, "SUCCEEDED"
	}
	if actual.ResultBytes > in.Maximum.ResultBytes || int64(len(response.Body)) > in.Maximum.ResultBytes {
		callErr, outcome.Code = ErrResultLimit, "RESULT_LIMIT_EXCEEDED"
		outcome.Success = false
	}
	if in.CapabilityID == "ouf.semantic.discovery.adopt" && callErr == nil && response.Problem != nil && response.Status != http.StatusForbidden && AdoptionRefusal(response.Status, outcome.Code) != "" {
		outcome.AdoptionRefusalCode = outcome.Code
	}
	if (in.CodelistExchange || admitted.SourceAPIRead != nil) && in.RowOperation == RowReconcile && response.Status == 200 && callErr == nil && pendingRowReceipt(in.Arguments, response.Body) {
		response.Problem = pendingRowProblem()
		outcome.Success = false
	}
	if b := admitted.SourceAPIRead; b != nil && callErr == nil && SourceAPITransient(response.Problem) {
		b.Schedule(time.Now(), in.Timeout, response.Problem, response.Body)
		outcome.SourceAPIRead = b
		outcome.Code = b.Code
	}
	if outcome.Success {
		outcome.ColumnDecision = choice
		outcome.ResultID = replayResultID(in, response.Body)
	}
	if callErr == nil && in.RowOperation == RowPropose && response.Status == 422 && response.Problem != nil {
		outcome.CSVRefusal = savedRefusal(response.Problem.Code, response.Body, in.Arguments)
	}
	if callErr == nil && in.CodelistExchange && (in.RowOperation == RowPropose || in.RowOperation == RowProject) && response.Status == 422 {
		outcome.CodelistAbstention = aggregateReceipt(response.Body, in.Arguments)
	}
	// CredentialWait is local transport evidence, never inferred from owner prose.
	if callErr == nil && permit == nil && in.OperationClass == "COMMAND" && response.Problem != nil &&
		(response.Problem.exchange || response.CredentialWait && ExchangeTransient(response.Status, nil)) {
		if in.SourceAPIIntent != nil {
			// AdvanceSourceAPI owns the next admission key for this intent.
			outcome.Code = "SOURCE_UNAVAILABLE"
		} else if response.CredentialWait {
			outcome.RetryRefused, outcome.Code = true, RetryNotExecuted
		} else {
			if !delivery.Valid() {
				delivery = DecideAttempt(AttemptEvent{Operation: ReviewEffect, Result: Result{Observation: observation, Problem: originalProblem}})
			}
			if delivery.Action() == Wait && !delivery.Uncertain() {
				outcome.RetryRefused, outcome.Code = true, RetryNotExecuted
			}
		}
	}
	if err := s.Admission.Reconcile(finishCtx, admitted.AttemptID, actual, outcome); err != nil {
		return Result{Observation: observation, AttemptID: admitted.AttemptID}, err
	}
	if s.Audit != nil {
		if err := s.Audit.Audit(finishCtx, AuditEvent{EventType: "TOOL_ATTEMPT_RECONCILED", Identity: in.Identity, AttemptID: admitted.AttemptID, ManifestChecksum: in.ManifestChecksum, OutcomeCode: outcome.Code, AuthorizationDecisionRef: decision.DecisionRef, PermittedDetailLevel: decision.PermittedDetailLevel, Redacted: redacted}); err != nil {
			return Result{Observation: observation, AttemptID: admitted.AttemptID}, err
		}
	}
	if callErr != nil {
		return Result{Observation: observation, AttemptID: admitted.AttemptID}, callErr
	}
	if outcome.SourceAPIRead != nil {
		return Result{AttemptID: admitted.AttemptID}, outcome.SourceAPIRead
	}
	return Result{OnboardingReason: onboardingReason, Decision: delivery, Observation: observation, Body: response.Body, RetryAfter: response.RetryAfter, Problem: response.Problem, AttemptID: admitted.AttemptID}, nil
}

// AdoptionRefusal lists definitive candidate rejections for an owner 4xx.
// Timeout, transport failure, 5xx and every unlisted code require receipt reconciliation.
var adoptionRefusals = map[string]string{
	"IDEMPOTENCY_KEY_REUSE":           "La chiave di adozione è già associata a una richiesta diversa.",
	"CANDIDATE_PUBLISHER_MISSING":     "Nel candidato manca l’indicazione dell’editore.",
	"CANDIDATE_RDF_INVALID":           "Il documento RDF del candidato non è valido.",
	"CANDIDATE_RDF_BOUND":             "Il documento RDF supera i limiti ammessi.",
	"CANDIDATE_EXPIRED":               "Il candidato è scaduto.",
	"SEMANTIC_CANDIDATE_NOT_FOUND":    "Il candidato non è disponibile per questa richiesta.",
	"CANDIDATE_ALREADY_ADOPTED":       "Il candidato è già stato adottato.",
	"SEMANTIC_ID_CONFLICT":            "L’identificatore semantico è già in uso.",
	"CANDIDATE_METADATA_AMBIGUOUS":    "I metadati del candidato sono ambigui.",
	"CANDIDATE_METADATA_UNRESOLVED":   "I metadati del candidato sono incompleti.",
	"CANDIDATE_REFERENCE_UNRESOLVED":  "Il riferimento del candidato non è risolvibile.",
	"CANDIDATE_VOCABULARY_UNRESOLVED": "Il vocabolario del candidato non è risolvibile.",
}

func AdoptionRefusal(status int, code string) string {
	if status >= 400 && status < 500 && status != 408 && status != 429 {
		return adoptionRefusals[code]
	}
	return ""
}

// RecordedAdoptionRefusal returns the approved message for a durable candidate refusal.
func RecordedAdoptionRefusal(code string) string { return adoptionRefusals[code] }

func adoptionProblemCode(code string) string {
	if _, known := adoptionRefusals[code]; known {
		return code
	}
	switch code {
	// Not definitive: Semantic also returns SEMANTIC_IDENTITY_MISMATCH for a candidate already adopted.
	case "SEM_PROPOSAL_RECEIPT_INVALID", "SEMANTIC_IDENTITY_MISMATCH", "SEM_CAPABILITY_REQUIRED:ouf.semantic.discovery.adopt":
		return code
	}
	return "SEMANTIC_ADOPTION_REJECTED"
}

func SemanticFingerprint(key []byte, capability string, raw json.RawMessage) (string, error) {
	if len(key) < 32 {
		return "", errors.New("fingerprint key must contain at least 32 bytes")
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", err
	}
	switch capability {
	case "ouf.semantic.discovery":
		if args, ok := value.(map[string]any); ok {
			delete(args, "idempotencyKey")
		}
	case HandoffIssueCapability, "ouf.semantic.discovery.adopt", "ouf.semantic.propose", "ouf.semantic.review.prepare", "ouf.semantic.approval.request", "ouf.managed-source.onboarding.review.prepare":
		if args, ok := value.(map[string]any); ok {
			delete(args, "commandKey")
		}
	}
	value = normalize(value, "")
	canonical, err := json.Marshal(map[string]any{"capabilityId": capability, "arguments": value})
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(canonical)
	return "v1:hmac-sha256:" + hex.EncodeToString(mac.Sum(nil)), nil
}

func normalize(v any, field string) any {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			x[k] = normalize(child, k)
		}
		return x
	case []any:
		for i := range x {
			x[i] = normalize(x[i], field)
		}
		if field == "targetTypeCodes" {
			sort.Slice(x, func(i, j int) bool { return fmt.Sprint(x[i]) < fmt.Sprint(x[j]) })
		}
		return x
	default:
		return v
	}
}

// HasTargetStop also detects mixed proposals before admission and sizing.
func HasTargetStop(raw []byte) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return false
	}
	for k := range obj {
		if strings.EqualFold(k, "targetStop") {
			return true
		}
	}
	return false
}

func validProposalVariant(in Invocation, contract string) bool {
	if !HasTargetStop(in.Arguments) {
		return contract == "ouf.row-model.v2"
	}
	var fields map[string]json.RawMessage
	var a struct {
		PracticeRef, AnalysisID, BatchID, CommandKey, OriginBasisHash, TargetStop string
		OriginRevision, ExpectedVersion                                           int64
	}
	if !strictjson.Valid(in.Arguments) || json.Unmarshal(in.Arguments, &fields) != nil || len(fields) != 8 || json.Unmarshal(in.Arguments, &a) != nil {
		return false
	}
	for _, key := range []string{"practiceRef", "analysisId", "batchId", "commandKey", "originRevision", "originBasisHash", "targetStop", "expectedVersion"} {
		if fields[key] == nil {
			return false
		}
	}
	for _, v := range []string{a.PracticeRef, a.AnalysisID, a.CommandKey} {
		id, err := uuid.Parse(v)
		if err != nil || id == uuid.Nil || id.String() != v {
			return false
		}
	}
	for _, v := range []string{a.OriginBasisHash, a.BatchID} {
		if _, err := hex.DecodeString(v); err != nil || len(v) != 64 || v != strings.ToLower(v) {
			return false
		}
	}
	return a.OriginRevision > 0 && a.ExpectedVersion > 0 && in.Resource.ResourceType == "source" && in.Resource.ResourceID != "" && in.Resource.Attributes["onboardingVersionId"] == a.PracticeRef && ValidTargetStop(a.TargetStop)
}

func ValidTargetStop(reason string) bool {
	return reason == "INCOMPATIBLE" || reason == "CATALOG_CHANGED" || reason == "VERIFICATION_FAILED"
}
