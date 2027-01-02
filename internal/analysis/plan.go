// Package analysis coordinates finite, profile-bound semantic evidence work.
// It grants no semantic adoption, publication or source-mapping authority.
package analysis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
)

const ProfileVersion = "ouf.profile-analysis.v1"

// Capacity bounds, not performance measurements or quotas granted per column.
const MaxTasks = 16384
const MaxPlanBatch = 128
const MaxResultBytes = 262144
const MaxRetainedBytes = 64 << 20
const MaxRetryAttempts = 128

var ErrInvalid = errors.New("ANALYSIS_INPUT_INVALID")
var ErrScope = orchestration.ErrAnalysisScope
var ErrPolicyUnchanged = errors.New("POLICY_UNCHANGED")
var ErrEpochChanged = errors.New("ANALYSIS_POLICY_EPOCH_CHANGED")
var ErrNotFound = errors.New("ANALYSIS_NOT_FOUND")
var ErrReplanState = errors.New("ANALYSIS_REPLAN_NOT_ALLOWED")
var ErrKeyReuse = errors.New("IDEMPOTENCY_KEY_REUSE")
var ErrConflict = orchestration.ErrRevisionConflict
var ErrCapacity = orchestration.ErrAttemptBudget
var ErrCSVShape = orchestration.ErrCSVShape
var ErrServiceCredential = orchestration.ErrServiceCredential
var ErrCSVVocabulary = errors.New("CSV_VOCABULARY_UNVERIFIED")
var ErrCSVClassNotOffered = errors.New("CSV_ROW_CLASS_NOT_OFFERED")
var ErrCSVLocalTerm = errors.New("CSV_LOCAL_TERM_UNAVAILABLE")
var ErrCSVClassReason = errors.New("CSV_ROW_CLASS_REASON_INVALID")
var ErrCSVClassRepeated = errors.New("CSV_ROW_CLASS_SEARCH_REPEATED")
var ErrAttemptStopped = errors.New("ANALYSIS_ATTEMPT_STOPPED_WITHOUT_DIAGNOSIS")
var ErrPreviewBinding = errors.New("ANALYSIS_PREVIEW_NOT_ACTIVE")
var ErrSemanticBinding = errors.New("ANALYSIS_SEMANTIC_BINDING_INVALID")
var ErrSemanticCost = errors.New("ANALYSIS_SEMANTIC_COST_ENVELOPE_INVALID")
var ErrOnboardingBinding = errors.New("ANALYSIS_ONBOARDING_TOOL_NOT_ACTIVE")
var ErrUnavailable = orchestration.ErrCapabilityInactive
var ErrFenced = errors.New("ANALYSIS_STALE_EXECUTION")

type Scope struct{ Service, Principal, Tenant string }

func IdentityScope(i orchestration.Identity) Scope {
	return Scope{i.ServicePrincipalID, i.PrincipalID, i.TenantID}
}
func (s Scope) Valid() bool { return s.Service != "" && s.Principal != "" && s.Tenant != "" }

type Profile struct {
	AssetID     string `json:"assetId,omitempty"`
	ProfileID   string `json:"profileId"`
	Version     int    `json:"profileVersion"`
	SchemaHash  string `json:"schemaHash"`
	ColumnCount int    `json:"columnCount"`
	UnitRef     string `json:"unitRef,omitempty"`
}

func (p Profile) Valid() bool {
	b, e := hex.DecodeString(strings.TrimPrefix(p.SchemaHash, "sha256:"))
	validOrigin := uuid.Validate(p.AssetID) == nil
	if strings.HasPrefix(p.UnitRef, "collection:") {
		validOrigin = p.UnitRef == "collection:0" && p.AssetID == ""
	}
	return validOrigin && (p.UnitRef == "" || unitPattern.MatchString(p.UnitRef)) && uuid.Validate(p.ProfileID) == nil && p.Version > 0 && strings.HasPrefix(p.SchemaHash, "sha256:") && e == nil && len(b) == 32 && p.ColumnCount >= 1 && p.ColumnCount <= 1024
}

type Work struct {
	// An advisory name from preview. Only the verified header can select a published lookup.
	PreviewName string          `json:"-"`
	Tool        string          `json:"tool"`
	Arguments   json.RawMessage `json:"arguments"`
	Columns     []int           `json:"columns"`
	// Only status observations have a sequence. Each is useful planned work,
	// never an automatic retry or a way to reset the underlying retry guard.
	Observation int `json:"observation,omitempty"`

	discoveryText string
}
type Task struct {
	DiscoveryText map[int]string `json:"discoveryText,omitempty"`
	Reformulated  bool           `json:"reformulated,omitempty"`
	Compatibility string         `json:"compatibilityReason,omitempty"`
	// Internal plan metadata is omitted from legacy task projections.
	AwaitParent bool             `json:"awaitParent,omitempty"`
	Epoch       string           `json:"policyEpoch,omitempty"`
	OwnerIntent string           `json:"ownerIntent,omitempty"`
	Groups      map[string][]int `json:"intentOrdinals,omitempty"`
	OwnerKey    string           `json:"ownerKey,omitempty"`
	Visibility  string           `json:"visibilityDigest,omitempty"`
	ID          string           `json:"taskId"`
	Work
	// Set only on a plan page. An empty projection marks a missing predecessor.
	Predecessor *TaskResume `json:"-"`
	// Set only on a successful step to construct its continuation.
	Successor            *TaskResume `json:"-"`
	SuccessorUnavailable bool        `json:"-"`

	State          string          `json:"state"`
	Code           string          `json:"code,omitempty"`
	PolicyVersion  *int64          `json:"policyVersion,omitempty"`
	Attempts       int             `json:"attempts"`
	Calls          int64           `json:"calls"`
	ResultBytes    int64           `json:"resultBytes"`
	CallTimeMS     int64           `json:"callTimeMs"`
	Waits          int64           `json:"windowWaits"`
	Dimension      string          `json:"dimension,omitempty"`
	MaxBytes       int64           `json:"maxBytes"`
	MaxTimeMS      int64           `json:"maxTimeMs"`
	MaxObjects     int64           `json:"maxObjects"`
	Result         json.RawMessage `json:"result,omitempty"`
	AttemptID      string          `json:"attemptId,omitempty"`
	NotBefore      time.Time       `json:"notBefore,omitempty"`
	FirstAttemptAt time.Time       `json:"firstAttemptAt,omitempty"`
	CompletedAt    time.Time       `json:"completedAt,omitempty"`
	LeaseUntil     time.Time       `json:"leaseUntil,omitempty"`
	Fence          string          `json:"-"`
}
type Budget struct {
	PlannedCalls         int64 `json:"plannedCalls"`
	MaxUsefulCallTimeMS  int64 `json:"maxUsefulCallTimeMs"`
	MaxUsefulResultBytes int64 `json:"maxUsefulResultBytes"`
	Calls                int64 `json:"observedCalls"`
	CallTimeMS           int64 `json:"observedCallTimeMs"`
	ResultBytes          int64 `json:"observedResultBytes"`
	Completed            int   `json:"completedTasks"`
	Waiting              int   `json:"waitingTasks"`
	Held                 int   `json:"heldTasks"`
}

// TaskResume projects the next eligible time of a related task.
type TaskResume struct {
	ID        string    `json:"taskId"`
	State     string    `json:"state"`
	NotBefore time.Time `json:"notBefore"`
}

type View struct {
	Epoch         string  `json:"-"`
	StopReason    string  `json:"-"`
	Visibility    string  `json:"-"`
	Seed          string  `json:"-"`
	Compatibility string  `json:"compatibilityReason,omitempty"`
	ID            string  `json:"analysisId"`
	Revision      int64   `json:"revision"`
	Profile       Profile `json:"profile"`
	Budget        Budget  `json:"budget"`
	Tasks         []Task  `json:"tasks"`
	Offset        int     `json:"offset"`
	HasMore       bool    `json:"hasMore"`
	// Per-column evidence collection, never a semantic correctness decision.
	CoveredColumns  int `json:"columnsWithPlannedWork"`
	EvidenceColumns int `json:"columnsWithCompletedPlannedWork"`
}

func (v View) MarshalJSON() ([]byte, error) {
	type plainView View
	type scopedView struct {
		plainView
		RevisionScope string `json:"revisionScope"`
	}
	scoped := scopedView{plainView(v), "ANALYSIS"}
	// The store omits task arguments and owner keys from views. Keep the
	// legacy arguments:null field when serializing those projected tasks.
	if !slices.ContainsFunc(v.Tasks, func(t Task) bool { return t.Predecessor != nil }) {
		return json.Marshal(scoped)
	}
	type pageTask struct {
		Task
		Predecessor *TaskResume `json:"predecessor,omitempty"`
	}
	tasks := make([]pageTask, len(v.Tasks))
	for n, task := range v.Tasks {
		tasks[n] = pageTask{Task: task, Predecessor: task.Predecessor}
	}
	return json.Marshal(struct {
		scopedView
		Tasks []pageTask `json:"tasks"`
	}{scoped, tasks})
}

type Plan struct {
	MaxColumnReformulations   int
	Epoch, Visibility, Seed   string
	CommandKey, CommandDigest string
	Replan                    bool
	// Headers are owner-verified in ordinal order, only during initial planning.
	Headers          []string
	Onboarding       bool
	ID               string
	Scope            Scope
	Profile          Profile
	Manifest         string
	ExpectedRevision int64
	Tasks            []Task
}
type Finish struct {
	Observation            orchestration.OwnerObservation
	PolicyVersion          *int64
	Children               []Task
	StopScope              bool
	State, Code, AttemptID string
	Body                   json.RawMessage
	Calls, ElapsedMS       int64
	NotBefore              time.Time
	WindowWait             bool
	Dimension              string
}
type ScopeStopStore interface {
	StopPublished(context.Context, Scope, string, string, string) error
}

type Store interface {
	AnalysisProfile(context.Context, Scope, string, string) (Profile, error)
	PlanAnalysis(context.Context, Plan) (View, error)
	ReadAnalysis(context.Context, Scope, string, string, int, int) (View, error)
	ReadAnalysisTask(context.Context, Scope, string, string, string) (Task, error)
	ClaimAnalysisTask(context.Context, Scope, string, string, string) (Task, error)
	FinishAnalysisTask(context.Context, Scope, string, string, string, Finish) (Task, error)
	ReadAnalysisSuccessor(context.Context, Scope, string, string, Task) (*TaskResume, error)
}

func Digest(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func AnalysisID(s Scope, p Profile, epoch ...string) string {
	if p.UnitRef != "" && p.UnitRef != "table:0" {
		key := []any{ProfileVersion, s, "unit", p.ProfileID, p.UnitRef}
		if len(epoch) != 0 && epoch[0] != "" {
			key = append(key, epoch[0])
		}
		return Digest(key)
	}
	if len(epoch) != 0 && epoch[0] != "" {
		return Digest([]any{ProfileVersion, s, p.AssetID, p.ProfileID, epoch[0]})
	}
	// Manifest/conversation/correlation never create a fresh logical analysis.
	return Digest([]any{ProfileVersion, s, p.AssetID, p.ProfileID})
}
func allowed(tool string) bool {
	switch tool {
	case "semantic.search", "semantic.get", "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates":
		return true
	}
	return false
}
func Find(snapshot *manifest.Snapshot, tool string) (manifest.Capability, bool) {
	for _, c := range snapshot.Capabilities {
		if c.ToolName == tool {
			return c, true
		}
	}
	return manifest.Capability{}, false
}
func Build(scope Scope, profile Profile, snapshot *manifest.Snapshot, expected int64, work []Work, epoch ...string) (Plan, error) {
	if !scope.Valid() || !profile.Valid() || expected < 0 || len(work) < 1 || len(work) > MaxPlanBatch {
		return Plan{}, ErrInvalid
	}
	checksum, err := snapshot.Checksum()
	if err != nil {
		return Plan{}, err
	}
	p := Plan{ID: AnalysisID(scope, profile, epoch...), Scope: scope, Profile: profile, Manifest: checksum, ExpectedRevision: expected}
	if len(epoch) != 0 {
		p.Epoch = epoch[0]
	}
	return buildWork(p, snapshot, work)
}

func validateDiscoveryArguments(w Work) error {
	if w.Tool != "semantic.discovery.status" && w.Tool != "semantic.discovery.candidates" {
		return nil
	}
	var fields map[string]json.RawMessage
	var request string
	if len(w.Arguments) > 8192 || json.Unmarshal(w.Arguments, &fields) != nil ||
		json.Unmarshal(fields["requestId"], &request) != nil || len(request) != 36 || uuid.Validate(request) != nil {
		return ErrInvalid
	}
	return nil
}

func buildWork(p Plan, snapshot *manifest.Snapshot, work []Work) (Plan, error) {
	unique := map[string]int{}
	for _, w := range work {
		c, ok := Find(snapshot, w.Tool)
		if !ok || !allowed(w.Tool) || !c.ToolEligible || c.MCPClass != "MCP_TOOL" {
			return Plan{}, ErrInvalid
		}
		if len(w.Arguments) > 8192 || len(w.Columns) < 1 || len(w.Columns) > 1024 {
			return Plan{}, ErrInvalid
		}
		if w.Tool == "semantic.discovery.status" {
			if w.Observation < 1 || w.Observation > 128 {
				return Plan{}, ErrInvalid
			}
		} else if w.Observation != 0 {
			return Plan{}, ErrInvalid
		}
		if err := validateDiscoveryArguments(w); err != nil {
			return Plan{}, err
		}
		var value map[string]any
		if json.Unmarshal(w.Arguments, &value) != nil || value == nil {
			return Plan{}, ErrInvalid
		}
		// An owner idempotency key is generated from the stable analysis/task intent.
		// It cannot be supplied by the analyst or regenerated by a new conversation.
		if w.Tool == "semantic.discovery.request" {
			if _, supplied := value["sampleValues"]; supplied {
				return Plan{}, ErrInvalid
			}
			if _, exists := value["idempotencyKey"]; exists {
				return Plan{}, ErrInvalid
			}
			intent := value
			if p.Epoch != "" {
				intent = maps.Clone(value)
				delete(intent, "analysisId")
			}
			value["idempotencyKey"] = "analysis:" + Digest([]any{p.ID, w.Tool, intent})
		}
		var schema jsonschema.Schema
		if json.Unmarshal(c.InputSchema, &schema) != nil {
			return Plan{}, ErrInvalid
		}
		resolved, e := schema.Resolve(nil)
		if e != nil || resolved.Validate(value) != nil {
			return Plan{}, ErrInvalid
		}
		// The coordinator already owns this analysis. A continuation hint
		// for the MCP client is outside the owner request and task identity.
		delete(value, "analysisId")
		w.Arguments, _ = json.Marshal(value)
		w.Columns = append([]int(nil), w.Columns...)
		sort.Ints(w.Columns)
		columns := w.Columns[:0]
		for _, n := range w.Columns {
			if n < 0 || n >= p.Profile.ColumnCount {
				return Plan{}, ErrInvalid
			}
			if len(columns) == 0 || columns[len(columns)-1] != n {
				columns = append(columns, n)
			}
		}
		w.Columns = columns
		var cap struct {
			Calls   int64 `json:"hardMaxToolCalls"`
			Bytes   int64 `json:"hardMaxResultBytes"`
			MS      int64 `json:"hardMaxElapsedMs"`
			Objects int64 `json:"hardMaxDistinctObjects"`
		}
		if json.Unmarshal(c.BaseCostEnvelope, &cap) != nil || cap.Calls != 1 || cap.Bytes < 1 || cap.Bytes > MaxResultBytes || cap.MS < 1 || cap.MS != c.OwnerTimeout().Milliseconds() || cap.Objects < 0 || cap.Objects > 100 {
			return Plan{}, ErrInvalid
		}
		id := Digest([]any{w.Tool, json.RawMessage(w.Arguments), w.Observation})
		n, found := unique[id]
		if found {
			p.Tasks[n].Columns = Union(p.Tasks[n].Columns, w.Columns)
		} else {
			n = len(p.Tasks)
			unique[id] = n
			p.Tasks = append(p.Tasks, Task{ID: id, Work: w, State: "READY", MaxBytes: cap.Bytes, MaxTimeMS: cap.MS, MaxObjects: cap.Objects})
		}
		if w.discoveryText != "" {
			task := &p.Tasks[n]
			if task.DiscoveryText == nil {
				task.DiscoveryText = make(map[int]string)
			}
			for _, column := range w.Columns {
				task.DiscoveryText[column] = w.discoveryText
			}
		}
	}
	return p, nil
}
func Union(a, b []int) []int {
	seen := map[int]bool{}
	for _, v := range a {
		seen[v] = true
	}
	for _, v := range b {
		seen[v] = true
	}
	out := make([]int, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Ints(out)
	return out
}
func Calculate(tasks []Task) (Budget, int, int) {
	var b Budget
	columns := map[int]bool{}
	for _, t := range tasks {
		b.PlannedCalls++
		b.MaxUsefulCallTimeMS += t.MaxTimeMS
		b.MaxUsefulResultBytes += t.MaxBytes
		b.Calls += t.Calls
		b.CallTimeMS += t.CallTimeMS
		b.ResultBytes += t.ResultBytes
		switch t.State {
		case "SUCCEEDED":
			b.Completed++
		case "WAITING":
			b.Waiting++
		case "HELD":
			b.Held++
		}
		for _, n := range t.Columns {
			done, seen := columns[n]
			columns[n] = t.State == "SUCCEEDED" && (!seen || done)
		}
	}
	complete := 0
	for _, v := range columns {
		if v {
			complete++
		}
	}
	return b, len(columns), complete
}
func ValidateID(id string) error {
	b, e := hex.DecodeString(id)
	if e != nil || len(b) != 32 {
		return ErrInvalid
	}
	return nil
}

// heldOperation is supplied by the code, never by a request or an owner.
type heldOperation struct {
	operation string
	error
}

func (e heldOperation) Unwrap() error { return e.error }

const unnamedCode = "ANALYSIS_OPERATION_HELD"

// unnamedFault is a program error that no rule names. It proves nothing about
// an effect already sent, and it ends no work: the next attempt decides.
type unnamedFault struct{ error }

func (e unnamedFault) Unwrap() error   { return e.error }
func (unnamedFault) SafeToRetry() bool { return false }

// passing keeps every diagnosis that has a rule and every answer of an owner.
// What is left is logged and waits like a missing service, within the budget
// and the mandate.
func passing(seen orchestration.Result, err error) error {
	o := seen.Observation
	if seen.Decision.Valid() || !o.At.IsZero() && (o.Status == 0 || o.Status >= 300) || o.At.IsZero() && o.Status != 0 {
		return err
	}
	if err == nil || orchestration.DecisionFromError(err).Valid() || diagnosis(err) != "" {
		return err
	}
	if found, _ := orchestration.StoreFault(err); found {
		return err
	}
	for _, ruled := range []error{orchestration.ErrIdempotencyOutcomeUnknown, orchestration.ErrIdempotencyConflict, orchestration.ErrResultLimit, orchestration.ErrAttemptNotFound,
		orchestration.ErrAttemptBudget, orchestration.ErrReceiptRequired, orchestration.ErrPolicyUnavailable, ErrObservationInterval, errTermsChanged, errCSVPredecessorPending, errCSVPublicationGone} {
		if errors.Is(err, ruled) {
			return err
		}
	}
	var window *orchestration.WindowBudgetExhaustedError
	var authority *orchestration.AuthorityUnavailable
	if errors.As(err, &window) || errors.As(err, &authority) {
		return err
	}
	operationHeld(err)
	return unnamedFault{err}
}

func operationHeld(err error) string {
	op := "analysis"
	var at heldOperation
	if errors.As(err, &at) {
		op, err = at.operation, at.error
	}
	kind := fmt.Sprintf("%T", err)
	for _, sentinel := range []error{context.Canceled, context.DeadlineExceeded, orchestration.ErrIdempotencyOutcomeUnknown, orchestration.ErrIdempotencyConflict, orchestration.ErrResultLimit, errTermsChanged} {
		if errors.Is(err, sentinel) {
			kind = sentinel.Error()
			break
		}
	}
	attrs := []any{"operation", op, "errorType", kind}
	if d := orchestration.DecisionFromError(err); d.Valid() {
		code := d.Code()
		if !rowReasonCode.MatchString(code) {
			code = string(d.Action())
		}
		attrs = append(attrs, "decisionOperation", d.Operation(), "decisionCode", code, "decisionAction", d.Action())
	}
	slog.Warn(unnamedCode, attrs...)
	return unnamedCode
}

func SafeError(err error) string {
	if err == nil {
		return ""
	}
	if code := diagnosis(err); code != "" {
		return code
	}
	if found, _ := orchestration.StoreFault(err); found {
		var state interface{ SQLState() string }
		attrs := []any{"errorType", fmt.Sprintf("%T", err)}
		if errors.As(err, &state) {
			attrs = append(attrs, "sqlState", state.SQLState())
		}
		slog.Warn(orchestration.StoreUnavailable, attrs...)
		return orchestration.StoreUnavailable
	}
	return operationHeld(err)
}

// diagnosis is empty for an error that no rule names.
func diagnosis(err error) string {
	var denial *orchestration.AuthorizationDeniedError
	if errors.As(err, &denial) && denial.Owner && orchestration.OwnerDenial(denial.ReasonCode) {
		return denial.ReasonCode
	}
	var key *CSVKeyPropertyError
	if errors.As(err, &key) {
		return key.Error()
	}
	var rejected rowRejection
	if errors.As(err, &rejected) && rowReasonCode.MatchString(rejected.code) {
		return rejected.code
	}
	var unit UnitError
	if errors.As(err, &unit) && OwnerUnitError(string(unit)) != nil {
		return string(unit)
	}
	// D-155 (voce 111): an owner that asks to wait is a temporary
	// unavailability, even when its error unwraps to a stable diagnosis.
	if d := orchestration.DecisionFromError(err); d.Valid() && d.Action() == orchestration.Wait {
		if code := d.Code(); rowReasonCode.MatchString(code) {
			return code
		}
		return ""
	}
	for _, e := range []error{ErrLocalKeyInvalid, ErrLocalKeyUsage, ErrRecordPropertyRequired, ErrRowNumberMixed, ErrRowNumberUsage, ErrServiceCredential, ErrCSVShape, ErrCSVVocabulary, ErrCSVClassNotOffered, ErrCSVClassReason, ErrCSVClassRepeated, ErrCSVLocalTerm, ErrCSVKeyExcluded, ErrCSVPropertyRepeated, ErrCSVPropertyType, ErrCSVPropertyRule, ErrCSVPropertyAccess, ErrCSVNodeKey, ErrCSVRowKey, ErrCSVNodeEvidence, ErrInvalid, ErrScope, ErrEpochChanged, ErrNotFound, ErrReplanState, ErrReformulationTermTooLong, ErrReformulationExhausted, ErrKeyReuse, ErrPolicyUnchanged, ErrConflict, ErrCapacity, orchestration.ErrOwnerReadRejected, ErrAttemptStopped, ErrPreviewBinding, ErrSemanticBinding, ErrSemanticCost, ErrOnboardingBinding, ErrUnavailable, ErrFenced, orchestration.ErrUnauthorized} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	for _, known := range []error{ErrProfile, ErrCursor, ErrExpired, ErrTableAssessmentExpired, ErrTableAssessBindingStale, ErrTableAdoptionReceiptRequired, ErrTableMappingUnsupported, orchestration.ErrTransportPermanent, orchestration.ErrRecoveryRoute, ErrCSVDuplicate} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	return ""
}
func (p Profile) String() string {
	return fmt.Sprintf("%s:%s:%d:%s:%d", p.AssetID, p.ProfileID, p.Version, p.SchemaHash, p.ColumnCount)
}
