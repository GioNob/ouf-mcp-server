package orchestration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// RowOperation selects a private transport route. It never comes from
// public source.api tool arguments or leaves MCP in the request envelope.
type RowOperation uint8

const (
	RowProject RowOperation = iota + 1
	RowRead
	RowPropose
	RowReconcile
	RowPin
	RowSource
	RowDestinations
	RowDestinationSelection
)

func (op RowOperation) DestinationRead() bool {
	return op == RowDestinations || op == RowDestinationSelection
}

// The owner deduplicates commandKey. A fresh admission key is allowed only
// after a typed transient refusal or an authorized negative receipt lookup.
type SourceAPIIntent struct {
	CodelistAbstention []byte
	Arguments          json.RawMessage
	AdmissionKey       string
	Deadline           time.Time
	NotBefore          time.Time
	Generation         int
	HasAttempt         bool
	Recoverable        bool
	Refused            bool // The owner answered this generation with a definitive refusal.
}

var ErrSourceAPIBudget = errors.New("source API command recovery budget exhausted")

type SourceAPIIntents interface {
	SourceAPIDispatchReturned(context.Context, uuid.UUID) error
	SourceAPIIntent(ctx context.Context, identity Identity, key string, arguments json.RawMessage) (SourceAPIIntent, error)
	AdvanceSourceAPI(ctx context.Context, identity Identity, key, admissionKey string, notBefore time.Time) error
}

// A broken intermediary may have forwarded prepare before losing its response.
// Typed owner refusals have a known outcome, even with a 5xx status.
func sourceAPIReceiptUncertain(response GatewayResponse) bool {
	if response.CredentialWait {
		return false
	}
	if response.Problem != nil && response.Problem.exchange && response.Status != 429 && SourceAPITransient(response.Problem) {
		return true
	}
	if !ExchangeTransient(response.Status, nil) {
		return false
	}
	if response.Problem == nil {
		return true
	}
	return !typedSourceAPIProblem(response.Problem.Code)
}

func typedSourceAPIProblem(code string) bool {
	switch code {
	case "SOURCE_CURSOR_EXPIRED", "SOURCE_CREDENTIAL_REJECTED", "SOURCE_RESPONSE_TOO_LARGE",
		"SOURCE_API_QUOTA_EXCEEDED", "SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED", "POSITION_LOST",
		"SOURCE_API_ENDPOINT_INVALID", "SOURCE_API_PRACTICE_NOT_FOUND", "SOURCE_API_VERSION_CONFLICT", "SOURCE_API_SELECTION_INVALID",
		"SOURCE_RESPONSE_INVALID", "SOURCE_REQUEST_REJECTED", "SOURCE_BINDING_NOT_ALLOWED",
		"SOURCE_ADMISSION_DENIED", "SOURCE_REQUEST_INVALID", "SOURCE_RATE_LIMITED", "SOURCE_UNAVAILABLE",
		"OWNER_AUTHORIZATION_DENIED", "NO_APPLICABLE_GRANT", "ONB_API_SOURCE_UNAVAILABLE",
		"ONB_API_BINDING_NOT_FOUND", "ONB_API_COLLECTION_NOT_FOUND", "ONB_API_SOURCE_NOT_FOUND", "ONB_API_COMMAND_NOT_FOUND",
		"ONB_API_SCHEMA_UNREADABLE", "ONB_API_SCHEMA_UNSTABLE", "ONB_API_PLAINTEXT_FORBIDDEN", "ONB_COMMAND_KEY_CONFLICT",
		"ONB_API_KEY_UNSUPPORTED", "ONB_API_FIELD_TYPE_UNSUPPORTED", "ONB_API_MODE_NOT_OFFERED", "ONB_API_LATENESS_UNDECLARED",
		"ONB_API_BOOTSTRAP_INCOMPLETE", "ONB_API_DELETIONS_UNREACHABLE", "ONB_API_RECONCILE_UNAVAILABLE",
		"ONB_API_GUARANTEE_UNDECLARED", "ONB_API_RETENTION_TOO_SHORT", "ONB_API_EXTRACTION_INVALID",
		"ONB_UNIT_ALREADY_BOUND", "ONB_UNIT_REJECTED", "ONB_UNIT_SCHEMA_CHANGED", "ONB_UNIT_PROFILE_CHANGED",
		"ONB_PROFILE_UNIT_NOT_FOUND", "ONB_UNIT_PROFILE_OUTDATED", "ONB_FILE_PROFILE_NOT_FOUND",
		"ONB_API_SOURCE_CREDENTIAL_REJECTED", "ONB_API_SOURCE_ID_UNAVAILABLE", "ONB_API_SCOPE_UNPROVEN",
		"ONB_API_FETCH_UNCONFIGURED", "ONB_API_FETCH_LIMITS_INVALID", "ONB_API_DEFAULT_OWNER_REQUIRED",
		"ONB_API_WORKLOAD_TOKEN_INVALID", "ONB_API_WORKLOAD_TOKEN_UNAVAILABLE", "ONB_API_PAGE_INVALID",
		"ONB_API_SERIALIZATION", "ONB_API_SNAPSHOT_UNREADABLE", "ONB_API_UNIT_IMMUTABLE", "ONB_API_BUNDLE_INVALID",
		"ONB_PROFILE_PAGE_INVALID", "ONB_SOURCE_API_RECEIPT_INVALID":
		return true
	}
	return false
}

func sourceAPIConversationCommand(capability string) bool {
	switch capability {
	case "ouf.source.api.registration.prepare", "ouf.source.api.collections.select", "ouf.source.api.cadence.set":
		return true
	}
	return false
}

func SafeSourceAPIProblem(code string) string {
	if typedSourceAPIProblem(code) {
		return code
	}
	return "OWNER_REQUEST_FAILED"
}

func SourceAPITransient(p *Problem) bool {
	if p == nil {
		return false
	}
	if p.exchange {
		return ExchangeTransient(p.Status, nil)
	}
	switch p.Code {
	case "SOURCE_UNAVAILABLE", "ONB_API_SOURCE_UNAVAILABLE", "SOURCE_RATE_LIMITED":
		return p.Status == 429 || p.Status == 503
	}
	return !typedSourceAPIProblem(p.Code) && ExchangeTransient(p.Status, nil)
}

func IsSourceAPIRead(capability string) bool {
	switch capability {
	case "ouf.source.api.read", "ouf.source.api.bindings.read", "ouf.source.api.collections.read", "ouf.ingestion.delta.read", "ouf.onboarding.schema-notices.read":
		return true
	}
	return false
}

// Page size is a response bound. The selector and page position identify
// the logical read across both public calls and internal profile reads.
func sourceAPIReadKey(arguments json.RawMessage) (string, error) {
	var args map[string]any
	if err := json.Unmarshal(arguments, &args); err != nil {
		return "", err
	}
	delete(args, "limit")
	if args["offset"] == float64(0) {
		delete(args, "offset")
	}
	canonical, err := json.Marshal(args)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(canonical)
	return hex.EncodeToString(hash[:]), nil
}

type SourceAPIReadBudget struct {
	Attempts            int
	Deadline, NotBefore time.Time
	Exhausted           bool
	Code                string
}

func (*SourceAPIReadBudget) Error() string { return "source API read paused" }

// Schedule once, when processing the owner response. Polls observe these
// timestamps without resampling jitter or extending the deadline.
func (b *SourceAPIReadBudget) Schedule(now time.Time, timeout time.Duration, p *Problem, raw []byte) {
	b.Code = p.Code
	if !typedSourceAPIProblem(b.Code) {
		b.Code = "SOURCE_UNAVAILABLE"
		if p.Status == 429 {
			b.Code = "SOURCE_RATE_LIMITED"
		}
	}
	var timing struct {
		RetryAfter *int
		Deadline   *time.Time
		Retryable  *bool
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) != 0 && raw[0] == '{' && json.Valid(raw) {
		if json.Unmarshal(raw, &timing) != nil {
			b.Exhausted = true
			return
		}
	} else if len(raw) != 0 && typedSourceAPIProblem(p.Code) {
		b.Exhausted = true
		return
	}
	base := [...]int{5, 15, 60, 300, 900}
	seconds := base[min(max(b.Attempts, 1), len(base))-1]
	delay := max(PollIntervalSeconds, min(900, seconds+rand.IntN(seconds/5+1)))
	if (AttemptEvent{Number: b.Attempts, Limit: 128, Deadline: b.Deadline, Timeout: timeout}).Slow(now) {
		delay = 900
	}
	if timing.RetryAfter != nil {
		if *timing.RetryAfter < 0 {
			b.Exhausted = true
			return
		}
		delay = max(delay, *timing.RetryAfter)
	}
	if p.RetryAfter != "" {
		n, err := strconv.Atoi(p.RetryAfter)
		if err == nil && n >= 0 {
			delay = max(delay, n)
		} else if at, err := http.ParseTime(p.RetryAfter); err == nil {
			delay = max(delay, int((at.Sub(now)+time.Second-1)/time.Second))
		} // A malformed delay says nothing: keep our own pace.
	}
	b.NotBefore = now.Add(time.Duration(min(delay, int((1<<63-1)/time.Second))) * time.Second)
	b.Exhausted = timing.Retryable != nil && !*timing.Retryable || timing.Deadline != nil && !b.NotBefore.Add(timeout).Before(*timing.Deadline)
	// The stored escalation clock never moves. Give this signed read enough
	// time to observe the checkpoint after a long Retry-After.
	if !b.NotBefore.Add(timeout).Before(b.Deadline) {
		b.Deadline = b.NotBefore.Add(24 * time.Hour)
	}
	if timing.Deadline != nil && timing.Deadline.Before(b.Deadline) {
		b.Deadline = *timing.Deadline
	}
}
