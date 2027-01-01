package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/GioNob/ouf-mcp-server/internal/reprocessing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"math/rand/v2"
)

var ErrIdempotencyConflict = orchestration.ErrIdempotencyConflict
var ErrBudgetExhausted = errors.New("orchestration budget exhausted")
var ErrIdempotencyOutcomeUnknown = orchestration.ErrIdempotencyOutcomeUnknown
var ErrGroupLocked = errors.New("equivalence group locked by uncertain attempt")

type Store struct {
	pool        *pgxpool.Pool
	statusTasks statusTaskCache
	refusals    refusalLog
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	store, err := NewStore(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err = store.pool.Ping(checkCtx); err != nil {
		store.Close()
		return nil, err
	}
	return store, nil
}

// NewStore validates local settings without requiring a live database.
func NewStore(ctx context.Context, databaseURL string) (*Store, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	config.MaxConns = 5
	config.MaxConnIdleTime = 5 * time.Minute
	config.MaxConnLifetime = 30 * time.Minute
	config.ConnConfig.ConnectTimeout = 500 * time.Millisecond
	// Short queries only: compiling one can take seconds, running it takes milliseconds.
	config.ConnConfig.RuntimeParams["jit"] = "off"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}
func (s *Store) Close()              { s.pool.Close() }
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Ready accepts only a schema with every migration embedded in this binary.
func (s *Store) Ready(ctx context.Context) error {
	migrations, err := embeddedMigrations()
	if err != nil {
		return err
	}
	versions := make([]int32, len(migrations))
	for i, m := range migrations {
		versions[i] = int32(m.version)
	}
	// Every query of this binary may use every migration it carries, whatever
	// is switched on. A newer schema, left by a successor, is still ready.
	var missing int
	if err := s.pool.QueryRow(ctx, `select coalesce(min(wanted),0) from unnest($1::int[]) wanted
		where not exists(select 1 from ouf_mcp.schema_migration where version=wanted)`, versions).Scan(&missing); err != nil {
		return err
	}
	if missing != 0 {
		return fmt.Errorf("database migration %03d is required", missing)
	}
	return nil
}

func (s *Store) EnsureManifest(ctx context.Context, checksum, version, schemaVersion string, payload []byte) error {
	if fmt.Sprintf("%x", sha256.Sum256(payload)) != checksum {
		return fmt.Errorf("manifest checksum does not match payload")
	}
	command, err := s.pool.Exec(ctx, `insert into ouf_mcp.manifest_snapshot(manifest_checksum,manifest_version,schema_version,payload) values($1,$2,$3,$4::jsonb) on conflict(manifest_checksum) do nothing`, checksum, version, schemaVersion, string(payload))
	if err != nil {
		return err
	}
	if command.RowsAffected() == 1 {
		return nil
	}
	var existingVersion, existingSchema string
	if err = s.pool.QueryRow(ctx, "select manifest_version,schema_version from ouf_mcp.manifest_snapshot where manifest_checksum=$1", checksum).Scan(&existingVersion, &existingSchema); err != nil {
		return err
	}
	if existingVersion != version || existingSchema != schemaVersion {
		return fmt.Errorf("manifest checksum collision")
	}
	return nil
}

type Session struct {
	ID                                                                           uuid.UUID
	ConversationRef, ServicePrincipalID, PrincipalID, TenantID, ManifestChecksum string
	ExpiresAt                                                                    time.Time
}

func (s *Store) CreateSession(ctx context.Context, in Session) (Session, error) {
	if in.ID == uuid.Nil {
		in.ID = uuid.New()
	}
	err := s.pool.QueryRow(ctx, `insert into ouf_mcp.application_session(application_session_id,application_conversation_ref,service_principal_id,principal_id,tenant_id,created_manifest_checksum,expires_at) values($1,nullif($2,''),$3,$4,$5,$6,$7) returning expires_at`, in.ID, in.ConversationRef, in.ServicePrincipalID, in.PrincipalID, in.TenantID, in.ManifestChecksum, in.ExpiresAt).Scan(&in.ExpiresAt)
	return in, err
}

type Admission struct {
	AttemptID                                                                                                                             uuid.UUID
	SessionID                                                                                                                             *uuid.UUID
	ServicePrincipalID, PrincipalID, TenantID, CapabilityID, OperationClass, ManifestChecksum, IdempotencyKey, RequestHash, CorrelationID string
}
type Attempt struct {
	ID                                uuid.UUID
	State, DispatchState, RequestHash string
	LockVersion                       int64
}

func (s *Store) Admit(ctx context.Context, in Admission) (Attempt, error) {
	if in.AttemptID == uuid.Nil {
		in.AttemptID = uuid.New()
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Attempt{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var out Attempt
	err = tx.QueryRow(ctx, `insert into ouf_mcp.tool_attempt(attempt_id,application_session_id,service_principal_id,principal_id,tenant_id,capability_id,operation_class,manifest_checksum,idempotency_key,request_hash,correlation_id,state,dispatch_state) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'ADMITTED','NOT_DISPATCHED') on conflict(service_principal_id,principal_id,tenant_id,capability_id,operation_class,idempotency_key) do nothing returning attempt_id,state,dispatch_state,request_hash,lock_version`, in.AttemptID, in.SessionID, in.ServicePrincipalID, in.PrincipalID, in.TenantID, in.CapabilityID, in.OperationClass, in.ManifestChecksum, in.IdempotencyKey, in.RequestHash, in.CorrelationID).Scan(&out.ID, &out.State, &out.DispatchState, &out.RequestHash, &out.LockVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `select attempt_id,state,dispatch_state,request_hash,lock_version from ouf_mcp.tool_attempt where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and capability_id=$4 and operation_class=$5 and idempotency_key=$6 for update`, in.ServicePrincipalID, in.PrincipalID, in.TenantID, in.CapabilityID, in.OperationClass, in.IdempotencyKey).Scan(&out.ID, &out.State, &out.DispatchState, &out.RequestHash, &out.LockVersion)
		if err == nil && out.RequestHash != in.RequestHash {
			return Attempt{}, ErrIdempotencyConflict
		}
	}
	if err != nil {
		return Attempt{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return Attempt{}, err
	}
	return out, nil
}

// contended turns a confirmed abort into the wait that every caller of an
// admission already knows: nothing was reserved and nothing left MCP.
func contended(err error) *orchestration.WindowBudgetExhaustedError {
	now := time.Now()
	return orchestration.NewWindowBudgetError(err, "ADMISSION_WINDOW_WAIT", "CONCURRENT_ADMISSIONS", now, now.Add(time.Second))
}

// Retry only database-confirmed aborts, never an unknown commit or owner call.
// reserveOnce returns after its rollback; timers hold no transaction or lock.
// The calls of one person share the window row, so a burst needs many turns.
func (s *Store) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	turn, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var aborted error
	for pause := 10 * time.Millisecond; ; pause = min(2*pause, 160*time.Millisecond) {
		decision, err := s.reserveOnce(turn, in)
		var databaseError *pgconn.PgError
		if errors.As(err, &databaseError) && (databaseError.Code == "40001" || databaseError.Code == "40P01") {
			aborted = err
		} else if err == nil || ctx.Err() != nil || turn.Err() == nil {
			return decision, err
		}
		timer := time.NewTimer(pause/2 + time.Duration(rand.Int64N(int64(pause))))
		select {
		case <-turn.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return orchestration.AdmissionDecision{}, ctx.Err()
			}
			if aborted == nil {
				aborted = turn.Err()
			}
			wait := contended(aborted)
			s.logRefusal(ctx, in, time.Now(), wait.WindowEnd, admissionRefusal{
				reason: "CONTENTION", dimension: "CONCURRENT_ADMISSIONS", reserved: -1, consumed: -1, maximum: -1,
			})
			return orchestration.AdmissionDecision{}, wait
		case <-timer.C:
		}
	}
}

func (s *Store) reserveOnce(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if in.Window <= 0 || in.RetryThreshold < 1 || in.Maximum.ToolCalls < 1 {
		return orchestration.AdmissionDecision{}, errors.New("invalid admission policy")
	}
	policyKey, windowMaximum, err := orchestration.AdmissionWindowBudget(in)
	if err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	var now, windowEnd time.Time
	var refusal admissionRefusal
	defer func() {
		_ = tx.Rollback(ctx)
		// Record once, before callers project this refusal into a saved wait.
		if refusal.reason != "" {
			s.logRefusal(ctx, in, now, windowEnd, refusal)
		}
	}()
	if in.CapabilityID == "ouf.source.api.prepare" {
		var current bool
		err := tx.QueryRow(ctx, `select not_before<=clock_timestamp()
			from ouf_mcp.source_api_intent where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
			and admission_key=$4 for update`, in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID,
			in.IdempotencyKey).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && !current {
			return orchestration.AdmissionDecision{}, orchestration.ErrSourceAPIBudget
		}
		if err != nil {
			return orchestration.AdmissionDecision{}, err
		}
	}
	var retryDue time.Time
	var existingID uuid.UUID
	var existingHash string
	err = tx.QueryRow(ctx, `select attempt_id,request_hash from ouf_mcp.idempotency_claim where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and owner=$4 and capability_id=$5 and operation_class=$6 and idempotency_key=$7 for update`, in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, in.Owner, in.CapabilityID, in.OperationClass, in.IdempotencyKey).Scan(&existingID, &existingHash)
	if errors.Is(err, pgx.ErrNoRows) && in.CapabilityID == "ouf.semantic.discovery" && in.OperationClass == "COMMAND" && !in.BatchDiscovery {
		existingID, existingHash, err = existingDiscoveryClaim(ctx, tx, in)
	}
	if err == nil {
		if existingHash != in.RequestHash {
			return orchestration.AdmissionDecision{}, ErrIdempotencyConflict
		}
		var state, outcomeCode string
		var resultID *uuid.UUID
		var obs orchestration.OwnerObservation
		var abstention, csvRefusal []byte
		var due *time.Time
		var admittedAt time.Time
		if err = tx.QueryRow(ctx, `select state,replay_result_id,coalesce(outcome_code,''),owner_due,
			case when state='FAILED' and dispatch_state='NOT_DISPATCHED' then 'NOT_DISPATCHED' else owner_due_reason end,owner_code,owner_status,admitted_at,codelist_abstention,csv_refusal
			from ouf_mcp.tool_attempt where attempt_id=$1`, existingID).Scan(&state, &resultID, &outcomeCode, &due, &obs.Reason, &obs.Code, &obs.Status, &admittedAt, &abstention, &csvRefusal); err != nil {
			return orchestration.AdmissionDecision{}, err
		}
		if in.CapabilityID == "ouf.managed-source.onboarding.create" || in.CapabilityID == "ouf.semantic.discovery.assess" || in.CapabilityID == "ouf.semantic.discovery.adopt" {
			obs.At = admittedAt
		}
		if due != nil {
			obs.Due = *due
		}
		if state == "UNKNOWN" || state == "UNRESOLVED" {
			// Keep a proven legacy alias even when the outcome is uncertain.
			if err := tx.Commit(ctx); err != nil {
				return orchestration.AdmissionDecision{}, err
			}
			return orchestration.AdmissionDecision{AttemptState: state, AttemptID: existingID, Observation: obs}, ErrIdempotencyOutcomeUnknown
		}
		if in.Reprocessing != nil {
			return s.reserveSemanticReprocessing(ctx, tx, in, existingID)
		}
		if state == "FAILED" && outcomeCode == orchestration.RetryNotExecuted && obs.Reason == "NOT_DISPATCHED" && !in.LookupOnly {
			// Keep the charged attempt. Rebind the locked claim only if the
			// new attempt passes all ordinary window and retry checks.
			retryDue = obs.Due
		} else {
			replay := orchestration.AdmissionDecision{CSVRefusal: csvRefusal, CodelistAbstention: abstention, Observation: obs, AttemptID: existingID, Replay: true, AttemptState: state, ResultID: resultID}
			// A predecessor could save the successful command while its column
			// was still blocked on the empty page. The matching request hash
			// above proves the replay carries the original mapping fields.
			if state == "SUCCEEDED" && in.ColumnDecision != nil {
				if err := finishColumnDecision(ctx, tx, existingID, *in.ColumnDecision); err != nil {
					return orchestration.AdmissionDecision{}, err
				}
			}
			if in.CapabilityID == "ouf.semantic.discovery.adopt" && state == "FAILED" && orchestration.RecordedAdoptionRefusal(outcomeCode) != "" {
				replay.AdoptionRefusalCode = outcomeCode
			}
			return replay, tx.Commit(ctx)
		}
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return orchestration.AdmissionDecision{}, err
	}
	if in.LookupOnly {
		return orchestration.AdmissionDecision{}, orchestration.ErrAttemptNotFound
	}
	if in.Reprocessing != nil {
		return orchestration.AdmissionDecision{}, reprocessing.ErrPermit
	}
	if err = tx.QueryRow(ctx, "select transaction_timestamp()").Scan(&now); err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	if now.Before(retryDue) {
		windowEnd = retryDue
		refusal = admissionRefusal{reason: "RETRY_DUE", dimension: "TOOL_CALLS", reserved: -1, consumed: -1, maximum: windowMaximum.ToolCalls}
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(ErrBudgetExhausted, "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "TOOL_CALLS", now, retryDue)
	}
	if selector, legacySelector, request := analysis.PublicObservation(ctx); selector != "" && in.OperationClass == "READ" &&
		(in.CapabilityID == "ouf.semantic.discovery.status" || in.CapabilityID == "ouf.semantic.discovery.candidates") {
		saved, err := readDiscoveryObservation(ctx, tx, analysis.IdentityScope(in.Identity), selector, legacySelector, request)
		if err != nil {
			return orchestration.AdmissionDecision{}, errors.New("OWNER_CLOCK_UNAVAILABLE")
		}
		if saved.Due.After(now) {
			return orchestration.AdmissionDecision{Observation: saved}, analysis.ErrObservationInterval
		}
	}
	if in.AttemptID == uuid.Nil {
		in.AttemptID = uuid.New()
	}
	var readBudget *orchestration.SourceAPIReadBudget
	if orchestration.IsSourceAPIRead(in.CapabilityID) {
		readBudget, err = reserveSourceAPIRead(ctx, tx, in)
		if err != nil {
			var paused *orchestration.SourceAPIReadBudget
			if errors.As(err, &paused) && paused.Exhausted {
				// Only the durable stop was written. No attempt or cost was reserved.
				if commitErr := tx.Commit(ctx); commitErr != nil {
					return orchestration.AdmissionDecision{}, commitErr
				}
			}
			return orchestration.AdmissionDecision{}, err
		}
	}
	windowStart := now.Truncate(in.Window)
	windowEnd = windowStart.Add(in.Window)
	windowID := uuid.New()
	// The upsert locks the window and returns the counters used for admission.
	var reservedCalls, consumedCalls, reservedBytes, consumedBytes, reservedObjects, consumedObjects int64
	err = tx.QueryRow(ctx, `insert into ouf_mcp.budget_window(budget_window_id,service_principal_id,principal_id,tenant_id,policy_ref,window_start,window_end)
		values($1,$2,$3,$4,$5,$6,$7) on conflict(service_principal_id,principal_id,tenant_id,policy_ref,window_start)
		do update set policy_ref=excluded.policy_ref
		returning budget_window_id,reserved_tool_calls,consumed_tool_calls,reserved_result_bytes,consumed_result_bytes,reserved_distinct_objects,consumed_distinct_objects`,
		windowID, in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, policyKey, windowStart, windowEnd).
		Scan(&windowID, &reservedCalls, &consumedCalls, &reservedBytes, &consumedBytes, &reservedObjects, &consumedObjects)
	if err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	var objectBudgetExceeded bool
	var objectDebt int64
	if in.Maximum.DistinctObjects > 0 {
		if err := tx.QueryRow(ctx, `select coalesce(sum(debt_amount),0) from ouf_mcp.budget_object_debt where budget_window_id=$1 and debt_state='ACTIVE'`, windowID).Scan(&objectDebt); err != nil {
			return orchestration.AdmissionDecision{}, err
		}
		objectBudgetExceeded = reservedObjects+consumedObjects+objectDebt+in.Maximum.DistinctObjects > windowMaximum.DistinctObjects
	}
	calls := in.Maximum.ToolCalls
	if in.InternalWaitRead {
		calls = 0
	}
	callBudgetExceeded := calls > 0 && reservedCalls+consumedCalls+calls > windowMaximum.ToolCalls
	byteBudgetExceeded := reservedBytes+consumedBytes+in.Maximum.ResultBytes > windowMaximum.ResultBytes
	if callBudgetExceeded || byteBudgetExceeded || objectBudgetExceeded {
		switch {
		case callBudgetExceeded:
			refusal = admissionRefusal{reason: "WINDOW", dimension: "TOOL_CALLS", reserved: reservedCalls, consumed: consumedCalls, requested: calls, maximum: windowMaximum.ToolCalls}
		case byteBudgetExceeded:
			refusal = admissionRefusal{reason: "WINDOW", dimension: "RESULT_BYTES", reserved: reservedBytes, consumed: consumedBytes, requested: in.Maximum.ResultBytes, maximum: windowMaximum.ResultBytes}
		default:
			refusal = admissionRefusal{reason: "WINDOW", dimension: "DISTINCT_OBJECTS", reserved: reservedObjects, consumed: consumedObjects, requested: in.Maximum.DistinctObjects, maximum: windowMaximum.DistinctObjects, debt: objectDebt}
		}
		code := "ADMISSION_WINDOW_BUDGET_EXHAUSTED"
		if in.BudgetProfile == orchestration.SemanticReadBudgetProfile {
			code = "SEMANTIC_READ_WINDOW_BUDGET_EXHAUSTED"
		}
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(ErrBudgetExhausted, code, refusal.dimension, now, windowEnd)
	}
	groupID := uuid.New()
	var attempts, blocking int
	var blocked bool
	err = tx.QueryRow(ctx, `with retry_group as (
		insert into ouf_mcp.retry_equivalence_group(equivalence_group_id,budget_window_id,capability_id,fingerprint_version,semantic_fingerprint)
		values($1,$2,$3,$4,$5) on conflict(budget_window_id,capability_id,fingerprint_version,semantic_fingerprint)
		do update set semantic_fingerprint=excluded.semantic_fingerprint returning equivalence_group_id
	)
	insert into ouf_mcp.retry_guard(equivalence_group_id,equivalent_attempts)
	select equivalence_group_id,1 from retry_group where true
	on conflict(equivalence_group_id) do update set equivalent_attempts=ouf_mcp.retry_guard.equivalent_attempts+1,updated_at=transaction_timestamp()
	returning equivalence_group_id,equivalent_attempts,blocked,blocking_attempts`,
		groupID, windowID, in.CapabilityID, in.FingerprintVersion, in.SemanticFingerprint).Scan(&groupID, &attempts, &blocked, &blocking)
	if err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	// A source read is fenced by its own logical key and durable wait. The group
	// lock would hold it for the rest of the window after that wait is over.
	if blocking > 0 && in.SourceAPIReadKey == "" {
		// Equivalence is charged on admission, independently of reconciliation.
		refusal = admissionRefusal{reason: "GROUP_LOCKED", dimension: "EQUIVALENT_ATTEMPTS", blocking: blocking,
			consumed: int64(attempts - 1), requested: 1, maximum: int64(in.RetryThreshold - 1)}
		if in.BatchDiscovery ||
			strings.HasPrefix(in.IdempotencyKey, "csv-review:") && (in.CapabilityID == "ouf.semantic.discovery.adopt" || in.CapabilityID == "ouf.semantic.review.prepare" || in.CapabilityID == "ouf.semantic.approval.request") ||
			in.CapabilityID == "ouf.semantic.discovery.assess" && strings.HasPrefix(in.IdempotencyKey, "csv-assess-receipt:") ||
			in.CapabilityID == "ouf.semantic.discovery.adopt" && strings.HasPrefix(in.IdempotencyKey, "csv-adopt-retry:") ||
			in.CapabilityID == "ouf.managed-source.onboarding.create" && strings.HasPrefix(in.IdempotencyKey, "csv-create-receipt:") ||
			in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && strings.HasPrefix(in.IdempotencyKey, "csv-propose:") {
			return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(ErrGroupLocked,
				"ADMISSION_WINDOW_WAIT", "EQUIVALENT_ATTEMPTS", now, windowEnd)
		}
		return orchestration.AdmissionDecision{}, ErrGroupLocked
	}
	if blocked || (!in.StatusRead && attempts >= in.RetryThreshold) {
		// The attempted increment is rolled back. Two equivalent admissions
		// are allowed when the third triggers the guard.
		refusal = admissionRefusal{reason: "RETRY_GUARD", dimension: "EQUIVALENT_ATTEMPTS", consumed: int64(attempts - 1), requested: 1, maximum: int64(in.RetryThreshold - 1)}
		if blocked {
			refusal.reason = "GROUP_BLOCKED"
		}
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", now, windowEnd)
	}
	// Send the ordered writes together while the serializable transaction holds the window lock.
	var writes pgx.Batch
	attemptKey := in.IdempotencyKey
	if existingID != uuid.Nil {
		attemptKey = "refusal-retry:" + in.AttemptID.String()
	}
	writes.Queue(`insert into ouf_mcp.tool_attempt(attempt_id,service_principal_id,principal_id,tenant_id,capability_id,operation_class,manifest_checksum,idempotency_key,request_hash,correlation_id,state,dispatch_state) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'ADMITTED','NOT_DISPATCHED')`, in.AttemptID, in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, in.CapabilityID, in.OperationClass, in.ManifestChecksum, attemptKey, in.RequestHash, in.CorrelationID)
	if existingID != uuid.Nil {
		writes.Queue(`update ouf_mcp.idempotency_claim set attempt_id=$2,lock_version=lock_version+1 where attempt_id=$1`, existingID, in.AttemptID)
	} else {
		writes.Queue(`insert into ouf_mcp.idempotency_claim(service_principal_id,principal_id,tenant_id,owner,capability_id,operation_class,idempotency_key,request_hash,attempt_id,discovery_owner_key,batch_discovery_worker)
		values($1,$2,$3,$4,$5,$6,$7,$8,$9,case when $5='ouf.semantic.discovery' and $6='COMMAND' and not $10::boolean then $7 end,$10)`, in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, in.Owner, in.CapabilityID, in.OperationClass, in.IdempotencyKey, in.RequestHash, in.AttemptID, in.BatchDiscovery)
	}
	writes.Queue(`insert into ouf_mcp.attempt_admission_context values($1,$2,$3,$4,$5,$6,$7,$8,$9)`, in.AttemptID, windowID, groupID, in.Owner, in.Identity.ActorType, in.Identity.AuthenticationContextRef, in.AuthorizationDecisionRef, in.SemanticFingerprint, in.FingerprintVersion)
	writes.Queue(`insert into ouf_mcp.budget_reservation(reservation_id,attempt_id,budget_window_id,reserved_tool_calls,reserved_result_bytes,state,created_at,reserved_distinct_objects_max) values($1,$2,$3,$4,$5,'RESERVED',transaction_timestamp(),$6)`, uuid.New(), in.AttemptID, windowID, calls, in.Maximum.ResultBytes, in.Maximum.DistinctObjects)
	writes.Queue(`update ouf_mcp.budget_window set reserved_tool_calls=reserved_tool_calls+$2,reserved_result_bytes=reserved_result_bytes+$3,reserved_distinct_objects=reserved_distinct_objects+$4 where budget_window_id=$1`, windowID, calls, in.Maximum.ResultBytes, in.Maximum.DistinctObjects)
	if err := tx.SendBatch(ctx, &writes).Close(); err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	return orchestration.AdmissionDecision{AttemptID: in.AttemptID, SourceAPIRead: readBudget}, nil
}

func (s *Store) Reconcile(ctx context.Context, id uuid.UUID, actual orchestration.Cost, outcome orchestration.AttemptOutcome) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var windowID uuid.UUID
	var calls, bytes, objects int64
	var state, capability string
	if err = tx.QueryRow(ctx, `select r.budget_window_id,r.reserved_tool_calls,r.reserved_result_bytes,r.reserved_distinct_objects_max,r.state,a.capability_id
		from ouf_mcp.budget_reservation r join ouf_mcp.tool_attempt a using(attempt_id) where r.attempt_id=$1 for update of r`, id).Scan(&windowID, &calls, &bytes, &objects, &state, &capability); err != nil {
		return err
	}
	sourceAPIRead := orchestration.IsSourceAPIRead(capability)
	if sourceAPIRead && state != "RESERVED" {
		// A worker overtaken by recovery must not publish the body of its old read.
		return orchestration.ErrIdempotencyOutcomeUnknown
	}
	if state == "RECONCILED" {
		return tx.Commit(ctx)
	}
	// Recovery owns the reservation and may have moved objects to debt.
	if state != "RESERVED" {
		return orchestration.ErrIdempotencyOutcomeUnknown
	}
	if obs := outcome.Observation(); obs.Reason != "" {
		var due *time.Time
		if !obs.Due.IsZero() {
			due = &obs.Due
		}
		if err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set owner_due=$2,owner_due_reason=$3,owner_code=$4,owner_status=$5,owner_selector=nullif($6,'')
			where attempt_id=$1`, id, due, obs.Reason, obs.Code, obs.Status, outcome.ObservationSelector); err != nil {
			return err
		}
		// Retain the owner's route clock even if the column checkpoint is interrupted.
		if outcome.BatchRoute != "" && due != nil && (obs.Status == 429 || obs.Status == 503) {
			if _, err = tx.Exec(ctx, extendBatchRoutePause, outcome.BatchRoute, *due); err != nil {
				return err
			}
		}
	}
	if outcome.Decision.Uncertain() {
		// Keep the dispatch lease and all reservations for UNKNOWN recovery.
		return tx.Commit(ctx)
	}
	final := "FAILED"
	if outcome.Success {
		final = "SUCCEEDED"
	}
	if actual.DistinctObjects < 0 || actual.DistinctObjects > objects {
		return errors.New("actual distinct objects exceed reservation")
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.budget_window set reserved_tool_calls=reserved_tool_calls-$2,reserved_result_bytes=reserved_result_bytes-$3,reserved_distinct_objects=reserved_distinct_objects-$4,consumed_tool_calls=consumed_tool_calls+$5,consumed_result_bytes=consumed_result_bytes+$6,consumed_distinct_objects=consumed_distinct_objects+$7 where budget_window_id=$1`, windowID, calls, bytes, objects, actual.ToolCalls, actual.ResultBytes, actual.DistinctObjects)
	if err == nil {
		_, err = tx.Exec(ctx, `update ouf_mcp.budget_reservation set state='RECONCILED',actual_tool_calls=$2,actual_result_bytes=$3,actual_distinct_objects=$4,reconciled_at=transaction_timestamp() where attempt_id=$1`, id, actual.ToolCalls, actual.ResultBytes, actual.DistinctObjects)
	}
	if err == nil {
		_, err = tx.Exec(ctx, `update ouf_mcp.tool_attempt set state=$2,dispatch_state=case when $8 then 'NOT_DISPATCHED' else 'ACKNOWLEDGED' end,backend_request_id=coalesce(backend_request_id,$3),replay_result_id=$4,codelist_abstention=$7,csv_refusal=$9,
			outcome_code=case when $8 then $5 when capability_id like 'ouf.source.api.%' then
				case when $5::text in ('ONB_API_SOURCE_UNAVAILABLE','SOURCE_UNAVAILABLE','SOURCE_RATE_LIMITED','SOURCE_API_RECEIPT_ABSENT','SUCCEEDED')
					then $5 else 'OWNER_REQUEST_REJECTED' end
				else coalesce(nullif($6, ''),outcome_code) end,
			lease_until=null,completed_at=transaction_timestamp(),lock_version=lock_version+1 where attempt_id=$1`, id, final, outcome.BackendRequestID, outcome.ResultID, outcome.Code, outcome.AdoptionRefusalCode, outcome.CodelistAbstention, outcome.RetryRefused && !outcome.Success, outcome.CSVRefusal)
	}
	if err != nil {
		return err
	}
	if b := outcome.SourceAPIRead; b != nil {
		err = execOne(ctx, tx, `update ouf_mcp.source_api_read_budget set active_attempt=null,
			not_before=$2,deadline=least(deadline,$3),exhausted=$4,outcome_code=$5 where active_attempt=$1`,
			id, b.NotBefore, b.Deadline, b.Exhausted, b.Code)
	} else if sourceAPIRead {
		_, err = tx.Exec(ctx, `delete from ouf_mcp.source_api_read_budget where active_attempt=$1`, id)
	}
	if err != nil {
		return err
	}
	if outcome.Success && outcome.ColumnDecision != nil {
		if err = finishColumnDecision(ctx, tx, id, *outcome.ColumnDecision); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

const ownerObservationScope = ` from ouf_mcp.tool_attempt
	where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and owner_selector=`
const latestOwnerDue = ` and owner_selector is not null and owner_due is not null order by owner_due desc,attempt_id limit 1`
const ownerObservationColumns = `owner_due,owner_due_reason,owner_code,owner_status`

// Both branches are identity-scoped. The plan branch can look up each clock
// by its primary key from the analyses found by profile_analysis_actor.
func discoveryObservationQuery(selector, legacySelector, request string) string {
	return `select ` + ownerObservationColumns + ` from (
		select attempt.*,k.source from unnest(array[` + selector + `,` + legacySelector + `]::text[]) with ordinality as k(selector,source)
		cross join lateral (select ` + ownerObservationColumns + ownerObservationScope + `k.selector` + latestOwnerDue + `) attempt
		where k.selector is not null
		union all
		(select w.not_before,w.reason,w.observation_code,w.observation_status,3
		from ouf_mcp.profile_analysis p join ouf_mcp.analysis_owner_due w on w.analysis_id=p.analysis_id
		where p.service_principal_id=$1 and p.principal_id=$2 and p.tenant_id=$3 and w.request_id=` + request + `
		order by w.not_before desc,p.analysis_id limit 1)
	) observations order by owner_due desc,source limit 1`
}

type ownerObservationQueryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *Store) ReadOwnerObservation(ctx context.Context, identity orchestration.Identity, selector string) (orchestration.OwnerObservation, error) {
	return readOwnerObservation(ctx, s.pool, analysis.IdentityScope(identity), selector)
}

func (s *Store) ReadDiscoveryObservation(ctx context.Context, identity orchestration.Identity, selector, legacySelector, request string) (orchestration.OwnerObservation, error) {
	return readDiscoveryObservation(ctx, s.pool, analysis.IdentityScope(identity), selector, legacySelector, request)
}

func readDiscoveryObservation(ctx context.Context, q ownerObservationQueryer, scope analysis.Scope, selector, legacySelector, request string) (orchestration.OwnerObservation, error) {
	id, err := uuid.Parse(request)
	if err != nil {
		return readOwnerObservation(ctx, q, scope, selector)
	}
	return scanOwnerObservation(q.QueryRow(ctx, discoveryObservationQuery("$4", "nullif($5,'')", "$6"),
		scope.Service, scope.Principal, scope.Tenant, selector, legacySelector, id))
}

func readOwnerObservation(ctx context.Context, q ownerObservationQueryer, scope analysis.Scope, selector string) (orchestration.OwnerObservation, error) {
	return scanOwnerObservation(q.QueryRow(ctx, `select `+ownerObservationColumns+ownerObservationScope+`$4`+latestOwnerDue,
		scope.Service, scope.Principal, scope.Tenant, selector))
}

func scanOwnerObservation(row pgx.Row) (orchestration.OwnerObservation, error) {
	var obs orchestration.OwnerObservation
	err := row.Scan(&obs.Due, &obs.Reason, &obs.Code, &obs.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return obs, nil
	}
	return obs, err
}

func readOwnerDues(ctx context.Context, tx pgx.Tx, scope analysis.Scope, selectors map[string]string) (map[string]time.Time, error) {
	if len(selectors) == 0 {
		return nil, nil
	}
	keys, requests := make([]string, 0, len(selectors)), make([]string, 0, len(selectors))
	for request, selector := range selectors {
		keys, requests = append(keys, selector), append(requests, request)
	}
	// One statement for the page, using the same lookup as public reads.
	rows, err := tx.Query(ctx, `select ref.request,observation.owner_due
		from unnest($4::text[],$5::text[]) as ref(key,request) cross join lateral
		(`+discoveryObservationQuery("ref.key", "null::text", "ref.request::uuid")+`) observation`,
		scope.Service, scope.Principal, scope.Tenant, keys, requests)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	dues := make(map[string]time.Time, len(selectors))
	for rows.Next() {
		var request string
		var due time.Time
		if err := rows.Scan(&request, &due); err != nil {
			return nil, err
		}
		dues[request] = due
	}
	return dues, rows.Err()
}

func (s *Store) Dispatch(ctx context.Context, id uuid.UUID, backendRequestID string, lease time.Duration, expected int64) error {
	if batch, ok := analysis.BatchDispatchFromContext(ctx); ok {
		return s.dispatchBatchAttempt(ctx, batch, id, backendRequestID, lease, expected)
	}
	_, err := s.MarkRunning(ctx, id, backendRequestID, lease, expected)
	return err
}

const markRunningSQL = `update ouf_mcp.tool_attempt set state='RUNNING',dispatch_state='DISPATCHED',backend_request_id=$2,
	started_at=transaction_timestamp(),lease_until=transaction_timestamp()+$3::interval,lock_version=lock_version+1
	where attempt_id=$1 and state='ADMITTED' and dispatch_state='NOT_DISPATCHED' and lock_version=$4
	and (capability_id not in ('ouf.source.api.read','ouf.source.api.bindings.read','ouf.source.api.collections.read')
	 or exists (select from ouf_mcp.source_api_read_budget b where b.active_attempt=tool_attempt.attempt_id
	 and not b.exhausted and b.not_before<=clock_timestamp()))
	and (capability_id <> 'ouf.source.api.prepare' or exists (select from ouf_mcp.source_api_intent i
	 where i.service_principal_id=tool_attempt.service_principal_id and i.principal_id=tool_attempt.principal_id
	 and i.tenant_id=tool_attempt.tenant_id and i.admission_key::text=tool_attempt.idempotency_key
	 and i.not_before<=clock_timestamp()))
	returning attempt_id,state,dispatch_state,request_hash,lock_version`

func (s *Store) MarkRunning(ctx context.Context, id uuid.UUID, backendRequestID string, lease time.Duration, expected int64) (Attempt, error) {
	var out Attempt
	err := s.pool.QueryRow(ctx, markRunningSQL, id, backendRequestID, lease.String(), expected).Scan(&out.ID, &out.State, &out.DispatchState, &out.RequestHash, &out.LockVersion)
	return out, err
}
func (s *Store) AppendAudit(ctx context.Context, eventType, actorType, servicePrincipal string, attemptID *uuid.UUID, manifestChecksum string, safeDetail []byte) error {
	_, err := s.pool.Exec(ctx, `insert into ouf_mcp.audit_event(audit_event_id,event_type,actor_type,service_principal_id,attempt_id,manifest_checksum,safe_detail) values($1,$2,$3,nullif($4,''),$5,nullif($6,''),$7::jsonb)`, uuid.New(), eventType, actorType, servicePrincipal, attemptID, manifestChecksum, string(safeDetail))
	return err
}
func (s *Store) Audit(ctx context.Context, event orchestration.AuditEvent) error {
	detail, err := json.Marshal(map[string]any{"outcomeCode": event.OutcomeCode, "authorizationDecisionRef": event.AuthorizationDecisionRef, "permittedDetailLevel": event.PermittedDetailLevel, "redacted": event.Redacted})
	if err != nil {
		return err
	}
	var attemptID *uuid.UUID
	if event.AttemptID != uuid.Nil {
		attemptID = &event.AttemptID
	}
	return s.AppendAudit(ctx, event.EventType, event.Identity.ActorType, event.Identity.ServicePrincipalID, attemptID, event.ManifestChecksum, detail)
}

type MaintenanceResult struct{ OrphansMarkedUnknown, ExpiredSessionsDeleted int64 }

func (s *Store) Maintain(ctx context.Context, now time.Time) (MaintenanceResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return MaintenanceResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `update ouf_mcp.tool_attempt ta set state='UNKNOWN',dispatch_state='UNKNOWN',unknown_since=coalesce(unknown_since,$1),lease_until=null,lock_version=lock_version+1 where state='RUNNING' and lease_until<$1 and not exists(select 1 from ouf_mcp.attempt_admission_context ac where ac.attempt_id=ta.attempt_id) returning attempt_id`, now)
	if err != nil {
		return MaintenanceResult{}, err
	}
	var stale []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return MaintenanceResult{}, err
		}
		stale = append(stale, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return MaintenanceResult{}, err
	}
	expired, err := tx.Exec(ctx, `delete from ouf_mcp.application_session s where expires_at<$1 and not exists(select 1 from ouf_mcp.tool_attempt a where a.application_session_id=s.application_session_id)`, now)
	if err != nil {
		return MaintenanceResult{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return MaintenanceResult{}, err
	}
	return MaintenanceResult{int64(len(stale)), expired.RowsAffected()}, nil
}

func (s *Store) MarkStaleAndClaim(ctx context.Context, now, admittedBefore time.Time, worker string, lease time.Duration, limit int) ([]recovery.Candidate, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	admittedRows, err := tx.Query(ctx, `select ta.attempt_id,ac.budget_window_id,ac.equivalence_group_id,br.reserved_tool_calls,br.reserved_result_bytes,br.reserved_distinct_objects_max,ta.service_principal_id,ta.manifest_checksum from ouf_mcp.tool_attempt ta join ouf_mcp.attempt_admission_context ac using(attempt_id) join ouf_mcp.budget_reservation br using(attempt_id) where ta.state='ADMITTED' and ta.dispatch_state='NOT_DISPATCHED' and ta.admitted_at<$1 order by ta.admitted_at,ta.attempt_id limit $2`, admittedBefore, limit)
	if err != nil {
		return nil, err
	}
	type expiredAdmission struct {
		id, window, group     uuid.UUID
		calls, bytes, objects int64
		service, manifest     string
	}
	var expiredAdmissions []expiredAdmission
	for admittedRows.Next() {
		var a expiredAdmission
		if err = admittedRows.Scan(&a.id, &a.window, &a.group, &a.calls, &a.bytes, &a.objects, &a.service, &a.manifest); err != nil {
			admittedRows.Close()
			return nil, err
		}
		expiredAdmissions = append(expiredAdmissions, a)
	}
	admittedRows.Close()
	if err = admittedRows.Err(); err != nil {
		return nil, err
	}
	for _, a := range expiredAdmissions {
		if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where budget_window_id=$1 for update`, a.window); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.retry_guard where equivalence_group_id=$1 for update`, a.group); err != nil {
			return nil, err
		}
		var attemptState string
		if err = tx.QueryRow(ctx, `select state from ouf_mcp.tool_attempt where attempt_id=$1 for update`, a.id).Scan(&attemptState); err != nil {
			return nil, err
		}
		if attemptState != "ADMITTED" {
			continue
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.budget_window set reserved_tool_calls=reserved_tool_calls-$2,reserved_result_bytes=reserved_result_bytes-$3,reserved_distinct_objects=reserved_distinct_objects-$4 where budget_window_id=$1`, a.window, a.calls, a.bytes, a.objects); err != nil {
			return nil, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set state='FAILED',dispatch_state='NOT_DISPATCHED',outcome_code='DISPATCH_NOT_STARTED',completed_at=transaction_timestamp(),lock_version=lock_version+1 where attempt_id=$1 and state='ADMITTED' and dispatch_state='NOT_DISPATCHED'`, a.id); err != nil {
			return nil, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.budget_reservation set state='RELEASED',actual_tool_calls=0,actual_result_bytes=0,reconciled_at=transaction_timestamp() where attempt_id=$1 and state='RESERVED'`, a.id); err != nil {
			return nil, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.idempotency_claim set state='COMPLETED',lock_version=lock_version+1 where attempt_id=$1 and state='BOUND'`, a.id); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `insert into ouf_mcp.audit_event(audit_event_id,event_type,actor_type,service_principal_id,attempt_id,manifest_checksum,safe_detail) values($1,'DISPATCH_NOT_STARTED','MAINTENANCE_WORKER',$2,$3,$4,'{}')`, uuid.New(), a.service, a.id, a.manifest); err != nil {
			return nil, err
		}
	}
	rows, err := tx.Query(ctx, `select ta.attempt_id,ac.budget_window_id,ac.equivalence_group_id,br.reserved_distinct_objects_max from ouf_mcp.tool_attempt ta join ouf_mcp.attempt_admission_context ac using(attempt_id) join ouf_mcp.budget_reservation br using(attempt_id) where ta.state='RUNNING' and ta.dispatch_state='DISPATCHED' and ta.lease_until<$1 order by ta.lease_until,ta.attempt_id limit $2`, now, limit)
	if err != nil {
		return nil, err
	}
	type staleDispatch struct {
		id, window, group uuid.UUID
		objects           int64
	}
	var staleDispatches []staleDispatch
	for rows.Next() {
		var stale staleDispatch
		if err = rows.Scan(&stale.id, &stale.window, &stale.group, &stale.objects); err != nil {
			rows.Close()
			return nil, err
		}
		staleDispatches = append(staleDispatches, stale)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, stale := range staleDispatches {
		if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where budget_window_id=$1 for update`, stale.window); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.retry_guard where equivalence_group_id=$1 for update`, stale.group); err != nil {
			return nil, err
		}
		var state string
		var leaseUntil *time.Time
		if err = tx.QueryRow(ctx, `select state,lease_until from ouf_mcp.tool_attempt where attempt_id=$1 for update`, stale.id).Scan(&state, &leaseUntil); err != nil {
			return nil, err
		}
		if state != "RUNNING" || leaseUntil == nil || !leaseUntil.Before(now) {
			continue
		}
		if err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set state='UNKNOWN',dispatch_state='UNKNOWN',unknown_since=coalesce(unknown_since,$2),lease_until=null,lock_version=lock_version+1 where attempt_id=$1 and state='RUNNING'`, stale.id, now); err != nil {
			return nil, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.retry_guard set blocking_attempts=blocking_attempts+1,updated_at=transaction_timestamp() where equivalence_group_id=$1`, stale.group); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.budget_window set reserved_distinct_objects=reserved_distinct_objects-$2,current_unresolved_object_debt_total=current_unresolved_object_debt_total+$2 where budget_window_id=$1`, stale.window, stale.objects); err != nil {
			return nil, err
		}
		if stale.objects > 0 {
			if _, err = tx.Exec(ctx, `insert into ouf_mcp.budget_object_debt(attempt_id,budget_window_id,debt_amount,debt_state) values($1,$2,$3,'ACTIVE')`, stale.id, stale.window, stale.objects); err != nil {
				return nil, err
			}
		}
		if err = execOne(ctx, tx, `update ouf_mcp.budget_reservation set state='UNKNOWN',actual_unresolved_object_debt_max=$2 where attempt_id=$1 and state='RESERVED'`, stale.id, stale.objects); err != nil {
			return nil, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.idempotency_claim set state='UNKNOWN',lock_version=lock_version+1 where attempt_id=$1 and state='BOUND'`, stale.id); err != nil {
			return nil, err
		}
	}
	// An unavailable owner cannot settle the attempt. Reserve another
	// receipt lookup, including holds left by an older worker.
	rows, err = tx.Query(ctx, `select ta.attempt_id,coalesce(ta.backend_request_id,''),ac.owner,ta.capability_id,ta.correlation_id,
		ta.recovery_attempts,coalesce(ta.unknown_since,$1) from ouf_mcp.tool_attempt ta join ouf_mcp.attempt_admission_context ac using(attempt_id)
		where ta.state='UNKNOWN' and (ta.recovery_lease_until is null or ta.recovery_lease_until<$1)
		and (ta.recovery_after<=$1 or ta.recovery_after is null and ta.recovery_reason in ('','RETRY_BUDGET_EXHAUSTED'))
		order by greatest(ta.unknown_since,ta.recovery_after,ta.recovery_lease_until),ta.attempt_id for update of ta skip locked limit $2`, now, limit)
	if err != nil {
		return nil, err
	}
	var out []recovery.Candidate
	var retries []time.Time
	var invalid []uuid.UUID
	for rows.Next() {
		var c recovery.Candidate
		var attempts int
		var since time.Time
		if err = rows.Scan(&c.AttemptID, &c.BackendRequestID, &c.Owner, &c.CapabilityID, &c.CorrelationID, &attempts, &since); err != nil {
			rows.Close()
			return nil, err
		}
		if c.BackendRequestID == "" {
			invalid = append(invalid, c.AttemptID)
			continue
		}
		out = append(out, c)
		if !now.Before(since.Add(24 * time.Hour)) {
			attempts = analysis.MaxRetryAttempts
		}
		retries = append(retries, analysis.NextRecoveryRetry(now, attempts+1))
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(invalid) > 0 {
		if _, err = tx.Exec(ctx, `update ouf_mcp.tool_attempt set recovery_reason='INVALID_RECOVERY_IDENTITY',
			recovery_after=null,recovery_owner=null,recovery_lease_until=null
			where attempt_id=any($1::uuid[]) and state='UNKNOWN'`, invalid); err != nil {
			return nil, err
		}
	}
	for n, c := range out {
		// Legacy UNKNOWNs may have no timestamp. Record the first observed
		// uncertainty under the claim lock, without backdating compensation.
		tag, e := tx.Exec(ctx, `update ouf_mcp.tool_attempt set recovery_owner=$2,recovery_lease_until=$3,
			unknown_since=coalesce(unknown_since,$5),recovery_attempts=least(recovery_attempts+1,128),recovery_after=$4,
			recovery_reason='RECOVERY_LOOKUP_PENDING'
			where attempt_id=$1 and state='UNKNOWN'`, c.AttemptID, worker, now.Add(lease), retryTimestamp(retries[n]), now)
		if e != nil {
			return nil, e
		}
		if tag.RowsAffected() != 1 {
			return nil, errors.New("recovery claim CAS failed")
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// A mismatched reply proves nothing. Stop polling that attempt without
// releasing its debt or manufacturing a definitive owner outcome.
func (s *Store) HoldRecovery(ctx context.Context, id uuid.UUID, worker string) error {
	tag, err := s.pool.Exec(ctx, `update ouf_mcp.tool_attempt set recovery_owner=null,recovery_lease_until=null,
		recovery_reason='INVALID_OWNER_EVIDENCE',recovery_after=null
		where attempt_id=$1 and recovery_owner=$2 and state='UNKNOWN' and recovery_lease_until>clock_timestamp()`, id, worker)
	if err == nil && tag.RowsAffected() != 1 {
		return recovery.ErrInvalidOwnerEvidence
	}
	return err
}

func (s *Store) ApplyOwnerEvidence(ctx context.Context, id uuid.UUID, worker string, evidence recovery.OwnerEvidence) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var windowID, groupID uuid.UUID
	if err = tx.QueryRow(ctx, `select budget_window_id,equivalence_group_id from ouf_mcp.attempt_admission_context where attempt_id=$1`, id).Scan(&windowID, &groupID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where budget_window_id=$1 for update`, windowID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.retry_guard where equivalence_group_id=$1 for update`, groupID); err != nil {
		return err
	}
	var backendRequestID, state, currentOwner string
	if err = tx.QueryRow(ctx, `select backend_request_id,state,case when recovery_lease_until>clock_timestamp() then recovery_owner else '' end from ouf_mcp.tool_attempt where attempt_id=$1 for update`, id).Scan(&backendRequestID, &state, &currentOwner); err != nil {
		return err
	}
	if state != "UNKNOWN" {
		return tx.Commit(ctx)
	}
	if currentOwner != worker || backendRequestID != evidence.BackendRequestID {
		return recovery.ErrInvalidOwnerEvidence
	}
	if evidence.Outcome == "UNRESOLVED" {
		switch evidence.OutcomeCode {
		case recovery.ErrRouteUnavailable.Error(), recovery.ErrCredentialRejected.Error(), orchestration.ErrTransportPermanent.Error(), recovery.ErrObjectEvidenceRequired.Error():
		default:
			return recovery.ErrInvalidOwnerEvidence
		}
		if err := finalizeUnresolved(ctx, tx, id, windowID, time.Now(), evidence.OutcomeCode); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if evidence.Outcome == "UNKNOWN" {
		reason := "OWNER_OUTCOME_UNKNOWN"
		if evidence.OutcomeCode == "OWNER_QUERY_UNAVAILABLE" {
			reason = evidence.OutcomeCode
		}
		err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set recovery_owner=null,recovery_lease_until=null,
			recovery_checked_at=case when $3='OWNER_OUTCOME_UNKNOWN' then clock_timestamp() end,
			recovery_reason=$3,recovery_after=greatest(recovery_after,$4::timestamptz)
			where attempt_id=$1 and recovery_owner=$2 and state='UNKNOWN'`, id, worker, reason, retryTimestamp(evidence.NotBefore))
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	var reservedCalls, reservedBytes, reservedObjects int64
	var reservationState string
	if err = tx.QueryRow(ctx, `select reserved_tool_calls,reserved_result_bytes,reserved_distinct_objects_max,state from ouf_mcp.budget_reservation where attempt_id=$1 for update`, id).Scan(&reservedCalls, &reservedBytes, &reservedObjects, &reservationState); err != nil {
		return err
	}
	if reservationState != "UNKNOWN" {
		return errors.New("recovery reservation is not UNKNOWN")
	}
	if evidence.ActualToolCalls < 0 || evidence.ActualResultBytes < 0 || evidence.ActualToolCalls > reservedCalls || evidence.ActualResultBytes > reservedBytes {
		return fmt.Errorf("%w: owner actual cost exceeds reservation", recovery.ErrInvalidOwnerEvidence)
	}
	switch evidence.Outcome {
	case "SUCCEEDED", "FAILED", "NOT_DISPATCHED":
	default:
		return recovery.ErrInvalidOwnerEvidence
	}
	if reservedObjects > 0 {
		return recovery.ErrObjectEvidenceRequired
	}
	finalState, dispatchState, reservationFinal := "FAILED", "ACKNOWLEDGED", "RECONCILED"
	consumeCalls, consumeBytes := evidence.ActualToolCalls, evidence.ActualResultBytes
	if evidence.Outcome == "SUCCEEDED" {
		finalState = "SUCCEEDED"
	}
	if evidence.Outcome == "NOT_DISPATCHED" {
		dispatchState = "NOT_DISPATCHED"
		reservationFinal = "RELEASED"
		consumeCalls = 0
		consumeBytes = 0
	}
	if _, err = tx.Exec(ctx, `update ouf_mcp.budget_window set reserved_tool_calls=reserved_tool_calls-$2,reserved_result_bytes=reserved_result_bytes-$3,consumed_tool_calls=consumed_tool_calls+$4,consumed_result_bytes=consumed_result_bytes+$5 where budget_window_id=$1`, windowID, reservedCalls, reservedBytes, consumeCalls, consumeBytes); err != nil {
		return err
	}
	if err = execOne(ctx, tx, `update ouf_mcp.retry_guard set blocking_attempts=blocking_attempts-1,updated_at=transaction_timestamp() where equivalence_group_id=$1 and blocking_attempts>0`, groupID); err != nil {
		return err
	}
	if err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set state=$3,dispatch_state=$4,outcome_code=$5,result_ref=nullif($6,''),completed_at=transaction_timestamp(),recovery_owner=null,recovery_lease_until=null,recovery_reason='',recovery_after=null,lock_version=lock_version+1 where attempt_id=$1 and recovery_owner=$2 and state='UNKNOWN'`, id, worker, finalState, dispatchState, evidence.OutcomeCode, evidence.ResultRef); err != nil {
		return err
	}
	if err = execOne(ctx, tx, `update ouf_mcp.budget_reservation set state=$2,actual_tool_calls=$3,actual_result_bytes=$4,actual_distinct_objects=0,reconciled_at=transaction_timestamp() where attempt_id=$1 and state='UNKNOWN'`, id, reservationFinal, consumeCalls, consumeBytes); err != nil {
		return err
	}
	if err = execOne(ctx, tx, `update ouf_mcp.idempotency_claim set state='COMPLETED',lock_version=lock_version+1 where attempt_id=$1 and state='UNKNOWN'`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func execOne(ctx context.Context, tx pgx.Tx, sql string, arguments ...any) error {
	tag, err := tx.Exec(ctx, sql, arguments...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("recovery CAS affected an unexpected row count")
	}
	return nil
}

func (s *Store) AppendRecoveryAudit(ctx context.Context, id uuid.UUID, outcome, code string) error {
	return s.AppendAudit(ctx, "ATTEMPT_RECOVERY_"+outcome, "MAINTENANCE_WORKER", "", &id, "", []byte(fmt.Sprintf(`{"outcomeCode":%q}`, code)))
}

// Charge the local ouf.wait invocation against the same database minute as ordinary calls.
// The conditional upsert serializes with reserveOnce and has no owner dispatch to reconcile.
func (s *Store) ChargeWait(ctx context.Context, identity orchestration.Identity, checksum string, limit int) error {
	if limit < 1 || checksum == "" || identity.ServicePrincipalID == "" || identity.PrincipalID == "" || identity.TenantID == "" {
		return errors.New("invalid wait admission")
	}
	var now time.Time
	var admitted bool
	var reserved, consumed int64
	err := s.pool.QueryRow(ctx, `with debit as (
		insert into ouf_mcp.budget_window as w (budget_window_id,service_principal_id,principal_id,tenant_id,policy_ref,window_start,window_end,consumed_tool_calls)
		values ($1,$2,$3,$4,$5,date_trunc('minute',statement_timestamp()),date_trunc('minute',statement_timestamp())+interval '1 minute',1)
		on conflict(service_principal_id,principal_id,tenant_id,policy_ref,window_start) do update
		set consumed_tool_calls=w.consumed_tool_calls+1 where w.reserved_tool_calls+w.consumed_tool_calls < $6 returning 1)
		select statement_timestamp(),exists(select 1 from debit),coalesce(w.reserved_tool_calls,-1),coalesce(w.consumed_tool_calls,-1)
		from (select 1) x left join ouf_mcp.budget_window w on w.service_principal_id=$2 and w.principal_id=$3 and w.tenant_id=$4
		and w.policy_ref=$5 and w.window_start=date_trunc('minute',statement_timestamp())`, uuid.New(), identity.ServicePrincipalID, identity.PrincipalID, identity.TenantID, checksum, limit).Scan(&now, &admitted, &reserved, &consumed)
	if err == nil && !admitted {
		end := now.Truncate(time.Minute).Add(time.Minute)
		s.logRefusal(ctx, orchestration.AdmissionRequest{Identity: identity, ManifestChecksum: checksum, CapabilityID: "ouf.wait"}, now, end,
			admissionRefusal{reason: "WINDOW", dimension: "TOOL_CALLS", reserved: reserved, consumed: consumed, requested: 1, maximum: int64(limit)})
		return orchestration.NewWindowBudgetError(ErrBudgetExhausted, "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "TOOL_CALLS", now, end)
	}
	return err
}

// ClaimWaitRead shares the last tick across references for the same principal
// and read. Each reference keeps its own deadline; window_end is for retention.
func (s *Store) ClaimWaitRead(ctx context.Context, identity orchestration.Identity, readScope string, interval time.Duration, deadline time.Time) (time.Duration, error) {
	if len(readScope) != 64 || interval <= 0 {
		return 0, errors.New("invalid wait read interval")
	}
	// Keep the primary key stable when window_start advances. No bearer token
	// or owner URL is stored. No transaction survives the returned claim.
	policy := "ouf.wait-read.v2:" + readScope
	key, _ := json.Marshal([]string{policy, identity.ServicePrincipalID, identity.PrincipalID, identity.TenantID})
	id := uuid.NewHash(sha256.New(), uuid.NameSpaceOID, key, 8)
	tag, err := s.pool.Exec(ctx, `insert into ouf_mcp.budget_window as w
		(budget_window_id,service_principal_id,principal_id,tenant_id,policy_ref,window_start,window_end)
		select $1,$2,$3,$4,$5,statement_timestamp(),$6 where statement_timestamp()<$6
		on conflict (budget_window_id) do update set window_start=excluded.window_start,
		window_end=greatest(w.window_end,excluded.window_end)
		where w.policy_ref=excluded.policy_ref and w.service_principal_id=excluded.service_principal_id
		and w.principal_id=excluded.principal_id and w.tenant_id=excluded.tenant_id
		and w.window_start <= excluded.window_start - $7::bigint * interval '1 microsecond'`,
		id, identity.ServicePrincipalID, identity.PrincipalID, identity.TenantID, policy, deadline, interval.Microseconds())
	if err != nil || tag.RowsAffected() == 1 {
		return 0, err
	}
	// A competing insert may have committed after the first statement's snapshot.
	var remaining int64
	err = s.pool.QueryRow(ctx, `select case when statement_timestamp()>=$4 then $2::bigint else
		(select $2::bigint - floor(extract(epoch from (statement_timestamp()-window_start))*1000000)::bigint
		 from ouf_mcp.budget_window where budget_window_id=$1 and policy_ref=$3) end`,
		id, interval.Microseconds(), policy, deadline).Scan(&remaining)
	// If the slot opened between statements, retry without reporting a win.
	return time.Duration(max(1, remaining)) * time.Microsecond, err
}
