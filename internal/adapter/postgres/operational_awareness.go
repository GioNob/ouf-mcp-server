package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/statusview"
)

type selfIncident struct {
	IncidentKey string    `json:"incidentRef"`
	Category    string    `json:"category"`
	DetailCode  string    `json:"detailCode"`
	CreatedAt   time.Time `json:"createdAt"`
}

type selfStatus struct {
	RecoveryReason string `json:"recoveryReason,omitempty"`
	statusview.Recovery
	Module                  string         `json:"module"`
	Status                  string         `json:"status"`
	UnknownAttempts         int64          `json:"unknownAttempts"`
	UnresolvedAttempts      int64          `json:"unresolvedAttempts"`
	ExpiredRunningAttempts  int64          `json:"expiredRunningAttempts"`
	ActiveDebtCount         int64          `json:"activeDebtCount"`
	ActiveDebtObjects       int64          `json:"activeDebtObjects"`
	VerifiedEvidenceBacklog int64          `json:"verifiedEvidenceBacklog"`
	SecurityIncidentCount   int64          `json:"securityIncidentCount"`
	ActionRequired          bool           `json:"actionRequired"`
	Incidents               []selfIncident `json:"incidents"`
	Partial                 bool           `json:"partial"`
}

// Project only live checkpoints. Keeping the clock on the fenced work itself
// means a successful checkpoint closes the incident in the same commit.
// History, including nested TargetOrigin and superseded revisions, is excluded.
const retryIncidents = `
with plans as (
 select analysis_id from ouf_mcp.profile_analysis where tenant_id=$1
), heads as (
 select r.checkpoint c from plans p
 cross join lateral (select checkpoint from ouf_mcp.csv_row_revision
 where analysis_id=p.analysis_id order by revision desc limit 1) r
), work as (
 select w.payload j from plans p join ouf_mcp.analysis_table_draft d using(analysis_id)
 cross join lateral (values
 (d.row_work,d.due_at),(d.semantic_work,d.semantic_due),
 (d.csv_terms,nullif(d.csv_terms->>'Due','0001-01-01T00:00:00Z')::timestamptz)
 ) w(payload,due) where w.due is not null and d.phase<>'BLOCKED'
 union all
 select w.payload from plans p join ouf_mcp.analysis_table_draft d using(analysis_id)
 cross join lateral (values (case when d.row_class#>>'{pipeline,Stage}' is distinct from '8' then d.row_class#>'{pipeline,Retry}' end),
 (d.row_class->'classRetry'),(d.row_class->'meaningRetry')) w(payload)
 where d.phase='DRAFT' and d.reason_code='' and coalesce(w.payload->>'Stop','')=''
 and (coalesce(w.payload->>'Attempts','0')<>'0' or w.payload ? 'WaitSince')
 and nullif(w.payload->>'Due','0001-01-01T00:00:00Z') is not null
 union all
 select w.payload from plans p join ouf_mcp.analysis_table_draft d using(analysis_id)
 join ouf_mcp.analysis_table_item i using(analysis_id)
 cross join lateral (values (i.work,i.due_at),(i.effect,i.effect_due)) w(payload,due)
 where w.due is not null and i.claim_reason='' and d.phase<>'BLOCKED'
 union all
 select t.task || jsonb_build_object('started',t.task->'firstAttemptAt') from plans p
 join ouf_mcp.profile_analysis_task t using(analysis_id) where t.task->>'state'='WAITING'
 union all
 select c from heads where c->>'Due'<>'0001-01-01T00:00:00Z' and c->>'State'<>'HELD'
 and not (c ? 'TargetWaitSince' or c ? 'TargetIncident' or c ? 'VocabularyIncident')
 and coalesce(c->>'ConsecutiveFailures','0')<>'0'
), clocks as (
 select 'CSV_TARGET_WAIT' code,coalesce((c->>'TargetWaitSince')::timestamptz,transaction_timestamp()-interval '24 hours') since,
 case when c->>'TargetIncident'='true' then 128 else 0 end attempts
 from heads where (c->>'TargetIncident'='true' or c ? 'TargetWaitSince') and coalesce(c->>'TargetHeld','false')<>'true' and coalesce(c->>'State','')<>'HELD'
 union all select 'CSV_VOCABULARY_WAIT',(c->>'VocabularyIncident')::timestamptz,128
 from heads where c ? 'VocabularyIncident' and not (c ? 'TargetWaitSince' or c ? 'TargetIncident') and coalesce(c->>'State','')<>'HELD'
 union all select 'MCP_ANALYSIS_WAIT',nullif(coalesce(j->>'WaitSince',j->>'started',j->>'Started'),'0001-01-01T00:00:00Z')::timestamptz,
 case when coalesce(j->>'attempts',j->>'Attempts') ~ '^[0-9]{1,9}$' then coalesce(j->>'attempts',j->>'Attempts')::int else 0 end from work
 union all select 'MCP_BATCH_WAIT',retry_started_at,retry_attempts
 from plans join ouf_mcp.analysis_batch_column using(analysis_id) where state in ('PENDING','RUNNING') and due_at is not null
 union all select 'MCP_CLAIM_WAIT',claim_started,claim_failures
 from plans join ouf_mcp.analysis_batch_mandate using(analysis_id) where claim_after is not null
 union all select 'MCP_MANDATE_WAIT',control_started,control_attempts
 from plans join ouf_mcp.analysis_batch_mandate using(analysis_id) where control_due is not null and reason_code<>'HUMAN_PROOF_REQUIRED'
 union all select 'MCP_RECEIPT_WAIT',unknown_since,recovery_attempts from ouf_mcp.tool_attempt
 where tenant_id=$1 and state='UNKNOWN' and recovery_reason not in ('INVALID_OWNER_EVIDENCE','INVALID_RECOVERY_IDENTITY')
 union all select 'MCP_SOURCE_READ_WAIT',deadline-interval '24 hours',attempts from ouf_mcp.source_api_read_budget
 where tenant_id=$1 and not exhausted
 union all select 'MCP_SOURCE_READ_WAIT',i.deadline-interval '24 hours',i.generation
 from ouf_mcp.source_api_intent i where i.tenant_id=$1 and i.generation>1
 and not exists(select from ouf_mcp.tool_attempt a where a.tenant_id=i.tenant_id
 and a.service_principal_id=i.service_principal_id and a.principal_id=i.principal_id
 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=i.admission_key::text
 and a.state in ('SUCCEEDED','FAILED'))
), slow as (
 select code,min(since) since from clocks
 where since is not null and (attempts>=128 or since<=transaction_timestamp()-interval '24 hours')
 group by code
)
select 'mcp:'||code,'DEPENDENCY_WAIT',code,since from slow
 union all
 select 'mcp:'||(incident->>'ID'),'DEPENDENCY_WAIT','CSV_DISCOVERY_WAIT',(incident->>'Since')::timestamptz
 from plans p join ouf_mcp.analysis_table_draft d using(analysis_id)
 cross join lateral (select checkpoint from ouf_mcp.csv_row_revision where analysis_id=d.analysis_id order by revision desc limit 1) r
 cross join lateral jsonb_each(d.row_class#>'{pipeline,LiveIncidents}') live(dependency,incident)
 where d.phase='DRAFT' and d.reason_code='' and r.checkpoint->>'State'='IN_REVIEW'
 and coalesce(r.checkpoint#>>'{Continuation,terminal}','false')<>'true'
 and incident ? 'ID' and incident ? 'Since'`

func (s *Store) SystemStatus(ctx context.Context, identity orchestration.Identity) ([]byte, error) {
	if identity.TenantID == "" {
		return nil, fmt.Errorf("tenant identity is required for MCP self-status")
	}
	var unknown, unresolved, expired int64
	var deadline *time.Time
	var humanOwners []string
	if err := s.pool.QueryRow(ctx, `
		with attempts as (
		 select ta.*,ac.owner, (ac.attempt_id is not null and `+automaticRead+`) as automatic
		 from ouf_mcp.tool_attempt ta left join ouf_mcp.attempt_admission_context ac using(attempt_id)
		 where ta.tenant_id=$1 and ta.state in ('UNKNOWN','UNRESOLVED','RUNNING')
		)
		select
			count(*) filter(where state='UNKNOWN'),
			count(*) filter(where state='UNRESOLVED'),
			count(*) filter(where state='RUNNING' and lease_until < transaction_timestamp()),
			max(`+readDeadline+`) filter(where automatic),
			array_agg(distinct coalesce(owner,'MCP') order by coalesce(owner,'MCP'))
			 filter(where not automatic and (state='UNRESOLVED' or state='UNKNOWN' and
			 (recovery_reason in ('INVALID_OWNER_EVIDENCE','INVALID_RECOVERY_IDENTITY','RETRY_BUDGET_EXHAUSTED')
			  or recovery_after is null and recovery_reason<>'' and recovery_owner is null)))
		from attempts ta`, identity.TenantID).Scan(&unknown, &unresolved, &expired, &deadline, &humanOwners); err != nil {
		return nil, err
	}
	var debtCount, debtObjects int64
	if err := s.pool.QueryRow(ctx, `
		select count(*),coalesce(sum(d.debt_amount),0)
		from ouf_mcp.budget_object_debt d
		join ouf_mcp.tool_attempt a on a.attempt_id=d.attempt_id
		where a.tenant_id=$1 and d.debt_state='ACTIVE'`, identity.TenantID).Scan(&debtCount, &debtObjects); err != nil {
		return nil, err
	}
	var evidenceBacklog int64
	if err := s.pool.QueryRow(ctx, `
		select count(*)
		from ouf_mcp.owner_evidence_inbox e
		join ouf_mcp.tool_attempt a on a.attempt_id=e.attempt_id
		where a.tenant_id=$1 and e.evidence_state='VERIFIED'`, identity.TenantID).Scan(&evidenceBacklog); err != nil {
		return nil, err
	}
	var incidentCount int64
	if err := s.pool.QueryRow(ctx, `
		select count(*)
		from ouf_mcp.security_incident i
		join ouf_mcp.tool_attempt a on a.attempt_id=i.attempt_id
		where a.tenant_id=$1`, identity.TenantID).Scan(&incidentCount); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `select *,count(*) over() from (
		select i.incident_key,i.category,i.detail_code,i.created_at
		from ouf_mcp.security_incident i join ouf_mcp.tool_attempt a using(attempt_id)
		where a.tenant_id=$1
		union all (`+retryIncidents+`)
	) open_incidents order by (category='DEPENDENCY_WAIT'),created_at desc,incident_key limit 20`, identity.TenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var total int64
	incidents := make([]selfIncident, 0, 20)
	for rows.Next() {
		var item selfIncident
		if err := rows.Scan(&item.IncidentKey, &item.Category, &item.DetailCode, &item.CreatedAt, &total); err != nil {
			return nil, err
		}
		incidents = append(incidents, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	status := "HEALTHY"
	if unknown > 0 || unresolved > 0 || expired > 0 || debtCount > 0 || evidenceBacklog > 0 {
		status = "RECOVERING"
	}
	if len(humanOwners) > 0 || incidentCount > 0 || total > 0 {
		status = "DEGRADED"
	}
	out := selfStatus{
		Module: "MCP", Status: status,
		UnknownAttempts: unknown, UnresolvedAttempts: unresolved, ExpiredRunningAttempts: expired,
		ActiveDebtCount: debtCount, ActiveDebtObjects: debtObjects, VerifiedEvidenceBacklog: evidenceBacklog,
		SecurityIncidentCount: incidentCount, ActionRequired: status == "DEGRADED",
		Incidents: incidents, Partial: total > int64(len(incidents)),
	}
	out.Recovery = statusview.Recovery{AutoCloseAt: deadline, RecoveryOwners: humanOwners, AwaitingReceipt: unknown > 0 && len(humanOwners) == 0}
	out.RecoveryReason = out.Recovery.Reason()
	return json.Marshal(out)
}
