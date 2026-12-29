package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const batchActiveOfferSQL = `select batch_id::text,revision,items
	from ouf_mcp.analysis_batch_offer where analysis_id=$1 and retired_at is null limit 1`

const batchAvailableCandidates = `cross join lateral (
	select case when cardinality(b.refused_candidates)=0 then b.candidates else (
		select coalesce(jsonb_agg(candidate order by n),'[]')
		from jsonb_array_elements(b.candidates) with ordinality as i(candidate,n)
		where not ((candidate->>'candidateId')=any(b.refused_candidates))
	) end as items
) available`

const batchReadyOfferFields = `ordinal,metadata,attempt,intent,candidates,evidence_version,round,decision_reason,refused_candidates`

const batchReadyOfferSelect = `select b.ordinal,c.header,b.metadata,b.attempt,b.intent,c.request_id::text,c.outcome->>'requestId',
	(c.outcome->>'candidateCount')::int,c.outcome->>'state',
	jsonb_path_query_array(available.items,'$[0 to 7]'),jsonb_array_length(b.candidates),
	jsonb_array_length(available.items),b.evidence_version,b.round,coalesce(b.decision_reason,''),coalesce(budget.used,0)
	from (`

const batchReadyOfferJoins = `) b cross join lateral (
		select header,request_id,outcome from ouf_mcp.analysis_column
		where analysis_id=$1 and ordinal=b.ordinal limit 1
	) c
	` + batchAvailableCandidates + `
	join ouf_mcp.profile_analysis p on p.analysis_id=$1
	left join lateral (
		select used from ouf_mcp.analysis_reformulation_budget
		where (service_principal_id,principal_id,tenant_id,asset_id,profile_id,ordinal)=
			(p.service_principal_id,p.principal_id,p.tenant_id,(p.profile->>'assetId')::uuid,(p.profile->>'profileId')::uuid,b.ordinal)
		and coalesce(p.profile->>'unitRef','')=''
		limit 1
	) budget on true
	order by b.round,b.ordinal`

const batchReadyColumnsSQL = batchReadyOfferSelect + `
		select ` + batchReadyOfferFields + `
		from ouf_mcp.analysis_batch_column
		where analysis_id=$1 and state='READY_FOR_DECISION' and offered_batch_id is null
		order by round,ordinal limit 8
	` + batchReadyOfferJoins

// Probe the page's ordinals by primary key before fetching offer details.
const batchReadyPageColumnsSQL = batchReadyOfferSelect + `
		select ready.* from generate_series($2::int,least($3::int,$2::int+7)) as page(column_ordinal)
		cross join lateral (
			select ` + batchReadyOfferFields + `
			from ouf_mcp.analysis_batch_column
			where analysis_id=$1 and ordinal=page.column_ordinal
				and state='READY_FOR_DECISION' and offered_batch_id is null
			limit 1
		) ready
	` + batchReadyOfferJoins

const batchCountsSQL = `select total,matched,ready,zero_count,blocked,pending,stopped,integrity_hold,seq,
	coalesce(m.claim_reason,''),m.claim_after
	from ouf_mcp.analysis_counts left join ouf_mcp.analysis_batch_mandate m using(analysis_id)
	where analysis_id=$1 order by seq desc limit 1`

func (s *Store) ReadBatch(ctx context.Context, scope analysis.Scope, id, checksum string, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	return s.readBatch(ctx, scope, id, checksum, nil, pack)
}

func (s *Store) ReadBatchPage(ctx context.Context, scope analysis.Scope, id, checksum string, page analysis.BatchOfferPage, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	if pack == nil || page.First < 0 || page.Last < page.First || page.Last-page.First >= analysis.BatchMaxItems {
		return analysis.BatchRead{}, analysis.ErrCursor
	}
	return s.readBatch(ctx, scope, id, checksum, &page, pack)
}

func (s *Store) readBatch(ctx context.Context, scope analysis.Scope, id, checksum string, page *analysis.BatchOfferPage, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return analysis.BatchRead{}, err
	}
	defer tx.Rollback(ctx)
	// Serialize publication of an offer with other readers and the
	// decision transaction. Keep authorization and owner calls outside the lock.
	if pack != nil {
		if err = lockBatchAnalysis(ctx, tx, scope, id); err != nil {
			return analysis.BatchRead{}, err
		}
	}
	out, err := readBatch(ctx, tx, scope, id, checksum, page, pack)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return out, err
}

func readBatch(ctx context.Context, tx pgx.Tx, scope analysis.Scope, id, checksum string, page *analysis.BatchOfferPage, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	start, err := readBatchStart(ctx, tx, scope, id, checksum)
	if err != nil {
		return analysis.BatchRead{}, err
	}
	out := analysis.BatchRead{BatchStart: start, Offer: analysis.BatchOffer{AnalysisID: id}}
	if !start.Seeded {
		out.Counts = analysis.Counts{Total: start.Profile.ColumnCount, Pending: start.Profile.ColumnCount}
		out.Phase, out.Reason = "BLOCKED", "ANALYSIS_BATCH_NOT_AVAILABLE"
		return out, nil
	}
	var stopped, integrity bool
	var claimReason string
	var claimAfter *time.Time
	var sequence int64
	counts := &out.Counts
	err = tx.QueryRow(ctx, batchCountsSQL, id).
		Scan(&counts.Total, &counts.Matched, &counts.Ready, &counts.Zero, &counts.Blocked, &counts.Pending, &stopped, &integrity, &sequence, &claimReason, &claimAfter)
	if err != nil {
		return out, err
	}
	if counts.Total != start.Profile.ColumnCount {
		return out, analysis.ErrProfile
	}
	fileBatch := analysis.FileBatchUnit(start.Profile.UnitRef)
	if page != nil && (!fileBatch || page.Last >= counts.Total || page.ChangeSequence != sequence) {
		return out, analysis.ErrExpired
	}
	if fileBatch {
		out.Usage, err = readBatchUsage(ctx, tx, id)
		if err != nil {
			return out, err
		}
	}
	if stopped || integrity {
		out.Phase, out.Reason = "BLOCKED", "ANALYSIS_HELD"
		return out, nil
	}
	if pack == nil && claimReason != "" {
		out.Phase, out.Reason = "BLOCKED", claimReason
		if claimAfter != nil {
			out.Phase, out.NotBefore = "RUNNING", *claimAfter
		}
		return out, nil
	}
	// A persisted offer remains readable while other columns are pending.
	grouped := start.CompactSummary
	if pack != nil {
		if err = readOrCreateBatchOffer(ctx, tx, &out.Offer, start.Revision, start.Mandate.StartRef != "", page, !grouped || counts.Pending == 0, pack); err != nil {
			return out, err
		}
	}
	if out.Offer.ID != "" {
		out.Phase, out.Reason = "RUNNING", analysis.DiscoveryDecisionRequired
		return out, nil
	}
	if page != nil {
		return out, analysis.ErrExpired
	}
	var ready, working bool
	err = tx.QueryRow(ctx, `select exists(select from ouf_mcp.analysis_batch_column
		where analysis_id=$1 and state='READY_FOR_DECISION' limit 1),
		exists(select from ouf_mcp.analysis_batch_column where analysis_id=$1 and state='PENDING' limit 1)
		or exists(select from ouf_mcp.analysis_batch_column where analysis_id=$1 and state='RUNNING' limit 1)
		or exists(select from ouf_mcp.analysis_batch_column where analysis_id=$1 and state='DECIDED' limit 1)`, id).Scan(&ready, &working)
	if err != nil {
		return out, err
	}
	var decisionHold string
	if !ready && !working {
		err = tx.QueryRow(ctx, `select reason_code from ouf_mcp.analysis_batch_hold
			where analysis_id=$1 and work_stage in ('ADOPT','PROPOSE','DRAFT','REFORMULATE','VALIDATE','REVIEW_ADD','REVIEW_INSPECT')
			order by reason_code,ordinal limit 1`, id).Scan(&decisionHold)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
		err = nil
	}
	switch {
	case grouped && ready && !working:
		out.Phase, out.Reason = counts.State(), "ANALYSIS_SUMMARY"
		return out, nil
	case ready && !grouped:
		out.Phase, out.Reason = "RUNNING", "ANALYSIS_CONTINUE"
	case working:
		out.Phase, out.Reason = "RUNNING", "ANALYSIS_RUNNING"
		err = tx.QueryRow(ctx, `select review_blocked_by::text from ouf_mcp.analysis_batch_choice
			where analysis_id=$1 and review_blocked_by is not null order by review_blocked_by limit 1`, id).Scan(&out.FullReviewID)
		if err == nil {
			out.Reason = "SEM_REVIEW_BATCH_COLLECTING_LIMIT"
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			break
		}
		var due *time.Time
		var reason string
		err = tx.QueryRow(ctx, `select due_at,coalesce(wait_reason,'') from ouf_mcp.analysis_batch_column
			where analysis_id=$1 and state='PENDING' order by due_at,ordinal limit 1`, id).Scan(&due, &reason)
		if errors.Is(err, pgx.ErrNoRows) {
			err = nil
		}
		if due != nil && due.After(time.Now()) {
			out.NotBefore = *due
			if reason != "" {
				out.Reason = reason
			}
		}
	case decisionHold != "":
		out.Phase, out.Reason = "BLOCKED", decisionHold
	case counts.Blocked == counts.Total:
		out.Phase, out.Reason = "BLOCKED", "ANALYSIS_HELD"
		err = tx.QueryRow(ctx, `select outcome->>'reasonCode' from ouf_mcp.analysis_column
			where analysis_id=$1 and outcome->>'state'='BLOCKED' order by ordinal limit 1`, id).Scan(&out.Reason)
	case counts.Pending != 0:
		out.Phase, out.Reason = "BLOCKED", "ANALYSIS_HELD"
	case counts.Blocked != 0:
		out.Phase, out.Reason = "PARTIAL", "ANALYSIS_SUMMARY"
		var hold string
		err = tx.QueryRow(ctx, `select reason_code from ouf_mcp.analysis_batch_hold
			where analysis_id=$1 and reason_code in ('RETRY_BUDGET_EXHAUSTED','OUTCOME_REQUIRES_RECONCILIATION',
			'AUTHORIZATION_DENIED','ANALYSIS_AUTHORITY_UNAVAILABLE','ANALYSIS_POLICY_EPOCH_CHANGED','RETRY_WINDOW_UNAVAILABLE',
			'ANALYSIS_PROVIDER_BUDGET_EXHAUSTED')
			order by reason_code,ordinal limit 1`, id).Scan(&hold)
		if err == nil {
			out.Phase, out.Reason = "BLOCKED", hold
		} else if errors.Is(err, pgx.ErrNoRows) {
			err = nil
		}
	default:
		out.Phase, out.Reason = "COMPLETE", "ANALYSIS_SUMMARY"
	}
	if err == nil && out.Reason == "ANALYSIS_SUMMARY" {
		err = tx.QueryRow(ctx, `select
			coalesce((select r.review_batch_id::text from ouf_mcp.analysis_batch_review_item r
			where r.analysis_id=$1 and r.state='UNDER_REVIEW'
			and not exists(select 1 from ouf_mcp.analysis_batch_review_item terminal
				where terminal.analysis_id=r.analysis_id and terminal.review_batch_id=r.review_batch_id
				and terminal.state in ('PUBLISHED','CHANGES_REQUESTED','REJECTED','EXPIRED'))
			order by r.review_batch_id limit 1),''),
			single.review_arguments,coalesce(single.effect_code,'')
			from (select 1) base left join lateral (
			select d.review_arguments,d.effect_code from ouf_mcp.analysis_batch_column b join ouf_mcp.analysis_batch_choice d
			on d.analysis_id=b.analysis_id and d.command_key=b.choice_key and d.ordinal=b.ordinal
			where b.analysis_id=$1 and d.effect_code in ('SEM_REVIEW_BATCH_ITEM_TYPE_UNSUPPORTED','SEM_REVIEW_BATCH_DISABLED')
			order by b.ordinal limit 1) single on true`, id).
			Scan(&out.OpenReviewID, &out.SingleReview, &out.SingleReviewReason)
	}
	return out, err
}

func readBatchUsage(ctx context.Context, tx pgx.Tx, id string) (*analysis.BatchUsage, error) {
	var out analysis.BatchUsage
	err := tx.QueryRow(ctx, `select preview_calls,plan_calls,read_calls,wait_calls,step_calls,provider_dispatches,coalesce(provider_limit,$2)
		from ouf_mcp.analysis_batch_usage where analysis_id=$1`, id, analysis.DefaultBatchProviderDispatches).
		Scan(&out.Preview, &out.Plan, &out.Read, &out.Wait, &out.Step, &out.ProviderDispatches, &out.ProviderDispatchLimit)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	out.ChatbotCalls = out.Preview + out.Plan + out.Read + out.Wait + out.Step
	return &out, err
}

func (s *Store) RecordBatchChatCall(ctx context.Context, scope analysis.Scope, id, operation string, limit int) error {
	tag, err := s.pool.Exec(ctx, `insert into ouf_mcp.analysis_batch_usage(analysis_id,plan_calls,read_calls,wait_calls,step_calls,provider_limit)
		select p.analysis_id,($5='plan')::int,($5='read')::int,($5='wait')::int,($5='step')::int,$6
		from ouf_mcp.profile_analysis p where p.analysis_id=$1 and p.service_principal_id=$2 and p.principal_id=$3 and p.tenant_id=$4
		and p.profile->>'mode' in ('BATCH_V1','TABLE_DISCOVERY_V1') and $5 in ('plan','read','wait','step')
		on conflict(analysis_id) do update set
		plan_calls=analysis_batch_usage.plan_calls+excluded.plan_calls,
		read_calls=analysis_batch_usage.read_calls+excluded.read_calls,
		wait_calls=analysis_batch_usage.wait_calls+excluded.wait_calls,
		step_calls=analysis_batch_usage.step_calls+excluded.step_calls`, id, scope.Service, scope.Principal, scope.Tenant, operation, limit)
	if err == nil && tag.RowsAffected() != 1 {
		err = analysis.ErrScope
	}
	return err
}

func readOrCreateBatchOffer(ctx context.Context, tx pgx.Tx, offer *analysis.BatchOffer, revision int64, mandated bool, page *analysis.BatchOfferPage, create bool, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) error {
	var raw []byte
	id := offer.AnalysisID
	err := tx.QueryRow(ctx, batchActiveOfferSQL, id).Scan(&offer.ID, &offer.Revision, &raw)
	if err == nil {
		if json.Unmarshal(raw, &offer.Items) != nil || len(offer.Items) == 0 || len(offer.Items) > analysis.BatchMaxItems {
			return analysis.ErrProfile
		}
		if page != nil && slices.ContainsFunc(offer.Items, func(item analysis.BatchOfferItem) bool {
			return item.Item.Ordinal < page.First || item.Item.Ordinal > page.Last
		}) {
			return analysis.ErrBatchOfferInProgress
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if !create {
		return nil
	}
	items, err := batchReadyColumns(ctx, tx, id, mandated, page)
	if len(items) == 0 || err != nil {
		return err
	}
	offer.ID, offer.Revision, offer.Items = uuid.NewString(), revision, items
	offer.Items, err = pack(*offer)
	if err != nil {
		return err
	}
	if len(offer.Items) == 0 || len(offer.Items) > len(items) {
		return analysis.ErrProfile
	}
	ordinals := make([]int, len(offer.Items))
	for n, item := range offer.Items {
		if item.Item.Ordinal != items[n].Item.Ordinal {
			return analysis.ErrProfile
		}
		ordinals[n] = item.Item.Ordinal
	}
	raw, err = json.Marshal(offer.Items)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `insert into ouf_mcp.analysis_batch_offer(analysis_id,batch_id,revision,items)
		values($1,$2,$3,$4)`, id, offer.ID, offer.Revision, raw); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_batch_column set offered_batch_id=$2
		where analysis_id=$1 and ordinal=any($3::int[]) and state='READY_FOR_DECISION' and offered_batch_id is null`, id, offer.ID, ordinals)
	if err == nil && tag.RowsAffected() != int64(len(ordinals)) {
		err = analysis.ErrConflict
	}
	return err
}

func batchReadyColumns(ctx context.Context, tx pgx.Tx, id string, mandated bool, page *analysis.BatchOfferPage) ([]analysis.BatchOfferItem, error) {
	query, args := batchReadyColumnsSQL, []any{id}
	if page != nil {
		query, args = batchReadyPageColumnsSQL, append(args, page.First, page.Last)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]analysis.BatchOfferItem, 0, analysis.BatchMaxItems)
	firstRound := 0
	for rows.Next() {
		var item analysis.BatchOfferItem
		var metadata, candidates []byte
		var request, evidenceRequest *string
		var count *int
		var state, decisionReason string
		var round, cached, available, used int
		col := &item.Item
		if err = rows.Scan(&col.Ordinal, &col.Name, &metadata, &col.Attempt, &col.Intent, &request, &evidenceRequest,
			&count, &state, &candidates, &cached, &available, &item.EvidenceVersion, &round, &decisionReason, &used); err != nil {
			return nil, err
		}
		if len(items) == 0 {
			firstRound = round
		} else if round != firstRound {
			break
		}
		if request == nil || evidenceRequest == nil || *request != *evidenceRequest ||
			count == nil || *count != cached || item.EvidenceVersion == "" ||
			json.Unmarshal(metadata, &col.BatchColumnMetadata) != nil ||
			json.Unmarshal(candidates, &col.Candidates) != nil ||
			!((state == "NO_CANDIDATES" && *count == 0) || (state == "CANDIDATES_READY" && *count > 0)) {
			return nil, analysis.ErrProfile
		}
		col.RequestID, col.CandidateCount = *request, available
		if !col.Valid() {
			return nil, analysis.ErrProfile
		}
		col.RemainingAttempts = max(0, analysis.MaxColumnReformulations-max(used, col.Attempt-1))
		if col.CandidateCount > 0 {
			col.Allowed = append(col.Allowed, "ADOPT")
		} else {
			col.ReasonCode = "DISCOVERY_NO_CANDIDATES"
		}
		if mandated {
			col.RemainingAttempts = 0
		} else if col.RemainingAttempts > 0 {
			col.Allowed = append(col.Allowed, "REFORMULATE")
		} else {
			col.ReasonCode = "REFORMULATION_BUDGET_EXHAUSTED"
		}
		if decisionReason != "" && (col.RemainingAttempts > 0 || decisionReason != "REFORMULATION_TERM_TOO_LONG") {
			col.ReasonCode = decisionReason
		}
		col.Allowed = append(col.Allowed, "EXCLUDE")
		if decisionReason != "SEMANTIC_REVIEW_REJECTED" {
			col.Allowed = append(col.Allowed, "PROPOSE")
		} else {
			col.Allowed = slices.DeleteFunc(col.Allowed, func(s string) bool { return s == "ADOPT" })
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *Store) ReadBatchColumn(ctx context.Context, scope analysis.Scope, id, checksum, batchID string, ordinal, offset int) (analysis.BatchOffer, analysis.BatchOfferItem, error) {
	var item analysis.BatchOfferItem
	out := analysis.BatchOffer{AnalysisID: id}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, item, err
	}
	defer tx.Rollback(ctx)
	start, err := readBatchStart(ctx, tx, scope, id, checksum)
	if err != nil {
		return out, item, err
	}
	if !start.Seeded {
		return out, item, analysis.ErrScope
	}
	var raw []byte
	var held bool
	err = tx.QueryRow(ctx, `select stopped or integrity_hold from ouf_mcp.analysis_counts
		where analysis_id=$1 order by seq desc limit 1`, id).Scan(&held)
	if err != nil {
		return out, item, err
	}
	if held {
		return out, item, analysis.ErrScope
	}
	err = tx.QueryRow(ctx, batchActiveOfferSQL, id).Scan(&out.ID, &out.Revision, &raw)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && out.ID != batchID) {
		return out, item, analysis.ErrScope
	}
	if err != nil {
		return out, item, err
	}
	if json.Unmarshal(raw, &out.Items) != nil {
		return out, item, analysis.ErrProfile
	}
	for _, offered := range out.Items {
		if offered.Item.Ordinal == ordinal {
			item = offered
			break
		}
	}
	if item.Item.RequestID == "" {
		return out, item, analysis.ErrScope
	}
	var metadata, candidates []byte
	col := &item.Item
	err = tx.QueryRow(ctx, `select c.header,b.intent,b.metadata,
		jsonb_path_query_array(available.items,'$[$start to $end]',jsonb_build_object('start',$6::int,'end',$6::int+8))
		from ouf_mcp.analysis_batch_column b join ouf_mcp.analysis_column c using(analysis_id,ordinal)
		`+batchAvailableCandidates+`
		where b.analysis_id=$1 and b.ordinal=$2 and b.offered_batch_id=$3 and b.state='READY_FOR_DECISION'
		and c.request_id=$4 and b.evidence_version=$5 and b.attempt=$7 limit 1`,
		id, ordinal, batchID, col.RequestID, item.EvidenceVersion, offset, col.Attempt).
		Scan(&col.Name, &col.Intent, &metadata, &candidates)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, item, analysis.ErrScope
	}
	if err != nil {
		return out, item, err
	}
	if json.Unmarshal(metadata, &col.BatchColumnMetadata) != nil || json.Unmarshal(candidates, &col.Candidates) != nil {
		return out, item, analysis.ErrProfile
	}
	return out, item, tx.Commit(ctx)
}
