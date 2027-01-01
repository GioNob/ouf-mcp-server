package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) validBatchStorageID(ctx context.Context, scope analysis.Scope, checksum string, p analysis.Profile, epoch, id string) bool {
	if id == analysis.BatchIDForVersion(scope, p, epoch, 0) || id == analysis.BatchIDForVersion(scope, p, epoch, 1) {
		return true
	}
	// A reopened file already has its start, which proves its own name.
	start, err := s.ReadBatchStart(ctx, scope, id, checksum)
	return err == nil && start.Reopened > 0 && id == analysis.ReopenedBatchID(analysis.BatchIDForVersion(scope, p, epoch, 1), start.Reopened)
}

func seedTableDraft(ctx context.Context, tx pgx.Tx, scope analysis.Scope, checksum string, start analysis.BatchStart) error {
	pin, err := json.Marshal(start.Profile)
	if err != nil {
		return err
	}
	var count int
	err = tx.QueryRow(ctx, `with head as (
  insert into ouf_mcp.analysis_table_draft(analysis_id,review_id,total,pending,due_at,catalog_hash,review_origin)
  values($1,$2,$3,$3,transaction_timestamp(),$9,$10) returning analysis_id
 ), items as (
  insert into ouf_mcp.analysis_table_item(analysis_id,ordinal,name,metadata)
  select head.analysis_id,(h.n-1)::int,coalesce(nullif(h.name,''),'Colonna '||h.n),
    p.batch_columns->((h.n-1)::int)
  from head join ouf_mcp.analysis_preview_progress p using(analysis_id)
  cross join lateral unnest(p.headers) with ordinality h(name,n)
  where p.service_principal_id=$4 and p.principal_id=$5 and p.tenant_id=$6
  and p.manifest_checksum=any($7::char(64)[]) and p.profile=$8
  returning ordinal
 ) select count(*) from items`,
		start.ID, uuid.NewString(), start.Profile.ColumnCount, scope.Service, scope.Principal, scope.Tenant, manifest.AnalysisManifests(checksum), pin, start.TableCatalogHash, start.TableReviewOrigin).Scan(&count)
	// dt2 requires an analysis_counts row to claim a mandate for expiry.
	if err == nil && count != start.Profile.ColumnCount {
		return analysis.ErrProfile
	}
	return err
}

const tableHeadSQL = `select d.analysis_id,d.review_id::text,d.review_origin,d.revision,d.phase,d.catalog_hash,d.row_class,d.reason_code,
 d.mapping_hash,d.total,d.pending,d.semantic_required,coalesce(d.semantic_work->>'stage'='DONE',false),
 coalesce(d.semantic_work->>'batchId',''),coalesce(d.semantic_work->>'previousBatchId',''),d.semantic_work->'priorBatchIds',
 (d.semantic_work->>'staleOrdinal')::int,case when d.phase='SUBMITTED' then d.semantic_due else d.due_at end,p.created_at,p.service_principal_id,d.lease_until,
 d.phase='DRAFT' and d.arguments_hash is not null,d.row_work->'confirmedKey',d.row_work->'targetWake'
 from ouf_mcp.analysis_table_draft d join ouf_mcp.profile_analysis p using(analysis_id)
 where p.principal_id=$1 and p.tenant_id=$2 and
 (d.review_id=nullif($3,'')::uuid or ($3='' and d.analysis_id=$4 and p.service_principal_id=$5))`

func (s *Store) IsTableReviewContext(ctx context.Context, id string) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `select exists(select from ouf_mcp.analysis_table_draft where analysis_id=$1)`, id).Scan(&exists)
	return exists, err
}

func readTableHead(ctx context.Context, tx pgx.Tx, scope analysis.Scope, id, review, checksum string, lock bool) (analysis.TableDraft, error) {
	var draft analysis.TableDraft
	var due, leaseUntil *time.Time
	var requires int
	var ownerService string
	var staleOrdinal *int
	query := tableHeadSQL
	if lock {
		query += " for update of d"
	}
	err := tx.QueryRow(ctx, query, scope.Principal, scope.Tenant, review, id, scope.Service).Scan(
		&draft.AnalysisID, &draft.ReviewID, &draft.ReviewOrigin, &draft.Revision, &draft.Phase, &draft.CatalogHash, &draft.RowClass, &draft.Reason,
		&draft.MappingHash, &draft.Counts.Total, &draft.Counts.Pending, &requires, &draft.SemanticPrepared, &draft.SemanticBatchID,
		&draft.PreviousSemanticBatchID, &draft.PriorSemanticBatchIDs, &staleOrdinal, &due, &draft.Created, &ownerService, &leaseUntil, &draft.AdoptionPending, &draft.ConfirmedKey, &draft.TargetWake)
	if errors.Is(err, pgx.ErrNoRows) {
		return draft, analysis.ErrScope
	}
	if err != nil {
		return draft, err
	}
	scope.Service = ownerService
	draft.Start, err = readBatchStart(ctx, tx, scope, draft.AnalysisID, checksum)
	if due != nil {
		draft.Due = *due
	}
	if leaseUntil != nil {
		draft.LeaseUntil = *leaseUntil
	}
	draft.ProfileRef = &analysis.UnitProfileRef{ProfileID: draft.Start.Profile.ProfileID, Version: draft.Start.Profile.Version, UnitRef: draft.Start.Profile.UnitRef, SchemaHash: draft.Start.Profile.SchemaHash}
	draft.SemanticCount = requires
	draft.SemanticReviewRequired = requires > 0
	if err != nil {
		return draft, err
	}
	if draft.Reason == analysis.CSVCheckCatalog {
		var prior int
		if err = tx.QueryRow(ctx, `select d.row_work->'catalogCheck',coalesce((i.work->>'attempts')::int,(d.row_work->>'attempts')::int,0)
 from ouf_mcp.analysis_table_draft d left join ouf_mcp.analysis_table_item i on i.analysis_id=d.analysis_id and i.ordinal=(d.row_work->'catalogCheck'->>'Ordinal')::int
 where d.analysis_id=$1`, draft.AnalysisID).Scan(&draft.CatalogCheck, &prior); err != nil {
			return draft, err
		}
		if draft.CatalogCheck != nil {
			draft.CatalogCheck.Prior = min(prior, draft.CatalogCheck.Attempts)
		}
	}
	if draft.Start.CSV != nil {
		if draft.Phase == "DRAFT" {
			draft.CSVState, err = csvState(ctx, tx, draft.AnalysisID)
		}
		if err == nil && manifest.CSVMissingTermsEnabled() {
			err = readCSVTerms(ctx, tx, &draft)
		}
		if err != nil {
			return draft, err
		}
	}
	if draft.Reason == analysis.TableAssessBindingStale && staleOrdinal != nil {
		var disposition analysis.TableDisposition
		var effect analysis.TableReviewEffect
		if err = tx.QueryRow(ctx, `select disposition,effect from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
			draft.AnalysisID, *staleOrdinal).Scan(&disposition, &effect); err != nil {
			return draft, err
		}
		if effect.RefreshedAssessment != nil && time.Now().Before(effect.RefreshedAssessment.ExpiresAt) &&
			effect.Code == "TABLE_ASSESSMENT_REFRESHED" {
			draft.AllowedActions = []string{"submit"}
			return draft, nil
		}
		if disposition.Preferred != nil {
			input := disposition.Preferred.AssessmentInput(draft.AnalysisID, draft.Revision, *staleOrdinal)
			draft.StaleAssessment = &input
		}
	}
	draft.AllowedActions = []string{}
	switch draft.Phase {
	case "DRAFT":
		draft.AllowedActions = []string{"patch", "submit"}
	case "SUBMITTED":
		if draft.Reason == analysis.TableBatchDisabled {
			draft.AllowedActions = []string{"submit"}
		}
		if draft.Reason == "" && (!draft.SemanticReviewRequired || draft.SemanticPrepared) {
			draft.AllowedActions = []string{"confirm"}
		}
	}
	return draft, err
}

const tableSearchSQL = `jsonb_build_object('intent',work->'intent','reformulations',work->'reformulations','attempts',work->'attempts',
 'started',work->'started','meaningOrigin',work->'meaningOrigin','rejectedMeanings',work->'rejectedMeanings','searchCatalog',work->'searchCatalog','publishedSearch',work->'publishedSearch','searchedIntents',work->'searchedIntents')`

func (s *Store) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, review, checksum string, after, limit int, revision int64) (analysis.TableDraft, error) {
	if !scope.Valid() || after < -1 || after >= 1024 || limit < 0 || limit > analysis.BatchMaxItems+1 {
		return analysis.TableDraft{}, analysis.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return analysis.TableDraft{}, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, id, review, checksum, false)
	if err != nil {
		return draft, err
	}
	if draft.CSVState == "CHANGES_REQUESTED" || draft.Start.CSV != nil && draft.Phase == "CLASS_CHOICE" {
		head, err := csvHead(ctx, tx, id)
		if err != nil {
			return draft, err
		}
		if head != nil {
			draft.ReviewScope = head.TableScope()
		} else if draft.CSVState == "CHANGES_REQUESTED" {
			return draft, analysis.ErrExpired
		}
	}
	if revision != 0 && draft.Revision != revision {
		return draft, analysis.ErrExpired
	}
	now := time.Now()
	// The last page decides for the entire revision. Read previous pages in this
	// same repeatable snapshot without their bulk. Remove what is large instead of
	// listing what is needed: a rule that reads one more field must not see it empty.
	if draft.Start.CSV != nil && draft.Phase == "DRAFT" && limit > 0 && after >= 0 && after+limit >= draft.Counts.Total {
		rows, err := tx.Query(ctx, `select ordinal,name,
		 (disposition-'alternatives')#-'{preferred,evidence}',
		 jsonb_build_object('reformulations',work->'reformulations','attempts',work->'attempts','started',work->'started')
		 from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal<=$2 order by ordinal`, draft.AnalysisID, after)
		if err != nil {
			return draft, err
		}
		var item analysis.TableItem
		var state analysis.TableWorkState
		_, err = pgx.ForEachRow(rows, []any{&item.Ordinal, &item.Name, &item.Disposition, &state}, func() error {
			draft.CSVPrevious.Observe(draft.Start.CSV, item.Ordinal, item.Name, item.Disposition.CSVDisposition(), state.RemainingSearches(now))
			item.Disposition = analysis.TableDisposition{}
			state = analysis.TableWorkState{}
			return nil
		})
		if err != nil {
			return draft, err
		}
	}
	const itemSQL = `select ordinal,name,metadata,disposition,` + tableSearchSQL + `||jsonb_build_object('sources',case when ` + csvMeaningOpenSQL + ` then work->'sources' end),coalesce(work->>'discoveryBinding','')<>''
 from ouf_mcp.analysis_table_item where analysis_id=$1`
	scanItem := func(row pgx.CollectableRow) (analysis.TableItem, error) {
		var item analysis.TableItem
		var metadata analysis.BatchPreviewColumn
		var state analysis.TableWorkState
		var requested bool
		if err := row.Scan(&item.Ordinal, &item.Name, &metadata, &item.Disposition, &state, &requested); err != nil {
			return item, err
		}
		if draft.Start.CSV != nil {
			item.Disposition = item.Disposition.CSVDisposition()
		}
		item.OriginalIntent, item.Sources = metadata.Intent, state.Sources
		item.RejectedMeanings = state.RejectedMeanings
		item.DataType = metadata.DataType
		item.AccessLabel, item.Examples = metadata.AccessLabel, []json.RawMessage{}
		item.RemainingAttempts = max(0, analysis.MaxColumnReformulations-state.Reformulations)
		if state.Reformulations == 0 && !requested {
			item.RemainingAttempts = analysis.MaxColumnReformulations + 1
		}
		if draft.Start.CSV != nil && draft.Phase == "DRAFT" && draft.RowClass.ClassRef != "" && draft.Start.CSV.Searchable(item.Disposition) {
			item.RemainingAttempts = state.RemainingSearches(now)
			item.SearchedIntents = state.CSVHistory(item.Name)
			if item.Disposition.Kind == "OPEN" && item.Disposition.Reason == "" {
				item.Disposition.Reason = analysis.CSVUnmatchedReason
			}
		}
		item.EvidenceRefs = []string{}
		if item.Disposition.Preferred != nil && item.Disposition.Preferred.AssessRef != "" {
			item.EvidenceRefs = append(item.EvidenceRefs, item.Disposition.Preferred.AssessRef)
		}
		return item, nil
	}
	rows, err := tx.Query(ctx, itemSQL+` and ordinal>$2 order by ordinal limit $3`, draft.AnalysisID, after, limit)
	if err != nil {
		return draft, err
	}
	draft.Items, err = pgx.CollectRows(rows, scanItem)
	if err == nil && draft.Start.CSV != nil && draft.Phase == "DRAFT" && limit > 0 && len(draft.Items) < draft.Counts.Total {
		// Decision scope is the revision, independent of the display cursor.
		// Consult unfinished labels before returning further ready offers.
		rows, err = tx.Query(ctx, itemSQL+` and (ordinal<=$2 or ordinal>$3)
		 and (disposition->>'reasonCode' in ($4,$5,'CSV_LABEL_MATCH') or
		      (disposition->>'reasonCode'=$6 and not (disposition ? 'meaningOptions')))
		 order by (disposition->>'reasonCode'=$4),ordinal limit $7`, draft.AnalysisID, after, after+limit, analysis.CSVMeaningRequired, analysis.CSVMeaningLookup, analysis.CSVMeaningChosen, analysis.BatchMaxItems)
		if err != nil {
			return draft, err
		}
		draft.OtherMeanings, err = pgx.CollectRows(rows, scanItem)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	return draft, err
}

func (s *Store) ApplyTableCommand(ctx context.Context, scope analysis.Scope, id, review, checksum string, command analysis.TableCommand, now time.Time) (analysis.TableReceipt, error) {
	var receipt analysis.TableReceipt
	if !scope.Valid() || !analysis.ValidTableCommandKey(command.Key) || command.Revision < 1 || len(command.Changes) > analysis.OtherWordsWidth {
		return receipt, analysis.ErrInvalid
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return receipt, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, id, review, checksum, true)
	if err != nil {
		return receipt, err
	}
	if (draft.Start.Mandate.State != "ACTIVE" || now.UnixMilli() >= draft.Start.Mandate.BoundView().ExpiresAtMs) && draft.Phase != "CONFIRMED" {
		return receipt, analysis.ErrScope
	}
	if !command.ValidWidth(draft.Start.CSV) {
		return receipt, analysis.ErrInvalid
	}
	fingerprintInput, err := json.Marshal(struct {
		AnalysisID, Action string
		Command            analysis.TableCommand
	}{draft.AnalysisID, command.Action, command})
	if err != nil {
		return receipt, analysis.ErrInvalid
	}
	fingerprint, err := analysis.BatchArgumentsHash(fingerprintInput)
	if err != nil {
		return receipt, analysis.ErrInvalid
	}
	err = tx.QueryRow(ctx, `select receipt from ouf_mcp.analysis_table_receipt
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and command_key=$4 and fingerprint=$5`,
		scope.Service, scope.Principal, scope.Tenant, command.Key, fingerprint).Scan(&receipt)
	if err == nil {
		return receipt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	var used bool
	if err = tx.QueryRow(ctx, `select exists(select from ouf_mcp.analysis_table_receipt
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and command_key=$4)`,
		scope.Service, scope.Principal, scope.Tenant, command.Key).Scan(&used); err != nil {
		return receipt, err
	}
	if used {
		return receipt, analysis.ErrKeyReuse
	}
	if command.Revision != draft.Revision || draft.Phase == "CONFIRMED" || draft.AdoptionPending || now.Before(draft.LeaseUntil) {
		return receipt, analysis.ErrConflict
	}
	var current *analysis.CSVRevision
	if draft.Start.CSV != nil {
		if command.Action != "decide" || draft.Terms != nil && draft.Terms.Active() {
			return receipt, analysis.ErrConflict
		}
		current, err = csvHead(ctx, tx, draft.AnalysisID)
		if err != nil {
			return receipt, err
		}
		if current != nil && !analysis.CSVEditable(current.State) {
			return receipt, analysis.ErrConflict
		}
		if current != nil && !current.AllowsTableChanges(command.Choice, command.Changes) {
			return receipt, analysis.ErrConflict
		}
	}
	if command.Choice != nil {
		err = applyTableClass(ctx, tx, &draft, *command.Choice, now)
	} else {
		switch command.Action {
		case "decide", "patch":
			if draft.Phase != "DRAFT" || len(command.Changes) == 0 || draft.RowClass.Pipeline.Pending() {
				return receipt, analysis.ErrConflict
			}
			receipt.Outcomes, err = applyTableChanges(ctx, tx, &draft, current, command.Changes, now)
		case "submit":
			if draft.Phase == "SUBMITTED" && command.ResubmitBatchID != "" {
				err = resubmitTableReview(ctx, tx, draft, scope.Service, command, now)
				receipt.PreviousSemanticBatchID = command.ResubmitBatchID
				break
			}
			if draft.Phase == "SUBMITTED" && draft.Reason == analysis.TableBatchDisabled && command.ResumeVerified {
				err = resumeTableReview(ctx, tx, draft, scope.Service, now)
				break
			}
			if draft.Phase == "SUBMITTED" && draft.Reason == analysis.TableAssessBindingStale && command.ResumeVerified {
				err = resumeTableReviewAssessment(ctx, tx, draft, scope.Service, now)
				break
			}
			err = submitTableMapping(ctx, tx, &draft, now)
			if err == nil && draft.SemanticReviewRequired {
				err = seedTableReviewEffects(ctx, tx, draft.AnalysisID, scope.Service, now)
			}
		case "confirm":
			if draft.Phase != "SUBMITTED" || command.MappingHash != draft.MappingHash || command.MappingHash == "" {
				return receipt, analysis.ErrConflict
			}
			if err = confirmTableMapping(ctx, tx, &draft, command.VerifiedPublications); err != nil {
				return receipt, err
			}
			draft.Phase = "CONFIRMED"
		default:
			return receipt, analysis.ErrInvalid
		}
	}
	if err != nil {
		return receipt, err
	}
	// A verified submission or a fresh class/column queue must not inherit
	// the previous phase's pre-dispatch wait. Replays returned above.
	if command.Action == "submit" || draft.Phase == "ROW_CLASSES" || draft.Phase == "DISCOVERY" {
		if err = resetClaim(ctx, tx, draft.AnalysisID); err != nil {
			return receipt, err
		}
	}
	receipt.Repeated = draft.CSVRepeated
	receipt.AnalysisID, receipt.ReviewID, receipt.Revision, receipt.Phase = draft.AnalysisID, draft.ReviewID, draft.Revision+1, draft.Phase
	tag, err := tx.Exec(ctx, `insert into ouf_mcp.analysis_table_receipt
 (service_principal_id,principal_id,tenant_id,command_key,analysis_id,fingerprint,receipt)
 values($1,$2,$3,$4,$5,$6,$7) on conflict do nothing`, scope.Service, scope.Principal, scope.Tenant, command.Key, draft.AnalysisID, fingerprint, receipt)
	if err != nil {
		return receipt, err
	}
	if tag.RowsAffected() != 1 {
		return receipt, analysis.ErrKeyReuse
	}
	// In SUBMITTED, draft.Due reflects semantic_due, which the review effects update.
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase=$2,revision=revision+1,row_class=$3,pending=$4,
 due_at=case when $2 in ('DISCOVERY','ROW_CLASSES') then $5::timestamptz end,mapping_hash=$6,semantic_required=(select count(*) from ouf_mcp.analysis_table_item
 where analysis_id=$1 and disposition->>'kind' in ('CANDIDATE','PROPOSE'))
 where analysis_id=$1 and revision=$7`, draft.AnalysisID, draft.Phase, draft.RowClass, draft.Counts.Pending, batchTimestamp(draft.Due), draft.MappingHash, draft.Revision)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return receipt, err
}

func applyTableClass(ctx context.Context, tx pgx.Tx, draft *analysis.TableDraft, choice analysis.TableClassChoice, now time.Time) error {
	if draft.Phase != "CLASS_CHOICE" && draft.Phase != "DRAFT" {
		return analysis.ErrConflict
	}
	live := draft.Start.CSV != nil && manifest.CSVMissingTermsEnabled()
	switch choice.Action {
	case "SELECT":
		found := false
		for _, c := range draft.RowClass.Candidates {
			found = found || c.ClassRef == choice.ClassRef && (draft.Start.CSV == nil || draft.Start.CSV.UsableClass(c))
		}
		if !found {
			if live && draft.CSVClassSearch() && analysis.ValidCSVClassIRI(choice.ClassRef) {
				return queueCSVClassSearch(ctx, tx, draft, choice.ClassRef, "classLookup", now)
			}
			if live {
				return analysis.ErrCSVClassNotOffered
			}
			return analysis.ErrInvalid
		}
	case "ABSTAIN":
		if choice.ClassRef != "" {
			return analysis.ErrInvalid
		}
	default:
		return analysis.ErrInvalid
	}
	if len(choice.Reason) > 2048 {
		return analysis.ErrInvalid
	}
	if live && choice.Action == "ABSTAIN" {
		// Without a reason the choice would only discard the current class.
		hint := strings.Join(strings.Fields(choice.Reason), " ")
		if hint == "" || len(hint) > manifest.CSVClassReasonBytes {
			return analysis.ErrCSVClassReason
		}
		if draft.RowClass.Repeated(hint) {
			return analysis.ErrCSVClassRepeated
		}
		return queueCSVClassSearch(ctx, tx, draft, hint, "intent", now)
	}
	if live {
		draft.RowClass.SelectCSVClass(choice.ClassRef)
	}
	previous := draft.RowClass.ClassRef
	if previous != choice.ClassRef {
		draft.RowClass.Pipeline = nil
		draft.RowClass.MeaningRetry = nil
	}
	if draft.Start.CSV != nil && previous != "" && previous != choice.ClassRef && !slices.Contains(draft.RowClass.TriedClasses, previous) {
		draft.RowClass.TriedClasses = append(draft.RowClass.TriedClasses, previous)
	}
	draft.RowClass.ClassRef, draft.RowClass.State, draft.RowClass.Reason = choice.ClassRef, choice.Action, choice.Reason
	if draft.Phase == "DRAFT" && previous == choice.ClassRef {
		return nil
	}
	draft.Phase, draft.Due, draft.Counts.Pending = "DRAFT", time.Time{}, 0
	disposition := analysis.TableDisposition{Kind: "OPEN", ReasonCode: "ROW_CLASS_REQUIRED"}
	var due *time.Time
	if choice.ClassRef != "" {
		disposition.ReasonCode = "EVIDENCE_PENDING"
		due = &now
	}
	// Keep exclusions and retry history, never evidence from another domain.
	if draft.Start.CSV != nil {
		if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set
 work=work-ARRAY['stage','requestId','requestHash','discoveryBinding','completedCount','ownerEnd','options','assessments','sources','intent','publishedSearch']
 where analysis_id=$1 and disposition->>'kind'='EXCLUDE'`, draft.AnalysisID); err != nil {
			return err
		}
	}
	if draft.Terms != nil && !draft.Terms.Active() && draft.Start.CSV != nil && manifest.CSVMissingTermsEnabled() {
		items, err := tableReviewItems(ctx, tx, draft.AnalysisID)
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.Disposition.Kind == "EXCLUDE" || item.Disposition.Kind == "NATIVE_KEY" {
				continue
			}
			work := item.RecheckClass(draft.Start.CSV.Pin, choice.ClassRef)
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3,work=$4,due_at=$5 where analysis_id=$1 and ordinal=$2`, draft.AnalysisID, item.Ordinal, disposition, work, due); err != nil {
				return err
			}
			if due != nil {
				draft.Phase, draft.Due, draft.Counts.Pending = "DISCOVERY", now, draft.Counts.Pending+1
			}
		}
		return nil
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$2,
 work=(work-ARRAY['stage','requestId','requestHash','discoveryBinding','completedCount','ownerEnd','options','assessments','sources','intent','publishedSearch']) ||
   case when $3::timestamptz is null then '{}'::jsonb else jsonb_build_object('stage','PUBLISHED') end,due_at=$3
 where analysis_id=$1 and disposition->>'kind' not in ('EXCLUDE','NATIVE_KEY')`, draft.AnalysisID, disposition, due)
	if err == nil && due != nil && tag.RowsAffected() > 0 {
		draft.Phase, draft.Due, draft.Counts.Pending = "DISCOVERY", now, int(tag.RowsAffected())
	}
	return err
}

func queueCSVClassSearch(ctx context.Context, tx pgx.Tx, draft *analysis.TableDraft, hint, field string, now time.Time) error {
	draft.Phase, draft.Due, draft.Counts.Pending = "ROW_CLASSES", now, draft.Counts.Total
	if field == "intent" {
		draft.RowClass = analysis.TableRowClass{}
	}
	_, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set
 row_work=(row_work-ARRAY['intent','classLookup']) || jsonb_build_object($2::text,$3::text)
 where analysis_id=$1`, draft.AnalysisID, field, hint)
	return err
}

func applyTableChanges(ctx context.Context, tx pgx.Tx, draft *analysis.TableDraft, review *analysis.CSVRevision, changes []analysis.TableChange, now time.Time) ([]analysis.TableChangeOutcome, error) {
	if len(changes) == 1 && changes[0].Action == "SELECT_ROW_CLASS" && changes[0].Ordinal == nil {
		return nil, applyTableClass(ctx, tx, draft, analysis.TableClassChoice{Action: "SELECT", ClassRef: changes[0].ClassRef}, now)
	}
	outcomes := make([]analysis.TableChangeOutcome, 0, len(changes))
	var columns []analysis.TableReviewItem
	var reading analysis.CSVReading
	if draft.Start.CSV != nil {
		items, err := tableReviewItems(ctx, tx, draft.AnalysisID)
		if err != nil {
			return nil, err
		}
		reading, columns = draft.CSVProperties(items, review)
		if review != nil {
			draft.ReviewScope = review.TableScope()
		}
		if draft.Terms != nil {
			draft.Terms.ReviewScope = draft.ReviewScope
		}
		if len(columns) != draft.Counts.Total {
			return nil, analysis.ErrConflict
		}
		if review == nil {
			draft.AskedOtherWords(items, changes, now)
		}
	}
	seen := make(map[int]bool, len(changes))
	for _, c := range changes {
		if c.Ordinal == nil || *c.Ordinal < 0 || *c.Ordinal >= draft.Counts.Total || seen[*c.Ordinal] || len(c.Reason) > 2048 {
			return nil, analysis.ErrInvalid
		}
		ordinal := *c.Ordinal
		seen[ordinal] = true
		var disposition analysis.TableDisposition
		var state analysis.TableWorkState
		var name string
		if err := tx.QueryRow(ctx, `select disposition,work,name from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
			draft.AnalysisID, ordinal).Scan(&disposition, &state, &name); err != nil {
			return nil, err
		}
		if draft.Start.CSV.ReviewMeanings() && c.Action != "REFORMULATE" {
			return nil, analysis.ErrInvalid
		}
		// With the review in the card, a search from the chat refuses nothing:
		// the chat neither shows the proposals nor asks for a reason.
		meaning := draft.Start.CSV != nil && !draft.Start.CSV.ReviewMeanings() && disposition.NeedsMeaning()
		if meaning && (disposition.ReasonCode != analysis.CSVMeaningRequired || strings.TrimSpace(c.Reason) == "" || len([]rune(c.Reason)) > 400 || c.Action != "ADOPT" && c.Action != "REFORMULATE" && c.Action != "EXCLUDE" && c.Action != "REOPEN") {
			return nil, analysis.ErrInvalid
		}
		if columns != nil {
			disposition = disposition.CSVDisposition()
		} else if disposition.Kind == "GROUP" {
			if c.Action != "REOPEN" || disposition.Group == nil {
				return nil, analysis.ErrConflict
			}
			if err := reopenTableGroup(ctx, tx, *draft, *disposition.Group, ordinal, c.Reason, seen); err != nil {
				return nil, err
			}
			outcomes = append(outcomes, analysis.TableChangeOutcome{Ordinal: ordinal, Status: "RECORDED"})
			continue
		}
		var due *time.Time
		outcome := analysis.TableChangeOutcome{Ordinal: ordinal, Status: "RECORDED"}
		switch c.Action {
		case "ADOPT", "SELECT_ALTERNATIVE":
			if meaning {
				selected, ok := disposition.ChooseMeaning(state, draft.Terms, c, now)
				if !ok {
					return nil, analysis.ErrConflict
				}
				disposition = selected
				break
			}
			if j := draft.Terms; j != nil && !j.Active() && manifest.CSVMissingTermsEnabled() {
				var ok bool
				if len(j.CatalogChoices()) > 0 {
					if j.Command.ExpectedRevision != draft.Revision || len(changes) != 1 {
						return nil, analysis.ErrConflict
					}
					ok = j.ApplyCatalogChoice(ordinal, c.AssessRef, c.Reason, columns...)
					if ok {
						if len(j.Repeated) == 2 {
							draft.CSVRepeated = j.Repeated
							if j.Repeated[1].Ordinal == ordinal {
								outcome.Status, outcome.ReasonCode = "REJECTED", analysis.ErrCSVPropertyRepeated.Error()
								outcomes = append(outcomes, outcome)
								continue
							}
						}
						if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, draft.AnalysisID, j); err != nil {
							return nil, err
						}
						outcomes = append(outcomes, outcome)
						continue
					}
				} else {
					disposition, ok = j.SelectFIT(state, ordinal, c.AssessRef, now)
				}
				if !ok {
					outcome.Status, outcome.ReasonCode = "REJECTED", "TABLE_ASSESSMENT_REQUIRED"
					outcomes = append(outcomes, outcome)
					continue
				}
				break
			}
			var found *analysis.TableCandidate
			for _, a := range state.Assessments {
				if a.AssessRef == c.AssessRef && a.Verdict == "FIT" && now.Before(a.ExpiresAt) {
					found = &a
					break
				}
			}
			if found == nil || columns != nil && found.Group != nil {
				outcome.Status, outcome.ReasonCode = "REJECTED", "TABLE_ASSESSMENT_REQUIRED"
				outcomes = append(outcomes, outcome)
				continue
			}
			if found.Group != nil {
				if err := applyTableGroup(ctx, tx, *draft, ordinal, *found, seen); err != nil {
					return nil, err
				}
				outcomes = append(outcomes, outcome)
				continue
			}
			if list := found.Codelist; list != nil && !list.Hypothesis() {
				if !list.Valid() {
					return nil, analysis.ErrInvalid
				}
				disposition = analysis.TableDisposition{Kind: "CODELIST", Preferred: found, CodelistRef: list.CodelistRef, ValueMapRef: list.ValueMapRef,
					Matched: list.Matched, Unmatched: list.Unmatched, Ambiguous: list.Ambiguous, UnmatchedPolicy: list.UnmatchedPolicy}
				if csv := draft.Start.CSV; csv != nil {
					disposition.Publication = csv.OriginalProperty(*found, state.Sources)
				}
				break
			}
			if draft.Start.CSV != nil {
				selected, ok := (analysis.CSVTerms{}).SelectFIT(state, ordinal, c.AssessRef, now)
				if !ok {
					return nil, analysis.ErrConflict
				}
				disposition = selected
				break
			}
			options := make([]analysis.TableCandidate, 0, len(state.Assessments))
			for _, a := range state.Assessments {
				if a.AssessRef != c.AssessRef {
					options = append(options, a)
				}
			}
			disposition = analysis.TableDisposition{Kind: "CANDIDATE", Preferred: found, Alternatives: options}
			for _, source := range state.Sources {
				if found.Origin.TermRef != "" && source.TermRef == found.Origin.TermRef &&
					source.RequestID == "" && source.Publication != nil {
					disposition.Kind, disposition.Publication = "PUBLISHED", source.Publication
					break
				}
			}
		case "EXCLUDE":
			if strings.TrimSpace(c.Reason) == "" {
				return nil, analysis.ErrInvalid
			}
			targets := map[int]bool{}
			for _, target := range c.TargetOrdinals {
				if target < 0 || target >= draft.Counts.Total || target == ordinal || targets[target] {
					return nil, analysis.ErrInvalid
				}
				targets[target] = true
			}
			disposition = analysis.TableDisposition{Kind: "EXCLUDE", ReasonCode: "EXCLUDED_BY_REVIEW", Reason: c.Reason, TargetOrdinals: c.TargetOrdinals}
			if meaning {
				disposition.ReasonCode = analysis.CSVMeaningExcluded
			}
		case "REOPEN":
			if meaning && !draft.RowClass.Pipeline.Reject(ordinal, &state, disposition) {
				return nil, analysis.ErrConflict
			}
			disposition = analysis.TableDisposition{Kind: "OPEN", ReasonCode: "CHANGES_REQUESTED", Reason: c.Reason}
		case "PROPOSE":
			if draft.Start.CSV != nil {
				// No THS path can approve a term written in the chat.
				return nil, analysis.ErrCSVLocalTerm
			}
			if len(c.Proposal) == 0 || len(c.Proposal) > 8<<10 || !analysis.ValidEvidenceJSON(c.Proposal) {
				return nil, analysis.ErrInvalid
			}
			disposition = analysis.TableDisposition{Kind: "PROPOSE", Proposal: c.Proposal, ReasonCode: "PROPOSAL_SELECTED"}
		case "NATIVE_KEY":
			if draft.Start.CSV != nil {
				return nil, analysis.ErrInvalid
			}
			var meta analysis.BatchPreviewColumn
			if err := tx.QueryRow(ctx, `select metadata from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`, draft.AnalysisID, ordinal).Scan(&meta); err != nil {
				return nil, err
			}
			if meta.KeyEvidence == nil || !meta.KeyEvidence.FullUnique() {
				return nil, analysis.ErrInvalid
			}
			disposition = analysis.TableDisposition{Kind: "NATIVE_KEY", KeyRef: "sha256:" + analysis.Digest([]any{draft.ProfileRef, ordinal, meta.KeyEvidence}), KeyEvidence: meta.KeyEvidence}
		case "REFORMULATE":
			if draft.RowClass.ClassRef == "" {
				outcome.Status, outcome.ReasonCode = "REJECTED", "TABLE_REFORMULATION_UNAVAILABLE"
			} else if draft.Start.CSV != nil {
				state = state.WithCSVExclusions(draft.Start.CSV.Pin, draft.Terms)
				state = state.CSVReformulate(name, c.Intent, now, &outcome)
				if outcome.Status == "RECORDED" {
					state.SearchDomain = draft.LinkedSearchClass(name)
				}
				if meaning && outcome.Status == "RECORDED" {
					state.RejectMeanings(disposition)
				}
			} else if !state.CanReformulate(c.Intent, now) {
				outcome.Status, outcome.ReasonCode = "REJECTED", "TABLE_REFORMULATION_UNAVAILABLE"
			} else {
				state = analysis.TableWorkState{Stage: analysis.BatchRequest, Intent: analysis.NormalizeBatchIntent(c.Intent), PublishedSearch: state.PublishedSearch, Attempts: state.Attempts, Started: state.Started, Reformulations: state.Reformulations + 1}
			}
			if outcome.Status == "REJECTED" {
				outcomes = append(outcomes, outcome)
				continue
			}
			due = &now
			draft.Phase, draft.Due, draft.Counts.Pending = "DISCOVERY", now, draft.Counts.Pending+1
			disposition = analysis.TableDisposition{Kind: "OPEN", ReasonCode: "EVIDENCE_PENDING", Reason: c.Reason}
		default:
			return nil, analysis.ErrInvalid
		}
		if columns != nil {
			if pair := reading.PropertyConflict(columns, ordinal, disposition); pair != nil {
				draft.CSVRepeated = pair
				loser := pair[1].Ordinal
				if draft.ReviewScope.BlocksProperty(pair, ordinal) {
					outcome.Status, outcome.ReasonCode = "REJECTED", analysis.ErrCSVPropertyRepeated.Error()
					outcomes = append(outcomes, outcome)
					continue
				}
				open := analysis.TableDisposition{Kind: "OPEN", ReasonCode: analysis.ErrCSVPropertyRepeated.Error()}
				if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2`, draft.AnalysisID, loser, open); err != nil {
					return nil, err
				}
				columns[loser].Disposition = open
				for n := range outcomes {
					if outcomes[n].Ordinal == loser {
						outcomes[n].Status, outcomes[n].ReasonCode = "REJECTED", analysis.ErrCSVPropertyRepeated.Error()
					}
				}
			}
			columns[ordinal].Disposition = disposition
		}
		if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3,work=$4,due_at=$5 where analysis_id=$1 and ordinal=$2`,
			draft.AnalysisID, ordinal, disposition, state, due); err != nil {
			return nil, err
		}
		outcomes = append(outcomes, outcome)
	}
	_, err := tx.Exec(ctx, `with key_positions as (
 select ordinal,row_number() over(order by ordinal)-1 as pos from ouf_mcp.analysis_table_item
 where analysis_id=$1 and disposition->>'kind'='NATIVE_KEY'
 ) update ouf_mcp.analysis_table_item i set disposition=jsonb_set(i.disposition,'{keyPosition}',to_jsonb(p.pos))
 from key_positions p where i.analysis_id=$1 and i.ordinal=p.ordinal
 and i.disposition->'keyPosition' is distinct from to_jsonb(p.pos)`, draft.AnalysisID)
	return outcomes, err
}

func applyTableGroup(ctx context.Context, tx pgx.Tx, draft analysis.TableDraft, anchor int, selected analysis.TableCandidate, seen map[int]bool) error {
	group := selected.Group
	if group == nil || !group.Valid(anchor, draft.RowClass.ClassRef) || !slices.Equal(group.Path, selected.Path) ||
		analysis.Digest(group.Transform) != analysis.Digest(selected.Transform) {
		return analysis.ErrInvalid
	}
	for _, member := range group.Members {
		if member.Ordinal >= draft.Counts.Total || member.Ordinal != anchor && seen[member.Ordinal] {
			return analysis.ErrConflict
		}
		var prior analysis.TableDisposition
		if err := tx.QueryRow(ctx, `select disposition from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
			draft.AnalysisID, member.Ordinal).Scan(&prior); err != nil {
			return err
		}
		if prior.Kind == "EXCLUDE" || prior.Kind == "NATIVE_KEY" || prior.Kind == "GROUP" {
			return analysis.ErrConflict
		}
		seen[member.Ordinal] = true
	}
	for _, member := range group.Members {
		d := analysis.TableDisposition{Kind: "GROUP", GroupRef: group.Ref, Group: group, Role: member.Role, Preferred: &selected}
		if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2`,
			draft.AnalysisID, member.Ordinal, d); err != nil {
			return err
		}
	}
	return nil
}

func reopenTableGroup(ctx context.Context, tx pgx.Tx, draft analysis.TableDraft, group analysis.TableGroup, anchor int, reason string, seen map[int]bool) error {
	for _, member := range group.Members {
		if member.Ordinal != anchor && seen[member.Ordinal] {
			return analysis.ErrConflict
		}
		seen[member.Ordinal] = true
		d := analysis.TableDisposition{Kind: "OPEN", ReasonCode: "CHANGES_REQUESTED", Reason: reason}
		tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$4
   where analysis_id=$1 and ordinal=$2 and disposition->>'groupRef'=$3`, draft.AnalysisID, member.Ordinal, group.Ref, d)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return analysis.ErrConflict
		}
	}
	return nil
}

func submitTableMapping(ctx context.Context, tx pgx.Tx, draft *analysis.TableDraft, now time.Time) error {
	if draft.Phase != "DRAFT" {
		return analysis.ErrConflict
	}
	rows, err := tx.Query(ctx, `select disposition from ouf_mcp.analysis_table_item where analysis_id=$1 order by ordinal`, draft.AnalysisID)
	if err != nil {
		return err
	}
	mapping, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (analysis.TableDisposition, error) {
		var d analysis.TableDisposition
		err := row.Scan(&d)
		return d, err
	})
	if err != nil {
		return err
	}
	for _, d := range mapping {
		if d.Kind == "GROUP" && (d.Group == nil || !d.Group.Executable()) ||
			d.Kind == "CODELIST" && (d.Preferred == nil || d.Preferred.Codelist == nil || !d.Preferred.Codelist.Executable()) ||
			d.Kind == "CANDIDATE" && d.Preferred != nil && (d.Preferred.Group != nil || d.Preferred.Codelist != nil) {
			return analysis.ErrTableMappingUnsupported
		}
		if d.Kind == "OPEN" || (d.Preferred != nil && !now.Before(d.Preferred.ExpiresAt)) {
			return analysis.ErrConflict
		}
	}
	draft.MappingHash = "sha256:" + analysis.Digest([]any{draft.ProfileRef, draft.CatalogHash, draft.RowClass.ClassRef, mapping})
	draft.Phase = "SUBMITTED"
	return nil
}
