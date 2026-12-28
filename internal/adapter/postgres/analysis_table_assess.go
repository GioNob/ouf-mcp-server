package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// In DRAFT, arguments_hash binds a pending adoption to its command and actor.
// The lease limits one execution; only a settled outcome clears the binding.
func (s *Store) BeginTableAdoption(ctx context.Context, draft analysis.TableDraft, binding string, until time.Time) (string, bool, error) {
	m := draft.Start.Mandate
	fence := uuid.NewString()
	var reconcile bool
	guard := ""
	if draft.Start.CSV != nil && manifest.CSVMissingTermsEnabled() {
		guard = " and (d.csv_terms is null or d.csv_terms->>'Stage'='CHANGE')"
	}
	err := s.pool.QueryRow(ctx, `with eligible as (
 select d.analysis_id,d.arguments_hash is not null as pending
 from ouf_mcp.analysis_table_draft d join ouf_mcp.analysis_batch_mandate m using(analysis_id)
 where d.analysis_id=$1 and d.phase='DRAFT' and d.revision=$4
 `+guard+`
 and (d.arguments_hash is null or d.arguments_hash=$9)
 and (d.lease_until is null or d.lease_until<=clock_timestamp())
 and $3::timestamptz>clock_timestamp() and $3<=to_timestamp($7::bigint/1000.0)
 and m.state='ACTIVE' and m.generation=$5 and m.mandate_ref::text=$6 and m.mandate_binding=$8
 for update of d,m
 ) update ouf_mcp.analysis_table_draft d set fence=$2,lease_until=$3,arguments_hash=$9
 from eligible e where d.analysis_id=e.analysis_id returning e.pending`,
		draft.AnalysisID, fence, until, draft.Revision, m.Generation, m.Ref, m.BoundView().ExpiresAtMs, m.Binding, binding).Scan(&reconcile)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrConflict
	}
	if err != nil {
		return "", false, err
	}
	return fence, reconcile, nil
}

func (s *Store) FinishTableAdoption(ctx context.Context, id, fence string) error {
	_, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set fence=null,lease_until=null,arguments_hash=null
 where analysis_id=$1 and phase='DRAFT' and fence=$2`, id, fence)
	return err
}

func (s *Store) ReadTableAdoptionCandidate(ctx context.Context, scope analysis.Scope, checksum, analysisID, ref string) (analysis.TableDraft, int, analysis.TableCandidate, error) {
	var candidate analysis.TableCandidate
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return analysis.TableDraft{}, 0, candidate, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, analysisID, "", checksum, false)
	if err != nil {
		return draft, 0, candidate, err
	}
	if draft.Phase != "DRAFT" || draft.CSVState != "" && !analysis.CSVEditable(draft.CSVState) {
		return draft, 0, candidate, analysis.ErrConflict
	}
	rows, err := tx.Query(ctx, `select i.ordinal, receipt from ouf_mcp.analysis_table_item i
 cross join lateral jsonb_array_elements(i.work->'assessments') as evidence(receipt)
 where i.analysis_id=$1 and receipt->>'assessRef'=$2 limit 2`, analysisID, ref)
	if err != nil {
		return draft, 0, candidate, err
	}
	type match struct {
		ordinal   int
		candidate analysis.TableCandidate
	}
	matches, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (match, error) {
		var m match
		err := row.Scan(&m.ordinal, &m.candidate)
		return m, err
	})
	if err != nil {
		return draft, 0, candidate, err
	}
	if len(matches) != 1 {
		return draft, 0, candidate, analysis.ErrScope
	}
	return draft, matches[0].ordinal, matches[0].candidate, tx.Commit(ctx)
}

func (s *Store) ReadTableAssessmentTarget(ctx context.Context, scope analysis.Scope, checksum string, input *analysis.TableAssessInput) (analysis.TableDraft, analysis.TableWorkItem, analysis.TableWorkOption, error) {
	var item analysis.TableWorkItem
	var source analysis.TableWorkOption
	in := *input
	if !in.Valid() {
		return analysis.TableDraft{}, item, source, analysis.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return analysis.TableDraft{}, item, source, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, in.AnalysisID, "", checksum, false)
	if err != nil {
		return draft, item, source, err
	}
	if draft.CSVState != "" && !analysis.CSVEditable(draft.CSVState) || draft.Revision != in.ExpectedRevision || draft.AdoptionPending {
		return draft, item, source, analysis.ErrConflict
	}
	err = tx.QueryRow(ctx, `select ordinal,name,metadata,work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
		in.AnalysisID, in.Target.Ordinal).Scan(&item.Ordinal, &item.Name, &item.Metadata, &item.State)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrInvalid
	}
	if err != nil {
		return draft, item, source, err
	}
	if in.Target.TargetRef != "" {
		resolved, ok := resolveTableAssessmentTarget(draft, item, in)
		if !ok || !resolved.Valid() {
			return draft, item, source, analysis.ErrConflict
		}
		in = resolved
	}
	if !tableAssessmentTargetMatches(draft, in) {
		return draft, item, source, analysis.ErrConflict
	}
	if in.Target.SubjectRef != draft.RowClass.ClassRef {
		return draft, item, source, analysis.ErrInvalid
	}
	c := in.Candidate
	ordinal := -1
	if draft.Start.CSV != nil {
		ordinal = in.Target.Ordinal
	}
	var lookup any = []analysis.TableCandidateRef{c}
	if draft.Start.CSV != nil && c.TermRef != "" {
		lookup = []any{map[string]any{"publication": map[string]string{"revisionId": c.TermRef}}}
	}
	err = tx.QueryRow(ctx, `select origin from ouf_mcp.analysis_table_item i cross join lateral jsonb_array_elements(i.work->'sources') as elements(origin)
 where i.analysis_id=$1 and i.work->'sources' @> $2::jsonb and origin @> ($2::jsonb->0) and ($4::integer<0 or i.ordinal=$4)
 and ($3::text<>'' or not (origin ? 'requestId')) order by i.ordinal limit 1`, in.AnalysisID, lookup, c.RequestID, ordinal).Scan(&source)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrScope
	}
	if err != nil {
		return draft, item, source, err
	}
	if draft.Start.CSV != nil && draft.Phase == "DRAFT" {
		items, e := tableReviewItems(ctx, tx, draft.AnalysisID)
		if e != nil {
			return draft, item, source, e
		}
		previous, e := csvHead(ctx, tx, draft.AnalysisID)
		if e != nil {
			return draft, item, source, e
		}
		r, items := draft.CSVProperties(items, previous)
		if ordinal < 0 || ordinal >= len(items) || len(in.Target.Path) == 0 {
			return draft, item, source, analysis.ErrConflict
		}
		item.CSVTextOnly = r.TextOnly(items[ordinal])
		term := in.Target.Path[len(in.Target.Path)-1]
		if previous != nil {
			draft.ReviewScope = previous.TableScope()
		}
		if pair := r.PropertyPathUse(items, items[ordinal], term, in.Target.Path); draft.ReviewScope.BlocksProperty(pair, ordinal) {
			draft.CSVRepeated = pair
		}
	}
	if err = tx.Commit(ctx); err == nil {
		*input = in
	}
	return draft, item, source, err
}

func resolveTableAssessmentTarget(draft analysis.TableDraft, item analysis.TableWorkItem, compact analysis.TableAssessInput) (analysis.TableAssessInput, bool) {
	if draft.StaleAssessment != nil && draft.StaleAssessment.Target.Ordinal == item.Ordinal &&
		draft.StaleAssessment.RecoveryInput().Target.TargetRef == compact.Target.TargetRef {
		return *draft.StaleAssessment, true
	}
	if draft.Phase == "DRAFT" {
		for _, candidate := range item.State.Assessments {
			in := candidate.AssessmentInput(draft.AnalysisID, draft.Revision, item.Ordinal)
			if in.RecoveryInput().Target.TargetRef == compact.Target.TargetRef {
				return in, true
			}
		}
	}
	return analysis.TableAssessInput{}, false
}

func (s *Store) RecordTableAssessment(ctx context.Context, scope analysis.Scope, checksum string, in analysis.TableAssessInput, candidate analysis.TableCandidate, now time.Time) (analysis.TableDraft, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return analysis.TableDraft{}, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, in.AnalysisID, "", checksum, true)
	if err != nil {
		return draft, err
	}
	if draft.CSVState != "" && !analysis.CSVEditable(draft.CSVState) || draft.Revision != in.ExpectedRevision || draft.AdoptionPending || now.Before(draft.LeaseUntil) ||
		!tableAssessmentTargetMatches(draft, in) || !draft.Start.CurrentCatalog(draft.CatalogHash) ||
		draft.RowClass.ClassRef != candidate.SubjectRef || draft.Start.Mandate.State != "ACTIVE" ||
		now.UnixMilli() >= draft.Start.Mandate.BoundView().ExpiresAtMs {
		return draft, analysis.ErrConflict
	}
	if draft.StaleAssessment != nil {
		if candidate.Verdict != "FIT" {
			return draft, nil
		}
		tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set
 effect=effect||jsonb_build_object('refreshedAssessment',$3::jsonb,'code','TABLE_ASSESSMENT_REFRESHED')
 where analysis_id=$1 and ordinal=$2 and effect->>'stage'='ADOPT' and coalesce((effect->>'sent')::boolean,false)=false
 and coalesce(effect->'refreshedAssessment'->>'assessRef',disposition->'preferred'->>'assessRef')<>$4`,
			in.AnalysisID, in.Target.Ordinal, candidate, candidate.AssessRef)
		if err != nil {
			return draft, err
		}
		if tag.RowsAffected() != 1 {
			return draft, analysis.ErrTableAssessBindingStale
		}
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1 where analysis_id=$1`, in.AnalysisID)
		if err == nil {
			err = tx.Commit(ctx)
		}
		if err == nil {
			draft.Revision++
			draft.StaleAssessment = nil
			draft.AllowedActions = []string{"submit"}
		}
		return draft, err
	}
	var work analysis.TableWorkState
	var disposition analysis.TableDisposition
	err = tx.QueryRow(ctx, `select work,disposition from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
		in.AnalysisID, in.Target.Ordinal).Scan(&work, &disposition)
	if err != nil {
		return draft, err
	}
	work.Assessments = slices.DeleteFunc(work.Assessments, func(c analysis.TableCandidate) bool {
		return (candidate.AssessRef != "" && c.AssessRef == candidate.AssessRef) || (!c.ExpiresAt.IsZero() && !now.Before(c.ExpiresAt))
	})
	if len(work.Assessments) >= 16 {
		return draft, analysis.ErrCapacity
	}
	work.Assessments = append(work.Assessments, candidate)
	disposition.Alternatives = slices.DeleteFunc(slices.Clone(work.Assessments), func(c analysis.TableCandidate) bool {
		return disposition.Preferred != nil && c.AssessRef == disposition.Preferred.AssessRef
	})
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,disposition=$4 where analysis_id=$1 and ordinal=$2`,
		in.AnalysisID, in.Target.Ordinal, work, disposition)
	if err != nil {
		return draft, err
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1 where analysis_id=$1 and revision=$2`, in.AnalysisID, draft.Revision)
	if err == nil {
		err = tx.Commit(ctx)
		draft.Revision++
	}
	return draft, err
}

func tableAssessmentTargetMatches(draft analysis.TableDraft, in analysis.TableAssessInput) bool {
	if draft.Phase == "DRAFT" {
		return true
	}
	stale := draft.StaleAssessment
	return stale != nil && stale.Candidate == in.Candidate && stale.Target.Ordinal == in.Target.Ordinal &&
		stale.Target.SubjectRef == in.Target.SubjectRef && slices.Equal(stale.Target.Path, in.Target.Path) &&
		stale.Target.Transform.ID == in.Target.Transform.ID && stale.Target.Transform.Version == in.Target.Transform.Version &&
		tableAssessmentArgsEqual(stale.Target.Transform.Args, in.Target.Transform.Args)
}

func tableAssessmentArgsEqual(a, b []byte) bool {
	left, err := analysis.BatchArgumentsHash(a)
	right, rightErr := analysis.BatchArgumentsHash(b)
	return err == nil && rightErr == nil && left == right
}
