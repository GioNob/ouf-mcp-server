package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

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
	if draft.Phase != "DRAFT" {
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

func (s *Store) ReadTableAssessmentTarget(ctx context.Context, scope analysis.Scope, checksum string, in analysis.TableAssessInput) (analysis.TableDraft, analysis.TableWorkItem, analysis.TableWorkOption, error) {
	var item analysis.TableWorkItem
	var source analysis.TableWorkOption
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
	if draft.Revision != in.ExpectedRevision || !tableAssessmentTargetMatches(draft, in) {
		return draft, item, source, analysis.ErrConflict
	}
	if in.Target.SubjectRef != draft.RowClass.ClassRef {
		return draft, item, source, analysis.ErrInvalid
	}
	c := in.Candidate
	lookup := []analysis.TableCandidateRef{c}
	err = tx.QueryRow(ctx, `select row from ouf_mcp.analysis_table_item i cross join lateral jsonb_array_elements(i.work->'sources') as elements(row)
 where i.analysis_id=$1 and i.work->'sources' @> $2::jsonb and row @> ($2::jsonb->0)
 and ($3::text<>'' or not (row ? 'requestId')) order by i.ordinal limit 1`, in.AnalysisID, lookup, c.RequestID).Scan(&source)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrScope
	}
	if err != nil {
		return draft, item, source, err
	}
	err = tx.QueryRow(ctx, `select ordinal,name,metadata,work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`,
		in.AnalysisID, in.Target.Ordinal).Scan(&item.Ordinal, &item.Name, &item.Metadata, &item.State)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrInvalid
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	return draft, item, source, err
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
	if draft.Revision != in.ExpectedRevision || !tableAssessmentTargetMatches(draft, in) || draft.CatalogHash != analysis.TableCatalogHash() ||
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
