package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

// Exactly one selector: registry reference for listing, local ID for a
// previously offered decision. Neither selector substitutes for ownership.
func (s *Store) RecoveryWork(ctx context.Context, scope analysis.Scope, sum, ref, id string) (analysis.RecoveryWork, error) {
	var w analysis.RecoveryWork
	if (ref == "") == (id == "") {
		return w, analysis.ErrInvalid
	}
	var phase, state string
	var total, pending int
	err := s.pool.QueryRow(ctx, `select m.analysis_id,coalesce(d.phase,''),coalesce(c.total,0),coalesce(c.pending,0),
 coalesce((select checkpoint->>'State' from ouf_mcp.csv_row_revision where analysis_id=m.analysis_id order by revision desc limit 1),''),
 coalesce(c.stopped or c.integrity_hold,false)
 from ouf_mcp.analysis_batch_mandate m join ouf_mcp.profile_analysis p using(analysis_id)
 left join ouf_mcp.analysis_table_draft d using(analysis_id)
 left join lateral(select total,pending,stopped,integrity_hold from ouf_mcp.analysis_counts where analysis_id=m.analysis_id order by seq desc limit 1)c on true
 where p.service_principal_id=$1 and p.principal_id=$2 and p.tenant_id=$3 and
 (m.mandate_ref=nullif($4,'')::uuid or m.analysis_id=nullif($5,''))`, scope.Service, scope.Principal, scope.Tenant, ref, id).Scan(&id, &phase, &total, &pending, &state, &w.Finished)
	if errors.Is(err, pgx.ErrNoRows) {
		return w, analysis.ErrScope
	}
	if err != nil {
		return w, err
	}
	w.BatchStart, err = s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		return w, err
	}
	switch {
	case state != "":
		w.Progress = "Preparazione del caricamento"
		switch state {
		case "VISIBLE", "REVOKED", "REJECTED", "CANCELLED":
			w.Finished = true
		case "RUNNING", "DELIVERED", "OUTCOME_READY":
			w.Progress = "Caricamento in corso"
		case "IN_REVIEW":
			w.Progress = "In attesa di verifica"
		}
	case w.Row != nil:
		w.Progress = "Analisi della fonte API"
		switch w.Row.Current.Station {
		case "THS":
			w.Progress = "In attesa di verifica"
		case "ATTESA_LOTTO":
			w.Progress = "In attesa del caricamento"
		case "PROPOSE":
			w.Progress = "Preparazione della proposta"
		case "COMPARE":
			w.Progress = "Confronto delle definizioni"
		case "DONE":
			w.Finished = true
		}
		if w.Row.Status == "VISIBLE" {
			w.Finished = true
		}
	case phase != "":
		w.Progress = "Analisi della tabella"
		switch phase {
		case "ROW_CLASSES":
			w.Progress = "Identificazione del tipo di riga"
		case "DISCOVERY":
			w.Progress = "Analisi delle colonne"
		case "DRAFT":
			w.Progress = "Bozza da verificare"
		}
		w.Finished = w.Finished || phase == "BLOCKED" || phase == "CONFIRMED" && w.CSV == nil
	case total > 0:
		w.Progress = fmt.Sprintf("%d colonne esaminate su %d", total-pending, total)
		w.Finished = w.Finished || pending == 0
	default:
		w.Progress = "Apertura del file"
	}
	return w, nil
}
