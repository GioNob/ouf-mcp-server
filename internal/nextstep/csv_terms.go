package nextstep

import (
	"fmt"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func (e Engine) CSVTermAlternatives(d analysis.TableDraft) Object {
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	j := d.Terms
	const tool = "source.analysis.decide"
	code := j.Reason
	var options []Object
	add := func(arg Object, label string) {
		arg["analysisId"], arg["batchId"], arg["expectedRevision"] = d.AnalysisID, d.ReviewID, d.Revision
		arg["commandKey"] = e.CommandKey(tool, arg, nil, nil)
		if e.Valid != nil && e.Valid(tool, arg) {
			options = append(options, alternative(tool, arg, code, label))
		}
	}
	ordinal := j.Index
	affected := map[int]bool{}
	rejected := map[string]bool{}
	msg := "Manca una proprietà adatta. Cerca un altro significato per la colonna oppure motiva l’esclusione."
	if code == "CSV_TERM_PROOF_REQUIRED" {
		msg = "Manca una prova per " + j.Unproven + ". Chiarisci la classe del gruppo o il percorso del nodo nel piano CSV."
	}
	if code == "CSV_TERMS_REJECTED" {
		msg = "La scheda non è stata approvata per intero. Scegli un’altra definizione senza riproporre i termini rifiutati."
		for _, t := range j.Missing {
			if !t.Approved && t.Outcome != "" {
				rejected[t.SemanticID] = true
				if t.Role != "ROW_CLASS" {
					affected[t.Ordinal] = true
					for _, n := range t.Ordinals {
						affected[n] = true
					}
				}
			}
		}
	}
	for _, c := range d.RowClass.Candidates {
		if c.ClassRef != d.RowClass.ClassRef && d.Start.CSV.UsableClass(c) {
			add(Object{"rowClassChoice": Object{"action": "SELECT", "classRef": c.ClassRef}}, c.Meaning())
			break
		}
	}
	for _, item := range d.Items {
		if code == "CSV_TERMS_REJECTED" {
			if !affected[item.Ordinal] {
				continue
			}
			ordinal = item.Ordinal
		}
		if item.Ordinal != ordinal {
			continue
		}
		msg += fmt.Sprintf(" Colonna interessata “%s”.", item.Name)
		change := func(v Object, label string) { v["ordinal"] = ordinal; add(Object{"decisions": []Object{v}}, label) }
		for _, a := range item.Disposition.Alternatives {
			if a.Verdict == "FIT" && e.clock().Before(a.ExpiresAt) && !rejected[a.TermRef] && !slices.ContainsFunc(a.Terms, func(t analysis.CSVTerm) bool { return rejected[t.SemanticID] }) {
				change(Object{"action": "ADOPT", "assessRef": a.AssessRef}, "Valuta la proprietà alternativa "+a.TermRef)
				break
			}
		}
		key := slices.Contains(j.Command.Reading.Key, item.Name)
		for _, g := range j.Command.Reading.Groups {
			key = key || slices.Contains(g.Key, item.Name)
		}
		if key {
			change(Object{"action": "REFORMULATE", "intent": "codice identificativo"}, "Cerca un’altra proprietà identificativa per la chiave.")
		} else {
			change(Object{"action": "EXCLUDE", "reason": msg}, "Escludi questa colonna solo se non serve al modello. Il motivo sarà visibile nella THS.")
		}
	}
	add(Object{"rowClassChoice": Object{"action": "ABSTAIN"}}, "Chiarisci il significato della riga. Indica in reason una nuova descrizione per cercare altre classi.")
	return draftDecision(code, msg, options)
}
