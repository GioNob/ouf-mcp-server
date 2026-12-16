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
	if key := j.RecoveryKey(); key != "" {
		msg := "I tentativi o il tempo disponibili sono esauriti. Puoi confermare la ripresa con le stesse scelte e un nuovo limite di tentativi entro il mandato attivo."
		args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": key, "rowAction": "PROPOSE", "csvPlan": j.Command.Reading}
		if e.Valid == nil || !e.Valid(tool, args) {
			return ManualBlock(code, msg, "HUMAN_THS")
		}
		return draftDecision(code, msg, []Object{alternative(tool, args, code, "Riprendi solo su conferma esplicita della persona autorizzata.")})
	}
	ordinal := j.Index
	affected := map[int]bool{}
	rejected := map[string]bool{}
	msg := "Manca una proprietà adatta. Cerca un altro significato per la colonna oppure motiva l’esclusione."
	if code == "CSV_TERMS_EXPIRED" {
		msg = "La scheda THS è scaduta senza una decisione. Puoi confermare di nuovo il piano o modificare la scelta."
		args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": e.CSVPlanKey(d), "rowAction": "PROPOSE", "csvPlan": j.Command.Reading}
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, "Ripresenta il piano se la persona lo conferma."))
		}
	}
	if code == "CSV_TERM_PROOF_REQUIRED" {
		msg = "Manca una prova per " + j.Unproven + ". Chiarisci la classe del gruppo o il percorso del nodo. Correggi solo csvPlan e usa source.analysis.decide con rowAction PROPOSE, la revisione corrente e la nuova proposalKey della bozza."
		if j.PlanOption != nil {
			args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": e.CSVPlanKey(d), "rowAction": "PROPOSE", "csvPlan": j.PlanOption}
			if e.Valid != nil && e.Valid(tool, args) {
				options = append(options, alternative(tool, args, code, "Usa la classe della riga per il gruppo solo se la persona conferma che ha lo stesso significato."))
			}
		}
		if len(options) == 0 {
			options = append(options, alternative("source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, code, "Rileggi le colonne per correggere il piano CSV."))
		}
		return draftDecision(code, msg, options)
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
	for _, t := range j.Refused {
		rejected[t.SemanticID] = true
	}
	if d.RowClass.ClassRef != "" && rejected[d.RowClass.ClassRef] {
		for _, c := range d.RowClass.Candidates {
			if !rejected[c.ClassRef] && d.Start.CSV.UsableClass(c) {
				add(Object{"rowClassChoice": Object{"action": "SELECT", "classRef": c.ClassRef}}, c.Meaning())
				break
			}
		}
		add(Object{"rowClassChoice": Object{"action": "ABSTAIN"}}, "Chiarisci il significato della riga. Indica in reason una nuova descrizione per cercare altre classi.")
		return draftDecision(code, msg, options)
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
			if j.Search != nil {
				if _, ok := j.SelectFIT(*j.Search, a.AssessRef, e.clock()); !ok {
					continue
				}
			}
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
			if intent := j.Reformulation(item.Name, e.clock()); intent != "" {
				change(Object{"action": "REFORMULATE", "intent": intent}, "Cerca un’altra proprietà identificativa per la chiave.")
			}
		} else {
			change(Object{"action": "EXCLUDE", "reason": "La proprietà non è disponibile e la colonna non serve al modello."}, "Escludi questa colonna solo se non serve al modello. Il motivo sarà visibile nella THS.")
		}
	}
	if len(options) == 0 {
		return ManualBlock(code, msg+" Verifica la chiave e correggi il piano CSV.", "AGENT")
	}
	return draftDecision(code, msg, options)
}
