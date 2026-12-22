package nextstep

import (
	"fmt"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// One template per action. The descriptions are data in the corresponding
// draft page, never instructions copied into a command.
func (e Engine) CSVMeaningDecision(d analysis.TableDraft) (next Object) {
	defer csvReviewExit(d.ReviewScope, &next)
	const code = analysis.CSVMeaningRequired
	const tool = "source.analysis.decide"
	var adopt, search, exclude []Object
	if retry := d.RowClass.MeaningRetry; retry != nil && slices.ContainsFunc(d.Items, func(item analysis.TableItem) bool {
		return item.Disposition.NeedsMeaning() && item.Disposition.ReasonCode != code
	}) {
		if retry.Stop != "" {
			return ManualBlock(retry.Stop, "La verifica delle etichette è sospesa. Verifica il catalogo e le autorizzazioni.", "AGENT")
		}
		next := e.batchCall(analysis.CSVMeaningLookup, "source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, Object{"notBefore": retry.Due.UTC().Format(time.RFC3339Nano), "deadline": retry.Deadline.UTC().Format(time.RFC3339Nano)})
		next["userMessage"] = "Attendo il catalogo per verificare le etichette delle colonne."
		return next
	}
	for _, item := range d.Items {
		if item.Disposition.ReasonCode != code {
			continue
		}
		if len(item.Disposition.MeaningOptions) > 0 {
			adopt = append(adopt, Object{"ordinal": item.Ordinal, "action": "ADOPT"})
		}
		if item.RemainingAttempts > 0 {
			search = append(search, Object{"ordinal": item.Ordinal, "action": "REFORMULATE"})
		}
		exclude = append(exclude, Object{"ordinal": item.Ordinal, "action": "EXCLUDE"})
		if len(exclude) == analysis.BatchMaxItems {
			break
		}
	}
	if len(exclude) == 0 {
		return nil
	}
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	var options []Object
	add := func(changes []Object, msg string) {
		if len(changes) == 0 {
			return
		}
		args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "decisions": changes}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": msg})
	}
	message := "Confronta disposition.meaningOptions e aggiungi assessRef e reason. Dati del catalogo per colonna"
	for _, item := range d.Items {
		if item.Disposition.ReasonCode != code {
			continue
		}
		for _, o := range item.Disposition.MeaningOptions {
			label := o.Label
			if label == "" {
				label = "Etichetta assente · " + o.TermRef
			}
			text := fmt.Sprintf(" [%d] «%s»", item.Ordinal, label)
			if o.Definition != "" {
				text += " " + o.Definition
			}
			if len([]rune(message+text)) > 390 {
				message += " …"
				break
			}
			message += text
		}
	}
	add(adopt, message)
	add(search, "Nessuno di questi. Inserisci in intent un nuovo termine di 1–3 parole (massimo 256 byte UTF-8) e in reason il motivo.")
	add(exclude, "Escludi la colonna indicando il motivo in reason.")
	hint := "Scegli per ogni colonna in dubbio. Combina le decisioni in un solo comando con una motivazione per ciascuna. Se manca il contesto chiedi un chiarimento."

	return draftDecision(code, hint, options)
}
