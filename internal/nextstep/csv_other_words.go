package nextstep

import (
	"fmt"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const CSVOtherWords = "CSV_OTHER_WORDS"

// refusedColumns says why a column is without a proposal although one was
// found. It names the first and counts the others, whose cause may differ.
func refusedColumns(columns []analysis.CSVColumnRef) string {
	msg, others := "", 0
	for _, c := range columns {
		switch {
		case c.Refusal == "":
		case msg == "":
			msg = "Nella colonna " + csvColumnNames([]string{c.Name}, 1) + " non posso usare la proposta trovata: " + c.Refusal + "."
		default:
			others++
		}
	}
	switch others {
	case 0:
		return msg
	case 1:
		return msg + " Anche un’altra colonna ha una proposta che non posso usare."
	}
	return fmt.Sprintf("%s Anche altre %d colonne hanno una proposta che non posso usare.", msg, others)
}

// otherWords asks the agent, never the person, to name the listed columns in
// another way. The second alternative always leads to the card.
func (e Engine) otherWords(d analysis.TableDraft, plan Object) Object {
	const tool = "source.analysis.decide"
	columns := d.OtherWordsColumns
	changes := make([]Object, 0, len(columns))
	names := make([]string, 0, len(columns))
	var generic []string
	for _, c := range columns {
		names = append(names, c.Name)
		if c.GenericOnly {
			generic = append(generic, c.Name)
		}
		// The title is refused as already searched if it comes back unchanged.
		title := []rune(strings.Join(strings.Fields(c.Name), " "))
		changes = append(changes, Object{"ordinal": c.Ordinal, "action": "REFORMULATE", "intent": string(title[:min(len(title), 80)])})
	}
	args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "decisions": changes}
	args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	msg := "Trova tu altre parole, senza chiedere alla persona. In ogni voce di decisions sostituisci intent, che ora riporta il titolo della colonna. Basati solo su titolo, tipo e categoria della riga: non usare né chiedere valori. Se il titolo indica un codice o un nome, mantieni quella parola. Togli le colonne che servono solo a distinguere le righe e quelle senza altre parole."
	if len(generic) > 0 {
		msg = "Dove ci sono solo proposte generiche: prova con altre parole. Sostituisci intent in ogni voce di decisions usando solo titolo, tipo e categoria della riga. Non chiedere nulla alla persona e non usare valori. Mantieni codice o nome se indicati nel titolo. Togli le colonne che distinguono soltanto le righe e quelle senza altre parole."
	}
	words := reformulationOption(tool, args, CSVOtherWords, msg)
	plan["reasonCode"] = CSVOtherWords
	plan["userMessage"] = "Solo se non hai altre parole, passa alla scheda. Chiarisci che cosa rappresenta una riga. La chiave è il codice assegnato dalla fonte, anche se a volte vuoto o ripetuto: mai unire colonne per far entrare ogni riga."
	if manifest.CSVRowNumberEnabled() {
		plan["userMessage"] = plan["userMessage"].(string) + " Se nessuna è un codice, usa rowNumbers."
	}
	msg = "Non ho ancora trovato proposte per " + csvColumnNames(names, 3) + ". Riprovo con altre parole, poi preparo la scheda. Non devi fare nulla."
	if len(generic) > 0 {
		msg = "Per " + csvColumnNames(generic, 3) + " ho solo proposte generiche. Riprovo con altre parole, poi preparo la scheda. Non devi fare nulla."
	} else if refusedColumns(columns) != "" {
		cause := refusedColumns(d.RefusedColumns) // A narrow page lists fewer columns.
		msg = cause + " Cerco ancora con altre parole, poi preparo la scheda. Non devi fare nulla."
	}
	return draftDecision(CSVOtherWords, msg, []Object{words, plan})
}
