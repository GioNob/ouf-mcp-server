package nextstep

import (
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

const CSVOtherWords = "CSV_OTHER_WORDS"

// otherWords asks the agent, never the person, to name the listed columns in
// another way. The second alternative always leads to the card.
func (e Engine) otherWords(d analysis.TableDraft, plan Object) Object {
	const tool = "source.analysis.decide"
	columns := d.OtherWordsColumns
	changes := make([]Object, 0, len(columns))
	names := make([]string, 0, len(columns))
	for _, c := range columns {
		names = append(names, c.Name)
		// The title is refused as already searched if it comes back unchanged.
		title := []rune(strings.Join(strings.Fields(c.Name), " "))
		changes = append(changes, Object{"ordinal": c.Ordinal, "action": "REFORMULATE", "intent": string(title[:min(len(title), 80)])})
	}
	args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "decisions": changes}
	args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	msg := "Trova tu altre parole, senza chiedere alla persona. In ogni voce di decisions sostituisci intent, che ora riporta il titolo della colonna. Basati solo su titolo, tipo e categoria della riga: non usare né chiedere valori. Se il titolo indica un codice o un nome, mantieni quella parola. Togli le colonne che servono solo a distinguere le righe e quelle senza altre parole."
	words := reformulationOption(tool, args, CSVOtherWords, msg)
	plan["reasonCode"] = CSVOtherWords
	plan["userMessage"] = "Solo se non hai altre parole per nessuna colonna, passa alla scheda. Chiarisci che cosa rappresenta una riga e come distinguerla dalle altre."
	return draftDecision(CSVOtherWords, "Non ho ancora trovato proposte per "+csvColumnNames(names, 3)+". Riprovo con altre parole, poi preparo la scheda. Non devi fare nulla.", []Object{words, plan})
}
