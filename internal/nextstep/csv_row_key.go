package nextstep

import (
	"fmt"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// CSVKeyRule comes before the agent chooses a key. Counts alone lead it to join
// columns until every row enters, which hides the wrong rows (D-202).
const CSVKeyRule = "Usa il codice assegnato dalla fonte anche con vuoti o ripetizioni. Unisci solo se indica cose diverse, mai per far entrare più righe. Se una basta da sola, la combinazione è superflua. Serve una proprietà diretta per pubblicarla."

// Ask about the profile before proposing a key. Saved diagnostics from
// earlier revisions still support the original correction path.
func (e Engine) csvRowKey(cmd analysis.CSVCommand, key *analysis.CSVKeyPropertyError) Object {
	const tool = "source.analysis.decide"
	code, row := key.Error(), key.RowKey
	names := func(refs []analysis.CSVColumnRef) string {
		out := make([]string, 0, len(refs))
		for _, c := range refs {
			out = append(out, c.Name)
		}
		return csvColumnNames(out, 3)
	}
	if q := row.Question; q != nil && q.NoCode {
		return e.csvNoCode(cmd, code, q)
	} else if q != nil {
		var cols []string
		for _, c := range row.Columns {
			cols = append(cols, c.Name)
		}
		option := func(chosen []string, label string) Object {
			args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE", "commandKey": cmd.KeyConfirmation(chosen)}
			return Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": label}
		}
		options := []Object{option(cols, "Solo se la persona conferma la chiave proposta, aggiungi il csvPlan precedente invariato.")}
		if q.Other != "" {
			options = append(options, option([]string{q.Other}, "Se la persona sceglie "+csvColumnNames([]string{q.Other}, 1)+", aggiungi il csvPlan precedente con questa sola colonna come chiave."))
		}
		msg := csvKeyPrompt(cols, q)
		if manifest.CSVRowNumberEnabled() {
			msg = fitMessage(messageMax, need(msg), extra(csvCanNumber))
		}
		return draftDecision(code, msg, withRowNumbers(options, cmd.AnalysisID, cmd.ExpectedRevision, code))
	}
	msg := "La chiave " + names(row.Columns)
	switch row.Fault {
	case analysis.RowKeyMissing:
		msg += " non ha un valore in tutte le righe, quindi non può distinguerle. "
	case analysis.RowKeyRedundant:
		msg += " ha più colonne del necessario: ne basta una. "
	default:
		msg += " ha lo stesso valore in più righe, quindi non può distinguerle. "
	}
	instruction := "Quando la persona ha scelto, riproponi il csvPlan precedente cambiando solo la chiave."
	switch {
	case len(row.Unique) == 1:
		msg += "La colonna " + names(row.Unique) + " ha un valore diverso in ogni riga. Chiedi alla persona se è quella che identifica la riga."
	case len(row.Unique) > 1:
		msg += "Hanno un valore diverso in ogni riga " + names(row.Unique) + ". Chiedi alla persona quale identifica la riga."
	case key.Combinable:
		msg += "Nessuna colonna basta da sola. Chiedi alla persona qual è il codice assegnato dalla fonte: resta la chiave anche se qualche riga resta fuori. Unisci più colonne solo se lo stesso codice indica cose diverse."
		if manifest.CSVRowNumberEnabled() {
			msg += " Se non c’è, ouf può numerare le righe."
		}
	default:
		msg += "Nessuna colonna basta da sola e quelle riconosciute non bastano insieme. Chiedi alla persona qual è il codice assegnato dalla fonte: resta la chiave anche se qualche riga resta fuori."
		if manifest.CSVRowNumberEnabled() {
			msg += " Se non c’è, ouf può numerare le righe."
		} else {
			msg += " Se manca, serve un file con un codice diverso per ogni riga."
		}
	}
	options := e.withOtherPlan(cmd, key, nil)
	if len(options) == 0 || len(row.Unique) > 1 {
		args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE"}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": instruction})
	}
	if len(row.Unique) == 0 {
		options = withRowNumbers(options, cmd.AnalysisID, cmd.ExpectedRevision, code)
	}
	return draftDecision(code, msg, options)
}

func csvKeyPrompt(cols []string, q *analysis.CSVKeyQuestion) string {
	quote := func(name string) string {
		name = strings.Join(strings.Fields(name), " ")
		name = shortNames([]string{name}, 42)[0]
		return "«" + name + "»"
	}
	if q.Decision != "" {
		reason := map[string]string{"COMPLETE_UNIQUE": "è completa e univoca", "MISSING": "ha codici mancanti", "REPEATED": "ha codici ripetuti", "MISSING_AND_REPEATED": "ha codici mancanti e ripetuti", "UNKNOWN": "non è stata verificata"}[q.Decision]
		msg := quote(cols[0]) + " " + reason + ". "
		if q.Other != "" {
			msg += quote(q.Other) + " è una candidata completa e univoca. "
		}
		return msg + "Quale codice identifica il record alla fonte? Chiedi conferma senza richiedere valori."
	}
	other := quote(q.Other)
	if len(cols) > 1 {
		var parts []string
		for _, name := range cols {
			parts = append(parts, quote(name))
		}
		return fmt.Sprintf("%s da solo ha %d valori diversi su %d righe. Se è il codice che la fonte assegna, basta da solo: le righe vuote o ripetute restano fuori, le altre entrano. %s insieme servono solo se lo stesso codice indica cose diverse. Quale vale?", other, q.OtherDistinct, q.Rows, strings.Join(parts, " e "))
	}
	name := quote(cols[0])
	problem := "è ripetuto in più righe"
	if q.Missing > 0 {
		problem = fmt.Sprintf("è vuoto in %d righe", q.Missing)
		if q.Missing == 1 {
			problem = "è vuoto in una riga"
		}
		if q.Repeated {
			problem += " e ripetuto in altre"
		}
	}
	msg := name + " " + problem + ". Quelle righe resteranno fuori, le altre entrano. "
	if q.Missing == 1 && !q.Repeated {
		msg = name + " " + problem + ". Quella riga resterà fuori, le altre entrano. "
	}
	if q.Other != "" {
		return msg + fmt.Sprintf("Se %s è il codice che la fonte assegna, resta la chiave. Solo se non lo è, guarda %s: ha %d valori diversi contro %d. Quale identifica la riga?", name, other, q.OtherDistinct, q.Distinct)
	}
	return msg + name + " identifica la riga?"
}
