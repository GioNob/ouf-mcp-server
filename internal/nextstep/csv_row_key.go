package nextstep

import (
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// csvRowKey says why the key cannot tell the rows apart and what can. MCP
// never chooses a key by itself: only the person knows what a row is.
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
		msg += "Nessuna colonna basta da sola. Chiedi alla persona quale combinazione di colonne identifica la riga."
	default:
		msg += "Nessuna colonna basta da sola e quelle riconosciute non bastano insieme. Chiedi alla persona se altre colonne, unite, identificano la riga. Altrimenti serve un file con un codice diverso per ogni riga."
	}
	options := e.withOtherPlan(cmd, key, nil)
	if len(options) == 0 || len(row.Unique) > 1 {
		args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE"}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": instruction})
	}
	return draftDecision(code, msg, options)
}
