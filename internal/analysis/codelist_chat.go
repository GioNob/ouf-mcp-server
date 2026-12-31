package analysis

import (
	"fmt"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
)

func (s CodelistSummary) V3() bool { return s.Contract == codelistv2.ContractV3 }
func (s CodelistSummary) V2() bool { return s.V3() || s.Contract == codelistv2.Contract }

// Text is built from checked counts and closed codes, never owner prose.
func (s CodelistSummary) VocabularyMessage() string {
	if s.Public.Reason == "CODELIST_ABSTENTION" || s.ThreeClasses.Reason == "CODELIST_ABSTENTION" || s.Aggregate.Reason == "CODELIST_ABSTENTION" {
		return "Le informazioni disponibili non sono sufficienti per confermare il vocabolario. Puoi mantenere la colonna come testo oppure escluderla."
	}
	if s.Public.Contract != "" {
		switch s.Status {
		case "VERIFIED":
			return "Vocabolario verificato per la colonna."
		case "VERIFIED_PARTIAL":
			return "Verifica parziale. Controlla le decisioni pendenti nella scheda THS."
		}
		return "Il vocabolario non è verificato. Chiedi se mantenere la colonna come testo oppure escluderla, senza richiedere valori."
	}
	if s.V3() {
		v := s.ThreeClasses
		counts := func(label string, c codelistv2.CountsV3) string {
			word := func(n int64, one, many string) string {
				if n == 1 {
					return one
				}
				return many
			}
			return fmt.Sprintf("%s (%d) — %d %s, %d non %s nell’elenco, %d da decidere, %d %s.", label, c.Total, c.Positive, word(c.Positive, "riconosciuto", "riconosciuti"), c.Negative, word(c.Negative, "presente", "presenti"), c.Doubt, c.Missing, word(c.Missing, "mancante", "mancanti"))
		}
		prefix := ""
		if v.Status == "ABSTAINED" || v.Status == "UNVERIFIED" {
			prefix = "Non ho potuto verificare il collegamento. "
		}
		return prefix + counts("Righe per esito dei valori", v.Rows) + " " + counts("Valori distinti", v.Distinct) + " I valori da decidere non bloccano il caricamento. I valori non sono visibili in chat."
	}
	if !s.V2() {
		return ""
	}
	v := s.Aggregate
	if v.Status == "ABSTAINED" || v.Status == "UNVERIFIED" {
		why := "Non ho potuto verificare il collegamento."
		switch v.Reason {
		case "DIVERGENT_IRIS", "AMBIGUOUS_SCHEME":
			why = "Ci sono più interpretazioni possibili."
		case "INSUFFICIENT_SUPPORT":
			why = "Le corrispondenze sono troppo poche per scegliere con sicurezza."
		case "INCOMPATIBLE", "NO_MATCH", "NO_COMPATIBLE_SCHEME":
			why = "Non ho trovato corrispondenze compatibili."
		case "LIMIT":
			why = "L’elenco supera i limiti di verifica."
		case "STALE":
			why = "L’elenco è cambiato durante la verifica."
		}
		return why + " La colonna può restare come testo o essere lasciata fuori. Proseguo con le altre colonne."
	}
	r := v.Rows
	route := map[string]string{"LABEL": " per nome", "NOTATION": " per codice", "IDENTIFIER": " per identificativo"}[v.Route]
	msg := fmt.Sprintf("%d righe su %d riconosciute%s.", r.Matched, r.Total, route)
	if r.Matched == 1 {
		msg = fmt.Sprintf("1 riga su %d riconosciuta%s.", r.Total, route)
	}
	var details []string
	add := func(n int64, one, many string) {
		if n == 1 {
			details = append(details, "1 "+one)
		} else if n > 1 {
			details = append(details, fmt.Sprintf("%d %s", n, many))
		}
	}
	add(r.Unmatched-r.Ambiguous-r.Conflicting-r.OutOfPeriod, "non trovata", "non trovate")
	add(r.Ambiguous, "ambigua", "ambigue")
	add(r.Conflicting, "con dati discordanti", "con dati discordanti")
	add(r.OutOfPeriod, "fuori periodo", "fuori periodo")
	if r.Unmatched > 0 {
		msg += " " + strings.Join(details, ", ")
		if r.Unmatched == 1 {
			msg += ": resta riservata."
		} else {
			msg += ": restano riservate."
		}
	}
	if r.Missing == 1 {
		msg += " Una riga senza dato."
	} else if r.Missing > 1 {
		msg += fmt.Sprintf(" %d righe senza dato.", r.Missing)
	}
	return msg
}
