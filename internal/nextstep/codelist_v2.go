package nextstep

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func plainTitle(s string) bool {
	if len([]rune(s)) > 80 || strings.ContainsAny(s, ":/\\<>@#") || strings.TrimSpace(s) == "" || len(s) >= 32 && !strings.Contains(s, " ") {
		return false
	}
	return !strings.ContainsFunc(s, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) })
}

func automaticTitle(field string, schemes []analysis.CodelistScheme) string {
	subject := "Questa colonna"
	if plainTitle(field) {
		subject = "La colonna «" + field + "»"
	}
	if len(schemes) == 0 || !plainTitle(schemes[0].Label) {
		return subject + " può essere collegata a un elenco ufficiale."
	}
	return subject + " può essere collegata all’elenco ufficiale «" + schemes[0].Label + "»."
}

// automaticInstruction asks once for every column still without a reference date.
// A date column is only offered: it may describe something else, such as an opening day.
func automaticInstruction(d analysis.TableDraft, offers []analysis.CSVVocabularyOffer) string {
	var msg []string
	for _, o := range offers {
		if d.CSVPlan != nil {
			var answer struct {
				DateField, Date string
				SourceCurrent   bool
			}
			if json.Unmarshal(d.CSVPlan.Fields[o.Name].Codelist, &answer) == nil && (answer.Date != "" || answer.DateField != "" || answer.SourceCurrent) {
				continue
			}
		}
		msg = append(msg, automaticTitle(o.Name, o.Schemes))
	}
	if len(msg) == 0 {
		return ""
	}
	if len(msg) > 5 {
		msg = append(msg[:5], fmt.Sprintf("Altre colonne con un elenco ufficiale %d.", len(msg)-5))
	}
	var dates []string
	for _, name := range d.Start.CSV.DateFields(d.CSVPlan) {
		if plainTitle(name) && len(dates) < 5 {
			dates = append(dates, "«"+name+"»")
		}
	}
	question := "A quale data si riferisce il file?"
	today := d.SnapshotDate()
	switch {
	case len(dates) == 0 && today != "":
		question = "Il file descrive la situazione attuale al " + today + "?"
	case len(dates) != 0 && today != "":
		question = "Questi valori descrivono la situazione attuale al " + today + ", oppure quella alla data scritta in " + strings.Join(dates, " o ") + "?"
	case len(dates) != 0:
		question = "Questi valori si riferiscono alla data scritta in " + strings.Join(dates, " o ") + ", oppure a un’altra data?"
	}
	return strings.Join(append(msg, question), " ")
}
