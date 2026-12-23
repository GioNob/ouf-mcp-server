package nextstep

import (
	"encoding/json"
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

func automaticInstruction(d analysis.TableDraft, offers []analysis.CSVVocabularyOffer) string {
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
		msg := automaticTitle(o.Name, o.Schemes)
		dates := d.Start.CSV.DateFields(d.CSVPlan)
		switch len(dates) {
		case 0:
			if date := d.SnapshotDate(); date != "" {
				return msg + " Il file descrive la situazione attuale al " + date + "?"
			}
			return msg + " A quale data si riferisce il file?"
		case 1:
			return msg + " Uso l’unica data del file come riferimento."
		default:
			if len(dates) == 2 && plainTitle(dates[0]) && plainTitle(dates[1]) {
				return msg + " Quale data devo usare, «" + dates[0] + "» o «" + dates[1] + "»?"
			}
			return msg + " Quale colonna contiene la data da usare come riferimento?"
		}
	}
	return ""
}
