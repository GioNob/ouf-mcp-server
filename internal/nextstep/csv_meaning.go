package nextstep

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// Fit all names and labels first. Shorten every definition fairly before
// reducing the number of columns. A single oversized list stays in detail.
func meaningQuestion(rows []analysis.TableItem, short bool) (string, int) {
	clip := func(s string, n int) string {
		if utf8.RuneCountInString(s) <= n {
			return s
		}
		return string([]rune(s)[:n-1]) + "…"
	}
	for count := len(rows); count > 0; count-- {
		for _, size := range []int{130, 64, 32, 24, 16, 10, 6} {
			if short && size > 10 {
				continue
			}
			var msg strings.Builder
			msg.WriteString("Confermi questi significati?")
			for _, row := range rows[:count] {
				fmt.Fprintf(&msg, "\n[%d] %s", row.Ordinal, clip(row.Name, 120))
				opts := row.Disposition.MeaningOptions
				if len(opts) == 0 {
					msg.WriteString(" — nessuna proposta")
				}
				for _, o := range opts {
					label := o.Label
					if label == "" {
						label = "Etichetta assente · " + o.TermRef
					}
					fmt.Fprintf(&msg, " «%s»", clip(label, 90))
					if o.Definition != "" {
						msg.WriteString(" " + clip(o.Definition, size))
					}
				}
				if msg.Len() > 400*utf8.UTFMax {
					break
				}
			}
			if utf8.RuneCountInString(msg.String()) <= 400 {
				return msg.String(), count
			}
		}
	}
	if len(rows) == 0 {
		return "", 0
	}
	return fmt.Sprintf("[%d] %s — confronta le alternative in TABLE_DETAIL.", rows[0].Ordinal, clip(rows[0].Name, 120)), 1
}

func (e Engine) CSVMeaningDecision(d analysis.TableDraft, compactLimit ...int) (next Object) {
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
	limit := analysis.BatchMaxItems
	short := len(compactLimit) > 0
	if short {
		limit = min(limit, max(1, compactLimit[0]))
	}
	var rows []analysis.TableItem
	for _, item := range d.Items {
		if item.Disposition.ReasonCode == code {
			item.Disposition = item.Disposition.SafeMeanings()
			rows = append(rows, item)
			if len(rows) == limit {
				break
			}
		}
	}
	message, count := meaningQuestion(rows, short)
	for _, item := range rows[:count] {
		change := Object{"ordinal": item.Ordinal, "action": "ADOPT"}
		opts := item.Disposition.MeaningOptions
		switch len(opts) {
		case 0:
			change = Object{"ordinal": item.Ordinal, "action": "EXCLUDE"}
		case 1:
			change["assessRef"] = analysis.MeaningHandle(opts[0].AssessRef)
		}
		adopt = append(adopt, change)
		if item.RemainingAttempts > 0 {
			search = append(search, Object{"ordinal": item.Ordinal, "action": "REFORMULATE"})
		}
		exclude = append(exclude, Object{"ordinal": item.Ordinal, "action": "EXCLUDE"})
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
	add(adopt, message)
	hint := "Chiedi una sola conferma. Invia un comando con reason per colonna. Puoi combinare ADOPT (assessRef da TABLE_DETAIL se manca), EXCLUDE e REFORMULATE (intent di 1–3 parole, massimo 256 byte UTF-8)."
	if !short {
		add(search, "Per cercare di nuovo inserisci in intent 1–3 parole (massimo 256 byte UTF-8) e in reason il motivo.")
		add(exclude, "Escludi le colonne indicando il motivo in reason.")
	}
	return draftDecision(code, hint, options)
}
