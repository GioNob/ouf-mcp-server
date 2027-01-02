package nextstep

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Fit all names and labels first. Shorten every definition fairly before
// reducing the number of columns. A single oversized list stays in detail.
func meaningQuestion(rows []analysis.TableItem, short bool) (string, int) {
	const question = "Confermi? Con «nessuna di queste» solo le colonne indicate restano escluse dalla pubblicazione. Puoi riaprirle."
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
			msg.WriteString(question)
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
	return fmt.Sprintf("%s\n[%d] %s — confronta le alternative in TABLE_DETAIL.", question, rows[0].Ordinal, clip(rows[0].Name, 120)), 1
}

func readingMessage(readings []analysis.TableItem, message string) string {
	for _, item := range readings {
		if item.Reading == "" {
			continue
		}
		line := fmt.Sprintf(" Colonna %d — %s.", item.Ordinal+1, item.Reading)
		if utf8.RuneCountInString(message+line) > 400 {
			break
		}
		message += line
	}
	return message
}

func (e Engine) CSVMeaningDecision(d analysis.TableDraft, compactLimit ...int) (next Object) {
	const code = analysis.CSVMeaningRequired
	const tool = "source.analysis.decide"
	var adopt, search []Object
	if p := d.RowClass.Pipeline; p.Pending() && d.RowClass.MeaningRetry == nil {
		if p.Retry.OwnCheck() {
			return ManualBlock(p.Retry.Stop, "La ricerca dei significati si è fermata per un errore interno di OUF. Il file va bene e resta caricato: non serve inviarlo di nuovo. Tra un quarto d'ora scrivi «riprendi» e la ricerca riparte. Se si ferma ancora, segnala questo codice a chi gestisce OUF.", "AGENT")
		}
		if orchestration.OwnerDenial(p.Retry.Stop) {
			return BatchBlock(p.Retry.Stop)
		}
		if p.Retry.Stopped() {
			return ManualBlock(p.Retry.Stop, "Ricerca sospesa. Verifica il catalogo e le autorizzazioni.", "AGENT")
		}
		next := e.batchCall(analysis.CSVMeaningLookup, "source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, Object{"notBefore": p.Retry.Due.UTC().Format(time.RFC3339Nano), "deadline": p.Retry.Deadline.UTC().Format(time.RFC3339Nano)})
		next["userMessage"] = p.Progress()
		if d.Start.CSV.ReviewMeanings() {
			next["userMessage"] = meaningPreparation
		}
		if p.Plan != nil {
			next["userMessage"] = csvKeySearching
		}
		if p.Retry.Waiting() {
			next["userMessage"] = csvServiceWait
		}
		if msg := p.LiveNotice(); msg != "" {
			next["userMessage"] = msg
		}
		return next
	}
	if retry := d.RowClass.MeaningRetry; retry != nil && slices.ContainsFunc(d.Items, func(item analysis.TableItem) bool {
		return item.Disposition.NeedsMeaning() && item.Disposition.ReasonCode != code
	}) {
		if retry.Stopped() {
			return ManualBlock(retry.Stop, "La verifica delle etichette è sospesa. Verifica il catalogo e le autorizzazioni.", "AGENT")
		}
		next := e.batchCall(analysis.CSVMeaningLookup, "source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, Object{"notBefore": retry.Due.UTC().Format(time.RFC3339Nano), "deadline": retry.Deadline.UTC().Format(time.RFC3339Nano)})
		next["userMessage"] = "Attendo il catalogo per verificare le etichette delle colonne."
		if retry.Waiting() {
			next["userMessage"] = csvServiceWait
		}
		return next
	}
	if d.Start.CSV.ReviewMeanings() {
		return nil
	}
	limit := analysis.BatchMaxItems
	short := len(compactLimit) > 0
	if short {
		limit = min(limit, max(1, compactLimit[0]))
	}
	var rows []analysis.TableItem
	for _, item := range d.Items {
		_, cause := d.RowClass.Pipeline.Outcome(item.Ordinal)
		if item.Disposition.ReasonCode == code || cause != "" && item.Disposition.Kind == "OPEN" {
			item.Disposition = item.Disposition.SafeMeanings()
			rows = append(rows, item)
			if len(rows) == limit {
				break
			}
		}
	}
	message, count := meaningQuestion(rows, short)
	if p := d.RowClass.Pipeline; p != nil && len(rows) > 0 {
		count = len(rows)
		message = "Chiedi in una sola volta quali significati confermare per tutte le colonne della bozza. Per le colonne senza esito chiedi se riformulare o escludere."
	}
	var required []int
	for _, item := range rows[:count] {
		required = append(required, item.Ordinal)
		opts := item.Disposition.MeaningOptions
		if len(opts) > 0 {
			change := Object{"ordinal": item.Ordinal, "action": "ADOPT"}
			if len(opts) == 1 {
				change["assessRef"] = item.Disposition.MeaningChoice(0)
			}
			adopt = append(adopt, change)
		}
		if item.RemainingAttempts > 0 {
			search = append(search, Object{"ordinal": item.Ordinal, "action": "REFORMULATE"})
		}
	}
	if count == 0 {
		return nil
	}
	defer csvReviewExit(d.ReviewScope, &next, required...)
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	var options []Object
	add := func(changes []Object, msg string) {
		args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision}
		if len(changes) > 0 {
			args["decisions"] = changes
		}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		options = append(options, csvPlanTemplate(args, code, msg))
	}
	// With no offers, leave decisions blank until the person answers.
	add(adopt, message)
	hint := "Chiedi una sola conferma. In decisions invia solo le scelte esplicite con reason per colonna. EXCLUDE solo per le colonne nominate dalla persona, mai per silenzio o assenza di proposte. Combina con ADOPT (assessRef da TABLE_DETAIL se manca) o REFORMULATE (intent di 1–3 parole, massimo 256 byte UTF-8)."
	if d.RowClass.Pipeline != nil {
		hint = "Una sola domanda per tutte le colonne. Invia le scelte esplicite e il motivo in reason. ADOPT per confermare un significato, REOPEN per rifiutare tutte le proposte di una colonna e continuare, REFORMULATE con intent per precisare, EXCLUDE solo su richiesta. Leggi le alternative in TABLE_DETAIL se necessario."
	}
	if !short && len(search) > 0 {
		add(search, "Per cercare di nuovo inserisci in intent 1–3 parole (massimo 256 byte UTF-8) e in reason il motivo.")
	}
	if !short && count == 1 && len(adopt) == 1 {
		options = append(options, e.csvExcludeOption(d.AnalysisID, d.ReviewID, d.Revision, code, rows[0].Ordinal))
	}
	if d.Start.CSV != nil && d.Start.CSV.Pin.CodelistV2() {
		for _, row := range rows[:count] {
			if c := row.Disposition.Preferred; c != nil && c.Codelist != nil && c.Codelist.Automatic {
				hint = automaticTitle(row.Name, c.Codelist.Schemes) + " Chiedi una sola conferma dei significati. Escludi solo le colonne indicate esplicitamente."
				break
			}
		}
	}
	if readings := d.Start.CSV.CSVReadings(rows[:count]); slices.ContainsFunc(readings, func(i analysis.TableItem) bool { return i.Reading != "" }) {
		hint = readingMessage(readings, "Confermi i significati e la lettura delle colonne? Indica quali vuoi correggere o escludere.")
	}
	return draftDecision(code, hint, options)
}
