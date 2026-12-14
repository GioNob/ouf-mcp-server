package nextstep

import (
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const RowReviewRequired = "ROW_MODEL_REVIEW_REQUIRED"

func (e Engine) RowNext(id string, p analysis.RowProgress, expires time.Time) Object {
	const read, decide = "source.analysis.read", "source.analysis.decide"
	r := p.Current
	args := Object{"analysisId": id, "expectedRevision": r.Revision}
	if page := p.Pending; page.View != "" {
		args["view"], args["offset"] = page.View, page.Offset
		if page.Term != "" {
			args["term"] = page.Term
		}
		if page.View == "COMPARE" {
			args["alternative"] = page.Alternative
		}
		return e.BatchPageNext(args, false)
	}
	switch r.Station {
	case "SEARCH", "COMPARE":
		args["view"] = r.Station
		if p.Contracts.Model != "" {
			args["offset"] = 0
			if r.Station == "COMPARE" {
				args["alternative"] = 0
			}
		}
		return e.ownerCall("ROW_MODEL_"+r.Station, read, args, nil)
	case "PROPOSE", "VERIFY":
		if e.CommandKey == nil {
			return BatchBlock("ROW_MODEL_COMMAND_UNAVAILABLE")
		}
		args["rowAction"], args["basisHash"] = r.Station, r.BasisHash
		args["commandKey"] = e.CommandKey(decide, args, nil, nil)
		if r.Station == "VERIFY" {
			return e.ownerCall("ROW_MODEL_VERIFY", decide, args, nil)
		}
		const reason = "ROW_MODEL_PROPOSAL_REQUIRED"
		return Block(reason, "", "Confronta le letture sugli stessi campi. Motiva la scelta del piano o chiedi una rettifica in THS per la lettura alternativa.",
			manualOption{tool: decide, reason: reason, args: args, message: "Usa planHash o alternativeHash come readingHash e indica il motivo in reason."})
	case "THS":
		if p.ReviewExpires.Before(expires) {
			expires = p.ReviewExpires
		}
		if e.Signer == nil || len(e.Binding) == 0 || !e.clock().Before(expires) || !validReviewURL(p.ReviewURL) {
			return BatchBlock("ROW_MODEL_WAIT_UNAVAILABLE")
		}
		ref := WaitRef{Read: read, Args: Object{"analysisId": id, "view": "STATUS"}, Version: r.BasisHash,
			URL: p.ReviewURL, Deadline: expires.UTC().Format(time.RFC3339Nano), Reason: RowReviewRequired, Decision: "APPROVE_OR_REJECT"}
		if r.ReadingHash != p.PlanHash {
			ref.Decision = "RECHECK"
		}
		token, err := e.Signer.sealWait(ref, e.Binding, true)
		if err != nil {
			return BatchBlock("ROW_MODEL_WAIT_UNAVAILABLE")
		}
		next := ref.Next(token)
		next["actor"] = "HUMAN_THS"
		return next
	case "ATTESA_LOTTO":
		// Only readRow can set this transient flag after checking the exact
		// tenant, unit, current mandate and verified owner receipt.
		if p.PeriodicResume && manifest.RowModelPeriodicEnabled() {
			args := Object{"view": "OPEN"}
			message := "Piano confermato in THS. Leggi la pratica per verificare il prossimo passo."
			if p.PracticeRef != "" {
				args["practiceRef"] = p.PracticeRef
			} else {
				message = "Piano confermato in THS. Leggi le pratiche autorizzate e chiedi quale riprendere."
			}
			if e.Valid == nil || !e.Valid(apiRead, args) {
				return invalidAPIResult()
			}
			next := e.ownerCall("ATTESA_LOTTO", apiRead, args, nil)
			if next["action"] == "CALL_TOOL" {
				next["userMessage"] = message
			}
			return next
		}
		next := step("DONE", "ATTESA_LOTTO", "Piano confermato in THS. Le verifiche differite restano in attesa del lotto. Nessuna acquisizione avviata.")
		next["outcome"] = "SUCCEEDED"
		return next
	default:
		return ManualBlock("ROW_MODEL_BLOCKED", "Esamina i rilievi della verifica con il funzionario.", "HUMAN_THS")
	}
}
