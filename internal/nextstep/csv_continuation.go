package nextstep

import (
	"encoding/json"
	"maps"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const CSVAnomalies = "CSV_VISIBLE_ANOMALIES"
const CSVPartial = "CSV_PARTIAL_REVIEW"

func CSVHuman(reason string) bool {
	return reason == orchestration.CSVTermRecheck || reason == orchestration.CSVRename || reason == CSVAnomalies || reason == CSVPartial || reason == analysis.CSVAllRowsQuarantined
}

const csvPartialMessage = "Controlla nella scheda THS la proposta e le eventuali righe in quarantena. Dopo la decisione riprendo questa pratica."

func csvLinksNotice(obs Object) string {
	raw, err := json.Marshal(obs["rowOutcome"])
	if d := orchestration.PublicRows(raw, analysis.CSVMaxColumns); err == nil && d != nil {
		return d.LinksNotice()
	}
	return ""
}

func CSVFileChanged() Object {
	return ManualBlock("CSV_FILE_CHANGED", "Il file è stato sostituito. Per riprendere questa pratica serve il file originale.", "AGENT")
}

// The version can stay unchanged when THS records an answer on the lot.
func CSVWaitBinding(c *orchestration.CSVContinuation, publication string, reason string) string {
	// Only a publication already visible at issue time has a lot receipt.
	fields := []any{c.PracticeRef, c.SourceID, c.ProfileHash, c.Revision, c.BasisHash, c.ReceiptRef}
	if reason == CSVAnomalies {
		fields = append(fields, c.OutcomeReceiptRef, publication)
	}
	return analysis.Digest(fields)
}

// A confirmed rename creates a new proposal and invalidates the old receipt.
func RenameBinding(c *orchestration.CSVContinuation, revision int64) string {
	return analysis.Digest([]any{c.PracticeRef, c.SourceID, c.ProfileHash, revision})
}

func (e Engine) csvHuman(c *orchestration.CSVContinuation, obs Object, tool string, args Object, end time.Time) Object {
	if c.WaitingForTerms() && e.Valid != nil && e.Valid(tool, args) {
		// The registry is still working. Discard only the old card's clock.
		card := maps.Clone(obs)
		delete(card, "expiresAt")
		delete(card, "reviewUrl")
		if !end.IsZero() {
			card["deadline"] = end.UTC().Format(time.RFC3339Nano)
		}
		wait := e.ownerPoll(CSVProgress, tool, args, card, []string{"ACTIVE", "REVOKED", "SUPERSEDED"})
		if wait["action"] == "POLL" {
			setWaitMessage(wait, need("La verifica dei termini è ancora in corso. Attendo la risposta del registro e ricontrollo la pratica."))
		}
		return wait
	}
	reason, decision := c.Next.Reason, "RECHECK"
	link, _ := obs["reviewUrl"].(string)
	challenge, _ := obs["challengeId"].(string)
	pub, _ := obs["publicationRef"].(string)
	switch {
	case c.Next.Action == "WAIT_FOR_HUMAN":
		if reason != orchestration.CSVTermRecheck {
			reason, decision = CSVPartial, "APPROVE_OR_REJECT"
		} else if obs["expiresAt"] == nil {
			link = ""
		}
		if c.ChallengeStatus != "CREATED" || !orchestration.CSVChallengeLink(link, challenge) {
			link = ""
		}
	case reason == orchestration.CSVRename:
		if n := c.Next; n.Action != "BLOCKED" || c.State != "VERIFIED" || !c.RenameLink(link) {
			link = ""
		}
	case reason == CSVAnomalies:
		if c.AnomalyReviewPending == nil || !*c.AnomalyReviewPending || !analysis.CSVPublicationRef(pub) || !orchestration.CSVChallengeLink(link, challenge) {
			link = ""
		}
	case reason == analysis.CSVAllRowsQuarantined:
		if !orchestration.CSVReasonsLink(c.PracticeRef, link) {
			link = ""
		}
	default:
		link = ""
	}
	if link == "" || e.Issue == nil || e.Valid == nil || !e.Valid(tool, args) {
		return ManualBlock("OWNER_REVIEW_LINK_REQUIRED", "Rileggi la pratica per verificare la scheda THS.", "AGENT")
	}
	now := e.clock()
	if end.IsZero() {
		end = now.Add(24 * time.Hour)
	}
	if expires, ok := obs["expiresAt"].(string); ok {
		t, err := time.Parse(time.RFC3339Nano, expires)
		if err != nil || !now.Before(t) {
			return ManualBlock("WAIT_DEADLINE_EXPIRED", "La scheda è scaduta. Rileggi la pratica per verificare il rinnovo.", "AGENT")
		}
		if t.Before(end) {
			end = t
		}
	}
	if cutoff, ok := obs["waitUntil"].(string); ok {
		bound, err := time.Parse(time.RFC3339Nano, cutoff)
		if err != nil || !now.Before(bound) {
			return ManualBlock("WAIT_DEADLINE_EXPIRED", "Rileggi la pratica per verificare la scadenza.", "AGENT")
		}
		if bound.Before(end) {
			end = bound
		}
	}
	card := Object{"reviewUrl": link, "waitUntil": end.UTC().Format(time.RFC3339Nano), "observationVersion": CSVWaitBinding(c, pub, reason), "csvVersion": c.Version}
	if reason == orchestration.CSVRename {
		card["successor"] = RenameBinding(c, c.Revision+1)
	} else if reason == CSVAnomalies {
		// Withdrawal removes the lot, never the underlying proposal receipt.
		card["successor"] = CSVWaitBinding(c, "", "")
	}
	for _, k := range []string{"notBefore", "transportNotBefore", "retryAfterSeconds", "pollAfterSeconds"} {
		if v := obs[k]; v != nil {
			card[k] = v
		}
	}
	next := e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: reason, Actor: "HUMAN_THS", Decision: decision, Tool: tool}, args, card)
	if notice := csvLinksNotice(obs); reason == CSVPartial && next["action"] == "WAIT_FOR_HUMAN" && notice != "" {
		setWaitMessage(next, need(csvPartialMessage), need(notice))
	}
	return next
}

// The owner chooses the action. Only a read bound to the returned selector
// or an independently checked renewal can become an executable chat command.
func (e Engine) CSVDeclared(input, obs Object, c *orchestration.CSVContinuation) Object {
	invalid := func() Object {
		return ManualBlock("OWNER_STATE_UNKNOWN", "Verifica la pratica e la revisione prima di continuare.", "AGENT")
	}
	if input["sourceId"] != nil && input["sourceId"] != c.SourceID || input["onboardingVersionId"] != nil && input["onboardingVersionId"] != c.PracticeRef {
		return invalid()
	}
	n := c.Next
	if n.Reason == "CSV_FILE_CHANGED" {
		return CSVFileChanged()
	}
	if c.Terminal {
		if n.Action == "DONE" {
			if n.Reason == "CSV_REJECTED" {
				return apiDone(n.Reason, csvMessages["REJECTED"], n.Outcome)
			}
			if n.Reason == "CSV_VISIBLE" {
				raw, _ := json.Marshal(obs["loadOutcome"])
				return apiDone(n.Reason, csvLoadMessage(orchestration.PublicLoad(raw, analysis.CSVMaxColumns)), n.Outcome)
			}
			return apiDone(n.Reason, "La pratica è conclusa.", n.Outcome)
		}
		if n.Action == "BLOCKED" && n.Reason == "CSV_DUPLICATE" && c.WorkflowState == "SUPERSEDED" {
			step := e.csvDuplicate("source.onboarding.read", Object{"sourceId": c.SourceID, "onboardingVersionId": c.PracticeRef})
			AddDuplicatePage(step, analysis.CSVDuplicateLink(obs["visibilityUrl"]))
			return step
		}
		if n.Reason == "CSV_WITHDRAWN" && c.WorkflowState == "WITHDRAWN" {
			return ManualBlock(n.Reason, csvStopMessage(n.Reason), "AGENT")
		}
		return ManualBlock(n.Reason, "La pratica si è chiusa senza proseguire.", "AGENT")
	}
	const tool = "source.onboarding.read"
	if c.Resume == nil || !c.IsPracticeRead(*c.Resume) {
		return invalid()
	}
	args := Object{"sourceId": c.Resume.Arguments.SourceID, "onboardingVersionId": c.Resume.Arguments.OnboardingVersionID}
	if n.Action == "WAIT_FOR_HUMAN" || n.Actor == "HUMAN_THS" {
		return e.csvHuman(c, obs, tool, args, time.Time{})
	}
	if c.IsPracticeRead(n) {
		step := e.ownerCall(n.Reason, tool, args, obs)
		if step["action"] == "CALL_TOOL" {
			step["userMessage"] = c.Resume.UserMessage
		}
		return step
	}
	if n.Action == "POLL" && n.Tool == tool {
		e.PollIntervalSeconds = max(e.PollIntervalSeconds, n.PollAfterSeconds)
		wait := e.ownerPoll(n.Reason, tool, args, obs, n.TerminalStates)
		if analysis.CSVWithdrawal(c) && wait["action"] == "POLL" {
			setWaitMessage(wait, need(csvHoldMessage("WITHDRAWAL")))
		}
		return wait
	}
	if n.Action == "CALL_TOOL" && n.Tool == "source.onboarding.review.prepare" {
		raw, _ := json.Marshal(obs)
		if state := analysis.ReadCSVPracticeState(raw); state.AnalysisID != "" && (input["analysisId"] == nil || input["analysisId"] == state.AnalysisID) && (obs["analysisId"] == nil || obs["analysisId"] == state.AnalysisID) {
			return e.csvPrepareCard(state.AnalysisID)
		}
		return e.PublicPractice(input, obs, invalid())
	}
	if n.Action != "BLOCKED" || n.Actor == "" {
		return invalid()
	}
	msg := "Controlla la pratica prima di proseguire."
	switch n.Reason {
	case "CSV_PROPOSAL_REQUIRED":
		msg = "Prepara la proposta per questa pratica dopo aver verificato le colonne."
	case "CSV_COMMAND_UNKNOWN":
		msg = "Verifica la richiesta originale con la stessa chiave e la stessa impronta. Non avviare un nuovo comando."
	case "CODELIST_ABSTAIN":
		msg = "Rivedi il vocabolario della colonna indicata e ripresenta la proposta."
	case "KEY_UNIQUENESS_OR_MINIMALITY":
		msg = "Quale chiave identifica la riga alla fonte?"
	}
	return ManualBlock(n.Reason, msg, n.Actor)
}
