package analysis

import (
	"encoding/json"
	"slices"
)

// CSVOutcome counts what the published data of a finished load do not show.
// These are counts of the owner, never values or names of the file.
type CSVOutcome struct {
	Excluded   int64 `json:",omitempty"` // Rows of the file that were left out.
	Unreadable int64 `json:",omitempty"` // Cells published empty because their value was not readable.
	Pending    int64 `json:",omitempty"` // Codes that still wait for a confirmation.
}

// A larger count is no count of a file. Nine digits also keep every message
// within the length of the contract.
const csvOutcomeMax = 999_999_999

// csvOutcome reads the counts of the owner. All of them are optional: a
// missing or malformed one is not told and never stops the publication.
// Nothing to tell is nil, so the saved checkpoint is the same as before.
func csvOutcome(body []byte) *CSVOutcome {
	var reply struct{ Excluded, Unreadable, PendingSummary json.RawMessage }
	if json.Unmarshal(body, &reply) != nil {
		return nil
	}
	count := func(raw json.RawMessage) int64 {
		var n int64
		if json.Unmarshal(raw, &n) != nil || n < 0 || n > csvOutcomeMax {
			return 0
		}
		return n
	}
	var pending struct{ Codes json.RawMessage }
	_ = json.Unmarshal(reply.PendingSummary, &pending)
	out := CSVOutcome{Excluded: count(reply.Excluded), Unreadable: count(reply.Unreadable), Pending: count(pending.Codes)}
	if out == (CSVOutcome{}) {
		return nil
	}
	return &out
}

// CSVPracticeState is what a direct read of the practice declares about its
// end or its wait. An owner that does not declare it leaves it empty.
type CSVPracticeState struct {
	Published bool   // The data are public and the owner sent their link.
	Link      string // Of the published data, or of the card to refresh.
	Stop      string // Why the practice does not go on, as a code.
	Recheck   bool   // The card waits for a check of its terms.
	Outcome   *CSVOutcome
}

// ReadCSVPracticeState reads the owner's reply before the chat projection,
// which removes its text. The text only helps to recognize the reason of a
// stop. It is never forwarded.
func ReadCSVPracticeState(body []byte) (state CSVPracticeState) {
	var reply struct {
		WorkflowState, ReasonCode string
		AllowedActions            []string
		PublishedDataURL, Message json.RawMessage
		Next                      json.RawMessage
	}
	if json.Unmarshal(body, &reply) != nil {
		return state
	}
	switch reply.WorkflowState {
	case "ACTIVE":
		_ = json.Unmarshal(reply.PublishedDataURL, &state.Link)
		state.Published, state.Outcome = state.Link != "", csvOutcome(body)
	case "IN_REVIEW":
		var step struct{ Human struct{ ReviewURL string } }
		_ = json.Unmarshal(reply.Next, &step)
		state.Recheck, state.Link = slices.Contains(reply.AllowedActions, "HUMAN_RECHECK"), step.Human.ReviewURL
	case "SUPERSEDED", "REVOKED":
		state.Stop = reply.WorkflowState
	case "APPROVED":
		if reply.ReasonCode == "READINESS_BLOCKED" {
			state.Stop = csvStopUnnamed
		}
	}
	if state.Stop != "" {
		var message string
		_ = json.Unmarshal(reply.Message, &message)
		if reason := csvExecutionReason(reply.Next, message); reason != "" {
			state.Stop = reason
		}
	}
	return state
}
