package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode"
)

// CSVOutcome counts what the published data of a finished load do not show.
// These are counts of the owner and names of columns, never values of the file.
type CSVOutcome struct {
	Excluded   int64 `json:",omitempty"` // Rows of the file that were left out by a rule or by the person.
	Held       int64 `json:",omitempty"` // Rows in quarantine: they wait for a correction, as the page of the data says.
	Unreadable int64 `json:",omitempty"` // Cells published empty because their value was not readable.
	Pending    int64 `json:",omitempty"` // Doubtful values at the end of the load: who decides them does not change this count.
	// The columns with most unreadable cells. An older owner does not name them.
	Columns []CSVUnreadable `json:",omitempty"`
}

type CSVUnreadable struct {
	Name  string
	Cells int64
}

const csvUnreadableColumns = 3

// A larger count is no count of a file. Nine digits also keep every message
// within the length of the contract.
const csvOutcomeMax = 999_999_999

// csvOutcome reads the counts of the owner. All of them are optional: a
// missing or malformed one is not told and never stops the publication.
// Nothing to tell is nil, so the saved checkpoint is the same as before.
func csvOutcome(body []byte) *CSVOutcome {
	var reply struct{ Excluded, Unreadable, UnreadableColumns, PendingSummary, HeldRows json.RawMessage }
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
	out := CSVOutcome{Excluded: count(reply.Excluded), Held: count(reply.HeldRows), Unreadable: count(reply.Unreadable), Pending: count(pending.Codes)}
	// The load counts every row that did not enter. Those in quarantine are
	// told by their own name, and never twice.
	if out.Excluded >= out.Held {
		out.Excluded -= out.Held
	}
	if out.Excluded == 0 && out.Held == 0 && out.Unreadable == 0 && out.Pending == 0 {
		return nil
	}
	var columns []struct{ Name, Count json.RawMessage }
	if out.Unreadable == 0 || json.Unmarshal(reply.UnreadableColumns, &columns) != nil {
		return &out
	}
	for _, c := range columns {
		var name string
		cells := count(c.Count)
		if json.Unmarshal(c.Name, &name) != nil || cells == 0 || cells > out.Unreadable || !UsableColumnName(name) || strings.ContainsFunc(name, unicode.IsControl) {
			continue
		}
		out.Columns = append(out.Columns, CSVUnreadable{name, cells})
	}
	slices.SortStableFunc(out.Columns, func(a, b CSVUnreadable) int { return int(b.Cells - a.Cells) })
	out.Columns = out.Columns[:min(len(out.Columns), csvUnreadableColumns)]
	return &out
}

type CSVReviewRows struct{ HeldRows, RowCount int64 }

// Decode separately so malformed optional counts cannot invalidate a card.
func csvReviewRows(body []byte) CSVReviewRows {
	var rows CSVReviewRows
	if json.Unmarshal(body, &rows) != nil || rows.HeldRows <= 0 || rows.HeldRows > rows.RowCount {
		return CSVReviewRows{}
	}
	return rows
}

// CSVPracticeState is what a direct read of the practice declares about its
// end or its wait. An owner that does not declare it leaves it empty.
type CSVPracticeState struct {
	ReviewRows CSVReviewRows
	Visibility CSVVisibility
	Published  bool   // The data are public and the owner sent their link.
	Link       string // Of the published data, or of the card to refresh.
	Stop       string // Why the practice does not go on, as a code.
	Recheck    bool   // The card waits for a check of its terms.
	Outcome    *CSVOutcome
}

// ReadCSVPracticeState reads the owner's reply before the chat projection,
// which removes its text. The text only helps to recognize the reason of a
// stop. It is never forwarded.
func ReadCSVPracticeState(body []byte) (state CSVPracticeState) {
	var reply struct {
		WorkflowState, ReasonCode, OnboardingVersionID string
		AllowedActions                                 []string
		Message                                        json.RawMessage
		Next                                           json.RawMessage
	}
	if json.Unmarshal(body, &reply) != nil {
		return state
	}
	switch reply.WorkflowState {
	case "WITHDRAWN":
		state.Stop = "WITHDRAWN" // The person withdrew this publication. A duplicate names the earlier one.
		return state
	case "ACTIVE":
		fields := previewObject(body)
		// The direct practice has no bound plan. Only ROW_MODEL can attest the count.
		delete(fields, "publicColumns")
		v, ok := (CSVRevision{}).visibility(fields, reply.OnboardingVersionID)
		if !ok || !ValidEvidenceJSON(body) {
			return state
		}
		state.Visibility = v
		state.Link = v.Link
		if state.Link == "" && v.OpenData != nil {
			state.Link = v.OpenData.ReviewURL
		}
		if v.VisibilityURL != "" {
			state.Link = v.VisibilityURL
		}
		state.Published, state.Outcome = state.Link != "", csvOutcome(body)
	case "IN_REVIEW":
		state.ReviewRows = csvReviewRows(body)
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
			if strings.TrimPrefix(reason, "CSV_") == "DUPLICATE" {
				state.Link = duplicatePage(body)
			}
		}
	}
	return state
}
