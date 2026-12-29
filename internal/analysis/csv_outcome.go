package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// CSVOutcome counts what the published data of a finished load do not show.
// These are counts of the owner and names of columns, never values of the file.
type CSVOutcome struct {
	Excluded   int64 `json:",omitempty"` // Rows of the file that were left out by a rule or by the person.
	Held       int64 `json:",omitempty"` // Rows in quarantine: they wait for a correction, as the page of the data says.
	Unreadable int64 `json:",omitempty"` // Cells published empty because their value was not readable.
	Pending    int64 `json:",omitempty"` // Doubtful values at the end of the load: who decides them does not change this count.
	// These three describe loading (ouf.csv-row-outcome.v1). Internet
	// publication has its own counts in the current CSVOpenData.
	Entered    int64 `json:",omitempty"` // Rows that were loaded.
	Copies     int64 `json:",omitempty"` // Identical copies of a loaded row.
	NotRecords int64 `json:",omitempty"` // Rows that the person said are not data.
	// The columns with most unreadable cells. An older owner does not name them.
	Reasons []HeldReason    `json:",omitempty"`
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
	var reply struct{ Excluded, Unreadable, UnreadableColumns, PendingSummary, HeldRows, RowOutcome json.RawMessage }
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
	if rows, ok := orchestration.ReadRowOutcome(reply.RowOutcome); ok {
		out.Held, out.Excluded = rows.Held, rows.Excluded
		out.Reasons = heldReasons(reply.RowOutcome, rows.Held)
		if left := rows.Rows - rows.Entered; left > 0 {
			out.Entered, out.Copies, out.NotRecords = rows.Entered, rows.IdenticalCopies, rows.NotRecords
		}
	}
	if out.Excluded == 0 && out.Held == 0 && out.Copies == 0 && out.NotRecords == 0 && out.Unreadable == 0 && out.Pending == 0 {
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

// CSVReviewRows are the rows that a card leaves out. Told is empty when the
// owner does not say where every row goes.
type CSVReviewRows struct {
	HeldRows, RowCount int64
	PendingCopies      int64                      `json:"-"`
	Reasons            [6]HeldReason              `json:"-"`
	Told               orchestration.CSVRowCounts `json:"-"`
}

// Decode separately so malformed optional counts cannot invalidate a card.
func csvReviewRows(body []byte) CSVReviewRows {
	var reply struct{ RowOutcome json.RawMessage }
	if json.Unmarshal(body, &reply) == nil {
		if orchestration.PublicRows(reply.RowOutcome, CSVMaxColumns) != nil {
			return CSVReviewRows{}
		}
		if told, ok := orchestration.ReadRowOutcome(reply.RowOutcome); ok {
			if told.Rows == told.Entered {
				return CSVReviewRows{}
			}
			rows := CSVReviewRows{HeldRows: told.Held, RowCount: told.Rows, Told: told, PendingCopies: orchestration.PendingCopies(body)}
			copy(rows.Reasons[:], heldReasons(reply.RowOutcome, told.Held))
			return rows
		}
	}
	var rows CSVReviewRows
	if json.Unmarshal(body, &rows) != nil || rows.HeldRows <= 0 || rows.HeldRows > rows.RowCount {
		return CSVReviewRows{}
	}
	return rows
}

// CSVPracticeState is what a direct read of the practice declares about its
// end or its wait. An owner that does not declare it leaves it empty.
type CSVPracticeState struct {
	Comparison, AnalysisID       string
	ComparisonDue, ComparisonEnd time.Time

	ReviewRows   CSVReviewRows
	Visibility   CSVVisibility
	AwaitSummary bool
	Current      bool
	Published    bool   // The data are public and the owner sent their link.
	Link         string // Of the published data, or of the card to refresh.
	Stop         string // Why the practice does not go on, as a code.
	Recheck      bool   // The card waits for a check of its terms.
	Outcome      *CSVOutcome
	Numbered     bool // From the plan of this person, not from the owner.
}

// ReadCSVPracticeState reads the owner's reply before the chat projection,
// which removes its text. The text only helps to recognize the reason of a
// stop. It is never forwarded.
func ReadCSVPracticeState(body []byte) (state CSVPracticeState) {
	var reply struct {
		State, SourceID                                string
		Version                                        int64
		WorkflowState, ReasonCode, OnboardingVersionID string
		AllowedActions                                 []string
		Message                                        json.RawMessage
		Next                                           json.RawMessage
	}
	if json.Unmarshal(body, &reply) != nil {
		return state
	}
	state.Comparison, state.AnalysisID, state.ComparisonDue, state.ComparisonEnd = csvComparisonStep(reply.Next, reply.State, reply.SourceID, reply.OnboardingVersionID, reply.Version)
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
		state.AwaitSummary = v.SummaryInvalid
		state.Visibility = v
		state.Link = v.Link
		if state.Link == "" && v.OpenData != nil {
			state.Link = v.OpenData.ReviewURL
		}
		if v.VisibilityURL != "" {
			state.Link = v.VisibilityURL
		}
		state.Published, state.Outcome = state.Link != "", csvOutcome(body).withHeader(nil)
	case "IN_REVIEW":
		state.ReviewRows = csvReviewRows(body)
		var step struct{ Human struct{ ReviewURL string } }
		_ = json.Unmarshal(reply.Next, &step)
		state.Recheck, state.Link = slices.Contains(reply.AllowedActions, "HUMAN_RECHECK"), step.Human.ReviewURL
	case "SUPERSEDED", "REVOKED":
		if reply.State == "CURRENT" && reply.WorkflowState == "SUPERSEDED" {
			state.Current = true
			return state
		}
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
			if reason == CSVAllRowsQuarantined {
				state.Outcome = csvOutcome(body).withHeader(nil)
				link, _ := previewObject(body)["reviewUrl"].(string)
				if CSVReasonsLink(reply.OnboardingVersionID, link) {
					state.Link = link
				}
			}
			if strings.TrimPrefix(reason, "CSV_") == "DUPLICATE" {
				state.Link = duplicatePage(body)
			}
		}
	}
	return state
}

// Ordinals describe the current visibility, but only the corresponding
// revision of the saved plan can give them names.
func (state *CSVPracticeState) bindColumns(r CSVRevision, practice string, body []byte, header []string) {
	state.Outcome = csvOutcome(body).withHeader(header)
	var reply struct {
		Revision  int64
		BasisHash string
	}
	if json.Unmarshal(body, &reply) != nil || reply.Revision != r.Revision || r.BasisHash == "" || reply.BasisHash != r.BasisHash || r.loadedColumns() < 0 {
		return
	}
	if v, ok := r.visibility(previewObject(body), practice); ok {
		state.Visibility = v
	}
}

// A direct read has no frozen header. Older checkpoints may have kept
// column names before checking them, so apply this also on replay.
func (o *CSVOutcome) withHeader(header []string) *CSVOutcome {
	if o == nil || len(o.Columns) == 0 {
		return o
	}
	out := *o
	out.Columns = nil
	for _, col := range o.Columns {
		if slices.Contains(header, col.Name) {
			out.Columns = append(out.Columns, col)
		}
	}
	return &out
}

type HeldReason struct {
	Code  string
	Count int64
}

var heldLabels = map[string]string{
	"KEY_MISSING":      "senza codice",
	"KEY_REPEATED":     "con codice ripetuto",
	"NODE_KEY_MISSING": "senza codice dell’elemento collegato",
	"COLUMN_COUNT":     "con un numero di celle diverso dal previsto",
	"HEADER_REPEATED":  "con intestazione ripetuta",
	"NO_GROUP":         "senza una regola applicabile",
}

func (r HeldReason) Label() string { return heldLabels[r.Code] }

// Optional detail must account exactly once for every held row. Never
// retain owner prose, unknown codes or the questions attached to the counts.
func heldReasons(raw json.RawMessage, held int64) []HeldReason {
	var data struct{ Reasons []HeldReason }
	if held <= 0 || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &data) != nil || len(data.Reasons) > len(heldLabels) {
		return nil
	}
	seen := map[string]bool{}
	for _, r := range data.Reasons {
		if r.Label() == "" || seen[r.Code] || r.Count <= 0 || r.Count > held {
			return nil
		}
		seen[r.Code] = true
		held -= r.Count
	}
	if held != 0 {
		return nil
	}
	return data.Reasons
}

func (r *CSVRevision) practiceOutcomes(p CSVPin, body []byte) bool {
	if p.public() {
		return r.publicOutcomes(body, p.ColumnCount)
	}
	// A practice opened before the public pin can return the new envelope.
	var wire struct{ Terminal *bool }
	if json.Unmarshal(body, &wire) != nil {
		return false
	}
	return wire.Terminal == nil || r.publicOutcomes(body, CSVMaxColumns)
}

func (r *CSVRevision) publicOutcomes(body []byte, n int) bool {
	var w struct{ RowOutcome, LoadOutcome, FailedRules json.RawMessage }
	if !ValidEvidenceJSON(body) || json.Unmarshal(body, &w) != nil {
		return false
	}
	if c, ok := orchestration.ReadCSVContinuation(body); ok && c != nil {
		w.RowOutcome = orchestration.CSVOutcomeFields("rowOutcome", w.RowOutcome)
		w.LoadOutcome = orchestration.CSVOutcomeFields("loadOutcome", w.LoadOutcome)
		w.FailedRules = orchestration.CSVOutcomeFields("failedRules", w.FailedRules)
	}
	rows := orchestration.PublicRows(w.RowOutcome, n)
	load := orchestration.PublicLoad(w.LoadOutcome, n)
	rules := orchestration.PublicRules(w.FailedRules, n)
	if w.RowOutcome != nil && rows == nil || w.LoadOutcome != nil && load == nil || w.FailedRules != nil && rules == nil {
		return false
	}
	r.RowOutcome, r.LoadOutcome, r.FailedRules = rows, load, rules
	return true
}
