package nextstep

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// Every row of the file is told whenever the owner says where it went, also in
// the message that offers the publication on the internet.
func TestLoadedRowsAreAlwaysTold(t *testing.T) {
	const origin, id = "https://api.banco.test:59443", "340be50a-1515-45ac-97b2-f2ddc541aee6"
	const page = origin + "/trusted-human/published-data/?practice=" + id
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	n := func(v int64) *int64 { return &v }
	public := origin + "/opendata/rastrelliere"
	three := 3
	for _, rows := range []analysis.CSVOutcome{
		{Entered: 91, Held: 3, Copies: 1, NotRecords: 1},
		{Entered: 91, Held: 3, Copies: 1, NotRecords: 1, Excluded: 4, Unreadable: 7, Pending: 2, Columns: []analysis.CSVUnreadable{{Name: strings.Repeat("colonna ", 9), Cells: 7}}},
		{Entered: 91234, Held: 1234, Copies: 1345, NotRecords: 1456, Excluded: 1567, Unreadable: 1678, Pending: 1789},
		{Entered: 91, Copies: 5},
	} {
		for name, v := range map[string]analysis.CSVVisibility{
			"offer":   {OpenData: &analysis.CSVOpenData{Status: "OFF", ReviewURL: page}},
			"offered": {OpenData: &analysis.CSVOpenData{Status: "OFF", ReviewURL: page}, Offered: true},
			"active":  {OpenData: &analysis.CSVOpenData{Status: "ACTIVE", ReviewURL: page, URL: public, Rows: rows.Entered - 1, ExcludedByPerson: n(1), ExcludedByRule: n(rows.Held), ToDecide: n(0)}},
			"held":    {OpenData: &analysis.CSVOpenData{Status: "HELD", ReviewURL: page, URL: public, Rows: rows.Entered - 1, ToDecide: n(1)}},
			"stopped": {OpenData: &analysis.CSVOpenData{Status: "STOPPED", ReviewURL: page}},
			"off":     {OpenDataOff: true, VisibilityURL: page},
			"page":    {VisibilityURL: page},
			"missing": {},
			"link":    {},
		} {
			for _, columns := range []*int{nil, &three} {
				msg := fmt.Sprintf("Con le tue autorizzazioni puoi leggere %d oggetti", rows.Entered) + "."
				if rows.Held > 0 {
					msg = strings.TrimSuffix(msg, ".") + heldReceipt(rows.Held) + csvReloadAdvice
				}
				next := apiDone("READ_VERIFIED", msg, "SUCCEEDED")
				v.PublicColumns, v.Link = columns, page
				if name == "missing" {
					v.Link = ""
				}
				o := rows
				AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: v, Outcome: &o, Passing: name == "missing"})
				msg = next["userMessage"].(string)
				if runes(msg) > 400 || name != "missing" && !strings.HasSuffix(msg, page) || v.OpenData != nil && !strings.Contains(msg, v.OpenData.URL) {
					t.Error(name, runes(msg), msg)
				}
				told := []int64{rows.Entered, rows.Held, rows.Copies, rows.NotRecords, rows.Excluded}
				if rows.Entered < 1000 || name == "link" {
					told = append(told, rows.Unreadable, rows.Pending)
				}
				for _, part := range told {
					if part > 0 && !strings.Contains(msg, fmt.Sprint(part)) {
						t.Error(name, "missing", part, msg)
					}
				}
				if strings.Contains(msg, "in attesa di correzione") {
					t.Error("held rows told twice", msg)
				}
			}
		}
	}
}
