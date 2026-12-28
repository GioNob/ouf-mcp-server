package analysis

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// The person opened other columns in the card: the saved proposal no longer
// bounds the count. The checkpoint in the database writes that as null.
func TestPublicColumnsAfterTheCardChangedThem(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	practice := uuid.NewString()
	link := "https://ths.invalid/trusted-human/published-data/?practice=" + practice
	raw, _ := json.Marshal(CSVRevision{State: "VISIBLE"})
	var saved CSVRevision
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	v, ok := saved.visibility(csvObject{"visibilityUrl": link, "publicColumns": json.Number("5")}, practice)
	if !ok || v.VisibilityURL != link || v.PublicColumns == nil || *v.PublicColumns != 5 {
		t.Fatal("the link is lost after the card", saved.loadedColumns(), v)
	}
}

func TestLostLinkLeavesItsCause(t *testing.T) {
	var out bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	defer slog.SetDefault(before)
	linkLost(t.Context(), "OWNER_LINK_ABSENT")
	if got := out.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, `"msg":"CSV_PUBLISHED_LINK_LOST"`) || !strings.Contains(got, `"cause":"OWNER_LINK_ABSENT"`) || !strings.Contains(got, `"level":"WARN"`) {
		t.Fatal(got)
	}
}

func TestRowOutcomeOfTheOwner(t *testing.T) {
	const whole = `{"contract":"ouf.csv-row-outcome.v1","rows":86,"entered":81,"held":4,"identicalCopies":1,"notRecords":0,"excluded":0,"reasons":[{"code":"KEY_MISSING","count":2},{"code":"KEY_REPEATED","count":2}],"questionCount":0,"questions":[]}`
	body := func(rows string) []byte { return []byte(`{"excluded":5,"heldRows":4,"rowOutcome":` + rows + `}`) }
	if o := csvOutcome(body(whole)); o == nil || o.Entered != 81 || o.Held != 4 || o.Copies != 1 || o.Excluded != 0 {
		t.Fatal(o)
	}
	// A file that enters whole has nothing to explain.
	if o := csvOutcome([]byte(`{"rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":3,"entered":3,"held":0,"identicalCopies":0,"notRecords":0,"excluded":0}}`)); o != nil {
		t.Fatal(o)
	}
	for name, rows := range map[string]string{
		"absent":         `null`,
		"other contract": strings.Replace(whole, ".v1", ".v2", 1),
		"wrong sum":      strings.Replace(whole, `"entered":81`, `"entered":82`, 1),
		"missing":        strings.Replace(whole, `"identicalCopies":1,`, "", 1),
		"text":           strings.Replace(whole, `"held":4`, `"held":"4"`, 1),
	} {
		if o := csvOutcome(body(rows)); o == nil || o.Entered != 0 || o.Copies != 0 || o.Held != 4 || o.Excluded != 1 {
			t.Error(name, o)
		}
	}
}

func TestOpenDataConfiguration(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	id := uuid.NewString()
	link := "https://ths.invalid/trusted-human/published-data/?practice=" + id
	fields := csvObject{"visibilityUrl": link}
	t.Setenv(OpenDataBaseSetting, "https://data.invalid")
	if v, ok := (CSVRevision{}).visibility(fields, id); !ok || v.OpenDataOff {
		t.Error(v)
	}
	t.Setenv(OpenDataBaseSetting, "")
	fields["openData"] = csvObject{"status": "OFF", "url": nil, "rows": json.Number("0"), "toDecide": json.Number("0"), "reviewUrl": link}
	if v, ok := (CSVRevision{}).visibility(fields, id); !ok || !v.OpenDataOff || v.OpenData != nil {
		t.Error(v)
	}
}

func TestDirectPracticeCannotNameUnverifiedColumns(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	id := uuid.NewString()
	state := ReadCSVPracticeState([]byte(`{"workflowState":"ACTIVE","onboardingVersionId":"` + id + `","visibilityUrl":"https://ths.invalid/trusted-human/published-data/?practice=` + id + `","unreadable":1,"unreadableColumns":[{"name":"SENTINEL","count":1}]}`))
	if state.Outcome == nil || len(state.Outcome.Columns) != 0 {
		t.Fatal(state.Outcome)
	}
}
