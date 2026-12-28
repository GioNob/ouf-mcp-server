package postgres

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

// The chat hides the proposals of a column that waits for the person. The search
// that ouf offers there has no reason field, and must be accepted as it is.
func TestCSVPostgresOtherWordsWithHiddenProposals(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, model, binding, _ := csvDraftFixture(t, true, true)
	binding.MeaningReview = true
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	row := analysis.TableRowClass{ClassRef: model.Plan.Roots["record"], State: "SELECT"}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, id, row); err != nil {
		t.Fatal(err)
	}
	waiting := analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired, Preferred: &analysis.TableCandidate{TermRef: "urn:a", Path: []string{"urn:l", "urn:a"}}}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$2,due_at=null,
	 work=jsonb_build_object('publishedSearch',true,'searchCatalog',$3::text,'started',$4::text) where analysis_id=$1 and ordinal=0`,
		id, waiting, binding.Pin.SearchVersion(), time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil {
		t.Fatal(err)
	}
	words := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision, Action: "decide", Changes: []analysis.TableChange{{Ordinal: new(0), Action: "REFORMULATE", Intent: "codice univoco"}}}
	receipt, err := store.ApplyTableCommand(ctx, scope, id, "", sum, words, time.Now())
	if err != nil || receipt.Outcomes[0].Status != "RECORDED" || receipt.Phase != "DISCOVERY" {
		t.Fatal(receipt, err)
	}
	var work analysis.TableWorkState
	if err := store.pool.QueryRow(ctx, `select work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=0`, id).Scan(&work); err != nil {
		t.Fatal(err)
	}
	if len(work.RejectedMeanings) != 0 || work.Intent != "codice univoco" {
		t.Fatal("refused without being shown", work.RejectedMeanings, work.Intent)
	}
	choose := analysis.TableCommand{Key: uuid.NewString(), Revision: receipt.Revision, Action: "decide", Changes: []analysis.TableChange{{Ordinal: new(0), Action: "ADOPT"}}}
	if _, err = store.ApplyTableCommand(ctx, scope, id, "", sum, choose, time.Now()); err == nil {
		t.Fatal("a meaning chosen outside the card")
	}
}

// The agent answers for three columns without proposals. The round survives a
// restart, a repeated command changes nothing, and the second round is the last.
func TestCSVPostgresOtherWords(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, model, binding, _ := csvDraftFixture(t, true, true)
	binding.MeaningReview, binding.ColumnMeaningRule = true, "D187-v1"
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	version := binding.Pin.SearchVersion()
	row := analysis.TableRowClass{ClassRef: model.Plan.Roots["record"], State: "SELECT"}
	if err := json.Unmarshal([]byte(`{"Stage":8,"Columns":{"0":{"Stage":8,"Batch":{"ID":"a"}},"1":{"Stage":8,"Batch":{"ID":"b"}},"2":{"Stage":8,"Batch":{"ID":"c"}}}}`), &row.Pipeline); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, id, row); err != nil {
		t.Fatal(err)
	}
	open := `{"kind":"OPEN","reasonCode":"NO_FIT_CANDIDATE","reason":"Nessuna corrispondenza trovata"}`
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$2::jsonb,due_at=null,
	 work=jsonb_build_object('publishedSearch',true,'searchCatalog',$3::text,'started',$4::text,'searchedIntents',jsonb_build_array(name)) where analysis_id=$1`,
		id, open, version, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	listed := func() (analysis.TableDraft, []analysis.CSVColumnRef) {
		t.Helper()
		d, items, _, err := (&Store{pool: store.pool}).CSVSnapshot(ctx, scope, id, sum)
		if err != nil {
			t.Fatal(err)
		}
		return d, d.OtherWords(items, time.Now())
	}
	d, list := listed()
	if len(list) != 3 {
		t.Fatal("columns", list)
	}
	// The second column is left out, the third repeats its own title.
	words := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision, Action: "decide", Changes: []analysis.TableChange{
		{Ordinal: new(0), Action: "REFORMULATE", Intent: "capienza"}, {Ordinal: new(2), Action: "REFORMULATE", Intent: list[2].Name}}}
	receipt, err := store.ApplyTableCommand(ctx, scope, id, "", sum, words, time.Now())
	if err != nil || receipt.Outcomes[0].Status != "RECORDED" || receipt.Outcomes[1].ReasonCode != "CSV_SEARCH_REPEATED" || receipt.Phase != "DISCOVERY" {
		t.Fatal(receipt, err)
	}
	again, err := store.ApplyTableCommand(ctx, scope, id, "", sum, words, time.Now())
	if err != nil || !reflect.DeepEqual(again, receipt) {
		t.Fatal("repeated command", again, err)
	}
	words.Changes[0].Intent = "altro"
	if _, err = store.ApplyTableCommand(ctx, scope, id, "", sum, words, time.Now()); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal(err)
	}
	asked := func(want int) {
		t.Helper()
		var row analysis.TableRowClass
		if err := store.pool.QueryRow(ctx, `select row_class from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&row); err != nil {
			t.Fatal(err)
		}
		for n := range 3 {
			if got := row.Pipeline.Columns[n].Asked; got != want {
				t.Fatal("round", n, got, want)
			}
		}
	}
	asked(1)
	// The worker takes only the reworded column, after a restart.
	job, err := (&Store{pool: store.pool}).ClaimTableWork(ctx, sum, time.Now().Add(time.Second), 8)
	if err != nil || len(job.Columns) != 1 || job.Columns[0].Ordinal != 0 || job.Columns[0].State.Intent != "capienza" {
		t.Fatal(job.Columns, err)
	}
	state := job.Columns[0].State
	state.PublishedSearch, state.SearchCatalog = true, version
	state.SearchedIntents = append(state.SearchedIntents, "capienza")
	miss := analysis.TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	if err = store.BeginTableDispatch(ctx, job, strings.Repeat("c", 64), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err = store.FinishTableWork(ctx, job, []analysis.TableWorkResult{{Ordinal: 0, State: state, Disposition: miss}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	asked(1)
	d, list = listed()
	if d.Phase != "DRAFT" || len(list) != 3 {
		t.Fatal("second round", d.Phase, list)
	}
	// Nothing usable: the round is spent and the card follows.
	var changes []analysis.TableChange
	for n := range 3 {
		changes = append(changes, analysis.TableChange{Ordinal: new(n), Action: "REFORMULATE", Intent: "troppe parole in fila"})
	}
	if receipt, err = store.ApplyTableCommand(ctx, scope, id, "", sum, analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision, Action: "decide", Changes: changes}, time.Now()); err != nil || receipt.Phase != "DRAFT" {
		t.Fatal(receipt, err)
	}
	asked(2)
	if d, list = listed(); list != nil || d.Phase != "DRAFT" || d.RowClass.Pipeline.Pending() {
		t.Fatal("no exit", list)
	}
	// A wide command carries other words only.
	wide := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision, Action: "decide"}
	for n := range 9 {
		wide.Changes = append(wide.Changes, analysis.TableChange{Ordinal: new(n), Action: "EXCLUDE", Reason: "No"})
	}
	if _, err = store.ApplyTableCommand(ctx, scope, id, "", sum, wide, time.Now()); !errors.Is(err, analysis.ErrInvalid) {
		t.Fatal(err)
	}
}
