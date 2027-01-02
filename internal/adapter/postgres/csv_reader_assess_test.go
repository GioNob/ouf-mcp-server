package postgres

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

// Replace the historical full source with the reduced projection used by
// negotiated practices. All objects in the proof have ASCII keys.
func readerBinding(t *testing.T, b analysis.CSVBinding, contract string) analysis.CSVBinding {
	t.Helper()
	type object = map[string]any
	var src object
	if err := json.Unmarshal(b.Source, &src); err != nil {
		t.Fatal(err)
	}
	obs := src["observed"].(object)
	delete(obs, "fileHash")
	for _, column := range obs["columns"].(object) {
		delete(column.(object), "frequenciesHash")
	}
	for _, column := range src["projection"].(object)["columns"].(object) {
		delete(column.(object), "description")
	}
	b.Source, _ = json.Marshal(src)
	italian, tolerant := contract != "ouf.csv-reader-proofs.v1", contract == "ouf.csv-reader-proofs.v3"
	var columns []object
	for n := range 3 {
		integers, dates := 2, 0
		if n == 1 {
			integers, dates = 0, 2
		}
		column := object{"ordinal": n, "columnHash": "sha256:" + analysis.Digest(n), "nullCount": 0, "blankCount": 0, "nonNullCount": 2,
			"INTEGER_V1":  object{"validCount": integers, "invalidCount": 2 - integers, "outsideIntCount": 0, "leadingZeroCount": 0, "overLimitCount": 0},
			"DATE_ISO_V1": object{"validCount": dates, "invalidCount": 2 - dates}}
		if italian {
			column["DATE_ISO_V1"] = object{"validCount": 0, "invalidCount": 2}
			column["DATE_DMY_V1"] = object{"validCount": dates, "invalidCount": 2 - dates, "ambiguousCount": dates}
			column["DATE_DMY_DASH_V1"] = object{"validCount": 0, "invalidCount": 2, "ambiguousCount": 0}
		}
		if tolerant {
			column["partial"] = false
		}
		columns = append(columns, column)
	}
	proofs := object{"contract": contract, "columns": columns, "rowCount": 2, "unitProfileRef": src["unitProfileRef"], "profileHash": b.Pin.ProfileHash, "fileHash": b.Pin.FileHash}
	if tolerant {
		proofs["partialRule"] = object{"minReadablePerMille": 990, "minValues": 100}
	}
	b.ReaderProofs, _ = json.Marshal(proofs)
	b.ReaderRevision = new(int64(1))
	b.Pin.FileHash, b.Pin.Generation, b.Pin.SharedLists, b.Pin.Points = "", "urn:fixture:release", nil, nil
	b.Pin.Extensions = []string{"ouf.codelist.v1"}
	marker, _ := json.Marshal(object{"contract": contract, "proofHash": "sha256:" + analysis.Digest(b.ReaderProofs)})
	if err := json.Unmarshal(marker, &b.Pin.TypedColumns); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCSVPostgresReaderAssessmentRestart(t *testing.T) {
	// The later switches stay off: an open practice does not need them.
	for contract, date := range map[string]string{"ouf.csv-reader-proofs.v1": "DATE_ISO_V1", "ouf.csv-reader-proofs.v2": "DATE_DMY_V1", "ouf.csv-reader-proofs.v3": "DATE_DMY_V1"} {
		t.Run(contract, func(t *testing.T) { readerAssessmentRestart(t, contract, date) })
	}
}

func readerAssessmentRestart(t *testing.T, contract, date string) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED", "true")
	ctx, store, scope, sum, id, _, binding, _ := csvDraftFixture(t, false, true)
	binding = readerBinding(t, binding, contract)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || len(items) != 3 {
		t.Fatal(err)
	}
	hash := binding.Pin.TypedColumns.ProofHash
	args, _ := json.Marshal(map[string]string{"proofHash": hash})
	var j analysis.CSVTerms
	if err = json.Unmarshal([]byte(`{"Frontier":{"Ordinal":2,"TextFallback":true,"Checked":0,"Options":[{"Property":{"termRef":"urn:fixture:p2"}}]}}`), &j); err != nil {
		t.Fatal(err)
	}
	j.Started, j.Stage, j.Pin, j.Serial = time.Now().UTC(), "ASSESS", &binding.Pin, 1
	j.Command = analysis.CSVCommand{ExpectedRevision: d.Revision, CommandKey: uuid.NewString()}
	j.AssessmentRevision, j.Index, j.CatalogChecks = 17, 2, 3
	j.Due = time.Now().Add(time.Hour)
	j.Refreshed = map[int]analysis.TableCandidate{}
	for n, reader := range []string{"INTEGER_V1", date} {
		evidence, _ := json.Marshal(map[string]any{"code": "CSV_READER_PROVEN", "ordinal": n, "details": map[string]string{"reader": reader, "proofHash": hash, "columnHash": "sha256:" + analysis.Digest(n)}})
		c := analysis.TableCandidate{Transform: analysis.TableTransform{ID: reader, Version: 1, Args: args}, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), BindingHash: analysis.Digest(n), ExpiresAt: time.Now().Add(-time.Hour), Evidence: []json.RawMessage{evidence}}}
		j.Refreshed[n] = c
	}
	if err = store.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal(err)
	}
	head, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	saved := head.Terms
	if err != nil || head.Start.CSV.Pin.TypedColumns == nil || head.Start.CSV.Pin.TypedColumns.ProofHash != hash || head.Start.CSV.ReaderRevision == nil || *head.Start.CSV.ReaderRevision != 1 || saved == nil || saved.Frontier == nil || !saved.Frontier.TextFallback || saved.Frontier.Checked != 0 || len(saved.Frontier.Options) != 1 || saved.Index != 2 || saved.AssessmentRevision != 17 || saved.CatalogChecks != 3 {
		t.Fatal("text fallback lost", err)
	}
	for n, old := range j.Refreshed {
		got := saved.Refreshed[n]
		in := got.AssessmentInput(id, head.Revision, n)
		var a map[string]string
		var e struct {
			Details struct{ Reader, ProofHash, ColumnHash string }
		}
		if !in.CSVTransformValid() || in.Target.Transform.ID != old.Transform.ID || json.Unmarshal(in.Target.Transform.Args, &a) != nil || a["proofHash"] != hash || got.AssessRef != old.AssessRef || len(got.Evidence) != 1 || json.Unmarshal(got.Evidence[0], &e) != nil || e.Details.Reader != old.Transform.ID || e.Details.ProofHash != hash || e.Details.ColumnHash != "sha256:"+analysis.Digest(n) {
			t.Fatal("expired receipt lost", n)
		}
	}
	if err = store.SaveCSVTerms(ctx, scope, sum, d, j); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale writer", err)
	}
}

func TestCSVPostgresReaderKeyRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED", "true")
	ctx, store, scope, sum, id, _, binding, _ := csvDraftFixture(t, true, true)
	binding = readerBinding(t, binding, "ouf.csv-reader-proofs.v1")
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || len(items) != 3 {
		t.Fatal(err)
	}
	j := analysis.CSVTerms{Stage: "CHANGE", Serial: 1, Started: time.Now().UTC(), Command: analysis.CSVCommand{ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: analysis.CSVReading{Key: []string{items[2].Name}}}}
	if err = store.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
		t.Fatal(err)
	}
	opt := analysis.TableWorkOption{TermRef: "urn:fixture:p", RangeIRI: "http://www.w3.org/2001/XMLSchema#integer"}
	work := analysis.TableWorkState{Stage: analysis.TableAssess, Options: []analysis.TableWorkOption{opt}}
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set due_at=case when ordinal=2 then clock_timestamp() end, work=$2 where analysis_id=$1`, id, work); err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DISCOVERY',pending=1,due_at=clock_timestamp() where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Second)
	for range 2 {
		job, e := store.ClaimTableWork(ctx, sum, now, 1)
		if e != nil || len(job.Columns) != 1 || job.Columns[0].Ordinal != 2 || !job.Columns[0].CSVTextOnly || len(job.Columns[0].State.Options) != 1 || job.Columns[0].State.Options[0].RangeIRI != opt.RangeIRI {
			t.Fatal("lost key or range", e)
		}
		now = job.Lease.Add(time.Second)
	}
}
