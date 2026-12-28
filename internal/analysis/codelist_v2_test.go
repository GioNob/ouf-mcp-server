package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const flag336 = "OUF_MCP_CODELIST_V2_ENABLED"

func enable336(t *testing.T) {
	t.Helper()
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistSetting, flag336} {
		t.Setenv(k, "true")
	}
}

func TestCodelistV2Pin336(t *testing.T) {
	enable336(t)
	p := CSVPin{Extensions: []string{"ouf.codelist.v2"}}
	if !p.reduced() {
		t.Error("v2 PIN rejected")
	}
	p.Extensions = append(p.Extensions, "ouf.codelist.v1")
	if p.reduced() {
		t.Fatal("mixed PIN")
	}
	p.Extensions = p.Extensions[1:]
	if !p.reduced() {
		t.Fatal("v1 fallback")
	}
	t.Setenv(flag336, "false")
	if (CSVPin{Extensions: []string{"ouf.codelist.v2"}}).reduced() {
		t.Fatal("disabled")
	}
}

func TestCodelistV2Reading336(t *testing.T) {
	enable336(t)
	schema, err := manifest.ReadingSchema(false)
	if err != nil {
		t.Fatal(err)
	}
	choice := csvObject{"propertyIri": cityProperty, "rangeIri": cityRange, "dateField": "Quando", "auxiliaryFields": []any{"Codice"}, "placeholders": csvObject{"Comune": []any{"-"}}}
	plan := csvObject{"grain": "Una sede", "reason": "Scelta confermata", "key": []any{"id"}, "fields": csvObject{"Comune": csvObject{"codelist": choice}}}
	if err = schema.Validate(plan); err != nil {
		t.Fatal("semantic choice rejected", err)
	}
	for _, k := range []string{"contract", "routes", "schemeIri", "hash", "evidenceRef", "labelPolicy", "version", "ignoreEmpty"} {
		choice[k] = "private"
		if schema.Validate(plan) == nil {
			t.Error(k)
		}
		delete(choice, k)
	}
}

const summary336 = `{"contract":"ouf.codelist.summary.v2","field":"Comune","status":"VERIFIED_PARTIAL","distinct":{"total":3,"matched":2,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"rows":{"total":24,"matched":23,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"route":"LABEL","meaning":"PRIVATE","explanation":"PRIVATE"}`

func TestCodelistV2Summary336(t *testing.T) {
	enable336(t)
	s, err := parseSummary([]byte(summary336), map[string]bool{"Comune": true})
	if err != nil || s.Rows.Matched != 23 {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(s)
	var restored CodelistSummary
	if json.Unmarshal(raw, &restored) != nil || restored != s {
		t.Fatal("checkpoint")
	}
}

func TestCodelistV2Wait336(t *testing.T) {
	testAutomaticWait(t, "ouf.codelist.v2", "ouf.codelist.proposal.v2")
}

func TestCodelistV3Wait357(t *testing.T) {
	t.Setenv(manifest.CodelistV3Setting, "true")
	testAutomaticWait(t, "ouf.codelist.v3", "ouf.codelist.proposal.v3")
}

func testAutomaticWait(t *testing.T, profile, contract string) {
	enable336(t)
	now := time.Now().UTC()
	r := CSVRevision{Started: now, State: "VERIFYING", Delivery: CSVReceived, Basis: json.RawMessage(`{"plan":{"leaves":[{"codelist":{"contract":"` + contract + `"}}]}}`)}
	var opened time.Time
	for n := 1; n <= 140; n++ {
		prior := r
		due := now.Add(2 * time.Hour)
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now }, SavedDue: due})
		r.pause(now, decision)
		r.Serial++
		if !prior.CanAdvance(r) || r.Due.Before(due) || r.State != "VERIFYING" || r.Attempts != n {
			t.Fatal("lost progress", n, r.State, r.Due)
		}
		if !opened.IsZero() && !opened.Equal(r.VocabularyIncident) {
			t.Fatal("duplicate incident")
		}
		opened = r.VocabularyIncident
		raw, _ := json.Marshal(r)
		r = CSVRevision{}
		if json.Unmarshal(raw, &r) != nil {
			t.Fatal("restart")
		}
		now = r.Due
	}
	if opened.IsZero() {
		t.Fatal("no incident")
	}
	r.checkDeadline(BatchStart{CSV: &CSVBinding{Pin: CSVPin{Extensions: []string{profile}}}})
	if r.State != "HELD" {
		t.Fatal("absent mandate")
	}
}
