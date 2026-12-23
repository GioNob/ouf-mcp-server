package analysis

import (
	"testing"
	"time"
)

func TestBatchPreviewExamplesRequireColumnApproval(t *testing.T) {
	for _, tt := range []struct {
		name         string
		page, column map[string]any
		wantExample  bool
	}{
		{name: "unlabeled owner profile"},
		{name: "page label alone", page: map[string]any{"dataAccessLabel": "OPEN"}},
		{name: "open column", column: map[string]any{"dataAccessLabel": "OPEN"}, wantExample: true},
		{name: "anonymous column", column: map[string]any{"accessLabel": "ANONYMOUS"}, wantExample: true},
		{name: "conflicting labels", column: map[string]any{"dataAccessLabel": "OPEN", "accessLabel": "RESTRICTED"}},
		{name: "redacted page", page: map[string]any{"redacted": true}, column: map[string]any{"dataAccessLabel": "OPEN"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			column := map[string]any{"distinctValues": []any{"[REDACTED]", "esempio", "esempio", "secondo"}}
			for key, value := range tt.column {
				column[key] = value
			}
			examples := PreviewExamples(tt.page, column, 1)
			if (len(examples) == 1) != tt.wantExample || (len(examples) != 0 && string(examples[0]) != `"esempio"`) {
				t.Fatal(examples)
			}
		})
	}
}

func TestCSVDiscoveryReasonPrivacy(t *testing.T) {
	const request = "11111111-1111-4111-8111-111111111111"
	raw := []byte(`{"requestId":"` + request + `","state":"SUCCEEDED","completedCandidateCount":1,
		"candidates":[{"candidate_id":"22222222-2222-4222-8222-222222222222","canonical_uri":"urn:fixture:site",
		"label":"Sede","score":0.8,"match_reasons":["RSSMRA80A01H501U"]}]}`)
	got := batchCandidateResult(BatchWorkColumn{RequestID: request}, raw, time.Now())
	if len(got.Candidates) != 1 {
		t.Fatal(got.Outcome.State)
	}
	if m := discoveryMeaning(got.Candidates[0]); m == nil || m.Definition != "" || got.Candidates[0].Reason != "" {
		t.Fatal("unknown match reason exposed")
	}
}

func TestBatchCandidateSemanticMatchReasons(t *testing.T) {
	const request = "11111111-1111-4111-8111-111111111111"
	raw := []byte(`{"requestId":"` + request + `","state":"SUCCEEDED","completedCandidateCount":1,
		"candidates":[{"candidate_id":"22222222-2222-4222-8222-222222222222","canonical_uri":"urn:fixture:site",
		"label":"Sede","score":0.8,"match_reasons":["  ","dato libero","LEXICAL_MATCH","Definizione di catalogo"]}]}`)
	got := batchCandidateResult(BatchWorkColumn{RequestID: request}, raw, time.Now())
	if got.Outcome.State != "CANDIDATES_READY" || len(got.Candidates) != 1 || got.Candidates[0].Reason != "Corrispondenza lessicale" {
		t.Fatal(got)
	}
}
