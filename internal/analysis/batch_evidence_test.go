package analysis

import (
	"testing"
	"time"
)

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
