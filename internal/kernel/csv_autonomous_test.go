package kernel

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCSVOnboardingHidesCompiledRequirements(t *testing.T) {
	raw := []byte(`{"state":"DRAFT","missingSections":["udp.resolution","udp.materialization","semanticBindings"],"executionProposalRequired":true}`)
	var body map[string]any
	if err := json.Unmarshal(projectCSVOnboarding(raw), &body); err != nil {
		t.Fatal(err)
	}
	missing, _ := body["missingSections"].([]any)
	if len(missing) != 1 || missing[0] != "semanticBindings" || body["executionProposalRequired"] != true {
		t.Fatal(body)
	}
	clean := []byte(`{"state":"IN_REVIEW","missingSections":[],"next":{"action":"WAIT_FOR_HUMAN"}}`)
	if got := projectCSVOnboarding(clean); !bytes.Equal(got, clean) {
		t.Fatal("la lettura ha perso la decisione della scheda")
	}
}

func TestCSVOnboardingDropsStaleUDPContinuation(t *testing.T) {
	raw := []byte(`{"state":"DRAFT","missingSections":["udp.resolution","semanticBindings"],"reasonCode":"EXECUTION_PROPOSAL_REQUIRED","next":{"action":"BLOCKED","userMessage":"Compila le politiche UDP"}}`)
	var body map[string]any
	if err := json.Unmarshal(projectCSVOnboarding(raw), &body); err != nil {
		t.Fatal(err)
	}
	if body["next"] != nil || body["reasonCode"] != "CSV_REQUIREMENTS_REMAIN" {
		t.Fatal(body)
	}
	raw = []byte(`{"state":"DRAFT","missingSections":["udp.materialization"],"reasonCode":"EXECUTION_PROPOSAL_REQUIRED","executionProposalRequired":true}`)
	body = nil
	if err := json.Unmarshal(projectCSVOnboarding(raw), &body); err != nil {
		t.Fatal(err)
	}
	if body["missingSections"] != nil || body["executionProposalRequired"] != false || body["reasonCode"] != "CSV_REQUIREMENTS_COMPILED" {
		t.Fatal(body)
	}
}
