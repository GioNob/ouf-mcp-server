package nextstep

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Once the file is compared with the published list, Onboarding asks for the
// card of a verified practice. Every reading leads to the analysis, which
// holds the preparation key.
func TestCSVDeclaredPreparesCard(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_ENABLED", "true")
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_V2_ENABLED", "true")
	t.Setenv(manifest.CSVVersionSetting, "true")
	if !manifest.CSVVersionEnabled() {
		t.Fatal("version contract is off")
	}
	const id = "8c40400c-0099-38b5-b10b-73f9a0e47398"
	table := "6174578b4bcd2acff9991655b1cecb93530f6d2165d82877da189ec93c5930a2"
	owner := func(change func(obs, args Object)) (Object, *orchestration.CSVContinuation) {
		raw, err := os.ReadFile("../testdata/chatbot/csv-read.json")
		if err != nil {
			t.Fatal(err)
		}
		obs := fileprivacy.Decode(raw)
		args := Object{"sourceId": obs["sourceId"], "onboardingVersionId": id, "analysisId": table, "expectedVersion": 3, "commandKey": id,
			"unitProfileRef": Object{"profileId": id, "profileVersion": 1, "unitRef": "table:0", "profileHash": obs["profileHash"]}}
		obs["state"], obs["version"], obs["lockVersion"], obs["revision"] = "VERIFIED", 3, 3, 1
		obs["basisHash"], obs["receiptRef"] = obs["profileHash"], id
		obs["next"] = Object{"contract": Contract, "action": "CALL_TOOL", "tool": "source.onboarding.review.prepare", "reasonCode": "PREPARE_SOURCE_REVIEW",
			"userMessage": "Confronta il file con l’elenco e prepara la scheda.", "arguments": args}
		if change != nil {
			change(obs, args)
		}
		raw, _ = json.Marshal(obs)
		c, ok := orchestration.ReadCSVContinuation(raw)
		if !ok || c == nil {
			t.Fatal("continuation refused")
		}
		return fileprivacy.Decode(raw), c
	}
	e := Engine{Valid: func(string, Object) bool { return true }}
	obs, c := owner(nil)
	next := e.CSVDeclared(Object{"sourceId": obs["sourceId"], "onboardingVersionId": id}, obs, c)
	args, _ := next["arguments"].(Object)
	if next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" || args["analysisId"] != table || args["view"] != "ROW_MODEL" {
		t.Fatalf("lost the card: %v", next)
	}
	for name, change := range map[string]func(obs, args Object){
		"other practice": func(_, args Object) { args["onboardingVersionId"] = "9c40400c-0099-38b5-b10b-73f9a0e47398" },
		"other source":   func(_, args Object) { args["sourceId"] = "csv-other" },
		"other version":  func(_, args Object) { args["expectedVersion"] = 2 },
		"no analysis":    func(_, args Object) { delete(args, "analysisId") },
		"other reason":   func(obs, _ Object) { obs["next"].(Object)["reasonCode"] = "OTHER" },
	} {
		t.Run(name, func(t *testing.T) {
			obs, c := owner(change)
			if next := e.CSVDeclared(nil, obs, c); next["reasonCode"] != "OWNER_STATE_UNKNOWN" {
				t.Fatalf("accepted: %v", next)
			}
		})
	}
}
