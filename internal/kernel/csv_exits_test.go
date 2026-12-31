package kernel

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type proposalDraftStore struct {
	practiceStore
	profile string
	model   bool
}

func (s proposalDraftStore) CSVProposalDraft(_ context.Context, _ analysis.Scope, practice, source, profile string) (string, bool, error) {
	if profile != s.profile || practice == "" || source == "" {
		return "", false, analysis.ErrScope
	}
	return s.id, s.model, nil
}

func TestCSVExitsProposal(t *testing.T) {
	enableCodelist255(t)
	id := strings.Repeat("a", 64)
	e := nextstep.Engine{Valid: func(string, nextstep.Object) bool { return true }}
	for _, code := range []string{"CSV_REVISION_REQUIRED", "GROUP_MISSING", "NODE_KEY_REPEATED", analysis.TableAssessBindingStale, "CSV_REVIEW_TERMS_BLOCKED", "ROW_AUTHORITY_REQUIRED", "CSV_REVOKED", "CSV_PROPOSAL_REQUIRED"} {
		t.Run(code, func(t *testing.T) {
			obs := chatbotJSON(t, "csv-read")
			obs["state"], obs["reasonCode"] = "STALE", "CSV_REQUIREMENTS_REMAIN"
			obs["next"].(nextstep.Object)["reasonCode"] = code
			store := practiceStore{csvStore: &csvStore{}, id: id}
			s := &workflowServer{analysisService: &orchestration.Service{Admission: store}}
			if code == "CSV_PROPOSAL_REQUIRED" {
				store.err = analysis.ErrScope
				s.analysisService.Admission = proposalDraftStore{store, obs["profileHash"].(string), false}
			}
			next, public, _ := declaredCSV(e, nil, obs)
			next = s.csvProposalNext(t.Context(), e, public, next)
			if code == "ROW_AUTHORITY_REQUIRED" || code == "CSV_REVOKED" {
				if next["action"] != "BLOCKED" {
					t.Fatal(next)
				}
				return
			}
			view := "ROW_MODEL"
			if code == "CSV_PROPOSAL_REQUIRED" {
				view = "STATUS"
			}
			args, _ := next["arguments"].(nextstep.Object)
			if next["tool"] != "source.analysis.read" || args["analysisId"] != id || args["view"] != view {
				t.Errorf("%v", next)
			}
			if code == "CSV_PROPOSAL_REQUIRED" {
				s.analysisService.Admission = proposalDraftStore{store, obs["profileHash"].(string), true}
				next, public, _ = declaredCSV(e, nil, obs)
				next = s.csvProposalNext(t.Context(), e, public, next)
				args, _ = next["arguments"].(nextstep.Object)
				if args["view"] != "ROW_MODEL" {
					t.Error("first refusal", next)
				}
			}
		})
	}
}

func TestCSVExitsRejected(t *testing.T) {
	o := chatbotJSON(t, "csv-visible-reviewed")
	for _, k := range []string{"anomalyReviewPending", "loadOutcome", "publicationRef", "canonicalType", "outcomeReceiptRef"} {
		delete(o, k)
	}
	o["state"], o["workflowState"], o["reasonCode"], o["challengeStatus"] = "REJECTED", "REJECTED", "REVIEW_REJECTED", "REJECTED"
	n := nextstep.Object{"contract": nextstep.Contract, "action": "DONE", "reasonCode": "CSV_REJECTED", "outcome": "REJECTED_BY_HUMAN"}
	o["next"] = n
	next, _, _ := declaredCSV(nextstep.Engine{}, nil, o)
	if next["action"] != "DONE" || next["outcome"] != n["outcome"] || !strings.Contains(next["userMessage"].(string), "rifiutata") {
		t.Fatal(next)
	}
	for key, bad := range map[string]any{"terminal": false, "state": "VISIBLE", "workflowState": "ACTIVE", "action": "BLOCKED", "reasonCode": "CSV_VISIBLE", "outcome": "SUCCEEDED"} {
		obj := o
		if n[key] != nil {
			obj = n
		}
		old := obj[key]
		obj[key] = bad
		wire, _ := json.Marshal(o)
		if _, ok := orchestration.ReadCSVContinuation(wire); ok {
			t.Errorf("accepted wrong %s", key)
		}
		obj[key] = old
	}
}

func TestCSVExitsCard(t *testing.T) {
	enableCodelist255(t)
	t.Setenv("OUF_ANALYSIS_CSV_VERSION_ENABLED", "false")
	e := nextstep.Engine{Valid: func(string, nextstep.Object) bool { return true }}
	signer, err := nextstep.NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	e.Signer = signer
	e.Binding = []byte("person")
	id := strings.Repeat("a", 64)
	for _, phase := range []string{"prepare", "renew", "terms", "terms expired"} {
		t.Run(phase, func(t *testing.T) {
			o := chatbotJSON(t, "csv-review-renew")
			o["challengeStatus"] = "CREATED"
			o["challengeExpired"], o["challengeRenewable"], o["humanReviewPending"] = true, true, false
			o["allowedActions"] = []any{"RENEW_REVIEW"}
			o["expiresAt"] = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
			args := o["next"].(nextstep.Object)["arguments"].(nextstep.Object)
			args["analysisId"] = id
			switch phase {
			case "prepare":
				o["state"], o["workflowState"], o["challengeStatus"], o["reasonCode"] = "VERIFIED", "DRAFT", "NONE", "CSV_REQUIREMENTS_COMPILED"
				for _, k := range []string{"challengeExpired", "challengeRenewable", "expiresAt", "allowedActions"} {
					delete(o, k)
				}
			case "terms", "terms expired":
				if phase == "terms expired" {
					o["challengeStatus"] = "EXPIRED"
				}
				o["challengeRenewable"], o["termVerificationWaiting"], o["termVerificationPending"] = false, true, true
				o["allowedActions"], o["reasonCode"] = []any{"HUMAN_RECHECK", "READ_AGAIN"}, "DEPENDENCY_RECHECK_REQUIRED"
				o["next"] = nextstep.Object{"contract": nextstep.Contract, "action": "BLOCKED", "actor": "HUMAN_THS", "reasonCode": orchestration.CSVTermRecheck}
			}
			n, _, _ := declaredCSV(e, nil, o)
			a, _ := n["arguments"].(nextstep.Object)
			switch phase {
			case "prepare":
				if n["tool"] != "source.analysis.read" || a["view"] != "ROW_MODEL" || a["analysisId"] != id || a["commandKey"] != nil {
					t.Error(n)
				}
			case "renew":
				if n["tool"] != "source.onboarding.review.prepare" || a["commandKey"] != args["commandKey"] {
					t.Error(n)
				}
			default:
				if n["action"] != "POLL" || n["human"] != nil || !strings.Contains(n["userMessage"].(string), "termini") {
					t.Error(n)
				}
				return
			}
			if mismatch, _, _ := declaredCSV(e, nextstep.Object{"analysisId": analysis.Digest("other")}, o); mismatch["action"] != "BLOCKED" {
				t.Error("wrong analysis", mismatch)
			}
			if phase == "renew" {
				expired := o["expiresAt"]
				o["expiresAt"] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
				if early, _, _ := declaredCSV(e, nil, o); early["action"] != "BLOCKED" {
					t.Error("early renewal", early)
				}
				o["expiresAt"] = expired
			}
			args["expectedVersion"] = 99
			if wrong, _, _ := declaredCSV(e, nil, o); wrong["action"] != "BLOCKED" {
				t.Error("wrong version", wrong)
			}
		})
	}
}
