package orchestration

import (
	"testing"
	"time"
)

func TestSemanticAssessmentUsesItsOwnWindow(t *testing.T) {
	in := Invocation{CapabilityID: "ouf.semantic.discovery.assess", OperationClass: "COMMAND"}
	request := AdmissionRequest{BudgetProfile: in.budgetProfile(), CapabilityID: in.CapabilityID, OperationClass: in.OperationClass,
		ManifestChecksum: "manifest", Window: time.Minute, RetryThreshold: 3, Maximum: Cost{ToolCalls: 1, ResultBytes: 262144, DistinctObjects: 100}}
	key, budget, err := AdmissionWindowBudget(request)
	if err != nil || key != "manifest:"+SemanticAssessmentBudgetProfile || budget.ToolCalls != 600 {
		t.Fatal(key, budget, err)
	}
	in.OperationClass = "READ"
	if in.budgetProfile() != SemanticReadBudgetProfile {
		t.Fatal("historical read profile changed")
	}
	for _, change := range []func(*AdmissionRequest){
		func(r *AdmissionRequest) { r.CapabilityID = "ouf.semantic.propose" },
		func(r *AdmissionRequest) { r.OperationClass = "READ" },
		func(r *AdmissionRequest) { r.ManifestChecksum = "" },
		func(r *AdmissionRequest) { r.Window = time.Hour },
		func(r *AdmissionRequest) { r.RetryThreshold = 60 },
		func(r *AdmissionRequest) { r.Maximum.ToolCalls = 2 },
		func(r *AdmissionRequest) { r.Maximum.ResultBytes = 262145 },
		func(r *AdmissionRequest) { r.Maximum.DistinctObjects = 101 },
	} {
		changed := request
		change(&changed)
		if _, _, err := AdmissionWindowBudget(changed); err == nil {
			t.Fatal("accepted an unreviewed assessment window")
		}
	}
}
