package orchestration

import "testing"

func TestCSVControlWindow(t *testing.T) {
	in := AdmissionRequest{BudgetProfile: "ouf.csv-control-budget.v1", ManifestChecksum: "manifest", Owner: "onboarding", CapabilityID: "ouf.managed-source.onboarding.read", OperationClass: "READ",
		ServerCheck: true, RowOperation: RowReconcile, Window: AdmissionWindow, RetryThreshold: AdmissionRetryThreshold, Maximum: Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 2 << 20}}
	for _, op := range []RowOperation{0, RowRead, RowReconcile, RowPin} {
		read := in
		read.RowOperation = op
		if op == RowPin {
			read.CapabilityID = "ouf.onboarding.row-model.pin.read"
		}
		if op == 0 {
			read.Maximum.ResultBytes = 1 << 20
		}
		key, limit, err := AdmissionWindowBudget(read)
		if err != nil || key != "manifest:"+in.BudgetProfile || limit != (Cost{ToolCalls: 28, DistinctObjects: 28, ResultBytes: 44 << 20}) {
			t.Fatal(op, key, limit, err)
		}
	}
	for _, change := range []func(*AdmissionRequest){
		func(r *AdmissionRequest) { r.ServerCheck = false },
		func(r *AdmissionRequest) { r.InternalWaitRead = true },
		func(r *AdmissionRequest) { r.Owner = "semantic" },
		func(r *AdmissionRequest) { r.OperationClass = "COMMAND" },
		func(r *AdmissionRequest) { r.RowOperation = RowSource },
		func(r *AdmissionRequest) { r.RowOperation = RowPin },
		func(r *AdmissionRequest) { r.CapabilityID = "ouf.semantic.search" },
		func(r *AdmissionRequest) { r.Maximum.ResultBytes++ },
		func(r *AdmissionRequest) { r.Maximum.DistinctObjects = 0 },
		func(r *AdmissionRequest) { r.Maximum.ToolCalls++ },
		func(r *AdmissionRequest) { r.RetryThreshold++ },
		func(r *AdmissionRequest) { r.Window++ },
		func(r *AdmissionRequest) { r.ManifestChecksum = "" },
	} {
		bad := in
		change(&bad)
		if _, _, err := AdmissionWindowBudget(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}
