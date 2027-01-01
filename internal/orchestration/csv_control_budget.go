package orchestration

import "errors"

const CSVControlBudgetProfile = "ouf.csv-control-budget.v1"

// Two files per minute. Per file: six pins (open, terms, READY, delivery,
// verification, review), six practice reads (open, READY, verification,
// PASS, review and refresh), one model and one uncertain delivery receipt.
// Pins, models and receipts reserve up to 2 MiB, practices up to 1 MiB.
func csvControlWindowBudget(in AdmissionRequest) (string, Cost, error) {
	const calls = 2 * (6 + 6 + 1 + 1)
	const bytes = 2 * ((6+1+1)*2 + 6) << 20
	pin := in.CapabilityID == "ouf.onboarding.row-model.pin.read" && in.RowOperation == RowPin
	read := in.CapabilityID == "ouf.managed-source.onboarding.read" &&
		(in.RowOperation == 0 || in.RowOperation == RowRead || in.RowOperation == RowReconcile)
	if !in.ServerCheck || in.InternalWaitRead || in.Owner != "onboarding" || in.OperationClass != "READ" || !(pin || read) ||
		in.ManifestChecksum == "" || in.Window != AdmissionWindow || in.RetryThreshold != AdmissionRetryThreshold ||
		in.Maximum.ToolCalls != 1 || in.Maximum.DistinctObjects != 1 || in.Maximum.ResultBytes < 1 ||
		in.Maximum.ResultBytes > 2<<20 || in.RowOperation == 0 && in.Maximum.ResultBytes > 1<<20 {
		return "", Cost{}, errors.New("unsupported CSV control budget")
	}
	return in.ManifestChecksum + ":" + CSVControlBudgetProfile, Cost{ToolCalls: calls, ResultBytes: bytes, DistinctObjects: calls}, nil
}
