package orchestration

import "errors"

const OperationalControlBudgetProfile = "ouf.operational-control-budget.v1"

func IsOperationalProducerRead(capability, operation string) bool {
	if operation != "READ" {
		return false
	}
	switch capability {
	case "ouf.ingestion.operations.summary", "ouf.ingestion.operations.incidents", "ouf.gateway.operations.summary", "ouf.gateway.operations.incidents":
		return true
	default:
		return false
	}
}

func IsOperationalControlRead(capability, operation string) bool {
	if operation != "READ" {
		return false
	}
	switch capability {
	case "ouf.operations.summary", "ouf.operations.incidents", "ouf.ingestion.operations.summary", "ouf.ingestion.operations.incidents", "ouf.gateway.operations.summary", "ouf.gateway.operations.incidents":
		return true
	default:
		return false
	}
}

// ordinaryWindow is the largest single answer of the public routes. The calls
// of a window have already been able to reach it, three times over.
var ordinaryWindow = Cost{ResultBytes: 1 << 20, DistinctObjects: 200}

// These are finite server-owned control-plane limits, independent from
// business execution/recovery sessions. Equivalent-query retry guards stay 3.
// Keeping the window key distinct reserves control capacity without raising
// an existing business budget or letting a new job/correlation reset either.
func AdmissionWindowBudget(in AdmissionRequest) (string, Cost, error) {
	if in.BudgetProfile == CSVControlBudgetProfile {
		return csvControlWindowBudget(in)
	}
	if in.BudgetProfile == DiscoveryBudgetProfile {
		return discoveryWindowBudget(in)
	}
	if in.BudgetProfile == ReviewBatchReadBudgetProfile {
		return reviewBatchReadWindowBudget(in)
	}
	if in.BudgetProfile == ManagedSchemaBudgetProfile {
		return managedSchemaWindowBudget(in)
	}
	if in.BudgetProfile == SemanticAssessmentBudgetProfile {
		return semanticAssessmentWindowBudget(in)
	}
	if in.BudgetProfile == SemanticReadBudgetProfile {
		return semanticReadWindowBudget(in)
	}
	if in.BudgetProfile == "" || in.BudgetProfile == BatchSummaryBudgetProfile {
		calls := in.CallsPerMinute
		if calls == 0 {
			calls = DefaultAdmissionCallsPerMinute
		}
		if calls < 1 {
			return "", Cost{}, errors.New("invalid ordinary call budget")
		}
		if in.BudgetProfile == BatchSummaryBudgetProfile {
			return batchSummaryWindowBudget(in, int64(calls))
		}
		// The window is shared, so its limit cannot depend on the call that
		// arrives. A search of one row allowed 12 KiB and was refused for the
		// bytes that larger reads had already used.
		size := Cost{ResultBytes: max(in.Maximum.ResultBytes, ordinaryWindow.ResultBytes) * int64(in.RetryThreshold)}
		if in.Maximum.DistinctObjects > 0 {
			size.DistinctObjects = max(in.Maximum.DistinctObjects, ordinaryWindow.DistinctObjects) * int64(in.RetryThreshold)
		}
		return in.ManifestChecksum, Cost{ToolCalls: int64(calls), ResultBytes: size.ResultBytes, DistinctObjects: size.DistinctObjects}, nil
	}
	if in.BudgetProfile != OperationalControlBudgetProfile || !IsOperationalControlRead(in.CapabilityID, in.OperationClass) ||
		in.Window != AdmissionWindow || in.RetryThreshold != AdmissionRetryThreshold || in.Maximum.ToolCalls != 1 || in.Maximum.ResultBytes < 1 ||
		in.Maximum.ResultBytes > 512<<10 || in.Maximum.DistinctObjects < 0 || in.Maximum.DistinctObjects > 100 {
		return "", Cost{}, errors.New("unsupported operational control budget")
	}
	return in.ManifestChecksum + ":" + OperationalControlBudgetProfile, Cost{ToolCalls: 24, ResultBytes: 12 << 20, DistinctObjects: 2400}, nil
}
