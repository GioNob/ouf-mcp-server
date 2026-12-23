package orchestration

import "errors"

// One table asks for one check per column and candidate meaning. The checks
// read the local catalog and store a receipt, so the CSV profile makes them
// commands. Charging them to the conversation starved both the table and chat.
const SemanticAssessmentBudgetProfile = "ouf.semantic-assessment-budget.v1"

func isSemanticAssessment(capability, operation string) bool {
	return capability == "ouf.semantic.discovery.assess" && operation == "COMMAND"
}

// budgetProfile selects the server-owned window from the frozen operation.
func (in Invocation) budgetProfile() string {
	switch {
	case in.BudgetProfile != "":
		return in.BudgetProfile
	case IsSemanticRead(in.CapabilityID, in.OperationClass):
		return SemanticReadBudgetProfile
	case isSemanticAssessment(in.CapabilityID, in.OperationClass):
		return SemanticAssessmentBudgetProfile
	case isDiscoveryOperation(in.CapabilityID, in.OperationClass):
		return DiscoveryBudgetProfile
	case isManagedSchemaPage(in):
		return ManagedSchemaBudgetProfile
	case IsOperationalControlRead(in.CapabilityID, in.OperationClass):
		return OperationalControlBudgetProfile
	}
	return ""
}

func semanticAssessmentWindowBudget(in AdmissionRequest) (string, Cost, error) {
	if !isSemanticAssessment(in.CapabilityID, in.OperationClass) ||
		in.ManifestChecksum == "" || in.Window != AdmissionWindow || in.RetryThreshold != AdmissionRetryThreshold ||
		in.Maximum.ToolCalls != 1 || in.Maximum.ResultBytes < 1 || in.Maximum.ResultBytes > 262144 ||
		in.Maximum.DistinctObjects < 0 || in.Maximum.DistinctObjects > 100 {
		return "", Cost{}, errors.New("unsupported semantic assessment budget")
	}
	return in.ManifestChecksum + ":" + SemanticAssessmentBudgetProfile, Cost{ToolCalls: 600, ResultBytes: 32 << 20, DistinctObjects: 60000}, nil
}
