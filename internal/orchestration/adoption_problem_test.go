package orchestration

import "testing"

func TestIdentityMismatchIsExplainedButNotDefinitive(t *testing.T) {
	const code = "SEMANTIC_IDENTITY_MISMATCH"
	if got := adoptionProblemCode(code); got != code {
		t.Fatalf("code hidden from the caller: %s", got)
	}
	if AdoptionRefusal(409, code) != "" || RecordedAdoptionRefusal(code) != "" {
		t.Fatal("the candidate may already be adopted: reconciliation is still required")
	}
	if got := adoptionProblemCode("SOMETHING_ELSE"); got != "SEMANTIC_ADOPTION_REJECTED" {
		t.Fatalf("unlisted code exposed: %s", got)
	}
}
