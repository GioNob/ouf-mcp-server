package nextstep

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVClassSearchRefused(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	e := csvTestEngine(t)
	for _, tc := range []struct {
		status     int
		code, want string
	}{
		{409, "OWNER_REQUEST_FAILED", "anche con lo stesso nome"},
		{409, analysis.TableAssessBindingStale, "anche con lo stesso nome"},
		{404, "SEMANTIC_REFERENCE_NOT_FOUND", "Il nome non"},
		{404, "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND", "Il nome non"},
		// These failures normally block before the catalog check.
		{403, "NO_APPLICABLE_GRANT", "permesso"},
		{0, "ANALYSIS_OPERATION_NOT_ALLOWED", "permesso"},
		{403, "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED", "permesso"},
		{403, "AUTHORIZATION_DENIED", "permesso"},
		{403, "OWNER_REQUEST_FAILED", "permesso"},
		{400, "CSV_REQUEST_SHAPE_REJECTED", "richiesta"},
		{413, "CSV_REQUEST_SHAPE_REJECTED", "richiesta"},
		{400, "ANALYSIS_ARGUMENTS_INVALID", "richiesta"},
		{400, "SEM_DISCOVERY_ARGUMENTS_INVALID", "richiesta"},
		{400, "OWNER_REQUEST_REJECTED", "richiesta"},
		{200, analysis.InvalidOwner, "risposta non valida"},
		{418, "UNKNOWN_REFUSAL", "Il nome non"},
		{0, "", "Il nome non"},
	} {
		t.Run(fmt.Sprintf("%d_%s", tc.status, tc.code), func(t *testing.T) {
			d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 3, Phase: "CLASS_CHOICE", Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
			d.RowClass.Reason = analysis.CSVCandidateRefused
			if tc.code != "" {
				d.RowClass.Refusal = &analysis.OwnerRefusal{Status: tc.status, Code: tc.code}
			}
			if tc.code == "UNKNOWN_REFUSAL" {
				d.RowClass.Hint = "oggetto"
			}
			if tc.code == "" {
				tc.code = analysis.CSVCandidateRefused
			}
			msg, _ := e.CSVDecision(d)["userMessage"].(string)
			for _, part := range []string{tc.want, "Il nome non c’entra", "il file resta caricato", "segnala il codice " + tc.code} {
				if !strings.Contains(msg, part) || strings.Contains(msg, "altre parole") {
					t.Errorf("missing %q in %s", part, msg)
					break
				}
			}
		})
	}
}
