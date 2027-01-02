package postgres

import (
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestReaderIssueEvidence255d(t *testing.T) {
	start := analysis.BatchStart{ReaderOpening: true, TableDiscoveryVersion: 1, Profile: analysis.Profile{UnitRef: "table:0"}}
	if !mandateEvidenceReady(start, "issue") {
		t.Error("gateway cannot issue before OPEN")
	}
	for _, op := range []string{"dispatch", "expire"} {
		if mandateEvidenceReady(start, op) {
			t.Error(op)
		}
	}
	start.ReaderOpening = false
	if mandateEvidenceReady(start, "issue") {
		t.Fatal("unseeded legacy start")
	}
}
