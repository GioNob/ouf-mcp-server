package nextstep

import (
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"strings"
	"testing"
)

func TestMeaningPageMessage(t *testing.T) {
	r := analysis.CSVRevision{MeaningReview: &analysis.CSVMeaningProgress{Total: 2}, MeaningHint: "CAPACITY"}
	if got := meaningPageMessage(r); got != "Non ho trovato un significato adatto per la capienza. Nella pagina delle colonne puoi cercarlo con altre parole o proporre un numero con unità." {
		t.Fatal(got)
	}
	r.MeaningHint = "INCOMPLETE"
	if got := meaningPageMessage(r); !strings.Contains(got, "incompleta") || strings.Contains(got, "propor") {
		t.Fatal(got)
	}
	r.CommandKey, r.RefreshedBy = "request", "request"
	if got := meaningPageMessage(r); got != "I nuovi significati sono disponibili. Puoi completare la scelta delle colonne nella pagina." {
		t.Fatal(got)
	}
	r.MeaningReview.Settled = true
	if meaningPageMessage(r) != "" {
		t.Fatal("decision already recorded")
	}
}
