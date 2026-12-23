package analysis

import (
	"strings"
	"testing"
)

func TestPipelineProgressNamesOnlyCatalogLabels(t *testing.T) {
	class := "https://example.test/onto/AddressInTime"
	p := CSVPipeline{Walk: &csvCategoryWalk{Expanded: 1, Queue: []csvCatalogPath{{Class: class}}}}
	if text := p.Progress(); strings.Contains(strings.ToLower(text), "address") || !strings.Contains(text, "Categorie esaminate 1.") {
		t.Fatalf("technical name shown: %s", text)
	}
	p.Journal.CatalogLabels = map[string]string{class: "Indirizzo nel tempo"}
	if text := p.Progress(); !strings.Contains(text, "«Indirizzo nel tempo». Categorie esaminate 1.") {
		t.Fatalf("catalog label missing: %s", text)
	}
}
