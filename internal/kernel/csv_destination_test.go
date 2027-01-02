package kernel

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVVersionClosedReceipt(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv("OUF_ANALYSIS_CSV_VERSION_ENABLED", "true")
	base := fmt.Sprintf(`{"publicationRef":"bundle","lotId":"11111111-1111-4111-8111-111111111111","sequenceNo":1,"visibleHash":"sha256:%s","count":1,"state":"VISIBLE"`, strings.Repeat("a", 64))
	for _, extra := range []string{"", `,"heldRows":null`, `,"heldRows":-1`, `,"heldRows":1.5`, `,"heldRows":1000001`, `,"heldRows":0,"other":0`} {
		if _, ok := csvReceipt([]byte(base+extra+"}"), "bundle"); ok {
			t.Errorf("accepted %s", extra)
		}
	}
	if _, ok := csvReceipt([]byte(base+`,"heldRows":0}`), "bundle"); !ok {
		t.Fatal("valid receipt rejected")
	}
	t.Setenv("OUF_ANALYSIS_CSV_VERSION_ENABLED", "")
	if _, ok := csvReceipt([]byte(base+"}"), "bundle"); !ok {
		t.Fatal("legacy behavior changed")
	}
}
