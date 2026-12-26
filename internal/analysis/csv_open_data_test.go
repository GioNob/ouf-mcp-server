package analysis

import (
	"encoding/json"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVOpenDataAttestation(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const base = "https://public.invalid/prefix"
	t.Setenv("MCP_OPEN_DATA_PUBLIC_BASE_URL", base+"/")
	d, items, reading := csvFixture(t)
	origin, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	b := d.Start.CSV
	origin.OwnerVersion, origin.State = b.PracticeVersion+1, "VERIFYING"
	page := "https://review.invalid/trusted-human/published-data/?practice=" + b.Pin.PracticeRef
	for name, tc := range map[string]struct {
		key    string
		value  any
		reject bool
		show   bool
	}{
		"valid":       {"rows", 0, false, true},
		"unknown":     {"status", "FUTURE", false, false},
		"missing":     {"toDecide", nil, false, false},
		"extra":       {"private", "CANARY", true, false},
		"review":      {"reviewUrl", page + "&x", true, false},
		"foreign":     {"url", "https://other.invalid/prefix/test", true, false},
		"sibling":     {"url", base + "-other/test", true, false},
		"escape":      {"url", base + "/%2e%2e/test", true, false},
		"query":       {"url", base + "/test?x", true, false},
		"negative":    {"rows", -1, true, false},
		"waiting":     {"toDecide", -1, true, false},
		"fraction":    {"rows", 1.5, true, false},
		"unpublished": {"status", "STOPPED", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			rev := origin
			reply := plainAnswer(t, d.AnalysisID, rev, b, "PASS")
			obj := csvObject{"status": "ACTIVE", "url": base + "/test", "rows": 2, "toDecide": 0, "reviewUrl": page}
			obj[tc.key] = tc.value
			if tc.value == nil {
				delete(obj, tc.key)
			}
			reply["openData"], reply["publishedDataUrl"] = obj, page
			raw, _ := json.Marshal(reply)
			if err := rev.verified(d.Start, raw); (err != nil) != tc.reject {
				t.Fatal(err)
			}
			v, ok := rev.visibility(previewObject(raw), b.Pin.PracticeRef)
			if !ok || v.Link != page || (v.OpenData != nil) != tc.show {
				t.Fatal(v)
			}
		})
	}
}
