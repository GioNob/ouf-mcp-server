package analysis

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"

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
		show   string // Status that the person is told, "-" for the management page only.
		log    string // Field named in the only log line.
	}{
		"valid":      {"rows", 0, false, "ACTIVE", ""},
		"rebuilding": {"url", nil, false, "ACTIVE", ""}, // A closed column removes the file until the next one is ready.
		// The page names the practice and is where the person decides what is
		// visible: another one means that this answer is not ours.
		"review":           {"reviewUrl", page + "&x", true, "", ""},
		"another practice": {"reviewUrl", strings.Replace(page, b.Pin.PracticeRef, uuid.NewString(), 1), true, "", ""},
		"another origin":   {"reviewUrl", strings.Replace(page, "review.invalid", "other.invalid", 1), true, "", ""},
		"no page":          {"reviewUrl", "", true, "", ""},
		// All the rest informs the person and proves nothing.
		"foreign":     {"url", "https://other.invalid/prefix/test", false, "ACTIVE", "url"},
		"sibling":     {"url", base + "-other/test", false, "ACTIVE", "url"},
		"escape":      {"url", base + "/%2e%2e/test", false, "ACTIVE", "url"},
		"query":       {"url", base + "/test?x", false, "ACTIVE", "url"},
		"empty":       {"url", "", false, "ACTIVE", "url"},
		"not a link":  {"url", 7, false, "ACTIVE", "url"},
		"no base":     {"base", "", false, "ACTIVE", "url"},
		"unpublished": {"status", "STOPPED", false, "-", "url"},
		"offered":     {"status", "OFF", false, "-", "url"},
		"negative":    {"rows", -1, false, "-", "rows"},
		"fraction":    {"rows", 1.5, false, "-", "rows"},
		"waiting":     {"toDecide", -1, false, "-", "toDecide"},
		"extra":       {"private", "CANARY", false, "-", "unknown"},
		"unknown":     {"status", "FUTURE", false, "", "status"},
		"missing":     {"toDecide", nil, false, "", "toDecide"},
		"not object":  {"openData", "CANARY", false, "", "openData"},
		"null":        {"openData", nil, false, "", "openData"},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.key == "base" {
				t.Setenv(OpenDataBaseSetting, "")
			}
			rev := origin
			reply := plainAnswer(t, d.AnalysisID, rev, b, "PASS")
			obj := csvObject{"status": "ACTIVE", "url": base + "/test", "rows": 2, "toDecide": 0, "reviewUrl": page}
			if tc.key != "base" && tc.key != "openData" {
				obj[tc.key] = tc.value
			}
			if tc.value == nil && tc.key != "url" {
				delete(obj, tc.key)
			}
			reply["openData"], reply["publishedDataUrl"] = obj, page
			if tc.key == "openData" {
				reply["openData"] = tc.value
			}
			raw, _ := json.Marshal(reply)
			var out bytes.Buffer
			logger := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
			defer slog.SetDefault(logger)
			if err := rev.verified(d.Start, raw); (err != nil) != tc.reject {
				t.Fatal(err)
			}
			if lines := strings.Count(out.String(), "\n"); tc.log == "" && lines != 0 || tc.log != "" && (lines != 1 || !strings.Contains(out.String(), `"field":"`+tc.log+`"`)) {
				t.Fatal("log", out.String())
			}
			for _, private := range []string{"CANARY", "FUTURE", "invalid", b.Pin.PracticeRef} {
				if strings.Contains(out.String(), private) {
					t.Fatal("value in the log", out.String())
				}
			}
			v, ok := rev.visibility(previewObject(raw), b.Pin.PracticeRef)
			if !ok || v.Link != page || (v.OpenData != nil) != (tc.show != "") {
				t.Fatal(v)
			}
			if o := v.OpenData; o != nil && (o.ReviewURL != page || o.Status != strings.Trim(tc.show, "-") || o.URL != "" && tc.key != "rows") {
				t.Fatal(*o)
			}
		})
	}
}
