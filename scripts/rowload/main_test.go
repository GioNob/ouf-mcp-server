package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis/rowload"
)

func TestLoadPublishedReports(t *testing.T) {
	for _, v := range []string{"v1", "v2"} {
		path := filepath.Join("../../evidence/row-33", v+".json")
		trace, err := read(path + ".gz")
		if err != nil {
			t.Fatal(err)
		}
		report, err := rowload.Reduce(trace)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		var saved rowload.Report
		if err != nil || json.Unmarshal(raw, &saved) != nil || !reflect.DeepEqual(report, saved) {
			t.Fatal(v, "report differs", err)
		}
		if _, err = read(path); err == nil {
			t.Fatal("summary imported as raw data")
		}
		if report.Profile.Version != v || len(trace.Samples) != 9000 || report.Profile.Scope != "local" || report.Operations["ack"].P99 != nil || report.Operations["visibility"].P99 != nil {
			t.Fatal("unexpected local coverage")
		}
	}
}
