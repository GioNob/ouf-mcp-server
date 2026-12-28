package kernel

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestARefusedUploadTellsWhyAndOffersAnotherOne(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	status, ok := analysis.Find(m, "source.file.upload")
	if !ok {
		t.Fatal("upload not published")
	}
	status.ToolName, status.OperationClass, status.InputSchema = "source.file.upload.status", "READ", status.HandoffInputSchema
	e := nextstep.Engine{Errors: m.NextErrors, Valid: func(string, nextstep.Object) bool { return true }}
	for code, reason := range map[string]string{
		"SIZE_INVALID": "FILE_SIZE_REFUSED", "FORMAT_UNSUPPORTED": "FILE_FORMAT_REFUSED", "OTHER": "FILE_REVIEW_REQUIRED",
	} {
		obs := nextstep.Object{"status": "REJECTED", "state": "REJECTED", "workflowState": "REJECTED", "reasonCode": "UPLOAD_REJECTED", "code": code,
			"waitUntil": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)}
		next := e.Evaluate(status, m.NextPolicies[status.NextPolicy], nextstep.Object{"handoffId": unitProfile}, obs, false)
		if next["action"] != "BLOCKED" || next["reasonCode"] != reason {
			t.Fatal(code, next)
		}
		chatProjection(obs)
		if known := code != "OTHER"; (obs["code"] == code) != known {
			t.Fatal(code, obs)
		} else if known && next["alternatives"].([]nextstep.Object)[0]["tool"] != "source.file.upload" {
			t.Fatal(next)
		}
	}
}
