package kernel

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type csvSearchAuth struct{ t *testing.T }

func (a csvSearchAuth) Authorize(ctx context.Context, req orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	if req.Resource.Attributes["sourceRef"] != "s-1" || req.Resource.TenantID != req.Identity.TenantID || req.Resource.Attributes["dataAccessLabel"] != "" {
		a.t.Error("CSV pre-admission must bind the source only")
	}
	return analysisSDKAuth{}.Authorize(ctx, req)
}

func TestCSVSearchReceipt(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	pub := uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)
	args := nextstep.Object{"sourceId": "s-1", "practiceRef": uuid.NewString(), "canonicalType": "MOD", "limit": 1, "publicationRef": pub}
	receipt := nextstep.Object{"publicationRef": pub, "lotId": "81d46c54-3483-5302-8db4-eb0a2c2e0346", "sequenceNo": 1, "visibleHash": "sha256:" + strings.Repeat("f", 64), "count": 2, "heldRows": 0, "state": "VISIBLE"}
	status, calls := 200, 0
	denialCode := "PRIVATE"
	transient := false
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		raw, _ := json.Marshal(args)
		var got nextstep.Object
		if r.CapabilityID != "urban.object.search" || r.Identity.Delegation == "" || json.Unmarshal(r.Arguments, &got) != nil {
			t.Fatal("request")
		}
		actual, _ := json.Marshal(got)
		if string(actual) != string(raw) {
			t.Fatal(string(actual))
		}
		calls++
		if status != 200 {
			failure := status
			if transient {
				status = 200
			}
			return orchestration.GatewayResponse{Status: failure, Body: []byte(`{"detail":"PRIVATE"}`), Problem: &orchestration.Problem{Status: failure, Code: denialCode}}, nil
		}
		return batchDecisionOwnerReply(receipt)
	})
	svc := &orchestration.Service{RequireDelegation: true, Auth: csvSearchAuth{t}, Admission: &statusAdmission{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, "urban.object.search")
	contract := nextContract(t)
	fields := 8
	run := func(success bool) nextstep.Object {
		t.Helper()
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "urban.object.search", Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		next := checkNext(t, contract, res)
		wire, _ := json.Marshal(res)
		if strings.Contains(string(wire), "PRIVATE") || success != (next["action"] == "DONE" && !res.IsError) {
			t.Fatalf("%d %s", status, wire)
		}
		if success && len(ownerObject(res)) != fields {
			t.Fatal("aggregate plus next only")
		}
		return next
	}
	if msg := guidedBody(t, run(true)["userMessage"].(string)); msg != "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere 2 elementi." {
		t.Fatal(msg)
	}
	status, denialCode = 403, ""
	if n := run(false); n["action"] != "POLL" {
		t.Error("untyped 403 must wait", n)
	}
	status, denialCode = 403, "UDP_READ_NOT_AUTHORIZED"
	if n := run(false); n["action"] != "BLOCKED" || !strings.Contains(n["userMessage"].(string), "permess") || n["reasonCode"] != denialCode || !orchestration.OwnerDenial(denialCode) || !analysis.RightsStop(denialCode) {
		t.Error(n)
	}
	status, denialCode = 200, "PRIVATE"
	run(true)
	receipt["truncated"] = true
	fields++
	if msg := guidedBody(t, run(true)["userMessage"].(string)); !strings.Contains(msg, "almeno 2 elementi") {
		t.Fatal(msg)
	}
	delete(receipt, "truncated")
	// The rows in quarantine inform the person and prove nothing. A count that
	// is missing or wrong is not told, and the data stay readable.
	const plainRead = "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere 2 elementi."
	fields = 7
	delete(receipt, "heldRows")
	if msg := guidedBody(t, run(true)["userMessage"].(string)); msg != plainRead {
		t.Error(msg)
	}
	for _, bad := range []any{-1, nil, 1.5, "PRIVATE"} {
		receipt["heldRows"] = bad
		if msg := guidedBody(t, run(true)["userMessage"].(string)); msg != plainRead {
			t.Error(bad, msg)
		}
	}
	// A field of a newer owner is left out, and its value is never shown.
	fields = 8
	receipt["heldRows"], receipt["diagnostic"] = 0, "PRIVATE"
	run(true)
	delete(receipt, "diagnostic")
	for _, tc := range []struct {
		count, held int
		want        string
	}{
		{1, 1, "Con le tue autorizzazioni puoi leggere 1 oggetto; 1 riga è in attesa di correzione."},
		{293, 8, "Con le tue autorizzazioni puoi leggere 293 oggetti; 8 righe sono in attesa di correzione."},
	} {
		receipt["count"], receipt["heldRows"] = tc.count, tc.held
		if msg := guidedBody(t, run(true)["userMessage"].(string)); msg != tc.want+" Non ricaricare il file corretto: i dati comparirebbero due volte." {
			t.Error(msg)
		}
	}
	for _, count := range []int{10_001, 100_000, contracts.MaxFileRows} {
		receipt["count"] = count
		run(true)
	}
	receipt["count"] = contracts.MaxFileRows + 1
	run(false)
	receipt["count"] = 2
	for k, bad := range (nextstep.Object{"count": 0, "state": "COMPLETE", "visibleHash": "invalid", "sequenceNo": 1.5, "lotId": "invalid", "publicationRef": "other"}) {
		old, ok := receipt[k]
		receipt[k] = bad
		run(false)
		if ok {
			receipt[k] = old
		} else {
			delete(receipt, k)
		}
	}
	for _, failure := range []int{404, 409} {
		status, calls, transient = failure, 0, true
		run(true)
		if calls != 2 {
			t.Fatal(calls)
		}
		status, calls, transient = failure, 0, false

		// Nobody can wait for a publication that no practice of this person knows.
		if next := run(false); calls != 2 || next["action"] != "BLOCKED" || !strings.Contains(next["userMessage"].(string), "una tua pratica") {
			t.Fatal(calls, next)
		}
	}
}

// A wrong zone would tell wrong dates for as long as the server runs.
func TestUnknownDisplayZoneStopsTheStart(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := &orchestration.Service{RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	for zone, valid := range map[string]bool{"": true, "Europe/Rome": true, "UTC": true, "Europe/Atlantide": false, "Local": false} {
		t.Setenv("OUF_DISPLAY_TIME_ZONE", zone)
		_, err := NewGovernedHTTPHandler(logger, svc)
		if (err == nil) != valid || !valid && !strings.Contains(err.Error(), "OUF_DISPLAY_TIME_ZONE") {
			t.Error(zone, err)
		}
	}
}
