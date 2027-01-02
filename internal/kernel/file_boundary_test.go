package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type privacyRecorder struct {
	statusAdmission
	outcome orchestration.AttemptOutcome
	audit   orchestration.AuditEvent
}

func (s *privacyRecorder) Reconcile(_ context.Context, _ uuid.UUID, _ orchestration.Cost, o orchestration.AttemptOutcome) error {
	s.outcome = o
	return nil
}
func (s *privacyRecorder) Audit(_ context.Context, a orchestration.AuditEvent) error {
	s.audit = a
	return nil
}

func TestFileBoundary935(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}, IdempotencyKey: key})
	issue := map[string]any{"handoffId": key, "pickerUrl": "https://picker.invalid/trusted-human/managed-files/?handoff=" + key, "issuedAt": "2026-01-01T10:00:00Z", "waitUntil": "2026-01-01T10:15:00Z", "observationVersion": "1", "state": "PENDING", "fileName": sentinel}
	revision := map[string]any{"sourceId": "demo", "parentVersionId": unitProfile, "commandKey": key}
	receipt := map[string]any{"state": "IN_REVIEW", "onboardingVersionId": unitAsset, "futureField": sentinel, "newColumns": []any{map[string]any{"column": sentinel, "decision": "EXCLUDE"}}}
	for _, tc := range []struct {
		name, id   string
		args, body map[string]any
		code       string
	}{
		{"issue", orchestration.HandoffIssueCapability, map[string]any{"commandKey": key}, issue, ""},
		{"prepare", "ouf.onboarding.revision.prepare", revision, receipt, ""},
		{"read", "ouf.onboarding.revision.read", revision, receipt, ""},
		{"incompatible", "ouf.onboarding.revision.prepare", revision, map[string]any{"code": "ONB_REVISION_CSV_INCOMPATIBLE", "diagnostics": []any{map[string]any{"code": "MISSING_MAPPED_COLUMN", "expected": sentinel, "actual": sentinel, "column": sentinel}}}, "ONB_REVISION_CSV_INCOMPATIBLE"},
		{"audit", "ouf.managed-source.file.profile", map[string]any{"assetId": unitAsset}, map[string]any{"code": sentinel}, sentinel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c manifest.Capability
			for _, v := range m.Capabilities {
				if v.CapabilityID == tc.id {
					c = v
					break
				}
			}
			store := &privacyRecorder{}
			gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				raw, _ := json.Marshal(tc.body)
				resp := orchestration.GatewayResponse{Body: raw, Status: 200}
				if tc.code != "" {
					resp.Status = 422
					resp.Problem = &orchestration.Problem{Status: 422, Code: tc.code, Detail: sentinel}
				}
				return resp, nil
			})
			svc := &orchestration.Service{PickerURL: "https://picker.invalid/trusted-human/managed-files/", Auth: analysisSDKAuth{}, Admission: store, Audit: store, Gateway: gateway, FingerprintKey: make([]byte, 32)}
			args, _ := json.Marshal(tc.args)
			sum, _ := m.Checksum()
			result, extra, e := invoke(ctx, c, sum, args, svc, 1, 65536)
			if e != nil || store.audit.EventType == "" || result.IsError != (tc.code != "") {
				t.Fatalf("dispatch %v %+v", e, ownerObject(result))
			}
			if strings.Contains(fmt.Sprint(store.outcome, store.outcome.Observation(), store.audit), sentinel) {
				t.Fatal("untrusted code in reconciliation or audit")
			}
			checkFileWire(t, result)
			checkFileWire(t, extra)
			if tc.name == "issue" && len(ownerObject(result)) != 6 {
				t.Fatal(ownerObject(result))
			}
			if tc.name == "audit" && (store.audit.OutcomeCode != "OWNER_REQUEST_FAILED" || store.outcome.Code != store.audit.OutcomeCode) {
				t.Fatal("wrong fallback")
			}
		})
	}
}

func TestFileViews935(t *testing.T) {
	t.Run("UNITS", func(t *testing.T) {
		args, _ := json.Marshal(map[string]any{"view": "UNITS", "profileId": unitProfile})
		body, _ := json.Marshal(map[string]any{"headerConfirmationRequired": true, "origin": map[string]string{"assetId": unitAsset}, "profileId": unitProfile, "profileVersion": 1, "hasMore": false, "units": []any{map[string]any{"unitRef": "sheet:0", "status": "READY"}}})
		out, err := projectUnitPreview(args, body)
		if err != nil || !strings.Contains(string(out), `"headerConfirmationRequired":true`) {
			t.Fatal(string(out), err)
		}
	})
	t.Run("profile", func(t *testing.T) {
		out := fileProfile(map[string]any{"status": sentinel, "rowCount": 1, "recordCount": 1, "columnsHash": sentinel, "sizeBytes": 1, "columnCount": "1"})
		if len(out) != 0 {
			t.Fatal(out)
		}
	})
}

func TestFileControls935(t *testing.T) {
	t.Run("unbound picker", func(t *testing.T) {
		id := uuid.NewString()
		for _, link := range []string{"https://picker.invalid/" + sentinel, "https://picker.invalid/trusted-human/managed-files/?handoff=" + uuid.NewString(), "https://other.invalid/trusted-human/managed-files/?handoff=" + id} {
			body, _ := json.Marshal(map[string]any{"handoffId": id, "pickerUrl": link, "issuedAt": "2026-01-01T10:00:00Z", "waitUntil": "2026-01-01T11:00:00Z", "state": "PENDING", "observationVersion": "1"})
			var o map[string]any
			json.Unmarshal(body, &o)
			if safe := fileprivacy.Handoff(o, "https://picker.invalid/trusted-human/managed-files/"); safe != nil {
				t.Errorf("unbound picker accepted %v", link)
			}
		}
	})
	t.Run("layer flags", func(t *testing.T) {
		layer := map[string]any{"headerConfirmed": nil, "columns": []any{map[string]any{"name": sentinel}}}
		page := map[string]any{"format": "ACCESS", "metadata": map[string]any{"layers": []any{layer}}}
		checkFileWire(t, fileProfile(page))
	})
	t.Run("inventory flags", func(t *testing.T) {
		page := map[string]any{"headerConfirmed": true, "units": []any{map[string]any{"unitRef": "sheet:0", "status": "READY", "headerUncertain": true}}}
		if fileProfile(page)["headerConfirmationRequired"] != true {
			t.Fatal("unconfirmed unit")
		}
	})
}
