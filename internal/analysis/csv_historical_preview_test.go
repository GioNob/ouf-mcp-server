package analysis

import (
	"context"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type historicalPreviewStore struct {
	readerStart255
	columns []BatchPreviewColumn
}

func (s *historicalPreviewStore) SaveBatchPreviewPage(_ context.Context, _ Scope, _, _, _ string, _ Profile, offset int, cols []BatchPreviewColumn) error {
	if offset != len(s.columns) {
		return ErrConflict
	}
	s.columns = append(s.columns, cols...)
	return nil
}

// Old checkpoints still derive evidence from the frozen source, even
// when the owner now supplies only the schema on the preview route.
func TestHistoricalCSVPreviewUsesFrozenEvidence(t *testing.T) {
	d, items, m, i, ctx := interactiveCSV(t)
	start := d.Start
	p := start.Profile
	if err := start.CSV.Validate(i.TenantID, p); err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if q.CapabilityID != "ouf.managed-source.preview" {
			t.Fatal("unexpected dispatch")
		}
		page := previewObject(example934(t, "csv-unit-0"))
		page["origin"] = csvObject{"assetId": p.AssetID}
		page["profileId"], page["profileVersion"], page["schemaHash"] = p.ProfileID, p.Version, p.SchemaHash
		columns := make([]csvObject, len(items))
		for n, item := range items {
			columns[n] = csvObject{"ordinal": n, "name": item.Name, "dataType": "STRING", "dataAccessLabel": "RESTRICTED"}
		}
		page["columns"], page["nextOffset"], page["hasMore"] = columns, len(items), false
		return liveResponse(page), nil
	}
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	store := &historicalPreviewStore{}
	_, err := c.prepareBatchProfile(ctx, i, store, "sum", start.ID, decisionEpoch(bridge.decision), p, &start.CSV.Pin.Unit, p, BatchDiscoveryContext{TableDiscoveryVersion: 1}, false, start.CSV)
	if err != nil {
		t.Fatal(err)
	}
	cols := store.columns
	if len(cols) != 3 || cols[0].KeyEvidence == nil || cols[0].KeyEvidence.Rows != 2 || cols[0].InvalidCount == nil || *cols[0].InvalidCount != 0 || cols[2].KeyEvidence != nil {
		t.Fatal("lost historical key evidence")
	}
}
