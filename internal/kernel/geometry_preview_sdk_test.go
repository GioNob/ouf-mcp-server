package kernel

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type geometryPreviewGateway struct {
	calls atomic.Int32
	t     *testing.T
}

func (g *geometryPreviewGateway) Execute(_ context.Context, req orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	g.calls.Add(1)
	var args railObject
	if err := json.Unmarshal(req.Arguments, &args); err != nil || req.CapabilityID != "ouf.managed-source.preview" ||
		args["view"] != "GEOMETRY" || args["profileId"] != unitProfile || args["unitRef"] != "layer:0" ||
		req.Identity.TenantID != "tenant-a" || req.Identity.Delegation == "" {
		g.t.Error("richiesta di anteprima errata", err)
	}
	samples := "[]"
	if req.Identity.PrincipalID == "user-a" {
		samples = `[{"geoJson":{"type":"Point","coordinates":[1,2]},"simplified":false}]`
	}
	return orchestration.GatewayResponse{Status: 200, Body: []byte(geometryEnvelope(samples))}, nil
}

func TestGeoPackageGeometrySDKSubjectAndValidation(t *testing.T) {
	gateway := &geometryPreviewGateway{t: t}
	service := &orchestration.Service{Auth: mandateTestAuth{analysisSDKAuth{}}, Admission: &analysisSDKStore{},
		Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	const granted = "ouf.managed-source.preview"
	for _, subject := range []string{"user-a", "user-b"} {
		t.Run(subject, func(t *testing.T) {
			scope := analysis.Scope{Service: "ouf-chatgpt", Principal: subject, Tenant: "tenant-a"}
			session := revisionSessionForScope(t, service, scope, granted, mandateTestIngress(t, &mandateTestIssuer{}, scope, granted))
			call := func(args railObject) *mcp.CallToolResult {
				t.Helper()
				out, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "source.file.preview", Arguments: args})
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			invalid := []railObject{
				{"view": "GEOMETRY", "unitRef": "layer:0"},
				{"view": "GEOMETRY", "profileId": unitProfile},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "sheet:0"},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:64"},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "limit": 0},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "limit": 4},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "offset": 0},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "jobId": unitAsset},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "distinctValuesCursor": "unexpected"},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "afterAssetId": unitAsset},
				{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "mode": "BATCH_V1"},
			}
			before := gateway.calls.Load()
			for _, args := range invalid {
				if out := call(args); !out.IsError {
					t.Fatal("argomenti non validi accettati", args)
				}
			}
			if gateway.calls.Load() != before {
				t.Fatal("argomenti non validi inoltrati")
			}
			out := call(railObject{"view": "GEOMETRY", "profileId": unitProfile, "unitRef": "layer:0", "assetId": unitAsset, "limit": 3})
			if out.IsError || gateway.calls.Load() != before+1 {
				t.Fatal(out)
			}
			body := ownerObject(out)
			samples, ok := body["samples"].([]any)
			if !ok || (len(samples) == 1) != (subject == "user-a") {
				t.Fatal("campioni inattesi", body)
			}
		})
	}
}
