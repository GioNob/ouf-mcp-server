package httpclient

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

type termAuthorization struct{}

func (termAuthorization) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, nil
}

func TestCSVLivePrivateReference(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	const get = "ouf.semantic.consultation.read"
	const discovery = "ouf.semantic.discovery"
	const missing = "SEMANTIC_REFERENCE_NOT_FOUND"
	const inactive = "ANALYSIS_CAPABILITY_INACTIVE"
	for _, tc := range []struct {
		enabled, assess bool
		code, want      string
	}{
		{true, false, missing, missing}, {true, true, "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND", "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND"},
		{false, false, missing, inactive}, {true, false, "", inactive}, {true, false, "ROUTE_NOT_FOUND", inactive}, {true, true, missing, inactive},
	} {
		t.Setenv(manifest.CSVMissingTermsSetting, map[bool]string{true: "true", false: "false"}[tc.enabled])
		c, err := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "synthetic")
		if err != nil {
			t.Fatal(err)
		}
		c.privateEndpoint = c.Endpoint
		req := privateRead(0)
		req.Owner, req.CapabilityID, req.CSVPublication = "semantic", get, true
		scope, path := get, "/semantic/get"
		if tc.assess {
			scope, path = discovery, "/semantic/discovery/assess"
			req.CapabilityID, req.OperationClass, req.CSVPublication, req.TableContext = discovery+".assess", "COMMAND", false, []byte("{}")
		}
		req.Identity.Scopes = []string{scope}
		client := &http.Client{Transport: csvTransport(func(r *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(r.URL.Path, path) {
				t.Fatal(r.URL.Path)
			}
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader(`{"status":404,"code":"` + tc.code + `"}`))}, nil
		})}
		c.csvTokens = map[string]*ClientCredentialsTokenSource{scope: {client: client, token: "synthetic", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
		out, err := c.Execute(t.Context(), req, time.Second)
		obs := orchestration.ObserveOwner(out, err, time.Now())
		if err != nil || obs.Status != 404 || obs.Code != tc.want {
			t.Errorf("%+v => %v %v", tc, obs, err)
		}
		if !tc.assess && tc.enabled && tc.code == missing {
			snap, e := manifest.Load()
			if e != nil {
				t.Fatal(e)
			}
			sum, _ := snap.Checksum()
			i := req.Identity
			i.ServicePrincipalID = "fixture"
			w := analysis.BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: termAuthorization{}, Admission: &attemptledger.Ledger{}, Gateway: c, RequireDelegation: true, FingerprintKey: make([]byte, 32)}}
			p := analysis.PublishedMatch{SemanticID: "urn:fixture:record", SemanticVersion: "1.0.0", PublicationSetID: uuid.NewString(), RevisionID: uuid.NewString()}
			d := analysis.TableDraft{Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}, RowClass: analysis.TableRowClass{ClassRef: p.SemanticID, Candidates: []analysis.TableClassCandidate{{ClassRef: p.SemanticID, Publication: &p}}}}
			if _, e := w.VerifyTableMapping(t.Context(), i, sum, d, nil); e == nil || e.Error() != "CSV_PUBLICATION_GONE" {
				t.Fatalf("private semantic.get did not reach repin: %v", e)
			}
		}
	}
}
