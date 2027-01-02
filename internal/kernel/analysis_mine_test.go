package kernel

import (
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestRecoveryBearerHeader(t *testing.T) {
	for _, values := range [][]string{{"Bearer a", "Bearer b"}, {"Basic a"}, {"Bearer a,b"}, {"Bearer " + strings.Repeat("x", 8192)}} {
		r, _ := http.NewRequest("POST", "https://fixture.invalid/mcp", nil)
		r.Header.Set("X-OUF-Gateway-Verified", "true")
		r.Header.Set("X-OUF-Actor-Type", "HUMAN")
		for _, v := range values {
			r.Header.Add(analysis.RecoveryHeader, v)
		}
		if _, err := verifiedGatewayIdentity(r); err == nil {
			t.Fatal("accepted invalid recovery context")
		}
	}
}

func TestNewChatAnalysisMine(t *testing.T) {
	epochSettings(t)
	j := newJourney(t, "tutti", 1)
	h, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), j.svc, "https://picker.invalid/trusted-human/managed-files/")
	if err != nil {
		t.Fatal(err)
	}
	granted := strings.Join(j.scopes, " ")
	h = governedTestHandler(h, j.scope, granted, mandateTestIngress(t, &mandateTestIssuer{}, j.scope, granted, true))
	session := connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{h}})
	defer session.Close()
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: map[string]any{"view": "MINE"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError || ownerObject(res)["outcome"] != "AUTH_REQUIRED" {
		t.Fatal(res.StructuredContent)
	}
}
