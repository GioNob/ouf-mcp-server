package httpclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

type evidenceFixture struct{ lease time.Time }

func (f evidenceFixture) BatchMandateEvidence(context.Context, analysis.BatchEvidenceRequest, string, time.Time) (analysis.BatchEvidence, error) {
	return analysis.BatchEvidence{Bound: true, LeaseUntil: f.lease}, nil
}

func TestBatchEvidenceRemainsFinite(t *testing.T) {
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	leaf := &x509.Certificate{Raw: []byte("fixture")}
	pin, _ := tlsIdentity(leaf)
	const id = "12345678-1234-4234-8234-123456789abc"
	body, _ := json.Marshal(analysis.BatchEvidenceRequest{
		Contract: analysis.BatchMandateContract, Action: "issue", Generation: 1,
		Nonce: id, CommandKey: id, StartRef: id, AnalysisID: strings.Repeat("a", 64), SchemaHash: strings.Repeat("b", 64),
	})
	for _, tc := range []struct {
		lease time.Time
		want  time.Duration
	}{
		{time.Time{}, 30 * time.Second},
		{now.Add(24 * time.Hour), 30 * time.Second},
		{now.Add(5 * time.Second), 5 * time.Second},
		{now, 0},
	} {
		h := BatchEvidenceHandler{Store: evidenceFixture{tc.lease}, GatewayLeafSHA256: pin,
			Clock: func() (time.Time, bool) { return now, true }}
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if tc.want == 0 {
			if w.Code != http.StatusServiceUnavailable {
				t.Fatal("expired lease accepted", w.Code)
			}
			continue
		}
		var proof struct{ ObservedAtMs, ValidUntilMs int64 }
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &proof) != nil ||
			proof.ObservedAtMs != now.UnixMilli() || proof.ValidUntilMs != now.Add(tc.want).UnixMilli() {
			t.Fatal("wrong proof lifetime", w.Code, proof)
		}
	}
}
