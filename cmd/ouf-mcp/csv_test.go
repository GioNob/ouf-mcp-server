package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	httpadapter "github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/kernel"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestBatchStateTLSRotation(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	rotate := func(serial int64) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
		der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, priv)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := x509.MarshalPKCS8PrivateKey(priv)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rotate(1)
	cfg, err := listenerTLS(cert, cert, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	rotate(2)
	next, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	if next.ClientAuth != tls.RequireAndVerifyClientCert || !next.SessionTicketsDisabled || next.ClientCAs.Equal(cfg.ClientCAs) || next.Certificates[0].Leaf.SerialNumber.Int64() != 2 {
		t.Fatal("state TLS did not rotate")
	}
}

func TestCSVGatewayContext(t *testing.T) {
	t.Setenv("MCP_GATEWAY_ENDPOINT", "https://gateway.invalid/execute")
	t.Setenv("MCP_ANALYSIS_BATCH_GATEWAY_ENDPOINT", "https://gateway.invalid")
	t.Setenv(manifest.RowModelSetting, "true")
	build := func(source httpadapter.TokenSource) {
		t.Helper()
		g, err := serverGateway(source)
		if err != nil {
			t.Fatal(err)
		}
		s := &orchestration.Service{Gateway: g, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
		if _, err := kernel.NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), s); err != nil {
			t.Fatal(err)
		}
	}
	static := httpadapter.StaticTokenSource("fixture")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "false")
	build(static)
	t.Setenv(analysis.FileUnitBatchSetting, "false")
	t.Setenv(manifest.RowModelV2Setting, "true")
	build(static)
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	if _, err := serverGateway(static); err == nil {
		t.Fatal("enabled CSV reads with static credentials")
	}

	// Use only the Go test server's ephemeral installation inputs.
	fixture := httptest.NewTLSServer(nil)
	defer fixture.Close()
	pair := fixture.TLS.Certificates[0]
	der, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	write := func(kind string, data []byte) string {
		path := filepath.Join(t.TempDir(), "fixture")
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cert := write("CERTIFICATE", pair.Certificate[0])
	t.Setenv("MCP_ANALYSIS_BATCH_GATEWAY_CA_FILE", cert)
	t.Setenv("MCP_ANALYSIS_BATCH_WORKLOAD_CERT_FILE", cert)
	t.Setenv("MCP_ANALYSIS_BATCH_WORKLOAD_KEY_FILE", write("PRIVATE KEY", der))
	source, err := httpadapter.NewClientCredentialsTokenSource("https://issuer.invalid/token", "mcp", filepath.Join(t.TempDir(), "unused"))
	if err != nil {
		t.Fatal(err)
	}
	build(source)
	for _, name := range []string{"MCP_GATEWAY_PRIVATE_ENDPOINT", "MCP_GATEWAY_PRIVATE_CA_FILE", "MCP_GATEWAY_PRIVATE_CERT_FILE", "MCP_GATEWAY_PRIVATE_KEY_FILE"} {
		t.Setenv(name, cert)
		if _, err := serverGateway(source); err == nil {
			t.Error("accepted incomplete private configuration", name)
		}
		t.Setenv(name, "")
	}
	t.Setenv("MCP_GATEWAY_PRIVATE_ENDPOINT", "https://private.invalid")
	t.Setenv("MCP_GATEWAY_PRIVATE_CA_FILE", cert)
	t.Setenv("MCP_GATEWAY_PRIVATE_CERT_FILE", cert)
	t.Setenv("MCP_GATEWAY_PRIVATE_KEY_FILE", os.Getenv("MCP_ANALYSIS_BATCH_WORKLOAD_KEY_FILE"))
	build(source)
	t.Setenv(manifest.CodelistSetting, "true")
	for _, endpoint := range []string{"", "http://localhost", "https://user@exchange.invalid", "https://exchange.invalid?"} {
		t.Setenv("MCP_CODELIST_GATEWAY_ENDPOINT", endpoint)
		if _, err := serverGateway(source); err == nil || !strings.Contains(err.Error(), "MCP_CODELIST_GATEWAY_ENDPOINT") {
			t.Errorf("endpoint %q: %v", endpoint, err)
		}
	}
	t.Setenv("MCP_CODELIST_GATEWAY_ENDPOINT", "https://exchange.invalid")
	build(source)
	t.Setenv(manifest.CodelistSetting, "false")
	t.Setenv("MCP_GATEWAY_PRIVATE_ENDPOINT", "http://127.0.0.1")
	if _, err := serverGateway(source); err == nil {
		t.Error("accepted plaintext")
	}
	t.Setenv(manifest.RowModelV2Setting, "false")
	build(static)
}
