package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMainListenerPartialStartup(t *testing.T) {
	if os.Getenv("TEST_MCP_PARTIAL") == "1" {
		os.Args = []string{"ouf-mcp", "server"}
		main()
		return
	}
	t.Setenv("TEST_MCP_PARTIAL", "1")
	t.Setenv("MCP_DATABASE_URL", "://invalid")
	t.Setenv("MCP_SERVER_CA_FILE", "private-path")
	t.Setenv("MCP_SERVER_CERT_FILE", "")
	t.Setenv("MCP_SERVER_KEY_FILE", "")
	t.Setenv("MCP_SERVER_CLIENT_NAME", "")
	out, err := exec.Command(os.Args[0], "-test.run=^TestMainListenerPartialStartup$").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "MCP_SERVER_CA_FILE, MCP_SERVER_CERT_FILE, MCP_SERVER_KEY_FILE and MCP_SERVER_CLIENT_NAME must be configured together") || strings.Contains(string(out), "private-path") {
		t.Fatalf("expected sanitized TLS startup failure, got %v %s", err, out)
	}
}

func TestMainListenerPlainHTTP(t *testing.T) {
	for _, name := range []string{"MCP_SERVER_CA_FILE", "MCP_SERVER_CERT_FILE", "MCP_SERVER_KEY_FILE", "MCP_SERVER_CLIENT_NAME"} {
		t.Setenv(name, "")
	}
	cfg, err := mainListenerTLS()
	if cfg != nil || err != nil {
		t.Fatalf("unexpected TLS profile: %v", err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "unchanged") })
	probes := registerProbes(mux, http.NotFoundHandler(), func() bool { return true }, cfg)
	srv := &http.Server{Handler: mux, TLSConfig: cfg}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveListeners(ctx, srv, l, nil, probes) }()
	client := &http.Client{Timeout: 3 * time.Second}
	res, err := client.Get("http://" + l.Addr().String() + "/mcp")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 || string(body) != "unchanged" {
		t.Fatalf("HTTP response %q: %v", body, err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestMainListenerTLS(t *testing.T) {
	dir := t.TempDir()
	ca, cert, key := filepath.Join(dir, "ca"), filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	t.Setenv("MCP_SERVER_CA_FILE", ca)
	t.Setenv("MCP_SERVER_CERT_FILE", cert)
	t.Setenv("MCP_SERVER_KEY_FILE", key)
	t.Setenv("MCP_SERVER_CLIENT_NAME", "gateway.test")
	name := "gateway.test"
	issue := func(serial int64, parent *x509.Certificate, signer ed25519.PrivateKey) (*x509.Certificate, ed25519.PrivateKey, tls.Certificate) {
		t.Helper()
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{name}, BasicConstraintsValid: true, IsCA: parent == nil}
		if parent == nil {
			parent, signer = leaf, priv
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, parent, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return parsed, priv, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
	}
	write := func(path, kind string, der []byte) {
		t.Helper()
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	root, signer, _ := issue(1, nil, nil)
	write(ca, "CERTIFICATE", root.Raw)
	rotate := func(serial int64) {
		leaf, priv, _ := issue(serial, root, signer)
		raw, err := x509.MarshalPKCS8PrivateKey(priv)
		if err != nil {
			t.Fatal(err)
		}
		write(cert, "CERTIFICATE", leaf.Raw)
		write(key, "PRIVATE KEY", raw)
	}
	rotate(2)
	_, _, gateway := issue(3, root, signer)
	other, otherKey, _ := issue(4, nil, nil)
	_, _, foreign := issue(5, other, otherKey)
	// Same internal CA, different service.
	name = "onboarding.test"
	_, _, sibling := issue(9, root, signer)
	name = "gateway.test"
	roots := x509.NewCertPool()
	roots.AddCert(root)
	client := func(pair ...tls.Certificate) *http.Client {
		return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: pair}}}
	}
	cfg, err := mainListenerTLS()
	if err != nil || cfg == nil {
		t.Fatalf("missing TLS: %v", err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "long" {
			close(entered)
			<-release
		}
		w.WriteHeader(204)
	})
	probes := registerProbes(mux, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }), func() bool { return true }, cfg)
	srv := &http.Server{Handler: mux, TLSConfig: cfg, WriteTimeout: 12 * time.Second, ErrorLog: log.New(io.Discard, "", 0)}
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	public, local := listen(), listen()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan error, 1)
	go func() { done <- serveListeners(ctx, srv, public, local, probes) }()
	host := public.Addr().String()
	url := "https://" + host + "/mcp"
	localURL := "http://" + local.Addr().String()
	check := func(c *http.Client, url string, status int, serial int64) {
		t.Helper()
		res, err := c.Get(url)
		if err != nil {
			if status == 0 {
				return
			}
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != status || serial > 0 && res.TLS.PeerCertificates[0].SerialNumber.Int64() != serial {
			t.Fatalf("%s: unexpected response %s or certificate", url, res.Status)
		}
	}
	gw := client(gateway)
	check(gw, url, 204, 2)
	check(client(), "http://"+host+"/mcp", 400, 0)
	check(client(), url, 0, 0)
	check(client(foreign), url, 0, 0)
	check(client(sibling), url, 0, 0)
	old := client(gateway)
	old.Transport.(*http.Transport).TLSClientConfig.MaxVersion = tls.VersionTLS12
	check(old, url, 0, 0)
	for path, status := range map[string]int{"/health/live": 204, "/health/ready": 204, "/metrics": 200} {
		check(client(), localURL+path, status, 0)
		check(client(), "https://"+host+path, 0, 0)
	}
	check(client(), localURL+"/mcp", 404, 0)
	rotate(6)
	check(gw, url, 204, 6)
	check(client(sibling), url, 0, 0)
	write(ca, "CERTIFICATE", other.Raw)
	check(gw, url, 0, 0)
	check(client(foreign), url, 204, 6)
	write(ca, "CERTIFICATE", root.Raw)
	write(cert, "CERTIFICATE", []byte("incomplete renewal"))
	check(gw, url, 0, 0)
	rotate(7)
	check(gw, url, 204, 7)
	if err := os.Remove(key); err != nil {
		t.Fatal(err)
	}
	check(gw, url, 0, 0)
	check(client(), localURL+"/health/live", 204, 0)
	check(client(), localURL+"/health/ready", 503, 0)
	rotate(8)
	check(gw, url, 204, 8)
	check(client(), localURL+"/health/ready", 204, 0)
	result := make(chan error, 1)
	go func() {
		res, err := gw.Get(url + "?long")
		if err == nil {
			res.Body.Close()
			if res.StatusCode != 204 {
				err = errors.New(res.Status)
			}
		}
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("request did not block: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("request timeout")
	}
	cancel()
	select {
	case err := <-done:
		t.Fatalf("returned before drain: %v", err)
	case <-time.After(5200 * time.Millisecond):
	}
	unblock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown timeout")
	}
}
