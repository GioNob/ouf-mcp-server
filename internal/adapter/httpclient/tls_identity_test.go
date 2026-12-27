package httpclient

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestTLSIdentityVectors(t *testing.T) {
	read := func(name string) []byte {
		b, err := os.ReadFile("testdata/tls/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var v struct{ Vectors map[string]*string }
	if err := json.Unmarshal(read("vettori.json"), &v); err != nil || len(v.Vectors) != 8 {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(read("ca.pem")) {
		t.Fatal("CA")
	}
	for name, want := range v.Vectors {
		t.Run(name, func(t *testing.T) {
			b, _ := pem.Decode(read(name + ".pem"))
			leaf, err := x509.ParseCertificate(b.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			opts := x509.VerifyOptions{Roots: roots, CurrentTime: leaf.NotBefore.Add(time.Second), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
			chains, err := leaf.Verify(opts)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := tlsIdentity(chains[0][0])
			if ok != (want != nil) || ok && hex.EncodeToString(got[:]) != *want {
				t.Fatal("identity differs from common vector")
			}
			req := httptest.NewRequest("GET", "/", nil)
			unverified := httptest.NewRecorder()
			BatchEvidenceHandler{}.ServeHTTP(unverified, req)
			if unverified.Code != 403 {
				t.Fatal("accepted without TLS")
			}
			req.TLS = &tls.ConnectionState{VerifiedChains: chains, PeerCertificates: []*x509.Certificate{leaf}}
			for _, pin := range []*string{want, v.Vectors["primo"]} {
				h := BatchEvidenceHandler{}
				if pin != nil {
					raw, _ := hex.DecodeString(*pin)
					copy(h.GatewayLeafSHA256[:], raw)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				expected := 403
				if want != nil && *pin == *want {
					expected = 400
				} // authenticated, unsupported method
				if w.Code != expected {
					t.Errorf("status %d, want %d", w.Code, expected)
				}
			}
			opts.CurrentTime = leaf.NotAfter.Add(time.Second)
			if _, err := leaf.Verify(opts); err == nil {
				t.Fatal("expired")
			}
			opts.CurrentTime = leaf.NotBefore.Add(time.Second)
			opts.Roots = x509.NewCertPool()
			if _, err := leaf.Verify(opts); err == nil {
				t.Fatal("foreign CA")
			}
		})
	}
}
