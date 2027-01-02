package httpclient

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The answer of the real Gateway to a credential signed by a retired key, recorded on 2 January 2027.
const retiredKeyPage = "<html>\r\n<head><title>401 Authorization Required</title></head>\r\n<body>\r\n" +
	"<center><h1>401 Authorization Required</h1></center>\r\n<hr><center>openresty</center>\r\n</body>\r\n</html>\r\n"

func TestWorkloadRotation(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	_, retired, _ := ed25519.GenerateKey(nil)
	active, current, _ := ed25519.GenerateKey(nil)
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   int
		n      int
	}{
		{"read", 401, "", 200, 1},
		{"recorded", 401, retiredKeyPage, 200, 1},
		{"page", 401, retiredKeyPage, 401, 1},
		{"command", 401, `{"code":"SERVICE_CREDENTIAL_REJECTED"}`, 200, 1},
		{"exchange", 403, `{"code":"INVALID_TOKEN"}`, 200, 1},
		{"service", 403, `{"code":"SERVICE_CREDENTIAL_REJECTED"}`, 200, 1},
		{"concurrent", 401, "", 200, 20},
		{"outage", 401, "", 503, 20},
		{"owner", 401, "", 401, 1},
		{"transport", 0, "", 0, 1},
		{"twice", 401, "", 401, 1},
		{"rights", 403, `{"code":"FORBIDDEN"}`, 403, 1},
		{"delegation", 401, `{"code":"DELEGATION_REJECTED"}`, 401, 1},
		{"revoked", 401, `{"code":"MANDATE_REVOKED"}`, 401, 1},
		{"ambiguous", 403, `{"code":"FORBIDDEN","code":"INVALID_TOKEN"}`, 403, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewClientCredentialsTokenSource("https://issuer.invalid/token", "mcp", secret)
			if err != nil {
				t.Fatal(err)
			}
			c, _ := NewGatewayWithTokenSource("https://gateway.invalid/execute", s)
			in := privateRead(0)
			in.CapabilityID = "urban.object.search"
			in.AttemptID = "attempt"
			if tc.name == "command" {
				in.OperationClass = "COMMAND"
				in.CapabilityID = "ouf.semantic.propose"
			}
			if tc.name == "exchange" {
				in = privateRead(orchestration.RowPin)
				in.CodelistExchange = true
				c.privateEndpoint, _ = governed("https://private.invalid")
				if err := c.EnableCodelistGateway("https://exchange.invalid"); err != nil {
					t.Fatal(err)
				}
				s.scope, s.audience = csvPinScope, "gateway"
				c.csvTokens = map[string]*ClientCredentialsTokenSource{csvPinScope: s}
			}
			var issued, calls, old atomic.Int32
			ready := make(chan struct{})
			var first string
			answer := func(status int, body string) (*http.Response, error) {
				res := &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
				if tc.name == "recorded" && status == 401 {
					res.Header.Set("WWW-Authenticate", `Bearer realm="apisix", error="invalid_token"`)
				}
				return res, nil
			}
			s.client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "issuer.invalid" {
					key := current
					if issued.Add(1) == 1 {
						key = retired
					}
					if tc.name == "outage" && issued.Load() > 1 {
						return answer(503, "")
					}
					claims := fmt.Sprintf(`{"azp":"mcp","sub":"service","ouf_actor_type":"SERVICE","tenant_id":"tenant","aud":"gateway","scope":%q,"exp":%d}`, s.scope, time.Now().Unix()+900)
					enc := base64.RawURLEncoding.EncodeToString
					data := enc([]byte(`{"alg":"EdDSA"}`)) + "." + enc([]byte(claims))
					token := data + "." + enc(ed25519.Sign(key, []byte(data)))
					return answer(200, fmt.Sprintf(`{"access_token":%q,"expires_in":900}`, token))
				}
				calls.Add(1)
				if tc.name == "command" {
					b, _ := io.ReadAll(r.Body)
					if first == "" {
						first = string(b)
					}
					if len(b) == 0 || string(b) != first || r.Header.Get("Idempotency-Key") != "local" || r.Header.Get("X-Tool-Attempt-ID") != "attempt" || r.Header.Get("X-Correlation-ID") != "corr" || r.Header.Get("X-OUF-Delegation") != "proof" {
						t.Error("changed attempt")
					}
				}
				if tc.name == "exchange" && (r.URL.Host != "exchange.invalid" || r.Method != "GET") {
					t.Error("wrong exchange")
				}
				token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				i := strings.LastIndexByte(token, '.')
				sig, _ := base64.RawURLEncoding.DecodeString(token[i+1:])
				if i >= 0 && ed25519.Verify(active, []byte(token[:i]), sig) {
					if tc.name == "twice" {
						return answer(401, "")
					}
					return answer(200, "{}")
				}
				if int(old.Add(1)) == tc.n {
					close(ready)
				}
				select {
				case <-ready:
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
				if tc.name == "transport" {
					return nil, io.ErrUnexpectedEOF
				}
				res, err := answer(tc.status, tc.body)
				if tc.name == "owner" {
					res.Header = http.Header{}
					res.Header.Set("X-Backend-Request-ID", "owner")
				}
				return res, err
			})
			c.Client = s.client
			var wg sync.WaitGroup
			for range tc.n {
				wg.Go(func() {
					out, err := c.Execute(t.Context(), in, 5*time.Second)
					if tc.name == "transport" && err != nil {
						return
					}
					if tc.name == "outage" && !out.CredentialWait {
						t.Error("lost issuer wait")
					}
					if err != nil || out.Status != tc.want || tc.name == "transport" {
						t.Errorf("status=%d err=%v", out.Status, err)
					}
				})
			}
			wg.Wait()
			want := int32(1)
			if tc.want == 200 || tc.name == "twice" {
				want = 2
			}
			wantCalls := want * int32(tc.n)
			if tc.name == "outage" {
				want = 2
			}
			if issued.Load() != want || calls.Load() != wantCalls {
				t.Errorf("issued=%d calls=%d", issued.Load(), calls.Load())
			}
		})
	}
}

func TestWorkloadClientsStopAtSecondRefusal(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	for _, name := range []string{"policy", "authorization", "recovery"} {
		t.Run(name, func(t *testing.T) {
			logs.Reset()
			source, err := NewClientCredentialsTokenSource("https://issuer.invalid/token", "mcp", secret)
			if err != nil {
				t.Fatal(err)
			}
			source.token, source.expiresAt = "secret-old", time.Now().Add(time.Hour)
			var issued, calls int
			var correlation string
			source.client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "issuer.invalid" {
					issued++
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"access_token":"secret-new","expires_in":900}`))}, nil
				}
				calls++
				if calls == 1 {
					correlation = r.Header.Get("X-Correlation-ID")
				}
				if calls == 2 && (r.Header.Get("Authorization") != "Bearer secret-new" || r.Header.Get("X-Correlation-ID") != correlation) {
					t.Error("wrong credential or correlation")
				}
				return &http.Response{StatusCode: 401, Body: http.NoBody}, nil
			})
			const endpoint = "https://gateway.invalid/service"
			switch name {
			case "policy":
				c, _ := NewPolicyBundleWithTokenSource(endpoint, source)
				c.Client = source.client
				_, err = c.FetchActive(t.Context())
			case "authorization":
				c, _ := NewAuthorizationWithTokenSource(endpoint, source)
				c.Client = source.client
				_, err = c.Authorize(t.Context(), orchestration.AuthorizationRequest{})
			case "recovery":
				c, _ := NewRecoveryWithTokenSource(endpoint, source)
				c.Client = source.client
				_, err = c.QueryOutcome(t.Context(), recovery.OwnerQuery{CorrelationID: "corr"})
			}
			if err == nil || issued != 1 || calls != 2 {
				t.Errorf("issued=%d calls=%d err=%v", issued, calls, err)
			}
			if strings.Contains(logs.String(), "secret-") || !strings.Contains(logs.String(), "cached token discarded") {
				t.Error("missing or unsafe diagnostic")
			}
		})
	}
}
