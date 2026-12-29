package httpclient

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Like csv_profile_binding.lua. The signing key belongs only to this fake.
func issueProfile(t *testing.T, pin analysis.CSVPin, batch string, issued, expires int64) string {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"iat": issued, "exp": expires, "subject": "holder", "tenant": pin.Tenant, "workload": "mcp", "issuer": "issuer", "audience": "gateway", "assetId": pin.AssetID, "practiceRef": pin.PracticeRef, "profileHash": pin.ProfileHash, "unitProfileRef": pin.Unit, "publicationSetId": pin.Catalog.PublicationSetID, "generation": pin.Generation, "version": pin.Version, "batchId": batch})
	if err != nil {
		t.Fatal(err)
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(strings.Repeat("56", 32)))
	mac.Write([]byte("ouf-csv-profile-binding-v1." + encoded))
	return encoded + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestGatewayCSVProfileWire(t *testing.T) {
	for _, setting := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistV3Setting} {
		t.Setenv(setting, "true")
	}
	raw, err := os.ReadFile("../../testdata/csv-chat-v1.json")
	var fixture struct {
		Cases []struct {
			Variant, Route string
			Expected       json.RawMessage
		}
	}
	if err != nil || json.Unmarshal(raw, &fixture) != nil {
		t.Fatal("owner cases")
	}
	var body json.RawMessage
	var pin analysis.CSVPin
	for _, v := range fixture.Cases {
		if v.Route == "PIN_CHAT" && v.Variant == "mixed" {
			body = v.Expected
		}
	}
	if json.Unmarshal(body, &pin) != nil {
		t.Fatal("missing pin")
	}
	const batch = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const header = "X-OUF-CSV-Profile-Binding"
	model := uuid.NewString()
	query := fmt.Sprintf("profileId=%s&profileVersion=%d&practiceRef=%s&batchId=%s&analysisId=%s&expectedRevision=1", pin.Unit.ProfileID, pin.Unit.Version, pin.PracticeRef, batch, model)
	read := privateRead(orchestration.RowPin)
	read.Identity.TenantID = pin.Tenant
	read.Arguments, _ = json.Marshal(map[string]any{"profileId": pin.Unit.ProfileID, "profileVersion": pin.Unit.Version, "practiceRef": pin.PracticeRef, "batchId": batch, "analysisId": model, "expectedRevision": 1})
	args := json.RawMessage(fmt.Sprintf(`{"contract":"ouf.semantic.published-batch.v2","publicationSetId":%q,"rowClassRef":"urn:test:row","maxDepth":3,"limitPerIntent":5,"intents":[{"intentId":%q,"intent":"Titolo","preferredLanguages":["it"],"requestedArtifactType":"PROPERTY","summary":{"dataType":"STRING"}}]}`, pin.Catalog.PublicationSetID, batch))
	direct := orchestration.GatewayRequest{Owner: "semantic", CapabilityID: "ouf.semantic.search.batch", GatewayBindingRef: "capability://ouf.semantic.search.batch", OperationClass: "READ", Identity: read.Identity, Arguments: args, RequestHash: fmt.Sprintf("%x", sha256.Sum256(args)), IdempotencyKey: uuid.NewString(), AttemptID: uuid.NewString(), CorrelationID: uuid.NewString(), MaxResultBytes: 262144}
	mandate := analysis.BatchMandateDispatch{Operation: analysis.BatchTool, AnalysisID: batch, Arguments: args, AttemptID: direct.AttemptID, CorrelationID: direct.CorrelationID, BatchMandateKey: analysis.BatchMandateKey{Ref: uuid.NewString(), Generation: 1, Binding: "test"}}
	for _, mode := range []string{"direct", "private-pin", "mandate"} {
		read.CodelistExchange = mode != "private-pin"
		for _, tc := range []struct {
			name   string
			status int
		}{
			{"valid", 200}, {"legacy", 200}, {"required", 503}, {"expired", 503}, {"expired in flight", 503}, {"other practice", 403}, {"duplicate", 403}, {"too long", 403},
			{"v1", 200}, {"full", 200},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				direct, mandate := direct, mandate
				args := args
				switch tc.name {
				case "v1":
					args = json.RawMessage(`{"contract":"ouf.semantic.published-batch.v1"}`)
				case "full":
					args = json.RawMessage(`{"contract":"ouf.semantic.published-batch.v2","rowCount":1}`)
				}
				direct.Arguments, mandate.Arguments = args, args
				direct.RequestHash = fmt.Sprintf("%x", sha256.Sum256(args))
				ctx := analysis.WithCSVProfile(t.Context(), pin, batch)
				now := time.Now().Unix()
				expected := issueProfile(t, pin, batch, now, now+30)
				proof := expected
				switch tc.name {
				case "legacy", "required":
					proof = ""
				case "expired":
					proof = issueProfile(t, pin, batch, now-30, now)
				case "too long":
					proof = issueProfile(t, pin, batch, now, now+31)
				case "other practice":
					other := pin
					other.PracticeRef = uuid.NewString()
					proof = issueProfile(t, other, batch, now, now+30)
				}
				calls := ""
				transport := csvTransport(func(r *http.Request) (*http.Response, error) {
					h := r.Header
					res := &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}"))}
					if r.Method == "GET" {
						calls += "P"
						if r.URL.Path != "/api/internal/v2/onboarding/row-model/pin" || r.URL.RawQuery != query || r.Body != nil || h.Get("Content-Type") != "" || h.Get("Idempotency-Key") != "" || h.Get("X-Tool-Attempt-ID") != "" || h.Get("X-OUF-Delegation") != "proof" || h.Get(header) != "" || h.Get("Authorization") != "Bearer fixture" {
							t.Fatal("pin wire")
						}
						if proof != "" {
							res.Header.Set(header, proof)
						}
						if tc.name == "duplicate" {
							res.Header.Add(header, proof)
						}
						res.Body = io.NopCloser(bytes.NewReader(body))
						return res, nil
					}
					calls += "B"
					if tc.name == "v1" || tc.name == "full" {
						proof = "" // a pending credential must not be sent on these branches
					}
					wire, e := io.ReadAll(r.Body)
					var env map[string]json.RawMessage
					if e != nil || json.Unmarshal(wire, &env) != nil || r.Method != "POST" || h.Get("Content-Type") != "application/json" || env["verification"] != nil || len(wire) > 65536 {
						t.Fatal("outer envelope")
					}
					var got, practice string
					if mode != "mandate" {
						got, practice = h.Get(header), h.Get("X-OUF-CSV-Practice-Ref")
						want, _ := json.Marshal(direct)
						if r.URL.Path != "/internal/capabilities/v1/execute/semantic/consultation/search-batch" || !bytes.Equal(wire, want) || h.Get("X-OUF-Delegation") != "proof" || h.Get("Idempotency-Key") != direct.IdempotencyKey || h.Get("X-Tool-Attempt-ID") != direct.AttemptID || h.Get("X-Correlation-ID") != direct.CorrelationID || (proof != "" && h.Get("X-OUF-CSV-Profile-Hash") != pin.ProfileHash) {
							t.Fatal("direct wire")
						}
					} else {
						if r.URL.Path != batchMandatePath+"dispatch" || h.Get(header) != "" || h.Get("X-OUF-Delegation") != "" || !bytes.Equal(env["arguments"], args) || len(env) != 8 && len(env) != 10 {
							t.Fatal("mandate wire")
						}
						if proof != "" && (json.Unmarshal(env["profileBinding"], &got) != nil || json.Unmarshal(env["practiceRef"], &practice) != nil) {
							t.Fatal("mandate evidence")
						}
					}
					if got != proof || proof != "" && practice != pin.PracticeRef || proof == "" && (practice != "" || h.Get("X-OUF-CSV-Profile-Hash") != "" || env["profileBinding"] != nil || env["practiceRef"] != nil) {
						t.Fatal("detached selectors")
					}
					switch {
					case got == "" && (tc.name == "legacy" || tc.name == "v1" || tc.name == "full"):
					case got == "" || tc.name == "expired in flight":
						res.StatusCode = 503
						res.Header.Set("Retry-After", "5")
					case got != expected:
						res.StatusCode = 403
					}
					return res, nil
				})
				c, _ := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "fixture")
				c.Client.Transport = transport
				c.privateEndpoint = c.Endpoint
				c.csvTokens = map[string]*ClientCredentialsTokenSource{csvReadScope: {client: c.Client, token: "fixture", clock: time.Now, expiresAt: time.Now().Add(time.Hour)}}
				result, err := c.Execute(ctx, read, time.Second)
				if err != nil || !bytes.Equal(result.Body, body) || proof != "" && strings.Contains(fmt.Sprint(result, ctx), proof) {
					t.Fatal("pin or disclosure")
				}
				if mode != "mandate" {
					result, err = c.Execute(ctx, direct, time.Second)
				} else {
					m := BatchMandateClient{client: c.Client, endpoint: "https://gateway.invalid" + batchMandatePath}
					result, _, err = m.Dispatch(ctx, mandate, 262144)
				}
				want := "PB"
				if tc.name == "expired" || tc.name == "too long" || tc.name == "duplicate" {
					want = "P"
				}
				if err != nil || result.Status != tc.status || calls != want || tc.status == 503 && result.RetryAfter != "5" {
					t.Fatal("dispatch", calls, result.Status, err)
				}
				if token, _, _, _ := analysis.TakeCSVProfile(ctx, args, batch); token != "" {
					t.Fatal("reusable proof")
				}
			})
		}
	}
}

func TestGatewayCSVBatchDiagnosticWire(t *testing.T) {
	t.Setenv(manifest.CodelistV3Setting, "true")
	const diagnostic = `{"code":"SEM_BATCH_RESPONSE_INVALID","reason":"Risultati non conformi agli intenti, ai lettori o ai dettagli richiesti."}`
	c, _ := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "fixture")
	for _, tc := range []struct {
		body  string
		valid bool
	}{
		{diagnostic, true},
		{`{"code":"SEM_BATCH_RESPONSE_INVALID"}`, true},
		{`{"code":"SEM_BATCH_RESPONSE_INVALID","reason":"untrusted"}`, false},
		{diagnostic[:len(diagnostic)-1], false},
	} {
		c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 502, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})
		r, err := c.Execute(t.Context(), orchestration.GatewayRequest{Owner: "semantic", CapabilityID: "ouf.semantic.search.batch", OperationClass: "READ", Arguments: json.RawMessage(`{}`)}, time.Second)
		if err != nil || r.Problem == nil || (r.Problem.Code == orchestration.ColumnAnswerInvalid) != tc.valid {
			t.Error("batch diagnostic", err, r.Status)
		}
	}
}

func TestBatchSafeFailureWire(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		// Semantic d98fedc8 PublishedBatchApi:165.
		{403, "SEM_READ_RECEIPT_OR_POLICY_DENIED"},
		{422, "SEM_BATCH_RESULT_TOO_LARGE"}, {409, "SEM_BATCH_REQUEST_FAILED"}, {422, "SEM_BATCH_REQUEST_FAILED"}, {503, "SEM_BATCH_REQUEST_FAILED"}} {
		c, _ := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "fixture")
		c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(`{"code":"` + tc.code + `","reason":"PRIVATE"}`))}, nil
		})
		out, err := c.Execute(t.Context(), orchestration.GatewayRequest{Owner: "semantic", CapabilityID: "ouf.semantic.search.batch", OperationClass: "READ", Arguments: json.RawMessage(`{}`)}, time.Second)
		if err != nil || out.Problem == nil || out.Problem.Code != tc.code || len(out.Body) != 0 {
			t.Error(tc, err, out.Problem, len(out.Body))
		}
	}
}

func TestBatchMandateOwnerDeadlines(t *testing.T) {
	for _, tc := range []struct {
		operation        string
		parent, expected time.Duration
	}{
		{analysis.BatchTool, time.Minute, 20 * time.Second},
		{analysis.TableRowClasses, time.Minute, 20 * time.Second},
		{"semantic.discovery.request", time.Minute, 20 * time.Second},
		{"semantic.discovery.status", time.Minute, 20 * time.Second},
		{"semantic.discovery.candidates", time.Minute, 20 * time.Second},
		{analysis.TableAssess, time.Minute, 55 * time.Second},
		{analysis.BatchTool, 7 * time.Second, 7 * time.Second},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), tc.parent)
		client := sharedClient()
		client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
			until, ok := r.Context().Deadline()
			if left := time.Until(until); !ok || left > tc.expected || left < tc.expected-time.Second {
				t.Errorf("%s: remaining %s want %s", tc.operation, left, tc.expected)
			}
			return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {"2678400"}}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})
		c := BatchMandateClient{endpoint: "https://fixture.invalid/", client: client}
		res, _, err := c.Dispatch(ctx, analysis.BatchMandateDispatch{Operation: tc.operation, Arguments: json.RawMessage(`{}`)}, 100)
		cancel()
		if err != nil || res.Status != 503 || res.RetryAfter != "2678400" {
			t.Fatal(tc.operation, err, res)
		}
	}
}

func TestBatchAssessmentTimeout(t *testing.T) {
	client := sharedClient()
	if client.Transport.(*http.Transport).ResponseHeaderTimeout < 55*time.Second {
		t.Fatal("short header deadline")
	}
	client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) < 54*time.Second || time.Until(deadline) > 55*time.Second {
			t.Fatal("assessment timeout", time.Until(deadline))
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	c := BatchMandateClient{endpoint: "https://fixture.invalid/", client: client}
	if _, _, err := c.Dispatch(t.Context(), analysis.BatchMandateDispatch{Operation: analysis.TableAssess, TableContext: json.RawMessage(`{}`)}, 100); err != nil {
		t.Fatal(err)
	}
}
