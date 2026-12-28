package kernel

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

var mandateTestEpoch = analysis.Digest([]any{"fixture-bundle", int64(1)})

type mandateTestAuth struct {
	orchestration.AuthorizationPort
}

func (a mandateTestAuth) Authorize(ctx context.Context, in orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	decision, err := a.AuthorizationPort.Authorize(ctx, in)
	decision.BundleID, decision.BundleVersion = "fixture-bundle", 1
	return decision, err
}

func testMandateBinding(domain string, data any) string {
	raw, _ := json.Marshal(data)
	payload := base64.RawURLEncoding.EncodeToString(raw)
	signature := hmac.New(sha256.New, []byte("synthetic-fixture-key"))
	_, _ = signature.Write([]byte(domain + "." + payload))
	return payload + "." + base64.RawURLEncoding.EncodeToString(signature.Sum(nil))
}

type mandateTestIssuer struct{}

func (*mandateTestIssuer) Prepare(_ context.Context, proof string) (analysis.BatchMandateView, error) {
	binding, ok := analysis.DecodeBatchStartBinding(proof)
	if !ok || proof != testMandateBinding("start-proof", binding) {
		return analysis.BatchMandateView{}, orchestration.ErrUnauthorized
	}
	return analysis.BatchMandateView{Ref: binding.StartRef, Generation: 1, State: "PENDING",
		ExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(), StartBinding: testMandateBinding("start-binding", binding)}, nil
}

func (*mandateTestIssuer) Issue(_ context.Context, in analysis.BatchMandateIssue) (analysis.BatchMandateView, error) {
	binding, ok := analysis.DecodeBatchStartBinding(in.StartBinding)
	if !ok || in.StartBinding != testMandateBinding("start-binding", binding) ||
		in.StartProof != testMandateBinding("start-proof", binding) || in.CommandKey != binding.CommandKey || in.Ref != binding.StartRef ||
		in.PolicyEpoch != mandateTestEpoch {
		return analysis.BatchMandateView{}, orchestration.ErrUnauthorized
	}
	return testActiveMandate(in), nil
}

func testActiveMandate(in analysis.BatchMandateIssue) analysis.BatchMandateView {
	id := uuid.MustParse(in.Ref)
	id[15] ^= 1
	view := analysis.BatchMandateView{Ref: id.String(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: in.AnalysisID,
		ExpiresAtMs: time.Now().Add(24 * time.Hour).UnixMilli()}
	if binding, ok := analysis.DecodeBatchStartBinding(in.StartBinding); ok && binding.TableMandate {
		view.TableDiscoveryVersion = binding.TableDiscoveryVersion
	}
	view.MandateBinding = testMandateBinding("mandate", struct {
		analysis.BatchMandateView
		StartRef string `json:"startRef"`
	}{view, in.Ref})
	return view
}

func (*mandateTestIssuer) ReadStartReceipt(context.Context, analysis.BatchMandateIssue) (analysis.BatchMandateView, error) {
	return analysis.BatchMandateView{}, analysis.ErrUnavailable
}
func (*mandateTestIssuer) Read(context.Context, analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	return analysis.BatchMandateView{}, analysis.ErrUnavailable
}
func (*mandateTestIssuer) Expire(context.Context, analysis.BatchMandateKey, int) (analysis.BatchMandateView, error) {
	return analysis.BatchMandateView{}, analysis.ErrUnavailable
}
func (*mandateTestIssuer) Dispatch(context.Context, analysis.BatchMandateDispatch, int64) (orchestration.GatewayResponse, string, error) {
	return orchestration.GatewayResponse{}, "", analysis.ErrUnavailable
}

func mandateTestIngress(t *testing.T, issuer analysis.BatchMandateGateway, identity analysis.Scope, granted string, fileUnits ...bool) func(http.Handler) http.Handler {
	t.Helper()
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			var call struct {
				Params struct {
					Name      string
					Arguments json.RawMessage
				}
			}
			var b analysis.BatchStartBinding
			if json.Unmarshal(raw, &call) == nil && call.Params.Name == "source.analysis.plan" &&
				json.Unmarshal(call.Params.Arguments, &b) == nil && b.Mode == analysis.BatchMode {
				if !validFixtureStart(call.Params.Arguments, b, len(fileUnits) != 0 && fileUnits[0]) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if b.UnitProfileRef != nil {
					b.ProfileID, b.SchemaHash = b.UnitProfileRef.ProfileID, strings.TrimPrefix(b.UnitProfileRef.SchemaHash, "sha256:")
				}
				b.Installation, b.Workload, b.Issuer, b.Audience = "fixture", "mcp-workload", "issuer", "gateway"
				b.Client, b.Subject, b.Tenant = identity.Service, identity.Principal, identity.Tenant
				b.Scope = strings.Fields(granted)
				slices.Sort(b.Scope)
				b.StartRef = b.CommandKey
				if _, csv := issuer.(pathMandate); csv {
					b.TableMandate = true
					b.TableDiscoveryVersion = 1
				}
				r.Header.Set(analysis.BatchStartHeader, testMandateBinding("start-proof", b))
			}
			next.ServeHTTP(w, r.WithContext(analysis.WithBatchMandateGateway(r.Context(), issuer)))
		})
	}
}

// Model both the legacy Gateway start rules and the file unit forms.
// The file form is opt-in and still goes through signed binding and issue.
func validFixtureStart(raw json.RawMessage, b analysis.BatchStartBinding, fileUnits bool) bool {
	var args map[string]json.RawMessage
	if json.Unmarshal(raw, &args) != nil || !analysis.ValidBatchAttempt(b.CommandKey) {
		return false
	}
	exact := func(required, optional string) bool {
		fields := strings.Fields(required)
		for _, field := range fields {
			if args[field] == nil {
				return false
			}
		}
		fields = append(fields, strings.Fields(optional)...)
		for field := range args {
			if !slices.Contains(fields, field) {
				return false
			}
		}
		return true
	}
	legacy := analysis.CanonicalUUID(b.AssetID) && analysis.CanonicalUUID(b.ProfileID) && analysis.ValidBatchHash(b.SchemaHash)
	if args["unitProfileRef"] == nil {
		return legacy && exact("mode assetId profileId schemaHash commandKey", "")
	}
	ref := b.UnitProfileRef
	var unitFields map[string]json.RawMessage
	if ref == nil || !ref.Valid() || json.Unmarshal(args["unitProfileRef"], &unitFields) != nil ||
		len(unitFields) != 4 || unitFields["profileId"] == nil || unitFields["profileVersion"] == nil ||
		unitFields["unitRef"] == nil || unitFields["schemaHash"] == nil {
		return false
	}
	if ref.UnitRef == "collection:0" {
		if b.DiscoveryKind == analysis.SchemaDiscovery && b.DiscoveryVersion == 1 {
			return exact("mode unitProfileRef commandKey discoveryKind discoveryVersion", "")
		}
		return exact("mode unitProfileRef commandKey", "")
	}
	if args["tableDiscoveryVersion"] != nil {
		if !fileUnits || !analysis.FileBatchUnit(ref.UnitRef) || !analysis.CanonicalUUID(b.AssetID) || string(args["tableDiscoveryVersion"]) != "1" {
			return false
		}
		const required = "mode assetId commandKey unitProfileRef tableDiscoveryVersion"
		return exact(required, "descriptions") ||
			exact(required+" profileId schemaHash", "descriptions") &&
				b.ProfileID == ref.ProfileID && "sha256:"+b.SchemaHash == ref.SchemaHash
	}
	return fileUnits && analysis.FileBatchUnit(ref.UnitRef) && legacy && b.ProfileID == ref.ProfileID &&
		"sha256:"+b.SchemaHash == ref.SchemaHash &&
		exact("mode assetId profileId schemaHash commandKey unitProfileRef", "descriptions rowClass")
}
