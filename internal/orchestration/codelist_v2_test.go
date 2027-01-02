package orchestration

import (
	"bytes"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCodelistV2Receipt336(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistV2Setting} {
		t.Setenv(key, "true")
	}
	body := []byte(`{"code":"CODELIST_ABSTAIN","next":{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."},"codelistSummaries":[{"contract":"ouf.codelist.summary.v2","field":"f","status":"ABSTAINED","reason":"INCOMPATIBLE","distinct":{"total":1,"matched":0,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"rows":{"total":1,"matched":0,"unmatched":1,"missing":0,"ambiguous":0,"conflicting":0,"outOfPeriod":0},"route":"PRIVATE","meaning":"PRIVATE","explanation":"PRIVATE"}]}`)
	args := []byte(`{"basis":{"plan":{"leaves":[{"field":"f","codelist":{"contract":"ouf.codelist.proposal.v2","field":"f"}}]}}}`)
	safe := aggregateReceipt(body, args)
	if len(safe) == 0 || bytes.Contains(safe, []byte("PRIVATE")) || !bytes.Equal(safe, aggregateReceipt(safe, args)) {
		t.Fatal("unsafe or unstable replay")
	}
	if !bytes.Equal(aggregateReceipt(append(bytes.Repeat([]byte(" "), 65536), body...), args), safe) {
		t.Error("short receipt cap applied to v2 wire")
	}
	if aggregateReceipt(body, bytes.ReplaceAll(args, []byte(".v2"), []byte(".v1"))) != nil {
		t.Fatal("mixed versions")
	}
	for _, bad := range [][]byte{
		bytes.ReplaceAll(body, []byte("ABSTAINED"), []byte("VERIFIED")),
		bytes.ReplaceAll(body, []byte(`"route"`), []byte(`"original":"PRIVATE","route"`)),
		bytes.ReplaceAll(body, []byte(`"field":"f"`), []byte(`"field":"x"`)),
	} {
		if aggregateReceipt(bad, args) != nil {
			t.Error("foreign receipt")
		}
	}
}

// Onboarding RowModelApi:447, Semantic PublishedBatchApi:165 and
// SemanticDiscoveryMcpApi:197, UDP CodelistDoubtsApi:63-67.
func TestExchangeOwnerDenial(t *testing.T) {
	for _, code := range []string{"ROW_DENIED", "ONB_REVIEW_AUTHORIZATION_DENIED", "SEM_READ_RECEIPT_OR_POLICY_DENIED", "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED", "UDP_AUTHORIZATION_DENIED", "UDP_READ_NOT_AUTHORIZED", "AUTHORIZATION_DENIED", "CURRENT_RIGHTS_DENIED", "OPERATION_DENIED", "GATEWAY_WORKLOAD_DENIED", "REVOCATION_DENIED", "MANDATE_REVOKED", "MANDATE_EXPIRED", "PRINCIPAL_INACTIVE"} {
		r := exchangeResponse(vocabularyAvailability(GatewayResponse{Status: 403, Problem: &Problem{Status: 403, Code: code}, RetryAfter: "20"}))
		d := DecideAttempt(AttemptEvent{Operation: Propose, Result: Result{Problem: r.Problem, Observation: ObserveOwner(r, nil, time.Now())}})
		if r.Status != 403 || r.Problem.Code != code || d.Action() != Stop || !d.Denied() {
			t.Errorf("%s became %v %v", code, r.Problem, d.Action())
		}
	}
}

func TestVersionedOwnerDenial(t *testing.T) {
	for _, body := range []string{"", `{}`, `{"code":"ROW_DENIED"}`} {
		r := CSVVersionResponse(GatewayResponse{Status: 403, Body: []byte(body), RetryAfter: "20"})
		if body == `{"code":"ROW_DENIED"}` {
			if r.Status != 403 || r.Problem.Code != "CSV_AUTHORITY" {
				t.Fatal(r)
			}
		} else if r.Status != 503 || r.Problem.Code != "SOURCE_UNAVAILABLE" || r.RetryAfter != "20" {
			t.Fatal("technical 403", r)
		}
	}
}

func TestCodelistV2Availability336(t *testing.T) {
	now := time.Now()
	for _, status := range []int{200, 401, 403, 404, 408, 425, 429, 500, 599} {
		res := exchangeResponse(vocabularyAvailability(GatewayResponse{Body: []byte("{"), Status: status, RetryAfter: "180"}))
		obs := ObserveOwner(res, nil, now)
		if res.Problem == nil || res.Body != nil || obs.Due.Before(now.Add(180*time.Second)) {
			t.Error(status, obs)
		}
	}
	for _, status := range []int{400, 409, 410, 422} {
		if vocabularyAvailability(GatewayResponse{Status: status}).Status != status {
			t.Error(status)
		}
	}
	if vocabularyAvailability(GatewayResponse{Status: 403, Problem: &Problem{Code: "EXPLICIT_DENY"}}).Status != 403 {
		t.Fatal("explicit denial")
	}
}
