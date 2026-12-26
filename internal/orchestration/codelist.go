package orchestration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// ExchangeTransient is the private exchange profile, shared by HTTP,
// admission, historical observations and mandated Semantic dispatches.
// It classifies availability only. DecideAttempt still owns delivery,
// reconciliation, leases and finite retry budgets.
func ExchangeTransient(status int, err error) bool {
	if errors.Is(err, ErrTransportPermanent) || errors.Is(err, context.Canceled) || errors.Is(err, ErrServiceCredential) {
		return false
	}
	if status != 0 {
		return status == http.StatusRequestTimeout || status == http.StatusTooEarly || status == http.StatusTooManyRequests || status >= 500 && status < 600
	}
	var unavailable *AuthorityUnavailable
	return errors.Is(err, ErrPolicyUnavailable) || errors.As(err, &unavailable) || errors.Is(err, ErrIdempotencyOutcomeUnknown) || TransientTransport(err)
}

var ErrPolicyUnavailable = errors.New("authorization policy bundle unavailable")

func pendingRowProblem() *Problem {
	return &Problem{Status: http.StatusServiceUnavailable, Code: "SOURCE_UNAVAILABLE"}
}
func pendingRowReceipt(args, body []byte) bool {
	var q struct{ RequestHash string }
	var r map[string]string
	return json.Unmarshal(args, &q) == nil && q.RequestHash != "" && json.Unmarshal(body, &r) == nil && len(r) == 2 && r["requestHash"] == q.RequestHash && r["status"] == "PENDING"
}

// D-155 is scoped to the negotiated exchange. Leave explicit denials
// intact. Malformed success on a command is ambiguous and must enter
// the same receipt reconciliation as a lost response.
func vocabularyAvailability(r GatewayResponse) GatewayResponse {
	status := r.Status
	if r.Problem != nil {
		if status == 0 {
			status = r.Problem.Status
		}
		code := r.Problem.Code
		if SafeDenialReason(code, "") != "" || code == "REVOKED" || code == "MANDATE_REVOKED" || code == "MANDATE_EXPIRED" {
			return r
		}
	}
	if status == 401 || status == 403 || status == 404 || status == 200 && !json.Valid(r.Body) {
		r.Status = 503
		r.Body = nil
	}
	return r
}

// presentationRefusal keeps what a refused CSV proposal says about itself.
// The exchange answers 422 for an abstention of the vocabularies and for every
// other refusal of the content. Only the code is read, from a closed list, the
// link when no row can enter and the counts of a question about the keys. The
// rest of the body is owner text. Without a
// known code there is no abstention to show either, so the owner's receipt
// decides.
func presentationRefusal(in Invocation, r GatewayResponse) GatewayResponse {
	if r.Status != 422 || in.RowOperation != RowPropose || in.CapabilityID != "ouf.managed-source.onboarding.review.prepare" {
		return r
	}
	var body struct{ Code string }
	if strictjson.Valid(r.Body) && json.Unmarshal(r.Body, &body) == nil && body.Code == "CODELIST_ABSTAIN" {
		return r
	}
	if CSVRejection(RowPropose, 422, body.Code) == nil {
		body.Code = ""
	}
	r.Body, r.Problem = RefusalCard(RowPropose, 422, body.Code, r.Body), &Problem{Status: 422, Code: body.Code}
	return r
}

// RefusalCard rewrites the two refusals that the person has to read. A file
// without a usable row keeps the link to the reasons, a question about the
// keys keeps its counts. Any other text of the owner is dropped, and every
// other refusal keeps no body. The reader still checks the link and the names.
func RefusalCard(op RowOperation, status int, code string, body []byte) []byte {
	refusal := CSVRejection(op, status, code)
	if op != RowPropose || status != 422 || refusal == nil || !strictjson.Valid(body) {
		return nil
	}
	var card struct {
		Code      string     `json:"code"`
		ReviewURL string     `json:"reviewUrl,omitempty"`
		KeyReturn *KeyReturn `json:"keyReturn,omitempty"`
	}
	if refusal == ErrAllRowsQuarantined {
		if json.Unmarshal(body, &card) != nil || card.ReviewURL == "" {
			return nil
		}
		card.KeyReturn = nil
	} else if card.KeyReturn = readKeyReturn(code, body); card.KeyReturn == nil {
		return nil
	}
	card.Code = code
	// Keep the link as written: escaping it could pass the size limit.
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if enc.Encode(card) != nil {
		return nil
	}
	return bytes.TrimSpace(out.Bytes())
}

// UsableDelay drops a Retry-After that says nothing: the local pause applies.
func UsableDelay(delay string) string {
	if seconds, err := strconv.ParseUint(delay, 10, 63); err != nil || seconds == 0 || seconds > uint64((1<<63-1)/1000000000) {
		if _, dateErr := http.ParseTime(delay); dateErr != nil {
			return ""
		}
	}
	return delay
}

// D-174 normalizes only the private exchange. Owner prose and body clocks
// cannot turn a temporary outage into a permanent rejection.
func exchangeResponse(r GatewayResponse) GatewayResponse {
	if r.Status == 0 && r.Problem != nil {
		r.Status = r.Problem.Status
	}
	if ExchangeTransient(r.Status, nil) {
		delay := r.RetryAfter
		if delay == "" && r.Problem != nil {
			delay = r.Problem.RetryAfter
		}
		delay = UsableDelay(delay)
		r.Body = nil
		code := "SOURCE_UNAVAILABLE"
		if r.CredentialWait {
			code = "ANALYSIS_AUTHORITY_UNAVAILABLE"
		}
		r.Problem = &Problem{exchange: true, Status: r.Status, Code: code, RetryAfter: delay}
		r.RetryAfter = delay
	} else if r.Status == 422 {
		r.Problem = &Problem{Status: 422, Code: "CODELIST_ABSTAIN"}
	} else if r.Status >= 200 && r.Status < 300 && r.Status != 200 {
		r.Body = nil
		r.Problem = &Problem{Status: 400, Code: "CSV_REQUEST_SHAPE_REJECTED"}
		r.Status = 400
	}
	return r
}
