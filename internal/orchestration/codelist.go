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
	if strictjson.Valid(r.Body) && json.Unmarshal(r.Body, &body) == nil && (body.Code == "CODELIST_ABSTAIN" || body.Code == CodelistInvalid && r.Problem != nil && r.Problem.Code == CodelistInvalid) {
		return r
	}
	if CSVRejection(RowPropose, 422, body.Code) == nil {
		body.Code = ""
	}
	r.Body, r.Problem = RefusalCard(RowPropose, 422, body.Code, r.Body), &Problem{Status: 422, Code: body.Code}
	return r
}

type refusalCard struct {
	*CSVContinuation
	RowOutcome *RowDecision `json:"rowOutcome,omitempty"`
	Code       string       `json:"code"`
	ReviewURL  string       `json:"reviewUrl,omitempty"`
	KeyReturn  *KeyReturn   `json:"keyReturn,omitempty"`
}

// Only the structured v1 questions are authoritative. Never decode a
// gateway-provided keyReturn as a card issued by MCP.
func RefusalCard(op RowOperation, status int, code string, body []byte) []byte {
	if op != RowPropose || status != 422 || CSVRejection(op, status, code) == nil || !strictjson.Valid(body) {
		return nil
	}
	var reply struct {
		ReviewURL  string
		RowOutcome json.RawMessage
		Code       string
		Next       struct{ Actor, Action, ReasonCode string }
	}
	continuation, valid := ReadCSVContinuation(body)
	if !valid {
		return nil
	}
	card := refusalCard{CSVContinuation: continuation, Code: code}
	if continuation == nil {
		card.KeyReturn = readKeyReturn(code, body)
	}
	if json.Unmarshal(body, &reply) == nil && reply.Code == code && reply.Next.Action == "BLOCKED" && reply.Next.ReasonCode == code && reply.RowOutcome != nil && card.KeyReturn == nil {
		if continuation != nil {
			reply.RowOutcome = CSVOutcomeFields("rowOutcome", reply.RowOutcome)
		}
		card.RowOutcome = PublicRows(reply.RowOutcome, 512)
		if card.RowOutcome == nil {
			return nil
		}
		if code == "CSV_ALL_ROWS_QUARANTINED" && (reply.Next.Actor == "HUMAN" || reply.Next.Actor == "HUMAN_THS") && card.RowOutcome.Status == "ALL" {
			card.ReviewURL = reply.ReviewURL
		}
		return encodeCard(card)
	}
	if code == IdenticalRows && card.KeyReturn == nil {
		card.KeyReturn = &KeyReturn{Page: true}
	}
	if code == "CSV_ALL_ROWS_QUARANTINED" || code == IdenticalRows || card.KeyReturn != nil && card.KeyReturn.Page {
		if json.Unmarshal(body, &reply) == nil {
			card.ReviewURL = reply.ReviewURL
		}
	}
	if card.CSVContinuation == nil && card.RowOutcome == nil && card.KeyReturn == nil && card.ReviewURL == "" {
		return nil
	}
	return encodeCard(card)
}

func encodeCard(card refusalCard) []byte {
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if enc.Encode(card) != nil || out.Len() > 65537 {
		return nil
	}
	return bytes.TrimSpace(out.Bytes())
}

// The attempt and its filtered card commit together. The original owner
// response, including any extra fields, never enters the replay ledger.
func savedRefusal(code string, body, args []byte) []byte {
	var card refusalCard
	if len(body) == 0 || json.Unmarshal(body, &card) != nil || card.Code != code || CSVRejection(RowPropose, 422, code) == nil {
		return nil
	}
	if card.ReviewURL != "" {
		var req struct{ PracticeRef string }
		if json.Unmarshal(args, &req) != nil || !CSVReasonsLink(req.PracticeRef, card.ReviewURL) {
			card.ReviewURL = ""
		}
	}
	if card.CSVContinuation == nil && card.RowOutcome == nil && card.KeyReturn == nil && card.ReviewURL == "" {
		return nil
	}
	return encodeCard(card)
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

const CodelistInvalid = "CODELIST_RESPONSE_INVALID"
const CSVVersionInvalid = "CSV_VERSION_RESPONSE_INVALID"

// Only the Gateway's closed rejection carries an ordinal. Never retain owner prose.
func invalidDocument(r GatewayResponse, code string) bool {
	if !ExchangeTransient(r.Status, nil) || r.CredentialWait || !strictjson.Valid(r.Body) {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(r.Body, &fields) != nil || string(fields["code"]) != strconv.Quote(code) {
		return false
	}
	if code == CSVVersionInvalid {
		return len(fields) == 2 && string(fields["status"]) == "\"REJECTED\""
	}
	// The exchange can add one of three fixed diagnostics. Do not let
	// arbitrary upstream prose turn a temporary failure into a refusal.
	if reason, ok := fields["reason"]; ok {
		var message string
		if json.Unmarshal(reason, &message) != nil {
			return false
		}
		switch message {
		case "Profilo o decisioni sulle colonne incoerenti.", "Sorgente o prove dei lettori incoerenti.", "Riepilogo della pratica non conforme.":
			delete(fields, "reason")
		default:
			return false
		}
	}
	var ordinal *int
	return len(fields) == 1 || len(fields) == 2 && json.Unmarshal(fields["summaryOrdinal"], &ordinal) == nil && ordinal != nil && *ordinal >= 0
}

// D-174 normalizes only the private exchange. Owner prose and body clocks
// cannot turn a temporary outage into a permanent rejection.
func exchangeResponse(r GatewayResponse) GatewayResponse {
	if r.Status == 0 && r.Problem != nil {
		r.Status = r.Problem.Status
	}
	if invalidDocument(r, CodelistInvalid) {
		return GatewayResponse{Status: 422, Body: r.Body, BackendRequestID: r.BackendRequestID, Problem: &Problem{Status: 422, Code: CodelistInvalid}}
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
