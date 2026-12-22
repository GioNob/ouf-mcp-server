package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// No request reached the owner. An explicit decision or a permanent
// transport error must never be treated as an unreadable IAM response.
func authorizationWait(err error) (OwnerObservation, bool) {
	var syntax *json.SyntaxError
	var mismatch *json.UnmarshalTypeError
	var timeout net.Error
	var unavailable *AuthorityUnavailable
	var delay string
	switch {
	case errors.As(err, &unavailable):
		delay = unavailable.RetryAfter
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF), errors.As(err, &syntax), errors.As(err, &mismatch), errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
	default:
		return OwnerObservation{}, false
	}
	reply := exchangeResponse(GatewayResponse{CredentialWait: true, Status: 503, RetryAfter: delay})
	return ObserveOwner(reply, nil, time.Now()), true
}

type AuthorityUnavailable struct{ RetryAfter string }

func (*AuthorityUnavailable) Error() string { return "ANALYSIS_AUTHORITY_UNAVAILABLE" }

// Store only the schema-checked aggregate, with the fixed owner response.
// The workflow rechecks field, revision and coverage before displaying it.
func aggregateReceipt(raw, args []byte) []byte {
	if len(raw) == 0 || len(raw) > 65536 || !strictjson.Valid(raw) {
		return nil
	}
	var body struct {
		Code              string
		Next              map[string]any
		CodelistSummaries []map[string]any
	}
	if json.Unmarshal(raw, &body) != nil || body.Code != "CODELIST_ABSTAIN" || len(body.CodelistSummaries) != 1 {
		return nil
	}
	next, _ := json.Marshal(body.Next)
	if string(next) != `{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."}` {
		return nil
	}
	summary := body.CodelistSummaries[0]
	schema, err := manifest.CodelistSummarySchema()
	if err != nil || schema.Validate(summary) != nil {
		return nil
	}
	var intent struct {
		Basis struct {
			Plan struct {
				Leaves []struct {
					Field    string
					Codelist struct{ Contract string }
				}
			}
		}
		CodelistProposals []struct{ Field string }
	}
	if json.Unmarshal(args, &intent) != nil {
		return nil
	}
	known := false
	for _, l := range intent.Basis.Plan.Leaves {
		if l.Codelist.Contract == "ouf.codelist.proposal.v1" && l.Field == summary["field"] {
			known = true
		}
	}
	for _, p := range intent.CodelistProposals {
		if p.Field == summary["field"] {
			known = true
		}
	}
	if !known {
		return nil
	}
	safe, _ := json.Marshal(map[string]any{"code": body.Code, "next": body.Next, "codelistSummaries": body.CodelistSummaries})
	var original map[string]any
	if json.Unmarshal(raw, &original) != nil || len(original) != 3 || original["code"] == nil || original["next"] == nil || original["codelistSummaries"] == nil || len(safe) > 65536 {
		return nil
	}
	return safe
}
