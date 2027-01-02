package orchestration

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// No request reached the owner. An explicit decision or a permanent
// transport error must never be treated as an unreadable IAM response.
func authorizationWait(err error) (OwnerObservation, bool) {
	var syntax *json.SyntaxError
	var mismatch *json.UnmarshalTypeError

	var unavailable *AuthorityUnavailable
	var delay string
	switch {
	case errors.As(err, &unavailable):
		delay = unavailable.RetryAfter
	case ExchangeTransient(0, err), errors.As(err, &syntax), errors.As(err, &mismatch):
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
	if len(raw) == 0 || len(raw) > 2<<20 || len(raw) > 65536 && !manifest.CodelistV2Enabled() || !strictjson.Valid(raw) {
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
	public, reduced := codelistv2.PublicAbstention(raw)
	next, _ := json.Marshal(body.Next)
	if !reduced && string(next) != `{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."}` {
		return nil
	}
	summary := body.CodelistSummaries[0]
	proposal := "ouf.codelist.proposal.v1"
	v3 := manifest.CodelistV3Enabled() && summary["contract"] == codelistv2.ContractV3
	if reduced {
		if v3 {
			proposal = codelistv2.ProposalV3
		} else if public.Contract == codelistv2.Contract && manifest.CodelistV2Enabled() {
			proposal = codelistv2.Proposal
		} else if public.Contract != "ouf.codelist.summary.v1" {
			return nil
		}
	} else if v3 || summary["contract"] == codelistv2.Contract && manifest.CodelistV2Enabled() {
		var original struct{ CodelistSummaries []json.RawMessage }
		if json.Unmarshal(raw, &original) != nil || len(original.CodelistSummaries) != 1 {
			return nil
		}
		var clean []byte
		if v3 {
			s, ok := codelistv2.ParseV3(original.CodelistSummaries[0])
			if !ok || (s.Status != "ABSTAINED" && s.Status != "UNVERIFIED") {
				return nil
			}
			clean, _ = json.Marshal(s)
			proposal = codelistv2.ProposalV3
		} else {
			s, ok := codelistv2.Parse(original.CodelistSummaries[0])
			if !ok || (s.Status != "ABSTAINED" && s.Status != "UNVERIFIED") {
				return nil
			}
			clean, _ = json.Marshal(s)
			proposal = codelistv2.Proposal
		}
		body.CodelistSummaries[0] = nil
		if json.Unmarshal(clean, &body.CodelistSummaries[0]) != nil {
			return nil
		}
	} else {
		schema, err := manifest.CodelistSummarySchema()
		if len(raw) > 65536 || err != nil || schema.Validate(summary) != nil {
			return nil
		}
	}
	var intent struct {
		Basis struct {
			Plan struct {
				Leaves []struct {
					Field    string
					Codelist struct {
						Contract, SchemeIRI string
						Target              struct{ SchemeIRI string }
					}
				}
			}
		}
		CodelistProposals []struct{ Field, Contract string }
	}
	if json.Unmarshal(args, &intent) != nil {
		return nil
	}
	known := false
	for _, l := range intent.Basis.Plan.Leaves {
		if l.Codelist.Contract == proposal && l.Field == summary["field"] {
			if reduced && public.SchemeIRI != "" && public.SchemeIRI != l.Codelist.Target.SchemeIRI && public.SchemeIRI != l.Codelist.SchemeIRI {
				return nil
			}
			known = true
		}
	}
	for _, p := range intent.CodelistProposals {
		if p.Contract == proposal && p.Field == summary["field"] {
			known = true
		}
	}
	if !known {
		return nil
	}
	if reduced {
		c, valid := ReadCSVContinuation(raw)
		if !valid {
			return nil
		}
		card := map[string]any{}
		if c != nil {
			wire, _ := json.Marshal(c)
			if json.Unmarshal(wire, &card) != nil {
				return nil
			}
		}
		card["code"], card["workflowState"], card["reasonCode"], card["allowedActions"] = body.Code, "ERROR", "OWNER_ERROR", []string{"NONE"}
		card["codelistSummaries"] = []any{public}
		card["next"] = map[string]any{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "reasonCode": body.Code, "alternatives": []any{}, "userMessage": "Rivedi la proposta e richiedi una nuova verifica."}
		safe, _ := json.Marshal(card)
		return safe
	}
	safe, _ := json.Marshal(map[string]any{"code": body.Code, "next": body.Next, "codelistSummaries": body.CodelistSummaries})
	var original map[string]any
	if json.Unmarshal(raw, &original) != nil || len(original) != 3 || original["code"] == nil || original["next"] == nil || original["codelistSummaries"] == nil || len(safe) > 65536 {
		return nil
	}
	return safe
}
