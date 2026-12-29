package analysis

import (
	"context"
	"encoding/json"
	"net/url"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Bind proposals to the paged schema before pinning the first PROJECT.
// Keep only the proposal and column count, never the owner's column payload.
func (c Coordinator) pinAPIProposals(ctx context.Context, i orchestration.Identity, sum string, p Profile, proposals []json.RawMessage, out *RowProgress) error {
	fields := map[string]bool{}
	var pin Profile
	for offset := 0; offset == 0 || offset < pin.ColumnCount; {
		raw, err := c.readOwnedProfilePage(ctx, i, sum, "", p.ProfileID, p.unitProfileRef(), offset, 128)
		if err != nil {
			return err
		}
		page, cols, err := verifiedProfilePage(raw, "", p.ProfileID, p.unitProfileRef(), pin, offset, 128, true)
		if err != nil || !matchesBatchProfile(page, p) || page.ColumnCount > 1024 {
			return ErrProfile
		}
		for _, col := range cols {
			if col.Name == "" || fields[col.Name] {
				return ErrProfile
			}
			fields[col.Name] = true
		}
		pin = page
		offset += len(cols)
	}
	if apiFields(proposals, fields) == nil {
		return ErrCSVVocabulary
	}
	out.CodelistProposals, out.SchemaColumns = proposals, pin.ColumnCount
	return nil
}

func automaticProposal(contract any) bool {
	return contract == codelistv2.Proposal || manifest.CodelistV3Enabled() && contract == codelistv2.ProposalV3
}

func apiV3(proposals []json.RawMessage) bool {
	return len(proposals) > 0 && previewObject(proposals[0])["contract"] == codelistv2.ProposalV3
}

func apiV2(proposals []json.RawMessage) bool {
	return len(proposals) > 0 && automaticProposal(previewObject(proposals[0])["contract"])
}

func apiFields(proposals []json.RawMessage, fields map[string]bool) map[string]bool {
	known := map[string]bool{}
	v2 := apiV2(proposals)
	for _, raw := range proposals {
		if v2 {
			doc, deps, ok := codelistv2.ReadProposal(raw)
			if !manifest.CodelistV2Enabled() || !ok || doc.Contract != previewObject(proposals[0])["contract"] || known[doc.Field] || fields != nil && !fields[doc.Field] {
				return nil
			}
			for _, dep := range deps {
				if fields != nil && !fields[dep] {
					return nil
				}
			}
			known[doc.Field] = true
			continue
		}
		var p hypothesis
		if !validProposal(raw) || json.Unmarshal(raw, &p) != nil || known[p.Field] || fields != nil && !fields[p.Field] || p.Node == "dataset" {
			return nil
		}
		needed := map[string]bool{}
		for _, name := range []string{p.Match.DescriptionField, p.Validity.Field} {
			if name != "" {
				needed[name] = true
			}
		}
		if len(needed) != len(p.DependsOn) {
			return nil
		}
		for _, dep := range p.DependsOn {
			if !needed[dep] || dep == p.Field || fields != nil && !fields[dep] {
				return nil
			}
		}
		known[p.Field] = true
	}
	return known
}

func (p *RowProgress) readSummaries(body []byte, reply rowReadReply) error {
	var wire struct {
		BasisHash, ReadingHash string
		Revision               int64
		CodelistSummaries      []json.RawMessage
	}
	keys := []string{"analysisId", "version", "basisHash", "readingHash", "revision", "codelistSummaries", "verifiedCatalog", "evidenceVerified", "state", "next"}
	station := reply.State
	next := previewObject(reply.Next)
	var expected csvObject
	switch reply.State {
	case "ATTESA_LOTTO":
		keys = append(keys, "verifiedReceiptRef")
		expected = csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": station, "userMessage": "Piano confermato. Le verifiche differite richiedono il primo lotto autorizzato."}
		if reply.VerifiedReceiptRef == "" || len(reply.VerifiedReceiptRef) > 4096 {
			return ErrProfile
		}
	case "VERIFICATO_SU_SCHEMA":
		keys = append(keys, "reviewUrl", "reviewExpiresAt")
		station = "THS"
		expiry, _ := previewObject(body)["reviewExpiresAt"].(string)
		if len(expiry) == 0 || expiry[len(expiry)-1] != 'Z' || len(reply.ReviewURL) > 4096 || !CanonicalUUID(p.PracticeRef) {
			return ErrProfile
		}
		expected = csvObject{"contract": "ouf.next-step.v1", "action": "WAIT_FOR_HUMAN", "reasonCode": "ROW_REVIEW", "userMessage": "Esamina il piano nella THS.",
			"human":    csvObject{"decisionKind": "APPROVE_OR_REJECT", "reviewUrl": reply.ReviewURL, "expiresAt": expiry},
			"deadline": expiry, "tool": "ouf.wait", "arguments": csvObject{"view": "OPEN", "practiceRef": p.PracticeRef}}
		u, err := url.Parse(reply.ReviewURL)
		if err != nil || !AtReviewOrigin(p.ReviewOrigin, reply.ReviewURL) || u.Fragment != "" || !time.Now().Before(reply.ReviewExpiresAt) {
			return ErrProfile
		}
	default:
		return ErrProfile
	}
	fields, ok := closedFields(body, keys...)
	if !ok || !ValidEvidenceJSON(body) || Digest(next) != Digest(expected) || reply.Version < 1 || reply.Version >= 1<<53 || reply.Version < p.OwnerVersion || !reply.EvidenceVerified || reply.VerifiedCatalog.Hash != p.CatalogHash || !CanonicalUUID(reply.VerifiedCatalog.PublicationSetID) || reply.VerifiedCatalog.Version == "" || json.Unmarshal(body, &wire) != nil || wire.Revision < 1 || wire.Revision >= 1<<53 || !unitHash.MatchString(wire.BasisHash) || !unitHash.MatchString(wire.ReadingHash) {
		return ErrProfile
	}
	if _, ok := closedFields(fields["verifiedCatalog"], "hash", "version", "publicationSetId"); !ok {
		return ErrProfile
	}
	known := apiFields(p.CodelistProposals, nil)
	summaries, blocked, err := decodeSummaries(wire.CodelistSummaries, known, apiV2(p.CodelistProposals), apiV3(p.CodelistProposals))
	if err != nil || blocked {
		return ErrProfile
	}
	current := RowReceipt{wire.Revision, station, wire.BasisHash, wire.ReadingHash}
	if old := p.Current; old.Revision != 0 {
		if p.CodelistCatalog == nil || *p.CodelistCatalog != reply.VerifiedCatalog || old.Revision != current.Revision || old.BasisHash != current.BasisHash || old.ReadingHash != current.ReadingHash || old.Station != station && (old.Station != "THS" || reply.Version <= p.OwnerVersion) || !sameSummaries(p.CodelistSummaries, summaries) || p.ReceiptRef != "" && p.ReceiptRef != reply.VerifiedReceiptRef {
			return ErrConflict
		}
	} else {
		catalog := reply.VerifiedCatalog
		p.CodelistCatalog = &catalog
		p.Initial = current
	}
	p.Current, p.OwnerVersion, p.Status = current, reply.Version, reply.State
	p.ColumnCount, p.PlanHash, p.CodelistSummaries = p.SchemaColumns, wire.ReadingHash, summaries
	p.ReviewURL, p.ReviewExpires, p.ReceiptRef = reply.ReviewURL, reply.ReviewExpiresAt, reply.VerifiedReceiptRef
	return nil
}

func sameSummaries(a, b []CodelistSummary) bool {
	if len(a) != len(b) {
		return false
	}
	byField := map[string]CodelistSummary{}
	for _, s := range a {
		byField[s.Field] = s
	}
	for _, s := range b {
		if s != byField[s.Field] {
			return false
		}
	}
	return true
}

func decodeSummaries(raw []json.RawMessage, known map[string]bool, v2 ...bool) ([]CodelistSummary, bool, error) {
	if len(raw) == 0 || len(raw) != len(known) {
		return nil, false, ErrProfile
	}
	out := make([]CodelistSummary, 0, len(raw))
	blocked := false
	for _, item := range raw {
		s, err := parseSummary(item, known)
		if err != nil || !s.matchesProfile(v2) {
			return nil, false, ErrProfile
		}
		delete(known, s.Field)
		out = append(out, s)
		blocked = blocked || s.Status != "VERIFIED" && s.Status != "VERIFIED_PARTIAL"
	}
	return out, blocked, nil
}

type CodelistAbstention struct{ Summary CodelistSummary }

func (*CodelistAbstention) Error() string { return "CODELIST_ABSTAIN" }

func abstention(raw []byte, known map[string]bool, v2 ...bool) (*CodelistAbstention, error) {
	if p, ok := codelistv2.PublicAbstention(raw); ok {
		data, _ := json.Marshal(p)
		s, e := parseSummary(data, known)
		if e != nil || !s.matchesProfile(v2) {
			return nil, ErrProfile
		}
		return &CodelistAbstention{s}, nil
	}
	fields, ok := closedFields(raw, "code", "next", "codelistSummaries")
	var wire struct {
		Code              string
		CodelistSummaries []json.RawMessage
	}
	if !ok || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &wire) != nil || wire.Code != "CODELIST_ABSTAIN" || len(wire.CodelistSummaries) != 1 {
		return nil, ErrProfile
	}
	next := previewObject(fields["next"])
	expected := csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "reasonCode": "CODELIST_ABSTAIN", "alternatives": []any{}, "userMessage": "Rivedi la proposta e richiedi una nuova verifica."}
	if Digest(next) != Digest(expected) {
		return nil, ErrProfile
	}
	s, err := parseSummary(wire.CodelistSummaries[0], known)
	if err != nil || !s.matchesProfile(v2) || s.Status == "VERIFIED" || s.Status == "VERIFIED_PARTIAL" {
		return nil, ErrProfile
	}
	return &CodelistAbstention{s}, nil
}

func (s CodelistSummary) matchesProfile(flags []bool) bool {
	return s.V2() == (len(flags) > 0 && flags[0]) && s.V3() == (len(flags) > 1 && flags[1])
}
