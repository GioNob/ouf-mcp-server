package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func codelistPhase(state string) string {
	switch state {
	case "CODELIST_PROPOSED", "EVIDENCE_PENDING":
		return "VERIFYING"
	case "VERIFIED_PARTIAL":
		return "VERIFIED"
	}
	return state
}

const proposalContract = "ouf.codelist.proposal.v1"

func (f CSVField) proposed() bool {
	if len(f.Codelist) == 0 {
		return false
	}
	obj := previewObject(f.Codelist)
	return obj["contract"] == proposalContract || manifest.CodelistV2Enabled() && obj != nil && obj["contract"] == nil
}

func (c TableCodelist) Hypothesis() bool {
	return manifest.CodelistEnabled() && (c.Automatic && manifest.CodelistV2Enabled() && len(c.Schemes) > 0 && len(c.Proposal) == 0 || !c.Automatic && len(c.Proposal) > 0 && validProposal(c.Proposal)) &&
		c.ValueMap == nil && c.ValueMapRef == "" && c.Matched == nil && c.Unmatched == nil && c.Ambiguous == nil
}

// A hypothesis still needs the ordinary property choice and reason.
func (c TableCandidate) needsPropertyChoice() bool {
	return c.Group == nil && (c.Codelist == nil || c.Codelist.Hypothesis())
}

func validProposal(raw json.RawMessage) bool {
	schema, err := manifest.CodelistProposalSchema()
	var obj csvObject
	return err == nil && ValidEvidenceJSON(raw) && json.Unmarshal(raw, &obj) == nil && schema.Validate(obj) == nil
}

type hypothesis struct {
	Field, Node, PropertyIri, RangeIri, SchemeIri string
	DependsOn                                     []string
	Match                                         struct{ DescriptionField string }
	Validity                                      struct{ Field, Date, From, Until string }
}

func (b CSVBinding) proposalLeaf(item TableReviewItem, r CSVReading, binding TableAssessmentBinding, key, final bool, snapshotDate string) (csvObject, error) {
	f := r.Fields[item.Name]
	var p hypothesis
	proposal := f.Codelist
	if b.Pin.CodelistV2() {
		var err error
		proposal, p, err = b.vocabularyV2(item, r, snapshotDate)
		if err != nil {
			return nil, err
		}
	} else if !validProposal(f.Codelist) || json.Unmarshal(f.Codelist, &p) != nil {
		return nil, ErrCSVVocabulary
	}
	if !manifest.CodelistEnabled() ||
		p.Field != item.Name || key || item.Disposition.Kind == "EXCLUDE" || p.Node == "dataset" ||
		f.Node != "" && f.Node != p.Node || f.Reader != "" && f.Reader != "VALUE_MAP_V2" ||
		len(f.NativeList)+len(f.Transformations)+len(f.Constructor)+len(f.Target) > 0 ||
		len(f.DependsOn) > 0 && !slices.Equal(f.DependsOn, p.DependsOn) {
		return nil, ErrCSVVocabulary
	}
	c := item.Disposition.Preferred
	if c.requiresCodelist() || p.Node != "record" || c != nil && len(c.Path) > 1 {
		if !c.requiresCodelist() || !b.Pin.reduced() || !liveCSV(&b) || !item.Disposition.hasMeaning() ||
			c.SubjectRef != binding.RowClassRef || c.AssessmentBinding != binding ||
			c.Verdict != "FIT" || !b.validTerms(*c, item.Disposition.Publication) || len(c.Terms) != 2*len(c.Path) ||
			propertyNode(f.Node) != p.Node || !c.offers(item.Ordinal, p) {
			return nil, ErrCSVVocabulary
		}
		path, err := r.assessmentPath(item, c)
		if err != nil || !slices.Equal(path, c.Path) || (p.Node == "record") != (len(path) == 1) {
			return nil, ErrCSVVocabulary
		}
	}
	if !b.Pin.CodelistV2() && !p.validV1Dependencies() {
		return nil, ErrCSVVocabulary
	}
	if liveCSV(&b) && (c == nil || c.TermRef != p.PropertyIri || final && !b.completeTerms(*c)) {
		return nil, ErrTableAssessmentExpired
	}
	item.AccessLabel = "RESTRICTED"
	leaf, err := b.leafAccess(item, p.DependsOn)
	if err != nil {
		return nil, err
	}
	leaf["action"], leaf["reader"], leaf["verdict"] = "INCLUDE", "VALUE_MAP_V2", "FIT"
	leaf["target"] = csvTarget(p.Node, "CONCEPT", p.PropertyIri)
	leaf["reason"] = "Ipotesi di vocabolario da verificare."
	leaf["alternatives"] = []csvObject{}
	leaf["codelist"] = proposal
	if c.requiresCodelist() {
		leaf["evidenceRefs"] = []string{"file", fmt.Sprintf("assessment-%d", item.Ordinal)}
	}
	return leaf, nil
}

func (p hypothesis) validV1Dependencies() bool {
	v := p.Validity
	for _, date := range []string{v.Date, v.From, v.Until} {
		if date != "" {
			if _, err := time.Parse(time.DateOnly, date); err != nil {
				return false
			}
		}
	}
	if v.From != "" && v.Until != "" && v.From >= v.Until {
		return false
	}
	needed := map[string]bool{}
	for _, dep := range []string{p.Match.DescriptionField, v.Field} {
		if dep != "" {
			needed[dep] = true
		}
	}
	if len(needed) != len(p.DependsOn) {
		return false
	}
	for _, dep := range p.DependsOn {
		if !needed[dep] || dep == p.Field {
			return false
		}
	}
	return true
}

// The owner command is a proposal, not a published map. Validate all common
// basis fields with the historical schema on a disposable decoded copy.
// The original bytes, including every hypothesis, bind the revision and hash.
func structuralBasis(doc csvObject) csvObject {
	plan := doc["plan"].(csvObject)
	for _, raw := range plan["leaves"].([]any) {
		leaf := raw.(csvObject)
		c, _ := leaf["codelist"].(csvObject)
		if c["contract"] != proposalContract && !automaticProposal(c["contract"]) {
			continue
		}

		delete(leaf, "codelist")
		leaf["reader"], leaf["verdict"] = "IDENTITY", "FIT"
		leaf["target"].(csvObject)["role"] = "PROPERTY"
	}
	return doc
}

type Coverage struct {
	Total     int64 `json:"total"`
	Matched   int64 `json:"matched"`
	Unmatched int64 `json:"unmatched"`
	Ambiguous int64 `json:"ambiguous"`
}
type CodelistSummary struct {
	Public       codelistv2.PublicSummary `json:"public,omitzero"`
	ThreeClasses codelistv2.SummaryV3     `json:"threeClasses,omitzero"`
	Aggregate    codelistv2.Summary       `json:"aggregate,omitzero"`
	Contract     string                   `json:"contract"`
	Field        string                   `json:"field"`
	Status       string                   `json:"status"`
	Distinct     Coverage                 `json:"distinct"`
	Rows         struct {
		Coverage
		Missing int64 `json:"missing"`
	} `json:"rows"`
}

func parseSummary(raw json.RawMessage, known map[string]bool) (CodelistSummary, error) {
	var s CodelistSummary
	if p, ok := codelistv2.ParsePublic(raw); ok {
		if !known[p.Field] || !manifest.CodelistEnabled() || p.Contract == codelistv2.ContractV3 && !manifest.CodelistV3Enabled() || p.Contract == codelistv2.Contract && !manifest.CodelistV2Enabled() {
			return s, ErrProfile
		}
		s.Contract, s.Field, s.Status, s.Public = p.Contract, p.Field, p.Status, p
		return s, nil
	}
	if manifest.CodelistV3Enabled() && previewObject(raw)["contract"] == codelistv2.ContractV3 {
		v, ok := codelistv2.ParseV3(raw)
		if !ok || !known[v.Field] {
			return s, ErrProfile
		}
		s.Contract, s.Field, s.Status, s.ThreeClasses = v.Contract, v.Field, v.Status, v
		return s, nil
	}
	if manifest.CodelistV2Enabled() && previewObject(raw)["contract"] == codelistv2.Contract {
		v, ok := codelistv2.Parse(raw)
		if !ok || !known[v.Field] {
			return s, ErrProfile
		}
		s.Contract, s.Field, s.Status, s.Aggregate = v.Contract, v.Field, v.Status, v
		s.Distinct = Coverage{v.Distinct.Total, v.Distinct.Matched, v.Distinct.Unmatched, v.Distinct.Ambiguous}
		s.Rows.Coverage = Coverage{v.Rows.Total, v.Rows.Matched, v.Rows.Unmatched, v.Rows.Ambiguous}
		s.Rows.Missing = v.Rows.Missing
		return s, nil
	}
	var obj csvObject
	schema, err := manifest.CodelistSummarySchema()
	if err != nil || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &obj) != nil || schema.Validate(obj) != nil || json.Unmarshal(raw, &s) != nil || !known[s.Field] {
		return CodelistSummary{}, ErrProfile
	}
	d, r := s.Distinct, s.Rows
	if (d.Total == 0) != (r.Total == r.Missing) {
		return CodelistSummary{}, ErrProfile
	}
	if d.Total != d.Matched+d.Unmatched || r.Total != r.Missing+r.Matched+r.Unmatched || d.Ambiguous > d.Unmatched || r.Ambiguous > r.Unmatched || d.Total > r.Total-r.Missing || d.Matched > r.Matched || d.Unmatched > r.Unmatched || d.Ambiguous > r.Ambiguous || (d.Matched == 0) != (r.Matched == 0) || (d.Unmatched == 0) != (r.Unmatched == 0) || (d.Ambiguous == 0) != (r.Ambiguous == 0) {
		return CodelistSummary{}, ErrProfile
	}
	return s, nil
}

func (r CSVRevision) proposedFields() map[string]bool {
	var basis struct {
		Plan struct {
			Leaves []struct {
				Field    string
				Codelist struct{ Contract string }
			}
		}
	}
	known := map[string]bool{}
	if json.Unmarshal(r.Basis, &basis) == nil {
		for _, l := range basis.Plan.Leaves {
			if l.Codelist.Contract == proposalContract || automaticProposal(l.Codelist.Contract) {
				known[l.Field] = true
			}
		}
	}
	return known
}

func (r CSVRevision) HasProposals() bool { return len(r.proposedFields()) > 0 }

func (r CSVRevision) hasV2Proposal() bool {
	if !manifest.CodelistV2Enabled() {
		return false
	}
	var basis struct {
		Plan struct {
			Leaves []struct{ Codelist struct{ Contract string } }
		}
	}
	if json.Unmarshal(r.Basis, &basis) != nil {
		return false
	}
	for _, l := range basis.Plan.Leaves {
		if automaticProposal(l.Codelist.Contract) {
			return true
		}
	}
	return false
}

func (r CSVRevision) foreignDigest(s BatchStart, attested RowCatalog, raw []byte) bool {
	var w struct {
		BasisHash string
		Revision  int64
	}
	if !r.hasV2Proposal() || json.Unmarshal(raw, &w) != nil || w.Revision != r.Revision || !unitHash.MatchString(w.BasisHash) || w.BasisHash == r.BasisHash {
		return false
	}
	// Check the remaining envelope and the exact summary schema on a
	// disposable copy before attributing the failure to integrity alone.
	doc := previewObject(raw)
	doc["basisHash"] = r.BasisHash
	check, _ := json.Marshal(doc)
	return r.verifiedIn(s, attested, check) == nil
}

// Validate both the saved selector and its target before using an owner
// summary. A field in another leaf, even of this file, is not a match.
func (r CSVRevision) boundProposals(b *CSVBinding) (map[string]bool, error) {
	var basis struct {
		AnalysisID string
		Revision   int64
		Source     json.RawMessage
		Catalog    RowCatalog
		Plan       struct {
			Leaves []struct {
				Field, Reader, Action string
				DependsOn             []string
				Target                struct{ PropertyIri, Node, Role string }
				Codelist              json.RawMessage
			}
		}
	}
	if b == nil || !ValidEvidenceJSON(r.Basis) || json.Unmarshal(r.Basis, &basis) != nil || basis.AnalysisID != b.ModelID || basis.Revision != r.Revision || basis.Catalog != b.Pin.Catalog || Digest(previewObject(basis.Source)) != Digest(previewObject(b.Source)) {
		return nil, ErrProfile
	}
	if h, err := rowHash(previewObject(r.Basis)); err != nil || h != r.BasisHash {
		return nil, ErrProfile
	}
	header := b.snapshot().Projection.Header
	if len(header) != len(basis.Plan.Leaves) {
		return nil, ErrProfile
	}
	fields := map[string]bool{}
	for n, l := range basis.Plan.Leaves {
		if header[n] != l.Field {
			return nil, ErrProfile
		}
		contract := previewObject(l.Codelist)["contract"]
		if automaticProposal(contract) {
			if !b.Pin.CodelistV2() || fields[l.Field] || l.Reader != "VALUE_MAP_V2" || l.Action != "INCLUDE" || l.Target.Role != "CONCEPT" || !b.savedV2(l.Codelist, l.Field, l.Target.Node, l.Target.PropertyIri, l.DependsOn) {
				return nil, ErrProfile
			}
			fields[l.Field] = true
			continue
		}
		if b.Pin.CodelistV2() && len(l.Codelist) > 0 {
			return nil, ErrProfile
		}
		if contract != proposalContract {
			continue
		}
		var p hypothesis
		if !validProposal(l.Codelist) || json.Unmarshal(l.Codelist, &p) != nil || l.Field != p.Field || fields[p.Field] || l.Reader != "VALUE_MAP_V2" || l.Action != "INCLUDE" || l.Target.PropertyIri != p.PropertyIri || l.Target.Node != p.Node || l.Target.Role != "CONCEPT" {
			return nil, ErrProfile
		}
		fields[p.Field] = true
	}
	return fields, nil
}

// Check the projection before computing a next step, including after restart.
func (r CSVRevision) ValidateSummaries(b *CSVBinding) error {
	if len(r.CodelistSummaries) == 0 {
		return nil
	}
	if b != nil && b.ReviewMeanings() && r.State == "CHANGES_REQUESTED" {
		// The draft may have moved to a newer catalog for the correction.
		var basis struct{ Catalog RowCatalog }
		if json.Unmarshal(r.Basis, &basis) != nil {
			return ErrProfile
		}
		own := *b
		own.Pin.Catalog = basis.Catalog
		b = &own
	}
	known, err := r.boundProposals(b)
	if err != nil {
		return err
	}
	if r.State != CSVRefused && len(known) != len(r.CodelistSummaries) || r.State == CSVRefused && len(r.CodelistSummaries) != 1 {
		return ErrProfile
	}
	for _, s := range r.CodelistSummaries {
		raw, _ := json.Marshal(s)
		if b.Pin.public() {
			if !r.matchesPublic(s) {
				return ErrProfile
			}
			raw, _ = json.Marshal(s.Public)
		} else if b.Pin.CodelistV3() {
			raw, _ = json.Marshal(s.ThreeClasses)
		} else if b.Pin.CodelistV2() {
			raw, _ = json.Marshal(s.Aggregate)
		}
		if parsed, err := parseSummary(raw, known); err != nil || parsed != s {
			return ErrProfile
		}
		delete(known, s.Field)
	}
	return nil
}

// A protected model is never required in the chat-facing verification reply.
// Bind the aggregate attestation to the same immutable proposal and catalog.
func (r *CSVRevision) verifySummaries(body []byte, reply rowReadReply, known map[string]bool, pin CSVPin) error {
	var wire struct {
		BasisHash         string
		Revision          int64
		CodelistSummaries []json.RawMessage
	}
	if json.Unmarshal(body, &wire) != nil || wire.BasisHash != r.BasisHash || wire.Revision != r.Revision || len(reply.Model) != 0 || len(wire.CodelistSummaries) != len(known) {
		return ErrProfile
	}
	summaries, blocked, err := decodeSummaries(wire.CodelistSummaries, known, pin.CodelistV2(), pin.CodelistV3())
	if err != nil {
		return err
	}
	if pin.public() {
		for _, s := range summaries {
			if !r.matchesPublic(s) {
				return ErrConflict
			}
		}
	}
	if len(r.CodelistSummaries) > 0 && (!sameSummaries(r.CodelistSummaries, summaries) || r.Receipt != reply.VerifiedReceiptRef) {
		return ErrConflict
	}
	state := "PASS"
	if blocked || reply.State == "BLOCKED" {
		state = "BLOCKED"
	}
	if blocked && reply.State != "BLOCKED" || !r.transition(state) && !(r.State == state && len(r.CodelistSummaries) > 0) {
		return ErrConflict
	}
	r.CodelistSummaries = summaries
	r.OwnerVersion, r.State, r.Receipt = reply.Version, state, reply.VerifiedReceiptRef
	return nil
}

func (r CSVRevision) matchesPublic(s CodelistSummary) bool {
	if s.Public.Contract == "" {
		return false
	}
	var basis struct {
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
	if json.Unmarshal(r.Basis, &basis) != nil {
		return false
	}
	for _, l := range basis.Plan.Leaves {
		if l.Field != s.Field {
			continue
		}
		scheme := l.Codelist.Target.SchemeIRI
		if scheme == "" {
			scheme = l.Codelist.SchemeIRI
		}
		return l.Codelist.Contract == strings.Replace(s.Contract, ".summary.", ".proposal.", 1) && (s.Public.SchemeIRI == "" || s.Public.SchemeIRI == scheme)
	}
	return false
}
