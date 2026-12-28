package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
)

// The public reading expresses only the interpretation. The scheme is a
// compatible starting point from the pinned offer, never a choice by chat.
type vocabularyChoice struct {
	PropertyIri, RangeIri string
	AuxiliaryFields       []string
	Placeholders          map[string][]string
	DateField, Date       string
	SourceCurrent         bool
}

// The reduced source declares strings. Use the owner's frozen reader
// proofs, never cell examples or a guess based on a column name.
func (b CSVBinding) DateFields(r *CSVReading) []string {
	src := b.snapshot()
	proofs, err := b.readers(src)
	if err != nil {
		return nil
	}
	var dates []string
	for i, name := range src.Projection.Header {
		// An unreadable cell would leave its row without a reference date.
		if i < len(proofs.Columns) && proofs.Columns[i].Partial {
			continue
		}
		typ := src.Projection.Columns[name].Type
		if strings.EqualFold(typ, "date") || i < len(proofs.Columns) && proofs.Columns[i].Date.ValidCount > 0 && proofs.Columns[i].Date.InvalidCount == 0 || r != nil && r.Fields[name].Reader == "DATE_ISO_V1" {
			dates = append(dates, name)
		}
	}
	return dates
}

// SnapshotDate is the explicit civil date offered for confirmation. It
// does not assert an observation timestamp on behalf of Onboarding.
func (d TableDraft) SnapshotDate() string {
	t := d.Start.CreatedAt
	if t.IsZero() {
		t = d.Created
	}
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.DateOnly)
}

func (b CSVBinding) vocabularyV2(item TableReviewItem, r CSVReading, snapshotDate string) (json.RawMessage, hypothesis, error) {
	var p hypothesis
	f := r.Fields[item.Name]
	c := item.Disposition.Preferred
	var v vocabularyChoice
	if !c.requiresCodelist() || !c.Codelist.Automatic || !ValidEvidenceJSON(f.Codelist) || json.Unmarshal(f.Codelist, &v) != nil || previewObject(f.Codelist) == nil ||
		len(f.DependsOn) != 0 || f.Reader != "" || v.PropertyIri != "" && v.PropertyIri != c.TermRef || len(v.AuxiliaryFields) > 31 {
		return nil, p, ErrCSVVocabulary
	}
	for key := range previewObject(f.Codelist) {
		switch key {
		case "propertyIri", "rangeIri", "dateField", "date", "sourceCurrent", "auxiliaryFields", "placeholders":
		default:
			return nil, p, ErrCSVVocabulary
		}
	}
	p.Field, p.Node, p.PropertyIri = item.Name, propertyNode(f.Node), c.TermRef
	for _, s := range c.Codelist.Schemes {
		if v.RangeIri != "" && s.RangeIri != v.RangeIri {
			continue
		}
		if p.SchemeIri == "" {
			p.SchemeIri, p.RangeIri = s.SchemeIri, s.RangeIri
		}
		if p.RangeIri != s.RangeIri {
			return nil, p, ErrCSVVocabulary
		}
	}
	if p.SchemeIri == "" {
		return nil, p, ErrCSVVocabulary
	}
	src := b.snapshot()
	fields := []csvObject{}
	seen := map[string]bool{}
	for _, name := range append([]string{item.Name}, v.AuxiliaryFields...) {
		if !slices.Contains(src.Projection.Header, name) || seen[name] || r.Fields[name].Target != nil || propertyNode(r.Fields[name].Node) != p.Node {
			return nil, p, ErrCSVVocabulary
		}
		seen[name] = true
		fields = append(fields, csvObject{"field": name, "placeholders": append([]string{}, v.Placeholders[name]...)})
	}
	for name := range v.Placeholders {
		if !seen[name] {
			return nil, p, ErrCSVVocabulary
		}
	}
	p.DependsOn = append([]string{}, v.AuxiliaryFields...)
	dates := b.DateFields(&r)
	validity := csvObject{"requireInterval": false, "from": nil, "until": nil}
	switch {
	case v.Date != "":
		if _, err := time.Parse(time.DateOnly, v.Date); err != nil || v.DateField != "" || v.SourceCurrent {
			return nil, p, ErrCSVVocabulary
		}
		validity["clock"], validity["date"] = "FIXED_DATE", v.Date
	case v.SourceCurrent:
		// A date column may describe something else, such as an opening day. The person says which date applies.
		if v.DateField != "" || snapshotDate == "" {
			return nil, p, ErrCSVVocabulary
		}
		validity["clock"], validity["date"] = "FIXED_DATE", snapshotDate
	default:
		if v.DateField == "" || seen[v.DateField] || !slices.Contains(src.Projection.Header, v.DateField) || r.Fields[v.DateField].Target != nil || (len(dates) > 0 || b.Pin.TypedColumns != nil) && !slices.Contains(dates, v.DateField) {
			return nil, p, ErrCSVVocabulary
		}
		validity["clock"], validity["field"] = "FIELD_DATE", v.DateField
		p.DependsOn = append(p.DependsOn, v.DateField)
	}
	raw, err := json.Marshal(csvObject{
		"contract": b.Pin.proposalContract(), "field": p.Field,
		"target":   csvObject{"node": p.Node, "propertyIri": p.PropertyIri, "rangeIri": p.RangeIri, "schemeIri": p.SchemeIri, "level": nil, "branchIri": nil},
		"validity": validity, "labelPolicy": csvObject{"languages": []any{"it", nil}, "kinds": []string{"PREF"}},
		"fields": fields, "ignoreEmpty": []string{},
	})
	return raw, p, err
}

// Revalidate the closed proposal, selector and dependencies on restart.
func (b CSVBinding) savedV2(raw json.RawMessage, field, node, property string, deps []string) bool {
	doc, needed, ok := codelistv2.ReadProposal(raw)
	if !ok || doc.Contract != b.Pin.proposalContract() || doc.Field != field || doc.Target.Node != node || doc.Target.PropertyIri != property || !slices.Equal(deps, needed) {
		return false
	}
	header := b.snapshot().Projection.Header
	for _, n := range needed {
		if !slices.Contains(header, n) {
			return false
		}
	}
	return true
}

func (pin CSVPin) proposalContract() string {
	if pin.CodelistV3() {
		return codelistv2.ProposalV3
	}
	if pin.CodelistV2() {
		return codelistv2.Proposal
	}
	return proposalContract
}
