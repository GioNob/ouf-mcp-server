package analysis

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
)

type csvColumnRole uint8

const (
	csvNoProperty csvColumnRole = iota
	csvExcluded
	csvLocalKey
	csvPublished
	csvToApprove
)

// role is the only classification of a CSV column. A verified property that
// still needs THS approval is a property of the row, not a missing one.
func (b *CSVBinding) role(d TableDisposition, field CSVField) csvColumnRole {
	if d.NeedsMeaning() {
		return csvNoProperty
	}
	if field.Target != nil {
		return csvLocalKey
	}
	if d.Kind == "EXCLUDE" {
		return csvExcluded
	}
	if c := d.Preferred; c != nil && c.Codelist != nil && c.Codelist.Hypothesis() && c.Verdict == "FIT" {
		return csvToApprove
	}
	resolved, published := b.csvColumn(d)
	if published {
		return csvPublished
	}
	c := resolved.Preferred
	if liveCSV(b) && resolved.Kind != "OPEN" && resolved.Kind != "PROPOSE" && c != nil && c.Verdict == "FIT" && c.TermRef != "" && c.Group == nil && c.Codelist == nil {
		return csvToApprove
	}
	return csvNoProperty
}

func (r csvColumnRole) hasProperty() bool { return r == csvPublished || r == csvToApprove }

// ErrCSVKeyExcluded is a plan that identifies rows with a column left out.
var ErrCSVKeyExcluded = errors.New("CSV_KEY_EXCLUDED")

// ErrCSVPropertyRepeated identifies two assignments on one object.
var ErrCSVPropertyRepeated = errors.New("CSV_PROPERTY_REPEATED")

var (
	ErrCSVPropertyType   = errors.New("CSV_PROPERTY_TYPE_CONFLICT")
	ErrCSVPropertyRule   = errors.New("CSV_PROPERTY_RULE_CONFLICT")
	ErrCSVPropertyAccess = errors.New("CSV_PROPERTY_ACCESS_CONFLICT")
)

func CSVPropertyError(code string) error {
	for _, err := range []error{ErrCSVPropertyRepeated, ErrCSVPropertyType, ErrCSVPropertyRule, ErrCSVPropertyAccess} {
		if code == err.Error() {
			return err
		}
	}
	return nil
}

// CSVColumnRef names a column in a decision, never its values.
type CSVColumnRef struct {
	GenericOnly     bool `json:",omitempty"`
	Ordinal         int
	Name            string
	Node            string `json:",omitempty"`
	SearchExhausted bool   `json:",omitempty"`
	Refusal         string `json:",omitempty"` // Why the best proposal was refused.
}

func propertyRef(item TableReviewItem) CSVColumnRef {
	return CSVColumnRef{
		Ordinal: item.Ordinal, Name: item.Name,
		SearchExhausted: item.Search.RemainingSearches(time.Now()) == 0,
	}
}

type csvRepeatedProperty struct {
	columns []CSVColumnRef
	cause   error
}

func (e *csvRepeatedProperty) Error() string { return e.cause.Error() }
func (e *csvRepeatedProperty) Unwrap() error { return e.cause }

// Keep the row property first even when its column follows a linked one.
func propertyNode(node string) string {
	if node == "" {
		return "record"
	}
	return node
}

func propertyPair(a, b CSVColumnRef, firstNode, secondNode string) []CSVColumnRef {
	a.Node, b.Node = propertyNode(firstNode), propertyNode(secondNode)
	if a.Node != "record" && b.Node == "record" {
		return []CSVColumnRef{b, a}
	}
	return []CSVColumnRef{a, b}
}

func (r CSVReading) chosen(name string, v TableDisposition) string {
	if r.Fields[name].Target != nil || v.Kind == "EXCLUDE" || v.Kind == "OPEN" || v.Kind == "GROUP" || v.Preferred != nil && v.Preferred.Group != nil {
		return ""
	}
	if raw := r.Fields[name].NativeList; len(raw) > 0 && previewObject(raw)["kind"] == "LIST" {
		return csvListIdentifier
	}
	if c := v.Preferred; c != nil && c.Verdict == "FIT" {
		if c.Codelist != nil && c.Codelist.Property != nil {
			return c.Codelist.Property.SemanticID
		}
		return c.TermRef
	}
	if v.Publication != nil {
		return v.Publication.SemanticID
	}
	return ""
}

// A named node distinguishes even two instances reached by the same
// links. Before a plan exists, equal FIT prefixes identify one object.
// Resolve both operands on every comparison so earlier choices in the
// same command immediately participate.
func (r CSVReading) propertySubject(name string, path []string) string {
	if node := r.Fields[name].Node; node != "" {
		return node
	}
	if len(path) < 2 {
		return "record"
	}
	return "collegato-" + Digest(path[:len(path)-1])
}

func candidatePath(c *TableCandidate) []string {
	if c == nil || c.Verdict != "FIT" {
		return nil
	}
	return c.Path
}

// PropertyUse reports the winner and the column requiring a new choice.
func (r CSVReading) PropertyUse(items []TableReviewItem, item TableReviewItem, term string) []CSVColumnRef {
	return r.PropertyPathUse(items, item, term, candidatePath(item.Disposition.Preferred))
}

func (r CSVReading) PropertyPathUse(items []TableReviewItem, item TableReviewItem, term string, path []string) []CSVColumnRef {
	if term == "" || r.Fields[item.Name].Target != nil {
		return nil
	}
	node := r.propertySubject(item.Name, path)
	for _, other := range items {
		if other.Ordinal == item.Ordinal || other.Disposition.ReasonCode == CSVMeaningRequired || other.Disposition.ReasonCode == CSVMeaningLookup || other.Disposition.ReasonCode == csvLabelMatch || r.chosen(other.Name, other.Disposition) != term {
			continue
		}
		if r.propertySubject(other.Name, candidatePath(other.Disposition.Preferred)) == node {
			return propertyPair(propertyRef(other), propertyRef(item), node, node)
		}
	}
	return nil
}

// CSVProperties projects the current journal over the draft. A correction
// on a newer draft supersedes the journal's old choices.
func (d TableDraft) CSVProperties(items []TableReviewItem, prev *CSVRevision) (CSVReading, []TableReviewItem) {
	if j := d.Terms; j != nil {
		if j.Command.ExpectedRevision == d.Revision {
			items = j.withLinked(items)
		}
		return j.Command.Reading, items
	}
	if prev != nil && prev.Reading != nil {
		return *prev.Reading, items
	}
	return CSVReading{}, items
}

// PropertyConflict returns the column to retain followed by the one to reopen.
func (r CSVReading) PropertyConflict(items []TableReviewItem, n int, v TableDisposition) []CSVColumnRef {
	item := items[n]
	item.Disposition = v
	return r.PropertyUse(items, item, r.chosen(item.Name, v))
}

// Recompute time and search limits on read, including for older journals.
func (j CSVTerms) repeatedColumns(items []TableReviewItem) []CSVColumnRef {
	refs := slices.Clone(j.Repeated)
	for k, ref := range refs {
		if ref.Ordinal >= 0 && ref.Ordinal < len(items) {
			refs[k] = propertyRef(items[ref.Ordinal])
			refs[k].Node = propertyNode(j.Command.Reading.Fields[ref.Name].Node)
		}
	}
	return refs
}

// BlocksProperty keeps a protected column on the same node.
func (s *CSVReviewScope) BlocksProperty(pair []CSVColumnRef, ordinal int) bool {
	return pair != nil && (pair[1].Ordinal == ordinal || !s.allows(pair[1].Ordinal))
}

// CSVDisposition projects legacy groups as independent, undecided columns.
func (v TableDisposition) CSVDisposition() TableDisposition {
	if v.Kind == "GROUP" || v.Preferred != nil && v.Preferred.Group != nil {
		v = TableDisposition{Kind: "OPEN", Alternatives: v.Alternatives}
	}
	v.Alternatives = slices.DeleteFunc(slices.Clone(v.Alternatives), func(c TableCandidate) bool { return c.Group != nil })
	return v
}

// FilterCSVProperties removes occupied alternatives from the displayed page.
// The saved proofs remain intact for a subsequent change of plan.
func (d *TableDraft) FilterCSVProperties(items []TableReviewItem, prev *CSVRevision) {
	r, items := d.CSVProperties(items, prev)
	if prev != nil && prev.State == "CHANGES_REQUESTED" {
		d.ReviewScope = prev.TableScope()
	}
	if d.Terms != nil {
		d.Terms.filterCatalog(items, d.ReviewScope)
	}
	if j := d.Terms; j != nil && j.Command.ExpectedRevision == d.Revision && j.Reason == ErrCSVPropertyRepeated.Error() {
		d.CSVRepeated = j.repeatedColumns(items)
	}
	for n := range d.Items {
		item := &d.Items[n]
		v := &item.Disposition
		if item.Ordinal < 0 || item.Ordinal >= len(items) {
			continue
		}
		*v = v.CSVDisposition()
		if v.Kind == "OPEN" {
			item.EvidenceRefs = []string{}
		}
		self := items[item.Ordinal]
		blocked := func(term string, c *TableCandidate) bool {
			pair := r.PropertyPathUse(items, self, term, candidatePath(c))
			return d.ReviewScope.BlocksProperty(pair, item.Ordinal)
		}
		v.Alternatives = slices.DeleteFunc(v.Alternatives, func(c TableCandidate) bool {
			return blocked(c.TermRef, &c)
		})
		if v.NeedsMeaning() {
			v.MeaningOptions = slices.DeleteFunc(slices.Clone(v.MeaningOptions), func(o CSVMeaningOption) bool { return blocked(o.TermRef, self.Disposition.meaningCandidate(o)) })
			if len(v.MeaningOptions) > 0 {
				if v.Preferred != nil && blocked(v.Preferred.TermRef, v.Preferred) {
					v.Preferred, v.Publication = nil, nil
					item.EvidenceRefs = []string{}
				}
				continue
			}
		}
		pair := r.PropertyConflict(items, item.Ordinal, *v)
		if pair != nil && pair[0].Ordinal == item.Ordinal && d.ReviewScope.BlocksProperty(pair, item.Ordinal) {
			pair[0], pair[1] = pair[1], pair[0]
		}
		if pair == nil || pair[1].Ordinal != item.Ordinal {
			continue
		}
		// When both choices were automatic, break equal-priority ties
		// by file order, independent of the page being displayed.
		if d.ReviewScope.allows(pair[0].Ordinal) && !v.NeedsMeaning() && item.Ordinal < pair[0].Ordinal {
			continue
		}
		d.CSVRepeated = pair
		*v = TableDisposition{Kind: "OPEN", ReasonCode: ErrCSVPropertyRepeated.Error()}
		item.EvidenceRefs = []string{}
	}
}

// Remember a refused candidate while looking for an unused alternative.
func (j *CSVTerms) occupied(r CSVReading, items []TableReviewItem, item TableReviewItem, c TableCandidate) bool {
	pair := r.PropertyPathUse(items, item, c.TermRef, c.Path)
	if !j.ReviewScope.BlocksProperty(pair, item.Ordinal) {
		return false
	}
	j.Repeated = pair
	return true
}

func (j *CSVTerms) acceptProperty(items []TableReviewItem, n int, c TableCandidate) {
	j.Repeated = j.Command.Reading.PropertyPathUse(items, items[n], c.TermRef, c.Path)
	if j.Repeated == nil {
		j.transitionTerms(fitChoice)
		return
	}
	j.transitionTerms(noFit)
}

func propertyTarget(leaf csvObject) csvObject {
	if raw, ok := leaf["target"].(json.RawMessage); ok {
		return previewObject(raw)
	}
	target, _ := leaf["target"].(csvObject)
	return target
}

func repeatedProperty(items []TableReviewItem, leaves []csvObject, src csvSource) error {
	first := map[string]int{}
	seen := map[[2]string]int{}
	for n, leaf := range leaves {
		target := propertyTarget(leaf)
		iri, _ := target["propertyIri"].(string)
		if leaf["action"] != "INCLUDE" || target["role"] == "LOCAL_KEY" {
			continue
		}
		if strings.TrimSpace(iri) == "" {
			return ErrInvalid
		}
		node, _ := target["node"].(string)
		node = propertyNode(node)
		pair := [2]string{node, iri}
		conflict := func(old int, cause error) error {
			previous := propertyTarget(leaves[old])
			prev, _ := previous["node"].(string)
			return &csvRepeatedProperty{propertyPair(propertyRef(items[old]), propertyRef(items[n]), prev, node), cause}
		}
		if old, ok := seen[pair]; ok {
			return conflict(old, ErrCSVPropertyRepeated)
		}
		seen[pair] = n
		old, exists := first[iri]
		if !exists {
			first[iri] = n
			continue
		}
		if src.Projection.Columns[items[old].Name].Type != src.Projection.Columns[items[n].Name].Type {
			return conflict(old, ErrCSVPropertyType)
		}
		if leaves[old]["dataAccessLabel"] != leaf["dataAccessLabel"] {
			return conflict(old, ErrCSVPropertyAccess)
		}
		a, errA := propertyRule(leaves[old])
		b, errB := propertyRule(leaf)
		if errA != nil || errB != nil || a != b {
			return conflict(old, ErrCSVPropertyRule)
		}
	}
	return nil
}

// propertyRule is what two leaves of one property must share, as the owner
// decides it (RowCsvCompiler.PropertyIndex.mismatch, property-rule-v1.json).
// The same property may identify one object and describe another. Fields,
// dependencies and provenance stay on their own leaves.
func propertyRule(leaf csvObject) (string, error) {
	raw, err := json.Marshal(leaf)
	if err != nil {
		return "", err
	}
	leaf = previewObject(raw)
	rule := csvObject{"reader": leaf["reader"], "transformations": leaf["transformations"]}
	if list, ok := leaf["nativeList"].(csvObject); ok {
		rule["nativeList"] = []any{list["kind"], list["scope"]}
	}
	if build, ok := leaf["constructor"].(csvObject); ok {
		inputs, _ := build["inputs"].([]any)
		roles := make([]any, len(inputs))
		for n, entry := range inputs {
			in, _ := entry.(csvObject)
			roles[n] = []any{in["role"], in["reader"]}
		}
		rule["constructor"] = []any{build["constructorId"], build["params"], roles}
	}
	if codes, ok := leaf["codelist"].(csvObject); ok && ownCodelistRule(codes["contract"]) {
		rule["codelist"] = sharedTerms(codes)
	} else {
		rule["valueMapRef"] = leaf["valueMapRef"]
	}
	return rowHash(rule)
}

// From v2 every column has its own rule: the map takes its name from it.
func ownCodelistRule(contract any) bool {
	return slices.Contains([]any{codelistv2.Proposal, codelistv2.ProposalV3, "ouf.codelist.rule.v2", "ouf.codelist.rule.v3"}, contract)
}

// sharedTerms are the terms that a vocabulary column can give, whatever the
// column that is read and the object that receives them.
func sharedTerms(codes csvObject) csvObject {
	shared := csvObject{"target": codes["target"]}
	if published, ok := codes["rule"].(csvObject); ok {
		shared = maps.Clone(published)
		for _, own := range []string{"ruleId", "ruleVersion", "field", "dependsOn", "valueMapRef", "routes", "combination", "validity"} {
			delete(shared, own)
		}
	}
	if target, ok := shared["target"].(csvObject); ok {
		target = maps.Clone(target)
		delete(target, "node")
		shared["target"] = target
	}
	return shared
}
