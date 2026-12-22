package analysis

import "errors"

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

// ErrCSVPropertyRepeated is a local key plan with the same property twice.
var ErrCSVPropertyRepeated = errors.New("CSV_PROPERTY_REPEATED")

// CSVColumnRef names a column in a decision, never its values.
type CSVColumnRef struct {
	Ordinal int
	Name    string
}

type csvRepeatedProperty struct{ columns []CSVColumnRef }

func (*csvRepeatedProperty) Error() string { return ErrCSVPropertyRepeated.Error() }
func (*csvRepeatedProperty) Unwrap() error { return ErrCSVPropertyRepeated }

// A plan with a local key admits each property once per node. Name the
// columns, because the local key itself is correct.
func repeatedProperty(items []TableReviewItem, leaves []csvObject) error {
	first := map[[2]string]int{}
	for n, leaf := range leaves {
		target, _ := leaf["target"].(csvObject)
		iri, _ := target["propertyIri"].(string)
		if leaf["action"] != "INCLUDE" || iri == "" {
			continue
		}
		node, _ := target["node"].(string)
		key := [2]string{node, iri}
		old, seen := first[key]
		if !seen {
			first[key] = n
			continue
		}
		return &csvRepeatedProperty{[]CSVColumnRef{{old, items[old].Name}, {n, items[n].Name}}}
	}
	return nil
}
