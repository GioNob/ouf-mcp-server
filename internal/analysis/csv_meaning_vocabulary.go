package analysis

import (
	"encoding/json"
	"slices"
)

// A verified negative answer about one column. It holds no value and lasts
// as long as the catalog that gave it.
type vocabularyMiss struct {
	PublicationSetID string
	Ordinal          int
	PropertyIRI      string
}

// The provisional plan always verifies the first proposal of a column. After
// a negative answer the same proposal would be refused forever, so the next
// plan starts from the variants that are left (usually a text). An answer
// that was interrupted, or that lost its evidence, says nothing.
func (r *CSVRevision) vocabularyMisses(publication string) []vocabularyMiss {
	if r == nil {
		return nil
	}
	misses := slices.DeleteFunc(slices.Clone(r.VocabularyMisses), func(m vocabularyMiss) bool { return m.PublicationSetID != publication })
	if r.MeaningOffers == nil || r.MeaningOffers.PublicationSetID != publication {
		return misses
	}
	var basis struct{ Plan struct{ Leaves []RowLeaf } }
	if json.Unmarshal(r.Basis, &basis) != nil {
		return misses
	}
	for _, s := range r.CodelistSummaries {
		if !s.unrecognized() {
			continue
		}
		for n, leaf := range basis.Plan.Leaves {
			iri, _ := leaf.Target["propertyIri"].(string)
			m := vocabularyMiss{publication, n, iri}
			if leaf.Field == s.Field && iri != "" && !slices.Contains(misses, m) {
				misses = append(misses, m)
			}
		}
	}
	return misses
}

func (s CodelistSummary) unrecognized() bool {
	reason := s.Aggregate.Reason
	if s.V3() {
		reason = s.ThreeClasses.Reason
	}
	return s.V2() && s.Status == "ABSTAINED" && reason != "STALE" && reason != "NO_EVIDENCE" && reason != "UNVERIFIED"
}

// UnrecognizedVocabulary names the column whose first proposal was refused
// by its own values. The next plan goes on without that vocabulary.
func (r CSVRevision) UnrecognizedVocabulary() string {
	if r.State != CSVRefused || r.MeaningOffers == nil {
		return ""
	}
	for _, s := range r.CodelistSummaries {
		if s.unrecognized() {
			return s.Field
		}
	}
	return ""
}

// The same vocabularies on another path, or behind another property, would
// give the same answer about the same values.
func withoutMissed(choices []TableDisposition, ordinal int, misses []vocabularyMiss) []TableDisposition {
	var failed [][]CodelistScheme
	for _, v := range choices {
		if c := v.Preferred; c.requiresCodelist() && slices.ContainsFunc(misses, func(m vocabularyMiss) bool { return m.Ordinal == ordinal && m.PropertyIRI == c.TermRef }) {
			failed = append(failed, c.Codelist.Schemes)
		}
	}
	return slices.DeleteFunc(choices, func(v TableDisposition) bool {
		return v.Preferred.requiresCodelist() && slices.ContainsFunc(failed, func(list []CodelistScheme) bool { return slices.Equal(list, v.Preferred.Codelist.Schemes) })
	})
}
