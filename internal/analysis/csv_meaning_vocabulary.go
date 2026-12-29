package analysis

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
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
	for n, leaf := range basis.Plan.Leaves {
		iri, _ := leaf.Target["propertyIri"].(string)
		m := vocabularyMiss{publication, n, iri}
		if r.refusedVocabulary(n, leaf.Field) && iri != "" && !slices.Contains(misses, m) {
			misses = append(misses, m)
		}
	}
	return misses
}

// The refusal carries the summary of one column. The practice adds the
// ordinals of all the columns that the same verification did not recognize.
func (r CSVRevision) refusedVocabulary(ordinal int, field string) bool {
	return slices.Contains(r.UnrecognizedColumns, ordinal) ||
		slices.ContainsFunc(r.CodelistSummaries, func(s CodelistSummary) bool { return s.Field == field && s.unrecognized() })
}

// Only these reasons are a verdict on the values. Any other one, also a
// reason that this version does not know, says nothing about the vocabulary.
func (s CodelistSummary) unrecognized() bool {
	reason := s.Aggregate.Reason
	if s.V3() {
		reason = s.ThreeClasses.Reason
	}
	if s.Public.Contract != "" {
		reason = s.Public.Reason
	}
	switch reason {
	case "INCOMPATIBLE", "NO_MATCH", "NO_COMPATIBLE_SCHEME", "AMBIGUOUS_SCHEME", "INSUFFICIENT_SUPPORT", "DIVERGENT_IRIS", "LIMIT",
		"ORIGINAL_LIMIT", "DISTINCT_LIMIT", "EVIDENCE_LIMIT", "PAGE_LIMIT", "DATE_NOT_RECOGNIZED", "CODELIST_COVERAGE":
		return s.V2() && s.Status == "ABSTAINED"
	}
	return false
}

// UnrecognizedVocabulary names the columns whose first proposal was refused
// by their own values, in file order. The next plan goes on without those
// vocabularies.
func (r CSVRevision) UnrecognizedVocabulary() (fields []string) {
	if r.State != CSVRefused || r.MeaningOffers == nil {
		return nil
	}
	var basis struct{ Plan struct{ Leaves []RowLeaf } }
	_ = json.Unmarshal(r.Basis, &basis)
	for n, leaf := range basis.Plan.Leaves {
		if r.refusedVocabulary(n, leaf.Field) {
			fields = append(fields, leaf.Field)
		}
	}
	for _, s := range r.CodelistSummaries {
		if s.unrecognized() && !slices.Contains(fields, s.Field) {
			fields = append(fields, s.Field) // The answer alone is enough to name it.
		}
	}
	return fields
}

// readRefusedColumns asks the practice for the rest of a refusal. The answer
// already received stands alone: a missing or different list changes nothing.
func (c Coordinator) readRefusedColumns(ctx context.Context, i orchestration.Identity, sum string, s BatchStart, r CSVRevision, known map[string]bool) []int {
	if r.MeaningOffers == nil {
		return nil // Only the plan with alternatives remembers a refusal.
	}
	result, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, s.CSV.Pin, s.CSV.ReviewMeanings())
	if err != nil {
		return nil
	}
	return r.refusedColumns(s.CSV.Pin, known, result.Body)
}

func (r CSVRevision) refusedColumns(p CSVPin, known map[string]bool, body []byte) []int {
	var reply struct {
		SourceID, OnboardingVersionID, ProfileHash string
		VocabularyRefusal                          struct {
			Revision  int64
			BasisHash string
			Columns   []int
		}
	}
	var basis struct{ Plan struct{ Leaves []RowLeaf } }
	if json.Unmarshal(body, &reply) != nil || json.Unmarshal(r.Basis, &basis) != nil ||
		reply.SourceID != p.SourceID || reply.OnboardingVersionID != p.PracticeRef || reply.ProfileHash != p.ProfileHash {
		return nil
	}
	refusal := reply.VocabularyRefusal
	if refusal.Revision != r.Revision || refusal.BasisHash != r.BasisHash {
		return nil
	}
	last := -1
	for _, n := range refusal.Columns {
		if n <= last || n >= len(basis.Plan.Leaves) || !known[basis.Plan.Leaves[n].Field] {
			return nil
		}
		last = n
	}
	return refusal.Columns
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

// summaryOrdinal indexes the proposals, not the columns of the file.
func (r *CSVRevision) isolateSummary(b *CSVBinding, raw []byte) error {
	known, err := r.boundProposals(b)
	if err != nil || len(known) == 0 {
		return ErrProfile
	}
	var failure struct{ SummaryOrdinal *int }
	if json.Unmarshal(raw, &failure) != nil {
		return ErrProfile
	}
	index := 0
	if failure.SummaryOrdinal != nil {
		index = *failure.SummaryOrdinal
	} else if len(known) != 1 {
		return ErrProfile
	}
	for n, name := range b.snapshot().Projection.Header {
		if known[name] {
			if index == 0 {
				r.UnrecognizedColumns = []int{n}
				r.CodelistSummaries = slices.DeleteFunc(slices.Clone(r.CodelistSummaries), func(s CodelistSummary) bool { return s.Field == name })
				return nil
			}
			index--
		}
	}
	return ErrProfile
}
