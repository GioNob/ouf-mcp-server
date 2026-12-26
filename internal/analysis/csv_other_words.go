package analysis

import (
	"slices"
	"strings"
	"time"
	"unicode"
)

// A column without specific proposals goes through these states before the card:
//
//	no proposals -> asked (Asked+1) -> searching -> proposals or no proposals
//	                     |
//	                     +-> no usable words -> no proposals
//
// Asked grows even when the words are missing, repeated or refused, so the
// loop ends after otherWordsRounds. The first round is for a synonym, the
// second for a broader concept or another language. Beyond that the agent
// would only guess, and the person can still choose in the card.
//
// A refused proposal has the same rounds: the right property may come only with
// the second. The chat tells the cause meanwhile.
const otherWordsRounds = 2

// OtherWordsWidth bounds the columns of one command. A wider table continues
// with the remaining columns at the next step.
const OtherWordsWidth = 64

// OtherWords lists the columns whose finished search has no specific proposal and that
// may still be searched with other words. Only before the first card: from
// then on the person decides. The columns never asked come first.
func (d TableDraft) OtherWords(items []TableReviewItem, now time.Time) []CSVColumnRef {
	p := d.RowClass.Pipeline
	if !d.Start.CSV.ReviewMeanings() || d.Start.CSV.ColumnMeaningRule != columnRule || d.Phase != "DRAFT" || d.CSVState != "" || d.CSVPlan != nil || d.Terms != nil ||
		d.RowClass.ClassRef == "" || p == nil || p.planPending(items) {
		return nil
	}
	var out []CSVColumnRef
	for _, item := range items {
		s := p.Columns[item.Ordinal]
		if s == nil || s.Stage != 8 || !s.lacksSpecificMeaning(item.Disposition) || s.Asked >= otherWordsRounds || item.Search.Reformulations >= otherWordsRounds ||
			!d.Start.CSV.Searchable(item.Disposition) || item.Search.RemainingSearches(now) == 0 || !strings.ContainsFunc(item.Name, unicode.IsLetter) {
			continue
		}
		out = append(out, CSVColumnRef{Ordinal: item.Ordinal, Name: item.Name, GenericOnly: s.onlyGenericFits(), Refusal: s.refusal(item.Disposition)})
	}
	slices.SortStableFunc(out, func(a, b CSVColumnRef) int { return p.Columns[a.Ordinal].Asked - p.Columns[b.Ordinal].Asked })
	return out
}

// An unresolved candidate is eligible only when its verified alternatives
// are all generic. Keep the candidate intact for the card.
func (s *csvColumnSearch) lacksSpecificMeaning(v TableDisposition) bool {
	switch v.Kind {
	case "OPEN":
		return !s.hasSpecificFit()
	case "CANDIDATE":
		return v.ReasonCode == CSVMeaningRequired && s.onlyGenericFits()
	}
	return false
}

// AskedOtherWords consumes the round of the columns that a command answers.
// A listed column left out before the last answered one has no other words.
// The caller saves the row class in the same transaction as the receipt.
func (d TableDraft) AskedOtherWords(items []TableReviewItem, changes []TableChange, now time.Time) {
	listed := d.OtherWords(items, now)
	last := -1
	for n, c := range listed {
		if slices.ContainsFunc(changes, func(v TableChange) bool { return v.Ordinal != nil && *v.Ordinal == c.Ordinal }) {
			last = n
		}
	}
	for _, c := range listed[:last+1] {
		d.RowClass.Pipeline.Columns[c.Ordinal].Asked++
	}
}

// ValidWidth keeps the ordinary limit, except for a command that only carries
// other words for the columns of a meaning review.
func (c TableCommand) ValidWidth(b *CSVBinding) bool {
	if len(c.Changes) <= BatchMaxItems {
		return true
	}
	return b.ReviewMeanings() && len(c.Changes) <= OtherWordsWidth && !slices.ContainsFunc(c.Changes, func(v TableChange) bool { return v.Action != "REFORMULATE" })
}

// These reasons speak of the title, which other words have replaced.
var titleReasons = []string{"PROPERTY_LABEL", "LINK_LABEL", "CLASS_LABEL", "ABBREVIATION"}

// foundByOtherWords tells the person the words behind a proposal. The card
// accepts only known reason codes, so the words travel in the definition.
func (o *meaningOption) foundByOtherWords(s TableWorkState) {
	if s.Reformulations > 0 {
		o.foundByWords(NormalizeBatchIntent(s.Intent))
	}
}

func (o *meaningOption) foundByWords(words string) {
	if words == "" {
		return
	}
	o.Reasons = slices.DeleteFunc(o.Reasons, func(code string) bool { return slices.Contains(titleReasons, code) })
	o.Definition = tablePrefix(strings.TrimSpace("Trovato cercando «"+words+"». "+o.Definition), 300)
}
