package analysis

import "slices"

// NoFitCandidate is the generic outcome of a search. It stays only when
// Semantic gives no reason that the person can use.
const NoFitCandidate = "NO_FIT_CANDIDATE"

const (
	codelistUnavailable = "CODELIST_UNAVAILABLE"
	vocabularyMissing   = "richiede un vocabolario che ora non è disponibile"
)

// The reasons that explain to a person why a proposal was refused, from the
// most to the least useful. The text follows the name of the proposal.
var refusalTexts = []struct{ code, text string }{
	{codelistUnavailable, vocabularyMissing},
	{"OBJECT_RESOLUTION_REQUIRED", vocabularyMissing},
	{"DATATYPE_RANGE_UNSUPPORTED", "usa un tipo di dato che OUF non sa ancora verificare"},
	{"CSV_INT32_OUT_OF_RANGE", "non accetta numeri grandi come quelli della colonna"},
	{"TARGET_VALUES_INVALID", "non accetta alcuni valori della colonna"},
	{"RANGE_TYPE_INCOMPATIBLE", "richiede un tipo di dato diverso da quello della colonna"},
	{"DOMAIN_NOT_ESTABLISHED", "non risulta collegata alla categoria scelta per le righe"},
	{"VALUE_EVIDENCE_MISSING", "richiede una verifica dei valori che manca per questa colonna"},
}

// ColumnRefusal keeps why the best proposal of a search was refused. It lasts
// through other words: a search that then finds nothing does not cancel it.
type ColumnRefusal struct {
	Label string `json:",omitempty"`
	Code  string
}

// refusalOf returns nil for a verified proposal.
func refusalOf(label string, c TableAssessment) *ColumnRefusal {
	if c.Verdict == "FIT" {
		return nil
	}
	r := &ColumnRefusal{Label: tablePrefix(label, 80), Code: NoFitCandidate}
	for _, known := range refusalTexts {
		if slices.Contains(c.ReasonCodes, known.code) {
			r.Code = known.code
			break
		}
	}
	return r
}

// Text tells the cause in words. The longest one fits in half a message.
func (r ColumnRefusal) Text() string {
	name, reason := "La proprietà trovata", "non ha superato la verifica"
	if r.Label != "" {
		name = "«" + r.Label + "»"
	}
	for _, known := range refusalTexts {
		if known.code == r.Code {
			reason = known.text
		}
	}
	return name + " " + reason
}

// refuse keeps the first refusal of a search: proposals come best first. A
// missing vocabulary comes before any other, because it can become available.
func (s *csvColumnSearch) refuse(label string, c TableCandidate) {
	if s.Refused == nil || unavailableVocabulary(c) && !s.Refused.vocabulary() {
		s.Refused = refusalOf(label, c.TableAssessment)
	}
}

// refuseVocabulary is for a verified proposal whose vocabulary OUF cannot use.
func (s *csvColumnSearch) refuseVocabulary(label string) {
	s.Cause = vocabularyUnavailable
	if s.Refused == nil || !s.Refused.vocabulary() {
		s.Refused = &ColumnRefusal{Label: tablePrefix(label, 80), Code: codelistUnavailable}
	}
}

func (r ColumnRefusal) vocabulary() bool {
	return slices.ContainsFunc(refusalTexts, func(v struct{ code, text string }) bool {
		return v.code == r.Code && v.text == vocabularyMissing
	})
}

// missing is the outcome of a finished search without proposals. An
// incomplete search says so first, because the missing part may still help.
func (s *csvColumnSearch) missing() TableDisposition {
	v := TableDisposition{Kind: "OPEN", ReasonCode: NoFitCandidate, Reason: s.Cause}
	switch {
	case s.Truncated:
		v.ReasonCode = CSVSearchIncomplete
	case s.Refused != nil:
		v.ReasonCode, s.Cause = s.Refused.Code, s.Refused.Text()
		v.Reason = s.Cause
	}
	return v
}

// Refusals lists the columns left without a proposal because the best one was
// refused, with the cause.
func (d TableDraft) Refusals(items []TableReviewItem) []CSVColumnRef {
	p := d.RowClass.Pipeline
	if p == nil || p.planPending(items) {
		return nil
	}
	var out []CSVColumnRef
	for _, item := range items {
		if s := p.Columns[item.Ordinal]; s != nil {
			if cause := s.refusal(item.Disposition); cause != "" {
				out = append(out, CSVColumnRef{Ordinal: item.Ordinal, Name: item.Name, Refusal: cause})
			}
		}
	}
	return out
}

// refusal is the cause for the chat. The disposition is what the card shows:
// when it tells something else, the chat must not give another explanation.
func (s csvColumnSearch) refusal(card TableDisposition) string {
	if s.Refused == nil || len(s.Fits) > 0 || card.Kind != "OPEN" || card.Reason != s.Refused.Text() {
		return ""
	}
	return card.Reason
}
