package analysis

import (
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const (
	// A plan can be larger than a whole page. Two offered plans must leave
	// room for the other choices on the smallest page.
	csvOfferBytes = 512
	csvCitedGrain = "Piano conservato. Invia questo riferimento senza modificarlo."
)

// PrivateVocabulary reports whether a plan requires a private continuation,
// including short plans with person-declared placeholders.
func (r CSVReading) PrivateVocabulary() bool {
	if manifest.CodelistV2Enabled() {
		for _, f := range r.Fields {
			if len(f.Codelist) > 0 && previewObject(f.Codelist)["contract"] != proposalContract {
				return true
			}
		}
	}
	return false
}

// PlanOffer keeps explicit reader IDs on the server with the receipt.
func (pin CSVPin) PlanOffer(r CSVReading) CSVReading {
	if pin.TypedColumns != nil && negotiateReaders() {
		for _, field := range r.Fields {
			if field.Reader == textReader || pin.typedReader(field.Reader) {
				return r.cited()
			}
		}
	}
	return r.Offer()
}

func (d TableDraft) PlanOffer(r CSVReading) CSVReading {
	if d.meaningCorrection() && liveCSV(d.Start.CSV) && d.ReviewScope != nil && !d.ReviewScope.grain && d.Terms == nil {
		if len(d.CSVReviewColumns) > 0 {
			return emptyContinuation()
		}
		return meaningContinuation()
	}
	if d.Start.CSV != nil {
		return d.Start.CSV.Pin.PlanOffer(r)
	}
	return r.Offer()
}

// Offer returns the plan for a next step. A wide plan is cited by its
// fingerprint. Use it only for plans that citedPlan can find again.
func (r CSVReading) Offer() CSVReading {
	// Never replay historical mapping entries or literal selectors in next.
	if r.PrivateVocabulary() || manifest.CodelistEnabled() && (len(r.ValueMaps) > 0 || hasLiteralConditions(r.Groups)) {
		return r.cited()
	}
	raw, err := json.Marshal(r)
	if err != nil || len(raw) <= csvOfferBytes || !manifest.CSVMissingTermsEnabled() {
		return r
	}
	return r.cited()
}

func (r CSVReading) cited() CSVReading {
	if r.PrivateVocabulary() {
		return CSVReading{Grain: csvCitedGrain, Reason: "Riprendi il piano confermato.", Key: []string{"csvPlan"}}
	}
	raw, _ := json.Marshal(r)
	return CSVReading{Grain: csvCitedGrain, Reason: "sha256:" + Digest(previewObject(raw)), Key: []string{"csvPlan"}}
}

// citedPlan replaces a citation with the identical plan, saved or offered on
// this draft. The usual key, revision and intent checks then see that plan.
func (d TableDraft) citedPlan(ref CSVReading, items []TableReviewItem, prev *CSVRevision) (CSVReading, error) {
	if ref.Grain != csvCitedGrain {
		return ref, nil
	}
	if d.Start.CSV.ReviewMeanings() && (Digest(ref) == Digest(meaningContinuation()) || Digest(ref) == Digest(emptyContinuation())) {
		if prev != nil && d.Terms == nil && prev.State == "CHANGES_REQUESTED" {
			correction := d.WithCSVReviewCorrection(items, *prev)
			if correction.ReviewScope != nil && !correction.ReviewScope.grain && correction.CSVPlan != nil &&
				(len(correction.CSVReviewColumns) > 0) == (Digest(ref) == Digest(emptyContinuation())) {
				return *correction.CSVPlan, nil
			}
		}
		return ref, ErrConflict
	}
	var plans []*CSVReading
	if j := d.Terms; j != nil {
		plans = append(plans, &j.Command.Reading)
		if !j.Active() {
			// A correction can detach excluded fields from the saved plan.
			correction := d.CSVCorrection(items, prev)
			plans = append(plans, correction.CSVPlan)
			if now := correction.Terms; now != nil {
				plans = append(plans, now.PlanOption)
			}
		}
	}
	if prev != nil {
		plans = append(plans, prev.Reading)
		if d.Terms == nil && prev.State == "CHANGES_REQUESTED" {
			plans = append(plans, d.WithCSVReviewCorrection(items, *prev).CSVPlan)
		}
		if c := prev.nodeChoices(d, items); c != nil {
			plans = append(plans, c.Separate, c.Property)
		}
		if k := prev.keyOffer(d, items); k != nil {
			for _, p := range []*CSVReading{k.Other, k.Optional, k.Both} {
				if p != nil && !p.PrivateVocabulary() {
					plans = append(plans, p)
				}
			}
		}
	}
	var match *CSVReading
	for _, p := range plans {
		if p != nil && Digest(p.cited()) == Digest(ref) {
			// A private continuation has no public digest. Require a unique
			// plan within the fenced draft before resolving the choice.
			if match != nil && Digest(*match) != Digest(*p) {
				return ref, ErrConflict
			}
			match = p
		}
	}
	if match != nil {
		return *match, nil
	}
	return ref, ErrConflict
}

func hasLiteralConditions(groups []CSVGroup) bool {
	for _, g := range groups {
		if len(g.When) > 0 {
			return true
		}
	}
	return false
}
