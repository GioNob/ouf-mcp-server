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

// Offer returns the plan for a next step. A wide plan is cited by its
// fingerprint. Use it only for plans that citedPlan can find again.
func (r CSVReading) Offer() CSVReading {
	// Never replay historical mapping entries or literal selectors in next.
	if manifest.CodelistEnabled() && (len(r.ValueMaps) > 0 || hasLiteralConditions(r.Groups)) {
		return r.cited()
	}
	raw, err := json.Marshal(r)
	if err != nil || len(raw) <= csvOfferBytes || !manifest.CSVMissingTermsEnabled() {
		return r
	}
	return r.cited()
}

func (r CSVReading) cited() CSVReading {
	raw, _ := json.Marshal(r)
	return CSVReading{Grain: csvCitedGrain, Reason: "sha256:" + Digest(previewObject(raw)), Key: []string{"csvPlan"}}
}

// citedPlan replaces a citation with the identical plan, saved or offered on
// this draft. The usual key, revision and intent checks then see that plan.
func (d TableDraft) citedPlan(ref CSVReading, items []TableReviewItem, prev *CSVRevision) (CSVReading, error) {
	if ref.Grain != csvCitedGrain {
		return ref, nil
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
	}
	for _, p := range plans {
		if p != nil && Digest(p.cited()) == Digest(ref) {
			return *p, nil
		}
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
