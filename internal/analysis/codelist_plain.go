package analysis

import (
	"encoding/json"
	"strings"
)

// A practice with vocabularies enabled never returns the retained plan. Without
// proposals there are no summaries either: Onboarding answers with the identity,
// revision, verdict and hashes of the checked model. Its basis hash covers the
// private source, so compare the hashes of the plan and of the pinned source.
func (r *CSVRevision) verifyPlain(b *CSVBinding, reply rowReadReply) error {
	var model struct {
		Contract, AnalysisID string
		Revision             int64
		Result               json.RawMessage
	}
	var result struct {
		Status  string
		Binding json.RawMessage
	}
	var binding struct{ BasisHash, PlanHash, ProfileHash string }
	if json.Unmarshal(reply.Model, &model) != nil {
		return ErrProfile
	}
	if _, ok := closedFields(model.Result, "status", "binding"); !ok || json.Unmarshal(model.Result, &result) != nil {
		return ErrProfile
	}
	if _, ok := closedFields(result.Binding, "basisHash", "planHash", "profileHash"); !ok || json.Unmarshal(result.Binding, &binding) != nil || !unitHash.MatchString(binding.BasisHash) {
		return ErrProfile
	}
	// A later check only moves the versioned value maps to the attested release.
	basis := previewObject(r.Basis)["plan"]
	if before, after := "@"+b.Pin.Catalog.PublicationSetID, "@"+reply.VerifiedCatalog.PublicationSetID; before != after {
		sections, _ := basis.(csvObject)
		for _, section := range []string{"valueMaps", "leaves"} {
			entries, _ := sections[section].([]any)
			for _, v := range entries {
				entry, _ := v.(csvObject)
				if ref, ok := entry["valueMapRef"].(string); ok {
					entry["valueMapRef"] = strings.TrimSuffix(ref, before) + after
				}
			}
		}
	}
	plan, err := rowHash(basis)
	if err != nil || model.Contract != rowV2 || model.AnalysisID != b.ModelID || model.Revision != r.Revision ||
		binding.PlanHash != plan || binding.ProfileHash != b.Pin.ProfileHash || result.Status != reply.State || !r.transition(result.Status) {
		return ErrConflict
	}
	r.OwnerVersion, r.State, r.Receipt = reply.Version, result.Status, reply.VerifiedReceiptRef
	return nil
}
