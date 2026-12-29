package analysis

import "encoding/json"

// Verify the public basis against the proposal retained by MCP.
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
	if b.Pin.public() {
		if _, ok := closedFields(result.Binding, "basisHash", "profileHash"); !ok || json.Unmarshal(result.Binding, &binding) != nil {
			return ErrProfile
		}
		h, e := rowHash(previewObject(r.Basis))
		if e != nil || h != r.BasisHash || binding.BasisHash != h || binding.ProfileHash != b.Pin.ProfileHash || model.Contract != rowV2 || model.AnalysisID != b.ModelID || model.Revision != r.Revision || result.Status != reply.State || !r.transition(result.Status) {
			return ErrConflict
		}
		r.OwnerVersion, r.State, r.Receipt = reply.Version, result.Status, reply.VerifiedReceiptRef
		return nil
	}
	if _, ok := closedFields(result.Binding, "basisHash", "planHash", "profileHash"); !ok || json.Unmarshal(result.Binding, &binding) != nil || !unitHash.MatchString(binding.BasisHash) {
		return ErrProfile
	}
	basis, err := r.modelBasis(b.Pin.Catalog, reply.VerifiedCatalog)
	if err != nil {
		return err
	}
	plan, err := rowHash(basis["plan"])
	if err != nil || model.Contract != rowV2 || model.AnalysisID != b.ModelID || model.Revision != r.Revision ||
		binding.PlanHash != plan || binding.ProfileHash != b.Pin.ProfileHash || result.Status != reply.State || !r.transition(result.Status) {
		return ErrConflict
	}
	r.OwnerVersion, r.State, r.Receipt = reply.Version, result.Status, reply.VerifiedReceiptRef
	return nil
}
