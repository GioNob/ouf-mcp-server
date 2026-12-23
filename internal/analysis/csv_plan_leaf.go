package analysis

import (
	"fmt"
	"slices"
)

func (d TableDraft) planLeaf(r CSVReading, item TableReviewItem, key, preview bool, proofs readerProofs, receipts map[string]bool) (csvObject, []csvObject, error) {
	b, n := d.Start.CSV, item.Ordinal
	var err error
	var evidence []csvObject
	item.Disposition = item.Disposition.SafeMeanings()
	field := r.Fields[item.Name]
	if field.missingCodelist(item) {
		return nil, nil, ErrCSVVocabulary
	}
	if field.Target != nil {
		leaf, err := localLeaf(item, field, key)
		if err != nil {
			return nil, nil, err
		}
		return leaf, nil, nil
	}
	var leaf csvObject
	if field.proposed() {
		if len(r.ValueMaps) != 0 || d.RowClass.Pipeline != nil && b.Pin.reduced() && !item.Disposition.Preferred.requiresCodelist() {
			return nil, nil, ErrCSVVocabulary
		}
		binding := tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)
		leaf, err = b.proposalLeaf(item, r, binding, key, !preview, d.SnapshotDate())
	} else if preview && item.Disposition.Kind != "EXCLUDE" && item.Disposition.Preferred != nil {
		// Validate shape, graph and key before any adoption. No provisional
		// publication or basis may escape this dry run.
		c := *item.Disposition.Preferred
		provisional := b.originalValue(item.Disposition)
		provisional.Kind = "PUBLISHED"
		provisional.Publication = &PublishedMatch{SemanticID: c.TermRef, RevisionID: c.Origin.TermRef}
		leaf, err = b.resolvedLeaf(item, provisional, true, field, key)
	} else {
		if c := item.Disposition.Preferred; liveCSV(b) && item.Disposition.Kind != "EXCLUDE" && c != nil && c.Verdict == "FIT" {
			original := b.originalValue(item.Disposition)
			if original.Kind == "OPEN" || original.Kind == "CANDIDATE" || !b.completeTerms(*c) {
				return nil, nil, ErrTableAssessmentExpired
			}
		}
		leaf, err = b.csvLeaf(item, field, key)
	}
	if err != nil {
		return nil, nil, err
	}
	if !preview && leaf["action"] == "INCLUDE" {
		target := leaf["target"].(csvObject)
		// A native list always has the protocol-defined local identifier.
		if previewObject(field.NativeList)["kind"] != "LIST" {
			v := item.Disposition
			if !v.hasMeaning() || v.MeaningOptions[0].TermRef != target["propertyIri"] {
				return nil, nil, ErrConflict
			}
			leaf["reason"] = v.meaningPrefix() + leaf["reason"].(string)
		}
	}
	if c := item.Disposition.Preferred; c != nil && leaf["action"] == "INCLUDE" && len(leaf["evidenceRefs"].([]string)) > 1 {
		evidence = append(evidence, csvObject{"id": fmt.Sprintf("assessment-%d", n), "kind": "DECLARED", "ref": c.AssessRef, "detail": c.receiptHash()})
	}
	if b.Pin.reduced() && (leaf["reader"] == "INTEGER_V1" || leaf["reader"] == "DATE_ISO_V1") {
		assessment := item.Disposition.Preferred
		if b.Pin.TypedColumns == nil {
			return nil, nil, ErrProfile
		}
		if !preview {
			path, pathErr := r.assessmentPath(item, assessment)
			if pathErr != nil || assessment == nil || assessment.SubjectRef != d.RowClass.ClassRef ||
				!slices.Equal(path, assessment.Path) || r.TextOnly(item) {
				return nil, nil, ErrProfile
			}
			proof, e := proofs.evidence(n, leaf, assessment, b.Pin.TypedColumns.ProofHash)
			if e != nil || receipts[assessment.AssessRef] {
				return nil, nil, ErrProfile
			}
			receipts[assessment.AssessRef] = true
			evidence = append(evidence, proof)
		}
	}
	return leaf, evidence, nil
}
