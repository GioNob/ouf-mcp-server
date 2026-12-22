package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type TableReviewItem struct {
	InvalidCount                      *int64 `json:"-"`
	Ordinal                           int
	Name, AccessLabel, OriginalIntent string
	Disposition                       TableDisposition
	Effect                            TableReviewEffect
	Search                            TableWorkState `json:"-"`
}

func (s TableWorkState) CanReformulate(intent string, now time.Time) bool {
	words := strings.Fields(intent)
	if len(s.SearchedIntents) > 0 && s.csvRepeated(intent) {
		return false
	}
	return len(words) > 0 && len(words) <= 3 && len(intent) <= 256 && (s.SearchCatalog != "" || !strings.EqualFold(s.Intent, intent)) && s.RemainingSearches(now) > 0
}

func (s TableWorkState) RemainingSearches(now time.Time) int {
	if s.Reformulations >= MaxColumnReformulations || retryBudget(func() time.Time { return now }, s.Attempts, s.Started).Action() != orchestration.Proceed {
		return 0
	}
	return MaxColumnReformulations - s.Reformulations
}

type TableVerifiedPublication struct {
	Ordinal      int            `json:"ordinal"`
	ArtifactType string         `json:"artifactType"`
	Publication  PublishedMatch `json:"publication"`
}

type TableMappingStore interface {
	TableConfirmationItems(context.Context, Scope, string, string, int64) (TableDraft, []TableReviewItem, error)
	ReadConfirmedTableMapping(context.Context, Scope, string, string) (json.RawMessage, error)
}

func (w BatchWorker) VerifyTableMapping(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) ([]TableVerifiedPublication, error) {
	return w.verifyTableMapping(ctx, i, sum, d, items, nil, nil)
}

// Only exact, previously verified publication identities on this frozen
// proposal may be skipped. Never reuse evidence across a new proposal.
var errCSVPublicationGone = errors.New("CSV_PUBLICATION_GONE")

const CSVTermUnverifiable = "CSV_TERM_UNVERIFIABLE"

type csvUnverifiableTerm struct {
	ordinal int
	term    string
}

func (e *csvUnverifiableTerm) Error() string { return CSVTermUnverifiable }

func (w BatchWorker) verifyTableMapping(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, verified []string, checkpoint func(string) error) ([]TableVerifiedPublication, error) {
	verification := []TableVerifiedPublication{}
	checked := map[string]bool{}
	for _, key := range verified {
		checked[key] = true
	}
	verify := func(ordinal int, p PublishedMatch, typ string) error {
		if !ValidTableReference(p.SemanticID) || p.SemanticVersion == "" || !CanonicalUUID(p.RevisionID) || !CanonicalUUID(p.PublicationSetID) {
			return ErrProfile
		}
		key := Digest([]any{typ, p.SemanticID, p.SemanticVersion, p.RevisionID, p.PublicationSetID})
		if checked[key] {
			verification = append(verification, TableVerifiedPublication{ordinal, typ, p})
			return nil
		}
		args := map[string]any{"semanticId": p.SemanticID, "revisionId": p.RevisionID, "publicationSetId": p.PublicationSetID}
		result, err := w.executeTableReview(ctx, i, sum, &d.Start, "semantic.get", args, "", ErrUnavailable, false)
		if err != nil && liveCSV(d.Start.CSV) && catalogConflict(result.Observation) {
			return errCSVPublicationGone
		}
		if err != nil {
			return err
		}
		if csv := d.Start.CSV; csv != nil && !csv.published(result.Body, p, typ) {
			return ErrProfile
		}
		var verified struct {
			PublishedMatch
			ArtifactType, Status, LifecycleStatus string
		}
		if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &verified) != nil ||
			verified.SemanticID != p.SemanticID || verified.RevisionID != p.RevisionID || verified.PublicationSetID != p.PublicationSetID ||
			verified.SemanticVersion != p.SemanticVersion || verified.ArtifactType != typ ||
			(verified.Status != "ACTIVE" && verified.LifecycleStatus != "ACTIVE") {
			return ErrProfile
		}
		if liveCSV(d.Start.CSV) {
			// The private exact receipt proves membership. The established
			// consultation view supplies the label used by the human card.
			detail := w
			detail.csvTermDetail = true
			result, err = detail.executeTableReview(ctx, i, sum, &d.Start, "semantic.get", args, "", ErrUnavailable, false)
			if err != nil && catalogConflict(result.Observation) {
				return errCSVPublicationGone
			}
			if err != nil {
				return err
			}
			var term csvCatalogTerm
			if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &term) != nil {
				return ErrProfile
			}
			publication := term.publication()
			if !samePublication(&p, &publication) || term.ArtifactType != typ || term.Status != "ACTIVE" {
				return ErrProfile
			}
			if !term.reviewable() && !slices.ContainsFunc(items, func(item TableReviewItem) bool {
				return item.Ordinal == ordinal && item.Disposition.confirmedAbsent(p)
			}) {
				return &csvUnverifiableTerm{ordinal, p.SemanticID}
			}
		}
		if checkpoint != nil {
			if err := checkpoint(key); err != nil {
				return err
			}
		}
		checked[key] = true
		verification = append(verification, TableVerifiedPublication{ordinal, typ, p})
		return nil
	}
	class := slices.IndexFunc(d.RowClass.Candidates, func(c TableClassCandidate) bool { return c.ClassRef == d.RowClass.ClassRef })
	if class < 0 || d.RowClass.Candidates[class].Publication == nil ||
		d.RowClass.Candidates[class].Publication.SemanticID != d.RowClass.ClassRef {
		return nil, ErrTableAssessmentExpired
	}
	if err := verify(-1, *d.RowClass.Candidates[class].Publication, "CLASS"); err != nil {
		return nil, err
	}
	resolved := map[string]PublishedMatch{}
	if d.SemanticReviewRequired && d.SemanticBatchID != "" {
		for _, batchID := range append(slices.Clone(d.PriorSemanticBatchIDs), d.SemanticBatchID) {
			if err := w.tableBatchPublications(ctx, i, sum, d, batchID, resolved); err != nil {
				return nil, err
			}
		}
	}
	for _, item := range items {
		var pin PublishedMatch
		if liveCSV(d.Start.CSV) && item.Disposition.Preferred != nil {
			for _, term := range item.Disposition.Preferred.Terms {
				p, ok := d.Start.CSV.livePublication(term.Published, term.SemanticID)
				if !ok || p == nil {
					return nil, ErrProfile
				}
				if err := verify(item.Ordinal, *p, term.ArtifactType); err != nil {
					return nil, err
				}
			}
		}
		switch item.Disposition.Kind {
		case "EXCLUDE", "NATIVE_KEY":
			continue
		case "GROUP":
			group := item.Disposition.Group
			if group == nil || !group.Valid(item.Ordinal, d.RowClass.ClassRef) || !group.Executable() {
				return nil, ErrTableMappingUnsupported
			}
			pin = *group.Publication
		case "CODELIST":
			candidate := item.Disposition.Preferred
			if candidate == nil || candidate.Codelist == nil || !candidate.Codelist.Executable() {
				return nil, ErrTableMappingUnsupported
			}
			list := candidate.Codelist
			if err := verify(item.Ordinal, *list.Vocabulary, "VOCABULARY"); err != nil {
				return nil, err
			}
			if err := verify(item.Ordinal, *list.ValueMap, "VALUE_MAP"); err != nil {
				return nil, err
			}
			pin = *list.Property
		case "PUBLISHED":
			if item.Disposition.Publication == nil {
				return nil, ErrProfile
			}
			pin = *item.Disposition.Publication
		case "CANDIDATE", "PROPOSE":
			if item.Effect.Stage != "DONE" {
				return nil, ErrConflict
			}
			if item.Effect.Publication != nil {
				pin = *item.Effect.Publication
			} else {
				pin = resolved[item.Effect.RevisionID]
			}
			if pin.RevisionID == "" || pin.RevisionID != item.Effect.RevisionID {
				return nil, ErrConflict
			}
		default:
			return nil, ErrTableMappingUnsupported
		}
		if err := verify(item.Ordinal, pin, "PROPERTY"); err != nil {
			return nil, err
		}
	}
	return verification, nil
}

func (w BatchWorker) tableBatchPublications(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, batchID string, resolved map[string]PublishedMatch) error {
	for offset := 0; offset < 1024; {
		args := map[string]any{"reviewBatchId": batchID, "itemsOffset": offset}
		result, err := w.executeTableReview(ctx, i, sum, &d.Start, "semantic.proposal.read", args, "", ErrConflict, false)
		if err != nil {
			return err
		}
		var batch struct {
			Kind, State, ReviewContextRef, ReviewBatchID string
			NextItemsOffset                              *int
			Items                                        []struct {
				RevisionID, SemanticID, ItemState string
				Publication                       *PublishedMatch
			}
		}
		if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &batch) != nil ||
			batch.Kind != "REVIEW_BATCH" || (batch.State != "DECIDED" && (batchID == d.SemanticBatchID || batch.State != "EXPIRED")) || batch.ReviewContextRef != d.AnalysisID ||
			batch.ReviewBatchID != batchID || len(batch.Items) > 64 {
			return ErrConflict
		}
		for _, item := range batch.Items {
			if batch.State == "DECIDED" && item.Publication != nil && (item.ItemState == "PUBLISHED" || item.ItemState == "ACTIVE") && !strings.Contains(item.SemanticID, "@") {
				p := *item.Publication
				p.RevisionID, p.SemanticID = item.RevisionID, item.SemanticID
				resolved[item.RevisionID] = p
			}
		}
		if batch.NextItemsOffset == nil {
			break
		}
		if *batch.NextItemsOffset <= offset || *batch.NextItemsOffset != offset+len(batch.Items) {
			return ErrProfile
		}
		offset = *batch.NextItemsOffset
	}
	return nil
}

type TableCompiledMapping struct {
	TargetClassIRI string           `json:"targetClassIri"`
	UnitProfileRef *UnitProfileRef  `json:"unitProfileRef"`
	SemanticRefs   []string         `json:"semanticRefs"`
	KeyFields      []string         `json:"sourceObjectKeyFields"`
	Fields         []map[string]any `json:"fields"`
	Compositions   []map[string]any `json:"compositions,omitempty"`
}

const TableSupportedIdentity = "identity"

func CompileTableMapping(d TableDraft, items []TableReviewItem, proof []TableVerifiedPublication) (TableCompiledMapping, error) {
	out := TableCompiledMapping{TargetClassIRI: d.RowClass.ClassRef, UnitProfileRef: d.ProfileRef, KeyFields: []string{}}
	if len(proof) == 0 || proof[0].Ordinal != -1 || proof[0].Publication.SemanticID != d.RowClass.ClassRef || d.ProfileRef == nil {
		return out, ErrConflict
	}
	refs := map[string]bool{}
	addRef := func(pin PublishedMatch) {
		ref := pin.SemanticID + "@" + pin.SemanticVersion
		if !refs[ref] {
			out.SemanticRefs = append(out.SemanticRefs, ref)
			refs[ref] = true
		}
	}
	addRef(proof[0].Publication)
	byOrdinal := map[int]map[string]PublishedMatch{}
	for _, p := range proof[1:] {
		if byOrdinal[p.Ordinal] == nil {
			byOrdinal[p.Ordinal] = map[string]PublishedMatch{}
		}
		byOrdinal[p.Ordinal][p.ArtifactType] = p.Publication
	}
	itemsByOrdinal := map[int]TableReviewItem{}
	for _, item := range items {
		itemsByOrdinal[item.Ordinal] = item
	}
	groups := map[string]bool{}
	names := map[string]bool{}
	for _, item := range items {
		if item.Name == "" || len([]rune(item.Name)) > 256 || names[item.Name] {
			return out, ErrTableMappingUnsupported
		}
		names[item.Name] = true
		label := item.AccessLabel
		switch label {
		case "OPEN", "ANONYMOUS", "PERSONAL", "SENSITIVE", "RESTRICTED":
		default:
			label = "RESTRICTED"
		}
		field := map[string]any{"fieldName": item.Name, "extractionDecision": "INCLUDE", "dataAccessLabel": label}
		switch item.Disposition.Kind {
		case "EXCLUDE":
			field["extractionDecision"] = "EXCLUDE"
		case "NATIVE_KEY":
			if item.Disposition.KeyEvidence == nil || !item.Disposition.KeyEvidence.FullUnique() {
				return out, ErrTableMappingUnsupported
			}
			out.KeyFields = append(out.KeyFields, item.Name)
		case "GROUP":
			g := item.Disposition.Group
			pin, ok := byOrdinal[item.Ordinal]["PROPERTY"]
			if g == nil || !ok || !g.Executable() || !g.Valid(item.Ordinal, d.RowClass.ClassRef) || g.Publication.RevisionID != pin.RevisionID {
				return out, ErrTableMappingUnsupported
			}
			if !groups[g.Ref] {
				composition, err := compileTableGroup(*g, itemsByOrdinal)
				if err != nil {
					return out, err
				}
				out.Compositions = append(out.Compositions, composition)
				groups[g.Ref] = true
				addRef(pin)
			}
		case "CODELIST":
			candidate := item.Disposition.Preferred
			if candidate == nil || candidate.Codelist == nil || !candidate.Codelist.Executable() {
				return out, ErrTableMappingUnsupported
			}
			listing := candidate.Codelist
			property, vocab, valueMap := byOrdinal[item.Ordinal]["PROPERTY"], byOrdinal[item.Ordinal]["VOCABULARY"], byOrdinal[item.Ordinal]["VALUE_MAP"]
			if property.RevisionID != listing.Property.RevisionID || vocab.RevisionID != listing.Vocabulary.RevisionID ||
				valueMap.RevisionID != listing.ValueMap.RevisionID {
				return out, ErrConflict
			}
			field["targetPropertyIri"], field["transform"] = property.SemanticID, "VALUE_MAP_V1"
			field["transformParams"] = map[string]string{"valueMapRef": valueMap.SemanticID + "@" + valueMap.PublicationSetID}
			addRef(property)
			addRef(vocab)
			addRef(valueMap)
		case "PUBLISHED", "CANDIDATE", "PROPOSE":
			pin, ok := byOrdinal[item.Ordinal]["PROPERTY"]
			if !ok {
				return out, ErrConflict
			}
			candidate := item.Disposition.Preferred
			if candidate != nil && (len(candidate.Path) != 1 || candidate.SubjectRef != d.RowClass.ClassRef ||
				candidate.Transform.ID != TableSupportedIdentity || candidate.Transform.Version != 1) {
				return out, ErrTableMappingUnsupported
			}
			if candidate == nil && item.Disposition.Kind == "PROPOSE" && item.Effect.RevisionID == "" {
				return out, ErrTableMappingUnsupported
			}
			field["targetPropertyIri"], field["transform"] = pin.SemanticID, "IDENTITY"
			addRef(pin)
		default:
			return out, ErrTableMappingUnsupported
		}
		out.Fields = append(out.Fields, field)
	}
	return out, nil
}

func compileTableGroup(g TableGroup, items map[int]TableReviewItem) (map[string]any, error) {
	inputs := make([]map[string]any, 0, len(g.Members))
	for _, member := range g.Members {
		item, ok := items[member.Ordinal]
		if !ok || item.Disposition.Kind != "GROUP" || item.Disposition.GroupRef != g.Ref || item.Disposition.Role != member.Role {
			return nil, ErrConflict
		}
		role := member.Role
		if g.Transform.ID == "TEXT_JOIN_V1" {
			role = "part"
		}
		inputs = append(inputs, map[string]any{"role": role, "fieldName": item.Name, "reader": member.Reader})
	}
	args := g.Transform.Args
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	return map[string]any{"kind": "CONSTRUCTOR", "targetPropertyIri": g.Publication.SemanticID, "dataAccessLabel": "RESTRICTED",
		"constructorId": g.Transform.ID, "inputs": inputs, "params": args}, nil
}

func (w BatchWorker) currentTableCatalog(job TableWork) bool {
	return job.Start.CurrentCatalog(job.CatalogHash)
}
