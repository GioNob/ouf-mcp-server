package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Chat supplies interpretations, not a basis, a publication or a verdict.
type CSVReading struct {
	ValueMaps []json.RawMessage   `json:"valueMaps,omitempty"`
	Grain     string              `json:"grain"`
	Dataset   string              `json:"dataset,omitempty"` // Private copy for the legacy command digest only.
	Key       []string            `json:"key,omitempty"`
	Reason    string              `json:"reason"`
	Answer    string              `json:"answer,omitempty"`
	Groups    []CSVGroup          `json:"groups,omitempty"`
	Nodes     json.RawMessage     `json:"nodes,omitempty"`
	Fields    map[string]CSVField `json:"fields,omitempty"`
}
type CSVField struct {
	Target          json.RawMessage `json:"target,omitempty"`
	Reader          string          `json:"reader,omitempty"`
	Constructor     json.RawMessage `json:"constructor,omitempty"`
	Transformations []string        `json:"transformations,omitempty"`
	NativeList      json.RawMessage `json:"nativeList,omitempty"`
	Codelist        json.RawMessage `json:"codelist,omitempty"`
	Node            string          `json:"node,omitempty"`
	Reason          string          `json:"reason,omitempty"`
	DependsOn       []string        `json:"dependsOn,omitempty"`
}
type CSVCondition struct {
	Field string   `json:"field"`
	In    []string `json:"in"`
}
type CSVGroup struct {
	ID       string         `json:"id"`
	Action   string         `json:"action"`
	When     []CSVCondition `json:"when"`
	Key      []string       `json:"key,omitempty"`
	Scope    string         `json:"scope,omitempty"`
	ClassIRI string         `json:"classIri,omitempty"`
	Reason   string         `json:"reason"`
}
type CSVFeedback struct {
	Section string `json:"section"`
	Target  string `json:"target"`
	Comment string `json:"comment"`
}

const (
	CSVPrepared  = "PREPARED"
	CSVUncertain = "SENT_UNCERTAIN"
	// Delivery is persisted independently of the public verification phase.
	DeliveryPrepared    = "PREPARATA"
	DeliveryUncertain   = "INVIATA CON ESITO INCERTO"
	CSVReceived         = "RICEVUTA"
	DeliveryRefused     = "RIFIUTATA PRIMA DELL'EFFETTO"
	CSVRefused          = "REJECTED_BEFORE_EFFECT"
	CSVExecutionBlocked = "EXECUTION_BLOCKED"
)

type CSVRevision struct {
	TermHistory                   map[string]CSVTermBatch `json:",omitempty"`
	Recoveries                    []CSVTermRecovery       `json:",omitempty"`
	Terms                         *CSVTerms               `json:"-"`
	Reading                       *CSVReading             `json:",omitempty"`
	DraftRevision                 int64                   `json:",omitempty"`
	Repeated                      []CSVNodeKey            `json:",omitempty"`
	NodeChoices                   *CSVNodeChoices         `json:"-"`
	Access                        *csvAccessHistory       `json:",omitempty"`
	Delivery                      string
	Serial                        int64
	Dispatches                    int
	DispatchOpen, EarlierUnknown  bool
	Verified                      []string
	AssessmentRevision            int64 `json:",omitempty"`
	LastPublication               string
	Correction                    *CSVRevision `json:",omitempty"`
	PublicationRef, CanonicalType string
	PreviousPin                   *CSVPin `json:",omitempty"`
	ReplacementPin                *CSVPin `json:"-"`
	// Links are obtained from a fresh owner read, never from a saved challenge.
	ReviewURL                                         string    `json:"-"`
	ReviewEnd                                         time.Time `json:"-"`
	ChallengeRenewable                                bool
	Started, Due                                      time.Time
	Attempts                                          int
	Revision, OwnerVersion                            int64
	State, CommandKey, Intent, BasisHash, RequestHash string
	Basis                                             json.RawMessage
	Feedback                                          []CSVFeedback
	Recheck, Nodes, Reasons                           []string
	Receipt                                           string
}

// Serial fences progress updates within the same local proposal.
func (r CSVRevision) NewProposal() bool {
	return r.State == CSVPrepared && r.Serial == 0 && r.Delivery == DeliveryPrepared
}
func (r CSVRevision) NextRevision() int64 {
	if r.State == CSVRefused {
		return r.Revision
	}
	return r.Revision + 1
}

func (r CSVRevision) CanAdvance(next CSVRevision) bool {
	// A proven refusal consumes no owner revision. Rebinding its version
	// must leave the refused command and its entire checkpoint intact.
	if r.State == CSVRefused && next.State == r.State && r.Delivery == DeliveryRefused && r.Reading != nil && !r.DispatchOpen && next.OwnerVersion > r.OwnerVersion && next.Serial == r.Serial+1 {
		r.OwnerVersion, r.Serial = next.OwnerVersion, next.Serial
		return Digest(r) == Digest(next)
	}
	progress := r.transition(next.State)
	if r.Delivery != "" {
		if next.Serial != r.Serial+1 || !next.Started.Equal(r.Started) || next.Dispatches < r.Dispatches || next.Dispatches > r.Dispatches+1 || next.Attempts < r.Attempts || next.Attempts > r.Attempts+1 || len(next.Verified) < len(r.Verified) || !slices.Equal(next.Verified[:len(r.Verified)], r.Verified) {
			return false
		}
		// The verification phase can advance only after an owner receipt.
		switch next.State {
		case CSVPrepared:
			if next.Delivery != DeliveryPrepared || r.State == CSVUncertain && (next.EarlierUnknown || next.Attempts != r.Attempts+1) {
				return false
			}
		case CSVUncertain:
			if next.Delivery != DeliveryUncertain {
				return false
			}
		case CSVRefused:
			if next.Delivery != DeliveryRefused {
				return false
			}
		case "HELD":
			unsent := r.DispatchOpen && !r.EarlierUnknown && !next.DispatchOpen && next.Delivery == DeliveryPrepared
			if next.Delivery != r.Delivery && !unsent {
				return false
			}
		default:
			if next.Delivery != CSVReceived || r.Delivery != DeliveryUncertain && r.Delivery != CSVReceived {
				return false
			}
		}
		if next.State == r.State && (r.State == CSVPrepared || r.State == CSVUncertain) {
			// A fenced lease renewal or an active ledger replay reopens the
			// same slot without consuming a second transport attempt.
			sameSlot := r.DispatchOpen && next.DispatchOpen && r.State == CSVUncertain && next.Dispatches == r.Dispatches && next.EarlierUnknown == r.EarlierUnknown && !next.Due.IsZero()
			progress = sameSlot || len(next.Verified) > len(r.Verified) || next.Dispatches == r.Dispatches+1
		}
	}
	if r.State == "VISIBLE" && next.State == r.State && next.OwnerVersion > r.OwnerVersion {
		progress = true
	}
	if r.State == "IN_REVIEW" && next.State == r.State {
		progress = next.OwnerVersion > r.OwnerVersion || next.OwnerVersion == r.OwnerVersion && next.ChallengeRenewable && !r.ChallengeRenewable
	}
	if r.observing() {
		progress = progress || next.State == "HELD" || next.State == r.State && next.Attempts == r.Attempts+1
	}
	if next.CommandKey != r.CommandKey || next.Intent != r.Intent || next.RequestHash != r.RequestHash || next.OwnerVersion < r.OwnerVersion || r.PublicationRef != "" && (r.PublicationRef != next.PublicationRef || r.CanonicalType != next.CanonicalType) {
		return false
	}
	if next.Revision != r.Revision {
		return r.accessAdvance(next)
	}
	if !r.sameAccess(next) {
		return false
	}
	if r.State == "VERIFYING" && r.Access != nil && next.State != "VERIFYING" && next.State != "HELD" && next.State != "STALE" {
		progress = next.OwnerVersion > r.OwnerVersion && next.attestedProgress()
	}
	if r.Access != nil && next.State == r.State && (r.State == "VERIFYING" || r.State == "PASS") && next.Due.After(r.Due) {
		progress = true
	}
	return progress && next.BasisHash == r.BasisHash
}

// CSVEditable is shared by the draft, assessment and locked proposal paths.
func CSVEditable(state string) bool {
	return state == CSVRefused || state == "CHANGES_REQUESTED" || state == "BLOCKED" || state == "STALE"
}

func (r CSVRevision) Admit(key, intent string) error {
	if key == r.CommandKey {
		if r.Intent != intent {
			return ErrKeyReuse
		}
		return nil
	}
	if !CSVEditable(r.State) {
		return ErrConflict
	}
	return nil
}

func (s csvSource) identity(groups []CSVGroup) (map[string]bool, error) {
	return s.groupKeys(groups, false)
}

func (s csvSource) groupKeys(groups []CSVGroup, local bool) (map[string]bool, error) {
	keys, ids := map[string]bool{}, map[string]bool{}
	var marginal error
	for _, g := range groups {
		if ids[g.ID] || strings.TrimSpace(g.Reason) == "" {
			return nil, ErrInvalid
		}
		ids[g.ID] = true
		for _, condition := range g.When {
			if s.Projection.Columns[condition.Field].Type == "" {
				return nil, ErrProfile
			}
		}
		if g.Action == "EXCLUDE" {
			continue
		}
		if len(g.Key) < 1 || len(g.Key) > 3 || g.Scope != "LOT" {
			return nil, ErrInvalid
		}
		// A unique raw component can lose uniqueness after trim. Only
		// Semantic can decide minimality of a local tuple.
		seen := map[string]bool{}
		for _, k := range g.Key {
			col, ok := s.Observed.Columns[k]
			unique := col.DistinctCount == s.Observed.RowCount
			invalidCount := len(g.Key) == 1 && !unique || !local && len(g.Key) > 1 && unique
			if !ok || seen[k] {
				return nil, ErrProfile
			}
			if len(groups) == 1 && len(g.When) == 0 && (col.NullCount != 0 || invalidCount) {
				marginal = ErrProfile
			}
			keys[k], seen[k] = true, true
		}
	}
	if len(keys) == 0 {
		return nil, ErrProfile
	}
	// A non-nil key set has valid bindings. Let the caller diagnose missing
	// properties before reporting marginal counts on an unresolved key.
	return keys, marginal
}

type csvObject = map[string]any

const CSVKeyPropertyRequired = "CSV_KEY_PROPERTY_REQUIRED"

// Keep the diagnostic separate from profile drift. Only the column and
// executable corrections may leave the authorized snapshot.
type CSVKeyPropertyError struct {
	Column                       string
	Ordinal                      int
	ReviewID, Intent, OtherClass string
	OtherPlan                    *CSVReading
	LocalPlan                    *CSVReading
}

func (*CSVKeyPropertyError) Error() string { return CSVKeyPropertyRequired }

func (e *CSVKeyPropertyError) alternatives(d TableDraft, items []TableReviewItem, reading CSVReading, prev *CSVRevision) {
	e.ReviewID = d.ReviewID
	item := items[e.Ordinal]
	if d.Start.CSV.allowsLocal() && canChooseLocal(item) {
		local := reading
		local.Fields = make(map[string]CSVField, len(reading.Fields)+1)
		for name, f := range reading.Fields {
			local.Fields[name] = f
		}
		for name := range reading.unresolvedKeys(items) {
			local.Fields[name] = CSVField{Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}
		}
		if _, err := BuildCSV(d, items, local, prev); err == nil {
			e.LocalPlan = &local
		}
	}
	if d.RowClass.ClassRef != "" {
		for _, intent := range []string{"identificativo", "codice identificativo", "identifier"} {
			if item.Search.CanReformulate(intent, time.Now()) && !strings.EqualFold(intent, ColumnIntent(item.Name)) {
				e.Intent = intent
				break
			}
		}
	}
	for _, c := range d.RowClass.Candidates {
		if c.ClassRef != d.RowClass.ClassRef && d.Start.CSV.UsableClass(c) {
			e.OtherClass = c.ClassRef
			break
		}
	}
	// Try one locally unique published field in place of the missing
	// key. Never infer joint uniqueness or rewrite conditional groups.
	if len(reading.Key) != 1 {
		return
	}
	src := d.Start.CSV.snapshot()
	for _, candidate := range items {
		col := src.Observed.Columns[candidate.Name]
		if candidate.Ordinal == e.Ordinal || candidate.Disposition.Kind != "PUBLISHED" || candidate.Disposition.Publication == nil || col.NullCount != 0 || col.DistinctCount != src.Observed.RowCount {
			continue
		}
		reading.Key = []string{candidate.Name}
		if _, err := BuildCSV(d, items, reading, prev); err == nil {
			e.OtherPlan = &reading
			break
		}
	}
}

func csvTarget(node, role, iri string) csvObject {
	return csvObject{"node": node, "propertyIri": iri, "role": role, "direction": "FORWARD"}
}
func csvLeaf(item TableReviewItem, f CSVField, key bool, policy string) (csvObject, error) {
	d := item.Disposition
	label := item.AccessLabel
	if label == "" {
		label = "RESTRICTED"
	}
	if f.DependsOn == nil {
		f.DependsOn = []string{}
	}
	if f.Node == "" {
		f.Node = "record"
	}
	role := "PROPERTY"
	if f.Node == "dataset" {
		if d.Kind == "CODELIST" || len(f.NativeList) != 0 {
			return nil, ErrInvalid
		}
		role = "METADATA"
	}
	if key {
		role = "IDENTITY"
		if d.Publication == nil || d.Kind != "PUBLISHED" && d.Kind != "NATIVE_KEY" {
			return nil, &CSVKeyPropertyError{Column: item.Name, Ordinal: item.Ordinal}
		}
		if f.Node != "record" {
			return nil, ErrInvalid
		}
	}
	reason := strings.TrimSpace(d.Reason)
	if reason == "" {
		reason = d.ReasonCode
	}
	if d.Kind == "EXCLUDE" && strings.TrimSpace(d.Reason) == "" {
		return nil, ErrInvalid
	}
	if f.Reason != "" {
		reason = f.Reason
	}
	leaf := csvObject{"field": item.Name, "dependsOn": f.DependsOn, "dataAccessLabel": label, "accessReason": "Classificazione del profilo o restrizione cautelativa.", "evidenceRefs": []string{"file"}}
	if policy != "" {
		if policy != csvAccessPolicy || label != "RESTRICTED" && label != "OPEN" && label != "ANONYMOUS" {
			return nil, ErrInvalid
		}
		leaf["dataAccessLabel"], leaf["accessReason"], leaf["policyRef"] = "RESTRICTED", csvRestrictedReason, policy
	}
	alternatives := []csvObject{}
	seen := map[string]bool{}
	for _, a := range d.Alternatives {
		if a.TermRef == "" || seen[a.TermRef] || d.Publication != nil && a.TermRef == d.Publication.SemanticID {
			continue
		}
		seen[a.TermRef] = true
		alternatives = append(alternatives, csvObject{"target": csvTarget(f.Node, role, a.TermRef), "fact": item.Name, "scope": "LOT", "unknown": "Compatibilità da verificare", "reason": "Alternativa della discovery " + strings.Join(a.ReasonCodes, ", ")})
	}
	leaf["alternatives"] = alternatives
	if len(f.NativeList) != 0 && previewObject(f.NativeList)["kind"] == "LIST" {
		if key || f.Reader != "" && f.Reader != "IDENTITY" || len(f.Transformations)+len(f.Constructor)+len(f.Codelist) != 0 ||
			d.Kind != "PUBLISHED" && d.Kind != "OPEN" && d.Kind != "CANDIDATE" {
			return nil, ErrInvalid
		}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "IDENTITY"
		leaf["nativeList"], leaf["target"] = f.NativeList, csvTarget(f.Node, "CONCEPT", csvListIdentifier)
		leaf["alternatives"], leaf["reason"] = []csvObject{}, "Identificativo della lista locale."
		if f.Reason != "" {
			leaf["reason"] = f.Reason
		}
		return leaf, nil
	}
	switch d.Kind {
	case "CODELIST":
		c := d.Preferred
		if key || c == nil || c.Codelist == nil || !c.Codelist.Executable() || len(f.Codelist) == 0 {
			return nil, ErrProfile
		}
		list := c.Codelist
		meta := previewObject(f.Codelist)
		ref := fmt.Sprintf("assessment-%d", item.Ordinal)
		if meta["assessmentRef"] != c.AssessRef || meta["evidenceRef"] != ref || meta["codelistRef"] != list.CodelistRef || meta["propertyIri"] != list.Property.SemanticID {
			return nil, ErrProfile
		}
		leaf["evidenceRefs"] = []string{"file", ref}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "VALUE_MAP_V2"
		leaf["target"] = csvTarget(f.Node, "CONCEPT", list.Property.SemanticID)
		leaf["codelist"], leaf["valueMapRef"] = f.Codelist, list.ValueMap.SemanticID+"@"+list.ValueMap.PublicationSetID
		if reason == "" {
			reason = "Vocabolario controllato verificato dalla discovery."
		}
	case "PUBLISHED", "NATIVE_KEY":
		if d.Publication == nil {
			return nil, ErrProfile
		}
		if reason == "" {
			reason = "Proprietà pubblicata selezionata dalla discovery."
		}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "IDENTITY"
		if f.Reader != "" {
			leaf["reader"] = f.Reader
		}
		if len(f.NativeList) > 0 {
			if key {
				return nil, ErrInvalid
			}
			role = "CONCEPT"
			leaf["nativeList"] = f.NativeList
		}
		if len(f.Constructor) > 0 {
			leaf["constructor"] = f.Constructor
		}
		if len(f.Transformations) > 0 {
			leaf["transformations"] = f.Transformations
		}
		leaf["target"] = csvTarget(f.Node, role, d.Publication.SemanticID)
		if c := d.Preferred; c != nil {
			if c.Verdict != "FIT" || c.TermRef != d.Publication.SemanticID || c.Origin.TermRef != d.Publication.RevisionID && !c.matchesCSVPublication(d.Publication) {
				return nil, ErrProfile
			}
			leaf["evidenceRefs"] = []string{"file", fmt.Sprintf("assessment-%d", item.Ordinal)}
		}
	case "EXCLUDE", "OPEN", "CANDIDATE", "PROPOSE":
		if key || len(f.DependsOn) > 0 || f.Node != "record" || f.Reader != "" || len(f.Constructor)+len(f.Transformations)+len(f.Codelist)+len(f.NativeList) > 0 {
			return nil, ErrProfile
		}
		if reason == "" {
			reason = "Nessuna destinazione pubblicata verificata."
		}
		leaf["action"], leaf["verdict"] = "EXCLUDE", "ABSTAIN"
	default:
		return nil, ErrTableMappingUnsupported
	}
	leaf["reason"] = reason
	return leaf, nil
}

// OriginalProperty recovers the publication of this exact assessed option,
// even if a later candidate was examined before the preferred one was chosen.
func (b CSVBinding) OriginalProperty(c TableCandidate, sources []TableWorkOption) *PublishedMatch {
	for _, s := range sources {
		if p := s.Publication; p != nil && b.accepts(*p) && p.SemanticID == s.TermRef && s.TermRef == c.TermRef && c.Origin.TermRef == p.RevisionID {
			return p
		}
	}
	return nil
}

// An unclassified vocabulary is not evidence for a concept or a value map.
// Keep only the published property and pass it through the ordinary final
// publication check. Work on a copy so the discovery checkpoint is intact.
func (b CSVBinding) originalValue(item TableReviewItem) TableReviewItem {
	d := &item.Disposition
	if len(b.Pin.Classifications) > 0 || d.Kind == "EXCLUDE" || d.Kind != "CODELIST" && (d.Preferred == nil || d.Preferred.Codelist == nil) {
		return item
	}
	if d.Publication == nil && d.Preferred != nil && d.Preferred.Codelist != nil {
		p := d.Preferred.Codelist.Property
		if p != nil && b.accepts(*p) && (d.Preferred.TermRef == "" || d.Preferred.TermRef == p.SemanticID) {
			d.Publication = p
		}
	}
	d.Preferred = nil
	if d.Publication == nil {
		d.Kind = "OPEN"
		d.Reason = "Destinazione da chiarire, vocabolario non ancora verificato. Il valore resta nel file originale."
		return item
	}
	d.Kind = "PUBLISHED"
	d.Reason = "Valore originale, vocabolario non ancora verificato."
	return item
}

// BuildCSV uses the complete private checkpoint in ordinal order, never a
// truncated chat page or the historical flat mapping.
func BuildCSV(d TableDraft, items []TableReviewItem, r CSVReading, previous *CSVRevision) (CSVRevision, error) {
	return buildCSV(d, items, r, previous, false)
}

func buildCSV(d TableDraft, items []TableReviewItem, r CSVReading, previous *CSVRevision, preview bool) (CSVRevision, error) {
	var out CSVRevision
	b := d.Start.CSV
	if b == nil || d.Phase != "DRAFT" || d.Reason != "" || d.AdoptionPending || !d.Start.CurrentCatalog(d.CatalogHash) || d.Start.ID != d.AnalysisID || strings.TrimSpace(r.Grain) == "" || strings.TrimSpace(r.Reason) == "" {
		return out, ErrConflict
	}
	local := r.hasLocalChoice()
	if local && (!b.allowsLocal() || d.Start.FileContracts != rowV2Contracts()) {
		if !manifest.CSVLocalKeyEnabled() {
			return out, ErrInvalid
		}
		return out, ErrLocalKeyInvalid
	}
	if len(b.Pin.Classifications) == 0 {
		if len(r.ValueMaps) != 0 {
			return out, ErrCSVVocabulary
		}
		for _, f := range r.Fields {
			if len(f.Codelist) > 0 || f.Reader == "VALUE_MAP_V2" {
				return out, ErrCSVVocabulary
			}
		}
	}
	raw, err := json.Marshal(r)
	if local {
		if err != nil || !ValidEvidenceJSON(raw) || ValidateCSVPlanInput(previewObject(raw)) != nil {
			return out, ErrLocalKeyInvalid
		}
	} else {
		schemaInput, e := contracts.CSVReadingSchema()
		if err != nil || e != nil || !ValidEvidenceJSON(raw) || schemaInput.Validate(previewObject(raw)) != nil {
			return out, ErrInvalid
		}
	}
	src := b.snapshot()
	if len(items) != len(src.Projection.Header) {
		return out, ErrProfile
	}
	groups := r.Groups
	if len(groups) == 0 {
		g := CSVGroup{ID: "all", Action: "INCLUDE", Key: r.Key, Scope: "LOT", ClassIRI: d.RowClass.ClassRef, Reason: r.Reason}
		g.When = []CSVCondition{}
		groups = []CSVGroup{g}
	} else if len(r.Key) != 0 {
		return out, ErrInvalid
	}
	// A missing property is actionable even when local keys are disabled.
	// Verify the complete snapshot before reporting a column to the caller.
	for n, item := range items {
		if item.Ordinal != n || src.Projection.Header[n] != item.Name {
			return out, ErrProfile
		}
		if p := item.Disposition.Publication; p != nil && r.Fields[item.Name].Target == nil && !b.accepts(*p) {
			return out, ErrProfile
		}
	}
	keys, keyErr := src.groupKeys(groups, local)
	if keyErr != nil && (keys == nil || local) {
		if local {
			return out, ErrLocalKeyUsage
		}
		return out, keyErr
	}
	for name := range r.Fields {
		if src.Projection.Columns[name].Type == "" {
			if local {
				return out, ErrLocalKeyUsage
			}
			return out, ErrProfile
		}
	}
	if r.Nodes == nil {
		r.Nodes = json.RawMessage("[]")
	}
	if r.ValueMaps == nil {
		r.ValueMaps = []json.RawMessage{}
	}
	maps := map[string]string{}
	for _, v := range r.ValueMaps {
		var pin struct{ ValueMapRef, RevisionID string }
		if json.Unmarshal(v, &pin) != nil || maps[pin.ValueMapRef] != "" {
			return out, ErrProfile
		}
		maps[pin.ValueMapRef] = pin.RevisionID
	}
	usedMaps := map[string]bool{}
	leaves := make([]csvObject, len(items))
	evidence := []csvObject{{"id": "file", "kind": "OBSERVED", "ref": b.Pin.Unit.UnitRef, "detail": b.Pin.FileHash}}
	for n, item := range items {
		field := r.Fields[item.Name]
		if field.Target != nil {
			leaves[n], err = localLeaf(item, field, keys[item.Name])
			if err != nil {
				return out, err
			}
			continue
		}
		original := b.originalValue(item)
		if preview && item.Disposition.Kind != "EXCLUDE" && item.Disposition.Preferred != nil {
			// Validate shape, graph and key before any adoption. No provisional
			// publication or basis may escape this dry run.
			c := *item.Disposition.Preferred
			original.Disposition.Kind = "PUBLISHED"
			original.Disposition.Publication = &PublishedMatch{SemanticID: c.TermRef, RevisionID: c.Origin.TermRef}
		} else if liveCSV(b) && item.Disposition.Kind != "EXCLUDE" {
			if c := item.Disposition.Preferred; c != nil && c.Verdict == "FIT" && (original.Disposition.Kind == "OPEN" || original.Disposition.Kind == "CANDIDATE" || !b.completeTerms(*c)) {
				return out, ErrTableAssessmentExpired
			}
		}
		if !preview && (original.Disposition.Kind != item.Disposition.Kind || original.Disposition.Preferred != item.Disposition.Preferred) {
			if field.Reader != "" && field.Reader != "IDENTITY" || len(field.NativeList)+len(field.Transformations)+len(field.Constructor) > 0 {
				return out, ErrCSVVocabulary
			}
			if original.Disposition.Kind == "OPEN" {
				if len(field.DependsOn) != 0 || field.Node != "" && field.Node != "record" {
					return out, ErrCSVVocabulary
				}
				field.Reader = ""
			}
			field.Reason = original.Disposition.Reason
		}
		item = original
		leaf, err := csvLeaf(item, field, keys[item.Name], b.Pin.AccessPolicyRef)
		if err != nil {
			return out, err
		}
		if c := item.Disposition.Preferred; c != nil && leaf["action"] == "INCLUDE" && len(leaf["evidenceRefs"].([]string)) > 1 {
			evidence = append(evidence, csvObject{"id": fmt.Sprintf("assessment-%d", n), "kind": "DECLARED", "ref": c.AssessRef, "detail": c.BindingHash})
		}
		if ref, ok := leaf["valueMapRef"].(string); ok {
			if item.Disposition.Kind != "CODELIST" || maps[ref] != item.Disposition.Preferred.Codelist.ValueMap.RevisionID {
				return out, ErrProfile
			}
			usedMaps[ref] = true
		}
		leaves[n] = leaf
	}
	if keyErr != nil {
		return out, keyErr
	}
	if len(usedMaps) != len(maps) {
		return out, ErrProfile
	}
	plan := csvObject{"grain": r.Grain, "roots": map[string]string{"record": d.RowClass.ClassRef, "dataset": csvDataset}, "groups": groups, "nodes": r.Nodes, "leaves": leaves, "valueMaps": r.ValueMaps}
	out.Revision = 1
	out.OwnerVersion = b.PracticeVersion
	if previous != nil && previous.State == CSVRefused {
		out.Revision, out.OwnerVersion = previous.Revision, previous.OwnerVersion
		previous = previous.Correction
		// The refused proposal retains the original THS request for audit.
		// It is actionable only at that exact owner revision and lock version.
		if liveCSV(b) && previous != nil && (previous.Revision+1 != out.Revision || previous.OwnerVersion != out.OwnerVersion) {
			previous = nil
		}
	}
	if previous != nil && previous.State == "CHANGES_REQUESTED" {
		out.Correction = previous
	}
	if previous != nil && (previous.State == "BLOCKED" || previous.State == "STALE") {
		out.Revision, out.OwnerVersion = previous.Revision+1, previous.OwnerVersion
	} else if previous != nil {
		if err = out.rectify(*previous, plan, src.Projection.Header, r.Answer); err != nil {
			return CSVRevision{}, err
		}
	}
	body, err := json.Marshal(csvObject{"contract": rowV2, "tenant": b.Pin.Tenant, "analysisId": b.ModelID, "revision": out.Revision, "source": b.Source, "catalog": b.Pin.Catalog, "evidence": evidence, "plan": plan})
	resolve := contracts.RowBasisSchema
	if local {
		resolve = contracts.LocalBasisSchema
	}
	schema, e := resolve()
	var obj csvObject
	if e != nil || err != nil || !ValidEvidenceJSON(body) || json.Unmarshal(body, &obj) != nil || schema.Validate(obj) != nil {
		if local {
			return CSVRevision{}, ErrLocalKeyInvalid
		}
		return CSVRevision{}, ErrInvalid
	}
	var m RowModel
	if json.Unmarshal(body, &m) != nil || m.validateProjection() != nil {
		return CSVRevision{}, ErrProfile
	}
	if local && validateProposalAccess(obj["plan"].(csvObject)) != nil {
		return out, ErrLocalKeyInvalid
	}
	if err = m.validateV2(previewObject(body)); err != nil {
		return CSVRevision{}, err
	}
	// Both INCLUDE and EXCLUDE groups read their conditions from the
	// included projection. A column in the source header is not enough.
	for _, group := range groups {
		for _, when := range group.When {
			if m.LeafByField[when.Field]["action"] != "INCLUDE" {
				return CSVRevision{}, ErrProfile
			}
		}
	}
	if err = validateCSVGraph(m); err != nil {
		return CSVRevision{}, err
	}
	if !preview && liveCSV(b) && d.Terms != nil {
		ids, _, err := csvPlanTerms(m, groups)
		if err != nil || !slices.Equal(ids, d.Terms.Required) {
			return CSVRevision{}, ErrProfile
		}
	}
	// SaveCSV increments the draft revision atomically with the new proposal.
	out.DraftRevision = d.Revision + 1
	out.Basis = body
	if preview {
		return CSVRevision{}, nil
	}
	out.BasisHash, err = rowHash(previewObject(body))
	return out, err
}

func validateCSVGraph(m RowModel) error {
	fields := map[string]RowLeaf{}
	for _, l := range m.Plan.Leaves {
		fields[l.Field] = l
	}
	state := map[string]int{}
	var visit func(string) bool
	visit = func(f string) bool {
		if state[f] != 0 {
			return state[f] == 2
		}
		l := fields[f]
		if l.Action != "INCLUDE" {
			return false
		}
		state[f] = 1
		node, _ := l.Target["node"].(string)
		if m.Plan.Roots[node] == "" && len(m.Paths[node]) == 0 {
			return false
		}
		for _, k := range l.DependsOn {
			if !visit(k) {
				return false
			}
		}
		state[f] = 2
		return true
	}
	for _, n := range m.Plan.Nodes {
		for _, step := range n.Path {
			keys, ok := step["key"].([]any)
			if !ok {
				return ErrProfile
			}
			for _, k := range keys {
				field, ok := k.(string)
				if !ok || fields[field].Action != "INCLUDE" {
					return ErrProfile
				}
			}
		}
	}
	for _, l := range m.Plan.Leaves {
		if l.Action == "INCLUDE" && !visit(l.Field) {
			return ErrProfile
		}
	}
	return nil
}

func (r *CSVRevision) rectify(prev CSVRevision, plan csvObject, header []string, answer string) error {
	if prev.State != "CHANGES_REQUESTED" || strings.TrimSpace(answer) == "" || len(prev.Feedback) == 0 {
		return ErrConflict
	}
	old, ok := previewObject(prev.Basis)["plan"].(csvObject)
	if !ok {
		return ErrProfile
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	fresh := previewObject(raw)
	fields, questions, err := r.impact(prev, old, fresh, header)
	if err != nil {
		return err
	}
	before, err := impactView(old, header)
	if err != nil {
		return err
	}
	after, err := impactView(fresh, header)
	if err != nil {
		return err
	}
	collisions := [][]string{}
	seen := map[string][]int{}
	for n, leaf := range after.Leaves {
		if leaf.Target == nil || leaf.Target["role"] == "LOCAL_KEY" {
			continue
		}
		key := Digest(leaf.Target)
		for _, j := range seen[key] {
			peer := before.Leaves[j].Target
			if peer == nil || Digest(peer) != Digest(before.Leaves[n].Target) {
				if len(collisions) >= 4096 {
					return ErrInvalid
				}
				collisions = append(collisions, []string{header[j], header[n]})
			}
		}
		seen[key] = append(seen[key], n)
	}
	r.Revision, r.OwnerVersion = prev.Revision+1, prev.OwnerVersion
	plan["change"] = csvObject{"event": "CHANGES_REQUESTED", "channel": "THS", "previousRevision": prev.Revision, "previousBasisHash": prev.BasisHash, "kind": "ERROR", "source": "THS", "question": strings.Join(questions, " "), "answer": answer, "fields": fields, "recheck": r.Recheck, "newCollisions": collisions}
	return nil
}

type impactPlan struct {
	Leaves []struct {
		Field     string
		Target    csvObject
		DependsOn []string
	}
	Groups []struct{ Key []string }
	Nodes  []struct {
		ID   string
		Path []struct{ Key []string }
	}
}

func impactView(p csvObject, header []string) (impactPlan, error) {
	var view impactPlan
	raw, err := json.Marshal(p)
	if err != nil || json.Unmarshal(raw, &view) != nil || len(view.Leaves) != len(header) || view.Groups == nil || view.Nodes == nil {
		return view, ErrProfile
	}
	for n, l := range view.Leaves {
		if l.Field != header[n] || l.DependsOn == nil {
			return view, ErrProfile
		}
	}
	for _, node := range view.Nodes {
		if node.ID == "" || len(node.Path) == 0 {
			return view, ErrProfile
		}
		for _, step := range node.Path {
			if step.Key == nil {
				return view, ErrProfile
			}
		}
	}
	return view, nil
}

// Compute the impact both when the operator's notes arrive and after edits.
func (r *CSVRevision) impact(prev CSVRevision, old, fresh csvObject, header []string) ([]string, []string, error) {
	r.Recheck, r.Nodes = nil, nil
	all := false
	for _, k := range []string{"grain", "roots", "groups", "nodes", "valueMaps"} {
		if Digest(old[k]) != Digest(fresh[k]) {
			all = true
		}
	}
	affected := map[string]bool{}
	var questions []string
	for _, f := range prev.Feedback {
		if f.Section != "FIELD" {
			all = true
		} else if !slices.Contains(header, f.Target) {
			return nil, nil, ErrProfile
		} else {
			affected[f.Target] = true
		}
		questions = append(questions, f.Comment)
	}
	fields := []string{}
	for _, f := range header {
		if all || affected[f] {
			fields = append(fields, f)
		}
	}
	before, err := impactView(old, header)
	if err != nil {
		return nil, nil, err
	}
	after, err := impactView(fresh, header)
	if err != nil {
		return nil, nil, err
	}
	oldLeaves, _ := old["leaves"].([]any)
	newLeaves, _ := fresh["leaves"].([]any)
	if len(oldLeaves) != len(header) || len(newLeaves) != len(header) {
		return nil, nil, ErrProfile
	}
	for n, v := range newLeaves {
		if Digest(v) != Digest(oldLeaves[n]) {
			affected[header[n]] = true
		}
	}
	// Close both directions across both versions, then check every key.
	graph := map[string][]string{}
	keys := []string{}
	for _, p := range []impactPlan{before, after} {
		for _, group := range p.Groups {
			keys = append(keys, group.Key...)
		}
		for _, node := range p.Nodes {
			for _, step := range node.Path {
				keys = append(keys, step.Key...)
			}
		}
		for _, leaf := range p.Leaves {
			for _, dep := range leaf.DependsOn {
				graph[dep] = append(graph[dep], leaf.Field)
				graph[leaf.Field] = append(graph[leaf.Field], dep)
			}
		}
	}
	var queue []string
	for k := range affected {
		queue = append(queue, k)
	}
	for len(queue) > 0 {
		f := queue[0]
		queue = queue[1:]
		for _, k := range graph[f] {
			if !affected[k] {
				affected[k] = true
				queue = append(queue, k)
			}
		}
	}
	for _, k := range keys {
		if affected[k] {
			all = true
		}
	}
	for _, f := range header {
		if all || affected[f] {
			r.Recheck = append(r.Recheck, f)
		}
	}
	if all {
		for _, p := range []impactPlan{before, after} {
			for _, node := range p.Nodes {
				if !slices.Contains(r.Nodes, node.ID) {
					r.Nodes = append(r.Nodes, node.ID)
				}
			}
		}
	}
	return fields, questions, nil
}
