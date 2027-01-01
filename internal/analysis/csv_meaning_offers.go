package analysis

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	csvMeaningProvisional = "CSV_MEANING_PROVISIONAL"
	meaningContract       = "ouf.csv-meaning-offers.v1"
	provisionalReason     = "Proposta provvisoria, nessuna conferma della persona."
	maxOffersBytes        = 1 << 20
)

// MeaningReviewEnabled sets the default for new practices and tool guidance.
// Existing work always uses the persisted binding.
func MeaningReviewEnabled() bool {
	return strings.EqualFold(os.Getenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED"), "true")
}
func (b *CSVBinding) ReviewMeanings() bool { return b != nil && b.MeaningReview }

type CSVMeaningOffers struct {
	Contract         string          `json:"contract"`
	PublicationSetID string          `json:"publicationSetId"`
	RuleVersion      string          `json:"ruleVersion"`
	RowClassRef      string          `json:"rowClassRef"`
	Columns          []meaningColumn `json:"columns"`
}
type meaningColumn struct {
	Ordinal  int             `json:"ordinal"`
	Use      string          `json:"use"`
	State    string          `json:"state"`
	Complete bool            `json:"complete"`
	Options  []meaningOption `json:"options"`
}
type meaningOption struct {
	OptionID   string            `json:"optionId"`
	Label      string            `json:"label"`
	Definition string            `json:"definition"`
	Path       []string          `json:"path"`
	Reasons    []string          `json:"reasons"`
	Leaf       json.RawMessage   `json:"leaf"`
	Nodes      []json.RawMessage `json:"nodes"`
	Evidence   []json.RawMessage `json:"evidence"`
}

func meaningHash(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", ErrProfile
	}
	return rowHash(previewObject(raw))
}
func (o meaningOption) hash() (string, error) {
	return meaningHash(csvObject{"leaf": o.Leaf, "nodes": o.Nodes, "evidence": o.Evidence})
}

// Trim the tail of each rank in reverse file order. Earlier offers already
// presented on unaffected columns are immutable across field corrections.
func (a *CSVMeaningOffers) bound(locked map[int]bool) error {
	data, err := json.Marshal(a)
	if err != nil {
		return ErrProfile
	}
	size := len(data)
	for rank := 5; rank > 0 && size > maxOffersBytes; rank-- {
		for i := len(a.Columns) - 1; i >= 0 && size > maxOffersBytes; i-- {
			col := &a.Columns[i]
			if col.Use == "KEY" || locked[i] || len(col.Options) != rank {
				continue
			}
			raw, _ := json.Marshal(col.Options[rank-1])
			size -= len(raw)
			if rank > 1 {
				size--
			} else {
				col.State = "EMPTY"
			}
			if col.Complete {
				size++
			}
			col.Complete = false
			col.Options = col.Options[:rank-1]
		}
	}
	if size > maxOffersBytes {
		return ErrCapacity
	}
	return nil
}

// Start from an isolated reading for each FIT. Reuse the path and
// vocabulary builders, replacing their local node handles before binding.
func meaningReading(item TableReviewItem, field CSVField) (CSVReading, error) {
	name := item.Name
	r := CSVReading{Fields: map[string]CSVField{name: field}}
	c := item.Disposition.Preferred
	if c != nil && len(c.Path) > 1 && field.Target == nil {
		if err := r.attachCSVPath(item, c); err != nil {
			return r, err
		}
		var nodes []csvObject
		if json.Unmarshal(r.Nodes, &nodes) != nil || len(nodes) != len(c.Path)-1 {
			return r, ErrProfile
		}
		parent := "record"
		path := []any{}
		for n, node := range nodes {
			path = append(path, []any{c.Path[n], c.Terms[2*n+2].SemanticID})
			h, err := rowHash(path)
			if err != nil {
				return r, err
			}
			id := "n-" + h[7:31]
			node["id"], node["parent"] = id, parent
			parent = id
		}
		r.Nodes, _ = json.Marshal(nodes)
		field.Node = parent
		r.Fields[name] = field
	}
	err := r.applyCSVPaths([]TableReviewItem{item})
	return r, err
}

// offers accepts a term still to publish or published in this very catalog.
func (b *CSVBinding) offers(raw json.RawMessage, iri string) bool {
	if len(raw) == 0 {
		return true
	}
	_, ok := b.livePublication(raw, iri)
	return ok
}

// Two parts of one key cannot share a property. taken tells the column that
// has each one, so the others go on to their next proposal.
func (d TableDraft) meaningChoices(item TableReviewItem, key bool, taken map[string]int) ([]TableDisposition, bool, error) {
	v := item.Disposition
	var search *csvColumnSearch
	if p := d.RowClass.Pipeline; p != nil {
		search = p.Columns[item.Ordinal]
	}
	complete := true
	if search != nil {
		complete = !search.Truncated
		copy := *search
		if !key {
			copy.Fits = slices.DeleteFunc(slices.Clone(copy.Fits), csvCatalogFit.foundForKey)
		} else {
			// KeyFor records the attempt even when the owner never answered.
			batch := search.Batch
			answered := batch != nil && batch.Result != nil && batch.Result.Complete && !batch.Result.More &&
				!search.Truncated && batch.Checked == len(batch.Result.Hits) &&
				strings.EqualFold(NormalizeBatchIntent(search.Intent), keyIntent)
			copy.Fits = slices.DeleteFunc(slices.Clone(copy.Fits), func(f csvCatalogFit) bool {
				if !f.Generic {
					return false
				}
				return !answered || !f.genericKey(d.RowClass.Pipeline.Journal.CatalogLabels)
			})
		}
		if len(copy.Fits) == 0 {
			return nil, complete, nil
		}
		v = copy.disposition(item)
	} else if v.hasMeaning() || v.Kind == "NATIVE_KEY" || v.Kind == "CODELIST" {
		v.Reason = provisionalReason
		if v.ReasonCode == CSVMeaningChosen {
			v.ReasonCode = csvMeaningProvisional
		}
		return []TableDisposition{v}, true, nil
	}
	mine := func(o CSVMeaningOption) int {
		if n, ok := taken[o.TermRef]; ok && n == item.Ordinal {
			return 0
		}
		return 1
	}
	if key {
		v.MeaningOptions = slices.SortedStableFunc(slices.Values(v.MeaningOptions), func(a, b CSVMeaningOption) int { return mine(a) - mine(b) })
	}
	choices := []TableDisposition{}
	for _, o := range v.MeaningOptions {
		if len(choices) == columnHits {
			complete = false
			break
		}
		sel, ok := v.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: o.AssessRef, Reason: provisionalReason}, time.Time{})
		if !ok {
			return nil, false, ErrProfile
		}
		c := sel.Preferred
		if owner, ok := taken[c.TermRef]; key && (ok && owner != item.Ordinal || len(c.Path) > 1 || c.requiresCodelist() || c.Transform.typedCSV()) {
			continue
		}
		// The terms journal may have replaced an expired receipt on this
		// precise path. An alternative never borrows another path's proof.
		if fresh := item.Disposition.Preferred; fresh != nil && item.Disposition.hasMeaning() && fresh.TermRef == c.TermRef && slices.Equal(fresh.Path, c.Path) {
			sel = csvChoice(*fresh, item.Disposition.Publication, sel.Alternatives, o.CSVMeaningText, CSVMeaningChosen, provisionalReason)
		} else if sel.Publication == nil {
			if pub, ok := d.Start.CSV.livePublication(c.Published, c.TermRef); ok && pub != nil {
				sel.Kind, sel.Publication = "PUBLISHED", pub
			}
		}
		if p := sel.Publication; p != nil && !d.Start.CSV.accepts(*p) || p == nil && !d.Start.CSV.offers(c.Published, c.TermRef) {
			// This proof belongs to a previous catalog. Say that the search
			// left something out rather than offer it unverified.
			complete = false
			continue
		}
		sel.ReasonCode = csvMeaningProvisional
		choices = append(choices, sel)
		if key {
			break
		}
	}
	return choices, complete, nil
}

// The ranked column search already explains each proposal in plain words.
func (p *CSVPipeline) explanation(n int, c *TableCandidate) *columnExplanation {
	if p == nil || p.Columns[n] == nil {
		return nil
	}
	for _, fit := range p.Columns[n].Fits {
		if fit.Candidate.TermRef == c.TermRef && slices.Equal(fit.Candidate.Path, c.Path) {
			return fit.Search
		}
	}
	return nil
}

// keptKeys lists the properties of the key columns that a correction leaves as
// the card shows them.
func (s *CSVReviewScope) keptKeys(prev *CSVRevision) map[string]int {
	kept := map[string]int{}
	if s == nil || s.grain || prev == nil || prev.MeaningOffers == nil {
		return kept
	}
	for n, col := range prev.MeaningOffers.Columns {
		if col.Use != "KEY" || s.allows(n) || len(col.Options) == 0 {
			continue
		}
		if iri, _ := propertyTarget(previewObject(col.Options[0].Leaf))["propertyIri"].(string); iri != "" {
			kept[iri] = n
		}
	}
	return kept
}

type meaningPiece struct {
	disposition TableDisposition
	field       CSVField
	leaf        csvObject
}

func (d TableDraft) compileMeaning(item TableReviewItem, field CSVField, key, preview bool, proofs readerProofs) (meaningOption, meaningPiece, error) {
	o := meaningOption{Label: tablePrefix(item.Name, 90), Path: []string{}, Reasons: []string{}, Nodes: []json.RawMessage{}, Evidence: []json.RawMessage{}}
	v := item.Disposition.SafeMeanings()
	if len(v.MeaningOptions) > 0 && field.Target == nil {
		m := v.MeaningOptions[0]
		o.Label, o.Definition = tablePrefix(m.Label, 90), tablePrefix(m.Definition, 300)
	}
	r, err := meaningReading(item, field)
	if err != nil {
		return o, meaningPiece{}, err
	}
	if len(r.Nodes) > 0 && json.Unmarshal(r.Nodes, &o.Nodes) != nil {
		return o, meaningPiece{}, ErrProfile
	}
	if c := v.Preferred; c != nil && field.Target == nil {
		o.Reasons = append(o.Reasons, c.ReasonCodes...)
		if e := d.RowClass.Pipeline.explanation(item.Ordinal, c); e != nil {
			o.Reasons = slices.Clone(e.Reasons)
			for _, label := range e.Path {
				o.Path = append(o.Path, tablePrefix(label, 90))
			}
		} else if p := d.RowClass.Pipeline; p != nil {
			for i := 0; i+1 < len(c.Path); i++ {
				label := p.Journal.CatalogLabels[c.Path[i]]
				if label == "" {
					label = ColumnIntent(csvCatalogQuery(c.Path[i]))
				}
				o.Path = append(o.Path, tablePrefix(label, 90))
			}
		}
		if e := d.RowClass.Pipeline.explanation(item.Ordinal, c); e != nil && e.Words != "" {
			o.foundByWords(e.Words)
		} else {
			o.foundByOtherWords(item.Search)
		}
	}
	leaf, extra, err := d.planLeaf(r, item, key, false, proofs, map[string]bool{})
	if preview && err == ErrTableAssessmentExpired {
		// Unpublished terms still need the existing fenced adoption pass.
		leaf, extra, err = d.planLeaf(r, item, key, true, proofs, map[string]bool{})
	}
	if err != nil {
		return o, meaningPiece{}, err
	}
	if leaf["action"] != "INCLUDE" || leaf["dataAccessLabel"] != "RESTRICTED" {
		return o, meaningPiece{}, ErrProfile
	}
	o.Leaf, err = json.Marshal(leaf)
	if err != nil {
		return o, meaningPiece{}, ErrProfile
	}
	if refs, _ := leaf["evidenceRefs"].([]string); slices.Contains(refs, readerMarker) {
		marker, _ := json.Marshal(csvObject{"id": readerMarker, "kind": "DECLARED", "ref": d.Start.CSV.Pin.readerContract(), "detail": d.Start.CSV.Pin.TypedColumns.ProofHash})
		if d.Start.CSV.Pin.public() {
			marker, _ = json.Marshal(csvObject{"id": readerMarker, "kind": "DECLARED", "ref": d.Start.CSV.Pin.readerContract()})
		}
		o.Evidence = append(o.Evidence, marker)
	}
	for _, e := range extra {
		raw, _ := json.Marshal(e)
		o.Evidence = append(o.Evidence, raw)
	}
	o.OptionID, err = o.hash()
	return o, meaningPiece{item.Disposition, r.Fields[item.Name], leaf}, err
}

type meaningPlan struct {
	offers   *CSVMeaningOffers
	items    []TableReviewItem
	reading  CSVReading
	selected map[int]meaningOption
	misses   []vocabularyMiss
}

func (d TableDraft) prepareMeanings(items []TableReviewItem, r CSVReading, prev *CSVRevision, preview bool) (meaningPlan, error) {
	b := d.Start.CSV
	var out meaningPlan
	if !b.Pin.HasColumnAccess() || len(items) == 0 || len(items) > 1024 || d.RowClass.Pipeline.planPending(items) {
		return out, ErrConflict
	}
	src := b.snapshot()
	if len(src.Projection.Header) != len(items) {
		return out, ErrProfile
	}
	proofs, err := b.readers(src)
	if err != nil {
		return out, err
	}
	a := &CSVMeaningOffers{Contract: meaningContract, PublicationSetID: b.Pin.Catalog.PublicationSetID, RuleVersion: b.Pin.SearchVersion(), RowClassRef: d.RowClass.ClassRef}
	out = meaningPlan{offers: a, items: slices.Clone(items), reading: r, selected: map[int]meaningOption{}, misses: prev.vocabularyMisses(a.PublicationSetID)}
	out.reading.Nodes = nil
	out.reading.Fields = map[string]CSVField{}
	pieces := make([][]meaningPiece, len(items))
	locked := map[int]bool{}
	var scope *CSVReviewScope
	if prev != nil && prev.MeaningOffers != nil {
		if !prev.validOffers() {
			return out, ErrProfile
		}
		scope = prev.TableScope()
		if t := prev.MeaningTargets; t != nil {
			if !prev.targetsReady(d) {
				return out, ErrConflict
			}
			scope = &CSVReviewScope{ordinals: map[int]bool{}}
			for _, target := range t.Columns {
				scope.ordinals[target.Ordinal] = true
			}
		} else if scope != nil && !scope.grain {
			p := d.RowClass.Pipeline
			if p == nil || p.Review == nil || p.Review.Version != prev.OwnerVersion {
				return out, ErrConflict
			}
		}
	}
	j := CSVTerms{Command: CSVCommand{Reading: r}}
	taken := scope.keptKeys(prev)
	for n, item := range items {
		if item.Ordinal != n || src.Projection.Header[n] != item.Name {
			return out, ErrProfile
		}
		key := j.IsKey(item.Name)
		col := meaningColumn{Ordinal: n, Use: "VALUE", State: "EMPTY", Complete: true, Options: []meaningOption{}}
		if key {
			col.Use = "KEY"
		}
		field := CSVField{}
		if f := r.Fields[item.Name]; f.Target != nil {
			field = f
		} else if b.Pin.CodelistV2() && len(f.Codelist) > 0 {
			// Literal placeholders do not belong in meaning offers.
			var choice vocabularyChoice
			if json.Unmarshal(f.Codelist, &choice) != nil || len(choice.Placeholders) != 0 {
				return out, ErrCSVVocabulary
			}
			field.Codelist = f.Codelist
		}
		choices, complete, e := d.meaningChoices(item, key, taken)
		if e != nil {
			return out, e
		}
		choices = withoutMissed(choices, n, out.misses)
		col.Complete = complete
		if field.Target != nil {
			local := item.Disposition
			if local.NeedsMeaning() {
				local = TableDisposition{Kind: "OPEN"}
			}
			choices = []TableDisposition{local}
		}
		if !scope.allows(n) && !scope.grain {
			old := prev.MeaningOffers
			if old.RowClassRef != a.RowClassRef || len(old.Columns) != len(items) || old.Columns[n].Use != col.Use {
				return out, ErrConflict
			}
			// The offers of another catalog cannot be sent again. Prepare
			// them from the proofs that this draft renewed.
			locked[n] = old.RuleVersion == a.RuleVersion && old.PublicationSetID == a.PublicationSetID
			// Nobody searched the new catalog for this column.
			col.Complete = col.Complete && (locked[n] || key)
		}
		for _, v := range choices {
			candidate := item
			candidate.Disposition = v
			f := field
			if c := v.Preferred; f.Target == nil && c.requiresCodelist() && c.Codelist.Automatic {
				if len(c.Codelist.Schemes) == 0 {
					return out, ErrCSVVocabulary
				}
				if len(f.Codelist) > 0 {
					var choice vocabularyChoice
					if json.Unmarshal(f.Codelist, &choice) != nil {
						return out, ErrCSVVocabulary
					}
					if choice.RangeIri != "" && choice.RangeIri != c.Codelist.Schemes[0].RangeIri || choice.PropertyIri != "" && choice.PropertyIri != c.TermRef {
						f.Codelist = nil
					}
				}
				if len(f.Codelist) == 0 {
					// Use a fixed proposal date, without asserting sourceCurrent or
					// interpreting any date column on behalf of the reviewer.
					date := d.SnapshotDate()
					if date == "" {
						return out, ErrCSVVocabulary
					}
					f.Codelist, _ = json.Marshal(csvObject{"date": date, "rangeIri": c.Codelist.Schemes[0].RangeIri})
				}
			}
			if f.Target == nil && !v.Preferred.requiresCodelist() {
				f.Codelist = nil
			}
			opt, piece, e := d.compileMeaning(candidate, f, key, preview, proofs)
			if e != nil {
				return out, e
			}
			if key && f.Target == nil && v.Preferred != nil {
				taken[v.Preferred.TermRef] = n
			}
			if slices.ContainsFunc(col.Options, func(o meaningOption) bool { return o.OptionID == opt.OptionID }) {
				continue
			}
			col.Options = append(col.Options, opt)
			pieces[n] = append(pieces[n], piece)
		}
		if len(col.Options) > 0 {
			col.State = "READY"
		} else if !key && strings.TrimSpace(csvIntent(item)) == "" {
			col.State = "UNKNOWN_HEADING"
		}
		if locked[n] {
			old := prev.MeaningOffers.Columns[n]
			if len(old.Options) > len(col.Options) {
				return out, ErrConflict
			}
			for k, o := range old.Options {
				if Digest(propertyTarget(previewObject(o.Leaf))) != Digest(propertyTarget(previewObject(col.Options[k].Leaf))) {
					return out, ErrConflict
				}
			}
			col = old
		}
		a.Columns = append(a.Columns, col)
	}
	if err = a.bound(locked); err != nil {
		return out, err
	}
	if err = out.selectPieces(src, pieces); err != nil {
		if missing, ok := err.(*CSVKeyPropertyError); ok && preview && liveCSV(b) {
			missing.alternatives(d, out.items, out.reading, prev)
		}
		return out, err
	}
	return out, nil
}

// Reserve keys first. The same property rules as BuildCSV apply across
// nodes too (type, reader and access). A conflict never discards an offer.
func (p *meaningPlan) selectPieces(src csvSource, pieces [][]meaningPiece) error {
	var missing *CSVKeyPropertyError
	seen := map[string][]int{}
	leaves := make([]csvObject, len(p.items))
	for _, use := range []string{"KEY", "VALUE"} {
		for n, col := range p.offers.Columns {
			if col.Use != use {
				continue
			}
			item := &p.items[n]
			item.Disposition = TableDisposition{Kind: "EXCLUDE", Reason: provisionalReason}
		options:
			for k, o := range col.Options {
				part := pieces[n][k]
				iri, _ := propertyTarget(part.leaf)["propertyIri"].(string)
				for _, other := range seen[iri] {
					if repeatedProperty([]TableReviewItem{p.items[other], *item}, []csvObject{leaves[other], part.leaf}, src) != nil {
						continue options
					}
				}
				if iri != "" {
					seen[iri] = append(seen[iri], n)
				}
				item.Disposition = part.disposition
				if part.field.Node != "" || part.field.Target != nil || len(part.field.Codelist) > 0 {
					p.reading.Fields[item.Name] = part.field
				}
				leaves[n], p.selected[n] = part.leaf, o
				break
			}
			if use == "KEY" && leaves[n] == nil {
				item.Disposition = TableDisposition{Kind: "OPEN"}
				if missing == nil {
					missing = &CSVKeyPropertyError{Column: item.Name, Ordinal: n}
				}
			}
		}
	}
	nodes := []json.RawMessage{}
	known := map[string]string{}
	for n := range p.items {
		for _, raw := range p.selected[n].Nodes {
			node := previewObject(raw)
			id, _ := node["id"].(string)
			h, err := rowHash(node)
			if id == "" || err != nil || known[id] != "" && known[id] != h {
				return ErrProfile
			}
			if known[id] == "" {
				nodes = append(nodes, raw)
				known[id] = h
			}
		}
	}
	if len(nodes) > 0 {
		p.reading.Nodes, _ = json.Marshal(nodes)
	}
	if missing != nil {
		return missing
	}
	return nil
}

// Rebuild the provisional choices from the current proofs. The saved row
// may still offer several meanings even though the basis uses only one.
func (d TableDraft) deliveryMeanings(items []TableReviewItem, rev CSVRevision, frozen RowModel) ([]TableReviewItem, error) {
	if rev.Reading == nil || rev.MeaningOffers.PublicationSetID != d.Start.CSV.Pin.Catalog.PublicationSetID || len(frozen.Plan.Leaves) != len(items) {
		return nil, ErrProfile
	}
	// Keep text alternatives selected after a vocabulary refusal.
	prev := &CSVRevision{VocabularyMisses: rev.VocabularyMisses}
	if rev.Correction != nil {
		prev = rev.Correction
	}
	if rev.RefreshedBy != "" {
		prev = rev.TargetOrigin
		if prev == nil || prev.MeaningTargets == nil || prev.MeaningTargets.RequestID != rev.RefreshedBy || d.RowClass.Pipeline == nil {
			return nil, ErrProfile
		}
		// SaveCSV keeps the requested FITs on the draft, outside TargetOrigin.
		// Reuse installTargets to check their revision, binding and expiry.
		origin := *prev
		origin.TargetFits = nil
		for k, col := range origin.MeaningTargets.Columns {
			search := d.RowClass.Pipeline.Columns[col.Ordinal]
			if search == nil {
				return nil, ErrProfile
			}
			for _, fit := range search.Fits {
				if fit.Requested {
					origin.TargetFits = append(origin.TargetFits, fit)
				}
			}
			if len(origin.TargetFits) != k+1 {
				return nil, ErrProfile
			}
		}
		if !origin.targetsReady(d) {
			return nil, ErrProfile
		}
		prev = &origin
		items = slices.Clone(items)
		if err := prev.installTargets(&d, items); err != nil {
			return nil, err
		}
	}
	plan, err := d.prepareMeanings(items, *rev.Reading, prev, false)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for n, leaf := range frozen.Plan.Leaves {
		if leaf.Action != "INCLUDE" {
			continue
		}
		option, ok := plan.selected[n]
		if !ok || Digest(previewObject(option.Leaf)["target"]) != Digest(leaf.Target) {
			return nil, ErrProfile
		}
		if c := plan.items[n].Disposition.Preferred; leaf.Target["role"] != "LOCAL_KEY" && c != nil && !now.Before(c.ExpiresAt) {
			return nil, ErrTableAssessmentExpired
		}
	}
	return plan.items, nil
}
