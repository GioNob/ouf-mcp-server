package analysis

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// RowReceipt is safe to replay even after a later revision. No credentials,
// owner prose, review links or transient wait tokens enter the command log.
type RowReceipt struct {
	Revision                        int64
	Station, BasisHash, ReadingHash string
}

type RowPage struct {
	View, Term          string
	Offset, Alternative int
}

type RowProgress struct {
	CodelistCatalog   *RowCatalog       `json:",omitempty"`
	CodelistProposals []json.RawMessage `json:",omitempty"`
	CodelistSummaries []CodelistSummary `json:",omitempty"`
	SchemaColumns     int               `json:",omitempty"`

	Contracts                                                            RowContracts
	Mutation                                                             *RowMutation `json:",omitempty"`
	PracticeRef, Suspended                                               string
	OwnerVersion                                                         int64
	ColumnCount                                                          int
	Proposal                                                             RowCommand
	ProposalVersion                                                      int64
	ReviewURL                                                            string    `json:"-"`
	ReviewExpires                                                        time.Time `json:"-"`
	Pending                                                              RowPage
	Status, ReceiptRef, FactHash                                         string
	Destinations, PreviousDestinations                                   map[string]map[string]any
	Initial, Current                                                     RowReceipt
	ModelID, ProfileHash, CatalogHash, PlanHash, RulesHash, ReviewOrigin string
	Dependencies                                                         map[string][]string
	Targets                                                              map[string]string
	Before                                                               map[string]string
	Reason                                                               string
	Alternative                                                          int
}

type RowCommand struct {
	Key, Intent string
}

type RowStore interface {
	RowCommandReceipt(context.Context, Scope, string, RowCommand) (RowReceipt, bool, error)
	SaveRowProgress(context.Context, Scope, string, BatchStart, RowProgress, RowCommand) (RowReceipt, error)
}

func (m *RowModel) progress() RowProgress {
	b := m.Result.Binding
	r := RowReceipt{m.Revision, "SEARCH", b.BasisHash, ""}
	if m.Result.Status != "VERIFICATO_SU_SCHEMA" {
		r.Station = "BLOCKED"
	}
	p := RowProgress{Status: m.Result.Status, FactHash: Digest([]any{m.Plan.Nodes, m.Plan.Leaves}), Destinations: map[string]map[string]any{}, Initial: r, Current: r, ModelID: m.AnalysisID, ProfileHash: b.ProfileHash, CatalogHash: m.Catalog.Hash,
		PlanHash: b.PlanHash, RulesHash: m.RulesHash, ReviewOrigin: TableReviewOrigin(), Dependencies: map[string][]string{}, Targets: map[string]string{}}
	if m.Contract == rowV2 {
		p.FactHash = m.FactsHash
		p.Contracts = rowV2Contracts()
	}
	for _, l := range m.Plan.Leaves {
		p.Dependencies[l.Field] = l.DependsOn
		p.Destinations[l.Field] = l.Target
		p.Targets[l.Field] = Digest([]any{l.Target, m.path(l.Target), l.Action, l.Reader, l.DataAccessLabel})
		if m.Contract == rowV2 {
			leaf := m.LeafByField[l.Field]
			p.Targets[l.Field] = Digest([]any{p.Targets[l.Field], l.DependsOn, l.AccessReason, leaf["nativeList"], leaf["constructor"], leaf["transformations"], leaf["codelist"], leaf["valueMapRef"]})
		}
	}
	if m.Result.Approval != nil {
		p.ReceiptRef = m.Result.Approval.ReceiptRef
	}
	return p
}

func (m *RowModel) path(t map[string]any) []map[string]any {
	id, _ := t["node"].(string)
	return m.Paths[id]
}

func (p RowProgress) reconcile(m *RowModel) (RowProgress, error) {
	fresh := m.progress()
	if fresh.Contracts != p.Contracts {
		return p, ErrProfile
	}
	if fresh.ModelID != p.ModelID || fresh.CatalogHash != p.CatalogHash || fresh.ReviewOrigin != p.ReviewOrigin {
		return p, ErrProfile
	}
	fresh.PracticeRef, fresh.OwnerVersion, fresh.ColumnCount = p.PracticeRef, p.OwnerVersion, len(m.Fields)
	if p.Current.Revision == 0 {
		if m.Revision != 1 || m.Plan.Change != nil || m.Result.Approval != nil {
			return p, ErrConflict
		}
		return fresh, nil
	}
	if fresh.ProfileHash != p.ProfileHash {
		return p, ErrProfile
	}
	if m.Revision == p.Current.Revision {
		if p.Suspended != "" && p.Suspended != "DA_RIVEDERE" {
			return p, ErrConflict
		}
		if fresh.Current.BasisHash != p.Current.BasisHash || fresh.RulesHash != p.RulesHash ||
			fresh.Status != p.Status || fresh.ReceiptRef != p.ReceiptRef {
			return p, ErrConflict
		}
		if p.Suspended == "DA_RIVEDERE" {
			// A new owner verification may restore the same basis. Restart
			// comparison without inheriting a choice, cursor or THS decision.
			fresh.Initial, fresh.Before, fresh.PreviousDestinations = p.Initial, p.Before, p.PreviousDestinations
			return fresh, nil
		}
		return p, nil
	}
	if m.Revision != p.Current.Revision+1 || p.Current.Station != "THS" && p.Suspended != "DA_RIVEDERE" {
		return p, ErrConflict
	}
	fresh.Initial = p.Initial
	if m.Result.Status == "ATTESA_LOTTO" {
		if p.Suspended != "" || p.PlanHash != fresh.PlanHash || p.RulesHash != fresh.RulesHash || p.Current.ReadingHash != p.PlanHash || m.Result.Approval == nil {
			return p, ErrConflict
		}
		fresh.Current.Station = "ATTESA_LOTTO"
		fresh.Before = p.Before
		fresh.PreviousDestinations = p.PreviousDestinations
		return fresh, nil
	}
	ch := m.Plan.Change
	if ch != nil && ch.Kind == "UNKNOWN" && fresh.FactHash != p.FactHash {
		return p, ErrConflict
	}
	if ch == nil || ch.PreviousRevision != p.Current.Revision || ch.PreviousBasisHash != p.Current.BasisHash {
		return p, ErrConflict
	}
	for _, group := range ch.NewCollisions {
		for _, field := range group {
			if m.Fields[field] == nil {
				return p, ErrConflict
			}
		}
	}
	affected := map[string]bool{}
	for _, f := range ch.Fields {
		affected[f] = true
	}
	for f, h := range p.Targets {
		if fresh.Targets[f] != h {
			if ch.Kind == "UNKNOWN" {
				return p, ErrConflict
			}
			affected[f] = true
		}
	}
	// Compute the connected component across both versions, including removed edges.
	for size := 0; size < len(affected); {
		size = len(affected)
		for _, deps := range []map[string][]string{p.Dependencies, fresh.Dependencies} {
			for f, edges := range deps {
				for _, other := range edges {
					if affected[f] || affected[other] {
						affected[f], affected[other] = true, true
					}
				}
			}
		}
	}
	for f := range affected {
		if !slices.Contains(ch.Recheck, f) {
			return p, ErrConflict
		}
	}
	for _, f := range ch.Recheck {
		if m.Fields[f] == nil {
			return p, ErrConflict
		}
	}
	fresh.Before = p.Targets
	fresh.PreviousDestinations = p.Destinations
	return fresh, nil
}

func (m *RowModel) AlternativeHash(index int) string {
	var choices []any
	for _, l := range m.Plan.Leaves {
		if index >= 0 && index < len(l.Alternatives) {
			choices = append(choices, []any{l.Field, l.Alternatives[index]})
		}
	}
	if len(choices) == 0 {
		return ""
	}
	hash, _ := rowHash([]any{m.Result.Binding.BasisHash, json.Number(strconv.Itoa(index)), choices})
	return hash
}

type RowAction struct {
	View, RowAction, CommandKey, BasisHash, ReadingHash, Reason, Term string
	ExpectedRevision                                                  int64
	Offset, Alternative                                               int
}

func (p *RowProgress) advance(m *RowModel, a RowAction) error {
	r := &p.Current
	if a.ExpectedRevision != 0 && r.Revision != a.ExpectedRevision {
		return ErrConflict
	}
	if a.RowAction != "" {
		if !ValidBatchAttempt(a.CommandKey) || a.ExpectedRevision != r.Revision || a.BasisHash != r.BasisHash {
			return ErrConflict
		}
		switch a.RowAction {
		case "PROPOSE":
			if r.Station != "PROPOSE" || strings.TrimSpace(a.Reason) == "" || a.ReadingHash == "" || (a.ReadingHash != p.PlanHash && a.ReadingHash != m.AlternativeHash(p.Alternative)) {
				return ErrConflict
			}
			r.ReadingHash, p.Reason, r.Station = a.ReadingHash, a.Reason, "VERIFY"
		case "VERIFY":
			if p.ReviewURL == "" {
				return ErrUnavailable
			}
			if r.Station != "VERIFY" || m.Result.Status != "VERIFICATO_SU_SCHEMA" {
				return ErrConflict
			}
			r.Station = "THS"
		default:
			return ErrInvalid
		}
		return nil
	}
	switch a.View {
	case "", "ROW_MODEL", "STATUS":
	case "SEARCH":
		if r.Station == "SEARCH" {
			r.Station = "COMPARE"
		}
	case "COMPARE":
		if r.Station == "SEARCH" {
			return ErrConflict
		}
		if a.Alternative != 0 && m.AlternativeHash(a.Alternative) == "" {
			return ErrInvalid
		}
		if r.Station == "COMPARE" || r.Station == "PROPOSE" {
			p.Alternative = a.Alternative
			r.Station = "PROPOSE"
		}
	default:
		return ErrInvalid
	}
	return nil
}

type RowResult struct {
	Model    *RowModel
	Progress RowProgress
	Receipt  RowReceipt
}

func (c Coordinator) RowStep(ctx context.Context, i orchestration.Identity, start BatchStart, a RowAction, fit func(RowResult) (int, error)) (RowResult, error) {
	var out RowResult
	store, ok := c.Store.(RowStore)
	if !ok || start.Row == nil || !start.Row.Contracts.Enabled() || start.Authority != BatchAuthorityBinding(i) {
		return out, ErrScope
	}
	if start.Row.Contracts.Model == rowV2 && (!slices.Contains(i.Scopes, "ouf.source.api.prepare") || !slices.Contains(i.Scopes, "ouf.source.api.read")) {
		return out, ErrScope
	}
	scope := IdentityScope(i)
	binding, valid := DecodeBatchStartBinding(start.Mandate.StartBinding)
	if !valid || binding.DiscoveryKind != SchemaDiscovery || binding.DiscoveryVersion != 1 || binding.TableDiscoveryVersion != 0 || start.Profile.UnitRef != "collection:0" || binding.UnitProfileRef == nil || *binding.UnitProfileRef != *start.Profile.unitProfileRef() ||
		!binding.matches(i, start.Mandate.StartRef, "", start.Profile.ProfileID, strings.TrimPrefix(start.Profile.SchemaHash, "sha256:"), start.Mandate.CommandKey) {
		return out, ErrScope
	}
	if !CanonicalUUID(start.Row.ModelID) || start.Row.ModelID == uuid.Nil.String() || start.ID != SchemaBatchID(scope, start.Profile, start.OpeningEpoch()) ||
		!ValidBatchHash(start.Epoch) || !binding.UnitProfileRef.Valid() || !ValidTableCatalogHash(TableCatalogHash()) ||
		start.Row.CatalogHash != "sha256:"+strings.TrimPrefix(TableCatalogHash(), "sha256:") || start.Row.ReviewOrigin == "" || start.Row.ReviewOrigin != TableReviewOrigin() {
		return out, ErrProfile
	}
	if err := start.checkRowSelection(i.TenantID); err != nil {
		return out, err
	}
	checksum, err := c.Manifest.Checksum()
	if err != nil {
		return out, err
	}
	// Checkpoint separately before the next network operation. A crash
	// after owner success can recover via the same admitted intent.
	checkpoint := func(p RowProgress) error {
		if _, err := store.SaveRowProgress(ctx, scope, checksum, start, p, RowCommand{}); err != nil {
			return err
		}
		start.Revision++
		start.Row = &p
		return nil
	}
	var recovered RowCommand
	var minimumVersion int64
	if start.Row.Mutation != nil {
		p, cmd, version, err := c.recoverRow(ctx, i, store, start, a)
		if err != nil {
			if ProposalRefused(err) {
				if e := checkpoint(start.Row.withoutProposal()); e != nil {
					return out, e
				}
			}
			return out, err
		}
		start.Row = &p
		recovered, minimumVersion = cmd, version
	} else if start.Row.PracticeRef == "" {
		if start.Row.Current.Revision != 0 || a.RowAction != "" {
			return out, ErrConflict
		}
		p := *start.Row
		if p.Contracts.Model == rowV2 {
			if err = c.checkPrepare(ctx, i, start); err != nil {
				return out, err
			}
			if err = p.PinMutation(start, RowAction{}); err != nil {
				return out, err
			}
			if err = checkpoint(p); err != nil {
				return out, err
			}
			reply, err := c.dispatchRowMutation(ctx, i, start)
			if err != nil {
				return out, err
			}
			p.PracticeRef, minimumVersion, p.Mutation = reply.PracticeRef, reply.Version, nil
			start.Row = &p
		} else {
			p.PracticeRef, err = c.projectRow(ctx, i, start)
			if err != nil {
				return out, err
			}
			if err = checkpoint(p); err != nil {
				return out, err
			}
		}
	}
	if !CanonicalUUID(start.Row.PracticeRef) || start.Row.PracticeRef == uuid.Nil.String() || start.Row.PracticeRef == start.Row.ModelID {
		return out, ErrScope
	}
	m, p, err := c.readRow(ctx, i, start)
	if err != nil {
		return out, err
	}
	if minimumVersion > 0 {
		if p.OwnerVersion < minimumVersion {
			return out, ErrConflict
		}
		if _, err = store.SaveRowProgress(ctx, scope, checksum, start, p, recovered); err != nil {
			return out, err
		}
		start.Revision++
		saved := p
		start.Row = &saved
	}
	if m == nil {
		if p.Suspended != start.Row.Suspended || p.OwnerVersion != start.Row.OwnerVersion {
			if err = checkpoint(p); err != nil {
				return out, err
			}
		}
		if a.RowAction != "" && p.Suspended != "DA_RIVEDERE" {
			return out, ErrConflict
		}
		return RowResult{Progress: p, Receipt: p.Current}, nil
	}
	out = RowResult{Model: m, Progress: p, Receipt: p.Current}
	var cmd RowCommand
	if a.RowAction != "" {
		cmd = RowCommand{a.CommandKey, Digest([]any{SchemaMode, start.ID, a})}
		receipt, found, err := store.RowCommandReceipt(ctx, scope, start.ID, cmd)
		if err != nil {
			return RowResult{}, err
		}
		if found {
			out.Receipt = receipt
			return out, nil
		}
	}
	if p.Proposal.Key != "" && p.Proposal != cmd && (cmd.Key != "" || a.View == "COMPARE" || a.View == "SEARCH") {
		if cmd.Key == p.Proposal.Key {
			return RowResult{}, ErrKeyReuse
		}
		return RowResult{}, ErrConflict
	}
	v2 := p.Contracts.Model == rowV2
	if v2 && (a.View == "SEARCH" || a.View == "COMPARE" || a.View == "ROW_MODEL") {
		if (a.View != "ROW_MODEL" || a.Offset != 0 || a.ExpectedRevision != 0) && a.ExpectedRevision != p.Current.Revision {
			return RowResult{}, ErrConflict
		}
		if (p.Pending.View != "" || a.Offset != 0) && p.Pending != (RowPage{a.View, a.Term, a.Offset, a.Alternative}) {
			return RowResult{}, ErrCursor
		}
	}
	if p.Pending.View != "" && (a.RowAction != "" || (a.View == "SEARCH" || a.View == "COMPARE") && a.View != p.Pending.View) {
		return RowResult{}, ErrConflict
	}
	if !v2 && (a.View == "COMPARE" || a.View == "SEARCH") && a.Offset != 0 && (a.Term != p.Pending.Term || a.View != p.Pending.View || a.Alternative != p.Pending.Alternative || a.Offset != p.Pending.Offset) {
		return RowResult{}, ErrCursor
	}
	if err = p.advance(m, a); err != nil {
		return RowResult{}, err
	}
	if a.RowAction == "PROPOSE" {
		if p.Proposal.Key == "" {
			pin := out.Progress
			pin.Proposal, pin.ProposalVersion = cmd, pin.OwnerVersion
			if pin.Contracts.Model == rowV2 {
				if err = c.checkPrepare(ctx, i, start); err != nil {
					return out, err
				}
				if err = pin.PinMutation(start, a); err != nil {
					return out, err
				}
			}
			if err = checkpoint(pin); err != nil {
				return RowResult{}, err
			}
		}
		if v2 {
			reply, err := c.dispatchRowMutation(ctx, i, start)
			if err != nil {
				return RowResult{}, err
			}
			after := start
			after.Row = &p
			m, p, err = c.readRow(ctx, i, after)
			if err != nil {
				return RowResult{}, err
			}
			if p.OwnerVersion < reply.Version {
				return RowResult{}, ErrConflict
			}
			receipt, err := store.SaveRowProgress(ctx, scope, checksum, start, p, cmd)
			return RowResult{Model: m, Progress: p, Receipt: receipt}, err
		}
		if err = c.proposeRow(ctx, i, start, a); err != nil {
			return RowResult{}, err
		}
		p.Proposal, p.ProposalVersion = RowCommand{}, 0
	}
	// Do not advance to proposal on an incomplete or unrenderable comparison.
	if a.View == "SEARCH" || a.View == "COMPARE" || v2 && a.View == "ROW_MODEL" {
		p.Pending = RowPage{}
		offset, err := fit(RowResult{Model: m, Progress: p, Receipt: p.Current})
		if err != nil {
			return RowResult{}, err
		}
		if offset < 0 || offset > 0 && (offset <= a.Offset || offset-a.Offset > BatchMaxItems || offset >= len(m.Plan.Leaves)) {
			return RowResult{}, ErrCursor
		}
		if offset > 0 && (v2 || p.Current.Station == "COMPARE" || p.Current.Station == "PROPOSE") {
			p.Pending = RowPage{a.View, a.Term, offset, a.Alternative}
			p.Current.Station = out.Progress.Current.Station
		}
	}
	if p.Current != start.Row.Current || p.Alternative != start.Row.Alternative || p.Pending != start.Row.Pending || p.OwnerVersion != start.Row.OwnerVersion {
		receipt, err := store.SaveRowProgress(ctx, scope, checksum, start, p, cmd)
		if err != nil {
			return RowResult{}, err
		}
		out.Receipt = receipt
	}
	out.Progress = p
	return out, nil
}

// Project only declarations and the two readings for the same field.
// All source text stays under data, outside next.
func (r RowResult) Items(a RowAction) []map[string]any {
	m := r.Model
	var items []map[string]any
	for _, l := range m.Plan.Leaves {
		field := m.Fields[l.Field]
		if a.View == "SEARCH" && a.Term != "" {
			haystack := []string{l.Field, field["description"].(string)}
			if iri, ok := l.Target["propertyIri"].(string); ok {
				haystack = append(haystack, iri)
			}
			for _, alt := range l.Alternatives {
				haystack = append(haystack, alt["target"].(map[string]any)["propertyIri"].(string))
			}
			if !strings.Contains(strings.ToLower(strings.Join(haystack, " ")), strings.ToLower(a.Term)) {
				continue
			}
		}
		item := map[string]any{"field": l.Field, "declaration": map[string]any{"type": field["type"], "nullable": field["nullable"]}, "key": slices.Contains(m.Source.Projection.Key, l.Field), "dataAccessLabel": l.DataAccessLabel}
		if !manifest.CodelistEnabled() {
			item["declaration"] = field
		}
		if a.View == "SEARCH" {
			item["target"] = l.Target
		} else {
			item["primary"] = map[string]any{"target": l.Target, "path": m.path(l.Target), "reader": l.Reader, "action": l.Action, "scope": m.Plan.Grain}
			if !manifest.CodelistEnabled() {
				primary := item["primary"].(map[string]any)
				primary["reason"], primary["accessReason"] = l.Reason, l.AccessReason
			}
			item["dependsOn"] = l.DependsOn
			if a.Alternative >= 0 && a.Alternative < len(l.Alternatives) {
				alt := map[string]any{"target": l.Alternatives[a.Alternative]["target"]}
				if !manifest.CodelistEnabled() {
					alt = maps.Clone(l.Alternatives[a.Alternative])
				}
				alt["path"] = m.path(alt["target"].(map[string]any))
				item["alternative"] = alt
			}
			if ch := m.Plan.Change; ch != nil {
				item["recheck"] = slices.Contains(ch.Recheck, l.Field)
				if item["recheck"] == true {
					item["previousTarget"] = r.Progress.PreviousDestinations[l.Field]
				}
				item["changed"] = r.Progress.Before[l.Field] != r.Progress.Targets[l.Field]
			}
		}
		if m.Contract == rowV2 {
			m.describeLeaf(l, item)
		}
		items = append(items, item)
	}
	return items
}
