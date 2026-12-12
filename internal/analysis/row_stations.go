package analysis

import (
	"context"
	"encoding/json"
	"maps"
	"net/url"
	"slices"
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
	for _, l := range m.Plan.Leaves {
		p.Dependencies[l.Field] = l.DependsOn
		p.Destinations[l.Field] = l.Target
		p.Targets[l.Field] = Digest([]any{l.Target, m.path(l.Target), l.Action, l.Reader, l.DataAccessLabel})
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

// ReadRowModel is a private projection on the existing authenticated owner
// binding. The public source.api.read schema deliberately has no such view.
func (c Coordinator) ReadRowModel(ctx context.Context, i orchestration.Identity, id string, unit UnitProfileRef) (*RowModel, error) {
	cap, ok := Find(c.Manifest, "source.api.read")
	if !manifest.RowModelEnabled() || !ok || cap.PublicationState != "ACTIVE" || !ValidTableCatalogHash(TableCatalogHash()) || TableReviewOrigin() == "" {
		return nil, ErrUnavailable
	}
	checksum, err := c.Manifest.Checksum()
	if err != nil {
		return nil, err
	}
	args, _ := json.Marshal(map[string]any{"view": "ROW_MODEL", "contract": "ouf.row-model.v1", "analysisId": id, "unitProfileRef": unit})
	r, err := c.Service.Call(ctx, orchestration.Invocation{
		BudgetProfile: orchestration.ManagedSchemaBudgetProfile, Identity: i, CapabilityID: cap.CapabilityID, Owner: cap.Owner, OperationClass: "READ",
		GatewayBindingRef: cap.GatewayBindingRef, ManifestChecksum: checksum, Arguments: args, IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(),
		Window: orchestration.AdmissionWindow, Timeout: 10 * time.Second, RetryThreshold: orchestration.AdmissionRetryThreshold,
		Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 1 << 20}})
	if err != nil {
		return nil, err
	}
	if r.Problem != nil || r.Replay {
		return nil, ErrUnavailable
	}
	var reply struct {
		AnalysisID         string
		Model              json.RawMessage
		EvidenceVerified   bool
		VerifiedReceiptRef string
		VerifiedCatalog    RowCatalog
		ReviewURL          string
		ReviewExpiresAt    time.Time
	}
	if !ValidEvidenceJSON(r.Body) || json.Unmarshal(r.Body, &reply) != nil || reply.AnalysisID != id || !reply.EvidenceVerified {
		return nil, ErrProfile
	}
	if reply.VerifiedCatalog.Hash != "sha256:"+strings.TrimPrefix(TableCatalogHash(), "sha256:") {
		return nil, ErrProfile
	}
	m, err := ParseRowModel(reply.Model, reply.VerifiedCatalog)
	if err != nil || m.Source.Mode != "SCHEMA" || m.Source.UnitProfileRef != unit || m.Tenant != i.TenantID {
		return nil, ErrProfile
	}
	if a := m.Result.Approval; a != nil && a.ReceiptRef != reply.VerifiedReceiptRef {
		return nil, ErrConflict
	}
	if reply.ReviewURL != "" {
		u, err := url.Parse(reply.ReviewURL)
		if err != nil || u.User != nil || u.Fragment != "" || u.Scheme != "https" || u.Scheme+"://"+u.Host != TableReviewOrigin() || !time.Now().Before(reply.ReviewExpiresAt) {
			return nil, ErrProfile
		}
		m.ReviewURL, m.ReviewExpires = reply.ReviewURL, reply.ReviewExpiresAt
	}
	for _, l := range m.Plan.Leaves {
		if l.DataAccessLabel != "OPEN" && l.DataAccessLabel != "ANONYMOUS" {
			return nil, ErrScope
		}
	}
	return m, nil
}

func (p RowProgress) reconcile(m *RowModel) (RowProgress, error) {
	fresh := m.progress()
	if fresh.ModelID != p.ModelID || fresh.ProfileHash != p.ProfileHash || fresh.CatalogHash != p.CatalogHash || fresh.ReviewOrigin != p.ReviewOrigin {
		return p, ErrProfile
	}
	if m.Revision == p.Current.Revision {
		if fresh.Current.BasisHash != p.Current.BasisHash || fresh.RulesHash != p.RulesHash ||
			fresh.Status != p.Status || fresh.ReceiptRef != p.ReceiptRef {
			return p, ErrConflict
		}
		return p, nil
	}
	if m.Revision <= p.Current.Revision || p.Current.Station != "THS" {
		return p, ErrConflict
	}
	fresh.Initial = p.Initial
	if m.Result.Status == "ATTESA_LOTTO" {
		if p.PlanHash != fresh.PlanHash || p.RulesHash != fresh.RulesHash || p.Current.ReadingHash != p.PlanHash || m.Result.Approval == nil {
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
	return "sha256:" + Digest([]any{m.Result.Binding.BasisHash, index, choices})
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
	if !ok || !manifest.RowModelEnabled() || start.Row == nil || start.Authority != BatchAuthorityBinding(i) {
		return out, ErrScope
	}
	scope := IdentityScope(i)
	binding, valid := DecodeBatchStartBinding(start.Mandate.StartBinding)
	if !valid || binding.DiscoveryKind != SchemaDiscovery || binding.DiscoveryVersion != 1 || binding.TableDiscoveryVersion != 0 || start.Profile.UnitRef != "collection:0" || binding.UnitProfileRef == nil || *binding.UnitProfileRef != *start.Profile.unitProfileRef() ||
		!binding.matches(i, start.Mandate.StartRef, "", start.Profile.ProfileID, strings.TrimPrefix(start.Profile.SchemaHash, "sha256:"), start.Mandate.CommandKey) {
		return out, ErrScope
	}
	if err := VerifyTableMandate(ctx, start); err != nil {
		return out, err
	}
	m, err := c.ReadRowModel(ctx, i, start.ID, *binding.UnitProfileRef)
	if err != nil {
		return out, err
	}
	if err = c.CheckEpoch(ctx, i, start.Epoch, start.Profile.UnitRef); err != nil {
		return out, err
	}
	p, err := start.Row.reconcile(m)
	if err != nil {
		return out, err
	}
	if err = VerifyTableMandate(ctx, start); err != nil {
		return out, err
	}
	p.ReviewURL, p.ReviewExpires = m.ReviewURL, m.ReviewExpires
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
	if p.Pending.View != "" && (a.RowAction != "" || (a.View == "SEARCH" || a.View == "COMPARE") && a.View != p.Pending.View) {
		return RowResult{}, ErrConflict
	}
	if (a.View == "COMPARE" || a.View == "SEARCH") && a.Offset != 0 && (a.Term != p.Pending.Term || a.View != p.Pending.View || a.Alternative != p.Pending.Alternative || a.Offset != p.Pending.Offset) {
		return RowResult{}, ErrCursor
	}
	if err = p.advance(m, a); err != nil {
		return RowResult{}, err
	}
	// Do not advance to proposal on an incomplete or unrenderable comparison.
	if a.View == "SEARCH" || a.View == "COMPARE" {
		p.Pending = RowPage{}
		offset, err := fit(RowResult{Model: m, Progress: p, Receipt: p.Current})
		if err != nil {
			return RowResult{}, err
		}
		if offset > 0 && (p.Current.Station == "COMPARE" || p.Current.Station == "PROPOSE") {
			p.Pending = RowPage{a.View, a.Term, offset, a.Alternative}
			p.Current.Station = out.Progress.Current.Station
		}
	}
	if p.Current != start.Row.Current || p.Alternative != start.Row.Alternative || p.Pending != start.Row.Pending {
		checksum, err := c.Manifest.Checksum()
		if err != nil {
			return RowResult{}, err
		}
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
		item := map[string]any{"field": l.Field, "declaration": field, "key": slices.Contains(m.Source.Projection.Key, l.Field), "dataAccessLabel": l.DataAccessLabel}
		if a.View == "SEARCH" {
			item["target"] = l.Target
		} else {
			item["primary"] = map[string]any{"target": l.Target, "path": m.path(l.Target), "reason": l.Reason, "reader": l.Reader, "action": l.Action, "accessReason": l.AccessReason, "scope": m.Plan.Grain}
			item["dependsOn"] = l.DependsOn
			if a.Alternative >= 0 && a.Alternative < len(l.Alternatives) {
				alt := maps.Clone(l.Alternatives[a.Alternative])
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
		items = append(items, item)
	}
	return items
}
