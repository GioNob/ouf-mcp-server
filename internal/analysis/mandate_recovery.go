package analysis

import (
	"context"
	"regexp"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const RecoveryHeader = "X-OUF-Analysis-Mandate-Authorization"

var recoveryBearer = regexp.MustCompile(`^Bearer [A-Za-z0-9._~+/-]+=*$`)

func ValidRecoveryBearer(v string) bool { return len(v) <= 8192 && recoveryBearer.MatchString(v) }

type MineCursor struct {
	After  string `json:"after,omitempty"`
	Expiry int64  `json:"expiry,omitempty"`
}
type MineItem struct {
	ID          string `json:"id"`
	Generation  int    `json:"generation"`
	Version     int    `json:"version"`
	AssetID     string `json:"assetId"`
	ProfileID   string `json:"profileId"`
	ExpiresAtMs int64  `json:"expiresAtMs"`
}
type MinePage struct {
	Items     []MineItem `json:"items"`
	Truncated bool       `json:"truncated"`
	CanWrite  bool       `json:"canWrite"`
}
type RecoveryGateway interface {
	Mine(context.Context, string, MineCursor) (MinePage, error)
	Revoke(context.Context, string, BatchMandateView) (BatchMandateView, error)
	Read(context.Context, BatchMandateKey) (BatchMandateView, error)
}

type RecoveryStore interface {
	RecoveryWork(context.Context, Scope, string, string, string) (RecoveryWork, error)
	CommitBatchMandate(context.Context, string, BatchMandate, BatchMandateView, time.Time) error
}
type RecoveryWork struct {
	BatchStart
	Progress string
	Finished bool
}

func (c Coordinator) Recovery(ctx context.Context, i orchestration.Identity, tool string) (RecoveryGateway, RecoveryStore, error) {
	g, ok := ctx.Value(batchMandateContextKey{}).(RecoveryGateway)
	store, bound := c.Store.(RecoveryStore)
	cap, found := Find(c.Manifest, "source.file.preview")
	target, exists := Find(c.Manifest, tool)
	if !ok || !bound || !found || !exists || target.RequiredAuthorization != cap.RequiredAuthorization {
		return nil, nil, ErrUnavailable
	}
	if err := c.authorize(ctx, i, cap); err != nil {
		return nil, nil, err
	}
	return g, store, nil
}

// Verify both the immutable local binding and the registry projection. A
// conversation, analysis identifier or operator role alone grants no access.
func (w RecoveryWork) Owned(i orchestration.Identity) bool {
	m := w.Mandate
	b, ok := DecodeBatchStartBinding(m.StartBinding)
	v := m.BoundView()
	return ok && b.Subject == i.PrincipalID && b.Tenant == i.TenantID && b.Client == i.ServicePrincipalID && b.Issuer == i.Issuer &&
		b.StartRef == m.StartRef && b.CommandKey == m.CommandKey && b.Mode == BatchMode && "sha256:"+b.SchemaHash == w.Profile.SchemaHash && b.ProfileID == w.Profile.ProfileID && b.AssetID == w.Profile.AssetID &&
		v.AnalysisID == w.ID && ValidateID(w.ID) == nil && ValidBatchAttempt(m.Ref) && m.Generation > 0
}

func (w RecoveryWork) Matches(item MineItem) bool {
	v := w.Mandate.BoundView()
	return w.Mandate.State == "ACTIVE" && v.Ref == item.ID && v.Generation == item.Generation && v.Version == item.Version && v.ExpiresAtMs == item.ExpiresAtMs &&
		w.Profile.ProfileID == item.ProfileID && w.Profile.AssetID == item.AssetID
}

// Never repeat a mutation on ambiguous transport or version conflict. Read
// the same bound registry entry, including on a replay of a lost response.
func (w RecoveryWork) Stop(ctx context.Context, g RecoveryGateway, s RecoveryStore, bearer string) string {
	m := w.Mandate
	if m.State == "REVOKED" {
		return "ALREADY_REVOKED"
	}
	if w.Finished || m.State == "EXPIRED" {
		return "FINISHED"
	}
	if m.State != "ACTIVE" {
		return "UNAVAILABLE"
	}
	active := m.BoundView()
	if active.ExpiresAtMs <= time.Now().UnixMilli() {
		return "FINISHED"
	}
	v, err := g.Revoke(ctx, bearer, active)
	if err != nil || !w.terminalView(v) {
		return w.ReconcileStop(ctx, g, s)
	}
	return w.recordStop(ctx, s, v, "REVOKED")
}

func (w RecoveryWork) terminalView(v BatchMandateView) bool {
	active := w.Mandate.BoundView()
	return v.Ref == active.Ref && v.AnalysisID == w.ID && v.Generation == active.Generation &&
		v.ExpiresAtMs == active.ExpiresAtMs && v.Version == active.Version+1 && (v.State == "REVOKED" || v.State == "EXPIRED")
}

// A missing entry in the active index is not evidence that a command succeeded.
func (w RecoveryWork) ReconcileStop(ctx context.Context, g RecoveryGateway, s RecoveryStore) string {
	v, err := g.Read(ctx, w.Mandate.Key())
	if err != nil || !w.terminalView(v) {
		return "UNVERIFIED"
	}
	return w.recordStop(ctx, s, v, "ALREADY_REVOKED")
}

func (w RecoveryWork) recordStop(ctx context.Context, s RecoveryStore, v BatchMandateView, outcome string) string {
	checkpoint, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := s.CommitBatchMandate(checkpoint, w.ID, w.Mandate, v, time.Now().UTC()); err != nil {
		return "SYNC_PENDING"
	}
	if v.State == "EXPIRED" {
		return "FINISHED"
	}
	return outcome
}
