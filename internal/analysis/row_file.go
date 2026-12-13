package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type FileRowStore interface {
	BatchStore
	PinFileRowModel(context.Context, Scope, string, BatchStart, string) (string, error)
}

// BindFileReview runs after HUMAN authorization on the exact source/version,
// before hashing and admitting the private command. The first-round mandate
// identifies the signed unit; it is never reused as authority for review.
func (c Coordinator) BindFileReview(ctx context.Context, i orchestration.Identity, id, checksum string, raw json.RawMessage) (json.RawMessage, error) {
	var args struct {
		SourceID            string
		UnitProfileRef      UnitProfileRef
		OnboardingVersionID string
		RowModelBinding     json.RawMessage
	}
	if json.Unmarshal(raw, &args) != nil || args.RowModelBinding != nil {
		return nil, ErrInvalid
	}
	unit := args.UnitProfileRef
	selected, err := selectedContracts(i.TenantID, unit)
	if err != nil {
		return nil, err
	}
	store, ok := c.Store.(BatchStore)
	if id == "" || !ok {
		if selected != (RowContracts{}) {
			return nil, ErrScope
		}
		return raw, nil
	}
	scope := IdentityScope(i)
	start, err := store.ReadBatchStart(ctx, scope, id, checksum)
	if errors.Is(err, ErrScope) && selected == (RowContracts{}) {
		return raw, nil // Non-batch file analysis.
	}
	if err != nil {
		return nil, err
	}
	if start.Row != nil && (start.Row.Contracts.Model == rowV2 || selected != (RowContracts{})) {
		// API batches already have a model and a practice. Recheck the
		// authorized owner view without creating a CSV binding or mutation.
		if !RowPeriodicUnit(i.TenantID, unit) || start.ID != id || start.Profile.unitProfileRef() == nil ||
			*start.Profile.unitProfileRef() != unit || start.Row.Mutation != nil || !CanonicalUUID(start.Row.PracticeRef) ||
			start.Row.PracticeRef == uuid.Nil.String() || start.Row.PracticeRef == start.Row.ModelID ||
			i.ActorType != "HUMAN" || i.Delegation == "" || !slices.Contains(i.Scopes, "ouf.managed-source.onboarding.review.prepare") {
			return nil, ErrScope
		}
		if err := start.checkRowContext(i); err != nil {
			return nil, err
		}
		model, progress, err := c.readRow(ctx, i, start)
		if err != nil {
			return nil, err
		}
		if model == nil || !progress.PeriodicResume || progress.Current.Station != "ATTESA_LOTTO" || model.Source.SourceID != args.SourceID {
			return nil, ErrProfile
		}
		return raw, nil
	}
	if start.FileContracts != selected {
		return nil, ErrProfile
	}
	if selected == (RowContracts{}) {
		return raw, nil
	}
	version := args.OnboardingVersionID
	b, valid := DecodeBatchStartBinding(start.Mandate.StartBinding)
	if !FileUnitBatchEnabled() || !start.Seeded || start.Row != nil || !unit.Valid() || unit.UnitRef != "table:0" ||
		start.Profile.unitProfileRef() == nil || *start.Profile.unitProfileRef() != unit || start.ID != id ||
		id != BatchIDForVersion(scope, start.Profile, start.Epoch, start.TableDiscoveryVersion) ||
		!CanonicalUUID(version) || version == uuid.Nil.String() || !ValidBatchHash(start.Epoch) ||
		i.ActorType != "HUMAN" || i.Delegation == "" || !slices.Contains(i.Scopes, "ouf.managed-source.onboarding.review.prepare") ||
		start.Authority != BatchAuthorityBinding(i) || !valid || b.UnitProfileRef == nil || *b.UnitProfileRef != unit ||
		b.TableDiscoveryVersion != start.TableDiscoveryVersion || b.DiscoveryKind != "" || b.DiscoveryVersion != 0 ||
		!b.matches(i, start.Mandate.StartRef, start.Profile.AssetID, unit.ProfileID, strings.TrimPrefix(unit.SchemaHash, "sha256:"), start.Mandate.CommandKey) ||
		(start.Mandate.State != "ACTIVE" && start.Mandate.State != "EXPIRED") || start.Mandate.BoundView().AnalysisID != id {
		return nil, ErrScope
	}
	if err := c.CheckEpoch(ctx, i, start.Epoch, unit.UnitRef); err != nil {
		return nil, err
	}
	files, ok := store.(FileRowStore)
	if !ok {
		return nil, ErrScope
	}
	modelID, err := files.PinFileRowModel(ctx, scope, checksum, start, version)
	if err != nil {
		return nil, err
	}
	if !ValidBatchAttempt(modelID) || modelID == version {
		return nil, ErrProfile
	}
	body := previewObject(raw)
	body["rowModelBinding"] = map[string]string{"contract": selected.Model, "batchId": id, "analysisId": modelID}
	return json.Marshal(body)
}
