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
		UnitProfileRef                UnitProfileRef
		OnboardingVersionID, SourceID string
		ExpectedVersion               int64
		RowModelBinding               json.RawMessage
	}
	if json.Unmarshal(raw, &args) != nil || args.RowModelBinding != nil {
		return nil, ErrInvalid
	}
	unit := args.UnitProfileRef
	selected, selectionErr := selectedContracts(i.TenantID, unit)
	store, ok := c.Store.(FileRowStore)
	if id == "" || !ok {
		if selectionErr != nil {
			return nil, selectionErr
		}
		if selected != (RowContracts{}) {
			return nil, ErrScope
		}
		return raw, nil
	}
	scope := IdentityScope(i)
	start, err := store.ReadBatchStart(ctx, scope, id, checksum)
	if start.CSV != nil {
		selected = start.FileContracts
		if args.SourceID != start.CSV.Pin.SourceID || args.OnboardingVersionID != start.CSV.Pin.PracticeRef {
			return nil, ErrScope
		}
	} else if selectionErr != nil {
		return nil, selectionErr
	}
	if errors.Is(err, ErrScope) && selected == (RowContracts{}) {
		return raw, nil // Non-batch file analysis.
	}
	if err != nil {
		return nil, err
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
		id != start.StartID(scope) ||
		!CanonicalUUID(version) || version == uuid.Nil.String() || !ValidBatchHash(start.Epoch) ||
		i.ActorType != "HUMAN" || i.Delegation == "" || !slices.Contains(i.Scopes, "ouf.managed-source.onboarding.review.prepare") ||
		start.Authority != BatchAuthorityBinding(i) || !valid || b.UnitProfileRef == nil || *b.UnitProfileRef != unit ||
		b.TableDiscoveryVersion != start.TableDiscoveryVersion || b.DiscoveryKind != "" || b.DiscoveryVersion != 0 ||
		!b.matches(i, start.Mandate.StartRef, start.Profile.AssetID, unit.ProfileID, strings.TrimPrefix(unit.SchemaHash, "sha256:"), start.Mandate.CommandKey) ||
		(start.Mandate.State != "ACTIVE" && start.Mandate.State != "EXPIRED") || start.Mandate.BoundView().AnalysisID != id {
		return nil, ErrScope
	}
	if start, err = c.SettleEpoch(ctx, i, start); err != nil {
		return nil, err
	}
	var modelID string
	if start.CSV != nil {
		rev, e := c.CSVStep(ctx, i, start, nil)
		if e != nil {
			return nil, e
		}
		// A saved pause keeps the last owner state, even PASS. It is not
		// evidence that this preparation can be dispatched yet.
		gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: rev.Due})
		if gate.Action() == orchestration.Wait {
			return nil, attemptFailure(gate, nil)
		}
		if (rev.State != "PASS" || rev.Access != nil) && !(rev.State == "IN_REVIEW" && rev.ChallengeRenewable) || rev.OwnerVersion != args.ExpectedVersion {
			return nil, ErrConflict
		}
		if err := c.checkCSV(ctx, i, start, checksum); err != nil {
			return nil, err
		}
		modelID = start.CSV.ModelID
	} else {
		modelID, err = store.PinFileRowModel(ctx, scope, checksum, start, version)
	}
	if err != nil {
		return nil, err
	}
	if !validReviewModel(modelID, version, start.CSV != nil) {
		return nil, ErrProfile
	}
	body := previewObject(raw)
	body["rowModelBinding"] = fileReviewBinding(start, modelID)
	return json.Marshal(body)
}

func fileReviewBinding(start BatchStart, modelID string) map[string]string {
	return map[string]string{"contract": start.FileContracts.Model, "batchId": start.ID, "analysisId": modelID}
}

// A CSV practice opened with reader proofs derives its model identifier from
// the unit, while the file path still allocates a random one.
func validReviewModel(id, version string, csv bool) bool {
	return id != version && id != uuid.Nil.String() && (ValidBatchAttempt(id) || csv && CanonicalUUID(id))
}
