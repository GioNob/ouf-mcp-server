package analysis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const BatchMode = "BATCH_V1"
const BatchMaxResultBytes = 8192
const BatchMaxItems = 8
const DefaultBatchProviderDispatches = 8192

var ErrBatchDispatchBudget = errors.New("ANALYSIS_PROVIDER_BUDGET_EXHAUSTED")

type BatchUsage struct {
	ChatbotCalls          int64 `json:"chatbotCalls"`
	Preview               int64 `json:"preview"`
	Plan                  int64 `json:"plan"`
	Wait                  int64 `json:"wait"`
	Read                  int64 `json:"read"`
	Step                  int64 `json:"step"`
	ProviderDispatches    int64 `json:"providerDispatches"`
	ProviderDispatchLimit int   `json:"providerDispatchLimit"`
}

type BatchUsageStore interface {
	RecordBatchChatCall(context.Context, Scope, string, string, int) error
	RecordBatchPreviewCall(context.Context, Scope, Profile) error
}

func BatchPreviewUsageKey(scope Scope, p Profile) string {
	return Digest([]any{scope, p.AssetID, p.ProfileID, p.UnitRef, p.Version, p.SchemaHash})
}

type BatchStart struct {
	TableBlock            string        `json:"-"`
	Selection             *CSVSelection `json:"-"`
	ReaderOpening         bool          `json:"-"`
	ReaderContract        string        `json:"-"`
	CSV                   *CSVBinding   `json:"-"`
	FileContracts         RowContracts  `json:"-"`
	Row                   *RowProgress  `json:"-"`
	TableDiscoveryVersion int
	TableReviewOrigin     string
	TableCatalogHash      string
	ID                    string
	Profile               Profile
	CreatedAt             time.Time `json:"-"`
	// Epoch follows the permissions (SettleEpoch). Opened keeps the version
	// that names the analysis, once Epoch has moved.
	Epoch                 string
	Opened                string `json:"-"`
	Authority             string
	Mandate               BatchMandate `json:"-"`
	Revision              int64
	Seeded                bool
	Reopened              int  `json:"-"` // Openings of this file and version that ended before.
	CompactSummary        bool `json:"-"`
	Resumed               bool `json:"-"` // The plan found the open analysis of this file.
	ProviderDispatchLimit int
}

type BatchPreviewColumn struct {
	InvalidCount *int64 `json:"invalidCount,omitempty"`
	Name         string `json:"-"`
	BatchColumnMetadata
	AccessLabel     string              `json:"accessLabel,omitempty"`
	KeyEvidence     *TableKeyEvidence   `json:"keyEvidence,omitempty"`
	Intent          string              `json:"intent"`
	ContextHash     string              `json:"contextHash,omitempty"`
	Discovery       BatchDiscoveryInput `json:"discovery,omitzero"`
	SamplesApproved bool                `json:"samplesApproved,omitempty"`
}

type BatchColumnMetadata struct {
	DataType string            `json:"dataType"`
	Examples []json.RawMessage `json:"examples"`
}

type BatchDiscoveryContext struct {
	CodelistProposals     []json.RawMessage `json:"codelistProposals,omitempty"`
	DiscoveryKind         string            `json:"discoveryKind,omitempty"`
	DiscoveryVersion      int               `json:"discoveryVersion,omitempty"`
	TableDiscoveryVersion int               `json:"tableDiscoveryVersion,omitempty"`
	RowClass              string            `json:"rowClass,omitempty"`
	Descriptions          map[string]string `json:"descriptions,omitempty"`
}

type BatchDiscoveryInput struct {
	Description  string   `json:"description,omitempty"`
	SampleValues []string `json:"sampleValues,omitempty"`
	RowClass     string   `json:"rowClass,omitempty"`
}

// BatchDescriptionEnabled is read at plan time. Resumed dispatches use the
// stored arguments, including the setting in effect when the plan was pinned.
const BatchDescriptionSetting = "OUF_ANALYSIS_DISCOVERY_DESCRIPTION"

const FileUnitBatchSetting = "OUF_ANALYSIS_FILE_UNIT_BATCH_ENABLED"

func FileUnitBatchEnabled() bool {
	return strings.EqualFold(os.Getenv(FileUnitBatchSetting), "true")
}

func ValidTableCatalogHash(hash string) bool {
	return unitHash.MatchString(hash) || ValidBatchHash(hash)
}

type BatchStore interface {
	ReadBatchStart(context.Context, Scope, string, string) (BatchStart, error)
	LookupBatchStartCommand(context.Context, Scope, string, string, string) (BatchStart, bool, error)
	SaveBatchStart(context.Context, Scope, string, string, string, BatchStart) (BatchStart, error)
	BatchPreviewProgress(context.Context, Scope, string, string, string) (Profile, int, error)
	SaveBatchPreviewPage(context.Context, Scope, string, string, string, Profile, int, []BatchPreviewColumn) error
}

func BatchAnalysisID(scope Scope, profile Profile, epoch string) string {
	identity := []any{ProfileVersion, BatchMode, scope, profile.AssetID, profile.ProfileID, epoch}
	if profile.UnitRef != "" {
		identity = append(identity, profile.UnitRef)
	}
	return Digest(identity)
}

func BatchIDForVersion(scope Scope, p Profile, epoch string, version int) string {
	id := BatchAnalysisID(scope, p, epoch)
	if version == 1 {
		return Digest([]any{id, "TABLE_DISCOVERY_V1"})
	}
	return id
}

// ReopenedBatchID names the n-th opening of the same file and version, after
// the ones before it ended without a practice.
func ReopenedBatchID(id string, n int) string {
	if n == 0 {
		return id
	}
	return Digest([]any{id, "REOPENED", n})
}

// StartID is the only name that this start may have.
func (s BatchStart) StartID(scope Scope) string {
	return ReopenedBatchID(BatchIDForVersion(scope, s.Profile, s.OpeningEpoch(), s.TableDiscoveryVersion), s.Reopened)
}

func SchemaBatchID(scope Scope, p Profile, epoch string) string {
	return Digest([]any{BatchAnalysisID(scope, p, epoch), SchemaMode, p.Version, p.SchemaHash})
}

func ValidBatchProfile(p Profile) bool {
	return p.Valid() && (p.UnitRef == "" || batchUnitSupported(p.UnitRef))
}

func batchUnitSupported(unitRef string) bool {
	return FileBatchUnit(unitRef) || unitRef == "collection:0"
}

func FileBatchUnit(ref string) bool { return ref == "table:0" || strings.HasPrefix(ref, "sheet:") }

// BatchPreviewProfile pins the first owner page for the public preview entry.
func BatchPreviewProfile(body []byte, asset, profile string, limit int) (Profile, error) {
	pin, _, err := previewPage(body, asset, profile, Profile{}, 0, limit)
	return pin, err
}

func (c Coordinator) StartBatch(ctx context.Context, i orchestration.Identity, asset, profile, hash, key, proof string, unit *UnitProfileRef, contexts ...BatchDiscoveryContext) (BatchStart, error) {
	store, ok := c.Store.(BatchStore)
	mandates, configured := c.Store.(BatchMandateStartStore)
	gateway, _ := ctx.Value(batchMandateContextKey{}).(BatchMandateGateway)
	if !ok || !configured || gateway == nil {
		return BatchStart{}, ErrUnavailable
	}
	if i.ActorType != "HUMAN" || i.Delegation == "" || proof == "" {
		return BatchStart{}, orchestration.ErrUnauthorized
	}
	var discovery BatchDiscoveryContext
	if len(contexts) > 0 {
		discovery = contexts[0]
	}
	schema := discovery.DiscoveryKind != "" || discovery.DiscoveryVersion != 0
	if discovery.CodelistProposals != nil && (!schema || !manifest.CodelistEnabled() || len(discovery.CodelistProposals) == 0 || len(discovery.CodelistProposals) > 1024) {
		return BatchStart{}, ErrInvalid
	}
	if schema && (!manifest.RowModelEnabled() || discovery.DiscoveryKind != SchemaDiscovery || discovery.DiscoveryVersion != 1 ||
		unit == nil || unit.UnitRef != "collection:0" || discovery.TableDiscoveryVersion != 0 || discovery.RowClass != "" || discovery.Descriptions != nil) {
		return BatchStart{}, ErrInvalid
	}
	if discovery.TableDiscoveryVersion != 0 && (discovery.TableDiscoveryVersion != 1 || unit == nil || !unit.Valid() || !FileBatchUnit(unit.UnitRef) || discovery.RowClass != "") {
		return BatchStart{}, ErrInvalid
	}
	if discovery.TableDiscoveryVersion == 1 && profile == "" && hash == "" {
		profile, hash = unit.ProfileID, strings.TrimPrefix(unit.SchemaHash, "sha256:")
	}
	collection := unit != nil && unit.UnitRef == "collection:0"
	if collection {
		if !unit.Valid() || asset != "" || profile != "" || hash != "" {
			return BatchStart{}, ErrInvalid
		}
		profile, hash = unit.ProfileID, strings.TrimPrefix(unit.SchemaHash, "sha256:")
	}
	command, err := uuid.Parse(key)
	if (!collection && !CanonicalUUID(asset)) || !CanonicalUUID(profile) || err != nil || command.String() != key || command.Version() != 4 ||
		command.Variant() != uuid.RFC4122 || !ValidBatchHash(hash) {
		return BatchStart{}, ErrInvalid
	}
	requested := Profile{AssetID: asset, ProfileID: profile, SchemaHash: "sha256:" + hash}
	sendDescription := !strings.EqualFold(os.Getenv(BatchDescriptionSetting), "false")
	intentParts := []any{BatchMode, asset, profile, requested.SchemaHash}
	if unit != nil {
		if !unit.Valid() || !batchUnitSupported(unit.UnitRef) || unit.ProfileID != profile || unit.SchemaHash != requested.SchemaHash {
			return BatchStart{}, ErrInvalid
		}
		requested.UnitRef, requested.Version = unit.UnitRef, unit.Version
		intentParts = append(intentParts, unit)
	}
	if schema || discovery.TableDiscoveryVersion != 0 || discovery.RowClass != "" || len(discovery.Descriptions) != 0 {
		intentParts = append(intentParts, discovery)
	}
	dynamic := manifest.RowModelV2Enabled() && discovery.TableDiscoveryVersion == 1 && requested.UnitRef == "table:0"
	if (c.CSVChoice != "" || c.CSVPage != nil) && (!dynamic || !manifest.CSVVersionEnabled() || c.CSVPage != nil && (!c.CSVPage.valid() || c.CSVPage.Mode != "REPLACE" || c.CSVChoice != "")) {
		return BatchStart{}, ErrInvalid
	}
	vocabulary := discovery.CodelistProposals != nil || manifest.CodelistEnabled() && dynamic
	epoch, err := c.Epoch(ctx, i, requested.UnitRef)
	if err != nil {
		return BatchStart{}, openingFailure(err, vocabulary)
	}
	checksum, err := c.Manifest.Checksum()
	if err != nil {
		return BatchStart{}, err
	}
	scope := IdentityScope(i)
	authority := BatchAuthorityBinding(i)
	intent := Digest(intentParts)
	if start, found, err := store.LookupBatchStartCommand(ctx, scope, checksum, key, intent); found || err != nil {
		if err == nil && start.ReaderOpening {
			// The opening stopped halfway, maybe because of the open analysis.
			if open, ok, e := c.openBatch(ctx, i, store, checksum, requested); ok || e != nil {
				return open, e
			}
		}
		if err == nil {
			start, err = c.SettleEpoch(ctx, i, start)
		}
		if err == nil && !matchesBatchProfile(start.Profile, requested) {
			err = ErrProfile
		}
		if err == nil {
			err = start.checkRowSelection(i.TenantID)
		}
		if err != nil {
			return start, err
		}
		if start.ReaderOpening {
			if start.openingOver(time.Now()) {
				return c.reopening(ctx, i, store, scope, checksum, start)
			}
			out, err := c.finishReaderStart(ctx, i, start, checksum, key, intent, proof, discovery, sendDescription)
			if err != nil && !errors.Is(err, ErrCSVCurrent) && !errors.As(err, new(*CSVVersionRefusal)) && out.openingOver(time.Now()) {
				return c.reopening(ctx, i, store, scope, checksum, out) // It ended during the call.
			}
			return out, err
		}
		if start.Seeded && start.Mandate.StartRef != "" {
			return c.issueBatchMandate(ctx, mandates, gateway, start, proof)
		}
	}
	if discovery.TableDiscoveryVersion == 1 {
		if open, ok, err := c.openBatch(ctx, i, store, checksum, requested); ok || err != nil {
			return open, err
		}
	}
	id := BatchIDForVersion(scope, requested, epoch, discovery.TableDiscoveryVersion)
	if schema {
		id = SchemaBatchID(scope, requested, epoch)
	}
	start, err := store.ReadBatchStart(ctx, scope, id, checksum)
	if err != nil && !errors.Is(err, ErrScope) {
		return BatchStart{}, err
	}
	reopened := 0
	if dynamic && manifest.CSVVersionEnabled() && start.ReaderOpening && start.Selection != nil {
		if start, err = c.latestOpening(ctx, store, scope, checksum, start); err != nil {
			return BatchStart{}, err
		}
		if start.openingOver(time.Now()) {
			reopened = start.Reopened + 1
			id, start = ReopenedBatchID(id, reopened), BatchStart{}
		} else if start.ReaderOpening {
			return start, &CSVVersionRefusal{Code: CSVOpeningResumed, Restart: start.Mandate.CommandKey}
		}
	}
	if start.Mandate.StartRef != "" {
		return BatchStart{}, ErrConflict
	}
	catalogHash, reviewOrigin := "", ""
	if schema || discovery.TableDiscoveryVersion == 1 {
		if !dynamic || !manifest.CSVMissingTermsEnabled() {
			catalogHash = TableCatalogHash()
		}
		reviewOrigin = TableReviewOrigin()
		if reviewOrigin == "" {
			return BatchStart{}, ErrUnavailable
		}
		if !dynamic && !ValidTableCatalogHash(catalogHash) {
			return BatchStart{}, ErrUnavailable
		}
	}
	prepared, err := gateway.Prepare(ctx, proof)
	if err != nil {
		return BatchStart{}, openingFailure(err, dynamic || vocabulary)
	}
	binding, valid := DecodeBatchStartBinding(prepared.StartBinding)
	if !ValidBatchHash(epoch) || !ValidBatchAttempt(prepared.Ref) || prepared.Generation != 1 || prepared.Version != 0 ||
		prepared.State != "PENDING" || prepared.AnalysisID != "" || prepared.ExpiresAtMs <= 0 ||
		!valid || (schema && (binding.TableDiscoveryVersion != 0 || time.Now().UnixMilli() >= prepared.ExpiresAtMs)) || binding.DiscoveryKind != discovery.DiscoveryKind || binding.DiscoveryVersion != discovery.DiscoveryVersion ||
		binding.TableMandate != dynamic || !binding.matches(i, prepared.Ref, asset, profile, hash, key) ||
		((unit == nil) != (binding.UnitProfileRef == nil)) ||
		(unit != nil && *binding.UnitProfileRef != *unit) {
		return BatchStart{}, ErrUnavailable
	}
	var contracts RowContracts
	var csv *CSVBinding
	if dynamic {
		if binding.TableDiscoveryVersion != 1 || time.Now().UnixMilli() >= prepared.ExpiresAtMs || !FileUnitBatchEnabled() {
			return BatchStart{}, ErrScope
		}
		if negotiateReaders() || manifest.CSVVersionEnabled() {
			// Persist only the verified identity until OPEN has supplied the frozen
			// source. No draft or dispatchable columns exist at this checkpoint.
			body, e := c.readOwnedProfilePage(ctx, i, checksum, asset, profile, unit, 0, 1)
			if e != nil {
				return BatchStart{}, openingFailure(e, true)
			}
			pin, _, e := verifiedProfilePage(body, asset, profile, unit, Profile{}, 0, 1, true)
			if e != nil || !matchesBatchProfile(pin, requested) {
				return BatchStart{}, ErrProfile
			}
			pending := BatchMandate{StartRef: prepared.Ref, StartBinding: prepared.StartBinding, CommandKey: key, Generation: prepared.Generation, StartExpiresAtMs: prepared.ExpiresAtMs}
			start = BatchStart{ID: id, Reopened: reopened, Profile: pin, Epoch: epoch, Authority: authority, TableDiscoveryVersion: 1, FileContracts: rowV2Contracts(), ReaderOpening: true, ReaderContract: openingContract(), CompactSummary: true}
			if manifest.CSVVersionEnabled() {
				if c.CSVChoice != "" {
					return BatchStart{}, ErrConflict
				}
				selections, ok := c.Store.(csvSelectionStore)
				if !ok {
					return BatchStart{}, ErrUnavailable
				}
				earlier, e := selections.EarlierCSVAsked(ctx, scope, pin)
				if e != nil {
					return BatchStart{}, e
				}
				start.Selection = &CSVSelection{State: "LOOKUP", Hint: c.CSVPage, Typed: negotiateReaders(), Asked: earlier}
				if !start.Selection.Typed {
					start.ReaderContract = ""
				}
			}
			saved, e := mandates.SaveBatchMandateStart(ctx, scope, checksum, key, intent, start, pending)
			if e != nil {
				return saved, e
			}
			return c.finishReaderStart(ctx, i, saved, checksum, key, intent, proof, discovery, sendDescription)
		}
		csv, err = c.openCSV(ctx, i, id, requested, epoch, checksum, "")
		if err != nil {
			return BatchStart{}, openingFailure(err, true)
		}
		contracts, catalogHash = rowV2Contracts(), csv.catalog()
	} else if schema || unit != nil && unit.UnitRef == "table:0" {
		contracts, err = selectedContracts(i.TenantID, *binding.UnitProfileRef)
		if err != nil {
			return BatchStart{}, err
		}
		if contracts.Model == rowV2 && (binding.TableDiscoveryVersion != discovery.TableDiscoveryVersion || time.Now().UnixMilli() >= prepared.ExpiresAtMs) {
			return BatchStart{}, ErrProfile
		}
	}
	if schema {
		// No projection exists yet. Pin the model identity and configuration
		// before issue so every restart uses the same private project command.
		progress := RowProgress{ModelID: uuid.NewString(), ReviewOrigin: reviewOrigin,
			CatalogHash: "sha256:" + strings.TrimPrefix(catalogHash, "sha256:")}
		progress.Contracts = contracts
		if discovery.CodelistProposals != nil {
			if contracts != rowV2Contracts() {
				return BatchStart{}, ErrInvalid
			}
			if err := c.pinAPIProposals(ctx, i, checksum, requested, discovery.CodelistProposals, &progress); err != nil {
				return BatchStart{}, openingFailure(err, true)
			}
		}
		start = BatchStart{ID: id, Profile: requested, Epoch: epoch, Authority: authority, Row: &progress}
	} else if !start.Seeded {
		pin, err := c.prepareBatchProfile(ctx, i, store, checksum, id, epoch, requested, unit, start.Profile, discovery, sendDescription, csv)
		if err != nil {
			return BatchStart{}, openingFailure(err, dynamic)
		}
		start = BatchStart{ID: id, Profile: pin, Epoch: epoch, Authority: authority, FileContracts: contracts, CSV: csv,
			TableDiscoveryVersion: discovery.TableDiscoveryVersion, TableCatalogHash: catalogHash, TableReviewOrigin: reviewOrigin,
			CompactSummary: FileBatchUnit(pin.UnitRef), ProviderDispatchLimit: c.BatchProviderDispatchLimit}
	}
	if !matchesBatchProfile(start.Profile, requested) {
		return BatchStart{}, ErrProfile
	}
	if err := start.checkRowSelection(i.TenantID); err != nil {
		return BatchStart{}, err
	}
	pending := BatchMandate{StartRef: prepared.Ref, StartBinding: prepared.StartBinding, CommandKey: key, Generation: prepared.Generation}
	if start.CSV != nil {
		pending.StartExpiresAtMs = prepared.ExpiresAtMs
	}
	saved, err := mandates.SaveBatchMandateStart(ctx, scope, checksum, key, intent, start, pending)
	if err == nil && saved.Epoch != epoch {
		err = ErrEpochChanged
	}
	if err == nil && saved.Authority != "" && saved.Authority != authority {
		err = ErrScope
	}
	if err == nil {
		err = saved.checkRowSelection(i.TenantID)
	}
	if err != nil {
		return saved, err
	}
	return c.issueBatchMandate(ctx, mandates, gateway, saved, proof)
}

func (c Coordinator) finishReaderStart(ctx context.Context, i orchestration.Identity, start BatchStart, sum, key, intent, proof string, discovery BatchDiscoveryContext, sendDescription bool) (BatchStart, error) {
	scope := IdentityScope(i)
	origin := TableReviewOrigin()
	if !start.validOpening() || !FileUnitBatchEnabled() || origin == "" || start.Authority != BatchAuthorityBinding(i) || start.Mandate.CommandKey != key || start.TableDiscoveryVersion != 1 || start.FileContracts != rowV2Contracts() || start.Profile.UnitRef != "table:0" || start.ID != start.StartID(scope) {
		return start, ErrScope
	}
	if start.Seeded && start.CSV != nil && start.CSV.ReaderRevision != nil {
		return start, start.checkRowSelection(i.TenantID)
	}
	if !start.ReaderOpening || start.Seeded || start.CSV != nil {
		return start, ErrConflict
	}
	mandates := c.Store.(BatchMandateStartStore)
	gateway := ctx.Value(batchMandateContextKey{}).(BatchMandateGateway)
	active, err := c.issueBatchMandate(ctx, mandates, gateway, start, proof)
	if err != nil {
		return active, err
	}
	if err = VerifyTableMandate(ctx, active); err != nil {
		return active, openingFailure(err, true)
	}
	// The saved choice, not the current switch: it is part of the command key.
	var b *CSVBinding
	if active.Selection != nil {
		b, err = c.versionedOpening(ctx, i, &active, sum)
		if err != nil {
			return active, err
		}
	} else {
		b, err = c.openCSV(ctx, i, start.ID, start.Profile, start.Epoch, sum, start.openingReader())
	}
	if err != nil {
		return active, openingFailure(err, true)
	}
	if b.ReaderRevision == nil && start.openingReader() != "" {
		return active, ErrProfile
	}
	_, err = c.prepareBatchProfile(ctx, i, c.Store.(BatchStore), sum, start.ID, start.Epoch, start.Profile, start.Profile.unitProfileRef(), start.Profile, discovery, sendDescription, b)
	if err != nil {
		return active, openingFailure(err, true)
	}
	active.ReaderOpening, active.ReaderContract, active.CSV, active.Selection = false, "", b, nil
	active.TableCatalogHash, active.TableReviewOrigin, active.ProviderDispatchLimit = b.catalog(), origin, c.BatchProviderDispatchLimit
	return mandates.SaveBatchMandateStart(ctx, scope, sum, key, intent, active, active.Mandate)
}

func matchesBatchProfile(pin, requested Profile) bool {
	return pin.AssetID == requested.AssetID && pin.ProfileID == requested.ProfileID && pin.SchemaHash == requested.SchemaHash &&
		pin.UnitRef == requested.UnitRef && (requested.Version == 0 || pin.Version == requested.Version)
}

func (c Coordinator) prepareBatchProfile(ctx context.Context, i orchestration.Identity, store BatchStore, checksum, id, epoch string, requested Profile, unit *UnitProfileRef, retained Profile, discovery BatchDiscoveryContext, sendDescription bool, csv *CSVBinding) (Profile, error) {
	var source csvSource
	if csv != nil {
		source = csv.snapshot()
	}
	pageSize := c.PreviewPageSize
	if pageSize == 0 {
		limits, err := SummaryLimits(c.Manifest)
		if err != nil {
			return Profile{}, err
		}
		pageSize = limits.PreviewPageSize
	}
	if pageSize < 1 || pageSize > 128 {
		return Profile{}, ErrInvalid
	}
	if retained.Valid() && !matchesBatchProfile(retained, requested) {
		return Profile{}, ErrProfile
	}
	scope := IdentityScope(i)
	pin, offset, err := store.BatchPreviewProgress(ctx, scope, id, checksum, epoch)
	if err != nil {
		return Profile{}, err
	}
	contextHash := ""
	if FileBatchUnit(requested.UnitRef) || discovery.RowClass != "" || len(discovery.Descriptions) != 0 {
		contextHash = Digest([]any{discovery, sendDescription})
		if offset > 0 {
			checkpoint, ok := store.(interface {
				CheckBatchPreviewContext(context.Context, Scope, string, string) error
			})
			if ok {
				if err := checkpoint.CheckBatchPreviewContext(ctx, scope, id, contextHash); err != nil {
					return Profile{}, err
				}
			}
		}
	}
	for offset == 0 || offset < pin.ColumnCount {
		body, err := c.readOwnedProfilePage(ctx, i, checksum, requested.AssetID, requested.ProfileID, unit, offset, pageSize)
		if err != nil {
			return Profile{}, err
		}
		page, cols, err := verifiedProfilePage(body, requested.AssetID, requested.ProfileID, unit, pin, offset, pageSize, true)
		if err != nil {
			return Profile{}, err
		}
		if !matchesBatchProfile(page, requested) || (retained.Valid() && page != retained) {
			return Profile{}, ErrProfile
		}
		for ordinal := range discovery.Descriptions {
			n, err := strconv.Atoi(ordinal)
			if err != nil || n < 0 || n >= page.ColumnCount || strconv.Itoa(n) != ordinal {
				return Profile{}, ErrInvalid
			}
		}

		pageObject := previewObject(body)
		columns := make([]BatchPreviewColumn, len(cols))
		for n, col := range cols {
			metadata := previewObject(col.Raw)
			dataType := "unknown"
			for _, key := range []string{"dataType", "inferredType", "inferredDataType", "type"} {
				if value, ok := metadata[key].(string); ok && value != "" && utf8.RuneCountInString(value) <= 80 && !strings.ContainsRune(value, 0) {
					dataType = value
					break
				}
			}
			columns[n] = BatchPreviewColumn{Name: col.Name, Intent: ColumnIntent(col.Name), ContextHash: contextHash, BatchColumnMetadata: BatchColumnMetadata{
				DataType: dataType, Examples: PreviewExamples(pageObject, metadata, 2),
			}}
			if discovery.TableDiscoveryVersion == 1 {
				columns[n].AccessLabel, _ = metadata["dataAccessLabel"].(string)
				if csv != nil {
					// The native preview may count blank lines or infer another type.
					// The frozen v2 projection observes text cells, without conversion.
					if offset+n >= len(source.Projection.Header) || source.Projection.Header[offset+n] != col.Name {
						return Profile{}, ErrProfile
					}
					stats := source.Observed.Columns[col.Name]
					columns[n].DataType = source.Projection.Columns[col.Name].Type
					if strings.EqualFold(columns[n].DataType, "string") {
						columns[n].InvalidCount = new(int64)
					}
					k := TableKeyEvidence{Scope: "FULL_PROFILE", Rows: source.Observed.RowCount, Distinct: stats.DistinctCount, Nulls: &stats.NullCount}
					if k.FullUnique() {
						columns[n].KeyEvidence = &k
					}
				} else if evidence, err := json.Marshal(metadata["keyEvidence"]); err == nil {
					var k TableKeyEvidence
					if json.Unmarshal(evidence, &k) == nil && k.FullUnique() {
						columns[n].KeyEvidence = &k
					}
				}
			}
			if contextHash != "" {
				columns[n].Discovery = BatchDiscoveryInput{RowClass: discovery.RowClass}
				columns[n].SamplesApproved = PreviewAllowsExamples(pageObject, metadata)
				for _, value := range PreviewExamples(pageObject, metadata, 5) {
					var sample string
					if json.Unmarshal(value, &sample) != nil {
						sample = string(value)
					}
					columns[n].Discovery.SampleValues = append(columns[n].Discovery.SampleValues, sample)
				}
				if sendDescription {
					columns[n].Discovery.Description = strings.TrimSpace(discovery.Descriptions[strconv.Itoa(offset+n)])
				}

			}
		}
		if err = store.SaveBatchPreviewPage(ctx, scope, id, checksum, epoch, page, offset, columns); err != nil {
			return Profile{}, err
		}
		pin, offset = page, offset+len(columns)
	}
	if !matchesBatchProfile(pin, requested) || (retained.Valid() && pin != retained) {
		return Profile{}, ErrProfile
	}
	current, err := c.Epoch(ctx, i, requested.UnitRef)
	if err == nil && current != epoch {
		err = ErrEpochChanged
	}
	return pin, err
}

func (c Coordinator) readOwnedProfilePage(ctx context.Context, i orchestration.Identity, checksum, asset, profile string, unit *UnitProfileRef, offset, limit int) ([]byte, error) {
	tool := previewTool("")
	if unit != nil {
		tool = previewTool(unit.UnitRef)
	}
	preview, ok := Find(c.Manifest, tool)
	if !ok || preview.PublicationState != "ACTIVE" {
		return nil, ErrUnavailable
	}
	args := map[string]any{"profileId": profile, "offset": offset, "limit": limit}
	if unit == nil {
		args["view"], args["assetId"] = "COLUMNS", asset
	} else {
		args["view"], args["unitRef"] = "UNIT", unit.UnitRef
		if unit.UnitRef == "table:0" && manifest.RowModelV2Enabled() {
			args["assetId"] = asset
		}
	}
	raw, _ := json.Marshal(args)
	var budget string
	if unit != nil && unit.UnitRef == "collection:0" {
		budget = orchestration.ManagedSchemaBudgetProfile
	}
	r, err := c.Service.Call(ctx, orchestration.Invocation{BudgetProfile: budget, Identity: i, CapabilityID: preview.CapabilityID, Owner: preview.Owner, OperationClass: "READ", GatewayBindingRef: preview.GatewayBindingRef, ManifestChecksum: checksum, Arguments: raw, IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(), Window: orchestration.AdmissionWindow, Timeout: 10 * time.Second, RetryThreshold: orchestration.AdmissionRetryThreshold, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 1 << 20}})
	if err != nil {
		if manifest.CodelistEnabled() {
			return nil, attemptFailure(ownerDecision(orchestration.ReadOwner, r.Observation, err, time.Now()), err)
		}
		return nil, err
	}
	if r.Problem != nil {
		d := ownerDecision(orchestration.ReadOwner, r.Observation, err, time.Now())
		switch {
		case r.Problem.Status == http.StatusForbidden:
			return nil, &OwnerDenial{ReasonCode: r.Problem.Code, CapabilityID: preview.CapabilityID, PolicyVersion: r.Problem.PolicyVersion}
		case d.Action() == orchestration.Wait:
			return nil, &BatchMandateError{d}
		}
		if unit != nil {
			if err := OwnerUnitError(r.Problem.Code); err != nil {
				return nil, err
			}
		}
	}
	if r.Replay || r.Problem != nil {
		return nil, ErrProfile
	}
	return r.Body, nil
}

func previewExamplePolicy(metadata map[string]any) (allowed, labeled bool) {
	for _, key := range []string{"redacted", "valuesRedacted", "distinctValuesRedacted"} {
		if flag, present := metadata[key]; present && flag != false {
			return false, false
		}
	}
	for _, key := range []string{"dataAccessLabel", "accessLabel"} {
		if label, present := metadata[key]; present {
			if label != "OPEN" && label != "ANONYMOUS" {
				return false, false
			}
			labeled = true
		}
	}
	return true, labeled
}

func PreviewAllowsExamples(page, column map[string]any) bool {
	if manifest.CodelistEnabled() {
		return false
	}
	pageAllowed, _ := previewExamplePolicy(page)
	columnAllowed, columnLabeled := previewExamplePolicy(column)
	return pageAllowed && columnAllowed && columnLabeled
}

// Retain only scalars from the owner's filtered distinct list.
func PreviewExamples(page, column map[string]any, limit int) []json.RawMessage {
	examples := make([]json.RawMessage, 0, limit)
	if !PreviewAllowsExamples(page, column) {
		return examples
	}
	values, _ := column["distinctValues"].([]any)
	for _, value := range values {
		switch v := value.(type) {
		case string:
			marker := strings.ToUpper(strings.Trim(v, " []<>*"))
			if marker == "" || marker == "REDACTED" || marker == "MASKED" || utf8.RuneCountInString(v) > 256 || strings.ContainsRune(v, 0) {
				continue
			}
		case bool, json.Number, float64, int:
		default:
			continue
		}
		raw, err := json.Marshal(value)
		if err == nil && !slices.ContainsFunc(examples, func(other json.RawMessage) bool { return bytes.Equal(raw, other) }) {
			examples = append(examples, raw)
			if len(examples) == limit {
				break
			}
		}
	}
	return examples
}

func previewObject(raw []byte) map[string]any {
	var out map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	_ = decoder.Decode(&out)
	return out
}
