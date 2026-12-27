package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type batchProfile struct {
	Selection             *analysis.CSVSelection `json:"csvSelection,omitempty"`
	ReaderOpening         bool                   `json:"readerOpening,omitempty"`
	ReaderContract        string                 `json:"readerProofsContract,omitempty"`
	StartExpiresAtMs      int64                  `json:"startExpiresAtMs,omitempty"`
	CSV                   *analysis.CSVBinding   `json:"csv,omitempty"`
	FileContracts         analysis.RowContracts  `json:"fileContracts,omitzero"`
	Row                   *analysis.RowProgress  `json:"row,omitempty"`
	TableDiscoveryVersion int                    `json:"tableDiscoveryVersion,omitempty"`
	analysis.Profile
	Mode           string `json:"mode"`
	Reopened       int    `json:"reopened,omitempty"`
	Epoch          string `json:"policyEpoch,omitempty"`  // Names the analysis and its mandate.
	Current        string `json:"currentEpoch,omitempty"` // Set by MoveBatchEpoch.
	Authority      string `json:"authorityBinding,omitempty"`
	CompactSummary bool   `json:"compactSummary,omitempty"`
}

// Only a schema start awaiting its first verified read can have no columns.
func validStoredProfile(profile analysis.Profile, row *analysis.RowProgress) bool {
	if row != nil && profile.ColumnCount == 0 {
		return row.Current.Revision == 0 && analysis.CanonicalUUID(row.ModelID) &&
			profile.AssetID == "" && profile.UnitRef == "collection:0" &&
			(analysis.UnitProfileRef{ProfileID: profile.ProfileID, Version: profile.Version, SchemaHash: profile.SchemaHash, UnitRef: profile.UnitRef}).Valid()
	}
	return analysis.ValidBatchProfile(profile)
}

func readBatchStart(ctx context.Context, q planReceiptReader, scope analysis.Scope, id, checksum string) (analysis.BatchStart, error) {
	var raw []byte
	var stored string
	var revision int64
	var createdAt time.Time
	var seeded bool
	var tableBlock string
	var controlDue *time.Time
	var m analysis.BatchMandate
	err := q.QueryRow(ctx, `select p.profile,p.manifest_checksum,p.revision,p.created_at,
		case when p.profile->>'mode'='API_SCHEMA_V1' then p.profile ? 'row' when p.profile->>'mode'='TABLE_DISCOVERY_V1'
			then exists(select from ouf_mcp.analysis_table_draft where analysis_id=$1)
			else exists(select from ouf_mcp.analysis_counts where analysis_id=$1) end,
		coalesce(m.start_ref::text,''),coalesce(m.start_binding,''),coalesce(m.mandate_ref::text,''),
		coalesce(m.mandate_binding,''),coalesce(m.command_key::text,''),coalesce(m.generation,0),
		coalesce(m.state,''),coalesce(m.reason_code,''),m.control_due,
 coalesce((select reason_code from ouf_mcp.analysis_table_draft where analysis_id=$1 and phase='BLOCKED'),'')
		from ouf_mcp.profile_analysis p left join ouf_mcp.analysis_batch_mandate m using(analysis_id)
		where p.analysis_id=$1 and p.service_principal_id=$2 and p.principal_id=$3 and p.tenant_id=$4 and p.profile->>'mode' in ($5,'TABLE_DISCOVERY_V1','API_SCHEMA_V1')`,
		id, scope.Service, scope.Principal, scope.Tenant, analysis.BatchMode).Scan(&raw, &stored, &revision, &createdAt, &seeded,
		&m.StartRef, &m.StartBinding, &m.Ref, &m.Binding, &m.CommandKey, &m.Generation, &m.State, &m.Reason, &controlDue, &tableBlock)
	if errors.Is(err, pgx.ErrNoRows) {
		return analysis.BatchStart{}, analysis.ErrScope
	}
	if err != nil {
		return analysis.BatchStart{}, err
	}
	if controlDue != nil && m.State == "PENDING" {
		m.ControlDue = *controlDue
	}
	var pin batchProfile
	if !slices.Contains(manifest.AnalysisManifests(checksum), stored) || json.Unmarshal(raw, &pin) != nil ||
		!validStoredProfile(pin.Profile, pin.Row) || (pin.Mode == analysis.SchemaMode) != (pin.Row != nil) {
		return analysis.BatchStart{}, analysis.ErrProfile
	}
	expected := analysis.ReopenedBatchID(analysis.BatchIDForVersion(scope, pin.Profile, pin.Epoch, pin.TableDiscoveryVersion), pin.Reopened)
	if pin.Reopened < 0 || pin.Reopened > 0 && (pin.TableDiscoveryVersion != 1 || pin.FileContracts.Model != "ouf.row-model.v2") {
		return analysis.BatchStart{}, analysis.ErrProfile
	}
	if pin.Row != nil {
		if !pin.Row.Contracts.Enabled() || pin.UnitRef != "collection:0" || pin.TableDiscoveryVersion != 0 {
			return analysis.BatchStart{}, analysis.ErrScope
		}
		expected = analysis.SchemaBatchID(scope, pin.Profile, pin.Epoch)
	}
	if pin.CSV != nil && (pin.TableDiscoveryVersion != 1 || pin.FileContracts.Model != "ouf.row-model.v2" || pin.CSV.Validate(scope.Tenant, pin.Profile) != nil) {
		return analysis.BatchStart{}, analysis.ErrProfile
	}
	if (pin.CSV != nil || pin.ReaderOpening) && m.State == "PENDING" {
		m.StartExpiresAtMs = pin.StartExpiresAtMs
	}
	if id != expected {
		return analysis.BatchStart{}, analysis.ErrProfile
	}
	if m.State == "ACTIVE" {
		view := m.BoundView()
		if view.AnalysisID != id || view.ExpiresAtMs <= 0 {
			return analysis.BatchStart{}, analysis.ErrProfile
		}
		m.Version = view.Version
	}
	epoch, opened := pin.Epoch, ""
	if pin.Current != "" {
		epoch, opened = pin.Current, pin.Epoch
	}
	return analysis.BatchStart{ID: id, TableBlock: tableBlock, Reopened: pin.Reopened, Opened: opened, Selection: pin.Selection, ReaderOpening: pin.ReaderOpening, ReaderContract: pin.ReaderContract, CSV: pin.CSV, Profile: pin.Profile, CreatedAt: createdAt, Epoch: epoch, Authority: pin.Authority,
		FileContracts: pin.FileContracts, Row: pin.Row, TableDiscoveryVersion: pin.TableDiscoveryVersion, Revision: revision, Seeded: seeded, Mandate: m, CompactSummary: pin.CompactSummary || pin.UnitRef == "table:0"}, nil
}

func (s *Store) ReadBatchStart(ctx context.Context, scope analysis.Scope, id, checksum string) (analysis.BatchStart, error) {
	return readBatchStart(ctx, s.pool, scope, id, checksum)
}

func (s *Store) LookupBatchStartCommand(ctx context.Context, scope analysis.Scope, checksum, key, intent string) (analysis.BatchStart, bool, error) {
	target, found, err := planReceipt(ctx, s.pool, scope, key, intent)
	if !found || err != nil {
		return analysis.BatchStart{}, found, err
	}
	start, err := s.ReadBatchStart(ctx, scope, target, checksum)
	return start, true, err
}

func (s *Store) SaveBatchStart(ctx context.Context, scope analysis.Scope, checksum, key, intent string, start analysis.BatchStart) (analysis.BatchStart, error) {
	return s.saveBatchStart(ctx, scope, checksum, key, intent, start, analysis.BatchMandate{})
}

func (s *Store) SaveBatchMandateStart(ctx context.Context, scope analysis.Scope, checksum, key, intent string, start analysis.BatchStart, mandate analysis.BatchMandate) (analysis.BatchStart, error) {
	if mandate.CommandKey != key || !analysis.ValidBatchAttempt(mandate.StartRef) || !analysis.ValidBatchHash(start.Epoch) ||
		mandate.Generation != 1 || mandate.StartBinding == "" {
		return analysis.BatchStart{}, analysis.ErrInvalid
	}
	return s.saveBatchStart(ctx, scope, checksum, key, intent, start, mandate)
}

func (s *Store) saveBatchStart(ctx context.Context, scope analysis.Scope, checksum, key, intent string, start analysis.BatchStart, mandate analysis.BatchMandate) (analysis.BatchStart, error) {
	expected := start.StartID(scope)
	if start.Row != nil {
		if !start.Row.Contracts.Enabled() || start.Profile.UnitRef != "collection:0" || start.TableDiscoveryVersion != 0 || mandate.StartRef == "" {
			return analysis.BatchStart{}, analysis.ErrInvalid
		}
		expected = analysis.SchemaBatchID(scope, start.Profile, start.OpeningEpoch())
	}
	if !scope.Valid() || !validStoredProfile(start.Profile, start.Row) || start.ID != expected {
		return analysis.BatchStart{}, analysis.ErrInvalid
	}
	var initialFence string
	seedBatch := func(tx pgx.Tx) (analysis.View, error) {
		mode := analysis.BatchMode
		if start.TableDiscoveryVersion == 1 {
			mode = "TABLE_DISCOVERY_V1"
		}
		if start.Row != nil {
			mode = analysis.SchemaMode
		}
		current := ""
		if start.Opened != "" {
			current = start.Epoch
		}
		raw, err := json.Marshal(batchProfile{Reopened: start.Reopened, Current: current, Selection: start.Selection, ReaderOpening: start.ReaderOpening, ReaderContract: start.ReaderContract, CSV: start.CSV, StartExpiresAtMs: mandate.StartExpiresAtMs, FileContracts: start.FileContracts, Row: start.Row, Profile: start.Profile, Mode: mode, TableDiscoveryVersion: start.TableDiscoveryVersion, Epoch: start.OpeningEpoch(),
			Authority: start.Authority, CompactSummary: start.CompactSummary})
		if err != nil {
			return analysis.View{}, err
		}
		// Use the candidate checksum so the predecessor cannot open a batch as legacy work.
		_, err = tx.Exec(ctx, `insert into ouf_mcp.profile_analysis
			(analysis_id,service_principal_id,principal_id,tenant_id,profile,manifest_checksum)
			values($1,$2,$3,$4,$5,$6) on conflict do nothing`,
			start.ID, scope.Service, scope.Principal, scope.Tenant, raw, checksum)
		if err != nil {
			return analysis.View{}, err
		}
		if err = lockBatchAnalysis(ctx, tx, scope, start.ID); err != nil {
			return analysis.View{}, err
		}
		retained, err := readBatchStart(ctx, tx, scope, start.ID, checksum)
		if err != nil {
			return analysis.View{}, err
		}
		if retained.ReaderOpening && !start.ReaderOpening {
			// Serialize completion with mandate revocation and competing replays.
			if retained.Seeded || start.CSV == nil || !openingMatches(retained.Selection, start.CSV) || start.CSV.Validate(scope.Tenant, start.Profile) != nil || mandate.Ref == "" || mandate.State != "ACTIVE" {
				return analysis.View{}, analysis.ErrConflict
			}
			var active bool
			err = tx.QueryRow(ctx, `select true from ouf_mcp.analysis_batch_mandate where analysis_id=$1 and state='ACTIVE' and mandate_ref=$2 and generation=$3 and mandate_binding=$4 and extract(epoch from clock_timestamp())*1000<$5 for share`, start.ID, mandate.Ref, mandate.Generation, mandate.Binding, mandate.BoundView().ExpiresAtMs).Scan(&active)
			if errors.Is(err, pgx.ErrNoRows) {
				return analysis.View{}, analysis.ErrConflict
			}
			if err != nil {
				return analysis.View{}, err
			}
			if _, err = tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=$2 where analysis_id=$1`, start.ID, raw); err != nil {
				return analysis.View{}, err
			}
			retained.CSV = start.CSV
		}
		if (retained.CSV == nil) != (start.CSV == nil) || start.CSV != nil && (retained.CSV.Pin.ProfileHash != start.CSV.Pin.ProfileHash || retained.CSV.Pin.PracticeRef != start.CSV.Pin.PracticeRef || retained.CSV.Pin.Catalog != start.CSV.Pin.Catalog || retained.CSV.Pin.Generation != start.CSV.Pin.Generation || retained.CSV.Pin.Version != start.CSV.Pin.Version) {
			return analysis.View{}, analysis.ErrConflict
		}
		if retained.Profile != start.Profile || retained.FileContracts != start.FileContracts ||
			(retained.Row == nil) != (start.Row == nil) || retained.Row != nil && retained.Row.Contracts != start.Row.Contracts {
			return analysis.View{}, analysis.ErrProfile
		}
		if retained.Authority != "" && retained.Authority != start.Authority {
			return analysis.View{}, analysis.ErrScope
		}
		if !retained.Seeded && !start.ReaderOpening {
			seed := seedBatchColumns
			if start.TableDiscoveryVersion == 1 {
				seed = seedTableDraft
			}
			if err = seed(ctx, tx, scope, checksum, start); err != nil {
				return analysis.View{}, err
			}
		}
		if !retained.Seeded && !start.ReaderOpening && analysis.FileBatchUnit(start.Profile.UnitRef) {
			limit := start.ProviderDispatchLimit
			if limit == 0 {
				limit = analysis.DefaultBatchProviderDispatches
			}
			if _, err := tx.Exec(ctx, `with claimed as (
				delete from ouf_mcp.analysis_batch_preview_usage where profile_key=$3
				returning case when seen_at>=statement_timestamp()-interval '24 hours' then preview_calls else 0 end as preview_calls
			) insert into ouf_mcp.analysis_batch_usage(analysis_id,provider_limit,preview_calls)
			values($1,$2,coalesce((select preview_calls from claimed),0))`,
				start.ID, limit, analysis.BatchPreviewUsageKey(scope, start.Profile)); err != nil {
				return analysis.View{}, err
			}
		}
		if mandate.StartRef != "" {
			if retained.Mandate.StartRef != "" {
				if retained.Mandate.StartRef != mandate.StartRef || retained.Mandate.CommandKey != key ||
					retained.Mandate.Generation != mandate.Generation || retained.Mandate.StartBinding != mandate.StartBinding {
					return analysis.View{}, analysis.ErrConflict
				}
			} else {
				initialFence = uuid.NewString()
				tag, err := tx.Exec(ctx, `insert into ouf_mcp.analysis_batch_mandate
					(analysis_id,start_ref,generation,command_key,start_binding,control_due,control_fence,control_started,control_attempts)
					select $1,$2,$3,$4,$5,clock_timestamp()+interval '65 seconds',$6,clock_timestamp(),1
					where not exists(select from ouf_mcp.analysis_batch_column where analysis_id=$1
						and (work_stage<>'PUBLISHED' or retry_attempts<>0 or fence is not null))`,
					start.ID, mandate.StartRef, mandate.Generation, key, mandate.StartBinding, initialFence)
				if err != nil {
					return analysis.View{}, err
				}
				if tag.RowsAffected() != 1 {
					return analysis.View{}, analysis.ErrConflict
				}
			}
		}
		return analysis.View{ID: retained.ID, Profile: retained.Profile, Revision: retained.Revision, Epoch: retained.Epoch}, nil
	}
	v, err := s.planCommandWithReplay(ctx, scope, checksum, key, intent, seedBatch, func(target string) (analysis.View, error) {
		if target != start.ID {
			return analysis.View{}, analysis.ErrProfile
		}
		// A 66a receipt may refer to a profile pin without any columns yet.
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return analysis.View{}, err
		}
		defer tx.Rollback(ctx)
		view, err := seedBatch(tx)
		if err == nil {
			err = tx.Commit(ctx)
		}
		return view, err
	})
	if err != nil {
		return analysis.BatchStart{}, err
	}
	saved, err := s.ReadBatchStart(ctx, scope, v.ID, checksum)
	saved.Mandate.ControlFence = initialFence
	return saved, err
}

func (s *Store) RecordBatchPreviewCall(ctx context.Context, scope analysis.Scope, profile analysis.Profile) error {
	if !scope.Valid() || !analysis.ValidBatchProfile(profile) || !analysis.FileBatchUnit(profile.UnitRef) {
		return analysis.ErrInvalid
	}
	_, err := s.pool.Exec(ctx, `with stale as (
		select profile_key from ouf_mcp.analysis_batch_preview_usage
		where seen_at < statement_timestamp()-interval '24 hours' and profile_key<>$1
		order by seen_at limit 32 for update skip locked
	), expired as (
		delete from ouf_mcp.analysis_batch_preview_usage using stale where analysis_batch_preview_usage.profile_key=stale.profile_key
	) insert into ouf_mcp.analysis_batch_preview_usage(profile_key,preview_calls) values($1,1)
		on conflict (profile_key) do update set seen_at=excluded.seen_at,
		preview_calls=case when analysis_batch_preview_usage.seen_at < excluded.seen_at-interval '24 hours' then 1
			else analysis_batch_preview_usage.preview_calls+1 end`, analysis.BatchPreviewUsageKey(scope, profile))
	return err
}

func lockBatchAnalysis(ctx context.Context, tx pgx.Tx, scope analysis.Scope, id string) error {
	var found bool
	err := tx.QueryRow(ctx, `select true from ouf_mcp.profile_analysis
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4 and profile->>'mode' in ($5,'TABLE_DISCOVERY_V1','API_SCHEMA_V1')
		for no key update`, id, scope.Service, scope.Principal, scope.Tenant, analysis.BatchMode).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return analysis.ErrScope
	}
	return err
}

func seedBatchColumns(ctx context.Context, tx pgx.Tx, scope analysis.Scope, checksum string, start analysis.BatchStart) error {
	pin, err := json.Marshal(start.Profile)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `with verified as materialized (
		select (h.n-1)::int as ordinal,h.name,p.batch_columns->((h.n-1)::int) as col
		from ouf_mcp.analysis_preview_progress p cross join lateral unnest(p.headers) with ordinality as h(name,n)
		where p.analysis_id=$1 and p.service_principal_id=$2 and p.principal_id=$3 and p.tenant_id=$4
		and p.manifest_checksum=any($5::char(64)[]) and p.profile=$6 and cardinality(p.headers)=$7 and p.batch_columns is not null
	), initial as (
		insert into ouf_mcp.analysis_column(analysis_id,ordinal,header,next_tool,outcome)
		select $1,ordinal,name,'',case when col->>'intent'='' then
			'{"state":"BLOCKED","reasonCode":"ANALYSIS_COLUMN_INVALID"}'::jsonb else '{"state":"PENDING"}'::jsonb end
		from verified returning analysis_id,ordinal,outcome
	), versions as (
		insert into ouf_mcp.analysis_column_version select analysis_id,ordinal,1,outcome from initial
	), states as (
		insert into ouf_mcp.analysis_batch_column(analysis_id,ordinal,state,due_at,intent,metadata)
		select i.analysis_id,i.ordinal,case when v.col->>'intent'='' then 'CLOSED' else 'PENDING' end,
			case when v.col->>'intent'<>'' then transaction_timestamp() end,v.col->>'intent',v.col-'intent'-'contextHash'
		from initial i join verified v using(ordinal) returning state
	)
	insert into ouf_mcp.analysis_counts(analysis_id,seq,total,blocked,pending,onboarding)
	select $1,1,count(*),count(*) filter(where state='CLOSED'),count(*) filter(where state='PENDING'),true
	from states having count(*)=$7`, start.ID, scope.Service, scope.Principal, scope.Tenant, manifest.AnalysisManifests(checksum), pin, start.Profile.ColumnCount)
	if err == nil && tag.RowsAffected() != 1 {
		err = analysis.ErrProfile
	}
	return err
}

func (s *Store) BatchPreviewProgress(ctx context.Context, scope analysis.Scope, id, checksum, epoch string) (analysis.Profile, int, error) {
	var pin analysis.Profile
	var raw []byte
	var offset int
	err := s.pool.QueryRow(ctx, `select profile,cardinality(headers) from ouf_mcp.analysis_preview_progress
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4
		and manifest_checksum=any($5::char(64)[]) and batch_columns is not null`,
		id, scope.Service, scope.Principal, scope.Tenant, manifest.AnalysisManifests(checksum)).Scan(&raw, &offset)
	if errors.Is(err, pgx.ErrNoRows) {
		return pin, 0, nil
	}
	if err == nil && (json.Unmarshal(raw, &pin) != nil || !analysis.ValidBatchProfile(pin) || !s.validBatchStorageID(ctx, scope, checksum, pin, epoch, id) || offset > pin.ColumnCount) {
		err = analysis.ErrProfile
	}
	return pin, offset, err
}

func (s *Store) CheckBatchPreviewContext(ctx context.Context, scope analysis.Scope, id, hash string) error {
	var stored string
	err := s.pool.QueryRow(ctx, `select coalesce(batch_columns->0->>'contextHash','') from ouf_mcp.analysis_preview_progress
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4`,
		id, scope.Service, scope.Principal, scope.Tenant).Scan(&stored)
	if err == nil && hash != stored && stored != "" {
		return analysis.ErrConflict
	}
	return err
}

func (s *Store) SaveBatchPreviewPage(ctx context.Context, scope analysis.Scope, id, checksum, epoch string, pin analysis.Profile, offset int, columns []analysis.BatchPreviewColumn) error {
	if !scope.Valid() || !analysis.ValidBatchProfile(pin) || !s.validBatchStorageID(ctx, scope, checksum, pin, epoch, id) ||
		offset < 0 || len(columns) == 0 || len(columns) > 128 || offset+len(columns) > pin.ColumnCount {
		return analysis.ErrProfile
	}
	names := make([]string, len(columns))
	for n, col := range columns {
		names[n] = col.Name
	}
	profile, err := json.Marshal(pin)
	if err != nil {
		return err
	}
	data, err := json.Marshal(columns)
	if err != nil {
		return err
	}
	if offset == 0 {
		tag, err := s.pool.Exec(ctx, `insert into ouf_mcp.analysis_preview_progress
			(analysis_id,service_principal_id,principal_id,tenant_id,manifest_checksum,profile,headers,batch_columns)
			values($1,$2,$3,$4,$5,$6,$7,$8) on conflict do nothing`, id, scope.Service, scope.Principal, scope.Tenant, checksum, profile, names, data)
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}
	}
	allowed := manifest.AnalysisManifests(checksum)
	tag, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_preview_progress set headers=headers || $7::text[],batch_columns=batch_columns || $8::jsonb
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4 and manifest_checksum=any($5::char(64)[])
		and profile=$6 and batch_columns is not null and cardinality(headers)=$9
		and coalesce(batch_columns->0->>'contextHash','') in ('',coalesce($8::jsonb->0->>'contextHash',''))`, id, scope.Service, scope.Principal, scope.Tenant, allowed, profile, names, data, offset)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var samePage bool
	err = s.pool.QueryRow(ctx, `select exists(select from ouf_mcp.analysis_preview_progress p
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4 and manifest_checksum=any($5::char(64)[])
		and profile=$6 and headers[$9+1:$9+cardinality($7::text[])]=$7
		and (select jsonb_agg(value order by n) from jsonb_array_elements(p.batch_columns) with ordinality as b(value,n)
		     where n>$9 and n<=$9+cardinality($7::text[]))=$8)`, id, scope.Service, scope.Principal, scope.Tenant, allowed, profile, names, data, offset).Scan(&samePage)
	if err == nil && !samePage {
		err = analysis.ErrProfile
	}
	return err
}
