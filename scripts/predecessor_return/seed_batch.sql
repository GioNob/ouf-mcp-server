-- Seed two completed first-round columns in the isolated test database.
-- The candidate creates the offer, records the partial decision, and dispatches the effect.
with fixture as (
    select '4ca07e39-79b2-42f0-86bb-217d03f1abd3' as asset_id,
           '172609d4-8856-450e-b1fa-df6e8209b333' as profile_id,
           encode(sha256(convert_to('["d080",1]', 'UTF8')), 'hex') as epoch
), analysis as (
    insert into ouf_mcp.profile_analysis
        (analysis_id, service_principal_id, principal_id, tenant_id, profile, manifest_checksum)
    select encode(sha256(convert_to(format(
               '["ouf.profile-analysis.v1","BATCH_V1",{"Service":"mcp","Principal":"analyst","Tenant":"ci"},"%s","%s","%s"]',
               asset_id, profile_id, epoch), 'UTF8')), 'hex'),
           'mcp', 'analyst', 'ci',
           jsonb_build_object('mode', 'BATCH_V1', 'assetId', asset_id, 'profileId', profile_id,
                              'profileVersion', 1, 'schemaHash', 'sha256:' || repeat('a', 64),
                              'columnCount', 2, 'policyEpoch', epoch),
           :'manifest'
    from fixture
    returning analysis_id
), evidence as (
    select analysis_id, ordinal, gen_random_uuid() as request_id
    from analysis cross join generate_series(0, 1) as cols(ordinal)
), columns as (
    insert into ouf_mcp.analysis_column (analysis_id, ordinal, header, request_id, next_tool, outcome)
    select analysis_id, ordinal, 'Fixture ' || ordinal, request_id, '',
           jsonb_build_object('state', 'NO_CANDIDATES', 'requestId', request_id,
                              'candidateCount', 0, 'observedAt', statement_timestamp())
    from evidence
    returning analysis_id, ordinal, header, outcome
), versions as (
    insert into ouf_mcp.analysis_column_version (analysis_id, ordinal, seq, outcome)
    select analysis_id, ordinal, 1, outcome from columns
), batch_columns as (
    insert into ouf_mcp.analysis_batch_column
        (analysis_id, ordinal, state, intent, metadata, work_stage, evidence_version, completed_count)
    select analysis_id, ordinal, 'READY_FOR_DECISION', lower(header), '{"dataType":"string","examples":[]}',
           'CANDIDATES', 'fixture', 0
    from columns
    returning analysis_id
)
insert into ouf_mcp.analysis_counts (analysis_id, seq, total, blocked, pending, zero_count, onboarding)
select analysis_id, 1, count(*), 0, 0, count(*), true
from batch_columns group by analysis_id returning analysis_id;
