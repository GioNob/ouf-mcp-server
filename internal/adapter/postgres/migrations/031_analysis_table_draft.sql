-- D-080 / D-129. Source predecessor dt2: 4478e5b79a835d9e6dc21dc4d0805e0805725029.
-- Dependencies: 014, 016, 023, 026, 030. Writes start only on a verified plan
-- with tableDiscoveryVersion=1. The predecessor has no reader or queue here.
create table ouf_mcp.analysis_table_draft (
 analysis_id char(64) primary key references ouf_mcp.profile_analysis,
 review_id uuid not null unique,
 review_origin text not null,
 revision bigint not null default 1,
 phase text not null default 'ROW_CLASSES' check (phase in ('ROW_CLASSES','CLASS_CHOICE','DISCOVERY','DRAFT','SUBMITTED','CONFIRMED','BLOCKED')),
 catalog_hash text not null default '',
 row_class jsonb not null default '{}',
 reason_code text not null default '',
 mapping_hash text not null default '',
 total int not null check (total between 1 and 1024),
 pending int not null default 0 check (pending >= 0),
 semantic_required int not null default 0 check (semantic_required >= 0),
 due_at timestamptz,
 fence uuid,
 lease_until timestamptz,
 arguments_hash text,
 row_work jsonb not null default '{}',
 current_ordinals int[],
 review_actor_service text,
 semantic_work jsonb not null default '{}',
 semantic_due timestamptz,
 compiled_mapping jsonb,
 confirmed_publications jsonb
);
create index analysis_table_lease on ouf_mcp.analysis_table_draft(lease_until) where lease_until is not null;
create index analysis_table_due on ouf_mcp.analysis_table_draft(due_at,analysis_id) where due_at is not null;

create table ouf_mcp.analysis_table_item (
 analysis_id char(64) not null references ouf_mcp.analysis_table_draft,
 ordinal int not null check (ordinal between 0 and 1023),
 name text not null,
 metadata jsonb not null,
 disposition jsonb not null default '{"kind":"OPEN","reasonCode":"EVIDENCE_PENDING"}'
   check (jsonb_typeof(disposition)='object' and disposition ? 'kind' and disposition->>'kind' in ('PUBLISHED','CANDIDATE','GROUP','NATIVE_KEY','CODELIST','PROPOSE','EXCLUDE','OPEN')),
 work jsonb not null default '{}',
 effect jsonb not null default '{}',
 effect_due timestamptz,
 due_at timestamptz,
 primary key (analysis_id,ordinal)
);

create index analysis_table_effect_due on ouf_mcp.analysis_table_item(analysis_id,effect_due,ordinal) where effect_due is not null;
create index analysis_table_item_due on ouf_mcp.analysis_table_item(analysis_id,due_at,ordinal) where due_at is not null;

create table ouf_mcp.analysis_table_receipt (
 service_principal_id text not null,
 principal_id text not null,
 tenant_id text not null,
 command_key text not null,
 analysis_id char(64) not null references ouf_mcp.analysis_table_draft,
 fingerprint char(64) not null,
 receipt jsonb not null,
 primary key (service_principal_id,principal_id,tenant_id,command_key)
);
