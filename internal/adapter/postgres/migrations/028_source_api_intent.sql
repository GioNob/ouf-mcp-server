-- Immutable owner intent for authorized command reconciliation. The generation
-- fences late observations from an earlier admission of the same owner command.
create table ouf_mcp.source_api_intent (
 service_principal_id text not null,
 principal_id text not null,
 tenant_id text not null,
 command_key uuid not null,
 arguments jsonb not null check (jsonb_typeof(arguments) = 'object'),
 admission_key uuid not null,
 generation integer not null default 1 check (generation between 1 and 128),
 deadline timestamptz not null default (transaction_timestamp() + interval '24 hours'),
 not_before timestamptz not null default transaction_timestamp(),
 unique (service_principal_id, principal_id, tenant_id, admission_key),
 primary key (service_principal_id, principal_id, tenant_id, command_key)
);

create table ouf_mcp.source_api_read_budget (
 service_principal_id text not null,
 principal_id text not null,
 tenant_id text not null,
 capability_id text not null,
 operation_key text not null,
 attempts integer not null default 0 check (attempts between 0 and 128),
 deadline timestamptz not null default (transaction_timestamp() + interval '24 hours'),
 not_before timestamptz not null default transaction_timestamp(),
 exhausted boolean not null default false,
 outcome_code text not null default 'SOURCE_UNAVAILABLE',
 active_attempt uuid unique,
 primary key (service_principal_id, principal_id, tenant_id, capability_id, operation_key)
);
