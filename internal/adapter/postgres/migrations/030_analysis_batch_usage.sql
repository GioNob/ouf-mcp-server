-- Additive D-080 change. The predecessor reads its original tables and
-- migration checksums. Only the candidate's file batches use these counters.
create table ouf_mcp.analysis_batch_usage (
 analysis_id char(64) primary key references ouf_mcp.profile_analysis on delete cascade,
 preview_calls bigint not null default 0 check (preview_calls >= 0),
 plan_calls bigint not null default 0 check (plan_calls >= 0),
 read_calls bigint not null default 0 check (read_calls >= 0),
 wait_calls bigint not null default 0 check (wait_calls >= 0),
 step_calls bigint not null default 0 check (step_calls >= 0),
 provider_dispatches bigint not null default 0 check (provider_dispatches >= 0),
 provider_limit integer check (provider_limit between 1 and 131072)
);

-- A preview precedes its analysis ID. Aggregate successful reads by the
-- verified immutable unit and caller until the plan claims the count.
create table ouf_mcp.analysis_batch_preview_usage (
 profile_key char(64) primary key,
 preview_calls bigint not null check (preview_calls > 0),
 seen_at timestamptz not null default statement_timestamp()
);
create index on ouf_mcp.analysis_batch_preview_usage(seen_at);
