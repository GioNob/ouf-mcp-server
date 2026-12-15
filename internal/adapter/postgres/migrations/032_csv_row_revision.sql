-- The batch owns the immutable tenant, subject, asset, unit and model UUID.
-- A new proposal never overwrites an earlier basis.
create table ouf_mcp.csv_row_revision (
 analysis_id char(64) not null references ouf_mcp.analysis_table_draft,
 revision bigint not null check (revision>0),
 command_key uuid not null,
 checkpoint jsonb not null,
 primary key (analysis_id,revision),
 unique (analysis_id,command_key)
);
