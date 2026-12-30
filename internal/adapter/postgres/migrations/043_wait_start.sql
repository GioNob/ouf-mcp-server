-- One clock per caller and logical operation. No arguments, receipt or authority.
create table ouf_mcp.wait_start (
    operation_digest bytea primary key check (octet_length(operation_digest) = 32),
    first_seen timestamptz not null
);
