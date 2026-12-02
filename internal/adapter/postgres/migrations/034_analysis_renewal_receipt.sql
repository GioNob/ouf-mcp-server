create table ouf_mcp.analysis_renewal_receipt (
    issuer text not null, workload text not null, tenant text not null, subject text not null,
    command_key uuid not null, fingerprint text not null,
    review_ref text not null references ouf_mcp.analysis_renewal_proposal,
    receipt bytea not null, authority jsonb,
    primary key (issuer,workload,tenant,subject,command_key)
);
