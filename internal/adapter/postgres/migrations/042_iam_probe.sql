-- One IAM bundle endpoint per MCP installation. No policy data or tokens.
create table ouf_mcp.iam_probe (
    singleton boolean primary key default true check (singleton),
    generation bigint not null default 0 check (generation >= 0),
    failures bigint not null default 0 check (failures >= 0),
    outage_since timestamptz,
    not_before timestamptz,
    lease_until timestamptz,
    check ((failures = 0 and outage_since is null and not_before is null)
        or (failures > 0 and outage_since is not null and not_before is not null and not_before > outage_since))
);
insert into ouf_mcp.iam_probe default values;
