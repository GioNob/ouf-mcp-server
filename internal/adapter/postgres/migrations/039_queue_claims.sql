-- Claim failures precede dispatch. Keep them separate from the mandate
-- control lease, the owner's budget and every column's work checkpoint.
alter table ouf_mcp.analysis_batch_mandate
 add column claim_failures integer not null default 0 check (claim_failures between 0 and 128),
 add column claim_started timestamptz,
 add column claim_after timestamptz,
 add column claim_reason text not null default '';

-- Keep the original work and deadline for manual reconciliation.
alter table ouf_mcp.analysis_table_item
 add column claim_reason text not null default '';

-- A negative lookup releases the worker lease but not the retry clock.
-- Reserving a lookup is not evidence that the worker reached the owner.
alter table ouf_mcp.tool_attempt
 add column recovery_attempts integer not null default 0 check (recovery_attempts between 0 and 128),
 add column recovery_checked_at timestamptz,
 add column recovery_after timestamptz,
 add column recovery_reason text not null default '';
