-- D-155. After the fast provider allowance all dispatch paths share
-- one slow slot per analysis, committed with the existing transport fence.
alter table ouf_mcp.analysis_batch_usage add column provider_after timestamptz;
update ouf_mcp.analysis_batch_usage set provider_after=transaction_timestamp()+interval '15 minutes'
where provider_dispatches>=coalesce(provider_limit,8192);
