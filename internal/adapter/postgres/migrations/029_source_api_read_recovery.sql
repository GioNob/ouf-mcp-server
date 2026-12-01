-- A successful evidence reconciliation ends the read incident, as does a
-- successful response reconciled by the dispatching worker.
create function ouf_mcp.release_recovered_source_api_read()
returns trigger language plpgsql security definer
set search_path=pg_catalog
as $$
begin
 delete from ouf_mcp.source_api_read_budget where active_attempt=new.attempt_id;
 return new;
end $$;

revoke all on function ouf_mcp.release_recovered_source_api_read() from public;

create trigger release_recovered_source_api_read after update of state on ouf_mcp.tool_attempt
for each row when (
 old.state in ('UNKNOWN','UNRESOLVED') and new.state='SUCCEEDED'
 and new.capability_id in ('ouf.source.api.read','ouf.source.api.bindings.read','ouf.source.api.collections.read')
) execute function ouf_mcp.release_recovered_source_api_read();

-- Settle stranded budgets for reads whose success was already recorded.
delete from ouf_mcp.source_api_read_budget b
using ouf_mcp.tool_attempt a
where b.active_attempt=a.attempt_id and a.state='SUCCEEDED';
