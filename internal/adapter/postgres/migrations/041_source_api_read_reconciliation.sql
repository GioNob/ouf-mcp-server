-- Detach only a settled idempotent read. Its reservation, history and
-- object debt are independent. Late success can close the incident until
-- the next admission, which consumes this fence under the same row lock.
alter table ouf_mcp.source_api_read_budget add column recovered_attempt uuid unique;

drop trigger release_recovered_source_api_read on ouf_mcp.tool_attempt;
create or replace function ouf_mcp.release_recovered_source_api_read()
returns trigger language plpgsql security definer
set search_path=pg_catalog
as $$
begin
 if new.state='SUCCEEDED' then
  delete from ouf_mcp.source_api_read_budget
   where active_attempt=new.attempt_id or
    (active_attempt is null and recovered_attempt=new.attempt_id);
 else
  update ouf_mcp.source_api_read_budget
   set active_attempt=null,recovered_attempt=new.attempt_id,
       not_before=greatest(not_before,new.owner_due,new.recovery_after)
   where active_attempt=new.attempt_id;
 end if;
 return new;
end $$;

create trigger release_recovered_source_api_read after update of state on ouf_mcp.tool_attempt
for each row when (
 old.state in ('UNKNOWN','UNRESOLVED') and new.state in ('SUCCEEDED','UNRESOLVED','FAILED')
 and new.operation_class='READ' and new.capability_id in ('ouf.source.api.read','ouf.source.api.bindings.read','ouf.source.api.collections.read',
 'ouf.ingestion.delta.read','ouf.onboarding.schema-notices.read')
) execute function ouf_mcp.release_recovered_source_api_read();

update ouf_mcp.source_api_read_budget b
 set active_attempt=null,recovered_attempt=a.attempt_id,
     not_before=greatest(b.not_before,a.owner_due,a.recovery_after)
 from ouf_mcp.tool_attempt a where b.active_attempt=a.attempt_id
 and a.operation_class='READ' and a.capability_id=b.capability_id
 and a.capability_id in ('ouf.source.api.read','ouf.source.api.bindings.read','ouf.source.api.collections.read',
 'ouf.ingestion.delta.read','ouf.onboarding.schema-notices.read')
 and a.state in ('UNRESOLVED','FAILED');

delete from ouf_mcp.source_api_read_budget b using ouf_mcp.tool_attempt a
 where b.active_attempt=a.attempt_id and a.operation_class='READ'
 and a.capability_id=b.capability_id and a.capability_id in ('ouf.source.api.read','ouf.source.api.bindings.read','ouf.source.api.collections.read',
 'ouf.ingestion.delta.read','ouf.onboarding.schema-notices.read')
 and a.state='SUCCEEDED';
