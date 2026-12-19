-- Refresh the saved display in place. Keep membership, versions, owner
-- evidence, command keys, deadlines, retry budgets and progress unchanged.
alter table ouf_mcp.analysis_batch_offer
 add column projection_version smallint not null default 1;

update ouf_mcp.analysis_batch_offer o
set items = (
 select jsonb_agg(jsonb_set(
   jsonb_set(entry, '{Item,examples}', '[]'::jsonb),
   '{Item,truncatedFields}', coalesce(entry#>'{Item,truncatedFields}', '[]'::jsonb) - 'examples'
 ) order by pos)
 from jsonb_array_elements(o.items) with ordinality as x(entry,pos)
), projection_version = 2
where items @? '$[*].Item.examples[*]' or items @? '$[*].Item.truncatedFields[*] ? (@ == "examples")';

alter table ouf_mcp.analysis_batch_offer alter column projection_version set default 2;
