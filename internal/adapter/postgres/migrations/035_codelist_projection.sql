-- Historical offers are projected on read. Preserve their original evidence.
alter table ouf_mcp.analysis_batch_offer
 add column projection_version smallint not null default 1;

alter table ouf_mcp.analysis_batch_offer alter column projection_version set default 2;
