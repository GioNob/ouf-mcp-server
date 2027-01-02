-- No proposal revision or owner command is consumed by a semantic review.
alter table ouf_mcp.analysis_table_draft add column csv_terms jsonb;
