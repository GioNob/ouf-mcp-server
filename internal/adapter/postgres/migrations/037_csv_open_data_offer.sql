CREATE TABLE ouf_mcp.csv_open_data_offer (
    scope_practice_hash bytea PRIMARY KEY CHECK (octet_length(scope_practice_hash) = 32)
);
