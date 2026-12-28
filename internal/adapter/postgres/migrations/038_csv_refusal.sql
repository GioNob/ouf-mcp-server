ALTER TABLE ouf_mcp.tool_attempt
    ADD COLUMN csv_refusal bytea,
    ADD CONSTRAINT csv_refusal_scope CHECK (
        csv_refusal IS NULL OR (
            capability_id = 'ouf.managed-source.onboarding.review.prepare'
            AND state = 'FAILED' AND owner_status = 422
            AND octet_length(csv_refusal) BETWEEN 1 AND 65536
        )
    );
