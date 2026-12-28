ALTER TABLE ouf_mcp.tool_attempt
    ADD COLUMN codelist_abstention bytea,
    ADD CONSTRAINT codelist_abstention_scope CHECK (
        codelist_abstention IS NULL OR (
            capability_id IN ('ouf.managed-source.onboarding.review.prepare','ouf.source.api.prepare')
            AND state = 'FAILED' AND owner_status = 422
            AND octet_length(codelist_abstention) BETWEEN 1 AND 65536
        )
    );
