-- Voce 110. The term proposals a practice issued, so that a new chat lists
-- them from the analysis alone. Only the owner of the practice links or reads.
create table ouf_mcp.analysis_proposal (
 analysis_id char(64) not null references ouf_mcp.profile_analysis on delete cascade,
 command_key text not null check (command_key ~ '^[A-Za-z0-9_:.-]{1,128}$'),
 recorded_at timestamptz not null default transaction_timestamp(),
 primary key (analysis_id,command_key)
);
create index analysis_proposal_order on ouf_mcp.analysis_proposal(analysis_id,recorded_at,command_key);
