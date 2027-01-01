-- Local settlement charges the maximum. It cannot cite an owner receipt.
alter table ouf_mcp.budget_object_debt
 add column charged_at_maximum boolean not null default false,
 drop constraint budget_object_debt_check,
 add constraint budget_object_debt_resolution check (
  (debt_state='ACTIVE' and resolved_at is null and owner_evidence_ref is null and not charged_at_maximum)
  or (debt_state='RESOLVED' and resolved_at is not null and
      (charged_at_maximum = (owner_evidence_ref is null))));

create index tool_attempt_lost_read_queue on ouf_mcp.tool_attempt(unknown_since,attempt_id)
 where state in ('UNKNOWN','UNRESOLVED') and operation_class in ('READ','SEARCH');
