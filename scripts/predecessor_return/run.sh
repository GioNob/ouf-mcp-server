#!/usr/bin/env bash
set -Eeuo pipefail

report_error() {
  local status=$1 file=$2 line=$3 command=$4
  command=${command//%/%25}
  command=${command//$'\r'/%0D}
  command=${command//$'\n'/%0A}
  printf '::error::%s:%s: exit %s: %s\n' "$file" "$line" "$status" "$command" >&2
  if [[ -n "${app:-}" ]] && docker container inspect "$app" >/dev/null 2>&1; then
    docker logs "$app" >&2 || true
  fi
}
trap 'report_error "$?" "${BASH_SOURCE[0]}" "$LINENO" "$BASH_COMMAND"' ERR

: "${OLD_IMAGE:?deployed image ID required}" "${NEW_IMAGE:?candidate image ID required}" "${SOURCE_API_PROBE:?candidate Source API test binary required}"
dir=$(cd "$(dirname "$0")" && pwd)
scope="d080-${GITHUB_RUN_ID:-local}-$$"
db="$scope-db"
fixture="$scope-fixture"
app="$scope-app"
cleanup() {
  docker rm -fv "$app" "$fixture" "$db" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# One isolated loopback namespace for PostgreSQL, the synthetic owner and MCP.
docker run --pull=never -d --name "$db" --network none \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=mcp_test postgres:17 >/dev/null
shared=(--pull=never --network "container:$db")
sql() { docker exec -i "$db" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d mcp_test "$@"; }
for ((i=0; i<30; i++)); do
  if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres -d mcp_test >/dev/null; then break; fi
  sleep 1
done
sql <<'SQL'
create role mcp_app login;
alter default privileges for role postgres grant select,insert,update,delete on tables to mcp_app;
alter default privileges for role postgres grant usage on sequences to mcp_app;
SQL
docker run "${shared[@]}" -d --name "$fixture" -v "$dir:/test:ro" \
  python:3.12-alpine python -B /test/owner.py >/dev/null
probe() { docker exec "$fixture" python -B /test/probe.py "$@"; }
probe wait-owner
source_api_probe() {
  docker run "${shared[@]}" --rm --entrypoint /app/source-api.test \
    -v "$SOURCE_API_PROBE:/app/source-api.test:ro" \
    -e 'MCP_PREDECESSOR_SOURCE_API_DATABASE_URL=postgres://mcp_app@127.0.0.1/mcp_test?sslmode=disable' \
    "$NEW_IMAGE" -test.run '^TestPredecessorReturnSourceAPIRead$' -test.v
}

migrate() {
  docker run "${shared[@]}" --rm \
    -e 'MCP_DATABASE_URL=postgres://postgres@127.0.0.1/mcp_test?sslmode=disable' "$1" migrate
}
schema() { sql -c 'select max(version) from ouf_mcp.schema_migration'; }
schema_history() {
  sql -v through="$1" <<'SQL'
select version,checksum from ouf_mcp.schema_migration where version <= :'through' order by version;
SQL
}
start() {
  local image=$1 phase=$2
  local run_env=()
  if [[ "$phase" == issuing* ]]; then
    run_env=(-v "$dir/../../internal/manifest/capabilities.json:/fixture-manifest.json:ro"
      -e OUF_ANALYSIS_RUN_ENABLED=true -e OUF_ANALYSIS_WORKLOAD=fixture-mcp
      -e 'OUF_ANALYSIS_RUN_LIMITS={"OwnerDedupQualified":true,"ProofSeconds":5,"WaitSeconds":60,"LifetimeSeconds":3600,"ActivePlans":1,"ProviderSlots":1,"PreviewPageSize":1,"Maximum":{"Calls":8,"Attempts":8,"Objects":256,"Bytes":4194304,"Millis":60000},"Shared":{"TenantBytes":16777216,"SourceBytes":8388608,"TenantQueue":2,"SourceQueue":2,"TenantSlots":2,"SourceSlots":1,"DependencySlots":2,"TenantPerMinute":8,"SourcePerMinute":8,"DependencyPerMinute":8}}'
      -e OUF_ANALYSIS_MANIFEST_FILE=/fixture-manifest.json)
  fi
  docker run "${shared[@]}" "${run_env[@]}" -d --name "$app" \
    -e 'MCP_DATABASE_URL=postgres://mcp_app@127.0.0.1/mcp_test?sslmode=disable' \
    -e MCP_AUTHORIZATION_BUNDLE_ENDPOINT=http://127.0.0.1:8081/bundle \
    -e MCP_GATEWAY_ENDPOINT=http://127.0.0.1:8081/execute \
    -e MCP_WORKLOAD_TOKEN=d080-fixture -e MCP_FINGERPRINT_KEY=d080-synthetic-fingerprint-key-for-ci \
    "$image" server >/dev/null
  [[ "$(docker inspect --format '{{.Image}}' "$app")" == "$image" ]]
  if ! probe wait-ready; then
    echo "::error::$phase failed readiness on schema $(schema); stopping before probes"
    if [[ "$phase" == predecessor-return ]]; then
      printf '## Domande aperte\n\nRitorno fermato alla readiness (schema %s → %s). Consultare il log di avvio del predecessore.\n' \
        "$before" "$after" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
    fi
    docker logs "$app"
    exit 1
  fi
}
stop() {
  docker stop "$app" >/dev/null
  docker rm "$app" >/dev/null
}

batch_checkpoint() {
  sql -v id="$batch_id" <<'SQL'
select to_jsonb(p) from ouf_mcp.profile_analysis p where analysis_id=:'id';
select to_jsonb(t) from ouf_mcp.profile_analysis_task t where analysis_id=:'id' order by ordinal;
select to_jsonb(c) from ouf_mcp.analysis_column c where analysis_id=:'id' order by ordinal;
select to_jsonb(c) from ouf_mcp.analysis_counts c where analysis_id=:'id' order by seq;
select to_jsonb(b) from ouf_mcp.analysis_batch_column b where analysis_id=:'id' order by ordinal;
select to_jsonb(o) from ouf_mcp.analysis_batch_offer o where analysis_id=:'id' order by batch_id;
select to_jsonb(r) from ouf_mcp.analysis_batch_receipt r where analysis_id=:'id' order by command_key;
select to_jsonb(c) from ouf_mcp.analysis_batch_choice c where analysis_id=:'id' order by command_key,ordinal;
SQL
}

# Join each phase's actual command to its audit, reconciled budget and claim.
# Keep stable IDs as witnesses across migrations and the final retry.
witness() {
  local row
  row=$(sql -v key="d080-discovery-key-$1" <<'SQL'
select a.attempt_id, c.request_hash, a.replay_result_id, e.audit_event_id, w.budget_window_id
from ouf_mcp.idempotency_claim c
join ouf_mcp.tool_attempt a using(attempt_id)
join ouf_mcp.audit_event e using(attempt_id)
join ouf_mcp.attempt_admission_context x using(attempt_id)
join ouf_mcp.budget_reservation r using(attempt_id)
join ouf_mcp.budget_window w on w.budget_window_id=x.budget_window_id
where c.idempotency_key=:'key' and c.capability_id='ouf.semantic.discovery'
  and a.state='SUCCEEDED' and a.replay_result_id is not null
  and r.budget_window_id=w.budget_window_id and r.state='RECONCILED' and r.actual_tool_calls=1
  and e.event_type='TOOL_ATTEMPT_RECONCILED' and w.consumed_tool_calls>0;
SQL
  )
  if [[ -z "$row" || "$row" == *$'\n'* ]]; then
    echo "Expected one complete database witness for $1" >&2
    return 1
  fi
  echo "$row"
}

migrate "$OLD_IMAGE"
sql -c 'grant usage on schema ouf_mcp to mcp_app'
before=$(schema)
echo "Predecessor schema $before"
if [[ "$before" != 29 ]]; then
  echo "::error::Deployed MCP #138 must start at schema 29"
  exit 1
fi
predecessor_history=$(schema_history "$before")
[[ "$(cut -d'|' -f1 <<< "$predecessor_history")" == "$(seq 1 "$before")" ]]
start "$OLD_IMAGE" predecessor
probe seed predecessor
old_witness=$(witness predecessor)
stop

migrate "$NEW_IMAGE"
after=$(schema)
echo "Candidate schema $after"
if [[ "$after" != 34 ]]; then
  echo "::error::The D-091 candidate must migrate to schema 34"
  exit 1
fi
candidate_history=$(schema_history "$after")
[[ "$(cut -d'|' -f1 <<< "$candidate_history")" == "$(seq 1 "$after")" ]]
[[ "$(schema_history "$before")" == "$predecessor_history" ]]
# MCP-50U-10. Capture a real candidate checkpoint between admission and issue.
# The synthetic execute origin uses HTTP. The mandate client requires HTTPS,
# so issue fails before transmission and no worker runs in this probe.
run_witness() {
  sql -c "select r.analysis_id,r.state,c.command_key,r.seq,r.fence,r.issue_attempts,r.deadline,md5(r.checkpoint::text),
    (select count(*) from ouf_mcp.analysis_run_attempt where analysis_id=r.analysis_id)
    from ouf_mcp.analysis_run r join ouf_mcp.analysis_run_command c using(analysis_id)
    where r.state='BLOCKED' and r.reason='ANALYSIS_AUTHORITY_UNAVAILABLE' and r.mandate is null"
}
start "$NEW_IMAGE" issuing
source "$dir/retention_032.sh"
# Ordinary readiness must precede the separately authorized installer.
purge='ouf_mcp.purge_analysis_run_history(text,timestamptz,timestamptz,timestamptz,integer)'
[[ "$(sql -c "select to_regprocedure('$purge') is null")" == t ]]
[[ "$(sql -c "select bool_and(has_table_privilege('mcp_app',oid,'DELETE'))
  from pg_class where oid in ('ouf_mcp.analysis_run_read'::regclass,
    'ouf_mcp.analysis_run_snapshot'::regclass,'ouf_mcp.analysis_run_attempt'::regclass)")" == t ]]
retention_smoke
[[ "$(schema)" == "$after" && "$(schema_history "$after")" == "$candidate_history" ]]
[[ "$(sql -c "select has_function_privilege('ouf_mcp_maintenance_role','$purge','EXECUTE')
  and not has_function_privilege('mcp_app','$purge','EXECUTE')
  and not exists(select 1 from pg_class where oid in ('ouf_mcp.analysis_run_read'::regclass,
    'ouf_mcp.analysis_run_snapshot'::regclass,'ouf_mcp.analysis_run_attempt'::regclass)
    and has_table_privilege('mcp_app',oid,'DELETE'))")" == t ]]
probe issue-checkpoint
run_checkpoint=$(run_witness)
[[ -n "$run_checkpoint" && "$run_checkpoint" != *$'\n'* ]]
stop

start "$NEW_IMAGE" candidate
source_api_probe
probe execute-predecessor
probe seed candidate
new_witness=$(witness candidate)
candidate_manifest=$(sql -c "select manifest_checksum from ouf_mcp.tool_attempt
  where idempotency_key='d080-discovery-key-candidate' and capability_id='ouf.semantic.discovery'")
[[ "$candidate_manifest" =~ ^[0-9a-f]{64}$ ]]
batch_id=$(sql -v manifest="$candidate_manifest" < "$dir/seed_batch.sql")
[[ "$batch_id" =~ ^[0-9a-f]{64}$ ]]
probe seed-batch "$batch_id"
docker kill "$app" >/dev/null
docker rm "$app" >/dev/null
effect_key=$(sql -v id="$batch_id" <<'SQL'
select c.effect_key from ouf_mcp.analysis_batch_choice c
join ouf_mcp.analysis_batch_column b using(analysis_id,ordinal)
where c.analysis_id=:'id' and c.ordinal=0 and c.effect_state='PENDING'
  and b.state='RUNNING' and b.work_stage='PROPOSE' and b.transport_fence=b.fence;
SQL
)
[[ "$effect_key" =~ ^[0-9a-f-]{36}$ ]]
checkpoint=$(batch_checkpoint)

start "$OLD_IMAGE" predecessor-return
probe return
[[ "$(run_witness)" == "$run_checkpoint" ]]
[[ "$(schema)" == "$after" ]]
returned_history=$(schema_history "$after")
[[ "$returned_history" == "$candidate_history" ]]
[[ "$(witness predecessor)" == "$old_witness" ]]
[[ "$(witness candidate)" == "$new_witness" ]]
witness return >/dev/null
probe batch-isolated
[[ "$(batch_checkpoint)" == "$checkpoint" ]]
stop

start "$NEW_IMAGE" candidate-resume
source_api_probe
probe resume-batch
owner_ref=
for ((i=0; i<75; i++)); do
  owner_ref=$(sql -v id="$batch_id" -v key="$effect_key" <<'SQL'
select owner_ref from ouf_mcp.analysis_batch_choice
where analysis_id=:'id' and ordinal=0 and effect_key=:'key'
  and effect_state='REFUSED' and effect_code='SEMANTIC_VALIDATION_FAILED';
SQL
  )
  if [[ -n "$owner_ref" ]]; then break; fi
  sleep 1
done
[[ -n "$owner_ref" && "$owner_ref" == "$(probe batch-reconciled)" ]]
[[ "$(retention_remaining)" == $'f|2|3|2|0\nt|258|259|258|1' ]]
retention_record "$(retention_batch -e OUF_ANALYSIS_RETENTION_BATCH=1)" 1
[[ "$(retention_remaining)" == $'f|1|2|1|0\nt|258|259|258|1' ]]
probe resume-after-retention
stop
start "$NEW_IMAGE" issuing-resume
probe issue-checkpoint
[[ "$(run_witness)" == "$run_checkpoint" ]]
echo "PASS predecessor-return (schema $before -> $after): legacy compatibility, batch isolation, Source API reconciliation, retention and T2 checkpoint" \
  | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
