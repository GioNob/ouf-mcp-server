#!/usr/bin/env bash
set -euo pipefail
: "${OLD_IMAGE:?deployed image ID required}" "${NEW_IMAGE:?candidate image ID required}" "${SOURCE_API_PROBE:?candidate Source API test binary required}"
if [[ -n "${ROW_D080_PROBE:-}" ]]; then
  : "${ROW_D080_PREDECESSOR:?approved deployed image digest required}"
  [[ "$OLD_IMAGE" =~ ^sha256:[0-9a-f]{64}$ && "$OLD_IMAGE" == "$ROW_D080_PREDECESSOR" ]]
  [[ "$NEW_IMAGE" =~ ^sha256:[0-9a-f]{64}$ && "$NEW_IMAGE" != "$OLD_IMAGE" ]]
  [[ -f "$ROW_D080_PROBE" && -z "${TABLE_DRAFT_PROBE:-}" ]]
fi
dir=$(cd "$(dirname "$0")" && pwd)
preview=$(cd "$dir/../.." && CGO_ENABLED=0 go run ./scripts/predecessor_return/profile)
# Fixed-width migration numbers sort in schema order.
migrations=("$dir"/../../internal/adapter/postgres/migrations/*.sql)
head_migration=${migrations[-1]##*/}
if [[ ! "$head_migration" =~ ^([0-9]{3})_[a-z0-9_]+\.sql$ ]]; then
  echo "::error::Invalid candidate migration $head_migration (expected NNN_<slug>.sql with slug matching [a-z0-9_]+)"
  exit 1
fi
expected_after=$((10#${BASH_REMATCH[1]}))
scope="d080-${GITHUB_RUN_ID:-local}-$$"
db="$scope-db"
fixture="$scope-fixture"
app="$scope-app"
# The waits written by one version are read by the next one, as on a real machine.
waits="$scope-waits"
cleanup() {
  docker rm -fv "$app" "$fixture" "$db" >/dev/null 2>&1 || true
  docker volume rm -f "$waits" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# One isolated loopback namespace for PostgreSQL, the synthetic owner and MCP.
docker run --pull=never -d --name "$db" --network none \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=mcp_test postgres:17 >/dev/null
docker run --pull=never --rm --network none --user 0:0 --entrypoint sh -v "$waits:/var/lib/ouf-mcp" postgres:17 \
  -c 'chown 10005:10005 /var/lib/ouf-mcp && chmod 0700 /var/lib/ouf-mcp'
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
  -e "OUF_TEST_PREVIEW=$preview" \
  -v "$dir/../../contracts/ouf-next-step-v1.json:/contracts/ouf-next-step-v1.json:ro" \
  python:3.12-alpine python -B /test/owner.py >/dev/null
probe() { docker exec "$fixture" python -B /test/probe.py "$@"; }
probe wait-owner
source_api_probe() {
  docker run "${shared[@]}" --rm --entrypoint /app/source-api.test \
    -v "$SOURCE_API_PROBE:/app/source-api.test:ro" \
    -e 'MCP_PREDECESSOR_SOURCE_API_DATABASE_URL=postgres://mcp_app@127.0.0.1/mcp_test?sslmode=disable' \
    "$NEW_IMAGE" -test.run '^TestPredecessorReturnSourceAPIRead$' -test.v
}

# Shared disposable database profile for migration and adapter probes.
fixture_admin_url='postgres://postgres@127.0.0.1/mcp_test?sslmode=disable'
migrate() {
  docker run "${shared[@]}" --rm \
    -e "MCP_DATABASE_URL=$fixture_admin_url" "$1" migrate
}
schema() { sql -c 'select max(version) from ouf_mcp.schema_migration'; }
schema_history() {
  sql -v through="$1" <<'SQL'
select version,checksum,applied_at from ouf_mcp.schema_migration where version <= :'through' order by version;
SQL
}
start() {
  local image=$1 phase=$2
  docker run "${shared[@]}" -d --name "$app" -v "$waits:/var/lib/ouf-mcp" \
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
  if [[ "$phase" == predecessor-return || "$phase" == candidate-resume ]]; then
    [[ "$(schema)" == "$expected_after" ]]
    [[ "$(schema_history "$expected_after")" == "$candidate_history" ]]
    echo "$phase ready on schema $expected_after"
  fi
}
stop() { docker stop "$app" >/dev/null && docker rm "$app" >/dev/null; }

batch_checkpoint() {
  sql -v id="$batch_id" <<'SQL'
select to_jsonb(p) from ouf_mcp.profile_analysis p where analysis_id=:'id';
select to_jsonb(t) from ouf_mcp.profile_analysis_task t where analysis_id=:'id' order by ordinal;
select to_jsonb(c) from ouf_mcp.analysis_column c where analysis_id=:'id' order by ordinal;
select to_jsonb(v) from ouf_mcp.analysis_column_version v where analysis_id=:'id' order by ordinal,seq;
select to_jsonb(c) from ouf_mcp.analysis_counts c where analysis_id=:'id' order by seq;
select to_jsonb(b) from ouf_mcp.analysis_batch_column b where analysis_id=:'id' order by ordinal;
select to_jsonb(o) from ouf_mcp.analysis_batch_offer o where analysis_id=:'id' order by batch_id;
select to_jsonb(r) from ouf_mcp.analysis_batch_receipt r where analysis_id=:'id' order by command_key;
select to_jsonb(c) from ouf_mcp.analysis_batch_choice c where analysis_id=:'id' order by command_key,ordinal;
select to_jsonb(u) from ouf_mcp.analysis_batch_usage u where analysis_id=:'id';
SQL
}

csv_checkpoint() {
  sql <<'SQL'
select jsonb_agg(to_jsonb(r)||jsonb_build_object('terms',d.csv_terms) order by r.analysis_id,r.revision)
from ouf_mcp.csv_row_revision r
join ouf_mcp.analysis_table_draft d on d.analysis_id=r.analysis_id and d.csv_terms is not null
having count(*)=2 and count(distinct r.analysis_id)=1 and min(r.revision)=1 and max(r.revision)=2;
SQL
}

# Join each phase's actual command to its audit, reconciled budget and claim.
# Keep stable IDs as witnesses across migrations and the final retry.
witness() {
  local row
  row=$(sql -v key="d080-discovery-key-$1" <<'SQL'
select a.attempt_id, c.request_hash, a.replay_result_id, e.audit_event_id, w.budget_window_id, a.manifest_checksum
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

verify_return() {
  probe return
  [[ "$(schema)" == "$after" ]]
  [[ "$(schema_history "$after")" == "$candidate_history" ]]
  [[ "$(witness predecessor)" == "$old_witness" ]]
  [[ "$(witness candidate)" == "$new_witness" ]]
  witness return >/dev/null
}

expected_before=29
predecessor_name='MCP #141'
if [[ -n "${TABLE_DRAFT_PROBE:-}" ]]; then
  : "${DT2_MANDATE_PROBE:?pinned dt2 mandate test binary required}"
  expected_before=30
  predecessor_name=dt2
elif [[ -z "${ROW_D080_PROBE:-}" ]]; then
  : "${CSV_REVISION_PROBE:?candidate PostgreSQL test binary required}"
fi

migrate "$OLD_IMAGE"
sql -c 'grant usage on schema ouf_mcp to mcp_app'
before=$(schema)
echo "Predecessor schema $before"
if [[ "$before" != "$expected_before" ]]; then
  echo "::error::$predecessor_name must start at schema $expected_before (observed $before)"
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
if [[ "$after" != "$expected_after" ]]; then
  echo "::error::Unsupported schema transition $before -> $after for $predecessor_name"
  exit 1
fi
candidate_history=$(schema_history "$after")
[[ "$(cut -d'|' -f1 <<< "$candidate_history")" == "$(seq 1 "$after")" ]]
[[ "$(schema_history "$before")" == "$predecessor_history" ]]
start "$NEW_IMAGE" candidate
source_api_probe
probe read-predecessor
probe seed candidate
new_witness=$(witness candidate)

if [[ -n "${ROW_D080_PROBE:-}" ]]; then
  # The only candidate writer after shutdown is this one-shot test binary.
  stop
  docker run "${shared[@]}" --rm --entrypoint /app/row.test \
    -v "$ROW_D080_PROBE:/app/row.test:ro" \
    -e "MCP_TEST_DATABASE_URL=$fixture_admin_url" \
    -e MCP_TEST_ROW_D080=1 "$NEW_IMAGE" -test.run '^TestRowModelD080$' -test.v
  row_witness() {
    sql <<'SQL'
select p.analysis_id,p.revision,p.profile,m.state,m.reason_code,
 (select jsonb_agg(to_jsonb(i) order by i.command_key) from ouf_mcp.source_api_intent i
   where i.arguments->>'batchId'=p.analysis_id)
from ouf_mcp.profile_analysis p
join ouf_mcp.analysis_batch_mandate m using(analysis_id)
where p.profile->>'mode'='API_SCHEMA_V1'
 and (select count(*) from ouf_mcp.source_api_intent i where i.arguments->>'batchId'=p.analysis_id)=2
 and p.profile#>>'{row,Contracts,Model}'='ouf.row-model.v2'
 and m.state='REVOKED' and m.reason_code='MANDATE_REVOKED' and m.control_due is null
 and not exists(select from ouf_mcp.analysis_batch_column b where b.analysis_id=p.analysis_id);
SQL
  }
  isolated=$(row_witness)
  [[ -n "$isolated" && "$isolated" != *$'\n'* ]]
  row_id=${isolated%%|*}
  [[ "$row_id" =~ ^[0-9a-f]{64}$ ]]
  start "$OLD_IMAGE" predecessor-return
  probe row-denied "$row_id"
  verify_return
  probe row-denied "$row_id"
  [[ "$(row_witness)" == "$isolated" ]]
  echo "PASS row predecessor return, revoked scope isolated and legacy reads, writes and retry preserved"
  exit 0
fi

if [[ -n "${TABLE_DRAFT_PROBE:-}" ]]; then
  docker run "${shared[@]}" --rm --entrypoint /app/table-draft.test \
    -v "$TABLE_DRAFT_PROBE:/app/table-draft.test:ro" \
    -e "MCP_TEST_DATABASE_URL=$fixture_admin_url" \
    -e 'MCP_TEST_TABLE_PREDECESSOR_RETURN=1' \
    "$NEW_IMAGE" -test.run '^TestTableDraft(PostgresCASReplayAndCrash|OrdinalQueryUsesPrimaryKey|PostgresActiveMandateForPredecessorReturn)$' -test.v
  table_checkpoint() {
    sql <<'SQL'
select to_jsonb(d) from ouf_mcp.analysis_table_draft d order by analysis_id;
select to_jsonb(i) from ouf_mcp.analysis_table_item i order by analysis_id,ordinal;
select to_jsonb(r) from ouf_mcp.analysis_table_receipt r order by analysis_id,command_key;
select to_jsonb(m) from ouf_mcp.analysis_batch_mandate m join ouf_mcp.analysis_table_draft d using(analysis_id)
order by m.analysis_id;
SQL
  }
  draft_witness=$(table_checkpoint)
  [[ -n "$draft_witness" ]]
  stop
  start "$OLD_IMAGE" predecessor-return
  docker run "${shared[@]}" --rm --entrypoint /app/dt2-mandate.test \
    -v "$DT2_MANDATE_PROBE:/app/dt2-mandate.test:ro" \
    -e 'MCP_DT2_RETURN_DATABASE_URL=postgres://mcp_app@127.0.0.1/mcp_test?sslmode=disable' \
    "$OLD_IMAGE" -test.run '^TestDt2PredecessorDoesNotClaimTableMandate$' -test.v
  verify_return
  [[ "$(table_checkpoint)" == "$draft_witness" ]]
  echo "PASS dt2 predecessor return (schema $before -> $after): table draft isolation, legacy reads, writes and replay" \
    | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
  exit 0
fi

predecessor_manifest=${old_witness##*|}
candidate_manifest=${new_witness##*|}
[[ "$predecessor_manifest" =~ ^[0-9a-f]{64}$ && "$candidate_manifest" =~ ^[0-9a-f]{64}$ ]]
if [[ "$candidate_manifest" == "$predecessor_manifest" ]]; then
  echo "::error::The D-129 candidate must exercise a distinct batch manifest"
  exit 1
fi
# The candidate adapter writes a refusal and a correction through SaveCSV.
[[ "$(sql -c 'select count(*) from ouf_mcp.csv_row_revision')" == 0 ]]
docker run "${shared[@]}" --rm --entrypoint /app/postgres.test \
  -v "$CSV_REVISION_PROBE:/app/postgres.test:ro" \
  -v "$dir/../../contracts/ouf.row-model.v2/esempi/liste.json:/contracts/ouf.row-model.v2/esempi/liste.json:ro" \
  -e "MCP_TEST_DATABASE_URL=$fixture_admin_url" \
  "$NEW_IMAGE" -test.run '^TestCSVPostgresProposalRestartAndCorrection$' -test.v
# Pending terms live in the column added by the last migration.
sql -c "update ouf_mcp.analysis_table_draft set csv_terms='{\"Stage\":\"CHANGE\"}'
 where analysis_id in (select analysis_id from ouf_mcp.csv_row_revision)"
csv_witness=$(csv_checkpoint)
[[ -n "$csv_witness" ]]

batch_compatibility=candidate-only
batch_id=$(sql -v manifest="$candidate_manifest" < "$dir/seed_batch.sql")
[[ "$batch_id" =~ ^[0-9a-f]{64}$ ]]
sql -v id="$batch_id" <<'SQL'
insert into ouf_mcp.analysis_batch_usage(analysis_id,preview_calls,plan_calls,provider_dispatches,provider_limit)
values (:'id',1,1,3,128);
SQL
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
verify_return
probe batch-return "$batch_compatibility"
[[ "$(batch_checkpoint)" == "$checkpoint" ]]
stop
[[ "$(csv_checkpoint)" == "$csv_witness" ]]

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
[[ "$(csv_checkpoint)" == "$csv_witness" ]]
echo "PASS predecessor-return (schema $before -> $after, batch $batch_compatibility): both CSV revisions and pending terms preserved, legacy compatibility, durable batch recovery and Source API reconciliation" \
  | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
