import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { test } from 'node:test';

const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
const script = readFileSync(new URL('run.sh', import.meta.url), 'utf8').replaceAll('\r\n', '\n');

const workflowText = name => readFileSync(new URL(`../../.github/workflows/${name}.yml`, import.meta.url), 'utf8');

test('D-130 publishes only the trusted main push from the image producer', () => {
  const producer = workflowText('ci');
  const publish = workflowText('publish-predecessor');
  const name = producer.match(/^name: (.+)$/m)[1];
  for (const required of [
    'workflow_run:', `workflows: ['${name}']`, 'types: [completed]', 'branches: [main]',
    "workflow_run.conclusion == 'success'", "workflow_run.event == 'push'",
    'workflow_run.head_repository.full_name == github.repository',
    "workflow_run.path == '.github/workflows/ci.yml'", 'runs-on: ubuntu-24.04',
    'permissions: {}', 'actions: read', 'contents: write', 'persist-credentials: false',
    'github.event.workflow_run.id', 'github.event.workflow_run.head_sha', 'asset.py publish',
  ]) assert.ok(publish.includes(required), required);
  assert.match(publish, /uses: actions\/checkout@[a-f0-9]{40}$/m);
  assert.doesNotMatch(publish, /self-hosted|secrets\.|pull_request|ref:/);
  assert.ok(producer.includes('acquisition-mcp-image-${{ github.run_id }}'));
});

test('D-080 checks the pinned ZIP before extracting either source', () => {
  const workflow = workflowText('predecessor-return');
  assert.match(workflow, /actions: read/);
  assert.match(workflow, /asset\.py download "\$work\/predecessor\.zip"[^]*?"\$PREDECESSOR_ZIP_SHA256" "\$work\/predecessor\.zip" \| sha256sum --check --status \|\| \{[^]*?exit 1[^]*?docker load/);
});

test('D-080 pins the qualified build of deployed PR #141', () => {
  const job = workflow.split(/^  predecessor-return:\r?$/m)[1];
  const env = job?.split(/^    env:\r?$/m)[1]?.split(/^    steps:\r?$/m)[0];
  assert.ok(env, 'missing predecessor-return job environment');

  const pins = {
    PREDECESSOR_COMMIT: '1d6252ec6bf84d21a63a065fc90863519783a624',
    PREDECESSOR_TESTED_COMMIT: '5584720feaeaca7dd60629a7c88ed8925f7c77c2',
    PREDECESSOR_RUN: '48070747753',
    PREDECESSOR_ARTIFACT_ID: '16172149303',
    PREDECESSOR_RELEASE_TAG: 'predecessor/mcp-1d6252e',
    PREDECESSOR_RELEASE_ASSET: 'acquisition-mcp-image-48070747753.zip',
    PREDECESSOR_ZIP_SHA256: '35e21406b78f7e7448e2942cb6dcaf539baacfbcb28b18dd71e4b6bdf5bce856',
    PREDECESSOR_IMAGE_ID: 'sha256:4b0d45e9f1e49c274edb72ccc76de6a1668a9774d06d8d7aec6c09466a7c9820',
  };
  for (const [pin, value] of Object.entries(pins)) {
    const bindings = env.split(/\r?\n/).filter(line => line.startsWith(`      ${pin}:`));
    assert.deepEqual(bindings, [`      ${pin}: '${value}'`], `${pin} must identify the qualified #141 predecessor`);
  }
});

test('only the pinned predecessors may upgrade to the latest candidate migration', () => {
  const files = readdirSync(new URL('../../internal/adapter/postgres/migrations/', import.meta.url))
    .filter(name => name.endsWith('.sql')).sort();
  assert.match(files.at(-1), /^([0-9]{3})_[a-z0-9_]+\.sql$/);
  assert.deepEqual(files.map(name => Number(name.slice(0, 3))), files.map((_, i) => i + 1));
  assert.deepEqual(script.match(/^ *expected_before=.+$/gm)?.map(s => s.trim()), ['expected_before=29', 'expected_before=30']);
  assert.ok(script.includes('if [[ "$before" != "$expected_before" ]]; then'));
  assert.ok(script.includes('^([0-9]{3})_[a-z0-9_]+\\.sql$'));
  assert.ok(script.includes('expected_after=$((10#${BASH_REMATCH[1]}))'));
  assert.ok(script.includes('if [[ "$after" != "$expected_after" ]]; then'));
  assert.doesNotMatch(script, /\$after"\s+[!=]=\s+31/);
  const batch = script.split('batch_checkpoint() {')[1].split('\n}')[0];
  assert.match(batch, /select to_jsonb\(u\) from ouf_mcp\.analysis_batch_usage/);
  assert.match(script, /insert into ouf_mcp\.analysis_batch_usage/);
});

test('candidate CSV rows survive predecessor writes and candidate recovery', () => {
  assert.ok(workflow.includes('CSV_REVISION_PROBE="$RUNNER_TEMP/table-draft.test" bash scripts/predecessor_return/run.sh'));
  assert.ok(script.includes('select jsonb_agg(to_jsonb(r)||jsonb_build_object(\'terms\',d.csv_terms) order by r.analysis_id,r.revision)'));
  assert.ok(script.includes('from ouf_mcp.csv_row_revision r\njoin ouf_mcp.analysis_table_draft d on d.analysis_id=r.analysis_id and d.csv_terms is not null\nhaving count(*)=2'));
  const start = script.split('start() {')[1].split('\n}')[0];
  assert.match(start, /probe wait-ready[\s\S]+predecessor-return.+candidate-resume[\s\S]+\$\(schema\)" == "\$expected_after"/);
  let rest = script;
  for (const step of [
    'start "$NEW_IMAGE" candidate',
    'select count(*) from ouf_mcp.csv_row_revision',
    '"$NEW_IMAGE" -test.run \'^TestCSVPostgresProposalRestartAndCorrection$\'',
    'update ouf_mcp.analysis_table_draft set csv_terms=',
    'csv_witness=$(csv_checkpoint)',
    '[[ -n "$csv_witness" ]]',
    'start "$OLD_IMAGE" predecessor-return',
    'verify_return',
    'probe batch-return',
    '[[ "$(csv_checkpoint)" == "$csv_witness" ]]',
    'start "$NEW_IMAGE" candidate-resume',
    'probe batch-reconciled',
    '[[ "$(csv_checkpoint)" == "$csv_witness" ]]',
  ]) {
    const index = rest.indexOf(step);
    assert.ok(index >= 0, `missing or out of order: ${step}`);
    rest = rest.slice(index + step.length);
  }
});
