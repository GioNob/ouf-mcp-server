import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

test('D-080 pins the qualified PR build of deployed PR #135', () => {
  const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
  const job = workflow.split(/^  predecessor-return:\r?$/m)[1];
  const env = job?.split(/^    env:\r?$/m)[1]?.split(/^    steps:\r?$/m)[0];
  assert.ok(env, 'missing predecessor-return job environment');

  const pins = {
    PREDECESSOR_COMMIT: '362ad6a86dd9004768fbdf81b323768221d91f9e',
    PREDECESSOR_TESTED_COMMIT: '2a23bd2f97304d58062fdfa991bc872519557846',
    PREDECESSOR_RUN: '46641408954',
    PREDECESSOR_ARTIFACT_ID: '15486371407',
    PREDECESSOR_RELEASE_TAG: 'predecessor/mcp-362ad6a',
    PREDECESSOR_RELEASE_ASSET: 'acquisition-mcp-image-46641408954.zip',
    PREDECESSOR_ZIP_SHA256: 'c64ee60b8bd6c1ef8ab1d0193c9d72d3c94f6f95d48ab736e07350644db201c5',
    PREDECESSOR_IMAGE_ID: 'sha256:9786e868c225b48a7f98abdf128e83eac26889aec2842fa773b14924014a2b0f',
  };
  for (const [pin, value] of Object.entries(pins)) {
    const bindings = env.split(/\r?\n/).filter(line => line.startsWith(`      ${pin}:`));
    assert.deepEqual(bindings, [`      ${pin}: '${value}'`], `${pin} must identify the qualified #135 predecessor`);
  }
});
