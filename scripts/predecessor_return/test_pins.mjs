import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

test('repository variables take precedence over the D-080 predecessor defaults', () => {
  const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
  const job = workflow.split(/^  predecessor-return:\r?$/m)[1];
  const env = job?.split(/^    env:\r?$/m)[1]?.split(/^    steps:\r?$/m)[0];
  assert.ok(env, 'missing predecessor-return job environment');

  const pins = {
    PREDECESSOR_COMMIT: '[0-9a-f]{40}',
    PREDECESSOR_TESTED_COMMIT: '[0-9a-f]{40}',
    PREDECESSOR_RUN: '[1-9][0-9]*',
    PREDECESSOR_ARTIFACT_ID: '[1-9][0-9]*',
    PREDECESSOR_ZIP_SHA256: '[0-9a-f]{64}',
    PREDECESSOR_IMAGE_ID: 'sha256:[0-9a-f]{64}',
  };
  for (const [pin, fallback] of Object.entries(pins)) {
    const binding = new RegExp(
      String.raw`^      ${pin}: \$\{\{ vars\.MCP_${pin} \|\| '${fallback}' \}\}\r?$`, 'm',
    );
    assert.match(env, binding, `${pin} must prefer vars.MCP_${pin} and have a valid fallback`);
  }
});
