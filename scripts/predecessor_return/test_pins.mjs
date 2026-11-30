import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

test('D-080 defaults identify the qualified main build of deployed PR #123', () => {
  const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
  const job = workflow.split(/^  predecessor-return:\r?$/m)[1];
  const env = job?.split(/^    env:\r?$/m)[1]?.split(/^    steps:\r?$/m)[0];
  assert.ok(env, 'missing predecessor-return job environment');

  const pins = {
    PREDECESSOR_COMMIT: '753d99fddaf635234d1752fe2ec89922a1cb6f37',
    PREDECESSOR_TESTED_COMMIT: '753d99fddaf635234d1752fe2ec89922a1cb6f37',
    PREDECESSOR_RUN: '46001859430',
    PREDECESSOR_ARTIFACT_ID: '15199002957',
    PREDECESSOR_ZIP_SHA256: '27e3e0df3f0837b81dc2bc262f4482a83b45535e749ff6fcea2b39b6c8e2b61c',
    PREDECESSOR_IMAGE_ID: 'sha256:c6ef9f9e168653d37165a1472209050733af123180315489fd7f700e08c4e2ad',
  };
  for (const [pin, fallback] of Object.entries(pins)) {
    const binding = new RegExp(
      String.raw`^      ${pin}: \$\{\{ vars\.MCP_${pin} \|\| '${fallback}' \}\}\r?$`, 'm',
    );
    assert.match(env, binding, `${pin} must prefer vars.MCP_${pin} and default to the #123 artifact`);
  }
});
