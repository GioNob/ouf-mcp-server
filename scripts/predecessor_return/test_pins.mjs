import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

test('D-080 pins the qualified main build of deployed PR #123', () => {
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
  for (const [pin, value] of Object.entries(pins)) {
    const bindings = env.split(/\r?\n/).filter(line => line.startsWith(`      ${pin}:`));
    assert.deepEqual(bindings, [`      ${pin}: '${value}'`], `${pin} must pin the #123 artifact`);
  }
});

test('D-091 pins the deployed T1 image separately', () => {
  const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
  const step = workflow.split('- name: Select the deployed T1 predecessor for D-091')[1]
    ?.split('- name: Download and verify the governed predecessor')[0];
  assert.ok(step?.includes("if: matrix.lineage == 't1'"));
  const pins = step.split(/\r?\n/).map(line => line.trim()).filter(line => line.startsWith('PREDECESSOR_'));
  assert.deepEqual(pins, [
    "PREDECESSOR_COMMIT=4b395686ab1dccb80e37e63d26a8228b472d05ac",
    "PREDECESSOR_TESTED_COMMIT=9e806976a03f763ca3fa7273ae2dddf6371433e8",
    "PREDECESSOR_RUN=45354657649",
    "PREDECESSOR_ARTIFACT_ID=14902531587",
    "PREDECESSOR_ZIP_SHA256=83c11f1ee3c740445fdd269ad1eec2b916067f9cdc532cdf44e715a9a52465b8",
    "PREDECESSOR_IMAGE_ID=sha256:00fd805f02874a0285b275c5b7214376d2dd0936df735734466b668a2004417f"
  ]);
});
