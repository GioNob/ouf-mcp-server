import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

const workflow = readFileSync(new URL('../../.github/workflows/predecessor-return.yml', import.meta.url), 'utf8');
const documentation = readFileSync(new URL('../../docs/PREDECESSOR_RETURN.md', import.meta.url), 'utf8');
const job = workflow.split(/^  predecessor-return:\r?$/m)[1];
const env = job?.split(/^    env:\r?$/m)[1]?.split(/^    steps:\r?$/m)[0];
assert.ok(env, 'missing predecessor-return job environment');

function pinnedValue(pin) {
  const bindings = env.split(/\r?\n/).filter(line => line.startsWith(`      ${pin}:`));
  assert.equal(bindings.length, 1, `expected one binding for ${pin}`);
  const match = bindings[0].match(/: '([^']*)'$/);
  assert.ok(match, `expected a literal pin for ${pin}`);
  return match[1];
}

test('D-091 uses the qualified image of deployed MCP #138', () => {
  const pins = {
    PREDECESSOR_COMMIT: '90bc82cb828e1af6f84c5f15a706f37a429709e7',
    PREDECESSOR_TESTED_COMMIT: '707b2909315fa9f1bce8e176aae6ac0ec5d05c11',
    PREDECESSOR_RUN: '46766848852',
    PREDECESSOR_ARTIFACT_ID: '15549979226',
    PREDECESSOR_ZIP_SHA256: '673ec8e98db3a8555a6de402f80f2e1cc5abefaebbbb6b6ff8ae6d06b5a1e9ad',
    PREDECESSOR_IMAGE_ID: 'sha256:016f00ddb01c55d0b41b697f52a451b8498ed0622f77610ea70b28968c90092a',
    PREDECESSOR_DEPLOYED_IMAGE_ID: 'sha256:c60777244351ad3c17702e4290a29c90edb068613ed8966059d05a75de030ca3',
  };
  const documentedPins = documentation.split(/\r?\n/);
  for (const [pin, value] of Object.entries(pins)) {
    assert.equal(pinnedValue(pin), value, `${pin} must pin the deployed #138 artifact`);
    assert.ok(documentedPins.includes(`| \`${pin}\` | \`${value}\` |`), `${pin} must match the documentation`);
  }
  assert.match(job, /\/pulls\/138"/);
  assert.match(job, /\$pr\[0\]\.number == 138/);
  assert.doesNotMatch(job, /\bmatrix\.|PREDECESSOR_\w+=/);
});
