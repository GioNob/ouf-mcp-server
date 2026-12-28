// Run with Node.js. No dependencies: everything is recomputed from the cells.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {existsSync, readFileSync} from 'node:fs';

const V1 = 'ouf.csv-reader-proofs.v1', V2 = 'ouf.csv-reader-proofs.v2';
const INTEGER = 'INTEGER_V1', ISO = 'DATE_ISO_V1', DMY = 'DATE_DMY_V1', DASH = 'DATE_DMY_DASH_V1';
const READERS = {[V1]: [INTEGER, ISO], [V2]: [INTEGER, ISO, DMY, DASH]};
const LIMITS = {proofs: 1048576, transport: 262144};

const read = name => readFileSync(new URL(name, import.meta.url), 'utf8');
const sha = bytes => 'sha256:' + createHash('sha256').update(bytes).digest('hex');
function canonical(x) {
  if (Array.isArray(x)) return '[' + x.map(canonical).join(',') + ']';
  if (!x || typeof x !== 'object') return JSON.stringify(x);
  // Serializing an object after sorting would reorder array-index keys.
  return '{' + Object.keys(x).sort().map(k => JSON.stringify(k) + ':' + canonical(x[k])).join(',') + '}';
}
const hash = x => sha(canonical(x));
const size = x => Buffer.byteLength(canonical(x));
// Comparing the exact text also rejects duplicate keys and rewritten numbers.
function material(name) {
  const text = read(name), value = JSON.parse(text);
  assert.equal(text, canonical(value) + '\n', name);
  return value;
}

// Unicode White_Space. String.trim() differs on U+0085 and U+FEFF.
const SPACE = '[\\u0009-\\u000d\\u0020\\u0085\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000]*';
const EDGES = new RegExp(`^${SPACE}|${SPACE}$`, 'g');
const trim = cell => cell.replace(EDGES, '');
const FORMS = {
  [ISO]: /^(?<y>[0-9]{4})-(?<m>[0-9]{2})-(?<d>[0-9]{2})$/,
  [DMY]: /^(?<d>[0-9]{2})\/(?<m>[0-9]{2})\/(?<y>[0-9]{4})$/,
  [DASH]: /^(?<d>[0-9]{2})-(?<m>[0-9]{2})-(?<y>[0-9]{4})$/,
};
function date(value, reader) {
  const {y, m, d} = FORMS[reader].exec(value)?.groups ?? {};
  if (!y || y === '0000' || +m < 1 || +m > 12) return null;
  const leap = y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1];
  return +d >= 1 && +d <= days ? `${y}-${m}-${d}` : null;
}

function column(contract, ordinal, cells) {
  const present = cells.filter(cell => cell !== ''), values = present.map(trim).filter(Boolean);
  const out = {ordinal, nullCount: cells.length - present.length,
    blankCount: present.length - values.length, nonNullCount: values.length};
  const whole = values.filter(v => /^[+-]?[0-9]+$/.test(v));
  const digits = whole.map(v => v.replace(/^[+-]/, ''));
  const numbers = whole.map((v, i) => v[0] === '-' ? -BigInt(digits[i]) : BigInt(digits[i]));
  const over = digits.filter(v => v.length > 256).length;
  const ends = !numbers.length || over ? [null, null]
    : [numbers.reduce((a, b) => b < a ? b : a), numbers.reduce((a, b) => b > a ? b : a)].map(String);
  out[INTEGER] = {validCount: whole.length, invalidCount: values.length - whole.length,
    leadingZeroCount: digits.filter(v => v.length > 1 && v[0] === '0').length,
    outsideIntCount: numbers.filter(n => n < -2147483648n || n > 2147483647n).length,
    overLimitCount: over, min: ends[0], max: ends[1]};
  for (const reader of READERS[contract].slice(1)) {
    const dates = values.map(v => date(v, reader)).filter(Boolean).sort();
    out[reader] = {validCount: dates.length, invalidCount: values.length - dates.length,
      min: dates[0] ?? null, max: dates.at(-1) ?? null};
    if (reader === ISO) continue;
    const pairs = dates.map(v => v.slice(5).split('-'));
    out[reader].ambiguousCount = pairs.some(([, d]) => +d > 12) ? 0 : pairs.filter(([m, d]) => m !== d).length;
  }
  return out;
}
function redact(contract, profileHash, full) {
  const out = {...structuredClone(full), columnHash: hash([contract, profileHash, full])};
  for (const reader of READERS[contract]) {
    delete out[reader].min;
    delete out[reader].max;
  }
  return out;
}
function complete(contract, c) {
  const found = READERS[contract].filter(r => c.nonNullCount > 0 && c[r].invalidCount === 0);
  assert.ok(found.length < 2);
  return found[0] ?? null;
}
function verdict(contract, c) {
  const reader = complete(contract, c);
  if (!reader || reader === INTEGER) return 'NO';
  return c[reader].ambiguousCount > 0 ? 'DUBBIA' : 'CERTA';
}

// Only the keywords used by these schemas. An unknown keyword is an error.
const KEYWORDS = ['$schema', 'type', 'additionalProperties', 'required', 'properties', 'const', 'pattern',
  'minimum', 'maximum', 'minItems', 'maxItems', 'items'];
const typeOf = x => x === null ? 'null' : Array.isArray(x) ? 'array' : Number.isInteger(x) ? 'integer' : typeof x;
function valid(s, x) {
  for (const key of Object.keys(s)) assert.ok(KEYWORDS.includes(key), key);
  const type = typeOf(x);
  if (s.type && ![s.type].flat().includes(type)) return false;
  if ('const' in s && x !== s.const) return false;
  if (type === 'string') return !s.pattern || new RegExp(s.pattern, 'u').test(x);
  if (type === 'integer') return !(x < s.minimum || x > s.maximum);
  if (type === 'array') return !(x.length < s.minItems || x.length > s.maxItems) && x.every(v => valid(s.items, v));
  if (type !== 'object') return true;
  // Every object is closed and every property is required.
  assert.equal(s.additionalProperties, false);
  assert.deepEqual([...s.required].sort(), Object.keys(s.properties).sort());
  return Object.keys(x).length === s.required.length
    && s.required.every(k => Object.hasOwn(x, k) && valid(s.properties[k], x[k]));
}

/** Rebuild source, P and S from the CSV of a complete case. Return S. */
function verifyCase(contract, {csv, source, proofs, transport, fullHash, proofHash, ...rest}) {
  assert.deepEqual(rest, {});
  const {projection, schemaVersion, observed} = source;
  assert.equal(sha(csv), observed.fileHash);
  assert.equal(hash({schemaVersion, projection}), source.schemaHash);
  const [header, ...rows] = csv.slice(0, -1).split('\n').map(line => line.split(';'));
  assert.equal(csv.at(-1), '\n');
  assert.deepEqual(header, projection.header);
  assert.equal(rows.length, observed.rowCount);
  assert.ok(rows.every(row => row.length === header.length));
  assert.deepEqual(Object.keys(observed.columns).sort(), [...header].sort());
  const cells = header.map((_, i) => rows.map(row => row[i]));
  header.forEach((field, i) => {
    const values = cells[i].filter(Boolean);
    const freq = Object.create(null);
    for (const value of values) freq[value] = (freq[value] ?? 0) + 1;
    assert.deepEqual(observed.columns[field], {
      distinctCount: Object.keys(freq).length, nullCount: rows.length - values.length, frequenciesHash: hash(freq)
    });
    assert.equal(projection.columns[field].nullable, values.length < rows.length);
  });
  const p = {contract, fileHash: sha(csv), profileHash: hash(source), unitProfileRef: source.unitProfileRef,
    rowCount: rows.length, columns: cells.map((values, i) => column(contract, i, values))};
  const s = {...p, columns: p.columns.map(c => redact(contract, p.profileHash, c))};
  assert.deepEqual(proofs, p);
  assert.deepEqual(transport, s);
  assert.equal(fullHash, hash(p));
  assert.equal(proofHash, hash(s));
  return s;
}

const schemas = {proofs: JSON.parse(read('proofs.schema.json')), transport: JSON.parse(read('transport.schema.json'))};
const accepts = (kind, doc) => valid(schemas[kind], doc) && size(doc) <= LIMITS[kind];

// 1. Complete case, its separate materials and the published digests.
const full = material('01.json');
const s = verifyCase(V2, full);
for (const name of ['source', 'proofs', 'transport'])
  assert.deepEqual(material(`vectors/01-${name}.json`), full[name]);
assert.equal(read('vectors/01-intero-data.csv'), full.csv);
assert.deepEqual(s.columns.map(c => [complete(V2, c), verdict(V2, c)]), [[INTEGER, 'NO'], [ISO, 'CERTA'],
  [INTEGER, 'NO'], [null, 'NO'], [DMY, 'CERTA'], [DMY, 'DUBBIA'], [DASH, 'CERTA'], [null, 'NO']]);
const {files, ...sums} = JSON.parse(read('impronte.json'));
assert.deepEqual(sums, {fileHash: s.fileHash, schemaHash: full.source.schemaHash, profileHash: s.profileHash,
  columnHashes: s.columns.map(c => c.columnHash), fullHash: hash(full.proofs), proofHash: hash(s)});
assert.deepEqual(Object.keys(files).sort(), ['01.json', 'binding.schema.json', 'proofs.schema.json',
  'transport.schema.json', 'vectors/01-intero-data.csv', 'vectors/01-proofs.json', 'vectors/01-source.json',
  'vectors/01-transport.json', 'vectors/02-binding.json', 'vectors/date.json', 'vectors/v1-01.json']);
for (const [name, digest] of Object.entries(files)) assert.equal(sha(read(name)), digest, name);
assert.ok(read('CONTRATTO.md').includes(files['01.json'].slice(7)));

// 2. Date vectors, one independent column each.
const dates = JSON.parse(read('vectors/date.json'));
assert.deepEqual(Object.keys(dates), ['contract', 'profileHash', 'vectors']);
assert.equal(dates.contract, V2);
assert.equal(dates.vectors.length, 28);
dates.vectors.forEach((vector, i) => {
  const {id, name, cells} = vector, p = column(V2, 0, cells);
  assert.equal(typeof name, 'string');
  assert.deepEqual(vector, {id: i + 1, name, cells, class: verdict(V2, p), completeReader: complete(V2, p),
    dates: cells.map(cell => {
      const found = READERS[V2].slice(1).flatMap(reader => {
        const value = date(trim(cell), reader);
        return value ? [{reader, value}] : [];
      });
      assert.ok(found.length < 2);
      return found[0] ?? null;
    }), proofsColumn: p, transportColumn: redact(V2, dates.profileHash, p)}, `${id} ${name}`);
  const doc = {...full.proofs, profileHash: dates.profileHash, rowCount: cells.length};
  assert.ok(accepts('proofs', {...doc, columns: [vector.proofsColumn]}));
  assert.ok(accepts('transport', {...doc, columns: [vector.transportColumn]}));
});

// 3. The schemas are closed.
for (const [kind, other] of [['proofs', 'transport'], ['transport', 'proofs']]) {
  assert.ok(accepts(kind, full[kind]));
  assert.ok(!accepts(kind, full[other]));
  const bad = change => {
    const doc = structuredClone(full[kind]);
    change(doc, doc.columns[4]);
    assert.ok(!accepts(kind, doc), String(change));
  };
  bad(d => { d.contract = V1; });
  bad(d => { d.extra = 0; });
  bad((d, c) => { delete c[DMY]; });
  bad((d, c) => { delete c[DASH]; });
  bad((d, c) => { delete c[DMY]; delete c[DASH]; });
  bad((d, c) => { c.DATE_DMY_V2 = c[DMY]; });
  bad((d, c) => { delete c[DASH].ambiguousCount; });
  bad((d, c) => { c[ISO].ambiguousCount = 0; });
  bad((d, c) => { c[DMY].ambiguousCount = -1; });
  bad((d, c) => { c[DMY].ambiguousCount = 10001; });
  bad((d, c) => { c[DMY].ambiguousCount = 0.5; });
  bad((d, c) => { c[DMY].ambiguousCount = '0'; });
}
for (const value of ['22/10/1999', '22-10-1999', '0000-01-01']) {
  const doc = structuredClone(full.proofs);
  doc.columns[4][DMY].min = value;
  assert.ok(!accepts('proofs', doc));
}

// 4. Largest documents: 512 columns by 3906 rows, the limit of two million cells.
function largest(kind) {
  const n = 3706, far = '9'.repeat(255);
  const c = {ordinal: 0, nullCount: 100, blankCount: 100, nonNullCount: n,
    [INTEGER]: {validCount: 1000, invalidCount: n - 1000, leadingZeroCount: 1000, outsideIntCount: 1000,
      overLimitCount: kind === 'proofs' ? 0 : 1000}};
  for (const [reader, count] of [[ISO, 100], [DMY, 1000], [DASH, 1000]])
    c[reader] = {validCount: count, invalidCount: n - count, ...(reader === ISO ? {} : {ambiguousCount: count})};
  if (kind === 'proofs') {
    Object.assign(c[INTEGER], {min: `-${far}9`, max: `-${far}8`});
    for (const reader of [ISO, DMY, DASH]) Object.assign(c[reader], {min: '2026-01-02', max: '2026-12-11'});
  } else c.columnHash = s.profileHash;
  return {...full[kind], rowCount: 3906, unitProfileRef: {...s.unitProfileRef, profileVersion: 2147483647},
    columns: Array.from({length: 512}, (_, ordinal) => ({...c, ordinal}))};
}
for (const [kind, bytes] of [['proofs', 534863], ['transport', 250191]]) {
  assert.ok(accepts(kind, largest(kind)));
  assert.equal(size(largest(kind)), bytes);
}

// 5. The v1 keeps its meaning. v1-01.json is a byte copy of 01.json in the v1 directory.
const V1_BYTES = 'sha256:eafa90c6a3246340dbf78dd7cf2b416c8816c97ef710c0481bcd984eb1e5f2cd';
assert.equal(sha(read('vectors/v1-01.json')), V1_BYTES);
const old = material('vectors/v1-01.json');
assert.equal(hash(verifyCase(V1, old)), 'sha256:f7af8907a7f1ff9111f94311d1a634f045b23b006d2864f8773490642366ce2e');
for (const kind of ['proofs', 'transport']) assert.ok(!accepts(kind, old[kind]));
const [, ...oldRows] = old.csv.slice(0, -1).split('\n').map(line => line.split(';'));
old.proofs.columns.forEach((c, i) => {
  const {[DMY]: slash, [DASH]: dash, ...same} = column(V2, i, oldRows.map(row => row[i]));
  assert.deepEqual(same, c);
  assert.equal(slash.validCount + dash.validCount, 0);
});
const sibling = existsSync(new URL(`../${V1}/01.json`, import.meta.url));
if (sibling) assert.equal(sha(read(`../${V1}/01.json`)), V1_BYTES);

// 6. R1 binding: the four fields are those of the v1.
const {positive, negative, discovery, basis, contract} = JSON.parse(read('vectors/02-binding.json'));
assert.equal(contract, V2);
assert.equal(positive.analysisId, basis.analysisId);
assert.equal(positive.batchId, discovery.analysisId);
assert.match(positive.batchId, /^[0-9a-f]{64}$/);
assert.equal(positive.expectedRevision, 17);
assert.notEqual(positive.expectedRevision, basis.revision);
const matches = value => Object.keys(value).length === 4
    && value.practiceRef === positive.practiceRef && value.analysisId === basis.analysisId
    && value.batchId === discovery.analysisId && value.expectedRevision === 17;
assert.equal(matches(positive), true);
assert.equal(negative.length, 6);
for (const bad of negative) assert.equal(matches(bad), false);

console.log(`${dates.vectors.length} vettori di date, 01.json, limiti e v1 verificati`
  + (sibling ? ' (anche la cartella v1 accanto)' : ''));
console.log(full.proofHash);
