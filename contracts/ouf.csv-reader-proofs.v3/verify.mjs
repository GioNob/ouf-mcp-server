// Run with Node.js. No dependencies: everything is recomputed from the cells.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {existsSync, readFileSync} from 'node:fs';

const V2 = 'ouf.csv-reader-proofs.v2', V3 = 'ouf.csv-reader-proofs.v3';
const INTEGER = 'INTEGER_V1', ISO = 'DATE_ISO_V1', DMY = 'DATE_DMY_V1', DASH = 'DATE_DMY_DASH_V1';
const READERS = [INTEGER, ISO, DMY, DASH];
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
const NUMBER = /^[+-]?[0-9]+$/;
const FORMS = {
  [ISO]: /^(?<y>[0-9]{4})-(?<m>[0-9]{2})-(?<d>[0-9]{2})$/,
  [DMY]: /^(?<d>[0-9]{2})\/(?<m>[0-9]{2})\/(?<y>[0-9]{4})$/,
  [DASH]: /^(?<d>[0-9]{2})-(?<m>[0-9]{2})-(?<y>[0-9]{4})$/,
};
/** A day of the calendar, including those of year 0, which is a leap year. */
function day(value, reader) {
  const {y, m, d} = FORMS[reader].exec(value)?.groups ?? {};
  if (!y || +m < 1 || +m > 12) return null;
  const leap = y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1];
  return +d >= 1 && +d <= days ? `${y}-${m}-${d}` : null;
}
// The proof counts the years 0001-9999.
function date(value, reader) {
  const found = day(value, reader);
  return found?.startsWith('0000') ? null : found;
}
const readable = (value, reader) => reader === INTEGER ? NUMBER.test(value) : date(value, reader) !== null;

/** An invalid cell that is not unreadable. In the form of the reader, only a real day of year 0. Otherwise any digit. */
function otherFormat(value, reader) {
  if (reader !== INTEGER && FORMS[reader].test(value)) return day(value, reader) !== null;
  return /[0-9]/.test(value);
}
/** The conditions that keep partial false. None is left when it is true. */
function obstacles(rule, c, values) {
  const found = READERS.filter(r => c[r].validCount > 0);
  if (!found.length) return ['NO_READER'];
  if (READERS.some(r => c[r].invalidCount === 0)) return ['COMPLETE'];
  const out = found.length > 1 ? ['READERS'] : [];
  // With more than one reader, look at the one that reads most cells.
  const reader = found.reduce((a, b) => c[b].validCount > c[a].validCount ? b : a), p = c[reader], n = c.nonNullCount;
  if (n < rule.minValues) out.push('MIN_VALUES');
  if (p.validCount * 1000 < n * rule.minReadablePerMille) out.push('SHARE');
  for (const counter of ['ambiguousCount', 'leadingZeroCount', 'overLimitCount']) if (p[counter] > 0) out.push(counter);
  // A cell that another reader accepts is already counted by READERS.
  if (values.some(v => !READERS.some(r => readable(v, r)) && otherFormat(v, reader))) out.push('OTHER_FORMAT');
  return out;
}

function column(contract, ordinal, cells, rule) {
  const present = cells.filter(cell => cell !== ''), values = present.map(trim).filter(Boolean);
  const out = {ordinal, nullCount: cells.length - present.length,
    blankCount: present.length - values.length, nonNullCount: values.length};
  const whole = values.filter(v => NUMBER.test(v));
  const digits = whole.map(v => v.replace(/^[+-]/, ''));
  const numbers = whole.map((v, i) => v[0] === '-' ? -BigInt(digits[i]) : BigInt(digits[i]));
  const over = digits.filter(v => v.length > 256).length;
  const ends = !numbers.length || over ? [null, null]
    : [numbers.reduce((a, b) => b < a ? b : a), numbers.reduce((a, b) => b > a ? b : a)].map(String);
  out[INTEGER] = {validCount: whole.length, invalidCount: values.length - whole.length,
    leadingZeroCount: digits.filter(v => v.length > 1 && v[0] === '0').length,
    outsideIntCount: numbers.filter(n => n < -2147483648n || n > 2147483647n).length,
    overLimitCount: over, min: ends[0], max: ends[1]};
  for (const reader of [ISO, DMY, DASH]) {
    const dates = values.map(v => date(v, reader)).filter(Boolean).sort();
    out[reader] = {validCount: dates.length, invalidCount: values.length - dates.length,
      min: dates[0] ?? null, max: dates.at(-1) ?? null};
    if (reader === ISO) continue;
    const pairs = dates.map(v => v.slice(5).split('-'));
    out[reader].ambiguousCount = pairs.some(([, d]) => +d > 12) ? 0 : pairs.filter(([m, d]) => m !== d).length;
  }
  if (contract === V3) out.partial = obstacles(rule, out, values).length === 0;
  return out;
}
function redact(contract, profileHash, full) {
  const out = {...structuredClone(full), columnHash: hash([contract, profileHash, full])};
  for (const reader of READERS) {
    delete out[reader].min;
    delete out[reader].max;
  }
  return out;
}
/** The reader that applies to the column. In the v2 partial does not exist and counts as false. */
function applicable(c) {
  const found = READERS.filter(r => c.nonNullCount > 0
    && (c[r].invalidCount === 0 || c.partial === true && c[r].validCount > 0));
  assert.ok(found.length < 2);
  return found[0] ?? null;
}
function verdict(c) {
  const reader = applicable(c);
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

const table = csv => csv.slice(0, -1).split('\n').map(line => line.split(';'));
/** Rebuild source, P and S from the CSV of a complete case. Return S. */
function verifyCase(contract, {csv, source, proofs, transport, fullHash, proofHash, ...rest}) {
  assert.deepEqual(rest, {});
  const {projection, schemaVersion, observed} = source;
  assert.equal(sha(csv), observed.fileHash);
  assert.equal(hash({schemaVersion, projection}), source.schemaHash);
  const [header, ...rows] = table(csv);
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
  // The rule comes from the document: every practice keeps its own.
  const rule = contract === V3 ? {partialRule: proofs.partialRule} : {};
  const p = {contract, fileHash: sha(csv), profileHash: hash(source), unitProfileRef: source.unitProfileRef,
    rowCount: rows.length, ...rule, columns: cells.map((values, i) => column(contract, i, values, proofs.partialRule))};
  const s = {...p, columns: p.columns.map(c => redact(contract, p.profileHash, c))};
  assert.deepEqual(proofs, p);
  assert.deepEqual(transport, s);
  assert.equal(fullHash, hash(p));
  assert.equal(proofHash, hash(s));
  return s;
}

const schemas = {proofs: JSON.parse(read('proofs.schema.json')), transport: JSON.parse(read('transport.schema.json'))};
const accepts = (kind, doc, set = schemas) => valid(set[kind], doc) && size(doc) <= LIMITS[kind];

// 1. The schemas are those of the v2 plus partialRule and partial. Without them the bytes of the v2 come back.
const V2_SCHEMAS = {
  proofs: 'sha256:7afbb469f1946bfaf82b2f71306153c16a7fa39c3a108ebf74648cc81a7eeaa4',
  transport: 'sha256:73ba2e7eb739b4cb68d5231e2d9716684222ac15c1a96312c07cb66e17e2b1af',
};
const older = {};
for (const kind of ['proofs', 'transport']) {
  const s = structuredClone(schemas[kind]), item = s.properties.columns.items;
  assert.deepEqual([s.required.length, item.required.length], [7, kind === 'proofs' ? 9 : 10]);
  for (const [node, key] of [[s, 'partialRule'], [item, 'partial']]) {
    delete node.properties[key];
    node.required = node.required.filter(k => k !== key);
  }
  s.properties.contract.const = V2;
  assert.equal(sha(JSON.stringify(s, null, 2) + '\n'), V2_SCHEMAS[kind], kind);
  older[kind] = s;
}

// 2. Complete case, its separate materials and the published digests.
const full = material('01.json');
const s = verifyCase(V3, full);
for (const name of ['source', 'proofs', 'transport'])
  assert.deepEqual(material(`vectors/01-${name}.json`), full[name]);
assert.equal(read('vectors/01-intero-data.csv'), full.csv);
assert.deepEqual(s.partialRule, {minReadablePerMille: 990, minValues: 100});
assert.deepEqual(s.columns.map(c => [applicable(c), verdict(c), c.partial]), [[INTEGER, 'NO', true],
  [ISO, 'CERTA', true], [DMY, 'CERTA', true], [DASH, 'CERTA', true], [DMY, 'CERTA', false],
  ...Array(5).fill([null, 'NO', false])]);
for (const kind of ['proofs', 'transport']) {
  assert.ok(accepts(kind, full[kind]));
  assert.ok(!accepts(kind, full[kind === 'proofs' ? 'transport' : 'proofs']));
}
const {files, ...sums} = JSON.parse(read('impronte.json'));
assert.deepEqual(sums, {fileHash: s.fileHash, schemaHash: full.source.schemaHash, profileHash: s.profileHash,
  columnHashes: s.columns.map(c => c.columnHash), fullHash: hash(full.proofs), proofHash: hash(s)});
assert.deepEqual(Object.keys(files).sort(), ['01.json', 'binding.schema.json', 'proofs.schema.json',
  'transport.schema.json', 'vectors/01-intero-data.csv', 'vectors/01-proofs.json', 'vectors/01-source.json',
  'vectors/01-transport.json', 'vectors/02-binding.json', 'vectors/partial.json', 'vectors/v2-01.json']);
for (const [name, digest] of Object.entries(files)) assert.equal(sha(read(name)), digest, name);
assert.ok(read('CONTRATTO.md').includes(files['01.json'].slice(7)));

// 3. Partial columns, one independent column each.
const {vectors, negative, ...head} = JSON.parse(read('vectors/partial.json'));
assert.deepEqual(Object.keys(head), ['contract', 'fileHash', 'profileHash', 'unitProfileRef']);
assert.equal(head.contract, V3);
assert.equal(vectors.length, 78);
const alone = new Map();
vectors.forEach((vector, i) => {
  const {id, name, partialRule, runs} = vector;
  assert.ok(runs.every(run => run.length === 2 && typeof run[0] === 'string' && Number.isInteger(run[1]) && run[1] > 0));
  const cells = runs.flatMap(([cell, count]) => Array(count).fill(cell));
  const p = column(V3, 0, cells, partialRule), t = redact(V3, head.profileHash, p);
  const doc = {...head, rowCount: cells.length, partialRule};
  assert.equal(typeof name, 'string');
  assert.deepEqual(vector, {id: i + 1, name, partialRule, runs, partial: p.partial, reader: applicable(p),
    class: verdict(p), proofsColumn: p, transportColumn: t, proofHash: hash({...doc, columns: [t]})}, `${id} ${name}`);
  assert.ok(accepts('proofs', {...doc, columns: [p]}));
  assert.ok(accepts('transport', {...doc, columns: [t]}));
  const why = obstacles(partialRule, p, cells.map(trim).filter(Boolean));
  if (why.length < 2) alone.set(why[0] ?? 'PARTIAL', (alone.get(why[0] ?? 'PARTIAL') ?? 0) + 1);
});
// Every condition has a vector that fails for that condition alone, so none can be forgotten unnoticed.
assert.deepEqual([...alone.keys()].sort(), ['COMPLETE', 'MIN_VALUES', 'NO_READER', 'OTHER_FORMAT', 'PARTIAL',
  'READERS', 'SHARE', 'ambiguousCount', 'leadingZeroCount', 'overLimitCount'].sort());

// 4. Negative cases, as changes to a valid document. SCHEMA: refused by its form. CELLS: refused only by recounting.
const old = material('vectors/v2-01.json');
const bases = {proofs: [full, 'proofs'], transport: [full, 'transport'], 'v2-transport': [old, 'transport']};
/** What Semantic does: rebuild every column from the cells with the rule of the document. */
function recounts(kind, doc) {
  const [, ...rows] = table(full.csv);
  return doc.columns.every((c, i) => {
    const p = column(V3, i, rows.map(row => row[i]), doc.partialRule);
    return canonical(c) === canonical(kind === 'proofs' ? p : redact(V3, doc.profileHash, p));
  });
}
assert.equal(negative.length, 39);
negative.forEach((item, i) => {
  const {id, name, document, rejectedBy, change, ...rest} = item;
  assert.deepEqual([id, rest], [i + 1, {}]);
  const [from, kind] = bases[document], doc = structuredClone(from[kind]);
  assert.ok(change.length > 0);
  for (const {path, ...to} of change) {
    const node = path.slice(0, -1).reduce((x, key) => x[key], doc), key = path.at(-1);
    if ('value' in to) node[key] = to.value;
    else assert.ok(delete node[key]);
  }
  assert.notDeepEqual(doc, from[kind], name);
  const accepted = accepts(kind, doc, doc.contract === V2 ? older : schemas);
  if (rejectedBy === 'SCHEMA') return assert.ok(!accepted, name);
  assert.equal(rejectedBy, 'CELLS');
  assert.ok(accepted, name);
  assert.ok(!recounts(kind, doc), name);
});
assert.ok(recounts('transport', full.transport) && recounts('proofs', full.proofs));

// 5. Largest documents. Every split of the digits is tried, not one example.
const MAX_CELLS = 2000000, len = x => String(x).length;
const FAR = '9'.repeat(255), STEPS = [0, 1, 10, 100, 1000, 10000];
function sample(kind, rows, [nulls, blanks, ...counts]) {
  const n = rows - nulls - blanks, c = {ordinal: 0, nullCount: nulls, blankCount: blanks, nonNullCount: n, partial: false};
  READERS.forEach((reader, i) => {
    const v = counts[i], number = reader === INTEGER;
    c[reader] = {validCount: v, invalidCount: n - v, ...(number
      ? {leadingZeroCount: v, outsideIntCount: v, overLimitCount: kind === 'proofs' ? 0 : v}
      : reader === ISO ? {} : {ambiguousCount: v})};
    if (kind === 'proofs') Object.assign(c[reader], !v ? {min: null, max: null}
      : number ? {min: `-${FAR}9`, max: v > 1 ? `-${FAR}8` : `-${FAR}9`} : {min: '2026-01-02', max: v > 1 ? '2026-12-11' : '2026-01-02'});
  });
  return kind === 'proofs' ? c : {...c, columnHash: s.profileHash};
}
function largest(kind) {
  const doc = (rows, columns) => ({...full[kind], rowCount: rows, columns,
    unitProfileRef: {...s.unitProfileRef, profileVersion: 2147483647}, partialRule: {minReadablePerMille: 1000, minValues: 10000}});
  // Bytes outside the digits: one column where every count has one digit.
  const fixed = size(sample(kind, 4, [0, 0, 1, 1, 1, 1])), slots = kind === 'proofs' ? 15 : 16;
  let best = {bytes: 0};
  for (let columns = 512; columns > 0; columns--) {
    const rows = Math.min(10000, Math.floor(MAX_CELLS / columns));
    let ordinals = 0;
    for (let i = 0; i < columns; i++) ordinals += len(i) - 1;
    const around = size(doc(rows, [])) + columns - 1 + ordinals;
    // No count has more than five digits, so fewer columns cannot catch up.
    if (around + columns * (fixed + 4 * slots) <= best.bytes) continue;
    // The smallest number of each length leaves the most room to the others.
    for (const nulls of STEPS) for (const blanks of STEPS) for (const a of STEPS) for (const b of STEPS)
      for (const c of STEPS) for (const d of STEPS) {
        const n = rows - nulls - blanks;
        if (n < 0 || a + b + c + d > n) continue;
        let digits = len(nulls) + len(blanks) + len(n) + len(n - a) + len(n - b) + len(n - c) + len(n - d)
          + (kind === 'proofs' ? 3 : 4) * len(a) + len(b) + 2 * (len(c) + len(d)) - slots;
        // A reader without valid cells has null extremes: 4 bytes in place of 12 for a date and of 259 for a number.
        if (kind === 'proofs') digits -= 2 * (255 * !a + 8 * (!b + !c + !d));
        const bytes = around + columns * (fixed + digits);
        if (bytes > best.bytes) best = {bytes, columns, rows, counts: [nulls, blanks, a, b, c, d]};
      }
  }
  const one = sample(kind, best.rows, best.counts);
  const out = doc(best.rows, Array.from({length: best.columns}, (_, ordinal) => ({...one, ordinal})));
  assert.equal(size(out), best.bytes);
  assert.ok(accepts(kind, out));
  return best;
}
const top = {proofs: largest('proofs').bytes, transport: largest('transport').bytes};
assert.deepEqual(top, {proofs: 543116, transport: 258444});

// 6. The v2 keeps its meaning. v2-01.json is a byte copy of 01.json in the v2 directory.
const V2_BYTES = 'sha256:9783d9d239b6918ea0b8a5c2c093ececa5d3c42aabe2f0e700bc491f6cbd2503';
const V2_SUMS = 'sha256:8825764bbb3f6a2de3c9187bfdb52ff4bff1638eebc695f82fff61762cfd818e';
assert.equal(sha(read('vectors/v2-01.json')), V2_BYTES);
assert.equal(hash(verifyCase(V2, old)), 'sha256:dc40cbb00904452dc92cf70dcdbb7b2aeeaa6fba83792d86bf7c992200ad7557');
for (const kind of ['proofs', 'transport']) {
  assert.ok(accepts(kind, old[kind], older));
  assert.ok(!accepts(kind, old[kind]) && !accepts(kind, full[kind], older));
}
/** Below the minimum number of values the v3 only adds partial: false. */
const same = (cells, p) => assert.deepEqual(column(V3, p.ordinal, cells, s.partialRule), {...p, partial: false});
const [, ...oldRows] = table(old.csv);
old.proofs.columns.forEach((c, i) => same(oldRows.map(row => row[i]), c));
const sibling = existsSync(new URL(`../${V2}/impronte.json`, import.meta.url));
if (sibling) {
  const text = read(`../${V2}/impronte.json`);
  assert.equal(sha(text), V2_SUMS);
  for (const [name, digest] of Object.entries(JSON.parse(text).files)) assert.equal(sha(read(`../${V2}/${name}`)), digest, name);
  const dates = JSON.parse(read(`../${V2}/vectors/date.json`));
  for (const {cells, proofsColumn, transportColumn} of dates.vectors) {
    assert.deepEqual(column(V2, 0, cells), proofsColumn);
    assert.deepEqual(redact(V2, dates.profileHash, proofsColumn), transportColumn);
    same(cells, proofsColumn);
  }
}

// 7. R1 binding: the four fields are those of the v1.
const {positive, negative: wrong, discovery, basis, contract} = JSON.parse(read('vectors/02-binding.json'));
assert.equal(contract, V3);
assert.equal(positive.analysisId, basis.analysisId);
assert.equal(positive.batchId, discovery.analysisId);
assert.match(positive.batchId, /^[0-9a-f]{64}$/);
assert.equal(positive.expectedRevision, 17);
assert.notEqual(positive.expectedRevision, basis.revision);
const matches = value => Object.keys(value).length === 4
    && value.practiceRef === positive.practiceRef && value.analysisId === basis.analysisId
    && value.batchId === discovery.analysisId && value.expectedRevision === 17;
assert.equal(matches(positive), true);
assert.equal(wrong.length, 6);
for (const bad of wrong) assert.equal(matches(bad), false);

console.log(`${vectors.length} vettori, ${negative.length} casi negativi, 01.json e v2 verificati`
  + (sibling ? ' (anche la cartella v2 accanto)' : ''));
for (const kind of ['proofs', 'transport']) console.log(`${kind}: al massimo ${top[kind]} byte su ${LIMITS[kind]}`);
console.log(full.proofHash);
