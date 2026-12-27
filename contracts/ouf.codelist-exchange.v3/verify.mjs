// Verificatore offline del sottoinsieme JSON Schema usato da questi vettori.
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
import assert from 'node:assert/strict';

const root = new URL('./', import.meta.url);
const bytes = name => readFileSync(new URL(name, root));
const load = name => JSON.parse(bytes(name));
const digest = data => 'sha256:' + createHash('sha256').update(data).digest('hex');
function canonical(x) {
  if (Array.isArray(x)) return '[' + x.map(canonical).join(',') + ']';
  if (x && typeof x === 'object')
    return '{' + Object.keys(x).sort().map(k => JSON.stringify(k) + ':' + canonical(x[k])).join(',') + '}';
  if (typeof x === 'number') assert(Number.isSafeInteger(x));
  return JSON.stringify(x);
}
const hash = x => digest(canonical(x));
const omit = (x, ...keys) => Object.fromEntries(Object.entries(x).filter(([k]) => !keys.includes(k)));
const equal = (x,y) => canonical(x) === canonical(y);
const schema = load('exchange.schema.json');
const matrix = load('routes.json');
const { routes, transient, permanent } = matrix;
const profile = 'ouf.codelist.v3', limit = 2 ** 21;
const cases = load('vectors.json');
const request = name => cases[name].request.body;
const response = name => cases[name].response.body;
const readerKeys=['practiceRef','batchId','analysisId','expectedRevision'];
const readerContext=x=>Object.fromEntries(readerKeys.filter(k=>Object.hasOwn(x,k)).map(k=>[k,x[k]]));
function checkReaders(message,pin,evidence) {
  const expected=pin.readerProofs ? readerContext(request('PROPOSE_MIXED').Arguments) : {};
  assert.deepEqual(readerContext(message),expected);
  if (pin.readerProofs) {
    assert.equal(expected.practiceRef,pin.practiceRef);
    assert.equal(expected.practiceRef,evidence.practiceRef);
    assert.equal(expected.analysisId,evidence.analysisId);
    assert.equal(evidence.basis,'CSV_FILE');
  }
}
function checkOpeningContext(args,opened,query,pin) {
  assert.equal(args.readerProofsContract,pin.typedColumns.contract);
  assert.equal(opened.onboardingVersionId,pin.practiceRef);
  assert.deepEqual(readerContext(query),{practiceRef:opened.onboardingVersionId,...readerContext(args)});
}
function checkReaderSource(envelope,pin) {
  const {source,readerProofs:proof}=envelope;
  assert.equal(envelope.contract,pin.typedColumns.contract);
  assert.equal(proof.contract,envelope.contract);
  assert(Buffer.byteLength(canonical(proof))<=262144);
  assert.equal(hash(proof),pin.typedColumns.proofHash);
  assert.equal(proof.profileHash,pin.profileHash);
  assert.equal(source.sourceId,pin.sourceId);
  for (const x of [source,proof]) assert.deepEqual(x.unitProfileRef,pin.unitProfileRef);
  // schemaHash covers the full projection, including descriptions removed for MCP.
  const {projection,observed}=source;
  assert.equal(proof.rowCount,observed.rowCount);
  assert.equal(proof.columns.length,projection.header.length);
  for (const [i,c] of proof.columns.entries()) {
    assert.equal(c.ordinal,i);
    assert.equal(c.nullCount,observed.columns[projection.header[i]]?.nullCount);
    assert.equal(c.nullCount+c.blankCount+c.nonNullCount,proof.rowCount);
    const integer=c.INTEGER_V1,date=c.DATE_ISO_V1;
    for (const reader of [integer,date]) assert.equal(reader.validCount+reader.invalidCount,c.nonNullCount);
    assert(integer.validCount+date.validCount<=c.nonNullCount);
    assert(Math.max(integer.leadingZeroCount,integer.outsideIntCount,integer.overLimitCount)<=integer.validCount);
  }
}
const checked = request('CHECK_I'), mapping = checked.mapping;
const published = mapping.include.find(leaf=>leaf.codelist).codelist;
const verified = response('VERIFY_FINAL');
const recovery = request('RECHECK');
const manifest = load('manifest.json');
assert.equal(manifest.version,'ouf.codelist-exchange.v3');
assert.equal(matrix.contract,manifest.version);
assert.equal(matrix.profile,profile);
assert.equal(matrix.profileManifest,'sha256:6b95131acf5ab5609067dc523d27b18cf10886e5d8a3f38d23fc7b1e73843457');
assert.deepEqual(Object.keys(manifest.files).sort(),
  ['CONTRATTO.md','exchange.schema.json','native-vectors.json','routes.json','vectors.json','verify.mjs']);
const entries=readdirSync(root,{withFileTypes:true});
assert(entries.every(f=>f.isFile()));
assert.deepEqual(entries.map(f=>f.name).sort(), [...Object.keys(manifest.files),'manifest.json'].sort());
for (const [file, expected] of Object.entries(manifest.files)) assert.equal(digest(bytes(file)),expected,file);
assert.deepEqual(Object.keys(routes).sort(),Object.keys(cases).sort());

// The two canonical fingerprints also cover standalone copies without sibling directories.
const legacy = Object.fromEntries(Object.entries(routes).map(([name,r])=>{
  const catalog=['CATALOG','CATALOG_CSV'].includes(name);
  if (catalog) assert.equal(r.request,'catalogRequest');
  assert.equal(r.requestBytes,r.method==='GET' || !r.request ? 0 : limit);
  assert.equal(r.responseBytes,r.response ? limit : 0);
  return [name,{...omit(r,'requestBytes','responseBytes'),request:catalog?null:r.request}];
}));
assert.equal(hash(legacy),'sha256:0f9f5c8be7192996468362a9bcdf585e68e3498159fb0ac0ab0413c09594b0ae');
const v1='../ouf.codelist-exchange.v1/routes.json';
if (existsSync(new URL(v1,root))) {
  assert.equal(digest(bytes(v1)),'sha256:a30856a902018fc9f90b5de3bf4dadd49439dc994f9ded22dd0e4a04bb47efc0');
  for (const [name,r] of Object.entries(load(v1).routes))
    assert.deepEqual(legacy[name],omit(r,'requestBytes','responseBytes'),name);
}
const defs=JSON.parse(JSON.stringify(schema.$defs.profile.$defs).replaceAll('#/$defs/profile/$defs/','#/$defs/'));
assert.equal(hash(defs),'sha256:87fda8cd95f16712a5e9f635d3534047511af46c54047d50f75d8e845834f7b4');
if (existsSync(new URL('../ouf.codelist.v3/manifest.json',root))) {
  assert.equal(digest(bytes('../ouf.codelist.v3/manifest.json')),matrix.profileManifest);
  assert.deepEqual(defs,load('../ouf.codelist.v3/ouf.codelist.v3.schema.json').$defs);
}
assert.deepEqual(transient,[401,403,404,408,425,429,...Array.from({length:100},(_,i)=>500+i)]);
assert.deepEqual(permanent,[400,409,410,413,415,422]);

function matches(s,x) {
  if (s === false) return false;
  if (s === true) return true;
  if (s.$ref && !matches(s.$ref.split('/').slice(1).reduce((a,k)=>a[k],schema),x)) return false;
  if ('const' in s && !equal(x,s.const) || s.enum && !s.enum.some(v=>equal(x,v))) return false;
  if (s.oneOf && s.oneOf.filter(y=>matches(y,x)).length !== 1) return false;
  if (s.anyOf && !s.anyOf.some(y=>matches(y,x)) || s.allOf && !s.allOf.every(y=>matches(y,x))) return false;
  if (s.not && matches(s.not,x)) return false;
  if (s.if && !matches((matches(s.if,x) ? s.then : s.else) ?? true,x)) return false;
  const type = x === null ? 'null' : Array.isArray(x) ? 'array' : Number.isSafeInteger(x) ? 'integer' : typeof x;
  if (s.type && ![s.type].flat().includes(type)) return false;
  if (type === 'string') {
    if ([...x].length < s.minLength || [...x].length > s.maxLength || s.pattern && !new RegExp(s.pattern,'u').test(x)) return false;
    if (s.format === 'date-time' && !Number.isFinite(Date.parse(x))) return false;
  }
  if (type === 'integer' && (x < s.minimum || x > s.maximum)) return false;
  if (type === 'array') {
    if (x.length < s.minItems || x.length > s.maxItems || s.items && !x.every(y=>matches(s.items,y))) return false;
    if (s.uniqueItems && new Set(x.map(canonical)).size !== x.length) return false;
    if (s.contains && !x.some(y=>matches(s.contains,y))) return false;
  }
  if (type === 'object') {
    if (Object.keys(x).length < s.minProperties || Object.keys(x).length > s.maxProperties || s.required?.some(k=>!Object.hasOwn(x,k))) return false;
    for (const [k,v] of Object.entries(x)) {
      if (s.propertyNames && !matches(s.propertyNames,k)) return false;
      if (s.dependentRequired?.[k]?.some(key=>!Object.hasOwn(x,key))) return false;
      const rules = Object.entries(s.patternProperties ?? {}).filter(([p])=>new RegExp(p,'u').test(k)).map(([,r])=>r);
      if (Object.hasOwn(s.properties ?? {},k)) rules.push(s.properties[k]);
      if (!rules.length) rules.push(s.additionalProperties ?? true);
      if (!rules.every(rule=>matches(rule,v))) return false;
    }
  }
  return true;
}

function checkBody(name,x,max) {
  if (!name) return assert.equal(x,null);
  assert(Buffer.byteLength(canonical(x)) <= max,'size');
  assert(Object.hasOwn(schema.$defs,name),name);
  assert(matches(schema.$defs[name],x),name);
}
function describe({rows:r,distinct:d}) {
  return {
    route:'Valori distinti esaminati: '+d.total+'.',
    meaning:'Righe esaminate: '+r.total+'.',
    explanation:'Abbinamenti: '+r.positive+'. Senza corrispondenza: '+r.negative+'. Dubbi: '+r.doubt+'. Mancanti: '+r.missing+'.'
  };
}
function counts(summary) {
  for (const c of [summary.distinct,summary.rows]) {
    assert.equal(c.total,c.positive+c.negative+c.doubt+c.missing);
    if (summary.status!=='UNVERIFIED')
      assert.equal(summary.status,!c.positive?'ABSTAINED':c.negative+c.doubt?'VERIFIED_PARTIAL':'VERIFIED');
  }
  for (const [k,n] of Object.entries(summary.distinct)) {
    assert(n<=summary.rows[k]);
    assert.equal(n===0,summary.rows[k]===0);
  }
  for (const [k,v] of Object.entries(describe(summary))) assert.equal(summary[k],v);
}
function descendant(proposal,rule,schemes) {
  const {field,fields,validity,labelPolicy,ignoreEmpty}=proposal;
  assert.equal(fields[0].field,field);
  const offered=new Map(fields.map(f=>[f.field,f.placeholders]));
  assert.equal(offered.size,fields.length);
  assert(ignoreEmpty.every(k=>k!==field && offered.has(k)));
  assert.equal(rule.field,field);
  assert.deepEqual(omit(rule.target,'schemeIri'),omit(proposal.target,'schemeIri'));
  assert(schemes.has(rule.target.schemeIri));
  assert.deepEqual(rule.validity,validity);
  const used=new Set();
  for (const route of rule.routes) {
    assert.deepEqual(route.placeholders,offered.get(route.field));
    if (route.criterion==='LABEL') assert.deepEqual(route.labelPolicy,labelPolicy);
    used.add(route.field);
  }
  assert(used.delete(field));
  assert(rule.combination.ignoreEmpty.every(k=>used.has(k) && ignoreEmpty.includes(k)));
  if (validity.clock==='FIELD_DATE') {
    assert(!used.has(validity.field) && validity.field!==field);
    used.add(validity.field);
  }
  assert.deepEqual([...used].sort(),[...rule.dependsOn].sort());
}

function check(name,{request:q,response:s,history}) {
  const r = routes[name], a = q.body, b = s.body;
  assert.equal(q.method,r.method);
  assert.equal(q.path,r.path);
  assert.equal(q.scope,r.scope);
  const headers = {};
  if (r.method === 'GET') {
    assert.equal(a,null);
    const extended=Object.hasOwn(q.query,'practiceRef');
    assert.deepEqual(Object.keys(q.query),['profileId','profileVersion',...(extended?readerKeys:[])]);
    assert(Buffer.byteLength(new URLSearchParams(q.query).toString()) <= (extended?270:256));
    assert(matches(schema.$defs[r.request],q.query),r.request);
  }
  else {
    assert(!q.query);
    checkBody(r.request,a,r.requestBytes);
    if (a) headers['Content-Type']='application/json';
  }
  if (r.idempotencyKey==='H(body)') headers['Idempotency-Key']=hash(a);
  if (r.method==='HEAD') {
    const operation=name==='READY_VERIFY'?'VERIFY':'FIRST_LOT';
    const input=cases[operation].request.body;
    const resource=routes[operation].scope+(operation==='VERIFY'?'/codelist':'')+':'+hash(input.sourceId);
    assert.equal(q.headers['OUF-Ready-Scope'],hash([(input.evidence?.context ?? input).tenant,resource]));
    assert(['SOURCE_UNAVAILABLE','SOURCE_RATE_LIMITED','SOURCE_OUTCOME_UNKNOWN'].includes(q.headers['OUF-Ready-Cause']));
    for (const k of ['OUF-Ready-Cause','OUF-Ready-Scope']) headers[k]=q.headers[k];
    headers['Cache-Control']='no-cache';
  }
  assert.deepEqual(q.headers,headers);
  const responseHeaders = {'Cache-Control':'no-store'};
  if (s.status===422 && r.abstention && b) {
    checkBody(r.abstention,b,r.responseBytes);
    assert.deepEqual(s.headers,{...responseHeaders,'Content-Type':'application/json'});
    const summary=b.codelistSummaries[0];
    counts(summary);
    assert(!['VERIFIED','VERIFIED_PARTIAL'].includes(summary.status));
    const args=a.Arguments;
    const proposals=args.codelistProposals ?? args.basis.plan.leaves.map(l=>l.codelist);
    assert(proposals.some(p=>p?.field===summary.field));
    return;
  }
  if (s.status!==r.success) {
    assert(s.status===202 && r.pending || transient.includes(s.status) || permanent.includes(s.status));
    assert.equal(b,null);
    if (s.status===202 || transient.includes(s.status) && s.headers['Retry-After']) {
      assert(/^[1-9][0-9]*$/.test(s.headers['Retry-After']));
      responseHeaders['Retry-After']=s.headers['Retry-After'];
    }
    return assert.deepEqual(s.headers,responseHeaders);
  }
  checkBody(r.response,b,r.responseBytes);
  if (b) responseHeaders['Content-Type']='application/json';
  if (r.method==='HEAD') {
    for (const k of ['OUF-Ready-Cause','OUF-Ready-Scope']) responseHeaders[k]=headers[k];
    responseHeaders['OUF-Ready-Profile']='ouf.codelist.v1';
    assert(/^[1-9][0-9]*$/.test(s.headers['OUF-Ready-Epoch']));
    responseHeaders['OUF-Ready-Epoch']=s.headers['OUF-Ready-Epoch'];
  }
  assert.deepEqual(s.headers,responseHeaders);
  if (r.method==='GET') {
    const unit=(name==='SOURCE_CHAT_MIXED'?b.source:b).unitProfileRef;
    for (const k of ['profileId','profileVersion']) assert.equal(q.query[k],unit[k]);
  }
  if (name==='PROPOSE_MIXED') {
    const args=a.Arguments, basis=args.basis, verify=request('VERIFY_MIXED'), pin=response('PIN_CSV_MIXED');
    assert.deepEqual(readerContext(args),readerContext(verify));
    assert.equal(args.analysisId,basis.analysisId);
    assert.equal(args.practiceRef,b.practiceRef);
    assert.equal(b.version,args.expectedVersion+1);
    assert.equal(basis.revision,verify.evidence.context.revision);
    assert.equal(basis.tenant,pin.tenant);
    assert.deepEqual(basis.catalog,pin.catalog);
    assert.equal(basis.source.sourceId,pin.sourceId);
    assert.equal(basis.source.schemaHash,pin.unitProfileRef.schemaHash);
    assert.equal(basis.source.observed.rowCount,pin.readerProofs.rowCount);
    assert.deepEqual(basis.source.unitProfileRef,pin.unitProfileRef);
    assert.equal(digest(history.csv),pin.fileHash);
    assert.deepEqual(basis.plan.leaves.find(l=>l.codelist).codelist,verify.proposal);
    const column=basis.plan.leaves.find(l=>l.reader==='INTEGER_V1');
    const ordinal=basis.source.projection.header.indexOf(column.field);
    assert.equal(basis.evidence.find(x=>x.id==='reader-'+ordinal).detail,pin.readerProofs.columns[ordinal].columnHash);
    assert.equal(basis.evidence.find(x=>x.id==='csv-typed-v1').detail,pin.typedColumns.proofHash);
  }
  if (name==='OPEN' || name==='OPEN_MIXED') {
    const pin=response(name==='OPEN'?'PIN_CHAT':'PIN_CHAT_MIXED');
    assert.equal(a.IdempotencyKey,a.Arguments.commandKey);
    assert.equal(Object.hasOwn(a.Arguments,'readerProofsContract'),name==='OPEN_MIXED');
    if (name==='OPEN_MIXED')
      checkOpeningContext(a.Arguments,b,cases.PIN_CHAT_MIXED.request.query,pin);
    for (const k of ['sourceId','profileHash']) assert.equal(b[k],pin[k]);
    assert.equal(b.onboardingVersionId,pin.practiceRef);
    assert.equal(a.Identity.TenantID,pin.tenant);
    for (const k of ['assetId','unitProfileRef']) assert.deepEqual(a.Arguments[k],pin[k]);
  }
  if (name==='PIN_CHAT')
    assert.deepEqual(b,omit(response('PIN_CSV'),'practiceState','evidenceHashes','points','sharedLists','fileHash'));
  if (name==='PIN_CHAT_MIXED') {
    checkOpeningContext(request('OPEN_MIXED').Arguments,response('OPEN_MIXED'),q.query,b);
    checkReaderSource(response('SOURCE_CHAT_MIXED'),b);
    for (const k of ['catalog','generation','extensions']) assert.deepEqual(b[k],response('CATALOG_CSV')[k]);
  }
  if (name==='SOURCE_CHAT_MIXED') {
    checkReaderSource(b,response('PIN_CHAT_MIXED'));
    // Same frozen CSV fixture as the proposal, in an independent practice.
    assert.deepEqual(b.source,request('PROPOSE_MIXED').Arguments.basis.source);
    assert.deepEqual(b.readerProofs,response('PIN_CSV_MIXED').readerProofs);
  }
  if (name==='SOURCE_CHAT') assert.deepEqual(b,request('PROPOSE').Arguments.basis.source);
  if (name==='PROPOSE' || name==='SUMMARY') {
    const pin=response('PIN_CSV'), args=a.Arguments, proposal=request('PROPOSE').Arguments;
    assert.equal(a.Identity.TenantID,pin.tenant);
    for (const k of ['batchId','analysisId','practiceRef']) assert.equal(args[k],proposal[k]);
    assert.equal(args.practiceRef,pin.practiceRef);
    assert.equal(b.practiceRef,pin.practiceRef);
    if (name==='PROPOSE') {
      const {firstProposal:first,assessment,prepare,review}=history;
      const change=args.basis.plan.change;
      assert.equal(first.expectedVersion,response('OPEN').version);
      assert.equal(first.basis.revision,1);
      assert(!first.basis.plan.change);
      assert.notEqual(first.commandKey,args.commandKey);
      for (const k of ['practiceRef','batchId','analysisId']) assert.equal(first[k],args[k]);
      for (const k of ['source','catalog','tenant','analysisId']) assert.deepEqual(first.basis[k],args.basis[k]);
      assert.equal(history.requestHash,hash(first).slice(7));
      assert.equal(change.previousBasisHash,hash({...first.basis,source:checked.evidence.model.source}));
      assert.equal(change.previousRevision,first.basis.revision);
      assert.equal(args.basis.revision,change.previousRevision+1);
      assert.deepEqual(change,checked.evidence.model.plan.change);
      let version=first.expectedVersion+1; // VERIFYING
      for (const [step,state] of [[assessment,'PASS'],[prepare,'IN_REVIEW'],[review,'CHANGES_REQUESTED']]) {
        assert.equal(step.expectedVersion,version);
        assert.equal(step.version,++version);
        assert.equal(step.state,state);
      }
      assert.equal(review.source,change.source);
      assert.equal(review.reviewFeedback[0].comment,change.question);
      assert.equal(change.event,review.state);
      assert.equal(args.expectedVersion,review.version);
      assert.equal(b.state,'VERIFYING');
      assert.equal(b.version,args.expectedVersion+1);
      assert.equal(args.basis.analysisId,args.analysisId);
      assert.deepEqual(args.basis.catalog,pin.catalog);
      assert.deepEqual(args.basis.plan.leaves.find(l=>l.codelist).codelist,request('VERIFY_FINAL').proposal);
    } else {
      assert.deepEqual(args.unitProfileRef,pin.unitProfileRef);
      assert.equal(b.version,response('PROPOSE').version+1);
      assert.equal(b.state,'PASS');
      assert.equal(b.revision,proposal.basis.revision);
      assert.deepEqual(b.codelistSummaries,[verified.summary]);
      assert.equal(b.revision,verified.receipt.revision);
      assert.deepEqual(b.verifiedCatalog,pin.catalog);
    }
  }
  if (name==='PIN_API' || name==='PIN_CSV' || name==='PIN_CSV_MIXED') {
    const release=response(name==='PIN_API'?'CATALOG':'CATALOG_CSV');
    for (const k of ['generation','catalog','extensions']) assert.deepEqual(b[k],release[k]);
    const verify=request(name==='PIN_API'?'VERIFY':name==='PIN_CSV'?'VERIFY_FINAL':'VERIFY_MIXED');
    const evidence=verify.evidence?.context ?? verify.context;
    checkReaders(q.query,b,evidence);
    assert.deepEqual(readerContext(q.query),readerContext(verify));
    if (b.readerProofs) {
      assert.equal(hash(b.readerProofs),b.typedColumns.proofHash);
      for (const k of ['profileHash','fileHash','unitProfileRef']) assert.deepEqual(b.readerProofs[k],b[k]);
    }
    assert.equal(b.profileHash,evidence.profileHash);
    assert.equal(b.version,evidence.pinVersion);
    assert.deepEqual(b.evidenceHashes,[...new Set(b.evidenceHashes)].sort());
  }
  if (a?.Arguments) {
    assert.equal(a.RequestHash,hash(a.Arguments).slice(7));
    assert.equal(a.CapabilityID,r.scope);
  }
  if (a?.request) {
    if (a.request.target) assert.deepEqual(a.request,recovery);
    else assert.deepEqual(a.request,request('FIRST_LOT'));
    assert.equal(b.requestHash,hash(a.request));
    assert.equal(b.fence,a.fence);
    assert.equal(b.generation,(a.request.target ?? a.request).generation);
    if (a.action==='PROBE') for (const k of ['dependency','operation','pin']) assert.deepEqual(b[k],a[k]);
  }
  if (name==='SNAPSHOT') {
    assert.equal(a.cursor,b.cursor);
    assert.equal(b.page.inputHash,hash(b.page.items));
    assert.deepEqual(b.page.items,cases.FIRST_LOT.response.body.evidence.observations);
    assert.equal(b.page.next===null,b.page.snapshotComplete);
    assert.equal(!b.page.hasMore,b.page.snapshotComplete);
    for(const k of ['epoch','collection','schemaVersion','fieldsSha256']) assert.equal(a.request[k],b.page[k]);
  }
  if (name==='FIRST_LOT') {
    assert.equal(b.requestHash,hash(a));
    const lot=omit(a,'operationId','expiresAt','field','evidenceRef','lotRef','purpose','proposal','extensions');
    assert.equal(a.lotRef,'urn:ouf:lot:'+hash(lot).slice(7));
    const context=omit(lot,'unitProfileRef','schemaVersion','collection','fieldsSha256');
    context.field=a.field;
    assert.equal(a.operationId,hash([omit(context,'basis','epoch'),a.proposal,a.epoch]));
    assert.equal(a.evidenceRef,'urn:ouf:evidence:'+hash({...context,lotRef:a.lotRef}).slice(7));
    for (const [k,v] of Object.entries(omit(b.evidence.context,'observedDate','sourceCurrent'))) assert.deepEqual(a[k],v);
    assert.deepEqual(a.proposal,request('PROJECT').Arguments.codelistProposals[0]);
  }
  if (name==='READ' && b.status==='CURRENT') {
    for (const k of ['target','origin','originalRef']) assert.deepEqual(a.request[k],b[k]);
    assert.deepEqual(b.published,published);
    assert.deepEqual(b.descriptor,mapping.valueMaps[0]);
    assert.equal(hash(b.published.rule),a.request.target.ruleHash);
  }
  if (name==='RECHECK') {
    const {rule,ruleHash,approval}=published;
    for (const k of ['tenant','sourceId']) assert.equal(a[k],mapping.scope[k]);
    assert.deepEqual(a.target,{bundleRef:mapping.scope.bundleRef,generation:mapping.generation,
      ruleId:rule.ruleId,ruleVersion:rule.ruleVersion,ruleHash,indexHash:rule.indexHash,
      approvalRef:approval.receiptRef});
    assert.equal(a.field,rule.field);
    assert.equal(a.propertyIri,rule.target.propertyIri);
    if (b.value) {
      for (const k of ['ruleId','ruleVersion','indexHash','revisionId','target','dependsOn']) assert.deepEqual(b.value[k],rule[k]);
      assert.deepEqual(b.value.originals,[{field:rule.field,original:response('READ').original}]);
      assert.equal(b.value.referenceDate,a.referenceDate);
      assert.equal(b.value.iri,response('PAGE_U').concepts.find(c=>c.notations.includes(b.value.originals[0].original))?.iri);
    }
    assert.equal(a.idempotencyKey,hash([a.occurrenceId,a.expectedSourceRevision,a.target.ruleHash]));
    for (const k of ['idempotencyKey','operationId','tenant','sourceId','expectedOccurrenceVersion','occurrenceId','expectedSourceRevision'])
      assert.equal(a[k],b[k]);
    assert.equal(a.target.bundleRef,b.targetBundleRef);
    if (b.value) assert.equal(a.target.ruleHash,b.value.ruleHash);
  }
  if (r.request==='artifact') {
    assert.equal(a.kind,b.kind);
    assert.equal(a.digest,b.digest);
    assert.equal(a.digest,hash(b.content));
    if (a.kind!=='localMap') {
      assert.equal(a.generation,mapping.generation);
      const expected=cases['ARTIFACT_'+r.from+'_receipt'].response.body.content;
      for (const k of ['tenant','sourceId','generation']) assert.equal(a[k],(b.content.context ?? b.content)[k]);
      if (a.kind==='receipt') assert.equal(a.digest,published.verification.receiptHash);
      else assert.equal(a.digest,expected.evidenceHash);
    }
  }
  if (['manifestRequest','pageRequest'].includes(r.request)) {
    const m=response('MANIFEST_'+r.from);
    assert.equal(a.indexHash,m.indexHash);
    assert.equal(a.indexRef,m.indexRef);
    if (a.ordinal===-1) {
      assert.equal(hash(omit(b,'indexHash')),b.indexHash);
      assert.deepEqual(b,response('MANIFEST_I'));
      assert.equal(b.pages.length,1);
    } else {
      assert.deepEqual(b,response('PAGE_I'));
      assert.equal(b.number,a.ordinal);
      for (const k of ['indexRef','revisionId','generation']) assert.equal(b[k],m[k]);
      const {concepts}=b;
      assert(concepts.every((x,i)=>!i || concepts[i-1].iri<x.iri));
      assert.equal(concepts.length,m.conceptCount);
      assert.deepEqual(m.pages,[{number:b.number,conceptCount:concepts.length,pageHash:hash(b)}]);
      const {schemeIri,edition,revisionId}=m;
      assert.equal(hash({schemeIri,edition,revisionId,concepts}),m.snapshotHash);
    }
  }
  const mixed=name.endsWith('_MIXED');
  if (r.request==='chunk') {
    checkReaders(a,response(mixed?'PIN_CSV_MIXED':'PIN_CSV'),a.context);
    const final=request(mixed?'VERIFY_FINAL_MIXED':'VERIFY_FINAL');
    assert.deepEqual(omit(a,'offset','observations','pageHash'),final);
    assert.equal(hash(omit(a,'pageHash')),a.pageHash);
    assert.equal(a.pageHash,b.pageHash);
    assert.equal(a.offset+a.observations.length,b.nextOffset);
  }
  if (r.request==='verify' || r.request==='finalize') {
    const page=request(mixed?'VERIFY_PAGE_MIXED':'VERIFY_PAGE');
    const evidence=a.evidence ?? {context:a.context,observations:page.observations};
    checkBody('evidence',evidence,limit);
    const {context,observations}=evidence;
    const pin=response(mixed?'PIN_CSV_MIXED':a.evidence?'PIN_API':'PIN_CSV');
    checkReaders(a,pin,context);
    const {proposal}=a,evidenceHash=hash(evidence);
    assert(pin.evidenceHashes.includes(hash({evidenceHash,proposal})));
    for (const k of ['tenant','sourceId','practiceRef','profileHash','generation']) assert.equal(pin[k],context[k]);
    assert.equal(pin.version,context.pinVersion);
    assert.equal(pin.catalog.hash,context.catalogHash);
    assert.equal(pin.unitProfileRef.profileId,a.profileId);
    assert.equal(pin.unitProfileRef.profileVersion,a.profileVersion);
    assert.equal(a.sourceId,context.sourceId);
    if (context.basis==='CSV_FILE') {
      assert.equal(context.evidenceRef,'urn:ouf:csv:'+hash({context:omit(context,'evidenceRef'),observations}).slice(7));
      if (mixed) {
        assert.deepEqual(evidence,request('VERIFY_MIXED').evidence);
        assert.deepEqual(proposal,request('VERIFY_MIXED').proposal);
        assert.deepEqual(b,response('VERIFY_MIXED'));
      } else assert.deepEqual(evidence,response('ARTIFACT_I_evidence').content);
    } else {
      assert.deepEqual(evidence,response('FIRST_LOT').evidence);
      const first=name==='VERIFY_ABSTAIN'?history.firstLot:request('FIRST_LOT');
      assert.deepEqual(proposal,first.proposal);
    }
    if (!a.evidence) {
      assert.deepEqual(a,omit(page,'offset','observations','pageHash'));
      assert.equal(a.observationCount,observations.length);
      assert.equal(a.evidenceHash,evidenceHash);
    }
    const {summary,receipt,published:c}=b;
    counts(summary);
    assert.equal(proposal.field,summary.field);
    const tuples=new Set();
    for (const {input} of observations) {
      const byField=Object.fromEntries(input.map(({field,original})=>[field,original]));
      assert.equal(Object.keys(byField).length,input.length);
      for (const {field} of proposal.fields) byField[field] ??= null;
      if (proposal.validity.field) byField[proposal.validity.field] ??= null;
      tuples.add(canonical(byField));
    }
    assert.equal(tuples.size,observations.length);
    assert.equal(summary.distinct.total,tuples.size);
    assert.equal(summary.rows.total,observations.reduce((n,x)=>n+x.frequency,0));
    if (receipt) {
      assert.equal(receipt.evidenceHash,evidenceHash);
      for (const [k,v] of Object.entries(context)) assert.equal(receipt[k],v);
      for (const k of ['field','rows','distinct']) assert.deepEqual(summary[k],receipt[k]);
    }
    if (c) {
      const {rule}=c,m=response('MANIFEST_I');
      assert.equal(m.generation,pin.generation);
      assert.equal(m.publicationSetId,pin.catalog.publicationSetId);
      const schemes=new Set(checked.evidence.manifest.valueMaps
        .filter(x=>x.targetVocabulary.endsWith('@'+pin.catalog.publicationSetId))
        .map(x=>x.targetVocabulary.split('@')[0]));
      descendant(proposal,rule,schemes);
      assert.equal(rule.target.schemeIri,m.schemeIri);
      for (const k of ['generation','indexHash','indexRef','edition','publicationSetId','snapshotHash','revisionId'])
        assert.equal(rule[k],m[k]);
      assert.equal(c.ruleHash,hash(rule));
      assert.equal(receipt.ruleHash,c.ruleHash);
      assert.equal(receipt.indexHash,m.indexHash);
      assert.equal(c.verification.assessmentRef,receipt.assessmentRef);
      assert.equal(c.verification.receiptHash,hash(receipt));
      assert.equal(receipt.status,summary.status);
    } else {
      assert.equal(summary.status,'ABSTAINED');
      if (receipt) {
        assert.equal(receipt.ruleHash,hash(history.assessedRule));
        assert.equal(receipt.indexHash,response('MANIFEST_I').indexHash);
        assert.equal(receipt.rows.positive+receipt.distinct.positive,0);
      }
    }
  }
  if (name==='PREFLIGHT') {
    for (const k of ['generation','scope','bundleHash']) assert.deepEqual(a[k],mapping[k]);
    assert.equal(b.preflightHash,hash(a));
    assert.equal(a.candidateHash,hash(cases.CHECK_I.request.body));
    assert.equal(a.evidenceHash,hash(cases.CHECK_I.request.body.evidence));
  }
  if (r.request==='check') {
    assert.deepEqual(a,checked);
    const model=a.evidence.model;
    const pin=response('PIN_CSV');
    assert.equal(a.mapping.scope.bundleRef,[a.publication.bundleId,a.publication.bundleVersion,a.publication.checksum].join(':'));
    assert.equal(a.mapping.generation,pin.generation);
    assert.equal(a.evidence.generation,pin.generation);
    assert.deepEqual(model.catalog,pin.catalog);
    for (const k of ['tenant','analysisId','revision']) assert.equal(model[k],verified.receipt[k]);
    assert.equal(hash(model.source),verified.receipt.profileHash);
    assert.equal(model.source.sourceId,verified.receipt.sourceId);
    assert.equal(model.source.observed.fileHash,pin.fileHash);
    assert.equal(a.mapping.scope.tenant,model.tenant);
    assert.equal(a.mapping.scope.sourceId,model.source.sourceId);
    assert.deepEqual(a.evidence.scope,a.mapping.scope);
    assert.deepEqual(model.source.unitProfileRef,pin.unitProfileRef);
    assert.deepEqual(model.plan.leaves.find(l=>l.codelist).codelist,
      {...verified.published,evidenceRef:verified.receipt.evidenceRef});
    assert.deepEqual(omit(published,'approval'),verified.published);
    checkBody('published',omit(published,'approval'),limit);
    assert.deepEqual(a.mapping.valueMaps,model.plan.valueMaps);
    const [map]=a.mapping.valueMaps;
    assert(a.evidence.manifest.valueMaps.some(x=>equal(x,map)));
    assert.equal(hash(map.definition).slice(7),map.definitionSha256);
    assert.equal(map.valueMapRef,published.rule.valueMapRef);
    assert.equal(map.definition.indexHash,published.rule.indexHash);
    assert.equal(map.definition.indexRef,published.rule.indexRef);
    assert.equal(map.revisionId,published.rule.revisionId);
    assert.deepEqual(a.mapping.model.binding,model.result.binding);
    assert.deepEqual(a.mapping.model.approval,model.result.approval);
    assert.equal(published.approval.rulesHash,hash(model.result.rules));
    assert.equal(published.approval.basisHash,model.result.binding.basisHash);
    assert.equal(published.approval.receiptRef,model.result.approval.receiptRef);
    assert.equal(hash(a.evidence.manifest),model.catalog.hash);
    assert.equal(hash(omit(model,'result')),model.result.binding.basisHash);
    assert.equal(hash(model.plan),model.result.binding.planHash);
    assert.equal(hash(omit(a.publication,'checksum')),a.publication.checksum);
    assert.equal(hash(omit(a.mapping,'bundleHash')),b.bundleHash);
    for(const k of ['configurationHash','configRevision','bundleHash']) {
      assert.equal(a.evidence[k],b[k]);
      assert.equal(a.mapping[k],b[k]);
    }
    if (name==='CHECK_I') assert.equal(b.attestationRef,'ingestion:'+hash(a).slice(7));
  }
  if (b?.codelistSummaries) {
    b.codelistSummaries.forEach(counts);
    assert.equal(a.Arguments.batchId,b.analysisId);
    if (name==='SUMMARY') assert.equal(b.basisHash,hash(cases.PROPOSE.request.body.Arguments.basis));
    if (name==='SUMMARY_API') assert.deepEqual(b.codelistSummaries,[response('VERIFY').summary]);
  }
}

// The same API lot with its only code declared as a placeholder.
const negative=cases.VERIFY_ABSTAIN;
const {assessedRule,firstLot,withReceipt}=negative.history;
checkBody('firstLot',firstLot,limit);
assert(matches(schema.$defs.profile.$defs.rule,assessedRule));
assert.deepEqual(omit(firstLot,'proposal','operationId'),omit(request('FIRST_LOT'),'proposal','operationId'));
const lotContext=omit(firstLot,'operationId','expiresAt','evidenceRef','lotRef','purpose','proposal','extensions',
  'unitProfileRef','schemaVersion','collection','fieldsSha256','basis','epoch');
assert.equal(firstLot.operationId,hash([lotContext,firstLot.proposal,firstLot.epoch]));
descendant(firstLot.proposal,assessedRule,new Set([response('MANIFEST_I').schemeIri]));
assert.deepEqual(omit(withReceipt,'receipt'),negative.response.body);
check('VERIFY_ABSTAIN',{...negative,response:{...negative.response,body:withReceipt}});

// Related message bodies carried in history, outside the v1 Gateway matrix.
const chain=cases.CHECK_I.history;
const {assess,assessReceipt,callback,callbackReceipt,install,installedQuery,installed,grant,decision,renewal}=chain;
for (const name of ['assess','assessReceipt','callback','callbackReceipt','install','installedQuery','installed','decision','renewal'])
  checkBody(name,chain[name],limit);
const {model}=checked.evidence;
assert.deepEqual(assess.basis,omit(model,'result'));
assert.equal(assess.expectedVersion,response('PROPOSE').version);
assert.equal(assess.practiceRef,verified.receipt.practiceRef);
assert.equal(assess.analysisId,model.analysisId);
assert.deepEqual(omit(callback,'generation','model','manifest'),omit(assess,'basis'));
assert.equal(callback.generation,mapping.generation);
assert.deepEqual(callback.manifest,checked.evidence.manifest);
assert.deepEqual(callback.model,{...model,result:omit(model.result,'approval')});
assert.deepEqual(omit(callbackReceipt,'next'),assessReceipt);
assert.equal(assessReceipt.version,assess.expectedVersion+1);
assert.equal(assessReceipt.receiptRef,response('SUMMARY').verifiedReceiptRef);
const publishedSummary = {...response('SUMMARY'),publicColumns:2,publicColumnOrdinals:[0,1023]};
assert(matches(schema.$defs.chat,publishedSummary));
assert(matches(schema.$defs.chat,{...publishedSummary,publicColumns:0,publicColumnOrdinals:[]}));
assert(matches(schema.$defs.chat,omit(publishedSummary,'publicColumnOrdinals')));
assert(!matches(schema.$defs.chat,omit(publishedSummary,'publicColumns')));
for (const publicColumnOrdinals of [[0,0],[-1,1],[0,1024],[0,'1'],[0,1.5],null])
  assert(!matches(schema.$defs.chat,{...publishedSummary,publicColumnOrdinals}));
assert.equal(assessReceipt.state,model.result.status);
for (const k of ['tenant','sourceId','bundleRef']) {
  assert.equal(install[k],mapping.scope[k]);
  assert.equal(installedQuery[k],install[k]);
}
const candidate=structuredClone(install.candidate);
const proofs=candidate.evidence.attestations;
delete candidate.evidence.attestations;
assert.deepEqual(candidate,checked);
assert.deepEqual(install.asset,checked.asset);
assert.deepEqual(proofs,[response('CHECK_I'),response('CHECK_U')]);
assert.equal(installedQuery.candidateHash,hash(candidate));
assert.equal(installedQuery.attestationRef,proofs[1].attestationRef);
assert.deepEqual(installed,{...installedQuery,state:'INSTALLED'});
for (const [k,v] of Object.entries(request('PREFLIGHT'))) assert.deepEqual(grant[k],v);
assert.deepEqual(grant.attestationRefs,Object.fromEntries(proofs.map(p=>[p.consumer,p.attestationRef])));
assert.equal(grant.commandHash,hash({lot:grant.lot}));
assert.equal(grant.lot.bundleHash,mapping.bundleHash);
assert.deepEqual(grant.lot.scope,mapping.scope);
assert.equal(grant.publicationId,grant.events.ONBOARDING[0].eventId);
const head=grant.events[decision.producer].at(-1);
for (const k of ['sequence','version','scope','effectiveAt']) assert.deepEqual(decision[k],head[k]);
assert.equal(decision.allowed,!head.revoked);
assert.equal(decision.grantHash,hash(grant));
assert.equal(decision.expiresAt,grant.expiresAt);
assert.deepEqual(omit(renewal,'effectiveAt','expiresAt','consentExpiresAt'),omit(decision,'effectiveAt','expiresAt'));
assert(Date.parse(renewal.effectiveAt)>=Date.parse(decision.expiresAt));
assert(Date.parse(renewal.expiresAt)>Date.parse(renewal.effectiveAt));
assert(Date.parse(renewal.expiresAt)<=Date.parse(renewal.consentExpiresAt));

let negatives=0;
function reject(shape,body) {
  assert(!matches(schema.$defs[shape],body),shape);
  negatives++;
}
for (const name of ['decision','renewal','callbackReceipt','assessReceipt','install'])
  reject(name,{...chain[name],extensions:[profile]});
for (const name of ['assess','callback','installedQuery','installed'])
  reject(name,omit(chain[name],'extensions'));
const noApproval=structuredClone(install);
delete noApproval.candidate.mapping.include.find(l=>l.codelist).codelist.approval;
reject('install',noApproval);
const proposed=request('VERIFY_FINAL').proposal;
const schemes=new Set([published.rule.target.schemeIri]);
const other={...proposed,target:{...proposed.target,schemeIri:'urn:fixture:alternate'}};
descendant(other,published.rule,schemes);
for (const drift of [
  {field:'other'}, {target:other.target}, {target:{...proposed.target,node:'other'}},
  {validity:{...proposed.validity,date:'2026-03-02'}}, {dependsOn:['extra']},
  {combination:{...published.rule.combination,ignoreEmpty:['extra']}},
  {routes:[{...published.rule.routes[0],field:'extra'}]},
  {routes:[{...published.rule.routes[0],placeholders:['-']}]}
]) {
  assert.throws(()=>descendant(proposed,{...published.rule,...drift},schemes),assert.AssertionError);
  negatives++;
}
checkBody('pageRequest',{...request('PAGE_I'),ordinal:65535},limit);
checkBody('finalize',{...request('VERIFY_FINAL'),observationCount:100000},limit);
reject('ack',{...response('VERIFY_PAGE'),nextOffset:100001});

// Exercise the transport limit independently of the schema, including multibyte UTF-8.
{
  const page=structuredClone(response('PAGE_I'));
  const codes=page.concepts[0].notations;
  for (let i=1;i<256;i++) codes.push(String(i).padStart(3,'0')+'é'.repeat(4093));
  const room=limit-Buffer.byteLength(canonical(page));
  assert(room>0 && room<8192);
  codes[0]+='é'.repeat(Math.floor(room/2))+'x'.repeat(room%2);
  assert.equal(Buffer.byteLength(canonical(page)),limit);
  checkBody('page',page,limit);
  codes[0]+='x';
  assert(matches(schema.$defs.page,page));
  assert.throws(()=>checkBody('page',page,limit),/size/);
  negatives++;
}
const mixedProposal=request('VERIFY_MIXED').proposal;
const mixedRule=response('VERIFY_MIXED').published.rule;
const wrongPolicy=structuredClone(mixedRule);
wrongPolicy.routes[1].labelPolicy.kinds=['PREF'];
assert.throws(()=>descendant(mixedProposal,wrongPolicy,schemes),assert.AssertionError);
const wrongOrder={...mixedProposal,fields:[...mixedProposal.fields].reverse()};
assert.throws(()=>descendant(wrongOrder,mixedRule,schemes),assert.AssertionError);
negatives+=2;

const native = load('native-vectors.json');
export function checkNative(publications) {
  assert.deepEqual(Object.keys(publications).sort(),['nativeApi','nativeCsv']);
  for (const [name,publication] of Object.entries(publications)) {
    assert(matches(schema.$defs[name],publication),name);
    assert.equal(hash(omit(publication,'checksum')),publication.checksum,name);
    assert.deepEqual(publication,native[name].publication,name);
  }
}
checkNative(Object.fromEntries(Object.entries(native).map(([k,v])=>[k,v.publication])));

// Isolate schema failures from stale checksums and other envelope invariants.
function modified(publication,changes) {
  const copy=structuredClone(publication);
  for (const [pointer,value] of Object.entries(changes)) {
    const path=pointer.split('/').slice(1);
    const key=path.pop();
    const parent=path.reduce((x,k)=>x[k],copy);
    if (value===undefined) {
      assert(Object.hasOwn(parent,key),pointer);
      delete parent[key];
    } else parent[key]=value;
  }
  return copy;
}
for (const [name,{publication,accept,reject}] of Object.entries(native)) {
  const shape=schema.$defs[name];
  for (const changes of accept) assert(matches(shape,modified(publication,changes)),JSON.stringify(changes));
  for (const {path,set} of reject) {
    assert(!matches(shape,modified(publication,{[path]:set})),name+' '+path);
    negatives++;
  }
}

// All non-empty strict subsets must fail the schema, even without an owner lookup.
for (const name of ['VERIFY_MIXED','VERIFY_PAGE_MIXED','VERIFY_FINAL_MIXED','PIN_CSV_MIXED','PIN_CHAT_MIXED','OPEN_MIXED']) {
  const q=cases[name].request;
  const shape=schema.$defs[routes[name].request];
  const keys=name==='OPEN_MIXED'?['readerProofsContract',...readerKeys.slice(1)]:readerKeys;
  for (let mask=1;mask<15;mask++) {
    const partial=omit(q.body?.Arguments ?? q.body ?? q.query,...keys.filter((_,i)=>mask & (1<<i)));
    assert(!matches(shape,name==='OPEN_MIXED'?{...q.body,Arguments:partial}:partial),name);
    negatives++;
  }
}
for (const name of ['PIN_CHAT','PIN_CHAT_MIXED','SOURCE_CHAT','SOURCE_CHAT_MIXED']) {
  const other=name.endsWith('_MIXED')?name.slice(0,-6):name+'_MIXED';
  const shape=schema.$defs[routes[name].response];
  assert(!matches(shape,response(other)),name);
  if (name.endsWith('_MIXED')) for (const key of Object.keys(response(name))) {
    if (key==='accessPolicyRef') continue;
    assert(!matches(shape,omit(response(name),key)),name+' '+key);
    negatives++;
  }
  negatives++;
}
const selectors=readerContext(request('VERIFY_MIXED'));
const opening=schema.$defs.open.properties.Arguments;
const args=request('OPEN_MIXED').Arguments;
const chatQuery=cases.PIN_CHAT_MIXED.request.query;
const extended=schema.$defs[routes.PIN_CHAT_MIXED.request];
const chatPin=response('PIN_CHAT_MIXED');
assert(matches(schema.$defs[routes.PIN_CHAT_MIXED.response],omit(chatPin,'accessPolicyRef')));
assert.equal(chatPin.accessPolicyRef,'urn:ouf:csv:access:v1');
assert.equal(args.expectedRevision,0);
assert(!matches(opening,{...args,unitProfileRef:{...args.unitProfileRef,unitRef:'collection:0'}}));
negatives++;
assert(matches(opening,{...args,expectedRevision:2147483647}));
assert(matches(extended,{...chatQuery,expectedRevision:2147483647}));
for (const expectedRevision of [-1,2147483648,'0',null]) {
  assert(!matches(opening,{...args,expectedRevision}));
  assert(!matches(extended,{...chatQuery,expectedRevision}));
  negatives+=2;
}
assert(!matches(extended,cases.SOURCE_CHAT_MIXED.request.query));
assert(!matches(schema.$defs[routes.SOURCE_CHAT_MIXED.request],chatQuery));
assert(!matches(schema.$defs[routes.PIN_CHAT.request],chatQuery));
assert(!matches(opening,{...args,practiceRef:chatQuery.practiceRef}));
assert(!matches(opening,{...args,readerProofsContract:'ouf.csv-reader-proofs.v2'}));
assert(!matches(opening,{...args,batchId:args.batchId.toUpperCase()}));
assert(!matches(opening,{...args,analysisId:'invalid'}));
negatives+=7;
assert(!matches(schema.$defs.verify,{...request('VERIFY'),...selectors}));
assert(!matches(schema.$defs.selector,{...cases.PIN_API.request.query,...selectors}));
assert.throws(()=>checkReaders(selectors,response('PIN_CSV'),request('VERIFY_FINAL').context),assert.AssertionError);
const proposal=schema.$defs.propose.properties.Arguments;
assert(!matches(proposal,{...request('PROPOSE').Arguments,expectedRevision:0}));
assert(!matches(proposal,omit(request('PROPOSE_MIXED').Arguments,'expectedRevision')));
negatives+=5;
for (const [name,v] of Object.entries(cases)) {
  try {
    check(name,v);
    if (routes[name].abstention) check(name,{...v,response:v.abstention});
    if (routes[name].pending) {
      check(name,{...v,response:v.waiting});
      assert.throws(()=>check(name,{...v,response:{...v.waiting,headers:{'Cache-Control':'no-store'}}}),assert.AssertionError);
      negatives++;
    }
    for (const status of [...transient,...permanent]) {
      const headers={'Cache-Control':'no-store'};
      if (status===429) check(name,{...v,response:{status,headers,body:null}});
      if (transient.includes(status)) headers['Retry-After']='60';
      check(name,{...v,response:{status,headers,body:null}});
    }
    for (const change of v.reject) {
      const bad=JSON.parse(JSON.stringify(v));
      const path=change.path.split('/').slice(1);
      const key=path.pop();
      path.reduce((x,k)=>x[k],bad)[key]=change.set;
      assert.throws(()=>check(name,bad),assert.AssertionError,name+' '+change.path);
      negatives++;
    }
    assert(v.reject.length>0);
  } catch (error) {
    console.error(name);
    throw error;
  }
}
console.log(Object.keys(cases).length+' exchanges, '+negatives+' rejections');
