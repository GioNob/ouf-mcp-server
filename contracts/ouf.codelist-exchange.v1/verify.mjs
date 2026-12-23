// Verificatore offline del sottoinsieme JSON Schema usato da questi vettori.
import { readFileSync, readdirSync } from 'node:fs';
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
const { routes, transient, permanent } = load('routes.json');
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
assert.deepEqual([...readdirSync(root)].sort(), [...Object.keys(manifest.files),'manifest.json'].sort());
for (const [file, expected] of Object.entries(manifest.files)) assert.equal(digest(bytes(file)),expected,file);
assert.deepEqual(Object.keys(routes).sort(),Object.keys(cases).sort());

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
  assert(matches(schema.$defs[name],x),name);
}
function counts(summary) {
  for (const c of [summary.distinct,summary.rows]) {
    assert.equal(c.total,c.matched+c.unmatched+(c.missing ?? 0));
    assert(c.ambiguous <= c.unmatched);
  }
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
    assert.equal(q.headers['OUF-Ready-Scope'],hash([(input.evidence ?? input).tenant,resource]));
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
    assert.equal(basis.revision,verify.evidence.revision);
    assert.equal(basis.tenant,pin.tenant);
    assert.deepEqual(basis.catalog,pin.catalog);
    assert.equal(basis.source.sourceId,pin.sourceId);
    assert.equal(basis.source.schemaHash,verify.evidence.schemaHash);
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
    assert.equal(r.responseBytes,65536);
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
    const evidence=verify.evidence ?? verify.context;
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
    assert.equal(b.page.inputHash,cases.FIRST_LOT.response.body.evidence.inputHash);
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
    for (const [k,v] of Object.entries(omit(b.evidence,'observations','inputHash'))) assert.deepEqual(a[k],v);
  }
  if (name==='READ' && b.status==='CURRENT') {
    for (const k of ['target','origin','originalRef']) assert.deepEqual(a.request[k],b[k]);
    assert.deepEqual(b.published,published);
    assert.deepEqual(b.descriptor,verified.descriptor);
    assert.equal(hash(b.published.rule),a.request.target.ruleHash);
  }
  if (name==='RECHECK') {
    const {rule,ruleHash,approval}=published;
    for (const k of ['tenant','sourceId']) assert.equal(a[k],mapping.scope[k]);
    assert.deepEqual(a.target,{bundleRef:mapping.scope.bundleRef,generation:mapping.generation,
      ruleId:rule.ruleId,ruleVersion:rule.ruleVersion,ruleHash,indexHash:rule.vocabulary.indexHash,
      approvalRef:approval.receiptRef});
    for (const k of ['field','propertyIri']) assert.equal(a[k],rule[k]);
    if (b.value) {
      for (const k of ['field','propertyIri','ruleId','ruleVersion']) assert.equal(b.value[k],rule[k]);
      assert.equal(b.value.original,response('READ').original);
      assert.equal(b.value.referenceDate,a.referenceDate);
      const notation=b.value.original.trim().toUpperCase();
      assert.equal(b.value.iri,response('PAGE_U').concepts.find(c=>c.notations.includes(notation))?.iri);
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
      for (const k of ['tenant','sourceId','generation']) assert.equal(a[k],b.content[k]);
      if (a.kind==='receipt') assert.equal(a.digest,published.verification.receiptHash);
      else assert.equal(a.digest,expected.evidenceHash);
    }
  }
  if (r.request==='manifestRequest') {
    for (const key of ['indexRef','indexHash','revisionId','edition','schemeIri'])
      assert.equal(b[key],published.rule.vocabulary[key]);
    assert.equal(b.publicationSetId,published.rule.publicationSetId);
    assert.equal(b.indexHash,a.indexHash);
    assert.equal(b.indexRef,a.indexRef);
    assert.equal(b.conceptCount,b.pages.reduce((total,p,i)=>{assert.equal(p.ordinal,i);return total+p.count},0));
  }
  if (r.request==='pageRequest') {
    const m=cases['MANIFEST_'+r.from].response.body;
    assert.equal(a.indexHash,m.indexHash);
    assert.equal(a.indexRef,m.indexRef);
    assert.equal(b.concepts.length,m.pages[a.ordinal]?.count);
    assert.equal(hash(b.concepts),m.pages[a.ordinal].hash);
    assert.equal(hash({...omit(m,'pages','order','indexHash'),concepts:b.concepts}),m.indexHash);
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
    const evidence=a.evidence ?? {...a.context,observations:page.observations};
    counts(b.summary);
    const pin=response(mixed?'PIN_CSV_MIXED':a.evidence?'PIN_API':'PIN_CSV');
    checkReaders(a,pin,evidence);
    const binding={evidenceHash:hash(evidence)};
    for (const key of ['node','field','dependsOn','validity']) binding[key]=a.proposal[key];
    if (a.proposal.match.descriptionField) binding.descriptionField=a.proposal.match.descriptionField;
    assert(pin.evidenceHashes.includes(hash(binding)));
    assert.equal(pin.generation,evidence.generation);
    if (mixed) {
      assert.equal(evidence.inputHash,pin.fileHash);
      assert.equal(evidence.tenant,pin.tenant);
      assert.equal(evidence.sourceId,pin.sourceId);
      assert.deepEqual(a.proposal,request('VERIFY_MIXED').proposal);
      assert.equal(evidence.evidenceRef,'urn:ouf:csv:'+hash(omit(evidence,'evidenceRef')).slice(7));
      assert.deepEqual(evidence,request('VERIFY_MIXED').evidence);
      assert.deepEqual(b,response('VERIFY_MIXED'));
    } else if (a.evidence) assert.deepEqual(evidence,response('FIRST_LOT').evidence);
    if (!a.evidence) {
      assert.deepEqual(a,omit(page,'offset','observations','pageHash'));
      assert.equal(a.observationCount,evidence.observations.length);
    }
    assert.equal(pin.catalog.hash,evidence.catalogHash);
    assert.equal(pin.profileHash,evidence.profileHash);
    assert.equal(pin.unitProfileRef.profileId,a.profileId);
    assert.equal(pin.unitProfileRef.profileVersion,a.profileVersion);
    assert.equal(b.summary.rows.total,evidence.observations.reduce((n,x)=>n+x.frequency,0));
    assert.equal(b.summary.distinct.total,new Set(evidence.observations.filter(x=>x.original!==null).map(x=>canonical(x.original))).size);
    assert.equal(a.sourceId,evidence.sourceId);
    assert.equal(a.proposal.field,b.summary.field);
    if (!a.evidence) assert.equal(hash(evidence),a.evidenceHash);
    const c=b.candidate;
    assert.equal(Boolean(c),['VERIFIED','VERIFIED_PARTIAL'].includes(b.summary.status));
    if (!b.receipt) {
      assert(['AMBIGUOUS_SCHEME','INCOMPATIBLE','STALE'].includes(b.summary.status));
      assert.equal(b.summary.rows.matched+b.summary.distinct.matched,0);
    }
    if (b.receipt) {
      assert.equal(hash(evidence),b.receipt.evidenceHash);
      for (const k of ['field','sourceId','practiceRef','revision','tenant','analysisId','profileHash','catalogHash','generation','basis','evidenceRef','pinVersion'])
        assert.equal(evidence[k],b.receipt[k]);
      for(const k of ['status','field','rows','distinct']) assert.deepEqual(b.summary[k],b.receipt[k]);
    }
    if (c) {
      assert.equal(hash(c.rule),c.ruleHash);
      assert.equal(c.evidenceRef,evidence.evidenceRef);
      assert.equal(c.verification.assessmentRef,b.receipt.assessmentRef);
      assert.equal(c.rule.valueMapRef,b.descriptor.valueMapRef);
      assert.equal(c.rule.vocabulary.indexRef,b.descriptor.definition.indexRef);
      for (const k of ['node','field','match','propertyIri','rangeIri','normalization','validity'])
        assert.deepEqual(c.rule[k],a.proposal[k]);
      assert.equal(hash(b.receipt),c.verification.receiptHash);
      assert.equal(c.ruleHash,b.receipt.ruleHash);
      assert.equal(b.descriptor.definitionSha256,hash(b.descriptor.definition).slice(7));
      assert.equal(c.rule.vocabulary.revisionId,b.descriptor.revisionId);
      assert.equal(c.rule.vocabulary.indexHash,b.descriptor.definition.indexHash);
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
    assert.deepEqual(model.plan.leaves.find(l=>l.codelist).codelist,verified.candidate);
    assert.deepEqual(omit(published,'approval'),omit(verified.candidate,'evidenceRef'));
    assert.deepEqual(a.mapping.valueMaps,[verified.descriptor]);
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
  }
}

let negatives=0;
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
