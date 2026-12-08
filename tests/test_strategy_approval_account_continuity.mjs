import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { test } from 'node:test';

const source=fs.readFileSync(new URL('../src/aq_next/static/js/views/strategy.js',import.meta.url),'utf8')
  .replace(/^import\s+[\s\S]*?;\s*$/gm,'').replace(/^export\s+/gm,'');
const digest='sha256:'+'a'.repeat(64);
function state(account='a',configuration='b'.repeat(64)) {
  const preset={account_id:account,preset_id:'controlled',preset_version:1,preset_digest:digest,
    configuration_digest:configuration,strategy_version:'strategy@1',parent:null,field_diff:{},
    typed_configuration:{risk_envelope:{minimum_listing_calendar_months:12}}};
  return {account_setup:{account:{account_id:account}},account_configuration:{status:'CONFIGURED',configuration:{
    digest:configuration,strategy_version:'strategy@1',risk_envelope:{minimum_listing_calendar_months:12}}},
    executable_presets:{account_id:account,configuration_digest:configuration,versions:[preset],
      minimum_listing_calendar_months:12,active_reference:null,pending_reference:null}};
}
function harness(existingStorage=null) {
  let current=state(),observer;
  const calls=[],storage=existingStorage||new Map(),completed=[];
  const sandbox={console,getState:()=>current,subscribe:fn=>{observer=fn;},
    setStrategySwitchOutcomeUnknownCheck(){},selectedOptimizationReviewIdentity:()=>null,
    paperPresetStrategySwitchReview:()=>({available:false}),esc:v=>String(v??''),
    refresh:async()=>current,sessionStorage:{getItem:k=>storage.get(k)??null,setItem:(k,v)=>storage.set(k,v),removeItem:k=>storage.delete(k)},
    retryCommandKey:(_intent,body)=>'controlled:'+JSON.stringify(body),
    completeCommandIntent:(...args)=>completed.push(args),
    previewPaperPresetActivation:()=>new Promise((resolve,reject)=>calls.push({kind:'preview',resolve,reject})),
    activatePaperPreset:(...args)=>new Promise((resolve,reject)=>calls.push({kind:'activate',args,resolve,reject})),
    createPaperPreset:(...args)=>new Promise((resolve,reject)=>calls.push({kind:'create',args,resolve,reject})),
  };
  vm.createContext(sandbox);vm.runInContext(source,sandbox);
  const root={querySelector:selector=>({value:selector==='#preset-version-digest'?digest:''})};
  const response=(ref='r'.repeat(32))=>({schema:'AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1',state:'PREVIEW_AVAILABLE',
    preview_ref:ref,expires_in_seconds:120,preset:structuredClone(current.executable_presets.versions[0]),diff:{}});
  return {calls,storage,completed,response,
    preview:()=>sandbox.requestPresetPreview(root),activate:()=>sandbox.activatePreview(root),
    create:(title='Original candidate')=>sandbox.createTypedPreset({querySelector:selector=>({value:selector==='#preset-title'?title:selector.startsWith('#preset-mode-')?'INHERIT':''})}),
    addCreated:d=>{const record={...current.executable_presets.versions[0],preset_digest:d,title:'Original candidate',preset_version:2};
      current.executable_presets.versions.push(record);return record;},
    switchTo:value=>{current=value;observer(value);},
    inspect:expression=>vm.runInContext(expression,sandbox),
  };
}

for(const scope of ['account','configuration']) for(const outcome of ['success','error']) {
  test(`${scope} A-B-A discards old preview ${outcome} without replacing a new review`,async()=>{
    const h=harness(),old=h.preview(),oldResponse=h.response('o'.repeat(32));
    h.switchTo(scope==='account'?state('b'):state('a','c'.repeat(64)));h.switchTo(state());
    const fresh=h.preview();h.calls[1].resolve(h.response('n'.repeat(32)));await fresh;
    assert.equal(h.inspect('activationPreview.previewRef'),'n'.repeat(32));
    if(outcome==='success')h.calls[0].resolve(oldResponse);else h.calls[0].reject(new Error('old failure'));
    await old;
    assert.equal(h.inspect('activationPreview.previewRef'),'n'.repeat(32));
    assert.equal(h.inspect('presetNotice'),null);
    assert.equal(h.calls.filter(c=>c.kind==='activate').length,0);
  });
}
test('same account overlapping preview requests retain only the latest review',async()=>{
  const h=harness(),first=h.preview(),second=h.preview();
  h.calls[1].resolve(h.response('s'.repeat(32)));await second;
  h.calls[0].reject(new Error('older failure'));await first;
  assert.equal(h.inspect('activationPreview.previewRef'),'s'.repeat(32));
  assert.equal(h.inspect('presetNotice'),null);
});
test('unsent review is discarded after configuration roundtrip and cannot submit',async()=>{
  const h=harness(),pending=h.preview();h.calls[0].resolve(h.response());await pending;
  h.switchTo(state('a','c'.repeat(64)));h.switchTo(state());
  await h.activate();
  assert.equal(h.inspect('activationPreview'),null);
  assert.equal(h.calls.length,1);
});
test('sent activation survives scope roundtrip as unknown; late reply cannot settle it',async()=>{
  const h=harness(),pending=h.preview();h.calls[0].resolve(h.response());await pending;
  const approved=h.activate(),key=h.calls[1].args[0];
  const saved=h.storage.get('aqn:paper-preset-activation-pending');assert.ok(saved);
  h.switchTo(state('b'));h.switchTo(state());
  h.calls[1].resolve({status:'NOT_READY'});await approved;
  assert.equal(h.inspect('activationOutcomeUnknown'),true);
  assert.equal(h.storage.get('aqn:paper-preset-activation-pending'),saved);
  assert.equal(h.completed.length,0);
  const retry=h.activate();assert.equal(h.calls[2].args[0],key);
  h.calls[2].resolve({status:'NOT_READY'});await retry;
  assert.equal(h.inspect('activationOutcomeUnknown'),false);
  const next=h.preview();h.calls[3].resolve(h.response('x'.repeat(32)));await next;
  assert.equal(h.inspect('activationPreview.previewRef'),'x'.repeat(32));
});
test('older activation retry failure cannot resurrect unknown state after current refusal',async()=>{
  const h=harness(),pending=h.preview();h.calls[0].resolve(h.response());await pending;
  const first=h.activate(),second=h.activate();
  assert.equal(h.calls[1].args[0],h.calls[2].args[0]);
  h.calls[2].resolve({status:'REJECTED'});await second;
  const next=h.preview();h.calls[3].resolve(h.response('x'.repeat(32)));await next;
  h.calls[1].reject(new Error('old lost response'));await first;
  assert.equal(h.inspect('activationOutcomeUnknown'),false);
  assert.equal(h.inspect('activationPreview.previewRef'),'x'.repeat(32));
});
test('candidate creation stays bound to original account and stale replies cannot settle a retry',async()=>{
  const h=harness(),original=h.create(),key=h.calls[0].args[1];
  assert.equal(h.inspect('createOutcomeUnknown'),true);
  h.switchTo(state('b'));await h.create('Wrong account candidate');assert.equal(h.calls.length,1);
  h.switchTo(state());const retry=h.create('Changed form must not change frozen request');
  assert.equal(h.calls[1].args[0].title,'Original candidate');assert.equal(h.calls[1].args[1],key);
  h.calls[0].reject(new Error('old lost response'));await original;
  assert.equal(h.inspect('createOutcomeUnknown'),true);
  const created=h.addCreated('sha256:'+'d'.repeat(64));
  h.calls[1].resolve(created);await retry;
  assert.equal(h.inspect('createOutcomeUnknown'),false);
  assert.equal(h.completed.length,1);
});
test('unknown saved candidate reload restores exact request; title similarity cannot confirm a result',async()=>{
  const h=harness(),original=h.create();
  h.addCreated('sha256:'+'e'.repeat(64));h.calls[0].resolve({});await original;
  assert.equal(h.inspect('createOutcomeUnknown'),true);
  assert.equal(h.completed.length,0,'same title cannot identify a saved version');
  const reopened=harness(h.storage),retry=reopened.create('Different title');
  assert.equal(reopened.calls[0].args[0].title,'Original candidate');
  assert.equal(reopened.calls[0].args[1],h.calls[0].args[1]);
  reopened.calls[0].resolve({status:'REJECTED'});await retry;
  assert.equal(reopened.inspect('createOutcomeUnknown'),false);
  assert.equal(h.storage.has('aqn:paper-preset-create-pending'),false);
});
