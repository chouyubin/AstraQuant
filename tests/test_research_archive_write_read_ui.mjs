import assert from 'node:assert/strict';
import {test} from 'node:test';

const prefix = 'aqn:pending-command:research-archive:';
const digest = 'a'.repeat(64), manifest = 'c'.repeat(64);
const source = {source_kind:'TEAM',source_id:'controlled-team',source_digest:digest,title:'受控原记录'};
const archive = {archive_id:`ARCH-${digest}`,version:1,visible:true,manifest_digest:manifest,manifest:{source_kind:'TEAM'},title:'受控档案'};
const catalogue = () => ({schema:'AQN-RESEARCH-ARCHIVES/1',source_candidates:[source],archives:[archive],trace:[],source_status:{},execution_authority:false});
const report = () => ({schema:'AQN-RESEARCH-ARCHIVES/1',archive:{...archive},records:[{content:'当前原报告'}],evidence_scope:'SOURCE_ONLY',execution_authority:false});
const receipt = (body,visibility=false) => ({status:visibility ? body.visible ? 'VISIBLE':'HIDDEN':'SAVED',archive_id:visibility?body.archive_id:`ARCH-${body.source_digest}`,version:visibility?body.expected_version+1:1,visible:visibility?body.visible:true,manifest_digest:manifest,execution_authority:false,idempotent:true});
const deferred = () => {let resolve,reject;const promise=new Promise((yes,no)=>{resolve=yes;reject=no;});return {promise,resolve,reject};};
const attrs = values => ({getAttribute:name=>values[name] ?? null});
const trigger = () => attrs({'data-archive-id':archive.archive_id});
const root = {querySelector:()=>({value:digest})};
let instance = 0;
async function setup(existingStorage) {
  const storage = existingStorage || new Map();
  globalThis.sessionStorage = {getItem:key=>storage.get(key) ?? null,setItem:(key,value)=>storage.set(key,value),removeItem:key=>storage.delete(key)};
  globalThis.window = new EventTarget();window.__AQN_TOKEN='CONTROLLED';window.location={};
  const view = await import(`../src/aq_next/static/js/research-archives.js?write-read=${++instance}`);
  const calls=[];let handler=async path=>path.endsWith('load_research_archive')?report():catalogue();
  globalThis.fetch=async(path,options)=>{const body=JSON.parse(options.body);calls.push({path,body});const data=await handler(path,body);return {ok:true,json:async()=>data};};
  view.setResearchArchiveAccountId(`account-${instance}`);
  const account=`account-${instance}`;
  return {view,calls,storage,account,route:fn=>handler=fn,load:()=>view.refreshArchiveView(),saved:()=>JSON.parse(storage.get(prefix+encodeURIComponent(account)) || '[]')};
}


const lookupReceipt = (body,result=null,status='UNKNOWN') => ({schema:'AQN-RESEARCH-ARCHIVE-WRITE-LOOKUP/1',action:body.action,
  command_key:body.request.command_key,request:{...body.request},status,result,read_only:true,execution_authority:false,
  error_code:status==='UNKNOWN'?'RESEARCH_ARCHIVE_WRITE_NOT_CONFIRMED':null});
const readTrigger = key => attrs({'data-command-key':key});
async function unknown(h,visibility=false) {
  await h.load();h.route(()=>{throw new Error('CONTROLLED_REPLY_LOST');});
  await h.view.archiveActions[visibility?'archive-visibility':'archive-save'](visibility?null:root,visibility?trigger():undefined);
  return h.calls.at(-1).body;
}

test('unknown lookup keeps exact original session identity and performs no retry',async()=>{
  const h=await setup();const original=await unknown(h);
  assert.match(h.view.renderArchiveView(),/只读核对原结果/);
  const before=h.saved();h.route((path,body)=>{
    assert.ok(path.endsWith('research_archive_write_read'));
    assert.deepEqual(body,{action:'save_research_archive',request:original});
    return lookupReceipt(body);
  });
  await h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
  assert.deepEqual(h.saved(),before);
  assert.match(h.view.renderArchiveView(),/不能据此认定未执行/);
  assert.equal(h.calls.filter(c=>c.path.endsWith('save_research_archive')).length,1);
});

test('resolved lookup removes only its original pending reference without changing current report or retrying',async()=>{
  const h=await setup();const original=await unknown(h,true);
  h.route(path=>path.endsWith('load_research_archive')?report():catalogue());
  await h.view.archiveActions['archive-load'](null,trigger());
  h.route((_path,body)=>lookupReceipt(body,receipt(original,true),'RESOLVED'));
  await h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
  assert.deepEqual(h.saved(),[]);
  assert.match(h.view.renderArchiveView(),/只读核对已找到原回执/);
  assert.match(h.view.renderArchiveView(),/不代表档案当前显隐状态/);
  assert.match(h.view.renderArchiveView(),/role="dialog"/);
  assert.equal(h.calls.filter(c=>c.path.endsWith('research_archive_visibility')).length,1);
});

test('A→B→A drops late lookup response and duplicate click while in flight does not send twice',async()=>{
  const h=await setup();const original=await unknown(h);
  const wait=deferred();h.route(()=>wait.promise);
  const pending=h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
  const lookup=h.calls.at(-1).body;
  await h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
  assert.equal(h.calls.filter(c=>c.path.endsWith('research_archive_write_read')).length,1);
  h.view.setResearchArchiveAccountId('other');
  assert.doesNotMatch(h.view.renderArchiveView(),new RegExp(original.command_key));
  await assert.rejects(h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key)),/当前账户没有/);
  h.view.setResearchArchiveAccountId(h.account);
  wait.resolve(lookupReceipt(lookup,receipt(original),'RESOLVED'));await pending;
  assert.equal(h.saved()[0].command_key,original.command_key);
  assert.doesNotMatch(h.view.renderArchiveView(),/只读核对已找到原回执/);
});

test('mismatched lookup identity, malformed resolved receipt, unknown status and errors retain the original',async()=>{
  const h=await setup();const original=await unknown(h);
  for(const mutate of [
    value=>({...value,request:{...value.request,source_id:'wrong'}}),
    value=>({...value,command_key:'wrong'}),
    value=>({...value,result:{...value.result,archive_id:'wrong'}}),
    value=>({...value,status:'MISSING'}),
    value=>({...value,read_only:false}),
  ]) {
    h.route((_path,body)=>mutate(lookupReceipt(body,receipt(original),'RESOLVED')));
    await h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
    assert.equal(h.saved()[0].command_key,original.command_key);
    assert.match(h.view.renderArchiveView(),/结果仍未知/);
  }
  h.route(()=>{throw new Error('CONTROLLED_LOOKUP_LOST');});
  await h.view.archiveActions['archive-read-write'](null,readTrigger(original.command_key));
  assert.equal(h.saved().length,1);
  assert.equal(h.calls.filter(c=>c.path.endsWith('save_research_archive')).length,1);
});
