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
  const view = await import(`../src/aq_next/static/js/research-archives.js?write-discover=${++instance}`);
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


const original={command_key:'old-command',source_kind:'TEAM',source_id:'controlled-team',source_digest:digest};
const candidate=(rowid=1,request=original)=>({rowid,record_status:'RECONSTRUCTED',status:'NOT_QUERIED',action:'save_research_archive',command_key:request.command_key,request:{...request},error_code:null});
const discovery=(items=[candidate()],next_cursor=null)=>({schema:'AQN-RESEARCH-ARCHIVE-WRITE-PAGE/1',profile_binding:'e'.repeat(64),through:{rowid:4,digest:'f'.repeat(64)},
  items,next_cursor,limit:20,scan_limit:50,scanned_count:items.length,truncated:next_cursor!==null,read_only:true,execution_authority:false,order:'ROWID_DESC',
  scope:'PERSISTED_COMMANDS_ONLY_NOT_COMPLETE_HISTORY_AUDIT',absence_meaning:'NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION'});
const rowTrigger=row=>attrs({'data-discovery-row':String(row)});

test('manual discovery after page restart has no automatic lookup or write; explicit exact lookup shows original receipt',async()=>{
  const h=await setup();assert.equal(h.calls.length,0);
  h.route(()=>discovery());
  await h.view.archiveActions['archive-discover-writes']();
  assert.equal(h.calls.length,1);assert.ok(h.calls[0].path.endsWith('research_archive_write_list'));
  assert.match(h.view.renderArchiveView(),/可核对，尚未查询到原回执/);
  h.route((path,body)=>{
    assert.ok(path.endsWith('research_archive_write_read'));assert.deepEqual(body,{action:'save_research_archive',request:original});
    return lookupReceipt(body,receipt(original),'RESOLVED');
  });
  await h.view.archiveActions['archive-read-discovered-write'](null,rowTrigger(1));
  assert.match(h.view.renderArchiveView(),/已查询到原回执/);
  assert.match(h.view.renderArchiveView(),/只表示原操作，不代表当前显隐或完整研究/);
  assert.deepEqual(h.saved(),[]);
  assert.equal(h.calls.filter(c=>c.path.endsWith('save_research_archive') || c.path.endsWith('research_archive_visibility')).length,0);
});

test('empty and corrupt discovery keep session UNKNOWN and cannot trigger lookup',async()=>{
  const h=await setup();const pending=await unknown(h);
  h.route(()=>discovery([]));await h.view.archiveActions['archive-discover-writes']();
  assert.equal(h.saved()[0].command_key,pending.command_key);assert.match(h.view.renderArchiveView(),/其他请求结果仍未知/);
  h.route(()=>discovery([{rowid:1,record_status:'UNAVAILABLE',status:'UNKNOWN',action:null,command_key:null,request:null,error_code:'RESEARCH_ARCHIVE_WRITE_UNRECONSTRUCTABLE'}]));
  await h.view.archiveActions['archive-discover-writes']();const count=h.calls.length;
  await h.view.archiveActions['archive-read-discovered-write'](null,rowTrigger(1));
  assert.equal(h.calls.length,count);assert.match(h.view.renderArchiveView(),/无法重建，状态未知/);
  assert.equal(h.saved().length,1);
});

test('paging preserves exact cursor and cut, rejected cut requires manual rediscovery',async()=>{
  const h=await setup();h.route(()=>discovery([candidate(4)],'opaque-page'));
  await h.view.archiveActions['archive-discover-writes']();
  h.route((_path,body)=>{assert.deepEqual(body,{limit:20,cursor:'opaque-page'});return discovery([candidate(2)]);});
  await h.view.archiveActions['archive-discover-writes-next']();
  assert.match(h.view.renderArchiveView(),/记录 2/);assert.doesNotMatch(h.view.renderArchiveView(),/记录 4 ·/);
  h.route(()=>discovery([candidate(4)],'opaque-page'));await h.view.archiveActions['archive-discover-writes']();
  h.route(()=>({...discovery([candidate(2)]),through:{rowid:5,digest:'a'.repeat(64)}}));
  await h.view.archiveActions['archive-discover-writes-next']();
  assert.match(h.view.renderArchiveView(),/请手动重新发现/);assert.doesNotMatch(h.view.renderArchiveView(),/继续下一页/);
});

test('account round trip discards late discovery and later rediscovery discards old lookup',async()=>{
  const h=await setup();const wait=deferred();h.route(()=>wait.promise);
  const listing=h.view.archiveActions['archive-discover-writes']();
  h.view.setResearchArchiveAccountId('other');h.view.setResearchArchiveAccountId(h.account);
  wait.resolve(discovery());await listing;assert.doesNotMatch(h.view.renderArchiveView(),/old-command/);
  h.route(()=>discovery());await h.view.archiveActions['archive-discover-writes']();
  const lookup=deferred();h.route(()=>lookup.promise);
  const reading=h.view.archiveActions['archive-read-discovered-write'](null,rowTrigger(1));
  const sent=h.calls.at(-1).body;
  h.route(()=>discovery([]));await h.view.archiveActions['archive-discover-writes']();
  lookup.resolve(lookupReceipt(sent,receipt(original),'RESOLVED'));await reading;
  assert.doesNotMatch(h.view.renderArchiveView(),/已查询到原回执|只读核对已找到原回执/);
});

test('lookup via discovered identity resolves matching local unknown only; lookup unknown retains it',async()=>{
  const h=await setup();const pending=await unknown(h);
  h.route(()=>discovery([candidate(1,pending)]));await h.view.archiveActions['archive-discover-writes']();
  h.route((_path,body)=>lookupReceipt(body));await h.view.archiveActions['archive-read-discovered-write'](null,rowTrigger(1));
  assert.equal(h.saved().length,1);assert.match(h.view.renderArchiveView(),/只读核对仍为 UNKNOWN/);
  h.route((_path,body)=>lookupReceipt(body,receipt(pending),'RESOLVED'));await h.view.archiveActions['archive-read-discovered-write'](null,rowTrigger(1));
  assert.deepEqual(h.saved(),[]);
});
