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
  const view = await import(`../src/aq_next/static/js/research-archives.js?continuity=${++instance}`);
  const calls=[];let handler=async path=>path.endsWith('load_research_archive')?report():catalogue();
  globalThis.fetch=async(path,options)=>{const body=JSON.parse(options.body);calls.push({path,body});const data=await handler(path,body);return {ok:true,json:async()=>data};};
  view.setResearchArchiveAccountId(`account-${instance}`);
  const account=`account-${instance}`;
  return {view,calls,storage,account,route:fn=>handler=fn,load:()=>view.refreshArchiveView(),saved:()=>JSON.parse(storage.get(prefix+encodeURIComponent(account)) || '[]')};
}

test('A→B→A rejects old save receipt and keeps exact identity for explicit replay',async()=>{
  const h=await setup();await h.load();const wait=deferred();h.route((path)=>path.endsWith('save_research_archive')?wait.promise:catalogue());
  const pending=h.view.archiveActions['archive-save'](root);const original=h.calls.at(-1).body;
  h.view.setResearchArchiveAccountId('other');assert.doesNotMatch(h.view.renderArchiveView(),new RegExp(original.command_key));
  await assert.rejects(h.view.archiveActions['archive-retry-write'](null,attrs({'data-command-key':original.command_key})),/当前账户没有/);
  h.view.setResearchArchiveAccountId(h.account);wait.resolve(receipt(original));await pending;
  assert.equal(h.saved()[0].command_key,original.command_key);assert.doesNotMatch(h.view.renderArchiveView(),/服务器已记录/);
  assert.match(h.view.renderArchiveView(),/结果未知/);assert.equal(h.calls.filter(c=>c.path.endsWith('save_research_archive')).length,1);
  h.route((path,body)=>path.endsWith('save_research_archive')?receipt(body):catalogue());
  await h.view.archiveActions['archive-retry-write'](null,attrs({'data-command-key':original.command_key}));
  assert.deepEqual(h.calls.filter(c=>c.path.endsWith('save_research_archive'))[1].body,original);assert.deepEqual(h.saved(),[]);
});

test('multiple unknown requests survive reload without network and retry original body after selection changes',async()=>{
  const h=await setup();await h.load();h.route(()=>{throw new Error('CONTROLLED_LOST');});
  await h.view.archiveActions['archive-save'](root);const first=h.calls.at(-1).body;
  const second={...source,source_id:'second',source_digest:'b'.repeat(64)};
  h.route(path=>path.endsWith('save_research_archive')?Promise.reject(new Error('CONTROLLED_LOST')):{...catalogue(),source_candidates:[second]});await h.load();
  await h.view.archiveActions['archive-save']({querySelector:()=>({value:second.source_digest})});
  assert.equal(h.saved().length,2);assert.notEqual(h.saved()[0].command_key,h.saved()[1].command_key);
  const next=await setup(h.storage);next.view.setResearchArchiveAccountId(h.account);
  assert.equal(next.calls.length,0);assert.match(next.view.renderArchiveView(),new RegExp(first.command_key));
  next.route((path,body)=>path.endsWith('save_research_archive')?receipt(body):catalogue());
  await next.view.archiveActions['archive-retry-write'](null,attrs({'data-command-key':first.command_key}));
  assert.deepEqual(next.calls[0].body,first);assert.equal(h.saved().length,1);assert.equal(h.saved()[0].body.source_id,'second');
});

test('late hide does not clear report loaded after the write began',async()=>{
  const h=await setup();await h.load();await h.view.archiveActions['archive-load'](null,trigger());
  const wait=deferred();h.route(path=>path.endsWith('research_archive_visibility')?wait.promise:path.endsWith('load_research_archive')?report():catalogue());
  const pending=h.view.archiveActions['archive-visibility'](null,trigger());const body=h.calls.at(-1).body;
  await h.view.archiveActions['archive-load'](null,trigger());wait.resolve(receipt(body,true));await pending;
  assert.match(h.view.renderArchiveView(),/role="dialog"/);
});

test('hide retry clears only its current original report and preserves A→B isolation',async()=>{
  const h=await setup();await h.load();await h.view.archiveActions['archive-load'](null,trigger());
  const wait=deferred();h.route(path=>path.endsWith('research_archive_visibility')?wait.promise:path.endsWith('load_research_archive')?report():catalogue());
  const pending=h.view.archiveActions['archive-visibility'](null,trigger());const body=h.calls.at(-1).body;
  h.view.setResearchArchiveAccountId('other');await h.load();await h.view.archiveActions['archive-load'](null,trigger());wait.resolve(receipt(body,true));await pending;
  assert.match(h.view.renderArchiveView(),/role="dialog"/);assert.doesNotMatch(h.view.renderArchiveView(),new RegExp(body.command_key));
  h.view.setResearchArchiveAccountId(h.account);await h.load();await h.view.archiveActions['archive-load'](null,trigger());
  h.route((path,b)=>path.endsWith('research_archive_visibility')?receipt(b,true):catalogue());
  await h.view.archiveActions['archive-retry-write'](null,attrs({'data-command-key':body.command_key}));assert.doesNotMatch(h.view.renderArchiveView(),/role="dialog"/);
});

test('close invalidates an in-flight report, and mismatched archive digest is rejected',async()=>{
  const h=await setup();await h.load();const wait=deferred();h.route(()=>wait.promise);
  const pending=h.view.archiveActions['archive-load'](null,trigger());h.view.archiveActions['archive-report-close']();wait.resolve(report());await pending;
  assert.doesNotMatch(h.view.renderArchiveView(),/role="dialog"/);
  h.route(()=>({...report(),archive:{...archive,manifest_digest:'d'.repeat(64)}}));
  await assert.rejects(h.view.archiveActions['archive-load'](null,trigger()),/身份或只读范围不一致/);
});

test('known write receipt plus failed catalogue refresh stays known, malformed receipt remains unknown',async()=>{
  const h=await setup();await h.load();h.route((path,body)=>path.endsWith('save_research_archive')?receipt(body):Promise.reject(new Error('CONTROLLED_REFRESH_FAILED')));
  await h.view.archiveActions['archive-save'](root);assert.deepEqual(h.saved(),[]);assert.match(h.view.renderArchiveView(),/已取得原操作回执/);
  h.route(()=>catalogue());await h.load();h.route(()=>({status:'SAVED',archive_id:archive.archive_id,version:1}));
  await h.view.archiveActions['archive-save'](root);assert.equal(h.saved().length,1);assert.match(h.view.renderArchiveView(),/RESEARCH_ARCHIVE_RECEIPT_UNVERIFIED/);
});

test('clipboard completion is silent after account epoch changes',async()=>{
  const h=await setup();await h.load();await h.view.archiveActions['archive-load'](null,trigger());const wait=deferred();
  Object.defineProperty(globalThis,'navigator',{configurable:true,value:{clipboard:{writeText:()=>wait.promise}}});
  const pending=h.view.archiveActions['archive-report-copy']();h.view.setResearchArchiveAccountId('other');h.view.setResearchArchiveAccountId(h.account);wait.reject(new Error('OLD_COPY_FAILURE'));await pending;
  assert.doesNotMatch(h.view.renderArchiveView(),/报告已复制|OLD_COPY_FAILURE/);
});

function hostFixture() {
  const listeners=new Map();const host={innerHTML:'',isConnected:true,contains:()=>true,querySelector:()=>({value:digest}),addEventListener:(name,fn)=>listeners.set(name,fn),removeEventListener:(name,fn)=>{if(listeners.get(name)===fn)listeners.delete(name);}};
  return {host,click:action=>{const button={...attrs({'data-act':action,'data-archive-id':archive.archive_id}),disabled:false,closest:selector=>selector==='[data-act]'?button:null};return listeners.get('click')({target:button});}};
}
test('old mount errors and finalizers cannot notify or unlock a new account request',async()=>{
  const h=await setup();await h.load();const f=hostFixture(),errors=[];const dispose=h.view.mountArchiveView(f.host,message=>errors.push(message));
  const a=deferred(),b=deferred();let reads=0;h.route(()=>++reads===1?a.promise:b.promise);
  const old=f.click('archive-refresh');h.view.setResearchArchiveAccountId('other');const current=f.click('archive-refresh');
  a.reject(new Error('OLD_READ_FAILURE'));await old;await f.click('archive-refresh');assert.equal(reads,2);assert.deepEqual(errors,[]);
  b.resolve(catalogue());await current;assert.match(f.host.innerHTML,/受控原记录/);dispose();
});

test('stale DOM epoch cannot send after account returns; storage failure retains visible memory reference',async()=>{
  const h=await setup();await h.load();const oldEpoch=h.view.renderArchiveView().match(/data-archive-epoch="(\d+)"/)[1];
  const stale={closest:()=>attrs({'data-archive-scope':h.account,'data-archive-epoch':oldEpoch})};
  h.view.setResearchArchiveAccountId('other');h.view.setResearchArchiveAccountId(h.account);await h.load();const count=h.calls.length;
  await h.view.archiveActions['archive-save'](root,stale);assert.equal(h.calls.length,count);
  sessionStorage.setItem=()=>{throw new Error('STORAGE_BLOCKED');};h.route(()=>Promise.reject(new Error('UNKNOWN')));
  await h.view.archiveActions['archive-save'](root);assert.match(h.view.renderArchiveView(),/原引用仅在当前页面内存中/);assert.match(h.view.renderArchiveView(),/按原请求重试/);
});

test('invalid stored identity is neither overwritten nor used to send',async()=>{
  const h=await setup();const key=prefix+encodeURIComponent(h.account);h.storage.set(key,'[{"command_key":"broken"}]');
  await h.load();assert.match(h.view.renderArchiveView(),/无法可靠读取/);
  const before=h.calls.length;await assert.rejects(h.view.archiveActions['archive-save'](root),/不能覆盖未知请求/);
  assert.equal(h.calls.length,before);assert.equal(h.storage.get(key),'[{"command_key":"broken"}]');
});
