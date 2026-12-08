import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { bindConfiguredHistory } from '../src/aq_next/static/js/configured-history.js';
class Element {
  constructor() { this.value=''; this.children=[]; this.handlers={}; this.textContent=''; this.disabled=false; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children=children; }
  addEventListener(event, fn) { (this.handlers[event] ||= []).push(fn); }
  async fire(event) { for(const fn of this.handlers[event] || []) await fn({preventDefault(){}}); }
}
const source = {provider_id:'IFIND',display_name:'iFinD',connection_mode:'http',base_url:'https://example.invalid',auth_mode:'access_token',credential_configured:{access_token:true},history_protocol:'QUANTAPI'};
const contents = node => [node.textContent, ...node.children.map(x=>typeof x==='string'?x:contents(x))].join(' ');
function harness(interval='1d') {
  const ids=['form','provider','interval','symbol','start','end','fetch','status','result'];
  const nodes=new Map(ids.map(id=>['configured-history-'+id,new Element()]));
  globalThis.document={getElementById:id=>nodes.get(id),createElement:()=>new Element()};
  const calls=[];
  const panel=bindConfiguredHistory({postRequest:(path,body,options)=>new Promise((resolve,reject)=>calls.push({path,body,options,resolve,reject}))});
  const n=id=>nodes.get('configured-history-'+id);
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';
  const context=(accountId,generation)=>{panel.setAccountContext({accountId,generation});panel.updateSources([source],true);n('interval').value=interval;};
  const receipt=(call,marker='AVAILABLE')=>({provider_id:'IFIND',symbol:call.body.symbol,adjust:'raw',interval:call.body.interval,
    rows:[call.body.interval==='1m'?{timestamp:'2026-10-30T09:30:00+08:00',provider_id:'IFIND',open:10,high:11,low:9,close:10}:{date:'2026-10-30',provider_id:'IFIND',open:10,high:11,low:9,close:10,volume:1,amount:10}],
    source:{provider_id:'IFIND',status:marker},missing:[],cache:{written:0,duplicates:0},cache_status:'NOT_STORED',paper_data_eligible:false,execution_authority:false});
  return {n,panel,calls,context,receipt};
}

test('matching iFinD metadata cannot admit an A-B-A stale minute reply or release current busy state',async()=>{
  const h=harness('1m');h.context('A',1);const old=h.n('form').fire('submit');assert.equal(h.calls.length,1);
  h.context('B',2);h.context('A',3);assert.equal(h.calls[0].options.signal.aborted,true);
  const current=h.n('form').fire('submit');assert.equal(h.calls.length,2);
  h.calls[0].resolve(h.receipt(h.calls[0],'OLD_ACCOUNT_REPLY'));await old;
  assert.equal(contents(h.n('result')),'');assert.equal(h.n('fetch').disabled,true);
  h.calls[1].resolve(h.receipt(h.calls[1],'CURRENT_ACCOUNT_REPLY'));await current;
  assert.match(contents(h.n('result')),/CURRENT_ACCOUNT_REPLY/);assert.doesNotMatch(contents(h.n('result')),/OLD_ACCOUNT_REPLY/);
});
test('unknown identity cannot fetch, show old results or revive them after recovery',async()=>{
  const h=harness();h.panel.updateSources([source],true);await h.n('form').fire('submit');assert.equal(h.calls.length,0);
  h.context('A',1);let p=h.n('form').fire('submit');h.calls[0].resolve(h.receipt(h.calls[0]));await p;assert.notEqual(contents(h.n('result')),'');
  p=h.n('form').fire('submit');h.panel.setAccountContext({accountId:null,generation:1});h.panel.updateSources([source],true);
  assert.equal(contents(h.n('result')),'');assert.equal(h.n('fetch').disabled,true);assert.match(h.n('status').textContent,/身份未确认/);
  await h.n('form').fire('submit');assert.equal(h.calls.length,2);
  h.context('A',1);h.calls[1].reject({code:'OLD_ACCOUNT_FAILURE'});await p;
  assert.doesNotMatch(h.n('status').textContent,/OLD_ACCOUNT_FAILURE/);assert.equal(contents(h.n('result')),'');
});
test('same confirmed-account refresh retains active request and completed receipt without provider calls',async()=>{
  const h=harness();h.context('A',1);const p=h.n('form').fire('submit');const busy=h.n('status').textContent;
  h.context('A',1);assert.equal(h.calls[0].options.signal.aborted,false);assert.equal(h.n('status').textContent,busy);
  h.calls[0].resolve(h.receipt(h.calls[0]));await p;const result=contents(h.n('result')),status=h.n('status').textContent;
  h.context('A',1);assert.equal(contents(h.n('result')),result);assert.equal(h.n('status').textContent,status);assert.equal(h.calls.length,1);
});
test('unreadable catalog and changed saved protocol invalidate old requests even in same account',async()=>{
  const h=harness();h.context('A',1);const first=h.n('form').fire('submit');
  h.panel.updateSources([source],false);assert.equal(h.calls[0].options.signal.aborted,true);
  h.calls[0].resolve(h.receipt(h.calls[0]));await first;assert.equal(contents(h.n('result')),'');
  h.context('A',1);const second=h.n('form').fire('submit');
  h.panel.updateSources([{...source,history_protocol:'HITHINK_HTTP'}],true);assert.equal(h.calls[1].options.signal.aborted,true);
  h.calls[1].resolve(h.receipt(h.calls[1]));await second;assert.equal(contents(h.n('result')),'');
});
test('same-day minute constraint is visible before disabled submit and clears after correction',async()=>{
  const h=harness('1m');h.context('A',1);h.n('end').value='2026-10-31';await h.n('interval').fire('change');
  assert.equal(h.n('fetch').disabled,true);assert.match(h.n('status').textContent,/同一天.*CONFIGURED_MINUTE_SAME_DAY_REQUIRED/);
  h.n('end').value='2026-10-30';await h.n('end').fire('input');assert.equal(h.n('fetch').disabled,false);assert.doesNotMatch(h.n('status').textContent,/SAME_DAY_REQUIRED/);assert.equal(h.calls.length,0);
});
test('actual Settings account synchronization clears history immediately while read failure preserves source draft',async()=>{
  const h=harness('1m');const file=fs.readFileSync('src/aq_next/static/js/pages/settings.js','utf8');
  const identity=file.slice(file.indexOf('function settingsAccountIdentity('),file.indexOf('\nfunction invalidateModelChecks('));
  const sync=file.slice(file.indexOf('function syncConfiguredHistoryAccount('),file.indexOf('\nfunction validHistoryFallbacks('));
  const fields=new Map();const field=id=>{if(!fields.has(id))fields.set(id,new Element());return fields.get(id);};
  const ctx={configuredHistoryPanel:h.panel,$:field,dataSourceContext:null,dataSourceContextGeneration:0,dataSourceSaveRequest:0,dataSourceReadback:null,dataSourceTestRequest:0,dataSourceTestController:null,dataSourceSaveInFlight:false,dataSourceDraftDirty:false,dataSourceDraftSource:null,dataSourceSelectedId:'',dataSourceRecords:[],dataSourceCatalogReady:false,dataSourceProbeResults:new Map(),dataSourceCredentialControls:[],dataSourceEditableControls:[],historyFallbackControls:[],historyFallbackButtons:[]};
  vm.createContext(ctx);vm.runInContext(identity+sync,ctx);
  const a={account_setup:{account:{account_id:'A'}}},b={account_setup:{account:{account_id:'B'}}};
  ctx.syncDataSourceContext(a);h.panel.updateSources([source],true);h.n('interval').value='1m';
  const p=h.n('form').fire('submit');ctx.dataSourceDraftDirty=true;ctx.dataSourceDraftSource={display_name:'unsaved label'};
  const generation=ctx.dataSourceContextGeneration;ctx.syncDataSourceContext(null);
  assert.equal(ctx.dataSourceDraftDirty,true);assert.equal(ctx.dataSourceDraftSource.display_name,'unsaved label');assert.equal(ctx.dataSourceContextGeneration,generation);assert.equal(h.calls[0].options.signal.aborted,true);
  ctx.syncDataSourceContext(a);h.panel.updateSources([source],true);ctx.syncDataSourceContext(b);
  assert.equal(h.n('fetch').disabled,true);assert.equal(contents(h.n('result')),'');assert.equal(ctx.dataSourceDraftDirty,false);
  h.panel.updateSources([source],true);ctx.syncDataSourceContext(a);h.panel.updateSources([source],true);
  h.calls[0].resolve(h.receipt(h.calls[0],'LATE_SETTINGS_A'));await p;assert.equal(contents(h.n('result')),'');
  ctx.syncDataSourceContext({account_setup:{account:{account_id:'A'}},runtime:{ledger:{account_id:'B'}}});h.panel.updateSources([source],true);
  assert.equal(h.n('fetch').disabled,true);await h.n('form').fire('submit');assert.equal(h.calls.length,1);
});
