import test from 'node:test';
import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
class Events {
  listeners=new Map();
  addEventListener(type,fn){const list=this.listeners.get(type)||[];list.push(fn);this.listeners.set(type,list);}
  removeEventListener(type,fn){this.listeners.set(type,(this.listeners.get(type)||[]).filter(x=>x!==fn));}
  async fire(type,event={}){for(const fn of [...(this.listeners.get(type)||[])])await fn({preventDefault(){},...event});}
  count(type){return(this.listeners.get(type)||[]).length;}
}
const win=new Events();win.location={hash:'#/home'};win.__AQN_TOKEN='';globalThis.window=win;
globalThis.crypto??=webcrypto;
globalThis.localStorage={getItem:()=>null,setItem(){},removeItem(){}};
globalThis.sessionStorage={getItem:()=>null,setItem(){},removeItem(){}};
globalThis.document={activeElement:null,getElementById:()=>null,querySelector:()=>null,querySelectorAll:()=>[],addEventListener(){},removeEventListener(){}};
const configured={source_revision:'dsr_'+ '1'.repeat(32),source_revision_status:'TRACKED',provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}};
const makeState=(account='quote-A')=>({stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
 runtime:{ledger_capability:true,ledger:{account_id:account,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},account_setup:{status:'INITIALIZED',account:{account_id:account,initial_cash:'1000.00'}},account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:['600000.SH']}},strategy_workspace:{messages:[]},data_sources:[{...configured}]});
let state=makeState();const calls=[];
globalThis.fetch=async(url,init={})=>{
 if(url==='/api/workbench')return{ok:true,status:200,json:async()=>state};
 if(url==='/api/workbench/configured_history_fetch')return await new Promise(resolve=>calls.push({body:JSON.parse(init.body),signal:init.signal,resolve:(body,status=200)=>resolve({ok:status<400,status,json:async()=>body})}));
 throw Error('unexpected call '+url);
};
const {refresh,getState}=await import('../src/aq_next/static/js/terminal/store.js');
const home=await import('../src/aq_next/static/js/views/home.js');
const root=new Events();root.contains=()=>true;root.isConnected=true;
const host={outerHTML:''};
const input={id:'home-ifind-symbol',value:'600000.SH',matches:s=>s==='[data-home-ifind-symbol]',closest:s=>s==='[data-home-ifind-quote]'?host:null};
const form={matches:s=>s==='[data-home-ifind-form]',closest:s=>s==='[data-home-ifind-quote]'?host:null};
root.querySelector=s=>({'[data-home-ifind-quote]':host,'[data-home-ifind-symbol]':input}[s]||null);
root.querySelectorAll=()=>[];
async function mount(){host.outerHTML=home.renderHomeIfindQuote(getState(),'600000.SH');await home.initHomeRuntimePolicies({root,document});}
async function settle(){for(let i=0;i<6;i++)await new Promise(setImmediate);}
async function enter(symbol){input.value=symbol;await root.fire('input',{target:input});}
await refresh();
const dto=(symbol='600000.SH',overrides={})=>({provider_id:'IFIND',operation:'quote',symbol,quote:{open:10,high:11,low:9,latest:10.5},source:{source_revision:'dsr_'+ '1'.repeat(32),source_revision_status:'TRACKED',provider_id:'IFIND',provider_contract_id:'ifind_realtime_quote',upstream:'THS_QUANTAPI_REAL_TIME_QUOTATION',endpoint:'/real_time_quotation',symbol,status:'OK',provider_time:'2026-01-01T09:30:00+08:00',retrieved_at:'2026-10-31T10:00:00+08:00',freshness_status:'UNVERIFIED'},missing:[],error_code:null,paper_data_eligible:false,model_input_authorized:false,execution_authority:false,cache_status:'NOT_STORED',...overrides});


const revision=n=>'dsr_'+String(n).repeat(32);
function changeRevision(n,status='TRACKED') { state.data_sources[0].source_revision=n===null?null:revision(n);state.data_sources[0].source_revision_status=status; }
async function fresh(account='quote-revision') {state=makeState(account);await refresh();await mount();await enter('600000.SH');}
async function begin() { const work=root.fire('submit',{target:form});await settle();return {work,call:calls.at(-1)}; }

test('manual tracked quote sends expected revision and only accepts matching source receipt',async()=>{
 await fresh();const ledger=JSON.stringify(state.runtime.ledger);const {work,call}=await begin();
 assert.deepEqual(call.body,{provider_id:'IFIND',operation:'quote',symbol:'600000.SH',expected_source_revision:revision(1)});
 call.resolve(dto());await work;assert.match(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/本次请求的来源配置版本一致/);
 assert.equal(JSON.stringify(state.runtime.ledger),ledger);const count=calls.length;await refresh();await mount();assert.equal(calls.length,count);
});

test('same-account rotation clears accepted prices immediately while preserving the observed symbol',async()=>{
 await enter('000001.SZ');const {work,call}=await begin();call.resolve(dto('000001.SZ'));await work;assert.match(host.outerHTML,/10\.5/);
 changeRevision(2);await refresh();assert.doesNotMatch(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/旧报价已清除/);assert.match(host.outerHTML,/value="000001.SZ"/);
});

test('revision A-B-A discards a late quote without releasing the newer request busy state',async()=>{
 await fresh('quote-revision-race');const old=await begin();changeRevision(2);await refresh();assert.equal(old.call.signal.aborted,true);
 changeRevision(1);await refresh();const newer=await begin();old.call.resolve(dto('600000.SH',{quote:{open:999,high:999,low:999,latest:999}}));await old.work;
 assert.match(host.outerHTML,/正在读取/);assert.doesNotMatch(host.outerHTML,/>999</);newer.call.resolve(dto());await newer.work;assert.match(host.outerHTML,/10\.5/);
});

test('missing or conflicting tracked response revision and server revision errors never fall back to old prices',async()=>{
 await fresh('quote-revision-mismatch');
 for(const metadata of [{source_revision:revision(2),source_revision_status:'TRACKED'},{source_revision:null,source_revision_status:'LEGACY_UNTRACKED'},{}]){
  const {work,call}=await begin();const body=dto();delete body.source.source_revision;delete body.source.source_revision_status;Object.assign(body.source,metadata);call.resolve(body);await work;
  assert.match(host.outerHTML,/未证明使用本次来源配置版本/);assert.doesNotMatch(host.outerHTML,/10\.5/);
 }
 const ok=await begin();ok.call.resolve(dto());await ok.work;
 const failed=await begin();failed.call.resolve({error_code:'IFIND_SOURCE_REVISION_CHANGED'},409);await failed.work;
 assert.match(host.outerHTML,/IFIND_SOURCE_REVISION_CHANGED/);assert.doesNotMatch(host.outerHTML,/10\.5/);
});

test('legacy and external-env quotes remain explicit manual observations with configuration-unverified warning',async()=>{
 await fresh('quote-revision-untracked');
 for(const status of ['LEGACY_UNTRACKED','EXTERNAL_ENV_UNTRACKED',undefined]){
  changeRevision(null,status);if(status===undefined)delete state.data_sources[0].source_revision_status;await refresh();const count=calls.length;await mount();assert.equal(calls.length,count);
  assert.match(host.outerHTML,/来源配置变更无法核验/);const {work,call}=await begin();assert.equal(Object.hasOwn(call.body,'expected_source_revision'),false);
  const body=dto();delete body.source.source_revision;delete body.source.source_revision_status;call.resolve(body);await work;
  assert.match(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/不能认定报价来自当前配置/);assert.doesNotMatch(host.outerHTML,/本次请求的来源配置版本一致/);
 }
 const pending=await begin();changeRevision(2);await refresh();assert.equal(pending.call.signal.aborted,true);pending.call.resolve(dto());await pending.work;assert.doesNotMatch(host.outerHTML,/10\.5/);
 state={};await refresh();assert.match(host.outerHTML,/账户身份未确认/);const count=calls.length;await root.fire('submit',{target:form});assert.equal(calls.length,count);
 home.stopHomeRuntimePolicies();
});
