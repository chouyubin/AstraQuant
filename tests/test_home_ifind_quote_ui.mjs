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
const configured={provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}};
const makeState=(account='quote-A')=>({stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
 runtime:{ledger_capability:true,ledger:{account_id:account,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},account_setup:{status:'INITIALIZED',account:{account_id:account,initial_cash:'1000.00'}},account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:['600000.SH']}},strategy_workspace:{messages:[]},data_sources:[configured]});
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
const dto=(symbol='600000.SH',overrides={})=>({provider_id:'IFIND',operation:'quote',symbol,quote:{open:10,high:11,low:9,latest:10.5},source:{provider_id:'IFIND',provider_contract_id:'ifind_realtime_quote',upstream:'THS_QUANTAPI_REAL_TIME_QUOTATION',endpoint:'/real_time_quotation',symbol,status:'OK',provider_time:'2026-01-01T09:30:00+08:00',retrieved_at:'2026-10-31T10:00:00+08:00',freshness_status:'UNVERIFIED'},missing:[],error_code:null,paper_data_eligible:false,model_input_authorized:false,execution_authority:false,cache_status:'NOT_STORED',...overrides});

test('default symbols only use explicit reversible Shanghai/Shenzhen mapping and no request on render/mount',async()=>{
 home.__resetHomeRuntimeForTest();assert.match(home.renderHomeIfindQuote(getState(),'CN.SH.600000'),/value="600000.SH"/);
 home.__resetHomeRuntimeForTest();assert.match(home.renderHomeIfindQuote(getState(),'CN.SZ.000001'),/value="000001.SZ"/);
 home.__resetHomeRuntimeForTest();assert.match(home.renderHomeIfindQuote(getState(),'CN.BJ.430047'),/value=""/);
 home.__resetHomeRuntimeForTest();assert.match(home.renderHomeIfindQuote(getState(),'600000'),/value=""/);
 await mount();assert.equal(calls.length,0);assert.equal(root.count('submit'),1);
});
test('manual quote uses exact original endpoint payload and never mutates ledger/valuation or starts polling',async()=>{
 await enter('600000.SH');const ledger=JSON.stringify(state.runtime.ledger);const p=root.fire('submit',{target:form});await settle();assert.equal(calls.length,1);
 assert.deepEqual(calls[0].body,{provider_id:'IFIND',operation:'quote',symbol:'600000.SH'});
 await root.fire('submit',{target:form});assert.equal(calls.length,1);
 calls[0].resolve(dto());await p;
 assert.match(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/本机获取记录时间/);assert.match(host.outerHTML,/距本机时钟约.*仅参考/);
 assert.match(host.outerHTML,/不能据此确认实时性/);assert.equal(JSON.stringify(state.runtime.ledger),ledger);
 await mount();await mount();assert.equal(calls.length,1);assert.equal(root.count('submit'),1);
});
test('account A-B-A immediately clears old quote and late replies do not release current busy state',async()=>{
 const old=root.fire('submit',{target:form});await settle();const oldCall=calls.at(-1);
 state=makeState('quote-B');await refresh();assert.doesNotMatch(host.outerHTML,/10\.5/);assert.equal(oldCall.signal.aborted,true);
 state=makeState('quote-A');await refresh();const next=root.fire('submit',{target:form});await settle();const nextCall=calls.at(-1);
 oldCall.resolve(dto('600000.SH',{quote:{open:99,high:99,low:99,latest:99}}));await old;
 assert.match(host.outerHTML,/正在读取/);assert.doesNotMatch(host.outerHTML,/>99</);
 nextCall.resolve(dto());await next;assert.match(host.outerHTML,/10\.5/);
});
test('missing provider time and absent price fields stay unknown; future time does not become fresh',async()=>{
 let p=root.fire('submit',{target:form});await settle();let body=dto();body.source.provider_time=null;body.source.status='PARTIAL';body.quote.latest=null;body.missing=[{field:'provider_time',code:'IFIND_QUOTE_TIME_MISSING'},{field:'latest',code:'IFIND_QUOTE_FIELD_MISSING'}];calls.at(-1).resolve(body);await p;
 assert.match(host.outerHTML,/提供方时间未提供，报价时效未知/);assert.match(host.outerHTML,/<dt>最新价<\/dt><dd>未返回/);assert.match(host.outerHTML,/IFIND_QUOTE_FIELD_MISSING/);
 p=root.fire('submit',{target:form});await settle();body=dto();body.source.provider_time='2999-01-01T09:30:00+08:00';calls.at(-1).resolve(body);await p;assert.match(host.outerHTML,/晚于本机时钟，报价时效未知/);assert.doesNotMatch(host.outerHTML,/距本机时钟约/);
 p=root.fire('submit',{target:form});await settle();body=dto();body.source.provider_time='not-a-time';calls.at(-1).resolve(body);await p;assert.match(host.outerHTML,/无法解析或缺少时区，报价时效未知/);
});
test('permission rejection displays original safe code and response identity mismatch never shows old or wrong price',async()=>{
 let p=root.fire('submit',{target:form});await settle();assert.doesNotMatch(host.outerHTML,/10\.5/);calls.at(-1).resolve({error_code:'IFIND_PERMISSION_DENIED',detail:'private-marker'},403);await p;
 assert.match(host.outerHTML,/IFIND_PERMISSION_DENIED/);assert.doesNotMatch(host.outerHTML,/private-marker/);
 p=root.fire('submit',{target:form});await settle();calls.at(-1).resolve(dto('000001.SZ'));await p;assert.match(host.outerHTML,/无法确认/);assert.doesNotMatch(host.outerHTML,/10\.5/);
});
test('missing configuration, unknown identity and unsupported symbol do not submit or keep old prices',async()=>{
 state=makeState('quote-C');state.data_sources=[{...configured,credential_configured:{access_token:false}}];await refresh();await mount();const count=calls.length;
 assert.match(host.outerHTML,/未确认已保存 iFinD 凭据/);await root.fire('submit',{target:form});assert.equal(calls.length,count);
 state=makeState('quote-C');await refresh();await mount();await enter('430047.BJ');await root.fire('submit',{target:form});assert.equal(calls.length,count);assert.match(host.outerHTML,/不猜测市场/);
 await enter('');assert.match(host.outerHTML,/value=""/);
 state=makeState('quote-C');state.account_setup.account.account_id='conflicting';await refresh();assert.match(host.outerHTML,/当前账户身份未确认/);await root.fire('submit',{target:form});assert.equal(calls.length,count);
});
test('navigation aborts local request and removes handlers; return never automatically retries',async()=>{
 state=makeState('quote-D');await refresh();await mount();await enter('600000.SH');const p=root.fire('submit',{target:form});await settle();const call=calls.at(-1),count=calls.length;
 win.location.hash='#/ledger';await win.fire('hashchange');assert.equal(call.signal.aborted,true);assert.equal(root.count('submit'),0);
 call.resolve(dto());await p;win.location.hash='#/home';await mount();assert.equal(calls.length,count);assert.doesNotMatch(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/尚未请求报价/);
 home.stopHomeRuntimePolicies();assert.equal(root.count('submit'),0);
});
