import test from 'node:test';
import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
globalThis.window={location:{hash:'#/home'},__AQN_TOKEN:'',addEventListener(){},removeEventListener(){}};
globalThis.crypto??=webcrypto;
const listeners={};let activePanel=null;
globalThis.document={getElementById:()=>null,querySelector:selector=>selector==='[data-home-market-panel]'?activePanel:null,querySelectorAll:()=>[],addEventListener(type,fn){(listeners[type]??=[]).push(fn);},removeEventListener(){}};
globalThis.localStorage={getItem:()=>null,setItem(){},removeItem(){}};
const makeState=id=>({stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
 runtime:{ledger_capability:true,ledger:{account_id:id,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},account_setup:{status:'INITIALIZED',account:{account_id:id,initial_cash:'1000.00'}},account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:['600000.SH','000001.SZ']}},strategy_workspace:{messages:[]},data_sources:[{provider_id:'IFIND',source_revision:'dsr_'+ '1'.repeat(32),source_revision_status:'TRACKED'}],research_team:{status:'NO_TEAM_RUN_YET'}});
let state=makeState('chart-A');const calls=[];let respond;
const json=(body,status=200)=>({ok:status<400,status,json:async()=>body});
globalThis.fetch=async(url,init={})=>{
 if(url==='/api/workbench')return json(state);
 if(String(url).startsWith('/api/market-data')){const call={url:new URL(url,'http://local'),signal:init.signal};calls.push(call);return respond(call);}
 throw Error('unexpected endpoint '+url);
};
const home=await import('../src/aq_next/static/js/views/home.js');
const {refresh}=await import('../src/aq_next/static/js/terminal/store.js');
const bar=(time,extra={})=>({time,open:'10',high:'11',low:'9',close:'10.5',volume:null,amount:null,...extra});
function payload(call,overrides={}){
 const symbol=call.url.searchParams.get('symbol'),interval=call.url.searchParams.get('interval');
 const time=interval==='1m'?'2026-10-31T10:00:00+08:00':'2026-10-30';
 return {symbol,interval,instrument_id:`CN.${symbol.slice(-2)}.${symbol.slice(0,6)}`,bars:[bar(time)],quote:{last:'10.5',price_basis:'BAR_CLOSE',previous_close:null,change:null,change_pct:null,as_of:time,volume:null},source:{provider_id:'IFIND'},missing:[{field:'volume',code:'IFIND_VOLUME_UNIT_UNVERIFIED'}],data:{source_revision:call.url.searchParams.get('expected_source_revision'),source_revision_status:'TRACKED',provider_id:'IFIND',provider:'IFIND',source_key:'IFIND',origin:'OBSERVED_PROVIDER_UNVERIFIED',display_only:true,execution_evidence:false,model_input_authorized:false,execution_authority:false,paper_data_eligible:false,volume_status:'UNVERIFIED',amount_status:'UNVERIFIED',rights_status:'UNKNOWN',retrieved_at:'2026-10-31T10:02:00+08:00',fresh_at:'2026-10-31T10:02:00+08:00',source_available_at:null},...overrides};
}
async function selection(provider='IFIND',interval='1d'){await refresh();home.selectHomeSymbol('600000.SH');home.selectHomeMarketProvider(provider);home.selectHomeInterval(interval);}
respond=call=>json(payload(call));await selection();


const revision=n=>'dsr_'+String(n).repeat(32);
function setRevision(value,status='TRACKED'){state.data_sources[0].source_revision=value;state.data_sources[0].source_revision_status=status;}
function mountPanel(){
 const parts=Object.fromEntries(['[data-market-body]','[data-market-evidence]','[data-market-source-status]'].map(key=>[key,{textContent:'old chart'}]));
 activePanel={outerHTML:'',querySelector:key=>parts[key]||null,setAttribute(){},parts};
 return activePanel;
}
async function manual(){
 const button={disabled:false,isConnected:false,closest:selector=>selector==='[data-home-market-panel]'?activePanel:null};
 const event={target:{closest:selector=>selector==='[data-market-fetch-once]'?button:null}};
 await Promise.all((listeners.click||[]).map(fn=>fn(event)));
}

test('tracked revision is in exact request and mismatched or absent response revision is refused',async()=>{
 state=makeState('revision-A');await selection();respond=call=>json(payload(call));
 const html=await home.renderHome(state);assert.match(html,/data-chart-bars=/);
 assert.equal(calls.at(-1).url.searchParams.get('expected_source_revision'),revision(1));
 for(const wrong of [revision(2),null]){
  respond=call=>{const p=payload(call);p.data.source_revision=wrong;return json(p);};
  const result=await home.renderHome(state);assert.match(result,/未证明使用本次 iFinD 配置版本/);assert.doesNotMatch(result,/data-chart-bars=/);
 }
 respond=()=>json({error_code:'IFIND_SOURCE_REVISION_CHANGED'},409);
 assert.doesNotMatch(await home.renderHome(state),/data-chart-bars=/);
});

test('source revision rotation immediately clears old DOM and invalidates A-B-A pending replies',async()=>{
 state=makeState('revision-rotate');await selection();const panel=mountPanel();const pending=[];
 respond=call=>new Promise(resolve=>pending.push({call,resolve}));
 const first=home.renderHome(state),duplicate=home.renderHome(state);assert.equal(pending.length,1);
 setRevision(revision(2));await refresh();assert.equal(pending[0].call.signal.aborted,true);
 assert.match(panel.parts['[data-market-body]'].textContent,/旧图表已清除/);
 setRevision(revision(1));await refresh();const current=home.renderHome(state);assert.equal(pending.length,2);
 pending[1].resolve(json(payload(pending[1].call)));assert.match(await current,/data-chart-bars=/);
 pending[0].resolve(json(payload(pending[0].call)));assert.equal(await first,'');assert.equal(await duplicate,'');
});

test('unknown legacy/env/missing revision does not auto-request and explicit one-off observation is labeled',async()=>{
 state=makeState('revision-legacy');await selection();
 for(const status of ['LEGACY_UNTRACKED','EXTERNAL_ENV_UNTRACKED','UNSAVED','STORAGE_INVALID',undefined]){
  setRevision(null,status);if(status===undefined)delete state.data_sources[0].source_revision_status;await refresh();
  const count=calls.length;const html=await home.renderHome(state);
  assert.equal(calls.length,count);assert.match(html,/来源配置变更无法核验/);assert.match(html,/data-market-fetch-once/);
 }
 mountPanel();respond=call=>{const p=payload(call);delete p.data.source_revision;delete p.data.source_revision_status;return json(p);};
 await manual();assert.equal(calls.at(-1).url.searchParams.has('expected_source_revision'),false);
 assert.match(activePanel.outerHTML,/data-chart-bars=/);assert.match(activePanel.outerHTML,/本次为手动只读观察/);
 const count=calls.length;assert.doesNotMatch(await home.renderHome(state),/data-chart-bars=/);assert.equal(calls.length,count);
 respond=()=>json({error_code:'IFIND_HISTORY_NOT_AVAILABLE'},503);await manual();assert.doesNotMatch(activePanel.outerHTML,/data-chart-bars=/);
});

test('automatic refresh never duplicates or cancels an untracked manual request, which is discarded on revision change',async()=>{
 state=makeState('revision-manual');await selection();setRevision(null,'LEGACY_UNTRACKED');await refresh();mountPanel();
 const pending=[];respond=call=>new Promise(resolve=>pending.push({call,resolve}));
 const first=manual();await home.renderHome(state);await manual();assert.equal(pending.length,1);assert.equal(pending[0].call.signal.aborted,false);
 pending[0].resolve(json(payload(pending[0].call)));await first;assert.match(activePanel.outerHTML,/本次为手动只读观察/);
 const old=manual();setRevision(revision(2));await refresh();assert.equal(pending[1].call.signal.aborted,true);
 activePanel.outerHTML='cleared by account refresh';pending[1].resolve(json(payload(pending[1].call)));await old;assert.equal(activePanel.outerHTML,'cleared by account refresh');
});

test('identity loss clears rendered market evidence immediately and cannot issue a new IFIND request',async()=>{
 state=makeState('revision-identity');await selection();const panel=mountPanel();
 const pending=[];respond=call=>new Promise(resolve=>pending.push({call,resolve}));const old=home.renderHome(state);
 state={};await refresh();assert.equal(pending[0].call.signal.aborted,true);assert.match(panel.parts['[data-market-evidence]'].textContent,/账户身份未确认/);
 pending[0].resolve(json(payload(pending[0].call)));assert.equal(await old,'');
 home.selectHomeMarketProvider('IFIND');home.selectHomeSymbol('600000.SH');const count=calls.length;await home.renderHome(state);assert.equal(calls.length,count);
});
