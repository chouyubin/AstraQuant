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
let activeMarketPanel=null;
globalThis.document={activeElement:null,getElementById:()=>null,querySelector:selector=>selector==='[data-home-market-panel]'?activeMarketPanel:null,querySelectorAll:()=>[],addEventListener(){},removeEventListener(){}};
const configured={source_revision:'dsr_'+ '1'.repeat(32),source_revision_status:'TRACKED',provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}};
const makeState=(account='quote-A')=>({stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
 runtime:{ledger_capability:true,ledger:{account_id:account,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},account_setup:{status:'INITIALIZED',account:{account_id:account,initial_cash:'1000.00'}},account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:['600000.SH']}},strategy_workspace:{messages:[]},data_sources:[{...configured}]});
let state=makeState();const calls=[];const chartCalls=[];
globalThis.fetch=async(url,init={})=>{
 if(url==='/api/workbench')return{ok:true,status:200,json:async()=>state};
 if(url==='/api/workbench/configured_history_fetch')return await new Promise(resolve=>calls.push({body:JSON.parse(init.body),signal:init.signal,resolve:(body,status=200)=>resolve({ok:status<400,status,json:async()=>body})}));
 if(typeof url==='string'&&url.startsWith('/api/market-data?'))return await new Promise(resolve=>chartCalls.push({url,signal:init.signal,resolve:(body,status=200)=>resolve({ok:status<400,status,json:async()=>body})}));
 throw Error('unexpected call '+url);
};
const {refresh,getState}=await import('../src/aq_next/static/js/terminal/store.js');
const home=await import('../src/aq_next/static/js/views/home.js');
const root=new Events();root.contains=()=>true;root.isConnected=true;
let paints=0;const resultBox={textContent:''},quoteBox={textContent:''};const host={_html:'',get outerHTML(){return this._html;},set outerHTML(value){paints++;this._html=value;},querySelector:selector=>selector==='[data-home-ifind-search-results]'?resultBox:selector==='[data-home-ifind-quote-result]'?quoteBox:null};
const input={id:'home-ifind-symbol',value:'600000.SH',matches:s=>s==='[data-home-ifind-symbol]',closest:s=>s==='[data-home-ifind-quote]'?host:null};
const form={matches:s=>s==='[data-home-ifind-form]',closest:s=>s==='[data-home-ifind-quote]'?host:null};
const queryInput={value:'',matches:s=>s==='[data-home-ifind-query]'};
const searchForm={matches:s=>s==='[data-home-ifind-search-form]'};
const selectedForm={matches:s=>s==='[data-home-ifind-selected-form]',getAttribute:key=>key==='data-home-ifind-selected-generation'?host.outerHTML.match(/data-home-ifind-selected-generation="(\d+)"/)?.[1]:key==='data-home-ifind-selected-symbol'?host.outerHTML.match(/data-home-ifind-selected-symbol="([^"]+)"/)?.[1]:null};
root.querySelector=s=>({'[data-home-ifind-quote]':host,'[data-home-ifind-symbol]':input,'[data-home-ifind-query]':queryInput}[s]||null);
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


const searchDto=(query,candidates=[{name:'浦发银行',symbol:'600000.SH'}])=>({provider_id:'IFIND',operation:'search_security',query,candidates,source:{provider_id:'IFIND',provider_contract_id:'ifind_security_search',upstream:'THS_QUANTAPI_GET_ENTITIES',endpoint:'/ds_service_basic/api/v1/get_entities',market:'A股',query,source_revision:revision(1),source_revision_status:'TRACKED',retrieved_at:'2026-10-31T10:00:00+08:00',status:candidates.length?'OK':'NO_MATCH',rights_status:'UNKNOWN'},error_code:null,paper_data_eligible:false,model_input_authorized:false,execution_authority:false,cache_status:'NOT_STORED'});
const selectedDto=(query,symbol='600000.SH',name='浦发银行')=>({...dto(symbol),security:{query,name,symbol,verification:'IFIND_GET_ENTITIES_RECHECKED'}});
async function enterQuery(query,event={}){queryInput.value=query;await root.fire('input',{target:queryInput,...event});}
async function search(query){await enterQuery(query);const work=root.fire('submit',{target:searchForm});await settle();return{work,call:calls.at(-1)};}
async function choose(index=0,generation=null){const selectedGeneration=generation??Number(host.outerHTML.match(/data-home-ifind-search-generation="(\d+)"/)?.[1]);const button={getAttribute:name=>name==='data-home-ifind-candidate'?String(index):String(selectedGeneration)};await root.fire('click',{target:{closest:selector=>selector==='[data-home-ifind-candidate]'?button:null}});}
async function quoteSelected(){const work=root.fire('submit',{target:selectedForm});await settle();return{work,call:calls.at(-1)};}
async function searched(query='浦发银行',candidates){const pending=await search(query);pending.call.resolve(searchDto(query,candidates));await pending.work;return pending;}

test('name search keeps query exact and requires explicit candidate choice plus a separate selected quote click',async()=>{
 await fresh('security-normal');const ledger=JSON.stringify(state.runtime.ledger),count=calls.length;await mount();assert.equal(calls.length,count);
 const query='浦发银行';const pending=await search(query);assert.deepEqual(pending.call.body,{provider_id:'IFIND',operation:'search_security',query,expected_source_revision:revision(1)});
 await root.fire('submit',{target:searchForm});assert.equal(calls.length,count+1);pending.call.resolve(searchDto(query));await pending.work;assert.match(host.outerHTML,/浦发银行/);assert.match(host.outerHTML,/返回 1 个候选/);assert.equal(calls.length,count+1);
 await root.fire('submit',{target:selectedForm});assert.equal(calls.length,count+1);await choose();assert.equal(calls.length,count+1);
 const quote=await quoteSelected();assert.deepEqual(quote.call.body,{provider_id:'IFIND',operation:'quote_by_security',symbol:'600000.SH',query,expected_source_revision:revision(1)});quote.call.resolve(selectedDto(query));await quote.work;
 assert.match(host.outerHTML,/10\.5/);assert.equal(JSON.stringify(state.runtime.ledger),ledger);assert.match(host.outerHTML,/本机获取记录时间/);
});

test('BJ is accepted only from a returned selected candidate, never from direct manual code entry',async()=>{
 await fresh('security-bj');await searched('北证候选',[{name:'提供方候选',symbol:'920001.BJ'}]);await choose();const quote=await quoteSelected();assert.equal(quote.call.body.operation,'quote_by_security');assert.equal(quote.call.body.symbol,'920001.BJ');quote.call.resolve(selectedDto('北证候选','920001.BJ','提供方候选'));await quote.work;assert.match(host.outerHTML,/10\.5/);
 await enter('920001.BJ');const count=calls.length;await root.fire('submit',{target:form});assert.equal(calls.length,count);assert.match(host.outerHTML,/\.SH 或 \.SZ/);
 await enter('600000.SH');const direct=await begin();assert.equal(direct.call.body.operation,'quote');assert.equal(Object.hasOwn(direct.call.body,'query'),false);direct.call.resolve(dto());await direct.work;
});

test('search input changes discard stale results without releasing a newer request or accepting old candidate controls',async()=>{
 await fresh('security-query-race');const older=await search('甲');await enterQuery('乙');assert.equal(older.call.signal.aborted,true);const work=root.fire('submit',{target:searchForm});await settle();const newer=calls.at(-1);
 older.call.resolve(searchDto('甲',[{name:'旧候选不可见',symbol:'600000.SH'}]));await older.work;assert.doesNotMatch(host.outerHTML,/旧候选不可见/);assert.match(host.outerHTML,/正在搜索/);newer.resolve(searchDto('乙',[{name:'新候选',symbol:'000001.SZ'}]));await work;
 const oldGeneration=Number(host.outerHTML.match(/data-home-ifind-search-generation="(\d+)"/)[1]);await searched('丙');await choose(0,oldGeneration);assert.doesNotMatch(host.outerHTML,/data-home-ifind-selected-form/);
});

test('account and public revision A-B-A discard pending candidates and selected quote replies',async()=>{
 await fresh('security-account-race');const older=await search('浦发银行');state=makeState('other-account');await refresh();state=makeState('security-account-race');await refresh();older.call.resolve(searchDto('浦发银行',[{name:'旧账户私有候选',symbol:'600000.SH'}]));await older.work;assert.equal(older.call.signal.aborted,true);assert.doesNotMatch(host.outerHTML,/旧账户私有候选/);
 await searched();await choose();const quote=await quoteSelected();changeRevision(2);await refresh();assert.equal(quote.call.signal.aborted,true);assert.doesNotMatch(host.outerHTML,/data-home-ifind-candidate/);changeRevision(1);await refresh();quote.call.resolve(selectedDto('浦发银行'));await quote.work;assert.doesNotMatch(host.outerHTML,/10\.5/);
});

test('invalid search identity, candidate format, limits or tracked revision never become selectable results',async()=>{
 await fresh('security-invalid');
 for(const alter of [body=>body.query='other',body=>body.source.source_revision=revision(2),body=>body.candidates[0].symbol='CN.BJ.920001',body=>body.candidates=Array.from({length:21},()=>({name:'too many',symbol:'600000.SH'})),body=>body.execution_authority=true]){
  const pending=await search('浦发银行');const body=searchDto('浦发银行');alter(body);pending.call.resolve(body);await pending.work;assert.doesNotMatch(host.outerHTML,/data-home-ifind-candidate=/);
 }
 const pending=await search('浦发银行');pending.call.resolve({error_code:'IFIND_GET_ENTITIES_PERMISSION_DENIED'},403);await pending.work;assert.match(host.outerHTML,/IFIND_GET_ENTITIES_PERMISSION_DENIED/);assert.match(host.outerHTML,/检查接口权限/);
});

test('empty and unavailable search are explicit and candidate quote must prove the selected query and symbol',async()=>{
 await fresh('security-empty');const empty=await search('没有此名');empty.call.resolve(searchDto('没有此名',[]));await empty.work;assert.match(host.outerHTML,/未找到匹配证券/);assert.doesNotMatch(host.outerHTML,/data-home-ifind-selected-form/);
 const unavailable=await search('没有权限');const body=searchDto('没有权限',[]);body.source.status='UNAVAILABLE';body.error_code='IFIND_SEARCH_UNAVAILABLE';unavailable.call.resolve(body);await unavailable.work;assert.match(host.outerHTML,/IFIND_SEARCH_UNAVAILABLE/);
 await searched();await choose();const quote=await quoteSelected();quote.call.resolve(selectedDto('other-query'));await quote.work;assert.match(host.outerHTML,/所选证券未取得可核对的复查报价/);assert.doesNotMatch(host.outerHTML,/10\.5/);
});

test('untracked configuration remains a manual unverified observation and search during quote invalidates the old quote',async()=>{
 await fresh('security-untracked');changeRevision(null,'EXTERNAL_ENV_UNTRACKED');await refresh();const pending=await search('浦发银行');assert.equal(Object.hasOwn(pending.call.body,'expected_source_revision'),false);const body=searchDto('浦发银行');body.source.source_revision=null;body.source.source_revision_status='EXTERNAL_ENV_UNTRACKED';pending.call.resolve(body);await pending.work;assert.match(host.outerHTML,/搜索来源配置变更无法核验/);await choose();const quote=await quoteSelected();assert.equal(Object.hasOwn(quote.call.body,'expected_source_revision'),false);
 const newer=await search('新名称');assert.equal(quote.call.signal.aborted,true);const price=selectedDto('浦发银行');price.source.source_revision=null;price.source.source_revision_status='EXTERNAL_ENV_UNTRACKED';quote.call.resolve(price);await quote.work;assert.doesNotMatch(host.outerHTML,/10\.5/);assert.match(host.outerHTML,/正在搜索/);const next=searchDto('新名称');next.source.source_revision=null;next.source.source_revision_status='EXTERNAL_ENV_UNTRACKED';newer.call.resolve(next);await newer.work;
});

test('selected control is generation-bound and raw query validation never silently trims or sends URLs',async()=>{
 await fresh('security-controls');await searched();await choose();const generation=selectedForm.getAttribute('data-home-ifind-selected-generation');await searched('其他');await choose();const count=calls.length;
 await root.fire('submit',{target:{matches:s=>s==='[data-home-ifind-selected-form]',getAttribute:key=>key==='data-home-ifind-selected-generation'?generation:'600000.SH'}});assert.equal(calls.length,count);
 await choose(999);for(const query of ['https://example.com','x'.repeat(31),'\u0001',' 浦发银行 ']){await enterQuery(query);await root.fire('submit',{target:searchForm});assert.equal(calls.length,count);}
});

test('Chinese composition preserves the live input while clearing results, and navigation removes all search listeners',async()=>{
 await fresh('security-ime');await searched();const before=paints,count=calls.length;await enterQuery('银',{isComposing:true});assert.equal(paints,before);assert.match(resultBox.textContent,/旧候选已清除/);assert.match(quoteBox.textContent,/旧报价已清除/);
 queryInput.value='银行';await root.fire('compositionend',{target:queryInput});assert.ok(paints>before);assert.equal(calls.length,count);
 const pending=await search('银行');home.stopHomeRuntimePolicies();assert.equal(pending.call.signal.aborted,true);assert.equal(root.count('submit'),0);assert.equal(root.count('input'),0);assert.equal(root.count('click'),0);assert.equal(root.count('compositionend'),0);pending.call.resolve(searchDto('银行'));await pending.work;
});


function makeMarketPanel() {
  const nodes={status:{textContent:''},evidence:{textContent:''},body:{textContent:''}};
  return {isConnected:true, html:'', nodes, attributes:{}, setAttribute(key,value){this.attributes[key]=value;},
    querySelector(selector){return ({'[data-market-source-status]':nodes.status,'[data-market-evidence]':nodes.evidence,'[data-market-body]':nodes.body})[selector]||null;},
    set outerHTML(value){this.html=value;}, get outerHTML(){return this.html;}};
}
function selectedMinuteDto(query='北证候选',symbol='920001.BJ',name='提供方候选') {
 const time='2026-10-31T10:30:00+08:00';
 return {symbol,instrument_id:'CN.BJ.920001',interval:'1m',
   security:{query,name,symbol,verification:'IFIND_GET_ENTITIES_RECHECKED'},
   bars:[{time,open:'10',high:'11',low:'9',close:'10.5',volume:null,amount:null}],
   quote:{last:'10.5',as_of:time,price_basis:'BAR_CLOSE',previous_close:null,change:null,change_pct:null},missing:[],
   data:{provider:'IFIND',provider_id:'IFIND',source_key:'IFIND',source_revision:revision(1),source_revision_status:'TRACKED',
     origin:'OBSERVED_PROVIDER_UNVERIFIED',display_only:true,execution_evidence:false,model_input_authorized:false,
     execution_authority:false,paper_data_eligible:false,price_completeness:'UNATTESTED'}};
}
async function startSelectedChart(){
 activeMarketPanel=makeMarketPanel();
 const chart={disabled:false,getAttribute:key=>key==='data-home-ifind-selected-generation'?selectedForm.getAttribute(key):key==='data-home-ifind-selected-symbol'?selectedForm.getAttribute(key):null,
   closest:selector=>selector==='[data-home-market-panel]'?activeMarketPanel:null};
 await root.fire('click',{target:{closest:selector=>selector==='[data-home-ifind-selected-chart]'?chart:null}});
 await settle();return chartCalls.at(-1);
}

test('selected BJ minute chart sends the original name and accepts only rechecked provider identity',async()=>{
 await fresh('security-minute');await searched('北证候选',[{name:'提供方候选',symbol:'920001.BJ'}]);await choose();
 const before=chartCalls.length;const call=await startSelectedChart();assert.equal(chartCalls.length,before+1);
 const parsed=new URL(call.url,'http://localhost');assert.equal(parsed.searchParams.get('symbol'),'920001.BJ');
 assert.equal(parsed.searchParams.get('interval'),'1m');assert.equal(parsed.searchParams.get('provider_id'),'IFIND');
 assert.equal(parsed.searchParams.get('security_query'),'北证候选');assert.equal(parsed.searchParams.get('expected_source_revision'),revision(1));
 call.resolve(selectedMinuteDto());await settle();assert.match(activeMarketPanel.html,/920001\.BJ/);assert.match(activeMarketPanel.html,/同花顺 iFinD/);
});

test('selected BJ minute chart discards stale query and rejects an old candidate click',async()=>{
 await fresh('security-minute-stale');await searched('北证候选',[{name:'提供方候选',symbol:'920001.BJ'}]);await choose();
 const call=await startSelectedChart();const panel=activeMarketPanel;await enterQuery('新查询');assert.equal(call.signal.aborted,true);
 assert.equal(panel.attributes['aria-busy'],'false');assert.match(panel.nodes.status.textContent,/证券选择已变化/);assert.match(panel.nodes.body.textContent,/原证券图表已隐藏/);
 call.resolve(selectedMinuteDto());await settle();assert.doesNotMatch(panel.html,/920001\.BJ/);
 const count=chartCalls.length;await startSelectedChart();assert.equal(chartCalls.length,count);
});

test('selected BJ minute chart refuses a mismatched recheck identity',async()=>{
 await fresh('security-minute-mismatch');await searched('北证候选',[{name:'提供方候选',symbol:'920001.BJ'}]);await choose();
 const call=await startSelectedChart();call.resolve(selectedMinuteDto('其他名称'));await settle();
 assert.match(activeMarketPanel.html,/与请求不一致/);assert.doesNotMatch(activeMarketPanel.html,/10\.5/);
});
