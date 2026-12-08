import assert from 'node:assert/strict';
import {test} from 'node:test';
import {bindConfiguredHistory} from '../src/aq_next/static/js/configured-history.js';
const rev='dsr_'+'a'.repeat(32);
const config=(revision=rev)=>({provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:revision,source_revision_status:'TRACKED'});
function harness(){const nodes=new Map();class E{constructor(){this.value='';this.children=[];this.handlers={};this.textContent='';this.disabled=false;}set id(v){this._id=v;nodes.set(v,this);}get id(){return this._id;}append(...c){this.children.push(...c);}replaceChildren(...c){this.children=c;}setAttribute(){}addEventListener(t,f){(this.handlers[t]||=[]).push(f);}async fire(t){for(const f of this.handlers[t]||[])await f({preventDefault(){}});}}
  for(const x of ['panel','form','provider','interval','symbol','start','end','fetch','status','result']){const e=new E();e.id='configured-history-'+x;}
  globalThis.document={getElementById:id=>nodes.get(id),createElement:()=>new E()};const calls=[];const panel=bindConfiguredHistory({postRequest:(path,payload,options)=>new Promise((resolve,reject)=>calls.push({path,payload,options,resolve,reject}))});
  const n=x=>nodes.get('configured-history-'+x),m=x=>nodes.get('configured-minute-'+x);panel.setAccountContext({accountId:'A',generation:1});panel.updateSources([config()],true);
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';n('interval').value='1m';
  return{calls,panel,n,m};}
const text=n=>[n.textContent,...n.children.map(text)].join(' ');
function found(query='北交样本',symbol='920001.BJ'){return {provider_id:'IFIND',operation:'search_security',query,candidates:[{name:'受控候选',symbol}],
  source:{provider_id:'IFIND',provider_contract_id:'ifind_security_search',upstream:'THS_QUANTAPI_GET_ENTITIES',endpoint:'/ds_service_basic/api/v1/get_entities',market:'A股',query,
    source_revision:rev,source_revision_status:'TRACKED',retrieved_at:'2026-10-31T09:00:01+08:00',status:'OK',rights_status:'UNKNOWN'},
  error_code:null,model_input_authorized:false,paper_data_eligible:false,execution_authority:false,cache_status:'NOT_STORED'};}
function observation(request){const security=request.security_query?{query:request.security_query,name:'受控候选',symbol:request.symbol,verification:'IFIND_GET_ENTITIES_RECHECKED',
  response_sha256:'b'.repeat(64),acquired_at_start:'2026-10-31T10:00:00+08:00',retrieved_at:'2026-10-31T10:00:01+08:00'}:undefined;
  const meta={provider_id:'IFIND',symbol:request.symbol,interval:'1m',observation_id:'mrd_'+'1'.repeat(32),dataset_id:'mrd_'+'1'.repeat(32),content_digest:'c'.repeat(64),response_sha256:'d'.repeat(64),
    requested_start:request.start,requested_end:request.end,retrieved_at:'2026-10-31T10:00:03+08:00',acquired_at_start:'2026-10-31T10:00:02+08:00',bar_count:1,source_revision:rev,source_revision_status:'TRACKED',
    evidence_class:'IFIND_MINUTE_RAW_OBSERVATION',volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',timestamp_basis:'UNVERIFIED',rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...(security?{security}:{})};
  return {provider_id:'IFIND',symbol:request.symbol,interval:'1m',observation:meta,source:{...meta,provider_contract_id:'ifind_minute_observation',adapter_version:'AQN-IFIND-MINUTE-OBSERVATION/2',upstream:'THS_QUANTAPI_HIGH_FREQUENCY',endpoint:'/high_frequency',adjust:'raw',timezone:'Asia/Shanghai',status:'AVAILABLE'},
    rows:[{timestamp:'2026-10-30T09:30:00+08:00',open:'10',high:'11',low:'9',close:'10',volume_raw:'0',amount_raw:'0'}],missing:[],cache_status:'STORED_RAW_OBSERVATION',model_input_authorized:false,paper_data_eligible:false,execution_authority:false};}
async function search(h,query='北交样本',symbol='920001.BJ'){h.m('security-query').value=query;await h.m('security-query').fire('input');const pending=h.m('security-search').fire('click');h.calls.at(-1).resolve(found(query,symbol));await pending;}
async function choose(h,symbol='920001.BJ'){h.m('security-select').value=symbol;await h.m('security-select').fire('change');}

test('explicit current candidate binds raw query and symbol to observation, never client verification',async()=>{
  const h=harness();await h.n('interval').fire('change');await search(h);assert.equal(h.calls.length,1);assert.equal(h.m('security-select').value,'');
  await choose(h);assert.equal(h.n('symbol').value,'920001.BJ');assert.equal(h.m('observation-fetch').disabled,false);assert.equal(h.m('raw-fetch').disabled,true);
  const pending=h.m('observation-fetch').fire('click'),call=h.calls.at(-1);assert.deepEqual(call.payload,{provider_id:'IFIND',operation:'minute_observation',symbol:'920001.BJ',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00',security_query:'北交样本',expected_source_revision:rev});
  assert.equal('verification' in call.payload,false);call.resolve(observation(call.payload));await pending;assert.match(text(h.m('raw-result')),/原证券检索：北交样本/);assert.match(text(h.m('raw-result')),/920001.BJ/);
});

test('manual BJ remains blocked while original manual SH/SZ never acquires security_query',async()=>{
  const h=harness();h.n('symbol').value='920001.BJ';await h.n('symbol').fire('input');await h.m('observation-fetch').fire('click');assert.equal(h.calls.length,0);
  h.n('symbol').value='600000.SH';await h.n('symbol').fire('input');const pending=h.m('observation-fetch').fire('click'),call=h.calls[0];assert.equal('security_query' in call.payload,false);call.resolve(observation(call.payload));await pending;
  assert.match(text(h.m('raw-result')),/同次六字段原始观察已保存/);
});

test('candidate cannot be invented and query editing clears selection without auto requests',async()=>{
  const h=harness();await search(h);await choose(h,'920999.BJ');h.n('symbol').value='920999.BJ';await h.m('observation-fetch').fire('click');assert.equal(h.calls.length,1);
  await choose(h);h.m('security-query').value='更改问题';await h.m('security-query').fire('input');await h.m('observation-fetch').fire('click');assert.equal(h.calls.length,1);assert.equal(h.m('observation-fetch').disabled,true);
  for(const query of ['','https://example.invalid','a'.repeat(31),'bad\nquery']){h.m('security-query').value=query;await h.m('security-query').fire('input');await h.m('security-search').fire('click');assert.equal(h.calls.length,1);}
});

test('account/revision search changes drop old candidates and leave current operation lock intact',async()=>{
  const h=harness();h.m('security-query').value='北交样本';await h.m('security-query').fire('input');const old=h.m('security-search').fire('click');
  h.panel.setAccountContext({accountId:'B',generation:2});h.panel.setAccountContext({accountId:'A',generation:3});h.panel.updateSources([config()],true);h.n('interval').value='1m';
  const current=h.m('security-search').fire('click');h.calls[0].resolve(found());await old;assert.equal(h.m('security-select').children.length,0);assert.equal(h.m('security-search').disabled,true);
  h.calls[1].resolve(found());await current;await choose(h);h.panel.updateSources([config('dsr_'+'b'.repeat(32))],true);assert.equal(h.m('security-select').children.length,0);await h.m('observation-fetch').fire('click');assert.equal(h.calls.length,2);
});

test('search rejects mismatched query/revision/duplicates and preserves empty or permission reasons',async()=>{
  const h=harness();h.m('security-query').value='北交样本';await h.m('security-query').fire('input');
  for(const mutate of [d=>d.query='other',d=>d.source.source_revision='dsr_'+'b'.repeat(32),d=>d.candidates.push({...d.candidates[0]}),d=>d.execution_authority=true]){
    const pending=h.m('security-search').fire('click'),value=found();mutate(value);h.calls.at(-1).resolve(value);await pending;assert.equal(h.m('security-select').children.length,0);assert.match(text(h.m('security-status')),/无法确认/);
  }
  const empty=h.m('security-search').fire('click'),value=found();value.candidates=[];value.source.status='NO_MATCH';h.calls.at(-1).resolve(value);await empty;assert.match(text(h.m('security-status')),/没有匹配证券/);
  const denied=h.m('security-search').fire('click');h.calls.at(-1).reject({code:'IFIND_ACCESS_DENIED'});await denied;assert.match(text(h.m('security-status')),/IFIND_ACCESS_DENIED/);
});

test('wrong security recheck/time/hash is refused; edited parameters discard late saved observation',async()=>{
  const h=harness();await search(h);await choose(h);
  for(const mutate of [d=>d.observation.security.query='other',d=>d.source.security={...d.source.security,symbol:'920999.BJ'},d=>d.observation.security.response_sha256='bad',d=>d.observation.security.acquired_at_start='2026',d=>d.observation.security.retrieved_at='2026-10-31T11:00:00+08:00']){
    const pending=h.m('observation-fetch').fire('click'),value=observation(h.calls.at(-1).payload);mutate(value);h.calls.at(-1).resolve(value);await pending;assert.equal(text(h.m('raw-result')),'');assert.match(text(h.m('raw-status')),/保存状态未知/);
  }
  const pending=h.m('observation-fetch').fire('click'),call=h.calls.at(-1);h.n('start').value='2026-10-29';await h.n('start').fire('input');call.resolve(observation(call.payload));await pending;assert.equal(text(h.m('raw-result')),'');
});

test('BJ cold list/read keeps original dual-response identity without requiring live selection',async()=>{
  const h=harness();h.n('symbol').value='920001.BJ';await h.n('symbol').fire('input');h.m('record-kind').value='RAW_OBSERVATION';await h.m('record-kind').fire('change');
  const request={symbol:'920001.BJ',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00',security_query:'历史搜索'},value=observation(request);
  const list=h.m('list').fire('click'),call=h.calls[0];assert.equal(call.payload.operation,'minute_observation_list');assert.equal('security_query' in call.payload,false);
  call.resolve({provider_id:'IFIND',operation:'minute_observation_list',schema_id:'AQN-IFIND-MINUTE-DISCOVERY/1',symbol:request.symbol,requested_start:request.start,requested_end:request.end,
    observations:[value.observation],unavailable:[],scanned_count:1,scan_limit:256,truncated:false,omitted_matching_count:0,scope:'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY',read_only:true,model_input_authorized:false,paper_data_eligible:false,execution_authority:false});await list;
  h.m('observation').value=value.observation.observation_id;await h.m('observation').fire('change');const read=h.m('read').fire('click');h.calls[1].resolve(value);await read;
  assert.match(text(h.n('result')),/历史搜索/);assert.match(text(h.n('result')),/没有连接提供方/);assert.equal(h.calls.length,2);
});
