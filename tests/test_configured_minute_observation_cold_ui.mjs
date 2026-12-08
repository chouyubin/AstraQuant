import assert from 'node:assert/strict';
import {test} from 'node:test';
import {bindConfiguredHistory} from '../src/aq_next/static/js/configured-history.js';
const revision='dsr_'+'a'.repeat(32);
function summary(more={}) {return {provider_id:'IFIND',symbol:'600000.SH',interval:'1m',observation_id:'mrd_'+'1'.repeat(32),dataset_id:'mrd_'+'1'.repeat(32),
  content_digest:'c'.repeat(64),response_sha256:'d'.repeat(64),requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',
  acquired_at_start:'2026-10-31T10:00:00+08:00',retrieved_at:'2026-10-31T10:01:00+08:00',bar_count:1,source_revision:revision,source_revision_status:'TRACKED',
  evidence_class:'IFIND_MINUTE_RAW_OBSERVATION',volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',timestamp_basis:'UNVERIFIED',rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',
  model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...more};}
function listing(items=[summary()],extra={}) {return {provider_id:'IFIND',account_id:'A',schema_id:'AQN-IFIND-MINUTE-DISCOVERY-PAGE/1',symbol:'600000.SH',
  requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',observations:items,unavailable:[],scanned_count:items.length,scan_limit:256,truncated:false,
  next_cursor:null,page_number:1,scanned_total:items.length,discovery_id:'isd_'+'a'.repeat(32),directory_consistency:'METADATA_CHECKED_NOT_SNAPSHOT',cursor_idle_timeout_seconds:600,scope:'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY',read_only:true,model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...extra};}
function record(s=summary()) {return {account_id:'A',read_only:true,provider_id:'IFIND',symbol:s.symbol,interval:'1m',observation:s,
  source:{...s,provider_contract_id:'ifind_minute_observation',adapter_version:'AQN-IFIND-MINUTE-OBSERVATION/2',upstream:'THS_QUANTAPI_HIGH_FREQUENCY',endpoint:'/high_frequency',adjust:'raw',timezone:'Asia/Shanghai',status:'AVAILABLE'},
  rows:[{timestamp:'2026-10-30T09:30:00+08:00',open:'10.00',high:'11.00',low:null,close:'10.50',volume_raw:'100.000',amount_raw:null}],
  missing:['low','amount_raw'].map(field=>({field,timestamp:'2026-10-30T09:30:00+08:00',code:'IFIND_MINUTE_OBSERVATION_FIELD_MISSING'})),
  cache_status:'STORED_RAW_OBSERVATION',model_input_authorized:false,paper_data_eligible:false,execution_authority:false};}
function harness(){
  const nodes=new Map();class E {constructor(){this.value='';this.children=[];this.handlers={};this.textContent='';this.disabled=false;}
    set id(value){this._id=value;nodes.set(value,this);}get id(){return this._id;}
    append(...children){this.children.push(...children);}replaceChildren(...children){this.children=children;}setAttribute(){}
    addEventListener(type,fn){(this.handlers[type]||=[]).push(fn);}async fire(type){for(const fn of this.handlers[type]||[])await fn({preventDefault(){}});}}
  for(const name of ['panel','form','provider','interval','symbol','start','end','fetch','status','result']){const e=new E();e.id='configured-history-'+name;}
  globalThis.document={getElementById:id=>nodes.get(id),createElement:()=>new E()};const calls=[];
  const panel=bindConfiguredHistory({postRequest:(path,body,options)=>new Promise((resolve,reject)=>calls.push({path,body,options,resolve,reject}))});
  const n=id=>nodes.get('configured-history-'+id),saved=id=>nodes.get('configured-minute-'+id);
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';panel.setAccountContext({accountId:'A',generation:1});
  return {panel,calls,n,saved,context:(accountId,generation)=>panel.setAccountContext({accountId,generation})};
}
const text=node=>[node.textContent,...node.children.map(text)].join(' ');
async function mode(h){h.saved('record-kind').value='RAW_OBSERVATION';await h.saved('record-kind').fire('change');}
async function load(h,value=listing()){const p=h.saved('list').fire('click');h.calls.at(-1).resolve(value);await p;}
async function select(h,s=summary()){h.saved('observation').value=s.observation_id;await h.saved('observation').fire('change');}

test('cold six-field list/read uses original storage without credentials or current revision substitution',async()=>{
  const h=harness();await mode(h);assert.equal(h.calls.length,0);assert.equal(h.saved('list').disabled,false);
  await load(h);assert.deepEqual(h.calls[0].body,{symbol:'600000.SH',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00'});
  h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:'dsr_'+'b'.repeat(32),source_revision_status:'TRACKED'}],true);
  await select(h);const read=h.saved('read').fire('click');assert.deepEqual(h.calls[1].body,{observation_id:summary().observation_id});
  h.calls[1].resolve(record());await read;assert.match(h.saved('status').textContent,/本地只读加载/);
  assert.match(text(h.n('result')),new RegExp(revision));assert.match(text(h.n('result')),/100\.000/);assert.match(text(h.n('result')),/IFIND_MINUTE_OBSERVATION_FIELD_MISSING/);
  assert.match(text(h.n('result')),/没有连接提供方/);assert.match(text(h.n('result')),/使用权 UNKNOWN/);assert.equal(h.calls.length,2);
});

test('bounded empty page with continuation and corrupt entries is never presented as full or latest history',async()=>{
  const h=harness();await mode(h);await load(h,listing([],{scanned_count:256,scanned_total:256,truncated:true,next_cursor:'next-page',unavailable:[{observation_id:'mrd_'+'2'.repeat(32),code:'MINUTE_RAW_RECORD_INVALID'}]}));
  assert.match(h.saved('status').textContent,/后续范围/);assert.match(h.saved('status').textContent,/累计检查 256 项/);assert.match(h.saved('status').textContent,/不是完整历史或最新记录证明/);
  assert.match(text(h.saved('unavailable')),/MINUTE_RAW_RECORD_INVALID/);assert.equal(h.saved('read').disabled,true);assert.equal(h.calls.length,1);
});

test('directory rejects wrong symbol/filter/scope/type/authority and never falls back to price listing',async()=>{
  const h=harness();await mode(h);
  for(const mutate of [d=>d.symbol='000001.SZ',d=>d.requested_start='2026-10-29T09:30:00+08:00',d=>d.scope='COMPLETE',
    d=>d.observations[0].evidence_class='IFIND_MINUTE_PRICE_ONLY',d=>d.model_input_authorized=true,d=>d.scan_limit=999,
    d=>d.observations.push({...d.observations[0]}),d=>d.unavailable=[{observation_id:'bad',code:'INVALID'}]]){
    const value=listing([summary()]);mutate(value);await load(h,value);assert.equal(h.saved('observation').children.length,0);assert.match(h.saved('status').textContent,/无法确认/);
  }
  assert.equal(h.calls.every(call=>call.path==='/api/workbench/minute_observation_discovery_page'),true);
});

test('selected observation digest, historical revision, timestamps, and raw fields must match on cold read',async()=>{
  const h=harness();await mode(h);await load(h);await select(h);
  for(const mutate of [d=>d.observation.content_digest='e'.repeat(64),d=>d.observation.source_revision='dsr_'+'b'.repeat(32),
    d=>d.observation.retrieved_at='2026-11-01T10:00:00+08:00',d=>d.rows[0].volume_raw=100,d=>d.missing=[],d=>d.execution_authority=true]){
    const p=h.saved('read').fire('click'),value=record();mutate(value);h.calls.at(-1).resolve(value);await p;
    assert.equal(text(h.n('result')),'');assert.match(h.saved('status').textContent,/不一致/);
  }
});

test('account/record-kind/filter changes discard late directory and read responses',async()=>{
  const h=harness();await mode(h);const old=h.saved('list').fire('click');h.context('B',2);h.context('A',3);
  const current=h.saved('list').fire('click');h.calls[0].resolve(listing());await old;assert.equal(h.saved('observation').children.length,0);assert.equal(h.saved('list').disabled,true);
  h.calls[1].resolve(listing());await current;await select(h);const read=h.saved('read').fire('click');
  h.saved('record-kind').value='PRICE_ONLY';await h.saved('record-kind').fire('change');h.calls[2].resolve(record());await read;assert.equal(text(h.n('result')),'');
  await mode(h);const filtered=h.saved('list').fire('click');h.n('symbol').value='000001.SZ';await h.n('symbol').fire('input');h.calls[3].resolve(listing());await filtered;
  assert.equal(h.saved('observation').children.length,0);assert.equal(h.saved('read').disabled,true);
});

test('missing cold record remains unavailable, invalid windows send nothing, and price protocol remains separate',async()=>{
  const h=harness();await mode(h);h.n('end').value='2026-10-31';await h.n('end').fire('change');await h.saved('list').fire('click');assert.equal(h.calls.length,0);
  h.n('end').value='2026-10-30';await h.n('end').fire('change');await load(h);await select(h);const read=h.saved('read').fire('click');h.calls.at(-1).reject({code:'MINUTE_RAW_RECORD_MISSING'});await read;
  assert.match(h.saved('status').textContent,/MINUTE_RAW_RECORD_MISSING/);assert.equal(text(h.n('result')),'');assert.equal(h.calls.length,2);
  h.saved('record-kind').value='PRICE_ONLY';await h.saved('record-kind').fire('change');const oldList=h.saved('list').fire('click');
  assert.deepEqual(h.calls.at(-1).body,{provider_id:'IFIND',interval:'1m',operation:'list'});h.calls.at(-1).resolve({provider_id:'IFIND',interval:'1m',observations:[],paper_data_eligible:false,execution_authority:false});await oldList;
});


test('overlapping saved interval is read in full original scope and impossible directory counts are rejected',async()=>{
  const h=harness();await mode(h);
  const selected=summary({requested_start:'2026-10-30T10:00:00+08:00',requested_end:'2026-10-30T11:00:00+08:00'});
  await load(h,listing([selected]));assert.equal(h.saved('observation').children.length,2);await select(h,selected);
  const pending=h.saved('read').fire('click'),value=record(selected);value.rows[0].timestamp='2026-10-30T10:30:00+08:00';
  for(const missing of value.missing)missing.timestamp=value.rows[0].timestamp;
  h.calls.at(-1).resolve(value);await pending;assert.match(text(h.n('result')),/10:00:00/);assert.match(text(h.n('result')),/11:00:00/);
  await load(h,listing([selected],{scanned_count:0,scanned_total:0}));
  assert.equal(h.saved('observation').children.length,0);assert.match(h.saved('status').textContent,/有界范围无法确认/);
});
