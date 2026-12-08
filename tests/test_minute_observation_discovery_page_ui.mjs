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
  const events={};globalThis.addEventListener=(type,fn)=>events[type]=fn;
  const nodes=new Map();class E {constructor(){this.value='';this.children=[];this.handlers={};this.textContent='';this.disabled=false;}
    set id(value){this._id=value;nodes.set(value,this);}get id(){return this._id;}
    append(...children){this.children.push(...children);}replaceChildren(...children){this.children=children;}setAttribute(){}
    addEventListener(type,fn){(this.handlers[type]||=[]).push(fn);}async fire(type){for(const fn of this.handlers[type]||[])await fn({preventDefault(){}});}}
  for(const name of ['panel','form','provider','interval','symbol','start','end','fetch','status','result']){const e=new E();e.id='configured-history-'+name;}
  globalThis.document={getElementById:id=>nodes.get(id),createElement:()=>new E()};const calls=[];
  const panel=bindConfiguredHistory({postRequest:(path,body,options)=>new Promise((resolve,reject)=>calls.push({path,body,options,resolve,reject}))});
  const n=id=>nodes.get('configured-history-'+id),saved=id=>nodes.get('configured-minute-'+id);
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';panel.setAccountContext({accountId:'A',generation:1});
  return {panel,calls,n,saved,events,context:(accountId,generation)=>panel.setAccountContext({accountId,generation})};
}
const text=node=>[node.textContent,...node.children.map(text)].join(' ');
async function mode(h){h.saved('record-kind').value='RAW_OBSERVATION';await h.saved('record-kind').fire('change');}
async function load(h,value=listing()){const p=h.saved('list').fire('click');h.calls.at(-1).resolve(value);await p;}
async function select(h,s=summary()){h.saved('observation').value=s.observation_id;await h.saved('observation').fire('change');}

test('explicit first/next pages use fixed filter and replace rows without calling configured fetch',async()=>{
  const h=harness();await mode(h);assert.equal(h.calls.length,0);assert.equal(h.saved('next').disabled,true);
  await load(h,listing([summary()],{next_cursor:'opaque-first',truncated:true}));
  assert.equal(h.calls[0].path,'/api/workbench/minute_observation_discovery_page');
  assert.deepEqual(h.calls[0].body,{symbol:'600000.SH',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00'});
  assert.equal(h.saved('next').disabled,false);assert.equal(h.calls.length,1);
  const second=summary({observation_id:'mrd_'+'2'.repeat(32),dataset_id:'mrd_'+'2'.repeat(32)});
  const reading=h.saved('next').fire('click');assert.deepEqual(h.calls[1].body,{...h.calls[0].body,cursor:'opaque-first'});
  h.calls[1].resolve(listing([second],{page_number:2,scanned_total:2}));await reading;
  assert.equal(h.saved('observation').children.length,2);assert.equal(h.saved('observation').children[1].value,second.observation_id);
  assert.equal(h.saved('next').disabled,true);assert.match(h.saved('status').textContent,/第 2 页/);assert.match(h.saved('status').textContent,/不是固定快照/);
  await select(h,second);const read=h.saved('read').fire('click');
  assert.equal(h.calls[2].path,'/api/workbench/minute_observation_read_only');assert.deepEqual(h.calls[2].body,{observation_id:second.observation_id});
  h.calls[2].resolve(record(second));await read;assert.match(h.saved('status').textContent,/本地只读加载/);
});

test('empty page still continues manually and empty terminal page does not claim complete history',async()=>{
  const h=harness();await mode(h);await load(h,listing([],{scanned_count:256,scanned_total:256,next_cursor:'empty-next',truncated:true}));
  assert.equal(h.saved('next').disabled,false);assert.equal(h.saved('read').disabled,true);assert.equal(h.calls.length,1);
  const next=h.saved('next').fire('click');h.calls[1].resolve(listing([],{page_number:2,scanned_total:256}));await next;
  assert.equal(h.saved('next').disabled,true);assert.match(h.saved('status').textContent,/本次枚举没有后续游标/);
  assert.match(h.saved('status').textContent,/不是完整历史或最新记录证明/);
});

test('bad identity discovery continuity and counts invalidate cursor without fallback or automatic restart',async()=>{
  for(const mutate of [d=>d.account_id='B',d=>d.discovery_id='isd_'+'b'.repeat(32),d=>d.page_number=4,d=>d.scanned_total=4,
    d=>d.truncated=true,d=>d.directory_consistency='SNAPSHOT',d=>d.execution_authority=true,d=>d.observations.push({...d.observations[0]})]) {
    const h=harness();await mode(h);await load(h,listing([summary()],{next_cursor:'next',truncated:true}));
    const next=h.saved('next').fire('click'),dto=listing([summary()],{page_number:2,scanned_total:2});mutate(dto);h.calls[1].resolve(dto);await next;
    assert.equal(h.saved('observation').children.length,0);assert.equal(h.saved('next').disabled,true);assert.match(h.saved('status').textContent,/无法确认/);assert.equal(h.calls.length,2);
  }
});

test('directory changed or expired response requires a fresh explicit query, never reuses failed cursor',async()=>{
  for(const code of ['IFIND_MINUTE_DISCOVERY_CURSOR_INVALID','IFIND_MINUTE_DISCOVERY_CHANGED','IFIND_MINUTE_DISCOVERY_LIMIT']) {
    const h=harness();await mode(h);await load(h,listing([summary()],{next_cursor:'old',truncated:true}));
    const next=h.saved('next').fire('click');h.calls[1].reject({code});await next;
    assert.equal(h.saved('next').disabled,true);assert.match(h.saved('status').textContent,new RegExp(code));assert.equal(h.calls.length,2);
    const restart=h.saved('list').fire('click');assert.equal(h.calls[2].path,'/api/workbench/minute_observation_discovery_page');assert.equal('cursor' in h.calls[2].body,false);
    h.calls[2].resolve(listing());await restart;
  }
});

test('explicit restart releases same-account cursor before starting, pending or failed release never claims success',async()=>{
  for(const released of [{account_id:'A',closed:1,pending:0,read_only:true},{account_id:'A',closed:0,pending:0,read_only:true},
    {account_id:'A',closed:0,pending:1,read_only:true},{account_id:'B',closed:1,pending:0,read_only:true},null]) {
    const h=harness();await mode(h);await load(h,listing([summary()],{next_cursor:'retained',truncated:true}));
    const restarting=h.saved('list').fire('click');assert.equal(h.calls[1].path,'/api/workbench/minute_observation_discovery_close');assert.deepEqual(h.calls[1].body,{cursor:'retained'});
    if(released)h.calls[1].resolve(released);else h.calls[1].reject({code:'CLOSE_UNKNOWN'});
    await new Promise(resolve=>setImmediate(resolve));
    if(released?.account_id==='A' && released.pending===0) {
      assert.equal(h.calls.length,3);assert.equal(h.calls[2].path,'/api/workbench/minute_observation_discovery_page');h.calls[2].resolve(listing());await restarting;
    } else {await restarting;assert.equal(h.calls.length,2);assert.equal(h.saved('next').disabled,true);assert.match(h.saved('status').textContent,/10 分钟/);}
  }
});

test('account ABA filter type and navigation invalidate late pages and cannot unlock newer requests',async()=>{
  for(const invalidate of [async h=>{h.context('B',2);h.context('A',3);},async h=>{h.n('symbol').value='000001.SZ';await h.n('symbol').fire('input');h.n('symbol').value='600000.SH';await h.n('symbol').fire('input');},
    async h=>{h.saved('record-kind').value='PRICE_ONLY';await h.saved('record-kind').fire('change');await mode(h);},async h=>{h.events.pagehide();h.events.pageshow();}]) {
    const h=harness();await mode(h);await load(h,listing([],{next_cursor:'old',truncated:true}));const old=h.saved('next').fire('click');await invalidate(h);
    const fresh=h.saved('list').fire('click');
    if(h.calls[2].path==='/api/workbench/minute_observation_discovery_close') {
      h.calls[2].resolve({account_id:'A',closed:1,pending:0,read_only:true});await new Promise(resolve=>setImmediate(resolve));
    }
    const freshCall=h.calls.at(-1);assert.equal(freshCall.path,'/api/workbench/minute_observation_discovery_page');
    h.calls[1].resolve(listing([summary()],{page_number:2,scanned_total:1}));await old;
    assert.equal(h.saved('observation').children.length,0);assert.equal(h.saved('list').disabled,true);
    freshCall.resolve(listing());await fresh;assert.equal(h.saved('observation').children.length,2);assert.equal(h.saved('list').disabled,false);
  }
});

test('new cold read rejects foreign account and non-read-only receipt while keeping original observation facts',async()=>{
  const h=harness();await mode(h);await load(h);await select(h);
  for(const mutate of [d=>d.account_id='B',d=>d.read_only=false,d=>delete d.account_id]) {
    const pending=h.saved('read').fire('click'),dto=record();mutate(dto);h.calls.at(-1).resolve(dto);await pending;
    assert.equal(text(h.n('result')),'');assert.match(h.saved('status').textContent,/不一致/);
  }
  const pending=h.saved('read').fire('click');h.calls.at(-1).resolve(record());await pending;
  assert.match(text(h.n('result')),new RegExp(revision));assert.match(text(h.n('result')),/使用权 UNKNOWN/);
});

test('changed filters type provider and security retain same-account cursor only for explicit release',async()=>{
  for(const change of [async h=>{h.n('symbol').value='000001.SZ';await h.n('symbol').fire('input');await h.n('symbol').fire('change');},
    async h=>{h.saved('record-kind').value='PRICE_ONLY';await h.saved('record-kind').fire('change');await mode(h);},
    async h=>h.n('provider').fire('change'),async h=>h.saved('security-select').fire('change')]) {
    const h=harness();await mode(h);await load(h,listing([summary()],{next_cursor:'keep-for-release',truncated:true}));await change(h);
    assert.equal(h.calls.length,1);assert.equal(h.saved('next').disabled,true);assert.equal(h.saved('observation').children.length,0);
    await h.saved('next').fire('click');assert.equal(h.calls.length,1);
    const pending=h.saved('list').fire('click');assert.equal(h.calls[1].path,'/api/workbench/minute_observation_discovery_close');
    assert.deepEqual(h.calls[1].body,{cursor:'keep-for-release'});h.calls[1].resolve({account_id:'A',closed:1,pending:0,read_only:true});
    await new Promise(resolve=>setImmediate(resolve));assert.equal(h.calls[2].path,'/api/workbench/minute_observation_discovery_page');
    assert.equal(h.calls[2].body.symbol,h.n('symbol').value);assert.equal('cursor' in h.calls[2].body,false);
    h.calls[2].resolve(listing([],{symbol:h.n('symbol').value}));await pending;
  }
});

test('reading a research reference preserves prior cursor for the next explicit discovery release',async()=>{
  const h=harness(),owner='paper-account-'+'a'.repeat(32);h.context(owner,2);await mode(h);
  await load(h,listing([summary()],{account_id:owner,next_cursor:'before-reference',truncated:true}));
  globalThis.location={hash:'#ifind-observation='+encodeURIComponent(JSON.stringify({version:1,account_id:owner,symbol:'600000.SH',
    observation_id:summary().observation_id,content_digest:summary().content_digest}))};h.events.hashchange();
  assert.equal(h.calls.length,1);assert.equal(h.saved('next').disabled,true);assert.equal(h.saved('observation').children.length,0);
  const read=h.saved('linked-read').fire('click');assert.equal(h.calls[1].path,'/api/workbench/minute_observation_read_only');
  h.calls[1].resolve({...record(),account_id:owner});await read;assert.match(h.saved('status').textContent,/与研究引用一致/);
  const restart=h.saved('list').fire('click');assert.equal(h.calls[2].path,'/api/workbench/minute_observation_discovery_close');
  assert.deepEqual(h.calls[2].body,{cursor:'before-reference'});h.calls[2].resolve({account_id:owner,closed:0,pending:0,read_only:true});
  await new Promise(resolve=>setImmediate(resolve));assert.equal(h.calls[3].path,'/api/workbench/minute_observation_discovery_page');
  h.calls[3].resolve(listing([],{account_id:owner}));await restart;delete globalThis.location;
});

