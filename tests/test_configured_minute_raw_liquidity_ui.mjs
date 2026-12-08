import assert from 'node:assert/strict';
import {test} from 'node:test';
import {bindConfiguredHistory} from '../src/aq_next/static/js/configured-history.js';

class Element {
  constructor(tag='') {this.tag=tag;this.value='';this.disabled=false;this.children=[];this.handlers={};this.textContent='';}
  append(...children) {this.children.push(...children);}
  replaceChildren(...children) {this.children=children;}
  addEventListener(type,fn) {(this.handlers[type] ||= []).push(fn);}
  setAttribute() {}
  async fire(type) {for (const fn of this.handlers[type] || []) await fn({preventDefault(){}});}
}
const allText = el => [el.textContent,...el.children.map(allText)].join(' ');
const find = (el,id) => el.id===id?el:el.children.map(child=>find(child,id)).find(Boolean);
const revision='dsr_'+'a'.repeat(32);
const configured = (extra={})=>({provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:revision,source_revision_status:'TRACKED',...extra});
const raw = payload => ({provider_id:'IFIND',operation:'minute_raw_liquidity',symbol:payload.symbol,interval:'1m',
  rows:[{time:'2026-10-30T09:30:00+08:00',volume_raw:'100.00',amount_raw:'1.2300e+4'},
    {time:'2026-10-30T09:31:00+08:00',volume_raw:null,amount_raw:'0'}],
  source:{provider_id:'IFIND',provider_contract_id:'ifind_minute_raw_liquidity',upstream:'THS_QUANTAPI_HIGH_FREQUENCY',endpoint:'/high_frequency',
    symbol:payload.symbol,requested_start:payload.start,requested_end:payload.end,volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',
    source_revision:revision,source_revision_status:'TRACKED',status:'PARTIAL',retrieved_at:'2026-10-31T12:00:00+08:00',rights_status:'UNKNOWN'},
  missing:[{field:'volume_raw',time:'2026-10-30T09:31:00+08:00',code:'IFIND_MINUTE_RAW_LIQUIDITY_MISSING'}],error_code:null,
  paper_data_eligible:false,model_input_authorized:false,execution_authority:false,cache_status:'NOT_STORED'});
function setup() {
  const ids=['panel','form','provider','interval','symbol','start','end','fetch','status','result'];
  const nodes=new Map(ids.map(id=>['configured-history-'+id,Object.assign(new Element(),{id:'configured-history-'+id})]));
  globalThis.document={getElementById:id=>nodes.get(id),createElement:tag=>new Element(tag)};
  const calls=[];const binding=bindConfiguredHistory({postRequest:(path,payload,options)=>new Promise((resolve,reject)=>calls.push({path,payload,options,resolve,reject}))});
  const get=id=>nodes.get(id)||find(nodes.get('configured-history-panel'),id);
  const put=(id,value)=>{get('configured-history-'+id).value=value;};
  const n=name=>get('configured-minute-raw-'+name);
  binding.setAccountContext({accountId:'A',generation:1});binding.updateSources([configured()],true);
  put('symbol','600000.SH');put('start','2026-10-30');put('end','2026-10-30');put('interval','1m');
  return {binding,calls,get,put,n,ready:()=>get('configured-history-interval').fire('change')};
}

test('manual raw liquidity preserves strings and nulls without touching OHLC or saved records',async()=>{
  const h=setup();await h.ready();assert.equal(h.calls.length,0);assert.equal(h.n('fetch').disabled,false);
  h.get('configured-history-result').append(Object.assign(new Element(),{textContent:'ORIGINAL_OHLC'}));
  h.get('configured-minute-status').textContent='ORIGINAL_SAVED_RECORDS';
  const pending=h.n('fetch').fire('click');assert.equal(h.calls.length,1);await h.n('fetch').fire('click');assert.equal(h.calls.length,1);
  const c=h.calls[0];assert.deepEqual(c.payload,{provider_id:'IFIND',operation:'minute_raw_liquidity',symbol:'600000.SH',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00',expected_source_revision:revision});
  assert.equal(c.options.timeoutMs,90000);c.resolve(raw(c.payload));await pending;
  const shown=allText(h.n('result'));assert.match(shown,/100\.00/);assert.match(shown,/1\.2300e\+4/);assert.match(shown,/缺失 · IFIND_MINUTE_RAW_LIQUIDITY_MISSING/);
  assert.match(shown,/单位均未知/);assert.match(shown,/不换算、不补零、不保存/);assert.match(shown,/本机获取记录时间/);
  assert.equal(allText(h.get('configured-history-result')),' ORIGINAL_OHLC');assert.equal(h.get('configured-minute-status').textContent,'ORIGINAL_SAVED_RECORDS');
});

test('only configured account IFIND same-day minute SH/SZ selection can send',async()=>{
  const h=setup();await h.ready();
  for (const [name,value] of [['interval','1d'],['interval','1m'],['symbol','430001.BJ'],['symbol','600000.SH'],['end','2026-10-31']]) {
    h.put(name,value);await h.get('configured-history-'+name).fire('input');
    if (value==='1m'||value==='600000.SH') continue;
    assert.equal(h.n('fetch').disabled,true);await h.n('fetch').fire('click');assert.equal(h.calls.length,0);
  }
  h.put('end','2026-10-30');h.binding.setAccountContext({accountId:null,generation:2});await h.n('fetch').fire('click');assert.equal(h.calls.length,0);
  h.binding.setAccountContext({accountId:'A',generation:3});h.binding.updateSources([configured({credential_configured:{access_token:false}})],true);
  await h.n('fetch').fire('click');assert.equal(h.calls.length,0);assert.equal(h.n('fetch').disabled,true);
});

test('A→B→A drops late data and does not unlock the new request',async()=>{
  const h=setup();await h.ready();const old=h.n('fetch').fire('click');
  h.binding.setAccountContext({accountId:'B',generation:2});h.binding.updateSources([configured()],true);
  h.binding.setAccountContext({accountId:'A',generation:3});h.binding.updateSources([configured()],true);h.put('interval','1m');await h.ready();
  assert.equal(h.calls[0].options.signal.aborted,true);const current=h.n('fetch').fire('click');
  h.calls[0].resolve(raw(h.calls[0].payload));await old;assert.equal(allText(h.n('result')),'');assert.equal(h.n('fetch').disabled,true);
  h.calls[1].resolve(raw(h.calls[1].payload));await current;assert.match(allText(h.n('result')),/100\.00/);
});

test('source revision and parameter changes clear data and reject late response or errors',async()=>{
  const h=setup();await h.ready();let pending=h.n('fetch').fire('click');
  h.binding.updateSources([configured({source_revision:'dsr_'+'b'.repeat(32)})],true);
  h.calls[0].resolve(raw(h.calls[0].payload));await pending;assert.equal(allText(h.n('result')),'');
  pending=h.n('fetch').fire('click');h.put('symbol','000001.SZ');await h.get('configured-history-symbol').fire('input');
  h.calls[1].reject(Object.assign(new Error('old'),{code:'OLD_FAILURE'}));await pending;
  assert.doesNotMatch(allText(h.n('status')),/OLD_FAILURE/);assert.equal(allText(h.n('result')),'');
  assert.equal(h.calls.length,2);
});

test('rejects wrong identity, unsafe row values, missing mismatch and permission upgrade',async()=>{
  const h=setup();await h.ready();
  const mutations=[
    d=>d.symbol='000001.SZ',d=>d.source.requested_start='2026-10-29T09:30:00+08:00',d=>d.source.provider_id='OTHER',
    d=>d.source.source_revision='dsr_'+'b'.repeat(32),d=>d.rows[0].volume_raw=100,
    d=>d.rows[0].amount_raw='-1',d=>d.rows[0].extra='unrecognized',d=>d.missing=[],
    d=>d.rows[1].time=d.rows[0].time,d=>d.paper_data_eligible=true,d=>d.model_input_authorized=true,d=>d.execution_authority=true,
    d=>d.source.volume_unit='shares',d=>d.cache_status='STORED',d=>d.rows[0].time='2026-10-29T09:30:00+08:00',
  ];
  for(const mutate of mutations) {
    const pending=h.n('fetch').fire('click'),c=h.calls.at(-1),dto=raw(c.payload);mutate(dto);c.resolve(dto);await pending;
    assert.equal(allText(h.n('result')),'');assert.match(allText(h.n('status')),/无法确认/);
  }
});

test('untracked manual source is allowed with explicit uncertainty; changing status is rejected',async()=>{
  const h=setup();h.binding.updateSources([configured({source_revision:null,source_revision_status:'EXTERNAL_ENV_UNTRACKED'})],true);await h.ready();
  const pending=h.n('fetch').fire('click'),c=h.calls[0];assert.equal('expected_source_revision' in c.payload,false);
  const dto=raw(c.payload);dto.source.source_revision=null;dto.source.source_revision_status='EXTERNAL_ENV_UNTRACKED';c.resolve(dto);await pending;
  assert.match(allText(h.n('result')),/来源配置变更无法核验/);
  const wrong=h.n('fetch').fire('click'),c2=h.calls[1];c2.resolve(raw(c2.payload));await wrong;assert.equal(allText(h.n('result')),'');
});

test('NO_DATA and UNAVAILABLE retain original boundary and stable cause without fabricated rows',async()=>{
  const h=setup();await h.ready();
  for(const state of ['NO_DATA','UNAVAILABLE']) {
    const pending=h.n('fetch').fire('click'),c=h.calls.at(-1),dto=raw(c.payload);dto.rows=[];dto.missing=[];dto.source.status=state;
    dto.error_code=state==='UNAVAILABLE'?'IFIND_ACCESS_DENIED':null;c.resolve(dto);await pending;
    assert.match(allText(h.n('result')),state==='UNAVAILABLE'?/IFIND_ACCESS_DENIED/:/本次未返回原始分钟量额/);
    assert.doesNotMatch(allText(h.n('result')),/100\.00/);
  }
  const failed=h.n('fetch').fire('click');h.calls.at(-1).reject({code:'IFIND_SOURCE_REVISION_CHANGED'});await failed;
  assert.match(allText(h.n('status')),/IFIND_SOURCE_REVISION_CHANGED/);assert.equal(h.calls.length,3);
});
