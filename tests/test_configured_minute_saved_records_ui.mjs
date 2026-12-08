import test from 'node:test';
import assert from 'node:assert/strict';
import { bindConfiguredHistory } from '../src/aq_next/static/js/configured-history.js';
function harness() {
  const nodes=new Map();
  class Element {
    constructor() {this.value='';this.children=[];this.handlers={};this.textContent='';this.disabled=false;}
    set id(id) {this._id=id;nodes.set(id,this);} get id(){return this._id;}
    append(...children){this.children.push(...children);} replaceChildren(...children){this.children=children;}
    addEventListener(type,fn){(this.handlers[type] ||= []).push(fn);} setAttribute(){}
    async fire(type){for(const fn of this.handlers[type] || []) await fn({preventDefault(){}});}
  }
  for(const suffix of ['panel','form','provider','interval','symbol','start','end','fetch','status','result']) {const el=new Element();el.id='configured-history-'+suffix;}
  globalThis.document={getElementById:id=>nodes.get(id),createElement:()=>new Element()};
  const calls=[];const panel=bindConfiguredHistory({postRequest:(path,body,options)=>new Promise((resolve,reject)=>calls.push({path,body,options,resolve,reject}))});
  const n=id=>nodes.get(id.startsWith('configured-')?id:'configured-history-'+id);
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';
  const context=(id,generation)=>panel.setAccountContext({accountId:id,generation});
  const saved=id=>n('configured-minute-'+id);
  return {n,saved,calls,panel,context};
}
const summary = (char='a',more={})=>({dataset_id:'mrd_'+char.repeat(32),observation_id:'mrd_'+char.repeat(32),content_digest:char.repeat(64),label:'safe record',provider_id:'IFIND',symbol:'600000.SH',interval:'1m',adjust:'raw',requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',bar_count:1,retrieved_at:'2026-10-30T15:02:00+08:00',evidence_class:'IFIND_MINUTE_PRICE_ONLY',volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...more});
const listing=items=>({provider_id:'IFIND',interval:'1m',observations:items,paper_data_eligible:false,execution_authority:false});
const receipt=(s=summary(),more={})=>({provider_id:'IFIND',symbol:s.symbol,interval:'1m',adjust:'raw',source:{provider_id:'IFIND',status:'AVAILABLE'},rows:[{provider_id:'IFIND',timestamp:'2026-10-30T09:30:00+08:00',open:10,high:11,low:9,close:10}],missing:[{field:'volume',code:'IFIND_MINUTE_VOLUME_AMOUNT_UNVERIFIED'}],cache:{written:0,duplicates:0},cache_status:'STORED_PRICE_ONLY',cache_reason_code:'IFIND_MINUTE_VOLUME_AMOUNT_UNVERIFIED',price_observation:s,paper_data_eligible:false,execution_authority:false,...more});
const text=n=>[n.textContent,...n.children.map(c=>typeof c==='string'?c:text(c))].join(' ');
async function load(h,items=[summary()]) {const p=h.saved('list').fire('click');h.calls.at(-1).resolve(listing(items));await p;}
async function select(h,s=summary()) {h.saved('observation').value=s.observation_id;await h.saved('observation').fire('change');}

test('saved-minute list/read are explicit original cold operations without credentials or automatic fetch',async()=>{
  const h=harness();h.context('A',1);assert.equal(h.calls.length,0);assert.equal(h.saved('list').disabled,false);assert.equal(h.n('fetch').disabled,true);
  await load(h);assert.deepEqual(h.calls[0].body,{provider_id:'IFIND',interval:'1m',operation:'list'});assert.equal(h.saved('read').disabled,true);
  await select(h);assert.equal(h.calls.length,1);const p=h.saved('read').fire('click');assert.deepEqual(h.calls[1].body,{provider_id:'IFIND',interval:'1m',operation:'read',observation_id:summary().observation_id});
  h.calls[1].resolve(receipt());await p;assert.match(text(h.n('result')),/已保存.*只读查看/);assert.match(text(h.n('result')),/未写入完整成交回测缓存/);assert.match(h.saved('status').textContent,/没有连接提供方/);assert.equal(h.calls.length,2);
});
test('unknown-account operations stay disabled and a late list cannot enter the next account',async()=>{
  const h=harness();await h.saved('list').fire('click');assert.equal(h.calls.length,0);
  h.context('A',1);const p=h.saved('list').fire('click');h.context('B',2);assert.equal(h.calls[0].options.signal.aborted,true);
  h.calls[0].resolve(listing([summary()]));await p;assert.equal(h.saved('observation').children.length,0);assert.equal(h.saved('read').disabled,true);
});
test('read failure after A-B-A cannot replace current result, status or busy lock',async()=>{
  const h=harness();h.context('A',1);await load(h);await select(h);const old=h.saved('read').fire('click');
  h.context('B',2);h.context('A',3);await load(h,[summary('b')]);await select(h,summary('b'));const next=h.saved('read').fire('click');
  h.calls[1].reject({code:'STALE_READ_FAILURE'});await old;assert.equal(h.saved('list').disabled,true);assert.doesNotMatch(h.saved('status').textContent,/STALE_READ_FAILURE/);
  h.calls.at(-1).resolve(receipt(summary('b')));await next;assert.match(h.saved('status').textContent,/已只读加载/);
});
test('read requires exactly the selected identity and never falls back to another observation',async()=>{
  const h=harness();h.context('A',1);await load(h);await select(h);const p=h.saved('read').fire('click');h.calls.at(-1).resolve(receipt(summary('b')));await p;
  assert.equal(text(h.n('result')),'');assert.match(h.saved('status').textContent,/原始身份不一致/);assert.equal(h.calls.length,2);
});
test('malformed and authority-claiming catalog entries are refused without displaying extra raw data',async()=>{
  const h=harness();h.context('A',1);const p=h.saved('list').fire('click');h.calls[0].resolve(listing([summary('a',{execution_authority:true,raw_body:'private-marker'})]));await p;
  assert.equal(h.saved('observation').children.length,0);assert.doesNotMatch(text(h.n('panel')),/private-marker/);assert.match(h.saved('status').textContent,/格式无法确认/);
});
test('real fetch stored-price receipt is distinguished from full backtest storage and does not auto-list',async()=>{
  const h=harness();h.context('A',1);h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}}],true);h.n('interval').value='1m';await h.n('interval').fire('change');
  const p=h.n('form').fire('submit');h.calls[0].resolve(receipt());await p;
  assert.match(h.n('status').textContent,/已获取并保存 1 条一分钟价格记录/);assert.match(text(h.n('result')),/使用权尚未核验/);assert.equal(h.calls.length,1);assert.equal(h.saved('observation').children.length,0);
});
test('unbound stored-price receipt and missing local record never become readable successful storage',async()=>{
  const h=harness();h.context('A',1);await load(h);await select(h);const p=h.saved('read').fire('click');h.calls.at(-1).reject({code:'MINUTE_RAW_RECORD_MISSING'});await p;
  assert.match(h.saved('status').textContent,/MINUTE_RAW_RECORD_MISSING/);assert.match(h.saved('status').textContent,/不会改读其他记录或自动联网/);assert.equal(text(h.n('result')),'');
  const again=h.saved('read').fire('click');h.calls.at(-1).resolve(receipt(summary(),{rows:[{provider_id:'IFIND',timestamp:'2026-10-29T09:30:00+08:00',open:10,high:11,low:9,close:10}]}));await again;
  assert.match(h.saved('status').textContent,/未确认可用性/);assert.doesNotMatch(text(h.n('result')),/已保存，可从/);
});

test('minute storage failure keeps returned prices readable but explicitly says the record was not saved',async()=>{
  const h=harness();h.context('A',1);h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}}],true);h.n('interval').value='1m';await h.n('interval').fire('change');
  const p=h.n('form').fire('submit');h.calls[0].resolve(receipt(summary(),{cache_status:'NOT_STORED',cache_reason_code:'IFIND_MINUTE_STORE_FAILED',price_observation:undefined}));await p;
  assert.match(h.n('status').textContent,/本次价格记录未保存/);assert.match(text(h.n('result')),/本次一分钟价格记录未保存：IFIND_MINUTE_STORE_FAILED/);assert.match(text(h.n('result')),/2026-10-30T09:30:00/);assert.equal(h.calls.length,1);
});

test('minute price gaps retain the provider timestamp in the existing observation panel',async()=>{
  const h=harness();h.context('A',1);h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}}],true);h.n('interval').value='1m';await h.n('interval').fire('change');
  const p=h.n('form').fire('submit');h.calls[0].resolve(receipt(summary(),{
    source:{provider_id:'IFIND',status:'AVAILABLE',price_completeness:'PARTIAL',price_gap_count:1},
    missing:[{provider_id:'IFIND',field:'open',timestamp:'2026-10-30T09:32:00+08:00',code:'IFIND_MINUTE_PRICE_MISSING'}],
  }));await p;
  assert.match(text(h.n('result')),/1 个时间点缺少价格/);assert.match(text(h.n('result')),/不代表当时没有交易/);
  assert.match(text(h.n('result')),/2026-10-30T09:32:00\+08:00：open · IFIND_MINUTE_PRICE_MISSING/);
});

test('unavailable saved observations are explained without blocking healthy records or crossing accounts',async()=>{
  const h=harness();h.context('A',1);const p=h.saved('list').fire('click');
  h.calls[0].resolve({...listing([summary()]),unavailable:[{dataset_id:'mrd_'+'b'.repeat(32),code:'MINUTE_RAW_RECORD_MISSING',evidence_class:'UNKNOWN'}],unavailable_count:1,unavailable_truncated:false});await p;
  assert.equal(h.saved('observation').children.length,2);assert.equal(h.saved('unavailable').children.length,1);
  assert.match(h.saved('status').textContent,/1 条可用价格记录索引；1 条记录暂不可用/);
  assert.match(text(h.saved('unavailable')),/MINUTE_RAW_RECORD_MISSING/);
  assert.doesNotMatch(h.saved('observation').children.map(o=>o.value).join(','),/mrd_b/);
  h.context('B',2);assert.equal(h.saved('unavailable').children.length,0);
  const again=h.saved('list').fire('click');h.calls.at(-1).resolve({...listing([summary('c')]),unavailable:[],unavailable_count:1,unavailable_truncated:false});await again;
  assert.equal(h.saved('observation').children.length,2);assert.match(h.saved('status').textContent,/其他记录的可用状态无法确认/);
});

test('manual iFinD history binds its saved revision and clears late responses after an in-place source update',async()=>{
  const h=harness();h.context('A',1);const source={provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:'dsr_'+'1'.repeat(32),source_revision_status:'TRACKED'};
  h.panel.updateSources([source],true);h.n('interval').value='1m';await h.n('interval').fire('change');
  const first=h.n('form').fire('submit');assert.equal(h.calls[0].body.expected_source_revision,source.source_revision);
  h.calls[0].resolve(receipt(summary(),{source:{provider_id:'IFIND',status:'AVAILABLE',source_revision:source.source_revision,source_revision_status:'TRACKED'}}));await first;
  assert.match(text(h.n('result')),/2026-10-30T09:30:00/);
  const pending=h.n('form').fire('submit');const stale=h.calls.at(-1);
  source.source_revision='dsr_'+'2'.repeat(32);h.panel.updateSources([source],true);
  assert.equal(stale.options.signal.aborted,true);assert.equal(text(h.n('result')),'');
  stale.resolve(receipt(summary(),{source:{provider_id:'IFIND',status:'AVAILABLE',source_revision:'dsr_'+'1'.repeat(32),source_revision_status:'TRACKED'}}));await pending;
  assert.equal(text(h.n('result')),'');
});

test('manual iFinD history rejects a wrong tracked revision and labels legacy results unverified',async()=>{
  const h=harness();h.context('A',1);h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:'dsr_'+'1'.repeat(32),source_revision_status:'TRACKED'}],true);
  h.n('interval').value='1m';await h.n('interval').fire('change');const p=h.n('form').fire('submit');
  h.calls[0].resolve(receipt(summary(),{source:{provider_id:'IFIND',status:'AVAILABLE',source_revision:'dsr_'+'2'.repeat(32),source_revision_status:'TRACKED'}}));await p;
  assert.equal(text(h.n('result')),'');assert.match(h.n('status').textContent,/来源配置版本.*不一致/);
  h.panel.updateSources([{provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true}}],true);
  const legacy=h.n('form').fire('submit');assert.equal('expected_source_revision' in h.calls.at(-1).body,false);
  h.calls.at(-1).resolve(receipt());await legacy;assert.match(text(h.n('result')),/来源配置变更无法核验/);
});
