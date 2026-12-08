import assert from 'node:assert/strict';
import {test} from 'node:test';
import {bindConfiguredHistory} from '../src/aq_next/static/js/configured-history.js';
class Element {
  constructor(tag=''){this.tag=tag;this.value='';this.disabled=false;this.children=[];this.handlers={};this.textContent='';}
  append(...children){this.children.push(...children);}
  replaceChildren(...children){this.children=children;}
  addEventListener(type,fn){(this.handlers[type]||=[]).push(fn);}
  setAttribute(){}
  async fire(type){for(const fn of this.handlers[type]||[])await fn({preventDefault(){}});}
}
const text=el=>[el.textContent,...el.children.map(text)].join(' ');
const find=(el,id)=>el.id===id?el:el.children.map(child=>find(child,id)).find(Boolean);
const revision='dsr_'+'a'.repeat(32);
const configured=(extra={})=>({provider_id:'IFIND',connection_mode:'http',credential_configured:{access_token:true},source_revision:revision,source_revision_status:'TRACKED',...extra});
const fields=['open','high','low','close','volume_raw','amount_raw'];
function dto(request,allNull=false){
  const rows=[{timestamp:'2026-10-30T09:30:00+08:00',open:'10.00',high:'11.00',low:'9.00',close:'10.500',volume_raw:'100.00',amount_raw:'1.2300E+5'}];
  if(allNull)for(const field of fields)rows[0][field]=null;
  else rows[0].low=null;
  const observation={observation_id:'mrd_'+'1'.repeat(32),dataset_id:'mrd_'+'1'.repeat(32),content_digest:'c'.repeat(64),response_sha256:'d'.repeat(64),
    provider_id:'IFIND',symbol:request.symbol,interval:'1m',requested_start:request.start,requested_end:request.end,
    retrieved_at:'2026-10-31T10:01:00+08:00',acquired_at_start:'2026-10-31T10:00:00+08:00',bar_count:1,
    source_revision:revision,source_revision_status:'TRACKED',evidence_class:'IFIND_MINUTE_RAW_OBSERVATION',
    volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',timestamp_basis:'UNVERIFIED',rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',
    model_input_authorized:false,paper_data_eligible:false,execution_authority:false};
  return {provider_id:'IFIND',symbol:request.symbol,interval:'1m',rows,
    missing:fields.filter(field=>rows[0][field]===null).map(field=>({field,timestamp:rows[0].timestamp,code:'IFIND_MINUTE_OBSERVATION_FIELD_MISSING'})),
    observation,source:{...observation,provider_contract_id:'ifind_minute_observation',adapter_version:'AQN-IFIND-MINUTE-OBSERVATION/2',
      upstream:'THS_QUANTAPI_HIGH_FREQUENCY',endpoint:'/high_frequency',adjust:'raw',timezone:'Asia/Shanghai',status:'AVAILABLE'},
    cache_status:'STORED_RAW_OBSERVATION',model_input_authorized:false,paper_data_eligible:false,execution_authority:false};
}
function setup(){
  const ids=['panel','form','provider','interval','symbol','start','end','fetch','status','result'];
  const nodes=new Map(ids.map(id=>['configured-history-'+id,Object.assign(new Element(),{id:'configured-history-'+id})]));
  globalThis.document={getElementById:id=>nodes.get(id),createElement:tag=>new Element(tag)};
  const calls=[];const binding=bindConfiguredHistory({postRequest:(path,payload,options)=>new Promise((resolve,reject)=>calls.push({path,payload,options,resolve,reject}))});
  const get=id=>nodes.get(id)||find(nodes.get('configured-history-panel'),id);
  const put=(id,value)=>get('configured-history-'+id).value=value;
  binding.setAccountContext({accountId:'A',generation:1});binding.updateSources([configured()],true);
  put('symbol','600000.SH');put('start','2026-10-30');put('end','2026-10-30');put('interval','1m');
  const button=get('configured-minute-observation-fetch'),result=get('configured-minute-raw-result'),status=get('configured-minute-raw-status');
  return {binding,calls,get,put,button,result,status,ready:()=>get('configured-history-interval').fire('change')};
}

test('same-response six-field save uses exact endpoint payload and preserves raw precision separately from OHLC',async()=>{
  const h=setup();await h.ready();assert.equal(h.calls.length,0);assert.equal(h.button.disabled,false);
  h.get('configured-history-result').append(Object.assign(new Element(),{textContent:'EARLIER_OHLC'}));
  const pending=h.button.fire('click');await h.get('configured-minute-raw-fetch').fire('click');assert.equal(h.calls.length,1);
  const call=h.calls[0];assert.deepEqual(call.payload,{provider_id:'IFIND',operation:'minute_observation',symbol:'600000.SH',start:'2026-10-30T09:30:00+08:00',end:'2026-10-30T15:00:00+08:00',expected_source_revision:revision});
  call.resolve(dto(call.payload));await pending;
  assert.match(text(h.result),/同次六字段原始观察已保存/);assert.match(text(h.result),/mrd_111/);assert.match(text(h.result),/1\.2300E\+5/);assert.match(text(h.result),/10\.500/);
  assert.match(text(h.result),/缺失 · IFIND_MINUTE_OBSERVATION_FIELD_MISSING/);assert.match(text(h.result),/使用权 UNKNOWN/);assert.match(text(h.result),/未与其他次价格或量额拼接/);
  assert.equal(text(h.get('configured-history-result')),' EARLIER_OHLC');assert.equal(h.calls.length,1);
});

test('all-null rows are saved observations with six explicit gaps, never usable market evidence',async()=>{
  const h=setup();await h.ready();const pending=h.button.fire('click');h.calls[0].resolve(dto(h.calls[0].payload,true));await pending;
  assert.match(text(h.result),/缺失字段 6 项/);assert.equal(text(h.result).split('缺失 · IFIND_MINUTE_OBSERVATION_FIELD_MISSING').length-1,6);
  assert.match(text(h.result),/模型输入、成交回测及交易执行均未获授权/);assert.match(text(h.result),/分钟时间含义与来源真实性均未核验/);
});

test('rejects mismatched save identity, wrong source/window, invalid fields, and elevated evidence',async()=>{
  const h=setup();await h.ready();
  const mutations=[d=>d.observation.dataset_id='mrd_'+'2'.repeat(32),d=>d.source.response_sha256='e'.repeat(64),d=>d.observation.bar_count=2,
    d=>d.source.adapter_version='OTHER',d=>d.observation.requested_start='2026-10-29T09:30:00+08:00',d=>d.source.source_revision='dsr_'+'b'.repeat(32),
    d=>d.rows[0].open='0',d=>d.rows[0].close=10,d=>d.rows[0].volume_raw='-1',d=>d.rows[0].unexpected='price',d=>d.missing=[],
    d=>d.observation.timestamp_basis='VERIFIED',d=>d.observation.source_authenticity='VERIFIED',d=>d.model_input_authorized=true,d=>d.execution_authority=true,
    d=>d.observation.acquired_at_start='2026-11-01T10:00:00+08:00',d=>d.cache_status='STORED_PRICE_ONLY'];
  for(const mutate of mutations){const pending=h.button.fire('click'),call=h.calls.at(-1),value=dto(call.payload);mutate(value);call.resolve(value);await pending;
    assert.equal(text(h.result),'');assert.match(text(h.status),/保存状态未知/);}
});

test('account generation and source revision changes discard old save reply without unlocking newer request',async()=>{
  const h=setup();await h.ready();const old=h.button.fire('click');h.binding.setAccountContext({accountId:'B',generation:2});
  h.binding.setAccountContext({accountId:'A',generation:3});h.binding.updateSources([configured()],true);h.put('interval','1m');await h.ready();
  const current=h.button.fire('click');h.calls[0].resolve(dto(h.calls[0].payload));await old;assert.equal(text(h.result),'');assert.equal(h.button.disabled,true);
  h.calls[1].resolve(dto(h.calls[1].payload));await current;assert.match(text(h.result),/已保存/);
  h.binding.updateSources([configured({source_revision:'dsr_'+'b'.repeat(32)})],true);assert.equal(text(h.result),'');
});

test('original SH/SZ same-day gates and manual untracked boundary remain in force',async()=>{
  const h=setup();await h.ready();h.put('symbol','430001.BJ');await h.get('configured-history-symbol').fire('input');await h.button.fire('click');assert.equal(h.calls.length,0);
  h.put('symbol','600000.SH');h.put('end','2026-10-31');await h.get('configured-history-end').fire('change');await h.button.fire('click');assert.equal(h.calls.length,0);
  h.put('end','2026-10-30');h.binding.updateSources([configured({source_revision:null,source_revision_status:'EXTERNAL_ENV_UNTRACKED'})],true);await h.ready();
  const pending=h.button.fire('click'),call=h.calls[0],value=dto(call.payload);assert.equal('expected_source_revision' in call.payload,false);
  for(const target of [value.observation,value.source]){target.source_revision=null;target.source_revision_status='EXTERNAL_ENV_UNTRACKED';}
  call.resolve(value);await pending;assert.match(text(h.result),/来源配置变更无法核验/);
});

test('failed or lost save response remains unknown with no automatic repeat or alteration of saved price records',async()=>{
  const h=setup();await h.ready();h.get('configured-minute-status').textContent='ORIGINAL_SAVED_LIST';
  const pending=h.button.fire('click');h.calls[0].reject({code:'REQUEST_TIMEOUT_UNKNOWN'});await pending;
  assert.match(text(h.status),/服务端可能已保存原记录/);assert.match(text(h.status),/不会自动重试或声称未保存/);assert.equal(text(h.result),'');
  assert.equal(h.calls.length,1);assert.equal(h.get('configured-minute-status').textContent,'ORIGINAL_SAVED_LIST');
});
