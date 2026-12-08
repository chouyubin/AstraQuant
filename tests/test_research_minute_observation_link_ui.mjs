import assert from 'node:assert/strict';
import {test} from 'node:test';
import {renderResearchFollowup} from '../src/aq_next/static/js/views/research-outcome.js';
import {bindConfiguredHistory} from '../src/aq_next/static/js/configured-history.js';
const account='paper-account-'+'a'.repeat(32);
const otherAccount='paper-account-'+'b'.repeat(32);
const revision='dsr_'+'a'.repeat(32);
function summary(more={}) {return {provider_id:'IFIND',symbol:'600000.SH',interval:'1m',observation_id:'mrd_'+'1'.repeat(32),dataset_id:'mrd_'+'1'.repeat(32),
  content_digest:'c'.repeat(64),response_sha256:'d'.repeat(64),requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',
  acquired_at_start:'2026-10-31T10:00:00+08:00',retrieved_at:'2026-10-31T10:01:00+08:00',bar_count:1,source_revision:revision,source_revision_status:'TRACKED',
  evidence_class:'IFIND_MINUTE_RAW_OBSERVATION',volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',timestamp_basis:'UNVERIFIED',rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',
  model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...more};}
function listing(items=[summary()],extra={}) {return {provider_id:'IFIND',operation:'minute_observation_list',schema_id:'AQN-IFIND-MINUTE-DISCOVERY/1',symbol:'600000.SH',
  requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',observations:items,unavailable:[],scanned_count:items.length,scan_limit:256,truncated:false,
  omitted_matching_count:0,scope:'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY',read_only:true,model_input_authorized:false,paper_data_eligible:false,execution_authority:false,...extra};}
function record(s=summary()) {return {account_id:account,read_only:true,provider_id:'IFIND',symbol:s.symbol,interval:'1m',observation:s,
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
  n('symbol').value='600000.SH';n('start').value='2026-10-30';n('end').value='2026-10-30';panel.setAccountContext({accountId:account,generation:1});
  return {panel,calls,n,saved,context:(accountId,generation)=>panel.setAccountContext({accountId,generation})};
}
const text=node=>[node.textContent,...node.children.map(text)].join(' ');

const ref=(extra={})=>({version:1,account_id:account,symbol:'600000.SH',observation_id:summary().observation_id,content_digest:summary().content_digest,...extra});
const fragment=value=>'#ifind-observation='+encodeURIComponent(JSON.stringify(value));
function setup(value=ref()) {
  globalThis.location={hash:fragment(value)};
  const events={};globalThis.addEventListener=(type,fn)=>{events[type]=fn;};
  return {...harness(),hash(value){globalThis.location.hash=fragment(value);events.hashchange();}};
}
const render=(source,owner=account)=>renderResearchFollowup({account_setup:{account:{account_id:owner}},research_team:{source_refresh:source}});
const saved=(extra={})=>({status:'SAVED',source_kind:'IFIND_MINUTE_OBSERVATION',observations:[{instrument_id:'CN.SH.600000',observation_id:summary().observation_id,content_digest:summary().content_digest}],...extra});

test('successful exact saved reference links only in fragment and renders no network request',()=>{
  const html=render(saved()),url=html.match(/href="([^"]*#ifind-observation=[^"]*)"/)[1];
  assert.equal(url.split('#')[0],'/settings.html');assert.ok(!url.includes('?'));
  assert.deepEqual(JSON.parse(decodeURIComponent(url.split('#ifind-observation=')[1])),ref());
  for (const bad of [saved({status:'FAILED'}),saved({observations:[...saved().observations,{...saved().observations[0]}]}),saved({observations:[{...saved().observations[0],content_digest:'bad'}]})])
    assert.doesNotMatch(render(bad),/#ifind-observation=/);
  assert.doesNotMatch(render(saved(),null),/#ifind-observation=/);
});

test('limited analysis link requires successful original context and available IFIND minute source',()=>{
  const row={kind:'MARKET',domain:'MINUTE_MARKET',provider_id:'IFIND',period:'1m',status:'AVAILABLE',model_input_authorized:true,...saved().observations[0]};
  const limited={status:'LIMITED_ANALYSIS',state:'COMPLETED',analysis_context_status:'SNAPSHOT_BOUND',source_summary:{entries:[row]}};
  const show=value=>renderResearchFollowup({account_setup:{account:{account_id:account}},research_team:{limited_analysis:value}});
  assert.match(show(limited),/#ifind-observation=/);
  for(const value of [{...limited,state:'FAILED'},{...limited,analysis_context_status:'VALIDATION_FAILED'},
    {...limited,source_summary:{entries:[{...row,status:'NOT_READY'}]}},{...limited,source_summary:{entries:[{...row,provider_id:'OTHER'}]}}])
    assert.doesNotMatch(show(value),/#ifind-observation=/);
});

test('navigation waits for explicit click then cold reads exact ID without credentials, list or fresh fetch',async()=>{
  const h=setup();assert.equal(h.calls.length,0);assert.equal(h.saved('linked-read').disabled,false);
  const pending=h.saved('linked-read').fire('click');
  assert.deepEqual(h.calls[0].body,{observation_id:ref().observation_id});
  h.calls[0].resolve(record());await pending;
  assert.match(h.saved('status').textContent,/与研究引用一致/);assert.match(text(h.n('result')),/100\.000/);
  assert.match(text(h.n('result')),/仅本地冷读取/);assert.match(text(h.n('result')),/使用权 UNKNOWN/);assert.equal(h.calls.length,1);
});

test('untrusted digest/security/authority or broken read stays blank and never falls back',async()=>{
  const h=setup();
  for(const mutate of [d=>d.observation.content_digest='e'.repeat(64),d=>d.observation.symbol='000001.SZ',d=>d.execution_authority=true,d=>d.rows[0].volume_raw=0]) {
    const pending=h.saved('linked-read').fire('click'),value=record();mutate(value);h.calls.at(-1).resolve(value);await pending;
    assert.equal(text(h.n('result')),'');assert.match(h.saved('status').textContent,/不一致/);
  }
  const pending=h.saved('linked-read').fire('click');h.calls.at(-1).reject({code:'MINUTE_RAW_RECORD_MISSING'});await pending;
  assert.match(h.saved('status').textContent,/MINUTE_RAW_RECORD_MISSING/);assert.ok(h.calls.every(c=>c.path==='/api/workbench/minute_observation_read_only' && Object.keys(c.body).join(',')==='observation_id'));
});

test('account A-B-A discards late result and invalidates original reference even after returning',async()=>{
  const h=setup(),pending=h.saved('linked-read').fire('click');
  h.context(otherAccount,2);h.context(account,3);h.calls[0].resolve(record());await pending;
  assert.equal(text(h.n('result')),'');assert.equal(h.saved('linked-read').disabled,true);
  await h.saved('linked-read').fire('click');assert.equal(h.calls.length,1);
  h.hash(ref());const second=h.saved('linked-read').fire('click');h.context(null,4);h.calls[1].reject({code:'OLD_ERROR'});await second;
  assert.doesNotMatch(h.saved('status').textContent,/OLD_ERROR/);assert.equal(text(h.n('result')),'');
});

test('malformed and cross-account fragments cannot trigger cold reads',async()=>{
  for(const bad of [ref({account_id:otherAccount}),ref({symbol:'../x'}),ref({observation_id:'bad'}),ref({extra:true}),ref({version:2})]){
    const h=setup(bad);assert.equal(h.saved('linked-read').disabled,true);await h.saved('linked-read').fire('click');assert.equal(h.calls.length,0);
  }
  globalThis.location={hash:'#ifind-observation=%notjson'};const h=harness();assert.equal(h.saved('linked-read').disabled,true);assert.equal(h.calls.length,0);
});

test('a newly navigated fragment invalidates in-flight reference before explicit new read',async()=>{
  const h=setup(),first=h.saved('linked-read').fire('click');const newer=ref({content_digest:'f'.repeat(64)});
  h.hash(newer);h.calls[0].resolve(record());await first;assert.equal(text(h.n('result')),'');assert.equal(h.calls.length,1);
  const second=h.saved('linked-read').fire('click'),value=record(summary({content_digest:newer.content_digest}));h.calls[1].resolve(value);await second;
  assert.match(h.saved('status').textContent,/与研究引用一致/);assert.equal(h.calls.length,2);
});


test('reported errors cannot promote otherwise well-formed saved references to navigable evidence',()=>{
  assert.doesNotMatch(render(saved({error_code:'SOURCE_REFRESH_FAILED'})),/#ifind-observation=/);
  const row={kind:'MARKET',domain:'MINUTE_MARKET',provider_id:'IFIND',period:'1m',status:'AVAILABLE',model_input_authorized:true,...saved().observations[0]};
  const value={account_setup:{account:{account_id:account}},research_team:{limited_analysis:{status:'LIMITED_ANALYSIS',state:'COMPLETED',analysis_context_status:'SNAPSHOT_BOUND',error_code:'CONTEXT_INVALID',source_summary:{entries:[row]}}}};
  assert.doesNotMatch(renderResearchFollowup(value),/#ifind-observation=/);
});
