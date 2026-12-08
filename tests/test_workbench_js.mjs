import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// Execute the real view/controller definitions. Only DOM and refresh transport
// are substituted; assertions observe requests and controls, not source text.
class Element {
  constructor(tag = 'div') {
    this.tag = tag; this.children = []; this.listeners = {};
    this.disabled = false; this.style = {}; this.textContent = '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  matches(selector) { return selector === '[data-control]' && !!this.control; }
  querySelector(selector) { return this.children.find(child => child instanceof Element && child.tag === selector) || null; }
}
const descendants = element => [element, ...element.children.flatMap(child => child instanceof Element ? descendants(child) : [])];
const elements = new Map();
const controls = ['pause', 'stop', 'resume'].map(() => Object.assign(new Element('button'), {control: true}));
let requests = [], response = {ok: true, status: 200, json: async () => ({})};
const routes = [];
const context = {
  console, window: {__AQN_TOKEN: 'csrf', location: {replace: (url) => routes.push(url)}},
  crypto: {randomUUID: () => 'request-key'},
  document: {
    getElementById: id => { if (!elements.has(id)) elements.set(id, new Element()); return elements.get(id); },
    querySelectorAll: () => controls,
    createElement: tag => new Element(tag),
    createTextNode: value => value,
  },
  FormData: class {
    constructor(form) { this.values = new Map(descendants(form).filter(x => x.tag === 'input').map(x => [x.name, x.value])); }
    get(name) { return this.values.get(name); }
  },
  fetch: async (path, options) => { requests.push({path, body: JSON.parse(options.body)}); return response; },
  __refreshResult: false,
};
vm.createContext(context);
const source = fs.readFileSync(new URL('../src/aq_next/static/workbench.js', import.meta.url), 'utf8');
const definitions = source.slice(0, source.indexOf('async function refresh('));
vm.runInContext(`${definitions}\nasync function refresh(){ return globalThis.__refreshResult; }\nstate={runtime:{ledger_capability:true}};globalThis.lifecycle={run,pendingControls,accept,orders,ledgerSummary,readinessGates,settingsView,historyView,simulationView,normalizeState,submitImport,submitResearch,submitAccountInitialization,submitAccountConfiguration,submitAccountAssembly,canConfigureAccount,canAssembleAccount,accountSetup,schedulerSummary,result};`, context);
const {run, pendingControls, accept, orders, ledgerSummary, readinessGates, settingsView, historyView, simulationView, normalizeState, submitImport, submitResearch, submitAccountInitialization, submitAccountConfiguration, submitAccountAssembly, canConfigureAccount, canAssembleAccount, accountSetup, schedulerSummary, result} = context.lifecycle;
const button = new Element('button');
const shown = id => descendants(elements.get(id)).flatMap(x => [x.textContent, ...x.children.filter(child => typeof child === 'string')]).join(' ');

let posts = 0;
await run('research:fixed', button, async () => { posts++; });
assert.equal(posts, 1);
assert.equal(pendingControls.size, 1);
context.__refreshResult = true;
await run('research:fixed', button, async () => { posts++; });
assert.equal(posts, 1, 'POST acknowledged but GET lost: retry only reconciles state');
assert.equal(pendingControls.size, 0);
assert.equal(elements.get('notice').textContent, '实际状态已更新。', 'success notice is shown only after state refresh succeeds');

// Here the POST response itself is lost. Retry must call the first frozen
// callback with the identical identity, despite a different later callback.
const sends = [];
await run('accept:lost', button, async requestKey => {
  sends.push({requestKey, policy: 'original'});
  if (sends.length === 1) throw new Error('connection reset after commit');
});
assert.equal(pendingControls.size, 1);
await run('accept:lost', button, async () => { throw new Error('new callback must not be used'); });
assert.equal(sends.length, 2);
assert.deepEqual(sends[0], sends[1]);
assert.equal(pendingControls.size, 0);

function form(policy) {
  const result = accept('result', 'instrument');
  for (const input of descendants(result).filter(x => x.tag === 'input')) {
    input.value = {target_date: '2026-09-15', calendar_id: 'calendar', policy_id: policy}[input.name];
  }
  return result;
}
const flush = () => new Promise(resolve => setImmediate(resolve));
response = {ok: false, status: 422, json: async () => ({error: 'POLICY_NOT_FOUND'})};
form('bad-policy').listeners.submit({preventDefault() {}});
await flush();
response = {ok: true, status: 200, json: async () => ({state: 'ACCEPTED'})};
form('corrected-policy').listeners.submit({preventDefault() {}});
await flush();
assert.equal(requests.length, 2);
assert.equal(requests[0].body.policy_id, 'bad-policy');
assert.equal(requests[1].body.policy_id, 'corrected-policy', 'corrected form bindings must reach the server');

response = {ok: false, status: 422, json: async () => ({error: 'INVALID_INPUT'})};
await submitImport({size: 2, text: async () => '{}'}, 'bad-cutoff', button);
await submitResearch({task_id: 'task', snapshot_id: 's', expires_at: 'bad-expiry', symbols: ['symbol']}, button);
response = {ok: true, status: 200, json: async () => ({})};
await submitImport({size: 2, text: async () => '{}'}, 'corrected-cutoff', button);
await submitResearch({task_id: 'task', snapshot_id: 's', expires_at: 'corrected-expiry', symbols: ['symbol']}, button);
assert.equal(requests[4].body.cutoff, 'corrected-cutoff', 'correcting import input starts a new bound request');
assert.equal(requests[5].body.expires_at, 'corrected-expiry', 'correcting research input cannot reuse an old closure');

const accountSetupState = {
  stage:'ACCOUNT_SETUP_NOT_READY', user_paper_uat:'NOT_READY', broker_enabled:false, live_enabled:false,
  snapshots:[], results:[], resource_gaps:['MODEL_CAPABILITY_NOT_READY'], recovery_errors:[],
  runtime:null, application:null, scheduler:null, validation:null,
  readiness:{model:false,data:false,clock:false,policy:false},
  account_setup:{status:'NOT_INITIALIZED',can_initialize:true,account:null},
  account_configuration:{status:'UNCONFIGURED',configuration:null},
  account_assembly:{status:'NOT_ASSEMBLED',assembly:null},
};
vm.runInContext(`state=${JSON.stringify(accountSetupState)}`,context);
requests=[];
response={ok:true,status:200,json:async()=>({})};
context.__refreshResult=false;
const initializeButton=new Element('button');
await submitAccountInitialization('999999999999999999.99',initializeButton);
await submitAccountInitialization('999999999999999999.99',initializeButton);
assert.equal(requests.length,1,'lost initialize response retries only the GET with the original command');
assert.equal(requests[0].path,'/api/workbench/initialize_account');
assert.equal(requests[0].body.initial_cash,'999999999999999999.99','large initialization cash remains an exact string');
assert.deepEqual(Object.keys(requests[0].body).sort(),['command_key','initial_cash'],'initialize payload has no user-controlled account identity or extra fields');
await submitAccountInitialization('100000.00',initializeButton);
assert.equal(requests.length,2,'correcting initial cash creates a distinct bound request');
assert.equal(requests[1].body.initial_cash,'100000.00');
for(const invalid of ['0.00','1','1.0','01.00','1e3','-1.00','1000000000000000000.00',1,true]){
  await submitAccountInitialization(invalid,initializeButton);
}
assert.equal(requests.length,2,'invalid initial cash never posts');
vm.runInContext(`state=${JSON.stringify({...accountSetupState,account_setup:{status:'NOT_INITIALIZED',can_initialize:false,account:null}})}`,context);
await submitAccountInitialization('100.00',initializeButton);
assert.equal(requests.length,2,'the UI does not infer initialize permission');
accountSetup({...accountSetupState,account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:'paper-account@1',initial_cash:'100000.00'}}});
assert.equal(elements.get('account-setup-form').hidden,true,'initialized accounts cannot be initialized again');
assert.equal(elements.get('initial-cash').disabled,true);
assert.match(elements.get('account-setup-summary').textContent,/paper-account@1/);

vm.runInContext('state={runtime:{ledger_capability:true}}',context);
controls.forEach(control=>control.disabled=false);
let release;
const inProgress = run('control:pause', controls[0], () => new Promise(resolve => { release = resolve; }));
let accidentalStop = false;
await run('control:stop', controls[1], async () => { accidentalStop = true; });
assert.equal(accidentalStop, false, 'control commands cannot overlap');
release();
await inProgress;
assert(controls.every(control => control.disabled === false), 'all three controls unlock after reconciliation');

orders({ledger: {orders: {o1: {order_id: 'o1', state: 'ACCEPTED', terms: {
  instrument_id: 'CN.SH.600519', side: 'SELL', quantity: 100, target_date: '2026-09-15', limit_price: '10.20',
}}}}});
const visible = descendants(elements.get('orders')).flatMap(x => [x.textContent, ...x.children.filter(y => typeof y === 'string')]).join(' ');
for (const expected of ['CN.SH.600519', 'SELL', '100', '2026-09-15', '10.20']) assert(visible.includes(expected));

orders({ledger:{orders:{filled:{order_id:'filled',state:'FILLED',terms:{instrument_id:'CN.SH.600519',side:'SELL',quantity:100,target_date:'2026-09-15',limit_price:'10.20'},result:{price:'90071992547409930.11',fees:'3.07'}}}}});
let fillVisible=shown('orders');
const orderGrid = fs.readFileSync(new URL('../src/aq_next/static/workbench.css', import.meta.url), 'utf8').match(/\.order\{display:grid;grid-template-columns:([^;]+);/);
assert(orderGrid, 'order presentation must declare its grid');
assert.equal(orderGrid[1].trim().split(/\s+/).length, 9, 'nine order fields must fit on the same grid row');
assert.equal(descendants(elements.get('orders')).filter(x=>x.className==='order-cell').length, 9);
for(const expected of ['成交价','90071992547409930.11','实付费用','3.07'])assert(fillVisible.includes(expected),'filled receipt must use strict decimal text');
orders({ledger:{orders:{estimate:{order_id:'estimate',state:'NO_FILL',terms:{instrument_id:'CN.SH.600519',side:'BUY',quantity:100,target_date:'2026-09-15',limit_price:'10.20'},result:{price:'10.20',fees:'999.99'}}}}});
assert(shown('orders').includes('未成交'),'NO_FILL estimate is never displayed as a paid fee');
orders({ledger:{orders:{missing:{order_id:'missing',state:'FILLED',terms:{instrument_id:'CN.SH.600519',side:'BUY',quantity:100,target_date:'2026-09-15',limit_price:'10.20'},result:{price:'10.20'}}}}});
assert(shown('orders').includes('未知（实付费用缺失或无效）'),'a filled order without fees remains unknown');

ledgerSummary({ledger: {
  cash: '1000.00', available_cash: null, realized_pnl:'-12.34', orders:{
    filled:{state:'FILLED',result:{fees:'3.07'}}, estimate:{state:'NO_FILL',result:{fees:'999.99'}},
  },
  lots: [{instrument_id: 'CN.SH.600519', quantity: 100}],
  new_enabled: false, tail_enabled: true, hard_lock: false, timing_pending: ['pause-command'],
}});
let summary = shown('ledger-summary');
for (const expected of ['1000.00', '未知（值为 null）', '-12.34', '3.07', 'CN.SH.600519 × 100', '已停用', '已启用', '时间待核验', 'pause-command']) assert(summary.includes(expected));

// A later ledger refresh is the authority for the rendered permission state.
ledgerSummary({ledger: {
  cash: '1000.00', available_cash: '1000.00', realized_pnl:'0.00', orders:{}, lots: [],
  new_enabled: true, tail_enabled: true, hard_lock: false, timing_pending: [],
}});
summary = shown('ledger-summary');
assert(summary.includes('新增权限 已启用'));
assert(summary.includes('持仓 无持仓'));

ledgerSummary(null);
summary = shown('ledger-summary');
assert.equal((summary.match(/未知（字段缺失）/g) || []).length, 8, 'missing ledger fields must remain unknown');
assert(summary.includes('未知（订单记录不可用）'),'missing orders cannot be treated as zero paid fees');
ledgerSummary({ledger:{realized_pnl:'-90071992547409930.11',orders:{a:{state:'FILLED',result:{fees:'90071992547409930.11'}},b:{state:'FILLED',result:{fees:'0.09'}},estimate:{state:'NO_FILL',result:{fees:'999.99'}}}}});
summary=shown('ledger-summary');
assert(summary.includes('-90071992547409930.11'),'negative realized P&L is preserved exactly');
assert(summary.includes('90071992547409930.20'),'filled fees use BigInt cents without floating point loss');
ledgerSummary({ledger:{orders:{missing:{state:'FILLED',result:{price:'10.00'}},other:{state:'FILLED',result:{fees:'1.00'}}}}});
assert(shown('ledger-summary').includes('未知（已成交费用缺失或无效）'),'a missing filled fee must not produce a partial total');
ledgerSummary({ledger:{orders:{pending:{state:'TIMING_UNVERIFIED',recorded_state:'FILLED',result:{fees:'5.00'}}}}});
assert(shown('ledger-summary').includes('未知（订单时序待核验）'),'a timing-unverified recorded fill must not become zero paid fees');
ledgerSummary({ledger: {lots: [{instrument_id:'CN.SH.600519',quantity:0},{instrument_id:'CN.SH.600519',quantity:0}]}});
assert(shown('ledger-summary').includes('持仓 无持仓'), 'sold-out lots are retained by the ledger but are not positions');
ledgerSummary({ledger: {lots: [{instrument_id:'CN.SH.600519',quantity:100},{instrument_id:'CN.SH.600519',quantity:100}]}});
assert(shown('ledger-summary').includes('CN.SH.600519 × 200'));
for(const quantity of [null,undefined,-1,1.5,Number.MAX_SAFE_INTEGER+1]){
  ledgerSummary({ledger: {lots:[{instrument_id:'CN.SH.600519',quantity}]}});
  assert(shown('ledger-summary').includes('未知（持仓记录无效）'));
}
for(const invalid of [false,[],{},123,'NaN','-1.00','1e9']){
  ledgerSummary({ledger:{cash:invalid,available_cash:invalid,timing_pending:false}});
  assert(shown('ledger-summary').includes('现金 未知（金额格式无效）'));
  assert(shown('ledger-summary').includes('可用现金 未知（金额格式无效）'));
  assert(shown('ledger-summary').includes('时间待核验 未知（待核验记录无效）'));
}

orders({ledger: {orders: {safe: {order_id: '<img src=x>', state: 'ACCEPTED', terms: {
  instrument_id: '<script>unexpected</script>', side: 'BUY', quantity: 1, target_date: '2026-09-16', limit_price: '1.00',
}}}}});
assert(shown('orders').includes('<script>unexpected</script>'), 'order values are retained as literal text');
assert.equal(descendants(elements.get('orders')).filter(x => x.tag === 'script' || x.tag === 'img').length, 0, 'order rendering never creates markup from ledger values');
for(const ledger of [{},{orders:null},{orders:'CORRUPT'},{orders:{bad:null}}]){
  orders({ledger});
  assert.match(elements.get('orders').textContent,/订单状态未知/);
}
for(const emptyOrders of [[],{}]){
  orders({ledger:{orders:emptyOrders}});
  assert.equal(elements.get('orders').textContent,'当前没有可显示的订单。');
}
orders({ledger:{orders:{bad:{order_id:[],state:false,terms:{instrument_id:{bad:1},side:0,quantity:'100',target_date:[],limit_price:false}}}}});
assert.equal(descendants(elements.get('orders')).filter(x=>x.className==='unknown').length,9);
for(const state of ['MADE_UP',null]){
  orders({ledger:{orders:{bad:{order_id:'order',state,terms:{instrument_id:'security',side:'BUY',quantity:1,target_date:'2026-02-30',limit_price:'10.00'}}}}});
  assert.equal(descendants(elements.get('orders')).filter(x=>x.className==='unknown').length,4);
}
readinessGates({stage:'BOOTSTRAP_NOT_READY',user_paper_uat:'NOT_READY',resource_gaps:['MODEL_CAPABILITY_NOT_READY','REAL_DATA_NOT_READY','UNKNOWN_GATE']});
assert.equal(elements.get('stage-tag').textContent,'只读启动');
assert.equal(elements.get('gate-count').textContent,'3 项未完成');
const gates=shown('gate-list');
for(const expected of ['模型服务尚未就绪','可信市场数据尚未就绪','未识别的阻塞项：UNKNOWN_GATE'])assert(gates.includes(expected));
const readyPaperState={
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',runtime:{ledger_capability:true,ledger:{orders:{},lots:[]}},
  application:{status:'READY',broker_capability:false,live_capability:false,paper_order_capability:{submit:true,fill:true},reasons:[]},
  scheduler:{plan_state:'ACTIVE',process_state:'RUNNING'},resource_gaps:[],
  readiness:{model:true,data:true,clock:true,fill:true,policy:true},
  assembled_runtime:{gaps:['MODEL_CAPABILITY_NOT_READY','REAL_DATA_NOT_READY']},
  account_configuration:{status:'CONFIGURED',configuration:{policy_id:'PAPER_DEFAULT_POLICY',data_binding_id:'PAPER-DATA',clock_binding_id:'PAPER-CLOCK',model_name:'mimo',model_provider_id:'openai-compatible',symbols:['000001.SZ']}},
};
readinessGates(readyPaperState);
assert.equal(elements.get('stage-tag').textContent,'自动运行中','live application status wins over stale assembly gap projections');
assert.equal(elements.get('gate-count').textContent,'1 项用户验收待通过');
assert.match(shown('gate-list'),/自然买入、Paper 成交、T\+1 卖出与重启恢复/);
settingsView(readyPaperState);
assert.match(shown('settings-gap-list'),/运行资源当前无缺口；用户级交易闭环验收仍待通过/);
historyView(readyPaperState);
assert.doesNotMatch(elements.get('history-list').textContent,/MODEL_CAPABILITY_NOT_READY|REAL_DATA_NOT_READY/,
  'history does not re-present stale assembly-time gaps as current blockers');
simulationView(readyPaperState);
assert.equal(elements.get('manual-order-form').hidden,true,'the engineering page must hide its unwired order form');
assert.match(elements.get('simulation-help').textContent,/交易首页的 Paper 面板/);
schedulerSummary(null,null);
assert.match(elements.get('scheduler-state').textContent,/自动调度状态未知/);
schedulerSummary({},null);
assert(shown('scheduler-state').includes('未知（后续研究字段缺失或无效）'));
assert(shown('scheduler-state').includes('最新自动研究任务未知'));
assert(!shown('scheduler-state').includes('当前无后续研究'));
schedulerSummary({next_task_key:null,next_run_at:null,last_task:null},null);
assert(shown('scheduler-state').includes('当前无后续研究'));
assert(shown('scheduler-state').includes('尚无最新自动研究任务'));
schedulerSummary({
  plan_state:'PAUSED',process_state:'RUNNING',schedule_id:'schedule@1',manifest_version:3,
  next_task_key:'next-task',next_run_at:'2026-09-15T10:00:00+08:00',
  last_task:{task_key:'latest-task',status:'FAILED',scheduled_for:'2026-09-15T09:00:00+08:00',started_at:'2026-09-15T09:00:01+08:00',finished_at:'2026-09-15T09:00:02+08:00',outcome:{
    automatic_acceptance:'PARTIAL',automatic_acceptances:[
      {instrument_id:'CN.SH.600519',action:'BUY',status:'ACCEPTED',receipt:{state:'ACCEPTED',order_id:'order-1'}},
      {instrument_id:'CN.SZ.000001',action:'SELL',status:'ERROR',error:{code:'NEW_COMMITMENTS_STOPPED'}},
      {instrument_id:'CN.SZ.300001',action:'HOLD',status:'HOLD',receipt:{state:'HOLD',reason_code:'RESEARCH_HOLD'}},
    ]
  }}
},{status:'NOT_READY'});
let automation=shown('scheduler-state');
for(const expected of ['已暂停','RUNNING','next-task','schedule@1 · v3','FAILED','PARTIAL','已接受（订单 order-1；这不是成交）','处理失败（NEW_COMMITMENTS_STOPPED）','HOLD（RESEARCH_HOLD；未创建订单）'])assert(automation.includes(expected), `${expected} absent: ${automation}`);
schedulerSummary({last_task:{task_key:'<script>bad</script>',status:'FAILED',outcome:{automatic_acceptance:'FAILED',automatic_acceptances:[{instrument_id:'<img>',action:'BUY',status:'ERROR',error:{code:'<svg>'}}]}}},null);
assert.equal(descendants(elements.get('scheduler-state')).filter(x=>x.tag==='script'||x.tag==='img'||x.tag==='svg').length,0,'scheduler text must never create markup');
// Exercise the actual refresh function as well as the transport-failure stub.
// A successful GET can still report a blocked recovery and must retain it.
vm.runInContext(source.slice(source.indexOf('async function refresh('), source.indexOf("$('refresh').addEventListener")), context);
context.document.getElementById('symbol-options').append(new Element('div'));
let actualState = {
  stage: 'ENGINEERING_VALIDATION',
  user_paper_uat: 'NOT_READY', snapshots: [], results: [], validation: null,
  application: null, scheduler: null, readiness: null, resource_gaps: [],
  broker_enabled: false, live_enabled: false,
  runtime: {ledger_capability: true, ledger: {cash: '1000.00', available_cash: null, lots: [], orders: {}}},
  recovery_errors: ['IMPORT_VIEW_INDEX_UNAVAILABLE: corrupt'],
};
context.fetch = async () => ({ok: true, status: 200, json: async () => actualState});
assert.equal(await vm.runInContext('refresh({announce:true})', context), true, elements.get('notice').textContent);
assert.match(elements.get('notice').textContent, /IMPORT_VIEW_INDEX_UNAVAILABLE: corrupt/);
await run('control:recovery-warning', controls[0], async () => {});
assert.match(elements.get('notice').textContent, /IMPORT_VIEW_INDEX_UNAVAILABLE: corrupt/);
actualState = {...actualState, recovery_errors: []};
await run('control:healthy-refresh', controls[0], async () => {});
assert.equal(elements.get('notice').textContent, '实际状态已更新。');

elements.get('uat').textContent='尚未就绪';
actualState={user_paper_uat:'READY'};
assert.equal(await vm.runInContext('refresh()', context),false);
assert.equal(elements.get('uat').textContent,'尚未就绪','partial or unknown state cannot elevate UAT');
assert.match(elements.get('notice').textContent,/工作台状态无效/);
assert.throws(()=>normalizeState({
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:true,live_enabled:false,
  snapshots:[],results:[],resource_gaps:[],recovery_errors:[],runtime:null,application:null,
  scheduler:null,readiness:null,validation:null,
}),/真实交易锁/);
controls.forEach(control=>control.disabled=true);
actualState={
  ...accountSetupState,
  account_setup:{status:'NOT_INITIALIZED',can_initialize:true,account:null},
};
assert.equal(await vm.runInContext('refresh()',context),false,'the legacy setup route leaves before rendering fixed-pool configuration');
assert.equal(routes.at(-1),'/app#/setup');
assert.equal(elements.get('account-setup-panel').hidden,true);
assert(controls.every(control=>control.disabled===true),'account initialization cannot enable runtime controls');
actualState={...actualState,account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:'paper-account@1',initial_cash:'100000.00',cash:'100000.00',available_cash:'100000.00',lots:[],orders:{},realized_pnl:'0.00',new_enabled:false,tail_enabled:true,hard_lock:false,timing_pending:[],read_enabled:true,version:0,origin:'PAPER_DEFAULT',policy_bindings:{},calendar_bindings:{}}},account_configuration:{status:'UNCONFIGURED',configuration:null},account_assembly:{status:'NOT_ASSEMBLED',assembly:null}};
assert.equal(await vm.runInContext('refresh()',context),false,'an unconfigured cash account also uses the unified setup');
assert.equal(routes.at(-1),'/app#/setup');
actualState={...actualState,account_configuration:{status:'CONFIGURED',configuration:{command_key:'cfg-ui',account_id:'paper-account@1',initial_cash:'100000.00',policy_id:'PAPER_DEFAULT_POLICY',schedule_id:'intraday-open',schedule_version:1,symbols:['600000.SH']}},account_assembly:{status:'NOT_ASSEMBLED',assembly:null}};
assert.equal(await vm.runInContext('refresh()',context),true);
assert.equal(elements.get('account-config-form').hidden,true,'configured account hides the configuration form');
assert.equal(elements.get('account-assembly-form').hidden,false,'configured un-assembled account exposes assembly form');
assert.equal(elements.get('assemble-account').disabled,false);
assert.match(elements.get('account-config-summary').textContent,/已保存同账户配置/);
actualState={...actualState,account_assembly:{status:'ASSEMBLED',assembly:{command_key:'asm-ui',account_id:'paper-account@1',initial_cash:'100000.00',configuration_digest:'a'.repeat(64)}}};
assert.equal(await vm.runInContext('refresh()',context),true);
assert.equal(elements.get('account-assembly-form').hidden,false);
assert.equal(elements.get('assemble-account').disabled,true,'assembled account cannot assemble again');
assert.match(elements.get('account-assembly-summary').textContent,/同账户已装配/);
actualState={...actualState,account_setup:{status:'INITIALIZED',can_initialize:true,account:{account_id:'paper-account@1',initial_cash:'100000.00'}},account_configuration:{status:'UNCONFIGURED',configuration:null},account_assembly:{status:'NOT_ASSEMBLED',assembly:null}};
assert.equal(await vm.runInContext('refresh()',context),false,'contradictory initialized account DTO is rejected');
assert.match(elements.get('notice').textContent,/账户初始化状态/);
assert.throws(()=>normalizeState({...accountSetupState,account_setup:null}),/account_setup/,'missing account setup DTO is rejected rather than inferred');
actualState={
  stage:'BOOTSTRAP_NOT_READY',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  snapshots:[],results:[],resource_gaps:['MODEL_CAPABILITY_NOT_READY'],recovery_errors:[],
  runtime:{ledger_capability:true,ledger:{}},application:{status:'NOT_READY',broker_capability:false,live_capability:false},
  scheduler:null,readiness:{model:false,data:false,clock:false,policy:false},validation:null,
};
assert.equal(await vm.runInContext('refresh()', context),false);
assert(controls.every(control=>control.disabled===true),'read-only stage cannot enable ledger controls');
assert.match(elements.get('notice').textContent,/只读启动能力/);
actualState={
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  snapshots:[],results:[{result_id:'automatic-result',acceptable_for_paper:true,intents:[{instrument_id:'CN.SH.600519',action:'BUY',rationale:'automatic',evidence_refs:[],counter_evidence:[],invalidation_conditions:[]}]}],
  resource_gaps:[],recovery_errors:[],runtime:{ledger_capability:true,ledger:{cash:'1000.00',available_cash:'1000.00',lots:[],orders:{}}},
  application:{status:'NOT_READY',mode:'PAPER',broker_capability:false,live_capability:false},
  scheduler:{plan_state:'ACTIVE',process_state:'RUNNING',schedule_id:'paper-schedule',manifest_version:1,next_task_key:null,next_run_at:null,last_task:null},readiness:null,validation:null,
};
assert.equal(await vm.runInContext('refresh()', context),true);
assert.equal(elements.get('research-form').hidden,true,'production Paper hides auxiliary manual research');
assert.match(elements.get('research-help').textContent,/自动主流程/);
assert.equal(descendants(elements.get('research-state')).filter(x=>x.tag==='form').length,0,'production Paper never renders per-intent acceptance');
actualState={
  stage:'BOOTSTRAP_NOT_READY',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  snapshots:[],results:[],resource_gaps:['MODEL_CAPABILITY_NOT_READY'],recovery_errors:[],
  runtime:null,application:{status:'NOT_READY',mode:'PAPER',broker_capability:false,live_capability:false},
  scheduler:null,readiness:{model:false,data:false,clock:false,policy:false},validation:null,
};
assert.equal(await vm.runInContext('refresh()',context),true);
assert.equal(elements.get('import-form').hidden,true);
assert.equal(elements.get('research-form').hidden,true);
assert.match(elements.get('research-state').textContent,/当前未装配自动研究/);
assert.match(elements.get('scheduler-state').textContent,/自动调度未接入/);
assert(controls.every(control=>control.disabled===true));

assert.equal(elements.get('account-setup-nav').hidden,true,'legacy bootstrap must not expose a dead account navigation link');
const listenerStart=source.indexOf("$('account-setup-form').addEventListener");
const listenerEnd=source.indexOf("document.querySelectorAll('[data-control]')",listenerStart);
vm.runInContext(source.slice(listenerStart,listenerEnd),context);
const initializedAccount={account_id:'paper-account-test',initial_cash:'456.78',cash:'456.78',available_cash:'456.78',version:0,origin:'PAPER_DEFAULT',lots:[],orders:{},realized_pnl:'0.00',new_enabled:false,tail_enabled:true,read_enabled:true,hard_lock:false,timing_pending:[],policy_bindings:{},calendar_bindings:{}};
actualState={...accountSetupState};
let initializationPosts=0;
context.fetch=async(path,options)=>{
  if(options?.method==='POST'){
    initializationPosts++;
    assert.equal(path,'/api/workbench/initialize_account');
    actualState={...accountSetupState,account_setup:{status:'INITIALIZED',can_initialize:false,account:initializedAccount},account_configuration:{status:'UNCONFIGURED',configuration:null},account_assembly:{status:'NOT_ASSEMBLED',assembly:null}};
  }
  return {ok:true,status:200,json:async()=>actualState};
};
assert.equal(await vm.runInContext('refresh()',context),false,elements.get('notice').textContent);
assert.equal(routes.at(-1),'/app#/setup');
elements.get('initial-cash').value='0.00';
assert.doesNotThrow(()=>elements.get('account-setup-form').listeners.submit({preventDefault(){},submitter:null}));
await flush();
assert.equal(initializationPosts,0);
assert.match(elements.get('notice').textContent,/正在打开设置页/);
elements.get('initial-cash').value='456.78';
assert.doesNotThrow(()=>elements.get('account-setup-form').listeners.submit({preventDefault(){},submitter:null}));
await flush();
assert.equal(initializationPosts,0,'the legacy first-run form never posts; the unified setup owns initialization');
assert.equal(routes.slice(-2).every(url=>url==='/app#/setup'),true,'both submit attempts route through the same preflight');
assert(controls.every(control=>control.disabled===true));
assert.equal(elements.get('stage-tag').textContent,'只读启动','a redirected legacy submission must not fabricate initialization success');
assert.throws(()=>normalizeState({...accountSetupState,application:{status:'READY',mode:'PAPER',broker_capability:true,live_capability:true}}),/账户初始化应用权限/);
assert.throws(()=>normalizeState({...accountSetupState,results:[{}]}),/账户初始化研究数据/);
for(const patch of [{cash:'400.00'},{lots:[{quantity:1}]},{orders:{x:{}}},{realized_pnl:'1.00'},{new_enabled:true},{ledger_capability:true},{timing_pending:['x']}]){
  assert.throws(()=>normalizeState({...accountSetupState,account_setup:{status:'INITIALIZED',can_initialize:false,account:{...initializedAccount,...patch}},account_configuration:{status:'UNCONFIGURED',configuration:null},account_assembly:{status:'NOT_ASSEMBLED',assembly:null}}),/账户初始化空账本/);
}
console.log('workbench request lifecycle, real refresh and form behavior checks passed');
