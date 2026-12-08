import test from 'node:test';
import assert from 'node:assert/strict';
import {webcrypto} from 'node:crypto';
globalThis.crypto??=webcrypto;
globalThis.window={location:{hash:'#/home'},__AQN_TOKEN:'',addEventListener(){},removeEventListener(){}};
globalThis.localStorage={getItem:()=>null,setItem(){},removeItem(){}};
globalThis.sessionStorage={getItem:()=>null,setItem(){},removeItem(){}};
const statusBox={outerHTML:'',textContent:''};
globalThis.document={getElementById:()=>null,querySelector:s=>s==='[data-home-research-request]'?statusBox:null,querySelectorAll:()=>[],addEventListener(){},removeEventListener(){}};
const digest='1'.repeat(64);
function makeState(account='research-A'){
 const cap={schema:'AQN-LIMITED-ANALYSIS-REQUEST-CANDIDATE/1',account_id:account,configuration_digest:digest,status:'CANDIDATE',candidate:true,requires_recheck:true,trade_eligible:false,orders_created:0};
 return {stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,validation:null,snapshots:[],results:[],data_sources:[],resource_gaps:[],recovery_errors:[],readiness:null,
  runtime:{ledger_capability:true,ledger:{account_id:account,account_type:'PAPER_CASH',version:1,cash:'1000',lots:[],orders:{},new_enabled:false,paused:false}},
  account_setup:{status:'INITIALIZED',account:{account_id:account}},account_configuration:{status:'CONFIGURED',configuration:{digest,symbols:[]}},account_assembly:{status:'ASSEMBLED'},
  model_settings:{enabled:true},application:{status:'NOT_READY',mode:'PAPER',broker_capability:false,live_capability:false,reasons:['MODEL_CAPABILITY_NOT_READY'],research_team:{limited_analysis_request:cap}},
  scheduler:{plan_state:'ACTIVE',process_state:'RUNNING',emergency_stop:null},strategy_workspace:{messages:[]},research_team:{status:'NO_TEAM_RUN_YET'}};
}
let state=makeState();const requests=[];let reply;
const json=(body,status=200)=>({ok:status<400,status,json:async()=>body});
globalThis.fetch=async(url,init={})=>{
 if(url==='/api/workbench')return json(state);
 if(url==='/api/workbench/research_now'){const call={body:JSON.parse(init.body)};requests.push(call);return reply(call);}
 throw Error('unexpected endpoint '+url);
};
const home=await import('../src/aq_next/static/js/views/home.js');
const {refresh}=await import('../src/aq_next/static/js/terminal/store.js');
const pending=()=>({reused:false,status:'PENDING_TICK',task_key:null,next_run_at:'2026-10-31T10:00:00+08:00',research_mode:'LIMITED_ANALYSIS',trade_eligible:false,orders_created:0});
async function fresh(account){state=makeState(account);reply=()=>json(pending());await refresh();}
const cap=()=>state.application.research_team.limited_analysis_request;

test('matching candidate exposes neutral request without enabling resume or requiring trading new_enabled',async()=>{
 await fresh('research-candidate');const count=requests.length;const html=await home.renderHome(state);
 assert.match(html,/data-act="research-now">请求研究/);assert.match(html,/实际模式以运行时资格为准/);assert.match(html,/data-act="resume" disabled/);assert.equal(requests.length,count);
 delete state.application.research_team.limited_analysis_request;await refresh();assert.doesNotMatch(await home.renderHome(state),/data-act="research-now"/);
});

test('unknown/mismatched candidate and explicit stop/pause/emergency/recovery never authorize a request',async()=>{
 const mutations=[()=>cap().account_id='other',()=>cap().configuration_digest='2'.repeat(64),()=>cap().requires_recheck=false,()=>cap().trade_eligible=true,()=>cap().orders_created=1,
  ()=>state.scheduler.plan_state='STOPPED',()=>state.scheduler.plan_state='PAUSED',()=>state.scheduler.emergency_stop={reason:'owner'},()=>state.runtime.ledger.hard_lock=true,()=>{cap().status='UNAVAILABLE';cap().candidate=false;}];
 for(const change of mutations){await fresh('research-rejected');change();await refresh();const count=requests.length;assert.doesNotMatch(await home.renderHome(state),/data-act="research-now"/);await assert.rejects(home.homeActions['research-now'](),/没有可尝试/);assert.equal(requests.length,count);}
});

test('pending and actual limited-running receipts are distinct and never presented as completed or mode-locked',async()=>{
 await fresh('research-receipt');const ledger=JSON.stringify(state.runtime.ledger);await home.homeActions['research-now']();
 assert.deepEqual(Object.keys(requests.at(-1).body),['command_key']);let html=await home.renderHome(state);assert.match(html,/已请求研究，等待调度/);assert.match(html,/实际模式由运行时资格决定/);assert.match(html,/尚无研究完成回执/);
 reply=()=>json({reused:true,status:'LIMITED_ANALYSIS_RUNNING',task_key:null,trade_eligible:false,orders_created:0});await home.homeActions['research-now']();html=await home.renderHome(state);assert.match(html,/有限研究正在处理中/);assert.equal(JSON.stringify(state.runtime.ledger),ledger);
 cap().status='IN_PROGRESS';cap().candidate=false;await refresh();html=await home.renderHome(state);assert.match(html,/有限研究正在处理中/);assert.doesNotMatch(html,/data-act="research-now"/);
});

test('conflicting limited receipt and cooldown error are explicit unknown/refused outcomes, never generic success',async()=>{
 await fresh('research-response-error');reply=()=>json({...pending(),trade_eligible:true});assert.equal(await home.homeActions['research-now'](),null);
 assert.match(await home.renderHome(state),/RESEARCH_REQUEST_RESULT_UNVERIFIED/);
 reply=()=>json({error_code:'ROUND_COOLDOWN_ACTIVE',next_run_at:'2026-11-30T16:00:00+08:00'},409);
 assert.equal(await home.homeActions['research-now'](),null);
 const html=await home.renderHome(state);
 assert.match(html,/尚未到计划运行时间，本次未启动任务。下次计划：/);
 assert.match(html,/ROUND_COOLDOWN_ACTIVE/);
});

test('A-B-A late receipt and changed configuration never enter a newer account request display',async()=>{
 await fresh('research-race');const waiting=[];reply=()=>new Promise(resolve=>waiting.push(resolve));const old=home.homeActions['research-now']();await home.homeActions['research-now']();assert.equal(waiting.length,1);
 state=makeState('research-B');await refresh();state=makeState('research-race');await refresh();const current=home.homeActions['research-now']();assert.equal(waiting.length,2);
 waiting[0](json({reused:true,status:'LIMITED_ANALYSIS_RUNNING',task_key:null,trade_eligible:false,orders_created:0}));await old;assert.match(statusBox.outerHTML,/正在发送研究请求/);
 waiting[1](json(pending()));await current;assert.match(await home.renderHome(state),/等待调度/);
 const stale=home.homeActions['research-now']();state.account_configuration.configuration.digest='2'.repeat(64);cap().configuration_digest='2'.repeat(64);await refresh();
 waiting[2](json({reused:true,status:'LIMITED_ANALYSIS_RUNNING',task_key:null,trade_eligible:false,orders_created:0}));await stale;assert.doesNotMatch(await home.renderHome(state),/有限研究正在处理中/);
});

test('existing ready full research still requests original wake and displays reuse as running',async()=>{
 await fresh('research-full');state.application.status='READY';state.application.research_team={};state.runtime.ledger.new_enabled=true;await refresh();
 assert.match(await home.renderHome(state),/data-act="research-now">请求研究/);
 reply=()=>json({status:'RUNNING',reused:true,round_key:'original-round'});await home.homeActions['research-now']();assert.match(await home.renderHome(state),/已有研究任务正在处理/);
});


test('research wake key binds account locally without exceeding the original command-key limit',async()=>{
 await fresh('a'.repeat(256));await home.homeActions['research-now']();const first=requests.at(-1).body.command_key;
 assert.ok(first.length<=256);await fresh('b'.repeat(256));await home.homeActions['research-now']();assert.notEqual(requests.at(-1).body.command_key,first);
 assert.deepEqual(Object.keys(requests.at(-1).body),['command_key']);
});

test('paused personal research uses its admission for guidance while formal tasks stay blocked', async () => {
  const perTaskGuidance = {
    execution_mode: 'PER_TASK_VALIDATION',
    global_model_qualification_required_for_personal_admission: false,
    primary_reason_code: null,
  };
  const personalState = makeState('research-guidance');
  personalState.scheduler.plan_state = 'PAUSED';
  personalState.runtime.ledger.paused = true;
  personalState.application.research_team = {};
  personalState.application.personal_research_admission = {
    schema: 'AQN-PERSONAL-RESEARCH-CONTROL/1', status: 'ADMISSIBLE',
    account_id: 'research-guidance', configuration_digest: digest, ledger_version: 1,
    intervention_epoch: 2, resume_candidate: true, requires_recheck: true,
    execution_mode: 'PER_TASK_VALIDATION', execution_authority: false,
    rights_status: 'UNKNOWN', reason_codes: [],
  };
  const controlsFor = async (state) => (await home.renderHome(state))
    .match(/<section class="terminal-control-summary">[\s\S]*?<\/section>/)?.[0] || '';
  const guidedState = { ...personalState,
    account_configuration: { ...personalState.account_configuration,
      configuration: { ...personalState.account_configuration.configuration, schema: 'AQN-PAPER-ACCOUNT-CONFIG/7' } },
    application: { ...personalState.application, recovery_summary: perTaskGuidance,
      reasons: ['MODEL_CAPABILITY_NOT_READY', 'PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED'] },
  };
  const guidedPause = await controlsFor(guidedState);
  assert.match(guidedPause, /<div class="terminal-block-reason">\s*\u5f53\u524d\u5df2\u6682\u505c.*\u4e2a\u4eba\u7814\u7a76/);
  assert.doesNotMatch(guidedPause, /\u8bf7\u6838\u5bf9\u672c\u8d26\u6237\u7ed1\u5b9a|\u6a21\u62df\u5df2\u5c31\u7eea/);
  assert.match(guidedPause, /<details class="workbench-details">.*\u6b63\u5f0f\u4efb\u52a1.*\u9010\u9879\u9a8c\u8bc1.*\u65e0\u6267\u884c\u6743\u9650/s);
  assert.match(guidedPause, /PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED/);
  assert.equal(guidedState.application.status, 'NOT_READY');
  assert.equal(guidedState.application.personal_research_admission.execution_authority, false);
  for (const [code, advice] of [
    ['PAPER_DAILY_SOURCE_RIGHTS_NOT_READY', /\u6838\u5bf9\u6765\u6e90\u7528\u9014/],
    ['TRUSTED_CLOCK_NOT_READY', /\u6388\u65f6\u670d\u52a1\u5668/],
  ]) {
    const html = await controlsFor({ ...guidedState,
      application: { ...guidedState.application, reasons: [code, ...guidedState.application.reasons],
        recovery_summary: { ...perTaskGuidance, primary_reason_code: code } } });
    assert.match(html, advice);
  }
  const strictPause = await controlsFor({ ...guidedState,
    account_configuration: { ...guidedState.account_configuration,
      configuration: { ...guidedState.account_configuration.configuration, schema: 'AQN-PAPER-ACCOUNT-CONFIG/6' } },
    application: { ...guidedState.application, recovery_summary: undefined, personal_research_admission: undefined },
  });
  assert.match(strictPause, /\u8bf7\u6838\u5bf9\u672c\u8d26\u6237\u7ed1\u5b9a/);
});

test('cold Home shows account preparation until the existing request settles', async () => {
  const { continueInitialPreparation } = await import('../src/aq_next/static/js/views/setup.js');
  const render = async (value) => (await home.renderHome(value))
    .match(/<section class="terminal-control-summary">[\s\S]*?<\/section>/)?.[0] || '';
  const cold = (account) => {
    const value = makeState(account);
    Object.assign(value, { stage: 'ACCOUNT_SETUP_NOT_READY', runtime: null, scheduler: null });
    Object.assign(value.account_configuration.configuration, {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/7', account_id: account,
      command_key: 'terminal:daily-configure-prepare:' + account,
    });
    return value;
  };

  const originalFetch = globalThis.fetch;
  let settle;
  let prepareCalls = 0;
  globalThis.fetch = async (url, init) => {
    if (url === '/api/workbench/prepare_paper_application') {
      prepareCalls++;
      return new Promise(resolve => { settle = resolve; });
    }
    return originalFetch(url, init);
  };
  try {
    state = cold('cold-ready');
    const preparation = continueInitialPreparation(state);
    const interim = await render(state);
    assert.match(interim, /\u6b63\u5728\u51c6\u5907\u8d26\u6237/);
    assert.doesNotMatch(interim, /\u8bf7\u6838\u5bf9\u672c\u8d26\u6237\u7ed1\u5b9a/);
    assert.match(await render(cold('other')), /\u8bf7\u6838\u5bf9\u672c\u8d26\u6237\u7ed1\u5b9a/);

    const ready = makeState('cold-ready');
    ready.account_configuration = state.account_configuration;
    ready.scheduler.plan_state = 'PAUSED';
    ready.application.recovery_summary = {
      execution_mode: 'PER_TASK_VALIDATION',
      global_model_qualification_required_for_personal_admission: false, primary_reason_code: null,
    };
    ready.application.personal_research_admission = {
      schema: 'AQN-PERSONAL-RESEARCH-CONTROL/1', status: 'ADMISSIBLE',
      account_id: 'cold-ready', configuration_digest: digest, ledger_version: 1, intervention_epoch: 2,
      resume_candidate: true, requires_recheck: true, execution_mode: 'PER_TASK_VALIDATION',
      execution_authority: false, rights_status: 'UNKNOWN', reason_codes: [],
    };
    state = ready;
    settle(json({ status: 'PREPARED_NOT_READY' }));
    await preparation;
    const paused = await render(state);
    assert.match(paused, /\u5f53\u524d\u5df2\u6682\u505c.*\u4e2a\u4eba\u7814\u7a76/);
    assert.doesNotMatch(paused, /\u6b63\u5728\u51c6\u5907\u8d26\u6237/);

    state = cold('cold-refused');
    const refused = continueInitialPreparation(state);
    assert.match(await render(state), /\u6b63\u5728\u51c6\u5907\u8d26\u6237/);
    state.application.reasons = ['TRUSTED_CLOCK_NOT_READY'];
    settle(json({ error: 'TRUSTED_CLOCK_NOT_READY' }, 409));
    await refused;
    const failed = await render(state);
    assert.match(failed, /\u6388\u65f6\u670d\u52a1\u5668/);
    assert.match(failed, /TRUSTED_CLOCK_NOT_READY/);
    assert.doesNotMatch(failed, /\u6b63\u5728\u51c6\u5907\u8d26\u6237/);
    state.application.reasons = ['MODEL_CAPABILITY_NOT_READY'];
    assert.match(await render(state), /\u8bf7\u6838\u5bf9\u672c\u8d26\u6237\u7ed1\u5b9a/);
    assert.equal(prepareCalls, 2);
  } finally {
    globalThis.fetch = originalFetch;
  }
});
