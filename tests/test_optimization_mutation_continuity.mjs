import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {test} from 'node:test';

const source=fs.readFileSync(new URL('../src/aq_next/static/js/views/optimization.js',import.meta.url),'utf8')
  .replace(/^import .*$/gm,'').replace(/^export /gm,'');
const id='OPT-'+'a'.repeat(24), other='OPT-'+'b'.repeat(24);
const state=(account='a',digest='d'.repeat(64))=>({account_setup:{account:{account_id:account,initial_cash:'1000.00'}},
  account_configuration:{configuration:{digest,strategy_version:'V1'}},
  strategy_workspace:{strategy:{strategy_id:'STRAT-DEFAULT',versions:[{strategy_id:'STRAT-DEFAULT',version_id:'V1'}]}},
  strategy_optimization:{capabilities:{strategy_version_binding:true}}});
const batch=(batchId=id)=>({schema:'AQN-STRATEGY-OPTIMIZATION-BATCH/1',account_id:'a',batch_id:batchId,
  status:'BLOCKED',resume:{allowed:true,mode:'READ_BACKTEST',reason_code:'OPTIMIZATION_RESUME_READ_BACKTEST'},candidates:[]});
function harness(storage=new Map()) {
  let current=state(),observer,batchField=id,confirmation=true;
  const calls=[],notices=[],completed=[];
  const values={'opt-title':'Original goal','opt-goal':'Controlled goal','opt-symbols':'600519.SH','opt-cash':'1000.00',
    'opt-data':'IFIND','opt-return':'1','opt-drawdown':'10','opt-strategy-version':'V1',
    'opt-start-0':'2026-01-01','opt-end-0':'2026-01-31','opt-kind-0':'IN_SAMPLE',
    'opt-start-1':'2026-02-01','opt-end-1':'2026-02-28','opt-kind-1':'OUT_OF_SAMPLE'};
  const sandbox={console,getState:()=>current,subscribe:fn=>{observer=fn;},
    esc:v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;'),notice:(...args)=>notices.push(args),refresh:async()=>current,
    mutate:()=>{throw new Error('generic mutate may publish a stale notification');},
    sessionStorage:{getItem:key=>storage.get(key)??null,setItem:(key,value)=>storage.set(key,value),removeItem:key=>storage.delete(key)},
    document:{getElementById:()=>null,addEventListener(){}},
    window:{confirm:()=>confirmation},
    post:(...args)=>new Promise((resolve,reject)=>calls.push({args,resolve,reject})),
    retryCommandKey:(intent,body)=>intent+':'+JSON.stringify(body),completeCommandIntent:(...args)=>completed.push(args),
  };
  vm.createContext(sandbox);vm.runInContext(source,sandbox);observer(current);
  const root={querySelector:selector=>({value:selector==='#opt-batch'?batchField:values[selector.slice(1)]??'',checked:true})};
  const ctx=()=>sandbox.context(current);
  ctx().confirmedChoiceIdentity=sandbox.strategyChoiceIdentity(current,'','V1');
  return {calls,notices,completed,storage,ctx,sandbox,root,values,state:()=>current,
    actions:vm.runInContext('optimizationActions',sandbox),confirm:value=>{confirmation=value;},
    create:()=>sandbox.submitOptimizationCreate(root),
    resume:()=>sandbox.submitOptimizationResume(root),
    read:(target=id)=>{batchField=target;return sandbox.perform('strategy_optimization_status',{batch_id:target},'read');},
    switchTo:next=>{current=next;observer(next);},
  };
}
for(const scope of ['account','configuration'])for(const outcome of ['success','error']) {
  test(`create ${scope} A-B-A ignores late ${outcome} and preserves the current same-command retry`,async()=>{
    const h=harness(),old=h.create(),original=h.calls[0].args;
    h.switchTo(scope==='account'?state('b'):state('a','e'.repeat(64)));h.switchTo(state());
    const newer=h.create();assert.deepEqual(h.calls[1].args,original);
    if(outcome==='success')h.calls[0].resolve(batch());else h.calls[0].reject(Object.assign(new Error('old refusal'),{status:400}));
    await old;
    assert.equal(h.ctx().result,null);assert.equal(h.ctx().createSubmitting,true);
    assert.equal(h.ctx().createOutcomeUnknown,true);assert.equal(h.completed.length,0);assert.equal(h.notices.length,0);
    h.calls[1].resolve(batch(other));await newer;
    assert.equal(h.ctx().result.batch_id,other);assert.equal(h.ctx().createOutcomeUnknown,false);
    assert.equal(h.notices.length,1);
  });
  test(`resume ${scope} A-B-A ignores late ${outcome}; explicit reread precedes another resume`,async()=>{
    const h=harness(),read=h.read();h.calls[0].resolve(batch());await read;
    const old=h.resume();
    h.switchTo(scope==='account'?state('b'):state('a','e'.repeat(64)));h.switchTo(state());
    await assert.rejects(h.resume(),/先读取/);
    const reread=h.read();h.calls[2].resolve(batch());await reread;
    const newer=h.resume();
    if(outcome==='success')h.calls[1].resolve(batch(other));else h.calls[1].reject(new Error('old response lost'));
    await old;
    assert.equal(h.ctx().batchId,id);assert.equal(h.ctx().resumeSubmitting,true);
    assert.equal(h.ctx().resumeReadRequired,true);assert.equal(h.notices.length,0);
    h.calls[3].resolve(batch());await newer;
    assert.equal(h.ctx().resumeSubmitting,false);assert.equal(h.ctx().resumeReadRequired,false);
    assert.equal(h.notices.length,1);
  });
}
test('explicit read supersedes an in-flight create without forgetting its original unknown request',async()=>{
  const h=harness(),old=h.create(),body=h.ctx().createPendingBody;
  const read=h.read(other);h.calls[1].resolve(batch(other));await read;
  h.calls[0].resolve(batch());await old;
  assert.equal(h.ctx().batchId,other);assert.equal(h.ctx().createOutcomeUnknown,true);
  assert.deepEqual(h.ctx().createPendingBody,body);assert.equal(h.ctx().createSubmitting,false);
  assert.equal(h.notices.length,0);assert.equal(h.completed.length,0);
});

const feedbackEvidence=()=>({
  schema:'AQN-PAPER-FEEDBACK-EVIDENCE/1',account_id:'a',strategy_version:'V1',
  configuration_digest:'sha256:'+'d'.repeat(64),evidence_digest:'sha256:'+'c'.repeat(64),
  authority:'OBSERVATION_ONLY_REQUIRES_USER_APPROVAL',improvement:'NOT_EVALUATED',realized_pnl:null,
  review:{review_id:'AR-1',date:'2026-11-13'},
  summary:{summary_id:'STRATSUM-1',status:'PARTIAL'},
  research:{run_id:'run-1',data_origin:'OBSERVED_FREE',completed_at:'2026-11-13T07:00:00Z',
    intents:[{instrument_id:'CN.SH.600000',action:'BUY'}]},
  summary_source_reference_status:'UNKNOWN',
  fills:[{order_id:'order-1',instrument_id:'CN.SH.600000',side:'BUY',quantity:100,price:'10.4',fees:null,occurred_at:'2026-11-13T07:01:00Z'}],
});
const feedbackBatch=()=>({...batch(),mode:'PAPER_FEEDBACK',title:'Paper <unsafe>',strategy_version:'V1',
  status:'WAITING_FOR_APPROVAL',paper_feedback:feedbackEvidence(),optimizations_used:1,max_optimizations:1,
  resume:{allowed:false,mode:'REUSE_DURABLE_PAPER_FEEDBACK',reason_code:'OPTIMIZATION_BATCH_FINISHED'},
  intervals:[],target_met:null,candidates:[{candidate_no:0,preset_version:2,preset_digest:'sha256:'+'f'.repeat(64),
    improvement:'NOT_EVALUATED',evidence_refs:{review_id:'AR-1',summary_id:'STRATSUM-1',run_id:'run-1'},
    selection:{allowed:true,reason_code:'OPTIMIZATION_CANDIDATE_SELECTABLE'},results:[],
    field_diff:{research_universe_max:{before:{present:true,value:8},after:{present:true,value:4}}}}]});
const reviewPage=(account='a')=>({reports:[{schema:'AQN-ACCOUNT-DAILY-REVIEW/1',account_id:account,
  review_id:'AR-1',date:'2026-11-13',revision:1,status:'PARTIAL',
  sections:{strategy_and_research:{runs:[{run_id:'run-1',status:'COMPLETED',strategy_version:'V1'}]}}}],next_cursor:null});
const summaryPage=()=>({summaries:[{schema_id:'AQN-STRATEGY-SUMMARY/1',account_id:'a',summary_id:'STRATSUM-1',
  status:'PARTIAL',period:{start_date:'2026-11-13',end_date:'2026-11-13'},
  strategy_groups:[{strategy_version:'V1',research_runs:[{run_id:'run-1',binding_status:'EXACT_ACCOUNT_BOUND'}]}]}],next_cursor:null});
async function loadFeedback(h,goal=null) {
  const reading=goal?h.sandbox.readHomePaperFeedbackSources(goal):h.actions['paper-feedback-read-sources']();
  const calls=h.calls.slice(-2);
  assert.equal(calls[0].args[0],'/api/workbench/account_review_list');
  assert.equal(calls[1].args[0],'/api/workbench/strategy_summary_list');
  assert.equal(JSON.stringify(calls[0].args[1]),JSON.stringify({limit:20,cursor:null}));
  calls[0].resolve(reviewPage());calls[1].resolve(summaryPage());await reading;
  assert.equal(h.ctx().paperFeedback.form.review_id,'AR-1','the newest structurally matching saved review is selected by default');
  assert.equal(h.ctx().paperFeedback.form.summary_id,'STRATSUM-1','the matching saved summary is selected by default');
  assert.equal(h.ctx().paperFeedback.form.run_id,'run-1','the exact bound completed research run is selected by default');
  for(const [field,value] of Object.entries({title:'Paper <unsafe>',
    review:h.ctx().paperFeedback.form.review_id,summary:h.ctx().paperFeedback.form.summary_id,
    run:h.ctx().paperFeedback.form.run_id})) {
    const id='paper-feedback-'+field;h.values[id]=value;
    h.sandbox.handlePaperFeedbackFormEdit({type:'change',target:{id,value,closest:()=>h.root}});
  }
}
test('paper feedback main flow reads original evidence, keeps unknowns, and requires separate user selection',async()=>{
  const h=harness(),render=()=>h.sandbox.renderOptimization(h.state(),{mode:'PAPER_FEEDBACK'});
  let html=render();assert.match(html,/WAITING_OBSERVATION/);assert.match(html,/不执行历史回测/);
  assert.match(html,/提交时会重新核验账户与证据/);
  assert.match(html,/先确认创建候选，再查看变更差异/);
  assert.doesNotMatch(html,/原 owner/);
  assert.match(html,/持仓未知单位 \/ 单笔未知/,'missing risk values stay unknown');
  h.state().account_configuration.configuration.risk_envelope={max_position_lots:5,max_cash_fraction:'0.20'};
  assert.match(render(),/持仓5单位 \/ 单笔20%/);
  assert.equal(h.calls.length,0,'rendering is read-only and never submits model or financial commands');
  await assert.rejects(h.actions['paper-feedback-create'](h.root),/候选名称|WAITING_OBSERVATION/);
  await loadFeedback(h);
  const request=h.sandbox.paperFeedbackRequest(h.root);
  assert.deepEqual(JSON.parse(JSON.stringify(request)),{mode:'PAPER_FEEDBACK',title:'Paper <unsafe>',user_confirmed:true,
    evidence:{review_id:'AR-1',summary_id:'STRATSUM-1',run_id:'run-1'}});
  const creating=h.actions['paper-feedback-create'](h.root);h.calls.at(-1).resolve(feedbackBatch());await creating;
  html=render();assert.match(html,/Paper &lt;unsafe&gt;/);assert.doesNotMatch(html,/Paper <unsafe>/);
  assert.match(html,/NOT_EVALUATED/);assert.match(html,/UNKNOWN/);assert.match(html,/PARTIAL/);
  assert.match(html,/候选收益、回撤与已实现盈亏未知/);assert.doesNotMatch(html,/达到本批目标|12.3%/);
  assert.match(html,/<td>8<\/td><td>4<\/td>/);assert.match(html,/AR-1.*STRATSUM-1.*run-1/);
  assert.ok(!h.calls.some(c=>/approve|activate|backtest|generate/.test(c.args[0])));
  const b=h.ctx().result,c=b.candidates[0];
  assert.equal(h.sandbox.selectedOptimizationPreset(h.state()),null);
  const trigger={getAttribute:key=>({'data-preset-digest':c.preset_digest,'data-batch-id':b.batch_id})[key]};
  h.confirm(false);const before=h.calls.length;await h.actions['optimization-approve'](h.root,trigger);
  assert.equal(h.calls.length,before);
  h.confirm(true);const choosing=h.actions['optimization-approve'](h.root,trigger);
  assert.equal(h.calls.at(-1).args[0],'/api/workbench/approve_strategy_optimization_candidate');
  const approved={...feedbackBatch(),status:'APPROVED_PENDING_ACTIVATION',selected_preset_digest:c.preset_digest};
  approved.candidates[0].selection.allowed=false;
  h.calls.at(-1).resolve(approved);await choosing;
  assert.deepEqual(JSON.parse(JSON.stringify(h.sandbox.selectedOptimizationReviewIdentity(h.state()))),
    {account_id:'a',batch_id:id,preset_digest:c.preset_digest});
  assert.match(render(),/data-preset-action="preview-optimized"/);
  assert.ok(!h.calls.some(c=>/activate|start_paper|backtest/.test(c.args[0])),'selection never activates');
  h.switchTo(state('b'));assert.doesNotMatch(render(),/Paper &lt;unsafe&gt;|AR-1|STRATSUM-1/);
  assert.equal(h.sandbox.selectedOptimizationPreset(h.state()),null);
});
test('Home saved change text is visible and its account-bound reference is included in PAPER_FEEDBACK create',async()=>{
  const h=harness(),requestId='HOME-'+'a'.repeat(64),goalText='请把下轮研究收窄到已保存研究覆盖的核心方向。';
  const reference={schema:'AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1',account_id:'a',request_id:requestId};
  h.state().strategy_workspace.messages=[
    {sender_type:'USER',request_id:requestId,content:goalText},
    {sender_type:'AGENT',request_id:requestId+':assistant',content:'已记录。',
      evidence:{home_conversation:{origin:'MODEL',response:{strategy_feedback_requested:true,
        strategy_feedback_reference:reference}}}},
  ];
  await loadFeedback(h,{reference,text:goalText,required:true});
  let html=h.sandbox.renderOptimization(h.state(),{mode:'PAPER_FEEDBACK',feedbackGoal:{reference,text:goalText,required:true}});
  assert.match(html,/本次变更目标（来自已保存的首页对话）/);
  assert.match(html,/请把下轮研究收窄到已保存研究覆盖的核心方向。/);
  assert.match(html,/<option value="AR-1" selected>/);
  assert.match(html,/<option value="STRATSUM-1" selected>/);
  assert.match(html,/<option value="run-1" selected>/);
  assert.doesNotMatch(html,/id="paper-feedback-batch"/,'Home does not ask users to type a batch ID');
  const request=h.sandbox.paperFeedbackRequest(h.root);
  assert.deepEqual(JSON.parse(JSON.stringify(request)),{
    mode:'PAPER_FEEDBACK',title:'Paper <unsafe>',user_confirmed:true,
    evidence:{review_id:'AR-1',summary_id:'STRATSUM-1',run_id:'run-1'},goal_reference:reference,
  });
  const creating=h.actions['paper-feedback-create'](h.root);h.calls.at(-1).resolve(feedbackBatch());await creating;
  assert.equal(h.calls.at(-1).args[1].goal_reference.request_id,requestId);
  assert.equal(h.calls.at(-1).args[1].mode,'PAPER_FEEDBACK');
});
test('paper feedback mode alone, missing or foreign refs and server refusal never authorize selection',()=>{
  const h=harness(),valid=feedbackBatch();
  for(const change of [
    b=>{delete b.paper_feedback;},b=>{b.paper_feedback.account_id='b';},
    b=>{b.paper_feedback.research.data_origin='SYNTHETIC';},
    b=>{b.paper_feedback.evidence_digest='UNKNOWN';},b=>{b.candidates[0].evidence_refs.run_id='other';},
    b=>{b.candidates[0].selection.allowed=false;},b=>{b.candidates[0].selection.allowed='true';},
  ]) {
    const b=structuredClone(valid);change(b);assert.equal(h.sandbox.canApprove(b,b.candidates[0]),false);
  }
  assert.equal(h.sandbox.canApprove({intervals:[]},{selection:{allowed:true},results:[]}),false,
    'the legacy backtest branch retains its original execution evidence gate');
});
test('paper feedback lost create response survives reload with one exact request and no unsafe retry',async()=>{
  const h=harness();await loadFeedback(h);
  const create=h.actions['paper-feedback-create'](h.root),original=h.calls.at(-1).args;
  h.calls.at(-1).reject(new Error('raw exception <secret-shaped-content>'));
  await assert.rejects(create,/raw exception/);
  const errorHtml=h.sandbox.renderOptimization(h.state(),{mode:'PAPER_FEEDBACK'});
  assert.match(errorHtml,/PAPER_FEEDBACK_REQUEST_FAILED/);assert.doesNotMatch(errorHtml,/secret-shaped-content/);
  const reopened=harness(h.storage),retry=reopened.actions['paper-feedback-create'](reopened.root);
  assert.equal(JSON.stringify(reopened.calls[0].args),JSON.stringify(original),
    'reload retries the identical wire request across isolated VM realms');
  reopened.calls[0].resolve(feedbackBatch());await retry;
  assert.equal(reopened.ctx().createOutcomeUnknown,false);
  const changed=harness(h.storage); // A fresh unresolved request is tested below.
  await loadFeedback(changed);const pending=changed.actions['paper-feedback-create'](changed.root);
  changed.switchTo(state('a','e'.repeat(64)));
  await assert.rejects(changed.actions['paper-feedback-create'](changed.root),/配置身份未知或已变化/);
  changed.calls.at(-1).reject(new Error('lost'));await pending;
});
test('paper feedback evidence read rejects foreign pages and stale A-B-A responses',async()=>{
  const h=harness(),reading=h.actions['paper-feedback-read-sources']();
  h.calls[0].resolve(reviewPage('b'));h.calls[1].resolve(summaryPage());await reading;
  assert.match(h.sandbox.renderOptimization(h.state(),{mode:'PAPER_FEEDBACK'}),/PAPER_FEEDBACK_INDEX_INVALID/);
  assert.equal(h.ctx().paperFeedback.loaded,false);
  const old=h.actions['paper-feedback-read-sources']();h.switchTo(state('b'));h.switchTo(state());
  h.calls[2].resolve(reviewPage());h.calls[3].resolve(summaryPage());await old;
  assert.equal(h.ctx().paperFeedback,null,'stale source pages cannot repopulate an account after scope changes');
  assert.match(h.sandbox.renderOptimization(h.state(),{mode:'PAPER_FEEDBACK'}),/WAITING_OBSERVATION/);
});
test('paper feedback resumes only the original server-authorized durable proposal and refuses unknown model outcomes',async()=>{
  const h=harness(),b={...feedbackBatch(),status:'BLOCKED',candidates:[],
    resume:{allowed:true,mode:'REUSE_DURABLE_PAPER_FEEDBACK',reason_code:'PAPER_FEEDBACK_UNAVAILABLE'}};
  h.sandbox.accept(h.state(),b);h.values['paper-feedback-batch']=id;
  const resuming=h.actions['paper-feedback-resume'](h.root);
  assert.equal(h.calls[0].args[0],'/api/workbench/resume_strategy_optimization_batch');
  assert.equal(JSON.stringify(h.calls[0].args[1]),JSON.stringify({batch_id:id}));
  h.calls[0].resolve(feedbackBatch());await resuming;
  const unknown={...b,resume:{allowed:false,mode:'REUSE_DURABLE_PAPER_FEEDBACK',reason_code:'OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED'}};
  h.sandbox.accept(h.state(),unknown);
  await assert.rejects(h.actions['paper-feedback-resume'](h.root),/不能重新发送/);
  assert.equal(h.calls.length,1,'the UI never resends an unknown model request or creates a replacement batch');
});
test('changed configuration and legacy pending storage never acquire new retry identity',async()=>{
  const h=harness(),old=h.create();
  const saved=h.storage.get('aqn:optimization-create-pending:a');
  h.switchTo(state('a','e'.repeat(64)));
  await assert.rejects(h.create(),/配置身份未知或已变化/);
  h.calls[0].reject(new Error('lost'));await old;
  assert.equal(h.storage.get('aqn:optimization-create-pending:a'),saved);
  const legacy=JSON.parse(saved);delete legacy.configuration_scope;
  const storage=new Map([['aqn:optimization-create-pending:a',JSON.stringify(legacy)]]);
  const reopened=harness(storage);await assert.rejects(reopened.create(),/配置身份未知或已变化/);
  assert.equal(reopened.calls.length,0);assert.equal(reopened.ctx().createOutcomeUnknown,true);
  const exact=harness(h.storage),retry=exact.create();assert.equal(exact.calls[0].args[1].command_key,h.calls[0].args[1].command_key);
  exact.calls[0].resolve(batch());await retry;
  assert.equal(exact.ctx().createOutcomeUnknown,false);
});
test('explicit reread keeps continuation blocked until a current status succeeds',async()=>{
  const h=harness(),initial=h.read();h.calls[0].resolve(batch());await initial;
  const reading=h.read();await assert.rejects(h.resume(),/先读取/);
  h.calls[1].reject(new Error('current read failed'));await assert.rejects(reading,/current read failed/);
  await assert.rejects(h.resume(),/先读取/);
  const next=h.read();h.calls[2].resolve(batch());await next;
  assert.equal(h.ctx().resumeReadRequired,false);
  assert.ok(h.calls.every(call=>call.args[0].endsWith('strategy_optimization_status')));
});
