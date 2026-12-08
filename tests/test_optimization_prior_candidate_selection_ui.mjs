import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';

globalThis.crypto??={randomUUID};
const saved=new Map();
globalThis.sessionStorage={getItem:key=>saved.get(key)??null,setItem:(key,value)=>saved.set(key,value),removeItem:key=>saved.delete(key)};
let confirmChoice=false,confirmations=0;
globalThis.window={location:{hash:'#/strategy'},addEventListener(){},confirm:()=>{confirmations++;return confirmChoice;}};
const batchId='OPT-'+'d'.repeat(24),digest='sha256:'+'d'.repeat(64),field={value:batchId};
globalThis.document={getElementById:id=>id==='opt-batch'?field:null,querySelector:()=>null,querySelectorAll:()=>[],addEventListener(){}};
const state={
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  readiness:null,scheduler:{},validation:null,
  application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},
  runtime:{ledger_capability:true,ledger:{new_enabled:false}},snapshots:[],results:[],resource_gaps:[],recovery_errors:[],
  account_setup:{status:'INITIALIZED',account:{account_id:'controlled-prior-candidate',initial_cash:'100000.00'}},
  account_configuration:{configuration:{}},strategy_workspace:{versions:[]},
};
const intervals=[{interval_id:'period-1',kind:'IN_SAMPLE'},{interval_id:'period-2',kind:'OUT_OF_SAMPLE'}];
const completedCandidate={
  candidate_no:0,preset_digest:digest,preset_version:1,field_diff:{},
  selection:{allowed:true,reason_code:'OPTIMIZATION_CANDIDATE_SELECTABLE'},
  results:intervals.map((row,index)=>({...row,status:'COMPLETED',data_gap:[],backtest_id:`original-${index}`,
    metrics:{return_pct:'2.1',max_drawdown_pct:'1.2'},
    fees:index===0?{report:{status:'REPORTED',total:'1.23',currency:'CNY'}}:null,
  })),
};
const proposalIssue=phase=>({status:'BLOCKED',phase,reason_code:phase==='MODEL_OUTCOME_UNRESOLVED'
  ?'OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED':'OPTIMIZATION_MODEL_PROPOSAL_FAILED'});
const makeBatch=phase=>({
  schema:'AQN-STRATEGY-OPTIMIZATION-BATCH/1',account_id:'controlled-prior-candidate',batch_id:batchId,
  title:'Controlled prior candidate',status:'BLOCKED',phase,reason_code:proposalIssue(phase).reason_code,
  optimizations_used:1,max_optimizations:3,target_met:false,intervals:structuredClone(intervals),
  candidates:[structuredClone(completedCandidate)],optimization_issue:proposalIssue(phase),
  resume:{allowed:false,mode:'NONE',reason_code:'OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED'},
  proposal_feedback:{supported_fields:['exclude_symbols'],unsupported_items:[],message:'Controlled proposal feedback'},
});
let batch=makeBatch('MODEL_PROPOSAL_FAILED');
const mutations=[];
globalThis.fetch=async(url,init={})=>{
  const response=value=>({ok:true,status:200,json:async()=>structuredClone(value)});
  if(url==='/api/workbench')return response(state);
  if(url==='/api/workbench/strategy_optimization_status')return response(batch);
  assert.equal(url,'/api/workbench/approve_strategy_optimization_candidate','selection cannot resume, create or activate');
  mutations.push({url,body:JSON.parse(init.body)});
  batch={...batch,status:'APPROVED_PENDING_ACTIVATION',phase:'USER_SELECTED',reason_code:null,
    selected_preset_digest:digest,candidates:batch.candidates.map(candidate=>({...candidate,
      selection:{allowed:false,reason_code:'OPTIMIZATION_CANDIDATE_NOT_READY_FOR_APPROVAL'},
    })),
  };
  return response(batch);
};
const {refresh,getError}=await import('../src/aq_next/static/js/terminal/store.js');
const {optimizationActions,renderOptimization,selectedOptimizationReviewIdentity}=await import('../src/aq_next/static/js/views/optimization.js');
const root={querySelector:selector=>selector==='#opt-batch'?field:null};
const trigger={getAttribute:name=>name==='data-preset-digest'?digest:null};
const load=()=>optimizationActions['optimization-status'](root);
const choose=()=>optimizationActions['optimization-approve'](root,trigger);
const html=()=>renderOptimization(state);
const chooseButton=()=>html().match(/<button[^>]*data-act="optimization-approve"[^>]*>/)?.[0];
assert.ok(await refresh(),getError()?.message);

for(const phase of ['MODEL_PROPOSAL_FAILED','MODEL_OUTCOME_UNRESOLVED']){
  batch=makeBatch(phase);await load();
  assert.ok(chooseButton(),'a failed later proposal no longer hides prior candidates');
  assert.doesNotMatch(chooseButton(),/disabled/,'explicit server selection plus complete original results enables choice');
  assert.match(html(),/仅在服务端允许时可由本人选择/);
  assert.match(html(),/不会清除原失败、未知调用或费用记录，也不表示模型已恢复/);
  assert.doesNotMatch(html(),/仅供回看，本批不能采用/);
  assert.match(html(),phase==='MODEL_OUTCOME_UNRESOLVED'?/请求结果尚未确认，不能重新发送原请求/:/新提案未成功/);
  assert.match(html(),/1.23 CNY/);
  const before=mutations.length;
  confirmChoice=false;await choose();
  assert.equal(mutations.length,before,'user cancelling choice sends nothing');
  confirmChoice=true;await choose();
  assert.equal(mutations.length,before+1);
  assert.equal(mutations.at(-1).body.batch_id,batchId);
  assert.equal(mutations.at(-1).body.preset_digest,digest);
  assert.equal(typeof mutations.at(-1).body.command_key,'string');
  assert.deepEqual(selectedOptimizationReviewIdentity(state),{account_id:'controlled-prior-candidate',batch_id:batchId,preset_digest:digest});
  assert.match(html(),/data-preset-action="preview-optimized"/,'selection still requires original activation preview');
  assert.match(html(),/已保存本人选择，生效状态待核对/);
  assert.match(html(),/保留的优化问题/);
  assert.ok(html().includes(phase),'original issue persists after selecting the earlier candidate');
  assert.match(html(),/1.23 CNY/,'original reported fees survive selection');
  assert.match(html(),/未知费用仍待核对/);
  assert.match(chooseButton(),/disabled/);
  assert.throws(choose,/服务端允许且全部区间完整/,'selected snapshot cannot choose again');
}

const invalidCandidates=[
  {...completedCandidate,selection:{allowed:false,reason_code:'OPTIMIZATION_CANDIDATE_NOT_READY_FOR_APPROVAL'}},
  {...completedCandidate,selection:null},
  {...completedCandidate,selection:{allowed:'true',reason_code:'OPTIMIZATION_CANDIDATE_SELECTABLE'}},
  {...completedCandidate,results:completedCandidate.results.slice(0,1)},
  {...completedCandidate,results:[completedCandidate.results[0],completedCandidate.results[0]]},
  {...completedCandidate,results:[completedCandidate.results[0],{...completedCandidate.results[1],interval_id:'foreign-period'}]},
  {...completedCandidate,results:[completedCandidate.results[0],{...completedCandidate.results[1],status:'FAILED'}]},
  {...completedCandidate,results:[completedCandidate.results[0],{...completedCandidate.results[1],data_gap:['MISSING_HISTORY']}]},
];
const countBeforeInvalid=mutations.length,confirmsBeforeInvalid=confirmations;
for(const candidate of invalidCandidates){
  batch={...makeBatch('MODEL_PROPOSAL_FAILED'),candidates:[structuredClone(candidate)]};await load();
  assert.match(chooseButton(),/disabled/);
  assert.throws(choose,/服务端允许且全部区间完整/);
}
batch={...makeBatch('MODEL_PROPOSAL_FAILED'),intervals:[],candidates:[{...structuredClone(completedCandidate),results:[]}]};await load();
assert.match(chooseButton(),/disabled/,'empty result arrays are not complete evidence');
assert.throws(choose);
assert.equal(mutations.length,countBeforeInvalid);
assert.equal(confirmations,confirmsBeforeInvalid,'invalid evidence cannot open user confirmation');

batch={...makeBatch('MODEL_PROPOSAL_FAILED'),status:'WAITING_FOR_APPROVAL'};
delete batch.candidates[0].selection;await load();
assert.match(chooseButton(),/disabled/,'status alone cannot supply missing server selection permission');
batch={...makeBatch('MODEL_PROPOSAL_FAILED'),optimization_issue:{status:'BLOCKED',phase:'FUTURE<script>',reason_code:'UNKNOWN<script>'}};
await load();
assert.match(html(),/当前结果未说明该问题已解决/);
assert.match(html(),/FUTURE&lt;script&gt;/);
assert.match(html(),/UNKNOWN&lt;script&gt;/);
assert.doesNotMatch(html(),/<script>/);
assert.equal(mutations.length,2);
console.log('Controlled prior-candidate selection UI PASS: later proposal failure and unknown outcome, explicit permission, exact complete intervals, user choice only, preserved issue and fees, preview still required');
