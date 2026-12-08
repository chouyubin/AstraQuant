import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

globalThis.crypto ??= {randomUUID};
const saved=new Map();
globalThis.sessionStorage={
  getItem:key=>saved.get(key)??null,
  setItem:(key,value)=>saved.set(key,value),
  removeItem:key=>saved.delete(key),
};
globalThis.window={location:{hash:'#/strategy'},addEventListener(){}};
const batchId='OPT-'+'a'.repeat(24), field={value:batchId};
globalThis.document={
  getElementById:id=>id==='opt-batch'?field:null,
  querySelector:()=>null,querySelectorAll:()=>[],addEventListener(){},
};
const state={
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  readiness:null,scheduler:{},validation:null,
  application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},
  runtime:{ledger_capability:true,ledger:{new_enabled:false}},
  snapshots:[],results:[],resource_gaps:[],recovery_errors:[],
  account_setup:{status:'INITIALIZED',account:{account_id:'controlled-resume-a',initial_cash:'100000.00'}},
  account_configuration:{configuration:{}},strategy_workspace:{versions:[]},
};
let batch={
  schema:'AQN-STRATEGY-OPTIMIZATION-BATCH/1',account_id:'controlled-resume-a',batch_id:batchId,
  title:'Controlled resume',status:'BLOCKED',reason_code:'BACKTEST_REPORT_UNAVAILABLE',
  optimizations_used:2,max_optimizations:3,target_met:null,intervals:[],candidates:[],
};
const writes=[];
let failResume=false,holdResume=false,releaseResume=null;
globalThis.fetch=async(url,init={})=>{
  const response=value=>({ok:true,status:200,json:async()=>structuredClone(value)});
  if(url==='/api/workbench')return response(state);
  if(url==='/api/workbench/strategy_optimization_status')return response(batch);
  assert.equal(url,'/api/workbench/resume_strategy_optimization_batch','only original resume route may mutate');
  writes.push({url,body:JSON.parse(init.body)});
  if(failResume){failResume=false;throw new Error('controlled response lost');}
  if(holdResume)return new Promise(resolve=>{releaseResume=()=>resolve(response(batch));});
  return response(batch);
};
const {refresh,getError}=await import('../src/aq_next/static/js/terminal/store.js');
const {optimizationActions,renderOptimization}=await import('../src/aq_next/static/js/views/optimization.js');
const root={querySelector:selector=>selector==='#opt-batch'?field:null};
const html=()=>renderOptimization(state);
const resumeButton=()=>html().match(/<button[^>]*data-act="optimization-resume"[^>]*>/)?.[0];
const load=()=>optimizationActions['optimization-status'](root);
const resume=()=>optimizationActions['optimization-resume'](root);
assert.ok(await refresh(),getError()?.message);

assert.match(resumeButton(),/disabled/,'unread batch cannot be resumed');
await assert.rejects(resume(),/先读取/);
await load();
assert.match(resumeButton(),/disabled/,'legacy result without resume contract stays read-only');
assert.match(html(),/未提供可识别的继续条件/);
await assert.rejects(resume(),/继续条件/);
assert.equal(writes.length,0);

const modes={
  CONTINUE:'从原批次进度继续',
  READ_BACKTEST:'读取原回测任务的状态与报告，不重新提交该回测',
  REPLAY_PRESET:'按原创建命令核对或补齐初始预设',
  REUSE_PROPOSAL:'复用已保存提案补齐候选，不再次请求模型',
  REPLAY_SUBMISSION:'沿原回测请求标识核对或继续提交',
  RECORD_MODEL_OUTCOME:'仅将原模型请求记录为结果未明，保留调用与费用',
};
for(const [mode,message] of Object.entries(modes)){
  batch={...batch,resume:{allowed:true,mode,reason_code:'OPTIMIZATION_RESUME_READY'}};
  await load();
  assert.doesNotMatch(resumeButton(),/disabled/,`${mode} follows server permission`);
  assert.ok(html().includes(message));
}
assert.match(html(),/优化 2 \/ 3 次/);
assert.match(html(),/已有调用与费用不重置，未知费用仍待核对/);
assert.match(html(),/不代表本人选择或策略生效/);

batch={...batch,status:'RUNNING',resume:{allowed:true,mode:'RECORD_MODEL_OUTCOME',reason_code:'OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED'}};
await load();
assert.match(html(),/data-act="optimization-resume"[^>]*>记录中断结果<\/button>/);
assert.match(html(),/任务仍在运行时只读取状态/);
assert.match(html(),/不会再次请求模型或提交回测，可审阅已有完整候选/);
batch={...batch,status:'BLOCKED',resume:{allowed:false,mode:'NONE',reason_code:'OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED'}};
await resume();
assert.deepEqual(writes,[{url:'/api/workbench/resume_strategy_optimization_batch',body:{batch_id:batchId}}],
  'recording an interrupted model outcome uses only the original resume route and batch identity');
assert.match(resumeButton(),/disabled/,'recorded unknown outcome cannot proceed to model replay');
assert.match(html(),/不能重新发送/);
writes.length=0;

for(const [reason,message] of [
  ['OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED','不能重新发送'],
  ['OPTIMIZATION_RECOVERY_NOT_SAFE','不足以确认可以安全继续'],
  ['OPTIMIZATION_ARCHIVE_CAPACITY_REACHED','本批记录已接近可继续写入的上限，保留原结果，当前不能继续；可审阅已保存记录'],
  ['OPTIMIZATION_BATCH_FINISHED','无需继续计算'],
  ['OPTIMIZATION_STRATEGY_VERSION_MISMATCH','服务端未允许继续'],
  ['UNKNOWN<script>unsafe</script>','服务端未允许继续'],
]){
  batch={...batch,status:'FAILED',resume:{allowed:false,mode:'NONE',reason_code:reason}};
  await load();
  assert.match(resumeButton(),/disabled/);
  assert.ok(html().includes(message));
  await assert.rejects(resume());
}
assert.match(html(),/UNKNOWN&lt;script&gt;unsafe&lt;\/script&gt;/);
assert.doesNotMatch(html(),/<script>unsafe/);
assert.match(html(),/<details><summary>继续条件的诊断信息<\/summary>/);
for(const resumeContract of [
  {allowed:'true',mode:'CONTINUE',reason_code:'OPTIMIZATION_RESUME_READY'},
  {allowed:true,mode:'UNRECOGNIZED',reason_code:'OPTIMIZATION_RESUME_READY'},
  {allowed:true,mode:'CONTINUE'},
]){
  batch={...batch,resume:resumeContract};await load();
  assert.match(resumeButton(),/disabled/);
  await assert.rejects(resume());
}
assert.equal(writes.length,0,'blocked, unknown and malformed contracts send no mutation');

batch={...batch,status:'BLOCKED',resume:{allowed:true,mode:'READ_BACKTEST',reason_code:'OPTIMIZATION_RESUME_READ_BACKTEST'}};
await load();
field.value='OPT-'+'b'.repeat(24);
await assert.rejects(resume(),/编号与已读取结果不一致/);
field.value=batchId;
failResume=true;
await assert.rejects(resume(),/controlled response lost/);
assert.match(resumeButton(),/disabled/);
assert.match(html(),/上次继续请求的结果尚未确认，请先读取原批次结果/);
await assert.rejects(resume(),/尚未确认/);
assert.equal(writes.length,1,'lost response cannot be retried without reading original batch');

await load();
holdResume=true;
const pending=resume();
assert.match(resumeButton(),/disabled/);
assert.match(html(),/继续请求正在处理中/);
await assert.rejects(resume(),/正在处理中/);
assert.equal(writes.length,2,'in-flight resume remains single request');
batch={...batch,status:'RUNNING',resume:{allowed:true,mode:'CONTINUE',reason_code:'OPTIMIZATION_RESUME_READY'}};
releaseResume();await pending;holdResume=false;
assert.doesNotMatch(resumeButton(),/disabled/,'successful original response clears busy state before refresh');
assert.deepEqual(writes.map(write=>write.body),[{batch_id:batchId},{batch_id:batchId}]);

batch={...batch,batch_id:'OPT-'+'c'.repeat(24)};
await assert.rejects(resume(),/返回的批次不一致/);
assert.match(resumeButton(),/disabled/);
assert.equal(field.value,batchId,'mismatched resume response cannot replace original batch');
assert.match(html(),/尚未确认/);
batch={...batch,batch_id:batchId};await load();

state.account_setup.account.account_id='controlled-resume-b';
await refresh();
assert.match(resumeButton(),/disabled/);
assert.doesNotMatch(html(),/Controlled resume|优化 2 \/ 3 次/);
await assert.rejects(resume(),/先读取/);
assert.equal(writes.length,3,'another account cannot reuse the original recovery decision');
console.log('Controlled optimization resume UI PASS: server recovery modes, unsafe and unknown guards, original request, lost response, concurrent click, response identity, account isolation');
