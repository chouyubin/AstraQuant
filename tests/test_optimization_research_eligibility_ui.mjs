import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
const filepath = '../src/aq_next/static/js/views/optimization.js';
const source = fs.readFileSync(new URL(filepath, import.meta.url), 'utf8');
let state = { account_setup: { account: { account_id: 'a' } } }, observer, reads = 0;
const notices = [], calls = [];
const sandbox = {
  getState: () => state, subscribe: callback => { observer = callback; },
  sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
  window: { confirm: () => true }, document: { getElementById: () => null, addEventListener() {} },
  esc: value => String(value ?? ''), retryCommandKey: () => 'same-command', completeCommandIntent() {},
  notice: (...args) => notices.push(args), refresh: async () => { reads += 1; return state; },
  post: (path, body) => new Promise((resolve, reject) => calls.push({ path, body, resolve, reject })),
};
vm.runInNewContext(source.replace(/^import .*$/gm, '').replace(/^export /gm, '') +
  '\nglobalThis.actions=optimizationActions;globalThis.ctx=context;globalThis.approvable=canApprove;globalThis.review=selectedOptimizationReviewIdentity;', sandbox);
const coverage = { research_execution: { mode: 'FIVE_ROLE_TEAM', completed_team_rounds: 1,
  rounds: [{ status: 'SUCCEEDED', run_status: 'COMPLETED', record_status: 'RECORDED', five_role_execution_completed: true }] } };
function batch() { return { schema: 'AQN-STRATEGY-OPTIMIZATION-BATCH/1', batch_id: 'OPT-'+'a'.repeat(24),
  account_id: 'a', status: 'WAITING_FOR_APPROVAL', intervals: [{ interval_id: 'one' }],
  candidates: [{ preset_digest: 'sha256:'+'b'.repeat(64), candidate_no: 0, selection: { allowed: true },
    results: [{ interval_id: 'one', status: 'COMPLETED', data_gap: [], coverage: structuredClone(coverage) }] }] }; }
const complete = batch();
assert.equal(sandbox.approvable(complete, complete.candidates[0]), true);
for (const replacement of [null, {}, {research_execution:{mode:'LEGACY_SINGLE_CLIENT'}},
  {research_execution:{...coverage.research_execution, rounds:[{status:'FAILED',run_status:'BLOCKED',five_role_execution_completed:false}]}},
  {research_execution:{...coverage.research_execution, completed_team_rounds:99}}]) {
  const missing = batch(); missing.candidates[0].results[0].coverage = replacement;
  assert.equal(sandbox.approvable(missing, missing.candidates[0]), false);
  missing.status='APPROVED_PENDING_ACTIVATION'; missing.selected_preset_digest=missing.candidates[0].preset_digest;
  sandbox.ctx(state).result=missing;
  assert.equal(sandbox.review(state),null,'old selection cannot start an optimized preview with unknown evidence');
}
const ctx=sandbox.ctx(state);ctx.result=complete;ctx.batchId=complete.batch_id;
const trigger = { getAttribute: name => name==='data-batch-id'?complete.batch_id:complete.candidates[0].preset_digest };
assert.throws(() => sandbox.actions['optimization-approve']({}, {getAttribute: name=>name==='data-batch-id'?'OPT-'+ 'f'.repeat(24):complete.candidates[0].preset_digest}), /读取结果/);
const pending = sandbox.actions['optimization-approve']({},trigger);
assert.equal(calls.length,1);
state={account_setup:{account:{account_id:'b'}}};observer(state);
state={account_setup:{account:{account_id:'a'}}};observer(state);
calls[0].reject(new Error('old account failure'));await pending;
assert.equal(notices.length,0);assert.equal(reads,0);
const pending2=sandbox.actions['optimization-approve']({},trigger);
calls[1].resolve({...complete,status:'APPROVED_PENDING_ACTIVATION',selected_preset_digest:complete.candidates[0].preset_digest});
await pending2;
assert.equal(notices.length,1);assert.match(notices[0][1],/候选尚未生效/);

// Execute original preview function; only its server transport is controlled.
const strategy=fs.readFileSync(new URL('../src/aq_next/static/js/views/strategy.js',import.meta.url),'utf8');
const fn=strategy.slice(strategy.indexOf('async function requestPresetPreview('),strategy.indexOf('\nasync function reviewSwitchDisposition('));
const previewCalls=[];
const previewSandbox={getState:()=>state,invalidateActivationPreviewForState(){},activationPreview:null,activationOutcomeUnknown:false,
  observePresetScope(){},presetScopeGeneration:1,previewRequestSequence:0,
  selectedPresetDigest:()=>complete.candidates[0].preset_digest,findPreset:()=>({}),presetAccountId:()=> 'a',
  presetSelectionIdentity:()=> 'identity',presetNotice:null,selectedOptimizationReviewIdentity:()=>({batch_id:complete.batch_id,preset_digest:complete.candidates[0].preset_digest}),
  previewPaperPresetActivation:async(...args)=>{previewCalls.push(args);return {};},stalePresetPreviewCode:()=>null,
  responseState:()=> 'REJECTED',clearActivationPreview(){},setPresetNotice(){},errorDescription:()=> 'controlled rejection',refresh:async()=>state};
vm.runInNewContext(fn+'\nglobalThis.preview=requestPresetPreview;',previewSandbox);
await previewSandbox.preview({},complete.candidates[0].preset_digest);
assert.equal(previewCalls[0][1].optimization_batch_id,complete.batch_id);
await previewSandbox.preview({});
assert.equal(previewCalls[1].length,1,'ordinary manual preset preview has no optimization context');
console.log('PASS: optimization evidence eligibility, stale approval context, and batch-bound optimized preview');
