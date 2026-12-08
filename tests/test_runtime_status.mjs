import assert from 'node:assert/strict';
import { SCHEDULER_HEARTBEAT_MAX_AGE_MS, STATUS_MAX_AGE_MS, classifyRuntimeStatus, renderRuntimeStatus, personalResearchControlFor } from '../src/aq_next/static/js/terminal/runtime-status.js';

const now = Date.parse('2026-09-22T07:00:00.000Z');
const base = {
  user_paper_uat: 'NOT_READY',
  application: { status: 'READY', scheduler_worker: { running: true } },
  runtime: { ledger: { new_enabled: true } },
  scheduler: {
    plan_state: 'ACTIVE', process_state: 'RUNNING',
    clock_upper_watermark: '2026-09-22T07:00:00.000Z',
    next_run_at: '2026-09-23T09:45:00+08:00', last_run_at: '2026-09-22T14:51:01+08:00',
    last_task: { status: 'SUCCEEDED', task_key: 'paper-task-last' },
  },
};
const activity = { worker_running: true, updated_at: new Date(now).toISOString(), current: null };
const fresh = { now, refreshedAt: now, activity, activityRefreshedAt: now };
const personalControl = {
  schema: 'AQN-PERSONAL-RESEARCH-CONTROL/1', status: 'ADMISSIBLE', resume_candidate: true,
  account_id: 'personal-test', configuration_digest: 'c'.repeat(64), ledger_version: 2, intervention_epoch: 1,
  requires_recheck: true, execution_authority: false, execution_mode: 'PER_TASK_VALIDATION', rights_status: 'UNKNOWN', reason_codes: [],
};
const personal = {
  ...base, account_setup: { account: { account_id: 'personal-test' } },
  account_configuration: { configuration: { digest: 'c'.repeat(64) } },
  runtime: { ledger_capability: true, ledger: { account_id: 'personal-test', version: 2, new_enabled: false } },
  application: { ...base.application, mode: 'PAPER', status: 'NOT_READY', broker_capability: false, live_capability: false,
    personal_research_admission: personalControl },
};
assert.equal(classifyRuntimeStatus(personal, fresh).code, 'PERSONAL_RESEARCH_ONLY');
const enabledPersonal = { ...personal, runtime: { ...personal.runtime, ledger: { ...personal.runtime.ledger, new_enabled: true } } };
assert.equal(classifyRuntimeStatus(enabledPersonal, fresh).code, 'PERSONAL_TASK_VALIDATION');
assert.equal(personal.application.status, 'NOT_READY', 'a display projection never upgrades global qualification');
assert.match(renderRuntimeStatus(enabledPersonal, fresh), /已启用，仍须逐任务校验/);
for (const candidate of [null, { ...personalControl, status: 'UNKNOWN' }, { ...personalControl, resume_candidate: 1 },
  { ...personalControl, account_id: 'other' }, { ...personalControl, configuration_digest: 'd'.repeat(64) },
  { ...personalControl, ledger_version: 3 }, { ...personalControl, intervention_epoch: null },
  { ...personalControl, execution_authority: true }, { ...personalControl, reason_codes: ['REVOKED'] }]) {
  const unbound = { ...enabledPersonal, application: { ...personal.application, personal_research_admission: candidate } };
  assert.equal(personalResearchControlFor(unbound), null);
  assert.equal(classifyRuntimeStatus(unbound, fresh).code, 'NOT_READY');
}
for (const [patch, expected] of [
  [{ scheduler: { ...personal.scheduler, plan_state: 'PAUSED' } }, 'PAUSED'],
  [{ scheduler: { ...personal.scheduler, plan_state: 'STOPPED', emergency_stop: { reason: 'test' } } }, 'EMERGENCY_STOP'],
  [{ runtime: { ...personal.runtime, ledger: { ...personal.runtime.ledger, hard_lock: true } } }, 'RECOVERY_REQUIRED'],
]) assert.equal(classifyRuntimeStatus({ ...personal, ...patch }, fresh).code, expected);
assert.equal(classifyRuntimeStatus(personal, { ...fresh, activity: { ...activity, last_error: '<owner-failed>' } }).code, 'WORKER_ERROR');
assert.match(renderRuntimeStatus(personal, { ...fresh, activity: { ...activity, last_error: '<owner-failed>' } }), /&lt;owner-failed&gt;/);
assert.equal(classifyRuntimeStatus(personal, { ...fresh, activity: null }).code, 'UNCONFIRMED');
assert.equal(classifyRuntimeStatus(personal, { ...fresh, activity: { ...activity, worker_running: false } }).code, 'NOT_STARTED');
for (const phase of ['RUNNING', 'QUEUED']) {
  const pendingActivity = {...activity, current: {phase, operation: 'SCHEDULER_TICK', elapsed_seconds: 3}};
  assert.equal(classifyRuntimeStatus(null, {...fresh, activity: pendingActivity}).code, 'DISCONNECTED',
    'an activity response alone cannot identify the current account as running');
  assert.equal(classifyRuntimeStatus(base, {...fresh, error: new Error('offline'), activity: pendingActivity}).code,
    'DISCONNECTED', 'a failed account read is not hidden by older activity');
}

assert.equal(classifyRuntimeStatus(base, fresh).code, 'WAITING', 'an active worker can wait for tomorrow after close');
assert.equal(classifyRuntimeStatus({ ...base, runtime:{ledger:{new_enabled:true,hard_lock:true}} }, fresh).code, 'RECOVERY_REQUIRED', 'a live worker never hides a locked ledger');
assert.equal(classifyRuntimeStatus(base, { ...fresh, activity: { ...activity, current: { phase: 'RUNNING', operation: 'SCHEDULER_TICK', elapsed_seconds: 65 } }, refreshedAt: now - 70000 }).code, 'EXECUTING', 'slow research stays visible while the full account read is locked');
assert.equal(classifyRuntimeStatus({ ...base, runtime: { ledger: { new_enabled: false } } }, fresh).code, 'PAUSED', 'pause outranks a worker claim');
assert.equal(classifyRuntimeStatus({ ...base, application: { status: 'READY', scheduler_worker: { running: false } } }, { ...fresh, activity: {...activity, worker_running: false} }).code, 'NOT_STARTED', 'READY without a worker is not automatic running');
assert.equal(classifyRuntimeStatus({ ...base, scheduler: null }, fresh).code, 'UNCONFIRMED', 'missing scheduler fields do not become a running claim');
assert.equal(classifyRuntimeStatus(base, { ...fresh, activity: {...activity, updated_at: new Date(now - SCHEDULER_HEARTBEAT_MAX_AGE_MS - 1).toISOString()} }).code, 'HEARTBEAT_STALE', 'a running thread without any activity is uncertain');
assert.equal(classifyRuntimeStatus({ ...base, scheduler: { ...base.scheduler, clock_upper_watermark: null } }, fresh).code, 'WAITING', 'financial clock observations are not worker heartbeats');
assert.equal(classifyRuntimeStatus(base, { ...fresh, activity: null }).code, 'UNCONFIRMED');
assert.equal(classifyRuntimeStatus(base, { ...fresh, activity: {...activity, last_error:'PROVIDER_TIMEOUT'} }).code, 'WORKER_ERROR');
assert.equal(classifyRuntimeStatus({ ...base, scheduler: {...base.scheduler, last_task:{status:'FAILED'}} }, fresh).code, 'LAST_TASK_FAILED');
assert.equal(classifyRuntimeStatus(base, { now, refreshedAt: now - STATUS_MAX_AGE_MS - 1 }).code, 'STALE', 'old browser state is downgraded');
assert.equal(classifyRuntimeStatus(base, { ...fresh, error: new Error('offline') }).code, 'DISCONNECTED', 'fetch failure is surfaced first');

const html = renderRuntimeStatus(base, fresh);
const budgetBlocked = { ...base, model_budget: {status:'EXHAUSTED', available_request_count:0} };
assert.equal(classifyRuntimeStatus(budgetBlocked, fresh).code, 'MODEL_SERVICE_UNAVAILABLE');
assert.equal(classifyRuntimeStatus({ ...budgetBlocked, scheduler:{...base.scheduler, plan_state:'PAUSED'}, runtime:{ledger:{new_enabled:false}} }, fresh).code, 'PAUSED', 'model service status cannot conceal a user pause');
const stopped = { ...base, scheduler:{...base.scheduler, process_state:'STOPPED', plan_state:'STOPPED'}, runtime:{ledger:{new_enabled:false}} };
assert.deepEqual(
  (({code, label}) => ({code, label}))(classifyRuntimeStatus(stopped, fresh)),
  {code:'NOT_STARTED', label:'已停止'},
  'a fresh terminal STOPPED plan is distinct from a resumable pause',
);
assert.equal(classifyRuntimeStatus({...stopped, model_budget:{status:'EXHAUSTED'}}, fresh).code, 'NOT_STARTED', 'a model service issue cannot relabel a fresh terminal stop as a pause');
assert.equal(classifyRuntimeStatus(stopped, {...fresh, activityError:new Error('activity unavailable')}).code, 'DISCONNECTED', 'an activity read failure remains higher priority than STOPPED');
assert.equal(classifyRuntimeStatus({...stopped, runtime:{ledger:{new_enabled:false, execution_status:'RECOVERY_REQUIRED'}}}, fresh).code, 'RECOVERY_REQUIRED', 'recovery remains higher priority than STOPPED');
assert.equal(classifyRuntimeStatus(stopped, {now, refreshedAt:now - STATUS_MAX_AGE_MS - 1, activity:null}).code, 'STALE', 'an expired STOPPED snapshot cannot assert a current stop');
assert.doesNotMatch(renderRuntimeStatus({ ...base, model_budget:{status:'AVAILABLE', available_request_count:5, remaining_calls:21} }, fresh), /模型剩余额度|最多 5 次请求/,
  'runtime status does not expose model budget controls or remaining counts');
for (const status of ['EXHAUSTED', 'REVOKED']) {
  const constrained = { ...base, model_budget: {status}, application:{status:'READY', scheduler_worker:{running:false}}, scheduler:{...base.scheduler, process_state:'RUNNING', plan_state:'ACTIVE'} };
  assert.equal(classifyRuntimeStatus(constrained, {...fresh, activity:{...activity, worker_running:false}}).code, 'MODEL_SERVICE_UNAVAILABLE');
  assert.equal(classifyRuntimeStatus(constrained, {...fresh, activity:null}).code, 'MODEL_SERVICE_UNAVAILABLE');
  const closed = {...fresh, activity:{...activity, closed:true, worker_running:false}};
  assert.equal(classifyRuntimeStatus(constrained, closed).code, 'MODEL_SERVICE_UNAVAILABLE');
  assert.equal(classifyRuntimeStatus({...constrained, runtime:{ledger:{new_enabled:false}}}, closed).code, 'PAUSED');
  assert.equal(classifyRuntimeStatus({...constrained, runtime:{ledger:{new_enabled:true, execution_status:'RECOVERY_REQUIRED'}}}, closed).code, 'RECOVERY_REQUIRED');
  assert.equal(classifyRuntimeStatus(constrained, {...closed, activity:{...closed.activity, current:{operation:'FILL_SETTLEMENT', phase:'RUNNING'}}}).code, 'MODEL_SERVICE_UNAVAILABLE', 'a closed host cannot retain a live task claim');
  assert.equal(classifyRuntimeStatus({...constrained, runtime:{ledger:{new_enabled:true, hard_lock:true}}}, fresh).code, 'RECOVERY_REQUIRED');
  assert.equal(classifyRuntimeStatus(constrained, {...fresh, activity:{...activity, current:{operation:'FILL_SETTLEMENT', phase:'RUNNING'}}}).code, 'EXECUTING');
}
assert.equal(classifyRuntimeStatus(base, {...fresh, activity:{...activity, closed:true, worker_running:false}}).label, '已停止');
assert.equal(classifyRuntimeStatus(base, {...fresh, activity:{...activity, current:{operation:'SCHEDULER_TICK', phase:'RUNNING'}}}).label, '调度检查与处理中');
assert.match(renderRuntimeStatus(base, {...fresh, activity:{...activity, evidence_polling:[{status:'WAITING_FOR_EVIDENCE'}, {status:'LEGACY_EVIDENCE_BLOCKED'}]}}), /1 笔等待补证，1 笔已达重试上限；保留原预留/);
assert.match(renderRuntimeStatus(base, {...fresh, activity:{...activity, evidence_polling:[]}}), /无等待记录/);
assert.match(html, /runtime-status-title">严格 Paper/);
assert.match(html, /自动运行，等待下一轮/);
assert.match(html, /最近后台活动/);
assert.match(html, /页面刷新/);
assert.match(html, /验收状态/);
assert.match(html, /工程验收状态不表示自动运行/);
assert.ok(!/ENGINEERING_VALIDATION/.test(html), 'engineering stage is never used as execution status');
assert.equal(classifyRuntimeStatus({ stage: 'ACCOUNT_SETUP_NOT_READY', account_setup: { account: { new_enabled: false } } }, fresh).code, 'PAUSED', 'persisted pause remains visible before opening runtime');

// PM-UX1B: bootstrap initializes new_enabled=false before the first config.
// Only explicit, fresh, unbound receipts distinguish it from a real pause.
const firstPreparation = {
  stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
  application: { status: 'NOT_READY', scheduler_worker: { running: false } },
  runtime: null, scheduler: null,
  account_setup: { status: 'INITIALIZED', account: {
    account_id: 'paper-first', account_type: 'PAPER_CASH', new_enabled: false,
  } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
// The actual BootstrapWorkbench.runtime_activity no-host shape.
const bootstrapActivity = {
  schema: 'AQN-RUNTIME-ACTIVITY/1', application_open: false,
  worker_running: false, execution_authority: false,
};
const bootstrapFresh = { ...fresh, activity: bootstrapActivity };
for (const activity of [null, bootstrapActivity]) {
  const options = { ...bootstrapFresh, activity };
  const result = classifyRuntimeStatus(firstPreparation, options);
  assert.equal(result.code, 'FIRST_PREPARATION');
  assert.equal(result.label, '首次准备未完成');
  assert.equal(result.tone, 'warning', 'initial setup is not READY or automatic running');
  assert.match(result.detail, /首页点击「继续首次准备」/);
  const firstHtml = renderRuntimeStatus(firstPreparation, options);
  assert.match(firstHtml, /aria-label="严格 Paper：首次准备未完成，展开查看详情"/);
  assert.match(firstHtml, /<dt>新增权限<\/dt><dd>尚未启用<\/dd>/);
  assert.doesNotMatch(firstHtml, /运行状态：已暂停|runtime-status-positive|data-act=/);
}
const sandboxWhilePaperUnprepared = {
  ...firstPreparation,
  local_sandbox: {
    enabled: true, active: true, account_id: 'sandbox-isolated-1',
    multi_agent: { autopilot: { enabled: false } },
  },
};
assert.equal(classifyRuntimeStatus(sandboxWhilePaperUnprepared, bootstrapFresh).code, 'FIRST_PREPARATION',
  'an active local sandbox never upgrades strict Paper readiness');
const separatedStatus = renderRuntimeStatus(sandboxWhilePaperUnprepared, bootstrapFresh);
assert.match(separatedStatus, /<span class="runtime-status-title">严格 Paper<\/span>/);
assert.match(separatedStatus, /<span class="runtime-status-pill runtime-status-warning">首次准备未完成<\/span>/);
assert.match(separatedStatus, /<span class="runtime-status-title">本地沙盒<\/span>/);
assert.match(separatedStatus, /沙盒运行中 · 盯盘已关闭/);
assert.match(separatedStatus, /<dt>本地沙盒账户<\/dt><dd>sandbox-isolated-1<\/dd>/);
assert.match(separatedStatus, /aria-label="严格 Paper：首次准备未完成；本地沙盒：沙盒运行中 · 盯盘已关闭，展开查看详情"/);
for (const patch of [
  { stage: 'PROFILE_RESTORE_COMPLETED_STOPPED' },
  { runtime_state: 'STOPPED' },
  { runtime: undefined },
  { runtime: { ledger: { new_enabled: false } } },
  { scheduler: undefined },
  { scheduler: { plan_state: 'PAUSED' } },
  { application: null },
  { application: { status: 'UNKNOWN' } },
  { application: { status: 'READY' } },
  { application: { status: 'NOT_READY', scheduler_worker: { running: true } } },
  { account_setup: { ...firstPreparation.account_setup, status: 'UNKNOWN' } },
  { account_setup: { status: 'INITIALIZED', account: { new_enabled: false } } },
  { account_setup: { ...firstPreparation.account_setup,
    account: { ...firstPreparation.account_setup.account, account_type: 'PAPER_CREDIT' } } },
  { account_configuration: null },
  { account_configuration: { status: 'UNKNOWN', configuration: null } },
  { account_configuration: { status: 'UNCONFIGURED' } },
  { account_configuration: { status: 'UNCONFIGURED', configuration: {} } },
  { account_configuration: { status: 'CONFIGURED', configuration: {} } },
  { account_assembly: null },
  { account_assembly: { status: 'UNKNOWN', assembly: null } },
  { account_assembly: { status: 'NOT_ASSEMBLED' } },
  { account_assembly: { status: 'NOT_ASSEMBLED', assembly: {} } },
  { account_assembly: { status: 'ASSEMBLED', assembly: {} } },
  { account_assembly: { status: 'NEEDS_REASSEMBLY', assembly: null } },
]) {
  assert.notEqual(classifyRuntimeStatus({ ...firstPreparation, ...patch }, bootstrapFresh).code, 'FIRST_PREPARATION',
    'missing, unknown, conflicting, configured, credit or restored state is not first preparation');
}
for (const [patch, expected] of [
  [{ scheduler: { plan_state: 'STOPPED', emergency_stop: { reason: 'controlled-lock' } } }, 'EMERGENCY_STOP'],
  [{ scheduler: { plan_state: 'STOPPED' } }, 'NOT_STARTED'],
  [{ scheduler: { plan_state: 'PAUSED' } }, 'PAUSED'],
  ...[{ hard_lock: true }, { execution_status: 'RECOVERY_REQUIRED' }, { timing_pending: ['pending'] }]
    .map((fields) => [{ account_setup: { ...firstPreparation.account_setup,
      account: { ...firstPreparation.account_setup.account, ...fields } } }, 'RECOVERY_REQUIRED']),
  [{ account_setup: { ...firstPreparation.account_setup,
    account: { ...firstPreparation.account_setup.account, paused: true } } }, 'PAUSED'],
]) {
  assert.equal(classifyRuntimeStatus({ ...firstPreparation, ...patch }, bootstrapFresh).code, expected);
}
assert.equal(classifyRuntimeStatus(firstPreparation, {
  ...bootstrapFresh, refreshedAt: now - STATUS_MAX_AGE_MS - 1,
}).code, 'STALE', 'an expired bootstrap snapshot cannot assert current preparation');
assert.equal(classifyRuntimeStatus(firstPreparation, { ...bootstrapFresh, refreshedAt: null }).code, 'STALE');
assert.equal(classifyRuntimeStatus(firstPreparation, { ...bootstrapFresh, error: new Error('offline') }).code, 'DISCONNECTED');
assert.equal(classifyRuntimeStatus(firstPreparation, { ...bootstrapFresh, activityError: new Error('offline') }).code, 'DISCONNECTED');
for (const conflict of [
  { application_open: true }, { worker_running: true }, { closed: true },
  { current: { phase: 'RUNNING' } }, { current: { phase: 'QUEUED' } }, { last_error: 'CONTROLLED_FAILURE' },
]) {
  assert.equal(classifyRuntimeStatus(firstPreparation, {
    ...bootstrapFresh, activity: { ...bootstrapActivity, ...conflict },
  }).code, 'PAUSED', 'conflicting activity keeps the original classification, never first preparation');
}
assert.match(renderRuntimeStatus(base, { ...fresh, expanded: true }), /class="runtime-status" open/);
assert.doesNotMatch(html, /class="runtime-status" open/);
console.log('runtime status matrix passed');
