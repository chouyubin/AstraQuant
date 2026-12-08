import assert from 'node:assert/strict';

import {
  ACTIVITY_MAX_AGE_MS,
  STATUS_MAX_AGE_MS,
  classifyRuntimeStatus,
  renderRuntimeStatus,
} from '../src/aq_next/static/js/terminal/runtime-status.js';

const now = Date.parse('2026-09-22T07:00:00.000Z');
const base = {
  user_paper_uat: 'NOT_READY',
  application: {
    status: 'READY',
    scheduler_worker: { enabled: true, running: true, last_error: null },
  },
  runtime: { ledger: { new_enabled: true } },
  scheduler: {
    plan_state: 'ACTIVE',
    process_state: 'RUNNING',
    // A financial/scheduler observation, deliberately ancient. It is not a
    // worker heartbeat and must not downgrade a fresh activity observation.
    clock_upper_watermark: '2026-09-22T06:00:00.000Z',
    last_task: { status: 'SUCCEEDED', task_key: 'paper-task-last' },
  },
};
const idleActivity = {
  schema: 'AQN-RUNTIME-ACTIVITY/1',
  worker_running: true,
  updated_at: new Date(now).toISOString(),
  current: null,
  last_error: null,
  execution_authority: false,
};
const fresh = {
  now,
  refreshedAt: now,
  activity: idleActivity,
  activityRefreshedAt: now,
};

assert.equal(
  classifyRuntimeStatus(base, fresh).code,
  'WAITING',
  'fresh independent activity, not scheduler clock, confirms the idle worker',
);
assert.equal(
  classifyRuntimeStatus({
    ...base,
    application: {
      ...base.application,
      scheduler_worker: { enabled: true, running: false, last_error: null },
    },
  }, fresh).code,
  'WAITING',
  'fresh activity worker state overrides an older full DTO after start or restart',
);

const slowActivity = {
  ...idleActivity,
  updated_at: new Date(now - 10 * 60_000).toISOString(),
  current: {
    phase: 'RUNNING',
    operation: 'SCHEDULER_TICK',
    task_key: 'paper-task-current',
    elapsed_seconds: 600,
  },
};
for (const ledger of [
  { new_enabled: true, hard_lock: true },
  { new_enabled: true, execution_status: 'RECOVERY_REQUIRED' },
  { new_enabled: true, timing_pending: [{ operation: 'COMMIT' }] },
]) {
  assert.equal(
    classifyRuntimeStatus({ ...base, runtime: { ledger } }, {
      ...fresh,
      activity: slowActivity,
    }).code,
    'RECOVERY_REQUIRED',
    'fresh execution activity must not hide an authoritative ledger recovery lock',
  );
}
const executing = classifyRuntimeStatus(base, {
  ...fresh,
  // The authoritative account GET can remain blocked by the trade lock. A
  // fresh activity response must still keep the true in-flight task visible.
  refreshedAt: now - STATUS_MAX_AGE_MS - 1,
  activity: slowActivity,
});
assert.equal(executing.code, 'EXECUTING');
assert.equal(executing.tone, 'warning', 'long work remains visible without being called a heartbeat failure');
assert.match(executing.detail, /600 秒/);

const recovering = classifyRuntimeStatus(base, {
  ...fresh,
  activity: { ...slowActivity, last_error: 'PREVIOUS_ITERATION_FAILED' },
});
assert.equal(recovering.code, 'EXECUTING');
assert.equal(recovering.tone, 'warning');
assert.match(recovering.detail, /上次后台错误：PREVIOUS_ITERATION_FAILED/);
assert.equal(
  classifyRuntimeStatus(base, {
    ...fresh,
    activity: { ...slowActivity, closed: true },
  }).code,
  'NOT_STARTED',
  'a closed application cannot remain executing through an old activity entry',
);

assert.equal(
  classifyRuntimeStatus(base, {
    ...fresh,
    activity: { ...idleActivity, last_error: 'CLOCK_SOURCE_UNAVAILABLE' },
  }).code,
  'WORKER_ERROR',
  'a fresh stable worker error overrides the positive waiting state',
);
assert.equal(
  classifyRuntimeStatus({
    ...base,
    scheduler: { ...base.scheduler, last_task: { status: 'FAILED' } },
  }, fresh).code,
  'LAST_TASK_FAILED',
  'the collapsed status warns when the last durable task failed',
);

assert.equal(
  classifyRuntimeStatus({
    ...base,
    runtime: { ledger: { new_enabled: false } },
  }, {
    ...fresh,
    activity: slowActivity,
  }).code,
  'PAUSED',
  'authoritative pause remains visible even if a tail operation is active',
);

assert.equal(
  classifyRuntimeStatus(base, {
    ...fresh,
    activityRefreshedAt: now - ACTIVITY_MAX_AGE_MS - 1,
  }).code,
  'HEARTBEAT_STALE',
  'a received but expired activity response cannot confirm the worker',
);
assert.equal(
  classifyRuntimeStatus(base, { ...fresh, activity: null }).code,
  'UNCONFIRMED',
  'READY plus the old full DTO alone never becomes automatic running',
);
assert.equal(
  classifyRuntimeStatus(base, {
    ...fresh,
    activityError: new Error('offline'),
  }).code,
  'DISCONNECTED',
  'the independent activity transport failure is explicit',
);

const html = renderRuntimeStatus(base, { ...fresh, activity: slowActivity });
assert.match(html, /调度检查与处理中/);
assert.match(html, /最近后台活动/);
assert.match(html, /最近调度观察/);
assert.doesNotMatch(html, /最近后台心跳/);
assert.match(html, /工程验收状态不表示自动运行/);

console.log('runtime status independent-activity review passed');

const emergencyState = { ...base, scheduler: { ...base.scheduler, emergency_stop: { reason: 'user stop' } } };
assert.equal(classifyRuntimeStatus(emergencyState, fresh).code, 'EMERGENCY_STOP', 'running activity cannot mask an emergency latch');
assert.notEqual(classifyRuntimeStatus(emergencyState, { now, refreshedAt: now - STATUS_MAX_AGE_MS - 1 }).code, 'EMERGENCY_STOP', 'stale state must not assert current latch status');
assert.match(classifyRuntimeStatus({ ...base, scheduler: { plan_state: 'STOPPED' } }, fresh).detail, /团队自主判断恢复/);

// PM-UX1B: compare the real Home renderer with the shell classifier rather
// than maintaining a third copy of their bootstrap predicate in the test.
// No mounted DOM or symbols: all I/O is forbidden and no account is opened.
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.document = { getElementById: () => null, querySelectorAll: () => [], addEventListener() {} };
let unexpectedRequests = 0;
globalThis.fetch = async () => {
  unexpectedRequests += 1;
  throw new Error('PM_UX1B_UNEXPECTED_NETWORK_REQUEST');
};
const { renderHome } = await import('../src/aq_next/static/js/views/home.js');
const bootstrap = {
  stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false, snapshots: [], results: [],
  resource_gaps: [], recovery_errors: [], validation: null, data_sources: [],
  application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false,
    scheduler_worker: { running: false } },
  runtime: null, scheduler: null,
  account_setup: { status: 'INITIALIZED', account: {
    account_id: 'paper-bootstrap', account_type: 'PAPER_CASH', initial_cash: '100000.00',
    cash: '100000.00', available_cash: '100000.00', new_enabled: false, lots: [], orders: {},
  } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
  research_team: { status: 'NO_TEAM_RUN_YET' },
};
const reviewFresh = { now, refreshedAt: now, activity: null };
for (const [patch, expected] of [
  [{}, '首次准备未完成'],
  [{ model_settings: { enabled: true, quick_model: 'saved-model' } }, '首次准备未完成'],
  [{ model_settings: { enabled: false } }, '首次准备未完成'],
  [{ account_configuration: { status: 'CONFIGURED', configuration: {} } }, '已暂停'],
  [{ account_configuration: { status: 'UNKNOWN', configuration: null } }, '已暂停'],
  [{ account_configuration: { status: 'UNCONFIGURED', configuration: {} } }, '已暂停'],
  [{ account_assembly: { status: 'UNKNOWN', assembly: null } }, '已暂停'],
  [{ account_assembly: { status: 'NOT_ASSEMBLED', assembly: {} } }, '已暂停'],
  [{ account_assembly: { status: 'ASSEMBLED', assembly: {} } }, '已暂停'],
  [{ scheduler: { plan_state: 'PAUSED' } }, '已暂停'],
  [{ scheduler: { plan_state: 'STOPPED' } }, '已停止'],
  [{ scheduler: { plan_state: 'STOPPED', emergency_stop: { reason: 'controlled-lock' } } }, '紧急停止：禁止自动恢复'],
  ...[{ hard_lock: true }, { execution_status: 'RECOVERY_REQUIRED' }, { timing_pending: ['pending'] }]
    .map((fields) => [{ account_setup: { ...bootstrap.account_setup,
      account: { ...bootstrap.account_setup.account, ...fields } } }, '账户待恢复']),
  [{ account_setup: { ...bootstrap.account_setup,
    account: { ...bootstrap.account_setup.account, paused: true } } }, '已暂停'],
]) {
  const state = { ...bootstrap, ...patch };
  const home = await renderHome(state);
  const controls = home.match(/<section class="terminal-control-summary">[\s\S]*?<\/section>/)?.[0] || '';
  const headline = controls.match(/<strong>([^<]*)<\/strong>/)?.[1];
  assert.equal(headline, expected);
  assert.equal(classifyRuntimeStatus(state, reviewFresh).label, headline,
    'shell and Home agree on the same fresh workbench state');
  assert.equal(controls.includes('data-view="setup">继续首次准备</button>'), expected === '首次准备未完成');
}
// Let Home's deferred no-mount lifecycle callbacks complete before asserting
// that the controlled comparison performed no HTTP/model/data/account work.
await new Promise((resolve) => setTimeout(resolve, 0));
assert.equal(unexpectedRequests, 0);
console.log('runtime status first-preparation/Home parity passed');
