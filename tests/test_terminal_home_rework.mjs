// Home rework contract: PnL strip honesty, run-status mapping, chart overlays.
//
// The PnL contract the rework introduces (and this test locks in):
//   * 当日净盈亏 must be reported as uncomputable while the backend has no
//     previous-session equity baseline; floating PnL must never stand in for it.
//   * 累计净盈亏 = indicative NAV - initial cash, only when the backend
//     valuation is INDICATIVE and bound to the current ledger version.
//   * A valuation for a stale ledger version or an INCOMPLETE status must not
//     leak into the cards.
// The fixture is a plain object shaped like the live /api/workbench payload;
// these are unit contracts, not runtime evidence.

import assert from 'node:assert/strict';

const root = new URL('../src/aq_next/static/js/', import.meta.url);
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.document = { getElementById: () => null, querySelectorAll: () => [], addEventListener() {} };
globalThis.fetch = async () => ({ ok: true, status: 200, async json() {
  return { symbol: '600000.SH', instrument_id: 'CN.SH.600000', interval: '1d',
    bars: [
      { time: '2026-09-18', open: '10.00', high: '10.80', low: '9.90', close: '10.50', volume: 1000 },
      { time: '2026-09-19', open: '10.50', high: '10.70', low: '10.20', close: '10.60', volume: 1200 },
    ],
    quote: { last: '10.60', change: '0.10', change_pct: '0.95', as_of: '2026-09-19T15:00:00+08:00' },
    data: { provider: 'test-observed', display_only: true } };
} });

const { renderHome } = await import(new URL('views/home.js', root));

const baseLedger = {
  cash: '98861.98', available_cash: '98861.98', initial_cash: '100000.00',
  realized_pnl: '-13.61', version: 4, new_enabled: true, paused: false,
  lots: [{ instrument_id: '600000.SH', quantity: 100, cost: '1138.02', sellable_date: '2026-09-30', order_id: 'o-2' }],
  orders: {
    'o-1': { order_id: 'o-1', state: 'ACCEPTED', accepted_at: '2026-09-29T10:05:00+08:00',
             terms: { instrument_id: '600000.SH', side: 'BUY', quantity: 100, limit_price: '10.60' } },
    'o-2': { order_id: 'o-2', state: 'FILLED', accepted_at: '2026-09-29T09:40:00+08:00',
             terms: { instrument_id: '600000.SH', side: 'BUY', quantity: 100, limit_price: '11.39' },
             result: { price: '11.33', fees: '5.00', confirmed_at: '2026-09-29T09:55:00+08:00' } },
  },
};
const baseState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  runtime: { ledger_capability: true, ledger: baseLedger },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false,
                 scheduler_worker: { enabled: true, running: true } },
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING', next_run_at: '2026-09-29T10:30:00+08:00' },
  validation: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false,
                   account: { account_id: 'paper-x', initial_cash: '100000.00' } },
  account_configuration: { status: 'CONFIGURED', configuration: {
    strategy_version: 'paper-default@1', symbols: ['600000.SH'],
    schedule: { schedule_id: 's', version: 1, calendar_id: 'c', run_times: ['10:00:00'],
                window_start: '09:30:00', window_end: '15:00:00', freeze_time: '15:00:00',
                trading_days: ['2026-09-29'], timezone: 'Asia/Shanghai' } } },
  account_assembly: { status: 'ASSEMBLED', assembly: { session_id: 's-1' } },
  model_settings: { enabled: true, quick_model: 'm' },
  data_sources: [], research_team: { status: 'NO_TEAM_RUN_YET' },
};

// 1. No valuation: cumulative/floating stay explicit misses, never zeros.
const noValuation = await renderHome(baseState);
assert.match(noValuation, /暂不可计算/, 'daily PnL must state it is uncomputable without a baseline');
assert.match(noValuation, /参考净值（CNY）.*暂无估值/s, 'NAV card shows the missing-valuation state');
assert.doesNotMatch(noValuation, /收益率s*[+-0-9]/, 'no return rate without a NAV');

// 2. INDICATIVE valuation on the current ledger version: cumulative PnL = NAV - initial.
const valuation = { ledger_version: 4, display_only: true, execution_authority: false, status: 'INDICATIVE',
  paid_fees: { status: 'COMPLETE', total: '5.00', filled_order_count: 1 },
  net_asset_estimate: '99996.98', market_value_estimate: '1135.00', unrealized_pnl_estimate: '-3.02',
  positions: [{ instrument_id: 'CN.SH.600000', quantity: 100, cost: '1138.02',
                mark: { price: '11.35', as_of: '2026-09-29T15:00:00+08:00' },
                market_value_estimate: '1135.00', unrealized_pnl_estimate: '-3.02' }],
  missing_instruments: [] };
const valued = await renderHome({ ...baseState, portfolio: valuation });
assert.match(valued, /-3.02 CNY/, 'cumulative PnL = NAV 99996.98 - initial 100000.00');
assert.match(valued, /收益率 -0.00%（分母=初始本金）/, 'rate uses initial cash as the denominator');
assert.match(valued, /-3.02 CNY/, 'floating PnL comes from the backend estimate');
assert.match(valued, /估值截至 2026-09-29/, 'floating PnL is labelled with the mark time');
assert.match(valued, /已实现盈亏 -13.61 CNY/, 'realized PnL shows the ledger field');
assert.match(valued, /累计费用 5.00 CNY/, 'fees are summed from confirmed order receipts');

// 3. Stale-version and INCOMPLETE valuations must not leak into the strip.
assert.doesNotMatch(await renderHome({ ...baseState, portfolio: { ...valuation, ledger_version: 3 } }), /-3.02 CNY/);
assert.doesNotMatch(await renderHome({ ...baseState, portfolio: { ...valuation, status: 'INCOMPLETE' } }), /-3.02 CNY/);

// 4. Run-status mapping.
const running = await renderHome({ ...baseState, scheduler: { ...baseState.scheduler, last_task: { task_key: "t-1", status: "SUCCEEDED", finished_at: "2026-09-29T10:20:00+08:00" } } });
assert.match(running, /<strong>运行中<\/strong>/, 'ACTIVE plan + RUNNING worker + a finished task = running');
assert.match(running, /最近成功/);
const noRunYet = await renderHome({ ...baseState, scheduler: { ...baseState.scheduler, last_task: null } });
assert.match(noRunYet, /自动计划已启用，等待首次研究/, 'enabled plan without any task shows the waiting-for-first-research state');
const blocked = await renderHome({ ...baseState, application: { ...baseState.application, status: 'NOT_READY', reasons: ['TRUSTED_CLOCK_NOT_READY'] },
  readiness: { model: true, data: true, clock: false, fill: true, policy: true } });
assert.match(blocked, /等待准备/, 'a NOT_READY host shows its actual gate, never a running claim');
const stopped = await renderHome({ ...baseState, scheduler: { plan_state: 'STOPPED' } });
assert.match(stopped, /已停止/);

// PM-UX1: a new bootstrap ledger has new_enabled=false before its first
// configuration. That fact alone must not describe a previously running pause.
const firstPreparationState = {
  ...baseState,
  stage: 'ACCOUNT_SETUP_NOT_READY', runtime: null, scheduler: null,
  application: { ...baseState.application, status: 'NOT_READY',
    scheduler_worker: { enabled: false, running: false }, reasons: ['TRUSTED_CLOCK_NOT_READY'] },
  account_setup: { status: 'INITIALIZED', account: {
    account_id: 'paper-first', account_type: 'PAPER_CASH', initial_cash: '100000.00',
    cash: '100000.00', available_cash: '100000.00', version: 0, new_enabled: false,
    lots: [], orders: {},
  } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
const controlsFor = async (state) => (await renderHome(state))
  .match(/<section class="terminal-control-summary">[\s\S]*?<\/section>/)?.[0] || '';
for (const enabled of [false, true]) {
  const controls = await controlsFor({ ...firstPreparationState, model_settings: { quick_model: 'saved-model', enabled } });
  assert.match(controls, /<strong>首次准备未完成<\/strong>/);
  assert.match(controls, /data-act="nav" data-view="setup">继续首次准备<\/button>/,
    'the original setup navigation works regardless of model enablement');
  assert.match(controls, /账户已创建；下一步核对研究模型、日线来源和风险/);
  assert.doesNotMatch(controls, /<strong>已暂停<\/strong>|data-act="start-app"|data-act="research-now"/);
  for (const action of ['pause', 'resume', 'stop', 'emergency-stop']) {
    assert.match(controls, new RegExp(`data-act="${action}" disabled`), 'no runtime control is enabled by onboarding copy');
  }
  assert.match(controls, /可信时钟未就绪/, 'the original readiness failure is retained');
}

for (const [patch, expected] of [
  [{ scheduler: { plan_state: 'STOPPED', emergency_stop: { reason: 'controlled-lock' } } }, '紧急停止：禁止自动恢复'],
  [{ scheduler: { plan_state: 'STOPPED' } }, '已停止'],
  [{ scheduler: { plan_state: 'PAUSED' } }, '已暂停'],
  ...[{ hard_lock: true }, { execution_status: 'RECOVERY_REQUIRED' }, { timing_pending: ['pending'] }]
    .map((fields) => [{ account_setup: { ...firstPreparationState.account_setup,
      account: { ...firstPreparationState.account_setup.account, ...fields } } }, '账户待恢复']),
  [{ account_setup: { ...firstPreparationState.account_setup,
    account: { ...firstPreparationState.account_setup.account, paused: true } } }, '已暂停'],
]) {
  const controls = await controlsFor({ ...firstPreparationState, ...patch });
  assert.ok(controls.includes(`<strong>${expected}</strong>`), `preserve ${expected}`);
  assert.doesNotMatch(controls, /首次准备未完成|继续首次准备/);
}

for (const patch of [
  { account_configuration: null },
  { account_configuration: { status: 'UNKNOWN', configuration: null } },
  { account_configuration: { status: 'UNCONFIGURED', configuration: { schema: 'retained-old-record' } } },
  { account_configuration: baseState.account_configuration },
  { account_assembly: { status: 'UNKNOWN', assembly: null } },
  { account_assembly: { status: 'NOT_ASSEMBLED', assembly: { session_id: 'retained-old-session' } } },
  { account_assembly: baseState.account_assembly },
  { runtime: baseState.runtime },
  { stage: 'PROFILE_RESTORE_COMPLETED_STOPPED' },
  { application: { ...firstPreparationState.application, status: 'UNKNOWN' } },
  { application: { ...firstPreparationState.application, scheduler_worker: { running: true } } },
]) {
  assert.doesNotMatch(await controlsFor({ ...firstPreparationState, ...patch }), /首次准备未完成|继续首次准备/,
    'unknown, conflicting, previously configured, restored or active states are not initial setup');
}
const configuredPause = await controlsFor({ ...baseState,
  scheduler: { plan_state: 'PAUSED' },
  runtime: { ...baseState.runtime, ledger: { ...baseLedger, new_enabled: false, paused: true } },
});
assert.match(configuredPause, /<strong>已暂停<\/strong>/);
assert.match(configuredPause, /data-act="resume" >恢复/);
assert.doesNotMatch(configuredPause, /首次准备未完成|继续首次准备/);
const emergencyLock = await controlsFor({ ...baseState,
  scheduler: { plan_state: 'STOPPED', emergency_stop: { reason: 'controlled-lock' } },
  runtime: { ...baseState.runtime, ledger: { ...baseLedger, new_enabled: false } },
});
assert.match(emergencyLock, /<strong>紧急停止：禁止自动恢复<\/strong>/);
assert.match(emergencyLock, /data-act="resume" disabled/);
assert.match(emergencyLock, /data-act="release-emergency-stop" >本人解除紧急停止/);
assert.doesNotMatch(emergencyLock, /首次准备未完成|继续首次准备/);

const personalControl = { schema: 'AQN-PERSONAL-RESEARCH-CONTROL/1', status: 'ADMISSIBLE', resume_candidate: true,
  account_id: 'paper-x', configuration_digest: 'b'.repeat(64), ledger_version: 4, intervention_epoch: 2,
  requires_recheck: true, execution_authority: false, execution_mode: 'PER_TASK_VALIDATION', rights_status: 'UNKNOWN', reason_codes: [] };
const personalState = { ...baseState,
  account_configuration: { ...baseState.account_configuration, configuration: { ...baseState.account_configuration.configuration, digest: 'b'.repeat(64) } },
  application: { ...baseState.application, status: 'NOT_READY', personal_research_admission: personalControl },
  runtime: { ...baseState.runtime, ledger: { ...baseLedger, account_id: 'paper-x', new_enabled: false } },
  scheduler: { ...baseState.scheduler, plan_state: 'PAUSED' },
};
const personalPaused = await controlsFor(personalState);
assert.match(personalPaused, /<strong>已暂停<\/strong>/);
assert.match(personalPaused, /data-act="resume" >恢复/);
const researchOnly = await controlsFor({ ...personalState, scheduler: baseState.scheduler });
assert.match(researchOnly, /研究运行，新增暂停/);
assert.match(researchOnly, /data-act="pause" >暂停/);
const taskValidation = await controlsFor({ ...personalState, scheduler: baseState.scheduler,
  runtime: { ...personalState.runtime, ledger: { ...personalState.runtime.ledger, new_enabled: true } } });
assert.match(taskValidation, /研究运行，逐任务校验/);
assert.match(taskValidation, /data-act="research-now"/);
for (const candidate of [null, { ...personalControl, status: 'UNKNOWN' }, { ...personalControl, resume_candidate: 'true' },
  { ...personalControl, configuration_digest: 'a'.repeat(64) }, { ...personalControl, account_id: 'foreign' },
  { ...personalControl, ledger_version: 3 }]) {
  const unknown = await controlsFor({ ...personalState, application: { ...personalState.application, personal_research_admission: candidate } });
  assert.match(unknown, /data-act="resume" disabled/);
  assert.doesNotMatch(unknown, /研究运行，逐任务校验|研究运行，新增暂停/);
}
for (const patch of [
  { scheduler: { ...baseState.scheduler, plan_state: 'STOPPED', emergency_stop: { reason: 'controlled-lock' } } },
  { runtime: { ...personalState.runtime, ledger: { ...personalState.runtime.ledger, hard_lock: true } } },
]) assert.match(await controlsFor({ ...personalState, ...patch }), /data-act="resume" disabled/);

// 5. Holdings table exposes sellable quantity, mark time, per-position PnL; run log tab exists.
assert.match(valued, /可卖数量/);
assert.match(valued, /估值价/);
assert.match(valued, /terminal-tab-runlog/, 'a run log tab exists alongside positions/orders/fills');
assert.match(valued, /运行日志/);

console.log('home rework contract: assertions passed');
