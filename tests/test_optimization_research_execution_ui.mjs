import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

// Original ESM/store/API/actions and shared renderer; only HTTP and browser surfaces are controlled.
// This file intentionally does not import either existing executable UI test suite.
globalThis.crypto ??= { randomUUID };
const storage = new Map();
globalThis.sessionStorage = {
  getItem: key => storage.get(key) ?? null,
  setItem: (key, value) => storage.set(key, String(value)),
  removeItem: key => storage.delete(key),
};
globalThis.window = { location: { hash: '#/strategy' }, addEventListener() {} };
const field = { value: '' }, feedback = { textContent: '' }, downloads = [], blobs = new Map();
globalThis.document = {
  getElementById: id => id === 'opt-batch' ? field : null,
  querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
  body: { append() {} },
  createElement(tag) {
    assert.equal(tag, 'a');
    return { href: '', download: '', remove() {}, click() { downloads.push({ href: this.href, filename: this.download }); } };
  },
};
URL.createObjectURL = blob => { const url = `blob:controlled-research-${blobs.size}`; blobs.set(url, blob); return url; };
URL.revokeObjectURL = () => {};
const originalSetTimeout = globalThis.setTimeout;
globalThis.setTimeout = (fn, delay, ...args) => {
  const timer = originalSetTimeout(fn, delay, ...args); timer.unref?.(); return timer;
};
const root = { querySelector: selector => selector === '#opt-batch' ? field
  : selector === '[data-opt-export-status]' ? feedback : null };
const ACCOUNT = 'controlled-optimization-research', RUN = 'bt-20261001T120000Z-1a2b3c4d';
const ACTIVE = '/api/workbench/backtest_report', ARCHIVED = '/api/workbench/backtest_archived_report';
const STATUS = '/api/workbench/strategy_optimization_status';
const rawState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  runtime: { ledger_capability: true, ledger: { new_enabled: false } }, scheduler: {}, validation: null,
  readiness: null, snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  account_setup: { status: 'INITIALIZED', account: { account_id: ACCOUNT, initial_cash: '100000.00' } },
  account_configuration: { configuration: {} }, strategy_workspace: { versions: [] },
};
let sequence = 0, selectedBatch;
const requests = [], replies = [];
const response = (body, status = 200) => ({
  ok: status >= 200 && status < 300, status, json: async () => structuredClone(body),
});
globalThis.fetch = async (url, init = {}) => {
  if (url === '/api/workbench') return response(rawState);
  const body = JSON.parse(init.body);
  requests.push({ url, body });
  if (url === STATUS) {
    assert.equal(body.batch_id, selectedBatch.batch_id);
    return response(selectedBatch);
  }
  assert.ok([ACTIVE, ARCHIVED].includes(url), `unexpected route: ${url}`);
  assert.deepEqual(body, { backtest_id: RUN });
  const planned = replies.shift();
  assert.ok(planned, `unplanned report read: ${url}`);
  assert.equal(url, planned.url);
  return response(planned.body, planned.status);
};
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');
const { optimizationActions, renderOptimization } = await import('../src/aq_next/static/js/views/optimization.js');
const { renderResearchExecution } = await import('../src/aq_next/static/js/backtest-report-export.js');
const markup = () => renderOptimization(getState());
const trigger = { getAttribute: name => name === 'data-backtest-id' ? RUN
  : name === 'data-batch-id' ? selectedBatch.batch_id : null };

const unknownUsage = calls => ({
  calls, input_tokens: null, output_tokens: null,
  actual_cost_total: null, actual_cost_status: 'UNKNOWN', actual_cost_currency: null,
});
function limitedExecution() {
  return {
    mode: 'FIVE_ROLE_TEAM', readiness: 'LIMITED_ANALYSIS', completed_team_rounds: 0,
    model_roles_completed: 0, limitations: ['TEAM_REQUIRED_EVIDENCE_UNAVAILABLE'],
    rounds: [{
      execution_mode: 'FIVE_ROLE_TEAM', replay_at: '2026-06-01T09:31:00+08:00',
      status: 'LIMITED_ANALYSIS', record_status: 'RECORDED', run_status: 'LIMITED_ANALYSIS',
      five_role_execution_completed: false, model_roles_recorded: 5, model_roles_completed: 0,
      request_count: 3, attempt_count: 3, reason_code: 'TEAM_RESEARCH_LIMITED_ANALYSIS',
      error: null, limitations: ['FUNDAMENTAL_NOT_PROVIDED', 'HISTORICAL_NEWS_UNAVAILABLE'],
      task_id: 'original-limited-task', team_run_id: 'original-limited-team',
      team_binding_hash: 'original-binding', result_id: null, snapshot_id: 'original-snapshot',
      snapshot_hash: 'a'.repeat(64), created_at: '2026-06-01T09:31:00+08:00',
      completed_at: '2026-06-01T09:31:04+08:00', usage: unknownUsage(3),
      roles: ['market_analyst', 'fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer', 'synthesizer']
        .map(role_id => {
          const called = !['fundamental_analyst', 'synthesizer'].includes(role_id);
          return { role_id, role_kind: 'MODEL', status: role_id === 'synthesizer' ? 'BLOCKED' : 'LIMITED_ANALYSIS',
            model_version: called ? 'controlled-original-model' : null, usage: unknownUsage(called ? 1 : 0),
            error: null, limitations: called ? [] : ['TEAM_REQUIRED_EVIDENCE_UNAVAILABLE'] };
        }),
      future_round_field: { unchanged: [null, 'original'] },
    }],
  };
}
function unexecutedExecution(mode = 'FIVE_ROLE_TEAM') {
  return { mode, readiness: 'NOT_READY', completed_team_rounds: 0, model_roles_completed: 0,
    limitations: ['BACKTEST_RESEARCH_RUN_NOT_RECORDED'], rounds: [{
      execution_mode: mode, replay_at: '2026-06-01T09:31:00+08:00', status: 'NOT_EXECUTED',
      record_status: 'NOT_RUN', run_status: null, five_role_execution_completed: false,
      model_roles_recorded: 0, model_roles_completed: 0, request_count: 0, attempt_count: 0,
      reason_code: 'BACKTEST_RESEARCH_RUN_NOT_RECORDED', error: null, limitations: [],
      task_id: `original-${mode}-not-executed`, result_id: null, roles: [], usage: unknownUsage(0),
    }] };
}
function report(execution) {
  return {
    schema_version: 1, backtest_id: RUN, request_key: 'btreq-controlled-original',
    evidence_label: 'CONTROLLED/REPLAY', status: 'COMPLETED', stopped: false, failure_code: null,
    period: { start_date: '2026-06-01', end_date: '2026-06-30' }, initial_cash: '100000.00',
    final_equity: '100000.00', return_pct: '0', daily_equity: [], orders: [], fills: [],
    fees: { report: { status: 'UNKNOWN', total: null, currency: 'CNY' }, commission: null },
    decisions: [], provider_id: 'CONTROLLED', data_gap: [], discarded_after_stop: 0,
    finished_at: '2026-10-01T12:00:00Z', history_source_chain: [],
    coverage: { symbols: ['CN.SH.600519'], ...(execution === undefined ? {} : { research_execution: execution }),
      future_coverage: { retained: [1, null, { original: true }] } },
    opaque_extension: { original_report: true },
  };
}
async function loadFreshSummary() {
  assert.equal(replies.length, 0);
  selectedBatch = {
    schema: 'AQN-STRATEGY-OPTIMIZATION-BATCH/1', account_id: ACCOUNT,
    batch_id: `OPT-${(++sequence).toString(16).padStart(24, '0')}`, title: 'Controlled research display',
    status: 'WAITING_FOR_APPROVAL', optimizations_used: 0, max_optimizations: 3, target_met: null, intervals: [],
    candidates: [{ candidate_no: 1, preset_version: 1, field_diff: {}, results: [{
      interval_id: 'interval-a', kind: 'OUT_OF_SAMPLE', status: 'COMPLETED', backtest_id: RUN,
      evidence_label: 'CONTROLLED/REPLAY', metrics: {}, fees: null,
      coverage: { research_execution: { ...limitedExecution(), limitations: ['SUMMARY_ONLY_SENTINEL'] } },
    }] }],
  };
  field.value = selectedBatch.batch_id;
  await optimizationActions['optimization-status'](root);
  const summaryOnly = markup();
  assert.doesNotMatch(summaryOnly, /research-execution|SUMMARY_ONLY_SENTINEL/,
    'candidate summary coverage must not supply full-report execution details');
  requests.length = 0;
  downloads.length = 0;
}
async function verifyFullReport(original, { archived = false } = {}) {
  await loadFreshSummary();
  if (archived) replies.push({ url: ACTIVE, status: 404, body: {
    error: `BACKTEST_RUN_NOT_FOUND: unknown backtest_id ${RUN}`, code: 'BACKTEST_RUN_NOT_FOUND',
  } });
  replies.push({ url: archived ? ARCHIVED : ACTIVE, body: original });
  await optimizationActions['optimization-report'](root, trigger);
  const fullMarkup = markup(), originalFragment = renderResearchExecution(original);
  assert.ok(fullMarkup.includes(originalFragment), 'full-report details use the shared renderer unchanged');
  assert.equal(fullMarkup.split(originalFragment).length, 2, 'one full report supplies one execution section');
  assert.doesNotMatch(fullMarkup, /SUMMARY_ONLY_SENTINEL/);
  assert.deepEqual(requests.map(row => row.url), archived ? [ACTIVE, ARCHIVED] : [ACTIVE]);
  optimizationActions['optimization-report-export'](root, trigger);
  assert.equal(downloads.length, 1);
  assert.equal(downloads[0].filename, `aqn-backtest-report-${RUN}.json`);
  assert.deepEqual(JSON.parse(await blobs.get(downloads[0].href).text()), original,
    'download is the original complete report, including execution coverage and unknown costs');
}

const checks = [];
async function check(name, body) {
  await body(); checks.push(name); console.log(`PASS ${name}`);
}
await refresh();
await check('active limited research uses original renderer and complete unchanged JSON', async () => {
  await verifyFullReport(report(limitedExecution()));
});
await check('precisely missing active report loads original archived zero-role execution and JSON', async () => {
  await verifyFullReport(report(unexecutedExecution()), { archived: true });
});
await check('unrecorded old reports and explicit legacy path retain shared renderer behavior and fields', async () => {
  for (const execution of [undefined, unexecutedExecution('LEGACY_SINGLE_CLIENT')]) {
    await verifyFullReport(report(execution));
  }
});
assert.equal(replies.length, 0);
console.log(`Controlled optimization research-execution integration: ${checks.length} new groups passed; no model, recovery, approval or execution routes called.`);
