import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import * as reportHelpers from '../src/aq_next/static/js/backtest-report-export.js';
import { visibleLedger, restoredHistoryAccountId, stoppedProfileHistoryAccountId } from '../src/aq_next/static/js/workbench-state.js';

const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
const functions = source.slice(source.indexOf('const BT_SECTION_ID'), source.indexOf('// ---- 挂载'));
const RUN_A = 'bt-20261027T010000Z-aaaaaaaa';
const RUN_B = 'bt-20261027T020000Z-bbbbbbbb';
const deferred = () => { let resolve, reject; const promise = new Promise((a, b) => { resolve = a; reject = b; }); return { promise, resolve, reject }; };
const settle = () => new Promise(resolve => setImmediate(resolve));
const escapeHtml = value => String(value ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
function report(id = RUN_A) {
  return { backtest_id: id, evidence_label: 'CONTROLLED/REPLAY', status: 'COMPLETED',
    period: { start_date: '2026-06-01', end_date: '2026-06-05' },
    coverage: { untouched: { unknown: null, marker: ['原始字段'] }, research_execution: {
      mode: 'FIVE_ROLE_TEAM', readiness: 'LIMITED_ANALYSIS', completed_team_rounds: 0, model_roles_completed: 3,
      limitations: ['HISTORICAL_NEWS_UNAVAILABLE'], rounds: [{
        schema_id: 'AQN-BACKTEST-RESEARCH-ROUND/1', execution_mode: 'FIVE_ROLE_TEAM',
        replay_at: '2026-06-01T09:31:00+08:00', record_status: 'RECORDED',
        status: 'TEAM_RESEARCH_LIMITED_ANALYSIS', run_status: 'OBSERVATION_COMPLETED',
        team_run_id: 'observed-original-run', model_roles_completed: 3, model_roles_recorded: 3,
        five_role_execution_completed: false, request_count: 3, attempt_count: 3,
        limitations: ['HISTORICAL_NEWS_UNAVAILABLE'], usage: { actual_cost_total: null, actual_cost_currency: null, actual_cost_status: 'UNKNOWN' },
        roles: ['market_analyst', 'counter_reviewer', 'synthesizer'].map(role_id => ({ role_id,
          role_kind: 'MODEL', status: 'COMPLETED', model_version: 'controlled-model',
          usage: { calls: 1, actual_cost_total: null, actual_cost_currency: null, actual_cost_status: 'UNKNOWN' }, limitations: [], error: null })),
      }],
    } }, fees: null, extra_original: { unknown: null, nested: [{ preserved: true }] } };
}
function summary(id = RUN_A) {
  return { backtest_id: id, evidence_label: 'CONTROLLED/REPLAY', status: 'COMPLETED',
    period: { start_date: '2026-06-01', end_date: '2026-06-05' }, finished_at: null, return_pct: null };
}
function page(id = RUN_A) {
  return { evidence_label: 'CONTROLLED/REPLAY', reports: [summary(id)], has_more: false,
    limit: 20, next_cursor: null, through_backtest_id: id };
}

function harness({ readReport = async id => report(id), post = async (path, body) => report(body.backtest_id),
  status = async id => ({ backtest_id: id, status: 'COMPLETED' }), run = async () => ({ backtest_id: RUN_A }) } = {}) {
  const elements = new Map(), downloads = [], blobs = new Map(), calls = [], timers = new Map();
  let nextTimer = 0;
  class Element {
    constructor(tag = 'div') { this.tagName = tag; this.listeners = new Map(); this.value = ''; this._text = ''; this._html = ''; }
    set innerHTML(value) {
      this._html = String(value); this._text = '';
      for (const match of this._html.matchAll(/id="([^"]+)"/g)) elements.set(match[1], new Element());
    }
    get innerHTML() { return this._html; }
    set textContent(value) { this._text = String(value); this._html = ''; }
    get textContent() { return this._text; }
    addEventListener(name, fn) { this.listeners.set(name, fn); }
    click() { if (this.tagName === 'a') downloads.push(this); return this.listeners.get('click')?.(); }
    append() {} remove() {}
  }
  for (const id of ['backtest-body', 'bt-archive-list', 'bt-archive-report', 'bt-archive-refresh', 'bt-archive-export-status']) elements.set(id, new Element());
  const context = vm.createContext({ console, Blob, TextEncoder, AbortController, Date,
    ...reportHelpers, escapeHtml, visibleLedger, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
    minuteReplayReportHtml: () => '', minuteReplayPanelHtml: () => '', mountMinuteReplayPanel: () => {},
    getWorkbench: () => context.state, $: id => elements.get(id) ?? null,
    document: { createElement: tag => new Element(tag), body: { append() {} } },
    URL: { createObjectURL(blob) { const url = `blob:${blobs.size}`; blobs.set(url, blob); return url; }, revokeObjectURL() {} },
    notice() {}, currentCommandKey: () => 'unused',
    setTimeout(fn, ms) { const id = ++nextTimer; timers.set(id, { fn, ms }); return id; },
    clearTimeout: id => timers.delete(id),
    post: async (path, body, options) => { calls.push({ path, body }); return post(path, body, options); },
    backtestReport: async id => { calls.push({ path: 'report', id }); return readReport(id); },
    backtestStatus: async id => { calls.push({ path: 'status', id }); return status(id); },
    backtestRun: async payload => { calls.push({ path: 'run' }); return run(payload); },
  });
  context.state = { account_setup: { status: 'INITIALIZED', account: { account_id: 'account-a' } } };
  vm.runInContext(functions + '\n globalThis.ui = { btLoadReport, btLoadArchivedReport, btLoadArchivedReports, btShowForm, btStartPolling, btSubmit, btPollSubmission, btRefreshReportAccount, btExportAllArchivedReports };', context);
  context.ui.btRefreshReportAccount(context.state);
  return { ui: context.ui, calls, downloads, blobs, timers, elements,
    text: id => elements.get(id).innerHTML + elements.get(id).textContent,
    switch(accountId = 'account-b') {
      context.state = accountId ? { account_setup: { status: 'INITIALIZED', account: { account_id: accountId } } } : null;
      context.ui.btRefreshReportAccount(context.state);
    },
    async download(buttonId) {
      elements.get(buttonId).click();
      return JSON.parse(await blobs.get(downloads.at(-1).href).text());
    },
  };
}

test('active full report uses shared research renderer and exports all original coverage', async () => {
  const original = report();
  const h = harness({ readReport: async () => original });
  await h.ui.btLoadReport(RUN_A, { status: 'COMPLETED' });
  assert.ok(h.text('backtest-body').includes(reportHelpers.renderResearchExecution(original)));
  assert.match(h.text('backtest-body'), /HISTORICAL_NEWS_UNAVAILABLE/);
  assert.deepEqual(await h.download('bt-export-report'), original);
  assert.deepEqual(h.calls.map(x => x.path), ['report']);
});

test('cold account archive full report uses same renderer and unchanged JSON', async () => {
  const original = report();
  const h = harness(); // Account exists without any Runtime or Ledger.
  await h.ui.btLoadArchivedReport(RUN_A);
  assert.ok(h.text('bt-archive-report').includes(reportHelpers.renderResearchExecution(original)));
  assert.deepEqual(await h.download('bt-archive-export-report'), original);
  assert.deepEqual(h.calls.map(x => x.path), ['/api/workbench/backtest_archived_report']);
});

test('legacy report without execution records remains readable and JSON does not acquire inferred fields', async () => {
  const original = report(); delete original.coverage.research_execution;
  const h = harness({ readReport: async () => original });
  await h.ui.btLoadReport(RUN_A, { status: 'COMPLETED' });
  assert.match(h.text('backtest-body'), /未记录/);
  assert.deepEqual(await h.download('bt-export-report'), original);
});

for (const [field, value] of [['backtest_id', RUN_B], ['evidence_label', 'NATURAL_PAPER'], ['status', 'RUNNING']]) {
  test(`active report refuses mismatched ${field}`, async () => {
    const h = harness({ readReport: async () => ({ ...report(), [field]: value }) });
    await h.ui.btLoadReport(RUN_A, { status: 'COMPLETED' });
    assert.match(h.text('backtest-body'), /身份、终态/);
    assert.equal(h.elements.has('bt-export-report'), false);
    assert.equal(h.downloads.length, 0);
  });
}

test('newer archive selection wins over old success and old failure', async () => {
  for (const fail of [false, true]) {
    const old = deferred();
    const h = harness({ post: async (_path, body) => body.backtest_id === RUN_A ? old.promise : report(RUN_B) });
    const pending = h.ui.btLoadArchivedReport(RUN_A);
    await h.ui.btLoadArchivedReport(RUN_B);
    fail ? old.reject(new Error('stale-error')) : old.resolve(report());
    await pending;
    assert.match(h.text('bt-archive-report'), new RegExp(RUN_B));
    assert.doesNotMatch(h.text('bt-archive-report'), /stale-error/);
    assert.equal((await h.download('bt-archive-export-report')).backtest_id, RUN_B);
  }
});

test('A to B to A discards late active and archive reports and stale download callbacks', async () => {
  for (const archived of [false, true]) {
    const old = deferred(); let delay = false;
    const reply = async () => delay ? old.promise : report();
    const h = harness({ readReport: reply, post: reply });
    const load = () => archived ? h.ui.btLoadArchivedReport(RUN_A) : h.ui.btLoadReport(RUN_A, { status: 'COMPLETED' });
    await load();
    const oldButton = h.elements.get(archived ? 'bt-archive-export-report' : 'bt-export-report');
    delay = true;
    const pending = load();
    h.switch(); h.switch('account-a');
    oldButton.click();
    old.resolve(report()); await pending;
    assert.equal(h.downloads.length, 0);
    assert.doesNotMatch(h.text(archived ? 'bt-archive-report' : 'backtest-body'), /observed-original-run/);
  }
});

test('new active report selection cannot be overwritten by an older load', async () => {
  const old = deferred();
  const h = harness({ readReport: async id => id === RUN_A ? old.promise : report(id) });
  const pending = h.ui.btLoadReport(RUN_A, { status: 'COMPLETED' });
  await h.ui.btLoadReport(RUN_B, { status: 'COMPLETED' });
  old.resolve(report()); await pending;
  assert.match(h.text('backtest-body'), new RegExp(RUN_B));
  assert.equal((await h.download('bt-export-report')).backtest_id, RUN_B);
});

test('archive refresh invalidates pending detail while account switch discards old directory', async () => {
  const detail = deferred(), directory = deferred();
  const h = harness({ post: async path => path.endsWith('_report') ? detail.promise : directory.promise });
  const pendingDetail = h.ui.btLoadArchivedReport(RUN_A);
  const pendingPage = h.ui.btLoadArchivedReports();
  detail.resolve(report()); await pendingDetail;
  assert.equal(h.text('bt-archive-report'), '');
  h.switch(); h.switch('account-a');
  directory.resolve(page()); await pendingPage;
  assert.doesNotMatch(h.text('bt-archive-list'), new RegExp(RUN_A));
  assert.equal(h.elements.get('bt-archive-refresh').disabled, false);
});

test('scoped terminal polling reads one status then full report and leaves no old refresh timer', async () => {
  const h = harness();
  await h.ui.btStartPolling(RUN_A);
  assert.deepEqual(h.calls.map(x => x.path), ['status', 'report']);
  assert.ok(h.text('backtest-body').includes(reportHelpers.renderResearchExecution(report())));
  assert.equal(h.timers.size, 0);
});

test('late terminal status after account switch cannot fetch a report or render in new account', async () => {
  const old = deferred();
  const h = harness({ status: async () => old.promise });
  const pending = h.ui.btStartPolling(RUN_A);
  h.switch(); old.resolve({ backtest_id: RUN_A, status: 'COMPLETED' }); await pending;
  assert.deepEqual(h.calls.map(x => x.path), ['status']);
  assert.doesNotMatch(h.text('backtest-body'), new RegExp(RUN_A));
});

test('changing account wakes and stops an idle polling timer without another status read', async () => {
  const h = harness({ status: async () => ({ backtest_id: RUN_A, status: 'RUNNING' }) });
  const pending = h.ui.btStartPolling(RUN_A); await settle();
  assert.equal(h.timers.size, 1);
  h.switch(); await pending;
  assert.equal(h.timers.size, 0);
  assert.deepEqual(h.calls.map(x => x.path), ['status']);
});

test('late submission receipt after account switch cannot start old-account polling', async () => {
  const old = deferred(); const h = harness({ run: async () => old.promise });
  for (const [id, value] of Object.entries({ 'bt-symbols': '600519.SH', 'bt-start': '2026-06-01',
    'bt-end': '2026-06-05', 'bt-cash': '100000', 'bt-clock': '600' })) h.elements.get(id).value = value;
  const pending = h.ui.btSubmit(); h.switch();
  old.resolve({ backtest_id: RUN_A }); await pending;
  assert.deepEqual(h.calls.map(x => x.path), ['run']);
});

test('late pending submission status cannot restart a run after account changes', async () => {
  const old = deferred(); const h = harness({ post: async () => old.promise });
  const pending = h.ui.btPollSubmission('submission-a'); h.switch();
  old.resolve({ submission_status: 'COMMITTED', receipt: { backtest_id: RUN_A } }); await pending;
  assert.deepEqual(h.calls.map(x => x.path), ['/api/workbench/backtest_submission_status']);
});

test('workbench refresh wires report account invalidation without a model or mutation path', () => {
  assert.match(source, /onWorkbenchRefresh\(btRefreshReportAccount\)/);
  assert.match(source, /renderResearchExecution, serializeBacktestReport/);
});

test('complete archive JSON preserves original research coverage and unknown fields', async () => {
  const h = harness({ post: async (path, body) => path.endsWith('_list') ? page() : report(body.backtest_id) });
  await h.ui.btLoadArchivedReports();
  await h.ui.btExportAllArchivedReports();
  assert.equal(h.downloads.length, 1);
  const body = JSON.parse(await h.blobs.get(h.downloads[0].href).text());
  assert.equal(body.complete, true);
  assert.deepEqual(body.reports, [report()]);
});

test('account changes abort full archive export without a partial file or stale completion status', async () => {
  const old = deferred(); let reads = 0;
  const h = harness({ post: async () => ++reads === 1 ? page() : old.promise });
  await h.ui.btLoadArchivedReports();
  const pending = h.ui.btExportAllArchivedReports();
  h.switch(); h.switch('account-a');
  old.resolve(page()); await pending;
  assert.equal(h.downloads.length, 0);
  assert.match(h.text('bt-archive-export-status'), /请读取当前账户/);
  assert.doesNotMatch(h.text('bt-archive-export-status'), /已取消|已核验/);
});
