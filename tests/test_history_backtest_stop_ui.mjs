import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import * as reportHelpers from '../src/aq_next/static/js/backtest-report-export.js';
import { backtestStop, backtestStatus, backtestReport } from '../src/aq_next/static/js/api.js';
import { currentCommandKey } from '../src/aq_next/static/js/terminal/command.js';
import { visibleLedger, restoredHistoryAccountId, stoppedProfileHistoryAccountId } from '../src/aq_next/static/js/workbench-state.js';

// Original page functions and API/error parsing; only DOM, timers and HTTP
// responses are controlled. No host, recovery, model or actual backtest runs.
const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
const functions = source.slice(source.indexOf('const BT_SECTION_ID'), source.indexOf('// ---- 挂载'));
const RUN_A = 'bt-20261027T010000Z-aaaaaaaa';
const RUN_B = 'bt-20261027T020000Z-bbbbbbbb';
const STOP = '/api/workbench/backtest_stop';
const STATUS = '/api/workbench/backtest_status';
const REPORT = '/api/workbench/backtest_report';
const settle = () => new Promise(resolve => setImmediate(resolve));
const deferred = () => { let resolve, reject; const promise = new Promise((a, b) => { resolve = a; reject = b; }); return { promise, resolve, reject }; };
const escapeHtml = value => String(value ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const accepted = (id = RUN_A, overrides = {}) => ({ backtest_id: id, status: 'RUNNING',
  stop_accepted: true, stop_requested: true, evidence_label: 'CONTROLLED/REPLAY', ...overrides });
const http = (body, status = 200) => ({ ok: status >= 200 && status < 300, status, json: async () => structuredClone(body) });

function harness({ stop = async body => http(accepted(body.backtest_id)), status } = {}) {
  const elements = new Map(), notices = [], calls = [], timers = new Map(), jobs = [], storage = new Map();
  let nextTimer = 0;
  let terminal = null;
  class Element {
    constructor(tag = 'div') { this.tagName = tag; this.listeners = new Map(); this.value = ''; this._text = ''; this._html = ''; this.children = new Map(); this.disabled = false; }
    clearChildren() { for (const [id, child] of this.children) if (elements.get(id) === child) elements.delete(id); this.children.clear(); }
    set innerHTML(value) {
      this.clearChildren(); this._html = String(value); this._text = '';
      for (const match of this._html.matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
        const child = new Element(match[1]); child.disabled = /\bdisabled\b/.test(match[2]);
        elements.set(match[3], child); this.children.set(match[3], child);
      }
    }
    get innerHTML() { return this._html; }
    set textContent(value) { this.clearChildren(); this._text = String(value); this._html = ''; }
    get textContent() { return this._text; }
    addEventListener(name, fn) { this.listeners.set(name, fn); }
    click() { if (!this.disabled) return this.listeners.get('click')?.(); }
    invoke() { return this.listeners.get('click')?.(); }
    append() {} remove() {}
  }
  for (const id of ['backtest-body', 'bt-archive-list', 'bt-archive-report', 'bt-archive-refresh', 'bt-archive-export-status']) elements.set(id, new Element());
  globalThis.window = { __AQN_TOKEN: 'controlled-test-token' };
  globalThis.sessionStorage = { getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value), removeItem: key => storage.delete(key) };
  globalThis.fetch = async (path, init) => {
    const body = JSON.parse(init.body);
    calls.push({ path, body });
    assert.ok([STOP, STATUS, REPORT].includes(path), `unexpected side effect or route: ${path}`);
    if (path === STOP) return stop(body);
    if (path === STATUS) return status ? status(body) : http({ backtest_id: body.backtest_id,
      status: terminal || 'RUNNING', days_done: 1, days_total: 2, orders_filled: 0 });
    return http({ backtest_id: body.backtest_id, status: terminal || 'COMPLETED', evidence_label: 'CONTROLLED/REPLAY',
      period: { start_date: '2026-06-01', end_date: '2026-06-05' }, coverage: {}, fees: null });
  };
  const context = vm.createContext({ console, Blob, TextEncoder, AbortController, Date,
    ...reportHelpers, escapeHtml, visibleLedger, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
    minuteReplayReportHtml: () => '', minuteReplayPanelHtml: () => '', mountMinuteReplayPanel: () => {},
    getWorkbench: () => context.state, $: id => elements.get(id) ?? null,
    document: { createElement: tag => new Element(tag), body: { append() {} } },
    notice: (title, body) => notices.push({ title, body }), currentCommandKey,
    backtestStop, backtestStatus, backtestReport,
    backtestRun() { assert.fail('stop flow must never start or rerun a backtest'); },
    post() { assert.fail('stop flow must use its original API helpers'); },
    setTimeout(fn, ms) { const id = ++nextTimer; timers.set(id, { fn, ms }); return id; },
    clearTimeout: id => timers.delete(id),
  });
  context.state = { account_setup: { status: 'INITIALIZED', account: { account_id: 'account-a' } } };
  vm.runInContext(functions + '\n globalThis.ui = { btShowForm, btStartPolling, btRefreshReportAccount };', context);
  context.ui.btRefreshReportAccount(context.state);
  const result = {
    elements, calls, notices, timers,
    text(id) { const el = elements.get(id); return el ? el.innerHTML + el.textContent : ''; },
    button: () => elements.get('bt-stop'),
    async start(id = RUN_A) { jobs.push(context.ui.btStartPolling(id)); await settle(); },
    async tick() { const timer = [...timers].find(([, row]) => row.ms === 2000); assert.ok(timer, 'original status poll is waiting'); timers.delete(timer[0]); timer[1].fn(); await settle(); },
    switch(accountId = 'account-b') {
      context.state = accountId ? { account_setup: { status: 'INITIALIZED', account: { account_id: accountId } } } : null;
      context.ui.btRefreshReportAccount(context.state);
    },
    async finish(state) { terminal = state; await result.tick(); await Promise.all(jobs); },
    async close() { context.ui.btShowForm(); await Promise.all(jobs); },
  };
  return result;
}

test('valid stop acknowledgement names original run and waits for the status reader', async () => {
  const h = harness();
  try {
    await h.start(); await h.button().click();
    const request = h.calls.find(call => call.path === STOP);
    assert.equal(request.body.backtest_id, RUN_A);
    assert.match(request.body.command_key, /^terminal:backtest_stop:/);
    assert.equal(h.notices.length, 1);
    assert.match(h.notices[0].body, /请求已送达/);
    assert.match(h.notices[0].body, /等待.*终态/);
    assert.doesNotMatch(h.notices[0].body, /终态为 STOPPED|必然|一定.*停止/);
    assert.equal(h.calls.some(call => call.path === REPORT), false);
    assert.equal(h.button().disabled, true);
    assert.match(h.text('backtest-body'), /运行中/);
  } finally { await h.close(); }
});

for (const [name, body] of [
  ['null body', null], ['array body', []], ['missing run id', { stop_accepted: true, stop_requested: true }],
  ['wrong run id', accepted(RUN_B)], ['missing accepted flag', { backtest_id: RUN_A, stop_requested: true }],
  ['missing requested flag', { backtest_id: RUN_A, stop_accepted: true }],
  ['false accepted flag', accepted(RUN_A, { stop_accepted: false })],
  ['false requested flag', accepted(RUN_A, { stop_requested: false })],
  ['string accepted flag', accepted(RUN_A, { stop_accepted: 'true' })],
  ['numeric requested flag', accepted(RUN_A, { stop_requested: 1 })],
]) {
  test(`invalid stop acknowledgement cannot report success: ${name}`, async () => {
    const h = harness({ stop: async () => http(body) });
    try {
      await h.start(); await h.button().click();
      assert.equal(h.notices.length, 0);
      assert.equal(h.button().disabled, false);
      assert.match(h.text('bt-stop-error'), /停止|回执|响应/);
      assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
      assert.equal(h.calls.some(call => call.path === REPORT), false);
    } finally { await h.close(); }
  });
}

test('409 owner unavailable keeps an actionable refusal through status refresh and permits only manual retry', async () => {
  const h = harness({ stop: async () => http({ error: 'BACKTEST_STOP_OWNER_UNAVAILABLE', code: 'BACKTEST_STOP_OWNER_UNAVAILABLE' }, 409) });
  try {
    await h.start(); await h.button().click();
    assert.equal(h.notices.length, 0);
    assert.match(h.text('bt-stop-error'), /当前宿主.*无法.*停止/);
    const refusal = h.text('bt-stop-error');
    assert.equal(h.button().disabled, false);
    await h.tick();
    assert.equal(h.text('bt-stop-error'), refusal);
    assert.equal(h.button().disabled, false);
    assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
    assert.equal(h.calls.some(call => call.path === REPORT), false);
    await h.button().click();
    assert.equal(h.calls.filter(call => call.path === STOP).length, 2);
  } finally { await h.close(); }
});

test('network failure restores the visible button and cannot become a successful stop', async () => {
  const h = harness({ stop: async () => { throw new Error('controlled disconnect'); } });
  try {
    await h.start(); await h.button().click();
    assert.equal(h.notices.length, 0);
    assert.equal(h.button().disabled, false);
    assert.match(h.text('bt-stop-error'), /controlled disconnect/);
    await h.tick();
    assert.match(h.text('bt-stop-error'), /controlled disconnect/);
    assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
  } finally { await h.close(); }
});

test('pending stop survives status repaint without accepting a second click', async () => {
  const pending = deferred(); const h = harness({ stop: async () => pending.promise });
  try {
    await h.start(); const oldButton = h.button(); const stop = oldButton.click();
    assert.equal(oldButton.disabled, true);
    await h.tick();
    assert.notEqual(h.button(), oldButton);
    assert.equal(h.button().disabled, true);
    await h.button().invoke(); // A queued click must be rejected in the handler too.
    assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
    pending.resolve(http(accepted())); await stop;
    assert.equal(h.notices.length, 1);
    assert.equal(h.button().disabled, true);
    await h.tick();
    assert.equal(h.button().disabled, true);
    await h.button().invoke();
    assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
  } finally { await h.close(); }
});

for (const outcome of ['accepted', 'error']) {
  test(`account A to B to A discards late stop ${outcome}`, async () => {
    const pending = deferred(); const h = harness({ stop: async () => pending.promise });
    try {
      await h.start(); const stop = h.button().click();
      h.switch(); h.switch('account-a'); await h.start();
      const before = h.text('bt-stop-error');
      outcome === 'accepted' ? pending.resolve(http(accepted())) : pending.reject(new Error('stale-stop-error'));
      await stop;
      assert.equal(h.notices.length, 0);
      assert.equal(h.text('bt-stop-error'), before);
      assert.equal(h.button().disabled, false);
    } finally { await h.close(); }
  });
}

test('a different selected run ignores old stop response and leaves its button usable', async () => {
  const pending = deferred(); const h = harness({ stop: async () => pending.promise });
  try {
    await h.start(); const stop = h.button().click();
    await h.start(RUN_B);
    pending.resolve(http(accepted())); await stop;
    assert.equal(h.notices.length, 0);
    assert.equal(h.button().disabled, false);
    assert.match(h.text('backtest-body'), new RegExp(RUN_B));
    assert.equal(h.text('bt-stop-error'), '');
  } finally { await h.close(); }
});

for (const status of ['STOPPED', 'FAILED', 'COMPLETED']) {
  test(`accepted stop displays actual polled ${status} report`, async () => {
    const h = harness();
    try {
      await h.start(); await h.button().click();
      await h.finish(status);
      const label = { STOPPED: '已停止', FAILED: '失败', COMPLETED: '已完成' }[status];
      assert.match(h.text('backtest-body'), new RegExp(label));
      assert.equal(h.calls.filter(call => call.path === REPORT).length, 1);
      assert.equal(h.calls.filter(call => call.path === STOP).length, 1);
      assert.equal(h.button(), undefined);
      if (status !== 'STOPPED') assert.doesNotMatch(h.text('backtest-body'), /已停止 · 报告保留/);
    } finally { await h.close(); }
  });
}
