// Integration contract tests for the T10 home mount: 首页风控与额度侧栏 +
// 研究决策流 + 状态卡门禁行 + aqn-event-select 联动 + 轮询生命周期.
//
// Style follows tests/test_risk_frontend_risk_view.mjs and
// tests/test_terminal_views.mjs: real view modules are imported and rendered
// under node with a minimal browser shim, and the produced HTML is asserted
// on.  The fetch shim records every call so the polling contract (since
// cursor, page size, hidden-page pause, stop-on-leave, single active runtime)
// is verified against actual requests, not source text.  These are unit
// contracts, not runtime evidence.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createHash } from 'node:crypto';

const root = new URL('../src/aq_next/static/js/', import.meta.url);

// ---- minimal DOM shim ------------------------------------------------------

globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.CSS ??= { escape: (value) => String(value).replace(/[^a-zA-Z0-9_-]/g, '_') };
globalThis.document = {
  hidden: false,
  visibilityState: 'visible',
  getElementById: () => null,
  activeElement: null,
  querySelectorAll: () => [],
  addEventListener() {},
  removeEventListener() {},
};
globalThis.CustomEvent = class CustomEvent {
  constructor(type, init = {}) { this.type = type; this.detail = init.detail ?? null; }
};
const localStorageValues = new Map();
globalThis.localStorage = {
  getItem(key) { return localStorageValues.get(key) ?? null; },
  setItem(key, value) { localStorageValues.set(key, String(value)); },
  removeItem(key) { localStorageValues.delete(key); },
};

function parseNodes(html) {
  const out = [];
  const stack = [{ children: out }];
  const tagRe = /<\/?([a-zA-Z][a-zA-Z0-9]*)((?:[^>"]|"[^"]*")*?)(\/)?>/g;
  const attrRe = /([a-zA-Z-]+)(?:="([^"]*)")?/g;
  let m;
  const voidTags = new Set(['input', 'br', 'img', 'option', 'hr']);
  while ((m = tagRe.exec(html)) !== null) {
    const [full, tag, attrTextRaw, slash] = m;
    const attrText = full.startsWith('</') ? '' : attrTextRaw;
    if (full.startsWith('</')) {
      for (let i = stack.length - 1; i > 0; i -= 1) if (stack[i].tag === tag) { stack.length = i; break; }
      continue;
    }
    const attrs = {};
    let am;
    attrRe.lastIndex = 0;
    while ((am = attrRe.exec(attrText)) !== null) attrs[am[1]] = am[2] ?? '';
    const node = makeNode(tag, attrs);
    node.parent = stack[stack.length - 1];
    stack[stack.length - 1].children.push(node);
    if (!slash && !voidTags.has(tag)) stack.push(node);
  }
  return out;
}

function makeNode(tag, attrs = {}) {
  let htmlSource = '';
  const node = {
    tag,
    attrs: { ...attrs },
    children: [],
    parent: null,
    listeners: {},
    scrollTop: 0,
    valueOverride: undefined,
    checkedOverride: undefined,
    get id() { return this.attrs.id || ''; },
    set id(value) { this.attrs.id = String(value ?? ''); },
    get value() { return this.valueOverride ?? this.attrs.value ?? ''; },
    set value(value) { this.valueOverride = String(value ?? ''); },
    get checked() { return this.checkedOverride ?? Object.prototype.hasOwnProperty.call(this.attrs, 'checked'); },
    set checked(value) {
      this.checkedOverride = Boolean(value);
      if (this.checkedOverride) this.attrs.checked = '';
      else delete this.attrs.checked;
    },
    get hidden() { return 'hidden' in this.attrs; },
    getAttribute(name) { return Object.prototype.hasOwnProperty.call(this.attrs, name) ? this.attrs[name] : null; },
    setAttribute(name, value) { this.attrs[name] = String(value); },
    removeAttribute(name) { delete this.attrs[name]; },
    hasAttribute(name) { return Object.prototype.hasOwnProperty.call(this.attrs, name); },
    addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); },
    removeEventListener() {},
    replaceChildren(...children) {
      this.children = children;
      for (const child of children) child.parent = this;
    },
    insertAdjacentHTML(position, html) {
      const nodes = parseNodes(html);
      if (position === 'beforeend') this.children.push(...nodes);
      else if (position === 'afterbegin') this.children.unshift(...nodes);
      for (const child of nodes) child.parent = this;
    },
    dispatchEvent(evt) {
      if (!evt.target) evt.target = this;
      let cur = this;
      while (cur) {
        for (const fn of cur.listeners[evt.type] || []) fn(evt);
        cur = cur.parent;
      }
      return true;
    },
    async dispatchEventAsync(evt) {
      if (!evt.target) evt.target = this;
      let cur = this;
      while (cur) {
        for (const fn of cur.listeners[evt.type] || []) await fn(evt);
        cur = cur.parent;
      }
      return true;
    },
    closest(selector) {
      let cur = this;
      while (cur) { if (cur.matchesSimple(selector)) return cur; cur = cur.parent; }
      return null;
    },
    contains(node) {
      let cur = node;
      while (cur) { if (cur === this) return true; cur = cur.parent; }
      return false;
    },
    querySelectorAll(selector) {
      const found = [];
      const walk = (parent) => { for (const child of parent.children) { if (child.matchesSimple(selector)) found.push(child); walk(child); } };
      walk(this);
      return found;
    },
    querySelector(selector) { return this.querySelectorAll(selector)[0] || null; },
    matchesSimple(selector) {
      return selector.split(',').some((group) => {
        let simple = group.trim();
        if (!simple) return false;
        const mustBeChecked = simple.endsWith(':checked');
        if (mustBeChecked) simple = simple.slice(0, -8);
        if (simple.startsWith('.')) {
          const className = simple.slice(1);
          return !mustBeChecked && String(this.attrs.class || '').split(/\s+/).includes(className);
        }
        if (simple.startsWith('#')) {
          return !mustBeChecked && this.attrs.id === simple.slice(1);
        }
        const tagMatch = simple.match(/^([a-zA-Z][a-zA-Z0-9-]*)/);
        const tagName = tagMatch?.[1] || '';
        if (tagName && this.tag !== tagName) return false;
        if (!tagName && !simple.startsWith('[')) return false;
        let rest = tagName ? simple.slice(tagName.length) : simple;
        const attributes = [...rest.matchAll(/\[([a-zA-Z0-9_-]+)(?:="([^"]*)")?\]/g)];
        rest = rest.replace(/\[([a-zA-Z0-9_-]+)(?:="([^"]*)")?\]/g, '');
        if (rest.trim()) return false;
        for (const match of attributes) {
          const [, name, value] = match;
          if (!Object.prototype.hasOwnProperty.call(this.attrs, name)) return false;
          if (value !== undefined && this.attrs[name] !== value) return false;
        }
        return !mustBeChecked || this.checked;
      });
    },
  };
  Object.defineProperty(node, 'innerHTML', {
    set(html) {
      htmlSource = String(html ?? '');
      node.children = parseNodes(htmlSource);
      for (const child of node.children) child.parent = node;
    },
    get() { return htmlSource; },
  });
  // data-home-* mounts also read .outerHTML writes in updateRiskDynamic; the
  // shim tolerates them as inert property writes (plain-object assignment).
  return node;
}
function makeViewRoot() {
  const rootEl = makeNode('div', { id: 'view-root' });
  const controlSummary = makeNode('section', { class: 'terminal-control-summary' });
  const streamHost = makeNode('div', { class: 'home-event-stream', 'data-home-event-stream': '' });
  const riskHost = makeNode('details', { class: 'card terminal-risk', 'data-home-risk-details': '' });
  for (const child of [controlSummary, streamHost, riskHost]) { child.parent = rootEl; rootEl.children.push(child); }
  return rootEl;
}

// ---- fetch shim ------------------------------------------------------------

const calls = [];
const fetchResponses = { policy: null, events: [], confirmHandler: null };
let workbenchResponseState = null;
globalThis.fetch = async (url, init = {}) => {
  const href = String(url);
  calls.push({ url: href, method: init.method || 'GET', body: init.body ? JSON.parse(init.body) : null });
  if (href.startsWith('/api/workbench')) {
    return { ok: true, status: 200, async json() { return workbenchResponseState || baseState; } };
  }
  if (href === '/api/risk-policy/preview') {
    const request = JSON.parse(init.body || '{}');
    return { ok: true, status: 200, async json() {
      return {
        base_risk_policy_version: request.base_risk_policy_version,
        candidate_risk_policy_version: request.base_risk_policy_version + 1,
        candidate_digest: 'c'.repeat(64),
        changes: [{ path: 'rules.round_max_buy_qty', before: 300, after: request.patch?.rules?.round_max_buy_qty }],
      };
    } };
  }
  if (href === '/api/risk-policy/confirm') {
    const request = JSON.parse(init.body || '{}');
    if (fetchResponses.confirmHandler) return fetchResponses.confirmHandler(request);
    return { ok: true, status: 200, async json() { return { status: 'PENDING', approval_id: request.approval_id }; } };
  }
  if (href === '/api/risk-policy') {
    return { ok: true, status: 200, async json() { return fetchResponses.policy; } };
  }
  if (href.startsWith('/api/events')) {
    if (fetchResponses.events.length) return { ok: true, status: 200, async json() { return fetchResponses.events.shift(); } };
    const u = new URL(href, 'http://test.local');
    const since = u.searchParams.get('since') || '0';
    if (since === '0' && firstPage) return { ok: true, status: 200, async json() { return firstPage; } };
    return { ok: true, status: 200, async json() { return { events: [], next_since: null, has_more: false, latest_event_id: 0, generation: firstPage?.generation }; } };
  }
  if (href.startsWith('/api/market-data')) {
    return { ok: true, status: 200, async json() {
      return { symbol: '000001.SZ', instrument_id: 'CN.SZ.000001', interval: '1d',
        bars: [{ time: '2026-09-29', open: '10.00', high: '10.80', low: '9.90', close: '10.50', volume: 1000 }],
        quote: { last: '10.60', change: '0.10', change_pct: '0.95', as_of: '2026-09-29T15:00:00+08:00' },
        data: { provider: 'test-observed', display_only: true } };
    } };
  }
  return { ok: false, status: 404, async json() { return { error: 'not found' }; } };
};

let firstPage = null;

// ---- module under test ------------------------------------------------------

const { captureDraft, restoreDraft } = await import(new URL('terminal/draft.js', root));
const terminalStore = await import(new URL('terminal/store.js', root));

const {
  renderHome, quotaSummaryRow, riskGateLine, homeSymbolFor,
  applyEventSelection, initHomeRuntimePolicies, stopHomeRuntimePolicies,
  __resetHomeRuntimeForTest,
} = await import(new URL('views/home.js', root));

// Fixture shaped like the live /api/workbench spot-cash payload (subset the
// views read; mirrors tests/test_terminal_home_rework.mjs; readiness:null
// because normalizeState requires the key when store.refresh() runs).
const baseLedger = {
  cash: '98861.98', available_cash: '98861.98', initial_cash: '100000.00',
  realized_pnl: '-13.61', version: 4, new_enabled: true, paused: false,
  lots: [{ instrument_id: '600000.SH', quantity: 100, cost: '1138.02', sellable_date: '2026-09-30', order_id: 'o-2' }],
  orders: {
    'o-1': { order_id: 'o-1', state: 'ACCEPTED', accepted_at: '2026-09-29T10:05:00+08:00',
             terms: { instrument_id: '600000.SH', side: 'BUY', quantity: 100, limit_price: '10.60' } },
  },
};
const baseState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  readiness: null,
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

const POLICY = {
  risk_policy_version: 5,
  mode: 'RESEARCH_ONLY',
  rules: { round_max_buy_qty: 300 },
  active_locks: [{ lock_id: 'risk-lock-abc', status: 'ACTIVE', rule: 'R1' }],
  quota: {
    round_key: 'paper-task-42', trading_day: '2026-09-30',
    bought_qty: 200, sold_qty: 0, total_qty: 200, orders_used: 2,
    buy_amount_used: '21000.00', remaining_amount: '29000.00',
    caps: { round_max_buy_qty: 300, round_max_sell_qty: 200, round_max_total_qty: 400, round_max_orders: 4 },
    remaining: { buy: 100, sell: 200, total: 200 },
  },
  updated_at: '2026-09-30T07:00:00+08:00',
};

// ---------------------------------------------------------------------------
// 1. renderHome includes the two T10 sections alongside the existing contract
// ---------------------------------------------------------------------------

fetchResponses.policy = POLICY;
const homeHtml = await renderHome(baseState);
assert.match(homeHtml, /data-home-risk-details/, 'home renders the risk sidebar details');
assert.match(homeHtml, /data-home-event-stream/, 'home renders the event stream mount');
assert.match(homeHtml, /<summary>风控与额度<\/summary>/, 'risk sidebar is a collapsible details block');
assert.match(homeHtml, /data-home-quota-summary/, 'quota summary row renders');
assert.match(homeHtml, /本轮额度/, 'quota summary is labelled 本轮额度');
assert.match(homeHtml, /风控门禁：/, 'status card carries the risk gate line (cash branch)');
assert.match(homeHtml, /data-gate-mode="/, 'gate line renders the backend mode');
assert.match(homeHtml, /terminal-ledger-tabs/, 'existing ledger tabs untouched');
assert.match(homeHtml, /研究决策事件流/, 'T09 event stream headline present');

// An initialized Bootstrap summary is readable money, not an opened Paper
// runtime. It must neither hide that money nor mount runtime-only pollers.
const bootstrapState = {
  ...baseState, stage: 'ACCOUNT_SETUP_NOT_READY', runtime: null, scheduler: null,
  application: { status: 'NOT_READY', mode: 'PAPER' },
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: {
    account_id: 'bootstrap-account', initial_cash: '100000.00', cash: '100000.00',
    available_cash: '100000.00', realized_pnl: '0.00', version: 0,
    new_enabled: false, lots: [], orders: {},
  } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
const bootstrapHtml = await renderHome(bootstrapState);
assert.match(bootstrapHtml, /100,000\.00/, 'validated initialized account cash remains visible');
assert.doesNotMatch(bootstrapHtml, /data-home-event-stream|data-home-risk-details/, 'status-only Bootstrap never mounts runtime event or risk clients');
assert.match(bootstrapHtml, /完成账户准备并打开模拟盘后/, 'the lifecycle prerequisite must be visible');
const bootstrapRoot = makeNode('div', { id: 'view-root' });
bootstrapRoot.innerHTML = bootstrapHtml;
calls.length = 0;
assert.equal(await initHomeRuntimePolicies({ root: bootstrapRoot, document: globalThis.document }), null);
assert.equal(calls.filter(c => c.url.startsWith('/api/events') || c.url.startsWith('/api/risk-policy')).length, 0, 'Bootstrap does not repeatedly request unissued runtime capabilities');
const pausedOpenHtml = await renderHome({ ...baseState,
  application: { ...baseState.application, status: 'NOT_READY' },
  runtime: { ...baseState.runtime, ledger: { ...baseLedger, new_enabled: false } },
});
assert.match(pausedOpenHtml, /data-home-event-stream/, 'an opened but paused/not-ready runtime retains history access');

// ---------------------------------------------------------------------------
// 2. pure helpers: quota row / gate line / symbol normalization
// ---------------------------------------------------------------------------

assert.match(quotaSummaryRow(null), /本轮额度：—（无活动轮）/, 'no active round renders — never 0');
assert.match(quotaSummaryRow(null, { unread: true }), /待读取/, 'unread policy renders 待读取');
const qRow = quotaSummaryRow(POLICY.quota);
assert.match(qRow, /200 \/ 300/);
assert.match(qRow, /剩 100/);
assert.match(qRow, /round_key paper-task-42/);
assert.match(qRow, /本轮订单数/);
assert.match(qRow, /29,000\.00/, 'amount remaining renders');

assert.match(riskGateLine(POLICY), /严格只研究/);
assert.match(riskGateLine(POLICY), /生效锁 1 把/);
assert.match(riskGateLine(POLICY), /data-gate-mode="RESEARCH_ONLY"/);
const reduceOnly = riskGateLine({ mode: 'REDUCE_ONLY', active_locks: [] });
assert.match(reduceOnly, /仅减仓/);
assert.match(reduceOnly, /无生效锁/);
assert.match(riskGateLine(null), /待读取/, 'gate line never invents a mode');

assert.equal(homeSymbolFor('CN.SH.600000'), '600000.SH');
assert.equal(homeSymbolFor('600519'), '600519.SH');
assert.equal(homeSymbolFor('000001.sz'), '000001.SZ');
assert.equal(homeSymbolFor('600000.SH'), '600000.SH');
assert.equal(homeSymbolFor(''), '');
assert.equal(homeSymbolFor(null), '');
assert.equal(homeSymbolFor('GBP:XX-999'), '');

// ---------------------------------------------------------------------------
// 3. applyEventSelection: aqn-event-select detail -> 标的切换 via the existing
//    selectHomeSymbol + shared-store refresh channel (no new endpoint).
// ---------------------------------------------------------------------------

__resetHomeRuntimeForTest();
calls.length = 0;
const picked = await applyEventSelection({ instrument_id: 'CN.SZ.000001', round_key: 'r-9', order_id: 'o-9' });
assert.equal(picked.switched, true);
assert.equal(picked.symbol, '000001.SZ');
assert.ok(calls.some((c) => c.url.startsWith('/api/workbench')), 'selection re-reads the shared workbench state through the existing store refresh');
// the switched symbol reaches the chart through the very next home render
await renderHome(baseState);
const marketCalls = calls.filter((c) => c.url.startsWith('/api/market-data'));
assert.ok(marketCalls.some((c) => c.url.includes('symbol=000001.SZ')), 'the next home render charts the switched symbol');

calls.length = 0;
const empty = await applyEventSelection({ instrument_id: '', round_key: 'r-9' });
assert.equal(empty.switched, false, 'empty instrument_id: no action');
assert.equal(calls.filter((c) => c.url.startsWith('/api/workbench')).length, 0, 'no state refresh for an empty selection');
const nullSel = await applyEventSelection(null);
assert.equal(nullSel.switched, false, 'missing detail object is safe');

// ---------------------------------------------------------------------------
// 4. mount: gate line + quota + workspace painted; poll starts; since cursor
//    flows; aqn-event-select bubbles from stream rows.
// ---------------------------------------------------------------------------

firstPage = { events: [
    { event_id: 10, type: 'SCHEDULE_TASK_STARTED', ts: '2026-09-30T09:30:00+08:00', trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: null, severity: 'INFO', payload: { task_key: 'paper-round-42', strategy_version: 'v7' } },
    { event_id: 11, type: 'FILL_RECORDED', ts: '2026-09-30T09:34:00+08:00', trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: '600519', severity: 'INFO', payload: { fill_key: 'f-1', order_key: 'o-9', quantity: 100, price: '11.33', fee: '5.00' } },
  ], next_since: 11, has_more: false, latest_event_id: 11, generation: 'cache-A' };

const docState = { hidden: false, visibilityState: 'visible', listeners: {} };
const docShim = {
  get hidden() { return docState.hidden; },
  get visibilityState() { return docState.visibility; },
  addEventListener(type, fn) { (docState.listeners[type] ||= []).push(fn); },
  removeEventListener(type, fn) {
    const list = docState.listeners[type] || [];
    const i = list.indexOf(fn);
    if (i >= 0) list.splice(i, 1);
  },
  emit(type) { for (const fn of [...(docState.listeners[type] || [])]) fn(); },
};

__resetHomeRuntimeForTest();
let viewRoot = makeViewRoot();
calls.length = 0;
const manager = await initHomeRuntimePolicies({
  root: viewRoot, document: docShim, intervalMs: 5,
  scheduler: { setInterval: () => 1, clearInterval() {} },
});

assert.ok(manager && manager.running, 'mount returns a running manager');
assert.ok(viewRoot.querySelectorAll('[data-home-event-stream]').length === 1);
assert.ok(viewRoot.querySelector('[data-risk-gate-line]'), 'gate line inserted into the status card');
assert.ok(viewRoot.querySelector('[data-gate-mode="RESEARCH_ONLY"]'), 'gate mode painted from the loaded policy response');

const riskHost = viewRoot.querySelector('[data-home-risk-details]');
assert.ok(riskHost.querySelector('[data-risk-section="locks"]'), 'risk workspace locks section present');
assert.ok(riskHost.querySelector('[data-risk-section="quota"]'), 'risk workspace quota section present');
assert.ok(riskHost.querySelector('[data-risk-act="ack-lock"]'), 'acknowledge button present');
assert.ok(riskHost.querySelector('[data-risk-act="release-lock"]'), 'release button present');
const quotaNode = riskHost.querySelector('[data-home-quota-summary]');
assert.ok(quotaNode, 'quota summary node painted');
assert.ok(JSON.stringify(quotaNode.attrs).includes('data-home-quota-summary'));

await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
const eventCalls = calls.filter((c) => c.url.startsWith('/api/events'));
assert.ok(eventCalls.length >= 1, 'start() fetched immediately');
assert.match(eventCalls[0].url, /since=0/, 'first poll starts from the zero cursor');
assert.match(eventCalls[0].url, /limit=50/, 'poll uses the T09 store default page size');

await manager.refreshNow();
const cursorCall = calls.filter((c) => c.url.startsWith('/api/events')).find((c) => /since=11/.test(c.url));
assert.ok(cursorCall, 'next poll continues from the next_since cursor (11)');

const streamHost = viewRoot.querySelector('[data-home-event-stream]');
assert.ok(streamHost.querySelector('[data-es-panel]'), 'event stream panel rendered inside the mount');
assert.ok(streamHost.querySelector('[data-es-event="11"]'), 'event rows rendered');
assert.ok(streamHost.querySelector('[data-es-round="paper-round-42"]'), 'round grouping rendered');

// row event bubbles to the root listener and switches the chart symbol
calls.length = 0;
const fillRow = streamHost.querySelector('[data-es-event="11"]');
fillRow.dispatchEvent({ type: 'aqn-event-select', detail: { instrument_id: '600519', round_key: 'paper-round-42', order_id: 'o-9' } });
await new Promise((resolve) => setImmediate(resolve));
assert.ok(calls.some((c) => c.url.startsWith('/api/workbench')), 'aqn-event-select drives the symbol switch channel');

// empty instrument_id never acts
calls.length = 0;
const emptyRow = streamHost.querySelector('[data-es-event="10"]');
emptyRow.dispatchEvent({ type: 'aqn-event-select', detail: { instrument_id: null, round_key: 'paper-round-42', order_id: null } });
await new Promise((resolve) => setImmediate(resolve));
assert.equal(calls.some((c) => c.url.startsWith('/api/workbench')), false, 'empty instrument_id event does not act');

// A rebuilt presentation cache may restart event IDs. Its generation resets
// the view cursor; the next bounded poll reads actual rows from zero.
fetchResponses.events.push({ events: [], next_since: null, has_more: false, latest_event_id: 1, generation: 'cache-B' });
await manager.refreshNow();
assert.equal(streamHost.querySelector('[data-es-event="11"]'), null, 'old generation must not retain stale event IDs');
assert.ok(streamHost.querySelector('[data-es-projection-pending]'), 'view reset remains visible');
firstPage = { events: [{ event_id: 1, type: 'SCHEDULE_TASK_FINISHED', time_basis: 'SOURCE_TIME_UNKNOWN', occurred_at: null,
  ts: '2026-10-03T05:00:00Z', payload: { status: 'SUCCEEDED' } }], next_since: 1, has_more: false,
  latest_event_id: 1, generation: 'cache-B', projection: { code: null, has_more: false } };
calls.length = 0;
await manager.refreshNow();
assert.ok(calls.some((c) => c.url.startsWith('/api/events') && /since=0/.test(c.url)), 'rebuilt cache must restart paging');
assert.ok(streamHost.querySelector('[data-es-event="1"]'), 'new generation rows must render');

// ---------------------------------------------------------------------------
// 5. lifecycle: hidden page pauses; visible resumes; leaving home self-stops;
//    a newer mount replaces the older runtime (exactly one active).
// ---------------------------------------------------------------------------

calls.length = 0;
docState.hidden = true;
docState.visibility = 'hidden';
docShim.emit('visibilitychange');
assert.equal(manager.polling, false, 'hidden pauses the cadence');
await manager.refreshNow();
assert.equal(calls.filter((c) => c.url.startsWith('/api/events')).length, 0, 'hidden page makes no event requests');

docState.hidden = false;
docState.visibility = 'visible';
docShim.emit('visibilitychange');
assert.equal(manager.polling, true, 'visible resumes the cadence');

viewRoot.children = []; // navigation away: home mounts disappear
await manager.refreshNow();
assert.equal(manager.running, false, 'manager self-stops once the home mounts disappear');

// a newer mount replaces the older runtime: exactly one active at any time
const secondRoot = makeViewRoot();
const manager2 = await initHomeRuntimePolicies({
  root: secondRoot, document: docShim, intervalMs: 5,
  scheduler: { setInterval: () => 2, clearInterval() {} },
});
assert.ok(manager2 && manager2.running, 'second mount runs');
const manager3 = await initHomeRuntimePolicies({
  root: secondRoot, document: docShim, intervalMs: 5,
  scheduler: { setInterval: () => 3, clearInterval() {} },
});
assert.notEqual(manager2, manager3, 'a newer mount creates a fresh runtime');
assert.equal(manager2.running, false, 'the replaced runtime is stopped');
assert.equal(manager3.running, true, 'exactly one runtime stays active');
manager3.stop();
stopHomeRuntimePolicies();

// a layout without mount points starts nothing and fetches nothing
__resetHomeRuntimeForTest();
const bareRoot = makeNode('div', { id: 'view-root' });
calls.length = 0;
const none = await initHomeRuntimePolicies({ root: bareRoot, document: docShim });
assert.equal(none, null, 'no mount points: no runtime');
assert.equal(calls.filter((c) => c.url.startsWith('/api/events')).length, 0, 'no polling without mounts');
assert.equal(calls.filter((c) => c.url.startsWith('/api/risk-policy')).length, 0, 'no policy read without mounts');

// ---------------------------------------------------------------------------
// 6. risk draft lifecycle: the real home render + original draft capture/restore
// and delegated clicks preserve only the same account/version draft.
// ---------------------------------------------------------------------------

__resetHomeRuntimeForTest();
fetchResponses.events = [];
calls.length = 0;
fetchResponses.policy = {
  ...POLICY,
  risk_policy_version: 5,
  mode: 'NORMAL',
  rules: { round_max_buy_qty: 300 },
  activation: { pending: null, latest_application: null },
  research_round: { status: 'AVAILABLE', plan_state: 'ACTIVE', task_status: null, emergency_stop_active: false },
};
const draftDocState = { hidden: false, visibilityState: 'visible', listeners: {} };
const draftDoc = {
  get hidden() { return draftDocState.hidden; },
  get visibilityState() { return draftDocState.visibilityState; },
  addEventListener(type, fn) { (draftDocState.listeners[type] ||= []).push(fn); },
  removeEventListener(type, fn) {
    const list = draftDocState.listeners[type] || [];
    const index = list.indexOf(fn);
    if (index >= 0) list.splice(index, 1);
  },
};
const draftScheduler = { setInterval: () => 20, clearInterval() {} };
const draftRoot = makeNode('div', { id: 'view-root' });
draftRoot.innerHTML = await renderHome(baseState);
const mountDraftHome = () => initHomeRuntimePolicies({
  root: draftRoot, document: draftDoc, intervalMs: 15000, scheduler: draftScheduler,
});
let draftManager = await mountDraftHome();
let draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
let buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.ok(buyLotsField?.getAttribute('id'), 'risk inputs have stable IDs for the original draft capture path');
assert.equal(
  draftRiskHost.querySelector('[data-risk-policy-editor]').getAttribute('data-draft-scope'),
  'risk-policy:paper-x:v5',
  'risk editor scope binds account and active version',
);
buyLotsField.value = '5';
await buyLotsField.dispatchEventAsync({ type: 'input' });

// Simulate terminal.js's real 15-second shell repaint and draft-preserving
// replacement. Restoring a form never dispatches input/change or a write.
let callStart = calls.length;
let shellDraft = captureDraft(draftRoot, globalThis.document);
draftRoot.innerHTML = await renderHome(baseState);
restoreDraft(draftRoot, shellDraft);
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.equal(buyLotsField.value, '5', 'ordinary same-scope shell repaint retains the unsubmitted rule edit');
assert.equal(calls.slice(callStart).some((call) => call.method !== 'GET'), false, 'draft restoration causes no preview or confirmation request');

// The real delegated preview click uses the current server diff. A response
// lost after commit keeps the same approval ID across a repaint and retry.
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
assert.ok(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), 'the independent confirmation appears only after a server preview');
const confirmationBodies = [];
fetchResponses.confirmHandler = async (request) => {
  confirmationBodies.push(request);
  if (confirmationBodies.length === 1) {
    fetchResponses.policy = {
      ...fetchResponses.policy,
      activation: {
        pending: {
          approval_id: request.approval_id,
          status: 'PENDING',
          base_risk_policy_version: request.base_risk_policy_version,
          candidate_risk_policy_version: request.base_risk_policy_version + 1,
          candidate_digest: request.candidate_digest,
          policy: { mode: 'NORMAL', rules: { round_max_buy_qty: 500 } },
          confirmed_at: '2026-09-30T08:00:00+08:00',
        },
        latest_application: null,
      },
    };
    throw new TypeError('simulated response loss after server commit');
  }
  return { ok: true, status: 200, async json() { return { status: 'PENDING', approval_id: request.approval_id }; } };
};
await draftRiskHost.querySelector('[data-risk-act="confirm-policy"]').dispatchEventAsync({ type: 'click' });
assert.equal(confirmationBodies.length, 1, 'first本人确认 reached the server once');

callStart = calls.length;
shellDraft = captureDraft(draftRoot, globalThis.document);
draftRoot.innerHTML = await renderHome(baseState);
restoreDraft(draftRoot, shellDraft);
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.equal(buyLotsField.value, '5', 'same-scope repaint keeps the input after an unknown confirmation response');
assert.ok(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), 'the exact retry preview survives same-scope repaint');
assert.equal(draftRiskHost.querySelector('[data-risk-draft-warning]'), null, 'the server pending row for this approval is recognized as the same retry');
assert.equal(calls.slice(callStart).some((call) => call.method !== 'GET'), false, 'repaint does not replay a confirmation implicitly');
await draftRiskHost.querySelector('[data-risk-act="confirm-policy"]').dispatchEventAsync({ type: 'click' });
assert.equal(confirmationBodies.length, 2, 'explicit retry sends a second confirmation request');
assert.equal(confirmationBodies[1].approval_id, confirmationBodies[0].approval_id, 'retry reuses the original idempotency key');
assert.equal(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), null, 'successful confirmation consumes its preview');
fetchResponses.confirmHandler = null;

// A same-version external pending change keeps the text draft, shows a clear
// warning and invalidates the old confirmation. A fresh explicit preview is
// required, and another pending change invalidates that preview too.
const externalPending = (approvalId, digest) => ({
  approval_id: approvalId,
  status: 'PENDING',
  base_risk_policy_version: 5,
  candidate_risk_policy_version: 6,
  candidate_digest: digest,
  policy: { mode: 'NORMAL', rules: { round_max_buy_qty: 700 } },
  confirmed_at: '2026-09-30T08:05:00+08:00',
});
fetchResponses.policy = {
  ...fetchResponses.policy,
  activation: { pending: externalPending('external-pending-1', 'd'.repeat(64)), latest_application: null },
};
callStart = calls.length;
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.equal(buyLotsField.value, '5', 'same-version external pending change retains the unsaved input');
assert.ok(draftRiskHost.querySelector('[data-risk-draft-warning]'), 'external pending change is explicit in the editor');
assert.equal(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), null, 'old本人确认 cannot cross a pending change');
assert.equal(calls.slice(callStart).some((call) => call.method !== 'GET'), false, 'pending refresh is read-only');
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
assert.ok(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), 'a new server diff creates a new independent confirmation');
assert.match(draftRiskHost.querySelector('[data-risk-preview]').innerHTML, /标记为已替代/);
fetchResponses.policy = {
  ...fetchResponses.policy,
  activation: { pending: externalPending('external-pending-2', 'e'.repeat(64)), latest_application: null },
};
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
assert.equal(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), null, 'a second external pending change invalidates the fresh preview');
assert.ok(draftRiskHost.querySelector('[data-risk-draft-warning]'));
assert.equal(draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]').value, '5');

// Active-version change drops the old values and preview. A different account
// at the same version does the same; both transitions cause reads only.
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
assert.ok(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'));
fetchResponses.policy = {
  ...fetchResponses.policy,
  risk_policy_version: 6,
  rules: { round_max_buy_qty: 600 },
  activation: { pending: null, latest_application: null },
};
callStart = calls.length;
shellDraft = captureDraft(draftRoot, globalThis.document);
draftRoot.innerHTML = await renderHome(baseState);
restoreDraft(draftRoot, shellDraft);
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.equal(buyLotsField.value, '6', 'active-version change restores the current server value, not the old draft');
assert.equal(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), null, 'old confirmation is not reused under the new version');
assert.equal(calls.slice(callStart).some((call) => call.method !== 'GET'), false, 'version transition repaint causes no write request');

buyLotsField.value = '8';
await buyLotsField.dispatchEventAsync({ type: 'input' });
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
assert.ok(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'));
const otherAccountState = {
  ...baseState,
  account_setup: { ...baseState.account_setup, account: { ...baseState.account_setup.account, account_id: 'paper-y' } },
};
workbenchResponseState = otherAccountState;
await terminalStore.refresh();
callStart = calls.length;
shellDraft = captureDraft(draftRoot, globalThis.document);
draftRoot.innerHTML = await renderHome(terminalStore.getState());
restoreDraft(draftRoot, shellDraft);
draftManager = await mountDraftHome();
draftRiskHost = draftRoot.querySelector('[data-home-risk-details]');
buyLotsField = draftRiskHost.querySelector('[data-risk-field="round_max_buy_qty"]');
assert.equal(draftRiskHost.querySelector('[data-risk-policy-editor]').getAttribute('data-draft-scope'), 'risk-policy:paper-y:v6');
assert.equal(buyLotsField.value, '6', 'account change drops the prior account input even at the same active version');
assert.equal(draftRiskHost.querySelector('[data-risk-act="confirm-policy"]'), null, 'account change drops the prior confirmation and preview');
assert.equal(calls.slice(callStart).some((call) => call.method !== 'GET'), false, 'account transition repaint causes no write request');

const holdingsField = draftRiskHost.querySelector('[data-risk-field="max_holdings"]');
const holdingsSwitch = draftRiskHost.querySelector('[data-risk-switch="max_holdings"]');
holdingsField.value = '2';
holdingsSwitch.checked = true;
await holdingsField.dispatchEventAsync({ type: 'input' });
callStart = calls.length;
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
const holdingsPreviewRequest = calls.slice(callStart).find((call) => call.url === '/api/risk-policy/preview');
assert.deepEqual(holdingsPreviewRequest?.body?.patch?.rules?.max_holdings,
  { limit: 2, enabled: true }, 'the original preview action sends the enabled positive holdings cap');

holdingsField.value = '3';
holdingsSwitch.checked = false;
await holdingsField.dispatchEventAsync({ type: 'input' });
callStart = calls.length;
await draftRiskHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
assert.equal(calls.slice(callStart).some((call) => call.url === '/api/risk-policy/preview'), false,
  'an incomplete disabled cap is blocked by the friendly enable-first validation');
draftManager.stop();
stopHomeRuntimePolicies();
__resetHomeRuntimeForTest();

// A bound Home recommendation reaches the original editable risk table. Loading
// performs only a fresh GET; the owner preview and the separate user confirm
// remain distinct actions, and a confirmed card stays consumed after refresh.
const riskPolicy = { mode: 'NORMAL', rules: { round_max_buy_qty: 300 } };
const stableRiskJson = (value) => Array.isArray(value) ? `[${value.map(stableRiskJson).join(',')}]`
  : value && typeof value === 'object'
    ? `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${stableRiskJson(value[key])}`).join(',')}}`
    : JSON.stringify(value);
const riskPolicyDigest = createHash('sha256').update(stableRiskJson(riskPolicy)).digest('hex');
const riskRecommendation = {
  schema: 'AQN-PAPER-RISK-RECOMMENDATION/1',
  recommendation_id: `HOME-RISK-${'a'.repeat(32)}`,
  account_id: 'paper-x',
  source: 'MODEL_HOME_CHAT',
  model_source: { model: 'controlled-home-risk-model-v1', provider_id: 'CONTROLLED_TEST', evidence_origin: 'CONTROLLED_TEST' },
  source_context: {
    account_id: 'paper-x', risk_policy_version: 5, policy_digest: riskPolicyDigest,
    pending_candidate_digest: null, daily_loss_basis: 'CUMULATIVE_NET',
  },
  rationale: '限制单标的与组合集中度，并控制当日亏损和净值回撤。',
  rules: [
    { key: 'max_position_pct', rule: 'R9', value: '10', unit: 'PERCENT', rationale: '控制单一标的敞口。' },
    { key: 'max_total_position_pct', rule: 'R10', value: '60', unit: 'PERCENT', rationale: '为组合留出现金缓冲。' },
    { key: 'max_holdings', rule: 'R15', value: 5, unit: 'SECURITIES', rationale: '限制不同证券代码的种数。', enabled: true },
    { key: 'max_daily_loss', rule: 'R11', value: '2000.00', unit: 'CNY', rationale: '沿用当前 R2 口径。', enabled: true },
    { key: 'max_drawdown_pct', rule: 'R12', value: '15', unit: 'PERCENT', rationale: '以持久化净值高水位为锚。', enabled: true },
  ],
  clarification_questions: [],
  status: 'READY_TO_LOAD',
};
const riskRecommendationRequestId = 'HOME-RISK-UI:assistant';
const riskRecommendationMessage = {
  request_id: riskRecommendationRequestId,
  sender_type: 'AGENT',
  content: '已整理一份待核对的风险建议。',
  evidence: { home_conversation: { origin: 'MODEL', response: {
    reply: '已整理一份待核对的风险建议。', action_proposal: null, blockers: [],
    risk_recommendation: riskRecommendation,
  } } },
};
const riskRecommendationState = {
  ...baseState,
  strategy_workspace: { messages: [
    { request_id: 'HOME-RISK-UI', sender_type: 'USER', content: '单只10%，总仓位60%，最多5只，日亏损2000元，回撤15%。' },
    riskRecommendationMessage,
  ] },
};
workbenchResponseState = riskRecommendationState;
fetchResponses.policy = {
  ...POLICY,
  policy: riskPolicy,
  risk_policy_version: 5,
  active_locks: [],
  activation: { pending: null, latest_application: null },
  research_round: { status: 'AVAILABLE', plan_state: 'ACTIVE', task_status: null, emergency_stop_active: false },
};
await terminalStore.refresh();
calls.length = 0;
const riskRoot = makeNode('div', { id: 'view-root' });
riskRoot.innerHTML = await renderHome(terminalStore.getState());
assert.match(riskRoot.innerHTML, /载入风险表草稿/);
const riskDocState = { hidden: false, visibilityState: 'visible', listeners: {} };
const riskDoc = {
  get hidden() { return riskDocState.hidden; },
  get visibilityState() { return riskDocState.visibilityState; },
  addEventListener(type, fn) { (riskDocState.listeners[type] ||= []).push(fn); },
  removeEventListener() {},
};
const riskManager = await initHomeRuntimePolicies({
  root: riskRoot, document: riskDoc, intervalMs: 15000, scheduler: draftScheduler,
});
const riskRecommendationHost = riskRoot.querySelector('[data-home-risk-details]');
const riskRecommendationLoadButton = riskRoot.querySelector('[data-home-act="load-risk-recommendation"]');
assert.ok(riskRecommendationLoadButton && !riskRecommendationLoadButton.disabled,
  'current same-account recommendation offers a load action');
callStart = calls.length;
await riskRecommendationLoadButton.dispatchEventAsync({ type: 'click' });
for (let i = 0; i < 50 && !riskRecommendationHost.querySelector('[data-risk-field="max_daily_loss"]')?.value; i += 1) {
  await new Promise(resolve => setImmediate(resolve));
}
assert.equal(riskRecommendationHost.querySelector('[data-risk-field="max_position_pct"]').value, '0.1');
assert.equal(riskRecommendationHost.querySelector('[data-risk-field="max_total_position_pct"]').value, '0.6');
assert.equal(riskRecommendationHost.querySelector('[data-risk-field="max_holdings"]').value, '5');
assert.equal(riskRecommendationHost.querySelector('[data-risk-switch="max_holdings"]').checked, true);
assert.equal(riskRecommendationHost.querySelector('[data-risk-field="max_daily_loss"]').value, '2000.00');
assert.equal(riskRecommendationHost.querySelector('[data-risk-switch="max_daily_loss"]').checked, true);
assert.equal(riskRecommendationHost.querySelector('[data-risk-field="max_drawdown_pct"]').value, '0.15');
assert.equal(riskRecommendationHost.querySelector('[data-risk-switch="max_drawdown_pct"]').checked, true);
assert.equal(calls.slice(callStart).some((call) => call.url === '/api/risk-policy/preview'), false,
  'loading fills the editable table without requesting a preview');
assert.equal(calls.slice(callStart).some((call) => call.url === '/api/risk-policy/confirm'), false,
  'loading does not send a confirmation');

callStart = calls.length;
await riskRecommendationHost.querySelector('[data-risk-act="preview-policy"]').dispatchEventAsync({ type: 'click' });
const riskPreviewCall = calls.slice(callStart).find((call) => call.url === '/api/risk-policy/preview');
assert.deepEqual(riskPreviewCall?.body?.patch?.rules, {
  max_position_pct: '0.1',
  max_total_position_pct: '0.6',
  max_holdings: { limit: 5, enabled: true },
  max_daily_loss: { max_daily_loss: '2000.00', enabled: true },
  max_drawdown_pct: { max_drawdown_pct: '0.15', enabled: true },
  max_position_basis: 'PCT',
}, 'the original risk owner preview receives only supported, unit-normalized fields');
assert.ok(riskRecommendationHost.querySelector('[data-risk-act="confirm-policy"]'),
  'a server diff exposes the separate confirm action');
assert.equal(calls.slice(callStart).some((call) => call.url === '/api/risk-policy/confirm'), false,
  'the server preview alone never confirms');

const riskConfirmStart = calls.filter((call) => call.url === '/api/risk-policy/confirm').length;
fetchResponses.confirmHandler = async (request) => {
  fetchResponses.policy = {
    ...fetchResponses.policy,
    activation: { pending: {
      approval_id: request.approval_id,
      status: 'PENDING',
      base_risk_policy_version: request.base_risk_policy_version,
      candidate_risk_policy_version: request.base_risk_policy_version + 1,
      candidate_digest: request.candidate_digest,
      policy: { mode: 'NORMAL', rules: { round_max_buy_qty: 300 } },
    }, latest_application: null },
  };
  return jsonResponse({ status: 'PENDING', approval_id: request.approval_id });
};
await riskRecommendationHost.querySelector('[data-risk-act="confirm-policy"]').dispatchEventAsync({ type: 'click' });
assert.equal(calls.filter((call) => call.url === '/api/risk-policy/confirm').length, riskConfirmStart + 1,
  'only the explicit original confirm button sends confirmation');
assert.equal(fetchResponses.policy.risk_policy_version, 5, 'confirmed policy remains pending at the active version');
assert.ok(fetchResponses.policy.activation.pending, 'the confirmed candidate waits for next-round activation');
const consumedKey = `aqn:home-risk-recommendation-consumed:paper-x:${riskRecommendation.recommendation_id}`;
assert.equal(localStorage.getItem(consumedKey), '1', 'the confirmed recommendation is durably consumed');

riskManager.stop();
stopHomeRuntimePolicies();
__resetHomeRuntimeForTest();
const refreshedHtml = await renderHome(riskRecommendationState);
assert.match(refreshedHtml, /已用于一次本人确认/,
  'refresh keeps the confirmed recommendation from repopulating the risk draft');
assert.match(refreshedHtml,
  /<button[^>]*data-home-act="load-risk-recommendation"[^>]*disabled/,
  'confirmed recommendation does not keep an enabled load action');
workbenchResponseState = baseState;
fetchResponses.confirmHandler = null;

// ---------------------------------------------------------------------------
// 7. terminal.html ships the two stylesheets (visual contract for T08/T09/T10)
// ---------------------------------------------------------------------------

const shell = fs.readFileSync(new URL('../src/aq_next/static/ui/terminal.html', import.meta.url), 'utf8');
assert.match(shell, /<link rel="stylesheet" href="\/design-system\/risk\.css">/, 'shell loads risk.css');
assert.match(shell, /<link rel="stylesheet" href="\/design-system\/event-stream\.css">/, 'shell loads event-stream.css');
assert.ok(!/<script(?![^>]*\bsrc=)/i.test(shell), 'shell stays free of inline scripts (CSP script-src self)');

console.log('test_terminal_home_integration: all assertions passed');
