import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { setImmediate } from 'node:timers/promises';
import { test } from 'node:test';
import { mountV3App, esc, currency } from '../src/aq_next/static/js/v3/app_shell.js';
import { scheduleSentence } from '../src/aq_next/static/js/v3/view_automation.js';
import { chartSvg, mountWorkspace } from '../src/aq_next/static/js/v3/view_workspace.js';

const base = new URL('../src/aq_next/static/', import.meta.url);
const html = readFileSync(new URL('ui/terminal.html', base), 'utf8');
const sb = '/api/local-sandbox';
const wb = '/api/workbench';
const token = 'fixture-csrf';
const hostile = '<img src=x onerror="alert(1)">';
const symbol = '600519.SH';
const model = { service_id: 'default', connection_id: 'fixture-link', model: hostile, enabled: true };
const secondModel = { ...model, model: 'fixture-secondary' };

class Element {
  constructor(selector = '') {
    this.selector = selector;
    this.children = new Map();
    this.attributes = new Map();
    this.listeners = new Map();
    this.dataset = {};
    this.disabled = false;
    this.value = '';
    this.elements = { namedItem: name => this.querySelector('[name="' + name + '"]') };
  }
  set innerHTML(value) { this.markup = value; this.text = ''; }
  get innerHTML() { return this.markup || ''; }
  set textContent(value) { this.text = String(value); this.markup = ''; }
  get textContent() { return this.text || ''; }
  querySelector(selector) {
    if (!this.children.has(selector)) this.children.set(selector, new Element(selector));
    return this.children.get(selector);
  }
  querySelectorAll(selector) {
    const key = { '[data-route]': 'route', '[data-settings-tab]': 'settingsTab', '[data-settings-panel]': 'settingsPanel' }[selector];
    if (!key) return [];
    const attribute = key.replace(/[A-Z]/g, letter => '-' + letter.toLowerCase());
    return [...this.innerHTML.matchAll(new RegExp('data-' + attribute + '="([^"]+)"', 'g'))].map(([, id]) => {
      const node = this.querySelector('[data-' + attribute + '="' + id + '"]');
      node.dataset[key] = id;
      return node;
    });
  }
  matches(selector) { return selector.split(', ').includes(this.selector); }
  closest(selector) {
    const datasetKey = /^\[data-([a-z-]+)\]$/.exec(selector)?.[1]?.replace(/-([a-z])/g, (_, letter) => letter.toUpperCase());
    return selector === 'button' || this.matches(selector) || (datasetKey && Object.hasOwn(this.dataset, datasetKey)) ? this : null;
  }
  setAttribute(name, value) {
    this.attributes.set(name, value);
    if (name === 'data-theme') this.dataset.theme = value;
  }
  getAttribute(name) { return this.attributes.get(name); }
  removeAttribute(name) { this.attributes.delete(name); }
  addEventListener(name, listener, capture = false) {
    this.listeners.set(name, [...(this.listeners.get(name) || []), { listener, capture }]);
  }
  removeEventListener(name, listener) {
    this.listeners.set(name, (this.listeners.get(name) || []).filter(entry => entry.listener !== listener));
  }
  replaceChildren(view) { this.view = view; }
  scrollIntoView() {}
  reset() {}
  fire(type, target = this, submitter = null) {
    for (const { listener } of [...(this.listeners.get(type) || [])].sort((a, b) => Number(b.capture) - Number(a.capture))) {
      listener({ target, currentTarget: this, submitter, preventDefault() {} });
    }
  }
}

function fixtures(t, respond = () => undefined) {
  const document = new Element();
  const root = document.querySelector('#v3-app');
  document.getElementById = id => id === 'v3-app' ? root : null;
  document.createElement = () => new Element();
  document.documentElement = new Element();
  document.visibilityState = 'visible';
  const window = new Element();
  window.location = { hash: '' };
  window.__AQN_TOKEN = token;
  window.confirm = () => true;
  class TestFormData {
    constructor(form) { this.payload = form.payload || {}; }
    get(key) { return this.payload[key] ?? null; }
    getAll(key) { return this.payload[key] ?? []; }
    has(key) { return Object.hasOwn(this.payload, key); }
    [Symbol.iterator]() { return Object.entries(this.payload)[Symbol.iterator](); }
  }
  const calls = [];
  let routing = { models: [model, secondModel], model_routing_mode: 'single', primary_model: model, role_model_bindings: {}, fallback_models: [] };
  let pool = { source_order: ['TENCENT', 'AKSHARE'], sources: [] };
  let dispatchStatus = 'RUNNING';
  let inbox = [{ sender_type: 'AGENT', sender_name: '研究员', content: `# 市场观察\n- **证据** ${hostile}\n\n| 指标 | 读数 |\n| --- | --- |\n| 备注 | ${hostile} |`,
    evidence: { sandbox_chat_result: { runs: [{ symbol, role_results: { counter_reviewer: { counter_evidence: [hostile] } } }] } } }];
  const thread = { thread_id: 'role:sandbox:fixture:researcher', title: '研究主会话', pending_confirmations: [] };
  const sandbox = { enabled: true, active: true, status: 'ACTIVE', account_id: 'fixture', total_equity: '1234.00',
    positions: [{ symbol, avg_cost: '10.00', last_price: '10.0', quote_source: 'USER_LIMIT_PRICE' }],
    orders: [], fills: [], multi_agent: { watchlist_items: [{ symbol }] } };
  const mockFetch = async (input, init = {}) => {
    const url = new URL(input, 'http://fixture.invalid');
    const path = url.pathname;
    const method = init.method ?? 'GET';
    const body = init.body ? JSON.parse(init.body) : null;
    const call = { path, method, body, headers: init.headers, url };
    calls.push(call);
    const override = respond(call);
    if (override !== undefined) return { ok: true, status: 200, json: async () => override };
    let data;
    switch (path) {
    case wb: data = { local_sandbox: sandbox }; break;
    case wb + '/local_sandbox_pause':
      Object.assign(sandbox, { status: 'PAUSED', active: false });
      data = sandbox;
      break;
    case wb + '/local_sandbox_resume':
      Object.assign(sandbox, { status: 'ACTIVE', active: true });
      data = sandbox;
      break;
    case wb + '/home_thread_list': data = { items: [thread] }; break;
    case wb + '/home_thread_open': data = { thread, items: inbox }; break;
    case wb + '/home_thread_create': data = { thread }; break;
    case sb + '/symbols/resolve': data = { status: 'RESOLVED', match: { symbol, name: hostile } }; break;
    case sb + '/chat/dispatch':
      if (body.thread_id) {
        inbox = [...inbox, { sender_type: 'USER', content: body.message }];
        data = { kind: 'STATUS', summary: '已返回' };
      } else {
        data = { kind: 'ACTION_CONFIRM', action: 'order', order: {
          symbol, side: 'BUY', quantity: 100, limit_price: '10.00', reference_price: '10.00', quote_source: 'fixture',
        } };
      }
      break;
    case wb + '/local_sandbox_preview_order':
      data = { ...body, sandbox_only: true, expected_state: 'PENDING', pending_reason: 'MARKET_CLOSED' };
      break;
    case wb + '/local_sandbox_submit_order':
      data = { status: 'PENDING', order: { order_id: 'fixture-order' } };
      break;
    case sb + '/model-routing':
      if (body) routing = { ...routing, ...body };
      data = routing;
      break;
    case sb + '/data-sources/pool':
      if (body?.source_order) pool = { ...pool, source_order: body.source_order };
      data = body?.symbol ? { ...pool, test: { ok: false, error_code: 'ALL_SOURCES_UNAVAILABLE',
        failover_trace: [{ source: hostile, status: 'UNAVAILABLE' }] } } : pool;
      break;
    case sb + '/strategies/presets':
      data = body?.action === 'run' ? { results: { trend: { total_scanned: 1, matched_count: 1,
        candidates: [{ symbol, name: hostile, score: 4, matched_evidence: { ma5_gt_ma10_gt_ma20: {}, distance_to_60d_high_min_pct: {} } }] } } }
        : { active_preset_ids: body?.active_preset_ids ?? ['trend'], presets: [
        { preset_id: 'holding_radar', name: hostile, builtin: true, rules: {} },
        { preset_id: 'trend', name: '趋势', builtin: true, rules: { ma5_gt_ma10_gt_ma20: true, distance_to_60d_high_min_pct: -10 } },
      ] };
      break;
    case sb + '/dispatch-tasks':
      data = body ? { task: { task_id: 'DISP-AABBCCEE', status: 'QUEUED' } } : { items: [{ task_id: 'DISP-AABBCCDD', status: dispatchStatus, progress: 20,
        goal: hostile, stage: 'market_analyst', symbols: [symbol], role_key: 'researcher' }], roles: [{ role_id: 'evidence_service', label: hostile }] };
      break;
    case sb + '/dispatch-tasks/DISP-AABBCCDD/cancel':
      dispatchStatus = 'CANCELLED';
      data = { task: { task_id: 'DISP-AABBCCDD', status: dispatchStatus } };
      break;
    case sb + '/execution-cards': data = { items: [{ symbol, rationale: hostile, direction: 'WATCH', trigger_price: 10.5, stop_loss_price: 9, trigger_zone: { low: 9.5, high: 10 } }] }; break;
    case sb + '/memory/workspace': data = { working_memory: { focused_symbol: symbol, active_symbols: [{ symbol, name: hostile }],
      recent_order_refs: [{ order_id: 'REF-100', symbol }] }, preferences: [], discipline: [],
      knowledge_notes: [{ text: hostile }], workspace_files: { factors: [{ path: hostile }] } }; break;
    case '/api/market-data':
      data = { symbol: url.searchParams.get('symbol'), interval: url.searchParams.get('interval'), quote: { last: '10', as_of: '2026-12-11T09:25:00+08:00' }, data: { provider: hostile }, freshness: { freshness_status: 'FRESH' },
        bars: [{ time: '2026-12-11', open: '9', close: '10', low: '8', high: '11', volume: 500 }] };
      break;
    case sb + '/scheduled-tasks':
      if (body?.action === 'create') {
        data = { ok: true, kind: 'SCHEDULED_TASK', action: 'create', task: { task_id: 'fixture-task' }, summary: '任务已创建' };
        break;
      }
      data = { channel_health: { weixin_ready: true, weixin_bound: true }, tasks: [{
        task_id: 'fixture-task', name: '早报', status: 'ACTIVE', schedule_kind: 'trading_days', notify_weixin: true,
        run_time: '09:25', role_key: 'researcher', next_run_at: '2026-12-11T09:25:00+08:00',
        expected_fallback_check_at: '2026-12-11T09:40:00+08:00', latest_run: null,
        bound_symbols: ['position', 'pending_order', 'watchlist'].map(source => ({ symbol, name: hostile, source })),
        preview_sections: [{ title: '消息一【短线精灵】', summary: hostile }, { title: '消息二【持仓操作】', summary: 'MA20' }],
      }], runs: [] };
      break;
    case sb + '/scheduled-tasks/runs': data = { runs: [{ status: 'COMPLETED' }] }; break;
    case sb + '/intraday-alerts': data = { rules: [], events: [] }; break;
    case wb + '/named_model_services': data = { services: [] }; break;
    case '/api/display-preferences': data = { theme: 'light', persisted: true }; break;
    case '/api/personal-weixin/status': data = { enabled: false, bound: false }; break;
    default: throw new Error('Unrecognized fixture path ' + path);
    }
    return { ok: true, status: 200, json: async () => data };
  };
  for (const [name, value] of Object.entries({ window, document, fetch: mockFetch, FormData: TestFormData })) {
    const previous = Object.getOwnPropertyDescriptor(globalThis, name);
    Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
    t.after(() => previous ? Object.defineProperty(globalThis, name, previous) : delete globalThis[name]);
  }
  return { root, window, calls };
}

async function settle() {
  await setImmediate();
  await setImmediate();
}

function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
}

function assertEscaped(markup) {
  assert.match(markup, /&lt;img src=x onerror=&quot;alert\(1\)&quot;&gt;/);
  assert.doesNotMatch(markup, /<img\b/i);
}

test('desktop entry has the v3 mount, CSP-safe external assets, and a legacy guard', () => {
  assert.match(html, /<div id="v3-app" class="v3-shell"><\/div>/);
  assert.doesNotMatch(html, /view-root|首次装配|资格码/);
  const scripts = [...html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi)];
  assert.equal(scripts.length, 2);
  assert(scripts.every(([, attributes, code]) => /\bsrc="/.test(attributes) && code.trim() === ''));
  assert.match(html, /<script src="\/assets\/account-context\.js" defer><\/script>/);
  assert.match(html, /<script type="module" src="\/js\/terminal\.js"><\/script>/);
  for (const asset of ['tokens', 'light', 'dark', 'risk', 'event-stream', 'v3']) {
    assert(html.includes('href="/design-system/' + asset + '.css"'));
  }
  const terminal = readFileSync(new URL('js/terminal.js', base), 'utf8');
  assert.match(terminal, /import\('\/assets\/v4\/v4-app\.js'\)/);
  assert.match(terminal, /link\.href = '\/assets\/v4\/v4-app\.css'/);
  assert.match(terminal, /app\.mountV4App\(root, window\.__AQN_TOKEN, switchToClassic\)/);
  assert.match(terminal, /await import\('\.\/v3\/app_shell\.js'\)/);
  assert.match(terminal, /async function start\(\) \{\s*if \(v3Root\) return;/);
});

test('terminal module boots v3 without starting the legacy terminal', async t => {
  const { root, window, calls } = fixtures(t);
  t.mock.method(globalThis, 'setInterval', () => 0);
  await import(new URL('js/terminal.js', base));
  for (let i = 0; i < 30 && !root.innerHTML; i++) await settle();
  await settle();
  assert.match(root.innerHTML, /模拟沙盒 · 实盘锁定/);
  assert.equal(window.aqnTerminal, undefined);
  assert(calls.some(call => call.path === sb + '/model-routing'));
  assert(!calls.some(call => call.path === '/api/runtime-activity'));
});

test('missing CSRF leaves a visible working classic recovery action', async t => {
  const { root, window, calls } = fixtures(t);
  window.__AQN_TOKEN = ' ';
  let recovery;
  root.append = element => { recovery = element; };
  t.mock.method(globalThis, 'setInterval', () => 0);
  await import(new URL('js/terminal.js?empty-token', base));
  assert.match(root.textContent, /页面校验已失效/);
  assert.equal(recovery.textContent, '切换到经典界面 (V3)');
  assert.equal(calls.length, 0);
  recovery.fire('click');
  await settle();
  assert.match(root.innerHTML, /模拟沙盒 · 实盘锁定/);
});

test('workspace uses professional charts when SVG DOM is available', async t => {
  fixtures(t);
  document.createElementNS = () => new Element();
  const view = new Element();
  const board = view.querySelector('[data-board]');
  board.getBoundingClientRect = () => ({ width: 980, left: 0 });
  const selected = '000001.SZ';
  const state = { local_sandbox: {
    enabled: false, positions: [{ symbol: selected, avg_cost: 9.5 }],
    orders: [{ symbol: selected, order_id: hostile, side: 'BUY', state: 'PENDING', limit_price: 9 }],
    fills: [{ symbol: selected, filled_at: '2026-12-11T09:32:00+08:00', fill_price: 10, side: 'BUY', quantity: 100 }],
  } };
  const cleanup = mountWorkspace(view, { state, consumeFocus: () => ({ symbol: selected }), subscribeState: fn => fn(state) });
  t.after(cleanup);
  await settle();
  assert.equal(view.querySelector('[data-board-symbol]').textContent, selected);
  assert.match(board.innerHTML, /data-paper-home-chart/);
  assert.match(board.innerHTML, /class="overlay-cost"/);
  assert.match(board.innerHTML, /class="overlay-pending"/);
  assert.match(board.innerHTML, /class="overlay-fill-buy"/);
  assert.match(board.innerHTML, /class="market-chart-drawing" data-market-drawing/);
  const css = readFileSync(new URL('design-system/v3.css', base), 'utf8');
  assert.match(css, /\.market-chart-drawing\s*\{[^}]*stroke: var\(--v3-accent\);[^}]*stroke-width: 2\.5px;/);
  assert.match(css, /html\[data-theme="light"\] \.v3-shell \.market-average-20\s*\{ color: #6d28d9; \}/);
  assert.match(board.innerHTML, /data-market-volume/);
  assertEscaped(board.innerHTML);
  const button = new Element();
  button.dataset.interval = '1m';
  view.fire('click', button);
  await settle();
  assert.match(board.innerHTML, /data-timeshare-vwap/);
  assert.match(board.innerHTML, /data-role="ch-x"/);
});

test('workspace isolates drafts and blocks loading and read-only threads', async t => {
  const current = { thread_id: 'role:sandbox:fixture:assistant' };
  const archived = { thread_id: 'default', read_only: true };
  const pending = deferred();
  const { calls } = fixtures(t, ({path, body}) => {
    if (path === wb + '/home_thread_list') return { items: [current, archived] };
    if (path === wb + '/home_thread_open') return body.thread_id === 'default' ? pending.promise : { thread: current, items: [] };
  });
  const view = new Element();
  const state = { local_sandbox: { enabled: true, account_id: 'fixture' } };
  t.after(mountWorkspace(view, { state, consumeFocus: () => ({ symbol }), subscribeState: listener => listener(state) }));
  const form = view.querySelector('[data-chat]');
  const input = form.querySelector('textarea');
  const choose = thread => {
    const button = new Element();
    button.dataset.thread = thread.thread_id;
    view.fire('click', button);
  };
  await settle();
  assert.equal(input.disabled, false);
  input.value = '未发送的草稿';
  choose(archived);
  assert.equal(input.disabled, true);
  assert.equal(input.value, '');
  assert.equal(view.querySelector('[data-context-chip]').innerHTML, '');
  pending.resolve({ thread: archived, items: [] });
  await settle();
  assert.equal(input.disabled, true);
  form.payload = { message: '不能改投' };
  view.fire('submit', form, new Element());
  assert(!calls.some(call => call.path === sb + '/chat/dispatch'));
  choose(current);
  await settle();
  assert.equal(input.value, '未发送的草稿');
  assert.equal(input.disabled, false);
});

test('workspace drops stale searches and preserves cross-page selection during a failed poll', async t => {
  const requestA = deferred();
  const requestC = deferred();
  const clicked = '000001.SZ';
  const latest = '000002.SZ';
  const candidates = symbol => ({ candidates: [{ symbol, name: hostile }] });
  const { calls } = fixtures(t, ({ path, body }) => {
    if (path === sb + '/symbols/resolve') {
      return { A: requestA.promise, C: requestC.promise, D: candidates(latest) }[body.keyword];
    }
  });
  const view = new Element();
  let update;
  let state = { local_sandbox: { enabled: false, account_id: 'first' } };
  const cleanup = mountWorkspace(view, {
    get state() { return state; },
    consumeFocus: () => ({ symbol }),
    subscribeState: listener => { update = listener; update(state); },
  });
  t.after(cleanup);
  const selection = view.querySelector('[data-board-symbol]');
  await settle();
  update(state = null);
  assert.equal(selection.textContent, symbol);
  update(state = { local_sandbox: { enabled: false, account_id: 'first' } });
  assert.equal(selection.textContent, symbol);

  const form = view.querySelector('[data-search]');
  const button = new Element();
  const search = keyword => {
    form.payload = { query: keyword };
    view.fire('submit', form, button);
  };
  search('A');
  const choice = new Element();
  choice.dataset.symbol = clicked;
  view.fire('click', choice);
  requestA.resolve(candidates(symbol));
  await settle();
  assert.equal(selection.textContent, clicked);
  assert.equal(view.querySelector('[data-search-results]').innerHTML, '');
  const searchA = calls.findIndex(call => call.body?.keyword === 'A');
  assert(!calls.slice(searchA + 1).some(call => call.path === '/api/market-data' && call.url.searchParams.get('symbol') === symbol));

  search('C');
  search('D');
  await settle();
  assert.equal(selection.textContent, latest);
  assertEscaped(view.querySelector('[data-search-results]').innerHTML);
  requestC.resolve(candidates(clicked));
  await settle();
  assert.equal(selection.textContent, latest);

  update(state = { local_sandbox: { enabled: false, account_id: 'second' } });
  assert.equal(selection.textContent, '');
});

test('desktop natural schedule sentences defer calendar dates and keep research-only execution', () => {
  const now = new Date('2026-12-10T17:00:00Z');
  for (const sentence of ['明早发给我持仓体检', '明天早上给我发股票信息', '明天早上 09:25 帮我做持仓体检']) {
    const task = scheduleSentence(' ' + sentence + ' ', now);
    assert.equal(task.schedule_kind, 'once');
    assert.equal(task.sentence, sentence);
    assert.equal(task.run_date, undefined);
    assert.equal(task.run_time, '09:25');
    assert.equal(task.execution_tier, 'research_only');
  }
  const recurring = scheduleSentence('每个交易日 09:50 筛选标的');
  assert.equal(recurring.schedule_kind, 'trading_days');
  assert.equal(recurring.run_time, '09:50');
  assert.equal(recurring.sentence, '每个交易日 09:50 筛选标的');
  assert.equal(scheduleSentence('每天 09:50 筛选标的').schedule_kind, 'daily');
  assert.throws(() => scheduleSentence('明早 28:15 筛选标的'), /有效任务时间/);
});

test('automation renders backup delivery receipts and an unread channel state', async t => {
  const statuses = ['DELIVERED', 'PENDING', 'UNAVAILABLE'];
  const { root, window } = fixtures(t, ({ path, body }) => {
    if (path === sb + '/scheduled-tasks' && body?.action === 'list') {
      return { tasks: statuses.map(status => ({
        task_id: status, name: '早报', status: 'ACTIVE', notify_weixin: true, schedule_kind: 'trading_days',
        latest_run: { fallback_delivery_status: status, fallback_error: status === 'UNAVAILABLE' ? hostile : null },
      })) };
    }
  });
  window.location.hash = '#/automation';
  t.after(mountV3App(root, { pollMs: 0 }));
  await settle();
  const view = root.querySelector('main').view;
  assert.equal(view.querySelector('[data-channel-health]').textContent, '通道状态未读取');
  const markup = view.querySelector('[data-schedule-list]').innerHTML;
  assert.match(markup, /已送达微信.*补发待送达.*已留痕桌面/s);
  assertEscaped(markup);
});

test('settings locks routing fields until the save and readback finish', async t => {
  const saved = deferred();
  const readback = deferred();
  let patch;
  const { root, window, calls } = fixtures(t, ({ path, body }) => {
    if (path !== sb + '/model-routing') return;
    if (body) {
      patch = body;
      return saved.promise;
    }
    if (patch) return readback.promise;
  });
  window.location.hash = '#/settings';
  t.after(mountV3App(root, { pollMs: 0 }));
  await settle();
  const view = root.querySelector('main').view;
  const form = view.querySelector('[data-routing-form]');
  const submit = form.querySelector('button[type="submit"]');
  const input = new Element();
  const select = new Element();
  t.mock.method(form, 'querySelectorAll', selector => selector === 'input, select, textarea, button' ? [input, select, submit] : []);
  form.payload = { mode: 'single', primary: '1' };
  form.fire('submit', form, submit);
  assert([input, select, submit].every(control => control.disabled));
  form.fire('submit', form, submit);
  saved.resolve({ ok: true });
  await settle();
  assert([input, select, submit].every(control => control.disabled));
  readback.resolve({ models: [model, secondModel], ...patch });
  await settle();
  assert([input, select, submit].every(control => !control.disabled));
  assert.equal(calls.filter(call => call.path === sb + '/model-routing' && call.body).length, 1);
  assert.equal(view.querySelector('[data-readback]').textContent, '配置已核对生效');
  assert.match(root.querySelector('[data-routing]').innerHTML, /<option value="1" selected>\s*fixture-secondary/);
});

test('a failed theme save restores the displayed theme and explains the result', async t => {
  const persisted = deferred();
  const { root } = fixtures(t, ({ path, body }) => {
    if (path === '/api/display-preferences' && body) return persisted.promise;
  });
  t.after(mountV3App(root, { pollMs: 0 }));
  await settle();
  assert.equal(document.documentElement.dataset.theme, 'light');
  root.querySelector('[data-theme-toggle]').fire('click');
  assert.equal(document.documentElement.dataset.theme, 'dark');
  persisted.resolve({ theme: 'dark', persisted: false });
  await settle();
  assert.equal(document.documentElement.dataset.theme, 'light');
  assert.match(root.querySelector('[data-feedback]').textContent, /主题保存失败，已恢复原主题/);
});

test('v3 routes, API reads and writes, CSRF header, and hostile text rendering', async t => {
  const { root, window, calls } = fixtures(t);
  const cleanup = mountV3App(root, { pollMs: 0 });
  t.after(cleanup);
  await settle();
  assert.match(root.innerHTML, /模拟沙盒 · 实盘锁定/);
  const main = root.querySelector('main');
  const view = () => main.view;
  const navigate = async route => {
    window.location.hash = '#/' + route;
    window.fire('hashchange');
    await settle();
    assert.equal(root.querySelector('[data-route="' + route + '"]').getAttribute('aria-current'), 'page');
  };
  assert.deepEqual([...root.innerHTML.matchAll(/data-route="([^"]+)"/g)].map(([, id]) => id),
    ['portfolio', 'workspace', 'strategies', 'automation', 'settings']);
  assert.equal(root.querySelector('[data-route="portfolio"]').getAttribute('aria-current'), 'page');
  assert.match(view().innerHTML, /快速模拟下单/);
  await navigate('workspace');
  assert.match(view().innerHTML, /研究画板/);
  assertEscaped(view().querySelector('[data-messages]').innerHTML);
  assertEscaped(view().querySelector('[data-board]').innerHTML);
  assert.match(view().querySelector('[data-board]').innerHTML, /<svg .*v3-chart/);
  assert.match(view().querySelector('[data-board]').innerHTML, /策略关键水位/);
  assert.match(view().querySelector('[data-context-chip]').innerHTML, /当前上下文: 600519\.SH ×/);
  assertEscaped(view().querySelector('[data-loaded-context]').innerHTML);
  assert.match(view().querySelector('[data-loaded-context]').innerHTML, /上下文已装配/);
  assert.match(view().querySelector('[data-board]').innerHTML, /实时有效/);
  assert.match(view().querySelector('[data-messages]').innerHTML, /<h3>市场观察<\/h3>.*<strong>证据<\/strong>.*<table>.*两阶段联席/s);
  assert.deepEqual(calls.find(call => call.path === wb + '/home_thread_list').body, { scope: 'sandbox', include_roles: true });

  const chat = view().querySelector('[data-chat]');
  chat.payload = { message: hostile };
  view().fire('submit', chat, new Element());
  await settle();
  assert.equal(calls.find(call => call.path === sb + '/chat/dispatch').body.message, hostile);
  assert.equal(calls.find(call => call.path === sb + '/chat/dispatch').body.symbol, symbol);
  const clearContext = new Element();
  clearContext.dataset.clearContext = '';
  view().fire('click', clearContext);
  assert.equal(view().querySelector('[data-context-chip]').innerHTML, '');
  assertEscaped(view().querySelector('[data-messages]').innerHTML);

  for (const tab of ['cards', 'memory']) {
    const button = new Element();
    button.dataset.tab = tab;
    view().fire('click', button);
    await settle();
    const board = view().querySelector('[data-board]').innerHTML;
    assertEscaped(board);
    if (tab === 'cards') {
      assert.match(board, /\/execution-cards\/600519\.SH\/html" target="_blank" rel="noopener noreferrer"/);
      assert.doesNotMatch(board, /<iframe|<script/);
    } else {
      assert.match(board, /L1 工作记忆/);
      assert.match(board, /REF-100/);
    }
  }

  await navigate('portfolio');
  assert.match(view().innerHTML, /快速模拟下单/);
  assert.match(view().querySelector('[data-kpis]').innerHTML, /¥1,234\.00/);
  assert.match(view().querySelector('[data-kpis]').innerHTML, /模拟盘/);
  assert.match(view().querySelector('[data-book]').innerHTML, /估值与成本相同，实时行情未确认/);
  assert.doesNotMatch(root.innerHTML + view().querySelector('[data-kpis]').innerHTML, /\bPAPER\b/);
  assert.equal(currency(undefined), '—');
  const ticket = view().querySelector('[data-order]');
  ticket.payload = { query: symbol, side: 'BUY', quantity: '100', limit: '' };
  ticket.fire('submit', ticket, new Element());
  await settle();
  assertEscaped(view().querySelector('[data-order-preview]').innerHTML);
  assert(calls.some(call => call.path === wb + '/local_sandbox_preview_order' && call.body.limit_price === '10.00'));
  assert(!calls.some(call => call.path === wb + '/local_sandbox_submit_order'));
  const confirmOrder = new Element();
  confirmOrder.dataset.confirmOrder = '';
  view().fire('click', confirmOrder);
  await settle();
  assert.equal(calls.filter(call => call.path === wb + '/local_sandbox_submit_order').length, 1);
  assert.match(view().querySelector('[data-status]').textContent, /fixture-order · 待成交/);
  const control = new Element('[data-sandbox-control]');
  control.dataset.sandboxControl = 'emergency';
  root.querySelector('[data-controls]').fire('click', control);
  await settle();
  assert.match(root.querySelector('[data-health]').textContent, /已暂停/);
  assert(!calls.some(call => call.path === wb + '/emergency_stop'));
  control.dataset.sandboxControl = 'resume';
  root.querySelector('[data-controls]').fire('click', control);
  await settle();
  assert.match(root.querySelector('[data-health]').textContent, /运行中/);

  await navigate('strategies');
  assertEscaped(view().querySelector('[data-presets]').innerHTML);
  const presets = view().querySelector('[data-presets]').innerHTML;
  assert.match(presets, /均线多头排列/);
  assert.match(presets, /操作结论与点位/);
  assert.doesNotMatch(presets, /ma5_gt_ma10_gt_ma20|distance_to_60d_high_min_pct/);
  const activate = view().querySelector('[data-activate]');
  activate.payload = { preset: ['trend'] };
  view().fire('submit', activate, new Element());
  await settle();

  const run = view().querySelector('[data-run]');
  run.payload = { symbols: symbol };
  view().fire('submit', run, new Element());
  await settle();
  const results = view().querySelector('[data-results]').innerHTML;
  assertEscaped(results);
  assert.match(results, /扫描标的数 1 · 符合数 1 · 数据时点/);
  assert.match(results, /距 60 日高点下限.*看图研究/s);
  assert.doesNotMatch(results, /ma5_gt_ma10_gt_ma20|distance_to_60d_high_min_pct/);
  const research = new Element();
  research.dataset.research = symbol;
  view().fire('click', research);
  assert.equal(window.location.hash, '#/workspace');
  await navigate('workspace');
  assert.equal(view().querySelector('[data-board-symbol]').textContent, symbol);

  await navigate('automation');
  const schedule = view().querySelector('[data-schedule-list]').innerHTML;
  assertEscaped(schedule);
  assert.match(schedule, /待首次运行/);
  assert.match(schedule, /15 分钟备用检查<\/dt><dd>[^<]*星期五 09:40<\/dd>/);
  assert.match(schedule, /600519\.SH/);
  assert.match(schedule, /消息二【持仓操作】/);
  assert.match(schedule, />持仓<.*>挂单<.*>自选</s);
  assert.doesNotMatch(schedule, />—<|>pending_order</);
  assert.equal(view().querySelector('[data-channel-health]').textContent, '微信直连已就绪');
  assert.match(view().querySelector('[data-dispatch-list]').innerHTML, /aria-current="step"[^>]*>\s*<strong[^>]*>02 行情分析/);
  assert.doesNotMatch(view().querySelector('[data-dispatch-list]').innerHTML, /market_analyst|evidence_service/);
  assertEscaped(view().querySelector('[data-dispatch-list]').innerHTML);
  const scheduleForm = view().querySelector('[data-schedule]');
  scheduleForm.payload = { sentence: '明天早上给我发股票信息', notify_weixin: 'on' };
  view().fire('submit', scheduleForm, new Element());
  await settle();
  const scheduleRequest = calls.find(call => call.path === sb + '/scheduled-tasks' && call.body.action === 'create');
  assert.deepEqual(scheduleRequest.body, { action: 'create', sentence: scheduleForm.payload.sentence, execution_tier: 'research_only', notify_desktop: true, notify_weixin: true });
  const runHistory = new Element();
  runHistory.dataset.history = 'fixture-task';
  view().fire('click', runHistory);
  await settle();
  assert.match(view().querySelector('[data-run-history]').innerHTML, /未投递 \/ 仅桌面/);
  const dispatch = view().querySelector('[data-dispatch]');
  dispatch.payload = { goal: '复核证券', symbols: symbol, role_key: 'researcher' };
  view().fire('submit', dispatch, new Element());
  await settle();
  assert.equal(calls.find(call => call.path === sb + '/dispatch-tasks' && call.method === 'POST').body.role_key, 'researcher');
  const cancel = new Element();
  cancel.dataset.cancelDispatch = 'DISP-AABBCCDD';
  view().fire('click', cancel);
  await settle();
  assert.match(view().querySelector('[data-dispatch-list]').innerHTML, /已取消/);

  await navigate('settings');
  assertEscaped(view().querySelector('[data-routing-fields]').innerHTML);
  assert.match(view().querySelector('[data-routing-fields]').innerHTML, /data-role-bindings hidden/);
  assert.match(view().querySelector('[data-routing-fields]').innerHTML, /全部 9 个角色统一使用主力模型/);
  assert.equal(view().querySelector('[data-readback]').textContent, '配置已核对生效');
  assert.doesNotMatch(view().innerHTML, /Read-Back/);
  const mode = new Element('[data-mode]');
  root.querySelector('[data-routing]').fire('click', mode);
  await settle();
  assert.match(root.querySelector('[data-routing]').innerHTML, /分角色定制/);
  assert.match(view().querySelector('[data-routing-fields]').innerHTML, /<option value="per_role" selected>/);
  assert.doesNotMatch(view().querySelector('[data-routing-fields]').innerHTML, /data-role-bindings hidden/);
  const primary = new Element('[data-primary]');
  primary.value = '1';
  root.querySelector('[data-routing]').fire('change', primary);
  await settle();
  assert.match(view().querySelector('[data-routing-fields]').innerHTML, /name="primary">[\s\S]*?<option value="1" selected>\s*fixture-secondary/);
  assert.equal(view().querySelector('[data-settings-panel="models"]').hidden, false);
  window.location.hash = '#/settings/data-sources';
  window.fire('hashchange');
  assert.equal(view().querySelector('[data-settings-panel="data-sources"]').hidden, false);
  const probe = view().querySelector('[data-probe]');
  probe.payload = { symbol };
  view().fire('submit', probe, new Element());
  await settle();
  assertEscaped(view().querySelector('[data-trace]').innerHTML);
  assert.equal(view().querySelector('[data-probe-status]').textContent, 'ALL_SOURCES_UNAVAILABLE');

  for (const path of ['model-routing', 'data-sources/pool', 'strategies/presets', 'dispatch-tasks', 'execution-cards', 'memory/workspace']) {
    assert(calls.some(call => call.method === 'GET' && call.path === sb + '/' + path), path);
  }
  for (const path of ['model-routing', 'data-sources/pool', 'strategies/presets', 'dispatch-tasks/DISP-AABBCCDD/cancel']) {
    assert(calls.some(call => call.method === 'POST' && call.path === sb + '/' + path), path);
  }
  assert(calls.filter(call => call.method === 'POST').every(call => call.headers['X-AQN-CSRF'] === token));
  assert.equal(esc('"><script>'), '&quot;&gt;&lt;script&gt;');
  assert.doesNotMatch(chartSvg([{ time: hostile, open: 1, high: 2, low: 1, close: 2 }], '1m'), /<img/);
});

