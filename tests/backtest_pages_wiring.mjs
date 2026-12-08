// F2b contract test: the F2a backtest section on the history page.
//
// The unit under test is the real `js/pages/history.js` module (imported, not
// copied): it is evaluated against a fake DOM and a mock transport, with only
// its pure-display dependencies (components/format/state/app) substituted via
// module loader hooks -- the same pattern as tests/test_terminal_actions.mjs.
// Zero real network: every fetch is answered from a scripted route table.
//
// What this pins down (SPEC A1/A5/A9-4 frontend contract surface):
//   T1  form parse -> C1-A payload shape (and client-side refusals)
//   T2  deduplicated=true is silent success, never an error
//   T3  BACKTEST_REQUEST_INVALID subcodes map to field-level human text
//   T4  running view: evidence badge, stop button (command_key), 2s polling
//   T5  report rendering incl. STOPPED marker
//   T6  setup.js advanced-options entry link

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { registerHooks } from 'node:module';
import { fileURLToPath } from 'node:url';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);
function read(relative) {
  return fs.readFileSync(new URL(relative, staticRoot), 'utf8');
}

const HISTORY_JS = read('js/pages/history.js');
const SETUP_JS = read('js/views/setup.js');

// ---------------------------------------------------------------------------
// Module loader hooks: substitute the display-only imports of history.js.
// api.js, workbench-state.js and terminal/command.js run for real.
// ---------------------------------------------------------------------------
const componentsStub = `
if (!globalThis.__notices) globalThis.__notices = [];
export function notice(title, body) { globalThis.__notices.push({ title, body }); }
export function pill() { return ''; }
export function card() { return ''; }
export function emptyState() { return ''; }
`;
const appStub = `
if (!globalThis.__wbListeners) globalThis.__wbListeners = [];
export function onWorkbenchRefresh(fn) { globalThis.__wbListeners.push(fn); }
export async function refreshWorkbench() { return null; }
`;
const stateStub = `
export function getWorkbench() { return null; }
export function setWorkbench() {}
`;
// Same escape semantics as js/format.js -- the page's HTML-hygiene contract.
const formatStub = `
export function escapeHtml(value) {
  return String(value ?? '—')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}
export function formatDate() { return '—'; }
export function formatDateTime() { return '—'; }
export function formatNumber() { return '—'; }
export function formatMoney() { return '—'; }
`;
const hook = (relative, source) => {
  const url = new URL(relative, staticRoot).href;
  return (url2, context, nextLoad) =>
    url2 === url ? { format: 'module', source, shortCircuit: true } : nextLoad(url2, context);
};
registerHooks({
  load: (url, context, nextLoad) =>
    hook('js/components.js', componentsStub)(url, context, (u, c) =>
      hook('js/app.js', appStub)(u, c, (u2, c2) =>
        hook('js/state.js', stateStub)(u2, c2, (u3, c3) =>
          hook('js/format.js', formatStub)(u3, c3, nextLoad)))),
});
if (process.argv.includes('--navigation-only')) {
  // Independently tested review panels are outside the navigation fixture.
  // Retain the real history page, archive wiring and original form renderer.
  const panels = new Map([
    [new URL('js/account-review.js', staticRoot).href, 'export function mountAccountReview() { return null; }'],
    [new URL('js/strategy-summary.js', staticRoot).href, 'export function mountStrategySummary() { return null; }'],
  ]);
  registerHooks({ load(url, context, nextLoad) {
    return panels.has(url) ? { format: 'module', source: panels.get(url), shortCircuit: true } : nextLoad(url, context);
  } });
}

// ---------------------------------------------------------------------------
// Globals the module realm expects.
// ---------------------------------------------------------------------------
const windowListeners = new Map();
globalThis.window = { __AQN_TOKEN: 'test-csrf', addEventListener(type, fn) { windowListeners.set(type, fn); } };
globalThis.location = { hash: '' };
globalThis.requestAnimationFrame = fn => fn();

// Deterministic time: the poll sleep and the UI refresh interval never use
// real time.  setTimeout calls are parked in a queue the test flushes by hand;
// setInterval calls are recorded (the ms value is the polling contract).
const sleeps = [];
globalThis.setTimeout = (fn, ms) => {
  sleeps.push({ fn, ms });
  return sleeps.length;
};
const uiIntervals = [];
globalThis.setInterval = (fn, ms) => {
  uiIntervals.push(ms);
  return uiIntervals.length;
};
globalThis.clearInterval = () => {};

// ---------------------------------------------------------------------------
// A DOM small enough to reason about.
// ---------------------------------------------------------------------------
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.listeners = new Map();
    this.className = '';
    this.id = '';
    this.textContent = '';
    this.value = '';
    this.disabled = false;
    this.open = false;
    this._innerHTML = '';
  }
  // innerHTML assignment is how the section renders its views.  Like a real
  // DOM, it must materialise the ids the markup carries, so the module's
  // follow-up \$() lookups resolve and the wiring lands on real elements.
  set innerHTML(html) {
    this._innerHTML = String(html);
    for (const m of this._innerHTML.matchAll(/id="([^"]+)"/g)) {
      if (!elements.has(m[1])) elements.set(m[1], new Element('div'));
    }
  }
  get innerHTML() { return this._innerHTML; }
  append(...nodes) { for (const n of nodes) {
    if (n.parent) n.parent.children = n.parent.children.filter(child => child !== n);
    n.parent = this; this.children.push(n);
  } }
  contains(node) { return this === node || this.children.some(child => child.contains(node)); }
  scrollIntoView() { this.scrolled = true; }
  querySelector(selector) {
    if (!selector.startsWith('#')) return null;
    const id = selector.slice(1);
    // The fixture has one instance per unique page id; nested panel ids are
    // registered by the owning form's innerHTML assignment above.
    return elements.get(id) || null;
  }
  querySelectorAll() { return []; }
  setAttribute(name, value) { this[name] = String(value); }
  removeAttribute(name) { delete this[name]; }
  replaceChildren(...nodes) { this.children = nodes; }
  insertBefore(node, ref) {
    node.parent = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(node); else this.children.splice(i, 0, node);
    return node;
  }
  get lastElementChild() { return this.children.at(-1) ?? null; }
  addEventListener(type, fn) { this.listeners.set(type, fn); }
  click() { return this.listeners.get('click')?.(); }
}

// Every id the history page addresses through \$().  Anything else resolves to
// null, so an access to a deleted id fails loudly instead of silently.
const staticMarkupIds = [...read('history.html').matchAll(/id="([^"]+)"/g)].map(([, id]) => id);
const LIVE_IDS = new Set([
  ...staticMarkupIds,
  'history-list', 'recovery-errors',
  // 'backtest-block'/'backtest-body' are deliberately NOT pre-registered:
  // the module creates them by mount, and a pre-existing element would trip
  // mountBacktestSection's already-mounted guard.
  'bt-symbols', 'bt-cash', 'bt-start', 'bt-end', 'bt-clock', 'bt-notes',
  'bt-submit', 'bt-error', 'bt-stop', 'bt-stop-error', 'bt-new', 'bt-recheck', 'bt-back',
  'bt-symbols-err', 'bt-cash-err', 'bt-start-err', 'bt-end-err', 'bt-clock-err', 'bt-notes-err',
]);

let elements = new Map();
let stack = null;
function resetPage() {
  windowListeners.clear();
  elements = new Map();
  stack = new Element('div');
  stack.append(new Element('section')); // the diagnostics card stays last
  const findById = (node, id) => {
    if (!node) return null;
    if (node.id === id) return node;
    for (const child of node.children) {
      const hit = findById(child, id);
      if (hit) return hit;
    }
    return null;
  };
  globalThis.document = {
    getElementById(id) {
      // Like a real DOM: the document tree wins (the mount path attaches
      // elements programmatically via .id), the page's static ids come next.
      const inTree = findById(stack, id);
      if (inTree) return inTree;
      if (!LIVE_IDS.has(id) && !elements.has(id)) return null;
      if (!elements.has(id)) elements.set(id, new Element());
      return elements.get(id);
    },
    createElement: (tag) => new Element(tag),
    querySelector: (sel) => (sel === '.stack-4' ? stack : null),
  };
  (globalThis.__notices ??= []).length = 0;
  uiIntervals.length = 0;
}

// A fresh evaluation of the real history.js per scenario (module top-level
// mounts the section and shows the form).  A URL query busts the ESM cache;
// its own imports resolve to query-less URLs and stay cached/shared.
const HISTORY_URL = new URL('js/pages/history.js', staticRoot).href;
let pageSeq = 0;
const loadPage = () => import(HISTORY_URL + '?page=' + (++pageSeq));

// ---------------------------------------------------------------------------
// Mock transport: scripted per-path response queues, every call recorded.
// ---------------------------------------------------------------------------
const requests = [];
const routes = new Map();
globalThis.fetch = async (path, options = {}) => {
  const body = options.body ? JSON.parse(options.body) : null;
  requests.push({ path, body });
  const queue = routes.get(path);
  const next = queue?.shift();
  if (!next) throw new Error('unexpected request: ' + path);
  const reply = typeof next === 'function' ? next(body) : next;
  // Replies are always {status, body} wrappers so a business field named
  // "status" on a payload can never be mistaken for the HTTP status.
  return { ok: reply.status < 400, status: reply.status, json: async () => reply.body };
};
const route = (path, replies) => routes.set(path, [...replies]);
const ok = (body) => ({ status: 200, body });
const fail = (status, body) => ({ status, body });

const RUN_PATH = '/api/workbench/backtest_run';
const STATUS_PATH = '/api/workbench/backtest_status';
const REPORT_PATH = '/api/workbench/backtest_report';
const STOP_PATH = '/api/workbench/backtest_stop';

const RUN_RESPONSE = {
  backtest_id: 'bt-20261001T120000Z-1a2b3c4d',
  status: 'RUNNING',
  request_key: 'btreq-' + 'a'.repeat(64),
  deduplicated: false,
  profile_path: 'data/backtest/bt-20261001T120000Z-1a2b3c4d',
  report_path: null,
  clock_speed: 600,
  evidence_label: 'CONTROLLED/REPLAY',
  data_gap: [],
};
const statusBeat = (status, extra = {}) => ({
  backtest_id: RUN_RESPONSE.backtest_id,
  status,
  failure_code: null,
  replay_clock: '2026-09-15T09:30:00+08:00',
  days_total: 74,
  days_done: 7,
  research_calls: 7,
  orders_filled: 2,
  discarded_after_stop: 0,
  data_gap_count: 0,
  request_key: RUN_RESPONSE.request_key,
  profile_path: RUN_RESPONSE.profile_path,
  report_path: null,
  evidence_label: 'CONTROLLED/REPLAY',
  data_gap: [],
  ...extra,
});
const REPORT = {
  backtest_id: RUN_RESPONSE.backtest_id,
  request_key: RUN_RESPONSE.request_key,
  evidence_label: 'CONTROLLED/REPLAY',
  report_path: 'data/backtest/bt-20261001T120000Z-1a2b3c4d/reports/report-bt-20261001T120000Z-1a2b3c4d.json',
  period: { start_date: '2026-06-01', end_date: '2026-09-30' },
  initial_cash: 1000000.5,
  final_equity: 1032154.32,
  return_pct: 3.2154,
  daily_equity: [
    { date: '2026-06-01', equity: 1000000.5, cash: 1000000.5 },
    { date: '2026-06-02', equity: 1001234.56, cash: 900123.46 },
  ],
  orders: [{ order_id: 'ord-0001', instrument_id: '600519.SH', side: 'BUY', state: 'FILLED' }],
  fills: [{ order_id: 'ord-0001', price: 1500.0, quantity: 100 }],
  fees: { commission: 15.0, stamp_duty: 0.0, transfer_fee: 0.12 },
  decisions: [{
    date: '2026-06-01', symbol: '600519.SH', action: 'BUY',
    snapshot_id: 'snap-0001', knowledge_cutoff: '2026-06-01T15:00:00+08:00', provider_id: 'EFINANCE',
  }],
  coverage: [{ symbol: '600519.SH', first_date: '2026-06-01', last_date: '2026-09-30' }],
  data_gap: [{ symbol: '000001.SZ', date: '2026-08-03', reason: 'NO_EVENT_CANDIDATE' }],
  discarded_after_stop: 2,
  finished_at: '2026-10-01T12:00:00Z',
  provider_id: 'EFINANCE',
};

// Drain microtasks/macrotasks; optionally release parked poll sleeps so the
// state machine advances without real time passing.
const settle = async () => {
  for (let i = 0; i < 8; i += 1) await new Promise((resolve) => setImmediate(resolve));
};
const drain = async () => {
  for (let i = 0; i < 32; i += 1) {
    await settle();
    while (sleeps.length) sleeps.shift().fn();
  }
  await settle();
};

// Same resolution order as the fake document: tree first, registry second.
const el = (id) => globalThis.document.getElementById(id);
const submitForm = async () => { el('bt-submit').click(); await settle(); };

let exitCode = 0;
try {
  // Focused navigation mode loads the real page and exercises the new
  // disclosure/deep-link behavior without rerunning the trading-form matrix.
  if (process.argv.includes('--navigation-only')) {
    resetPage();
    requests.length = 0;
    route('/api/workbench/minute_replay_list', [ok({ datasets: [] }), ok({ datasets: [] })]);
    location.hash = '';
    const archive = el('bt-archive-block');
    stack.append(archive);
    const archiveRead = el('bt-archive-refresh');
    await loadPage();
    const compatibility = el('legacy-backtest-tools');
    assert.equal(compatibility.tag, 'details');
    assert.equal(compatibility.open, false);
    assert.equal(stack.lastElementChild, compatibility, 'compatibility tools follow the current record flow');
    assert.ok(compatibility.contains(el('backtest-block')));
    assert.ok(compatibility.contains(archive), 'the original archive node moves without replacing its state');
    assert.equal(el('bt-archive-refresh'), archiveRead);
    assert.equal(stack.children.includes(archive), false, 'no duplicate primary archive section remains');
    assert.match(compatibility.children[1].textContent, /无需先做历史回测/);
    assert.match(compatibility.children[1].textContent, /原资格未知仍为未知.*CONTROLLED\/REPLAY/);
    assert.ok(el('bt-submit').listeners.has('click'), 'the old form remains wired behind the disclosure');
    for (const target of ['backtest-block', 'bt-archive-block']) {
      compatibility.open = false;
      location.hash = '#' + target;
      windowListeners.get('hashchange')();
      assert.equal(compatibility.open, true);
      assert.equal(el(target).scrolled, true);
    }
    compatibility.open = false;
    location.hash = '#history-list';
    windowListeners.get('hashchange')();
    assert.equal(compatibility.open, false, 'current record links do not reveal old backtests');
    location.hash = '#%invalid';
    windowListeners.get('hashchange')();
    assert.equal(compatibility.open, false);
    resetPage();
    location.hash = '#backtest-block';
    await loadPage();
    assert.equal(el('legacy-backtest-tools').open, true, 'direct compatibility bookmarks remain reachable');
    assert.deepEqual(requests.map(request => request.path), [
      '/api/workbench/minute_replay_list', '/api/workbench/minute_replay_list',
    ], 'only original stored metadata reads occur on the two mounts; links never fetch market data or submit a backtest');
    console.log('history compatibility: collapsed/current flow, original archive, direct/hashchange links, stored metadata only passed');
    process.exit(0);
  }
  // =========================================================================
  // T6 — setup.js advanced-options entry points at the backtest block.
  // =========================================================================
  {
    const advancedStart = SETUP_JS.indexOf('<details class="advanced-config"');
    assert.ok(advancedStart >= 0, 'setup.js must keep an advanced-config details block');
    const advancedEnd = SETUP_JS.indexOf('</details>', advancedStart);
    const advancedBlock = SETUP_JS.slice(advancedStart, advancedEnd);
    assert.ok(advancedBlock.includes('/history.html#backtest-block'),
      'the advanced block must link to /history.html#backtest-block');
    assert.ok(advancedBlock.includes('历史区间回测'),
      'the advanced block must name the feature');
    assert.ok(advancedBlock.includes('CONTROLLED/REPLAY'),
      'the entry must carry the controlled/replay evidence wording');
    assert.match(HISTORY_JS, /BT_SECTION_ID = 'backtest-block'/,
      'history.js must own the #backtest-block anchor the link targets');
  }

  // =========================================================================
  // T1a — a valid form assembles the exact C1-A payload; clock default 600.
  // =========================================================================
  {
    resetPage();
    requests.length = 0;
    route(RUN_PATH, [ok(RUN_RESPONSE)]);
    route(STATUS_PATH, [ok(statusBeat('RUNNING')), ok(statusBeat('RUNNING')), ok(statusBeat('COMPLETED', { days_done: 74 }))]);
    route(REPORT_PATH, [ok(REPORT)]);
    await loadPage();
    assert.ok(el('bt-submit').listeners.has('click'), 'the form submit button must be wired');

    el('bt-symbols').value = '600519.SH，000001.SZ; 600000.SH'; // 中文逗号/分号/空格混合分隔
    el('bt-start').value = '2026-06-01';
    el('bt-end').value = '2026-09-30';
    el('bt-cash').value = '1000000.50';
    el('bt-clock').value = ''; // 留空 → 默认 600
    el('bt-notes').value = '契约测试备注';
    await submitForm();

    const run = requests.find((r) => r.path === RUN_PATH);
    assert.ok(run, 'submitting must reach backtest_run');
    assert.deepEqual(run.body, {
      symbols: ['600519.SH', '000001.SZ', '600000.SH'],
      start_date: '2026-06-01',
      end_date: '2026-09-30',
      initial_cash: 1000000.5,
      clock_speed: 600,
      notes: '契约测试备注',
    }, 'the payload must match the C1-A contract shape exactly');
    // Symbol hygiene is client-side: separator parsing must not leak raw
    // separators, and an invalid token must never reach the server (next test).
    for (const sym of run.body.symbols) {
      assert.match(sym, /^[0-9]{6}(\.(SH|SZ))?$/, 'every sent symbol must be a well-formed code');
    }
    assert.equal(el('bt-error').textContent, '', 'a valid submit must not raise the form error');
    await drain();
    assert.equal(routes.get(STATUS_PATH).length, 0, 'the scripted status beats must all be consumed');
  }

  // =========================================================================
  // T1b — client-side refusals: illegal symbol, notes >200, reversed range.
  // =========================================================================
  {
    resetPage();
    requests.length = 0;
    await loadPage();

    el('bt-symbols').value = '60051.SH'; // 5 位：非法
    el('bt-start').value = '2026-06-01';
    el('bt-end').value = '2026-09-30';
    el('bt-cash').value = '1000000';
    await submitForm();
    assert.ok(el('bt-symbols-err').textContent.length > 0, 'an illegal symbol must be refused at the field');
    assert.equal(requests.length, 0, 'a refused form must not touch the network');

    resetPage();
    await loadPage();
    el('bt-symbols').value = '600519.SH';
    el('bt-start').value = '2026-06-01';
    el('bt-end').value = '2026-09-30';
    el('bt-cash').value = '1000000';
    el('bt-notes').value = 'x'.repeat(201);
    await submitForm();
    assert.ok(el('bt-notes-err').textContent.length > 0, 'notes beyond 200 chars must be refused');
    assert.ok(HISTORY_JS.includes('maxlength="200"'), 'the notes input must cap typing at 200');
    assert.equal(requests.length, 0, 'a refused form must not touch the network');

    resetPage();
    await loadPage();
    el('bt-symbols').value = '600519.SH';
    el('bt-start').value = '2026-09-30';
    el('bt-end').value = '2026-06-01'; // end <= start
    el('bt-cash').value = '1000000';
    await submitForm();
    assert.match(el('bt-end-err').textContent, /结束日必须晚于开始日/, 'a reversed range must be refused at the field');
    assert.equal(requests.length, 0, 'a refused form must not touch the network');
  }


  // =========================================================================
  // Shared scenario helpers for the async paths (T2/T3/T4/T5).
  // =========================================================================
  const fillValidForm = () => {
    el('bt-symbols').value = '600519.SH, 000001.SZ';
    el('bt-start').value = '2026-06-01';
    el('bt-end').value = '2026-09-30';
    el('bt-cash').value = '1000000';
    el('bt-clock').value = '';
    el('bt-notes').value = '';
  };
  const startScenario = async ({ run, status = [], report }) => {
    resetPage();
    requests.length = 0;
    route(RUN_PATH, run);
    route(STATUS_PATH, status);
    if (report) route(REPORT_PATH, report);
    route(STOP_PATH, []);
    await loadPage();
    fillValidForm();
  };

  // =========================================================================
  // T2 — deduplicated=true is silent success: a notice, never an error.
  // =========================================================================
  {
    await startScenario({
      run: [ok({ ...RUN_RESPONSE, deduplicated: true })],
      status: [ok(statusBeat('RUNNING')), ok(statusBeat('COMPLETED', { days_done: 74 }))],
      report: [ok(REPORT)],
    });
    await submitForm();
    const errText = el('bt-error').textContent;
    assert.equal(errText, '', 'a deduplicated hit must never surface as the form error');
    const dedup = globalThis.__notices.find((n) => /已存在相同回测/.test(n.title));
    assert.ok(dedup, 'a deduplicated hit must tell the operator the run already exists');
    assert.match(dedup.body, /幂等|复用/, 'the notice must say the run was reused, not recreated');
    assert.equal(requests.filter((r) => r.path === RUN_PATH).length, 1);
    await drain();
    assert.match(el('backtest-body').innerHTML, /逐日净值/, 'the deduplicated run still reaches the report view');
  }

  // =========================================================================
  // T3 — BACKTEST_REQUEST_INVALID subcodes map to field-level human text;
  //      an unknown code falls back to a code-carrying generic message.
  // =========================================================================
  {
    const subcodeCases = [
      ['INVALID_SYMBOLS', /标的代码非法.*INVALID_SYMBOLS/s],
      ['INVALID_RANGE', /回放区间非法.*INVALID_RANGE/s],
      ['RANGE_IN_FUTURE', /日期在未来.*RANGE_IN_FUTURE/s],
      ['INVALID_RANGE_LEN', /回放区间过长.*INVALID_RANGE_LEN/s],
      ['INVALID_CASH', /初始虚拟本金非法.*INVALID_CASH/s],
    ];
    for (const [subcode, pattern] of subcodeCases) {
      await startScenario({ run: [fail(400, { error: 'BACKTEST_REQUEST_INVALID: 参数非法 [' + subcode + ']' })] });
      await submitForm();
      const text = el('bt-error').textContent;
      assert.ok(pattern.test(text),
        `subcode ${subcode} must map to its field-level human text, got: ${text}`);
      assert.ok(requests.filter((r) => r.path === STATUS_PATH).length === 0,
        'a refused run must not start polling');
    }
    // Unknown code: the server's own code must survive into the fallback text.
    await startScenario({ run: [fail(400, { error: 'SOME_UNKNOWN_CODE: 服务端拒绝' })] });
    await submitForm();
    const fallback = el('bt-error').textContent;
    assert.ok(fallback.length > 0, 'an unknown code must still surface a message');
    assert.ok(!subcodeCases.some(([, p]) => p.test(fallback)),
      'the fallback must not borrow a subcode-specific text');
    assert.match(fallback, /SOME_UNKNOWN_CODE/, 'the fallback must carry the unknown code verbatim');
  }

  // =========================================================================
  // T4 — running view wiring: evidence badge, stop button with command_key,
  //      the 2s UI refresh interval, and terminal -> report handoff.
  // =========================================================================
  {
    await startScenario({
      run: [ok(RUN_RESPONSE)],
      status: [
        ok(statusBeat('RUNNING', { days_done: 7 })),
        ok(statusBeat('RUNNING', { days_done: 8 })),
        ok(statusBeat('COMPLETED', { days_done: 74 })),
      ],
      report: [ok(REPORT)],
    });
    await submitForm();

    // The run reached the server with the contract input; polling started.
    assert.ok(uiIntervals.includes(2000),
      `the running view must refresh every 2s (intervals: ${uiIntervals})`);
    const runningHtml = el('backtest-body').innerHTML;
    assert.match(runningHtml, /受控回放 · CONTROLLED\/REPLAY · 非自然交易证据/,
      'the running view must carry the controlled/replay evidence badge');
    assert.match(runningHtml, /停止回测/, 'the running view must offer the stop action');

    // The stop button is wired to backtest_stop carrying a command_key.
    route(STOP_PATH, [ok({
      backtest_id: RUN_RESPONSE.backtest_id, status: 'RUNNING',
      stop_accepted: true, stop_requested: true,
      command_key: 'terminal:backtest_stop:test', evidence_label: 'CONTROLLED/REPLAY',
    })]);
    el('bt-stop').click();
    await settle();
    const stop = requests.find((r) => r.path === STOP_PATH);
    assert.ok(stop, 'the stop button must reach backtest_stop');
    assert.equal(stop.body.backtest_id, RUN_RESPONSE.backtest_id,
      'stop must name the running backtest_id');
    assert.match(stop.body.command_key, /^terminal:backtest_stop:/,
      'stop must carry a per-intent command_key');
    assert.ok(globalThis.__notices.some((n) => /已请求停止/.test(n.title)),
      'a successful stop request must be confirmed to the operator');

    // Poll beats advance without real time; the terminal beat hands off to
    // the report view.
    await drain();
    const body = el('backtest-body').innerHTML;
    assert.match(body, /逐日净值/, 'the terminal state must land in the report view');
    assert.match(body, /1032154\.32/, 'the report must render the final equity');
    const reportReq = requests.find((r) => r.path === REPORT_PATH);
    assert.deepEqual(reportReq.body, { backtest_id: RUN_RESPONSE.backtest_id },
      'the report request must carry exactly the backtest_id');
  }

  // =========================================================================
  // T5 — report rendering: every C5 report block, plus the STOPPED marker.
  // =========================================================================
  {
    // Full COMPLETED render from the T4 scenario is a fresh scenario here so
    // the assertions are self-contained.
    await startScenario({
      run: [ok(RUN_RESPONSE)],
      // Two beats: the running view's initial status read + the poll's first
      // (already-terminal) check.
      status: [ok(statusBeat('COMPLETED', { days_done: 74 })), ok(statusBeat('COMPLETED', { days_done: 74 }))],
      report: [ok(REPORT)],
    });
    await submitForm();
    await drain();
    const html = el('backtest-body').innerHTML;
    for (const block of ['逐日净值', '逐笔订单', '成交记录', '决策快照', '数据覆盖', '数据缺口']) {
      assert.ok(html.includes(block), `the report must render the ${block} block`);
    }
    for (const token of [
      '2026-06-02',            // daily_equity date
      'ord-0001',              // orders row
      'snap-0001',             // decisions snapshot_id
      '2026-06-01T15:00:00+08:00', // knowledge_cutoff
      'EFINANCE',              // provider_id
      'NO_EVENT_CANDIDATE',    // data_gap reason
      '3.2154%',               // return_pct
    ]) {
      assert.ok(html.includes(token), `the report must render ${token}`);
    }
    assert.ok(!html.includes('已停止'), 'a COMPLETED report must not claim a stop');

    // STOPPED terminal: the report must carry the stopped marker and the
    // discarded-after-stop count.
    await startScenario({
      run: [ok(RUN_RESPONSE)],
      status: [ok(statusBeat('STOPPED', { days_done: 20 })), ok(statusBeat('STOPPED', { days_done: 20 }))],
      report: [ok(REPORT)],
    });
    await submitForm();
    await drain();
    const stoppedHtml = el('backtest-body').innerHTML;
    assert.match(stoppedHtml, /已停止/, 'a STOPPED report must be marked as stopped');
    assert.match(stoppedHtml, /报告保留已跑部分/, 'the stopped marker must say what is kept');
    assert.match(stoppedHtml, /停止后丢弃研究结果 2 条/, 'the discarded_after_stop count must surface');
  }

  console.log('F2b: T1-T6 passed (payload/refusals, dedup silence, error mapping, polling/stop, report, setup entry)');
} catch (error) {
  console.error('F2b FAILED:', error.stack);
  exitCode = 1;
}
process.exit(exitCode);
