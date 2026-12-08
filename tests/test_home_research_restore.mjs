// Restoring a persisted research result on the first paint is exercised with
// local DTOs only: fetch is replaced entirely, no profile, account, provider or
// real funds are touched. The "restored" payload below is copied field for field
// from a real scheduler checkpoint (ANALYSIS_ONLY / ABSTAIN) so the renderer is
// tested against the shape the backend actually writes, not an invented one.
import assert from 'node:assert/strict';
import test from 'node:test';

const windowListeners = new Map();
globalThis.window = {
  location: { search: '?mode=paper', hash: '#/home-pro' },
  __AQN_PAPER_HOME: 'chart-team',
  __AQN_TOKEN: '',
  addEventListener(type, listener) {
    const items = windowListeners.get(type) || [];
    items.push(listener);
    windowListeners.set(type, items);
  },
  removeEventListener() {},
};
globalThis.crypto ??= { randomUUID: () => 'home-research-restore-fixture' };
globalThis.sessionStorage = { values: new Map(), getItem(k) { return this.values.get(k) ?? null; }, setItem(k, v) { this.values.set(k, String(v)); }, removeItem(k) { this.values.delete(k); } };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
const listeners = new Map();
globalThis.document = {
  visibilityState: 'visible',
  activeElement: null,
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener(type, listener) {
    const previous = listeners.get(type);
    listeners.set(type, previous ? event => Promise.all([previous(event), listener(event)]) : listener);
  },
  removeEventListener() {},
};

function response(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, async json() { return body; } };
}

const calls = [];
let fixture;
let researchNowResponder = () => response({ error: 'UNEXPECTED_RESEARCH_REQUEST' }, 500);
globalThis.fetch = async (url, init = {}) => {
  const target = String(url);
  calls.push({ url: target, init });
  if (target === '/api/workbench') return response(fixture);
  if (target === '/api/workbench/research_now') return researchNowResponder(target, init);
  if (target === '/api/workbench/research') return response({ error: 'UNEXPECTED_SNAPSHOT_RESEARCH' }, 500);
  if (target === '/api/display-preferences') return response({ chart_watchlist: [], candidate_symbols: [] });
  if (target.startsWith('/api/market-data')) return response({ error: 'PAPER_HOME_MARKET_WAIT' }, 409);
  if (target.startsWith('/api/runtime-activity')) {
    return response({
      schema: 'AQN-RUNTIME-ACTIVITY/1', observed_at: '2026-12-01T23:00:00Z', updated_at: '2026-12-01T23:00:00Z',
      worker_enabled: true, worker_running: true, closed: false, queued_count: 0,
      current: { operation: 'LIMITED_ANALYSIS', task_key: 'limited-analysis', phase: 'RUNNING', started_at: '2026-12-01T22:58:00Z', elapsed_seconds: 96 },
      last_completed: null, last_error: null, execution_authority: false, application_open: true,
    });
  }
  return response({ error: 'UNEXPECTED_REQUEST' }, 500);
};

const {
  renderHomeConversationPanel, homeConversationActions, __resetHomeRuntimeForTest,
} = await import('../src/aq_next/static/js/views/home.js');
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');

const accountId = 'home-research-restore-account';
const digest = 'd'.repeat(64);
const ledger = {
  account_id: accountId, version: 3, initial_cash: '100000.00', available_cash: '100000.00',
  cash: '100000.00', realized_pnl: '0.00', new_enabled: false, paused: true, lots: [], orders: {},
};
const base = {
  status: 'NOT_READY', stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  readiness: { model: true, data: true, clock: true, fill: true, policy: true },
  validation: null,
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING' },
  application: {
    status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false,
    scheduler_worker: { enabled: true, running: true },
    research_team: { enabled: true, limited_analysis: null, limited_analysis_request: null },
  },
  runtime: { ledger_capability: true, ledger },
  account_setup: {
    status: 'INITIALIZED', can_initialize: false,
    account: { account_id: accountId, initial_cash: '100000.00', cash: '100000.00', new_enabled: false },
  },
  account_configuration: { status: 'CONFIGURED', configuration: { account_id: accountId, digest, symbols: ['002023.SZ'] } },
  account_assembly: { status: 'ASSEMBLED', assembly: { account_id: accountId, configuration_digest: digest } },
  model_settings: { enabled: true, provider_type: 'offline-demo' },
  data_sources: [],
  strategy_workspace: { messages: [] },
  portfolio: null,
};

// Field-for-field copy of the ANALYSIS_ONLY checkpoint written by the five-role
// round of 2026-12-01T17:12Z (status LIMITED_ANALYSIS, state PARTIAL, one ABSTAIN
// decision, nine missing inputs, every role SKIPPED).
function restoredAnalysis(overrides = {}) {
  return {
    schema_id: 'AQN-PAPER-LIMITED-ANALYSIS/1', mode: 'ANALYSIS_ONLY', status: 'LIMITED_ANALYSIS',
    run_id: 'LIMITED-02ad861798e13fdb64f342a9b6f29f90aef70fae7bfc86d53c5ae4b4ea8e17af',
    state: 'PARTIAL', analysis_context_status: 'HISTORICAL_PARTIAL',
    decision_schema_id: 'AQN-RESEARCH-DECISION/1',
    decisions: [{
      schema_id: 'AQN-RESEARCH-DECISION/1',
      run_id: 'LIMITED-02ad861798e13fdb64f342a9b6f29f90aef70fae7bfc86d53c5ae4b4ea8e17af',
      instrument: 'CN.SZ.002023', direction: 'ABSTAIN', confidence: 0,
      rationale: 'the synthesizer did not return a usable decision; no conclusion was inferred',
      key_evidence: [], invalidation: ['no decision was taken; rerun when the missing roles and inputs exist'],
      missing_inputs: [
        'synthesis did not execute in this run',
        'FINANCIAL for CN.SZ.002023: NOT_QUALIFIED (FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED)',
        'MARKET for CN.SZ.002023: NOT_PROVIDED (MINUTE_OBSERVATION_NOT_DAILY)',
        'NEWS_ANNOUNCEMENT for CN.SZ.002023: NOT_QUALIFIED (COVERAGE_GAP)',
        'role market_analyst did not execute (SKIPPED)',
        'role synthesizer did not execute (SKIPPED)',
      ],
      roles: [
        { role_id: 'market_analyst', status: 'SKIPPED', conclusion: 'not executed: LIMITED_ANALYSIS_OUTPUT_INVALID', evidence_refs: [] },
        { role_id: 'synthesizer', status: 'SKIPPED', conclusion: 'not executed: this run stopped before this role', evidence_refs: [] },
      ],
      trade_eligible: false, orders_created: 0,
    }],
    role_views: [],
    unexecuted_roles: ['fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer'],
    error_code: 'LIMITED_ANALYSIS_OUTPUT_INVALID',
    trade_eligible: false, hold_eligible: false, orders_created: 0,
    // 真实检查点里没有「完成时间」，只有这批证据的知识截点；界面用「数据截至」如实说明。
    source_summary: { knowledge_cutoff: '2026-12-02T01:12:17.301388+08:00' },
    restored_from_checkpoint: true,
    next_run_at: '2026-12-01T17:22:34.410388+00:00',
    ...overrides,
  };
}

async function setState(limited) {
  __resetHomeRuntimeForTest();
  calls.length = 0;
  researchNowResponder = () => response({ error: 'UNEXPECTED_RESEARCH_REQUEST' }, 500);
  fixture = structuredClone(base);
  if (limited !== undefined) {
    fixture.application.research_team.limited_analysis = structuredClone(limited);
  }
  const state = await refresh();
  assert.deepEqual(state, fixture, 'fixture must satisfy the Workbench DTO guard');
  return state;
}

function domHost(value = '') {
  const host = {
    contains: () => true,
    html: '',
    get outerHTML() { return this.html; },
    set outerHTML(next) { this.html = next; },
  };
  const input = {
    id: 'home-chat-message', value,
    getAttribute: () => null, focus() {}, setSelectionRange() {},
  };
  const root = {
    isConnected: true,
    contains: () => true,
    querySelectorAll: () => [],
    querySelector: selector => selector === '[data-home-conversation]' ? host
      : selector === '[data-home-chat-input="message"]' ? input
        : null,
  };
  return { root, host, input };
}

async function settle() { for (let i = 0; i < 8; i += 1) await new Promise(setImmediate); }

test('a persisted decision record renders on the first paint instead of an empty composer', async () => {
  const state = await setState(restoredAnalysis());
  const html = renderHomeConversationPanel(state);
  assert.match(html, /data-home-research-run[^>]*data-state="restored"/, 'the restored block replaces the idle hint');
  assert.match(html, /data-home-research-restored-hint/, 'the reader is told this is not a fresh run');
  assert.match(html, /这是最近一轮的结果/);
  assert.match(html, /数据截至 \d{2}:\d{2}/, 'the restored block says when the data is from');
  assert.match(html, /最近一轮（局部）/);
  assert.match(html, /本轮不下结论（证据不足）/, 'an abstain decision reads as a neutral outcome');
  assert.match(html, /002023\.SZ/);
  assert.match(html, /本轮不下结论（证据不足）/, 'an abstain decision reads as a neutral outcome');
  assert.match(html, /数据缺口（结论可信度看这里）/);
  assert.match(html, /财务数据缺失（002023\.SZ · 未通过资格核验）/);
  assert.match(html, /日线行情缺失（002023\.SZ · 未提供）/);
  assert.match(html, /「行情分析」没有跑完（未执行）/);
  assert.match(html, /data-home-research-decision/);
  assert.doesNotMatch(html, /data-home-research-run[^>]*data-state="idle"/);
});

test('a persisted NOT_READY record renders a plain sentence and keeps the code in technical details', async () => {
  const state = await setState({
    status: 'NOT_READY', reason_code: 'DAILY_OBSERVATION_NOT_AVAILABLE',
    state: undefined, run_id: 'LIMITED-restored-not-ready', restored_from_checkpoint: true,
  });
  const html = renderHomeConversationPanel(state);
  assert.match(html, /data-home-research-run[^>]*data-state="restored-empty"/);
  assert.match(html, /上一轮研究没跑成/);
  assert.match(html, /观察数据还没就绪/);
  assert.match(html, /技术详情/);
  assert.match(html, /DAILY_OBSERVATION_NOT_AVAILABLE/, 'the raw code stays reachable');
  assert.match(html, /restored_from_checkpoint=true/);
  assert.doesNotMatch(html, /data-home-research-run[^>]*data-state="idle"/);
});

test('a new round replaces the restored record with live progress', async () => {
  await setState(restoredAnalysis());
  const fresh = restoredAnalysis({
    run_id: 'LIMITED-fresh-round-20261202',
    decisions: [{ schema_id: 'AQN-RESEARCH-DECISION/1', run_id: 'LIMITED-fresh-round-20261202', instrument: 'CN.SZ.002023', direction: 'HOLD', confidence: 40, rationale: '新一轮：趋势未破但证据仍不足。', key_evidence: [], invalidation: [], missing_inputs: [], roles: [], trade_eligible: false, orders_created: 0 }],
  });
  researchNowResponder = () => response({ status: 'LIMITED_ANALYSIS', limited_analysis: fresh });
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  const pending = homeConversationActions['ask-research'](root);
  // The running state is painted before the request resolves, so the restored
  // card is gone the moment a new round starts.
  assert.match(host.html, /data-home-research-run[^>]*data-state="running"/);
  assert.doesNotMatch(host.html, /data-home-research-decision/);
  await pending;
  await settle();
  assert.ok(calls.some(call => call.url === '/api/workbench/research_now'));
  assert.match(host.html, /data-home-research-run[^>]*data-state="done"/);
  assert.match(host.html, /新一轮：趋势未破但证据仍不足/);
  assert.match(host.html, /LIMITED-fresh-round-20261202/);
  assert.doesNotMatch(host.html, /data-home-research-run[^>]*data-state="restored"/, 'the old result is gone');
  assert.equal(getState().application.research_team.limited_analysis.decisions.length, 1, 'the stored result is untouched');
});
