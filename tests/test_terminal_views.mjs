// Render the five option-E views against a real backend payload.
//
// This exercises the actual view modules (not source text): each render function
// is imported and called with a payload captured from a live /api/workbench, and
// the resulting HTML is asserted on.  The point is to catch the failure mode a
// static check cannot see -- a view that throws, silently reads a field that no
// longer exists, or renders a zero where the backend reported nothing.
//
// The captured fixture is produced by .workbuddy-ai/audit/probe_view_shapes.py;
// keeping it as a real payload means a backend shape change breaks this test
// instead of silently emptying a view.

import assert from 'node:assert/strict';
import fs from 'node:fs';

const root = new URL('../src/aq_next/static/js/', import.meta.url);

// The views read browser globals at module scope only through these, so a
// minimal shim is enough to import and render them under node.
// The views dispatch real window events (the research archive view refreshes
// itself with an aqn-research-view event), so the shim keeps a genuine
// listener registry and delivers every dispatch to the subscribers instead of
// pretending that the event was handled.
const windowListeners = new Map();
globalThis.localStorage = { getItem: (key) => (key === 'aqn_developer_mode' ? 'true' : null) };
globalThis.window = {
  location: { hash: '#/home' },
  addEventListener(type, handler) {
    const handlers = windowListeners.get(type) || [];
    if (!handlers.includes(handler)) handlers.push(handler);
    windowListeners.set(type, handlers);
  },
  removeEventListener(type, handler) {
    const handlers = windowListeners.get(type);
    if (!handlers) return;
    const index = handlers.indexOf(handler);
    if (index >= 0) handlers.splice(index, 1);
  },
  dispatchEvent(event) {
    const handlers = windowListeners.get(event?.type);
    if (handlers) for (const handler of [...handlers]) handler.call(globalThis.window, event);
    return !event?.defaultPrevented;
  },
  scrollTo() {},
};
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.document = {
  getElementById: () => null,
  querySelectorAll: () => [],
  addEventListener() {},
};
// The home workbench reads its display-only chart from the second real UI
// route.  Stub that route here so the view test exercises its chart/list
// contract without reaching a market provider.
const marketUrls = [];
globalThis.fetch = async (url) => ({
  ok: (marketUrls.push(String(url)), String(url).startsWith('/api/market-data?symbol=600000.SH')),
  status: 200,
  async json() {
    return {
      symbol: '600000.SH', instrument_id: 'CN.SH.600000', interval: '1d',
      bars: [
        { time: '2026-09-18', open: '10.00', high: '10.80', low: '9.90', close: '10.50', volume: 1000 },
        { time: '2026-09-19', open: '10.50', high: '10.70', low: '10.20', close: '10.60', volume: 1200 },
      ],
      quote: { last: '10.60', change: '0.10', change_pct: '0.9523', as_of: '2026-09-19T15:00:00+08:00' },
      data: { provider: 'test-observed', display_only: true },
    };
  },
});

const { renderHome, selectHomeInterval, selectHomeSymbol } = await import(new URL('views/home.js', root));
const { renderStrategy } = await import(new URL('views/strategy.js', root));
const { renderTeam } = await import(new URL('views/team.js', root));
const { renderLedger } = await import(new URL('views/ledger.js', root));
const { renderSetup } = await import(new URL('views/setup.js', root));
const { renderSandboxDispatchCard } = await import(new URL('views/local-sandbox.js', root));
for (const action of ['update_config', 'undo_config']) {
  const card = { kind: 'ACTION_CONFIRM', action, clientId: 'fixture', autopilot: { enabled: true }, summary: '<unsafe>' };
  const markup = renderSandboxDispatchCard(card);
  assert.match(markup, /确认(更新|撤销)模拟配置/);
  assert.match(markup, /sandbox-action-confirm/);
  assert.match(markup, /sandbox-dispatch-dismiss/);
  assert.doesNotMatch(markup, /<unsafe>|确认沙盒模拟下单/);
  assert.doesNotMatch(renderSandboxDispatchCard({ ...card, handled: '已取消' }), /sandbox-action-confirm/);
}
const { canAssembleAccount, canConfigureAccount, canControlRuntime, canSubmitResearch, isCreditAccount, normalizeState } = await import(new URL('workbench-state.js', root));
const { when, stageBadge, marketErrorText } = await import(new URL('terminal/format.js', root));
const terminalShell = fs.readFileSync(new URL('../src/aq_next/static/ui/terminal.html', import.meta.url), 'utf8');
assert.match(terminalShell, /<div\b[^>]*\bid="v3-app"/);
assert.match(terminalShell, /<link\b[^>]*\bhref="\/design-system\/v3\.css"/);
assert.match(terminalShell, /<script\b[^>]*\bsrc="\/js\/terminal\.js"/);
assert.match(terminalShell, /<script\b[^>]*\bsrc="\/assets\/account-context\.js"/);
const v3Shell = fs.readFileSync(new URL('v3/app_shell.js', root), 'utf8');
const routeDefinitions = v3Shell.match(/const ROUTES = \{([\s\S]*?)\n\};/)?.[1] || '';
const primaryRoutes = [...routeDefinitions.matchAll(/^\s*(\w+):\s*\['([^']+)'/gm)]
  .map(([, id, label]) => [id, label]);
assert.deepEqual(primaryRoutes, [
  ['portfolio', '模拟盘总览'],
  ['workspace', '投研工作台'],
  ['strategies', '策略与因子库'],
  ['automation', '自动化与派发中心'],
  ['settings', '设置与连接'],
], 'the v3 primary navigation defines the five current user entry points');
const terminalRouter = fs.readFileSync(new URL('../src/aq_next/static/js/terminal.js', import.meta.url), 'utf8');
assert.match(terminalRouter, /window\.location\.hash = `#\/\$\{viewId\}`/,
  'navigation retains hash routing');
assert.equal(when('2026-09-22'), '2026-09-22', 'a date-only bar must not acquire a fabricated time');
assert.match(marketErrorText({ body: { error: 'FREE_DATA_VOLUME_INVALID' } }), /成交量格式未通过校验/);
assert.match(marketErrorText({ body: { error: 'FREE_DATA_VOLUME_INVALID' } }), /诊断码：FREE_DATA_VOLUME_INVALID/);

// A payload shaped exactly like the live one, including the fields the views
// depend on.  Values are real: an account at ENGINEERING_VALIDATION with a
// bound policy and a funded ledger, which is the state the terminal is built
// for.
const state = {
  stage: 'ENGINEERING_VALIDATION',
  user_paper_uat: 'NOT_READY',
  broker_enabled: false,
  live_enabled: false,
  snapshots: [{ as_of_time: '2026-09-19T10:00:00+08:00', content_hash: 'abc123' }],
  results: [{ result_id: 'r-1', created_at: '2026-09-19T10:05:00+08:00' }],
  resource_gaps: ['PAPER_POLICY_NOT_READY'],
  recovery_errors: [],
  readiness: { model: true, data: true, clock: true, fill: true, policy: false },
  runtime: {
    ledger_capability: true,
    ledger: {
      cash: '90000.00', version: 3, new_enabled: true, paused: false,
      // Shape copied from the live GET /api/workbench, not invented: open
      // positions arrive as ``lots`` and orders as a *mapping keyed by
      // order_id*.  An earlier fixture used arrays for both, which is exactly
      // why a view that tested Array.isArray(orders) passed here while the
      // real terminal rendered "no orders" for a non-empty book.
      lots: [
        { instrument_id: '600000.SH', quantity: 200, cost: '2100.00', sellable_date: '2026-09-22', order_id: 'o-2' },
      ],
      orders: {
        'o-1': {
          order_id: 'o-1', state: 'ACCEPTED', accepted_at: '2026-09-19T10:01:00+08:00',
          reserved_cash: '2110.00',
          terms: { instrument_id: '600000.SH', side: 'BUY', quantity: 200, limit_price: '10.50' },
        },
        'o-2': {
          order_id: 'o-2', state: 'FILLED', accepted_at: '2026-09-19T09:40:00+08:00',
          terms: { instrument_id: '000001.SZ', side: 'SELL', quantity: 100, limit_price: '11.00' },
          result: { price: '11.25', fees: '3.00', confirmed_at: '2026-09-19T09:55:00+08:00' },
        },
      },
    },
  },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: {}, validation: null,
  account_setup: {
    status: 'INITIALIZED', can_initialize: false,
    account: { account_id: 'paper-default', initial_cash: '100000.00', cash: '90000.00',
               available_cash: '89000.00', realized_pnl: '0.00', version: 3 },
  },
  account_configuration: {
    status: 'CONFIGURED',
    configuration: {
      strategy_version: 'paper-default@1', policy_id: 'PAPER_DEFAULT_POLICY',
      policy_digest: 'a'.repeat(64), calendar_digest: 'b'.repeat(64), digest: 'c'.repeat(64),
      symbols: ['600000.SH'], model_name: 'aqn-qwen3-4b', model_provider_id: 'llama-cpp',
      data_binding_id: 'free-market', clock_binding_id: 'PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1',
      schedule: { schedule_id: 'PAPER-DEFAULT-SCHEDULE', version: 1,
                  calendar_id: 'PAPER-DEFAULT-CALENDAR', run_times: ['10:00:00'],
                  window_start: '09:30:00', window_end: '15:00:00', freeze_time: '15:00:00',
                  trading_days: ['2026-09-21'], timezone: 'Asia/Shanghai',
                  max_lateness_seconds: 60 },
    },
  },
  account_assembly: { status: 'ASSEMBLED', assembly: { session_id: 's-1' } },
  model_settings: { provider_type: 'llama-cpp', quick_model: 'aqn-qwen3-4b', api_key_set: false },
  data_sources: [{ provider_id: 'free-market', display_name: '免费观测行情', kind: 'OBSERVED',
                   base_url: 'https://example.invalid', authority: 'OBSERVED',
                   capabilities: ['QUOTE'], notes: '' }],
  research_team: {
    status: 'COMPLETED', role_spec_version: 'research-team-roles@1',
    roles: [
      { role_id: 'evidence_service', label: '程序证据服务', role_kind: 'PROGRAM_SERVICE', responsibility: '构造检查清单', depends_on: [] },
      { role_id: 'market_analyst', label: '行情分析师', role_kind: 'MODEL', responsibility: '读取行情', depends_on: ['evidence_service'] },
    ],
    latest_run: {
      run_id: 'team-run-1', status: 'COMPLETED', task_id: 'paper-task-1', snapshot_hash: 'snapshot-1',
      intent_actions: [{ action: 'BUY', instrument_id: 'CN.SH.600000' }],
      total_usage: { calls: 3, output_tokens: 480 }, limitations: ['FUNDAMENTAL_EVIDENCE_UNAVAILABLE'],
      created_at: '2026-09-19T10:00:00+08:00', completed_at: '2026-09-19T10:01:00+08:00', error: null,
    },
    roles_latest: [
      { role_id: 'evidence_service', role_kind: 'PROGRAM_SERVICE', status: 'COMPLETED', model_version: null, usage: { calls: 0 }, limitations: [], error: null },
      { role_id: 'market_analyst', role_kind: 'MODEL', status: 'COMPLETED', model_version: 'mimo-v2.5', usage: { calls: 1 }, limitations: [], error: null },
    ],
  },
  strategy_workspace: {
    agents: [
      { id: 'quant', name: 'quant', label: '量化研究', responsibility: '因子与统计',
        data_scope: 'history', permission: 'READ_ONLY', status: 'READY',
        can_execute: false, evidence_status: 'VERIFIED' },
      { id: 'risk', name: 'risk', label: '风险控制', responsibility: '回撤与集中度',
        data_scope: 'history', permission: 'READ_ONLY', status: 'NOT_READY',
        can_execute: false, evidence_status: 'PENDING' },
    ],
    channels: [{ id: 'room', name: '研究会议室' }],
    chat_capability: { status: 'READY', reason: '', orchestration: 'SEQUENTIAL',
                       execution: 'READ_ONLY', can_submit_order: false,
                       can_change_risk: false, can_write_ledger: false },
    strategy: {
      current: { version: 2, title: '均值回归草稿', content: '在超跌时买入。' },
      versions: [
        { version: 1, title: 'paper-default@1', state: 'ACTIVE', author: 'system',
          created_at: '2026-09-18T09:00:00+08:00' },
        { version: 2, title: '均值回归草稿', state: 'DRAFT', author: 'operator',
          created_at: '2026-09-19T09:00:00+08:00' },
      ],
      bound_execution_version: 1, draft_only: true,
    },
  },
};

// ---------------------------------------------------------------------------
// Every view must render, and must not throw.
// ---------------------------------------------------------------------------
const rendered = {};
for (const [name, fn] of Object.entries({
  home: renderHome, strategy: renderStrategy, team: renderTeam,
  ledger: renderLedger, setup: renderSetup,
})) {
  let html;
  try {
    html = await fn(state);
  } catch (error) {
    assert.fail(`view ${name} threw: ${error.message}`);
  }
  assert.equal(typeof html, 'string', `view ${name} must return HTML`);
  assert.ok(html.length > 200, `view ${name} rendered suspiciously little`);
  assert.ok(!/undefined|\[object Object\]|NaN/.test(html),
    `view ${name} leaked an unresolved value`);
  rendered[name] = html;
}

// ---------------------------------------------------------------------------
// Each view must show the real authority, and must use the backend's own values.
// ---------------------------------------------------------------------------
// home: the ledger's cash and the application status come from the payload,
// never from a client-side recomputation.
assert.match(rendered.home, /90,000\.00/, 'home must show the authoritative cash');
assert.match(rendered.home, /已就绪，待启动/, 'a READY application without an active scheduler must not claim it is running');
assert.doesNotMatch(rendered.home, /<strong>运行中<\/strong>/);
assert.match(rendered.home, /11\.25/, 'fills show the ledger result price rather than the accepted limit');
assert.match(rendered.home, /3\.00/, 'fills show fees from the ledger result');
assert.match(rendered.home, /2026-09-19 09:55/, 'fills show the actual confirmed time');
assert.match(rendered.home, /模拟盘试用记录/);
for (const taskId of ['START', 'EXPLAIN_ROUND', 'VIEW_ORDERS', 'PAUSE_OR_EMERGENCY', 'RESUME', 'REVIEW']) {
  assert.match(rendered.home, new RegExp(`data-task-outcome="${taskId}"`),
    `${taskId} is presented as an explicit user task`);
}
assert.match(rendered.home, /data-paper-user-uat="final"[^>]*>查看还需完成的事项/);
assert.doesNotMatch(rendered.home, /data-paper-user-uat="accept"/,
  'an unverified installation may inspect the checklist but cannot submit final acceptance');
assert.doesNotMatch(rendered.home, /USER_REPORTED_ONLY|Session 完整性|候选包 [0-9a-f]{12}/,
  'ordinary home copy keeps implementation details inside technical disclosures');
assert.match(rendered.ledger, /data-act="nav" data-view="home">返回首页核对本次查看<\/button>/,
  'orders can return to the home UAT card for an explicit current-version review');
const activeHome = await renderHome({ ...state, scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING' } });
assert.match(activeHome, /<strong>运行中<\/strong>/, 'running requires both an active plan and a running scheduler process');
assert.match(activeHome, /自动计划已启用/);
assert.match(activeHome, /data-act="research-now"[^>]*>请求研究<\/button>/);
assert.doesNotMatch(activeHome, /data-act="start-app"/, 'an active account does not offer a duplicate start');
assert.match(activeHome, /data-act="resume" disabled/, 'an active account does not offer redundant resume');
assert.doesNotMatch(activeHome, /data-act="pause" disabled/, 'the running account remains pausable');
assert.doesNotMatch(activeHome, /data-act="stop" disabled/, 'the running account remains stoppable');
const notReadyActive = {
  ...state,
  application: { ...state.application, status: 'NOT_READY', reasons: ['MODEL_CAPABILITY_NOT_READY', 'TRUSTED_CLOCK_NOT_READY'] },
  readiness: { ...state.readiness, model: false, clock: false },
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING' },
  runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, new_enabled: true, paused: false } },
};
const notReadyActiveHome = await renderHome(notReadyActive);
assert.match(notReadyActiveHome, /data-act="pause"\s*>暂停/, 'an open host can be paused while readiness is closed');
assert.match(notReadyActiveHome, /data-act="stop"[^>]*>停止/, 'an open host can be stopped while readiness is closed');
assert.match(notReadyActiveHome, /data-act="resume" disabled/, 'resume stays locked while readiness is closed');
assert.match(notReadyActiveHome, /资源尚未就绪；仍可暂停或停止新增风险/,
  'the UI explains that risk-reducing controls remain available');
for (const [label, invalidHost] of [
  ['missing mode', { ...notReadyActive, application: { ...notReadyActive.application, mode: undefined } }],
  ['unknown status', { ...notReadyActive, application: { ...notReadyActive.application, status: 'UNKNOWN' } }],
  ['empty app', { ...notReadyActive, application: {} }],
  ['shadow app', { ...notReadyActive, application: { ...notReadyActive.application, mode: 'SHADOW' } }],
  ['synthetic validation', { ...notReadyActive, validation: { synthetic: true } }],
  ['nonboolean ledger capability', { ...notReadyActive, runtime: { ...notReadyActive.runtime, ledger_capability: 'yes' } }],
]) {
  const html = await renderHome(invalidHost);
  assert.match(html, /data-act="pause"\s+disabled/, `${label} does not unlock pause`);
  assert.match(html, /data-act="stop"\s+disabled/, `${label} does not unlock stop`);
  assert.match(html, /data-act="resume"\s+disabled/, `${label} does not unlock resume`);
}
const notReadyPaused = await renderHome({
  ...notReadyActive,
  scheduler: { plan_state: 'PAUSED', process_state: 'STOPPED' },
  runtime: { ...notReadyActive.runtime, ledger: { ...notReadyActive.runtime.ledger, new_enabled: false, paused: true } },
});
assert.match(notReadyPaused, /<strong>已暂停<\/strong>/, 'a real paused state remains visible while readiness is closed');
assert.match(notReadyPaused, /data-act="pause" disabled/);
assert.match(notReadyPaused, /data-act="stop"[^>]*>停止/, 'a paused host can still be stopped');
assert.match(notReadyPaused, /data-act="resume" disabled/, 'a paused but unready host cannot resume');
const noOpenHost = await renderHome({
  ...notReadyActive,
  application: null,
  runtime: null,
});
assert.match(noOpenHost, /data-act="pause" disabled/, 'a missing host does not expose pause');
assert.match(noOpenHost, /data-act="stop" disabled/, 'a missing host does not expose stop');
assert.match(noOpenHost, /data-act="resume" disabled/, 'a missing host does not expose resume');
const pausedHome = await renderHome({ ...state, scheduler: { plan_state: 'PAUSED' }, runtime: {
  ...state.runtime, ledger: { ...state.runtime.ledger, new_enabled: false },
} });
assert.doesNotMatch(pausedHome, /data-act="start-app"/, 'a paused host offers the explicit resume action once');
assert.doesNotMatch(pausedHome, /data-act="resume" disabled/);
assert.match(pausedHome, /data-act="pause" disabled/);
assert.doesNotMatch(pausedHome, /自动计划已启用/);
for (const pauseSignal of [
  { scheduler: { plan_state: 'PAUSED' } },
  { runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, paused: true } } },
]) {
  const html = await renderHome({ ...state, ...pauseSignal });
  assert.doesNotMatch(html, /data-act="start-app"/);
  assert.match(html, /data-act="pause" disabled/);
  assert.doesNotMatch(html, /data-act="resume" disabled/,
    'a pause signal offers one explicit resume even before all projections agree');
  assert.match(html, /已暂停/);
}
for (const applicationStatus of ['READY', 'NOT_READY']) {
  const html = await renderHome({ ...state, application: { ...state.application, status: applicationStatus },
    scheduler: { plan_state: 'STOPPED' } });
  assert.match(html, /<strong>已停止<\/strong>/);
  assert.match(html, /当前为普通停止；团队可自主判断恢复/);
  assert.doesNotMatch(html, /data-act="start-app"/);
  if (applicationStatus === 'READY') assert.doesNotMatch(html, /data-act="resume" disabled/);
  else assert.match(html, /data-act="resume" disabled/);
  assert.doesNotMatch(html, /data-act="emergency-stop" disabled/);
  assert.match(html, /data-act="pause" disabled/);
  assert.match(html, /data-act="stop" disabled/);
}
for (const newEnabled of [false, true]) {
  const html = await renderHome({ ...state,
    scheduler: { plan_state: 'STOPPED', emergency_stop: { reason: 'user stop' } },
    runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, new_enabled: newEnabled } },
  });
  assert.match(html, /紧急停止：禁止自动恢复/);
  assert.match(html, /data-act="resume" disabled/);
  assert.match(html, /data-act="emergency-stop" disabled/);
  assert.doesNotMatch(html, /data-act="start-app"|data-act="research-now"/);
  assert.match(html, /data-act="release-emergency-stop"/);
  if (newEnabled) assert.match(html, /data-act="release-emergency-stop" disabled/);
  else assert.doesNotMatch(html, /data-act="release-emergency-stop" disabled/);
}
for (const recovery of [
  { hard_lock: true }, { execution_status: 'RECOVERY_REQUIRED' }, { timing_pending: ['pending-write'] },
]) {
  const html = await renderHome({ ...state, scheduler: { plan_state: 'ACTIVE' }, runtime: {
    ...state.runtime, ledger: { ...state.runtime.ledger, ...recovery },
  } });
  assert.doesNotMatch(html, /data-act="start-app"/);
  assert.match(html, /data-act="pause" disabled/);
  assert.match(html, /data-act="resume" disabled/);
  assert.match(html, /data-act="stop" disabled/);
  assert.match(html, /账户待恢复/);
  assert.doesNotMatch(html, /<strong>运行中<\/strong>/);
}
assert.doesNotMatch(rendered.home, /账本日志|暂无账本事件/,
  'the current backend has no public ledger events; remove the unwired log panel');
assert.doesNotMatch(rendered.ledger, /账本事件/,
  'missing event data is not an empty audit history');
assert.match(rendered.home, /10\.60/, 'home must show the market route value, never a placeholder quote');
assert.match(rendered.home, /暂无估值/, 'missing net value stays explicit instead of appearing as zero');
const estimate = { ledger_version: 3, display_only: true, execution_authority: false,
  status: 'INDICATIVE', net_asset_estimate: '92120.00', unrealized_pnl_estimate: '20.00',
  positions: [{ mark: { as_of: '2026-09-22T15:00:00+08:00' } }] };
const estimatedHome = await renderHome({ ...state, portfolio: estimate });
assert.match(estimatedHome, /参考净值/);
assert.match(estimatedHome, /92,120\.00/);
assert.match(estimatedHome, /行情估算 · 已含费用 · 估值截至/);
assert.match(estimatedHome, /持仓浮动盈亏（CNY）/);
assert.doesNotMatch(await renderHome({ ...state, portfolio: { ...estimate, ledger_version: 2 } }), /92,120\.00/,
  'a valuation for another ledger version must never be mixed into the account');
assert.doesNotMatch(await renderHome({ ...state, portfolio: { ...estimate, status: 'INCOMPLETE' } }), /92,120\.00/,
  'incomplete positions must never yield a whole-account estimate');
assert.match(rendered.home, /较上一交易日/, 'daily bars describe the change against the previous trading day, not intraday bars');
assert.match(rendered.home, /可卖日期/, 'home includes the ledger-backed holdings table');
assert.match(rendered.home, /候选机会/);
assert.match(rendered.home, /当前使用固定股票范围/,
  'a legacy account must not present configured symbols as a full-market candidate queue');
assert.match(rendered.home, /当前净值权重/);
assert.match(rendered.home, /目标净值权重/);
assert.match(rendered.home, /暂无目标仓位/,
  'legacy research results must not receive a made-up target weight');
assert.match(rendered.home, /terminal-tab-positions/);
assert.match(rendered.home, /terminal-tab-orders/);
assert.match(rendered.home, /terminal-tab-fills/);
assert.match(rendered.home, /data-act="stop"/,
  'the run strip exposes the existing authoritative stop control');
assert.match(rendered.home, /<details class="card terminal-diagnostics">/,
  'source and account provenance stay available under a collapsible disclosure');
assert.match(rendered.home, /买入 \/ 卖出/, 'home exposes the shared real Paper order ticket');
assert.match(rendered.home, /id="t-order-instrument"[^>]*value="600000.SH"/, 'ticket starts with the selected market symbol');
assert.match(rendered.home, /data-act="submit-order"/, 'home uses the existing guarded order action');
assert.match(rendered.home, /限价（选填）/);
assert.match(rendered.home, /id="t-order-quantity"[^>]*type="text" inputmode="numeric" pattern="\[0-9\]\*" value="100"/,
  'the shared order ticket preserves editable text selection while presenting a numeric keyboard');
assert.ok(!/<input id="t-order-limit"[^>]*\brequired\b/.test(rendered.home));
const allMarketSymbols = Array.from({ length: 10_000 }, (_unused, index) => `${600000 + index}.SH`);
const allMarketHome = await renderHome({
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration,
    universe_mode: 'ALL_MARKET', research_mode: 'LAYERED', symbols: allMarketSymbols,
  } },
  scheduler: { last_task: { status: 'SUCCEEDED', outcome: { research_scope: {
    schema: 'AQN-ALL-MARKET-RESEARCH-SCOPE/1', authorized_count: 10_000,
    quote_coverage: 'PARTIAL', quote_observed_at: '2026-09-26T02:00:00Z',
    matched_count: 2, fresh_count: 2, missing_count: 9_998,
    candidate_count: 2, candidate_symbols: ['600000.SH', '000001.SZ'],
    selected_symbols: ['000001.SZ'], deep_research_symbol_count: 1,
    deep_research_cap: 1, deferred_count: 1, reason_code: 'AUTHORIZED_QUOTE_COVERAGE_PARTIAL',
  } } } },
});
assert.match(allMarketHome, /研究范围 10,000 只 · 报价有效 2 只 · 缺失 9,998 只/);
assert.match(allMarketHome, /候选机会/);
assert.match(allMarketHome, /000001\.SZ/);
assert.doesNotMatch(allMarketHome, /609999\.SH/,
  'the authorized catalog is never dumped into the primary candidate DOM');
const allMarketNoScope = await renderHome({
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration,
    universe_mode: 'ALL_MARKET', research_mode: 'LAYERED', symbols: allMarketSymbols,
  } },
  scheduler: {},
});
assert.match(allMarketNoScope, /等待首轮行情筛选/);
assert.doesNotMatch(allMarketNoScope, /600001\.SH/,
  'without a real screened scope, the authorized catalog does not become a candidate list');
const layeredIntent = {
  instrument_id: 'CN.SH.600000', action: 'BUY', target_weight_bps: 2500,
  rationale: '按受控本轮证据建立小额目标。', expires_at: '2026-09-21T10:05:00+08:00',
};
const layeredScope = {
  schema: 'AQN-ALL-MARKET-RESEARCH-SCOPE/1', authorized_count: 10_000,
  quote_coverage: 'COMPLETE', quote_observed_at: '2026-09-21T10:00:05+08:00',
  matched_count: 2, fresh_count: 2, missing_count: 9_998,
  candidate_count: 1, candidate_symbols: ['600000.SH'], selected_symbols: ['600000.SH'],
  deep_research_symbol_count: 1, deep_research_cap: 1, deferred_count: 0,
};
const layeredOutcome = {
  result_id: 'result-v2', task_id: 'task-v2', research_completed_at: '2026-09-21T10:00:06+08:00',
  actions: ['BUY'], intent_summaries: [layeredIntent], research_scope: layeredScope,
  automatic_acceptances: [{ instrument_id: 'CN.SH.600000', action: 'BUY', status: 'ACCEPTED',
    receipt: { state: 'ACCEPTED', order_id: 'paper-order-1', version: 4 },
    sizing: { target_weight_bps: 2500, instrument_id: 'CN.SH.600000', held_quantity: 0,
      pending_same_side_quantity: 0, pending_opposite_side_quantity: 0, desired_delta: 250,
      planned_quantity: 100, clipping_reason: 'SINGLE_ORDER_QUANTITY_CAP',
      net_equity: '100000.00', target_value: '25000.00', target_shares: 250 },
  }],
};
const layeredDecision = await renderHome({
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration, universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED', symbols: allMarketSymbols,
  } },
  scheduler: { last_task: { task_key: 'scheduled-task-v2', status: 'SUCCEEDED',
    scheduled_for: '2026-09-21T10:00:00+08:00', started_at: '2026-09-21T10:00:01+08:00',
    finished_at: '2026-09-21T10:00:07+08:00', outcome: layeredOutcome } },
});
assert.match(layeredDecision, /25\.00%/);
assert.match(layeredDecision, /按受控本轮证据建立小额目标/);
assert.match(layeredDecision, /后端计划 100 股/);
assert.match(layeredDecision, /SINGLE_ORDER_QUANTITY_CAP/);
const allMarketState = {
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration, universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED', symbols: allMarketSymbols,
  } },
  research_team: { status: 'NO_TEAM_RUN_YET', roles: [], roles_latest: [], latest_run: null },
  scheduler: { last_task: { task_key: 'scheduled-task-v2', status: 'SUCCEEDED',
    scheduled_for: '2026-09-21T10:00:00+08:00', started_at: '2026-09-21T10:00:01+08:00',
    finished_at: '2026-09-21T10:00:07+08:00', outcome: layeredOutcome } },
};
const allMarketTeam = renderTeam(allMarketState);
assert.match(allMarketTeam, /全市场分层研究记录/);
assert.match(allMarketTeam, /task-v2/);
assert.match(allMarketTeam, /25\.00%/);
assert.match(allMarketTeam, /后端计划 100 股/);
assert.match(allMarketTeam, /按受控本轮证据建立小额目标/);
assert.doesNotMatch(allMarketTeam, /当前未取得自动研究运行记录/,
  'Stage 1 must consume the scheduler outcome even when TeamRecordStore has no role run');
assert.match(allMarketTeam, /scheduled-task-v2/);
assert.match(allMarketTeam, /调度结束 2026-09-21 10:00/);
const allMarketSkippedTeam = renderTeam({ ...allMarketState, scheduler: { last_task: {
  task_key: 'scheduled-skip', status: 'SUCCEEDED', scheduled_for: '2026-09-21T10:00:00+08:00',
  started_at: '2026-09-21T10:00:01+08:00', finished_at: '2026-09-21T10:00:02+08:00',
  outcome: { status: 'SKIPPED', skip_reason: 'WAITING_MARKET_DATA', research_scope: {
    scope_status: 'WAITING', reason_code: '<UNAVAILABLE>', authorized_count: 10000,
  } },
} } });
assert.match(allMarketSkippedTeam, /调度状态：已完成 · 研究状态：已跳过 · 自动接受处理状态未提供（未知）/);
assert.match(allMarketSkippedTeam, /WAITING_MARKET_DATA/);
assert.match(allMarketSkippedTeam, /&lt;UNAVAILABLE&gt;/);
assert.doesNotMatch(allMarketSkippedTeam, /研究完成时间/,
  'a skipped task does not borrow schedule start/finish as research completion');
assert.match(allMarketSkippedTeam, /调度结束 2026-09-21 10:00/);
const allMarketNoTaskTeam = renderTeam({ ...allMarketState, scheduler: {} });
assert.match(allMarketNoTaskTeam, /等待首次全市场研究任务/);
const allMarketFailureTeam = renderTeam({ ...allMarketState, scheduler: { last_task: {
  task_id: 'task-failed', status: 'FAILED', error: 'SCHEDULED_MODEL_FAILED', outcome: null,
} } });
assert.match(allMarketFailureTeam, /任务失败或跳过原因：SCHEDULED_MODEL_FAILED/);
const legacyTeam = renderTeam(state);
assert.match(legacyTeam, /team-run-1/);
assert.match(legacyTeam, /调度研究记录/,
  'non-Stage-1 accounts retain the TeamRecordStore presentation');
const layeredNoOrder = await renderHome({
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration, universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED', symbols: allMarketSymbols,
  } },
  scheduler: { last_task: { status: 'SUCCEEDED', outcome: {
    ...layeredOutcome,
    automatic_acceptances: [{ instrument_id: 'CN.SH.600000', action: 'BUY', status: 'NO_ORDER',
      receipt: { state: 'NO_ORDER', reason_code: 'LOT_BELOW_MIN', orders_created: 0 },
      sizing: { ...layeredOutcome.automatic_acceptances[0].sizing, planned_quantity: 0, clipping_reason: 'LOT_BELOW_MIN' },
    }],
  } } },
});
assert.match(layeredNoOrder, /本轮未生成委托：数量不足一手/);
assert.match(layeredNoOrder, /LOT_BELOW_MIN/, 'raw no-order reason remains available in details');
const layeredUnknownReason = await renderHome({
  ...state,
  account_configuration: { ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration, universe_mode: 'ALL_MARKET', research_mode: 'LAYERED',
  } },
  scheduler: { last_task: { status: 'SUCCEEDED', outcome: {
    ...layeredOutcome,
    automatic_acceptances: [{ instrument_id: 'CN.SH.600000', action: 'BUY', status: 'NO_ORDER',
      receipt: { state: 'NO_ORDER', reason_code: 'FUTURE_PRIVATE_REASON', orders_created: 0 },
      sizing: { ...layeredOutcome.automatic_acceptances[0].sizing, planned_quantity: 0, clipping_reason: 'FUTURE_PRIVATE_REASON' },
    }],
  } } },
});
assert.match(layeredUnknownReason, /本轮未生成委托：需查看原因/);
assert.match(layeredUnknownReason, /FUTURE_PRIVATE_REASON/,
  'unknown reason codes remain visible in details instead of becoming an unexplained success');
assert.doesNotMatch(layeredNoOrder, /后端计划 100 股/,
  'a zero-order result must not inherit the prior plan quantity');
assert.match(rendered.home, /<summary>运行详情<\/summary>[\s\S]*有效至 2026-09-21[\s\S]*日内时点：10:00:00/,
  'the collapsed run details must show the bounded configured schedule rather than imply continuous running');
const originalFetch = globalThis.fetch;
globalThis.fetch = async () => ({
  ok: false, status: 422, async json() { return { error: 'FREE_DATA_VOLUME_INVALID' }; },
});
// Keep this invalid-response assertion on the requested symbol. The held
// symbol remains in the visible universe even when the configured watchlist
// changes, and the selected chart otherwise correctly reuses same-key stale
// data instead of showing this request's error.
selectHomeSymbol('000001.SZ');
const invalidMarketHome = await renderHome({ ...state, account_configuration: {
  ...state.account_configuration, configuration: {
    ...state.account_configuration.configuration, symbols: ['000001.SZ'],
  },
} });
assert.match(invalidMarketHome, /成交量格式未通过校验/);
assert.match(invalidMarketHome, /诊断码：FREE_DATA_VOLUME_INVALID/);
assert.doesNotMatch(invalidMarketHome, /<svg class="market-chart"/, 'invalid upstream bars never render as a quote');
selectHomeSymbol('600000.SH');
globalThis.fetch = originalFetch;
selectHomeInterval('5m');
await renderHome(state);
assert.ok(marketUrls.at(-1).includes('interval=5m'), 'the 5-minute selector must request the backend-supported interval');
selectHomeInterval('1d');

// The not-ready branch is the other half: it must name the backend's own
// reason codes, translated, and must not claim the runtime resumed.
const notReady = { ...state, application: { ...state.application, status: 'NOT_READY' } };
const notReadyHome = await renderHome(notReady);
assert.match(notReadyHome, /等待准备/, 'an unready application must not read as running');
assert.match(notReadyHome, /class="terminal-block-reason">[^<]+/, 'unready accounts explain the blocker');
assert.match(notReadyHome, /data-act="resume" disabled/, 'resuming stays disabled before ready');
assert.doesNotMatch(notReadyHome, /data-act="start-app"/, 'the unconfigured model cannot start the host');
const unopened = { ...state, runtime: null, application: { status: 'NOT_READY' },
  model_settings: { enabled: true, api_key_set: true, deployment: 'USER_CONFIGURED_REMOTE' } };
const unopenedHome = await renderHome(unopened);
assert.match(unopenedHome, /data-act="start-app"/,
  'an assembled account can run the one-click resource checks without an already-open host');
assert.match(unopenedHome, /data-act="bind-policy" disabled/,
  'binding needs an opened runtime; an assembly alone cannot accept the command');
assert.match(unopenedHome, /<summary>运行详情<\/summary>/);
assert.match(stageBadge('ACCOUNT_SETUP_NOT_READY', unopened), /已装配 · 待启动检查/);
const missingFill = renderSetup({ ...state,
  readiness: { model: true, data: true, clock: true, fill: false, policy: true },
});
assert.match(missingFill, /<div class="k">模拟成交<\/div>\s*<div class="v"><span class="pill pill-warning">未就绪/,
  'the readiness checklist must expose unavailable fill capability even when other gates pass');
assert.match(renderSetup(unopened), /data-act="nav" data-view="home">返回工作台/);
assert.doesNotMatch(renderSetup(unopened), /宿主已存在/);
assert.match(await renderHome({ ...unopened, model_settings: {
  enabled: true, api_key_set: false, deployment: 'USER_CONFIGURED_LOCAL',
} }), /data-act="start-app"/, 'a configured local model does not require a cloud key');
const noKeyRemoteHome = await renderHome({ ...unopened, model_settings: {
  enabled: true, api_key_set: false, deployment: 'USER_CONFIGURED_REMOTE',
} });
assert.match(noKeyRemoteHome, /data-act="start-app"/,
  'an enabled compatible remote endpoint may use optional authentication');
assert.match(noKeyRemoteHome, /data-act="pause" disabled/,
  'optional authentication does not bypass backend startup checks');
const unavailableCash = await renderHome({ ...state, runtime: { ...state.runtime,
  ledger: { ...state.runtime.ledger, available_cash: null } },
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, available_cash: '123456.78' } },
});
assert.doesNotMatch(unavailableCash, /123,456\.78/, 'unknown runtime cash must not fall back to the old setup balance');
const realizedState = { ...state, runtime: { ...state.runtime,
  ledger: { ...state.runtime.ledger, realized_pnl: '-126.50', lots: [
    { instrument_id: 'CLOSED-LOT', quantity: 0, cost: '0.00' },
  ] } } };
const realizedHome = await renderHome(realizedState);
assert.match(realizedHome, /已实现盈亏/);
assert.match(realizedHome, /-126\.50/, 'realized P&L comes directly from the ledger');
assert.doesNotMatch(realizedHome, /CLOSED-LOT/, 'fully sold lots are not current holdings');

// ledger: both orders, with the pending one offering a cancel control.
// These assertions run against the *real* dict-of-orders shape, so a view that
// silently reads ``ledger.orders`` as an array fails here instead of shipping a
// terminal that shows an empty book.
assert.match(rendered.ledger, /o-1/);
assert.match(rendered.ledger, /o-2/);
assert.match(rendered.ledger, /data-act="cancel-order" data-order="o-1"/,
  'an ACCEPTED order must be cancellable');
assert.ok(!/data-order="o-2"/.test(rendered.ledger),
  'a filled order must not offer cancel');
assert.match(rendered.ledger, /600000\.SH/);
assert.match(rendered.ledger, /买入/, 'the BUY side must render from terms.side');
assert.match(rendered.ledger, /1600|10\.50/, 'the limit price must render from terms.limit_price');
assert.ok(!/没有订单记录/.test(rendered.ledger),
  'a non-empty order book must never render "no orders"');

// strategy: the two concepts stay apart -- the structured digest and the
// free-text draft are both present and separately labelled.
assert.match(rendered.strategy, /a{64}/, 'strategy must show the real policy digest');
assert.match(rendered.strategy, /均值回归草稿/, 'strategy must show the draft text');
assert.match(rendered.strategy, /data-act="save-strategy"/);
// The draft must not be presented as the executable parameters.
assert.match(rendered.strategy, /不会驱动执行/,
  'the draft must be marked as descriptive only');

// team: an unavailable role is shown as such, and the hard limits are stated.
assert.match(rendered.team, /量化研究/);
assert.match(rendered.team, /NOT_READY/, 'an unready role must not be hidden');
assert.match(rendered.team, /不能提交订单、修改风控或写账本/,
  'the research limits must be stated');
assert.match(rendered.team, /调度研究记录/, 'automatic research must be visible separately from chat roles');
assert.match(rendered.team, /paper-task-1/, 'automatic research task id must come from the backend record');
assert.match(rendered.team, /mimo-v2\.5/, 'automatic role model version must come from its record');
assert.match(rendered.team, /FUNDAMENTAL_EVIDENCE_UNAVAILABLE/, 'automatic research limitations must stay visible');
assert.match(rendered.team, /BUY CN\.SH\.600000/, 'automatic intent must come from the persisted run');

// setup: the completed chain is shown as complete, with no re-write offered.
assert.match(rendered.setup, /已配置/);
assert.match(rendered.setup, /已准备/);
assert.match(rendered.setup, /创建模拟账户/);
assert.match(rendered.setup, /准备账户/);
assert.match(rendered.setup, /<summary>账户与计划详情<\/summary>/,
  'technical identifiers remain available inside optional details');
assert.match(rendered.setup, /每日研究时刻/);
assert.match(rendered.setup, /计划截止/);
assert.match(rendered.setup, /可信时间来源[\s\S]*Cloudflare[\s\S]*PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1/,
  'a configured account displays the actual friendly and persisted clock binding');
assert.doesNotMatch(rendered.setup, /id="config-clock-binding-id"/,
  'an existing account has no unsaveable clock source switch');
assert.ok(!/data-act="configure"/.test(rendered.setup),
  'a configured account must not offer a re-configure: it is write-once');
assert.ok(!/data-act="initialize"/.test(rendered.setup),
  'an initialized account must not offer a re-initialize');

// ---------------------------------------------------------------------------
// The other half of the contract: absent data is never rendered as zero.
// ---------------------------------------------------------------------------
const bare = {
  ...state,
  runtime: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: state.account_setup.account },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
  resource_gaps: [],
  strategy_workspace: { ...state.strategy_workspace, strategy: { current: null, versions: [], draft_only: true } },
};

const emptyLedger = await renderLedger(bare);
assert.match(emptyLedger, /尚无权威账本/,
  'with no runtime the ledger view must say so, not show 0');
assert.ok(!/class="v">0</.test(emptyLedger), 'an absent ledger must not render as zero');

const emptyStrategy = await renderStrategy(bare);
assert.match(emptyStrategy, /尚未配置执行参数/,
  'with no configuration the strategy view must say so');

const emptySetup = await renderSetup(bare);
assert.ok(/data-act="configure"/.test(emptySetup),
  'an unconfigured account must offer configure');
assert.match(emptySetup, /生成配置预览/,
  'the editable configuration step uses plain user-facing wording');

// ---------------------------------------------------------------------------
// P3: step 4 of the guide must lead somewhere, and must lead by the one route.
// ---------------------------------------------------------------------------
// A finished chain used to end on a card that said "完成" and offered nothing,
// while the only actual start button lived on the home view.  Step 4 now routes
// there.  It routes rather than repeating the button on purpose: `start-app` has
// exactly one handler in wiring.js, and a second button carrying the same
// data-act would split that ownership without adding a capability.  These
// assertions lock both halves of that decision.
const assembled = {
  ...state,
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: state.account_setup.account },
  account_configuration: { status: 'CONFIGURED', configuration: {
    symbols: ['600000.SH'], strategy_version: 'paper-default@1',
    schedule: { window_start: '09:30:00', window_end: '15:00:00', trading_days: ['2026-09-21'] },
  } },
  account_assembly: { status: 'ASSEMBLED', assembly: { assembly_id: 'asm-1' } },
};

// branch a: the chain is done but the host has not been started.
// A NOT_READY host means the scheduler will not resume issuance, and the view
// must say exactly that rather than implying the guide is finished.
const step4Cold = await renderSetup({ ...assembled, application: { status: 'NOT_READY' } });
assert.match(step4Cold, /data-act="nav" data-view="home"/,
  'step 4 must route to the view that owns the one-click start');
assert.ok(!/data-act="start-app"/.test(step4Cold),
  'step 4 must not duplicate start-app: wiring.js owns exactly one handler for it');
assert.match(step4Cold, /暂不能启动模拟盘/,
  'a NOT_READY host must be described as blocked, not as started');

// branch b: the host reports a status, so step 4 restates it instead of acting.
const step4Ready = await renderSetup({ ...assembled, application: { status: 'READY' } });
assert.match(step4Ready, /data-act="nav" data-view="home">返回工作台/,
  'the final setup step returns to the workbench for the explicit start action');
assert.match(step4Ready, /启动检查已通过/);
assert.doesNotMatch(step4Ready, /研究计划运行中/, 'passing startup checks does not start the scheduler');
assert.doesNotMatch(step4Ready, /<span class="pill[^>]*>READY<\/span>/,
  'setup does not expose an engineering readiness enum as user-facing status');

// branch c: before assembly, step 4 does not exist at all.
const step3 = await renderSetup({ ...assembled, account_assembly: { status: 'NOT_ASSEMBLED', assembly: null } });
assert.ok(!/步骤 4 \/ 4/.test(step3),
  'step 4 must not appear before the chain reaches it');

// ---------------------------------------------------------------------------
// Provider and strategy identities come from the saved server-side settings.
// --------------------------------------------------------------------------
const setupPrelude = await renderSetup({
  ...state,
  model_settings: { enabled: false },
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: state.account_setup.account },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
});

assert.ok(!setupPrelude.includes('config-model-provider-id'),
  'the browser leaves executable provider identity to the saved server-side connection');
assert.match(setupPrelude, /href="\/settings\.html#model-config-title">配置默认研究服务/,
  'the daily first form must direct an unconfigured model to model service settings');
assert.match(setupPrelude, /data-daily-action="derive"/,
  'the unconfigured first form offers the approved daily derivation action');
assert.match(setupPrelude, /新建日线配置默认每个交易日 16:00 研究一次/,
  'new cash Paper setup defaults to the approved once-a-trading-day 16:00 research schedule');
assert.doesNotMatch(setupPrelude, /config-research-interval|config-observation-interval|config-clock-binding-id/,
  'the daily packet carries no minute-mode cadence or clock choices');
assert.match(setupPrelude, /连通性和模拟成交资格以实际核验为准/,
  'source and model qualification stay server-owned without a client-side probe claim');
assert.match(setupPrelude, /id="config-symbol-scope" value=""/,
  'a new account does not silently choose a research universe');
assert.match(setupPrelude, /需要启用研究与模拟时，再明确设置证券代码或 ALL_MARKET/,
  'full-market scope must be explicitly chosen before setup can activate it');
assert.ok(!setupPrelude.includes('config-symbols'),
  'the browser cannot hand-edit the server-issued catalog membership');
assert.ok(!setupPrelude.includes('config-strategy-version'),
  'strategy identity is derived by the server');
for (const internalField of ['config-schedule-id', 'config-schedule-version', 'config-calendar-id', 'config-trading-days']) {
  assert.ok(!setupPrelude.includes(`id="${internalField}"`),
    `${internalField} is derived by the backend and should not be an operator input`);
}
assert.ok(setupPrelude.includes('id="config-data-binding-id"'),
  'the free daily source is the one explicit binding choice on the daily first form');
for (const requiredSetting of ['config-model-name', 'config-risk-cash-fraction', 'config-risk-position-lots']) {
  assert.ok(setupPrelude.includes(`id="${requiredSetting}"`),
    `${requiredSetting} is part of the short setup path`);
}
const firstRunSetup = await renderSetup({
  ...state,
  account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
});
assert.match(firstRunSetup, /id="t-initial-cash"/,
  'the initial account card accepts an explicit virtual capital amount');
assert.doesNotMatch(setupPrelude, /模型预算|config-budget-|授权调用次数|单次调用限制/,
  'setup removes user-facing model budget controls and summaries');
assert.match(setupPrelude, /本页不计算价格、资金或风控，也不发放模型或数据授权/,
  'the daily first form keeps price, cash and risk computation and grant authority server-owned');
assert.doesNotMatch(setupPrelude, /api_key="|id="model-api-key"/,
  'the concise setup must never render or submit a protected key field');

// A profile whose settings name the protocol must still preselect the value
// the account actually needs bound.  Otherwise the default the user sees is
// the one that fails.
const protocolProfile = await renderSetup({
  ...state,
  model_settings: { provider_type: 'openai-compatible', quick_model: 'mimo-v2.5', api_key_set: true },
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: state.account_setup.account },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
});
assert.ok(!protocolProfile.includes('config-model-provider-id'),
  'the browser does not translate the stored protocol into an account provider id');
assert.match(protocolProfile, /mimo-v2\.5/, 'the saved model choice must remain visible');

// Credit ledgers store mutable cash, liabilities and short inventory under a
// separate reducer state. Their outer genesis envelope is not a spot ledger.
// A credit ledger must never fall through to the spot view or offer actions.
const creditState = {
  ...state,
  runtime: {
    ...state.runtime,
    ledger_capability: true, // stale/over-broad capability must not open spot UI
    ledger: {
      account_type: 'PAPER_CREDIT', account_id: 'credit-test', cash: '100000.00',
      available_cash: null, realized_pnl: '0.00', version: 3, lots: [], orders: {},
      credit_short_state: {
        cash: '100994.49', restricted_proceeds: '1000.00', liabilities: { 'CN.SH.600000': '1000.00' },
        inventory: { 'CN.SH.600000': { short_quantity: 100 } },
      },
    },
  },
};
assert.equal(isCreditAccount(creditState.runtime.ledger), true);
assert.equal(canControlRuntime(creditState), false,
  'a broad runtime ledger capability cannot enable spot controls for a credit ledger');
assert.equal(canSubmitResearch(creditState), false,
  'unconnected credit accounts must not start the spot research-to-order path');
const initializedCredit = {
  ...creditState,
  stage: 'ACCOUNT_SETUP_NOT_READY',
  runtime: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: { account_type: 'PAPER_CREDIT', account_id: 'credit-test' } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
assert.equal(canConfigureAccount(initializedCredit), false,
  'a credit account must not enter the spot configuration flow');
assert.equal(canAssembleAccount({ ...initializedCredit, account_configuration: { status: 'CONFIGURED' } }), false,
  'a credit account must not enter the spot assembly flow');
const creditBootstrapState = normalizeState({
  ...initializedCredit,
  application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: null,
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [], validation: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: {
    account_type: 'PAPER_CREDIT', account_id: 'credit-test', initial_cash: '100000.00', version: 2,
    read_enabled: true, hard_lock: false, timing_pending: [],
    credit_short_state: { new_risk_enabled: true, paused: false },
  } },
  credit_controls: {
    schema: 'AQN-CREDIT-RISK-CONTROLS/1', account_id: 'credit-test', ledger_version: 2,
    status: 'ACTIVE', new_risk_enabled: true, paused: false, can_pause: true, can_stop: true,
    resume_available: false, trading_connected: false, execution_authority: false, reason: 'NONE',
  },
  account_configuration: { status: 'NOT_CONNECTED', reason: 'CREDIT_CONFIGURATION_NOT_CONNECTED', configuration: null },
  account_assembly: { status: 'NOT_CONNECTED', reason: 'CREDIT_ASSEMBLY_NOT_CONNECTED' },
});
const creditSetup = (await import(new URL('views/setup.js', root))).renderSetup(creditBootstrapState);
assert.match(creditSetup, /信用账户配置未接入/);
assert.match(creditSetup, /信用运行组件未接入/);
assert.doesNotMatch(creditSetup, /id="config-symbols"|data-act="assemble"/,
  'credit bootstrap must not present ineffective spot configuration or assembly forms');
assert.doesNotMatch(creditSetup, /id="config-clock-binding-id"/,
  'credit configuration has no cash Paper clock source selector');
assert.match(stageBadge('ACCOUNT_SETUP_NOT_READY', creditBootstrapState), /信用交易未接入/,
  'the shell status must distinguish an unsupported credit account from an uninitialized account');
const creditHome = await renderHome(creditState);
assert.match(creditHome, /信用账本待核验/);
assert.match(creditHome, /信用只读视图尚未返回/);
assert.doesNotMatch(creditHome, /100,000\.00|当前空仓|暂无订单|t-order-instrument|data-act="(submit-order|close-batch|close-position)"/,
  'without a validated credit read model, the page must not render outer cash or spot actions');
const creditLedger = await renderLedger(creditState);
assert.match(creditLedger, /信用账本待核验/);
assert.doesNotMatch(creditLedger, /100,000\.00|当前空仓|没有订单记录|t-order-instrument/);
const creditPortfolioState = {
  ...creditState,
  portfolio: {
    schema: 'AQN-INDICATIVE-PORTFOLIO/1', status: 'INDICATIVE',
    ledger_version: 3, display_only: true, execution_authority: false,
    net_asset_estimate: '100119.72', market_value_estimate: '900.00',
    unrealized_pnl_estimate: '119.72', missing_instruments: [],
    credit: {
      scope: 'SHORT_KERNEL_ONLY', reducer_status: 'CONNECTED_READ_ONLY',
      cash_balance: '100999.99', free_cash: '98999.99',
      restricted_proceeds: '1000.00', margin_locked: '1000.00',
      open_short_debt_count: 1, open_short_liability_estimate: '900.00',
      unposted_interest_estimate: '0.28', realized_pnl_estimate: '0.00',
      unrealized_pnl_estimate: '119.72', total_pnl_estimate: '119.72',
      valuation_note: '只读参考估值；利息尚未入账。',
      debts: [{ debt_id: 'DEBT:short-1', instrument_id: 'CN.SH.600000',
        quantity: 100, open_price: '10.00', mark: { price: '9.00' },
        liability_estimate: '900.00', unposted_interest_estimate: '0.28',
        maturity_date: '2027-03-22' }],
      orders: [{ order_id: 'short-1', business_type: 'SHORT_SELL', status: 'FILLED',
        instrument_id: 'CN.SH.600000', quantity: 100, accepted_at: '2026-09-23T10:05:00+08:00' }],
      inventory: [{ instrument_id: 'CN.SH.600000', total: 100, available: 0,
        reserved: 0, outstanding: 100 }],
    },
  },
};
const creditReadHome = await renderHome(creditPortfolioState);
assert.match(creditReadHome, /账面现金/);
assert.match(creditReadHome, /未入账利息估算/);
assert.match(creditReadHome, /未结债务/);
assert.match(creditReadHome, /信用下单、自动研究和模拟运行仍保持关闭/);
assert.doesNotMatch(creditReadHome, /data-act="(submit-order|close-batch|close-position)"/,
  'read-only credit account details must not enable trading');
const creditControlsHome = await renderHome(creditBootstrapState);
assert.match(creditControlsHome, /信用交易未接通/);
assert.match(creditControlsHome, /data-act="credit-pause"(?! disabled)/,
  'an active, version-matched credit reducer may expose only the pause-new-risk action');
assert.match(creditControlsHome, /data-act="credit-stop"(?! disabled)/,
  'an active, version-matched credit reducer may expose only the stop-new-risk action');
assert.match(creditControlsHome, /不会撤单、平仓或偿还债务/);
const staleCreditControlsHome = await renderHome({
  ...creditBootstrapState,
  credit_controls: { ...creditBootstrapState.credit_controls, account_id: 'other-account' },
});
assert.match(staleCreditControlsHome, /data-act="credit-pause" disabled/,
  'controls bound to another account must stay disabled');
assert.match(staleCreditControlsHome, /data-act="credit-stop" disabled/,
  'a stale or mismatched control DTO must not enable stop');
const creditReadLedger = await renderLedger(creditPortfolioState);
assert.match(creditReadLedger, /开空/);
assert.match(creditReadLedger, /已配置的模拟券源/);
assert.match(creditReadLedger, /信用交易功能保持关闭|信用订单/);
assert.doesNotMatch(creditReadLedger, /t-order-instrument|data-act="cancel-order"/,
  'credit history rows must not reuse spot order controls');
const creditTeam = await renderTeam(creditState);
assert.match(creditTeam, /data-act="submit-research" disabled/,
  'read-only credit support must not start a spot research operation');

console.log('terminal views: 5 rendered, contract assertions passed');
