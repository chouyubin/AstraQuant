import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { runInNewContext } from 'node:vm';
import test from 'node:test';

// Minimal DOM globals for importing browser ES modules in Node test runner
globalThis.window ??= { location: { href: 'http://127.0.0.1/app/?mode=paper', search: '?mode=paper', hash: '#/home' }, addEventListener: () => {} };
const homeChangeListeners = [];

globalThis.document ??= {
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [],
  addEventListener: (event, handler) => { if (event === 'change') homeChangeListeners.push(handler); },
};
globalThis.crypto ??= webcrypto;

const sandboxUi = await import('../src/aq_next/static/js/views/local-sandbox.js');
const { captureDraft, restoreDraft, shouldDeferBackgroundRender } = await import('../src/aq_next/static/js/terminal/draft.js');
const { renderLedger } = await import('../src/aq_next/static/js/views/ledger.js');
const { renderSetup } = await import('../src/aq_next/static/js/views/setup.js');
const { esc } = await import('../src/aq_next/static/js/terminal/format.js');
const { homeThreadAdapter, readWeixinThreadUpdates } = await import('../src/aq_next/static/js/terminal/home-threads.js');
const { testModelSettings } = await import('../src/aq_next/static/js/api.js');
const {
  homeConversationActions, paperHomeChartSymbols, renderHome, renderHomeConversationPanel,
  renderHomeSendBarThinkingPicker, renderHomePersonalModelOptions,
  __resetHomeRuntimeForTest,
} = await import('../src/aq_next/static/js/views/home.js');
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');

test('team stream follows a submitted order through its later fill', () => {
  const run = {run_id: 'r-1', proposal_status: 'AUTO_SUBMITTED', symbol: '002023.SZ',
    created_at: '2026-12-07T10:00:00+08:00',
    execution_receipt: {order_id: 'order-1', status: 'PENDING', pending_reason: 'QUOTE_UNAVAILABLE'}};
  const html = sandboxUi.renderSandboxMultiAgentStream({local_sandbox: {
    multi_agent: {recent_runs: [run]}, orders: [{order_id: 'order-1', state: 'FILLED', fill_price: '7.75'}],
  }});
  assert.match(html, /自动模拟 · 已成交/);
  assert.doesNotMatch(html, /等待合格盘中行情/);
});
test('watchlist quote renders signed changes with two decimals', () => {
  const capsule = (quote) => sandboxUi.renderSandboxWatchlistCapsule('002023.SZ', { quote });
  assert.match(capsule({ last: '8.04', change_pct: '-2.631578947368421052631578947' }), />-2\.63%<\/span>/);
  assert.match(capsule({ last: '8.04', change_pct: '2.626' }), />\+2\.63%<\/span>/);
  assert.match(capsule({ last: '8.04', change_pct: 0 }), />\+0\.00%<\/span>/);
  assert.match(capsule(null), /title="暂无报价">—/);
  assert.doesNotMatch(capsule({ last: '8.04', change_pct: null }), /%/);
});

const sampleActiveSandbox = {
  schema: 'AQN-LOCAL-SANDBOX-PAPER/1',
  account_id: 'acct-1',
  enabled: true,
  active: true,
  status: 'ACTIVE',
  sandbox_only: true,
  broker_enabled: false,
  live_enabled: false,
  clock_basis: 'LOCAL_SANDBOX_SYSTEM_CLOCK',
  t_plus_one: true,
  sandbox_day: '2026-12-04',
  day_offset: 0,
  version: 3,
  initial_cash: '100000.00',
  available_cash: '91954.92',
  reserved_cash: '0.00',
  market_value: '8040.00',
  total_equity: '99994.92',
  realized_pnl: '0.00',
  unrealized_pnl: '-5.08',
  cumulative_pnl: '-5.08',
  total_fees: '5.08',
  position_count: 1,
  pending_order_count: 1,
  positions: [
    {
      symbol: '002023.SZ',
      quantity: 1000,
      available_quantity: 0,
      reserved_quantity: 0,
      t1_locked_quantity: 1000,
      avg_cost: '8.05',
      last_price: '8.04',
      market_value: '8040.00',
      unrealized_pnl: '-5.08',
      unrealized_pnl_pct: '-0.06',
    },
  ],
  orders: [
    {
      order_id: 'SBX-O-1',
      symbol: '002023.SZ',
      side: 'BUY',
      quantity: 1000,
      limit_price: '8.05',
      fill_price: '8.04',
      fees: { total: '5.08' },
      state: 'FILLED',
      filled_at: '2026-12-04T10:30:00+08:00',
    },
    {
      order_id: 'SBX-O-2',
      symbol: '002023.SZ',
      side: 'BUY',
      quantity: 500,
      limit_price: '7.50',
      fill_price: null,
      fees: null,
      state: 'PENDING',
      created_at: '2026-12-04T10:31:00+08:00',
    },
  ],
  fills: [],
  events: [],
  last_research: {
    status: 'COMPLETED',
    symbol: '002023.SZ',
    model: 'mimo-v2.6-flash',
    remote: true,
    generated_at: '2026-12-04T10:32:00+08:00',
    content: '观察结论：<script>alert(1)</script>仅参考',
  },
};

test('control banner switches cleanly between disabled entry and active sandbox controls', () => {
  const disabledHtml = sandboxUi.renderLocalSandboxControlBanner({
    local_sandbox: { enabled: false, active: false, status: 'DISABLED' },
  });
  assert.match(disabledHtml, /进入手动模拟/);
  assert.match(disabledHtml, /data-act="sandbox-enable-manual"/);
  assert.doesNotMatch(disabledHtml, /data-act="sandbox-enable"/);

  const activeHtml = sandboxUi.renderLocalSandboxControlBanner({ local_sandbox: sampleActiveSandbox });
  assert.match(activeHtml, /运行中 · 本地沙盒模拟/);
  assert.match(activeHtml, /data-act="sandbox-pause"/);
  assert.match(activeHtml, /data-act="sandbox-advance-day"/);
  assert.match(activeHtml, /data-act="sandbox-reset"/);
  assert.match(activeHtml, /data-act="sandbox-disable"/);
});

test('KPI metrics and trading panel render T+1 lock, pending cancel, and quote sync controls', () => {
  const kpiHtml = sandboxUi.renderLocalSandboxKpiMetrics(sampleActiveSandbox);
  assert.match(kpiHtml, /aria-label="账户总览"/);
  assert.match(kpiHtml, /沙盒总权益/);
  assert.match(kpiHtml, /持仓浮动盈亏/);
  assert.match(kpiHtml, /持仓市值/);
  assert.match(sandboxUi.renderLocalSandboxKpiMetrics({ enabled: true }), /持仓浮动盈亏<\/span><strong class="">—/);
  assert.match(kpiHtml, /99,994\.92/);
  assert.match(kpiHtml, /91,954\.92/);

  const panelHtml = sandboxUi.renderLocalSandboxTradingPanel(
    { local_sandbox: sampleActiveSandbox },
    { symbol: '002023.SZ', referencePrice: '8.04', quoteSource: 'AKSHARE_FREE_QUOTE', compact: true },
  );
  assert.match(panelHtml, /data-home-local-sandbox-panel/);
  assert.match(panelHtml, /value="002023\.SZ"/);
  assert.match(panelHtml, /当前参考 ¥8\.04/);
  assert.match(panelHtml, /T\+1锁 1,000/);
  assert.match(panelHtml, /data-act="sandbox-close-position"[^>]*disabled/);
  assert.match(panelHtml, /data-act="sandbox-cancel-order" data-sandbox-order="SBX-O-2"/);
  assert.match(panelHtml, /data-act="sandbox-sync-quote"/);
  assert.doesNotMatch(panelHtml, /data-sandbox-history-controls/);

  const fullPanelHtml = sandboxUi.renderLocalSandboxTradingPanel(
    { local_sandbox: sampleActiveSandbox }, { compact: false },
  );
  assert.match(fullPanelHtml, /data-sandbox-history-controls data-kind="orders"/);
  assert.match(fullPanelHtml, /data-sandbox-history-controls data-kind="fills"/);
  assert.match(fullPanelHtml, /data-act="sandbox-history-filter"/);
  assert.match(fullPanelHtml, /data-sandbox-history-side/);
  assert.match(fullPanelHtml, /载入完整成交历史/);
});

test('ledger displays the reservation date, quote wait, partial fill, and expiry', () => {
  const pending = sampleActiveSandbox.orders[1];
  const book = { ...sampleActiveSandbox, orders: [
    { ...pending, pending_reason: 'MARKET_CLOSED', target_trade_date: '2026-12-07' },
    { ...pending, order_id: 'SBX-O-3', pending_reason: 'QUOTE_UNAVAILABLE', target_trade_date: '2026-12-04',
      filled_quantity: 100, remaining_quantity: 400 },
    { ...pending, order_id: 'SBX-O-4', state: 'EXPIRED', target_trade_date: '2026-12-04' },
  ] };
  const html = sandboxUi.renderLocalSandboxTradingPanel({ local_sandbox: book }, { compact: false });
  assert.match(html, /休市预约已受理 · 目标交易日 2026-12-07/);
  assert.match(html, /已成交 100 股，余 400 股 · 等待合格盘中行情 · 目标交易日 2026-12-04/);
  assert.match(html, /委托已到期 · 目标交易日 2026-12-04/);
  assert.match(html, /data-sandbox-order="SBX-O-2"/);
  assert.doesNotMatch(html, /data-sandbox-order="SBX-O-4"/);
});

test('recovery-required sandbox displays its ledger error and withholds balances and actions', () => {
  const sandbox = { status: 'RECOVERY_REQUIRED', error: 'SANDBOX_LEDGER_RECOVERY_REQUIRED', message: '本地沙盒账本无法读取。' };
  const state = { local_sandbox: sandbox };
  for (const html of [sandboxUi.renderLocalSandboxControlBanner(state), sandboxUi.renderLocalSandboxKpiMetrics(sandbox),
    sandboxUi.renderLocalSandboxTradingPanel(state, { compact: false })]) {
    assert.match(html, /role="alert">本地沙盒账本无法读取/);
    assert.doesNotMatch(html, /¥0\.00|data-act="sandbox-(?:enable|reset|submit-order)/);
  }
  assert.match(sandboxUi.renderSandboxStatusControl(sandbox), /沙盒账本需恢复/);
});

test('full ledger history filter loads a shared server page and refreshes the table', async () => {
  const priorFetch = globalThis.fetch;
  const calls = [];
  const historyPage = {
    kind: 'orders', items: [{ ...sampleActiveSandbox.orders[0], order_id: 'SBX-O-HISTORY-PAGE', symbol: '603992.SH' }],
    total_count: 121, limit: 30, has_older: true, has_newer: false,
    older_cursor: 'shared-older-cursor', newer_cursor: null,
    filters: { symbol: '601899.SH', side: 'BUY' }, account_id: sampleActiveSandbox.account_id,
    read_only: true,
  };
  const olderPage = {
    ...historyPage, items: [{ ...sampleActiveSandbox.orders[1], order_id: 'SBX-O-HISTORY-OLDER', symbol: '000001.SZ' }],
    has_older: false, has_newer: true, older_cursor: null, newer_cursor: 'shared-newer-cursor',
  };
  globalThis.fetch = async (path, options = {}) => {
    calls.push([path, options]);
    const request = path === '/api/workbench/local_sandbox_history' && options.body
      ? JSON.parse(options.body) : {};
    return {
      ok: true,
      json: async () => path === '/api/workbench/local_sandbox_history'
        ? request.cursor === 'shared-older-cursor' ? olderPage : historyPage
        : sandboxUiState(sampleActiveSandbox),
    };
  };
  try {
    const controls = {
      dataset: { kind: 'orders' },
      querySelector: (selector) => selector === '[data-sandbox-history-symbol]'
        ? { value: '601899.SH' } : { value: 'BUY' },
    };
    const trigger = {
      dataset: { direction: 'latest' }, disabled: false,
      closest: (selector) => selector === '[data-sandbox-history-controls]' ? controls : null,
    };
    const firstPage = await sandboxUi.localSandboxActions['sandbox-history-filter'](null, trigger);
    assert.equal(firstPage.items[0].symbol, '603992.SH');
    const request = calls.find(([path]) => path === '/api/workbench/local_sandbox_history');
    assert.ok(request);
    assert.deepEqual(JSON.parse(request[1].body), {
      kind: 'orders', limit: 30, symbol: '601899.SH', side: 'BUY',
    });
    const olderTrigger = {
      dataset: { direction: 'older', kind: 'orders' }, disabled: false,
      closest: (selector) => selector === '[data-sandbox-history-controls]' ? controls : null,
    };
    const secondPage = await sandboxUi.localSandboxActions['sandbox-history-page'](null, olderTrigger);
    assert.equal(secondPage.items[0].symbol, '000001.SZ');
    assert.equal(JSON.parse(calls.filter(([path]) => path === '/api/workbench/local_sandbox_history')[1][1].body).cursor,
      'shared-older-cursor');
    const newerTrigger = {
      dataset: { direction: 'newer', kind: 'orders' }, disabled: false,
      closest: (selector) => selector === '[data-sandbox-history-controls]' ? controls : null,
    };
    const returnedPage = await sandboxUi.localSandboxActions['sandbox-history-page'](null, newerTrigger);
    assert.equal(returnedPage.items[0].symbol, '603992.SH');
    const historyRequests = calls.filter(([path]) => path === '/api/workbench/local_sandbox_history');
    assert.equal(JSON.parse(historyRequests[2][1].body).cursor, 'shared-newer-cursor');
  } finally {
    globalThis.fetch = priorFetch;
  }
});

test('sandbox research addon escapes model output and preserves non-execution boundary badge', () => {
  const html = sandboxUi.renderLocalSandboxResearchAddon({ local_sandbox: sampleActiveSandbox });
  assert.match(html, /data-act="sandbox-research"/);
  assert.match(html, /本地沙盒研究 · 仅供参考 · 无自动下单权限/);
  assert.match(html, /mimo-v2\.6-flash（云端）/);
  assert.match(html, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/);
  assert.doesNotMatch(html, /<script>alert\(1\)<\/script>/);
});

test('parseSandboxChatOrderIntent extracts Chinese buy/sell/close intents without hijacking pure strategy questions', () => {
  const buy = sandboxUi.parseSandboxChatOrderIntent(
    '买入002023.SZ100股并根据现有行情制定策略',
    { defaultSymbol: '002023.SZ', defaultPrice: '8.04' },
  );
  assert.deepEqual(buy, {
    side: 'BUY',
    symbol: '002023.SZ',
    quantity: 100,
    closeAll: false,
    limitPrice: '8.04',
    explicitPrice: false,
  });

  const sellLots = sandboxUi.parseSandboxChatOrderIntent(
    '卖 600519 2手 限价 1500.50 并解释风险',
    { defaultSymbol: '002023.SZ', defaultPrice: '8.04' },
  );
  assert.deepEqual(sellLots, {
    side: 'SELL',
    symbol: '600519.SH',
    quantity: 200,
    closeAll: false,
    limitPrice: '1500.50',
    explicitPrice: true,
  });

  const closeAll = sandboxUi.parseSandboxChatOrderIntent(
    '清仓 002023.SZ',
    { defaultSymbol: '002023.SZ', defaultPrice: '8.04' },
  );
  assert.equal(closeAll.side, 'SELL');
  assert.equal(closeAll.symbol, '002023.SZ');
  assert.equal(closeAll.closeAll, true);

  assert.equal(
    sandboxUi.parseSandboxChatOrderIntent('帮我分析 002023.SZ 当前均线走势与止损位', { defaultSymbol: '002023.SZ', defaultPrice: '8.04' }),
    null,
  );
});

test('reopened pending order uses authoritative amended terms and hides implicit Weixin commands', () => {
  sandboxUi.resetLocalSandboxUiState();
  const threadMessages = [
    { sender_type: 'USER', request_id: 'open', content: '购买海特高新' },
    { sender_type: 'AGENT', request_id: 'open:assistant', evidence: { sandbox_chat_result: {
      kind: 'ACTION_CONFIRM', action: 'order', command_key: 'ticket', summary: '核对委托<input>',
      order: { symbol: '002023.SZ', side: 'BUY', quantity: 100, limit_price: '8.50' },
    } } },
    { sender_type: 'USER', request_id: 'wx', content: '确认 482916', evidence: { implicit_confirmation: true } },
    { sender_type: 'AGENT', request_id: 'wx:assistant', evidence: { weixin_reply: '第一笔已撤单' } },
  ];
  const html = sandboxUi.renderSandboxMultiAgentStream({}, { threadId: 'example', threadMessages,
    pendingConfirmations: [{ card_key: 'ticket', status: 'draft', quantity: 200, limit_price: '7.60' }] });
  assert.match(html, /data-dispatch-order-quantity value="200"/);
  assert.match(html, /data-dispatch-order-price value="7\.60"/);
  assert.match(html, /核对委托&lt;input&gt;/);
  assert.match(html, /第一笔已撤单/);
  assert.doesNotMatch(html, /482916/);
  sandboxUi.resetLocalSandboxUiState();
});

test('shouldDeferBackgroundRender locks background DOM replacement during IME, typing, draft, or open menus', () => {
  const makeRoot = ({ active = null, draftText = '', openSelectorHit = false } = {}) => ({
    contains: (node) => node === active,
    querySelector: (sel) => {
      if (sel === '#home-chat-message') return { value: draftText };
      if (sel.includes('[data-chat-settings][open]')) return openSelectorHit ? {} : null;
      return null;
    },
  });

  const idleRoot = makeRoot();
  assert.equal(shouldDeferBackgroundRender(idleRoot, { imeComposing: false, documentRoot: { activeElement: null } }), false);
  assert.equal(shouldDeferBackgroundRender(idleRoot, { imeComposing: true, documentRoot: { activeElement: null } }), true);

  const textarea = { tagName: 'TEXTAREA', disabled: false, readOnly: false };
  assert.equal(
    shouldDeferBackgroundRender(makeRoot({ active: textarea }), { imeComposing: false, documentRoot: { activeElement: textarea } }),
    true,
  );
  assert.equal(
    shouldDeferBackgroundRender(makeRoot({ draftText: '买入002023.SZ100股' }), { imeComposing: false, documentRoot: { activeElement: null } }),
    true,
  );
  assert.equal(
    shouldDeferBackgroundRender(makeRoot({ openSelectorHit: true }), { imeComposing: false, documentRoot: { activeElement: null } }),
    true,
  );
});

test('multi-agent mode bar and stream render 5-role meeting cards, counter-risk highlight, and pending proposal with XSS escaping', () => {
  const maState = {
    local_sandbox: {
      ...sampleActiveSandbox,
      multi_agent: {
        strategy_style: 'BALANCED_SWING',
        custom_guidance: '严守止损',
        autopilot: {
          enabled: true,
          execution_mode: 'SEMI_AUTO',
          poll_interval_minutes: 15,
          trading_hours_only: true,
          in_trading_session: false,
          drawdown_circuit_pct: 6,
          circuit_tripped_at: '2026-12-04T14:20:00+08:00',
          circuit_reason: '当日回撤 6.50% ≥ 熔断线 6.00%，已自动降级为半自动确认。',
          last_cycle_summary: '巡检 1 只标的',
        },
        pending_proposals: [
          {
            proposal_id: 'SBX-PROP-1',
            symbol: '002023.SZ',
            side: 'BUY',
            quantity: 200,
            limit_price: '8.05',
            stop_loss_price: '7.65',
            take_profit_price: '9.00',
            confidence: 0.82,
            trigger: 'USER_CHAT',
            rationale: '试探建仓<script>alert(2)</script>',
            status: 'PENDING',
            risk_check: { approved: true, notes: ['硬风控全部通过'] },
          },
        ],
        recent_runs: [
          {
            run_id: 'SBX-TEAM-1',
            created_at: '2026-12-04T18:10:00+08:00',
            trigger: 'USER_CHAT',
            symbol: '002023.SZ',
            user_message: '买入002023.SZ100股',
            market_snapshot: { last_price: '8.04' },
            roles: [
              { role_id: 'market_analyst', label: '行情技术分析师', status: 'COMPLETED', model: 'mimo-v2.6-flash', latency_ms: 900, content: 'MA5 支撑' },
              { role_id: 'fundamental_analyst', label: '基本面研究员', status: 'COMPLETED', model: 'mimo-v2.6-flash', latency_ms: 950, content: '航空维修景气' },
              { role_id: 'news_announcement_analyst', label: '公告与舆情情报员', status: 'COMPLETED', model: 'mimo-v2.6-flash', latency_ms: 820, content: '政策中性偏暖' },
              { role_id: 'counter_reviewer', label: '反方风控质疑官', status: 'COMPLETED', model: 'mimo-v2.6-flash', latency_ms: 1100, content: '谨防次日低开<img src=x onerror=alert(1)>' },
              { role_id: 'synthesizer', label: '首席策略决策官', status: 'COMPLETED', model: 'mimo-v2.6-flash', latency_ms: 1200, content: '小仓位试探建仓' },
            ],
            decision: { action: 'BUY', suggested_price: '8.05', suggested_quantity: 200, stop_loss_price: '7.65', take_profit_price: '9.00', confidence: 0.82, narrative: '小仓位试探' },
            news: {
              status: 'OBSERVED',
              count: 1,
              items: [{ title: '航空维修合同公告<script>x</script>', date: '2026-12-03', kind: 'OFFICIAL_ANNOUNCEMENT', url: 'https://www.cninfo.com.cn/a' }],
              note: '',
            },
            risk_check: { approved: true, verdict: 'APPROVED', notes: ['硬风控全部通过'] },
            auto_executed: false,
            proposal_status: 'PENDING',
          },
        ],
        recent_single_chats: [],
      },
    },
  };

  const modeHtml = sandboxUi.renderSandboxMultiAgentModeBar(maState);
  assert.match(modeHtml, /data-mode="auto" aria-pressed="true">智能调度/);
  assert.match(modeHtml, /强制五角色联席/);
  assert.match(modeHtml, /1 笔待确认提案/);

  const streamHtml = sandboxUi.renderSandboxMultiAgentStream(maState);
  assert.match(streamHtml, /data-sandbox-team-run="SBX-TEAM-1"/);
  assert.match(streamHtml, /sandbox-role-counter/);
  assert.match(streamHtml, /首席策略决策官 · 综合结论/);
  // Conclusion-first ordering: Chief synthesis MUST appear BEFORE per-role click-to-expand drawer
  assert.ok(
    streamHtml.indexOf('class="sandbox-synth-block"') < streamHtml.indexOf('data-sandbox-role-drawer'),
    'Chief conclusion block must render before per-role details drawer',
  );
  // All per-role details must be collapsed by default (no open attribute)
  assert.doesNotMatch(streamHtml, /class="sandbox-role-card[^"]*"[^>]*\bopen\b/);
  // News evidence rendered safely with XSS escaping
  assert.match(streamHtml, /data-sandbox-run-news/);
  assert.match(streamHtml, /航空维修合同公告&lt;script&gt;x&lt;\/script&gt;/);
  assert.match(streamHtml, /data-sandbox-proposal-card="SBX-PROP-1"/);
  assert.match(streamHtml, /data-act="sandbox-proposal-approve"/);
  assert.doesNotMatch(streamHtml, /<script>alert\(2\)<\/script>/);
  assert.doesNotMatch(streamHtml, /<img src=x onerror=alert\(1\)>/);

  const dockHtml = sandboxUi.renderLocalSandboxTradingPanel(maState, {
    symbol: '002023.SZ',
    referencePrice: '8.04',
    compact: true,
    availableModels: [{ service_id: 'default', model: 'mimo-v2.6-flash', remote: true, service_label: 'MiMo' }],
  });
  assert.match(dockHtml, /class="sandbox-dock-tabs"/);
  assert.match(dockHtml, /data-act="sandbox-dock-tab" data-tab="autopilot"/);
  assert.match(dockHtml, /data-sandbox-autopilot-form/);
  assert.match(dockHtml, /id="sandbox-ap-trading-hours"/);
  assert.match(dockHtml, /id="sandbox-ap-circuit-pct"/);
  assert.match(dockHtml, /id="sandbox-ap-direct-exit"/);
  assert.match(dockHtml, /value="10">每 10 秒/);
  assert.match(dockHtml, /value="900" selected>每 15 分钟/);
  assert.match(dockHtml, /id="sandbox-ap-trailing"/);
  assert.match(dockHtml, /id="sandbox-ap-slippage"/);
  assert.match(dockHtml, /id="sandbox-ap-eod-review"/);
  assert.match(dockHtml, /data-sandbox-circuit-banner/);
  assert.match(dockHtml, /data-act="sandbox-save-team-config"/);

  const bannerHtml = sandboxUi.renderLocalSandboxControlBanner(maState);
  assert.match(bannerHtml, /休市休眠/);
  assert.match(bannerHtml, /data-sandbox-circuit-pill/);
});

test('fresh profile starts in smart dispatch without a strict Paper account', () => {
  const html = renderHomeConversationPanel({
    application: { mode: 'PAPER', status: 'NOT_READY' },
    account_setup: { status: 'NOT_INITIALIZED', account: null },
    runtime: null,
    local_sandbox: sampleActiveSandbox,
  });
  assert.match(html, /专属 A 股多 Agent 交易与策略台/);
  assert.match(html, /id="home-chat-message"/);
  assert.match(html, /data-sandbox-chat-mode-bar/);
  assert.match(html, /data-mode="auto" aria-pressed="true">智能调度/);
  assert.match(html, /data-home-act="send-message">发送消息/);
  assert.match(html, /data-effort-row disabled/);
  assert.doesNotMatch(html, /data-home-thinking-select/);
});

const v4Strategy = {
  symbol: '601899.SH',
  name: '紫金矿业',
  status: 'ACTIVE',
  entry_low: '17.20',
  entry_high: '18.10',
  target_position_pct: 15,
  stop_loss_price: '16.30',
  take_profit_price: '20.50',
  thesis: '缩量企稳后分批建仓',
};

const v4Sandbox = {
  ...sampleActiveSandbox,
  chart_watchlist_names: { '600519.SH': '贵州茅台' },
  multi_agent: {
    watchlist_items: [
      { symbol: '601899.SH', name: '紫金矿业', monitor_enabled: true, auto_trade_enabled: false },
      { symbol: '920002.BJ', name: '万达轴承', monitor_enabled: false, auto_trade_enabled: false },
    ],
    symbol_strategies: { '601899.SH': v4Strategy },
  },
};

function sandboxUiState(sandbox = v4Sandbox) {
  return {
    stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
    runtime: null, scheduler: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    application: { mode: 'PAPER', status: 'NOT_READY', broker_capability: false, live_capability: false },
    account_setup: { status: 'NOT_INITIALIZED', account: null, can_initialize: true },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    local_sandbox: sandbox,
  };
}

const sandboxThreadId = 'HOME-THREAD-' + 'a'.repeat(32);
const sandboxThread = { thread_id: sandboxThreadId, account_id: 'sandbox:acct-1', title: '测试沙盒会话' };

function sandboxThreadResponse(path, body) {
  if (path.endsWith('/home_thread_create')) return { status: 'CREATED', thread: sandboxThread };
  if (path.endsWith('/home_thread_open')) return { status: 'READY', thread: sandboxThread, items: [], next_cursor: null };
  if (path.endsWith('/home_thread_list')) return { status: 'READY', items: [sandboxThread] };
  return null;
}

test('personal WeChat opens its own thread and refreshes exact visible replies without dropping older pages', async () => {
  const originalFetch = globalThis.fetch;
  const id = 'HOME-THREAD-' + 'c'.repeat(32);
  const thread = { account_id: sandboxThread.account_id, thread_id: id, title: '个人微信', source: 'personal_weixin' };
  const row = (message_id, request_id, sender_type, content, evidence = {}) => ({
    message_id, request_id, sender_type, content, session_id: id,
    created_at: '2026-12-05T12:00:00Z',
    evidence: { ...evidence, home_conversation: { account_id: thread.account_id } },
  });
  const existing = [
    row('1', 'existing', 'USER', '已有的微信消息'),
    row('2', 'existing:assistant', 'AGENT', '占位摘要', { sandbox_chat_result: { kind: 'STATUS', summary: '占位摘要' } }),
  ];
  const finalized = { ...existing[1], evidence: { ...existing[1].evidence, weixin_reply: '实际回复与确认编号 A123' } };
  const visible = [
    row('3', 'new', 'USER', '刚到的微信消息'),
    row('4', 'new:assistant', 'AGENT', '实际回复', { weixin_reply: '你收到的第二条回复\n下一行' }),
  ];
  const internal = [
    row('5', 'internal', 'USER', '内部的续单命令'),
    row('6', 'internal:assistant', 'AGENT', '内部的续单摘要', {
      weixin_internal: true, sandbox_chat_result: { kind: 'STATUS', summary: '内部的续单摘要' },
    }),
  ];
  let refreshStage = 0;
  const calls = [];
  globalThis.fetch = async (path, options) => {
    const body = JSON.parse(options.body);
    calls.push([path, body]);
    if (path.endsWith('/home_thread_list')) return Response.json({ status: 'READY', items: [sandboxThread, thread], wechat_thread_id: id });
    assert.equal(body.thread_id, id);
    const page = (items, next_cursor) => Response.json({ status: 'READY', thread, items, next_cursor });
    if (!refreshStage) return page(existing, 'initial-history-cursor');
    if (refreshStage === 1) return page([existing[0], finalized], 'initial-history-cursor');
    if (body.cursor) {
      assert.equal(body.cursor, 'catch-up-cursor');
      return page([existing[0], finalized, ...visible], 'new-history-cursor');
    }
    return page(internal, 'catch-up-cursor');
  };
  try {
    const api = homeThreadAdapter(thread.account_id, { sandbox: true });
    const original = await api.openWeixin();
    assert.equal(original.session.id, id);
    assert.equal(original.session.weixin, true);
    refreshStage = 1;
    const annotated = await readWeixinThreadUpdates(api, original);
    assert.equal(annotated.turns[1].evidence.weixin_reply, '实际回复与确认编号 A123');
    refreshStage = 2;
    const live = await readWeixinThreadUpdates(api, annotated);
    assert.equal(live.nextCursor, 'initial-history-cursor');
    assert.deepEqual(live.turns.map(item => item.message_id), ['1', '2', '3', '4', '5', '6']);
    assert.ok(calls.some(([, body]) => body.cursor === 'catch-up-cursor'));
    assert.equal(await readWeixinThreadUpdates(api, live), null);
    const html = sandboxUi.renderSandboxMultiAgentStream(sandboxUiState(), { threadId: id, threadMessages: live.turns });
    assert.match(html, /已有的微信消息/);
    assert.match(html, /实际回复与确认编号 A123/);
    assert.match(html, /刚到的微信消息/);
    assert.match(html, /你收到的第二条回复<br>下一行/);
    assert.doesNotMatch(html, /占位摘要|内部的续单命令|内部的续单摘要/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

async function withSandboxApi(state, responseFor, run) {
  const previousFetch = globalThis.fetch;
  const writes = [];
  sandboxUi.resetLocalSandboxUiState();
  globalThis.fetch = async (path, options) => {
    if (path === '/api/workbench') return { ok: true, json: async () => state };
    const body = JSON.parse(options.body);
    writes.push({ path, body });
    return { ok: true, json: async () => {
      const result = sandboxThreadResponse(path, body) ?? await responseFor(path, body);
      return body.thread_id && path === '/api/local-sandbox/chat/dispatch'
        ? { ...result, thread_id: body.thread_id, command_key: body.command_key } : result;
    } };
  };
  try {
    assert.ok(await refresh());
    await run(writes);
  } finally {
    globalThis.fetch = previousFetch;
    sandboxUi.resetLocalSandboxUiState();
  }
}

function actionId(html, action) {
  const match = html.match(new RegExp(`data-act="${action}" data-card-id="([^"]+)"`));
  assert.ok(match, `missing action ${action}`);
  return match[1];
}

test('first visit shows the market and the explicit sandbox entry beside optional model setup', async () => {
  const state = { ...sandboxUiState({ enabled: false }), first_model_setup: { required: true } };
  await withSandboxApi(state, () => ({}), async (writes) => {
    const html = await renderHome(getState());
    assert.match(html, /desk-first-visit/);
    assert.match(html, /data-home-market-panel/);
    assert.match(html, /data-act="sandbox-enable-manual"/);
    assert.match(html, /data-first-connection/);
    assert.doesNotMatch(html, /data-sandbox-kpi/);
    assert.equal(writes.filter(row => row.path.includes('local_sandbox_enable')).length, 0);
  });
});

test('the home route exposes balances, quote dock and team composer before strict account setup', async () => {
  await withSandboxApi(sandboxUiState(sampleActiveSandbox), () => ({}), async () => {
    const html = await renderHome(getState());
    assert.match(html, /class="[^"]*research-desk"/);
    assert.match(html, /<\/details>\s*<\/div>\s*<section class="desk-overview"/);
    assert.match(html, /持仓浮动盈亏<\/span><strong class="neg">−¥5.08/);
    assert.match(html, /data-home-market-panel/);
    assert.match(html, /id="home-chat-message"/);
  });
});

test('home status banner and conversation represent all six sandbox states', () => {
  const fixtures = [
    ['disabled', { enabled: false }, {}, '沙盒未开启', 'sandbox-enable-manual'],
    ['running', {}, { enabled: false }, '沙盒运行中'],
    ['paused', { active: false }, { enabled: true }, '沙盒已暂停', 'sandbox-resume'],
    ['circuit', {}, { enabled: true, circuit_tripped_at: '2026-12-04T10:00:00+08:00' }, '已触发回撤熔断', 'sandbox-stage-circuit-reset'],
    ['sleeping', {}, { enabled: true, trading_hours_only: true, in_trading_session: false }, '休市休眠'],
    ['watching', {}, { enabled: true, trading_hours_only: true, in_trading_session: true }, '盘中盯盘'],
  ];
  for (const [key, patch, autopilot, label, action] of fixtures) {
    const state = sandboxUiState({ ...v4Sandbox, ...patch, multi_agent: { autopilot } });
    const banner = sandboxUi.renderLocalSandboxControlBanner(state);
    const chat = renderHomeConversationPanel(state);
    assert.ok(banner.includes(`data-sandbox-workbench-state="${key}"`));
    assert.ok(chat.includes(`data-sandbox-workbench-state="${key}"`));
    assert.ok(chat.includes(label));
    if (action) assert.ok(chat.includes(`data-act="${action}"`));
    if (key !== 'disabled') assert.match(chat, /id="home-chat-message"/);
  }
});

test('quick settings keeps account and model settings and links directly to the sandbox workbench', () => {
  for (const enabled of [false, true]) {
    const html = renderSetup(sandboxUiState({ ...v4Sandbox, enabled }), { quick: true });
    assert.match(html, /data-quick-section="model"/);
    assert.match(html, /href="\/settings\.html#model-config-title"/);
    assert.match(html, /href="\/app\/\?mode=paper#\/home" data-quick-sandbox-workbench>沙盒工作台/);
  }
});

test('circuit reset requires affirmative confirmation and sends only the configured reset operation', async () => {
  const state = sandboxUiState({
    ...v4Sandbox,
    multi_agent: { autopilot: { enabled: true, execution_mode: 'SEMI_AUTO', circuit_tripped_at: '2026-12-04T10:00:00+08:00' } },
  });
  const originalConfirm = window.confirm;
  try {
    await withSandboxApi(state, () => {
      state.local_sandbox.multi_agent.autopilot.circuit_tripped_at = null;
      return { status: 'UPDATED' };
    }, async (writes) => {
      const reset = sandboxUi.localSandboxActions['sandbox-stage-circuit-reset'];
      window.confirm = () => false;
      await reset();
      assert.equal(writes.length, 0);
      window.confirm = (message) => /执行模式保持半自动/.test(message);
      await reset();
      assert.deepEqual(writes, [{
        path: '/api/workbench/local_sandbox_team_config', body: { autopilot: { reset_circuit: true } },
      }]);
      const chat = renderHomeConversationPanel(state);
      assert.doesNotMatch(chat, /data-act="sandbox-stage-circuit-reset"/);
    });
  } finally {
    window.confirm = originalConfirm;
  }
});

test('compound results keep individual receipts and a working follow-up for every remaining research symbol', async () => {
  const remaining = ['601899.SH', '300033.SZ', '000002.SZ', '601127.SH', '600519.SH', '300750.SZ'];
  const receipt = {
    kind: 'ACTION_RECEIPT', receipt_id: 'ACTR-COMPOUND', undoable: true, summary: '已加入统一自选',
  };
  const portfolio = {
    kind: 'PORTFOLIO',
    run: { run_id: 'PORT-COMPOUND', run_kind: 'PORTFOLIO', summary: '首批组合策略', stocks: [] },
    followups: [{ action: 'draft_strategies', label: '继续为剩余 6 只股票制定策略', symbols: remaining }],
  };
  const state = sandboxUiState({ ...v4Sandbox, multi_agent: { ...v4Sandbox.multi_agent, recent_runs: [portfolio.run] } });
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/local-sandbox/actions/undo') return { status: 'UNDONE' };
    if (body.symbols) return { kind: 'TEAM', run: { run_id: 'NEXT-BATCH', symbol: remaining[0], decision: {} } };
    return { ...portfolio, sub_results: [receipt, portfolio] };
  }, async (writes) => {
    await sandboxUi.executeSandboxUnifiedChat({ message: '添加自选并建策' });
    let html = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(html, /data-sandbox-receipt="ACTR-COMPOUND"/);
    assert.equal((html.match(/data-sandbox-portfolio-run="PORT-COMPOUND"/g) || []).length, 1);
    assert.match(html, /继续为剩余 6 只股票制定策略/);
    const cardId = actionId(html, 'sandbox-receipt-build');
    await sandboxUi.localSandboxActions['sandbox-receipt-build'](null, { dataset: { cardId } });
    assert.deepEqual(writes[1].body.symbols, remaining);
    assert.equal(writes[1].body.route_mode, 'team');
    html = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(html, /NEXT-BATCH/);
    assert.doesNotMatch(html, /继续为剩余 6 只股票制定策略/);
    await sandboxUi.localSandboxActions['sandbox-receipt-undo'](null, { dataset: { cardId: actionId(html, 'sandbox-receipt-undo') } });
    assert.deepEqual(writes[2], { path: '/api/local-sandbox/actions/undo', body: { receipt_id: 'ACTR-COMPOUND' } });
    assert.match(sandboxUi.renderSandboxMultiAgentStream(state), /已撤销/);
  });
});

test('candidate confirmation replays original intent and a confirmed order resumes pending clauses', async () => {
  const continuation = ['查询可用现金'];
  const candidate = {
    kind: 'CANDIDATE_CONFIRM', selection_mode: 'single',
    candidates: [{ symbol: '000002.SZ', name: '万科A' }, { symbol: '000001.SZ', name: '平安银行' }],
    confirmation: { message: '买入目标股票100股', route_mode: 'auto', continuation },
  };
  const order = {
    kind: 'ACTION_CONFIRM', action: 'order', order: { symbol: '000002.SZ', side: 'BUY', quantity: null, limit_price: '8.20' },
    summary: '已添加万科A并开启盯盘。请填写委托股数后确认。',
    resume: { message: continuation[0], route_mode: 'auto' },
  };
  const state = sandboxUiState();
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/workbench/local_sandbox_submit_order') return { status: 'FILLED', order: { order_id: 'SBX-UI' } };
    if (body.selected_symbols) return order;
    if (body.message === continuation[0]) return { kind: 'STATUS', summary: '可用现金 50000 元' };
    return candidate;
  }, async (writes) => {
    await sandboxUi.executeSandboxUnifiedChat({ message: candidate.confirmation.message });
    let html = sandboxUi.renderSandboxMultiAgentStream(state);
    const host = { querySelectorAll: () => [{ value: '000002.SZ' }] };
    await sandboxUi.localSandboxActions['sandbox-candidate-confirm'](null, {
      dataset: { cardId: actionId(html, 'sandbox-candidate-confirm') }, closest: () => host,
    });
    assert.deepEqual(writes[1].body, { ...candidate.confirmation, selected_symbols: ['000002.SZ'] });
    assert.equal(writes.length, 2);
    html = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(html, /已添加万科A并开启盯盘。请填写委托股数后确认。/);
    assert.match(html, /data-dispatch-order-quantity value=""/);
    let quantity = '';
    const trigger = {
      dataset: { cardId: actionId(html, 'sandbox-action-confirm') },
      closest: () => ({ querySelector: selector => ({ value: selector.endsWith('quantity]') ? quantity : '8.20' }) }),
    };
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, trigger);
    assert.equal(writes.length, 2);
    assert.match(sandboxUi.renderSandboxMultiAgentStream(state), /请填写正整数股数和有效限价/);
    quantity = '100';
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, trigger);
    assert.equal(writes[2].path, '/api/workbench/local_sandbox_submit_order');
    assert.equal(writes[2].body.symbol, '000002.SZ');
    assert.equal(writes[2].body.quantity, 100);
    assert.ok(writes[2].body.command_key);
    assert.deepEqual(writes[3].body, order.resume);
    html = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(html, /已模拟成交 · SBX-UI/);
    assert.match(html, /可用现金 50000 元/);
  });
});

test('pending confirmation advances independent stock cards but keeps linked actions waiting', async () => {
  const receipt = { status: 'PENDING', order: { order_id: 'SBX-RESERVED', state: 'PENDING',
    pending_reason: 'MARKET_CLOSED', target_trade_date: '2026-12-07' } };
  for (const independent of [true, false]) {
    const state = sandboxUiState();
    state.local_sandbox = { ...state.local_sandbox, orders: [receipt.order] };
    const nextMessage = independent ? '准备第二只股票' : '按净到账买入';
    await withSandboxApi(state, (path, body) => {
      if (path === '/api/workbench/local_sandbox_submit_order') return receipt;
      if (body.message === nextMessage) return { kind: 'STATUS', summary: '开始下一只股票' };
      return {
        kind: 'ACTION_CONFIRM', action: 'order', summary: '请确认本笔模拟委托',
        order: { symbol: '601899.SH', side: independent ? 'BUY' : 'SELL', quantity: 100, limit_price: '10.00' },
        resume: { message: nextMessage },
        ...(independent && { per_symbol_results: [{ symbol: '601899.SH', quantity: 100, status: 'AWAITING_CONFIRMATION' }] }),
      };
    }, async writes => {
      await sandboxUi.executeSandboxUnifiedChat({ message: '模拟委托' });
      const trigger = {
        dataset: { cardId: actionId(sandboxUi.renderSandboxMultiAgentStream(state), 'sandbox-action-confirm') },
        closest: () => ({ querySelector: selector => ({ value: selector.includes('quantity') ? '100' : '10.00' }) }),
      };
      await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, trigger);
      await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, trigger);
      const stream = sandboxUi.renderSandboxMultiAgentStream(state);
      assert.match(stream, /休市预约已受理 · 目标交易日 2026-12-07 · SBX-RESERVED/);
      assert.doesNotMatch(stream, /已模拟成交/);
      assert.equal(writes.filter(row => row.path.endsWith('local_sandbox_submit_order')).length, 1);
      assert.equal(writes.filter(row => row.body.message === nextMessage).length, independent ? 1 : 0);
      if (!independent) {
        const resume = actionId(stream, 'sandbox-action-resume');
        await sandboxUi.localSandboxActions['sandbox-action-resume'](null, { dataset: { cardId: resume } });
        assert.equal(writes.filter(row => row.body.message === nextMessage).length, 0);
        assert.match(sandboxUi.renderSandboxMultiAgentStream(state), /等待本笔委托全部成交后继续/);
      }
    });
  }
});

test('explicit full-auto activation and full-auto restoration each require their own action confirmation', async () => {
  const undoable = { kind: 'ACTION_RECEIPT', receipt_id: 'ACTR-SEMI', undoable: true };
  const state = sandboxUiState();
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/workbench/local_sandbox_team_config') return { status: 'UPDATED' };
    if (path === '/api/local-sandbox/actions/undo') return body.confirmed
      ? { status: 'UNDONE' }
      : { kind: 'ACTION_CONFIRM', action: 'undo_full_auto', receipt_id: body.receipt_id };
    return body.message === '打开全自动' ? { kind: 'ACTION_CONFIRM', action: 'full_auto' } : undoable;
  }, async (writes) => {
    const act = sandboxUi.localSandboxActions;
    const stream = () => sandboxUi.renderSandboxMultiAgentStream(state);
    await sandboxUi.executeSandboxUnifiedChat({ message: '打开全自动' });
    assert.equal(writes.length, 1);
    await act['sandbox-action-confirm'](null, { dataset: { cardId: actionId(stream(), 'sandbox-action-confirm') } });
    assert.deepEqual(writes[1].body.autopilot, { enabled: true, execution_mode: 'FULL_AUTO' });
    await sandboxUi.executeSandboxUnifiedChat({ message: '切回半自动' });
    await act['sandbox-receipt-undo'](null, { dataset: { cardId: actionId(stream(), 'sandbox-receipt-undo') } });
    assert.deepEqual(writes[3].body, { receipt_id: 'ACTR-SEMI' });
    assert.match(stream(), /撤销并恢复全自动/);
    await act['sandbox-action-confirm'](null, { dataset: { cardId: actionId(stream(), 'sandbox-action-confirm') } });
    assert.deepEqual(writes[4].body, { receipt_id: 'ACTR-SEMI', confirmed: true });
  });
});

test('strategy actions create, update, pause, retry research and delete through their actual routes', async () => {
  const symbol = '601127.SH';
  const state = sandboxUiState({
    ...v4Sandbox,
    multi_agent: { ...v4Sandbox.multi_agent, symbol_strategies: {} },
  });
  const cards = state.local_sandbox.multi_agent.symbol_strategies;
  const originalConfirm = window.confirm;
  const trigger = { dataset: { sandboxSymbol: symbol } };
  const panel = () => sandboxUi.renderLocalSandboxTradingPanel(state, { symbol });
  try {
    await withSandboxApi(state, (_path, body) => {
      if (body.action === 'upsert') {
        cards[symbol] = { status: 'DRAFT', ...cards[symbol], ...body.patch };
      } else if (body.action === 'toggle') {
        cards[symbol].status = body.enabled ? 'ACTIVE' : 'PAUSED';
      } else if (body.action === 'delete') {
        delete cards[symbol];
      } else {
        return { kind: 'TEAM', run: { run_id: 'STRAT-RERUN', symbol, decision: { synth_failed: true } } };
      }
      return { kind: 'ACTION_RECEIPT', summary: '策略已更新' };
    }, async (writes) => {
      const actions = sandboxUi.localSandboxActions;
      await actions['sandbox-positions-tab'](null, { dataset: { tab: 'strategies' } });
      assert.match(panel(), /新增策略/);
      await actions['sandbox-strategy-edit'](null, trigger);
      assert.match(panel(), /新增 601127.SH 策略草稿/);
      let thesis = '只在区间内试仓';
      const editor = { querySelector: (selector) => ({ value: selector.includes('input:checked') ? 'price' : selector.includes('"thesis"') ? thesis : '', defaultValue: '', reportValidity: () => true }) };
      const saveTrigger = { ...trigger, closest: () => editor };
      await actions['sandbox-strategy-save'](null, saveTrigger);
      assert.equal(writes[0].path, '/api/local-sandbox/strategies');
      assert.equal(writes[0].body.action, 'upsert');
      assert.match(panel(), /只在区间内试仓/);
      await actions['sandbox-strategy-edit'](null, trigger);
      thesis = '更新为试仓两批';
      await actions['sandbox-strategy-save'](null, saveTrigger);
      assert.equal(writes[1].body.patch.thesis, thesis);
      await actions['sandbox-strategy-toggle'](null, { dataset: { ...trigger.dataset, enabled: 'true' } });
      assert.deepEqual(writes[2].body, { action: 'toggle', symbol, enabled: false });
      assert.match(panel(), /策略暂停/);
      await actions['sandbox-strategy-research'](null, trigger);
      assert.equal(writes[3].body.route_mode, 'team');
      assert.deepEqual(writes[3].body.symbols, [symbol]);
      assert.match(sandboxUi.renderSandboxMultiAgentStream(state), /重新汇总/);
      window.confirm = () => false;
      await actions['sandbox-strategy-delete'](null, trigger);
      assert.equal(writes.length, 4);
      window.confirm = () => true;
      await actions['sandbox-strategy-delete'](null, trigger);
      assert.deepEqual(writes[4].body, { action: 'delete', symbol });
      assert.doesNotMatch(panel(), /data-sandbox-strategy-card="601127\.SH"/);
    });
  } finally {
    window.confirm = originalConfirm;
  }
});

test('manual end-of-day review remains available with scheduled review off and renders the stored card', async () => {
  const state = sandboxUiState({
    ...v4Sandbox, multi_agent: { autopilot: { eod_review_enabled: false }, eod_reviews: [] },
  });
  const review = { day: '2026-12-04', created_at: '2026-12-04T15:15:00+08:00', summary: '收盘权益 10 万元' };
  await withSandboxApi(state, () => {
    state.local_sandbox.multi_agent.eod_reviews.push(review);
    return { status: 'COMPLETED', review };
  }, async (writes) => {
    assert.match(sandboxUi.renderLocalSandboxTradingPanel(state), /data-act="sandbox-eod-review"/);
    await sandboxUi.localSandboxActions['sandbox-eod-review']();
    assert.deepEqual(writes, [{ path: '/api/local-sandbox/eod-review', body: {} }]);
    const stream = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(stream, /data-sandbox-eod-review/);
    assert.match(stream, /收盘权益 10 万元/);
  });
});

test('background repaint restores real candidate, strategy and order draft IDs and preserves focused editing', async () => {
  const state = sandboxUiState();
  await withSandboxApi(state, (_path, body) => body.message === '筛选候选' ? {
    kind: 'CANDIDATE_CONFIRM', candidates: [{ symbol: '601899.SH' }], confirmation: { message: body.message },
  } : {
    kind: 'ACTION_CONFIRM', action: 'order', order: { symbol: '601899.SH', quantity: 100, limit_price: '18.10' },
  }, async () => {
    await sandboxUi.executeSandboxUnifiedChat({ message: '筛选候选' });
    await sandboxUi.executeSandboxUnifiedChat({ message: '限价买入' });
    sandboxUi.selectSandboxWatchlistSymbol('601899.SH', v4Sandbox);
    await sandboxUi.localSandboxActions['sandbox-strategy-edit'](null, { dataset: { sandboxSymbol: '601899.SH' } });
    const html = sandboxUi.renderSandboxMultiAgentStream(state) + sandboxUi.renderLocalSandboxTradingPanel(state, { symbol: '601899.SH' });
    const candidateId = html.match(/id="(sandbox-candidate-[0-9]+-0)"/)?.[1];
    const actionId = html.match(/id="(sandbox-action-[0-9]+-price)"/)?.[1];
    const strategyId = 'sandbox-strategy-601899.SH-thesis';
    assert.ok(candidateId && actionId && html.includes(`id="${strategyId}"`));
    const field = (id, scope, value, extra) => ({
      id, value, disabled: false, readOnly: false,
      closest: () => ({ getAttribute: () => scope }), ...extra,
    });
    const data = [
      [candidateId, candidateId.slice(0, -2), '601899.SH', { type: 'checkbox', tagName: 'INPUT', checked: true }],
      [actionId, actionId.replace('-price', ''), '18.25', { type: 'text', tagName: 'INPUT' }],
      [strategyId, 'sandbox-strategy-601899.SH', '保留尚未保存的策略', { type: 'text', tagName: 'INPUT', selectionStart: 2, selectionEnd: 5 }],
    ];
    const before = data.map((row) => field(...row));
    const oldRoot = { querySelectorAll: (selector) => selector === 'details[id]' ? [] : before, contains: (node) => before.includes(node) };
    assert.equal(shouldDeferBackgroundRender(oldRoot, { documentRoot: { activeElement: before[2] } }), true);
    const draft = captureDraft(oldRoot, { activeElement: before[2] });
    let focus, selection;
    const after = data.map(([id, scope]) => field(id, scope, '', {
      checked: false, focus: () => { focus = id; }, setSelectionRange: (start, end) => { selection = [start, end]; },
    }));
    const newRoot = { querySelector: (selector) => after.find((item) => '#' + item.id === selector) };
    restoreDraft(newRoot, draft, (id) => id);
    assert.equal(after[0].checked, true);
    assert.equal(after[1].value, '18.25');
    assert.equal(after[2].value, '保留尚未保存的策略');
    assert.equal(focus, strategyId);
    assert.deepEqual(selection, [2, 5]);
  });
});

test('settings and both home controls separate reported depth from switches and off mode', async () => {
  const source = await readFile(new URL('../src/aq_next/static/js/pages/settings.js', import.meta.url), 'utf8');
  const detail = {
    model: 'matrix-model', service_id: 'default', reasoning_effort_status: 'PROVIDER_REPORTED',
    reasoning_levels: ['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra', 'enabled', 'disabled'],
  };
  const manual = { model: detail.model, service_id: 'named', reasoning_effort_status: 'UNKNOWN',
    manual_reasoning_levels: ['low', 'high'], context_origin: 'directory', context_limit: 256_000 };
  const depths = ['minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'];
  const renderSettingsStatus = runInNewContext(
    source.slice(source.indexOf('function modelReasoningDetail'), source.indexOf('function syncModelReasoningControl'))
      .replace('export function', 'function') + '\nrenderSettingReasoningStatus',
  );
  try {
    await withSandboxApi(sandboxUiState(), (path) => path === '/api/workbench/test_model_settings'
      ? { status: 'PASS', ...detail }
      : { models: [detail, manual] }, async (writes) => {
      const result = await testModelSettings(detail.model);
      const displayedStatus = renderSettingsStatus(result);
      assert.ok(displayedStatus.includes('可调思考档位：' + depths.join(' / ') + '。'));
      assert.match(displayedStatus, /思考开关：enabled \/ disabled。关闭模式：none。/);
      assert.match(renderSettingsStatus({ ...detail, reasoning_levels: ['enabled', 'disabled'] }), /未声明可调思考深度/);
      await homeConversationActions['load-personal-models'](null);
      assert.deepEqual(writes.map(({ path }) => path), ['/api/workbench/test_model_settings', '/api/workbench/home_personal_chat_options']);
      assert.match(renderHomeConversationPanel(getState()), /默认 · matrix-model/);
      const sendBar = renderHomeSendBarThinkingPicker(false, { sandboxOn: true });
      const settings = renderHomePersonalModelOptions(false, { sandboxOn: true });
      assert.deepEqual([...sendBar.matchAll(/<option value="([^"]*)"/g)].slice(1).map((m) => m[1]), depths);
      assert.deepEqual([...settings.matchAll(/data-effort-choice="([^"]*)"/g)].slice(1).map((m) => m[1]), depths);

      const chooseDepth = (value) => {
        for (const handler of homeChangeListeners) handler({
          target: { value, matches: (selector) => selector === '[data-home-thinking-select]', closest: () => null },
        });
      };
      chooseDepth('max');
      chooseDepth('disabled');
      const input = { value: '查看持仓' };
      await homeConversationActions['send-message']({
        querySelector: (selector) => ['#home-chat-message', '[data-home-chat-input="message"]'].includes(selector) ? input : null,
      });
      const lastDispatch = () => writes.findLast(row => row.path === '/api/local-sandbox/chat/dispatch').body;
      assert.equal(lastDispatch().reasoning_effort, 'max');
      assert.equal(lastDispatch().service_id, 'default');
      assert.equal(lastDispatch().thread_id, sandboxThreadId);
      const change = (selector, value) => {
        for (const handler of homeChangeListeners) handler({
          target: { value, matches: candidate => candidate === selector, closest: () => null, checkValidity: () => true },
        });
      };
      change('[data-home-personal-model]', JSON.stringify(['named', detail.model]));
      await new Promise(resolve => setImmediate(resolve));
      assert.match(renderHomeConversationPanel(getState()), /手动试用/);
      assert.match(renderHomeConversationPanel(getState()), /value="256000">256K/);
      chooseDepth('high');
      change('[data-chat-budget]', '256000');
      input.value = '继续查看持仓';
      await homeConversationActions['send-message']({
        querySelector: (selector) => ['#home-chat-message', '[data-home-chat-input="message"]'].includes(selector) ? input : null,
      });
      const payload = lastDispatch();
      assert.deepEqual([payload.service_id, payload.model, payload.reasoning_effort, payload.reasoning_effort_manual, payload.context_tokens],
        ['named', manual.model, 'high', true, 256000]);
    });
  } finally {
    __resetHomeRuntimeForTest();
  }
});

test('ledger and history keep sandbox records separate from the strict Paper ledger', async () => {
  const sandbox = {
    ...v4Sandbox,
    multi_agent: {
      ...v4Sandbox.multi_agent,
      symbol_strategies: {
        ...v4Sandbox.multi_agent.symbol_strategies,
        '601899.SH': { ...v4Strategy, last_run_id: 'COMBO-STOCK' },
        '601127.SH': { symbol: '601127.SH', name: '暂停样例', status: 'PAUSED' },
      },
      recent_runs: [
        { run_id: 'ONE', symbol: '601899.SH', decision: { narrative: '单票结论' } },
        { run_id: 'COMBO-STOCK', portfolio_run_id: 'COMBO', symbol: '601899.SH' },
        { run_id: 'COMBO', run_kind: 'PORTFOLIO', summary: '### 组合结论\n- **研究证据**', stocks: [{ run_id: 'COMBO-STOCK', symbol: '601899.SH' }] },
      ],
      eod_reviews: [{ day: '2026-12-04', summary: '复盘' }],
      action_receipts: [{ receipt_id: 'ACTR-1', title: '回执', summary: '<script>恶意摘要</script>', undone_at: '2026-12-04T16:00:00' }],
    },
  };
  const ledger = renderLedger(sandboxUiState(sandbox));
  assert.match(ledger, /data-ledger-local-sandbox/);
  assert.match(ledger, /data-ledger-sandbox-strategies/);
  assert.match(ledger, /生效策略（1）/);
  assert.match(ledger, /href="\/history\.html#sandbox-run-COMBO-STOCK"/);
  assert.match(ledger, /T\+1锁 1,000/);
  assert.doesNotMatch(ledger, /严格模式 Paper 账本/);
  const storage = globalThis.localStorage;
  try {
    globalThis.localStorage = { getItem: key => key === 'aqn_developer_mode' ? 'true' : null };
    assert.match(renderLedger(sandboxUiState(sandbox)), /严格模式 Paper 账本/);
  } finally {
    if (storage === undefined) delete globalThis.localStorage;
    else globalThis.localStorage = storage;
  }
  assert.doesNotMatch(ledger, /暂停样例/);
  const unlocked = { ...sandbox, positions: [{ ...sandbox.positions[0], available_quantity: 1000, t1_locked_quantity: 0 }] };
  assert.doesNotMatch(renderLedger(sandboxUiState(unlocked)), /T\+1锁 1,000/);
  assert.doesNotMatch(renderLedger(sandboxUiState({ enabled: false })), /data-ledger-local-sandbox/);

  const source = await readFile(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
  const renderHistory = runInNewContext(
    source.slice(source.indexOf('export function renderSandboxHistory'), source.indexOf('let sandboxHistoryMarkup'))
      .replace('export function', 'function') + '\nrenderSandboxHistory',
    { escapeHtml: esc },
  );
  const history = renderHistory(sandbox);
  assert.match(history, /data-sandbox-history-meeting="ONE"/);
  assert.match(history, /data-sandbox-history-portfolio="COMBO"/);
  assert.match(history, /id="sandbox-run-COMBO-STOCK"/);
  assert.doesNotMatch(history, /data-sandbox-history-meeting="COMBO-STOCK"|###/);
  assert.match(history, /<li><strong>研究证据<\/strong><\/li>/);
  assert.match(history, /data-sandbox-history-eod="2026-12-04"/);
  assert.match(history, /data-sandbox-history-receipt="ACTR-1"/);
  assert.match(history, /已撤销/);
  assert.doesNotMatch(history, /<script>/);
  assert.equal(renderHistory({ ...sandbox, enabled: false }), '');
});

test('watchlist combines display preferences with sandbox-only symbols and shows strategy and monitoring state', () => {
  const previous = window.__AQN_DISPLAY_PREFERENCES;
  window.__AQN_DISPLAY_PREFERENCES = { chart_watchlist: ['600519.SH', '601899.SH'] };
  try {
    const html = paperHomeChartSymbols({ local_sandbox: v4Sandbox }, '601899.SH');
    assert.equal((html.match(/data-market-symbol="601899\.SH"/g) || []).length, 1);
    assert.match(html, /data-market-symbol="600519\.SH"/);
    assert.match(html, /贵州茅台 <small>600519\.SH/);
    assert.match(html, /data-market-symbol="920002\.BJ"/);
    assert.match(html, /紫金矿业 <small>601899\.SH/);
    assert.match(html, /data-market-symbol="601899\.SH"[^>]*aria-pressed="true"/);
    assert.match(html, /data-active="true" title="策略生效"/);
    assert.match(html, /data-sandbox-symbol="601899\.SH"[^>]*data-monitor-enabled="true"/);
    assert.match(html, /data-chart-watchlist-remove="920002\.BJ"/);
    assert.match(html, /placeholder="中文名或代码"/);
    assert.match(html, /data-sandbox-chart-candidates hidden/);
    const strict = paperHomeChartSymbols({ local_sandbox: { enabled: false } }, '600519.SH');
    assert.match(strict, /中文名或沪深代码/);
    assert.doesNotMatch(strict, /sandbox-watch-capsule|920002\.BJ/);
  } finally {
    window.__AQN_DISPLAY_PREFERENCES = previous;
  }
});

test('dispatch renders a reversible management receipt, selection confirmation, and portfolio conclusion', () => {
  const receipt = sandboxUi.renderSandboxDispatchCard({
    kind: 'RECEIPT', receipt_id: 'RCPT-1', undoable: true, summary: '已将紫金矿业加入自选',
    followups: [{ symbols: ['601899.SH'] }],
  });
  assert.match(receipt, /data-sandbox-receipt="RCPT-1"/);
  assert.match(receipt, /data-act="sandbox-receipt-undo"/);
  assert.match(receipt, /data-act="sandbox-receipt-build"/);

  const candidates = [{ symbol: '601899.SH', name: '紫金矿业<script>alert(1)</script>' }];
  const selection = sandboxUi.renderSandboxDispatchCard({
    kind: 'CANDIDATE_CONFIRM', selection_mode: 'multiple', candidates,
  });
  assert.match(selection, /data-sandbox-candidate-confirm/);
  assert.match(selection, /type="checkbox"[^>]*data-sandbox-candidate value="601899\.SH"/);
  assert.match(selection, /data-act="sandbox-candidate-confirm"[^>]*>加入所选/);
  assert.match(selection, /data-act="sandbox-candidate-build"/);
  assert.doesNotMatch(selection, /<script>/);

  const ambiguity = sandboxUi.renderSandboxDispatchCard({
    kind: 'CANDIDATE_CONFIRM', selection_mode: 'single', candidates,
  });
  assert.match(ambiguity, /type="radio"[^>]*data-sandbox-candidate/);
  assert.match(ambiguity, /按原请求继续/);

  const order = sandboxUi.renderSandboxDispatchCard({
    kind: 'ACTION_CONFIRM', action: 'order', order: { side: 'BUY', symbol: '601899.SH', quantity: 100, limit_price: '18.10' },
  });
  assert.match(order, /data-sandbox-action-confirm/);
  assert.match(order, /买入 601899\.SH/);
  assert.match(order, /data-dispatch-order-quantity value="100"/);
  assert.match(order, /data-dispatch-order-price value="18\.10"/);

  const portfolio = sandboxUi.renderSandboxDispatchCard({
    kind: 'PORTFOLIO',
    run: {
      run_id: 'PORTFOLIO-1',
      summary: '优先考虑紫金矿业',
      allocations: [{ symbol: '601899.SH', target_position_pct: 15 }, { symbol: '002023.SZ', target_position_pct: 8 }],
      stocks: [{ symbol: '002023.SZ' }, { symbol: '601899.SH', strategy_card: v4Strategy }],
    },
  });
  assert.match(portfolio, /data-sandbox-portfolio-run="PORTFOLIO-1"/);
  assert.match(portfolio, /优先考虑紫金矿业/);
  assert.match(portfolio, /目标仓位 15%/);
  assert.ok(portfolio.indexOf('目标仓位 15%') < portfolio.indexOf('目标仓位 8%'));
  assert.match(portfolio, /<details><summary>查看研究详情/);
  assert.ok(portfolio.indexOf('优先考虑紫金矿业') < portfolio.indexOf('查看研究详情'));
});

test('scheduled price-rule resume renders an explicit confirmation action', () => {
  const html = sandboxUi.renderSandboxDispatchCard({
    kind: 'RULE_SCHEDULE_CONFIRM',
    summary: '未来恢复草稿：规则 PR-123456789ABC 将在 2026-12-07 的实际交易日巡检时恢复。',
    confirmation: {
      draft_id: 'A1B2C3D4', session_id: 'resume-session',
      confirmation_text: '确认安排恢复 A1B2C3D4',
    },
  });
  assert.match(html, /data-sandbox-scheduled-control/);
  assert.match(html, /确认安排恢复/);
  assert.match(html, /data-rule-command="确认安排恢复 A1B2C3D4"/);
});

test('scheduled price-rule receipt shows its effective date and a working cancel command', () => {
  const html = sandboxUi.renderSandboxDispatchCard({
    kind: 'RULE_RECEIPT', action: 'schedule_resume', thread_id: 'resume-session',
    summary: '已登记恢复安排 PRSC-ABCDEF123456。',
    scheduled_control: { scheduled_control: {
      schedule_id: 'PRSC-ABCDEF123456', effective_date: '2026-12-07', status: 'SCHEDULED',
    } },
  });
  assert.match(html, /生效日期：2026-12-07/);
  assert.match(html, /data-rule-command="取消未来恢复安排 PRSC-ABCDEF123456"/);
  assert.match(html, /取消恢复安排/);
});

test('failed chief synthesis shows analyst evidence and retry without fabricated confidence', () => {
  const html = sandboxUi.renderSandboxDispatchCard({
    kind: 'TEAM',
    run: {
      run_id: 'FAILED-1', symbol: '601899.SH', user_message: '为紫金矿业制定策略',
      roles: [{ role_id: 'market_analyst', label: '行情', content: '等待量能确认' }],
      decision: { action: 'HOLD', confidence: 0.4, synth_failed: true, synth_error: '首席超时<script>x</script>' },
    },
  });
  assert.match(html, /data-sandbox-synth-failed/);
  assert.match(html, /首席超时&lt;script&gt;x&lt;\/script&gt;/);
  assert.match(html, /等待量能确认/);
  assert.match(html, /重新汇总/);
  assert.doesNotMatch(html, /置信度 40%|<script>/);
});

test('selecting a chart symbol with a strategy opens its strategy card in the three-tab dock', () => {
  sandboxUi.resetLocalSandboxUiState();
  try {
    sandboxUi.selectSandboxWatchlistSymbol('601899.SH', v4Sandbox);
    const html = sandboxUi.renderLocalSandboxTradingPanel(
      { local_sandbox: v4Sandbox }, { symbol: '601899.SH', compact: true },
    );
    assert.equal((html.match(/role="tab" /g) || []).length, 3);
    assert.match(html, /data-tab="positions" aria-selected="true">持仓与策略/);
    assert.match(html, /data-tab="strategies" aria-pressed="true"/);
    assert.match(html, /data-sandbox-strategy-card="601899\.SH" data-chart-selected="true"/);
    assert.match(html, /17\.20 – 18\.10/);
    assert.match(html, /data-act="sandbox-strategy-toggle"/);
    assert.match(html, /data-act="sandbox-watchlist-auto-trade"[^>]*aria-pressed="false"/);
  } finally {
    sandboxUi.resetLocalSandboxUiState();
  }
});

test('both home controls keep declared depths in provider order and disable switch-only or unknown options', () => {
  const selected = {
    model: 'test-model', reasoning_effort_status: 'PROVIDER_REPORTED',
    supported_reasoning_efforts: ['enabled', 'low', 'max', 'ultra', 'none', 'vendor_deep', 'low', '', 'disabled'],
    reasoning_levels: ['high'],
  };
  const markup = [
    [...renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected }).matchAll(/<option value="([^"]*)"/g)].map(m => m[1]),
    [...renderHomePersonalModelOptions(false, { sandboxOn: true, selected }).matchAll(/data-effort-choice="([^"]*)"/g)].map(m => m[1]),
  ];
  for (const choices of markup) assert.deepEqual(choices, ['', 'low', 'max', 'ultra', 'vendor_deep']);

  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected }), /极限 \(ultra\)/);
  assert.match(renderHomePersonalModelOptions(false, { sandboxOn: true, selected }), /极限 \(ultra\)/);

  const switchOnly = { ...selected, supported_reasoning_efforts: ['enabled', 'disabled', 'none'] };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: switchOnly }), /disabled><option value="">无可调深度/);
  const switchSettings = renderHomePersonalModelOptions(false, { sandboxOn: true, selected: switchOnly });
  assert.match(switchSettings, /仅声明思考开关或关闭模式/);
  assert.doesNotMatch(switchSettings, /data-effort-choice/);

  const preset = { model: 'preset-model', context_origin: 'preset', reasoning_levels: ['low', 'high'] };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: preset }), /disabled><option value="">未探测/);
  const documented = { ...preset, reasoning_effort_status: 'PRESET', reasoning_levels: ['low', 'high', 'max'] };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: documented }), /<option value="max">/);
  assert.match(renderHomePersonalModelOptions(false, { sandboxOn: true, selected: documented }), /data-effort-choice="max"/);

  const nativeBudget = { model: 'budget-model', reasoning_effort_status: 'UNKNOWN', reasoning_control: 'budget',
    reasoning_levels: [], context_origin: 'input_limit', context_limit: 1_000_000 };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: nativeBudget }), /Token 预算模式/);
  const budgetSettings = renderHomePersonalModelOptions(false, { sandboxOn: true, selected: nativeBudget });
  assert.match(budgetSettings, /服务声明 · 输入预算上限 1M/);
  assert.doesNotMatch(budgetSettings, /data-effort-choice/);
  const nativeSwitch = { ...nativeBudget, reasoning_control: 'switch' };
  assert.match(renderHomePersonalModelOptions(false, { sandboxOn: true, selected: nativeSwitch }), /仅声明思考开关或关闭模式/);

  const unprobed = { ...selected, reasoning_effort_status: 'UNKNOWN' };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: unprobed }), /disabled><option value="">未探测/);
  const probed = { ...unprobed, capability_checked_at: '2026-12-05T02:10:00Z',
    manual_reasoning_levels: ['low', 'high'] };
  assert.match(renderHomeSendBarThinkingPicker(false, { sandboxOn: true, selected: probed }), /disabled><option value="">服务未公布档位/);
  assert.match(renderHomePersonalModelOptions(false, { sandboxOn: true, selected: probed }), /明确选择该模型/);
  const settings = renderHomePersonalModelOptions(false, { sandboxOn: true, selected: unprobed });
  assert.match(settings, /data-effort-row disabled/);
  assert.doesNotMatch(settings, /data-effort-choice/);
});

test('home auto-creates a sandbox thread before dispatch and caches the receipt’s display preferences', async () => {
  sandboxUi.resetLocalSandboxUiState();
  __resetHomeRuntimeForTest();
  const originalFetch = globalThis.fetch;
  const calls = [];
  const saved = window.__AQN_DISPLAY_PREFERENCES;
  const state = {
    stage: 'ACCOUNT_SETUP_NOT_READY',
    user_paper_uat: 'NOT_READY',
    broker_enabled: false,
    live_enabled: false,
    snapshots: [],
    results: [],
    resource_gaps: [],
    recovery_errors: [],
    runtime: null,
    scheduler: null,
    validation: null,
    application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false },
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    account_setup: { status: 'INITIALIZED', can_initialize: false, account: { account_id: 'strict-paper', initial_cash: '100000.00' } },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    local_sandbox: sampleActiveSandbox,
  };
  const preferences = { chart_watchlist: ['601899.SH'], chart_selected_symbol: '601899.SH' };
  globalThis.fetch = async (path, options) => {
    calls.push([path, options.body ? JSON.parse(options.body) : null]);
    if (path === '/api/workbench') return { ok: true, json: async () => state };
    const body = JSON.parse(options.body);
    const threadResult = sandboxThreadResponse(path, body);
    if (threadResult) return { ok: true, json: async () => threadResult };
    assert.equal(path, '/api/local-sandbox/chat/dispatch');
    return { ok: true, json: async () => ({
      kind: 'RECEIPT', receipt_id: 'RCPT-ADD', summary: '已添加紫金矿业', display_preferences: preferences,
      thread_id: body.thread_id, command_key: body.command_key,
    }) };
  };
  const textarea = { value: '添加自选 601899.SH' };
  const root = {
    querySelector: selector => ['#home-chat-message', '[data-home-chat-input="message"]'].includes(selector) ? textarea : null,
  };
  try {
    assert.ok(await refresh());
    const receipt = await homeConversationActions['send-message'](root);
    assert.equal(receipt?.receipt_id, 'RCPT-ADD');
    const writes = calls.filter(([, body]) => body);
    assert.deepEqual(writes.map(([path]) => path), [
      '/api/workbench/home_thread_create', '/api/local-sandbox/chat/dispatch', '/api/workbench/home_thread_open',
    ]);
    assert.equal(writes[0][1].scope, 'sandbox');
    assert.equal(writes[1][1].message, '添加自选 601899.SH');
    assert.equal(writes[1][1].route_mode, 'auto');
    assert.equal(writes[1][1].thread_id, sandboxThreadId);
    assert.deepEqual(writes[2][1], { scope: 'sandbox', thread_id: sandboxThreadId });
    assert.match(renderHomeConversationPanel(getState()), /data-home-sessions="sandbox:acct-1"/);
    assert.match(renderHomeConversationPanel(getState()), /data-sandbox-home-memory/);
    assert.deepEqual(window.__AQN_DISPLAY_PREFERENCES.chart_watchlist, preferences.chart_watchlist);
    assert.equal(window.__AQN_DISPLAY_PREFERENCES.chart_selected_symbol, '601899.SH');
    assert.equal(textarea.value, '');
  } finally {
    globalThis.fetch = originalFetch;
    window.__AQN_DISPLAY_PREFERENCES = saved;
    sandboxUi.resetLocalSandboxUiState();
  }
});


test('chat cancels one unsent buy card without submitting it or calling the dispatcher', async () => {
  const state = sandboxUiState();
  const order = { kind: 'ACTION_CONFIRM', action: 'order',
    order: { symbol: '601899.SH', side: 'BUY', quantity: 100, quote_source: 'USER_LIMIT_PRICE' } };
  await withSandboxApi(state, () => order, async (writes) => {
    await sandboxUi.executeSandboxUnifiedChat({ message: '买入紫金矿业100股' });
    const before = sandboxUi.renderSandboxMultiAgentStream(state);
    assert.match(before, /暂无参考行情，请填写限价/);
    assert.doesNotMatch(before, /USER_LIMIT_PRICE/);
    const cardId = actionId(before, 'sandbox-action-confirm');
    const result = await sandboxUi.executeSandboxUnifiedChat({ message: '取消刚才的买单' });
    assert.match(result.summary, /已取消 601899.SH 的待确认单/);
    assert.doesNotMatch(sandboxUi.renderSandboxMultiAgentStream(state), /data-act="sandbox-action-confirm"/);
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, { dataset: { cardId } });
    assert.equal(writes.length, 1);
  });
});

test('chat requires selection among unsent orders and routes ledger cancellations to the backend', async () => {
  const state = sandboxUiState();
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/workbench/local_sandbox_cancel_order') return { status: 'CANCELLED' };
    if (body.message === '撤掉挂单') return { kind: 'ACTION_CONFIRM', action: 'cancel_orders',
      orders: [{ order_id: 'SBX-O-2', symbol: '002023.SZ', side: 'BUY', quantity: 500 }] };
    return { kind: 'ACTION_CONFIRM', action: 'order',
      order: { symbol: body.message.includes('002023') ? '002023.SZ' : '601899.SH',
        side: 'BUY', quantity: 100, limit_price: '8.50' } };
  }, async (writes) => {
    await sandboxUi.executeSandboxUnifiedChat({ message: '买入 002023 100 股' });
    await sandboxUi.executeSandboxUnifiedChat({ message: '买入 601899 100 股' });
    const selection = await sandboxUi.executeSandboxUnifiedChat({ message: '取消刚才的买单' });
    assert.equal(selection.action, 'cancel_draft_order');
    assert.equal(selection.orders.length, 2);
    const html = sandboxUi.renderSandboxMultiAgentStream(state);
    const allIds = [...html.matchAll(/data-act="sandbox-action-confirm" data-card-id="([^"]+)"/g)];
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, {
      dataset: { cardId: allIds.at(-1)[1] },
      closest: () => ({ querySelector: () => ({ value: selection.orders[0].order_id }) }),
    });
    assert.equal(writes.length, 2);
    assert.match(sandboxUi.renderSandboxMultiAgentStream(state), /已取消所选确认单/);
    await sandboxUi.executeSandboxUnifiedChat({ message: '撤掉挂单' });
    const ledgerHtml = sandboxUi.renderSandboxMultiAgentStream(state);
    const ledgerId = [...ledgerHtml.matchAll(/data-act="sandbox-action-confirm" data-card-id="([^"]+)"/g)].at(-1)[1];
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, { dataset: { cardId: ledgerId } });
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, { dataset: { cardId: ledgerId } });
    assert.deepEqual(writes.at(-1), { path: '/api/workbench/local_sandbox_cancel_order', body: { order_id: 'SBX-O-2' } });
    assert.equal(writes.length, 4);
  });
});


test('sandbox adapter scopes named sessions and reopened transcript shows only the selected conversation', async () => {
  const state = sandboxUiState();
  let releaseReply;
  let dispatchStarted;
  const started = new Promise(resolve => { dispatchStarted = resolve; });
  const reply = new Promise(resolve => { releaseReply = resolve; });
  await withSandboxApi(state, (path) => {
    if (path === '/api/local-sandbox/chat/dispatch') {
      dispatchStarted();
      return reply;
    }
    return {};
  }, async writes => {
    const adapter = homeThreadAdapter(sandboxThread.account_id, { sandbox: true });
    await adapter.create(null, { title: '复盘周会' });
    await adapter.list({});
    await adapter.open(sandboxThreadId, { cursor: 'fixture-page' });
    assert.deepEqual(writes.slice(0, 3).map(row => row.body), [
      { scope: 'sandbox', title: '复盘周会' }, { scope: 'sandbox' },
      { scope: 'sandbox', thread_id: sandboxThreadId, cursor: 'fixture-page' },
    ]);
    const secondThread = 'HOME-THREAD-' + 'b'.repeat(32);
    const requestId = 'SANDBOX-HOME-fixture';
    const threadMessages = [
      { sender_type: 'USER', request_id: requestId, content: '第一条会话的用户消息' },
      { sender_type: 'AGENT', request_id: requestId + ':assistant', evidence: { sandbox_chat_result: {
        kind: 'ACTION_CONFIRM', action: 'order', summary: '第一条会话的确认',
        order: { symbol: '601899.SH', side: 'BUY', quantity: 100, limit_price: '18.20' },
      } } },
    ];
    const reopened = sandboxUi.renderSandboxMultiAgentStream(state, { threadId: sandboxThreadId, threadMessages });
    assert.match(reopened, /第一条会话的用户消息/);
    assert.match(reopened, /第一条会话的确认/);
    assert.match(reopened, /已恢复历史确认记录/);
    assert.doesNotMatch(reopened, /data-act="sandbox-action-confirm"/);
    const submit = sandboxUi.executeSandboxUnifiedChat({ message: '原会话的迟到消息', threadId: sandboxThreadId });
    await started;
    const activeOther = () => sandboxUi.renderSandboxMultiAgentStream(state, { threadId: secondThread, threadMessages: [] });
    assert.doesNotMatch(activeOther(), /第一条会话|原会话的迟到消息/);
    releaseReply({ kind: 'STATUS', summary: '只属于原会话的回复' });
    await submit;
    assert.doesNotMatch(activeOther(), /第一条会话|只属于原会话的回复/);
    assert.match(sandboxUi.renderSandboxMultiAgentStream(state, { threadId: sandboxThreadId, threadMessages }),
      /只属于原会话的回复/);
  });
});


test('threaded order confirmation binds the originating request and restores its confirmed receipt', async () => {
  const state = sandboxUiState();
  const order = { symbol: '601899.SH', side: 'BUY', quantity: null, limit_price: '18.20' };
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/workbench/local_sandbox_submit_order') {
      return { kind: 'ACTION_RECEIPT', action: 'order_submitted', status: 'FILLED',
        summary: '确认成交回执', order: { order_id: 'SBX-THREADED' },
        thread_id: body.thread_id, command_key: body.command_key, chat_command_key: body.chat_command_key };
    }
    return { kind: 'ACTION_CONFIRM', action: 'order', order, summary: '请填写委托股数后确认。' };
  }, async writes => {
    await sandboxUi.executeSandboxUnifiedChat({ message: '买入紫金矿业', threadId: sandboxThreadId });
    const stream = () => sandboxUi.renderSandboxMultiAgentStream(state, { threadId: sandboxThreadId, threadMessages: [] });
    const clientId = actionId(stream(), 'sandbox-action-confirm');
    await sandboxUi.localSandboxActions['sandbox-action-confirm'](null, {
      dataset: { cardId: clientId },
      closest: () => ({ querySelector: selector => ({ value: selector.includes('quantity') ? '100' : '18.20' }) }),
    });
    assert.equal(writes[1].path, '/api/workbench/local_sandbox_submit_order');
    assert.equal(writes[1].body.thread_id, sandboxThreadId);
    assert.equal(writes[1].body.chat_command_key, writes[0].body.command_key);
    assert.match(stream(), /确认成交回执/);
    const threadMessages = [
      { sender_type: 'AGENT', request_id: 'original:assistant', evidence: { sandbox_chat_result: {
        kind: 'ACTION_CONFIRM', action: 'order', order, command_key: writes[0].body.command_key,
      } } },
      { sender_type: 'AGENT', request_id: 'confirmed:assistant', evidence: { sandbox_chat_result: {
        kind: 'ACTION_RECEIPT', summary: '确认成交回执', action: 'order_submitted',
        command_key: writes[1].body.command_key, chat_command_key: writes[0].body.command_key,
      } } },
    ];
    sandboxUi.resetLocalSandboxUiState();
    const reopened = sandboxUi.renderSandboxMultiAgentStream(state, { threadId: sandboxThreadId, threadMessages });
    assert.match(reopened, /沙盒委托回执/);
    assert.equal(reopened.split('确认成交回执').length - 1, 1);
    assert.match(reopened, /确认成交回执/);
    assert.doesNotMatch(reopened, /data-act="sandbox-action-confirm"/);
  });
});

test('恢复模拟的按钮和行情涨跌使用独立语义', async () => {
  const paused = sandboxUi.renderLocalSandboxControlBanner({local_sandbox: {...sampleActiveSandbox, active:false}});
  assert.match(paused, /data-act="sandbox-resume">恢复模拟/);
  const css = await readFile(new URL('../src/aq_next/static/design-system/tokens.css', import.meta.url), 'utf8');
  assert.match(css, /--color-rise: #[a-f0-9]{6}/);
  assert.match(css, /--color-fall: #[a-f0-9]{6}/);
  const history = await readFile(new URL('../src/aq_next/static/history.html', import.meta.url), 'utf8');
  assert.match(history, /market-up.*var\(--color-rise\)/);
  assert.match(history, /market-down.*var\(--color-fall\)/);
});
