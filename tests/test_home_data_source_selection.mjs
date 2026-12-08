// Chart source selection contract tests. All market responses are local stubs;
// this does not call upstream market services or grant Paper authority.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';

const root = new URL('../src/aq_next/static/js/', import.meta.url);
const listeners = new Map();
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {}, __AQN_TOKEN: '' };
globalThis.crypto ??= { randomUUID: () => 'chart-source-test-key' };
globalThis.document = {
  hidden: false,
  visibilityState: 'visible',
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener(type, handler) { listeners.set(type, handler); },
  removeEventListener() {},
};
globalThis.CustomEvent = class CustomEvent {
  constructor(type, init = {}) { this.type = type; this.detail = init.detail ?? null; }
};

const marketCalls = [];
let marketResponder = async () => jsonResponse({ error: 'unexpected request' }, 500);
let researchRequest = null;
function jsonResponse(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, async json() { return body; } };
}
globalThis.fetch = async (url, init = {}) => {
  const href = String(url);
  if (href.startsWith('/api/market-data')) {
    marketCalls.push({ url: href, method: init.method || 'GET' });
    return marketResponder(href, init);
  }
  if (href === '/api/workbench/research_now') {
    researchRequest = JSON.parse(init.body || '{}');
    return jsonResponse({ status: 'ACCEPTED' });
  }
  if (href === '/api/workbench') return jsonResponse(baseState);
  return jsonResponse({ error: 'NOT_FOUND' }, 404);
};

const {
  renderHome,
  sourceWaitAction,
  homeActions,
  selectHomeSymbol,
  selectHomeInterval,
  selectHomeMarketProvider,
} = await import(new URL('views/home.js', root));

const ledger = {
  cash: '98861.98', available_cash: '98861.98', initial_cash: '100000.00',
  realized_pnl: '-13.61', version: 4, new_enabled: true, paused: false,
  lots: [{ instrument_id: '600000.SH', quantity: 100, cost: '1138.02', sellable_date: '2026-09-30' }],
  orders: {},
};
const baseState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [], readiness: null,
  runtime: { ledger_capability: true, ledger },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false,
    scheduler_worker: { enabled: true, running: true } },
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING', next_run_at: '2026-09-29T10:30:00+08:00' },
  validation: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false,
    account: { account_id: 'paper-chart-test', initial_cash: '100000.00' } },
  account_configuration: { status: 'CONFIGURED', configuration: {
    strategy_version: 'paper-default@1', symbols: ['600000.SH'],
    schedule: { schedule_id: 's', version: 1, calendar_id: 'c', run_times: ['10:00:00'],
      window_start: '09:30:00', window_end: '15:00:00', freeze_time: '15:00:00',
      trading_days: ['2026-09-29'], timezone: 'Asia/Shanghai' },
  } },
  account_assembly: { status: 'ASSEMBLED', assembly: { session_id: 's-1' } },
  model_settings: { enabled: true, quick_model: 'm' }, data_sources: [],
  research_team: { status: 'NO_TEAM_RUN_YET' },
};

function resetChartSelection(providerId = '') {
  selectHomeSymbol('600000.SH');
  selectHomeInterval('1d');
  assert.equal(selectHomeMarketProvider(providerId), true);
  marketCalls.length = 0;
  marketResponder = async () => jsonResponse({ error: 'unexpected request' }, 500);
}

function marketPayload({ provider = 'yfinance-yahoo-finance@1.4.1', sourceKey = 'YAHOO_FINANCE', contract = 'yahoo-finance-ashare-daily-research-v1', digest = 'a'.repeat(64), delay = 'DELAYED_30M' } = {}) {
  return {
    symbol: '600000.SH', instrument_id: 'CN.SH.600000', interval: '1d',
    bars: [{ time: '2026-09-29', open: '10.00', high: '11.00', low: '9.00', close: '10.50', volume: 1000,
      source_available_at: null, raw_row_sha256: digest }],
    quote: { last: '10.50', change: '0.50', change_pct: '5.00', as_of: '2026-09-29T15:00:00+08:00' },
    data: {
      provider, provider_id: provider, source_key: sourceKey,
      provider_contract_id: contract, upstream: sourceKey,
      delay_label: delay, display: true, research: true, paper_confirmation: false,
      paper_eligibility: 'NOT_QUALIFIED', paper_data_eligible: false,
      display_only: true, execution_evidence: false,
      source_available_at: null, raw_row_sha256: digest,
      fresh_at: '2026-09-30T01:00:00+00:00',
    },
  };
}

test('automatic chart mode preserves the legacy route and offers approved provider choices', async () => {
  resetChartSelection();
  marketResponder = async () => jsonResponse(marketPayload({ provider: 'efinance-eastmoney@0.5.9', sourceKey: 'EFINANCE', contract: 'efinance-eastmoney@0.5.9', delay: 'UNKNOWN' }));
  const html = await renderHome(baseState);
  assert.equal(marketCalls.length, 1);
  assert.equal(new URL(marketCalls[0].url, 'http://local.test').searchParams.has('provider_id'), false,
    'automatic mode omits provider_id and keeps the established default route');
  for (const providerId of ['EFINANCE', 'AKSHARE', 'BAOSTOCK', 'YAHOO_FINANCE', 'HITHINK_FINANCE_API']) {
    assert.match(html, new RegExp(`value="${providerId}"`), `${providerId} is selectable for the chart`);
  }
  assert.match(html, /自动（(?:沿用当前默认路线|已验证平安证券优先)/);
  assert.match(html, /自动或锁定仅针对本窗口报价请求/);
  assert.match(html, /返回来源：实际适配器 efinance-eastmoney@0\.5\.9/);
});

test('sandbox source empty state names the strict Paper scope and keeps setup navigation', async () => {
  const html = sourceWaitAction({ local_sandbox: { enabled: true, account_id: 'sandbox-chart-test' } });
  assert.match(html, /本图表行情来源绑定严格 Paper 账户/);
  assert.match(html, /本地沙盒是独立账户，不能代替严格 Paper 账户准备/);
  assert.match(html, /data-act="nav" data-view="setup">查看账户准备与启动条件/);
  assert.doesNotMatch(html, /这里只能选择行情来源/);
  const ordinary = sourceWaitAction({ local_sandbox: { enabled: false } });
  assert.match(ordinary, /完成首次启动确认并准备账户后，这里才能选择行情来源/);
  assert.doesNotMatch(ordinary, /本地沙盒/);
});

test('explicit Yahoo request shows actual source, delay and separate time/evidence fields', async () => {
  resetChartSelection('YAHOO_FINANCE');
  marketResponder = async () => jsonResponse(marketPayload());
  const html = await renderHome(baseState);
  assert.equal(new URL(marketCalls[0].url, 'http://local.test').searchParams.get('provider_id'), 'YAHOO_FINANCE');
  assert.match(html, /Yahoo Finance/);
  assert.match(html, /yfinance-yahoo-finance@1\.4\.1/);
  assert.match(html, /约 30 分钟延迟/);
  assert.match(html, /来源可用时间：未知/);
  assert.match(html, /读取时间：2026-09-30/);
  assert.match(html, new RegExp('行摘要 SHA-256：' + 'a'.repeat(64)));
  assert.match(html, /Paper 资格：未获 Paper 资格/);
  assert.match(html, /缺少有效报价不会自动建单/);
});

test('daily-only providers reject non-daily periods without changing source or sending a request', async () => {
  resetChartSelection('YAHOO_FINANCE');
  selectHomeInterval('5m');
  const html = await renderHome(baseState);
  assert.equal(marketCalls.length, 0, 'unsupported intervals are rejected before the endpoint request');
  assert.match(html, /仅支持日线/);
  assert.match(html, /不会改周期、换来源或回退到自动路线/);
  assert.match(html, /value="YAHOO_FINANCE" selected/);
  assert.match(html, /data-market-interval="5m" aria-pressed="true"/);
});

test('an explicit source failure never displays another source last-good payload', async () => {
  resetChartSelection('YAHOO_FINANCE');
  const yahooDigest = 'b'.repeat(64);
  marketResponder = async () => jsonResponse(marketPayload({ digest: yahooDigest }));
  const yahooHtml = await renderHome(baseState);
  assert.match(yahooHtml, new RegExp(yahooDigest));

  selectHomeMarketProvider('BAOSTOCK');
  marketResponder = async () => jsonResponse({ error: 'MARKET_DATA_EMPTY' }, 503);
  const failedBaoStockHtml = await renderHome(baseState);
  assert.equal(new URL(marketCalls.at(-1).url, 'http://local.test').searchParams.get('provider_id'), 'BAOSTOCK');
  assert.doesNotMatch(failedBaoStockHtml, new RegExp(yahooDigest));
  assert.match(failedBaoStockHtml, /MARKET_DATA_EMPTY/);
  assert.match(failedBaoStockHtml, /Paper 资格：未知/);
});

test('late responses from a previous source cannot repaint or relabel a newer selection', async () => {
  resetChartSelection();
  let resolveLegacy;
  const legacyDigest = 'c'.repeat(64);
  marketResponder = async (href) => {
    const url = new URL(href, 'http://local.test');
    if (!url.searchParams.has('provider_id')) {
      return new Promise((resolve) => { resolveLegacy = resolve; });
    }
    return jsonResponse(marketPayload());
  };

  const oldRender = renderHome(baseState);
  assert.equal(marketCalls.length, 1);
  selectHomeMarketProvider('YAHOO_FINANCE');
  const newHtml = await renderHome(baseState);
  assert.match(newHtml, /yfinance-yahoo-finance@1\.4\.1/);

  resolveLegacy(jsonResponse(marketPayload({ provider: 'legacy-old-route', sourceKey: 'OLD', digest: legacyDigest, delay: 'UNKNOWN' })));
  const oldHtml = await oldRender;
  assert.doesNotMatch(oldHtml, new RegExp(legacyDigest));
  assert.doesNotMatch(oldHtml, /返回来源：实际适配器 legacy-old-route/);
});

test('same-source last-good data is clearly marked stale and unbound research stays blocked', async () => {
  resetChartSelection('YAHOO_FINANCE');
  marketResponder = async () => jsonResponse(marketPayload());
  await renderHome(baseState);
  marketResponder = async () => jsonResponse({ error: 'MARKET_DATA_EMPTY' }, 503);
  const staleHtml = await renderHome(baseState);
  assert.match(staleHtml, /当前同一标的、周期与来源请求读取失败/);
  assert.match(staleHtml, /实际来源 yfinance-yahoo-finance@1\.4\.1/);

  researchRequest = null;
  await assert.rejects(homeActions['research-now'](), /当前账户身份未确认/);
  assert.equal(researchRequest, null, 'an unhydrated store cannot send a Paper research request');
});

console.log('home data-source selection contract: assertions passed');
