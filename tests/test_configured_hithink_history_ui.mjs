// Focused Settings UI contract for the manual HiThink (Fuyao) 1d entry.

import assert from 'node:assert/strict';
import fs from 'node:fs';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');

class Element {
  constructor(tag = '') {
    this.tag = tag;
    this.value = '';
    this.disabled = false;
    this.hidden = false;
    this.children = [];
    this.handlers = {};
    this.textContent = '';
    this.className = '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(type, handler) { (this.handlers[type] ||= []).push(handler); }
  async fire(type, event = {}) {
    const actual = { preventDefault() {}, ...event };
    for (const handler of this.handlers[type] || []) await handler(actual);
  }
}

function textContent(element) {
  return [element?.textContent || '', ...(element?.children || []).map(textContent)].join(' ');
}

const ids = [...html.matchAll(/id="(configured-history-[^"]+)"/g)].map((match) => match[1]);
const nodes = new Map(ids.map((id) => [id, Object.assign(new Element(), { id })]));
globalThis.document = {
  getElementById: (id) => nodes.get(id) || null,
  createElement: (tag) => new Element(tag),
};

const { bindConfiguredHistory, buildConfiguredHistoryRequest } =
  await import('../src/aq_next/static/js/configured-history.js');

const calls = [];
const binding = bindConfiguredHistory({
  postRequest: (path, payload, options) => new Promise((resolve, reject) => {
    calls.push({ path, payload, options, resolve, reject });
  }),
});
assert.ok(binding);
binding.setAccountContext({ accountId: 'configured-hithink-fixture', generation: 1 });
assert.equal(calls.length, 0, 'mounting the panel makes no provider request');

const REVISION = 'dsr_' + 'b'.repeat(32);

function hithink(overrides = {}) {
  return {
    provider_id: 'HITHINK_FINANCE_API',
    display_name: '同花顺 HiThink Financial-API',
    base_url: 'https://fuyao.aicubes.cn',
    connection_mode: 'http',
    auth_mode: 'api_key_header',
    auth_header: 'X-api-key',
    credential_fields: ['api_key'],
    credential_configured: { api_key: true },
    source_revision: REVISION,
    source_revision_status: 'TRACKED',
    ...overrides,
  };
}

function tushare(overrides = {}) {
  return {
    provider_id: 'TUSHARE',
    display_name: 'TuShare Pro',
    base_url: 'https://api.tushare.pro',
    connection_mode: 'http',
    auth_mode: 'token',
    credential_fields: ['token'],
    credential_configured: { token: true },
    source_revision: 'dsr_' + 'c'.repeat(32),
    source_revision_status: 'TRACKED',
    ...overrides,
  };
}

const statusText = () => textContent(nodes.get('configured-history-status'));
const provider = nodes.get('configured-history-provider');
const interval = nodes.get('configured-history-interval');

// Source selection: HiThink is offered alongside the existing sources only
// when the protected store reports a saved key, and never auto-dispatches.
binding.updateSources([tushare(), hithink()], true);
assert.deepEqual(
  provider.children.map((item) => item.value),
  ['', 'TUSHARE', 'HITHINK_FINANCE_API'],
  'HiThink joins the selectable configured sources',
);
assert.equal(calls.length, 0, 'receiving the source catalog does not fetch data');
assert.doesNotMatch(provider.children.map((item) => item.textContent).join(' '), /api_key/);
provider.value = 'HITHINK_FINANCE_API';
await provider.fire('change');
assert.equal(calls.length, 0, 'switching the source does not contact the provider');
assert.equal(interval.disabled, true, 'HiThink exposes 1d only');
assert.equal(interval.value, '1d');

// One explicit submit issues one bounded manual daily read, without any key.
nodes.get('configured-history-symbol').value = '600519.SH';
nodes.get('configured-history-start').value = '2026-10-01';
nodes.get('configured-history-end').value = '2026-10-19';
for (const id of ['configured-history-symbol', 'configured-history-start', 'configured-history-end']) {
  await nodes.get(id).fire('input');
}
assert.equal(nodes.get('configured-history-fetch').disabled, false);

const requestPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 1, 'only an explicit submit starts the history request');
assert.equal(calls[0].path, '/api/workbench/configured_history_fetch');
assert.deepEqual(calls[0].payload, {
  provider_id: 'HITHINK_FINANCE_API',
  symbol: '600519.SH',
  start: '2026-10-01',
  end: '2026-10-19',
  adjust: 'raw',
  expected_source_revision: REVISION,
});
assert.equal('api_key' in calls[0].payload, false, 'the X-api-key never crosses the UI boundary');
assert.equal(calls[0].options.timeoutMs, 90_000);

calls[0].resolve({
  provider_id: 'HITHINK_FINANCE_API',
  symbol: '600519.SH',
  adjust: 'raw',
  rows: [
    { date: '2026-10-09', open: 1611.6, high: 1626.6, low: 1601.7, close: 1602.6,
      volume: 3142572, amount: 5401389334.87, provider_id: 'HITHINK_FINANCE_API',
      fetched_at: '2026-11-04T09:30:00+08:00' },
    { date: '2026-10-19', open: 1602, high: 1610, low: 1595, close: 1608,
      volume: 2987654, amount: 4790000000, provider_id: 'HITHINK_FINANCE_API',
      fetched_at: '2026-11-04T09:30:00+08:00' },
  ],
  source: {
    provider_id: 'HITHINK_FINANCE_API',
    upstream: 'HITHINK_FUYAO',
    status: 'AVAILABLE',
    interval: '1d',
    retrieved_at: '2026-11-04T09:30:01+08:00',
    volume_unit: '股',
    amount_unit: '原币',
    currency: 'CNY',
    coverage: 'UNKNOWN',
    source_revision: REVISION,
    source_revision_status: 'TRACKED',
  },
  missing: [],
  cache: { written: 0, duplicates: 0 },
  cache_status: 'NOT_STORED',
  cache_reason_code: 'HITHINK_MANUAL_READ_NOT_CACHED',
  model_input_authorized: false,
  paper_data_eligible: false,
  execution_authority: false,
});
await requestPromise;

const rendered = textContent(nodes.get('configured-history-result'));
assert.match(rendered, /规范日线条数：2/);
assert.match(rendered, /请求区间：2026-10-01 至 2026-10-19/);
assert.match(rendered, /返回数据区间：2026-10-09 至 2026-10-19/);
assert.match(rendered, /服务端来源：HITHINK_FINANCE_API/);
assert.match(rendered, /来源时间：2026-11-04T09:30:01\+08:00/);
assert.match(rendered, /单位：成交量 股、成交额 原币（CNY 计价）/);
assert.match(rendered, /每行日期为交易日数据时间/);
assert.match(rendered, /覆盖状态：未知（本次未与交易日历交叉核对）/);
assert.match(rendered, /模型输入授权：未授予/);
assert.match(rendered, /Paper 数据资格：未获资格/);
assert.match(rendered, /执行授权：未授予/);
assert.match(rendered, /原回测源隔离缓存：未写入/);
assert.match(rendered, /HITHINK_MANUAL_READ_NOT_CACHED/);
assert.match(statusText(), /HiThink 为手动只读日线，本次未写入原回测缓存/);
assert.doesNotMatch(statusText(), /来源配置版本与本次请求不一致|格式未识别/);

// Client-side bounds: no Beijing coverage, no 1m, no longer than 366 days.
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'HITHINK_FINANCE_API', symbol: '830001.BJ',
  start: '2026-10-01', end: '2026-10-19',
}), /CONFIGURED_HISTORY_SYMBOL_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'HITHINK_FINANCE_API', symbol: '600519.SH',
  start: '2026-10-01', end: '2026-10-19', interval: '1m',
}), /CONFIGURED_MINUTE_PROVIDER_UNSUPPORTED/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'HITHINK_FINANCE_API', symbol: '600519.SH',
  start: '2025-01-01', end: '2026-01-02',
}), /CONFIGURED_HISTORY_DATE_RANGE_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'NOT_A_SOURCE', symbol: '600519.SH',
  start: '2026-10-01', end: '2026-10-19',
}), /CONFIGURED_HISTORY_PROVIDER_INVALID/);
assert.equal(buildConfiguredHistoryRequest({
  providerId: 'HITHINK_FINANCE_API', symbol: '600519.sh',
  start: '2026-10-01', end: '2026-10-19',
}).symbol, '600519.SH');
assert.equal(calls.length, 1, 'client-side validation never issues a request');

// Server-side failures display stable codes and never any credential text.
const deniedPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 2);
calls[1].reject({
  status: 403,
  code: 'HITHINK_UPSTREAM_CODE_2001',
  body: { code: 'HITHINK_UPSTREAM_CODE_2001', 'X-api-key': 'do-not-display' },
});
await deniedPromise;
assert.match(statusText(), /HITHINK_UPSTREAM_CODE_2001/);
assert.doesNotMatch(statusText(), /do-not-display|api_key/);

const missingKeyPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 3);
calls[2].reject({ status: 400, body: { error_code: 'HITHINK_FINANCE_API_CREDENTIALS_MISSING' } });
await missingKeyPromise;
assert.match(statusText(), /HITHINK_FINANCE_API_CREDENTIALS_MISSING/);
assert.doesNotMatch(statusText(), /do-not-display/);

// Source-selection error states stay explicit and leak nothing.
binding.updateSources([hithink({ credential_configured: { api_key: false } })], true);
assert.equal(provider.children.length, 1, 'a HiThink binding without a saved key is not selectable');
assert.equal(provider.children[0].value, '');
assert.match(statusText(), /未发现带已保存凭据的 TuShare \/ iFinD \/ HiThink 配置/);
binding.updateSources([hithink({ configuration_error: 'private-error-token' })], true);
assert.match(statusText(), /配置或凭据状态无法读取/);
assert.doesNotMatch(statusText(), /private-error-token/);
assert.equal(calls.length, 3, 'catalog error states never trigger a request');

console.log('configured hithink history Settings UI contracts passed');
