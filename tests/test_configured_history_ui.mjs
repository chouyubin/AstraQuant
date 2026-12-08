// Focused Settings UI contract for explicitly fetching configured daily history.

import assert from 'node:assert/strict';
import fs from 'node:fs';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');
const settingsPage = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8');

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

const { bindConfiguredHistory, buildConfiguredHistoryRequest } = await import('../src/aq_next/static/js/configured-history.js');
const calls = [];
let respond;
const binding = bindConfiguredHistory({
  postRequest: (path, payload, options) => new Promise((resolve, reject) => {
    calls.push({ path, payload, options, resolve, reject });
  }),
});
assert.ok(binding);
binding.setAccountContext({ accountId: 'configured-history-fixture', generation: 1 });
assert.equal(calls.length, 0, 'mounting the panel makes no provider request');

function source(provider_id, overrides = {}) {
  return {
    provider_id,
    display_name: provider_id === 'TUSHARE' ? 'TuShare Pro' : '同花顺 iFinD',
    base_url: 'https://provider.example.invalid',
    connection_mode: 'http',
    auth_mode: provider_id === 'TUSHARE' ? 'token' : 'access_token',
    credential_configured: provider_id === 'TUSHARE' ? { token: true } : { access_token: false },
    credential_fields: provider_id === 'TUSHARE' ? ['token'] : ['access_token'],
    ...overrides,
  };
}

binding.updateSources([source('TUSHARE', { token: 'must-not-display' }), source('IFIND')], true);
assert.equal(calls.length, 0, 'receiving the source catalog does not fetch data');
const provider = nodes.get('configured-history-provider');
assert.deepEqual(provider.children.map((item) => item.value), ['', 'TUSHARE'],
  'only sources with server-reported stored credentials are selectable');
assert.doesNotMatch(provider.children.map((item) => item.textContent).join(' '), /must-not-display/);
binding.updateSources([
  source('TUSHARE', { configuration_error: 'private-error-token' }),
  source('IFIND', { credential_configured: { access_token: false } }),
], true);
assert.match(textContent(nodes.get('configured-history-status')), /配置或凭据状态无法读取/);
assert.doesNotMatch(textContent(nodes.get('configured-history-status')), /private-error-token/);
assert.equal(calls.length, 0, 'unreadable credentials never trigger a fetch');
binding.updateSources([source('TUSHARE', { token: 'must-not-display' })], true);

provider.value = 'TUSHARE';
await provider.fire('change');
assert.equal(calls.length, 0, 'switching the source does not contact the provider');
nodes.get('configured-history-symbol').value = '600000.SH';
nodes.get('configured-history-start').value = '2026-01-01';
nodes.get('configured-history-end').value = '2026-01-31';
await nodes.get('configured-history-symbol').fire('input');
await nodes.get('configured-history-start').fire('input');
await nodes.get('configured-history-end').fire('input');
assert.equal(calls.length, 0, 'editing request fields does not contact the provider');
assert.equal(nodes.get('configured-history-fetch').disabled, false);

const requestPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 1, 'only explicit submit starts the history request');
assert.equal(calls[0].path, '/api/workbench/configured_history_fetch');
assert.deepEqual(calls[0].payload, {
  provider_id: 'TUSHARE', symbol: '600000.SH', start: '2026-01-01', end: '2026-01-31', adjust: 'raw',
});
assert.equal('token' in calls[0].payload, false, 'provider credentials never cross the UI request boundary');
assert.equal(calls[0].options.timeoutMs, 90_000);

calls[0].resolve({
  provider_id: 'TUSHARE',
  symbol: '600000.SH',
  adjust: 'raw',
  rows: [
    { date: '2026-01-02', open: 10, high: 10.2, low: 9.8, close: 10.1,
      volume: 100, amount: 1010, provider_id: 'TUSHARE', fetched_at: '2026-02-01T00:00:00Z' },
    { date: '2026-01-30', open: 11, high: 11.2, low: 10.8, close: 11.1,
      volume: 200, amount: 2210, provider_id: 'TUSHARE', fetched_at: '2026-02-01T00:00:00Z' },
  ],
  source: { provider_id: 'TUSHARE', status: 'AVAILABLE', retrieved_at: '2026-02-01T00:00:00Z' },
  missing: [],
  cache: { written: 2, duplicates: 0 },
  cache_status: 'STORED',
  cache_reason_code: null,
  paper_data_eligible: false,
  execution_authority: false,
});
await requestPromise;
const rendered = textContent(nodes.get('configured-history-result'));
assert.match(rendered, /规范日线条数：2/);
assert.match(rendered, /请求区间：2026-01-01 至 2026-01-31/);
assert.match(rendered, /实际数据日期范围：2026-01-02 至 2026-01-30/);
assert.match(rendered, /本次查询返回所选来源的日线数据，不代表实时行情/);
assert.match(rendered, /本操作独立查询并展示所选来源的日线数据/);
assert.match(rendered, /2026-02-01T00:00:00Z/);
assert.match(rendered, /原回测源隔离缓存：服务端报告已存储/);
assert.match(rendered, /Paper 数据资格：未获资格/);
assert.match(rendered, /执行授权：未授予/);
assert.match(textContent(nodes.get('configured-history-status')), /日线查询已返回并显示服务端缓存状态/);
function findElement(element, tag) {
  if (!element || typeof element !== 'object') return null;
  if (element.tag === tag) return element;
  for (const child of element.children || []) {
    const found = findElement(child, tag);
    if (found) return found;
  }
  return null;
}
assert.equal(findElement(nodes.get('configured-history-result'), 'a'), null);
assert.doesNotMatch(rendered, /历史回测入口|回测入口是否可选/);
assert.doesNotMatch(rendered, /must-not-display|token/);

assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'TUSHARE', symbol: '600000.SH', start: '2026-02-01', end: '2026-01-01',
}), /CONFIGURED_HISTORY_DATE_RANGE_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'IFIND', symbol: '600000.SH', start: '2026-02-30', end: '2026-03-01',
}), /CONFIGURED_HISTORY_DATE_RANGE_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'TUSHARE', symbol: '600000.SH', start: '2026-01-01', end: '2027-01-02',
}), /CONFIGURED_HISTORY_DATE_RANGE_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'IFIND', symbol: '830001.BJ', start: '2026-01-01', end: '2026-01-02',
}), /CONFIGURED_HISTORY_SYMBOL_INVALID/);
assert.equal(buildConfiguredHistoryRequest({
  providerId: 'TUSHARE', symbol: '600000.sh', start: '2026-01-01', end: '2026-01-02',
}).symbol, '600000.SH');

binding.updateSources([source('IFIND', { credential_configured: { access_token: true } })], true);
assert.equal(provider.value, 'IFIND');
assert.equal(calls.length, 1, 'catalog refresh and source switch do not retrigger a fetch');
assert.match(textContent(nodes.get('configured-history-status')), /只有点击获取按钮才会请求服务端/);
await provider.fire('change');
const ifindPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 2, 'iFinD is also fetched only after an explicit submit');
assert.deepEqual(calls[1].payload, {
  provider_id: 'IFIND', symbol: '600000.SH', start: '2026-01-01', end: '2026-01-31', adjust: 'raw',
});
calls[1].resolve({
  provider_id: 'IFIND', symbol: '600000.SH', adjust: 'raw',
  rows: [{ date: '2026-01-02', open: 10, high: 10.5, low: 9.5, close: 10.1,
    volume: null, amount: null, provider_id: 'IFIND', fetched_at: '2026-02-01T00:00:00Z' }],
  source: { provider_id: 'IFIND', status: 'AVAILABLE', retrieved_at: '2026-02-01T00:00:00Z' },
  missing: [
    { provider_id: 'IFIND', field: 'volume', code: 'IFIND_DAILY_VOLUME_INDICATOR_AND_UNIT_UNDOCUMENTED' },
    { provider_id: 'IFIND', field: 'amount', code: 'IFIND_DAILY_AMOUNT_INDICATOR_AND_UNIT_UNDOCUMENTED' },
  ],
  cache: { written: 0, duplicates: 0 },
  cache_status: 'NOT_STORED',
  cache_reason_code: 'IFIND_VOLUME_AMOUNT_UNVERIFIED',
  paper_data_eligible: false,
  execution_authority: false,
});
await ifindPromise;
const ifindRendered = textContent(nodes.get('configured-history-result'));
assert.match(ifindRendered, /完整成交回测字段：不完整（volume、amount 缺失或无效）/);
assert.match(ifindRendered, /IFIND_VOLUME_AMOUNT_UNVERIFIED/);
assert.match(ifindRendered, /volume · IFIND_DAILY_VOLUME_INDICATOR_AND_UNIT_UNDOCUMENTED/);
assert.match(ifindRendered, /amount · IFIND_DAILY_AMOUNT_INDICATOR_AND_UNIT_UNDOCUMENTED/);
assert.match(textContent(nodes.get('configured-history-status')), /未写入原回测缓存/);
assert.match(ifindRendered, /不可视为已可用的完整成交回测数据/);

binding.updateSources([source('TUSHARE')], true);
const deniedPromise = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 3);
calls[2].reject({ status: 403, code: 'TUSHARE_PROVIDER_REJECTED',
  body: { code: 'TUSHARE_PROVIDER_REJECTED', token: 'do-not-display' } });
await deniedPromise;
assert.match(textContent(nodes.get('configured-history-status')), /TUSHARE_PROVIDER_REJECTED/);
assert.doesNotMatch(textContent(nodes.get('configured-history-status')), /do-not-display|token/);
// Scope disclosure on the static page: which interval/adjust/domain scope is
// actually offered today, and that unverified volume/amount stay missing
// instead of being zero-filled.
assert.match(html, /iFinD 一分钟（开始和结束日期需相同）/);
assert.match(html, /RAW · 不复权/);
assert.match(html, /数据域是来源目录的声明/);
assert.match(html, /成交量、成交额单位未确认时保留缺失/);
assert.match(settingsPage, /bindConfiguredHistory/);
assert.match(settingsPage, /updateSources\(dataSourceRecords, dataSourceCatalogReady\)/);

console.log('configured history Settings UI contracts passed');
