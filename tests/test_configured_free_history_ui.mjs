// Focused Settings UI contract for credential-free real daily queries.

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
binding.setAccountContext({ accountId: 'configured-free-fixture', generation: 1 });
assert.equal(calls.length, 0, 'mounting the panel makes no provider request');

const REVISION = 'dsr_' + 'd'.repeat(32);

function source(provider_id, overrides = {}) {
  const free = ['EFINANCE', 'AKSHARE', 'BAOSTOCK'].includes(provider_id);
  return {
    provider_id,
    display_name: provider_id === 'EFINANCE' ? '东方财富行情'
      : provider_id === 'AKSHARE' ? 'AKShare' : provider_id === 'BAOSTOCK' ? 'BaoStock' : 'TuShare Pro',
    base_url: provider_id === 'EFINANCE' ? 'https://push2his.eastmoney.com'
      : provider_id === 'AKSHARE' ? 'local://akshare' : provider_id === 'BAOSTOCK' ? 'local://baostock' : 'https://api.tushare.pro',
    connection_mode: ['AKSHARE', 'BAOSTOCK'].includes(provider_id) ? 'sdk' : 'http',
    auth_mode: free ? 'none' : 'token',
    credential_fields: free ? [] : ['token'],
    credential_configured: free ? {} : { token: true },
    source_revision: free ? REVISION : 'dsr_' + 'e'.repeat(32),
    source_revision_status: 'TRACKED',
    ...overrides,
  };
}

const provider = nodes.get('configured-history-provider');
const interval = nodes.get('configured-history-interval');

// Catalog receipt is read-only: free sources join the directory without a Key,
// remain selectable, and never auto-dispatch.
binding.updateSources([
  source('EFINANCE'),
  source('AKSHARE'),
  source('BAOSTOCK'),
  source('TUSHARE'),
], true);
assert.deepEqual(
  provider.children.map((item) => item.value),
  ['', 'EFINANCE', 'AKSHARE', 'BAOSTOCK', 'TUSHARE'],
  'credential-free EF/AK sources are selectable beside the legacy source',
);
assert.equal(calls.length, 0, 'receiving the source catalog does not fetch data');
assert.match(provider.children[1].textContent, /免费 · 无需凭据/);
assert.doesNotMatch(provider.children.map((item) => item.textContent).join(' '), /token|api_key/);

provider.value = 'EFINANCE';
await provider.fire('change');
assert.equal(calls.length, 0, 'switching to a free source does not contact the provider');
assert.equal(interval.disabled, true, 'free sources expose 1d only');
assert.equal(interval.value, '1d');
provider.value = 'BAOSTOCK';
await provider.fire('change');
assert.equal(calls.length, 0);
assert.equal(interval.disabled, true);
assert.equal(interval.value, '1d');
provider.value = 'EFINANCE';
await provider.fire('change');
assert.equal(nodes.get('configured-history-fetch').textContent, '查询真实日线');

nodes.get('configured-history-symbol').value = '600000.SH';
nodes.get('configured-history-start').value = '2025-09-22';
nodes.get('configured-history-end').value = '2025-09-24';
for (const id of ['configured-history-symbol', 'configured-history-start', 'configured-history-end']) {
  await nodes.get(id).fire('input');
}
assert.equal(nodes.get('configured-history-fetch').disabled, false);

const requestPromise = nodes.get('configured-history-form').fire('submit');
assert.match(textContent(nodes.get('configured-history-status')), /正在查询 EFINANCE .*日线（非实时）/);
assert.equal(calls.length, 1, 'only an explicit submit starts the free daily read');
assert.equal(calls[0].path, '/api/workbench/configured_history_fetch');
assert.deepEqual(calls[0].payload, {
  provider_id: 'EFINANCE',
  symbol: '600000.SH',
  start: '2025-09-22',
  end: '2025-09-24',
  adjust: 'raw',
  expected_source_revision: REVISION,
});
assert.equal('credentials' in calls[0].payload, false);
assert.equal('api_key' in calls[0].payload, false);
assert.equal(calls[0].options.timeoutMs, 90_000);

calls[0].resolve({
  provider_id: 'EFINANCE',
  symbol: '600000.SH',
  adjust: 'raw',
  rows: [{
    date: '2025-09-22', open: 10.0, high: 11.0, low: 9.0, close: 10.5,
    volume: 1234, amount: null, provider_id: 'EFINANCE',
    fetched_at: '2026-11-04T10:00:00+08:00',
  }],
  missing: [{
    provider_id: 'EFINANCE', date: '2025-09-22',
    field: 'amount', code: 'EFINANCE_AMOUNT_MISSING',
  }],
  source: {
    provider_id: 'EFINANCE',
    adapter_provider_id: 'efinance-eastmoney@0.5.9',
    provider_contract_id: 'efinance-eastmoney@0.5.9',
    contract_id: 'efinance-eastmoney@0.5.9',
    upstream: 'EASTMONEY',
    interval: '1d',
    adjust: 'raw',
    price_basis: 'RAW',
    volume_unit: '股',
    amount_unit: '元',
    currency: 'CNY',
    coverage: 'UNKNOWN',
    source_available_at: null,
    publication_status: 'UNKNOWN',
    read_mode: 'MANUAL_FREE',
    retrieved_at: '2026-11-04T10:00:00+08:00',
    source_revision: REVISION,
    source_revision_status: 'TRACKED',
  },
  missing_fields_note: undefined,
  paper_data_eligible: false,
  model_input_authorized: false,
  execution_authority: false,
  cache_written: false,
  cache: { written: 0, duplicates: 0 },
  cache_status: 'NOT_STORED',
  cache_reason_code: 'FREE_MANUAL_READ_NOT_CACHED',
  source_receipts: [],
});
await requestPromise;

const rendered = textContent(nodes.get('configured-history-result'));
assert.match(rendered, /规范日线条数：1/);
assert.match(rendered, /实际数据日期范围：2025-09-22 至 2025-09-22/);
assert.match(rendered, /本次查询返回所选来源的日线数据，不代表实时行情/);
assert.match(rendered, /不会自动启动回测或送入模型/);
assert.doesNotMatch(rendered, /历史回测入口/);
assert.match(rendered, /服务端来源：EFINANCE/);
assert.match(rendered, /适配器契约：efinance-eastmoney@0[.]5[.]9/);
assert.match(rendered, /上游：EASTMONEY/);
assert.match(rendered, /实际获取时间：2026-11-04T10:00:00\+08:00/);
assert.match(rendered, /来源发布时间：未知/);
assert.match(rendered, /不能把获取时间当发布时间/);
assert.match(rendered, /单位：成交量 股、成交额 元（CNY 计价）/);
assert.match(rendered, /覆盖状态：未知/);
assert.match(rendered, /模型输入授权：未授予/);
assert.match(rendered, /Paper 数据资格：未获资格/);
assert.match(rendered, /执行授权：未授予/);
assert.match(rendered, /原回测源隔离缓存：未写入/);
assert.match(rendered, /FREE_MANUAL_READ_NOT_CACHED/);
assert.match(rendered, /EFINANCE_AMOUNT_MISSING/);
assert.match(
  textContent(nodes.get('configured-history-status')),
  /免费真实日线查询已返回并显示/,
);
assert.doesNotMatch(
  textContent(nodes.get('configured-history-status')),
  /来源配置版本与本次请求不一致|格式未识别/,
);

// Client-side bounds keep free entries on 1d / RAW and the original range.
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'EFINANCE', symbol: '600000.SH',
  start: '2025-01-01', end: '2026-01-02',
}), /CONFIGURED_HISTORY_DATE_RANGE_INVALID/);
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'AKSHARE', symbol: '600000.SH',
  start: '2025-09-22', end: '2025-09-22', interval: '1m',
}), /CONFIGURED_MINUTE_PROVIDER_UNSUPPORTED/);
assert.equal(buildConfiguredHistoryRequest({
  providerId: 'AKSHARE', symbol: '830001.bj',
  start: '2025-09-22', end: '2025-09-24',
}).symbol, '830001.BJ');

// Stable failure text never displays injected upstream/environment content.
assert.equal(buildConfiguredHistoryRequest({
  providerId: 'BAOSTOCK', symbol: '600000.sh', start: '2025-09-22', end: '2025-09-24',
}).provider_id, 'BAOSTOCK');
assert.throws(() => buildConfiguredHistoryRequest({
  providerId: 'BAOSTOCK', symbol: '830001.bj', start: '2025-09-22', end: '2025-09-24',
}), /BAOSTOCK_EXCHANGE_UNSUPPORTED/);
const failed = nodes.get('configured-history-form').fire('submit');
assert.equal(calls.length, 2);
calls[1].reject({
  status: 400,
  body: { error_code: 'FREE_DATA_EMPTY', detail: 'private-upstream-body' },
});
await failed;
assert.match(textContent(nodes.get('configured-history-status')), /FREE_DATA_EMPTY/);
assert.doesNotMatch(textContent(nodes.get('configured-history-status')), /private-upstream-body/);

// Catalog error/empty states remain explicit and do not issue a request.
binding.updateSources([source('EFINANCE', { configuration_error: 'private-config-error' })], true);
assert.equal(provider.children.length, 1);
assert.equal(provider.children[0].value, '');
assert.match(textContent(nodes.get('configured-history-status')), /配置状态无法读取/);
assert.doesNotMatch(textContent(nodes.get('configured-history-status')), /private-config-error/);
assert.equal(calls.length, 2, 'catalog error states never trigger a request');

assert.match(html, /EFINANCE \/ AKSHARE \/ BAOSTOCK 是无凭据免费日线/);
assert.match(html, /仅支持 1d \/ RAW/);
assert.match(html, /不授予模型输入、Paper 或执行资格/);
assert.match(html, /实际获取时间与来源发布时间分别显示/);

console.log('configured free real daily query UI contracts passed');
