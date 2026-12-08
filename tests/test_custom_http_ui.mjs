import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');
const page = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8');
const moduleText = fs.readFileSync('src/aq_next/static/js/custom-http-data.js', 'utf8');
const api = fs.readFileSync('src/aq_next/static/js/api.js', 'utf8');
const ids = [...html.matchAll(/id="(custom-http-[^"]+)"/g)].map((match) => match[1]);

class Element {
  constructor(tag = '') {
    this.tag = tag;
    this.value = '';
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.children = [];
    this.handlers = {};
    this.textContent = '';
    this.className = '';
  }
  addEventListener(type, handler) { (this.handlers[type] ||= []).push(handler); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  async fire(type, event = {}) {
    const actual = { preventDefault() {}, ...event };
    for (const handler of this.handlers[type] || []) await handler(actual);
  }
}

function makeConfig(overrides = {}) {
  return {
    base_url: 'https://feed.example.invalid',
    path: '/v1/bars',
    method: 'GET',
    auth_mode: 'bearer',
    auth_header: 'X-api-key',
    timeout_seconds: 10,
    records_path: 'data.items',
    field_mapping: {
      symbol: 's', timestamp: 'bar.time', open: 'bar.o', high: 'bar.h',
      low: 'bar.l', close: 'bar.c', volume: 'bar.v',
    },
    timestamp_unit: 'ISO8601',
    timezone: 'Asia/Shanghai',
    price_unit: 'CNY_PER_SHARE',
    volume_unit: 'SHARES',
    max_response_bytes: 262144,
    max_records: 500,
    ...overrides,
  };
}

function configured(config = makeConfig(), credentials = true) {
  return { state: 'CONFIGURED', configuration: config, credentials_configured: credentials,
    paper_data_eligible: false, execution_authority: false };
}

function readResponse(overrides = {}) {
  return {
    records: [{
      symbol: '600000.SH', timestamp: '2026-10-19T01:30:00Z',
      open: 10, high: 11, low: 9, close: 10.5, volume: 1200, missing_fields: [],
    }],
    source: {
      origin: 'https://feed.example.invalid',
      url_without_secrets: 'https://feed.example.invalid/v1/bars',
    },
    missing: [],
    replay_save_token: 'opaque-test-save-token',
    paper_data_eligible: false,
    execution_authority: false,
    ...overrides,
  };
}

function replayDatasetResponse() {
  return {
    dataset: {
      dataset_id: 'mrd_0123456789abcdef0123456789abcdef',
      label: '600000 分钟数据 2026-10-19',
      symbols: ['600000.SH'],
      start_date: '2026-10-19',
      end_date: '2026-10-19',
      bar_count: 1,
      evidence_class: 'USER_CONFIGURED_LOCAL_MINUTE_REPLAY',
      paper_data_eligible: false,
    },
    paper_data_eligible: false,
    execution_authority: false,
  };
}

function harness(responder) {
  const nodes = new Map();
  for (const id of ids) nodes.set(id, Object.assign(new Element(), { id }));
  const calls = [];
  let key = 0;
  const document = {
    getElementById: (id) => nodes.get(id) || null,
    createElement: (tag) => new Element(tag),
  };
  const context = {
    console, URL, AbortController, document,
    post: async (path, payload, options) => {
      const call = { path, payload, options };
      calls.push(call);
      return responder(call, calls.length - 1);
    },
    newCommandKey: () => 'custom-http-command-' + (++key),
  };
  vm.createContext(context);
  const executable = moduleText
    .replace(/^import \{ newCommandKey, post \} from '\.\/api\.js';\s*$/m, '')
    .replace(/^export /gm, '');
  vm.runInContext(executable + '\nthis.bindCustomHttpData = bindCustomHttpData;', context);
  const binding = context.bindCustomHttpData();
  return { binding, calls, node: (id) => nodes.get(id) };
}

function setNewDraft(h, { auth = 'NONE', base = 'https://feed.example.invalid', path = '/v1/bars' } = {}) {
  h.node('custom-http-url').value = base;
  h.node('custom-http-path').value = path;
  h.node('custom-http-auth-type').value = auth;
  for (const [target, value] of Object.entries({
    symbol: 's', timestamp: 'bar.time', open: 'bar.o', high: 'bar.h',
    low: 'bar.l', close: 'bar.c', volume: 'bar.v',
  })) h.node('custom-http-map-' + target).value = value;
}

function assertJsonEqual(actual, expected) {
  assert.equal(JSON.stringify(actual), JSON.stringify(expected));
}

function allText(element) {
  return [element?.textContent || '', ...(element?.children || []).map(allText)].join(' ');
}

async function load(h) { await h.binding.initialLoad; return h; }

test('mount reads only profile status, follows the Data DTO, and never echoes a stored secret', async () => {
  const h = harness(async () => configured(makeConfig(), true));
  await load(h);
  assert.deepEqual(h.calls.map((call) => call.path), ['/api/workbench/custom_http_status']);
  assertJsonEqual(h.calls[0].payload, {});
  assert.equal(h.node('custom-http-credential-value').value, '');
  assert.match(h.node('custom-http-credential-status').textContent, /不会回显/);
  assert.equal(h.node('custom-http-read').disabled, false);
  assert.match(h.node('custom-http-badge').textContent, /未验证/);
  assert.equal(h.node('custom-http-read-status').textContent, '');
});

test('save sends the exact nested DTO and retains a credential when the endpoint path changes', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : configured(makeConfig({ path: '/v2/bars' }), true));
  await load(h);
  h.node('custom-http-path').value = '/v2/bars';
  await h.node('custom-http-path').fire('input');
  await h.node('custom-http-form').fire('submit');
  const save = h.calls[1];
  assert.equal(save.path, '/api/workbench/custom_http_save');
  assert.equal(save.payload.configuration.path, '/v2/bars');
  assertJsonEqual(save.payload.credentials, {});
  assert.equal(save.payload.clear_credentials, false);
  assert.equal(save.options.preserveCommandKey, true);
  assert.deepEqual(Object.keys(save.payload).sort(), ['clear_credentials', 'command_key', 'configuration', 'credentials']);
  assert.deepEqual(Object.keys(save.payload.configuration).sort(), [
    'auth_header', 'auth_mode', 'base_url', 'field_mapping', 'max_records',
    'max_response_bytes', 'method', 'path', 'price_unit', 'records_path',
    'timeout_seconds', 'timestamp_unit', 'timezone', 'volume_unit',
  ]);
  assert.equal(h.node('custom-http-credential-value').value, '');
});

test('new Bearer credentials use the protected token DTO; explicit clear is separate', async () => {
  const h = harness(async ({ path, payload }) => path.endsWith('_status')
    ? { state: 'NOT_CONFIGURED', configuration: null, credentials_configured: false,
        paper_data_eligible: false, execution_authority: false }
    : configured(makeConfig(), !payload.clear_credentials));
  await load(h);
  setNewDraft(h, { auth: 'BEARER' });
  h.node('custom-http-credential-value').value = 'user-entered-secret';
  await h.node('custom-http-auth-type').fire('change');
  await h.node('custom-http-form').fire('submit');
  const save = h.calls[1];
  assertJsonEqual(save.payload.credentials, { token: 'user-entered-secret' });
  assert.equal(save.payload.clear_credentials, false);
  assert.equal(Object.hasOwn(save.payload, 'credential_value'), false);
  assert.equal(save.payload.configuration.auth_mode, 'bearer');
  assert.equal(h.node('custom-http-credential-value').value, '');

  h.node('custom-http-clear-credential').checked = true;
  await h.node('custom-http-clear-credential').fire('change');
  await h.node('custom-http-form').fire('submit');
  assertJsonEqual(h.calls[2].payload.credentials, {});
  assert.equal(h.calls[2].payload.clear_credentials, true);
  assert.equal(h.node('custom-http-read').disabled, true);
});

test('changing a credential binding requires reentry or explicit clear', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : configured(makeConfig({ base_url: 'https://other.example.invalid' }), true));
  await load(h);
  h.node('custom-http-url').value = 'https://other.example.invalid';
  await h.node('custom-http-url').fire('input');
  await h.node('custom-http-form').fire('submit');
  assert.equal(h.calls.length, 1);
  assert.match(h.node('custom-http-status').textContent, /CUSTOM_HTTP_CREDENTIAL_REENTRY_REQUIRED/);
});

test('try-fetch sends the method-specific request and renders actual mapped records safely', async () => {
  const h = harness(async ({ path }) => {
    if (path.endsWith('_status')) return configured(makeConfig(), true);
    return readResponse();
  });
  await load(h);
  h.node('custom-http-read-request').value = '{"symbol":"600000.SH","params":{"limit":1}}';
  await h.node('custom-http-read').fire('click');
  const visible = allText(h.node('custom-http-preview')) + h.node('custom-http-read-status').textContent;
  assert.equal(h.calls[1].path, '/api/workbench/custom_http_read');
  assertJsonEqual(h.calls[1].payload, { request: { symbol: '600000.SH', params: { limit: 1 } } });
  assert.match(visible, /feed\.example\.invalid/);
  assert.match(visible, /600000\.SH/);
  assert.match(visible, /2026-10-19T01:30/);
  assert.match(visible, /实际返回 1 条记录/);
  assert.match(visible, /不授予 Paper 资格/);
  assert.doesNotMatch(visible, /Paper 资格：已获得/);
  assert.equal(h.node('custom-http-replay-save').disabled, true);
});

test('partial records show the service missing-field metadata beside actual samples', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : {
      records: [{
        symbol: '600000.SH', timestamp: '2026-10-19T01:30:00Z',
        open: 10, high: 11, low: 9, volume: 1200, missing_fields: ['close'],
      }],
      source: { origin: 'https://feed.example.invalid' },
      missing: [{ record_index: 0, fields: ['close'] }],
      paper_data_eligible: false, execution_authority: false,
    });
  await load(h);
  await h.node('custom-http-read').fire('click');
  const visible = allText(h.node('custom-http-preview')) + h.node('custom-http-read-status').textContent;
  assert.match(visible, /实际返回 1 条记录/);
  assert.match(visible, /缺少字段：close/);
  assert.match(h.node('custom-http-read-status').className, /is-error/);
  assert.equal(h.node('custom-http-preview').children.length, 3);
  assert.equal(h.node('custom-http-replay-save').disabled, true);
  assert.doesNotMatch(visible, /Paper 资格：已获得/);
});

test('a complete token-bearing result saves once and shows the real dataset id and backtest entry', async () => {
  const h = harness(async ({ path }) => {
    if (path.endsWith('_status')) return configured(makeConfig(), true);
    if (path.endsWith('_read')) return readResponse();
    if (path.endsWith('_import_replay')) return replayDatasetResponse();
    throw new Error('unexpected route');
  });
  await load(h);
  await h.node('custom-http-read').fire('click');
  assert.equal(h.node('custom-http-replay-save').disabled, true);
  h.node('custom-http-replay-label').value = '600000 分钟数据 2026-10-19';
  h.node('custom-http-replay-timestamp-basis').value = 'START';
  await h.node('custom-http-replay-label').fire('input');
  await h.node('custom-http-replay-timestamp-basis').fire('change');
  assert.equal(h.node('custom-http-replay-save').disabled, false);
  await h.node('custom-http-replay-save').fire('click');
  assert.equal(h.calls[2].path, '/api/workbench/custom_http_import_replay');
  assertJsonEqual(h.calls[2].payload, {
    replay_save_token: 'opaque-test-save-token',
    label: '600000 分钟数据 2026-10-19',
    timestamp_basis: 'START',
  });
  const visible = allText(h.node('custom-http-replay-save-status'))
    + allText(h.node('custom-http-replay-dataset'));
  assert.match(visible, /mrd_0123456789abcdef0123456789abcdef/);
  assert.match(visible, /打开模拟页面/);
  assert.doesNotMatch(visible, /opaque-test-save-token/);
  assert.equal(h.node('custom-http-replay-save').disabled, true);
  const link = h.node('custom-http-replay-dataset').children.find((node) => node.tag === 'a');
  assert.equal(link.href, '/simulation.html');
  await h.node('custom-http-replay-save').fire('click');
  assert.equal(h.calls.length, 3, 'a completed save is never repeated with the same token');
});

test('missing replay token or unsupported units keep dataset save unavailable', async () => {
  const noToken = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : readResponse({ replay_save_token: '' }));
  await load(noToken);
  await noToken.node('custom-http-read').fire('click');
  noToken.node('custom-http-replay-label').value = 'complete bars';
  noToken.node('custom-http-replay-timestamp-basis').value = 'END';
  await noToken.node('custom-http-replay-label').fire('input');
  await noToken.node('custom-http-replay-timestamp-basis').fire('change');
  assert.equal(noToken.node('custom-http-replay-save').disabled, true);
  assert.match(noToken.node('custom-http-replay-save-status').textContent, /未提供 replay_save_token/);

  const unsupported = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig({ volume_unit: 'CONTRACTS' }), true)
    : readResponse());
  await load(unsupported);
  await unsupported.node('custom-http-read').fire('click');
  unsupported.node('custom-http-replay-label').value = 'unsupported volume';
  unsupported.node('custom-http-replay-timestamp-basis').value = 'START';
  await unsupported.node('custom-http-replay-label').fire('input');
  await unsupported.node('custom-http-replay-timestamp-basis').fire('change');
  assert.equal(unsupported.node('custom-http-replay-save').disabled, true);
  assert.match(unsupported.node('custom-http-replay-save-status').textContent, /SHARES 或 LOTS/);
});

test('editing saved HTTP configuration invalidates the current read token and sample', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : readResponse());
  await load(h);
  await h.node('custom-http-read').fire('click');
  h.node('custom-http-replay-label').value = 'sample';
  h.node('custom-http-replay-timestamp-basis').value = 'END';
  await h.node('custom-http-replay-label').fire('input');
  await h.node('custom-http-replay-timestamp-basis').fire('change');
  assert.equal(h.node('custom-http-replay-save').disabled, false);
  h.node('custom-http-path').value = '/changed';
  await h.node('custom-http-path').fire('input');
  assert.equal(h.node('custom-http-replay-save').disabled, true);
  assert.equal(h.node('custom-http-preview').children.length, 0);
  assert.match(h.node('custom-http-read-status').textContent, /之前的试取数结果已失效/);
});

test('unknown dataset-save result is not retried until a new read supplies another token', async () => {
  let reads = 0;
  const h = harness(async ({ path }) => {
    if (path.endsWith('_status')) return configured(makeConfig(), true);
    if (path.endsWith('_read')) {
      reads += 1;
      return readResponse({ replay_save_token: 'one-shot-' + reads });
    }
    throw new TypeError('network result unknown');
  });
  await load(h);
  await h.node('custom-http-read').fire('click');
  h.node('custom-http-replay-label').value = 'unknown result';
  h.node('custom-http-replay-timestamp-basis').value = 'END';
  await h.node('custom-http-replay-label').fire('input');
  await h.node('custom-http-replay-timestamp-basis').fire('change');
  await h.node('custom-http-replay-save').fire('click');
  assert.match(h.node('custom-http-replay-save-status').textContent, /结果未知/);
  assert.equal(h.node('custom-http-replay-save').disabled, true);
  await h.node('custom-http-replay-save').fire('click');
  assert.equal(h.calls.filter((call) => call.path.endsWith('_import_replay')).length, 1);
  await h.node('custom-http-read').fire('click');
  assert.equal(reads, 2);
  assert.equal(h.node('custom-http-replay-save').disabled, false);
  assert.match(h.node('custom-http-replay-save-status').textContent, /当前完整试取数结果可保存/);
});

test('POST try-fetch wraps a JSON object as the request body', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig({ method: 'POST' }), true)
    : { records: [], source: { origin: 'https://feed.example.invalid' }, missing: [] });
  await load(h);
  h.node('custom-http-read-request').value = '{"symbol":"000001.SZ"}';
  await h.node('custom-http-read').fire('click');
  assertJsonEqual(h.calls[1].payload, { request: { body: { symbol: '000001.SZ' } } });
});

test('backend missing fields and source errors remain visible without a success preview', async () => {
  const h = harness(async ({ path }) => path.endsWith('_status')
    ? configured(makeConfig(), true)
    : {
      error_code: 'CUSTOM_HTTP_TRANSPORT_FAILED',
      source: { origin: 'https://feed.example.invalid' },
      missing: [{ record_index: 0, fields: ['close'] }],
    });
  await load(h);
  await h.node('custom-http-read').fire('click');
  const status = h.node('custom-http-read-status');
  assert.match(status.textContent, /CUSTOM_HTTP_TRANSPORT_FAILED/);
  assert.match(status.textContent, /close/);
  assert.match(status.textContent, /feed\.example\.invalid/);
  assert.match(status.className, /is-error/);
  assert.equal(h.node('custom-http-preview').children.length, 0);
});

test('failed status loading stays fail-closed and does not permit save or fetch', async () => {
  const h = harness(async () => { throw Object.assign(new Error('network'), { code: 'HOST_UNAVAILABLE' }); });
  await load(h);
  assert.equal(h.node('custom-http-save').disabled, true);
  assert.equal(h.node('custom-http-read').disabled, true);
  assert.equal(h.node('custom-http-url').disabled, true);
  assert.match(h.node('custom-http-status').textContent, /HOST_UNAVAILABLE/);
  assert.equal(h.calls.length, 1);
});

test('network-unknown save retry reuses its command key until the draft changes', async () => {
  let saves = 0;
  const h = harness(async ({ path }) => {
    if (path.endsWith('_status')) return { state: 'NOT_CONFIGURED', configuration: null, credentials_configured: false };
    saves += 1;
    if (saves === 1) throw new TypeError('network outcome unknown');
    return configured(makeConfig({ auth_mode: 'none' }), false);
  });
  await load(h);
  setNewDraft(h);
  await h.node('custom-http-path').fire('input');
  await h.node('custom-http-form').fire('submit');
  const firstKey = h.calls[1].payload.command_key;
  assert.match(h.node('custom-http-status').textContent, /结果未知/);
  await h.node('custom-http-form').fire('submit');
  assert.equal(h.calls[2].payload.command_key, firstKey);
  assert.equal(h.node('custom-http-credential-value').value, '');
});

test('changing the draft after an unknown save creates a new command key', async () => {
  const h = harness(async ({ path }) => {
    if (path.endsWith('_status')) return { state: 'NOT_CONFIGURED', configuration: null, credentials_configured: false };
    throw new TypeError('network outcome unknown');
  });
  await load(h);
  setNewDraft(h);
  await h.node('custom-http-path').fire('input');
  await h.node('custom-http-form').fire('submit');
  const firstKey = h.calls[1].payload.command_key;
  h.node('custom-http-path').value = '/v2/bars';
  await h.node('custom-http-path').fire('input');
  await h.node('custom-http-form').fire('submit');
  assert.notEqual(h.calls[2].payload.command_key, firstKey);
});

test('settings mounts the module and uses the shared CSRF-aware POST helper', () => {
  assert.match(page, /import \{ bindCustomHttpData \} from '\.\.\/custom-http-data\.js';/);
  assert.match(page, /bindCustomHttpData\(\)/);
  assert.match(moduleText, /from '\.\/api\.js'/);
  assert.match(api, /'X-AQN-CSRF': getCsrfToken\(\)/);
  assert.match(api, /__AQN_TOKEN/);
  assert.match(moduleText, /custom_http_import_replay/);
  for (const required of ['custom-http-url', 'custom-http-path', 'custom-http-method',
    'custom-http-auth-type', 'custom-http-credential-value', 'custom-http-clear-credential',
    'custom-http-record-path', 'custom-http-timeout-seconds', 'custom-http-max-response-bytes',
    'custom-http-max-records', 'custom-http-map-timestamp', 'custom-http-time-unit',
    'custom-http-timezone', 'custom-http-price-unit', 'custom-http-volume-unit',
    'custom-http-read-request', 'custom-http-replay-label', 'custom-http-replay-timestamp-basis',
    'custom-http-replay-save', 'custom-http-replay-save-status', 'custom-http-replay-dataset']) {
    assert.equal(ids.filter((id) => id === required).length, 1, required + ' must appear exactly once');
  }
  assert.equal(new Set(ids).size, ids.length, 'custom HTTP control IDs must be unique');
});
