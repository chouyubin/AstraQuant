import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { registerHooks } from 'node:module';
import { serializeBacktestReport } from '../src/aq_next/static/js/backtest-report-export.js';
import { ROLE_OPTIONS, RESULT_OPTIONS, SEVERITY_OPTIONS } from '../src/aq_next/static/js/terminal/event_stream_store.js';
import {
  normalizeState,
  stoppedProfileHistoryAccountId,
} from '../src/aq_next/static/js/workbench-state.js';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);
const hooks = new Map([
  // These independent panels have their own tests. This history fixture does
  // not implement their DOM or network lifecycle.
  [new URL('js/account-review.js', staticRoot).href, 'export function mountAccountReview() { return null; }'],
  [new URL('js/strategy-summary.js', staticRoot).href, 'export function mountStrategySummary() { return null; }'],
  [new URL('js/minute-observation.js', staticRoot).href, 'export function mountMinuteObservation() { return null; }'],
  [new URL('js/app.js', staticRoot).href, 'export function onWorkbenchRefresh(fn) { globalThis.historyRefreshListeners.push(fn); }'],
  [new URL('js/state.js', staticRoot).href, 'export function getWorkbench() { return globalThis.historyWorkbench; }'],
  [new URL('js/components.js', staticRoot).href, 'export function notice(title, body) { globalThis.historyNotices.push({title, body}); }'],
]);
registerHooks({ load(url, context, nextLoad) {
  return hooks.has(url) ? { format: 'module', source: hooks.get(url), shortCircuit: true } : nextLoad(url, context);
} });

const elements = new Map();
class Element {
  constructor(tag) { this.tagName = tag; this.children = []; this.listeners = new Map(); this.style = {};
    this.value = ''; this.disabled = true; this.textContent = ''; this._innerHTML = ''; }
  get innerHTML() { return this._innerHTML; }
  set innerHTML(value) {
    this._innerHTML = String(value);
    for (const match of this._innerHTML.matchAll(/id="([^"]+)"/g)) {
      if (!elements.has(match[1])) elements.set(match[1], new Element('div'));
    }
  }
  append(...nodes) {
    for (const node of nodes) {
      node.parentElement = this;
      this.children.push(node);
    }
  }
  replaceChildren(...nodes) { this.children = nodes; this.textContent = ''; }
  addEventListener(name, fn) { this.listeners.set(name, fn); }
  removeAttribute(name) { delete this[name]; }
  remove() {
    if (!this.parentElement) return;
    this.parentElement.children = this.parentElement.children.filter((node) => node !== this);
    this.parentElement = null;
  }
  click() { if (this.tagName === 'a') globalThis.historyDownloads.push(this); return this.listeners.get('click')?.(); }
}
const html = fs.readFileSync(new URL('history.html', staticRoot), 'utf8');
for (const match of html.matchAll(/id="([^"]+)"/g)) elements.set(match[1], new Element('div'));
globalThis.document = { body: new Element('body'), getElementById: (id) => elements.get(id) ?? null,
  createElement: (tag) => new Element(tag), querySelector: () => null };
globalThis.location = { search: '', hash: '' };
globalThis.window = { __AQN_TOKEN: 'controlled-history-token', location, addEventListener() {} };
globalThis.historyRefreshListeners = [];
globalThis.historyRefresh = (state, error) => {
  globalThis.historyWorkbench = state;
  for (const callback of historyRefreshListeners) callback(state, error);
};
globalThis.historyWorkbench = { stage: 'ENGINEERING_VALIDATION', runtime: {
  ledger: { account_id: 'controlled-history-account', account_type: 'PAPER_SPOT', orders: {} },
} };
globalThis.historyNotices = [];
globalThis.historyDownloads = [];
const downloads = new Map();
const revoked = [];
URL.createObjectURL = (blob) => { const id = `blob:history-${downloads.size}`; downloads.set(id, blob); return id; };
URL.revokeObjectURL = (url) => revoked.push(url);
const requests = [];
let respond;
globalThis.fetch = async (url, options) => { requests.push({ url, options }); return respond(); };
await import(new URL('js/pages/history.js', staticRoot));
const $ = (id) => elements.get(id);
const treeText = (element) => [element.textContent, ...element.children.map((child) =>
  child instanceof Element ? treeText(child) : String(child))].join(' ');

function completedStoppedRestoreState(accountId = 'restored-cash-account') {
  const profileRestore = {
    marker_status: 'COMPLETED', execution_blocked: true, activation_authorized: false,
    runtime_state: 'STOPPED', completion_id: 'restore-completion-1', migration_id: 'restore-migration-1',
    profile_id: 'restored-profile-1', account_id: accountId,
  };
  return normalizeState({
    status: 'NOT_READY', stage: 'PROFILE_RESTORE_COMPLETED_STOPPED', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false, runtime_state: 'STOPPED', profile_restore: profileRestore,
    snapshots: [], results: [], resource_gaps: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'], recovery_errors: [],
    runtime: null, scheduler: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    application: {
      status: 'NOT_READY', stage: 'PROFILE_RESTORE_COMPLETED_STOPPED', user_paper_uat: 'NOT_READY',
      reasons: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'], runtime: null, application: null,
      scheduler: null, readiness: null, resource_gaps: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'],
      broker_enabled: false, live_enabled: false, runtime_state: 'STOPPED',
      profile_restore: { ...profileRestore },
    },
    account_setup: {
      status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, account_type: 'PAPER_SPOT', initial_cash: '100000.00' },
    },
    account_configuration: { status: 'CONFIGURED', configuration: {} },
    account_assembly: { status: 'ASSEMBLED', assembly: {} },
  });
}

function stoppedAssembledProfileState(accountId = 'stopped-cash-account') {
  return normalizeState({
    status: 'NOT_READY', stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false, snapshots: [], results: [],
    resource_gaps: ['PAPER_APPLICATION_RUNTIME_NOT_ASSEMBLED'], recovery_errors: [],
    runtime: null, scheduler: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    application: {
      status: 'NOT_READY', reasons: ['MODEL_CAPABILITY_NOT_READY'], mode: 'PAPER',
      broker_capability: false, live_capability: false,
      profile_restore: { marker_status: 'ABSENT', execution_blocked: false, activation_authorized: false },
    },
    account_setup: {
      status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, initial_cash: '100000.00', origin: 'PAPER_DEFAULT', new_enabled: false },
    },
    account_configuration: { status: 'CONFIGURED', configuration: { account_id: accountId } },
    account_assembly: { status: 'ASSEMBLED', assembly: { account_id: accountId } },
    assembled_runtime: {
      assembled: true, account_id: accountId, broker_enabled: false, live_enabled: false,
      user_paper_uat: 'NOT_READY',
    },
  });
}

function historyEvent(accountId, eventId) {
  return {
    event_id: eventId, type: 'RISK_REVIEW', account_id: accountId,
    trading_day: null, occurred_at: null, recorded_at: '2026-10-16T00:00:00Z',
    time_basis: 'SOURCE_TIME_UNKNOWN', source: 'risk.review', source_seq: eventId,
    digest: 'history-test-event-' + eventId, payload: {}, references: {}, symbol: null,
  };
}

function stoppedOwnerEventPage(accountId, {
  events = [historyEvent(accountId, 1)], pageHasMore = false, nextSince = null, sourceCatchupPending = false,
} = {}) {
  return {
    events, account_id: accountId, generation: 'history-test-generation',
    through_event_id: 100, latest_event_id: 100,
    has_more: pageHasMore, next_since: nextSince,
    projection: {
      code: null, has_more: sourceCatchupPending, status: 'STOPPED_PROFILE_OWNER_VERIFIED',
    },
  };
}

const HISTORY_TEST_EXPORT_ID = 'history-export-job-0001';

function serverHistoryExportDto(payload, status, filters = payload.filters) {
  const ready = status === 'READY';
  const cancelled = status === 'CANCELLED';
  const downloadUrl = ready ? `/api/history/export/${HISTORY_TEST_EXPORT_ID}/download` : null;
  return {
    schema: 'AQN-HISTORY-EXPORT/1',
    status,
    format: payload.format,
    account_id: payload.account_id,
    filters,
    generation: payload.generation,
    through_event_id: payload.through_event_id,
    export_id: HISTORY_TEST_EXPORT_ID,
    status_url: `/api/history/export/${HISTORY_TEST_EXPORT_ID}`,
    cancel_url: `/api/history/export/${HISTORY_TEST_EXPORT_ID}/cancel`,
    download_url: downloadUrl,
    expires_at: new Date(Date.now() + 60_000).toISOString(),
    progress: {
      pages_read: ready ? 1 : 0,
      records_written: ready ? 1 : 0,
      total_records: ready ? 1 : null,
      bytes_written: ready ? 1 : 0,
      max_records: 100_000,
      max_bytes: 64 * 1024 * 1024,
      phase: ready ? 'READY' : cancelled ? 'CANCELLED' : 'READING',
    },
    ...(ready ? {
      byte_count: 1, complete: true, record_count: 1, sha256: 'a'.repeat(64),
    } : cancelled ? {
      cleanup_status: 'COMPLETE', error_code: 'HISTORY_EXPORT_CANCELLED',
    } : {}),
  };
}

function jsonResponse(status, body) {
  return { ok: status >= 200 && status < 300, status, json: async () => body };
}

function eventPages(rows, generation) {
  return () => {
    const url = new URL(requests.at(-1).url, 'http://127.0.0.1');
    assert.equal(url.pathname, '/api/events');
    const since = Number(url.searchParams.get('since'));
    const latest = rows.at(-1).event_id;
    const through = Number(url.searchParams.get('through') ?? latest);
    const limit = Number(url.searchParams.get('limit'));
    const eligible = rows.filter((event) => event.event_id > since && event.event_id <= through);
    const events = eligible.slice(0, limit);
    const hasMore = eligible.length > events.length;
    return jsonResponse(200, {
      account_id: rows[0].account_id, generation, events, latest_event_id: latest, through_event_id: through,
      has_more: hasMore, next_since: hasMore ? events.at(-1).event_id : null,
      projection: { code: null, has_more: false },
    });
  };
}

function captureFileExports(t) {
  const files = [];
  const original = window.showSaveFilePicker;
  const delivery = $('history-export-delivery');
  const oldDelivery = delivery.value;
  delivery.value = 'file-picker';
  window.showSaveFilePicker = async ({ suggestedName }) => {
    const chunks = [];
    return { createWritable: async () => ({
      write: async (value) => chunks.push(value),
      abort: async () => { chunks.length = 0; },
      close: async () => { files.push({ name: suggestedName, text: chunks.join('') }); },
    }) };
  };
  t.after(() => {
    window.showSaveFilePicker = original;
    delivery.value = oldDelivery;
  });
  return files;
}

async function waitForHistoryExport(predicate, message) {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(message);
}

function configureServerHistoryExport(accountId, {
  pageHasMore = false,
  onStatus,
  onNextPage,
} = {}) {
  let eventRequests = 0;
  let exportPayload = null;
  respond = () => {
    const request = requests.at(-1);
    const path = new URL(request.url, 'http://127.0.0.1').pathname;
    if (path === '/api/events') {
      eventRequests += 1;
      if (eventRequests === 1) {
        const events = pageHasMore
          ? Array.from({ length: 50 }, (_, index) => historyEvent(accountId, index + 1))
          : [historyEvent(accountId, 1)];
        return jsonResponse(200, stoppedOwnerEventPage(accountId, {
          events, pageHasMore, nextSince: pageHasMore ? 50 : null,
        }));
      }
      return onNextPage?.(request, eventRequests)
        ?? jsonResponse(200, stoppedOwnerEventPage(accountId, { events: [historyEvent(accountId, 51)] }));
    }
    if (path === '/api/history/export' && request.options.method === 'POST') {
      exportPayload = JSON.parse(request.options.body);
      return jsonResponse(202, serverHistoryExportDto(exportPayload, 'PREPARING'));
    }
    if (path === `/api/history/export/${HISTORY_TEST_EXPORT_ID}` && request.options.method === 'GET') {
      return onStatus?.(exportPayload, request)
        ?? jsonResponse(200, serverHistoryExportDto(exportPayload, 'READY'));
    }
    if (path === `/api/history/export/${HISTORY_TEST_EXPORT_ID}/cancel`) {
      return jsonResponse(200, serverHistoryExportDto(exportPayload, 'CANCELLED'));
    }
    assert.fail(`Unexpected History request: ${request.options.method} ${request.url}`);
  };
  return { get exportPayload() { return exportPayload; } };
}

async function queryAndPrepareServerHistoryDownload(accountId, options = {}) {
  historyRefresh(stoppedAssembledProfileState(accountId));
  $('history-export-delivery').value = 'server-download';
  $('download-history-export').hidden = true;
  $('download-history-export').removeAttribute('href');
  configureServerHistoryExport(accountId, options);
  await $('query-history').click();
  $('export-query-json').click();
}

test('real history page filters, safely renders source facts and exports its single completed query', async (t) => {
  const files = captureFileExports(t);
  assert.equal($('history-event-type').children.length, 26);
  assert.equal($('history-role').children.length, ROLE_OPTIONS.length);
  assert.equal($('history-result').children.length, RESULT_OPTIONS.length);
  assert.equal($('history-severity').children.length, SEVERITY_OPTIONS.length);
  assert.equal($('query-history').disabled, false);
  assert.equal($('export-query-json').disabled, true);
  $('history-from').value = '2026-09-15';
  $('history-to').value = '2026-09-16';
  $('history-instrument').value = 'CN.SH.600000';
  $('history-event-type').value = 'FILL_RECORDED';
  $('history-round').value = 'controlled-round';
  $('history-role').value = 'market_analyst';
  $('history-result').value = 'PASS';
  $('history-severity').value = 'WARN';
  const row = { event_id: 7, type: 'FILL_RECORDED', account_id: 'controlled-history-account',
    trading_day: null, occurred_at: null, recorded_at: '2026-10-03T01:02:03Z', time_basis: 'SOURCE_TIME_UNKNOWN',
    source: 'ledger.audit/CONFIRM', source_seq: 4, digest: 'original-source-digest',
    payload: { quantity: 100, price: '10.00', fee: '5.00', note: '<img src=x onerror=evil()>' },
    references: { order_id: 'order-7', fill_id: 'fill-7', ledger_version: 4 }, symbol: 'CN.SH.600000' };
  respond = eventPages([row], 'cache-history');
  await $('query-history').click();
  const url = new URL(requests[0].url, 'http://127.0.0.1');
  assert.equal(url.pathname, '/api/events');
  assert.equal(requests[0].options.method, 'GET');
  assert.equal(url.searchParams.get('from_day'), '2026-09-15');
  assert.equal(url.searchParams.get('round_key'), 'controlled-round');
  assert.equal(url.searchParams.get('role'), 'market_analyst');
  assert.equal(url.searchParams.get('result'), 'PASS');
  assert.equal(url.searchParams.get('severity'), 'WARN');
  const detail = $('history-events').children[1];
  assert.equal(detail.tagName, 'details');
  assert.equal($('history-pagination').hidden, true);
  assert.match($('history-page-status').textContent, /第 1 页 · 本页 1 条 · 事件 7–7 · 固定截至事件 7/);
  assert.match(detail.children[0].textContent, /发生时间未知.*费用 5.00/);
  assert.match(detail.children[1].textContent, /original-source-digest/);
  assert.match(detail.children[1].textContent, /<img src=x onerror=evil\(\)>/);
  assert.ok(detail.children.every((node) => node.innerHTML === '' && node.children.length === 0),
    'source facts remain text and never create markup nodes');
  assert.equal($('export-query-json').disabled, false);
  assert.equal($('export-query-csv').disabled, false);
  $('export-query-json').click();
  await waitForHistoryExport(() => files.length === 1 && !$('export-query-csv').disabled,
    'JSON should finish writing its fixed range');
  $('export-query-csv').click();
  await waitForHistoryExport(() => files.length === 2 && !$('export-query-json').disabled,
    'CSV should finish writing the same fixed range');
  assert.ok(requests.slice(1).every(({ url }) => {
    const query = new URL(url, 'http://127.0.0.1').searchParams;
    return query.get('through') === '7' && query.get('generation') === 'cache-history'
      && query.get('role') === 'market_analyst';
  }));
  const json = JSON.parse(files[0].text);
  const csv = files[1].text;
  assert.equal(json.events[0].payload.fee, '5.00');
  assert.equal(json.events[0].occurred_at, null);
  assert.ok(csv.includes('"100","10.00","5.00"'));
  assert.deepEqual(files.map((item) => item.name), ['aqn-event-history-7.json', 'aqn-event-history-7.csv']);

  respond = () => ({ ok: false, status: 503, json: async () => ({ code: 'EVENT_SOURCE_INVALID', error: '来源校验失败' }) });
  const failed = $('query-history').click();
  assert.equal($('export-query-json').disabled, true);
  await failed;
  assert.match($('history-events').textContent, /EVENT_SOURCE_INVALID/);
  assert.equal($('export-query-csv').disabled, true);
  $('export-query-json').click();
  assert.equal(files.length, 2);

  historyRefresh({ stage: 'ACCOUNT_SETUP_NOT_READY', account_setup: { account: { account_id: 'not-opened' } } });
  assert.equal($('query-history').disabled, true);
  historyRefresh({ stage: 'ENGINEERING_VALIDATION', runtime: {
    ledger: { account_id: 'credit-account', account_type: 'PAPER_CREDIT' },
  } });
  assert.equal($('query-history').disabled, true);
  assert.equal($('export-query-json').disabled, true);
});

test('completed stopped restore opens only its verified read-only event scope', async () => {
  const accountId = 'restored-cash-account';
  const state = completedStoppedRestoreState(accountId);
  for (const id of ['history-from', 'history-to', 'history-instrument', 'history-event-type',
    'history-round', 'history-role', 'history-result', 'history-severity']) {
    $(id).value = '';
  }
  historyRefresh(state);
  assert.equal($('query-history').disabled, false,
    'the completed restore owner account is available to History without an opened runtime');
  assert.equal($('export-query-json').disabled, true,
    'History export stays disabled until its verified event query completes');
  assert.match(treeText($('history-list')), /Paper 保持停止/);
  assert.doesNotMatch(treeText($('history-list')), /去开始第一次研究|装配回执账户/,
    'stopped restore state does not advertise research or assembled runtime capability');

  const event = { event_id: 1, type: 'RISK_REVIEW', account_id: accountId,
    trading_day: null, occurred_at: null, recorded_at: '2026-10-16T00:00:00Z',
    time_basis: 'SOURCE_TIME_UNKNOWN', source: 'risk.review', source_seq: 1,
    digest: 'restore-event-digest', payload: {}, references: {}, symbol: null };
  respond = () => ({ ok: true, status: 200, json: async () => ({
    events: [event], account_id: accountId, generation: 'restored-owner-generation',
    through_event_id: 5123, latest_event_id: 5123, has_more: false, next_since: null,
    projection: { code: null, has_more: false, status: 'RESTORE_COMPLETED_OWNER_SET_VERIFIED' },
  }) });
  await $('query-history').click();
  const url = new URL(requests.at(-1).url, 'http://127.0.0.1');
  assert.equal(url.pathname, '/api/events');
  assert.equal(url.searchParams.get('since'), '0');
  assert.equal(url.searchParams.get('limit'), '50');
  assert.equal($('export-query-json').disabled, false);
  assert.match(treeText($('history-events')), /restored-cash-account/);

  respond = () => ({ ok: true, status: 200, json: async () => ({
    events: [event], account_id: 'other-account', generation: 'restored-owner-generation',
    through_event_id: 5123, latest_event_id: 5123, has_more: false, next_since: null,
    projection: { code: null, has_more: false, status: 'RESTORE_COMPLETED_OWNER_SET_VERIFIED' },
  }) });
  await $('query-history').click();
  assert.match(treeText($('history-events')), /HISTORY_SCOPE_CHANGED/,
    'a response for a different owner account cannot populate the restored History scope');
  assert.equal($('export-query-json').disabled, true);
});

test('stopped assembled profile requires the stopped-owner event proof before export', async () => {
  const accountId = 'stopped-cash-account';
  const state = stoppedAssembledProfileState(accountId);
  assert.equal(state.application.profile_restore.marker_status, 'ABSENT');
  assert.equal(stoppedProfileHistoryAccountId(state), accountId,
    'matching initialized, configured and assembled owner identities provide only a query candidate');
  const mismatched = structuredClone(state);
  mismatched.account_assembly.assembly.account_id = 'other-account';
  assert.equal(stoppedProfileHistoryAccountId(mismatched), null,
    'inconsistent account owners cannot produce a History candidate');

  historyRefresh(state);
  assert.equal($('query-history').disabled, false,
    'History may ask the original read-only event endpoint to verify the stopped owner');
  assert.equal($('export-query-json').disabled, true,
    'export stays closed until the owner-verified query succeeds');
  assert.match(treeText($('history-list')), /Paper runtime 保持未启动/);
  assert.doesNotMatch(treeText($('history-list')), /去开始第一次研究/);

  const event = { event_id: 1, type: 'RISK_REVIEW', account_id: accountId,
    trading_day: null, occurred_at: null, recorded_at: '2026-10-16T00:00:00Z',
    time_basis: 'SOURCE_TIME_UNKNOWN', source: 'risk.review', source_seq: 1,
    digest: 'stopped-owner-event-digest', payload: {}, references: {}, symbol: null };
  respond = () => ({ ok: true, status: 200, json: async () => ({
    events: [event], account_id: accountId, generation: 'stopped-owner-generation',
    through_event_id: 5123, latest_event_id: 5123, has_more: false, next_since: null,
    projection: { code: null, has_more: false, status: 'STOPPED_PROFILE_OWNER_VERIFIED' },
  }) });
  await $('query-history').click();
  assert.equal($('export-query-json').disabled, false,
    'the backend stopped-owner projection unlocks export only after query validation');
  assert.match(treeText($('history-events')), /stopped-cash-account/);

  respond = () => ({ ok: true, status: 200, json: async () => ({
    events: [event], account_id: accountId, generation: 'stopped-owner-generation',
    through_event_id: 5123, latest_event_id: 5123, has_more: false, next_since: null,
    projection: { code: null, has_more: false, status: 'CAUGHT_UP' },
  }) });
  await $('query-history').click();
  assert.match(treeText($('history-events')), /HISTORY_SCOPE_CHANGED/,
    'a non-owner-verified response cannot populate this stopped History scope');
  assert.equal($('export-query-json').disabled, true,
    'a failed re-query clears the export capability');
});

test('local pages keep fixed-snapshot exports complete', async (t) => {
  const files = captureFileExports(t);
  historyRefresh({ stage: 'ENGINEERING_VALIDATION', runtime: {
    ledger: { account_id: 'controlled-history-account', account_type: 'PAPER_SPOT', orders: {} },
  } });
  const rows = Array.from({ length: 101 }, (_, index) => ({
    event_id: index + 1, type: 'FILL_RECORDED', account_id: 'controlled-history-account',
    trading_day: '2026-09-15', occurred_at: '2026-09-15T10:00:00Z',
    recorded_at: '2026-09-15T10:00:01Z', time_basis: 'TRUSTED_RECEIPT',
    source: 'ledger.audit/v1/CONFIRM', source_seq: index + 1,
    digest: 'source-digest-' + (index + 1), symbol: 'CN.SH.600000',
    round_key: 'controlled-round', references: { order_id: 'order-' + (index + 1), fill_id: 'fill-' + (index + 1) },
    payload: { quantity: 100, price: '10.00', fee: '5.00' },
  }));
  respond = eventPages(rows, 'cache-history-page');
  const requestCount = requests.length;
  await $('query-history').click();
  assert.equal(requests.length, requestCount + 1);
  assert.equal($('history-events').children.length, 51, 'first page contains summary and 50 records');
  assert.match($('history-page-status').textContent, /第 1 页 · 本页 50 条 · 事件 1–50 · 固定截至事件 101/);
  assert.equal($('history-previous-page').disabled, true);
  assert.equal($('history-next-page').disabled, false);

  await $('history-next-page').click();
  assert.equal($('history-events').children.length, 51);
  assert.match($('history-page-status').textContent, /第 2 页 · 本页 50 条 · 事件 51–100 · 固定截至事件 101/);
  assert.equal($('history-previous-page').disabled, false);
  await $('history-next-page').click();
  assert.equal($('history-events').children.length, 2, 'last page contains one record');
  assert.match($('history-page-status').textContent, /第 3 页 · 本页 1 条 · 事件 101–101 · 固定截至事件 101/);
  assert.equal($('history-next-page').disabled, true);
  await $('history-previous-page').click();
  assert.match($('history-page-status').textContent, /第 2 页 · 本页 50 条 · 事件 51–100 · 固定截至事件 101/);

  rows.push({ ...rows.at(-1), event_id: 102, source_seq: 102 });
  $('export-query-json').click();
  await waitForHistoryExport(() => files.length === 1 && !$('export-query-csv').disabled, 'JSON should write every page');
  $('export-query-csv').click();
  await waitForHistoryExport(() => files.length === 2 && !$('export-query-json').disabled, 'CSV should write every page');
  const json = JSON.parse(files[0].text);
  const csv = files[1].text;
  assert.equal(json.events.length, 101, 'JSON exports the complete query, not the visible page');
  assert.ok(csv.includes('"100","10.00","5.00"'));
  assert.ok(requests.slice(requestCount + 1).every(({ url }) => {
    const query = new URL(url, 'http://127.0.0.1').searchParams;
    return query.get('through') === '101' && query.get('generation') === 'cache-history-page' && query.get('limit') === '50';
  }), 'paging and export keep the snapshot cutoff even after a record is appended');
  assert.deepEqual(files.map((item) => item.name), ['aqn-event-history-101.json', 'aqn-event-history-101.csv']);
});

test('backtest report export uses the exact fetched report serializer', () => {
  const report = { backtest_id: 'controlled-run', unknown_field: { amount: '10.00' }, labels: ['原始标签'] };
  assert.equal(serializeBacktestReport(report), JSON.stringify(report, null, 2));
  const pageSource = fs.readFileSync(new URL('js/pages/history.js', staticRoot), 'utf8');
  assert.match(pageSource, /import \{[^}]*\bserializeBacktestReport\b[^}]*\} from '\.\.\/backtest-report-export\.js';/);
  assert.match(pageSource, /id="bt-export-report"/);
  assert.match(pageSource, /const body = serializeBacktestReport\(report\);/);
});

test('archived Replay uses a separate read-only list and exact loaded-report download', async (t) => {
  const archiveId = 'bt-20260801T120000Z-abcdef12';
  const summary = {
    backtest_id: archiveId, status: 'COMPLETED', evidence_label: 'CONTROLLED/REPLAY',
    period: { start_date: '2026-07-01', end_date: '2026-07-31' },
    return_pct: '2.50', finished_at: '2026-08-01T12:00:00+08:00',
  };
  const report = {
    schema_version: 1, backtest_id: archiveId, request_key: 'btreq-' + 'a'.repeat(64),
    evidence_label: 'CONTROLLED/REPLAY', status: 'COMPLETED', stopped: false,
    failure_code: null, period: summary.period, initial_cash: '10000.00',
    final_equity: '10250.00', return_pct: '2.50', daily_equity: [], orders: [], fills: [],
    fees: {}, decisions: [], provider_id: 'EFINANCE', data_gap: [], coverage: {},
    discarded_after_stop: 0, finished_at: summary.finished_at,
  };
  const recentBefore = $('history-list').textContent;
  const requestStart = requests.length;
  respond = () => ({ ok: true, status: 200, json: async () => ({
    evidence_label: 'CONTROLLED/REPLAY', reports: [summary], limit: 20, next_cursor: null,
    has_more: false, through_backtest_id: archiveId,
  }) });
  await $('bt-archive-refresh').click();
  assert.equal(requests.length, requestStart + 1);
  assert.equal(new URL(requests.at(-1).url, 'http://127.0.0.1').pathname,
    '/api/workbench/backtest_archived_list');
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), { limit: 20, cursor: null });
  assert.match(fs.readFileSync(new URL('history.html', staticRoot), 'utf8'), /CONTROLLED \/ REPLAY/,
    'the independent archive section carries its evidence label');
  assert.match($('bt-archive-list').innerHTML, new RegExp(archiveId));
  assert.match($('bt-archive-list').innerHTML, /只读查看报告/);
  assert.equal($('history-list').textContent, recentBefore, 'archive results remain outside the recent/research list');

  respond = () => ({ ok: true, status: 200, json: async () => report });
  const archiveClick = $('bt-archive-list').listeners.get('click')({
    target: { closest: (selector) => {
      assert.equal(selector, 'button[data-archived-backtest-id]');
      return { getAttribute: (name) => name === 'data-archived-backtest-id' ? archiveId : null };
    } },
  });
  await archiveClick;
  assert.equal(requests.length, requestStart + 2);
  assert.equal(new URL(requests.at(-1).url, 'http://127.0.0.1').pathname,
    '/api/workbench/backtest_archived_report');
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), { backtest_id: archiveId });
  assert.match($('bt-archive-report').innerHTML, /CONTROLLED/);
  assert.match($('bt-archive-report').innerHTML, /已完成/);
  assert.doesNotMatch($('bt-archive-report').innerHTML, /id="bt-new"/,
    'an archived report has no action that starts another replay');

  const downloadStart = historyDownloads.length;
  t.mock.timers.enable({ apis: ['setTimeout'] });
  $('bt-archive-export-report').click();
  assert.equal(requests.length, requestStart + 2, 'export reuses the already-loaded archived report');
  assert.deepEqual(JSON.parse(await downloads.get(historyDownloads[downloadStart].href).text()), report);
  assert.equal(historyDownloads[downloadStart].download, 'aqn-backtest-report-' + archiveId + '.json');
  assert.equal(document.body.children.length, 0, 'the temporary download anchor is removed');
  t.mock.timers.tick(30_000);
  assert.ok(revoked.includes(historyDownloads[downloadStart].href));
});

test('finance archive loads fixed Ledger pages on demand and fails closed', async () => {
  const accountId = 'controlled-finance-account';
  const cutSeq = 101;
  const digestFor = (seq) => String(seq).padStart(64, '0');
  const cutDigest = digestFor(cutSeq);
  const recentBefore = $('history-list').textContent;
  const requestStart = requests.length;
  const financeResponse = (firstSeq, lastSeq) => {
    const rows = Array.from({ length: Math.max(0, lastSeq - firstSeq + 1) }, (_, index) => {
      const seq = firstSeq + index;
      return {
        reference: { owner: 'Ledger', account_id: accountId, seq, digest: digestFor(seq) },
        body: { event: 'FILL_RECORDED', price: '10.00', fee: '5.00', note: '<img src=x onerror=evil()>' },
      };
    });
    const cursor = rows.length
      ? { seq: rows.at(-1).reference.seq, digest: rows.at(-1).reference.digest }
      : { seq: firstSeq - 1, digest: null };
    return {
      schema: 'AQN-FINANCE-ARCHIVE-REFS/1', execution_authority: false,
      source_owner: 'Ledger', account_id: accountId, through_seq: cutSeq,
      through_digest: cutDigest, rows, cursor, has_more: cursor.seq < cutSeq,
    };
  };

  respond = () => ({ ok: true, status: 200, json: async () => financeResponse(1, 50) });
  await $('finance-archive-load').click();
  assert.equal(requests.length, requestStart + 1);
  assert.equal(new URL(requests.at(-1).url, 'http://127.0.0.1').pathname,
    '/api/workbench/finance_archive_page');
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), { limit: 50 });
  assert.equal($('finance-archive-rows').children.length, 50, 'only the current bounded page is rendered');
  const detail = $('finance-archive-rows').children[0].children[1];
  assert.match(detail.textContent, /<img src=x onerror=evil\(\)>/);
  assert.equal(detail.innerHTML, '', 'Ledger body is inserted as text, not markup');
  assert.equal($('history-list').textContent, recentBefore, 'archive reads do not mutate recent History');
  assert.equal($('finance-archive-next').disabled, false);
  assert.equal($('finance-archive-previous').disabled, true);

  respond = () => ({ ok: true, status: 200, json: async () => financeResponse(51, 100) });
  await $('finance-archive-next').click();
  assert.equal($('finance-archive-rows').children.length, 50, 'page navigation replaces rather than accumulates rows');
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), {
    through_seq: cutSeq, through_digest: cutDigest, account_id: accountId,
    cursor: { seq: 50, digest: digestFor(50) }, limit: 50,
  });
  assert.equal($('finance-archive-previous').disabled, false);
  assert.equal($('finance-archive-next').disabled, false);

  respond = () => ({ ok: true, status: 200, json: async () => financeResponse(101, 101) });
  await $('finance-archive-next').click();
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), {
    through_seq: cutSeq, through_digest: cutDigest, account_id: accountId,
    cursor: { seq: 100, digest: digestFor(100) }, limit: 50,
  });
  assert.equal($('finance-archive-rows').children.length, 1);
  assert.equal($('finance-archive-next').disabled, true);

  respond = () => ({ ok: true, status: 200, json: async () => financeResponse(51, 100) });
  await $('finance-archive-previous').click();
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), {
    through_seq: cutSeq, through_digest: cutDigest, account_id: accountId,
    cursor: { seq: 50, digest: digestFor(50) }, limit: 50,
  }, 'previous navigation reuses the saved page-boundary cursor and fixed cut');
  assert.equal($('finance-archive-rows').children.length, 50);

  respond = () => ({ ok: true, status: 200, json: async () => ({
    ...financeResponse(1, 1), execution_authority: true,
  }) });
  await $('finance-archive-load').click();
  assert.match($('finance-archive-status').textContent, /FINANCE_ARCHIVE_INVALID_RESPONSE/);
  assert.equal($('finance-archive-rows').children.length, 0, 'invalid authority responses render no partial facts');
  assert.equal($('finance-archive-previous').disabled, true);
  assert.equal($('finance-archive-next').disabled, true);
});

test('restore attempt history pages use an opaque read-only cursor and fail closed', async () => {
  const profileId = 'profile-paper-main';
  const throughSeq = 51;
  const digestFor = (seq) => String(seq).padStart(64, '0');
  const throughDigest = digestFor(throughSeq);
  const requestStart = requests.length;
  assert.equal(requests.filter((request) => new URL(request.url, 'http://127.0.0.1').pathname ===
    '/api/workbench/restore_attempt_history_page').length, 0, 'restore history is not fetched automatically');
  const pageEvents = (firstSeq, lastSeq) => Array.from({ length: Math.max(0, lastSeq - firstSeq + 1) }, (_, index) => {
    const seq = firstSeq + index;
    const started = seq % 2 === 1;
    const attempt = String(Math.ceil(seq / 2)).padStart(12, '0');
    return {
      profile_id: profileId, seq,
      attempt_id: `00000000-0000-4000-8000-${attempt}`,
      event_type: started ? 'STARTED' : 'TERMINAL',
      outcome: started ? 'STARTED' : 'FAILED',
      reason_code: started ? null : 'RESTORE_STAGE_FAILED',
      source_manifest_sha256: digestFor(999),
      recorded_at_utc: '2026-10-08T12:30:45.123456Z',
      prev_digest: seq === 1 ? null : digestFor(seq - 1),
      digest: digestFor(seq),
    };
  });
  const ownerPage = (firstSeq, lastSeq, nextCursor) => ({
    schema_id: 'AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1',
    profile_id: profileId, through_seq: throughSeq, through_digest: throughDigest,
    events: pageEvents(firstSeq, lastSeq), next_cursor: nextCursor, execution_authority: false,
  });

  respond = () => ({ ok: true, status: 200, json: async () => ownerPage(1, 50, 'opaque-page-two-cursor') });
  await $('restore-attempt-history-load').click();
  assert.equal(requests.length, requestStart + 1);
  assert.equal(new URL(requests.at(-1).url, 'http://127.0.0.1').pathname,
    '/api/workbench/restore_attempt_history_page');
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), { limit: 50 });
  assert.equal($('restore-attempt-history-events').children.length, 50);
  const detail = $('restore-attempt-history-events').children[0].children[1];
  const rendered = JSON.parse(detail.textContent);
  assert.deepEqual(Object.keys(rendered), [
    'seq', 'digest', 'event_type', 'outcome', 'reason_code', 'recorded_at_utc', 'source_manifest_sha256',
  ]);
  assert.equal(rendered.seq, 1);
  assert.equal(detail.innerHTML, '', 'owner fields are rendered with textContent');
  assert.equal($('restore-attempt-history-next').disabled, false);
  assert.equal($('restore-attempt-history-previous').disabled, true);

  respond = () => ({ ok: true, status: 200, json: async () => ownerPage(51, 51, null) });
  await $('restore-attempt-history-next').click();
  assert.deepEqual(JSON.parse(requests.at(-1).options.body), {
    cursor: 'opaque-page-two-cursor', limit: 50,
  }, 'continuations send only opaque cursor and page limit');
  assert.equal($('restore-attempt-history-events').children.length, 1);
  assert.equal($('restore-attempt-history-next').disabled, true);
  assert.equal($('restore-attempt-history-previous').disabled, false);

  const requestCountBeforeCachedPrevious = requests.length;
  $('restore-attempt-history-previous').click();
  assert.equal(requests.length, requestCountBeforeCachedPrevious,
    'returning to the first page reuses its bounded cache to preserve the original cut');
  assert.equal($('restore-attempt-history-events').children.length, 50);
  assert.equal($('restore-attempt-history-next').disabled, false);

  respond = () => ({ ok: true, status: 200, json: async () => ({
    ...ownerPage(51, 51, null), through_seq: 52, through_digest: digestFor(52),
  }) });
  await $('restore-attempt-history-next').click();
  assert.match($('restore-attempt-history-status').textContent, /RESTORE_ATTEMPT_SOURCE_CHANGED/);
  assert.equal($('restore-attempt-history-events').children.length, 0,
    'a changed fixed cut clears the visible page');

  respond = () => ({ ok: true, status: 200, json: async () => ({
    ...ownerPage(1, 1, null), execution_authority: true,
  }) });
  await $('restore-attempt-history-load').click();
  assert.match($('restore-attempt-history-status').textContent, /RESTORE_ATTEMPT_PAGE_INVALID/);
  assert.equal($('restore-attempt-history-events').children.length, 0,
    'invalid authority response clears the page without rendering partial events');
  assert.equal($('restore-attempt-history-next').disabled, true);
  assert.equal($('restore-attempt-history-previous').disabled, true);

  respond = () => ({ ok: true, status: 200, json: async () => ownerPage(1, 51, 'oversized-page-cursor') });
  await $('restore-attempt-history-load').click();
  assert.match($('restore-attempt-history-status').textContent, /RESTORE_ATTEMPT_PAGE_INVALID/);
  assert.equal($('restore-attempt-history-events').children.length, 0,
    'an over-limit page is rejected before any events render');
});

test('server History download exposes the file only after a valid READY DTO', async () => {
  const accountId = 'server-download-ready-account';
  await queryAndPrepareServerHistoryDownload(accountId);
  await waitForHistoryExport(() => $('download-history-export').hidden === false,
    'a valid READY DTO should expose the server download link');

  assert.equal($('download-history-export').href,
    `/api/history/export/${HISTORY_TEST_EXPORT_ID}/download`);
  assert.equal($('download-history-export').download, 'aqn-event-history-100.json');
  assert.match($('history-export-status').textContent, /完整文件已准备/);
  assert.ok(requests.some(({ url, options }) => url === '/api/history/export' && options.method === 'POST'));
  assert.ok(requests.some(({ url, options }) => url.endsWith(`/${HISTORY_TEST_EXPORT_ID}`) && options.method === 'GET'));
});

test('server READY DTO filters must be objects, not null or arrays', async () => {
  for (const [index, malformedFilters] of [null, []].entries()) {
    const accountId = `server-download-invalid-filters-${index}`;
    await queryAndPrepareServerHistoryDownload(accountId, {
      onStatus: (payload) => jsonResponse(200,
        serverHistoryExportDto(payload, 'READY', malformedFilters)),
    });
    await waitForHistoryExport(() => !$('export-query-json').disabled
      && requests.some(({ url }) => url.endsWith(`/${HISTORY_TEST_EXPORT_ID}/cancel`)),
    'a malformed READY DTO should be rejected and the preparing server job cancelled');

    assert.equal($('download-history-export').hidden, true);
    assert.equal($('download-history-export').href, undefined);
    assert.match($('history-export-status').textContent, /HISTORY_EXPORT_RESPONSE_INVALID/);
  }
});

test('prepared server download is cleared when a later page fails with HISTORY_SCOPE_CHANGED', async () => {
  const accountId = 'server-download-later-scope-change';
  await queryAndPrepareServerHistoryDownload(accountId, {
    pageHasMore: true,
    onNextPage: () => ({
      ok: false, status: 409,
      json: async () => ({ code: 'HISTORY_SCOPE_CHANGED', error: 'owner scope changed' }),
    }),
  });
  await waitForHistoryExport(() => $('download-history-export').hidden === false,
    'the valid initial query should prepare a download before paging');

  await $('history-next-page').click();
  assert.match($('history-events').textContent, /HISTORY_SCOPE_CHANGED/);
  assert.equal($('download-history-export').hidden, true);
  assert.equal($('download-history-export').href, undefined);
});

test('prepared server download is cleared when a later page reports HISTORY_SOURCE_CATCHUP_PENDING', async () => {
  const accountId = 'server-download-later-catchup';
  await queryAndPrepareServerHistoryDownload(accountId, {
    pageHasMore: true,
    onNextPage: () => jsonResponse(200, stoppedOwnerEventPage(accountId, {
      events: [historyEvent(accountId, 51)], sourceCatchupPending: true,
    })),
  });
  await waitForHistoryExport(() => $('download-history-export').hidden === false,
    'the valid initial query should prepare a download before paging');

  await $('history-next-page').click();
  assert.match($('history-events').textContent, /HISTORY_SOURCE_CATCHUP_PENDING/);
  assert.equal($('download-history-export').hidden, true);
  assert.equal($('download-history-export').href, undefined);
});

test('server READY result is discarded if the captured owner proof changes while preparing', async () => {
  const accountId = 'server-download-owner-proof-change';
  await queryAndPrepareServerHistoryDownload(accountId, {
    onStatus: (payload) => {
      historyRefresh(completedStoppedRestoreState(accountId));
      return jsonResponse(200, serverHistoryExportDto(payload, 'READY'));
    },
  });
  await waitForHistoryExport(() => $('history-export-status').textContent.includes('未开放该文件的下载入口'),
    'a changed owner proof should prevent exposing the prepared download');

  assert.match($('history-export-status').textContent, /来源所有者证明已变化/);
  assert.equal($('download-history-export').hidden, true);
  assert.equal($('download-history-export').href, undefined);
});

