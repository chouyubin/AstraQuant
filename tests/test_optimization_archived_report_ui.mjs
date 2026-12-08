import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

// Original UI/store/API modules; only browser surfaces and HTTP replies are controlled.
globalThis.crypto ??= { randomUUID };
const storage = new Map();
globalThis.sessionStorage = {
  getItem: key => storage.get(key) ?? null,
  setItem: (key, value) => storage.set(key, String(value)),
  removeItem: key => storage.delete(key),
};
globalThis.window = { location: { hash: '#/strategy' }, addEventListener() {} };
const field = { value: '' }, feedback = { textContent: '' };
const downloads = [], blobs = new Map();
globalThis.document = {
  getElementById: id => id === 'opt-batch' ? field : null,
  querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
  body: { append() {} },
  createElement(tag) {
    assert.equal(tag, 'a');
    return { href: '', download: '', remove() {}, click() { downloads.push({ href: this.href, filename: this.download }); } };
  },
};
URL.createObjectURL = blob => { const url = `blob:controlled-${blobs.size}`; blobs.set(url, blob); return url; };
URL.revokeObjectURL = () => {};
const originalSetTimeout = globalThis.setTimeout;
globalThis.setTimeout = (fn, delay, ...args) => {
  const timer = originalSetTimeout(fn, delay, ...args); timer.unref?.(); return timer;
};
const root = { querySelector: selector => selector === '#opt-batch' ? field
  : selector === '[data-opt-export-status]' ? feedback : null };
const ACCOUNT_A = 'controlled-optimization-archive-a', ACCOUNT_B = 'controlled-optimization-archive-b';
const RUN = 'bt-20261001T120000Z-1a2b3c4d';
const ACTIVE = '/api/workbench/backtest_report';
const ARCHIVED = '/api/workbench/backtest_archived_report';
const STATUS = '/api/workbench/strategy_optimization_status';
const DIRECTORY = '/api/workbench/strategy_optimization_batches_page';
const rawState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  runtime: { ledger_capability: true, ledger: { new_enabled: false } }, scheduler: {}, validation: null,
  readiness: null, snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  account_setup: { status: 'INITIALIZED', account: { account_id: ACCOUNT_A, initial_cash: '100000.00' } },
  account_configuration: { configuration: {} }, strategy_workspace: { versions: [] },
};
let sequence = 0, selectedBatch = null, statusReply = null, directoryItems = [];
const requests = [], replies = [];
function response(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, json: async () => structuredClone(body) };
}
function deferred() {
  let resolve; const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
}
globalThis.fetch = async (url, init = {}) => {
  if (url === '/api/workbench') return response(rawState);
  const body = JSON.parse(init.body);
  requests.push({ url, body });
  if (url === DIRECTORY) {
    assert.deepEqual(body, { cursor: null, limit: 20 });
    return response({ schema: 'AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1', account_id: ACCOUNT_A,
      items: directoryItems, has_more: false, next_cursor: null, warnings: [] });
  }
  if (url === STATUS) {
    if (statusReply) { const task = statusReply; statusReply = null; return task; }
    assert.equal(body.batch_id, selectedBatch.batch_id);
    return response(selectedBatch);
  }
  assert.ok([ACTIVE, ARCHIVED].includes(url), `unexpected work or mutation route: ${url}`);
  const reply = replies.shift();
  assert.ok(reply, `unplanned report read: ${url}`);
  assert.equal(url, reply.url);
  assert.deepEqual(body, { backtest_id: RUN }, 'report request carries only its original run id');
  if (reply.pending) return reply.pending.promise;
  if (reply.networkError) throw reply.networkError;
  return response(reply.body, reply.status);
};
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');
const { optimizationActions, renderOptimization } = await import('../src/aq_next/static/js/views/optimization.js');
const trigger = { getAttribute: name => name === 'data-backtest-id' ? RUN : null };
const readReport = () => optimizationActions['optimization-report'](root, trigger);
const exportReport = () => optimizationActions['optimization-report-export'](root, trigger);
const markup = () => renderOptimization(getState());
function batch(accountId = ACCOUNT_A) {
  const batchId = `OPT-${(++sequence).toString(16).padStart(24, '0')}`;
  return {
    schema: 'AQN-STRATEGY-OPTIMIZATION-BATCH/1', account_id: accountId, batch_id: batchId,
    title: `Controlled archive ${sequence}`, status: 'WAITING_FOR_APPROVAL',
    optimizations_used: 0, max_optimizations: 3, target_met: null, intervals: [],
    candidates: [{ candidate_no: 1, preset_version: 1, field_diff: {}, results: [{
      interval_id: 'interval-a', kind: 'OUT_OF_SAMPLE', status: 'COMPLETED', backtest_id: RUN,
      evidence_label: 'CONTROLLED/REPLAY', metrics: {}, fees: null,
    }] }],
  };
}
function report(marker = 'full-report') {
  return {
    schema_version: 1, backtest_id: RUN, request_key: 'btreq-controlled-original',
    evidence_label: 'CONTROLLED/REPLAY', status: 'COMPLETED', stopped: false, failure_code: null,
    period: { start_date: '2026-06-01', end_date: '2026-06-30' },
    initial_cash: '100000.00', final_equity: '101234.00', return_pct: '1.234',
    daily_equity: [{ date: '2026-06-01', equity: '100000.00' }],
    orders: [{ order_id: 'controlled-order', state: 'FILLED', instrument_id: 'CN.SH.600519' }],
    fills: [{ instrument_id: 'CN.SH.600519', side: 'BUY', quantity: 100, price: '10.00',
      fees: null, occurred_at: '2026-06-01T09:35:00+08:00' }],
    fees: { report: { status: 'UNKNOWN', total: null, currency: 'CNY' }, commission: null },
    decisions: [{ action: 'BUY', original_evidence: 'kept' }], provider_id: 'CONTROLLED',
    data_gap: [], coverage: { symbols: ['CN.SH.600519'] }, discarded_after_stop: 0,
    finished_at: '2026-10-01T12:00:00Z', history_source_chain: [],
    opaque_extension: { marker, every_original_field: [1, null, { retained: true }] },
  };
}
async function switchAccount(accountId) {
  rawState.account_setup.account.account_id = accountId;
  await refresh(); markup();
}
async function loadBatch(value = batch()) {
  selectedBatch = value;
  field.value = value.batch_id;
  await optimizationActions['optimization-status'](root);
  markup();
  return value;
}
async function freshBatch() {
  assert.equal(replies.length, 0);
  await switchAccount(ACCOUNT_A);
  await loadBatch();
  requests.length = 0;
  downloads.length = 0;
}
async function downloadedReport() {
  exportReport();
  assert.equal(downloads.length, 1);
  const download = downloads[0];
  assert.equal(download.filename, `aqn-backtest-report-${RUN}.json`);
  return JSON.parse(await blobs.get(download.href).text());
}
function noExport() {
  assert.throws(exportReport, /报告|批次|读取|上下文/);
  assert.equal(downloads.length, 0);
}
async function settle(task) { try { await task; } catch {} }
const checks = [];
async function check(name, body) {
  if (process.env.AQN_UI_SCENARIO && !name.includes(process.env.AQN_UI_SCENARIO)) return;
  await body(); checks.push(name); console.log(`PASS ${name}`);
}

await refresh();
await check('active full report retains fields and unknown fees without archive fallback', async () => {
  await freshBatch();
  const original = report('active');
  replies.push({ url: ACTIVE, body: original });
  await readReport();
  assert.deepEqual(requests.map(row => row.url), [ACTIVE]);
  assert.match(markup(), /CN.SH.600519/);
  assert.match(markup(), /费用：未知/);
  assert.deepEqual(await downloadedReport(), original);
});

await check('explicit original run absence reads archive and downloads every original field', async () => {
  await freshBatch();
  const original = report('archived');
  replies.push({ url: ACTIVE, status: 400, body: {
    error: `BACKTEST_RUN_NOT_FOUND: unknown backtest_id ${RUN}`, code: 'BACKTEST_RUN_NOT_FOUND',
  } },
    { url: ARCHIVED, body: original });
  await readReport();
  assert.deepEqual(requests.map(row => row.url), [ACTIVE, ARCHIVED]);
  assert.deepEqual(await downloadedReport(), original);
  assert.equal(original.fees.report.total, null);
});

await check('permission recovery generic missing and real archive failures remain explicit', async () => {
  for (const code of ['PROFILE_LEASE_NOT_OWNER', 'PROFILE_RESTORE_PENDING', 'ACCOUNT_MISMATCH',
    'BACKTEST_RUN_NOT_REPORTABLE', 'NOT_FOUND']) {
    await freshBatch();
    replies.push({ url: ACTIVE, status: 403, body: { error: code } });
    await assert.rejects(readReport(), error => error.code === code);
    assert.deepEqual(requests.map(row => row.url), [ACTIVE]);
    noExport();
  }
  for (const code of ['BACKTEST_RUN_NOT_FOUND', 'BACKTEST_ARCHIVE_REPORT_INVALID']) {
    await freshBatch();
    replies.push({ url: ACTIVE, status: 404, body: { error_code: 'BACKTEST_RUN_NOT_FOUND' } },
      { url: ARCHIVED, status: 422, body: { error: code } });
    await assert.rejects(readReport(), error => error.code === code);
    assert.deepEqual(requests.map(row => row.url), [ACTIVE, ARCHIVED]);
    noExport();
  }
  await freshBatch();
  replies.push({ url: ACTIVE, status: 403, body: {
    error: 'BACKTEST_RUN_NOT_FOUND: misleading message', code: 'PROFILE_LEASE_NOT_OWNER',
  } });
  await assert.rejects(readReport());
  assert.deepEqual(requests.map(row => row.url), [ACTIVE], 'stable owner code wins over missing-like text');
  noExport();
});

await check('wrong run account and summary payloads cannot be cached or exported', async () => {
  for (const invalid of [
    { ...report(), backtest_id: 'bt-wrong-original-id' },
    { ...report(), account_id: ACCOUNT_B },
    { backtest_id: RUN, status: 'COMPLETED', metrics: { return_pct: 1 } },
    { ...report(), fills: undefined },
  ]) {
    for (const source of [ACTIVE, ARCHIVED]) {
      await freshBatch();
      if (source === ARCHIVED) replies.push({ url: ACTIVE, status: 404, body: { error: 'BACKTEST_RUN_NOT_FOUND' } });
      replies.push({ url: source, body: invalid });
      await assert.rejects(readReport());
      assert.equal(requests.length, source === ACTIVE ? 1 : 2);
      noExport();
    }
  }
});

await check('account change and A-B-A roundtrip discard prior report responses', async () => {
  for (const roundtrip of [false, true]) {
    await freshBatch();
    const pending = deferred();
    replies.push({ url: ACTIVE, pending });
    const reading = readReport();
    await switchAccount(ACCOUNT_B);
    if (roundtrip) await switchAccount(ACCOUNT_A);
    pending.resolve(response(report('stale-account')));
    await settle(reading);
    noExport();
    if (!roundtrip) { await switchAccount(ACCOUNT_A); noExport(); }
  }
});

await check('stale active absence cannot start archive fallback and late archive reply is discarded', async () => {
  await freshBatch();
  const missing = deferred();
  replies.push({ url: ACTIVE, pending: missing });
  const missingRead = readReport();
  await switchAccount(ACCOUNT_B);
  missing.resolve(response({ error: 'BACKTEST_RUN_NOT_FOUND', code: 'BACKTEST_RUN_NOT_FOUND' }, 400));
  await settle(missingRead);
  assert.deepEqual(requests.map(row => row.url), [ACTIVE]);
  await switchAccount(ACCOUNT_A);
  noExport();

  await freshBatch();
  const oldBatch = selectedBatch, archived = deferred();
  replies.push({ url: ACTIVE, status: 400, body: { error: 'BACKTEST_RUN_NOT_FOUND' } },
    { url: ARCHIVED, pending: archived });
  const archivedRead = readReport();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(requests.map(row => row.url), [ACTIVE, ARCHIVED]);
  await loadBatch();
  archived.resolve(response(report('late-archive')));
  await settle(archivedRead);
  noExport();
  await loadBatch(oldBatch);
  noExport();
});

await check('batch selection invalidates prior read before new status response and after roundtrip', async () => {
  await freshBatch();
  const originalBatch = selectedBatch, pendingReport = deferred(), pendingStatus = deferred();
  const nextBatch = batch();
  directoryItems = [{ batch_id: nextBatch.batch_id }];
  await optimizationActions['optimization-history-list'](root);
  replies.push({ url: ACTIVE, pending: pendingReport });
  const reading = readReport();
  statusReply = pendingStatus.promise;
  const selection = optimizationActions['optimization-history-select'](root, {
    getAttribute: name => name === 'data-batch-id' ? nextBatch.batch_id : null,
  });
  pendingReport.resolve(response(report('stale-during-selection')));
  await settle(reading);
  noExport();
  selectedBatch = nextBatch;
  pendingStatus.resolve(response(nextBatch));
  await selection;
  noExport();
  await loadBatch(originalBatch);
  noExport();
});

await check('late duplicate cannot overwrite latest report while same-context refresh stays valid', async () => {
  await freshBatch();
  const first = deferred(), second = deferred();
  replies.push({ url: ACTIVE, pending: first }, { url: ACTIVE, pending: second });
  const earlyRead = readReport(), newerRead = readReport();
  const newest = report('newest-response');
  second.resolve(response(newest));
  await newerRead;
  first.resolve(response(report('late-old-response')));
  await settle(earlyRead);
  assert.deepEqual(await downloadedReport(), newest);
  await freshBatch();
  const same = deferred();
  replies.push({ url: ACTIVE, pending: same });
  const sameRead = readReport();
  await refresh(); markup();
  const stillCurrent = report('same-context-refresh');
  same.resolve(response(stillCurrent));
  await sameRead;
  assert.deepEqual(await downloadedReport(), stillCurrent);
});

await check('cold unopened Paper history reads and exports through only original read routes', async () => {
  const originalApplication = rawState.application, originalRuntime = rawState.runtime;
  rawState.application = { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false };
  rawState.runtime = { ledger_capability: false };
  try {
    await freshBatch();
    const original = report('cold-archived');
    replies.push({ url: ACTIVE, status: 400, body: {
      error: `BACKTEST_RUN_NOT_FOUND: unknown backtest_id ${RUN}`, code: 'BACKTEST_RUN_NOT_FOUND',
    } }, { url: ARCHIVED, body: original });
    await readReport();
    assert.deepEqual(requests.map(row => row.url), [ACTIVE, ARCHIVED]);
    assert.deepEqual(await downloadedReport(), original);
  } finally {
    rawState.application = originalApplication;
    rawState.runtime = originalRuntime;
  }
});

await check('stale rendered batch buttons cannot reuse a matching run in another selected batch', async () => {
  await freshBatch();
  const oldBatchId = selectedBatch.batch_id;
  await loadBatch();
  requests.length = 0;
  replies.push({ url: ACTIVE, body: report('new-selected-batch') });
  await readReport();
  const staleTrigger = { getAttribute: name => name === 'data-backtest-id' ? RUN
    : name === 'data-batch-id' ? oldBatchId : null };
  await assert.rejects(async () => optimizationActions['optimization-report'](root, staleTrigger));
  assert.throws(() => optimizationActions['optimization-report-export'](root, staleTrigger));
  assert.deepEqual(requests.map(row => row.url), [ACTIVE]);
  assert.equal(downloads.length, 0);
});

assert.equal(replies.length, 0);
assert.ok(requests.every(row => [ACTIVE, ARCHIVED, STATUS, DIRECTORY].includes(row.url)));
console.log(`Controlled optimization archived-report UI: ${checks.length} new scenarios passed; no model, submission, resume, approval or runtime-start route called.`);
