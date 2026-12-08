// Actual terminal view/actions/store/API, controlled transport only.
import assert from 'node:assert/strict';
import { test } from 'node:test';

globalThis.window = { location: { hash: '#/ledger' }, __AQN_TOKEN: 'controlled-token', addEventListener() {} };
globalThis.document = { getElementById() { return null; }, querySelectorAll() { return []; }, addEventListener() {} };
const { renderLedger, ledgerActions } = await import('../src/aq_next/static/js/views/ledger.js');
const { refresh } = await import('../src/aq_next/static/js/terminal/store.js');

function state(account = 'controlled-account', version = 1) {
  return { stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [], application: null, scheduler: null,
    readiness: null, validation: null, runtime: { ledger_capability: true,
      ledger: { account_id: account, version, cash: '100000.00', initial_cash: '100000.00', lots: [], orders: {}, new_enabled: false } } };
}

function report(account = 'controlled-account', version = 1) {
  return { schema: 'AQN-ROUND-ATTRIBUTION-DIAGNOSTIC/1', account_id: account, ledger_version: version,
    read_only: true, repair_available: false, execution_authority: false, new_orders_authorized: false,
    historical_risk_approved: false, quota_history_code: 'QUOTA_HISTORY_UNATTRIBUTED', migration_code: null,
    rows: [{ order_id: '<controlled-order>', status: 'UNKNOWN_BLOCKED', round_key: null, code: 'ROUND_TASK_ORDER_MISSING', proof: null }] };
}

const requests = [];
let current = state();
let diagnostic = async () => ({ ok: true, status: 200, json: async () => report() });
globalThis.fetch = async (path, options) => {
  requests.push({ path, options });
  if (path === '/api/workbench') return { ok: true, status: 200, json: async () => structuredClone(current) };
  assert.equal(path, '/api/round-attribution');
  return diagnostic(options);
};

test('explicit diagnostic GET leaves financial actions idle and escapes source text', async () => {
  await refresh();
  requests.length = 0;
  const initial = renderLedger(current);
  assert.match(initial, /data-act="round-attribution"/);
  assert.doesNotMatch(initial, /ROUND_TASK_ORDER_MISSING/);
  assert.equal(requests.length, 0, 'render does not trigger diagnostics');
  await ledgerActions['round-attribution']();
  assert.deepEqual(requests, [{ path: '/api/round-attribution', options: { headers: { Accept: 'application/json' } } }]);
  const rendered = renderLedger(current);
  assert.match(rendered, /缺证，继续阻断/);
  assert.match(rendered, /&lt;controlled-order&gt;/);
  assert.doesNotMatch(rendered, /<controlled-order>/);
});

test('account or version changes reject a stale response and clear rendered proof', async () => {
  current = state('controlled-account', 2);
  await refresh();
  assert.doesNotMatch(renderLedger(current), /ROUND_TASK_ORDER_MISSING/);
  let finish;
  diagnostic = () => new Promise(resolve => { finish = resolve; });
  const pending = ledgerActions['round-attribution']();
  current = state('other-controlled-account', 2);
  await refresh();
  finish({ ok: true, status: 200, json: async () => report('controlled-account', 2) });
  await assert.rejects(pending, /账户或版本已变化/);
  assert.doesNotMatch(renderLedger(current), /ROUND_TASK_ORDER_MISSING/);
});

test('bootstrap and failed diagnostics offer no repair or fabricated success', async () => {
  current = state();
  current.runtime.ledger_capability = false;
  await refresh();
  assert.match(renderLedger(current), /data-act="round-attribution" disabled/);
  const count = requests.length;
  await assert.rejects(ledgerActions['round-attribution'](), /请先打开模拟账户/);
  assert.equal(requests.length, count);
  current = state();
  await refresh();
  diagnostic = async () => ({ ok: false, status: 503, json: async () => ({ error: 'ROUND_SOURCE_CHANGED' }) });
  await assert.rejects(ledgerActions['round-attribution'](), /ROUND_SOURCE_CHANGED/);
  assert.doesNotMatch(renderLedger(current), /准入记录已齐全/);
});

test('overlapping reads cannot replace the latest request with an older result', async () => {
  const pending = [];
  diagnostic = () => new Promise(resolve => pending.push(resolve));
  const first = ledgerActions['round-attribution']();
  const second = ledgerActions['round-attribution']();
  const latest = report();
  latest.rows[0].code = 'LATEST_CONTROLLED_RESULT';
  pending[1]({ ok: true, status: 200, json: async () => latest });
  await second;
  pending[0]({ ok: true, status: 200, json: async () => report() });
  await first;
  const rendered = renderLedger(current);
  assert.match(rendered, /LATEST_CONTROLLED_RESULT/);
  assert.doesNotMatch(rendered, /ROUND_TASK_ORDER_MISSING/);
});

function eligibleReport({ pending = false } = {}) {
  const value = report(current.runtime.ledger.account_id, current.runtime.ledger.version);
  value.repair_available = true;
  value.rows = [{ order_id: 'controlled-order', status: pending ? 'ROUND_MAINTENANCE_PENDING' : 'ROUND_SOURCE_PROVEN',
    round_key: 'controlled-round', code: null, proof: { proof_digest: 'a'.repeat(64) },
    maintenance_request: pending ? { order_id: 'controlled-order', proof_digest: 'a'.repeat(64),
      expected_ledger_version: current.runtime.ledger.version - 1, command_key: 'original-committed-key' } : null }];
  return value;
}

test('eligible preview posts only fixed scalar binding and never resumes orders', async () => {
  current = state('controlled-account', 10);
  await refresh();
  const value = eligibleReport();
  diagnostic = async options => {
    if (options.method !== 'POST') return { ok: true, status: 200, json: async () => value };
    const payload = JSON.parse(options.body);
    assert.deepEqual(Object.keys(payload).sort(), ['command_key', 'expected_ledger_version', 'order_id', 'proof_digest']);
    assert.equal(options.headers['X-AQN-CSRF'], 'controlled-token');
    assert.equal(payload.expected_ledger_version, 10);
    current.runtime.ledger.version = 11;
    return { ok: true, status: 200, json: async () => ({ action: 'RECORD_ROUND_ATTRIBUTION', status: 'RECORDED_SOURCE_ONLY',
      order_id: payload.order_id, proof_digest: payload.proof_digest, version: 11,
      historical_risk_approved: false, new_orders_authorized: false }) };
  };
  await ledgerActions['round-attribution']();
  assert.match(renderLedger(current), /登记来源归属/);
  requests.length = 0;
  await ledgerActions['record-round-attribution'](null, { getAttribute: () => 'controlled-order' });
  assert.deepEqual(requests.map(item => item.path), ['/api/round-attribution', '/api/workbench']);
  assert.equal(current.runtime.ledger.new_enabled, false);
  assert.doesNotMatch(renderLedger(current), /登记来源归属/);
});

test('pending maintenance finishes the original key/version rather than making a new intent', async () => {
  current = state('controlled-account', 20);
  await refresh();
  const value = eligibleReport({ pending: true });
  diagnostic = async options => {
    if (options.method !== 'POST') return { ok: true, status: 200, json: async () => value };
    assert.deepEqual(JSON.parse(options.body), value.rows[0].maintenance_request);
    return { ok: true, status: 200, json: async () => ({ action: 'RECORD_ROUND_ATTRIBUTION', status: 'RECORDED_SOURCE_ONLY',
      order_id: 'controlled-order', proof_digest: 'a'.repeat(64), version: 20,
      historical_risk_approved: false, new_orders_authorized: false }) };
  };
  await ledgerActions['round-attribution']();
  assert.match(renderLedger(current), /完成会话记录/);
  await ledgerActions['record-round-attribution'](null, { getAttribute: () => 'controlled-order' });
});

test('an account change or UNKNOWN row cannot post a maintenance command', async () => {
  current = state('controlled-account', 30);
  await refresh();
  const value = eligibleReport();
  diagnostic = async () => ({ ok: true, status: 200, json: async () => value });
  await ledgerActions['round-attribution']();
  current = state('other-account', 30);
  await refresh();
  const before = requests.length;
  await assert.rejects(ledgerActions['record-round-attribution'](null, { getAttribute: () => 'controlled-order' }), /来源预览已失效/);
  assert.equal(requests.length, before);
});
