// Focused REQ-05 browser-module checks; fake transport only, no live account or provider.
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { webcrypto } from 'node:crypto';
const base = new URL('../src/aq_next/static/js/', import.meta.url);
const storage = new Map();
globalThis.localStorage = { getItem: key => storage.get(key), setItem: (key, value) => storage.set(key, value), removeItem: key => storage.delete(key) };
globalThis.sessionStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.crypto ??= webcrypto;
globalThis.window = { __AQN_TOKEN: '' };
let modalCount = 0;
let modalAccept = true;
let onModal = null;
class Element {
  constructor(tag) { this.tag = tag; this.children = []; this.events = new Map(); this.style = {}; this.isConnected = true; }
  append(...items) { this.children.push(...items); }
  appendChild(item) { this.children.push(item); return item; }
  setAttribute() {}
  addEventListener(name, fn) { this.events.set(name, fn); }
  focus() {}
  remove() {}
  close() { this.open = false; }
  showModal() {
    this.open = true;
    modalCount += 1;
    const walk = node => [node, ...node.children.flatMap(walk)];
    const button = walk(this).find(node => node.textContent === (modalAccept ? '确认此操作' : '返回修改'));
    queueMicrotask(() => { onModal?.(); button.events.get('click')(); });
  }
}
globalThis.document = { body: new Element('body'), createElement: tag => new Element(tag), getElementById: () => null, querySelectorAll: () => [] };
globalThis.__closePreviewState = { application: { status: 'READY' }, runtime: { ledger_capability: true,
  ledger: { account_id: 'account-a', version: 3, new_enabled: true, account_type: 'PAPER_CASH' } },
  account_configuration: { configuration: { digest: 'config-a' } } };
registerHooks({ load(url, context, next) {
  if (url === new URL('terminal/store.js', base).href) return { format: 'module', shortCircuit: true,
    source: 'export const getState = () => globalThis.__closePreviewState; export const refresh = async () => globalThis.__closePreviewState;' };
  return next(url, context);
} });
const calls = [];
let responseQueue = [];
globalThis.fetch = async (path, init) => {
  const body = JSON.parse(init.body);
  calls.push({ path, body });
  const handler = responseQueue.shift();
  assert.ok(handler, `unexpected ${path}`);
  const response = await handler(body);
  return { ok: response.httpStatus == null || response.httpStatus < 400, status: response.httpStatus || 200, json: async () => response.body ?? response };
};
const api = await import(new URL('api.js', base));
let panel = await import(new URL('terminal/close-batch.js', base));
const ledger = () => globalThis.__closePreviewState.runtime.ledger;
function impactItem(overrides = {}) { return { instrument_id: 'CN.SH.600000', held_quantity: 500, sellable_quantity: 300,
  reserved_quantity: 100, planned_quantity: 200, unavailable_quantity: 300, estimated_fee_total: '5.00',
  estimated_fee_lines: [{ name: '佣金', amount: '5.00' }], reasons: ['T1_NOT_SELLABLE', 'RESERVED_BY_PENDING_SELL'],
  children: [{ quantity: 200, limit_price: '10.20', impact: { estimated_fee_total: '5.00', estimated_fee_lines: [] } }], ...overrides }; }
function ready(request, overrides = {}) { return { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'PREVIEW_READY',
  preview_id: `P-${request.command_key}`, preview_digest: 'digest-frozen', account_id: request.account_id,
  ledger_version: request.expected_ledger_version, operation: 'CLOSE_AVAILABLE', original_terms: null,
  proposed_terms: { action: 'CLOSE_AVAILABLE', items: [{ instrument_id: 'CN.SH.600000', quantity: 200, limit_price: '10.20' }, { instrument_id: 'CN.BJ.920001', quantity: 0, limit_price: null }] },
  impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1', estimated_fee_total: '5.00', items: [impactItem(),
    impactItem({ instrument_id: 'CN.BJ.920001', sellable_quantity: 500, reserved_quantity: 0, planned_quantity: 0, unavailable_quantity: 500,
      estimated_fee_total: null, estimated_fee_lines: [], reasons: ['MISSING_QUOTE'], children: [] })] },
  evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1' }, expires_at: '2099-01-01T00:00:00Z', confirmable: true, ...overrides }; }
function resultItem(overrides = {}) { return { instrument_id: 'CN.SH.600000', initial_held_quantity: 500,
  initial_sellable_quantity: 300, initial_reserved_quantity: 100, planned_quantity: 200, submitted_quantity: 200,
  accepted_receipt_quantity: 200, pending_fill_quantity: 200, filled_quantity: 0, terminal_without_fill_quantity: 0,
  residual_quantity: 300, residual_scope: 'INITIAL_BATCH_UNSUBMITTED', current_position_quantity: 500,
  residual_reasons: ['T1_NOT_SELLABLE'], limit_price: '10.20', receipts: [], order_states: [], ...overrides }; }
function confirmed(request, status = 'PARTIAL', extras = {}) { return { schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status,
  preview_id: request.preview_id, account_id: request.expected_account_id, ledger_version: 4, operation: 'CLOSE_AVAILABLE',
  operation_receipt: { schema: 'AQN-CLOSE-AVAILABLE-RESULT/1', status, command_key: request.command_key, account_id: request.expected_account_id || ledger().account_id,
    completion_state: status === 'RECOVERY_REQUIRED' ? 'RECOVERY_REQUIRED' : 'AWAITING_FILLS',
    account_scope: 'PAPER_CASH_SPOT_ONLY', receipt_state_meaning: 'ACCEPTED_IS_NOT_FILLED', items: extras.items || [resultItem()] },
    ...(Object.hasOwn(extras, 'retry_same_confirmation') ? { retry_same_confirmation: extras.retry_same_confirmation } : {}),
    ...(Object.hasOwn(extras, 'requires_new_preview') ? { requires_new_preview: extras.requires_new_preview } : {}) }; }
if (process.argv.includes('--legacy-account-binding-only')) {
  storage.set('aqn:close-pending:account-a', 'legacy-binding');
  panel = await import(new URL('terminal/close-batch.js?legacy-account-binding', base));
  responseQueue = [body => ({ ...confirmed({ command_key: body.command_key }).operation_receipt,
    account_id: 'account-b', read_only: true, requires_new_preview: false })];
  await assert.rejects(panel.submitCloseBatch(), /旧清仓结果尚未确认/);
  assert.equal(storage.get('aqn:close-pending:account-a'), 'legacy-binding');
  assert.doesNotMatch(panel.closeBatchPanel(globalThis.__closePreviewState), /已提交部分平仓委托|account-b/);
  responseQueue = [body => ({ ...confirmed({ command_key: body.command_key }).operation_receipt,
    account_id: 'account-a', read_only: true, requires_new_preview: false })];
  await panel.submitCloseBatch();
  assert.equal(storage.size, 0);
  assert.equal(calls.length, 2);
  assert.ok(calls.every(call => call.path === '/api/workbench/close_available_result'));
  assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /预览清仓（可卖持仓）/);
  console.log('REQ-05 legacy read-only account binding: mismatched account retains old key; matched known result releases key for fresh preview');
  process.exit(0);
}

const request = { ...api.createManualOrderPreviewRequest(ledger(), 'CLOSE_AVAILABLE', { quantity: 900, limit_price: '1', instrument_id: 'INJECTED' }), command_key: 'preview-check' };
assert.deepEqual(Object.keys(request).sort(), ['account_id', 'command_key', 'expected_ledger_version', 'operation', 'schema']);
const shown = ready(request);
api.validateManualOrderPreview(shown, request);
const text = api.manualOrderPreviewSummaryText(shown);
for (const value of ['account-a', 'CN.SH.600000', 'CN.BJ.920001', 'T+1 尚不可卖', '已被卖出委托冻结', '缺少有效报价', '200 股', '10.20 元/股', '子委托 1', '未提供']) assert.ok(text.includes(value), value);
assert.doesNotMatch(text, /确认后才会提交/);
for (const change of [value => { value.proposed_terms.items[0].quantity = 500; }, value => { value.impact.items[0].held_quantity = null; }, value => { value.impact.items[0].estimated_fee_total = undefined; }]) {
  const invalid = structuredClone(shown); change(invalid); assert.throws(() => api.validateManualOrderPreview(invalid, request), /清仓预览/);
}
let firstPreview;
responseQueue = [body => (firstPreview = ready(body)), () => { ledger().version = 4; throw new Error('lost confirm response'); }];
await assert.rejects(panel.submitCloseBatch(), /lost confirm response/);
const originalConfirm = calls.at(-1).body;
assert.equal(originalConfirm.command_key, calls[0].body.command_key, 'the owner resolves confirmation by the original preview command key');
assert.equal(modalCount, 1);
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /重试原平仓确认/);
assert.doesNotMatch([...storage.values()].join(''), /digest-frozen|P-terminal/);
assert.equal(JSON.parse(storage.get('aqn:close-pending:account-a')).request.expected_ledger_version, 3);
panel = await import(new URL('terminal/close-batch.js?reload-confirm', base));
responseQueue = [body => { assert.deepEqual(body, calls[0].body); return { ...firstPreview, expires_at: '2000-01-01T00:00:00Z' }; },
  body => { assert.deepEqual(body, originalConfirm); return confirmed(body); }];
await panel.submitCloseBatch();
assert.equal(modalCount, 1, 'reload recovers exact approved preview without requesting another approval');
assert.equal(storage.size, 0);
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /已提交部分平仓委托/);
assert.doesNotMatch(panel.closeBatchPanel(globalThis.__closePreviewState), /已全部成交|平仓已完成/);

// Recovery receipts use HTTP 409 and preserve exact confirmation, even after state advances.
responseQueue = [body => ready(body), body => ({ httpStatus: 409, body: confirmed(body, 'RECOVERY_REQUIRED', { retry_same_confirmation: true,
  items: [resultItem({ residual_reasons: ['MANUAL_ORDER_RESULT_UNKNOWN'] })] }) })];
await panel.submitCloseBatch();
const recoveryConfirm = calls.at(-1).body;
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /部分操作结果未知/);
ledger().version = 9;
responseQueue = [body => { assert.deepEqual(body, recoveryConfirm); return confirmed(body, 'PARTIAL', { requires_new_preview: true }); }];
await panel.submitCloseBatch();
assert.equal(storage.size, 0);
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /需重新预览当前持仓/);

// A different account cannot see or continue an in-flight preview; returning resumes that original request.
let resolvePreview;
responseQueue = [body => new Promise(resolve => { resolvePreview = () => resolve(ready(body)); })];
const awaiting = panel.submitCloseBatch();
await new Promise(resolve => setImmediate(resolve));
const aState = globalThis.__closePreviewState;
globalThis.__closePreviewState = { ...aState, runtime: { ...aState.runtime, ledger: { ...ledger(), account_id: 'account-b' } } };
resolvePreview(); await awaiting;
assert.doesNotMatch(panel.closeBatchPanel(globalThis.__closePreviewState), /account-a|重试原平仓|CN.SH.600000/);
const confirmsBeforeReturn = calls.filter(call => call.path.endsWith('/confirm')).length;
globalThis.__closePreviewState = aState;
modalAccept = false;
responseQueue = [body => ready(body)];
await panel.submitCloseBatch();
assert.equal(calls.filter(call => call.path.endsWith('/confirm')).length, confirmsBeforeReturn);
assert.equal(storage.size, 0);

// A switch during user review prevents confirmation even if the former dialog's button is accepted.
modalAccept = true;
onModal = () => { globalThis.__closePreviewState = { ...aState, runtime: { ...aState.runtime, ledger: { ...ledger(), account_id: 'account-b' } } }; };
responseQueue = [body => ready(body)];
await assert.rejects(panel.submitCloseBatch(), /确认期间账户/);
assert.equal(calls.filter(call => call.path.endsWith('/confirm')).length, confirmsBeforeReturn);
globalThis.__closePreviewState = aState; onModal = null;

// Definite HTTP 409 preview refusal releases only that failed preview, and never calls confirm.
responseQueue = [() => ({ httpStatus: 409, body: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'STALE', error_code: 'MANUAL_ORDER_PREVIEW_STALE' } })];
await panel.submitCloseBatch();
assert.equal(storage.size, 0);
assert.equal(calls.filter(call => call.path.endsWith('/confirm')).length, confirmsBeforeReturn);

// A stored direct-close key is read only: unknown keeps it, complete receipt releases it for a new preview.
storage.set('aqn:close-pending:account-a', 'old-direct-batch');
panel = await import(new URL('terminal/close-batch.js?legacy', base));
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /核对旧清仓结果/);
responseQueue = [body => { assert.deepEqual(body, { command_key: 'old-direct-batch' }); return {
  httpStatus: 503, body: { schema: 'AQN-CLOSE-AVAILABLE-RESULT/1', command_key: body.command_key,
    status: 'UNKNOWN', account_id: ledger().account_id, read_only: true, requires_new_preview: true, error_code: 'CLOSE_AVAILABLE_PLAN_NOT_FOUND' } }; }];
await panel.submitCloseBatch();
assert.equal(storage.get('aqn:close-pending:account-a'), 'old-direct-batch');
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /旧清仓结果未知/);
responseQueue = [body => ({ ...confirmed({ command_key: body.command_key }).operation_receipt, read_only: true, requires_new_preview: true })];
await panel.submitCloseBatch();
assert.equal(storage.size, 0);
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /需重新预览当前持仓/);
assert.equal(calls.filter(call => call.path.endsWith('/close_available_result')).length, 2);
// A fully known legacy query may report no need to replace its old plan; new actions still start at preview.
storage.set('aqn:close-pending:account-a', 'old-known-complete');
panel = await import(new URL('terminal/close-batch.js?legacy-complete', base));
responseQueue = [body => ({ ...confirmed({ command_key: body.command_key }).operation_receipt,
  read_only: true, requires_new_preview: false })];
await panel.submitCloseBatch();
assert.equal(storage.size, 0);
assert.match(panel.closeBatchPanel(globalThis.__closePreviewState), /预览清仓（可卖持仓）/);


// Malformed frozen children cannot silently become confirmable.
for (const change of [value => { value.impact.items[0].children = [{}]; },
  value => { value.impact.items[0].children[0].quantity = 100; },
  value => { value.impact.items[0].children[0].limit_price = '1.00'; }]) {
  const invalid = structuredClone(shown); change(invalid);
  assert.throws(() => api.validateManualOrderPreview(invalid, request), /清仓预览/);
}

const replaceRequest = { schema: request.schema, command_key: 'replace', operation: 'REPLACE', account_id: 'account-a', expected_ledger_version: 9,
  order_id: 'O-111111111111111111111111', quantity: 200, limit_price: '10.20' };
const replacement = { ...ready(replaceRequest), operation: 'REPLACE', original_terms: { instrument_id: 'CN.SH.600000', side: 'SELL', quantity: 300, limit_price: '10.30' },
  proposed_terms: { instrument_id: 'CN.SH.600000', side: 'SELL', quantity: 200, limit_price: '10.2' },
  impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1', order_quantities: { original_order: { order_id: replaceRequest.order_id,
    before_confirm: { total_quantity: 300, filled_quantity: 100, remaining_quantity: 200, cancelled_quantity: 0 }, remaining_quantity_cancelled_on_confirm: 200 },
    new_order_after_acceptance: { total_quantity: 200 } } } };
api.validateManualOrderPreview(replacement, replaceRequest);
assert.match(api.manualOrderPreviewConfirmationText(replacement), /原订单已成交数量（保留）：100 股/);
assert.match(api.manualOrderPreviewConfirmationText(replacement), /新单数量不含历史已成交/);
for (const change of [value => { value.proposed_terms.quantity = 100; }, value => { value.proposed_terms.limit_price = '11.2'; },
  value => { value.impact.order_quantities.original_order.order_id = 'another'; }]) {
  const invalid = structuredClone(replacement); change(invalid); assert.throws(() => api.validateManualOrderPreview(invalid, replaceRequest), /改单预览/);
}
const replacementConfirm = api.createManualOrderConfirmRequest(replacement, 'replace-confirm');
assert.throws(() => api.validateManualOrderConfirm({ schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED', preview_id: replacement.preview_id,
  account_id: 'account-a', operation: 'REPLACE', ledger_version: 10 }, replacementConfirm, 'REPLACE'), /类型不匹配/);
const badReceipt = confirmed(originalConfirm); badReceipt.operation_receipt.items = [{}];
assert.throws(() => api.validateManualOrderConfirm(badReceipt, originalConfirm, 'CLOSE_AVAILABLE'), /回执/);
const priorDocument = globalThis.document;
globalThis.document = undefined;
assert.throws(() => api.requestManualOrderPreviewConfirmation(replacement, 'replace-confirm'), /完整影响预览/);
globalThis.document = priorDocument;
assert.ok(calls.every(call => ['/api/workbench/manual_order/preview', '/api/workbench/manual_order/confirm', '/api/workbench/close_available_result'].includes(call.path)));
console.log('REQ-05 shared preview / close panel: frozen detail, replace binding, original-token recovery, HTTP recovery, account isolation and no direct orders passed');
