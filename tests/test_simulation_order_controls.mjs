import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// Exercise the simulation page's order controls against a real pending order
// and a terminal one.  The page module registers its listeners at import time,
// so only the function definitions are evaluated; the wiring itself is not
// under test here.
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.listeners = {};
    this.textContent = '';
    this.className = '';
    this.value = '';
    this.disabled = false;
    this.type = '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
}

const elements = new Map();
const previewCalls = [];
const confirmCalls = [];
const lookupCalls = [];
const confirmations = [];
const completedIntents = [];
const confirmResultResponses = [];
const confirmReplies = [];
const previewReplies = [];
let currentState = null;
const previewByKey = new Map();
const pendingByAccount = new Map();
function ownerConfirmation(request) {
  const preview = previewByKey.get(request.command_key);
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',
    status: { SUBMIT: 'ACCEPTED', CANCEL: 'CANCELLED', REPLACE: 'REPLACED' }[preview.operation],
    preview_id: preview.preview_id,
    account_id: preview.account_id,
    ledger_version: preview.ledger_version + 1,
    operation: preview.operation,
    operation_receipt: { order_id: 'replacement', state: 'ACCEPTED' },
  };
}
const context = {
  console,
  document: {
    getElementById: (id) => {
      if (!elements.has(id)) elements.set(id, new Element());
      return elements.get(id);
    },
    createElement: (tag) => new Element(tag),
  },
  window: {
    confirm: (message) => { confirmations.push(message); return true; },
    aqnRefreshWorkbench: async () => {},
  },
  getWorkbench: () => currentState,
  visibleLedger: (state) => state?.ledger || null,
  isCreditAccount: () => false,
  previewManualOrder: async (request) => {
    previewCalls.push(request);
    const refusal = previewReplies.shift();
    if (refusal instanceof Error) throw refusal;
    if (refusal) return refusal;
    const response = {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1',
      status: 'PREVIEW_READY',
      preview_id: `preview-${previewCalls.length}`,
      preview_digest: `digest-${previewCalls.length}`,
      account_id: request.account_id,
      ledger_version: request.expected_ledger_version,
      operation: request.operation,
      original_terms: { order_id: request.order_id, side: 'BUY', instrument_id: 'CN.SH.600000', quantity: 100 },
      proposed_terms: { order_id: request.order_id, quantity: request.quantity ?? 100 },
      impact: {
        estimated_fee_total: '0.00',
        cash: { available_before: '100000.00', available_after_reservation_change: '100000.00' },
        sellable_quantity: { currently_sellable: 0, after_reservation_change: 0 },
      },
      evidence: { ledger_digest: 'test-ledger-digest' },
      expires_at: '2026-10-11T03:30:00Z',
      confirmable: true,
    };
    previewByKey.set(request.command_key, response);
    return response;
  },
  confirmManualOrderPreview: async (request) => {
    confirmCalls.push(request);
    const reply = confirmReplies.shift();
    if (reply instanceof Error) throw reply;
    if (reply) return reply;
    const response = ownerConfirmation(request);
    confirmResultResponses.push(response);
    return response;
  },
  readPendingManualConfirmation: (accountId) => pendingByAccount.get(accountId),
  readRetainedManualConfirmations: () => ({ status: 'AVAILABLE', records: [] }),
  rememberPendingManualConfirmation: (accountId, operation, confirm_request) => {
    pendingByAccount.set(accountId, { operation, confirm_request });
    return { persistence: 'SAVED' };
  },
  forgetPendingManualConfirmation: (accountId) => pendingByAccount.delete(accountId),
  readManualOrderConfirmation: async (request) => {
    lookupCalls.push(request);
    return { status: 'FOUND', result: ownerConfirmation(request) };
  },
  validateManualOrderConfirmationLookup: (result) => result,
  createManualOrderPreviewRequest: (ledger, operation, terms) => ({
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1',
    operation,
    account_id: ledger.account_id,
    expected_ledger_version: ledger.version,
    ...terms,
  }),
  createManualOrderConfirmRequest: (preview, commandKey) => ({
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',
    command_key: commandKey,
    preview_id: preview.preview_id,
    preview_digest: preview.preview_digest,
    expected_account_id: preview.account_id,
    expected_ledger_version: preview.ledger_version,
  }),
  validateManualOrderPreview: (response) => response,
  validateManualOrderConfirm: (response) => response,
  requestManualOrderPreviewConfirmation: async (preview) => {
    const message = `请核对本次 Paper 操作：${preview.operation}`;
    confirmations.push(message);
    return context.window.confirm(message);
  },
  MANUAL_ORDER_UNKNOWN_MESSAGE: '正在确认上次操作，重试不会新建订单。',
  retryCommandKey: (intent) => `${intent}-key`,
  completeCommandIntent: (...args) => completedIntents.push(args),
  newCommandKey: () => 'fallback-key',
  notice: () => {},
  setTimeout,
  JSON,
  Number,
  String,
  Boolean,
  Object,
  Array,
  Set,
  Map,
  Math,
  Date,
  Promise,
  Error,
};
vm.createContext(context);

const source = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/simulation.js', import.meta.url),
  'utf8',
);
// Keep the declarations; drop the import statements (including multi-line ones)
// and the top-level listener registrations.
const sliceEnd = source.indexOf("$('account-setup-form').addEventListener(");
assert.ok(sliceEnd > 0, 'the page wiring marker must still exist');
const declarations = source
  .slice(0, sliceEnd)
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '');
assert.ok(!/^\s*import\b/m.test(declarations), 'all import statements must be removed');
vm.runInContext(
  `${declarations}\nglobalThis.orderControls = orderControls;\n` +
    `globalThis.retryPendingManualConfirm = retryPendingManualConfirm;\n` +
    `globalThis.previewAndConfirmManualOrder = previewAndConfirmManualOrder;\n` +
    `globalThis.getPendingManualConfirm = () => pendingManualConfirm;`,
  context,
);

const descendants = (element) => [
  element,
  ...element.children.flatMap((child) =>
    child instanceof Element ? descendants(child) : []),
];
const buttonsOf = (nodes) =>
  descendants({ children: nodes }).filter((item) => item instanceof Element && item.tag === 'button');
const labelOf = (element) => element.textContent;

const pending = {
  state: 'ACCEPTED',
  terms: { side: 'BUY', instrument_id: 'CN.SH.600000', quantity: 100, limit_price: '9.12' },
};
const openApplication = {
  application: { status: 'READY' },
  ledger: { account_id: 'cash-test-account', version: 17 },
};
currentState = openApplication;

const pendingControls = context.orderControls('O-1', pending, openApplication);
const pendingButtons = buttonsOf(pendingControls).map(labelOf);
assert.ok(pendingButtons.includes('撤销该订单'), 'a pending order offers cancellation');
assert.ok(pendingButtons.includes('预览并确认改单'), 'a pending order offers a clear replacement action');
const inputs = descendants({ children: pendingControls })
  .filter((item) => item instanceof Element && item.tag === 'input');
assert.equal(inputs.length, 2, 'replacement exposes a quantity and a limit price');
assert.equal(inputs[0].value, '100', 'the replacement form is prefilled from the order');
assert.equal(inputs[1].value, '9.12');
assert.equal(inputs[1].attrs['aria-label'], '改单限价（选填）');
assert.equal(inputs[1].placeholder, '留空沿用原价');
inputs[1].value = '   ';
await buttonsOf(pendingControls).find((button) => labelOf(button) === '预览并确认改单').listeners.click();
assert.equal(previewCalls.length, 1, 'replacement first requests an owner-issued server preview');
assert.equal(previewCalls[0].operation, 'REPLACE');
assert.equal(previewCalls[0].order_id, 'O-1');
assert.equal(previewCalls[0].quantity, 100);
assert.equal(Object.hasOwn(previewCalls[0], 'limit_price'), false, 'blank price asks the owner to resolve the existing price');
assert.equal(confirmCalls.length, 1, 'the explicit approval confirms the preview');
assert.equal(confirmCalls[0].command_key, previewCalls[0].command_key);
assert.equal(Object.hasOwn(confirmCalls[0], 'quantity'), false, 'confirmation carries no changed terms');
assert.match(confirmations[0], /请核对本次 Paper 操作：REPLACE/);
assert.equal(context.getPendingManualConfirm(), null, 'accepted replacement clears its exact confirmation identity');

let acceptNextConfirmation = false;
context.window.confirm = (message) => {
  confirmations.push(message);
  return acceptNextConfirmation;
};
const cancelledControls = context.orderControls('O-CANCEL', pending, openApplication);
await buttonsOf(cancelledControls).find((button) => labelOf(button) === '预览并确认改单').listeners.click();
assert.equal(previewCalls.length, 2, 'a declined owner preview remains read-only');
assert.equal(confirmCalls.length, 1, 'declining a preview sends no confirmation request');

const cancelControls = context.orderControls('O-CANCEL', pending, openApplication);
await buttonsOf(cancelControls).find((button) => labelOf(button) === '撤销该订单').listeners.click();
assert.equal(previewCalls.length, 3);
assert.equal(previewCalls[2].operation, 'CANCEL');
assert.equal(previewCalls[2].order_id, 'O-CANCEL');
assert.equal(confirmCalls.length, 1, 'canceling the server preview does not mutate the ledger');

acceptNextConfirmation = true;
confirmReplies.push(new Error('network outcome unknown'));
const unknownControls = context.orderControls('O-UNKNOWN', pending, openApplication);
await buttonsOf(unknownControls).find((button) => labelOf(button) === '预览并确认改单').listeners.click();
const unresolved = context.getPendingManualConfirm();
assert.ok(unresolved, 'a lost confirmation response keeps the pending exact identity');
const unresolvedBody = unresolved.confirmRequest;
const previewsBeforeRetry = previewCalls.length;
const confirmsBeforeRetry = confirmCalls.length;
await context.retryPendingManualConfirm();
assert.equal(previewCalls.length, previewsBeforeRetry, 'retry does not create another server preview');
assert.equal(confirmCalls.length, confirmsBeforeRetry, 'read-only lookup does not send a second confirmation');
assert.deepEqual(lookupCalls.at(-1), unresolvedBody, 'lookup preserves the exact confirmation body and key');
assert.equal(context.getPendingManualConfirm(), null, 'an exact receipt resolves the pending command');

const staleHttpError = new Error('MANUAL_ORDER_PREVIEW_STALE');
staleHttpError.body = { error_code: 'MANUAL_ORDER_PREVIEW_STALE' };
confirmReplies.push(staleHttpError);
const confirmedBeforeStale = confirmCalls.length;
const completedBeforeStale = completedIntents.length;
await assert.rejects(
  context.previewAndConfirmManualOrder('CANCEL', { order_id: 'O-STALE-HTTP' }, 'cancel-stale-http'),
  /MANUAL_ORDER_PREVIEW_STALE/,
);
assert.equal(confirmCalls.length, confirmedBeforeStale + 1);
assert.equal(context.getPendingManualConfirm(), null, 'a typed HTTP stale response releases the pending confirmation');
assert.equal(completedIntents.length, completedBeforeStale + 1,
  'the known stale error_code completes the original intent');

const notReadyHttpError = new Error('MANUAL_ORDER_PREVIEW_NOT_READY');
notReadyHttpError.body = { error_code: 'MANUAL_ORDER_PREVIEW_NOT_READY' };
previewReplies.push(notReadyHttpError);
const confirmedBeforeNotReady = confirmCalls.length;
const completedBeforeNotReady = completedIntents.length;
await assert.rejects(
  context.previewAndConfirmManualOrder('CANCEL', { order_id: 'O-NOT-READY' }, 'cancel-not-ready'),
  /MANUAL_ORDER_PREVIEW_NOT_READY/,
);
assert.equal(confirmCalls.length, confirmedBeforeNotReady, 'NOT_READY preview sends no confirmation');
assert.equal(completedIntents.length, completedBeforeNotReady + 1,
  'the known not-ready error_code releases the preview intent');

for (const terminal of ['FILLED', 'CANCELLED', 'REPLACED', 'NO_EVENT', 'NO_FILL', 'EXPIRED_UNFILLED', 'EXPIRED_PARTIAL']) {
  const nodes = context.orderControls('O-2', { state: terminal, terms: pending.terms }, openApplication);
  assert.equal(buttonsOf(nodes).length, 0, `${terminal} offers no lifecycle action`);
  assert.ok(
    descendants({ children: nodes }).some((item) =>
      typeof item === 'string' || (item.textContent || '').includes('终态')),
    `${terminal} explains why no action is offered`,
  );
}

const closed = context.orderControls('O-3', pending, {});
assert.equal(buttonsOf(closed).length, 0, 'no application means no order lifecycle action');
assert.ok(
  descendants({ children: closed }).some((item) =>
    (item.textContent || '').includes('打开 Paper 宿主')),
  'the closed state explains what to do first',
);

console.log('simulation order controls behave correctly');
