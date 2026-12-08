// Focused source-level Home UI checks for the REQ-05 replace/close additions.
// Actual UI/API modules run against deterministic DOM and HTTP owner fixtures.
// These checks do not contact providers, real accounts, or a native application.
import assert from 'node:assert/strict';
import test from 'node:test';
import { createHash, webcrypto } from 'node:crypto';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);
const requestLog = [];
const chatResponses = [];
const previewResponses = [];
const confirmResponses = [];
const modalTexts = [];
const rootListeners = new Map();
const orderId = `O-${'a'.repeat(24)}`;
const editedOrderId = `O-${'b'.repeat(24)}`;
let acceptPreview = false;
let beforeModalChoice = null;
let state;

const descendants = node => [node, ...(node.children || []).flatMap(descendants)];
class MockElement {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.listeners = new Map();
    this.attrs = new Map();
    this.style = {};
    this.textContent = '';
    this.disabled = false;
    this.isConnected = false;
    this.open = false;
  }
  append(...children) { this.children.push(...children); }
  appendChild(child) { this.children.push(child); child.isConnected = true; return child; }
  addEventListener(type, fn) {
    const handlers = this.listeners.get(type) || [];
    handlers.push(fn);
    this.listeners.set(type, handlers);
  }
  setAttribute(key, value) { this.attrs.set(key, String(value)); }
  getAttribute(key) { return this.attrs.get(key) ?? null; }
  focus() {}
  remove() { this.isConnected = false; }
  close(value) { this.open = false; this.returnValue = value; }
  showModal() {
    this.open = true;
    const nodes = descendants(this);
    // Ignore optional diagnostic JSON: user-facing content itself must explain
    // the order's effects without making the user open technical details.
    const visibleNodes = node => node.tag === 'details' ? []
      : [node, ...(node.children || []).flatMap(visibleNodes)];
    modalTexts.push(visibleNodes(this).map(node => node.textContent || '').join('\n'));
    const choice = nodes.find(node => node.tag === 'button'
      && node.textContent === (acceptPreview ? '确认此操作' : '返回修改'));
    assert.ok(choice, 'the owner preview offers an explicit confirm/cancel choice');
    queueMicrotask(async () => {
      const hook = beforeModalChoice;
      beforeModalChoice = null;
      if (hook) await hook();
      choice.click();
    });
  }
  click() {
    for (const handler of this.listeners.get('click') || []) {
      handler({ target: this, preventDefault() {} });
    }
  }
}

globalThis.crypto ??= webcrypto;
globalThis.window = {
  location: { hash: '#/home' }, __AQN_TOKEN: '', addEventListener() {}, scrollTo() {},
  confirm() { assert.fail('new manual operations require the full impact preview dialog'); },
};
globalThis.sessionStorage = {
  values: new Map(),
  getItem(key) { return this.values.get(key) ?? null; },
  setItem(key, value) { this.values.set(key, String(value)); },
  removeItem(key) { this.values.delete(key); },
};
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.document = {
  activeElement: null, body: new MockElement('body'), hidden: false,
  visibilityState: 'visible', getElementById: () => null,
  querySelector: () => null, querySelectorAll: () => [],
  createElement: tag => new MockElement(tag), addEventListener() {}, removeEventListener() {},
};
globalThis.CustomEvent = class CustomEvent {
  constructor(type, init = {}) { this.type = type; this.detail = init.detail ?? null; }
};

function accountState(accountId) {
  return {
    stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false, snapshots: [], results: [],
    resource_gaps: [], recovery_errors: [], readiness: null,
    runtime: { ledger_capability: true, ledger: {
      account_id: accountId, account_type: 'PAPER_CASH', version: 4,
      cash: '100000.00', available_cash: '100000.00', initial_cash: '100000.00',
      new_enabled: true, paused: false, lots: [], orders: {},
    } },
    application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
    scheduler: null, validation: null,
    account_setup: { status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, initial_cash: '100000.00' } },
    account_configuration: { status: 'CONFIGURED', configuration: { digest: 'config-1', symbols: [] } },
    account_assembly: { status: 'ASSEMBLED', assembly: {} },
    strategy_workspace: { messages: [], executable_presets: {
      configuration_digest: 'config-1',
      activation: { active_reference: { preset_digest: 'preset-1' }, activation_generation: 3 },
    } },
  };
}
const jsonResponse = (body, status = 200) => ({
  ok: status >= 200 && status < 300, status, async json() { return body; },
});
async function nextOwnerResponse(queue, request) {
  assert.ok(queue.length, `unexpected owner request: ${request.path}`);
  let response = queue.shift();
  if (typeof response === 'function') response = await response(request);
  return response?.httpStatus ? jsonResponse(response.body, response.httpStatus) : jsonResponse(response);
}
globalThis.fetch = async (path, init = {}) => {
  const method = String(init.method || 'GET').toUpperCase();
  const body = init.body ? JSON.parse(init.body) : null;
  const request = { path: String(path), method, body, signal: init.signal || null };
  requestLog.push(request);
  if (method === 'GET' && path === '/api/workbench') return jsonResponse(state);
  if (method === 'POST' && path === '/api/workbench/home_chat') {
    assert.ok(chatResponses.length, 'every chat response is explicitly supplied by the fixture');
    const next = chatResponses.shift();
    const response = {
      ...next,
      action_proposal: next.action_proposal ? {
        ...next.action_proposal,
        command_key: `HOME-PREVIEW-${createHash('sha256').update(body.command_key).digest('hex')}`,
      } : null,
    };
    state.strategy_workspace.messages.push({
      message_id: `assistant-${requestLog.length}`, sender_type: 'AGENT',
      content: response.reply, evidence: { home_conversation: { origin: 'PARSER', response } },
    });
    return jsonResponse(response);
  }
  if (method === 'POST' && path === '/api/workbench/manual_order/preview') {
    return nextOwnerResponse(previewResponses, request);
  }
  if (method === 'POST' && path === '/api/workbench/manual_order/confirm') {
    return nextOwnerResponse(confirmResponses, request);
  }
  assert.ok(!/replace_order|close_available/.test(String(path)),
    'Home never bypasses the owner preview/confirm routes');
  return jsonResponse({ error: 'NOT_AVAILABLE_IN_FOCUSED_FIXTURE' }, 404);
};

state = accountState('home-test-initial');
const { refresh, getState } = await import(new URL('terminal/store.js', staticRoot));
const { homeConversationActions, initHomeRuntimePolicies, renderHomeConversationPanel } =
  await import(new URL('views/home.js', staticRoot));
const renderedHost = { outerHTML: '' };
const root = {
  addEventListener(type, fn) {
    const handlers = rootListeners.get(type) || [];
    handlers.push(fn);
    rootListeners.set(type, handlers);
  },
  contains: () => true, querySelectorAll: () => [],
  querySelector(selector) {
    return selector === '[data-home-conversation]' ? renderedHost : null;
  },
};
await refresh();
await initHomeRuntimePolicies({ root, document: globalThis.document });

const posts = endpoint => requestLog.filter(item => item.method === 'POST' && item.path.endsWith(endpoint));
const previewPosts = () => posts('/manual_order/preview');
const confirmPosts = () => posts('/manual_order/confirm');
const chatPosts = () => posts('/home_chat');
const panel = () => renderHomeConversationPanel(getState());
async function resetAccount(suffix) {
  assert.equal(chatResponses.length + previewResponses.length + confirmResponses.length, 0,
    'prior scenario consumed every expected response');
  state = accountState(`home-manual-${suffix}`);
  acceptPreview = false;
  beforeModalChoice = null;
  await refresh();
}
function setInput(attribute, name, value) {
  const target = {
    value,
    matches: selector => attribute === 'data-home-chat-input' && selector === `[${attribute}="${name}"]`,
    getAttribute: key => key === attribute ? name : null,
  };
  for (const fn of rootListeners.get('input') || []) fn({ target });
}
const setOrderField = (name, value) => setInput('data-home-order-field', name, value);
function proposal(operation = 'REPLACE', fields = {}) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1',
    command_key: `HOME-PREVIEW-${'a'.repeat(64)}`,
    operation, account_id: state.runtime.ledger.account_id,
    expected_ledger_version: state.runtime.ledger.version,
    ...(operation === 'REPLACE' ? { order_id: orderId, quantity: 200, limit_price: '10.20' } : {}),
    ...fields,
  };
}
const chatResponse = (actionProposal, blockers = []) => ({
  reply: actionProposal ? '已按明确输入整理可核对草稿。' : '请补充原订单号、新单数量及限价。',
  action_proposal: actionProposal, blockers,
});
async function sendMessage(message, actionProposal, blockers = []) {
  chatResponses.push(chatResponse(actionProposal, blockers));
  setInput('data-home-chat-input', 'message', message);
  await homeConversationActions['send-message'](root);
}
function replacePreview(request, id) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'PREVIEW_READY',
    preview_id: id, preview_digest: `digest-${id}`, account_id: request.account_id,
    ledger_version: request.expected_ledger_version, operation: 'REPLACE',
    original_terms: { instrument_id: 'CN.SH.600519', side: 'SELL', quantity: 500,
      limit_price: '10.00', target_date: '2026-10-26' },
    proposed_terms: { instrument_id: 'CN.SH.600519', side: 'SELL',
      quantity: request.quantity, limit_price: request.limit_price, target_date: '2026-10-26' },
    impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1',
      position_quantity_before: 800,
      sellable_quantity: { held: 800, total_sellable_shares: 700, reserved_shares_before: 400,
        available_to_sell_before: 300, available_to_sell_after_reservation_change: 500 },
      cash: { available_before: '100000.00', available_after_reservation_change: '100000.00', owner_resource_requirement: '0.00' },
      reservation_delta: { cash: '0.00', cash_released: '0.00', shares: -200, shares_released: 400 },
      estimated_fee_total: '5.20', already_incurred_fees: { total: '1.50' },
      order_quantities: {
        original_order: { order_id: request.order_id,
          before_confirm: { total_quantity: 500, filled_quantity: 100, remaining_quantity: 400, cancelled_quantity: 0 },
          after_confirm: { total_quantity: 500, filled_quantity: 100, remaining_quantity: 0, cancelled_quantity: 400 },
          remaining_quantity_cancelled_on_confirm: 400 },
        new_order_after_acceptance: { total_quantity: request.quantity, filled_quantity: 0,
          remaining_quantity: request.quantity, cancelled_quantity: 0 },
      } },
    evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1', owner: 'PaperApplication' },
    expires_at: new Date(Date.now() + 60_000).toISOString(), confirmable: true,
  };
}
function confirmation(preview, status, receipt) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status,
    preview_id: preview.preview_id, account_id: preview.account_id,
    ledger_version: preview.ledger_version + 1, operation: preview.operation,
    ...(receipt ? { operation_receipt: receipt } : {}),
  };
}
const replacementReceipt = () => ({
  order_id: `O-${'c'.repeat(24)}`, replaced_order_id: editedOrderId,
  action: 'REPLACE', state: 'ACCEPTED', version: state.runtime.ledger.version + 1,
});
async function settle() {
  for (let index = 0; index < 8; index += 1) await new Promise(resolve => setImmediate(resolve));
}

await test('Home REPLACE exposes new-order quantity, edits via chat, and confirms only reviewed terms', async () => {
  await resetAccount('replace-edit');
  const first = proposal();
  const previewsBefore = previewPosts().length;
  const confirmsBefore = confirmPosts().length;
  await sendMessage(`改单 ${orderId} 新单数量 200 限价 10.20`, first);
  assert.equal(previewPosts().length, previewsBefore, 'chat alone produces no financial request');
  assert.match(panel(), /新单数量/);
  assert.match(panel(), new RegExp(orderId));
  assert.match(panel(), /data-home-order-field="quantity"[^>]*value="200"/);
  assert.match(panel(), /data-home-order-field="limit_price"[^>]*value="10.20"/);
  assert.match(panel(), /历史.*成交|已成交.*保留/);
  const declined = replacePreview(first, 'replace-declined');
  previewResponses.push(declined);
  await homeConversationActions['preview-order'](root);
  assert.equal(confirmPosts().length, confirmsBefore, 'declining the full preview sends no confirmation');
  const reviewedText = modalTexts.at(-1);
  assert.match(reviewedText, new RegExp(orderId));
  assert.match(reviewedText, /100 股/);
  assert.match(reviewedText, /400 股/);
  assert.match(reviewedText, /200 股/);

  setOrderField('order_id', editedOrderId);
  setOrderField('quantity', '300');
  setOrderField('limit_price', '10.30');
  const edited = proposal('REPLACE', { order_id: editedOrderId, quantity: 300, limit_price: '10.30' });
  const accepted = replacePreview(edited, 'replace-edited');
  chatResponses.push(chatResponse(edited));
  previewResponses.push(accepted);
  confirmResponses.push(confirmation(accepted, 'REPLACED', replacementReceipt()));
  acceptPreview = true;
  await homeConversationActions['preview-order'](root);
  assert.equal(chatPosts().at(-1).body.message, `改单 ${editedOrderId} 新单数量 300 限价 10.30`);
  const request = previewPosts().at(-1).body;
  assert.deepEqual(Object.keys(request).sort(), [
    'schema', 'command_key', 'operation', 'account_id', 'expected_ledger_version',
    'order_id', 'quantity', 'limit_price',
  ].sort());
  assert.equal(request.order_id, editedOrderId);
  assert.equal(request.quantity, 300, 'new-order quantity is not reduced by previous fills');
  assert.equal(request.limit_price, '10.30');
  assert.equal(request.command_key,
    `HOME-PREVIEW-${createHash('sha256').update(chatPosts().at(-1).body.command_key).digest('hex')}`);
  assert.equal(confirmPosts().length, confirmsBefore + 1);
  assert.equal(confirmPosts().at(-1).body.preview_id, accepted.preview_id);
  assert.match(panel(), /改单.*确认|替换.*确认|改单.*接受/);
  assert.match(panel(), /不表示.*成交|不等于.*成交/);
});

await test('Home REPLACE lost confirmation retries the original token only in its account', async () => {
  await resetAccount('replace-retry');
  const request = proposal();
  const preview = replacePreview(request, 'replace-response-lost');
  await sendMessage(`改单 ${orderId} 新单数量 200 限价 10.20`, request);
  previewResponses.push(preview);
  confirmResponses.push({ httpStatus: 503, body: { error: 'MANUAL_ORDER_RESULT_UNKNOWN' } });
  acceptPreview = true;
  await homeConversationActions['preview-order'](root);
  const originalConfirmation = confirmPosts().at(-1).body;
  const confirmsBeforeRetry = confirmPosts().length;
  const previewsBeforeRetry = previewPosts().length;
  const modalsBeforeRetry = modalTexts.length;
  assert.match(panel(), /重试原订单确认/);
  const originalState = state;
  state = accountState('home-replace-other');
  await refresh();
  assert.doesNotMatch(panel(), /重试原订单确认|replace-response-lost/);
  await homeConversationActions['retry-confirmation'](root);
  assert.equal(confirmPosts().length, confirmsBeforeRetry);
  state = originalState;
  state.runtime.ledger.version += 3;
  state.runtime.ledger.lots.push({ instrument_id: 'CN.SH.601398', quantity: 900 });
  await refresh();
  confirmResponses.push(confirmation(preview, 'REPLACED', replacementReceipt()));
  await homeConversationActions['retry-confirmation'](root);
  assert.deepEqual(confirmPosts().at(-1).body, originalConfirmation);
  assert.equal(previewPosts().length, previewsBeforeRetry);
  assert.equal(modalTexts.length, modalsBeforeRetry, 'an uncertain confirmed operation does not request a second approval');
  assert.doesNotMatch(JSON.stringify([...sessionStorage.values.values()]), /replace-response-lost|digest-replace-response-lost/,
    'browser command storage does not persist owner preview credentials');
});

await test('Home REPLACE late response cannot settle or display in a different account', async () => {
  await resetAccount('replace-late');
  const request = proposal();
  const preview = replacePreview(request, 'replace-late-a');
  await sendMessage(`改单 ${orderId} 新单数量 200 限价 10.20`, request);
  previewResponses.push(preview);
  let resolveConfirmation;
  confirmResponses.push(() => new Promise(resolve => { resolveConfirmation = resolve; }));
  acceptPreview = true;
  const inFlight = homeConversationActions['preview-order'](root);
  await settle();
  assert.equal(typeof resolveConfirmation, 'function');
  const originalState = state;
  const originalConfirmation = confirmPosts().at(-1).body;
  state = accountState('home-replace-late-other');
  await refresh();
  resolveConfirmation(confirmation(preview, 'REPLACED', replacementReceipt()));
  await inFlight;
  assert.doesNotMatch(panel(), /replace-late-a|改单已确认|重试原订单确认/);
  const confirmsBefore = confirmPosts().length;
  await homeConversationActions['retry-confirmation'](root);
  assert.equal(confirmPosts().length, confirmsBefore);
  state = originalState;
  await refresh();
  assert.match(panel(), /重试原订单确认/);
  confirmResponses.push(confirmation(preview, 'REPLACED', replacementReceipt()));
  await homeConversationActions['retry-confirmation'](root);
  assert.deepEqual(confirmPosts().at(-1).body, originalConfirmation);
});

await test('Home REPLACE and CLOSE_AVAILABLE reject incomplete or injected action proposals', async () => {
  const malformed = [
    value => ({ ...value, order_id: '' }),
    value => ({ ...value, quantity: 0 }),
    value => ({ ...value, quantity: '200' }),
    value => ({ ...value, limit_price: null }),
    value => ({ ...value, operation: 'DIRECT_REPLACE' }),
    () => proposal('CLOSE_AVAILABLE', { quantity: 100 }),
    () => proposal('CLOSE_AVAILABLE', { order_id: orderId }),
    () => proposal('CLOSE_AVAILABLE', { limit_price: '10.20' }),
  ];
  for (const [index, invalid] of malformed.entries()) {
    await resetAccount(`invalid-${index}`);
    const before = previewPosts().length;
    await sendMessage('需要确认的人工操作', invalid(proposal()));
    assert.match(panel(), /建议条款无法使用/);
    await homeConversationActions['preview-order'](root);
    assert.equal(previewPosts().length, before, 'invalid proposal never enters the preview route');
  }
  await resetAccount('clarification');
  const before = previewPosts().length;
  await sendMessage(`改单 ${orderId} 数量 200`, null, ['REPLACE_NEW_QUANTITY_REQUIRED']);
  assert.match(panel(), /需要补充信息|请补充/);
  await homeConversationActions['preview-order'](root);
  assert.equal(previewPosts().length, before);
});

function closePreview(request, id) {
  const items = [
    { instrument_id: 'CN.SH.600519', held_quantity: 600, sellable_quantity: 400,
      reserved_quantity: 200, planned_quantity: 200, unavailable_quantity: 400,
      estimated_fee_total: '5.20', estimated_fee_lines: [{ name: 'commission', amount: '5.20' }],
      reasons: ['T1_NOT_SELLABLE', 'RESERVED_BY_PENDING_SELL'],
      children: [{ quantity: 200, limit_price: '10.20', impact: {
        impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1', estimated_fee_total: '5.20',
        estimated_fee_lines: [{ name: 'commission', amount: '5.20' }],
      } }] },
    { instrument_id: 'CN.BJ.430047', held_quantity: 300, sellable_quantity: 300,
      reserved_quantity: 0, planned_quantity: 0, unavailable_quantity: 300,
      estimated_fee_total: null, estimated_fee_lines: [], reasons: ['MISSING_QUOTE'], children: [] },
  ];
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'PREVIEW_READY',
    preview_id: id, preview_digest: `digest-${id}`, account_id: request.account_id,
    ledger_version: request.expected_ledger_version, operation: 'CLOSE_AVAILABLE',
    original_terms: null,
    proposed_terms: { action: 'CLOSE_AVAILABLE',
      items: [{ instrument_id: 'CN.SH.600519', quantity: 200, limit_price: '10.20' },
        { instrument_id: 'CN.BJ.430047', quantity: 0, limit_price: null }] },
    impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1',
      estimated_fee_total: '5.20', items },
    evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1', owner: 'PaperApplication' },
    expires_at: new Date(Date.now() + 60_000).toISOString(), confirmable: true,
  };
}
function closeReceipt(commandKey, status, { unknown = false } = {}) {
  return {
    schema: 'AQN-CLOSE-AVAILABLE-RESULT/1', status, command_key: commandKey,
    account_scope: 'PAPER_CASH_SPOT_ONLY', receipt_state_meaning: 'ACCEPTED_IS_NOT_FILLED',
    initial_ledger_version: 4, target_date: '2026-10-26',
    completion_state: unknown ? 'RECOVERY_REQUIRED' : 'AWAITING_FILLS',
    credit_capability: false, short_capability: false, broker_capability: false, live_capability: false,
    items: [
      { instrument_id: 'CN.SH.600519', initial_held_quantity: 600,
        initial_sellable_quantity: 400, initial_reserved_quantity: 200, planned_quantity: 200,
        submitted_quantity: 200, accepted_receipt_quantity: 200, pending_fill_quantity: 200,
        filled_quantity: 0, terminal_without_fill_quantity: 0, residual_quantity: 400,
        residual_scope: 'INITIAL_BATCH_UNSUBMITTED', current_position_quantity: 600,
        residual_reasons: ['T1_NOT_SELLABLE', 'RESERVED_BY_PENDING_SELL'], limit_price: '10.20',
        receipts: [{ order_id: `O-${'d'.repeat(24)}`, state: 'ACCEPTED' }], order_states: ['ACCEPTED'] },
      { instrument_id: 'CN.BJ.430047', initial_held_quantity: 300,
        initial_sellable_quantity: 300, initial_reserved_quantity: 0, planned_quantity: 0,
        submitted_quantity: 0, accepted_receipt_quantity: 0, pending_fill_quantity: 0,
        filled_quantity: 0, terminal_without_fill_quantity: 0, residual_quantity: 300,
        residual_scope: 'INITIAL_BATCH_UNSUBMITTED', current_position_quantity: 300,
        residual_reasons: unknown ? ['MANUAL_ORDER_RESULT_UNKNOWN'] : ['MISSING_QUOTE'],
        limit_price: null, receipts: [], order_states: [] },
    ],
  };
}

await test('Home CLOSE_AVAILABLE reviews frozen sellable restrictions and submits only its exact account request', async () => {
  await resetAccount('close-preview');
  const request = proposal('CLOSE_AVAILABLE');
  const beforePreviews = previewPosts().length;
  const beforeConfirms = confirmPosts().length;
  await sendMessage('清可卖部分', request);
  assert.equal(previewPosts().length, beforePreviews);
  assert.match(panel(), /冻结清单/);
  assert.doesNotMatch(panel(), /data-home-order-field="(?:instrument_id|order_id|quantity|limit_price)"/,
    'the close plan has no client-supplied order terms');
  const declined = closePreview(request, 'close-declined');
  previewResponses.push(declined);
  await homeConversationActions['preview-order'](root);
  assert.equal(confirmPosts().length, beforeConfirms);
  assert.deepEqual(Object.keys(previewPosts().at(-1).body).sort(), [
    'schema', 'command_key', 'operation', 'account_id', 'expected_ledger_version',
  ].sort());
  const review = modalTexts.at(-1);
  assert.match(review, /CN.SH.600519/);
  assert.match(review, /CN.BJ.430047/);
  assert.match(review, /可卖/);
  assert.match(review, /冻结|占用/);
  assert.match(review, /缺.*报价/);
  assert.match(review, /未提供|未知|不可用/);
  assert.match(review, /5.20/);
  assert.match(review, /10.20/);

  await sendMessage('清仓', proposal('CLOSE_AVAILABLE'));
  const accepted = closePreview(request, 'close-partial');
  previewResponses.push(accepted);
  confirmResponses.push(({ body }) => ({
    ...confirmation(accepted, 'PARTIAL', closeReceipt(body.command_key, 'PARTIAL')),
    retry_same_confirmation: false, requires_new_preview: true,
  }));
  acceptPreview = true;
  await homeConversationActions['preview-order'](root);
  assert.equal(confirmPosts().length, beforeConfirms + 1);
  assert.deepEqual(Object.keys(confirmPosts().at(-1).body).sort(), [
    'schema', 'command_key', 'preview_id', 'preview_digest', 'expected_account_id', 'expected_ledger_version',
  ].sort());
  assert.match(panel(), /部分/);
  assert.match(panel(), /CN.BJ.430047/);
  assert.match(panel(), /缺.*报价/);
  assert.match(panel(), /等待成交|不表示.*成交|不等于.*成交/);
  assert.doesNotMatch(panel(), /重试原订单确认/,
    'a settled partial plan requires a new preview for another user operation');
});

await test('Home CLOSE_AVAILABLE recovery and flagged partial results retry the original frozen confirmation', async () => {
  await resetAccount('close-recovery');
  const request = proposal('CLOSE_AVAILABLE');
  const preview = closePreview(request, 'close-recovery');
  await sendMessage('清仓', request);
  previewResponses.push(preview);
  confirmResponses.push(({ body }) => ({ httpStatus: 409, body: {
    ...confirmation(preview, 'RECOVERY_REQUIRED', closeReceipt(body.command_key, 'RECOVERY_REQUIRED', { unknown: true })),
    retry_same_confirmation: true, requires_new_preview: false,
  } }));
  acceptPreview = true;
  await homeConversationActions['preview-order'](root);
  assert.match(panel(), /恢复|未确认/);
  assert.match(panel(), /CN.BJ.430047/);
  assert.match(panel(), /重试原订单确认/);
  const originalConfirmation = confirmPosts().at(-1).body;
  const previewsBeforeRetry = previewPosts().length;
  const confirmsBeforeRetry = confirmPosts().length;
  const modalsBeforeRetry = modalTexts.length;
  const originalState = state;
  state = accountState('home-close-other-account');
  await refresh();
  assert.doesNotMatch(panel(), /close-recovery|重试原订单确认|CN.BJ.430047/);
  await homeConversationActions['retry-confirmation'](root);
  assert.equal(confirmPosts().length, confirmsBeforeRetry);
  state = originalState;
  state.runtime.ledger.version += 8;
  state.runtime.ledger.lots.push({ instrument_id: 'CN.SH.601398', quantity: 1000 });
  await refresh();
  confirmResponses.push(({ body }) => ({
    ...confirmation(preview, 'PARTIAL', closeReceipt(body.command_key, 'PARTIAL', { unknown: true })),
    retry_same_confirmation: true, requires_new_preview: false,
  }));
  await homeConversationActions['retry-confirmation'](root);
  assert.deepEqual(confirmPosts().at(-1).body, originalConfirmation);
  assert.match(panel(), /重试原订单确认/, 'an owner-flagged unresolved partial batch retains its confirmation');
  confirmResponses.push(({ body }) => ({
    ...confirmation(preview, 'PARTIAL', closeReceipt(body.command_key, 'PARTIAL')),
    retry_same_confirmation: false, requires_new_preview: true,
  }));
  await homeConversationActions['retry-confirmation'](root);
  assert.deepEqual(confirmPosts().at(-1).body, originalConfirmation);
  assert.equal(previewPosts().length, previewsBeforeRetry, 'retry never widens the frozen position list');
  assert.equal(modalTexts.length, modalsBeforeRetry, 'retry does not request another approval');
  assert.doesNotMatch(panel(), /重试原订单确认/);
  assert.match(panel(), /部分/);
});

await test('Home CLOSE_AVAILABLE blocks confirmation when account or configuration changes in the preview dialog', async () => {
  for (const change of ['configuration', 'account']) {
    await resetAccount(`close-stale-${change}`);
    const request = proposal('CLOSE_AVAILABLE');
    await sendMessage('清仓', request);
    previewResponses.push(closePreview(request, `close-stale-${change}`));
    const before = confirmPosts().length;
    acceptPreview = true;
    beforeModalChoice = async () => {
      if (change === 'configuration') state.account_configuration.configuration.digest = 'config-changed';
      else state = accountState('home-close-different-in-modal');
      await refresh();
    };
    await homeConversationActions['preview-order'](root);
    assert.equal(confirmPosts().length, before, 'the user click cannot confirm a stale account context');
  }
});

await test('Home unknown preview remains retryable after a ledger change but cannot confirm the stale preview', async () => {
  await resetAccount('preview-version-change');
  const request = proposal('CLOSE_AVAILABLE');
  await sendMessage('清仓', request);
  previewResponses.push({ httpStatus: 503, body: { error: 'TEMPORARY_PREVIEW_UNKNOWN' } });
  await homeConversationActions['preview-order'](root);
  assert.match(panel(), /预览结果尚未确认/);
  const originalRequest = previewPosts().at(-1).body;
  state.runtime.ledger.version += 1;
  await refresh();
  const retryButton = panel().match(/<button\b[^>]*data-home-act="preview-order"[^>]*>/)?.[0];
  assert.ok(retryButton);
  assert.doesNotMatch(retryButton, /\bdisabled\b/,
    'reading the result of the original request stays available after ledger advancement');
  const confirmsBefore = confirmPosts().length;
  const modalsBefore = modalTexts.length;
  previewResponses.push(closePreview(request, 'preview-after-ledger-change'));
  acceptPreview = true;
  await homeConversationActions['retry-preview'](root);
  assert.deepEqual(previewPosts().at(-1).body, originalRequest);
  assert.equal(confirmPosts().length, confirmsBefore);
  assert.equal(modalTexts.length, modalsBefore);
  assert.match(panel(), /预览已失效|上下文已变化/);
  await sendMessage('清可卖部分', proposal('CLOSE_AVAILABLE'));
  assert.doesNotMatch(panel(), /预览结果尚未确认|预览已失效/,
    'the settled stale preview does not trap the user in an unknown-state lock');
});

await test('Home stored close preview displays its frozen effects without creating a new confirmation action', async () => {
  await resetAccount('saved-close-preview');
  const snapshot = closePreview(proposal('CLOSE_AVAILABLE'), 'historical-close-preview');
  snapshot.expires_at = '2026-10-25T01:00:00Z';
  snapshot.impact.estimated_fee_total = null;
  state.strategy_workspace.messages.push({
    message_id: 'stored-preview', sender_type: 'AGENT', content: '已保存当时的清仓影响预览。',
    evidence: { home_conversation: { origin: 'PAPER_OWNER', lifecycle: {
      phase: 'PREVIEW', status: 'PREVIEW_READY', owner_result: snapshot,
    } } },
  });
  await refresh();
  const requestsBefore = requestLog.length;
  const markup = panel();
  assert.match(markup, /查看当时的操作预览/);
  assert.match(markup, /不代表当前仍可执行/);
  assert.match(markup, /CN.SH.600519/);
  assert.match(markup, /CN.BJ.430047/);
  assert.match(markup, /未提供|未知|不可用/);
  assert.doesNotMatch(markup, /data-home-act="(?:preview-order|retry-confirmation)"/,
    'a historical preview cannot become an executable proposal');
  assert.equal(requestLog.length, requestsBefore, 'rendering history makes no owner request');
  state = accountState('home-saved-preview-other');
  state.strategy_workspace.messages.push({
    message_id: 'foreign-preview', sender_type: 'AGENT', content: '跨账户记录不可确认。',
    evidence: { home_conversation: { origin: 'PAPER_OWNER', lifecycle: {
      phase: 'PREVIEW', status: 'PREVIEW_READY', owner_result: snapshot,
    } } },
  });
  await refresh();
  assert.doesNotMatch(panel(), /查看当时的操作预览|CN.SH.600519|CN.BJ.430047/);
});

await test('Home CLOSE_AVAILABLE renders a typed unavailable preview returned with HTTP 503', async () => {
  await resetAccount('close-unavailable');
  const request = proposal('CLOSE_AVAILABLE');
  await sendMessage('清可卖部分', request);
  const unavailable = closePreview(request, 'close-unavailable');
  unavailable.status = 'NOT_READY';
  unavailable.confirmable = false;
  unavailable.error_code = 'CLOSE_AVAILABLE_NO_VALID_QUOTE';
  unavailable.impact.estimated_fee_total = null;
  previewResponses.push({ httpStatus: 503, body: unavailable });
  const confirmsBefore = confirmPosts().length;
  const modalsBefore = modalTexts.length;
  acceptPreview = true;
  await homeConversationActions['preview-order'](root);
  assert.equal(confirmPosts().length, confirmsBefore);
  assert.equal(modalTexts.length, modalsBefore);
  assert.match(panel(), /CN.BJ.430047/);
  assert.match(panel(), /缺.*报价/);
  assert.match(panel(), /未提供|未知|不可用/);
  assert.match(panel(), /NOT_READY|CLOSE_AVAILABLE_NO_VALID_QUOTE/);
  assert.doesNotMatch(panel(), /预览结果尚未确认|用同一请求重试预览/,
    'a typed unavailable preview is settled even when the HTTP status is 503');
});
