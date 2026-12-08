// The home "research now" button must use the terminal's single delegated
// dispatcher, preserve its existing request contract, and recover after an
// authoritative backend rejection.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { registerHooks } from 'node:module';
import vm from 'node:vm';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);
const componentsUrl = new URL('js/components.js', staticRoot).href;
const componentsStub = `
if (!globalThis.__homeResearchNotices) globalThis.__homeResearchNotices = [];
export function notice(title, body) {
  globalThis.__homeResearchNotices.push({ title, body });
}
export function pill() { return ''; }
export function emptyState() { return ''; }
`;

registerHooks({
  load(url, context, nextLoad) {
    if (url === componentsUrl) {
      return { format: 'module', source: componentsStub, shortCircuit: true };
    }
    return nextLoad(url, context);
  },
});

class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.attrs = new Map();
    this.children = [];
    this.listeners = new Map();
    this.disabled = false;
    this.textContent = '';
    this.isConnected = true;
  }

  setAttribute(name, value) { this.attrs.set(name, String(value)); }
  getAttribute(name) { return this.attrs.has(name) ? this.attrs.get(name) : null; }
  addEventListener(type, fn) {
    const listeners = this.listeners.get(type) || [];
    listeners.push(fn);
    this.listeners.set(type, listeners);
  }
  contains(node) {
    for (let current = node; current; current = current.parent) {
      if (current === this) return true;
    }
    return false;
  }
  closest(selector) {
    for (let current = this; current; current = current.parent) {
      if (selector === '[data-act]' && current.attrs.has('data-act')) return current;
    }
    return null;
  }
  click() {
    // Deliberately dispatch even while disabled: this models a repeated event
    // reaching the delegated listener during an in-flight request, so the
    // dispatcher's own disabled/inFlight guards are exercised as well.
    const event = { target: this, preventDefault() { this.defaultPrevented = true; } };
    for (let current = this; current; current = current.parent) {
      for (const listener of current.listeners.get('click') || []) listener(event);
    }
    return event.defaultPrevented === true;
  }
}

function append(parent, child) {
  child.parent = parent;
  parent.children.push(child);
  return child;
}

function response(status, body) {
  return { ok: status >= 200 && status < 300, status, json: async () => body };
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

async function settle() {
  for (let i = 0; i < 8; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

const root = new Element('div');
const notices = globalThis.__homeResearchNotices = [];
const requests = [];
const firstWrite = deferred();
let researchWriteCount = 0;
const accountId = 'home-research-action-fixture';
const workbench = {
  stage: 'ENGINEERING_VALIDATION',
  user_paper_uat: 'NOT_READY',
  broker_enabled: false,
  live_enabled: false,
  snapshots: [],
  results: [],
  resource_gaps: [],
  recovery_errors: [],
  account_setup: { status: 'INITIALIZED', account: { account_id: accountId } },
  account_configuration: { status: 'CONFIGURED', configuration: { digest: 'a'.repeat(64), symbols: [] } },
  runtime: { ledger_capability: true, ledger: {
    account_id: accountId, account_type: 'PAPER_CASH', version: 1,
    cash: '100000.00', lots: [], orders: {}, new_enabled: true, paused: false,
  } },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING', emergency_stop: null },
  readiness: null,
  validation: null,
};

globalThis.window = {
  location: { hash: '#/home' },
  addEventListener() {},
  scrollTo() {},
};
globalThis.document = {
  getElementById: () => root,
  querySelector: () => null,
  querySelectorAll: () => [],
  createElement: (tag) => new Element(tag),
  addEventListener() {},
};
globalThis.localStorage = { getItem: () => null, setItem() {} };
globalThis.fetch = async (path, options = {}) => {
  const method = String(options.method || 'GET').toUpperCase();
  const body = options.body ? JSON.parse(options.body) : null;
  requests.push({ method, path, body });

  if (path === '/api/workbench/research_now') {
    researchWriteCount += 1;
    if (researchWriteCount === 1) return firstWrite.promise;
    return response(200, { status: 'PENDING_TICK', reused: false, task_key: null });
  }
  if (method === 'GET' && path === '/api/workbench') return response(200, workbench);
  return response(200, {});
};

const { bindActions } = await import(new URL('js/terminal/wiring.js', staticRoot));
const { refresh } = await import(new URL('js/terminal/store.js', staticRoot));
await refresh();
bindActions(root);

const button = append(root, new Element('button'));
button.setAttribute('data-act', 'research-now');
button.textContent = '立即研究';

assert.equal(root.listeners.get('click')?.length, 1,
  'the terminal binds one delegated click listener for view actions');

button.click();
assert.equal(button.disabled, true, 'the research button is disabled while its request is pending');
assert.equal(button.textContent, '处理中…', 'the pending state is visible to the user');

button.click();
await settle();

const firstPosts = requests.filter((item) => item.method === 'POST');
assert.equal(firstPosts.length, 1, 'one click plus a busy repeat produces one POST');
assert.equal(firstPosts[0].path, '/api/workbench/research_now');
assert.deepEqual(Object.keys(firstPosts[0].body).sort(), ['command_key'],
  'the request preserves the handler contract and carries no chart provider or research-source fields');
assert.match(firstPosts[0].body.command_key, /^terminal:home-research-wake:/,
  'the research intent uses its own command-key namespace');

firstWrite.resolve(response(422, { error: 'CONTROLLED_RESEARCH_REJECTED' }));
await settle();

assert.equal(notices.length, 1, 'a backend rejection is surfaced once without a duplicate dispatcher notice');
assert.match(notices[0].body, /CONTROLLED_RESEARCH_REJECTED/, 'the backend error reaches the notice');
assert.equal(button.disabled, false, 'the button becomes available after the error');
assert.equal(button.textContent, '立即研究', 'the original button label is restored after the error');

button.click();
await settle();

const posts = requests.filter((item) => item.method === 'POST');
assert.equal(posts.length, 2, 'a deliberate retry after recovery produces exactly one additional POST');
assert.deepEqual(posts.map((item) => item.path), [
  '/api/workbench/research_now',
  '/api/workbench/research_now',
]);
assert.deepEqual(posts.map((item) => Object.keys(item.body).sort()), [
  ['command_key'],
  ['command_key'],
]);
assert.equal(button.disabled, false, 'the successful retry also restores the button');
assert.equal(button.textContent, '立即研究', 'the successful retry leaves the original label intact');

console.log('PASS: home research action dispatch, single-POST busy suppression, error notice, recovery, and retry');

// A late response for an older symbol must not overwrite the quote the user
// requested most recently.  Run the real loadMarket() body with a tiny DOM and
// deferred fetches so the responses can be completed in reverse order.
const homeSource = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/home.js', import.meta.url),
  'utf8',
);
const loadMarketStart = homeSource.indexOf('async function loadMarket() {');
const loadMarketEnd = homeSource.indexOf('\nfunction renderPositions', loadMarketStart);
assert.ok(loadMarketStart >= 0 && loadMarketEnd > loadMarketStart,
  'the real home market loader must remain an isolated function');

class MarketElement {
  constructor(value = '') {
    this.value = value;
    this.dataset = {};
    this.textContent = '';
    this.hidden = false;
  }
}

const marketElements = new Map([
  ['market-symbol', new MarketElement('600000.SH')],
  ['market-data-status', new MarketElement()],
  ['market-source', new MarketElement()],
  ['market-chart-empty', new MarketElement()],
]);
const marketRequests = [];
const renderedQuotes = [];
const deferredFetch = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};
const marketContext = {
  AbortController,
  encodeURIComponent,
  Number,
  String,
  JSON,
  $: (id) => marketElements.get(id) || null,
  marketInterval: '1d',
  marketRequestSequence: 0,
  marketRequestController: null,
  marketPayload: null,
  fetch: (url, options) => {
    const pending = deferredFetch();
    marketRequests.push({ url, options, pending });
    return pending.promise;
  },
  marketErrorText: (error) => String(error?.message || error),
  renderQuote: (payload) => renderedQuotes.push(payload),
  drawMarketChart() {},
  renderPortfolio() {},
  renderPositions() {},
  getWorkbench: () => ({}),
};
vm.createContext(marketContext);
vm.runInContext(
  `${homeSource.slice(loadMarketStart, loadMarketEnd)}
   globalThis.__loadMarket = loadMarket;
   globalThis.__marketState = () => ({ payload: marketPayload, sequence: marketRequestSequence });`,
  marketContext,
);

const oldRequest = marketContext.__loadMarket();
assert.equal(marketRequests.length, 1, 'the first symbol starts one fetch');
const oldSignal = marketRequests[0].options.signal;
marketElements.get('market-symbol').value = '000001.SZ';
const currentRequest = marketContext.__loadMarket();
assert.equal(marketRequests.length, 2, 'a new symbol starts its own fetch');
assert.equal(oldSignal.aborted, true, 'the superseded fetch is asked to abort');

marketRequests[1].pending.resolve(response(200, {
  symbol: '000001.SZ',
  instrument_id: 'CN.SZ.000001',
  quote: { last: '10.25', as_of: '2026-10-11T10:00:00+08:00' },
  bars: [],
}));
await currentRequest;
marketRequests[0].pending.resolve(response(200, {
  symbol: '600000.SH',
  instrument_id: 'CN.SH.600000',
  quote: { last: '9.99', as_of: '2026-10-11T09:59:00+08:00' },
  bars: [],
}));
await oldRequest;

assert.equal(marketContext.__marketState().payload.symbol, '000001.SZ',
  'a late old-symbol response cannot replace the current quote');
assert.deepEqual(renderedQuotes.map((item) => item.symbol), ['000001.SZ'],
  'only the current symbol is rendered');
assert.equal(marketElements.get('market-data-status').dataset.state, 'live');
console.log('PASS: home market loader aborts superseded requests and ignores late responses');

const submitOrderStart = homeSource.indexOf('async function submitMarketOrder() {');
const submitOrderEnd = homeSource.indexOf("\n$('market-order-submit')?.addEventListener", submitOrderStart);
assert.ok(submitOrderStart >= 0 && submitOrderEnd > submitOrderStart,
  'the primary Home manual-order handler must remain extractable for contract coverage');

const orderFields = new Map([
  ['market-order-submit', { disabled: false }],
  ['market-symbol', { value: '600000.SH' }],
  ['market-order-quantity', { value: '100' }],
  ['market-order-limit', { value: '' }],
]);
const homeOrderState = {
  application: { paper_order_capability: { submit: true } },
  ledger: { account_id: 'home-test-account', version: 8 },
};
const orderCalls = [];
const orderPrompts = [];
const orderNotices = [];
const completedOrderIntents = [];
const confirmReplies = [];
const previewReplies = [];
let keySequence = 0;
const homeOrderContext = {
  Number,
  Set,
  Error,
  JSON,
  DEFINITIVE_PREVIEW_REFUSALS: new Set([
    'MANUAL_PREVIEW_OWNER_NOT_READY', 'MANUAL_ORDER_PREVIEW_NOT_READY', 'MANUAL_ORDER_PREVIEW_REQUEST_INVALID',
    'MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID', 'MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT',
    'MANUAL_ORDER_PREVIEW_STALE', 'MANUAL_ORDER_PREVIEW_EXPIRED', 'MANUAL_ORDER_PREVIEW_INVALIDATED',
  ]),
  marketOrderInFlight: false,
  pendingManualConfirm: null,
  marketPayload: { symbol: '600000.SH', instrument_id: 'CN.SH.600000' },
  marketSide: 'SELL',
  getWorkbench: () => homeOrderState,
  renderOrderTicket() {},
  visibleLedger: (state) => state?.ledger || null,
  isCreditAccount: () => false,
  $: (id) => orderFields.get(id) || null,
  window: {
    confirm(message) { orderPrompts.push(message); return true; },
    aqnNotice(title, message) { orderNotices.push({ title, message }); },
    async aqnRefreshWorkbench() {},
  },
  createManualOrderPreviewRequest(ledger, operation, terms) {
    return { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1', operation,
      account_id: ledger.account_id, expected_ledger_version: ledger.version, ...terms };
  },
  retryCommandKey(_intent, body) {
    const identity = JSON.stringify(body);
    const existing = orderCalls.find((call) => call.previewBody === identity)?.key;
    return existing || `home-preview-key-${++keySequence}`;
  },
  completeCommandIntent(intent, body) { completedOrderIntents.push({ intent, body }); },
  async previewManualOrder(request) {
    orderCalls.push({ kind: 'preview', request, key: request.command_key,
      previewBody: JSON.stringify(Object.fromEntries(Object.entries(request).filter(([key]) => key !== 'command_key'))) });
    const response = previewReplies.shift();
    if (response instanceof Error) throw response;
    if (response) return response;
    return {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'PREVIEW_READY',
      preview_id: `home-preview-${orderCalls.length}`, preview_digest: `home-digest-${orderCalls.length}`,
      account_id: request.account_id, ledger_version: request.expected_ledger_version,
      operation: request.operation, original_terms: null,
      proposed_terms: { instrument_id: request.instrument_id, side: request.side, quantity: request.quantity },
      impact: { estimated_fee_total: '5.00' }, evidence: { quote_ref: 'owner-quote-ref' },
      expires_at: '2026-10-11T03:30:00Z', confirmable: true,
    };
  },
  createManualOrderConfirmRequest(preview, commandKey) {
    return { schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1', command_key: commandKey,
      preview_id: preview.preview_id, preview_digest: preview.preview_digest,
      expected_account_id: preview.account_id, expected_ledger_version: preview.ledger_version };
  },
  validateManualOrderPreview(response) { return response; },
  validateManualOrderConfirm(response) { return response; },
  manualPreviewErrorCode(error) { return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code; },
  MANUAL_ORDER_UNKNOWN_MESSAGE: '正在确认上次操作，重试不会新建订单。',
  requestManualOrderPreviewConfirmation(preview) {
    const message = `请核对本次 Paper 操作：${preview.operation}；证券 ${preview.proposed_terms.instrument_id}；预计费用暂未提供可核对的预览值`;
    orderPrompts.push(message);
    return Promise.resolve(true);
  },
  async confirmManualOrderPreview(request) {
    orderCalls.push({ kind: 'confirm', request });
    const response = confirmReplies.shift();
    if (response instanceof Error) throw response;
    return response || {
      schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
      preview_id: request.preview_id, account_id: request.expected_account_id,
      ledger_version: request.expected_ledger_version + 1, operation: 'SUBMIT',
      operation_receipt: { order_id: 'home-order', state: 'ACCEPTED' },
    };
  },
};
homeOrderContext.confirmPendingManualOrder = async () => {
  const pending = homeOrderContext.pendingManualConfirm;
  const response = await homeOrderContext.confirmManualOrderPreview(pending.confirmRequest);
  if (response.status === 'UNKNOWN') throw new Error('UNKNOWN');
  if (response.status !== 'ACCEPTED') {
    homeOrderContext.completeCommandIntent(pending.intent, pending.previewBody);
    homeOrderContext.pendingManualConfirm = null;
    throw new Error(response.error_code || response.status);
  }
  homeOrderContext.completeCommandIntent(pending.intent, pending.previewBody);
  homeOrderContext.pendingManualConfirm = null;
  return response;
};
vm.createContext(homeOrderContext);
vm.runInContext(
  `${homeSource.slice(submitOrderStart, submitOrderEnd)}\nglobalThis.__submitMarketOrder = submitMarketOrder;`,
  homeOrderContext,
);

// The compatibility Home entry also binds its preview to the current account
// and ledger, displays owner-issued impact/evidence, then confirms without terms.
await homeOrderContext.__submitMarketOrder();
const homePreview = orderCalls.find((call) => call.kind === 'preview').request;
const homeConfirm = orderCalls.find((call) => call.kind === 'confirm').request;
assert.equal(homePreview.operation, 'SUBMIT');
assert.equal(homePreview.account_id, 'home-test-account');
assert.equal(homePreview.expected_ledger_version, 8);
assert.equal(homePreview.instrument_id, 'CN.SH.600000');
assert.equal(homePreview.side, 'SELL');
assert.equal(homePreview.quantity, 100);
assert.equal(homeConfirm.command_key, homePreview.command_key);
assert.equal(Object.hasOwn(homeConfirm, 'quantity'), false);
assert.match(orderPrompts[0], /请核对本次 Paper 操作：SUBMIT/);
assert.match(orderPrompts[0], /证券 CN\.SH\.600000/);
assert.match(orderPrompts[0], /预计费用暂未提供可核对的预览值/);
assert.doesNotMatch(orderPrompts[0], /home-preview-|command_key|owner-quote-ref|\{"/,
  'the primary confirmation leaves internal IDs, evidence, and raw JSON out of view');

// A lost confirmation response keeps one exact confirm body/key; the next
// click retries that request without creating another preview.
orderCalls.length = 0;
confirmReplies.push(new Error('network outcome unknown'));
await homeOrderContext.__submitMarketOrder();
assert.ok(homeOrderContext.pendingManualConfirm, 'an unknown confirmation remains unresolved');
const lostConfirm = orderCalls.find((call) => call.kind === 'confirm').request;
orderCalls.length = 0;
await homeOrderContext.__submitMarketOrder();
assert.deepEqual(orderCalls.map((call) => call.kind), ['confirm']);
assert.deepEqual(orderCalls[0].request, lostConfirm);
assert.equal(homeOrderContext.pendingManualConfirm, null, 'the exact replay resolves the prior command');

orderCalls.length = 0;
const notReadyError = new Error('MANUAL_ORDER_PREVIEW_NOT_READY');
notReadyError.body = { error_code: 'MANUAL_ORDER_PREVIEW_NOT_READY' };
previewReplies.push(notReadyError);
const completedBeforeNotReady = completedOrderIntents.length;
await homeOrderContext.__submitMarketOrder();
assert.deepEqual(orderCalls.map((call) => call.kind), ['preview'], 'a typed HTTP not-ready response never reaches confirm');
assert.equal(completedOrderIntents.length, completedBeforeNotReady + 1,
  'the known not-ready error_code releases the exact preview intent');
console.log('PASS: Home manual order uses server preview/confirm DTO and exact unknown-confirm retry');
