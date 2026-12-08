// The terminal's write path: dispatcher -> action -> mutate -> refresh.
//
// The views are covered by test_terminal_views.mjs; this covers what happens
// when a button is actually pressed.  It drives the real delegated dispatcher
// with a fake DOM and a fake transport, and asserts the two properties that
// make the terminal safe to operate:
//
//   1. a write is never optimistic -- the state is re-read from the server
//      after every attempt, success or failure
//   2. a failure is reported exactly once, with the backend's own code
//
// Both matter because the account chain is write-once and order-sensitive: a
// UI that guesses the post-write state, or that stays silent about a rejected
// write, would let the operator believe a configuration was applied.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { registerHooks } from 'node:module';
import { fileURLToPath } from 'node:url';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);

function read(relative) {
  return fs.readFileSync(new URL(relative, staticRoot), 'utf8');
}

// components.js is imported for `notice` alone, and its real body needs a live
// document.  Substitute it through a module loader hook rather than by editing
// the file: a test that rewrites a source file and restores it in `finally`
// corrupts the tree whenever it aborts early (which is exactly when it fails).
//
// The stub is an ES module evaluated in the module realm, so it publishes on
// globalThis -- a vm context would not be visible to it.
const componentsStub = `
if (!globalThis.__notices) globalThis.__notices = [];
export function notice(title, body) { globalThis.__notices.push({ title, body }); }
export function pill() { return ''; }
export function emptyState() { return ''; }
`;
const componentsUrl = new URL('js/components.js', staticRoot).href;
registerHooks({
  load(url, context, nextLoad) {
    if (url === componentsUrl) {
      return { format: 'module', source: componentsStub, shortCircuit: true };
    }
    return nextLoad(url, context);
  },
});

// A DOM small enough to reason about: elements with the attributes the
// dispatcher and the views use.
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.attrs = new Map();
    this.children = [];
    this.listeners = new Map();
    this.disabled = false;
    this.textContent = '';
    this.isConnected = true;
    this.value = '';
  }
  setAttribute(name, value) { this.attrs.set(name, String(value)); }
  getAttribute(name) { return this.attrs.has(name) ? this.attrs.get(name) : null; }
  addEventListener(type, fn) { this.listeners.set(type, fn); }
  contains(node) { return node === this || this.children.includes(node); }
  closest(selector) {
    // Only the selectors the dispatcher uses: [data-act] and button[data-nav].
    const match = (element, sel) => {
      if (sel === '[data-act]') return element.attrs.has('data-act');
      if (sel === 'button[data-nav]') return element.tag === 'button' && element.attrs.has('data-nav');
      return false;
    };
    let node = this;
    while (node) {
      if (match(node, selector)) return node;
      node = node.parent;
    }
    return null;
  }
  click() {
    // Walk up to the nearest ancestor with a click listener, as the browser
    // would during bubbling.  The event's target is always the clicked node,
    // which is what makes root.contains(target) meaningful.
    let node = this;
    while (node) {
      const fn = node.listeners.get('click');
      if (fn) {
        let prevented = false;
        fn({
          target: this,
          preventDefault() { prevented = true; },
        });
        return prevented;
      }
      node = node.parent;
    }
    return undefined;
  }
}

// Attach a child the way the DOM does: both directions, so contains() and
// closest() agree.  A one-way link silently disables the dispatcher's guard.
function append(parent, child) {
  child.parent = parent;
  parent.children.push(child);
  return child;
}

const notices = globalThis.__notices = [];
let requests = [];
const validState = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  runtime: null, application: null, scheduler: null, readiness: null, validation: null,
};
let workbenchPayload = { ...validState };
let failNext = null;
let businessResponse = { status: 'STARTED' };
let respondToWrite = null;
let manualPreviewNumber = 0;
const manualPreviews = new Map();

// The dispatcher deliberately does not return its promise (in the browser it
// owns the button's lifecycle), so a test cannot await the click.  Drain the
// microtask and macrotask queues instead, which is when a chain of awaited
// fetches has settled.
const settle = async () => {
  for (let i = 0; i < 8; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
};

const root = new Element('div');
root.setAttribute('id', 'view-root');

globalThis.window = { location: { hash: '#/setup' }, addEventListener() {}, scrollTo() {}, confirm: () => true };
globalThis.document = {
  getElementById: (id) => (id === 'view-root' ? root : null),
  querySelector: () => null,
  querySelectorAll: () => [],
  createElement: (tag) => new Element(tag),
  addEventListener() {},
};
globalThis.fetch = async (path, options = {}) => {
  requests.push({ path, body: options.body ? JSON.parse(options.body) : null });
  if (options.body && failNext) {
    const body = { error: failNext };
    failNext = null;
    return { ok: false, status: 422, json: async () => body };
  }
  if (!options.method || options.method === 'GET') {
    return { ok: true, status: 200, json: async () => workbenchPayload };
  }
  if (path === '/api/workbench/manual_order/preview') {
    const request = JSON.parse(options.body);
    manualPreviewNumber += 1;
    const { command_key, schema, account_id, expected_ledger_version, operation, ...terms } = request;
    const preview = {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1',
      status: 'PREVIEW_READY',
      preview_id: `terminal-preview-${manualPreviewNumber}`,
      preview_digest: `terminal-digest-${manualPreviewNumber}`,
      account_id,
      ledger_version: expected_ledger_version,
      operation,
      original_terms: operation === 'SUBMIT' ? null : { order_id: terms.order_id },
      proposed_terms: terms,
      impact: { estimated_fee: '0.00' },
      evidence: { ledger_digest: 'terminal-test-ledger' },
      expires_at: '2026-10-11T03:30:00Z',
      confirmable: true,
    };
    manualPreviews.set(command_key, preview);
    return { ok: true, status: 200, json: async () => preview };
  }
  if (path === '/api/workbench/manual_order/confirm') {
    const request = JSON.parse(options.body);
    const preview = manualPreviews.get(request.command_key);
    return {
      ok: true,
      status: 200,
      json: async () => ({
        schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',
        status: { SUBMIT: 'ACCEPTED', CANCEL: 'CANCELLED', REPLACE: 'REPLACED' }[preview.operation],
        preview_id: preview.preview_id,
        account_id: preview.account_id,
        ledger_version: preview.ledger_version + 1,
        operation: preview.operation,
        operation_receipt: { order_id: `terminal-order-${manualPreviewNumber}`, state: 'ACCEPTED' },
      }),
    };
  }
  if (respondToWrite) {
    return { ok: true, status: 200, json: async () => respondToWrite(path, JSON.parse(options.body)) };
  }
  return { ok: true, status: 200, json: async () => businessResponse };
};

// The notice channel is how the operator learns a write failed.  Capture it
// without pulling in the real components module, which needs a live document.
//
let exitCode = 0;
try {
  const { bindActions } = await import(new URL('js/terminal/wiring.js', staticRoot));

  // -------------------------------------------------------------------------
  // 1. A successful write must be followed by a re-read of the authoritative
  //    state, and must not be applied optimistically.
  // -------------------------------------------------------------------------
  bindActions(root);
  requests = [];
  notices.length = 0;
  workbenchPayload = { ...validState, refreshed: 1 };

  const startButton = new Element('button');
  startButton.setAttribute('data-act', 'start-app');
  append(root, startButton);

  startButton.click();
  await settle();

  const writes = requests.filter((r) => r.path === '/api/workbench/start_paper_application');
  const reads = requests.filter((r) => r.path === '/api/workbench');
  assert.equal(writes.length, 1, 'the click must produce exactly one write');
  assert.equal(reads.length, 1, 'the write must be followed by exactly one authoritative re-read');
  assert.equal(writes[0].body.command_key.startsWith('terminal:start:'), true,
    'the command key must name its intent');
  assert.equal(notices.length, 1, 'a successful write reports once');
  assert.match(notices[0].title, /成功$/);

  // -------------------------------------------------------------------------
  // 2. A rejected write must be reported exactly once, carrying the backend's
  //    own code -- not a generic message and not a duplicate toast.
  // -------------------------------------------------------------------------
  requests = [];
  notices.length = 0;
  failNext = 'ACCOUNT_ALREADY_CONFIGURED';

  startButton.click();
  await settle();

  assert.equal(notices.length, 1,
    `a failed write must report once, got ${notices.length}: ${JSON.stringify(notices)}`);
  assert.equal(notices[0].body, 'ACCOUNT_ALREADY_CONFIGURED',
    "the backend's own error code must reach the operator");
  assert.equal(requests.filter((r) => r.path === '/api/workbench').length, 1,
    'a failed write must still re-read: the server may have partially applied');

  // The actual first-run settings action must keep server-owned identities out
  // of the browser payload while passing the derived configuration verbatim
  // from derive to the write-once configure endpoint.
  const setupStore = await import(new URL('js/terminal/store.js', staticRoot));
  const setupState = {
    stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
    runtime: null, application: null, scheduler: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    validation: null,
    account_setup: { status: 'INITIALIZED', can_initialize: false,
      account: { account_id: 'setup-action-test', initial_cash: '100000.00' } },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    model_settings: {
      provider_type: 'openai-compatible', base_url: 'http://127.0.0.1:1234/v1',
      protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
      quick_model: 'quick-model', deep_model: 'deep-model', enabled: true,
      budget_max_calls: 16, budget_total_units: '16', budget_max_request_units: '1',
      max_output_tokens: 512, max_input_bytes: 64000, timeout: 30, max_retries: 0,
      api_key_set: false,
    },
  };
  workbenchPayload = setupState;
  requests = [];
  assert.ok(await setupStore.refresh(), 'an initialized first-run account loads before setup writes');
  const setupFields = new Map([
    ['#config-model-name', { value: 'quick-model' }],
    ['#config-risk-cash-fraction', { value: '0.20' }],
    ['#config-risk-position-lots', { value: '1' }],
    ['#config-research-interval', { value: '15' }],
    ['#config-observation-interval', { value: '60' }],
  ]);
  root.querySelector = (selector) => setupFields.get(selector) || null;
  const serverDerivedConfiguration = {
    schema: 'AQN-PAPER-ACCOUNT-CONFIGURATION/3', status: 'CONFIGURED',
    universe_mode: 'ALL_MARKET', research_mode: 'LAYERED',
    strategy_version: 'paper-default@1', model_provider_id: 'USER_CONFIGURED_OPENAI_COMPATIBLE',
    symbols: ['600000.SH', '000001.SZ'], catalog_binding: { provider_id: 'server-signed' },
    research_interval_minutes: 15, market_observation_interval_seconds: 60,
    digest: 'server-generated-digest',
  };
  let derivedMinimal = null;
  let configuredPayload = null;
  respondToWrite = (path, body) => {
    if (path === '/api/workbench/save_model_settings') return { status: 'SAVED' };
    if (path === '/api/workbench/derive_account_configuration') {
      derivedMinimal = body.minimal;
      return { configuration: serverDerivedConfiguration };
    }
    if (path === '/api/workbench/configure_account') {
      configuredPayload = body;
      workbenchPayload = {
        ...setupState,
        account_configuration: { status: 'CONFIGURED', configuration: serverDerivedConfiguration },
      };
      return { status: 'CONFIGURED' };
    }
    throw new Error(`unexpected setup write: ${path}`);
  };
  const configureButton = new Element('button');
  configureButton.setAttribute('data-act', 'configure');
  append(root, configureButton);
  notices.length = 0;
  configureButton.click();
  await settle();
  respondToWrite = null;
  assert.ok(derivedMinimal, 'the visible configure action must reach server derivation');
  assert.deepEqual({ ...derivedMinimal }, {
    model_name: 'quick-model', universe_mode: 'ALL_MARKET', research_mode: 'LAYERED',
    max_cash_fraction: '0.20', max_position_lots: 1,
    research_interval_minutes: 15, market_observation_interval_seconds: 60,
    clock_binding_id: 'PAPER-DEFAULT-CLOCK',
  });
  for (const serverOwned of [
    'symbols', 'trading_days', 'catalog_binding', 'strategy_version',
    'model_provider_id', 'data_binding_id',
  ]) {
    assert.equal(Object.hasOwn(derivedMinimal, serverOwned), false,
      `the browser must not send server-owned ${serverOwned}`);
  }
  assert.deepEqual(configuredPayload.configuration, serverDerivedConfiguration,
    'configure receives the exact object produced by derive');
  assert.equal(requests.filter((r) => r.path === '/api/workbench/save_model_settings').length, 1);
  assert.equal(requests.filter((r) => r.path === '/api/workbench/derive_account_configuration').length, 1);
  assert.equal(requests.filter((r) => r.path === '/api/workbench/configure_account').length, 1,
    'the first-run settings action must complete derive then configure');
  assert.equal(Object.hasOwn(requests.find((r) => r.path === '/api/workbench/save_model_settings').body.config, 'api_key'), false,
    'model setup never sends protected credentials');
  assert.equal(notices.length, 1, 'the completed setup chain reports through the normal mutation path');

  // HTTP 200 with NOT_READY is a business refusal, never a successful start.
  for (const response of [
    { status: 'NOT_READY', reasons: ['MODEL_CAPABILITY_NOT_READY'] },
    null,
  ]) {
    requests = [];
    notices.length = 0;
    businessResponse = response;
    startButton.click();
    await settle();
    assert.equal(notices.length, 1);
    assert.match(notices[0].title, /未完成$/);
    assert.equal(notices[0].body, response ? '模型未就绪（诊断码：MODEL_CAPABILITY_NOT_READY）' : 'PAPER_START_RESULT_INVALID');
    assert.equal(requests.filter((r) => r.path === '/api/workbench').length, 1);
  }
  businessResponse = { status: 'STARTED' };

  // -------------------------------------------------------------------------
  // 3. Shell actions must not be swallowed by the business dispatcher.
  // -------------------------------------------------------------------------
  requests = [];
  notices.length = 0;
  const navButton = new Element('button');
  navButton.setAttribute('data-act', 'nav');
  navButton.setAttribute('data-view', 'ledger');
  append(root, navButton);

  navButton.click();
  await settle();
  assert.equal(requests.length, 0, 'a nav click must not reach the write transport');
  assert.equal(notices.length, 0, 'a nav click must not raise a notice');

  // -------------------------------------------------------------------------
  // 4. Concurrent clicks on one button must not produce two writes.  The
  //    account chain is order-sensitive, so an interleaved double-submit could
  //    bind a configuration the operator did not intend.
  // -------------------------------------------------------------------------
  requests = [];
  notices.length = 0;
  const orderButton = new Element('button');
  orderButton.setAttribute('data-act', 'start-app');
  append(root, orderButton);

  orderButton.click();
  orderButton.click();
  const repaintedButton = new Element('button');
  repaintedButton.setAttribute('data-act', 'start-app');
  append(root, repaintedButton);
  repaintedButton.click();
  const conflictingButton = new Element('button');
  conflictingButton.setAttribute('data-act', 'bind-policy');
  append(root, conflictingButton);
  conflictingButton.click();
  await settle();

  assert.equal(requests.filter((r) => r.path === '/api/workbench/start_paper_application').length, 1,
    'double clicks or a polled replacement button must not produce two writes');
  assert.equal(requests.filter((r) => r.body).length, 1,
    'a different account action cannot interleave with the pending command');

  // Blank price stays omitted from the owner preview request. The view shows
  // the server-issued preview, then confirms only that preview identity.
  workbenchPayload = {
    ...validState,
    runtime: {
      ledger_capability: true,
      ledger: {
        account_id: 'terminal-order-test-account', version: 41,
        cash: '100000.00', initial_cash: '100000.00', lots: [], orders: {}, events: [], new_enabled: false,
      },
    },
  };
  assert.ok(await setupStore.refresh(), 'manual order requires the current account-bound ledger');
  const fields = new Map([
    ['#t-order-instrument', { value: '600000.SH' }],
    ['#t-order-side', { value: 'BUY' }],
    ['#t-order-quantity', { value: '100' }],
    ['#t-order-limit', { value: '   ' }],
  ]);
  root.querySelector = (selector) => fields.get(selector) || null;
  const manualButton = new Element('button');
  manualButton.setAttribute('data-act', 'submit-order');
  append(root, manualButton);
  requests = [];
  manualPreviews.clear();
  manualButton.click();
  await settle();
  let manualPreviewWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/preview');
  let manualConfirmWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/confirm');
  assert.equal(manualPreviewWrites.length, 1, 'blank price is a valid server-preview request');
  assert.equal(Object.hasOwn(manualPreviewWrites[0].body, 'limit_price'), false);
  assert.equal(manualPreviewWrites[0].body.quantity, 100);
  assert.equal(manualPreviewWrites[0].body.side, 'BUY');
  assert.equal(manualPreviewWrites[0].body.instrument_id, 'CN.SH.600000',
    'user-facing 600000.SH aliases must be canonicalized for market event matching');
  assert.equal(manualPreviewWrites[0].body.account_id, 'terminal-order-test-account');
  assert.equal(manualPreviewWrites[0].body.expected_ledger_version, 41);
  assert.equal(manualConfirmWrites.length, 1);
  assert.equal(manualConfirmWrites[0].body.command_key, manualPreviewWrites[0].body.command_key);
  assert.equal(Object.hasOwn(manualConfirmWrites[0].body, 'quantity'), false);
  assert.equal(requests.some((r) => r.path === '/api/workbench/manual_order'), false,
    'the terminal action does not bypass owner preview/confirm');

  for (const [symbol, expectedId] of [
    ['000001.SZ', 'CN.SZ.000001'],
    ['830799.BJ', 'CN.BJ.830799'],
    ['cn.sh.600000', 'CN.SH.600000'],
  ]) {
    fields.get('#t-order-instrument').value = symbol;
    requests = [];
    manualButton.click();
    await settle();
    manualPreviewWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/preview');
    manualConfirmWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/confirm');
    assert.equal(manualPreviewWrites.length, 1);
    assert.equal(manualPreviewWrites[0].body.instrument_id, expectedId);
    assert.equal(manualConfirmWrites.length, 1);
    assert.equal(manualConfirmWrites[0].body.command_key, manualPreviewWrites[0].body.command_key);
  }
  fields.get('#t-order-instrument').value = '600000.SH';

  // The browser accepts any positive integer share quantity. Board-lot,
  // policy-cap and odd-lot decisions remain server-side.
  for (const quantity of ['1', '201']) {
    fields.get('#t-order-quantity').value = quantity;
    requests = [];
    manualButton.click();
    await settle();
    manualPreviewWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/preview');
    assert.equal(manualPreviewWrites.length, 1);
    assert.equal(manualPreviewWrites[0].body.quantity, Number(quantity));
    assert.equal(requests.filter((r) => r.path === '/api/workbench/manual_order/confirm').length, 1);
  }

  // Nonpositive, negative and fractional quantities are rejected before any
  // write reaches the API.
  for (const quantity of ['0', '-1', '1.5']) {
    fields.get('#t-order-quantity').value = quantity;
    requests = [];
    notices.length = 0;
    manualButton.click();
    await settle();
    assert.equal(requests.filter((r) => r.path === '/api/workbench/manual_order/preview').length, 0);
    assert.equal(requests.filter((r) => r.path === '/api/workbench/manual_order/confirm').length, 0);
    assert.match(notices.at(-1)?.body || '', /数量必须是正整数/);
  }
  fields.get('#t-order-quantity').value = '100';

  // Explicit text, even invalid text, stays explicit for backend validation.
  // A zero must never be converted into a new automatic-price order.
  for (const price of ['10.50', '0', 'NaN']) {
    fields.get('#t-order-limit').value = price;
    requests = [];
    manualButton.click();
    await settle();
    manualPreviewWrites = requests.filter((r) => r.path === '/api/workbench/manual_order/preview');
    assert.equal(manualPreviewWrites.length, 1);
    assert.equal(manualPreviewWrites[0].body.limit_price, price);
    assert.equal(requests.filter((r) => r.path === '/api/workbench/manual_order/confirm').length, 1);
  }

  // The run control strip exposes the backend's terminal stop action through
  // the same single-writer dispatcher as pause and resume.
  requests = [];
  notices.length = 0;
  const stopButton = new Element('button');
  stopButton.setAttribute('data-act', 'stop');
  append(root, stopButton);
  stopButton.click();
  await settle();
  const stopWrites = requests.filter((request) => request.path === '/api/workbench/stop');
  assert.equal(stopWrites.length, 1, 'stop routes to the existing Paper control endpoint');
  assert.match(stopWrites[0].body.command_key, /^terminal:stop:/);
  assert.equal(requests.filter((request) => request.path === '/api/workbench').length, 1,
    'stop refreshes the authoritative account state after the write');

  // -------------------------------------------------------------------------
  // 5. The store must clear its state when a read fails, so the UI cannot
  //    present an unreadable store as a healthy one.
  // -------------------------------------------------------------------------
  const store = await import(new URL('js/terminal/store.js', staticRoot));
  const creditControls = {
    schema: 'AQN-CREDIT-RISK-CONTROLS/1', account_id: 'credit-http-test', ledger_version: 8,
    status: 'ACTIVE', new_risk_enabled: true, paused: false, can_pause: true, can_stop: true,
    resume_available: false, trading_connected: false, execution_authority: false, reason: 'NONE',
  };
  workbenchPayload = {
    stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false, snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
    runtime: null,
    application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false },
    scheduler: null, readiness: { model: false, data: false, clock: false, fill: false, policy: false }, validation: null,
    account_setup: { status: 'INITIALIZED', can_initialize: false, account: {
      account_type: 'PAPER_CREDIT', account_id: 'credit-http-test', initial_cash: '100000.00', version: 8,
    } },
    account_configuration: { status: 'NOT_CONNECTED', reason: 'CREDIT_CONFIGURATION_NOT_CONNECTED', configuration: null },
    account_assembly: { status: 'NOT_CONNECTED', reason: 'CREDIT_ASSEMBLY_NOT_CONNECTED' },
    credit_controls: creditControls,
  };
  assert.ok(await store.refresh(), 'a valid credit control snapshot must load');
  requests = [];
  notices.length = 0;
  businessResponse = { status: 'APPLIED' };
  const pauseCreditButton = new Element('button');
  pauseCreditButton.setAttribute('data-act', 'credit-pause');
  append(root, pauseCreditButton);
  pauseCreditButton.click();
  await settle();
  let creditWrites = requests.filter((request) => request.path === '/api/workbench/credit_pause');
  assert.equal(creditWrites.length, 1, 'credit pause must route through its dedicated bootstrap endpoint');
  assert.deepEqual({ ...creditWrites[0].body, command_key: undefined }, {
    command_key: undefined, account_id: 'credit-http-test', expected_version: 8,
  });
  assert.match(creditWrites[0].body.command_key, /^terminal:credit_pause:/);
  assert.equal(requests.filter((request) => request.path === '/api/workbench').length, 1,
    'credit pause refreshes the authoritative state after the write');

  requests = [];
  notices.length = 0;
  const stopCreditButton = new Element('button');
  stopCreditButton.setAttribute('data-act', 'credit-stop');
  append(root, stopCreditButton);
  stopCreditButton.click();
  await settle();
  creditWrites = requests.filter((request) => request.path === '/api/workbench/credit_stop');
  assert.equal(creditWrites.length, 1, 'credit stop is present in the delegated terminal action table');
  assert.equal(creditWrites[0].body.account_id, 'credit-http-test');
  assert.equal(creditWrites[0].body.expected_version, 8);

  globalThis.fetch = async () => { throw new Error('offline'); };
  await store.refresh();
  assert.equal(store.getState(), null, 'a read failure clears previously valid state');
  notices.length = 0;
  const accepted = await store.mutate(async () => ({ accepted: true }), '写入');
  assert.equal(accepted.accepted, true);
  assert.equal(notices.length, 1);
  assert.match(notices[0].title, /已执行，状态未确认$/,
    'a successful write with failed read must not claim confirmed fresh state');

  // A pending poll may represent a pre-write snapshot. The write must wait
  // for that poll, issue a second GET, and only then report confirmed success.
  let releaseOld;
  const oldRead = new Promise((resolve) => { releaseOld = resolve; });
  let readCount = 0;
  globalThis.fetch = async () => {
    const index = ++readCount;
    if (index === 1) await oldRead;
    return { ok: true, status: 200, json: async () => ({ ...validState, revision: index }) };
  };
  notices.length = 0;
  const poll = store.refresh();
  const mutation = store.mutate(async () => ({ accepted: true }), '写入');
  await settle();
  assert.equal(readCount, 1);
  assert.equal(notices.length, 0, 'the pre-write poll cannot confirm the write');
  releaseOld();
  await Promise.all([poll, mutation]);
  assert.equal(readCount, 2, 'the mutation must issue a read after the old poll');
  assert.equal(store.getState().revision, 2);
  assert.equal(notices.length, 1);
  assert.match(notices[0].title, /成功$/);

  // Current-command keys bind once to a request body, recover after reload,
  // and rotate if an operator edits that body after an unknown outcome.
  const storageValues = new Map();
  globalThis.sessionStorage = {
    getItem: (key) => storageValues.get(key) ?? null,
    setItem: (key, value) => storageValues.set(key, String(value)),
    removeItem: (key) => storageValues.delete(key),
  };
  const commands = await import(new URL('js/terminal/command.js', staticRoot));
  const reloadCommands = await import(new URL('js/terminal/command.js?stage2-reload', staticRoot));
  const api = await import(new URL('js/api.js', staticRoot));
  const intent = 'stage2-idempotency-check';
  const firstKey = commands.currentCommandKey(intent);
  let apiWrites = [];
  let apiResponse = { ok: false, status: 422, body: { error: 'FIRST_REFUSAL' } };
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (path, options) => {
    const body = JSON.parse(options.body);
    apiWrites.push({ path, body });
    return {
      ok: apiResponse.ok,
      status: apiResponse.status,
      json: async () => apiResponse.body,
    };
  };
  const firstBody = { command_key: firstKey, private_setting: 'do-not-persist-this' };
  await assert.rejects(api.post('/api/test-idempotency', firstBody), /FIRST_REFUSAL/);
  assert.equal(apiWrites[0].body.command_key, firstKey);
  assert.equal(reloadCommands.currentCommandKey(intent), firstKey,
    'a current command key must survive a page/module reload');
  assert.equal(storageValues.get(`aqn:pending-command:current%3A${intent}`).includes('do-not-persist-this'), false,
    'session storage persists only the request fingerprint and key, not request contents');

  apiResponse = { ok: false, status: 503, body: { error: 'TEMPORARY_OUTAGE' } };
  const editedBody = { command_key: firstKey, private_setting: 'edited-value' };
  await assert.rejects(api.post('/api/test-idempotency', editedBody), /TEMPORARY_OUTAGE/);
  const rotatedKey = commands.currentCommandKey(intent);
  assert.notEqual(rotatedKey, firstKey, 'editing a request rotates an already-bound key');
  assert.equal(apiWrites[1].body.command_key, rotatedKey);

  apiResponse = { ok: true, status: 200, body: { status: 'SAVED' } };
  await api.post('/api/test-idempotency', { ...editedBody, command_key: rotatedKey });
  assert.equal(apiWrites[2].body.command_key, rotatedKey,
    'retrying the exact edited body reuses the rotated key');
  assert.notEqual(commands.currentCommandKey(intent), rotatedKey,
    'a successful HTTP response completes the current command identity');

  const retryIntent = 'stage2-manual-order-retry';
  const orderBody = { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100 };
  const retryKey = commands.retryCommandKey(retryIntent, orderBody);
  assert.equal(reloadCommands.retryCommandKey(retryIntent, orderBody), retryKey,
    'an exact retry intent must recover the same key after reload');
  const changedOrderBody = { ...orderBody, quantity: 200 };
  const changedRetryKey = reloadCommands.retryCommandKey(retryIntent, changedOrderBody);
  assert.notEqual(changedRetryKey, retryKey, 'editing an order starts a distinct idempotency intent');
  commands.completeCommandIntent(retryIntent, orderBody);
  assert.equal(reloadCommands.retryCommandKey(retryIntent, changedOrderBody), changedRetryKey,
    'completion for an older body must not erase the newer pending order intent');
  reloadCommands.completeCommandIntent(retryIntent, changedOrderBody);
  globalThis.fetch = realFetch;
} catch (error) {
  console.error(error);
  exitCode = 1;
}

if (exitCode === 0) {
  console.log('terminal write path: dispatcher, refresh-on-write, single-report, re-entrancy passed');
}
process.exit(exitCode);
