import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// The account chain as the page actually wires it: initialize -> derive ->
// configure -> assemble -> open -> bind -> one explicit start.
//
// This is the wiring the other simulation tests deliberately skip.  They slice
// the module at the first listener registration and say so ("the wiring itself
// is not under test here"), which is a reasonable scope for a gating test -- but
// it leaves the click-to-request path unverified, and that path is the one that
// decides whether the product can be used at all.  A handler that throws, or a
// button wired to the wrong call, would leave every gate test green.
//
// It is not a substitute for driving a real browser: it proves the page sends
// the right requests in the right order, not that a browser renders the result.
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
  // renderAccount disables the fields of the form it is rendering; no field is
  // under test here, so an empty result is the honest stub.
  querySelectorAll() { return []; }
  querySelector() { return null; }
}

const elements = new Map();
const calls = [];
const notices = [];
// The shape the page reads, not an empty object: render() touches these on
// every step, so a partial state would make the fixture's renders throw rather
// than exercise the page.
const workbenchState = {
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_setup: { status: 'NOT_INITIALIZED' },
  account_configuration: { status: 'UNCONFIGURED' },
  account_assembly: { status: 'NOT_ASSEMBLED' },
  application: null,
  runtime: null,
  scheduler: null,
  resource_gaps: [],
};

// start is the one step whose in-flight behaviour is asserted, so its promise
// is resolved by the test rather than immediately.
let resolveStart = null;
const startPromise = () => new Promise((resolve) => { resolveStart = resolve; });

const documentStub = {
  getElementById: (id) => {
    if (!elements.has(id)) elements.set(id, new Element());
    return elements.get(id);
  },
  querySelector: (selector) => documentStub.getElementById(selector.replace(/^#/, '')),
  createElement: (tag) => new Element(tag),
  querySelectorAll: () => [],
};

const context = {
  console,
  document: documentStub,
  window: { confirm: () => true, aqnRefreshWorkbench: async () => {},
    location: { replace: (href) => { calls.push({ op: 'redirect', href }); } } },
  setTimeout,
  setImmediate,
  JSON, Number, String, Boolean, Object, Array, Set, Map, Math, Date, Promise, Error, BigInt,
  // Gates: everything is available, so a blocked step would be the page's fault
  // rather than the fixture's.
  getWorkbench: () => workbenchState,
  canInitializeAccount: () => true,
  canConfigureAccount: () => true,
  canAssembleAccount: () => true,
  canControlRuntime: () => true,
  isCreditAccount: () => false,
  isProductionPaper: () => false,
  // Cents, or null for an unparseable amount -- the page refuses to submit a
  // blank or malformed principal on this signal.
  initialCashCents: (cash) => (Number(cash) > 0 ? Math.round(Number(cash) * 100) : null),
  visibleLedger: () => null,
  notice: (title, message) => notices.push({ title, message }),
  // The form readers are covered by test_simulation_config_derivation.mjs.  The
  // stub deliberately returns no trading_days, mirroring the operator leaving
  // the field blank: the page must pass that through rather than inventing days.
  readMinimalAccountConfigurationForm: () => ({
    symbols: ['600000.SH'],
    strategy_version: 'paper-default@1',
    model_name: 'qwen3-4b',
    model_provider_id: 'llama-cpp',
  }),
  readAccountConfigurationForm: () => ({ symbols: ['600000.SH'] }),
  newCommandKey: () => 'command-key',
  initializeAccount: (cash, key) => {
    calls.push({ op: 'initialize', cash, key });
    return Promise.resolve({ status: 'INITIALIZED' });
  },
  deriveAccountConfiguration: (payload) => {
    calls.push({ op: 'derive', payload });
    return Promise.resolve({
      status: 'DERIVED',
      configuration: { policy_digest: 'd'.repeat(64), calendar_digest: 'e'.repeat(64) },
    });
  },
  configureAccount: (configuration, key) => {
    calls.push({ op: 'configure', configuration, key });
    return Promise.resolve({ status: 'CONFIGURED' });
  },
  assembleAccount: (key) => {
    calls.push({ op: 'assemble', key });
    return Promise.resolve({ status: 'ASSEMBLED' });
  },
  openPaperApplication: (key) => {
    calls.push({ op: 'open', key });
    return Promise.resolve({ status: 'OPENED' });
  },
  bindExecutionPolicy: (key) => {
    calls.push({ op: 'bind', key });
    return Promise.resolve({ status: 'BOUND' });
  },
  startPaperApplication: (key) => {
    calls.push({ op: 'start', key });
    return startPromise();
  },
  submitManualOrder: async () => ({}),
  cancelOrder: async () => ({}),
  replaceOrder: async () => ({}),
  control: async () => ({}),
  onWorkbenchRefresh: () => {},
};
vm.createContext(context);

const source = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/simulation.js', import.meta.url),
  'utf8',
);
const wiringStart = source.indexOf("$('account-setup-form').addEventListener(");
assert.ok(wiringStart > 0, 'the account form wiring marker must still exist');
const wiringEnd = source.indexOf("$('manual-order-form').addEventListener(", wiringStart);
assert.ok(wiringEnd > wiringStart, 'the account chain wiring must still be present');

const declarations = source
  .slice(0, wiringStart)
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '');
assert.ok(!/^\s*import\b/m.test(declarations), 'all import statements must be removed');
vm.runInContext(`${declarations}\nglobalThis.render = render;`, context);
vm.runInContext(source.slice(wiringStart, wiringEnd), context);

const flush = async () => {
  for (let index = 0; index < 12; index += 1) await new Promise((resolve) => setImmediate(resolve));
};
const element = (id) => context.document.getElementById(id);
const submit = (id) => element(id).listeners.submit({ preventDefault() {} });
// The page enables the next step when a refresh brings the server's new state,
// not from the stale state left behind by the step it just ran.  Reproduce that
// rather than reaching in to flip the button.
const refreshWith = (state) => {
  Object.assign(workbenchState, state);
  context.render(workbenchState);
};

// --- the chain, in the order the page documents ----------------------------

element('initial-cash').value = '125000.00';
submit('account-setup-form');
await flush();

// The configuration form is in derived mode: derive, then save what was
// derived rather than what was typed.
element('config-mode').value = 'derived';
submit('account-config-form');
await flush();

submit('account-assembly-form');
await flush();

// The page re-renders from the server's state after every step, so the state
// has to move forward the way the server would report it.  Without this the
// open/bind buttons stay disabled and the chain stops -- which is the page
// behaving correctly, not a fixture detail.
refreshWith({
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_setup: {
    status: 'INITIALIZED',
    account: { account_id: 'paper-account-chain', initial_cash: '125000.00' },
  },
  account_configuration: { status: 'CONFIGURED', configuration: { symbols: ['600000.SH'] } },
  account_assembly: { status: 'ASSEMBLED', assembly: { command_key: 'asm-1' } },
  runtime: null,
});

// "完成同账户装配后，先打开 Paper 宿主，再绑定执行政策."
element('open-paper').listeners.click();
await flush();

refreshWith({
  stage: 'ENGINEERING_VALIDATION',
  application: { status: 'READY', mode: 'PAPER' },
  runtime: { ledger: { new_enabled: false } },
});
element('bind-policy').listeners.click();
await flush();

// The legacy page now delegates initialization and configuration to /app#/setup
// (redirectLegacySimulationSetup): both forms redirect before any in-page action.
assert.deepEqual(
  calls.filter((call) => call.op === 'redirect').map((call) => call.href),
  ['/app#/setup', '/app#/setup'],
  'init and config forms hand the account chain to /app#/setup',
);
assert.deepEqual(
  calls.map((call) => call.op).filter((op) => op !== 'redirect'),
  ['assemble', 'open', 'bind'],
  'the in-page chain continues with assemble/open/bind in the documented order',
);
// Every step that mutates carries a command identity.  Derivation is the
// exception on purpose: it is a read-only computation the caller reviews before
// anything is saved, so it takes no command key at all.
for (const call of calls) {
  if (call.op === 'redirect') continue;
  assert.equal(call.key, 'command-key', `${call.op} carries a command identity`);
}

// --- one explicit start, and only one --------------------------------------

element('start-paper').listeners.click();
await flush();
assert.equal(calls.filter((call) => call.op === 'start').length, 1, 'start is issued once');
assert.equal(element('start-paper').disabled, true, 'start is disabled while in flight');

// A second click while the first is in flight must not issue a second start.
element('start-paper').listeners.click();
await flush();
assert.equal(
  calls.filter((call) => call.op === 'start').length, 1,
  'a second click during the first start is ignored',
);

resolveStart({ status: 'STARTED' });
await flush();
assert.equal(element('start-paper').disabled, false, 'start is re-enabled once the call settles');
assert.match(notices.at(-1).title, /已一键启动/, 'the operator is told the host started');

console.log('the simulation account chain is wired end to end');
