import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { normalizeState, canInitializeAccount, canConfigureAccount, canAssembleAccount,
  visibleLedger, readAccountConfigurationForm, readMinimalAccountConfigurationForm } from '../src/aq_next/static/js/workbench-state.js';

class Element {
  constructor(id = '') {
    this.id = id; this.listeners = {}; this.value = ''; this.textContent = '';
    this.hidden = true; this.disabled = false; this.className = '';
  }
  addEventListener(type, listener) { this.listeners[type] = listener; }
  replaceChildren(...children) { this.children = children; }
}

const uninitializedCash = {
  stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false, snapshots: [], results: [],
  resource_gaps: ['MODEL_CAPABILITY_NOT_READY'], recovery_errors: [],
  runtime: null, application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: null, validation: null,
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
const unconfiguredCash = {
  ...uninitializedCash,
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: {
    account_id: 'legacy-entry-cash', initial_cash: '100000.00', account_type: 'PAPER_CASH',
  } },
};
const configuredFixedCash = {
  ...unconfiguredCash,
  account_configuration: { status: 'CONFIGURED', configuration: {
    command_key: 'existing-config', account_id: 'legacy-entry-cash', initial_cash: '100000.00',
    policy_id: 'PAPER_DEFAULT_POLICY', schedule_id: 'PAPER-DEFAULT-SCHEDULE', symbols: ['600000.SH'],
  } },
};

function loadUiApp() {
  const source = fs.readFileSync(new URL('../src/aq_next/static/ui/app.js', import.meta.url), 'utf8');
  const importsRemoved = source.replace(/^import\s+[^\n]*\s+from\s+['"][^'"]+['"];\s*\r?$/gm, '');
  const executable = importsRemoved.slice(0, importsRemoved.indexOf("document.getElementById('refresh')"));
  const elements = new Map();
  const routes = [], writes = [];
  let response = uninitializedCash;
  const context = {
    console,
    document: {
      body: { dataset: { page: 'simulation' } },
      getElementById(id) { if (!elements.has(id)) elements.set(id, new Element(id)); return elements.get(id); },
    },
    window: { location: { replace: (url) => routes.push(url) } },
    normalizeState, canInitializeAccount, canConfigureAccount, canAssembleAccount,
    visibleLedger, readAccountConfigurationForm, readMinimalAccountConfigurationForm,
    fetchWorkbench: async () => {
      if (response instanceof Error) throw response;
      return response;
    },
    get: async () => ({}),
    post: async (path, body) => { writes.push({ path, body }); return {}; },
    newCommandKey: () => 'route-test-command',
  };
  vm.createContext(context);
  vm.runInContext(`${executable}\nglobalThis.lifecycle={refresh,wireForms,redirectLegacySimulationSetup,render};`, context);
  return {
    context, elements, routes, writes,
    setResponse(value) { response = value; },
    lifecycle: context.lifecycle,
  };
}

const ui = loadUiApp();
await ui.lifecycle.refresh();
assert.deepEqual(ui.routes, ['/app#/setup'], 'ui/simulation.html first-run cash route redirects after normalized status');
assert.equal(ui.writes.length, 0, 'the old UI page does not initialize or configure the first-run cash account');

// Re-rendered/racy forms use the same gate, even if submission occurs before
// the browser follows the replacement URL.
ui.lifecycle.render(normalizeState(uninitializedCash));
ui.lifecycle.wireForms();
await ui.elements.get('init-form').listeners.submit({ preventDefault() {} });
assert.deepEqual(ui.routes, ['/app#/setup', '/app#/setup']);
assert.equal(ui.writes.length, 0);
ui.routes.length = 0;
ui.lifecycle.render(normalizeState(unconfiguredCash));
await ui.elements.get('config-form').listeners.submit({ preventDefault() {} });
assert.deepEqual(ui.routes, ['/app#/setup'], 'the legacy config submit also redirects before deriving fixed symbols');
assert.equal(ui.writes.length, 0);

assert.equal(ui.lifecycle.redirectLegacySimulationSetup(configuredFixedCash), false,
  'an existing fixed-pool account remains bound and is not migrated');
assert.equal(ui.lifecycle.redirectLegacySimulationSetup({ ...unconfiguredCash,
  account_setup: { ...unconfiguredCash.account_setup, account: {
    ...unconfiguredCash.account_setup.account, account_type: 'PAPER_CREDIT',
  } },
}), false, 'credit accounts do not enter the cash setup redirect');

// A failed/invalid status read leaves the old setup forms hidden and never
// guesses that this is a new cash account.
ui.routes.length = 0;
ui.setResponse(new Error('controlled status read failure'));
ui.elements.get('init-form').hidden = true;
ui.elements.get('config-form').hidden = true;
await ui.lifecycle.refresh();
assert.deepEqual(ui.routes, []);
assert.equal(ui.writes.length, 0);
assert.match(ui.elements.get('notice').textContent, /旧固定范围表单保持关闭.*重试/);
assert.equal(ui.elements.get('init-form').hidden, true);
assert.equal(ui.elements.get('config-form').hidden, true);

console.log('legacy simulation first-run routes preserve existing and failed-state behavior');

// The older /simulation.html module is a separate visible producer. Exercise
// its real Workbench listener and form handlers with the same normalized data.
function loadPageSimulation() {
  const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/simulation.js', import.meta.url), 'utf8');
  const importsRemoved = source.replace(/^import[\s\S]*?;\s*/gm, '');
  const elements = new Map();
  const routes = [], notices = [], callbacks = [], writes = [];
  let current = null;
  const context = {
    console, crypto: { randomUUID: () => 'route-test-key' },
    document: {
      getElementById(id) { if (!elements.has(id)) elements.set(id, new Element(id)); return elements.get(id); },
      querySelectorAll: () => [],
    },
    window: { location: { replace: (url) => routes.push(url) } },
    onWorkbenchRefresh: (listener) => callbacks.push(listener),
    getWorkbench: () => current,
    notice: (title, message) => notices.push({ title, message }),
    normalizeState, canInitializeAccount, canConfigureAccount, canAssembleAccount,
    canControlRuntime: () => false, isCreditAccount: (ledger) => ledger?.account_type === 'PAPER_CREDIT',
    isProductionPaper: () => false, initialCashCents: () => 10000n,
    readAccountConfigurationForm: () => ({ symbols: [] }),
    readMinimalAccountConfigurationForm: () => ({ symbols: [] }),
    visibleLedger,
    escapeHtml: (value) => String(value),
    initializeAccount: async (...args) => writes.push(['initialize', ...args]),
    deriveAccountConfiguration: async (...args) => writes.push(['derive', ...args]),
    configureAccount: async (...args) => writes.push(['configure', ...args]),
    assembleAccount: async (...args) => writes.push(['assemble', ...args]),
    openPaperApplication: async (...args) => writes.push(['open', ...args]),
    startPaperApplication: async (...args) => writes.push(['start', ...args]),
    bindExecutionPolicy: async (...args) => writes.push(['bind', ...args]),
    submitManualOrder: async (...args) => writes.push(['order', ...args]),
    cancelOrder: async (...args) => writes.push(['cancel', ...args]),
    replaceOrder: async (...args) => writes.push(['replace', ...args]),
    control: async (...args) => writes.push(['control', ...args]),
    newCommandKey: () => 'route-test-command',
  };
  vm.createContext(context);
  vm.runInContext(`${importsRemoved}\nglobalThis.lifecycle={redirectLegacySimulationSetup};`, context);
  return { elements, routes, notices, callbacks, writes, context, lifecycle: context.lifecycle,
    setState(value) { current = value; }, };
}

const oldPage = loadPageSimulation();
assert.equal(oldPage.callbacks.length, 1, 'the production page registers with the shared Workbench refresh');
oldPage.setState(normalizeState(uninitializedCash));
oldPage.callbacks[0](oldPage.context.getWorkbench(), null);
assert.deepEqual(oldPage.routes, ['/app#/setup'], 'direct /simulation.html entry routes a first-run cash account');
oldPage.elements.get('account-setup-form').listeners.submit({ preventDefault() {} });
assert.deepEqual(oldPage.routes, ['/app#/setup', '/app#/setup'], 'the old initialize submit repeats the same preflight guard');
assert.equal(oldPage.writes.length, 0);
oldPage.routes.length = 0;
oldPage.setState(normalizeState(unconfiguredCash));
oldPage.callbacks[0](oldPage.context.getWorkbench(), null);
oldPage.elements.get('account-config-form').listeners.submit({ preventDefault() {} });
assert.deepEqual(oldPage.routes, ['/app#/setup', '/app#/setup'], 'the old config submit repeats the preflight before persisting fixed symbols');
assert.equal(oldPage.writes.length, 0);
oldPage.routes.length = 0;
oldPage.callbacks[0](null, new Error('controlled status read failure'));
assert.deepEqual(oldPage.routes, [], 'a failed Workbench read never guesses that setup is allowed');
assert.equal(oldPage.elements.get('account-setup-form').hidden, true);
assert.equal(oldPage.elements.get('account-config-form').hidden, true);
assert.equal(oldPage.lifecycle.redirectLegacySimulationSetup(configuredFixedCash), false);
console.log('legacy /simulation.html listener and submit guards passed');
