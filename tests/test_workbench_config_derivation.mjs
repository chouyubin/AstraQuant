import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// The legacy /workbench page now routes new cash accounts through the unified
// setup while retaining the existing credit configuration contract.

class Element {
  constructor(tag = 'div') {
    this.tag = tag; this.children = []; this.listeners = {};
    this.disabled = false; this.style = {}; this.textContent = ''; this.value = '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  matches(selector) { return selector === '[data-control]' && !!this.control; }
  querySelector(selector) { return this.children.find((child) => child instanceof Element && child.tag === selector) || null; }
}

const elements = new Map();
const requests = [];
const routes = [];
const responses = [];
const respond = (status, body) => ({ ok: status >= 200 && status < 300, status, json: async () => body });

const context = {
  console,
  window: { __AQN_TOKEN: 'csrf', location: { replace: (url) => routes.push(url) } },
  crypto: { randomUUID: () => 'request-key' },
  document: {
    getElementById: (id) => { if (!elements.has(id)) elements.set(id, new Element()); return elements.get(id); },
    querySelectorAll: () => [],
    createElement: (tag) => new Element(tag),
    createTextNode: (value) => value,
  },
  fetch: async (path, options) => {
    requests.push({ path, body: JSON.parse(options.body) });
    return responses.shift();
  },
  __refreshResult: true,
};
vm.createContext(context);

const source = fs.readFileSync(new URL('../src/aq_next/static/workbench.js', import.meta.url), 'utf8');
const definitions = source.slice(0, source.indexOf('async function refresh('));
assert.ok(definitions.includes('submitAccountConfiguration'), 'the configuration submit must stay in the evaluated definitions');
vm.runInContext(
  `${definitions}\nasync function refresh(){ return globalThis.__refreshResult; }\n` +
  'globalThis.lifecycle={run,submitAccountInitialization,submitAccountConfiguration,readMinimalAccountConfiguration,canConfigureAccount,redirectLegacySimulationSetup};',
  context,
);
const { run, submitAccountInitialization, submitAccountConfiguration, redirectLegacySimulationSetup } = context.lifecycle;

const configuredState = {
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_setup: { status: 'INITIALIZED', can_initialize: false, account: { account_id: 'paper-account@1', account_type: 'PAPER_CREDIT', initial_cash: '100000.00' } },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
  recovery_errors: [],
};
const useState = (value = configuredState) => vm.runInContext(`state=${JSON.stringify(value)}`, context);

const setValue = (id, value) => { context.document.getElementById(id).value = value; };
const readValue = (id) => context.document.getElementById(id).value;
const button = () => Object.assign(context.document.getElementById('save-account-config'), { disabled: false });
const noticeText = () => context.document.getElementById('notice').textContent;
const flush = async () => { for (let index = 0; index < 8; index += 1) await new Promise((resolve) => setImmediate(resolve)); };

setValue('config-mode', 'derived');
setValue('config-symbols', '600000.SH, 000001.SZ');
setValue('config-strategy-version', 'paper-default@1');
setValue('config-model-name', 'aqn-qwen3-4b-pinned-candidate');
setValue('config-model-provider-id', 'llama-cpp');
setValue('config-trading-days', '2026-09-21');
setValue('config-schedule-id', 'PAPER-DEFAULT-SCHEDULE');
setValue('config-schedule-version', '1');
setValue('config-calendar-id', 'PAPER-DEFAULT-CALENDAR');
setValue('config-run-times', '10:00:00');
setValue('config-window-start', '09:30:00');
setValue('config-window-end', '15:00:00');
setValue('config-freeze-time', '15:00:00');
useState();

// Derived mode is the default: derive first, save the derived payload second.
responses.push(respond(200, { status: 'DERIVED', configuration: { policy_digest: 'd'.repeat(64), calendar_digest: 'e'.repeat(64), marker: 'derived' } }));
responses.push(respond(200, { status: 'CONFIGURED' }));
await submitAccountConfiguration(button());
await flush();
assert.deepEqual(requests.map((request) => request.path), [
  '/api/workbench/derive_account_configuration',
  '/api/workbench/configure_account',
], 'the default path derives before it saves');
assert.deepEqual(Object.keys(requests[0].body), ['minimal'], 'the derivation payload is exactly {"minimal": {...}} -- no command_key');
assert.deepEqual(Object.keys(requests[0].body.minimal).sort(), [
  'model_name', 'model_provider_id', 'schedule', 'strategy_version', 'symbols', 'trading_days',
], 'only the keys the backend accepts are forwarded');
assert.deepEqual(requests[0].body.minimal.symbols, ['600000.SH', '000001.SZ']);
assert.deepEqual(requests[0].body.minimal.trading_days, ['2026-09-21']);
assert.equal(requests[1].body.command_key, 'request-key', 'the save keeps a command identity');
assert.equal(requests[1].body.configuration.marker, 'derived', 'the saved configuration is the derived one, not the raw form');
assert.equal(readValue('config-policy-digest'), 'd'.repeat(64), 'the real derived policy digest is shown back');
assert.equal(readValue('config-calendar-digest'), 'e'.repeat(64));

// A derivation failure must surface the backend code and must not save.
requests.length = 0;
responses.length = 0;
setValue('config-symbols', '000001.SZ');
responses.push(respond(422, { error: 'ACCOUNT_NOT_INITIALIZED' }));
useState();
await submitAccountConfiguration(button());
await flush();
assert.deepEqual(requests.map((request) => request.path), ['/api/workbench/derive_account_configuration'], 'a failed derivation never reaches the save path');
assert.match(noticeText(), /ACCOUNT_NOT_INITIALIZED/, 'the real backend error code is shown, not a fabricated success');

// Missing symbols are refused before any request is made.
requests.length = 0;
responses.length = 0;
setValue('config-symbols', '');
await submitAccountConfiguration(button());
await flush();
assert.equal(requests.length, 0, 'an empty symbol list never posts');
assert.match(noticeText(), /请至少填写一个标的/);
setValue('config-symbols', '600000.SH');

// The advanced area can still fall back to the original 16-field submit.
requests.length = 0;
responses.length = 0;
setValue('config-mode', 'manual');
setValue('config-policy-digest', 'a'.repeat(64));
setValue('config-calendar-digest', 'b'.repeat(64));
responses.push(respond(200, { status: 'CONFIGURED' }));
await submitAccountConfiguration(button());
await flush();
assert.deepEqual(requests.map((request) => request.path), ['/api/workbench/configure_account'], 'manual mode keeps the original single-request path');
assert.equal(requests[0].body.configuration.policy_digest, 'a'.repeat(64), 'manual mode submits exactly what the operator typed');
assert.equal(Object.keys(requests[0].body.configuration).length, 16, 'the manual payload keeps its original 16-field shape');
assert.deepEqual(routes, [], 'legacy credit account configuration stays on its existing compatible route');

// New cash first-run paths route through the server-derived all-market setup;
// neither the old initialization button nor fixed-symbol config writes.
requests.length = 0;
responses.length = 0;
routes.length = 0;
const cashUninitialized = {
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};
useState(cashUninitialized);
assert.equal(redirectLegacySimulationSetup(cashUninitialized), true);
assert.deepEqual(routes, ['/app#/setup'], 'new cash initialization opens the unified setup');
assert.equal(requests.length, 0, 'legacy first-run initialization never writes from the old page');
routes.length = 0;
const cashUnconfigured = { ...configuredState, account_setup: { ...configuredState.account_setup,
  account: { ...configuredState.account_setup.account, account_type: 'PAPER_CASH' } } };
useState(cashUnconfigured);
assert.equal(redirectLegacySimulationSetup(cashUnconfigured), true);
assert.deepEqual(routes, ['/app#/setup'], 'unconfigured cash accounts use the same setup route');
assert.equal(requests.length, 0, 'fixed symbols are never derived or saved for new cash configuration');
routes.length = 0;
useState({ ...configuredState, account_setup: { ...configuredState.account_setup,
  account: { ...configuredState.account_setup.account, account_type: 'PAPER_CASH' } },
  account_configuration: { status: 'CONFIGURED', configuration: { symbols: ['600000.SH', '000001.SZ'] } } });
assert.equal(redirectLegacySimulationSetup(context.state), false,
  'configured fixed-pool accounts are not migrated');
assert.deepEqual(routes, []);

// --- the legacy page must no longer ship a placeholder digest -------------
const html = fs.readFileSync(new URL('../src/aq_next/static/workbench.html', import.meta.url), 'utf8');
assert.ok(!html.includes('a'.repeat(64)), 'workbench.html must not hardcode a placeholder policy digest');
assert.ok(!html.includes('b'.repeat(64)), 'workbench.html must not hardcode a placeholder calendar digest');
assert.ok(html.includes('id="config-mode"'), 'workbench.html exposes the derived/manual switch');
assert.match(html, /<select[^>]+id="config-model-provider-id"/, 'workbench.html must use a closed provider list');
assert.ok(!html.includes('<input id="config-model-provider-id"'), 'workbench.html must not expose free-text provider ids');
assert.match(html, /provider_type=openai-compatible/, 'workbench.html must explain the protocol/provider distinction');

console.log('legacy workbench entry routing and credit derivation compatibility passed');
