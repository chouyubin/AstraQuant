import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// The product simulation page now derives the real 16-field account
// configuration from a small selection and only then saves it.  These checks
// observe the requests the page makes and the notices it shows, not source
// text: the page module registers its listeners at import time, so the
// declarations and the account-form wiring are evaluated separately in one
// context, mirroring tests/test_simulation_start_button.mjs.

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);
const simulationHtml = fs.readFileSync(new URL('simulation.html', staticRoot), 'utf8');
const compatibilitySimulationHtml = fs.readFileSync(new URL('ui/simulation.html', staticRoot), 'utf8');
const workbenchHtml = fs.readFileSync(new URL('workbench.html', staticRoot), 'utf8');
const workbenchScript = fs.readFileSync(new URL('workbench.js', staticRoot), 'utf8');
for (const html of [simulationHtml, compatibilitySimulationHtml, workbenchHtml]) {
  assert.doesNotMatch(html, /config-data-choice|config-data-binding-id/, 'simulation pages expose no manual data-source selector or binding field');
}
for (const html of [simulationHtml, compatibilitySimulationHtml]) {
  assert.match(html, /由平台自动选择并校验/, 'simulation pages explain automatic market-source selection');
}
assert.match(simulationHtml, /id="config-local-model-resource-dir"/, 'the local pinned-model path is selectable on the product configuration page');
assert.match(workbenchScript, /data_binding_id:'PAPER-DEFAULT-DATA'/, 'legacy workbench configuration uses the server-owned default source');

// --- 1. the minimal reader itself (pure function, real module) ------------
const stateSource = fs.readFileSync(new URL('js/workbench-state.js', staticRoot), 'utf8')
  .replace(/^export /gm, '');
const stateContext = { console, BigInt, Error, Set, Array, Object, Number, String, Boolean, Map, JSON, Promise };
vm.createContext(stateContext);
vm.runInContext(
  `${stateSource}\nglobalThis.__state = { readMinimalAccountConfigurationForm, readAccountConfigurationForm, readDailyAccountConfigurationForm };`,
  stateContext,
);
const { readMinimalAccountConfigurationForm, readAccountConfigurationForm, readDailyAccountConfigurationForm } = stateContext.__state;

const root = (values) => ({
  querySelector: (selector) => {
    const id = selector.replace(/^#/, '');
    return id in values ? { value: values[id] } : null;
  },
});
const formValues = {
  'config-symbols': '600000.SH, 000001.SZ',
  'config-strategy-version': 'paper-default@1',
  'config-model-name': 'aqn-qwen3-4b-pinned-candidate',
  'config-model-provider-id': 'llama-cpp',
  'config-trading-days': '2026-09-21,2026-09-22',
  'config-schedule-id': '',
  'config-schedule-version': '',
  'config-calendar-id': '',
  'config-run-times': '',
  'config-window-start': '',
  'config-window-end': '',
  'config-freeze-time': '',
};

const minimal = readMinimalAccountConfigurationForm(root(formValues));
assert.deepEqual(Object.keys(minimal).sort(), ['model_name', 'model_provider_id', 'strategy_version', 'symbols', 'trading_days'], 'a blank advanced area sends only the five required keys');
assert.deepEqual([...minimal.symbols], ['600000.SH', '000001.SZ'], 'symbols are split and trimmed');
assert.deepEqual([...minimal.trading_days], ['2026-09-21', '2026-09-22']);
assert.equal(minimal.schedule, undefined, 'blank schedule overrides are omitted, not sent empty');
assert.equal(minimal.simulation_closeout_policy_id, undefined, 'legacy forms never silently select a new order contract');
const allMarketMinimal = readMinimalAccountConfigurationForm(root(formValues), { allMarket: true });
assert.equal(allMarketMinimal.universe_mode, 'ALL_MARKET');
assert.equal(allMarketMinimal.research_mode, 'LAYERED');
assert.equal('symbols' in allMarketMinimal, false, 'the browser does not submit membership');
assert.equal('trading_days' in allMarketMinimal, false, 'the server owns the exchange calendar');
assert.equal(allMarketMinimal.research_interval_minutes, 15);
assert.equal(allMarketMinimal.market_observation_interval_seconds, 60);
assert.equal(allMarketMinimal.clock_binding_id, 'PAPER-DEFAULT-CLOCK',
  'the new-account form submits the backend default when the advanced source is blank');
const withCloudflareClock = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-clock-binding-id': 'PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1',
}), { allMarket: true });
assert.equal(withCloudflareClock.clock_binding_id, 'PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1',
  'the explicit advanced source reaches server-side derivation');
assert.equal(readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-clock-binding-id': 'PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1',
})).clock_binding_id, undefined,
  'legacy non-full-market forms do not acquire a new clock selector contract');
const withDataBinding = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-data-binding-id': 'AKSHARE',
}));
assert.equal(withDataBinding.data_binding_id, 'AKSHARE', 'the selected Paper source reaches backend derivation');
assert.equal(readMinimalAccountConfigurationForm(root(formValues)).data_binding_id, undefined, 'legacy forms keep the backend default');
assert.equal(readAccountConfigurationForm(root(formValues)).data_binding_id, 'PAPER-DEFAULT-DATA',
  'manual compatibility forms also use the platform default without a data-source field');
const selectedLocalModelDirectory = 'D:\\approved-model-assets';
const withLocalModelDirectory = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-local-model-resource-dir': selectedLocalModelDirectory,
}));
assert.equal(withLocalModelDirectory.local_model_resource_dir, selectedLocalModelDirectory,
  'the derived account configuration carries the explicit local model resource directory');
const remoteModelDirectory = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-model-provider-id': 'USER_CONFIGURED_OPENAI_COMPATIBLE',
  'config-local-model-resource-dir': selectedLocalModelDirectory,
}));
assert.equal(remoteModelDirectory.local_model_resource_dir, undefined,
  'remote model configurations do not carry a local resource directory');
const manualLocalModelDirectory = readAccountConfigurationForm(root({
  ...formValues,
  'config-local-model-resource-dir': selectedLocalModelDirectory,
}));
assert.equal(manualLocalModelDirectory.local_model_resource_dir, selectedLocalModelDirectory,
  'manual configuration carries the explicit local model resource directory');
const dailyLocalModel = readDailyAccountConfigurationForm(root({
  'config-model-name': 'aqn-qwen3-4b-pinned-candidate',
  'config-local-model-resource-dir': selectedLocalModelDirectory,
  'config-data-binding-id': 'EFINANCE',
  'config-risk-cash-fraction': '0.20',
  'config-risk-position-lots': '2',
  'config-minimum-listing-calendar-months': '12',
}));
assert.equal(dailyLocalModel.model_name, 'aqn-qwen3-4b-pinned-candidate');
assert.equal(dailyLocalModel.local_model_resource_dir, selectedLocalModelDirectory,
  'daily derivation carries the explicit directory for the fixed local model');
assert.equal(dailyLocalModel.model_provider_id, undefined,
  'daily derivation leaves the model provider identity server-owned');
const dailyRemoteModel = readDailyAccountConfigurationForm(root({
  'config-model-name': 'saved-remote-model',
  'config-local-model-resource-dir': selectedLocalModelDirectory,
}));
assert.equal(dailyRemoteModel.local_model_resource_dir, undefined,
  'a remote daily model cannot carry a local resource directory');
const accountChainSource = fs.readFileSync(
  new URL('js/terminal/account-chain.js', staticRoot), 'utf8',
).replace(/^import \{[\s\S]*?\} from ['"][^'"]+['"];\r?\n/gm, '')
  .replace(/^import [^\n]+\r?\n/gm, '')
  .replace(/^export /gm, '');
const accountChainContext = {
  console, Error, Set, Array, Object, Number, String, Boolean, Map, JSON, Promise,
  isMinimumListingCalendarMonths: (months) => Number.isSafeInteger(months) && months >= 0,
};
vm.createContext(accountChainContext);
vm.runInContext(
  `${accountChainSource}\nglobalThis.__validateDailyReceipt = validateDailyDerivedReceipt;`,
  accountChainContext,
);
const localDailyReceipt = {
  status: 'DERIVED',
  calendar_provenance: {},
  configuration: {
    model_name: 'aqn-qwen3-4b-pinned-candidate',
    model_provider_id: 'llama-cpp',
    local_model_resource_dir: selectedLocalModelDirectory,
    research_team_role_spec_version: 'research-team-roles@2',
    team_role_routes: [],
    daily_bar_source_provider_contract_ids: [],
    daily_execution_bundle: {},
  },
};
dailyLocalModel.model_source = 'PINNED_LOCAL_QWEN';
assert.equal(accountChainContext.__validateDailyReceipt(localDailyReceipt, dailyLocalModel),
  localDailyReceipt, 'preview receipt preserves the fixed local identity and selected path');
assert.throws(() => accountChainContext.__validateDailyReceipt({
  ...localDailyReceipt,
  configuration: { ...localDailyReceipt.configuration, local_model_resource_dir: 'D:\\other-assets' },
}, dailyLocalModel), { code: 'DAILY_DERIVATION_RESULT_INVALID' },
'a preview receipt cannot substitute another local model directory before save');
assert.throws(() => accountChainContext.__validateDailyReceipt({
  ...localDailyReceipt,
  configuration: { ...localDailyReceipt.configuration, model_provider_id: 'USER_CONFIGURED_OPENAI_COMPATIBLE' },
}, dailyLocalModel), { code: 'DAILY_DERIVATION_RESULT_INVALID' },
'a pinned local preview must retain its server-bound llama-cpp identity');
assert.throws(() => accountChainContext.__validateDailyReceipt(localDailyReceipt, {
  ...dailyLocalModel,
  model_source: 'SAVED_QUICK',
}), { code: 'DAILY_DERIVATION_RESULT_INVALID' },
'a saved-quick selection cannot accept a pinned-local receipt');
const withCloseout = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-closeout-policy': 'PAPER_SIMULATED_COMMIT_DEADLINE@1',
}));
assert.equal(withCloseout.simulation_closeout_policy_id, 'PAPER_SIMULATED_COMMIT_DEADLINE@1', 'explicit selection reaches backend derivation');
assert.equal(readMinimalAccountConfigurationForm(root({ ...formValues, 'config-closeout-policy': '' })).simulation_closeout_policy_id, undefined);

const withSchedule = readMinimalAccountConfigurationForm(root({
  ...formValues,
  'config-schedule-id': 'PAPER-DEFAULT-SCHEDULE',
  'config-schedule-version': '3',
  'config-calendar-id': 'PAPER-DEFAULT-CALENDAR',
  'config-run-times': '10:00:00',
  'config-window-start': '09:30:00',
  'config-window-end': '15:00:00',
  'config-freeze-time': '15:00:00',
}));
assert.deepEqual(JSON.parse(JSON.stringify(withSchedule.schedule)), {
  schedule_id: 'PAPER-DEFAULT-SCHEDULE',
  version: 3,
  calendar_id: 'PAPER-DEFAULT-CALENDAR',
  run_times: ['10:00:00'],
  window_start: '09:30:00',
  window_end: '15:00:00',
  freeze_time: '15:00:00',
}, 'only the override keys the backend accepts are forwarded');

// --- 2. the submit wiring ------------------------------------------------
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.listeners = {};
    this.textContent = '';
    this.className = '';
    this.value = '';
    this.disabled = false;
    this.hidden = false;
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute() {}
  removeAttribute() {}
  querySelectorAll() { return []; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
}

const elements = new Map();
const calls = [];
const notices = [];
let deriveImpl = async (payload) => ({
  status: 'DERIVED',
  configuration: {
    policy_digest: 'd'.repeat(64),
    calendar_digest: 'e'.repeat(64),
    derived_for: payload,
  },
});
// This test isolates the legacy form's derivation wiring. A loaded initialized
// cash-account state would intentionally redirect that retired form to the
// unified full-market setup before submitting.
const workbenchState = null;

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
  window: { aqnRefreshWorkbench: async () => true },
  setTimeout,
  setImmediate,
  JSON, Number, String, Boolean, Object, Array, Set, Map, Math, Date, Promise, Error, BigInt,
  // Imported identifiers the wiring resolves at call time.
  getWorkbench: () => workbenchState,
  canConfigureAccount: () => true,
  canInitializeAccount: () => false,
  canAssembleAccount: () => false,
  canControlRuntime: () => false,
  isCreditAccount: () => false,
  isProductionPaper: () => false,
  initialCashCents: () => null,
  visibleLedger: () => null,
  notice: (title, message) => notices.push({ title, message }),
  // The real reader lives in the other vm realm, so the page's own document
  // must be handed to it explicitly.
  readMinimalAccountConfigurationForm: (target) => readMinimalAccountConfigurationForm(target ?? documentStub),
  readAccountConfigurationForm: (target) => readAccountConfigurationForm(target ?? documentStub),
  newCommandKey: () => 'command-key',
  deriveAccountConfiguration: (payload) => {
    calls.push({ op: 'derive', payload });
    return deriveImpl(payload);
  },
  configureAccount: (configuration, commandKey) => {
    calls.push({ op: 'configure', configuration, commandKey });
    return Promise.resolve({ status: 'CONFIGURED' });
  },
};
vm.createContext(context);

const source = fs.readFileSync(new URL('js/pages/simulation.js', staticRoot), 'utf8');
const sliceEnd = source.indexOf("$('account-setup-form').addEventListener(");
assert.ok(sliceEnd > 0, 'the page wiring marker must still exist');
const declarations = source
  .slice(0, sliceEnd)
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '');
vm.runInContext(declarations, context);

const wiringStart = source.indexOf("$('account-setup-form').addEventListener(");
const wiringEnd = source.indexOf("document.querySelectorAll('[data-control]')", wiringStart);
assert.ok(wiringEnd > wiringStart, 'the account form wiring must still be present');
vm.runInContext(source.slice(wiringStart, wiringEnd), context);

const setValue = (id, value) => { context.document.getElementById(id).value = value; };
setValue('config-strategy-choice', 'paper-default@1');
setValue('config-model-choice', 'local-qwen3-4b');
setValue('config-symbols', '600000.SH');
setValue('config-strategy-version', 'paper-default@1');
setValue('config-model-name', 'aqn-qwen3-4b-pinned-candidate');
setValue('config-model-provider-id', 'llama-cpp');
setValue('config-trading-days', '2026-09-21');
setValue('config-run-times', '10:00:00');
setValue('config-window-start', '09:30:00');
setValue('config-window-end', '15:00:00');
setValue('config-freeze-time', '15:00:00');
setValue('config-schedule-id', 'PAPER-DEFAULT-SCHEDULE');
setValue('config-schedule-version', '1');
setValue('config-calendar-id', 'PAPER-DEFAULT-CALENDAR');

const configForm = context.document.getElementById('account-config-form');
const submit = () => configForm.listeners.submit({ preventDefault() {} });
const flush = async () => { for (let index = 0; index < 8; index += 1) await new Promise((resolve) => setImmediate(resolve)); };

// Derived mode is the default: derive first, save the derived payload second.
setValue('config-mode', 'derived');
submit();
await flush();
assert.deepEqual(calls.map((call) => call.op), ['derive', 'configure'], 'the default path derives before it saves');
assert.deepEqual(Object.keys(calls[0].payload).sort(), ['model_name', 'model_provider_id', 'schedule', 'strategy_version', 'symbols', 'trading_days'], 'the derive payload leaves market-source selection to the backend');
assert.equal(calls[0].payload.data_binding_id, undefined, 'no user-selected provider is sent; the server default owns the binding');
assert.equal(calls[1].configuration.derived_for, calls[0].payload, 'the saved configuration is the derived one, not the raw form');
assert.equal(calls[1].commandKey, 'command-key', 'the save reuses the command identity');
assert.equal(elements.get('config-policy-digest').value, 'd'.repeat(64), 'the real derived policy digest is shown back to the operator');
assert.equal(elements.get('config-calendar-digest').value, 'e'.repeat(64));

// A derivation failure must surface the backend code and must not save.
calls.length = 0;
notices.length = 0;
deriveImpl = async () => { throw new Error('ACCOUNT_NOT_INITIALIZED'); };
submit();
await flush();
assert.deepEqual(calls.map((call) => call.op), ['derive'], 'a failed derivation never reaches the save path');
assert.equal(notices.at(-1).title, '操作失败');
assert.match(notices.at(-1).message, /ACCOUNT_NOT_INITIALIZED/, 'the real backend error code is shown, not a fabricated success');

// Missing symbols are refused before any request is made.
calls.length = 0;
notices.length = 0;
deriveImpl = async (payload) => ({ status: 'DERIVED', configuration: { derived_for: payload } });
setValue('config-symbols', '');
submit();
await flush();
assert.equal(calls.length, 0, 'an empty symbol list never posts');
assert.equal(notices.at(-1).title, '缺少标的');
setValue('config-symbols', '600000.SH');

// A blank trading-day field means "read the exchange calendar for me": the key
// is omitted from the payload so the backend sources it, and the page must not
// invent weekdays.  This assertion used to require the page to project local
// dates, which made the sourced path unreachable and could bind a holiday.
setValue('config-trading-days', '');
submit();
await flush();
assert.deepEqual(calls.map((call) => call.op), ['derive', 'configure'], 'a blank trading-day field is still submitted');
assert.ok(!('trading_days' in calls[0].payload), 'a blank field omits trading_days so the backend sources the calendar');
assert.equal(elements.get('config-trading-days').value, '', 'the page does not invent trading days');
calls.length = 0;
setValue('config-trading-days', '2026-09-21');

// The advanced area can still fall back to the original 16-field submit.
calls.length = 0;
deriveImpl = async (payload) => ({ status: 'DERIVED', configuration: { derived_for: payload } });
setValue('config-mode', 'manual');
setValue('config-policy-digest', 'a'.repeat(64));
setValue('config-calendar-digest', 'b'.repeat(64));
submit();
await flush();
assert.deepEqual(calls.map((call) => call.op), ['configure'], 'manual mode keeps the original single-request path');
assert.equal(calls[0].configuration.policy_digest, 'a'.repeat(64), 'manual mode submits exactly what the operator typed');
assert.equal(calls[0].configuration.symbols.length, 1);

// --- 3. no placeholder digest ships in the served pages ------------------
for (const page of ['simulation.html', 'ui/simulation.html']) {
  const html = fs.readFileSync(new URL(page, staticRoot), 'utf8');
  assert.ok(!html.includes('a'.repeat(64)), `${page} must not hardcode a placeholder policy digest`);
  assert.ok(!html.includes('b'.repeat(64)), `${page} must not hardcode a placeholder calendar digest`);
  assert.match(html, /<select[^>]+id="config-model-provider-id"/, `${page} must use a closed provider list`);
  assert.ok(!html.includes('<input id="config-model-provider-id"'), `${page} must not expose free-text provider ids`);
  assert.match(html, /provider_type=openai-compatible/, `${page} must explain the protocol/provider distinction`);
  for (const provider of ['USER_CONFIGURED_OPENAI_COMPATIBLE', 'llama-cpp', 'kekeshop_remote_test']) {
    assert.ok(html.includes(`value="${provider}"`), `${page} must offer executable provider ${provider}`);
  }
}

console.log('simulation configuration derivation behaves correctly');
