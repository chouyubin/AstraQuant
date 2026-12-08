import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

// Focused render contracts for the daily calendar facts.  The harness reuses
// the actual setup view and its existing in-memory transport style; it does
// not duplicate the view's rendering logic or invoke a backend.

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const read = (relative) => fs.readFileSync(path.join(root, relative), 'utf8');
const stripExports = (source) => source.replace(/^export\s+/gm, '');
const stateSource = stripExports(read('src/aq_next/static/js/workbench-state.js'));
const formatSource = stripExports(read('src/aq_next/static/js/terminal/format.js'));
const listingAgeSource = stripExports(read('src/aq_next/static/js/terminal/listing-age-control.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const accountChainSource = stripExports(read('src/aq_next/static/js/terminal/account-chain.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const setupSource = stripExports(read('src/aq_next/static/js/views/setup.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const apiSource = stripExports(read('src/aq_next/static/js/api.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));

const DAILY_SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/7';
const CONFIG6_SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/6';

function dailyReceipt({schedule = {}, calendar_provenance: provenancePatch = {}} = {}) {
  const provenance = provenancePatch === null ? null : {
    trading_days: 'USER_DECLARED',
    source: 'controlled-calendar',
    source_grade: 'USER_DECLARED',
    coverage_start: '2026-01-01',
    coverage_end: '2026-12-31',
    content_version: 'controlled-1',
    first_day: '2026-11-06',
    day_count: 3,
    ...provenancePatch,
  };
  return {
    status: 'DERIVED',
    configuration: {
      strategy_version: 'paper-default@1',
      policy_id: 'PAPER-DEFAULT-DAILY-POLICY@1',
      policy_digest: 'p'.repeat(64),
      calendar_id: 'PAPER-DEFAULT-CALENDAR',
      calendar_digest: 'c'.repeat(64),
      schedule_id: 'PAPER-DAILY-RESEARCH@1',
      schedule_version: 1,
      schedule: {
        run_times: ['09:30:00', '15:00:00'],
        window_start: '00:00:00',
        window_end: '23:59:59',
        freeze_time: '23:59:59',
        trading_days: ['2026-11-06', '2026-11-09', '2026-11-10'],
        ...schedule,
      },
      symbols: ['600000.SH'],
      model_grant_id: 'paper-model-grant-controlled',
      model_grant_version: 1,
      model_account_id: 'controlled-account',
      model_name: 'saved-model',
      model_provider_id: 'openai-compatible',
      data_binding_id: 'EFINANCE',
      clock_binding_id: 'PAPER-DEFAULT-CLOCK',
      universe_mode: 'ALL_MARKET',
      research_mode: 'LAYERED',
      max_cash_fraction: '0.20',
      max_position_lots: 2,
      minimum_listing_calendar_months: 12,
      research_team_role_spec_version: 'research-team-roles@2',
      team_role_routes: [{role: 'research', primary: {model: 'saved-model'}}],
      daily_bar_source_provider_contract_ids: ['efinance-daily@1'],
      daily_execution_bundle: {
        schema: 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1',
        policy_manifest: {implementation: 'paper-default-policy/10'},
      },
    },
    calendar_provenance: provenance,
  };
}

function accountState() {
  return {
    stage: 'ACCOUNT_SETUP_NOT_READY',
    user_paper_uat: 'NOT_READY',
    broker_enabled: false,
    live_enabled: false,
    account_setup: {
      status: 'INITIALIZED',
      account: {account_id: 'controlled-account', account_type: 'PAPER_CASH', initial_cash: '100000.00'},
    },
    account_configuration: {status: 'UNCONFIGURED', configuration: null},
    account_assembly: {status: 'NOT_ASSEMBLED', assembly: null},
    model_settings: {
      provider_type: 'openai-compatible', quick_model: 'saved-model',
      base_url: 'http://local.invalid', enabled: false,
    },
    data_sources: [
      {provider_id: 'EFINANCE', display_name: '东方财富行情', connection_mode: 'http', auth_mode: 'none', configuration_error: null},
      {provider_id: 'AKSHARE', display_name: 'AKShare', connection_mode: 'sdk', auth_mode: 'none', configuration_error: null},
    ],
    readiness: {model: false, data: false, clock: false, fill: false, policy: false},
    resource_gaps: [],
    snapshots: [], results: [], recovery_errors: [],
    application: null, runtime: null, scheduler: null, validation: null,
  };
}

function formRoot(values = {}) {
  const fields = new Map(Object.entries({
    'config-model-name': 'saved-model',
    'config-data-binding-id': 'EFINANCE',
    'config-risk-cash-fraction': '0.20',
    'config-risk-position-lots': '2',
    'config-minimum-listing-calendar-months': '12',
    ...values,
  }).map(([id, value]) => [id, {value: String(value)}]));
  return {querySelector: (selector) => fields.get(selector.replace(/^#/, '')) || null, fields};
}

const dailyTrigger = (action) => ({
  getAttribute: (name) => (name === 'data-daily-action' ? action : null),
});

function dailyStage(rendered, stage) {
  const start = rendered.indexOf(`data-daily-stage="${stage}"`);
  assert.notEqual(start, -1, `expected the daily ${stage} stage`);
  const end = rendered.indexOf('</section>', start);
  return rendered.slice(start, end === -1 ? rendered.length : end);
}

function newSetupContext({dailyResult} = {}) {
  let state = accountState();
  const calls = [];
  const memoryKeys = new Map();
  let keySequence = 0;
  const context = {
    console,
    getState: () => state,
    mutate: async (action, description) => {
      calls.push({op: 'mutate', description});
      return action();
    },
    refresh: async () => {
      calls.push({op: 'refresh'});
      return state;
    },
    currentCommandKey: (intent) => `current-${intent}`,
    currentInMemoryCommandKey: (intent) => {
      if (!memoryKeys.has(intent)) memoryKeys.set(intent, `${intent}-${++keySequence}`);
      return memoryKeys.get(intent);
    },
    completeInMemoryCommandKey: (intent, expectedKey = null) => {
      if (expectedKey === null || memoryKeys.get(intent) === expectedKey) memoryKeys.delete(intent);
    },
    initializeAccount: async () => ({}),
    assembleAccount: async () => ({}),
    reassembleAccount: async () => ({}),
    saveModelSettings: async () => ({status: 'SAVED'}),
    deriveAccountConfiguration: async () => ({}),
    configureAccount: async () => ({status: 'CONFIGURED'}),
    requestDailyDerivation: async (...args) => {
      calls.push({op: 'daily-derive', argc: args.length});
      return typeof dailyResult === 'function' ? dailyResult(args[0]) : (dailyResult ?? dailyReceipt());
    },
    deriveConfig6AccountConfiguration: async () => ({}),
    configureConfig6Account: async () => ({}),
  };
  vm.createContext(context);
  vm.runInContext(stateSource, context);
  vm.runInContext(formatSource, context);
  vm.runInContext(listingAgeSource, context);
  vm.runInContext(accountChainSource, context);
  vm.runInContext(setupSource, context);
  const actions = vm.runInContext('setupActions', context);
  return {
    context,
    actions,
    calls,
    state: () => state,
    op: (name) => calls.filter((call) => call.op === name),
  };
}

test('daily preview keeps published coverage, executable range and exact run times distinct', async () => {
  const harness = newSetupContext({
    dailyResult: () => dailyReceipt({
      schedule: {run_times: ['09:30:00', '15:00:00']},
      calendar_provenance: {source_grade: 'USER_DECLARED'},
    }),
  });

  await harness.actions.configure(formRoot(), dailyTrigger('derive'));
  const stage = dailyStage(harness.context.renderSetup(harness.state()), 'preview');

  assert.match(stage, /<dt>来源日历覆盖<\/dt><dd>2026-01-01 至 2026-12-31<\/dd>/);
  assert.match(stage, /<dt>本次执行日历<\/dt><dd>2026-11-06 至 2026-11-10 · 3 天<\/dd>/);
  assert.match(stage, /<dt>运行时刻<\/dt><dd>09:30:00、15:00:00<\/dd>/);
  assert.match(stage, /用户声明的交易日历/);
  assert.match(stage, /不会自动延长已保存的执行日历/);
  assert.doesNotMatch(stage, /每日一次/);
  assert.doesNotMatch(stage, /16:00:00/);
});

test('saved CONFIG/7 summary shows the actual saved range and day count', () => {
  const harness = newSetupContext();
  const receipt = dailyReceipt();
  const configuration = {...receipt.configuration, schema: DAILY_SCHEMA};
  harness.state().account_configuration = {
    status: 'CONFIGURED',
    configuration,
  };
  harness.state().trading_calendar = {
    ...receipt.calendar_provenance, status: 'CACHED', calendar_id: configuration.calendar_id,
  };

  const rendered = harness.context.renderSetup(harness.state());
  assert.match(rendered, /<dt>来源日历覆盖（缓存）<\/dt><dd>2026-01-01 至 2026-12-31<\/dd>/);
  assert.match(rendered, /<dt>已保存执行日历<\/dt><dd>2026-11-06 至 2026-11-10 · 3 天<\/dd>/);
  assert.match(rendered, /<dt>每日研究时刻<\/dt><dd>09:30:00、15:00:00<\/dd>/);
  assert.doesNotMatch(rendered, /每日一次/);
});

test('missing or malformed calendar data stays unknown in preview and saved summary', async () => {
  for (const schedule of [
    {trading_days: []},
    {trading_days: ['2026-11-06', '2026-11-06']},
    {trading_days: ['2026-11-09', '2026-11-06']},
    {trading_days: ['2026-11-06', 'not-a-date']},
  ]) {
    const previewHarness = newSetupContext({dailyResult: () => dailyReceipt({schedule})});
    await previewHarness.actions.configure(formRoot(), dailyTrigger('derive'));
    const stage = dailyStage(previewHarness.context.renderSetup(previewHarness.state()), 'preview');
    assert.match(stage, /<dt>本次执行日历<\/dt><dd>未知<\/dd>/);
    assert.doesNotMatch(stage, /<dt>本次执行日历<\/dt><dd>2026-/);
  }

  const savedHarness = newSetupContext();
  const receipt = dailyReceipt({schedule: {trading_days: ['2026-11-06', '2026-11-09']}});
  const configuration = {...receipt.configuration, schema: DAILY_SCHEMA};
  delete configuration.daily_execution_bundle;
  savedHarness.state().account_configuration = {
    status: 'CONFIGURED',
    configuration,
    calendar_provenance: receipt.calendar_provenance,
  };
  const saved = savedHarness.context.renderSetup(savedHarness.state());
  assert.match(saved, /<dt>已保存执行日历<\/dt><dd>未知<\/dd>/);
  assert.doesNotMatch(saved, /<dt>已保存执行日历<\/dt><dd>2026-/);
});

test('the old CONFIG/6 minute summary does not gain daily calendar claims', () => {
  const harness = newSetupContext();
  harness.state().account_configuration = {
    status: 'CONFIGURED',
    configuration: {
      schema: CONFIG6_SCHEMA,
      schedule: {
        run_times: ['10:00:00'],
        trading_days: ['2026-11-06', '2026-11-09'],
      },
    },
  };

  const rendered = harness.context.renderSetup(harness.state());
  assert.match(rendered, /<dt>每日研究时刻<\/dt><dd>10:00:00<\/dd>/);
  assert.match(rendered, /<dt>计划截止<\/dt><dd>2026-11-09<\/dd>/);
  assert.match(rendered, /<dt>全部交易日<\/dt><dd>2026-11-06、2026-11-09<\/dd>/);
  assert.doesNotMatch(rendered, /已发布来源覆盖|已保存执行日历|本次执行日历|每日一次/);
});

test('saved daily coverage requires the actual matching backend cache and exact daily schema', () => {
  const harness = newSetupContext();
  const receipt = dailyReceipt();
  const configuration = {...receipt.configuration, schema: DAILY_SCHEMA};
  harness.state().account_configuration = {
    status: 'CONFIGURED', configuration, calendar_provenance: receipt.calendar_provenance,
  };
  const render = () => harness.context.renderSetup(harness.state());
  // This property is not in the real inspect_account_configuration response.
  assert.match(render(), /来源日历覆盖（缓存）<\/dt><dd>未知/);
  harness.state().trading_calendar = {
    ...receipt.calendar_provenance, status: 'CACHED', calendar_id: 'different-calendar',
  };
  assert.match(render(), /来源日历覆盖（缓存）<\/dt><dd>未知/);
  harness.state().trading_calendar.calendar_id = configuration.calendar_id;
  harness.state().trading_calendar.coverage_end = '2026-02-30';
  assert.match(render(), /来源日历覆盖（缓存）<\/dt><dd>未知/);
  configuration.execution_bundle = {schema: 'minute-bundle'};
  assert.match(render(), /已保存执行日历<\/dt><dd>未知/);
  configuration.schema = CONFIG6_SCHEMA;
  assert.doesNotMatch(render(), /来源日历覆盖|已保存执行日历|本次执行日历/);
});
