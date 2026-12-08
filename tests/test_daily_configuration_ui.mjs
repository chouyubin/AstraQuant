import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

// Focused coverage for the daily (CONFIG/7) first-account form: the human
// choice packet, the new derivation route, the draft/preview/confirm chain and
// the two compatibility boundaries (saved CONFIG/6 keeps its original flow, a
// missing source/model is refused before any request).  No endpoint is ever
// invoked: every transport here is a stub inside a vm context.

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

function dailyReceipt(minimal = {}) {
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
        run_times: ['16:00:00'],
        window_start: '00:00:00',
        window_end: '23:59:59',
        freeze_time: '23:59:59',
      },
      symbols: ['600000.SH'],
      model_grant_id: 'paper-model-grant-controlled',
      model_grant_version: 1,
      model_account_id: 'controlled-account',
      model_name: minimal.model_name ?? 'saved-model',
      model_provider_id: 'openai-compatible',
      data_binding_id: minimal.data_binding_id ?? 'EFINANCE',
      clock_binding_id: 'PAPER-DEFAULT-CLOCK',
      universe_mode: 'ALL_MARKET',
      research_mode: 'LAYERED',
      max_cash_fraction: minimal.max_cash_fraction ?? '0.20',
      max_position_lots: minimal.max_position_lots ?? 2,
      minimum_listing_calendar_months: minimal.minimum_listing_calendar_months ?? 12,
      research_team_role_spec_version: 'research-team-roles@2',
      team_role_routes: [{role: 'research', primary: {model: 'saved-model'}}],
      daily_bar_source_provider_contract_ids: ['efinance-daily@1'],
      daily_execution_bundle: {
        schema: 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1',
        policy_manifest: {implementation: 'paper-default-policy/10'},
      },
    },
    calendar_provenance: {
      trading_days: 'SOURCE_VERIFIED',
      source: 'controlled-calendar',
      source_grade: 'SOURCE_VERIFIED',
      coverage_start: '2026-01-01',
      coverage_end: '2026-12-31',
      content_version: 'controlled-1',
      first_day: '2026-11-06',
      day_count: 20,
    },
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
      {provider_id: 'TUSHARE', display_name: 'TuShare Pro', connection_mode: 'http', auth_mode: 'token', configuration_error: null},
      {provider_id: 'IFIND', display_name: '同花顺 iFinD', connection_mode: 'http', auth_mode: 'access_token', configuration_error: null},
    ],
    readiness: {model: false, data: false, clock: false, fill: false, policy: false},
    resource_gaps: ['MODEL_SERVICE_AND_BUDGET'],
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
// No daily or CONFIG6 attribute: the legacy single-request configure path.
const legacyTrigger = () => ({
  getAttribute: () => null,
  dataset: {},
});

function dailyStage(rendered, stage) {
  const start = rendered.indexOf(`data-daily-stage="${stage}"`);
  assert.notEqual(start, -1, `expected the daily ${stage} stage`);
  const end = rendered.indexOf('</section>', start);
  return rendered.slice(start, end === -1 ? rendered.length : end);
}

function newSetupContext({dailyResult, configureResult} = {}) {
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
    saveModelSettings: async (config, commandKey) => {
      calls.push({op: 'model-settings', config, commandKey});
      return {status: 'SAVED'};
    },
    deriveAccountConfiguration: async (minimal) => {
      calls.push({op: 'legacy-derive', minimal: JSON.parse(JSON.stringify(minimal))});
      return {
        status: 'DERIVED',
        configuration: {schema: CONFIG6_SCHEMA, model_name: minimal.model_name, marker: 'legacy-derived'},
      };
    },
    configureAccount: async (configuration, commandKey) => {
      calls.push({op: 'configure', configuration, commandKey});
      if (typeof configureResult === 'function') return configureResult(configuration, commandKey);
      return {status: 'CONFIGURED'};
    },
    requestDailyDerivation: async (...args) => {
      calls.push({
        op: 'daily-derive',
        argc: args.length,
        minimal: JSON.parse(JSON.stringify(args[0])),
      });
      return typeof dailyResult === 'function' ? dailyResult(args[0]) : (dailyResult ?? dailyReceipt(args[0]));
    },
    deriveConfig6AccountConfiguration: async (choices, commandKey) => {
      calls.push({op: 'config6-derive', choices, commandKey});
      return {};
    },
    configureConfig6Account: async (derivationRef, commandKey) => {
      calls.push({op: 'config6-configure', derivationRef, commandKey});
      return {};
    },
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

test('daily save transport failure stays visible and retries the exact command and preview', async () => {
  let fail = true;
  const harness = newSetupContext({configureResult: () => {
    if (fail) throw new Error('CONTROLLED transport interruption');
    return {status: 'CONFIGURED'};
  }});
  const root = formRoot();
  await harness.actions.configure(root, dailyTrigger('derive'));
  await harness.actions.configure(root, dailyTrigger('confirm'));
  const first = harness.op('configure')[0];
  let rendered = harness.context.renderSetup(harness.state());
  assert.match(dailyStage(rendered, 'preview'), /配置保存未完成/);
  assert.match(rendered, /服务器未确认保存结果；请使用同一预览重试/);
  assert.equal(harness.op('mutate').length, 0);
  await harness.actions.configure(root, dailyTrigger('confirm'));
  const retry = harness.op('configure')[1];
  assert.equal(retry.commandKey, first.commandKey);
  assert.deepEqual(retry.configuration, first.configuration);
  assert.equal(harness.op('daily-derive').length, 1);
  fail = false;
  await harness.actions.configure(root, dailyTrigger('confirm'));
  assert.equal(harness.op('configure')[2].commandKey, first.commandKey);
  assert.equal(harness.op('mutate').length, 1);
});

test('an evicted daily server preview clears confirmation and visibly asks for rederivation', async () => {
  const harness = newSetupContext({configureResult: () => {
    const error = new Error('CONTROLLED missing server-issued preview');
    error.body = {error_code: 'ACCOUNT_CONFIGURATION_NOT_ISSUED'};
    throw error;
  }});
  const root = formRoot();
  await harness.actions.configure(root, dailyTrigger('derive'));
  await harness.actions.configure(root, dailyTrigger('confirm'));
  const rendered = harness.context.renderSetup(harness.state());
  assert.match(dailyStage(rendered, 'choices'), /服务器预览已失效；请重新生成预览后再确认/);
  assert.doesNotMatch(rendered, /data-daily-action="confirm"/);
  assert.equal(harness.op('configure').length, 1);
  assert.equal(harness.op('mutate').length, 0);
});

test('daily form reader serialises only explicit human choices', () => {
  const context = vm.createContext({console});
  vm.runInContext(stateSource, context);

  const minimal = context.readDailyAccountConfigurationForm(formRoot());
  assert.deepEqual(JSON.parse(JSON.stringify(minimal)), {
    model_name: 'saved-model',
    universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED',
    data_binding_id: 'EFINANCE',
    max_cash_fraction: '0.20',
    max_position_lots: 2,
    minimum_listing_calendar_months: 12,
  });
  for (const forbidden of [
    'research_interval_minutes', 'market_observation_interval_seconds',
    'reference_interval_seconds', 'closeout_choice', 'simulation_closeout_policy_id',
    'clock_binding_id', 'model_grant_id', 'model_grant_version', 'model_account_id',
    'model_provider_id', 'strategy_version', 'policy_id', 'policy_digest',
    'calendar_id', 'calendar_digest', 'schedule_id', 'symbols', 'trading_days',
    'execution_bundle', 'phase_execution_binding', 'minute_bar_source_provider_contract_ids',
    'daily_execution_bundle', 'daily_bar_source_provider_contract_ids', 'team_role_routes',
    'command_key',
  ]) {
    assert.ok(!(forbidden in minimal), `${forbidden} must never enter the daily packet`);
  }
  assert.equal('schedule' in minimal, false,
    'a form without schedule inputs emits no schedule override at all');

  const withSchedule = context.readDailyAccountConfigurationForm(formRoot({
    'config-run-times': '16:00:00',
    'config-calendar-id': 'IGNORED-CALENDAR',
    'config-schedule-id': 'IGNORED-SCHEDULE',
    'config-schedule-version': '9',
  }));
  assert.deepEqual(JSON.parse(JSON.stringify(withSchedule.schedule)), {run_times: ['16:00:00']},
    'only the explicitly filled supported override is forwarded');
  assert.equal('calendar_id' in withSchedule.schedule, false, 'calendar ids are not human choices');
  assert.equal('schedule_id' in withSchedule.schedule, false);
  assert.equal('version' in withSchedule.schedule, false);
});

test('daily derivation posts exactly {"minimal"} and leaves the original routes untouched', async () => {
  const calls = [];
  const binds = [];
  const context = {
    window: {__AQN_TOKEN: 'controlled-csrf-token'},
    bindCommandKey: (key) => { binds.push(key); return key; },
    completeCommandKey: (key) => binds.push(key),
    fetch: async (url, options) => {
      calls.push({url, headers: options.headers, body: JSON.parse(options.body)});
      return {ok: true, status: 200, json: async () => ({status: 'DERIVED'})};
    },
  };
  vm.createContext(context);
  vm.runInContext(listingAgeSource, context);
  vm.runInContext(apiSource, context);

  const minimal = {model_name: 'saved-model', data_binding_id: 'AKSHARE', universe_mode: 'ALL_MARKET', research_mode: 'LAYERED'};
  await context.deriveDailyAccountConfiguration(minimal);
  assert.equal(calls[0].url, '/api/workbench/derive_daily_account_configuration');
  assert.deepEqual(Object.keys(calls[0].body), ['minimal'], 'the body is exactly {"minimal": {...}}');
  assert.equal(calls[0].body.command_key, undefined, 'a read-only derivation creates no command identity');
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body.minimal)), minimal);
  assert.equal(calls[0].headers['X-AQN-CSRF'], 'controlled-csrf-token');

  await context.deriveAccountConfiguration({legacy: true});
  assert.equal(calls[1].url, '/api/workbench/derive_account_configuration',
    'the saved CONFIG/6 derivation route is unchanged');
  assert.deepEqual(Object.keys(calls[1].body), ['minimal']);

  const config6Choices = {
    model_name: 'saved-model', max_cash_fraction: '0.20', max_position_lots: 2,
    minimum_listing_calendar_months: 12, research_interval_minutes: 15,
    market_observation_interval_seconds: 60, closeout_choice: 'AFTER_WINDOW_PLUS_2_MINUTES',
  };
  await context.deriveConfig6AccountConfiguration(config6Choices, 'config6-derive-key');
  assert.equal(calls[2].url, '/api/workbench/derive_config6_account_configuration',
    'the CONFIG/6 envelopes keep their original routes and command keys');
  assert.equal(calls[2].body.command_key, 'config6-derive-key');
  assert.equal(calls[3], undefined);
  assert.deepEqual(binds, [], 'no derivation helper binds a persistent command key');
});

test('unconfigured setup renders the daily form with an explicit source and model', () => {
  const harness = newSetupContext();
  const rendered = harness.context.renderSetup(harness.state());

  assert.match(rendered, /data-act="configure"/);
  const stage = dailyStage(rendered, 'choices');
  assert.match(stage, /data-daily-action="derive"[^>]*>生成配置预览/);
  assert.match(stage, /id="config-data-binding-id"/);
  assert.match(stage, /<option value="EFINANCE"/);
  assert.match(stage, /<option value="AKSHARE"/);
  assert.doesNotMatch(stage, /<option value="TUSHARE"|<option value="IFIND"/,
    'only the free daily bindings are offered');
  assert.match(stage, /请选择已保存的日线来源（尚未配置）/,
    'the source starts unconfigured instead of auto-selecting one');
  assert.match(stage, /id="config-model-name"[^>]*readonly/);
  assert.match(stage, /placeholder="请先在模型服务设置中保存默认模型"/);
  assert.match(stage, /16:00/, 'the new-config default run time is described');
  assert.match(stage, /下一交易日开盘价/, 'the daily approximation is described');
  assert.match(stage, /生成预览不会保存账户配置/);
  assert.doesNotMatch(stage, /config-closeout-choice|config-research-interval|config-observation-interval|config-clock-binding-id/);
  assert.doesNotMatch(stage, /READY|已配置|保存成功/, 'a click never claims success or readiness');
  assert.equal(rendered.includes('data-config6-action'), false,
    'the unconfigured first form no longer offers the CONFIG/6 actions');
});

test('daily choices derive once, wait for review, then save through configure_account', async () => {
  const harness = newSetupContext();
  const rootNode = formRoot();

  const preview = await harness.actions.configure(rootNode, dailyTrigger('derive'));
  assert.ok(preview, 'a valid derivation produces a review step');
  const derives = harness.op('daily-derive');
  assert.equal(derives.length, 1, 'one derivation request per explicit action');
  assert.equal(derives[0].argc, 1, 'only the minimal packet is passed to the transport');
  assert.deepEqual(derives[0].minimal, {
    model_name: 'saved-model',
    universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED',
    data_binding_id: 'EFINANCE',
    max_cash_fraction: '0.20',
    max_position_lots: 2,
    minimum_listing_calendar_months: 12,
  });
  assert.equal(harness.op('configure').length, 0, 'derivation never saves automatically');
  assert.equal(harness.op('mutate').length, 0, 'derivation is not wrapped as a write');

  const rendered = harness.context.renderSetup(harness.state());
  const stage = dailyStage(rendered, 'preview');
  assert.match(stage, /data-daily-action="confirm"[^>]*>确认并保存/);
  assert.match(stage, /data-daily-action="edit"/);
  assert.match(stage, /预览尚未保存/);
  assert.match(stage, /EFINANCE · 东方财富行情/, 'the receipt shows the derived source');
  assert.match(stage, /saved-model/);
  assert.match(stage, /0\.20 × 初始资金/);
  assert.match(stage, /2 手/);
  assert.match(stage, /12 个自然月/);
  assert.match(stage, /16:00:00/, 'the derived run schedule is shown');
  assert.match(stage, /已核验的交易日历来源/, 'the provenance grade is shown with its user-facing label');
  assert.match(stage, /2026-01-01 至 2026-12-31/);
  assert.match(stage, /保存不会启动宿主/);
  assert.doesNotMatch(stage, /READY|已配置/, 'no READY or success claim from a click');

  await harness.actions.configure(rootNode, dailyTrigger('confirm'));
  const saves = harness.op('configure');
  assert.equal(saves.length, 1, 'exactly one user-confirmed save');
  assert.equal(saves[0].commandKey, 'daily-configure-1', 'the save keeps the intent-stable command key');
  assert.deepEqual(JSON.parse(JSON.stringify(saves[0].configuration)), preview.receipt.configuration,
    'the derived configuration is submitted unchanged');
  assert.equal(saves[0].configuration.daily_execution_bundle.schema, 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1');
  assert.equal('phase_execution_binding' in saves[0].configuration, false, 'never a CONFIG/6 body');
});

test('a non-daily derivation receipt is rejected instead of being written', async () => {
  const harness = newSetupContext({
    dailyResult: (minimal) => {
      const receipt = dailyReceipt(minimal);
      // The CONFIG/6 shape: minute-mode identities, no daily bundle.
      delete receipt.configuration.daily_execution_bundle;
      delete receipt.configuration.daily_bar_source_provider_contract_ids;
      receipt.configuration.phase_execution_binding = {schema: 'AQN-PAPER-PHASE-BINDING/1'};
      return receipt;
    },
  });

  await harness.actions.configure(formRoot(), dailyTrigger('derive'));
  assert.equal(harness.op('daily-derive').length, 1);
  assert.equal(harness.op('configure').length, 0, 'the save path is never reached');
  const rendered = harness.context.renderSetup(harness.state());
  assert.equal(rendered.includes('data-daily-stage="preview"'), false, 'no review step for a bad receipt');
  assert.match(dailyStage(rendered, 'choices'), /DAILY_DERIVATION_RESULT_SCHEMA_MISMATCH/);

  const minimal = {model_name: 'saved-model'};
  const context = harness.context;
  const valid = dailyReceipt(minimal);
  assert.equal(context.validateDailyDerivedReceipt(valid, minimal), valid);
  assert.throws(() => context.validateDailyDerivedReceipt({...valid, status: 'CONFIGURED'}, minimal),
    {code: 'DAILY_DERIVATION_RESULT_INVALID'});
  assert.throws(() => context.validateDailyDerivedReceipt({...valid, calendar_provenance: null}, minimal),
    {code: 'DAILY_DERIVATION_RESULT_INVALID'});
  const cadenceShape = dailyReceipt(minimal);
  cadenceShape.configuration.research_interval_minutes = 15;
  assert.throws(() => context.validateDailyDerivedReceipt(cadenceShape, minimal),
    {code: 'DAILY_DERIVATION_RESULT_SCHEMA_MISMATCH'});
  const modelMismatch = dailyReceipt(minimal);
  modelMismatch.configuration.model_name = 'another-model';
  assert.throws(() => context.validateDailyDerivedReceipt(modelMismatch, minimal),
    {code: 'DAILY_DERIVATION_RESULT_INVALID'});
  await assert.rejects(
    context.saveDailyAccountConfiguration(cadenceShape, 'daily-configure-1', minimal),
    {code: 'DAILY_DERIVATION_RESULT_SCHEMA_MISMATCH'},
    'the save re-checks the receipt immediately before configure_account',
  );
});

test('invalid choices keep the typed draft and never post', async () => {
  const harness = newSetupContext();

  await harness.actions.configure(formRoot({'config-data-binding-id': ''}), dailyTrigger('derive'));
  assert.equal(harness.op('daily-derive').length, 0, 'an unconfigured source never posts');
  assert.equal(harness.op('configure').length, 0);
  let stage = dailyStage(harness.context.renderSetup(harness.state()), 'choices');
  assert.match(stage, /请先在数据来源设置中配置并选择免费日线来源（EFINANCE \/ AKSHARE）/);
  assert.equal(harness.context.renderSetup(harness.state()).includes('data-daily-stage="preview"'), false);

  await harness.actions.configure(
    formRoot({'config-data-binding-id': '', 'config-risk-cash-fraction': '0.35'}),
    dailyTrigger('derive'),
  );
  assert.equal(harness.op('daily-derive').length, 0);
  stage = dailyStage(harness.context.renderSetup(harness.state()), 'choices');
  assert.match(stage, /value="0\.35"/, 'the typed draft survives the refused submit');
  assert.match(stage, /<option value="" selected>/, 'the blank source stays blank');
  assert.doesNotMatch(stage, /<option value="EFINANCE" selected>/, 'no source is auto-selected after a refusal');

  await harness.actions.configure(
    formRoot({'config-risk-cash-fraction': '0.35'}),
    dailyTrigger('derive'),
  );
  const derives = harness.op('daily-derive');
  assert.equal(derives.length, 1, 'the corrected form derives exactly once');
  assert.equal(derives[0].minimal.max_cash_fraction, '0.35');
  assert.equal(derives[0].minimal.data_binding_id, 'EFINANCE');
});

test('a missing saved model is refused truthfully and never auto-selected', async () => {
  const harness = newSetupContext();
  harness.state().model_settings = {
    provider_type: 'openai-compatible', base_url: 'http://local.invalid', enabled: false,
  };

  await harness.actions.configure(formRoot({'config-model-name': ''}), dailyTrigger('derive'));
  assert.equal(harness.op('daily-derive').length, 0, 'no model means no derivation request');
  const rendered = harness.context.renderSetup(harness.state());
  const stage = dailyStage(rendered, 'choices');
  assert.match(stage, /请先在模型服务设置保存默认模型/);
  assert.match(stage, /placeholder="请先在模型服务设置中保存默认模型"/);
  assert.doesNotMatch(rendered, /MiMo|mimo/, 'the development model is never injected');
});

test('an explicitly saved CONFIG/7 re-enters the daily derivation flow', async () => {
  const harness = newSetupContext();
  harness.state().account_configuration = {
    status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
    reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
    configuration: {
      schema: DAILY_SCHEMA,
      data_binding_id: 'AKSHARE',
      model_name: 'saved-model',
      max_cash_fraction: '0.35',
      max_position_lots: 3,
      minimum_listing_calendar_months: 6,
    },
  };

  const rendered = harness.context.renderSetup(harness.state());
  const stage = dailyStage(rendered, 'choices');
  assert.match(stage, /配置摘要需要核验/, 'the stale server status is still reported');
  assert.match(stage, /<option value="AKSHARE" selected>/, 'the saved /7 context seeds the form');
  assert.match(stage, /value="0\.35"/);
  assert.match(stage, /value="3"/);
  assert.match(stage, /value="6"/);
  assert.match(stage, /data-daily-action="derive"/);

  await harness.actions.configure(formRoot(), dailyTrigger('derive'));
  assert.equal(harness.op('daily-derive').length, 1, 'saved /7 derives through the daily route');
  assert.equal(harness.op('legacy-derive').length, 0);
});

test('an explicitly saved CONFIG/6 keeps the original derivation flow', async () => {
  const harness = newSetupContext();
  harness.state().account_configuration = {
    status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
    reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
    configuration: {
      schema: CONFIG6_SCHEMA,
      data_binding_id: 'PAPER-DEFAULT-DATA',
      model_name: 'saved-model',
      max_cash_fraction: '0.20',
      max_position_lots: 2,
    },
  };

  const rendered = harness.context.renderSetup(harness.state());
  assert.equal(rendered.includes('data-daily-stage'), false, 'saved /6 never shows the daily form');
  assert.doesNotMatch(rendered, /data-daily-action/);
  assert.match(rendered, /data-act="configure"[^>]*>保存设置/, 'the original save button stays');

  await harness.actions.configure(formRoot(), legacyTrigger());
  assert.equal(harness.op('daily-derive').length, 0, 'saved /6 never uses the daily route');
  assert.equal(harness.op('config6-derive').length, 0);
  assert.equal(harness.op('model-settings').length, 1, 'the original flow still saves model settings first');
  assert.equal(harness.op('legacy-derive').length, 1, 'the original derive_account_configuration runs');
  const saves = harness.op('configure');
  assert.equal(saves.length, 1);
  assert.equal(saves[0].configuration.schema, CONFIG6_SCHEMA, 'the saved CONFIG/6 body is written unchanged');
  assert.equal(saves[0].commandKey, 'current-configure');
});
