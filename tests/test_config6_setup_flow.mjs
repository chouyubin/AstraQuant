import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const read = (relative) => fs.readFileSync(path.join(root, relative), 'utf8');
const stripExports = (source) => source.replace(/^export\s+/gm, '');
const stateSource = stripExports(read('src/aq_next/static/js/workbench-state.js'));
const formatSource = stripExports(read('src/aq_next/static/js/terminal/format.js'));
const accountChainSource = stripExports(read('src/aq_next/static/js/terminal/account-chain.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const setupSource = stripExports(read('src/aq_next/static/js/views/setup.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const apiSource = stripExports(read('src/aq_next/static/js/api.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));
const commandSource = stripExports(read('src/aq_next/static/js/terminal/command.js'));
const listingAgeSource = stripExports(read('src/aq_next/static/js/terminal/listing-age-control.js')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, ''));

const choices = {
  model_name: 'saved-model',
  max_cash_fraction: '0.20',
  max_position_lots: 2,
  minimum_listing_calendar_months: 12,
  research_interval_minutes: 15,
  market_observation_interval_seconds: 60,
  closeout_choice: 'AFTER_WINDOW_PLUS_2_MINUTES',
};

const previewSummary = {
  universe_label: '沪深 A 股 · 分层研究',
  strategy_label: '服务器选择的默认策略',
  model_name: 'saved-model',
  max_cash_fraction: '0.20',
  max_position_lots: 2,
  minimum_listing_calendar_months: 12,
  research_interval_minutes: 15,
  market_observation_interval_seconds: 60,
  closeout_choice: 'AFTER_WINDOW_PLUS_2_MINUTES',
  trusted_clock_display_name: 'Microsoft（默认）',
  calendar: {source_grade: 'SOURCE_VERIFIED', coverage_start: '2026-01-01', coverage_end: '2026-12-31'},
  market_universe: {display_label: '沪深 A 股交易目录', eligible_symbol_count: 4231},
};

function previewDto(commandKey = 'derive-key') {
  return {
    schema: 'AQN-PAPER-CONFIG6-DERIVATION-RESULT/2',
    status: 'PREVIEW_AVAILABLE',
    command_key: commandKey,
    derivation_ref: 'A'.repeat(43),
    expires_in_seconds: 300,
    summary: {...previewSummary},
  };
}

// A controlled daily (CONFIG/7) receipt: same DERIVED shape and required
// fields the account-chain validator enforces, with obviously synthetic
// digests, mirroring the approved daily fixture rather than inventing any
// product identity.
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
      schedule: {run_times: ['16:00:00'], window_start: '00:00:00', window_end: '23:59:59', freeze_time: '23:59:59'},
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
      daily_execution_bundle: {schema: 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1', policy_manifest: {implementation: 'paper-default-policy/10'}},
    },
    calendar_provenance: {
      trading_days: 'SOURCE_VERIFIED', source: 'controlled-calendar', source_grade: 'SOURCE_VERIFIED',
      coverage_start: '2026-01-01', coverage_end: '2026-12-31', content_version: 'controlled-1',
      first_day: '2026-11-06', day_count: 20,
    },
  };
}

const dailyTrigger = (action) => ({
  getAttribute: (name) => (name === 'data-daily-action' ? action : null),
});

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
    model_settings: {provider_type: 'openai-compatible', quick_model: 'saved-model', base_url: 'http://local.invalid', enabled: false},
    data_sources: [
      {provider_id: 'EFINANCE', display_name: '东方财富行情', connection_mode: 'http', auth_mode: 'none', configuration_error: null},
      {provider_id: 'AKSHARE', display_name: 'AKShare', connection_mode: 'sdk', auth_mode: 'none', configuration_error: null},
      {provider_id: 'TUSHARE', display_name: 'TuShare Pro', connection_mode: 'http', auth_mode: 'token', configuration_error: null},
      {provider_id: 'IFIND', display_name: '同花顺 iFinD', connection_mode: 'http', auth_mode: 'access_token', configuration_error: null},
    ],
    readiness: {model: false, data: false, clock: false, fill: false, policy: false},
    resource_gaps: ['MODEL_CAPABILITY_NOT_READY'],
    snapshots: [], results: [], recovery_errors: [], application: null, runtime: null,
    scheduler: null, validation: null,
  };
}

function formRoot(values = {}) {
  const fields = new Map(Object.entries({
    'config-model-name': 'saved-model',
    'config-data-binding-id': 'EFINANCE',
    'config-risk-cash-fraction': '0.20',
    'config-risk-position-lots': '2',
    'config-minimum-listing-calendar-months': '12',
    'config-research-interval': '15',
    'config-observation-interval': '60',
    'config-closeout-choice': 'AFTER_WINDOW_PLUS_2_MINUTES',
    ...values,
  }).map(([id, value]) => [id, {value: String(value)}]));
  return {querySelector: (selector) => fields.get(selector.replace(/^#/, '')) || null, fields};
}

function newSetupContext({deriveResult = previewDto(), configureResult = null, dailyResult = null} = {}) {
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
    refresh: async () => { calls.push({op: 'refresh'}); return state; },
    currentCommandKey: () => 'legacy-key',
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
    deriveAccountConfiguration: async () => ({}),
    configureAccount: async (configuration, commandKey) => {
      calls.push({op: 'configure', configuration, commandKey});
      return {status: 'CONFIGURED'};
    },
    requestDailyDerivation: async (minimal) => {
      calls.push({op: 'daily-derive', minimal: JSON.parse(JSON.stringify(minimal))});
      return typeof dailyResult === 'function' ? dailyResult(minimal) : (dailyResult ?? dailyReceipt(minimal));
    },
    saveModelSettings: async () => ({}),
    configureViaDerivation: async () => ({}),
    deriveConfig6AccountConfiguration: async (submittedChoices, commandKey) => {
      calls.push({op: 'derive', choices: JSON.parse(JSON.stringify(submittedChoices)), commandKey});
      return typeof deriveResult === 'function'
        ? deriveResult(submittedChoices, commandKey)
        : {...deriveResult, command_key: commandKey};
    },
    configureConfig6Account: async (derivationRef, commandKey) => {
      calls.push({op: 'configure', derivationRef, commandKey});
      if (typeof configureResult === 'function') return configureResult(derivationRef, commandKey);
      return configureResult ? {...configureResult, command_key: commandKey} : {
        schema: 'AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1',
        status: 'CONFIGURED', command_key: commandKey,
        account_configuration_status: 'CONFIGURED',
        account_configuration_schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
      };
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
    setState: (next) => { state = next; },
    trigger: (action) => ({getAttribute: (name) => name === 'data-config6-action' ? action : null}),
  };
}

test('CONFIG6 transport sends only the versioned derive and reference-only configure envelopes', async () => {
  const calls = [];
  const commandLifecycle = [];
  const context = {
    window: {__AQN_TOKEN: 'controlled-csrf-token'},
    bindCommandKey: (key) => { commandLifecycle.push(['bind', key]); return key; },
    completeCommandKey: (key) => commandLifecycle.push(['complete', key]),
    fetch: async (url, options) => {
      calls.push({url, options, body: JSON.parse(options.body)});
      return {ok: true, json: async () => ({status: 'ACCEPTED'})};
    },
  };
  vm.createContext(context);
  vm.runInContext(listingAgeSource, context);
  vm.runInContext(apiSource, context);

  await context.deriveConfig6AccountConfiguration(choices, 'derive-key');
  await context.configureConfig6Account('A'.repeat(43), 'configure-key');
  await context.deriveAccountConfiguration({legacy: true});

  assert.equal(calls[0].url, '/api/workbench/derive_config6_account_configuration');
  assert.deepEqual(Object.keys(calls[0].body).sort(), ['choices', 'command_key', 'schema']);
  assert.equal(calls[0].body.schema, 'AQN-PAPER-CONFIG6-DERIVATION-REQUEST/2');
  assert.equal(calls[0].body.command_key, 'derive-key');
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0].body.choices)), choices);
  assert.equal(calls[1].url, '/api/workbench/configure_account');
  assert.deepEqual(Object.keys(calls[1].body).sort(), ['command_key', 'derivation_ref', 'schema']);
  assert.equal(calls[1].body.schema, 'AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1');
  assert.equal(calls[1].body.command_key, 'configure-key');
  assert.equal(calls[1].body.derivation_ref, 'A'.repeat(43));
  assert.equal(calls[2].url, '/api/workbench/derive_account_configuration',
    'the pre-CONFIG6 derivation helper remains on its legacy route');
  assert.deepEqual(calls[2].body, {minimal: {legacy: true}});
  assert.equal(calls.every(({options}) => options.headers['X-AQN-CSRF'] === 'controlled-csrf-token'), true);
  assert.deepEqual(commandLifecycle, [], 'CONFIG6 keys bypass the persistent legacy command-key lifecycle');
});

test('memory-only command keys do not consult or write browser storage', () => {
  let serial = 0;
  const storageCalls = [];
  const context = {
    crypto: {randomUUID: () => `controlled-${++serial}`},
    sessionStorage: {
      getItem: (...args) => { storageCalls.push(['get', ...args]); return null; },
      setItem: (...args) => storageCalls.push(['set', ...args]),
      removeItem: (...args) => storageCalls.push(['remove', ...args]),
    },
  };
  vm.createContext(context);
  vm.runInContext(commandSource, context);

  const first = context.currentInMemoryCommandKey('config6-derive');
  assert.equal(context.currentInMemoryCommandKey('config6-derive'), first);
  context.completeInMemoryCommandKey('config6-derive', 'wrong-key');
  assert.equal(context.currentInMemoryCommandKey('config6-derive'), first);
  context.completeInMemoryCommandKey('config6-derive', first);
  const next = context.currentInMemoryCommandKey('config6-derive');
  assert.notEqual(next, first);
  assert.deepEqual(storageCalls, []);
});

test('first-account Setup renders a read-only server preview and requires an explicit second action', async () => {
  // A new/unconfigured account derives through the approved daily (CONFIG/7)
  // first form, so the render expectations below follow that form and its
  // preview.  The explicit CONFIG/6 reader, transport and confirmation
  // behaviour stay covered here (reader) and in the other cases of this file.
  let derivedReceipt;
  const harness = newSetupContext({dailyResult: (minimal) => {
    derivedReceipt = dailyReceipt(minimal);
    return derivedReceipt;
  }});
  const rootNode = formRoot();
  assert.deepEqual(JSON.parse(JSON.stringify(harness.context.readConfig6ChoicesFromForm(rootNode))), choices,
    'the form reader returns only the seven public choices');
  const before = harness.context.renderSetup(harness.state());

  assert.match(before, /data-daily-stage="choices"/,
    'an unconfigured account renders the approved daily first form');
  assert.equal(before.includes('data-config6-action'), false,
    'the superseded CONFIG/6 first-form actions are no longer offered');
  assert.match(before, /data-daily-action="derive"[^>]*>生成配置预览/);
  assert.match(before, /已保存的研究模型/);
  assert.doesNotMatch(before, /quick model/);
  assert.match(before, /readonly/);
  assert.match(before, /id="config-data-binding-id"/);
  assert.match(before, /请选择已保存的日线来源（尚未配置）/,
    'the free daily source starts unconfigured instead of being auto-selected');
  assert.match(before, /每个交易日 16:00 研究一次/);
  assert.match(before, /href="\/settings.html#model-config-title"/);
  assert.match(before, /href="\/settings.html#data-source-title"/);
  const nextSteps = before.match(/<ol class="field-hint">([\s\S]*?)<\/ol>/)?.[1] || '';
  assert.equal((nextSteps.match(/<li>/g) || []).length, 3);
  assert.match(nextSteps, /核对已保存的研究模型和日线来源/);
  assert.match(nextSteps, /生成配置预览.*确认并保存/);
  assert.match(nextSteps, /准备账户.*返回交易页.*就绪后再点击「一键启动模拟盘」/);
  assert.match(before, /<details class="card setup-diagnostics">/,
    'diagnostics stays a native details element without open');
  assert.doesNotMatch(before.split('<details class="card setup-diagnostics">')[0], /MODEL：|DATA：|TEST：/,
    'internal usage does not crowd the default setup surface');
  assert.match(before, /MODEL：未知.*DATA：未知.*TEST：未知/,
    'unknown usage facts are retained inside diagnostics');
  assert.match(before, /用量显示不会授予调用或 Paper 资格/);
  assert.match(before, /来源资格与模型资格由服务端核验/);
  assert.match(before, /交易日 D 收盘后用完整 D 日线研究/);
  assert.match(before, /最早按下一交易日（D\+1）开盘价保守模拟/);
  assert.match(before, /取得完整 D\+1 日线后才确认成交结果/);
  assert.match(before, /持仓、预留、T\+1、风控与持久化仍由原后台处理/);
  assert.doesNotMatch(before, /config-closeout-choice|config-research-interval|config-observation-interval/,
    'the daily packet never carries the minute-mode cadence or closeout knobs');
  assert.doesNotMatch(before, /config-clock-binding-id|clock_binding_id|trusted_clock_display_name/);

  await harness.actions.configure(rootNode, dailyTrigger('derive'));
  assert.deepEqual(
    harness.calls.filter((call) => ['daily-derive', 'configure', 'mutate'].includes(call.op)).map((call) => call.op),
    ['daily-derive'],
    'derivation never confirms or saves automatically');
  const preview = harness.context.renderSetup(harness.state());
  assert.match(preview, /data-daily-stage="preview"/);
  assert.match(preview, /配置预览/);
  for (const value of [
    '沪深北 A 股四板 · 分层研究 · 每日一次', 'EFINANCE · 东方财富行情', 'saved-model',
    '0.20 × 初始资金', '2 手', '16:00:00', '已核验的交易日历来源', '2026-01-01 至 2026-12-31',
  ]) assert.ok(preview.includes(value), `preview contains effective value: ${value}`);
  assert.match(preview, /data-daily-action="confirm"[^>]*>确认并保存/);
  assert.match(preview, /data-daily-action="edit"/);
  assert.match(preview, /交易日 D 收盘后用完整 D 日线研究/);
  assert.match(preview, /最早按下一交易日（D\+1）开盘价保守模拟/);
  assert.match(preview, /取得完整 D\+1 日线后才确认成交结果/);
  assert.match(preview, /持仓、预留、T\+1、风控与持久化仍由原后台处理/);
  assert.match(preview, /保存不会启动宿主，也不会发出真实委托/);
  assert.doesNotMatch(preview, /A{43}/, 'the bearer reference is held in memory and never rendered');
  assert.doesNotMatch(preview, /clock_binding_id|config-clock-binding-id|clock_id/);
  assert.doesNotMatch(preview, /可信时间来源[^<]*(?:READY|就绪)/);
  assert.match(preview, /data-act="assemble" disabled>准备账户/);

  await harness.actions.configure(rootNode, dailyTrigger('confirm'));
  const operations = harness.calls.filter((call) => ['daily-derive', 'configure'].includes(call.op));
  assert.deepEqual(operations.map((call) => call.op), ['daily-derive', 'configure'],
    'the explicit second action is the only write');
  assert.equal(operations[1].commandKey, 'daily-configure-1',
    'the save keeps the intent-stable in-memory command key');
  assert.deepEqual(JSON.parse(JSON.stringify(operations[1].configuration)), derivedReceipt.configuration,
    'the derived configuration is submitted unchanged');

  harness.state().account_configuration = {status: 'CONFIGURED', configuration: {symbols: ['600000.SH']}};
  const configured = harness.context.renderSetup(harness.state());
  assert.match(configured, /data-act="assemble" >准备账户/,
    'the existing server-driven assembly gate opens only after CONFIGURED is read back');
  assert.doesNotMatch(configured.split('<details class="card setup-diagnostics">')[0], /MODEL：|DATA：|TEST：/);
});

test('Setup keeps actual operation failures and known usage blockers outside collapsed diagnostics', async () => {
  const harness = newSetupContext({dailyResult: () => {
    const error = new Error('controlled preview failure');
    error.body = {error: 'ACCOUNT_CONFIG_DAILY_SOURCE_INVALID'};
    throw error;
  }});
  await harness.actions.configure(formRoot(), dailyTrigger('derive'));
  const failure = harness.context.renderSetup(harness.state()).split('<details class="card setup-diagnostics">')[0];
  assert.match(failure, /日线配置预览未完成/);
  assert.match(failure, /ACCOUNT_CONFIG_DAILY_SOURCE_INVALID/);
  assert.equal(harness.calls.filter((call) => call.op === 'configure').length, 0);

  const saveHarness = newSetupContext();
  await saveHarness.actions.configure(formRoot(), dailyTrigger('derive'));
  saveHarness.context.configureAccount = async () => {
    const error = new Error('controlled confirmation failure');
    error.body = {error: 'ACCOUNT_CONFIGURATION_NOT_ISSUED'};
    throw error;
  };
  await saveHarness.actions.configure(formRoot(), dailyTrigger('confirm'));
  const saveFailure = saveHarness.context.renderSetup(saveHarness.state()).split('<details class="card setup-diagnostics">')[0];
  assert.match(saveFailure, /配置保存未完成/);
  assert.match(saveFailure, /服务器预览已失效/);
  assert.match(saveFailure, /data-act="assemble" disabled>准备账户/);

  for (const [field, budget, expected] of [
    ['model_budget', {status: 'EXHAUSTED'}, '模型服务：额度已用尽'],
    ['data_budget', {status: 'REVOKED'}, '数据服务：授权已撤销'],
    ['test_call_budget', {status: 'OWNER_REQUIRED', limit_origin: 'TEST_CALL'}, '受控测试：使用授权缺失'],
    ['model_budget', {status: 'TRACKING', active: false}, '模型服务：授权已撤销'],
  ]) {
    const blocked = newSetupContext();
    blocked.state()[field] = budget;
    const html = blocked.context.renderSetup(blocked.state());
    const visible = html.split('<details class="card setup-diagnostics">')[0];
    assert.ok(visible.includes(expected), `${expected} remains visible while diagnostics is closed`);
    assert.match(visible, /调用条件未满足/);
    assert.match(html, /用量显示不会授予调用或 Paper 资格/);
    assert.equal(blocked.calls.length, 0, 'rendering never requests permission, data, models or writes');
  }
});

test('Setup exposes stable usage-read failures outside collapsed diagnostics', () => {
  const rawException = '<img src=x onerror="pm_ux1r_raw()">&\'"';
  for (const [field, failureField, code, label] of [
    ['model_budget', 'error', 'MODEL_BUDGET_READ_FAILED', '模型服务'],
    ['data_budget', 'reason', 'DATA_BUDGET_READ_FAILED', '数据服务'],
    ['data_budget', 'reason', 'DATA_BUDGET_STATUS_INVALID', '数据服务'],
  ]) {
    const harness = newSetupContext();
    const original = harness.context.renderSetup(harness.state());
    harness.state()[field] = {
      status: 'UNKNOWN', [failureField]: code, execution_authority: false,
      raw_exception: {message: rawException, stack: rawException},
    };
    const before = JSON.stringify(harness.state());
    const html = harness.context.renderSetup(harness.state());
    const visible = html.split('<details class="card setup-diagnostics">')[0];
    assert.ok(visible.includes(`${label}：用量读取失败（诊断码：${code}）`),
      `${code} must remain visible while diagnostics is closed`);
    assert.match(visible, /调用条件未满足/);
    assert.doesNotMatch(html, /pm_ux1r_raw|<img|&lt;img|\[object Object\]/,
      'only the stable code is displayed, never raw exception text or objects');
    assert.deepEqual(html.match(/<button\b[^>]*>[\s\S]*?<\/button>/g),
      original.match(/<button\b[^>]*>[\s\S]*?<\/button>/g),
      'the diagnostic does not change button eligibility or actions');
    assert.equal(JSON.stringify(harness.state()), before, 'the DTO is not rewritten');
    assert.equal(harness.calls.length, 0, 'rendering performs no requests or writes');
  }
});

test('Setup keeps ordinary unknown usage unknown and rejects escaped or arbitrary error text', () => {
  const raw = '<img src=x onerror="pm_ux1r_raw()">&\'"';
  const errorObject = {message: raw, toString() { throw new Error('raw error must not be converted'); }};
  for (const patch of [
    {},
    {model_budget: null},
    {model_budget: {status: 'UNAVAILABLE', reason: 'MODEL_BUDGET_OWNER_NOT_BOUND', execution_authority: false}},
    {data_budget: {status: 'UNAVAILABLE', reason: 'DATA_BUDGET_OWNER_NOT_BOUND', execution_authority: false}},
    {test_call_budget: {status: 'UNAVAILABLE', limit_origin: 'TEST_CALL', reason: 'VALIDATION_SESSION_NOT_BOUND', execution_authority: false}},
    {model_budget: {status: 'UNKNOWN', error: raw}},
    {model_budget: {status: 'UNKNOWN', error: `MODEL_BUDGET_READ_FAILED${raw}`}},
    {model_budget: {status: 'UNKNOWN', error: errorObject}},
    {model_budget: {status: 'UNKNOWN', reason: 'MODEL_BUDGET_READ_FAILED'}},
    {model_budget: {status: 'UNKNOWN', error: 'DATA_BUDGET_READ_FAILED'}},
    {data_budget: {status: 'UNKNOWN', reason: 'DATA_BUDGET_READ_FAILED&lt;img onerror=pm_ux1r_raw&gt;'}},
    {data_budget: {status: 'UNKNOWN', reason: errorObject}},
    {data_budget: {status: 'UNKNOWN', error: 'DATA_BUDGET_READ_FAILED'}},
    {test_call_budget: {status: 'UNKNOWN', limit_origin: 'TEST_CALL', error: 'TEST_BUDGET_READ_FAILED'}},
    {test_call_budget: {status: 'UNKNOWN', limit_origin: 'TEST_CALL', error: 'MODEL_BUDGET_READ_FAILED'}},
  ]) {
    const harness = newSetupContext();
    Object.assign(harness.state(), {
      model_budget: {status: 'UNKNOWN'}, data_budget: {status: 'UNKNOWN'},
      test_call_budget: {status: 'UNKNOWN', limit_origin: 'TEST_CALL'},
    }, patch);
    const html = harness.context.renderSetup(harness.state());
    const [visible, diagnostics] = html.split('<details class="card setup-diagnostics">');
    assert.doesNotMatch(visible, /调用条件未满足|用量读取失败|诊断码/);
    assert.match(diagnostics, /MODEL：.*未知.*DATA：.*未知.*TEST：.*未知/);
    assert.doesNotMatch(html, /pm_ux1r_raw|<img|&lt;img|\[object Object\]|(?:MODEL|DATA|TEST)_BUDGET_READ_FAILED/);
    assert.equal(harness.calls.length, 0);
  }
});

test('an explicitly saved CONFIG/6 account keeps the original first-form controls', () => {
  const harness = newSetupContext();
  harness.state().account_configuration = {
    status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
    reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
    configuration: {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
      data_binding_id: 'PAPER-DEFAULT-DATA',
      model_name: 'saved-model',
      max_cash_fraction: '0.20',
      max_position_lots: 2,
    },
  };

  const rendered = harness.context.renderSetup(harness.state());
  assert.equal(rendered.includes('data-daily-stage'), false,
    'an explicitly saved CONFIG/6 account never shows the daily form');
  assert.equal(rendered.includes('data-daily-action'), false);
  assert.match(rendered, /data-act="configure"[^>]*>保存设置/, 'the original save button stays');
  assert.match(rendered, /id="config-closeout-policy"/,
    'the original closeout selector stays on the explicitly saved CONFIG/6 flow');
  assert.match(rendered, /窗口结束后 2 分钟按有限证据收尾/);
  assert.match(rendered, /data-act="assemble" disabled>准备账户/);
});
test('editing choices drops the preview; NOT_READY retries keep the same candidate but use a fresh command key', async () => {
  const notReady = {
    schema: 'AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1',
    status: 'NOT_READY', command_key: 'pending-key',
    blockers: [{owner: 'MODEL_GRANT', code: 'PAPER_MODEL_GRANT_NOT_READY'}],
  };
  const harness = newSetupContext({
    deriveResult: (submittedChoices, commandKey) => ({
      ...previewDto(commandKey),
      summary: {...previewSummary, ...submittedChoices},
    }),
    configureResult: notReady,
  });
  const rootNode = formRoot();

  await harness.actions.configure(rootNode, harness.trigger('derive'));
  const firstPreview = harness.context.renderSetup(harness.state());
  assert.equal(vm.runInContext('Boolean(config6Preview)', harness.context), true,
    'the explicit CONFIG/6 preview is held in memory for the second action');
  assert.match(firstPreview, /data-daily-stage="choices"/,
    'the approved daily first form stays the rendered surface of an unconfigured account');
  assert.equal(firstPreview.includes('data-config6-stage'), false,
    'the superseded CONFIG/6 preview card is not rendered');
  assert.doesNotMatch(firstPreview, /A{43}/, 'the bearer reference is held in memory and never rendered');

  await harness.actions.configure(rootNode, harness.trigger('edit'));
  const edited = harness.context.renderSetup(harness.state());
  assert.equal(vm.runInContext('Boolean(config6Preview)', harness.context), false,
    'editing choices drops the preview');
  const editMessage = vm.runInContext('config6Message', harness.context);
  assert.equal(editMessage.title, '预览已清除');
  assert.match(editMessage.text, /调整设置后请重新生成预览，再单独确认保存。/);
  assert.match(edited, /data-daily-stage="choices"/);
  assert.doesNotMatch(edited, /A{43}/);

  rootNode.fields.get('config-risk-cash-fraction').value = '0.30';
  await harness.actions.configure(rootNode, harness.trigger('derive'));
  const deriveCalls = harness.calls.filter((call) => call.op === 'derive');
  assert.equal(deriveCalls[1].choices.max_cash_fraction, '0.30');
  assert.notEqual(deriveCalls[1].commandKey, deriveCalls[0].commandKey,
    'changed choices use a new in-memory command identity');

  await harness.actions.configure(rootNode, harness.trigger('confirm'));
  const current = harness.context.renderSetup(harness.state());
  const notReadyMessage = vm.runInContext('config6Message', harness.context);
  assert.equal(notReadyMessage.title, '配置尚未保存');
  assert.match(notReadyMessage.text, /账户配置未保存。可在预览有效期内重新确认；系统会按同一候选重试。/);
  assert.equal(notReadyMessage.blockers[0].code, 'PAPER_MODEL_GRANT_NOT_READY',
    'the server blockers stay visible for the operator');
  assert.equal(vm.runInContext('Boolean(config6Preview)', harness.context), true,
    'an uncommitted NOT_READY preview stays available for retry');
  assert.match(current, /data-daily-stage="choices"/);
  const firstConfigure = harness.calls.filter((call) => call.op === 'configure').at(-1);
  await harness.actions.configure(rootNode, harness.trigger('confirm'));
  const configureCalls = harness.calls.filter((call) => call.op === 'configure');
  assert.notEqual(configureCalls.at(-1).commandKey, firstConfigure.commandKey,
    'an uncommitted NOT_READY result retries the same preview with a new operation key');
  assert.equal(configureCalls.at(-1).derivationRef, firstConfigure.derivationRef,
    'the retry keeps the same candidate');
  assert.equal(firstConfigure.derivationRef, 'A'.repeat(43),
    'the candidate is the exact server derivation reference');
});
test('malformed, mismatched, or empty-catalog preview DTOs fail closed', () => {
  const context = {deriveConfig6AccountConfiguration: async () => ({}), configureConfig6Account: async () => ({})};
  vm.createContext(context);
  vm.runInContext(listingAgeSource, context);
  vm.runInContext(accountChainSource, context);
  const valid = previewDto();
  assert.equal(context.validateConfig6DerivationResult(valid, 'derive-key', choices).status, 'PREVIEW_AVAILABLE');

  const badResults = [
    {...valid, extra: 'configuration'},
    {...valid, derivation_ref: 'short'},
    {...valid, expires_in_seconds: 301},
    {...valid, command_key: 'different-operation'},
    {...valid, summary: {...valid.summary, internal_digest: 'not-public'}},
    {...valid, summary: {...valid.summary, model_name: 'different-model'}},
    {...valid, summary: {...valid.summary, market_universe: {...valid.summary.market_universe, eligible_symbol_count: 0}}},
  ];
  for (const result of badResults) {
    assert.throws(() => context.validateConfig6DerivationResult(result, 'derive-key', choices),
      {code: 'CONFIG6_DERIVATION_RESULT_INVALID'});
  }

  const notReady = {
    schema: 'AQN-PAPER-CONFIG6-DERIVATION-RESULT/2', status: 'NOT_READY',
    command_key: 'derive-key', blockers: [{owner: 'CALENDAR', code: 'CALENDAR_NOT_READY'}],
  };
  assert.equal(context.validateConfig6DerivationResult(notReady, 'derive-key', choices).status, 'NOT_READY');
  assert.throws(() => context.validateConfig6DerivationResult({...notReady, preview: valid}, 'derive-key', choices),
    {code: 'CONFIG6_DERIVATION_RESULT_INVALID'});

  const configured = {
    schema: 'AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1', status: 'CONFIGURED',
    command_key: 'configure-key', account_configuration_status: 'CONFIGURED',
    account_configuration_schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
  };
  assert.equal(context.validateConfig6ConfigureResult(configured, 'configure-key').status, 'CONFIGURED');
  assert.throws(() => context.validateConfig6ConfigureResult({...configured, configuration: {}}, 'configure-key'),
    {code: 'CONFIG6_CONFIGURE_RESULT_INVALID'});
});

test('expired previews are cleared with a clear re-derive instruction', async () => {
  const harness = newSetupContext({configureResult: {
    schema: 'AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1', status: 'REJECTED',
    command_key: 'configure-key', code: 'ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED',
  }});
  const rootNode = formRoot();
  await harness.actions.configure(rootNode, harness.trigger('derive'));
  await harness.actions.configure(rootNode, harness.trigger('confirm'));
  const rendered = harness.context.renderSetup(harness.state());
  const message = vm.runInContext('config6Message', harness.context);
  assert.match(message.text, /预览已过期；请重新生成预览/,
    'the expired reference keeps the clear re-derive instruction');
  assert.equal(vm.runInContext('Boolean(config6Preview)', harness.context), false,
    'the expired preview is cleared instead of staying confirmable');
  assert.match(rendered, /data-daily-stage="choices"/,
    'the cleared preview returns to the approved first form');
  assert.equal(rendered.includes('data-config6-stage'), false,
    'the superseded CONFIG/6 preview card is not rendered');
  assert.doesNotMatch(rendered, /A{43}/);
});
test('listing months round-trip in preview and committed status, rejecting changed or invalid echoes', async () => {
  const harness = newSetupContext();
  for (const months of [1, 120]) {
    await harness.actions.configure(formRoot({'config-minimum-listing-calendar-months': months}), dailyTrigger('derive'));
    const rendered = harness.context.renderSetup(harness.state());
    assert.match(rendered, /data-daily-stage="preview"/);
    assert.ok(rendered.includes(`${months} 个自然月`), `the preview shows ${months} natural months`);
    await harness.actions.configure(formRoot(), dailyTrigger('edit'));
    assert.match(harness.context.renderSetup(harness.state()), /data-daily-stage="choices"/);
  }
  for (const months of ['', 0, 1.5, 121]) {
    const count = harness.calls.filter((call) => call.op === 'daily-derive').length;
    await harness.actions.configure(formRoot({'config-minimum-listing-calendar-months': months}), dailyTrigger('derive'));
    assert.equal(harness.calls.filter((call) => call.op === 'daily-derive').length, count,
      'invalid listing months never reach the derivation route');
    assert.match(harness.context.renderSetup(harness.state()), /1 至 120 个自然月的整数/);
  }
  harness.state().account_configuration = {status: 'CONFIGURED', configuration: {minimum_listing_calendar_months: 24}};
  assert.match(harness.context.renderSetup(harness.state()), /24 个自然月（后端配置）/);
  for (const months of [undefined, 0, 1.5, 24, 121]) {
    const dto = previewDto(); dto.summary.minimum_listing_calendar_months = months;
    assert.throws(() => harness.context.validateConfig6DerivationResult(dto, 'derive-key', choices),
      {code: 'CONFIG6_DERIVATION_RESULT_INVALID'},
      'the explicit CONFIG/6 preview echo keeps rejecting changed or invalid listing months');
  }
});
test('changing account drops unsubmitted choices and delayed previews', async () => {
  let resolve;
  const harness = newSetupContext({deriveResult: (_choices, commandKey) => new Promise(done => {
    resolve = () => done(previewDto(commandKey));
  })});
  const pending = harness.actions.configure(formRoot(), harness.trigger('derive'));
  harness.state().account_setup.account = {...harness.state().account_setup.account, account_id: 'account-two'};
  harness.context.renderSetup(harness.state());
  resolve(); await pending;
  assert.doesNotMatch(harness.context.renderSetup(harness.state()), /data-config6-stage="preview"/);
  await harness.actions.configure(formRoot({'config-minimum-listing-calendar-months': 121}), harness.trigger('derive'));
  harness.state().account_setup.account = {...harness.state().account_setup.account, account_id: 'account-three'};
  const rendered = harness.context.renderSetup(harness.state());
  assert.match(rendered, /id="config-minimum-listing-calendar-months"[^>]*value="12"/);
  assert.doesNotMatch(rendered, /请检查设置/);
});

test('changing service with the same model name invalidates an existing preview', async () => {
  const harness = newSetupContext();
  await harness.actions.configure(formRoot(), dailyTrigger('derive'));
  assert.equal(harness.calls.filter((call) => call.op === 'daily-derive').length, 1,
    'one derivation request per explicit action');
  harness.state().model_settings.base_url = 'https://different.example/v1';
  await harness.actions.configure(formRoot(), dailyTrigger('confirm'));
  assert.equal(harness.calls.filter((call) => call.op === 'configure').length, 0,
    'a changed saved service never confirms the stale preview');
  assert.equal(vm.runInContext('Boolean(dailyPreview)', harness.context), false,
    'the stale preview is dropped instead of being written');
  const rendered = harness.context.renderSetup(harness.state());
  assert.match(rendered, /重新生成预览/,
    'the invalidated preview is replaced by a clear re-derive instruction');
});
