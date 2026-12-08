// Focused checks for the daily (CONFIG/7) preset edit surface:
//   - the minute cadence inputs are omitted from an explicitly saved daily
//     configuration and never serialized into its submissions,
//   - the saved schedule is echoed from the backend body (never guessed),
//   - PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED is explained as a rejected
//     unsupported edit, not as a successful schedule change,
//   - the strategy-editor collapse and create/confirm boundaries stay intact.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import fs from 'node:fs';
import vm from 'node:vm';

const readSource = (relative) => fs
  .readFileSync(new URL(relative, import.meta.url), 'utf8')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
  .replace(/^export\s+/gm, '');

const viewSource = readSource('../src/aq_next/static/js/views/strategy.js');
const formatSource = readSource('../src/aq_next/static/js/terminal/format.js');
const draftSource = readSource('../src/aq_next/static/js/terminal/draft.js');

const keyDigest = (letter) => `sha256:${letter.repeat(64)}`;

const CADENCE_IDS = [
  'preset-mode-research-interval', 'preset-research-interval',
  'preset-mode-observation-interval', 'preset-observation-interval',
];

function dailyConfiguration() {
  return {
    schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
    digest: keyDigest('b'),
    strategy_version: 'paper-default@1',
    account_id: 'controlled-account',
    universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED',
    risk_envelope: { max_cash_fraction: '0.20', max_position_lots: 2, minimum_listing_calendar_months: 12 },
    exclude_symbols: [],
    research_universe_max: 8,
    symbols: [],
    model_name: 'daily-model',
    schedule: {
      schedule_id: 'daily-schedule', version: 3, calendar_id: 'CN-EXCHANGE',
      trading_days: ['2026-11-05'],
      run_times: ['17:15:00'],
      window_start: '09:30:00', window_end: '15:00:00', freeze_time: '15:35:00',
      max_lateness_seconds: 60, max_clock_uncertainty_seconds: 1,
      timezone: 'Asia/Shanghai', schema: 'AQN-PAPER-SCHEDULE/1',
    },
    daily_execution_bundle: {
      schema: 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1',
      policy_manifest: { implementation: 'paper-default-policy/10' },
      decision_valuation_contract_id: 'AQN-PAPER-DAILY-DECISION-VALUATION/1',
      risk_window_clock: 'TARGET_DAY_OPEN',
    },
  };
}

function minuteConfiguration() {
  return {
    schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
    digest: keyDigest('b'),
    strategy_version: 'paper-default@1',
    risk_envelope: { max_cash_fraction: '0.20', max_position_lots: 2 },
    exclude_symbols: [],
    research_universe_max: 8,
    research_interval_minutes: 15,
    market_observation_interval_seconds: 60,
    symbols: ['600000.SH'],
    model_name: 'minute-model',
    schedule: {
      schedule_id: 'minute-schedule', version: 1, calendar_id: 'CN-EXCHANGE',
      trading_days: ['2026-11-05'],
      run_times: ['09:45:00'],
      window_start: '09:30:00', window_end: '15:00:00', freeze_time: '15:35:00',
      max_lateness_seconds: 60, max_clock_uncertainty_seconds: 1,
      timezone: 'Asia/Shanghai', schema: 'AQN-PAPER-SCHEDULE/1',
    },
    execution_bundle: { schema: 'AQN-PAPER-EXECUTION-BUNDLE/1', policy_manifest: {} },
  };
}

function presetRecord(configuration) {
  return {
    schema: 'AQN-PAPER-EXECUTABLE-PRESET/1',
    preset_id: 'preset-controlled', preset_version: 1, title: '基准预设',
    account_id: 'controlled-account', strategy_version: 'paper-default@1',
    preset_digest: keyDigest('a'), state: 'DRAFT',
    configuration_schema: typeof configuration?.schema === 'string'
      ? configuration.schema : 'AQN-PAPER-ACCOUNT-CONFIG/6',
    configuration_digest: keyDigest('b'),
    typed_configuration: {}, field_diff: {}, blockers: [],
  };
}

function stateFixture(configuration) {
  return {
    stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false,
    account_setup: { status: 'INITIALIZED', account: { account_id: 'controlled-account' } },
    account_configuration: { status: 'CONFIGURED', configuration },
    strategy_workspace: {
      strategy: {
        draft_only: true,
        current: { title: '自由文本草稿', content: '文字中提到 max_cash_fraction=0.99' },
        versions: [{ version: 1, title: '自由文本草稿', state: 'DRAFT' }],
      },
      executable_presets: {
        schema: 'AQN-PAPER-EXECUTABLE-PRESETS/1', account_id: 'controlled-account',
        configuration_digest: keyDigest('b'),
        qualification: { state: 'NOT_READY', evidence_digest: keyDigest('d') },
        activation: { active_reference: null, pending_reference: null, generation: 1 },
        versions: [presetRecord(configuration)],
        active_reference: null, pending_reference: null, blockers: [],
      },
    },
  };
}

function formRoot(values = {}) {
  const defaults = {
    't-strategy-title': '文字草稿', 't-strategy-content': '保持独立', 't-strategy-base': '1',
    'preset-title': '每日候选', 'preset-parent-digest': '',
    'preset-mode-max-cash': 'INHERIT', 'preset-max-cash': '',
    'preset-mode-max-lots': 'INHERIT', 'preset-max-lots': '',
    'preset-mode-listing-months': 'INHERIT', 'preset-listing-months': '12',
    'preset-mode-exclude-symbols': 'INHERIT', 'preset-exclude-symbols': '',
    'preset-mode-universe-max': 'INHERIT', 'preset-universe-max': '',
    'preset-mode-research-interval': 'INHERIT', 'preset-research-interval': '',
    'preset-mode-observation-interval': 'INHERIT', 'preset-observation-interval': '',
    'preset-version-digest': keyDigest('a'),
    ...values,
  };
  const fields = new Map(Object.entries(defaults).map(([id, value]) => [id, { value: String(value) }]));
  return { querySelector: (selector) => fields.get(selector.replace(/^#/, '')) || null, fields };
}

const createTrigger = () => ({
  getAttribute: (name) => (name === 'data-preset-action' ? 'create' : null),
});

function viewHarness({ configuration } = {}) {
  let state = stateFixture(configuration);
  const calls = [];
  const session = new Map();
  let keyNumber = 0;
  const context = {
    console,
    window: { __AQN_TOKEN: 'controlled-csrf-token' },
    sessionStorage: {
      getItem: (key) => session.get(key) ?? null,
      setItem: (key, value) => session.set(key, String(value)),
      removeItem: (key) => session.delete(key),
    },
    // Strategy view dependencies that this focused harness does not exercise.
    renderOptimization: () => '',
    selectedOptimizationPreset: () => null,
    selectedOptimizationReviewIdentity: () => null,
    setStrategySwitchOutcomeUnknownCheck: () => {},
    paperPresetStrategySwitchReview: () => ({
      available: false, required: true, snapshot: null, choices: [],
    }),
    activatePaperPreset: async () => ({}),
    previewPaperPresetActivation: async () => null,
    saveStrategy: async () => ({}),
    createPaperPreset: async (request, commandKey) => {
      calls.push({ action: 'create', request: JSON.parse(JSON.stringify(request)), commandKey });
      const record = {
        ...presetRecord(state.account_configuration.configuration),
        preset_version: 2, title: request.title, preset_digest: keyDigest('c'), parent: null,
      };
      const versions = state.strategy_workspace.executable_presets.versions;
      if (!versions.some((item) => item.preset_digest === record.preset_digest)) {
        versions.push(record);
      }
      return { status: 'CREATED', preset: record };
    },
    getState: () => state,
    subscribe: () => () => {},
    mutate: async (action) => action(),
    refresh: async () => state,
    retryCommandKey: (intent) => `controlled:${intent}:${++keyNumber}`,
    completeCommandIntent: () => {},
  };
  vm.createContext(context);
  vm.runInContext(formatSource, context);
  vm.runInContext(viewSource, context);
  const actions = vm.runInContext('strategyActions', context);
  return {
    actions, calls, state: () => state,
    run: (expression) => vm.runInContext(expression, context),
  };
}

const parsed = (value) => JSON.parse(JSON.stringify(value));

test('an explicit saved daily configuration omits minute cadence controls and keeps the editable fields', () => {
  const harness = viewHarness({ configuration: dailyConfiguration() });
  const html = harness.run('renderStrategy')(harness.state());
  for (const id of CADENCE_IDS) {
    assert.ok(!html.includes(`id="${id}"`), `${id} must not be rendered for a saved daily configuration`);
  }
  assert.match(html, /data-preset-daily-schedule/);
  assert.match(html, /已保存的调度/);
  assert.match(html, /17:15:00/);
  assert.match(html, /Asia\/Shanghai/);
  assert.doesNotMatch(html, /16:00/, 'the UI must not claim a default run time');
  assert.match(html, /不能在此修改分钟节奏/);
  assert.match(html, /须经预览确认才能生效/);
  // The supported typed parameters stay editable.
  for (const id of ['preset-mode-max-cash', 'preset-mode-max-lots', 'preset-mode-listing-months',
    'preset-mode-exclude-symbols', 'preset-mode-universe-max']) {
    assert.ok(html.includes(`id="${id}"`), `${id} stays available`);
  }
  // Editor collapse and confirmation boundaries are untouched.
  assert.match(html, /id="t-strategy-editor"[^>]*data-draft-scope="controlled-account"/);
  assert.ok(html.includes('data-preset-action="create"'));
  assert.ok(!/data-preset-action="create"\s+disabled/.test(html));
  assert.ok(!html.includes('data-preset-action="activate"'), 'no confirm control without a preview');
});

test('a saved minute configuration keeps the original cadence controls and serialization', () => {
  const harness = viewHarness({ configuration: minuteConfiguration() });
  const html = harness.run('renderStrategy')(harness.state());
  assert.ok(html.includes('id="preset-mode-research-interval"'));
  assert.ok(html.includes('id="preset-mode-observation-interval"'));
  assert.ok(!html.includes('data-preset-daily-hint'));
  const changes = harness.run('readPresetChangesFromForm')(formRoot({
    'preset-mode-research-interval': 'OVERRIDE', 'preset-research-interval': '45',
    'preset-mode-observation-interval': 'OVERRIDE', 'preset-observation-interval': '120',
  }));
  assert.deepEqual(parsed(changes), {
    research_interval_minutes: 45,
    market_observation_interval_seconds: 120,
  });
});

test('malformed or unknown daily identity is not promoted to the daily preset form', () => {
  const missingBundle = dailyConfiguration();
  delete missingBundle.daily_execution_bundle;
  const wrongSchema = dailyConfiguration();
  wrongSchema.schema = 'AQN-PAPER-ACCOUNT-CONFIG/6';
  const wrongBundleSchema = dailyConfiguration();
  wrongBundleSchema.daily_execution_bundle.schema = 'AQN-PAPER-EXECUTION-BUNDLE/2';
  const wrongImplementation = dailyConfiguration();
  wrongImplementation.daily_execution_bundle.policy_manifest.implementation = 'paper-default-policy/9';
  const missingManifest = dailyConfiguration();
  delete missingManifest.daily_execution_bundle.policy_manifest;
  // A stray DAILY word in a minute body must not promote it either.
  const strayLabel = minuteConfiguration();
  strayLabel.title = 'DAILY';
  strayLabel.schedule_label = 'DAILY';

  for (const configuration of [missingBundle, wrongSchema, wrongBundleSchema,
    wrongImplementation, missingManifest, strayLabel, null, undefined]) {
    const harness = viewHarness({ configuration });
    const html = harness.run('renderStrategy')(harness.state());
    assert.ok(html.includes('id="preset-mode-research-interval"'),
      `not promoted: ${configuration?.schema ?? 'absent'}`);
    assert.ok(!html.includes('data-preset-daily-hint'));
  }
});

test('stale retained cadence form values never reach a daily preset submission', async () => {
  const harness = viewHarness({ configuration: dailyConfiguration() });
  const root = formRoot({
    'preset-mode-max-cash': 'OVERRIDE', 'preset-max-cash': '0.30',
    'preset-mode-research-interval': 'OVERRIDE', 'preset-research-interval': '45',
    'preset-mode-observation-interval': 'OVERRIDE', 'preset-observation-interval': '120',
  });
  await harness.actions['save-strategy'](root, createTrigger());
  assert.equal(harness.calls.length, 1);
  assert.deepEqual(parsed(harness.calls[0].request.changes), {
    risk_envelope: { max_cash_fraction: '0.30' },
  });
  const direct = harness.run('readPresetChangesFromForm')(root, { dailyCadenceUnsupported: true });
  assert.deepEqual(parsed(direct), { risk_envelope: { max_cash_fraction: '0.30' } });
});

test('stale per-account draft cadence values are dropped against daily markup', () => {
  const harness = viewHarness({ configuration: dailyConfiguration() });
  const html = harness.run('renderStrategy')(harness.state());
  const renderedIds = new Set([...html.matchAll(/id="([^"]+)"/g)].map((match) => match[1]));
  for (const id of CADENCE_IDS) {
    assert.ok(!renderedIds.has(id), `${id} is absent from the daily markup`);
  }

  const draftContext = { console };
  vm.createContext(draftContext);
  vm.runInContext(draftSource, draftContext);
  const restoreDraft = vm.runInContext('restoreDraft', draftContext);
  const renderedDefaults = {
    'preset-mode-listing-months': 'OVERRIDE', 'preset-listing-months': '12', 't-strategy-base': '1',
  };
  const fakeElement = (id) => ({
    id,
    value: renderedDefaults[id] ?? (id.startsWith('preset-mode-') ? 'INHERIT' : ''),
    checked: false, readOnly: false, disabled: false, type: 'text',
    selectionStart: 0, selectionEnd: 0,
    hasAttribute: () => false, closest: () => null,
    focus: () => {}, setSelectionRange: () => {},
  });
  const elements = new Map([...renderedIds].map((id) => [id, fakeElement(id)]));
  const root = { querySelector: (selector) => elements.get(selector.replace(/^#/, '')) ?? null };
  const staleDraft = {
    values: new Map([
      ['preset-title', { value: '保留的标题', checked: false, scope: null }],
      ['preset-mode-research-interval', { value: 'OVERRIDE', checked: false, scope: null }],
      ['preset-research-interval', { value: '45', checked: false, scope: null }],
      ['preset-mode-observation-interval', { value: 'OVERRIDE', checked: false, scope: null }],
      ['preset-observation-interval', { value: '120', checked: false, scope: null }],
    ]),
    disclosures: new Map(),
    focus: null,
  };
  restoreDraft(root, staleDraft, (value) => value);
  assert.equal(elements.get('preset-title').value, '保留的标题');
  for (const id of CADENCE_IDS) {
    assert.ok(!elements.has(id), `no stale ${id} element to restore`);
  }

  // A daily form without its cadence controls fails loudly instead of
  // inventing cadence values when the daily flag is missing.
  assert.throws(() => harness.run('readPresetChangesFromForm')(root), /参数覆盖方式无效/);

  // Even if stale cadence elements reappeared, the daily flag keeps them out.
  for (const [id, value] of [['preset-mode-research-interval', 'OVERRIDE'],
    ['preset-research-interval', '45'], ['preset-mode-observation-interval', 'OVERRIDE'],
    ['preset-observation-interval', '120']]) {
    elements.set(id, fakeElement(id));
    elements.get(id).value = value;
  }
  const changes = harness.run('readPresetChangesFromForm')(root, { dailyCadenceUnsupported: true });
  assert.deepEqual(parsed(changes), { risk_envelope: { minimum_listing_calendar_months: 12 } });
});

test('an unknown saved schedule stays unknown instead of a browser-clock guess', () => {
  const configuration = dailyConfiguration();
  delete configuration.schedule.run_times;
  delete configuration.schedule.timezone;
  const harness = viewHarness({ configuration });
  const html = harness.run('renderStrategy')(harness.state());
  assert.match(html, /运行时刻：未知/);
  assert.match(html, /时区：未知/);
  assert.doesNotMatch(html, /16:00/);
});

test('the daily cadence refusal explains a rejected edit, not a schedule change', () => {
  const harness = viewHarness({ configuration: dailyConfiguration() });
  const refusal = harness.run('dailyCadenceRefusalText');
  const describe = harness.run('errorDescription');
  const fields = 'PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED: research_interval_minutes,market_observation_interval_seconds';
  const detailed = refusal(fields);
  assert.match(detailed, /research_interval_minutes/);
  assert.match(detailed, /market_observation_interval_seconds/);
  assert.match(detailed, /调度并未更改/);
  assert.match(detailed, /PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED/);
  const bare = refusal('PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED');
  assert.match(bare, /调度并未更改/);
  assert.doesNotMatch(bare, /成功/);
  assert.equal(refusal('PAPER_PRESET_CHANGE_INVALID'), '');
  const junk = refusal('PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED: unexpected-payload');
  assert.match(junk, /unexpected-payload/, 'unrecognised server detail is not hidden');
  const described = describe(
    { status: 422, body: { error: 'PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED' } },
    '服务端未确认版本保存；可用相同内容安全重试。',
  );
  assert.match(described, /调度并未更改/);
  assert.doesNotMatch(described, /服务端未确认版本保存/);
});
