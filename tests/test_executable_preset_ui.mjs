import assert from 'node:assert/strict';
import { test } from 'node:test';
import { webcrypto } from 'node:crypto';
import fs from 'node:fs';
import vm from 'node:vm';

globalThis.crypto ||= webcrypto;
const session = new Map();
globalThis.sessionStorage = {
  getItem: key => session.get(key) || null,
  setItem: (key, value) => session.set(key, String(value)),
  removeItem: key => session.delete(key),
};

const apiCalls = [];
globalThis.window = { __AQN_TOKEN: 'controlled-csrf-token' };
globalThis.fetch = async (url, options) => {
  apiCalls.push({ url, options, body: JSON.parse(options.body) });
  return { ok: true, json: async () => ({ accepted: true }) };
};
const api = await import('../src/aq_next/static/js/api.js');
const command = await import('../src/aq_next/static/js/terminal/command.js');

const keyDigest = letter => `sha256:${letter.repeat(64)}`;
const firstPresetDiff = {
  max_cash_fraction: { before: { present: true, value: '0.20' }, after: { present: true, value: '0.30' } },
  exclude_symbols: { before: { present: true, value: [] }, after: { present: true, value: ['600000.SH'] } },
  research_interval_minutes: { before: { present: true, value: 15 }, after: { present: true, value: 10 } },
};
const firstPreset = {
  schema: 'AQN-PAPER-EXECUTABLE-PRESET/1',
  preset_id: 'preset-controlled', preset_version: 1, title: '基准预设',
  account_id: 'controlled-account', strategy_version: 'paper-default@1',
  preset_digest: keyDigest('a'), state: 'DRAFT',
  configuration_schema: 'AQN-PAPER-ACCOUNT-CONFIG/6', configuration_digest: keyDigest('b'),
  parent: null,
  typed_configuration: {
    risk_envelope: {
      max_cash_fraction: '0.30', max_position_lots: 2, minimum_listing_calendar_months: 12,
    },
    exclude_symbols: ['600000.SH'], research_universe_max: 8,
    research_interval_minutes: 10, market_observation_interval_seconds: 60,
  },
  field_diff: firstPresetDiff,
  blockers: [{ owner: 'CALENDAR', code: 'CALENDAR_NOT_READY', message: '交易日历覆盖不足' }],
};

function stateFixture() {
  return {
    stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    account_setup: { status: 'INITIALIZED', account: { account_id: 'controlled-account' } },
    account_configuration: {
      status: 'CONFIGURED', configuration: {
        digest: keyDigest('b'), strategy_version: 'paper-default@1',
        risk_envelope: { max_cash_fraction: '0.20', max_position_lots: 2 },
        exclude_symbols: [], research_universe_max: 8,
        research_interval_minutes: 15, market_observation_interval_seconds: 60,
        symbols: ['600000.SH'],
      },
    },
    strategy_workspace: {
      strategy: {
        draft_only: true, current: { title: '自由文本草稿', content: '文字中提到 max_cash_fraction=0.99' },
        versions: [{ version: 1, title: '自由文本草稿', state: 'DRAFT' }],
      },
      executable_presets: {
        schema: 'AQN-PAPER-EXECUTABLE-PRESETS/1', account_id: 'controlled-account',
        configuration_digest: keyDigest('b'),
        minimum_listing_calendar_months: 12,
        qualification: { state: 'NOT_READY', evidence_digest: keyDigest('d') },
        activation: { active_reference: null, pending_reference: null, generation: 1 },
        versions: [firstPreset], active_reference: null, pending_reference: null,
        blockers: firstPreset.blockers,
      },
    },
  };
}

const escapeHtml = value => String(value ?? '')
  .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
  .replaceAll('"', '&quot;').replaceAll("'", '&#39;');
const viewSource = fs.readFileSync(new URL('../src/aq_next/static/js/views/strategy.js', import.meta.url), 'utf8')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
  .replace(/^export\s+/gm, '');

function viewHarness({ previewResult = null, activate = null, createPreset = null, optimizationSelection = null } = {}) {
  let state = stateFixture();
  const projection = () => state.strategy_workspace.executable_presets;
  const calls = [];
  const intents = new Map();
  let keyNumber = 0;
  const context = {
    console,
    // This harness isolates the preset owner flow; the imported optimization
    // view and its real dispatcher are covered by test_optimization_ui.mjs.
    renderOptimization: (_state, options) => options?.mode === 'PAPER_FEEDBACK'
      ? '<section id="paper-feedback-candidate">CONTROLLED feedback renderer</section>' : '',
    paperPresetStrategySwitchReview: api.paperPresetStrategySwitchReview,
    selectedOptimizationPreset: () => optimizationSelection?.preset_digest ?? null,
    selectedOptimizationReviewIdentity: () => optimizationSelection,
    setStrategySwitchOutcomeUnknownCheck: () => {},
    saveStrategy: async () => ({}),
    createPaperPreset: async (request, commandKey) => {
      calls.push({ action: 'create', request: structuredClone(request), commandKey });
      const record = {
        ...firstPreset, preset_version: 2, title: request.title,
        parent: request.parentPresetDigest ? {
          preset_id: firstPreset.preset_id, preset_version: 1, preset_digest: request.parentPresetDigest,
        } : null,
        preset_digest: keyDigest('c'),
      };
      if (!projection().versions.some(item => item.preset_digest === record.preset_digest)) {
        projection().versions.push(record);
      }
      if (createPreset) return createPreset(request, commandKey, record);
      return record;
    },
    previewPaperPresetActivation: async (digest, options) => {
      calls.push({ action: 'preview', digest, options });
      return typeof previewResult === 'function' ? previewResult(digest) : previewResult;
    },
    activatePaperPreset: async (commandKey, previewRef) => {
      calls.push({ action: 'activate', commandKey, previewRef });
      return activate(commandKey, previewRef, state);
    },
    getState: () => state,
    subscribe: () => () => {},
    mutate: async action => action(),
    refresh: async () => state,
    retryCommandKey: (intent, body) => {
      const identity = JSON.stringify(body);
      const existing = intents.get(intent);
      if (existing?.identity === identity) return existing.key;
      const next = { identity, key: `controlled:${intent}:${++keyNumber}` };
      intents.set(intent, next);
      return next.key;
    },
    completeCommandIntent: (intent, body) => {
      if (intents.get(intent)?.identity === JSON.stringify(body)) intents.delete(intent);
    },
    esc: escapeHtml, known: value => value == null || value === '' ? '—' : escapeHtml(value),
    money: value => escapeHtml(value), num: value => value == null || value === '' ? '—' : escapeHtml(value),
    notes: () => '', emptyState: (_icon, title, text = '') => `<div>${escapeHtml(title)} ${escapeHtml(text)}</div>`,
    when: value => value || '—', reasonText: code => code === 'CALENDAR_NOT_READY' ? '交易日历覆盖不足' : code,
  };
  vm.createContext(context);
  vm.runInContext(viewSource, context);
  const actions = vm.runInContext('strategyActions', context);
  return {
    context, actions, calls, state: () => state,
    setState: next => { state = next; },
    trigger: action => ({ getAttribute: name => name === 'data-preset-action' ? action : null }),
  };
}

function formRoot(values = {}) {
  const defaults = {
    't-strategy-title': '文字草稿', 't-strategy-content': '保持独立', 't-strategy-base': '1',
    'preset-title': '复制风险版', 'preset-parent-digest': keyDigest('a'),
    'preset-mode-max-cash': 'INHERIT', 'preset-max-cash': '',
    'preset-mode-max-lots': 'INHERIT', 'preset-max-lots': '',
    'preset-mode-listing-months': 'OVERRIDE', 'preset-listing-months': '12',
    'preset-mode-exclude-symbols': 'INHERIT', 'preset-exclude-symbols': '',
    'preset-mode-universe-max': 'INHERIT', 'preset-universe-max': '',
    'preset-mode-research-interval': 'INHERIT', 'preset-research-interval': '',
    'preset-mode-observation-interval': 'INHERIT', 'preset-observation-interval': '',
    'preset-version-digest': keyDigest('a'),
    ...values,
  };
  const fields = new Map(Object.entries(defaults).map(([id, value]) => [id, { value: String(value) }]));
  return { querySelector: selector => fields.get(selector.replace(/^#/, '')) || null, fields };
}

test('preset API uses only the shared create, read-only preview, and explicit activation DTOs', async () => {
  apiCalls.length = 0;
  await api.createPaperPreset({
    title: '复制风险版', parentPresetDigest: keyDigest('a'),
    changes: { risk_envelope: { max_cash_fraction: '0.30' }, exclude_symbols: [] },
  }, 'create-command');
  await api.createPaperPreset({ title: '当前配置版本', parentPresetDigest: null, changes: {} }, 'create-current-command');
  await api.previewPaperPresetActivation(keyDigest('a'));
  await api.activatePaperPreset('activate-command', 'opaque-preview-reference');

  assert.deepEqual(apiCalls.map(call => call.url), [
    '/api/workbench/create_paper_preset', '/api/workbench/create_paper_preset',
    '/api/workbench/preview_paper_preset_activation', '/api/workbench/activate_paper_preset',
  ]);
  assert.deepEqual(apiCalls[0].body, {
    command_key: 'create-command', title: '复制风险版', parent_preset_digest: keyDigest('a'),
    changes: { risk_envelope: { max_cash_fraction: '0.30' }, exclude_symbols: [] },
  });
  assert.deepEqual(apiCalls[1].body, { command_key: 'create-current-command', title: '当前配置版本', changes: {} });
  assert.deepEqual(apiCalls[2].body, { preset_digest: keyDigest('a') });
  assert.deepEqual(apiCalls[3].body, { command_key: 'activate-command', preview_ref: 'opaque-preview-reference' });
  assert.ok(apiCalls.every(call => call.options.headers['X-AQN-CSRF'] === 'controlled-csrf-token'));
});

test('typed form preserves omitted fields, supports explicit empty scope, and keeps text drafts separate', () => {
  const harness = viewHarness();
  const html = harness.context.renderStrategy(harness.state());
  assert.match(html, /策略文本（描述性）/);
  assert.match(html, /文字中提到 max_cash_fraction=0\.99/);
  assert.match(html, /不会被解析为这些字段，也不能创建或激活预设/);
  assert.match(html, /交易日历覆盖不足/);
  assert.doesNotMatch(html, /data-preset-action="activate"/);

  const root = formRoot({
    'preset-mode-max-cash': 'OVERRIDE', 'preset-max-cash': '0.30',
    'preset-mode-listing-months': 'OVERRIDE', 'preset-listing-months': '18',
    'preset-mode-exclude-symbols': 'OVERRIDE', 'preset-exclude-symbols': '',
    'preset-mode-universe-max': 'OVERRIDE', 'preset-universe-max': '8',
  });
  const changes = harness.context.readPresetChangesFromForm(root);
  assert.deepEqual(JSON.parse(JSON.stringify(changes)), {
    risk_envelope: { max_cash_fraction: '0.30', minimum_listing_calendar_months: 18 },
    exclude_symbols: [],
    research_universe_max: 8,
  });
});

test('Home preset entry renders the same server preview and explicit approval form', () => {
  const harness = viewHarness();
  const html = harness.context.renderPaperPresetControl(harness.state());
  assert.match(html, /data-preset-stage="versions"/);
  assert.match(html, /data-preset-stage="select"/);
  assert.match(html, /data-preset-action="preview"/);
  assert.doesNotMatch(html, /data-preset-action="activate"/,
    'Home does not expose approval until the original server preview creates that stage');
  assert.match(html, /只有原 owner 返回可审阅的完整差异后，才会出现单独确认/);
});

test('market execution label only appears for a same-account preset returned by the server', () => {
  const harness = viewHarness();
  const state = harness.state();
  const projection = state.strategy_workspace.executable_presets;
  assert.doesNotMatch(harness.context.renderPaperPresetControl(state), /market-paper@1/);
  projection.versions = [{...firstPreset, strategy_version: 'market-paper@1'}];
  const html = harness.context.renderPaperPresetControl(state);
  assert.match(html, /行情执行（模拟） · market-paper@1/);
  assert.match(html, /交易日历覆盖不足/);
  assert.doesNotMatch(html, /data-preset-action="activate"/);
  projection.account_id = 'another-account';
  assert.doesNotMatch(harness.context.renderPaperPresetControl(state), /market-paper@1/);
});

test('large configured universe shows a short preview and an explicitly collapsed complete list', () => {
  const harness = viewHarness();
  const symbols = Array.from({ length: 5419 }, (_, i) => `CN.SH.${String(600000 + i)}`);
  symbols[8] = '<unsafe-symbol>';
  harness.state().account_configuration.configuration.symbols = symbols;
  const before = JSON.stringify(harness.state());
  const html = harness.context.renderStrategy(harness.state());
  const complete = html.match(/<details\b[^>]*data-symbol-list[^>]*>[\s\S]*?<\/details>/)?.[0];
  assert.ok(complete, 'the complete universe has an explicit disclosure');
  assert.doesNotMatch(complete.split('>')[0], /\bopen\b/, 'the full universe starts collapsed');
  assert.match(complete, /完整标的列表（5419）/);
  for (const symbol of symbols) assert.ok(complete.includes(escapeHtml(symbol)));
  const overview = html.replace(complete, '');
  assert.match(overview, /5419 个标的/);
  assert.match(overview, /仅预览前 8 个/);
  assert.ok(overview.includes(symbols[0]));
  assert.ok(!overview.includes(symbols[8]) && !overview.includes(symbols.at(-1)));
  assert.doesNotMatch(html, /<unsafe-symbol>/);
  assert.equal(JSON.stringify(harness.state()), before, 'rendering does not rewrite configuration');
});

test('paper feedback entry precedes the legacy fold and preview keeps its original selected batch', async () => {
  const selection = { account_id: 'controlled-account', batch_id: 'OPT-' + 'b'.repeat(24), preset_digest: keyDigest('a') };
  const harness = viewHarness({ optimizationSelection: selection, previewResult: {
    state: 'NOT_READY', blockers: ['SOURCE_NOT_READY'],
  } });
  const html = harness.context.renderStrategy(harness.state());
  assert.ok(html.indexOf('id="paper-feedback-candidate"') > 0);
  assert.ok(html.indexOf('id="paper-feedback-candidate"') < html.indexOf('id="legacy-optimization-tools"'),
    'the original strategy renderer calls feedback mode in the visible main flow');
  assert.equal((html.match(/id="paper-feedback-candidate"/g) || []).length, 1);
  await harness.actions['save-strategy'](formRoot(), harness.trigger('preview-optimized'));
  assert.equal(harness.calls.length, 1);
  assert.equal(harness.calls[0].action, 'preview');
  assert.equal(harness.calls[0].digest, selection.preset_digest);
  assert.deepEqual(JSON.parse(JSON.stringify(harness.calls[0].options)), { optimization_batch_id: selection.batch_id });
  assert.equal(harness.calls.some(call => call.action === 'activate'), false);
  assert.match(harness.context.renderStrategy(harness.state()), /SOURCE_NOT_READY/);
});

test('missing original preset service shows its blocker and keeps creation and activation unavailable', () => {
  const harness = viewHarness();
  const projection = harness.state().strategy_workspace.executable_presets;
  projection.status = 'UNAVAILABLE';
  projection.versions = [];
  projection.blockers = ['PAPER_PRESET_SERVICE_NOT_BOUND'];
  const html = harness.context.renderStrategy(harness.state());
  assert.match(html, /可执行预设服务尚未接入/);
  assert.match(html, /暂不能创建、预览或激活/);
  assert.match(html, /data-preset-action="create" disabled/);
  assert.doesNotMatch(html, /data-preset-action="activate"/);
  assert.doesNotMatch(html, /已可运行/);
});

test('create, preview and activation are separate; opaque ref stays out of markup and retries use one command', async () => {
  const ref = 'opaque-preview-reference-controlled';
  const digest = keyDigest('c');
  let activationAttempts = 0;
  const harness = viewHarness({
    previewResult: {
      schema: 'AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1', state: 'PREVIEW_AVAILABLE',
      preset: {
        ...firstPreset, preset_version: 2, title: '复制风险版', preset_digest: digest,
        parent: { preset_id: firstPreset.preset_id, preset_version: 1, preset_digest: keyDigest('a') },
      },
      preview_ref: ref,
      expires_in_seconds: 120,
      diff: firstPresetDiff,
    },
    activate: async (_commandKey, _previewRef, state) => {
      activationAttempts += 1;
      if (activationAttempts === 1) throw new Error('CONTROLLED_RESPONSE_LOSS');
      const pendingReference = {
        preset_digest: digest, effective_task_key: 'task-next-001',
      };
      state.strategy_workspace.executable_presets.pending_reference = pendingReference;
      state.strategy_workspace.executable_presets.activation.pending_reference = pendingReference;
      return {
        schema_id: 'AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1', state: 'PENDING',
        preset_digest: digest,
        preset_ref: { preset_id: firstPreset.preset_id, version: 2 },
        manifest_version: 1, manifest_digest: keyDigest('c'),
        configuration_digest: keyDigest('b'), qualification_report_digest: keyDigest('d'),
        request_digest: keyDigest('e'), task_key: 'task-next-001',
        schedule_id: 'schedule-controlled', scheduled_for: '2026-11-30T09:30:00+08:00',
        activation_generation: 2,
      };
    },
  });
  const root = formRoot({ 'preset-title': '复制风险版' });
  await harness.actions['save-strategy'](root, harness.trigger('create'));
  assert.deepEqual(harness.calls.map(call => call.action), ['create']);
  assert.equal(harness.calls[0].request.parentPresetDigest, keyDigest('a'));
  assert.deepEqual(harness.calls[0].request.changes, {
    risk_envelope: { minimum_listing_calendar_months: 12 },
  });
  assert.equal(root.fields.get('preset-version-digest').value, digest,
    'the server-created immutable version becomes the next review selection');
  await harness.actions['save-strategy'](root, harness.trigger('preview'));
  assert.deepEqual(harness.calls.map(call => call.action), ['create', 'preview']);
  let html = harness.context.renderStrategy(harness.state());
  const previewMessage = html.match(/<div class="field-hint preset-message" role="status">[\s\S]*?<\/div>/)?.[0]
    || 'no preview status was rendered';
  assert.match(html, /data-preset-stage="preview"/,
    `the complete server preview DTO must reach the preview stage: ${previewMessage}`);
  assert.match(html, /只读激活预览/);
  assert.match(html, /每笔订单现金上限/);
  assert.match(html, /0\.20/);
  assert.match(html, /0\.30/);
  assert.match(html, /600000\.SH/);
  assert.match(html, /研究间隔/);
  assert.match(html, /已批准后预约原 Scheduler 的下一未认领轮次/);
  assert.match(html, /本人批准参数并预约下一轮/);
  assert.doesNotMatch(html, new RegExp(ref));
  assert.equal(harness.calls.some(call => call.action === 'activate'), false,
    'preview never submits activation');

  await harness.actions['save-strategy'](root, harness.trigger('activate'));
  html = harness.context.renderStrategy(harness.state());
  assert.match(html, /用同一命令重试批准/);
  await harness.actions['save-strategy'](root, harness.trigger('activate'));
  html = harness.context.renderStrategy(harness.state());
  const activationNotice = html.match(/<div class="field-hint preset-message" role="status">[\s\S]*?<\/div>/)?.[0]
    || 'no activation status was rendered';
  assert.ok(html.includes('已批准，待下一轮执行'), `current activation status: ${activationNotice}`);
  assert.match(html, /task-next-001/);
  const activationCalls = harness.calls.filter(call => call.action === 'activate');
  assert.equal(activationCalls.length, 2);
  assert.equal(activationCalls[0].commandKey, activationCalls[1].commandKey);
  assert.equal(activationCalls[0].previewRef, ref);
});

test('unknown create outcome locks edits and retries the frozen body with its original command key', async () => {
  let attempts = 0;
  const harness = viewHarness({
    createPreset: async (_request, _key, record) => {
      attempts += 1;
      if (attempts === 1) throw new Error('CONTROLLED_RESPONSE_LOSS_AFTER_COMMIT');
      return { status: 'CREATED', preset: record };
    },
  });
  const root = formRoot({ 'preset-title': '不可变候选' });
  await harness.actions['save-strategy'](root, harness.trigger('create'));
  assert.equal(harness.calls.filter(call => call.action === 'create').length, 1);
  let html = harness.context.renderStrategy(harness.state());
  assert.match(html, /用同一命令重试保存/);
  assert.match(html, /id="preset-title" class="input" autocomplete="off" disabled/,
    'editable controls are disabled while the create outcome is unknown');

  root.fields.get('preset-title').value = '不同候选';
  await harness.actions['save-strategy'](root, harness.trigger('create'));
  const creates = harness.calls.filter(call => call.action === 'create');
  assert.equal(creates.length, 2);
  assert.equal(creates[0].commandKey, creates[1].commandKey);
  assert.deepEqual(creates[0].request, creates[1].request);
  assert.equal(creates[1].request.title, '不可变候选',
    'even a mutated test form cannot change the frozen retry payload');
  assert.deepEqual(creates[0].request.changes, {
    risk_envelope: { minimum_listing_calendar_months: 12 },
  }, 'the current form field is included in the frozen retry payload');
});

test('preview blockers never produce a confirmation control', async () => {
  const harness = viewHarness({ previewResult: {
    state: 'NOT_READY',
    blockers: ['CALENDAR_NOT_READY'],
    qualification: { state: 'NOT_READY', reason_codes: ['CALENDAR_NOT_READY'] },
  } });
  await harness.actions['save-strategy'](formRoot(), harness.trigger('preview'));
  const html = harness.context.renderStrategy(harness.state());
  assert.match(html, /原 owner 阻止预设激活/);
  assert.match(html, /交易日历覆盖不足/);
  assert.match(html, /CALENDAR_NOT_READY/);
  assert.doesNotMatch(html, /data-preset-action="activate"/);
});

test('a changed owner projection invalidates a previously read preview and requires review again', async () => {
  const harness = viewHarness({ previewResult: {
    schema: 'AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1', state: 'PREVIEW_AVAILABLE',
    preset: firstPreset, preview_ref: 'opaque-stale-preview-reference-0123456789',
    expires_in_seconds: 120, diff: firstPresetDiff,
  } });
  await harness.actions['save-strategy'](formRoot(), harness.trigger('preview'));
  assert.equal(harness.calls.filter(call => call.action === 'preview').length, 1,
    'the complete server preview DTO was dispatched and accepted');
  const beforeProjectionChange = harness.context.renderStrategy(harness.state());
  const previewMessage = beforeProjectionChange.match(/<div class="field-hint preset-message" role="status">[\s\S]*?<\/div>/)?.[0]
    || 'no preview status was rendered';
  assert.match(beforeProjectionChange, /data-preset-stage="preview"/,
    `the owner preview must be active before its projection changes: ${previewMessage}`);
  harness.state().strategy_workspace.executable_presets.qualification.evidence_digest = keyDigest('e');
  const html = harness.context.renderStrategy(harness.state());
  assert.match(html, /预览已失效/);
  assert.doesNotMatch(html, /data-preset-stage="preview"/);
  assert.doesNotMatch(html, /opaque-stale-preview/);
});

test('preview refuses confirmation when the server diff contains an unsupported field', async () => {
  const unsupportedDiff = {
    max_cash_fraction: { before: { present: true, value: '0.20' }, after: { present: true, value: '0.30' } },
    schedule: { before: { present: true, value: 'old' }, after: { present: true, value: 'new' } },
  };
  const harness = viewHarness({ previewResult: {
    schema: 'AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1', state: 'PREVIEW_AVAILABLE',
    preset: { ...firstPreset, field_diff: unsupportedDiff },
    preview_ref: 'opaque-unsupported-diff-reference-0123456789', expires_in_seconds: 120,
    diff: unsupportedDiff,
  } });
  assert.equal(harness.context.renderPresetDiff(unsupportedDiff).valid, false,
    'the existing diff validator rejects the unsupported schedule field');
  await harness.actions['save-strategy'](formRoot(), harness.trigger('preview'));
  assert.equal(harness.calls.filter(call => call.action === 'preview').length, 1);
  const html = harness.context.renderStrategy(harness.state());
  assert.match(html, /预览不可确认/);
  assert.doesNotMatch(html, /data-preset-action="activate"/);
  assert.doesNotMatch(html, /opaque-unsupported-diff/);
});

test('activation command recovery persists only a fingerprint, never the preview ref', () => {
  session.clear();
  const secret = 'opaque-preview-reference-not-for-storage';
  const body = { preview_ref: secret };
  const commandKey = command.retryCommandKey('activate-paper-preset', body);
  const storedText = [...session.values()].join('\n');
  assert.ok(commandKey);
  assert.doesNotMatch(storedText, new RegExp(secret));
  assert.match(storedText, /fingerprint/);
  command.completeCommandIntent('activate-paper-preset', body);
  assert.equal(session.size, 0);
});
