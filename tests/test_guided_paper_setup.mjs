// Actual setup renderer/actions, shared store, form reader and API codec.
// Status and DOM controls are controlled stubs; no browser, profile or provider.
import assert from 'node:assert/strict';
import test from 'node:test';
import { renderSetup, setupActions } from '../src/aq_next/static/js/views/setup.js';
import { getState, refresh } from '../src/aq_next/static/js/terminal/store.js';
import { validateDailyDerivedReceipt } from '../src/aq_next/static/js/terminal/account-chain.js';

const API = '/api/workbench';
const PREFERENCES = '/api/display-preferences';
const DERIVE = API + '/derive_daily_account_configuration';
const SAVE = API + '/configure_account';
const ASSEMBLE = API + '/assemble_account';
const SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/7';
const statusSelector = '[data-daily-draft-status]';
const choicesSelector = '[data-daily-stage="choices"]';
const reviewSelector = '[data-daily-stage="preview"]';

function status(accountId, model = 'controlled-model') {
  return {
    stage: 'ACCOUNT_SETUP_NOT_READY',
    user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
    runtime: null, scheduler: null, application: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    account_setup: { status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, initial_cash: '100000.00', account_type: 'PAPER_CASH' } },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    model_settings: { quick_model: model, enabled: false },
    data_sources: [{ provider_id: 'EFINANCE', connection_mode: 'http', auth_mode: 'none',
      source_revision_status: 'TRACKED', paper_data_eligible: false,
      paper_eligibility: 'NOT_QUALIFIED' }],
  };
}

function receipt(minimal) {
  return {
    status: 'DERIVED',
    configuration: {
      ...minimal,
      schedule: { run_times: ['16:00:00'], trading_days: ['2026-11-23'] },
      research_team_role_spec_version: 'controlled-roles@2',
      team_role_routes: [],
      daily_bar_source_provider_contract_ids: ['controlled-daily@1'],
      daily_execution_bundle: { schema: 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1',
        policy_manifest: { implementation: 'paper-default-policy/10' } },
    },
    calendar_provenance: { source_grade: 'SOURCE_VERIFIED', coverage_start: '2026-11-20', coverage_end: '2026-11-24' },
  };
}

function controlled(t, wireState, { derive = receipt, saveDisplayPreferences } = {}) {
  const calls = [];
  const storage = [];
  const listeners = new Map();
  const bindings = {
    document: {
      addEventListener: (type, listener) => listeners.set(type, listener),
      getElementById: () => null,
    },
    window: { __AQN_TOKEN: 'controlled-only', location: { hash: '#/setup' } },
    sessionStorage: {
      getItem(key) { storage.push(['read', key]); return null; },
      setItem(key, value) { storage.push(['write', key, value]); },
      removeItem(key) { storage.push(['remove', key]); },
    },
    async fetch(path, request = {}) {
      const body = request.body ? JSON.parse(request.body) : null;
      const method = request.method || 'GET';
      calls.push({ path, method, body });
      if (path === API && method === 'GET') return Response.json(wireState);
      assert.equal(method, 'POST');
      assert.equal(request.headers['X-AQN-CSRF'], 'controlled-only');
      if (path === DERIVE) return Response.json(await derive(body.minimal));
      if (path === PREFERENCES && saveDisplayPreferences) return Response.json(await saveDisplayPreferences(body));
      if (path === SAVE) {
        wireState = { ...wireState, account_configuration: { status: 'CONFIGURED',
          configuration: { ...body.configuration, schema: SCHEMA, digest: 'controlled-config' } } };
        return Response.json({ status: 'CONFIGURED' });
      }
      if (path === ASSEMBLE) {
        wireState = { ...wireState, account_assembly: { status: 'ASSEMBLED', assembly: { account_id: wireState.account_setup.account.account_id } } };
        return Response.json({ status: 'ASSEMBLED' });
      }
      assert.fail(`Unexpected request: ${method} ${path}`);
    },
  };
  for (const [key, value] of Object.entries(bindings)) {
    const original = Object.getOwnPropertyDescriptor(globalThis, key);
    Object.defineProperty(globalThis, key, { value, configurable: true, writable: true });
    t.after(() => {
      if (original) Object.defineProperty(globalThis, key, original);
      else delete globalThis[key];
    });
  }
  return {
    calls, storage, listeners, posts: (path) => calls.filter((row) => row.method === 'POST' && (!path || row.path === path)),
    wire(next) { wireState = next; },
    async read() { await refresh(); assert.ok(getState(), 'fixture status passed the real normalizer'); return renderSetup(getState()); },
  };
}

function form(html, values = {}) {
  const match = /data-daily-stage="choices" data-draft-scope="([^"]+)"/.exec(html);
  assert.ok(match);
  const fields = new Map(Object.entries({
    'config-model-name': 'controlled-model', 'config-data-binding-id': 'EFINANCE',
    'config-model-source': 'SAVED_QUICK', 'config-local-model-resource-dir': '',
    'config-risk-cash-fraction': '0.20', 'config-risk-position-lots': '1',
    'config-minimum-listing-calendar-months': '12', ...values,
  }).map(([id, value]) => [`#${id}`, { id, value, closest: () => section, focus() {} }]));
  const note = { textContent: '' };
  const section = { getAttribute: (name) => name === 'data-draft-scope' ? match[1] : null,
    querySelector: (selector) => selector === statusSelector ? note : fields.get(selector) ?? null };
  return { get: (id) => fields.get(`#${id}`), note, section,
    querySelector: (selector) => selector === choicesSelector ? section : section.querySelector(selector),
    contains: (element) => element === section };
}

function reviewRoot(html) {
  const match = /data-daily-stage="preview" data-daily-review="(\d+)"/.exec(html);
  assert.ok(match);
  const section = { getAttribute: (name) => name === 'data-daily-review' ? match[1] : null };
  return { section, querySelector: (selector) => selector === reviewSelector ? section : null };
}

function action(which, root) {
  return setupActions.configure(root, {
    getAttribute: (name) => name === 'data-daily-action' ? which : null,
    closest: () => root.section,
  });
}

function deferred() {
  let resolve;
  const promise = new Promise((yes) => { resolve = yes; });
  return { promise, resolve };
}

test('beginner guidance and same-form defaults work with no model, storage, or calls', async (t) => {
  const h = controlled(t, status('novice-no-model', ''));
  const html = await h.read();
  assert.match(html, /真实数据模拟盘 · 设置向导/);
  assert.match(html, /data-setup-step="2"/);
  assert.match(html, /问配置助手 · 本地说明/);
  assert.match(html, /固定解答，不调用研究模型/);
  assert.match(html, /href="\/settings\.html#model-config-title"/);
  assert.match(html, /<option value="" selected>/);
  assert.ok(html.indexOf('data-daily-stage="choices"') < html.indexOf('查看其他设置步骤'));
  assert.doesNotMatch(html, /data-act="(?:start-app|open-app|bind-policy)"/);

  const root = form(html, { 'config-model-name': '', 'config-symbol-scope': 'ALL_MARKET', 'config-risk-cash-fraction': '0.47',
    'config-risk-position-lots': '4', 'config-minimum-listing-calendar-months': '8' });
  await action('preset', root);
  assert.equal(root.get('config-risk-cash-fraction').value, '0.20');
  assert.equal(root.get('config-risk-position-lots').value, '1');
  assert.equal(root.get('config-minimum-listing-calendar-months').value, '12');
  assert.equal(root.get('config-data-binding-id').value, 'EFINANCE');
  assert.equal(root.get('config-model-name').value, '');
  assert.match(root.note.textContent, /未保存/);
  assert.equal(h.calls.length, 1, 'initial state read only');
  assert.deepEqual(h.storage, []);
  const risk = root.get('config-risk-cash-fraction');
  risk.value = '0.37';
  h.listeners.get('input')({ target: risk });
  assert.match(renderSetup(getState()), /value="0\.37"/, 'same-page return resumes the editable draft');
  await action('derive', root);
  assert.deepEqual(h.posts(), [], 'no model means no derive or save, not fictitious readiness');
  assert.match(renderSetup(getState()), /请先在模型服务设置保存默认模型/);
});

test('daily source choices require a tracked binding and show source/account qualification separately', async (t) => {
  const initial = status('novice-source-status');
  initial.data_sources = [
    { provider_id: 'EFINANCE', display_name: '未保存行情', connection_mode: 'http', auth_mode: 'none',
      source_revision_status: 'UNSAVED', paper_data_eligible: false, paper_eligibility: 'NOT_QUALIFIED' },
    { provider_id: 'AKSHARE', display_name: '已保存行情', connection_mode: 'sdk', auth_mode: 'none',
      source_revision_status: 'TRACKED', source_revision: 'dsr_0123456789abcdef0123456789abcdef',
      paper_data_eligible: false, paper_eligibility: 'NOT_QUALIFIED' },
  ];
  const h = controlled(t, initial);
  const html = await h.read();
  assert.doesNotMatch(html, /<option value="EFINANCE"/, 'an unsaved catalog preset is not selectable');
  assert.match(html, /<option value="AKSHARE"/, 'the saved tracked binding remains selectable');

  const root = form(html, { 'config-data-binding-id': 'AKSHARE' });
  h.listeners.get('change')({ target: root.get('config-data-binding-id') });
  const selected = renderSetup(getState());
  assert.match(selected, /data-source-qualification/);
  assert.match(selected, /未配置/);
  assert.match(selected, /已保存行情/);
  assert.match(selected, /连接状态：未知/);
  assert.match(selected, /来源无 Paper 资格/);
  assert.match(selected, /当前账户资格：未知/);
  assert.match(selected, /href="\/settings\.html#data-source-title"[^>]*data-daily-settings-link/,
    'the Data Sources link targets the real same-origin settings route');
  assert.doesNotMatch(selected, /data-daily-settings-link[^>]*\s+target=/,
    'the settings route stays in the current WebView');
  assert.doesNotMatch(selected, /\btarget\s*=\s*["']_blank["']/i,
    'the setup view has no popup-dependent links in the native WebView');
  assert.match(selected, /data-draft-focus-target="config-data-binding-id"/,
    'returning to the wizard has an explicit source-selector focus target');
  assert.deepEqual(h.posts(), [], 'rendering source facts does not probe or save a source');

  const saved = {
    ...getState(),
    data_sources: getState().data_sources.map((source) => source.provider_id === 'AKSHARE'
      ? { ...source, paper_data_eligible: true, paper_eligibility: 'QUALIFIED' }
      : source),
    account_configuration: { status: 'CONFIGURED', digest: 'current-config-digest', configuration: {
      schema: SCHEMA, data_binding_id: 'AKSHARE',
    } },
  };
  const exact = {
    ...saved,
    application: { runtime_qualification: {
      schema: 'AQN-PAPER-RUNTIME-QUALIFICATION/1', state: 'QUALIFIED',
      account_id: 'novice-source-status', configuration_digest: 'current-config-digest',
    } },
  };
  assert.match(renderSetup(exact), /当前账户已获资格/,
    'account qualification is shown only for the exact account, config digest, and source');
  assert.doesNotMatch(renderSetup({ ...exact, application: { runtime_qualification: {
    ...exact.application.runtime_qualification, account_id: 'another-account',
  } } }), /当前账户已获资格/);
  assert.doesNotMatch(renderSetup({ ...exact, application: { runtime_qualification: {
    ...exact.application.runtime_qualification, configuration_digest: 'stale-config-digest',
  } } }), /当前账户已获资格/);
});

test('minute setup is opt-in and is reset when the current account loses eligibility', async (t) => {
  const current = status('minute-setup-account');
  const minute = {
    account_id: current.account_setup.account.account_id,
    selectable: true,
    runtime_admitted: false,
    reason_code: null,
    scope: { universe_mode: 'ALL_MARKET', exchanges: ['SSE', 'SZSE'], symbol_selection: 'SERVER_DERIVED' },
  };
  current.account_configuration.minute_setup = minute;
  const harness = controlled(t, current);
  const config6 = (action, root) => setupActions.configure(root, {
    getAttribute: (name) => name === 'data-config6-action' ? action : null,
  });
  let html = await harness.read();
  assert.match(html, /data-daily-stage="choices"/);
  assert.match(html, /data-config6-action="select"/);
  await config6('select', form(html));
  html = renderSetup(getState());
  assert.match(html, /data-config6-stage="choices"/);
  assert.doesNotMatch(html, /data-daily-action="save-empty-scope"/);

  harness.wire({ ...current, account_configuration: { ...current.account_configuration,
    minute_setup: { ...minute, selectable: false, reason_code: 'PHASE_PROVIDER_NOT_READY', scope: null } } });
  html = await harness.read();
  assert.match(html, /data-daily-stage="choices"/);
  assert.match(html, /分钟模拟配置暂不可选/);
  assert.doesNotMatch(html, /data-config6-action=/);
  await config6('derive', form(html));

  harness.wire({ ...current, account_configuration: { ...current.account_configuration,
    minute_setup: { ...minute, account_id: 'different-account' } } });
  assert.doesNotMatch(await harness.read(), /data-config6-action=/);

  harness.wire(current);
  html = await harness.read();
  assert.match(html, /data-daily-stage="choices"/);
  assert.match(html, /data-config6-action="select"/);
  await config6('select', form(html));
  await config6('back', { querySelector: () => null });
  assert.match(renderSetup(getState()), /data-daily-stage="choices"/);

  harness.wire({ ...current, account_configuration: { status: 'CONFIGURED', configuration: {
    schema: SCHEMA, account_id: minute.account_id, digest: 'controlled-config',
  }, minute_setup: minute } });
  assert.doesNotMatch(await harness.read(), /data-config6-action=/);
  assert.deepEqual(harness.posts(), []);
});

test('first setup binds an explicit strategy, omits the default, and shows saved roots read-only', async (t) => {
  const h = controlled(t, status('root-draft-account'), {
    derive: minimal => ({
      ...receipt(minimal),
      configuration: {
        ...receipt(minimal).configuration,
        strategy_version: minimal.strategy_version ?? 'paper-default@1',
      },
    }),
  });
  const initial = await h.read();
  assert.match(initial, /<option value="" selected>公告策略（默认）<\/option>/);
  assert.match(initial, /<option value="market-paper@1"[^>]*>行情策略<\/option>/);
  assert.match(initial, /保存暂不选股，进入首页/);
  assert.doesNotMatch(initial, /<option[^>]*market-only@1/);

  let draft = form(initial, {'config-symbol-scope':'ALL_MARKET','config-root-strategy':'market-paper@1'});
  await action('derive', draft);
  assert.equal(h.posts(DERIVE).at(-1).body.minimal.strategy_version, 'market-paper@1');
  assert.equal(h.posts(SAVE).length, 0);
  assert.match(renderSetup(getState()), /<dt>账户根策略<\/dt><dd>行情策略<\/dd>/);
  await action('edit', reviewRoot(renderSetup(getState())));
  assert.match(renderSetup(getState()), /<option value="market-paper@1" selected>行情策略<\/option>/);

  draft = form(renderSetup(getState()), {'config-symbol-scope':'ALL_MARKET','config-root-strategy':''});
  await action('derive', draft);
  assert.ok(!Object.hasOwn(h.posts(DERIVE).at(-1).body.minimal, 'strategy_version'));
  assert.match(renderSetup(getState()), /<dt>账户根策略<\/dt><dd>公告策略<\/dd>/);
  await action('confirm', reviewRoot(renderSetup(getState())));
  assert.equal(h.posts(SAVE).at(-1).body.configuration.strategy_version, 'paper-default@1');

  h.wire(status('market-root-account'));
  draft = form(await h.read(), {'config-symbol-scope':'ALL_MARKET','config-root-strategy':'market-paper@1'});
  await action('derive', draft);
  await action('confirm', reviewRoot(renderSetup(getState())));
  assert.equal(h.posts(SAVE).at(-1).body.configuration.strategy_version, 'market-paper@1');
  const configured = renderSetup(getState());
  assert.match(configured, /<span class="field-label">账户根策略<\/span>\s*<div class="input read-only-field">行情策略<\/div>/);
  assert.doesNotMatch(configured, /id="config-root-strategy"/);

  const requestedMarket = {model_name:'controlled-model',strategy_version:'market-paper@1'};
  assert.throws(() => validateDailyDerivedReceipt({
    ...receipt(requestedMarket),
    configuration: {...receipt(requestedMarket).configuration, strategy_version:'paper-default@1'},
  }, requestedMarket), {code:'DAILY_DERIVATION_RESULT_INVALID'});
});

test('initial scope skip saves and restores a strategy before the first formal preview', async (t) => {
  const account = status('initial-draft-owner');
  const choices = {initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-draft-owner', strategy_version:'market-paper@1',
  }};
  let saved;
  const h = controlled(t, account, {
    saveDisplayPreferences: body => (saved = {...body, candidate_symbols:['002023.SZ']}),
  });
  const initial = await h.read();
  await action('save-empty-scope', form(initial, {'config-root-strategy':'market-paper@1', 'config-symbol-scope':''}));
  assert.deepEqual(h.posts().map(({path, body}) => ({path, body})), [{path:PREFERENCES, body:choices}]);
  assert.deepEqual(window.__AQN_DISPLAY_PREFERENCES.pending_initial_setup, choices.pending_initial_setup);
  assert.equal(window.location.hash, '#/home');

  // Reset the local form context, then load the preferences supplied at startup for this account.
  h.wire(status('initial-draft-reset'));
  await h.read();
  h.wire(account);
  window.__AQN_DISPLAY_PREFERENCES = {...saved};
  const reopened = await h.read();
  assert.match(reopened, /<option value="market-paper@1" selected>行情策略<\/option>/);
  assert.match(reopened, /已恢复首次设置中的行情策略/);
  assert.match(reopened, /data-use-pending-candidate-pool="002023\.SZ"/);
  assert.match(reopened, /id="config-symbol-scope" value=""/);
  const setup = form(reopened, {'config-root-strategy':'market-paper@1', 'config-symbol-scope':''});
  await action('derive', setup);
  assert.deepEqual(h.posts().map(row => row.path), [PREFERENCES]);

  const poolButton = {
    dataset: {usePendingCandidatePool:'002023.SZ'},
    closest: selector => selector === choicesSelector ? setup.section : null,
  };
  h.listeners.get('click')({target:{
    closest: selector => selector === '[data-use-pending-candidate-pool]' ? poolButton : null,
  }});
  assert.equal(setup.get('config-symbol-scope').value, '002023.SZ');
  assert.deepEqual(h.posts().map(row => row.path), [PREFERENCES]);
  await action('derive', setup);
  assert.equal(h.posts(DERIVE)[0].body.minimal.strategy_version, 'market-paper@1');
  assert.deepEqual(h.posts(DERIVE)[0].body.minimal.symbols, ['002023.SZ']);
  assert.deepEqual(h.posts().map(row => row.path), [PREFERENCES, DERIVE]);
});

test('initial scope skip keeps the default request and permits replacing a saved market choice', async (t) => {
  const account = status('initial-default-owner');
  const h = controlled(t, account, {saveDisplayPreferences: body => body});
  const formValues = {'config-root-strategy':'', 'config-symbol-scope':''};
  await action('save-empty-scope', form(await h.read(), formValues));
  assert.deepEqual(h.posts(PREFERENCES)[0].body, {initial_scope_skipped:true});
  assert.equal(window.location.hash, '#/home');

  window.__AQN_DISPLAY_PREFERENCES = {initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-default-owner', strategy_version:'market-paper@1',
  }};
  window.location.hash = '#/setup';
  await action('save-empty-scope', form(renderSetup(getState()), formValues));
  assert.deepEqual(h.posts(PREFERENCES)[1].body, {initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-default-owner', strategy_version:'paper-default@1',
  }});
  assert.equal(window.location.hash, '#/home');
  assert.deepEqual(h.posts().map(row => row.path), [PREFERENCES, PREFERENCES]);
});

test('initial scope skip reads only a matching unconfigured account and ignores a mismatched receipt', async (t) => {
  const owner = status('initial-owner');
  const other = status('initial-other');
  const preferences = {initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-owner', strategy_version:'market-paper@1',
  }};
  const h = controlled(t, other, {saveDisplayPreferences: () => preferences});
  window.__AQN_DISPLAY_PREFERENCES = preferences;
  const otherHtml = await h.read();
  assert.match(otherHtml, /<option value="" selected>公告策略（默认）<\/option>/);
  assert.doesNotMatch(otherHtml, /已恢复首次设置中的行情策略/);
  delete window.__AQN_DISPLAY_PREFERENCES;
  await action('save-empty-scope', form(otherHtml, {'config-root-strategy':'market-paper@1'}));
  assert.equal(window.__AQN_DISPLAY_PREFERENCES, undefined);
  assert.equal(window.location.hash, '#/setup');

  window.__AQN_DISPLAY_PREFERENCES = preferences;
  h.wire({...owner, account_configuration:{status:'CONFIGURED',
    configuration:{schema:SCHEMA, strategy_version:'paper-default@1', digest:'configured-root'},
  }});
  const configured = await h.read();
  assert.doesNotMatch(configured, /id="config-root-strategy"|已恢复首次设置中的行情策略/);
  assert.deepEqual(h.posts().map(row => row.path), [PREFERENCES]);
});

test('initial scope skip ignores a save receipt that arrives after the account changes', async (t) => {
  const response = deferred();
  const h = controlled(t, status('initial-old-account'), {saveDisplayPreferences: () => response.promise});
  const save = action('save-empty-scope', form(await h.read(), {'config-root-strategy':'market-paper@1'}));
  assert.equal(h.posts(PREFERENCES).length, 1);
  const next = {initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-new-account', strategy_version:'paper-default@1',
  }};
  h.wire(status('initial-new-account'));
  window.__AQN_DISPLAY_PREFERENCES = next;
  await h.read();
  response.resolve({initial_scope_skipped:true, pending_initial_setup:{
    account_id:'initial-old-account', strategy_version:'market-paper@1',
  }});
  await save;
  assert.equal(window.__AQN_DISPLAY_PREFERENCES, next);
  assert.equal(window.location.hash, '#/setup');
});

test('delayed derive cannot overwrite an edited draft; Edit requires a new exact preview', async (t) => {
  const first = deferred();
  let count = 0;
  const h = controlled(t, status('novice-draft-edit'), { derive: (minimal) => ++count === 1 ? first.promise : receipt(minimal) });
  const root = form(await h.read(), {'config-symbol-scope':'ALL_MARKET'});
  const pending = action('derive', root);
  const cash = root.get('config-risk-cash-fraction');
  cash.value = '0.35';
  h.listeners.get('input')({ target: cash });
  first.resolve(receipt(h.posts(DERIVE)[0].body.minimal));
  assert.equal(await pending, null);
  assert.match(root.note.textContent, /重新生成预览/);
  let html = renderSetup(getState());
  assert.match(html, /value="0\.35"/);
  assert.doesNotMatch(html, /data-daily-stage="preview"/);

  const preview = await action('derive', root);
  assert.equal(preview.receipt.configuration.max_cash_fraction, '0.35');
  html = renderSetup(getState());
  assert.match(html, /预览尚未保存/);
  assert.equal(h.posts(SAVE).length, 0);
  const firstReview = reviewRoot(html);
  await action('edit', firstReview);
  const newDraft = form(renderSetup(getState()), {
    'config-symbol-scope': 'ALL_MARKET', 'config-risk-cash-fraction': '0.35',
  });
  await action('confirm', firstReview); // A prior review button/handler no longer qualifies.
  assert.equal(h.posts(SAVE).length, 0);
  const lots = newDraft.get('config-risk-position-lots');
  lots.value = '3';
  h.listeners.get('change')({ target: lots });
  const checked = await action('derive', newDraft);
  assert.deepEqual(h.posts(DERIVE).at(-1).body, {
    minimal: { model_name: 'controlled-model', universe_mode: 'ALL_MARKET', research_mode: 'LAYERED',
      data_binding_id: 'EFINANCE', max_cash_fraction: '0.35', max_position_lots: 3, minimum_listing_calendar_months: 12 },
  });
  await action('confirm', firstReview);
  assert.equal(h.posts(SAVE).length, 0, 'old painted review cannot confirm a newer derivation');
  await action('confirm', reviewRoot(renderSetup(getState())));
  assert.equal(h.posts(SAVE).length, 1);
  assert.deepEqual(h.posts(SAVE)[0].body.configuration, checked.receipt.configuration);
  assert.deepEqual(h.storage, [], 'review command and proof are memory-only');
});

test('account switch or another-tab config change invalidates old scope and confirmation', async (t) => {
  const first = deferred();
  let count = 0;
  const h = controlled(t, status('novice-before-switch'), { derive: (minimal) => ++count === 1 ? first.promise : receipt(minimal) });
  const old = form(await h.read(), {'config-symbol-scope':'ALL_MARKET'});
  old.get('config-risk-cash-fraction').value = '0.41';
  h.listeners.get('input')({ target: old.get('config-risk-cash-fraction') });
  const pending = action('derive', old);
  h.wire(status('novice-after-switch'));
  const newHtml = await h.read();
  const current = form(newHtml, {'config-symbol-scope':'ALL_MARKET'});
  assert.notEqual(current.section.getAttribute('data-draft-scope'), old.section.getAttribute('data-draft-scope'));
  assert.doesNotMatch(newHtml, /value="0\.41"/);
  await action('preset', old);
  assert.equal(old.get('config-risk-cash-fraction').value, '0.41', 'old helper control no longer applies');
  await action('derive', old);
  assert.equal(h.posts(DERIVE).length, 1, 'old painted form cannot derive for another account');
  first.resolve(receipt(h.posts(DERIVE)[0].body.minimal));
  assert.equal(await pending, null);
  assert.doesNotMatch(renderSetup(getState()), /data-daily-stage="preview"/);

  const checked = await action('derive', current);
  assert.ok(checked);
  const checkedPanel = reviewRoot(renderSetup(getState()));
  const replacement = status('novice-after-switch');
  replacement.account_configuration = { status: 'CONFIGURED', configuration: {
    ...checked.receipt.configuration, schema: SCHEMA, digest: 'saved-from-other-tab', max_cash_fraction: '0.27',
  } };
  h.wire(replacement);
  let html = await h.read();
  assert.match(html, /data-setup-step="3"/);
  assert.doesNotMatch(html, /data-daily-action="confirm"/);
  await action('confirm', checkedPanel);
  assert.equal(h.posts(SAVE).length, 0, 'the obsolete confirmation never reaches configure_account');
  html = renderSetup(getState());
  assert.match(html, /data-act="assemble"/);
  assert.doesNotMatch(html, /data-act="start-app"/);
});

test('saved setup resumes prepare; authoritative readiness and scheduler facts never start from setup', async (t) => {
  const saved = status('novice-saved-account');
  saved.account_configuration = { status: 'CONFIGURED', configuration: {
    ...receipt({}).configuration, schema: SCHEMA, digest: 'saved-config',
  } };
  const h = controlled(t, saved);
  let html = await h.read();
  assert.match(html, /data-setup-step="3"/);
  assert.match(html, /准备不会启动计划、调用团队或下单/);
  assert.deepEqual(h.posts(), []);
  await setupActions.assemble();
  assert.deepEqual(h.posts().map(({ path }) => path), [ASSEMBLE]);
  html = renderSetup(getState());
  assert.match(html, /data-setup-step="4"/);
  assert.match(html, /账户已准备 · 尚未启动/);
  assert.doesNotMatch(html, /启动检查已通过|研究计划运行中|data-act="start-app"/);
  assert.match(html, /账户设置已保存，运行组件已准备/);
  assert.match(html, /连接验证：模型与行情测试回执分别在对应设置页查看/);
  assert.match(html, /当前账户运行条件：待核对/);
  assert.match(html, /data-view="home">返回工作台/);

  const blocked = { ...getState(), application: { mode: 'PAPER', status: 'NOT_READY', reasons: [
    'MODEL_CAPABILITY_NOT_READY', 'REAL_DATA_NOT_READY', 'PAPER_POLICY_NOT_READY',
  ] }, readiness: {} };
  html = renderSetup(blocked);
  assert.match(html, /当前账户运行条件：未通过/);
  for (const [id, href] of [
    ['model', '/settings.html#model-config-title'], ['data', '/settings.html#data-source-title'], ['policy', '#/strategy'],
  ]) {
    const row = html.split(`data-setup-blocker="${id}"`)[1]?.split('</li>')[0];
    assert.ok(row?.includes(`href="${href}"`), id);
  }

  const opened = { ...getState(), stage: 'ENGINEERING_VALIDATION', application: { status: 'READY',
    scheduler_worker: { running: false } }, runtime: {} };
  h.wire(opened);
  html = await h.read();
  assert.match(html, /启动检查已通过/);
  assert.doesNotMatch(html, /研究计划运行中/);
  opened.scheduler = { plan_state: 'ACTIVE', process_state: 'RUNNING' };
  html = await h.read();
  assert.match(html, /后台运行待确认/);
  opened.application.scheduler_worker.running = true;
  html = await h.read();
  assert.match(html, /研究计划运行中/);
  opened.scheduler.emergency_stop = {};
  html = await h.read();
  assert.match(html, /紧急停止/);
  assert.doesNotMatch(html, /研究计划运行中/);
  assert.deepEqual(h.posts().map(({ path }) => path), [ASSEMBLE]);
});
