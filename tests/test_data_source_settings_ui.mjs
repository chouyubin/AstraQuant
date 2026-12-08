import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { accountRunReadinessText } from '../src/aq_next/static/js/terminal/runtime-status.js';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');
const js = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8')
  .replace("new URL(import.meta.url).searchParams.get('surface') === 'setup-data-sources'", 'false')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '');
const formatSource = fs.readFileSync('src/aq_next/static/js/terminal/format.js', 'utf8')
  .replace(/^export\s+/gm, '');

function source(provider_id, overrides = {}) {
  return {
    provider_id,
    research_policy_mode: 'STRICT',
    display_name: provider_id,
    base_url: 'https://example.invalid/api',
    auth_env: '',
    connection_mode: 'http',
    auth_mode: 'none',
    auth_modes: ['none'],
    auth_header: 'X-API-Key',
    timeout: 20,
    capabilities: [],
    data_domains: [],
    delay_label: 'UNKNOWN',
    authority: 'RESEARCH_INPUT_ONLY',
    adapter_status: 'ADAPTER_REQUIRED',
    credential_fields: [],
    credential_configured: {},
    paper_eligibility: 'NOT_QUALIFIED',
    paper_data_eligible: false,
    ...(provider_id === 'IFIND' ? {
      history_protocol: 'cmd_history_quotation',
      history_protocols: ['cmd_history_quotation', 'history_data'],
    } : {}),
    ...overrides,
  };
}

function harness(initialState = null, { controlledReadback = false, providerQuery = '' } = {}) {
  const nodes = new Map();
  const pendingTests = [];
  const saves = [];
  const readbacks = [];
  let refresh;
  class Element {
    constructor(tag = '') {
      this.tag = tag;
      this.value = '';
      this.children = [];
      this.events = {};
      this.textContent = '';
      this.disabled = false;
      this.checked = false;
      this.hidden = false;
      this.parentElement = null;
      this.attributes = {};
      this.dataset = {};
      this.style = {};
    }
    set id(value) { this._id = value; nodes.set(value, this); }
    get id() { return this._id; }
    get options() { return this.children; }
    append(...children) {
      for (const child of children) child.parentElement = this;
      this.children.push(...children);
    }
    replaceChildren(...children) {
      const detach = (element) => {
        for (const child of element.children) detach(child);
        if (nodes.get(element.id) === element) nodes.delete(element.id);
        element.parentElement = null;
      };
      for (const child of this.children) detach(child);
      this.children = [];
      this.append(...children);
    }
    setAttribute(name, value) { this.attributes[name] = String(value); }
    getAttribute(name) { return this.attributes[name] ?? null; }
    addEventListener(type, fn) { (this.events[type] ||= []).push(fn); }
      focus() { this.focused = true; documentObject.activeElement = this; }
    scrollIntoView(options) { this.scrolledIntoView = options; }
    async fire(type) {
      if (type === 'click' && this.disabled) return;
      const event = { target: this, currentTarget: this, preventDefault() {} };
      for (const fn of this.events[type] || []) await fn(event);
      if (this[`on${type}`]) await this[`on${type}`](event);
    }
  }
  for (const [, id] of html.matchAll(/id="([^"]+)"/g)) new Element().id = id;
  const documentObject = {
    activeElement: null,
    getElementById: (id) => nodes.get(id) || null,
    querySelector: () => null,
    createElement: (tag) => new Element(tag),
    createTextNode: (text) => Object.assign(new Element('#text'), { textContent: text }),
    documentElement: { getAttribute: () => 'light' },
  };
  const windowListeners = {};
  const windowObject = {
    location: { href: `http://localhost/settings.html${providerQuery ? `?provider=${providerQuery}` : ''}` },
    addEventListener(type, fn) { windowListeners[type] = fn; },
    ...(controlledReadback ? {
      aqnRefreshWorkbench: (options) => new Promise((resolve, reject) => {
        readbacks.push({
          options,
          resolve(state) {
            // app.js publishes its completed read before resolving callers.
            refresh(state, null);
            resolve(state);
          },
          reject,
        });
      }),
    } : {}),
  };
  const context = {
    console,
    URL,
    AbortController,
    document: documentObject,
    window: windowObject,
    getWorkbench: () => initialState,
    onWorkbenchRefresh: (fn) => { refresh = fn; },
    setTheme() {},
    bindConfiguredHistory: () => ({updateSources() {}}),
    updateDataPluginContext() {},
    accountRunReadinessText, renderRuntimeStatus: () => '', renderBackgroundLifecycleGuidance: () => '',
    setTimeout: () => 1,
    clearTimeout() {},
    newCommandKey: () => 'fixture-command-key',
    listProviderModels: async () => ({}),
    saveModelSettings: async () => ({}),
    testModelSettings: async () => ({}),
    inferenceTestModel: async () => ({}),
    post: (path, payload, options = {}) => new Promise((resolve, reject) => {
      pendingTests.push({ path, payload, signal: options.signal, resolve, reject });
    }),
    saveDataSource: (payload, commandKey) => new Promise((resolve, reject) => {
      saves.push({ payload, commandKey, resolve, reject });
    }),
  };
  vm.createContext(context);
  vm.runInContext(formatSource, context);
  vm.runInContext(js, context);
  return {
    node: (id) => nodes.get(id),
    refresh: (state, error = null) => refresh(state, error),
    pendingTests,
    saves,
    readbacks,
    focusWindow: () => windowListeners.focus?.(),
  };
}

test('blank settings select AKShare ahead of other catalog entries', () => {
  const h = harness();
  h.refresh({data_sources:[source('EFINANCE'),source('TICKFLOW'),source('AKSHARE')]});
  assert.equal(h.node('data-source-provider').value, 'AKSHARE');
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 0);
});

test('open the source bound to this account, preserve explicit selection on refresh, never save on selection', async () => {
  const state = {data_sources: [source('BAOSTOCK'), source('AKSHARE')],
    account_configuration: {status:'CONFIGURED', configuration:{data_binding_id:'AKSHARE',symbols:['002023.SZ']}}};
  const h = harness(state);
  const select = h.node('data-source-provider');
  assert.equal(select.value, 'AKSHARE');
  select.value = 'BAOSTOCK';
  await select.fire('change');
  h.refresh(state);
  assert.equal(select.value, 'BAOSTOCK');
  assert.match(h.node('data-source-current').textContent, /账户已绑定：.*AKSHARE/i);
  assert.match(h.node('data-source-selection').textContent, /当前选择：.*BAOSTOCK/i);
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 0);
});

test('same-origin TickFlow deep link selects provider and keeps Key check local and focused', async () => {
  const tickflow = source('TICKFLOW', {
    base_url: 'https://api.tickflow.org',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    auth_header: 'x-api-key',
    credential_fields: ['api_key'],
    credential_configured: { api_key: false },
    source_revision_status: 'UNSAVED',
  });
  const h = harness({ application: { account_configuration: { model_provider_id: 'llama-cpp' } } }, {
    providerQuery: 'TICKFLOW',
  });
  h.refresh({ data_sources: [source('BAOSTOCK'), tickflow] });
  assert.equal(h.node('data-source-provider').value, 'TICKFLOW');
  assert.equal(h.node('tickflow-source-tools').hidden, false);
  assert.equal(h.node('data-source-credential-api_key').type, 'password');
  assert.equal(h.node('data-source-credential-api_key').focused, true);
  assert.equal(h.node('data-source-credential-api_key').scrolledIntoView.block, 'center');
  assert.equal(h.node('data-source-credential-api_key').scrolledIntoView.inline, 'nearest');
  assert.match(h.node('tickflow-local-model-status').textContent, /已识别本机模型配置/);
  assert.equal(h.node('save-and-check-tickflow').hidden, false);
  assert.equal(h.node('save-and-check-tickflow').disabled, true, 'new TickFlow defaults do not bypass the saved-Key check');
  await h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 0, 'the initial-save path must not bypass TickFlow credential handling');
  assert.match(html, /id="tickflow-registration-url">https:\/\/tickflow\.org\/auth\/register\/<\/span>/);
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 0);
  h.node('data-source-credential-api_key').focus();
  const opening = h.node('open-tickflow-registration').fire('click');
  assert.equal(h.pendingTests[0].path, '/api/workbench/open_tickflow_registration');
  assert.equal(h.pendingTests[0].payload.command_key, 'fixture-command-key');
  h.pendingTests[0].resolve({ status: 'OPENED', registration_url: 'https://tickflow.org/auth/register/' });
  await opening;
  h.focusWindow();
  assert.equal(h.node('data-source-credential-api_key').focused, true);
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 1, 'opening the official registration page does not probe the API');
});

test('TickFlow deep link does not steal focus while its source catalog loads', () => {
  const tickflow = source('TICKFLOW', {
    base_url: 'https://api.tickflow.org',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    auth_header: 'x-api-key',
    credential_fields: ['api_key'],
    credential_configured: { api_key: false },
  });
  const h = harness({ application: { account_configuration: { model_provider_id: 'llama-cpp' } } }, {
    providerQuery: 'TICKFLOW',
  });
  const priorFocus = h.node('model-api-key');
  priorFocus.focus();

  h.refresh({ data_sources: [source('BAOSTOCK'), tickflow] });

  assert.equal(priorFocus.focused, true);
  assert.notEqual(h.node('data-source-credential-api_key').focused, true);
  assert.equal(h.node('data-source-credential-api_key').scrolledIntoView, undefined);
});

test('free history hides credential fields and TickFlow saves without a request until first quote read', async () => {
  const free = source('BAOSTOCK', {auth_mode:'none', auth_modes:['none']});
  const tickflow = source('TICKFLOW', {
    base_url:'https://api.tickflow.org', auth_mode:'api_key_header', auth_modes:['api_key_header'],
    auth_header:'x-api-key', timeout:10, credential_fields:['api_key'],
    credential_configured:{api_key:false},
  });
  const h = harness();
  h.refresh({data_sources:[free,tickflow]});
  h.node('data-source-provider').value = 'BAOSTOCK';
  await h.node('data-source-provider').fire('change');
  assert.equal(h.node('data-source-credential-api_key'), undefined);
  assert.equal(h.node('data-source-credential-note').hidden, true);
  assert.equal(h.node('open-source-history').hidden, false);
  assert.equal(h.node('read-tickflow-sample').hidden, true);
  assert.equal(h.pendingTests.length, 0);
  h.node('data-source-provider').value = 'TICKFLOW';
  await h.node('data-source-provider').fire('change');
  const input = h.node('data-source-credential-api_key');
  assert.equal(input.type, 'password');
  assert.equal(h.node('read-tickflow-sample').disabled, true);
  input.value = 'local-controlled-fixture';
  await input.fire('input');
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1);
  assert.equal(h.pendingTests.length, 0);
  const revision = 'dsr_0123456789abcdef0123456789abcdef';
  const saved = {...tickflow, credential_configured:{api_key:true}, source_revision:revision,
    source_revision_status:'TRACKED'};
  saveResponse(h, [free,saved]);
  await saving;
  assert.match(h.node('data-source-save-status').textContent, /尚未读取行情/);
  assert.equal(h.node('data-source-credential-api_key').value, '');
  assert.equal(h.pendingTests.length, 0);
  const reading = h.node('read-tickflow-sample').fire('click');
  assert.equal(h.pendingTests[0].path, '/api/workbench/test_data_source');
  assert.doesNotMatch(JSON.stringify(h.pendingTests[0].payload), /local-controlled-fixture/);
  h.pendingTests[0].resolve({status:'DATA_AVAILABLE', source_revision:revision,
    source_revision_status:'TRACKED', row_count:3, paper_data_eligible:false, execution_authority:false});
  await reading;
  assert.match(h.node('data-source-test-status').textContent, /DATA_AVAILABLE/);
});

test('one-page TickFlow fake Key save then checks the saved three-symbol batch without resending the Key', async () => {
  const tickflow = source('TICKFLOW', {
    base_url: 'https://api.tickflow.org',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    auth_header: 'x-api-key',
    timeout: 10,
    credential_fields: ['api_key'],
    credential_configured: { api_key: false },
    capabilities: ['realtime_quotes'],
    data_domains: ['intraday_quotes'],
  });
  const h = harness(null, { providerQuery: 'TICKFLOW' });
  h.refresh({ data_sources: [tickflow] });
  const fixtureKey = 'fake-key-only-for-local-ui-test';
  const keyInput = h.node('data-source-credential-api_key');
  keyInput.value = fixtureKey;
  await keyInput.fire('input');
  assert.equal(h.node('save-and-check-tickflow').disabled, false);
  assert.match(html, /id="save-and-check-tickflow"[^>]*>保存 Key 后检查一次<\/button>/);
  assert.match(html, /先将 Key 保存到当前用户的受保护存储，再用已保存值检查一次固定三股/);

  const checking = h.node('save-and-check-tickflow').fire('click');
  assert.equal(h.saves.length, 1);
  assert.equal(h.saves[0].payload.credentials.api_key, fixtureKey);
  const revision = 'dsr_0123456789abcdef0123456789abcdef';
  const saved = source('TICKFLOW', {
    ...tickflow,
    credential_configured: { api_key: true },
    source_revision: revision,
    source_revision_status: 'TRACKED',
  });
  saveResponse(h, [saved]);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.pendingTests.length, 1);
  assert.equal(h.pendingTests[0].path, '/api/workbench/test_data_source');
  assert.equal(h.pendingTests[0].payload.provider_id, 'TICKFLOW');
  assert.doesNotMatch(JSON.stringify(h.pendingTests[0].payload), /fake-key-only-for-local-ui-test/);

  h.pendingTests[0].resolve({
    status: 'DATA_AVAILABLE', row_count: 3, latency_ms: 812,
    source_revision: revision, source_revision_status: 'TRACKED',
    paper_data_eligible: false, execution_authority: false,
    quotes: [
      { symbol: '002023.SZ', status: 'QUOTE_AVAILABLE', price: 7.71, volume: 10, amount: 77.1,
        quote_time: '2026-11-27T01:00:00.000Z', first_received: '2026-11-27T01:00:01.000Z',
        market_session: 'after_market', after_hours_status: 'UNKNOWN', depth_status: 'NOT_REQUESTED',
        depth_authorization: 'UNKNOWN', purpose_authorization: 'UNKNOWN' },
      { symbol: '601899.SH', status: 'QUOTE_AVAILABLE', price: 24.85, volume: 20, amount: 497,
        quote_time: '2026-11-27T01:00:00.000Z', first_received: '2026-11-27T01:00:01.000Z',
        market_session: 'after_market', after_hours_status: 'UNKNOWN', depth_status: 'NOT_REQUESTED',
        depth_authorization: 'UNKNOWN', purpose_authorization: 'UNKNOWN' },
      { symbol: '603992.SH', status: 'QUOTE_AVAILABLE', price: 17.51, volume: 30, amount: 525.3,
        quote_time: '2026-11-27T01:00:00.000Z', first_received: '2026-11-27T01:00:01.000Z',
        market_session: 'after_market', after_hours_status: 'UNKNOWN', depth_status: 'NOT_REQUESTED',
        depth_authorization: 'UNKNOWN', purpose_authorization: 'UNKNOWN' },
    ],
  });
  await checking;
  assert.match(h.node('data-source-save-status').textContent, /已保存/);
  assert.match(h.node('data-source-test-status').textContent, /Key 已保存/);
  assert.match(h.node('data-source-test-status').textContent, /不代表用途授权或 Paper 资格/);
  assert.doesNotMatch(h.node('data-source-test-status').textContent, /Key 已验证/);
  const displayed = textContent(h.node('data-source-list')) + ' ' + h.node('data-source-test-status').textContent;
  for (const value of ['002023.SZ', '601899.SH', '603992.SH', '7.71', 'RAW', 'after_market', '盘后语义未知', '盘口']) {
    assert.ok(displayed.includes(value), `expected safe local display to include ${value}`);
  }
  assert.doesNotMatch(displayed, /fake-key-only-for-local-ui-test/);
  assert.equal(h.saves.length, 1);
  assert.equal(h.pendingTests.length, 1);
});

test('TickFlow failed one-page check says the Key remains saved and how to replace it', async () => {
  const tickflow = source('TICKFLOW', {
    base_url: 'https://api.tickflow.org',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    auth_header: 'x-api-key',
    timeout: 10,
    credential_fields: ['api_key'],
    credential_configured: { api_key: false },
    capabilities: ['realtime_quotes'],
    data_domains: ['intraday_quotes'],
  });
  const h = harness(null, { providerQuery: 'TICKFLOW' });
  h.refresh({ data_sources: [tickflow] });
  h.node('data-source-credential-api_key').value = 'fake-key-for-failure-copy-only';
  await h.node('data-source-credential-api_key').fire('input');

  const checking = h.node('save-and-check-tickflow').fire('click');
  assert.equal(h.saves.length, 1);
  const saved = source('TICKFLOW', {
    ...tickflow,
    credential_configured: { api_key: true },
    source_revision: 'dsr_0123456789abcdef0123456789abcdef',
    source_revision_status: 'TRACKED',
  });
  saveResponse(h, [saved]);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.pendingTests.length, 1);
  assert.equal(h.pendingTests[0].payload.provider_id, 'TICKFLOW');
  assert.doesNotMatch(JSON.stringify(h.pendingTests[0].payload), /fake-key-for-failure-copy-only/);
  h.pendingTests[0].resolve({
    status: 'AUTH_INVALID', http_status: 401, row_count: 0, quotes: [],
    paper_data_eligible: false, execution_authority: false,
  });
  await checking;

  const status = h.node('data-source-test-status').textContent;
  assert.match(h.node('data-source-save-status').textContent, /来源设置及凭据已保存.*尚未读取行情/);
  assert.match(status, /Key 已保存，但本次检查未通过或未确认/);
  assert.match(status, /当前未验证/);
  assert.match(status, /输入替换值后再次点击“保存 Key 后检查一次”/);
  assert.match(status, /AUTH_INVALID/);
  assert.doesNotMatch(status, /fake-key-for-failure-copy-only/);
  assert.doesNotMatch(status, /Key 已验证/);
});

function textContent(node) {
  return [node?.textContent || '', ...(node?.children || []).map(textContent)].join(' ');
}

function saveResponse(h, sources, index = 0) {
  h.saves[index].resolve({ status: 'SAVED', data_sources: sources });
}

test('PERSIST-PRODUCT3 policy reads legacy strict and explicitly saves personal without authority claims', async () => {
  const legacy = source('AKSHARE');
  delete legacy.research_policy_mode;
  const h = harness();
  h.refresh({ data_sources: [legacy] });
  assert.equal(h.node('data-source-research-policy-mode').value, 'STRICT');
  assert.match(textContent(h.node('data-source-list')), /已保存研究模式.*严格模式/);
  assert.match(textContent(h.node('data-source-config-fields')), /本地 Qwen 与模拟盘.*禁止向云端模型发送.*UNKNOWN/);
  h.node('data-source-research-policy-mode').value = 'PERSONAL_LOCAL_RESEARCH';
  await h.node('data-source-research-policy-mode').fire('change');
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 0);
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[0].payload.research_policy_mode, 'PERSONAL_LOCAL_RESEARCH');
  for (const claim of ['research_policy', 'decision_id', 'third_party_rights', 'source_authorization', 'paper_data_eligible']) {
    assert.equal(Object.hasOwn(h.saves[0].payload, claim), false);
  }
  saveResponse(h, [source('AKSHARE', { research_policy_mode: 'PERSONAL_LOCAL_RESEARCH', history_fallback_sources: [] })]);
  await saving;
  assert.match(h.node('data-source-save-status').textContent, /已保存/);
  assert.match(textContent(h.node('data-source-list')), /已保存研究模式.*个人本机研究模式/);
  assert.equal(h.node('data-source-research-policy-mode').value, 'PERSONAL_LOCAL_RESEARCH');
});

test('PERSIST-PRODUCT3 policy refuses malformed modes and incomplete or mismatched save echoes', async () => {
  for (const mode of [null, '', 'READY', { mode: 'PERSONAL_LOCAL_RESEARCH' }]) {
    const h = harness();
    h.refresh({ data_sources: [source('AKSHARE', { research_policy_mode: mode })] });
    assert.match(textContent(h.node('data-source-list')), /模式配置未知/);
    h.node('data-source-timeout').value = '22';
    await h.node('data-source-timeout').fire('input');
    await h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0);
    assert.match(h.node('data-source-save-status').textContent, /研究模式未知或无效/);
  }
  for (const echo of ['absent', 'STRICT', null]) {
    const h = harness();
    h.refresh({ data_sources: [source('AKSHARE')] });
    h.node('data-source-research-policy-mode').value = 'PERSONAL_LOCAL_RESEARCH';
    await h.node('data-source-research-policy-mode').fire('change');
    const saving = h.node('data-source-form').fire('submit');
    const response = source('AKSHARE', { research_policy_mode: echo, history_fallback_sources: [] });
    if (echo === 'absent') delete response.research_policy_mode;
    saveResponse(h, [response]);
    await saving;
    assert.match(h.node('data-source-save-status').textContent, /保存结果未确认/);
    assert.equal(h.node('data-source-research-policy-mode').value, 'PERSONAL_LOCAL_RESEARCH');
    assert.equal(h.node('test-data-source').disabled, true);
  }
});

test('PERSIST-PRODUCT3 policy retains saved personal on ordinary edits and isolates account changes and late saves', async () => {
  const personal = source('AKSHARE', { research_policy_mode: 'PERSONAL_LOCAL_RESEARCH' });
  const h = harness(accountState('a', [personal]));
  h.node('data-source-timeout').value = '24';
  await h.node('data-source-timeout').fire('input');
  h.refresh(accountState('a', [personal]));
  h.node('data-source-auth-mode').value = 'none';
  await h.node('data-source-auth-mode').fire('change');
  assert.equal(h.node('data-source-research-policy-mode').value, 'PERSONAL_LOCAL_RESEARCH');
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[0].payload.research_policy_mode, 'PERSONAL_LOCAL_RESEARCH');
  h.refresh(accountState('b', [source('AKSHARE')]));
  saveResponse(h, [{ ...personal, timeout: 24 }]);
  await saving;
  assert.equal(h.node('data-source-research-policy-mode').value, 'STRICT');
  h.node('data-source-research-policy-mode').value = 'PERSONAL_LOCAL_RESEARCH';
  await h.node('data-source-research-policy-mode').fire('change');
  await h.node('cancel-data-source').fire('click');
  assert.equal(h.node('data-source-research-policy-mode').value, 'STRICT');
  assert.equal(h.pendingTests.length, 0);
});

test('PERSIST-PRODUCT3 policy changes invalidate old connection observations without starting a new probe', async () => {
  const saved = source('BAOSTOCK', { connection_mode: 'sdk', auth_mode: 'sdk_env',
    auth_modes: ['sdk_env'], base_url: 'baostock', adapter_status: 'RESEARCH_ADAPTER_READY' });
  const h = harness();
  h.refresh({ data_sources: [saved] });
  const checking = h.node('test-data-source').fire('click');
  h.refresh({ data_sources: [{ ...saved, research_policy_mode: 'PERSONAL_LOCAL_RESEARCH' }] });
  assert.equal(h.pendingTests[0].signal.aborted, true);
  h.pendingTests[0].resolve({ status: 'DATA_AVAILABLE', row_count: 5, latency_ms: 100 });
  await checking;
  assert.match(h.node('data-source-test-status').textContent, /来源配置已变化/);
  assert.equal(h.pendingTests.length, 1);
  assert.doesNotMatch(textContent(h.node('data-source-list')), /DATA_AVAILABLE/);
});

test('renders only returned providers, prioritizes the first supported sources, and distinguishes Paper status', async () => {
  const h = harness();
  const baostock = source('BAOSTOCK', {
    display_name: 'BaoStock',
    connection_mode: 'sdk',
    auth_mode: 'sdk_env',
    auth_modes: ['sdk_env'],
    adapter_status: 'RESEARCH_ADAPTER_READY',
    capabilities: ['daily_ohlcv_raw'],
    data_domains: ['daily_ohlcv_raw'],
    delay_label: 'HISTORICAL_DAILY_NO_PER_SYMBOL_LIVE_TIME',
  });
  const yahoo = source('YAHOO_FINANCE', { display_name: 'Yahoo Finance' });
  const hithink = source('HITHINK_FINANCE_API', {
    display_name: '同花顺扶摇',
    upstream: 'HITHINK_FUYAO',
    auth_mode: 'bearer',
    auth_modes: ['bearer'],
    credential_fields: ['token'],
    credential_configured: { token: true },
    adapter_status: 'RESEARCH_ADAPTER_PENDING',
  });

  h.refresh({ data_sources: [yahoo, hithink, baostock] });
  h.node('data-source-provider').value = 'HITHINK_FINANCE_API';
  await h.node('data-source-provider').fire('change');

  const cards = h.node('data-source-list').children.filter((child) => child.tag === 'article');
  assert.deepEqual(cards.map((card) => card.children[0].children[0].children[0].textContent), [
    'BaoStock', 'Yahoo Finance', '同花顺扶摇（HiThink）',
  ]);
  const hithinkText = textContent(cards[2]);
  assert.match(hithinkText, /适配器待实现/);
  assert.match(hithinkText, /本机已配置凭据/);
  assert.match(hithinkText, /未获 Paper 数据资格/);
  assert.match(textContent(cards[0]), /仅模块存在状态/);
  assert.match(textContent(cards[0]), /已验证能力：未提供独立的运行能力验证/);
  assert.equal(h.node('data-source-credential-token').value, '', 'saved credentials never prefill secret inputs');
  assert.equal(h.saves.length, 0, 'reading the catalog does not change user configuration');
});

test('edits stay local until save, preserve blank credentials, and repeated submit is ignored', async () => {
  const h = harness();
  const saved = source('HITHINK_FINANCE_API', {
    display_name: '同花顺扶摇',
    base_url: 'https://saved.example/api',
    auth_mode: 'bearer',
    auth_modes: ['bearer'],
    credential_fields: ['token'],
    credential_configured: { token: true },
  });
  h.refresh({ data_sources: [saved] });

  h.node('data-source-base-url').value = 'https://new.example/api';
  await h.node('data-source-base-url').fire('input');
  assert.equal(h.node('test-data-source').disabled, true);
  assert.equal(h.saves.length, 0);

  const firstSubmit = h.node('data-source-form').fire('submit');
  const secondSubmit = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1, 'the in-flight save lock prevents duplicate requests');
  assert.equal(h.saves[0].payload.provider_id, 'HITHINK_FINANCE_API');
  assert.equal(h.saves[0].payload.base_url, 'https://new.example/api');
  assert.equal('credentials' in h.saves[0].payload, false, 'blank credentials preserve protected backend state');
  assert.equal(h.saves[0].commandKey, 'fixture-command-key');

  saveResponse(h, [source('HITHINK_FINANCE_API', {
    display_name: '同花顺扶摇',
    base_url: 'https://new.example/api',
    auth_mode: 'bearer',
    auth_modes: ['bearer'],
    credential_fields: ['token'],
    credential_configured: { token: true },
  })]);
  await Promise.all([firstSubmit, secondSubmit]);
  assert.match(h.node('data-source-save-status').textContent, /来源设置已保存/);
  assert.match(h.node('data-source-save-status').textContent, /Paper 资格未改变/);
  assert.equal(h.node('data-source-credential-token').value, '');
});

test('an unsaved provider can save its defaults once without becoming a dirty draft', async () => {
  const h = harness();
  const initial = source('AKSHARE', { source_revision_status: 'UNSAVED' });
  h.refresh({ data_sources: [initial] });

  assert.equal(h.node('save-data-source').disabled, false);
  assert.equal(h.node('cancel-data-source').disabled, true, 'default values are not marked as a user edit');
  assert.equal(h.node('test-data-source').disabled, true, 'an unsaved catalog default cannot be tested as saved settings');
  assert.equal(h.saves.length, 0);

  const firstSave = h.node('data-source-form').fire('submit');
  const duplicateSave = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1, 'the in-flight save lock prevents a duplicate initial write');
  assert.equal(h.saves[0].payload.provider_id, 'AKSHARE');
  assert.equal(h.saves[0].payload.base_url, initial.base_url);
  assert.equal(h.saves[0].payload.timeout, initial.timeout);
  assert.equal('credentials' in h.saves[0].payload, false);

  saveResponse(h, [source('AKSHARE', {
    history_fallback_sources: [],
    source_revision: 'dsr_0123456789abcdef0123456789abcdef',
    source_revision_status: 'TRACKED',
  })]);
  await Promise.all([firstSave, duplicateSave]);

  assert.equal(h.node('save-data-source').disabled, true, 'the tracked saved binding is unchanged');
  assert.equal(h.node('test-data-source').disabled, false, 'testing is available after the save is confirmed');
  assert.equal(h.saves.length, 1);
});

test('unchanged saved or untracked provider bindings stay disabled without an edit', async () => {
  for (const sourceRevisionStatus of ['TRACKED', 'LEGACY_UNTRACKED', 'EXTERNAL_ENV_UNTRACKED', undefined]) {
    const h = harness();
    h.refresh({ data_sources: [source('AKSHARE', {
      ...(sourceRevisionStatus === undefined ? {} : { source_revision_status: sourceRevisionStatus }),
    })] });

    assert.equal(h.node('save-data-source').disabled, true, `${sourceRevisionStatus || 'unknown'} binding is not an initial save`);
    await h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0, `${sourceRevisionStatus || 'unknown'} binding cannot be rewritten unchanged`);
  }
});

test('cancel restores the last saved draft and probe checks only saved settings with cancellation', async () => {
  const h = harness();
  h.refresh({ data_sources: [source('BAOSTOCK', {
    connection_mode: 'sdk', auth_mode: 'sdk_env', auth_modes: ['sdk_env'],
    base_url: 'baostock', adapter_status: 'RESEARCH_ADAPTER_READY',
  })] });
  h.node('data-source-base-url').value = 'edited-locally';
  await h.node('data-source-base-url').fire('input');
  await h.node('cancel-data-source').fire('click');
  assert.equal(h.node('data-source-base-url').value, 'baostock');
  assert.equal(h.node('test-data-source').disabled, false);

  const firstCheck = h.node('test-data-source').fire('click');
  const duplicateCheck = h.node('test-data-source').fire('click');
  assert.equal(h.pendingTests.length, 1, 'only one probe can be active');
  assert.equal(h.pendingTests[0].path, '/api/workbench/test_data_source');
  assert.equal(h.pendingTests[0].payload.provider_id, 'BAOSTOCK');
  assert.equal(h.pendingTests[0].payload.command_key, 'fixture-command-key');
  assert.equal(h.node('save-data-source').disabled, true);

  await h.node('cancel-data-source-test').fire('click');
  assert.equal(h.pendingTests[0].signal.aborted, true);
  h.pendingTests[0].resolve({ status: 'DATA_AVAILABLE', row_count: 5, latency_ms: 120, paper_data_eligible: false });
  await Promise.all([firstCheck, duplicateCheck]);
  assert.match(h.node('data-source-test-status').textContent, /已取消/);
  assert.match(textContent(h.node('data-source-list')), /未检查/);
});

test('a successful probe reports this sample and latency without claiming verified capability or Paper eligibility', async () => {
  const h = harness();
  h.refresh({ data_sources: [source('YAHOO_FINANCE', {
    display_name: 'Yahoo Finance',
    adapter_status: 'RESEARCH_ADAPTER_READY',
    capabilities: ['daily_ohlcv_raw'],
    data_domains: ['daily_ohlcv_raw'],
    delay_label: 'DELAYED_30_MIN',
  })] });
  const checking = h.node('test-data-source').fire('click');
  h.pendingTests[0].resolve({
    status: 'DATA_AVAILABLE', row_count: 5, latency_ms: 120,
    message: 'fixture-secret-like-provider-detail', paper_data_eligible: true,
  });
  await checking;
  assert.match(h.node('data-source-test-status').textContent, /样例数据/);
  assert.match(h.node('data-source-test-status').textContent, /5/);
  assert.match(h.node('data-source-test-status').textContent, /120 ms/);
  assert.match(textContent(h.node('data-source-list')), /DELAYED_30_MIN|延迟约 30 分钟/);
  assert.match(textContent(h.node('data-source-list')), /未提供独立的运行能力验证/);
  assert.match(textContent(h.node('data-source-list')), /未获 Paper 数据资格/);
  assert.doesNotMatch(textContent(h.node('data-source-list')), /fixture-secret-like-provider-detail/);
});

test('empty and failed catalog states stay explicit and do not enable saving', () => {
  const empty = harness();
  empty.refresh({ data_sources: [] });
  assert.equal(empty.node('data-source-badge').textContent, '目录为空');
  assert.match(textContent(empty.node('data-source-list')), /来源目录为空/);
  assert.equal(empty.node('data-source-form').hidden, true);

  const failed = harness();
  failed.refresh(null, new Error('fixture failure'));
  assert.equal(failed.node('data-source-badge').textContent, '读取失败');
  assert.match(textContent(failed.node('data-source-list')), /读取来源目录失败/);
  assert.equal(failed.node('save-data-source').disabled, true);
});

test('save failures keep drafts and show a sanitized status', async () => {
  const h = harness();
  h.refresh({ data_sources: [source('BAOSTOCK', {
    connection_mode: 'sdk', auth_mode: 'sdk_env', auth_modes: ['sdk_env'], base_url: 'baostock',
  })] });
  h.node('data-source-timeout').value = '21';
  await h.node('data-source-timeout').fire('input');
  const saving = h.node('data-source-form').fire('submit');
  h.saves[0].reject(new Error('secret-like-provider-detail'));
  await saving;
  assert.equal(h.node('data-source-timeout').value, '21');
  assert.match(h.node('data-source-save-status').textContent, /保存结果未确认/);
  assert.doesNotMatch(h.node('data-source-save-status').textContent, /secret-like-provider-detail/);
  assert.equal(h.node('save-data-source').disabled, true, 'an uncertain save requires a directory refresh before retry');
});

// These fixtures follow source_settings.py:HISTORY_FALLBACKS. They exercise
// the production Settings handlers and save DTOs, without reading credentials
// or calling a provider/account service.
const historyFallbacks = {
  EFINANCE: ['AKSHARE', 'TUSHARE'],
  AKSHARE: ['EFINANCE', 'TUSHARE'],
  TUSHARE: ['EFINANCE', 'AKSHARE'],
  IFIND: ['EFINANCE', 'AKSHARE', 'TUSHARE'],
};

function accountState(accountId, sources) {
  return {
    account_setup: { account: { account_id: accountId, initial_cash: '100000.00' } },
    data_sources: sources,
  };
}

function fallbackSlots(h) {
  return [0, 1, 2].map((index) => h.node(`data-source-history-fallback-${index}`)).filter(Boolean);
}

function fallbackValues(h) {
  return fallbackSlots(h).map((select) => select.value).filter(Boolean);
}

async function selectProvider(h, providerId) {
  h.node('data-source-provider').value = providerId;
  await h.node('data-source-provider').fire('change');
  assert.equal(h.node('data-source-provider').value, providerId);
}

async function selectFallback(h, index, providerId) {
  const select = h.node(`data-source-history-fallback-${index}`);
  assert.ok(select, `fallback position ${index + 1} exists`);
  select.value = providerId;
  await select.fire('change');
}

test('history fallback choices follow each primary contract and read saved order without sorting', async () => {
  for (const [primary, allowed] of Object.entries(historyFallbacks)) {
    const savedOrder = [...allowed].reverse();
    const h = harness();
    h.refresh(accountState('account-a', [source(primary, { history_fallback_sources: savedOrder })]));
    assert.equal(h.node('data-source-history-fallbacks').hidden, false);
    assert.equal(fallbackSlots(h).length, allowed.length);
    assert.deepEqual(fallbackValues(h), savedOrder, `${primary} preserves backend priority`);
    for (const select of fallbackSlots(h)) {
      assert.deepEqual(
        new Set(select.options.map((option) => option.value).filter(Boolean)),
        new Set(allowed),
        `${primary} excludes itself and providers outside its daily-history contract`,
      );
    }
    assert.equal(h.saves.length, 0, 'reading a chain does not write settings');
  }
});

test('history fallback selects disable duplicate choices and changing order only marks a local draft', async () => {
  const h = harness();
  h.refresh({ data_sources: [source('EFINANCE', { history_fallback_sources: ['AKSHARE'] })] });
  const first = h.node('data-source-history-fallback-0');
  const second = h.node('data-source-history-fallback-1');
  assert.equal(first.options.find((option) => option.value === 'AKSHARE').disabled, false);
  assert.equal(second.options.find((option) => option.value === 'AKSHARE').disabled, true);
  assert.equal(second.options.find((option) => option.value === 'TUSHARE').disabled, false);
  await selectFallback(h, 1, 'TUSHARE');
  assert.deepEqual(fallbackValues(h), ['AKSHARE', 'TUSHARE']);
  assert.equal(h.node('test-data-source').disabled, true, 'unsaved fallback edits cannot be probed as saved configuration');
  assert.equal(h.node('save-data-source').disabled, false);
  assert.equal(h.saves.length, 0);
});

test('history fallback move and remove controls save the chosen priority and explicit empty list', async () => {
  const h = harness();
  const initial = source('IFIND', { history_fallback_sources: ['TUSHARE', 'EFINANCE', 'AKSHARE'] });
  h.refresh(accountState('account-a', [initial]));
  await h.node('data-source-history-fallback-up-2').fire('click');
  assert.deepEqual(fallbackValues(h), ['TUSHARE', 'AKSHARE', 'EFINANCE']);
  await h.node('data-source-history-fallback-down-0').fire('click');
  assert.deepEqual(fallbackValues(h), ['AKSHARE', 'TUSHARE', 'EFINANCE']);
  await h.node('data-source-history-fallback-remove-1').fire('click');
  assert.deepEqual(fallbackSlots(h).map((select) => select.value), ['AKSHARE', 'EFINANCE', '']);
  await selectFallback(h, 2, 'TUSHARE');
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1);
  assert.equal(h.saves[0].payload.provider_id, 'IFIND');
  assert.deepEqual(Array.from(h.saves[0].payload.history_fallback_sources), ['AKSHARE', 'EFINANCE', 'TUSHARE']);
  saveResponse(h, [source('IFIND', { history_fallback_sources: ['AKSHARE', 'EFINANCE', 'TUSHARE'] })]);
  await saving;
  assert.deepEqual(fallbackValues(h), ['AKSHARE', 'EFINANCE', 'TUSHARE']);
  assert.equal(h.node('save-data-source').disabled, true);

  for (let index = 0; index < 3; index += 1) {
    await h.node('data-source-history-fallback-remove-0').fire('click');
  }
  assert.deepEqual(fallbackValues(h), []);
  const clearing = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 2);
  assert.deepEqual(Array.from(h.saves[1].payload.history_fallback_sources), [], 'empty means explicitly disable this primary fallback chain');
  saveResponse(h, [source('IFIND', { history_fallback_sources: [] })], 1);
  await clearing;
  assert.deepEqual(fallbackValues(h), []);
});

test('fallback saves are scoped to each provider and unsupported primaries omit the field', async () => {
  const h = harness();
  const efinance = source('EFINANCE', { history_fallback_sources: ['AKSHARE'] });
  const akshare = source('AKSHARE', { history_fallback_sources: ['TUSHARE', 'EFINANCE'] });
  const baostock = source('BAOSTOCK', { base_url: 'baostock' });
  h.refresh(accountState('account-a', [efinance, akshare, baostock]));
  await selectProvider(h, 'EFINANCE');
  await selectFallback(h, 0, 'TUSHARE');
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[0].payload.provider_id, 'EFINANCE');
  assert.deepEqual(Array.from(h.saves[0].payload.history_fallback_sources), ['TUSHARE']);
  const updatedEfinance = source('EFINANCE', { history_fallback_sources: ['TUSHARE'] });
  saveResponse(h, [updatedEfinance, akshare, baostock]);
  await saving;

  await selectProvider(h, 'AKSHARE');
  assert.deepEqual(fallbackValues(h), ['TUSHARE', 'EFINANCE'], 'a different primary retains its own chain');
  await h.node('data-source-history-fallback-remove-0').fire('click');
  const savingAkshare = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[1].payload.provider_id, 'AKSHARE');
  assert.deepEqual(Array.from(h.saves[1].payload.history_fallback_sources), ['EFINANCE']);
  saveResponse(h, [updatedEfinance, source('AKSHARE', { history_fallback_sources: ['EFINANCE'] }), baostock], 1);
  await savingAkshare;
  await selectProvider(h, 'EFINANCE');
  assert.deepEqual(fallbackValues(h), ['TUSHARE'], 'saving another primary never replaces this chain');

  await selectProvider(h, 'BAOSTOCK');
  assert.equal(h.node('data-source-history-fallbacks').hidden, true);
  h.node('data-source-timeout').value = '22';
  await h.node('data-source-timeout').fire('input');
  const savingUnsupported = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[2].payload.provider_id, 'BAOSTOCK');
  assert.equal('history_fallback_sources' in h.saves[2].payload, false);
  saveResponse(h, [updatedEfinance, akshare, source('BAOSTOCK', { timeout: 22 })], 2);
  await savingUnsupported;
});

test('same-account refresh and auth rebuild preserve unsaved fallback edits, while cancel restores the latest snapshot', async () => {
  const h = harness();
  const initial = source('EFINANCE', { history_fallback_sources: ['AKSHARE'], auth_modes: ['none', 'bearer'] });
  h.refresh(accountState('account-a', [initial]));
  await selectFallback(h, 0, 'TUSHARE');
  const latest = source('EFINANCE', { history_fallback_sources: ['AKSHARE', 'TUSHARE'], auth_modes: ['none', 'bearer'] });
  h.refresh(accountState('account-a', [latest]));
  assert.deepEqual(fallbackValues(h), ['TUSHARE']);
  h.node('data-source-auth-mode').value = 'bearer';
  await h.node('data-source-auth-mode').fire('change');
  assert.deepEqual(fallbackValues(h), ['TUSHARE'], 'rebuilding authentication fields does not discard the history draft');
  await h.node('cancel-data-source').fire('click');
  assert.deepEqual(fallbackValues(h), ['AKSHARE', 'TUSHARE']);
  assert.equal(h.node('data-source-auth-mode').value, 'none');
  assert.equal(h.saves.length, 0);
});

test('missing legacy fallback field means empty, but explicit invalid saved chains cannot silently save as empty', async () => {
  const legacy = harness();
  legacy.refresh({ data_sources: [source('EFINANCE')] });
  assert.deepEqual(fallbackValues(legacy), []);
  legacy.node('data-source-timeout').value = '21';
  await legacy.node('data-source-timeout').fire('input');
  const saving = legacy.node('data-source-form').fire('submit');
  assert.deepEqual(Array.from(legacy.saves[0].payload.history_fallback_sources), []);
  saveResponse(legacy, [source('EFINANCE', { timeout: 21, history_fallback_sources: [] })]);
  await saving;

  for (const invalid of [['TUSHARE', 'TUSHARE'], ['EFINANCE'], ['IFIND'], 'AKSHARE']) {
    const h = harness();
    h.refresh(accountState('account-a', [source('EFINANCE', { history_fallback_sources: invalid })]));
    h.node('data-source-timeout').value = '21';
    await h.node('data-source-timeout').fire('input');
    await h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0, `invalid saved chain ${JSON.stringify(invalid)} requires correction before any save`);
    assert.match(h.node('data-source-save-status').textContent, /备用|顺序|无效|非法/);
  }
});

test('switching accounts discards unsaved fallback edits even when both accounts use the same provider', async () => {
  const h = harness();
  h.refresh(accountState('account-a', [source('EFINANCE', { history_fallback_sources: ['AKSHARE'] })]));
  await selectFallback(h, 0, 'TUSHARE');
  h.refresh(accountState('account-b', [source('EFINANCE', { history_fallback_sources: ['AKSHARE', 'TUSHARE'] })]));
  assert.deepEqual(fallbackValues(h), ['AKSHARE', 'TUSHARE']);
  assert.equal(h.node('save-data-source').disabled, true);
  assert.equal(h.node('cancel-data-source').disabled, true);
  assert.equal(h.saves.length, 0);
});

for (const lateOutcome of ['success', 'failure']) {
  test(`old-account ${lateOutcome} response cannot overwrite the current fallback draft or release its save lock`, async () => {
    const h = harness();
    h.refresh(accountState('account-a', [source('EFINANCE', { history_fallback_sources: ['AKSHARE'] })]));
    await selectFallback(h, 0, 'TUSHARE');
    const savingA = h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 1);

    h.refresh(accountState('account-b', [source('EFINANCE', { history_fallback_sources: ['TUSHARE'] })]));
    assert.equal(h.node('data-source-history-fallback-0').disabled, false, 'the old account request cannot lock this account editor');
    await selectFallback(h, 0, 'AKSHARE');
    const savingB = h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 2);
    const statusB = h.node('data-source-save-status').textContent;
    if (lateOutcome === 'success') {
      saveResponse(h, [source('EFINANCE', { history_fallback_sources: ['TUSHARE'] })]);
    } else {
      h.saves[0].reject(new Error('late account-a failure'));
    }
    await savingA;
    assert.deepEqual(fallbackValues(h), ['AKSHARE']);
    assert.equal(h.node('data-source-save-status').textContent, statusB);
    assert.equal(h.node('save-data-source').disabled, true);
    assert.equal(h.node('data-source-history-fallback-0').disabled, true);
    await h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 2, 'old finally cannot unlock the current account pending request');

    saveResponse(h, [source('EFINANCE', { history_fallback_sources: ['AKSHARE'] })], 1);
    await savingB;
    assert.deepEqual(fallbackValues(h), ['AKSHARE']);
    assert.equal(h.node('data-source-history-fallback-0').disabled, false);
    assert.match(h.node('data-source-save-status').textContent, /已保存/);
  });
}

test('old polls cannot revert a saved fallback order while the post-mutation readback is pending', async () => {
  const h = harness(null, { controlledReadback: true });
  const oldSource = source('IFIND', { history_fallback_sources: ['EFINANCE', 'AKSHARE', 'TUSHARE'] });
  const oldState = accountState('account-a', [oldSource]);
  h.refresh(oldState);
  await h.node('data-source-history-fallback-down-0').fire('click');
  const newOrder = ['AKSHARE', 'EFINANCE', 'TUSHARE'];
  const saving = h.node('data-source-form').fire('submit');
  h.refresh(oldState);
  assert.deepEqual(fallbackValues(h), newOrder, 'a poll received during the save cannot replace its draft');

  saveResponse(h, [source('IFIND', { history_fallback_sources: newOrder })]);
  await saving;
  assert.equal(h.readbacks.length, 1);
  assert.equal(h.readbacks[0].options.afterMutation, true, 'readback must begin after any old poll finishes');
  h.refresh(oldState);
  assert.deepEqual(fallbackValues(h), newOrder, 'a pre-save poll cannot repaint the accepted order');
  assert.equal(h.node('data-source-history-fallback-0').disabled, false, 'readback does not keep the form locked');

  h.readbacks[0].resolve(accountState('account-a', [source('IFIND', {
    history_fallback_sources: newOrder, timeout: 23,
  })]));
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(fallbackValues(h), newOrder);
  assert.equal(h.node('data-source-timeout').value, '23', 'the completed readback updates the authoritative snapshot');
  assert.equal(h.node('save-data-source').disabled, true);
  assert.equal(h.saves.length, 1);

  // A successful HTTP response is insufficient when its saved chain does
  // not explicitly confirm the submitted order.
  for (const invalidResponse of [
    source('EFINANCE'),
    source('EFINANCE', { history_fallback_sources: ['AKSHARE', 'TUSHARE'] }),
  ]) {
    const invalid = harness(null, { controlledReadback: true });
    invalid.refresh(accountState('account-a', [source('EFINANCE', {
      history_fallback_sources: ['AKSHARE', 'TUSHARE'],
    })]));
    await invalid.node('data-source-history-fallback-down-0').fire('click');
    const unconfirmedSave = invalid.node('data-source-form').fire('submit');
    assert.deepEqual(Array.from(invalid.saves[0].payload.history_fallback_sources), ['TUSHARE', 'AKSHARE']);
    saveResponse(invalid, [invalidResponse]);
    await unconfirmedSave;
    assert.deepEqual(fallbackValues(invalid), ['TUSHARE', 'AKSHARE'], 'an unconfirmed save preserves the submitted draft');
    assert.match(invalid.node('data-source-save-status').textContent, /保存结果未确认/);
    assert.doesNotMatch(invalid.node('data-source-save-status').textContent, /已保存/);
    assert.equal(invalid.node('cancel-data-source').disabled, false);
    assert.equal(invalid.node('save-data-source').disabled, true, 'directory refresh is required before retrying an unconfirmed save');
    assert.equal(invalid.readbacks.length, 0, 'an incomplete or differently ordered save response cannot enter the success readback path');
  }
});

test('new fallback edits remain available and survive the completed post-save readback', async () => {
  const h = harness(null, { controlledReadback: true });
  const oldState = accountState('account-a', [source('EFINANCE', { history_fallback_sources: ['AKSHARE'] })]);
  h.refresh(oldState);
  await selectFallback(h, 0, 'TUSHARE');
  const saving = h.node('data-source-form').fire('submit');
  saveResponse(h, [source('EFINANCE', { history_fallback_sources: ['TUSHARE'] })]);
  await saving;
  assert.equal(h.readbacks.length, 1);
  assert.equal(h.node('data-source-history-fallback-0').disabled, false);

  await selectFallback(h, 0, 'AKSHARE');
  await selectFallback(h, 1, 'TUSHARE');
  const nextDraft = ['AKSHARE', 'TUSHARE'];
  assert.equal(h.node('save-data-source').disabled, false, 'a new edit can be saved while the earlier readback is pending');
  h.refresh(oldState);
  assert.deepEqual(fallbackValues(h), nextDraft);
  h.readbacks[0].resolve(accountState('account-a', [source('EFINANCE', {
    history_fallback_sources: ['TUSHARE'], timeout: 24,
  })]));
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(fallbackValues(h), nextDraft, 'the readback does not overwrite a later unsaved draft');
  assert.equal(h.node('save-data-source').disabled, false);
  assert.equal(h.saves.length, 1, 'new edits remain local until explicitly saved');

  await h.node('cancel-data-source').fire('click');
  assert.deepEqual(fallbackValues(h), ['TUSHARE']);
  assert.equal(h.node('data-source-timeout').value, '24', 'cancel uses the latest readback snapshot, not the older poll');
});

function cninfoSource(overrides = {}) {
  return source('CNINFO', {
    base_url: 'https://www.cninfo.com.cn',
    disclosure_enabled: false,
    disclosure_registration_id: '',
    ...overrides,
  });
}

async function editDisclosure(h, enabled, registrationId) {
  const checkbox = h.node('data-source-disclosure-enabled');
  const registration = h.node('data-source-disclosure-registration-id');
  assert.ok(checkbox, 'CNINFO has its explicit opt-in control');
  assert.ok(registration, 'CNINFO has a host registration reference control');
  checkbox.checked = enabled;
  await checkbox.fire('change');
  registration.value = registrationId;
  await registration.fire('input');
}

test('CNINFO defaults to disabled and preserves enabled empty or valid registration IDs through saving', async () => {
  const h = harness();
  // Older directory snapshots may omit the two newly introduced fields.
  h.refresh(accountState('account-a', [source('CNINFO', { base_url: 'https://www.cninfo.com.cn' })]));
  assert.equal(h.node('data-source-disclosure-enabled').checked, false);
  assert.equal(h.node('data-source-disclosure-registration-id').value, '');
  assert.equal(h.saves.length, 0);

  for (const registrationId of ['', 'Host.CNINFO:Primary_01-v2', 'A'.repeat(160)]) {
    await editDisclosure(h, true, registrationId);
    const saving = h.node('data-source-form').fire('submit');
    const index = h.saves.length - 1;
    assert.ok(index >= 0);
    assert.equal(h.saves[index].payload.provider_id, 'CNINFO');
    assert.equal(h.saves[index].payload.disclosure_enabled, true);
    assert.equal(typeof h.saves[index].payload.disclosure_enabled, 'boolean');
    assert.equal(h.saves[index].payload.disclosure_registration_id, registrationId);
    assert.equal('history_fallback_sources' in h.saves[index].payload, false);
    saveResponse(h, [cninfoSource({ disclosure_enabled: true, disclosure_registration_id: registrationId })], index);
    await saving;
    assert.equal(h.node('data-source-disclosure-enabled').checked, true);
    assert.equal(h.node('data-source-disclosure-registration-id').value, registrationId);
    assert.match(h.node('data-source-save-status').textContent, /已保存/);
    assert.match(textContent(h.node('data-source-list')), /未获 Paper 数据资格/);
  }
  assert.equal(h.saves.length, 3);

  const retainedRegistrationId = h.node('data-source-disclosure-registration-id').value;
  h.node('data-source-disclosure-enabled').checked = false;
  await h.node('data-source-disclosure-enabled').fire('change');
  const disabling = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 4);
  assert.equal(h.saves[3].payload.disclosure_enabled, false);
  assert.equal(h.saves[3].payload.disclosure_registration_id, retainedRegistrationId);
  saveResponse(h, [cninfoSource({
    disclosure_enabled: false, disclosure_registration_id: retainedRegistrationId,
  })], 3);
  await disabling;
  assert.equal(h.node('data-source-disclosure-enabled').checked, false);
  assert.equal(h.node('data-source-disclosure-registration-id').value, retainedRegistrationId);
  assert.match(h.node('data-source-save-status').textContent, /已保存/);
});

test('CNINFO locks its fixed endpoint, omits environment controls, and never sends disclosure fields for other sources', async () => {
  const h = harness();
  const cninfo = cninfoSource();
  const baostock = source('BAOSTOCK');
  h.refresh(accountState('account-a', [cninfo, baostock]));
  await selectProvider(h, 'CNINFO');
  assert.equal(h.node('data-source-base-url').value, 'https://www.cninfo.com.cn');
  assert.equal(h.node('data-source-base-url').readOnly, true);
  assert.equal(h.node('data-source-auth-env'), undefined);
  await editDisclosure(h, true, 'host:cninfo.v1');
  const savingCninfo = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[0].payload.base_url, 'https://www.cninfo.com.cn');
  assert.equal(h.saves[0].payload.auth_env, '');
  saveResponse(h, [cninfoSource({ disclosure_enabled: true, disclosure_registration_id: 'host:cninfo.v1' }), baostock]);
  await savingCninfo;

  await selectProvider(h, 'BAOSTOCK');
  assert.equal(h.node('data-source-disclosure-enabled'), undefined);
  assert.equal(h.node('data-source-disclosure-registration-id'), undefined);
  h.node('data-source-timeout').value = '22';
  await h.node('data-source-timeout').fire('input');
  const savingOther = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 2);
  assert.equal(h.saves[1].payload.provider_id, 'BAOSTOCK');
  assert.equal('disclosure_enabled' in h.saves[1].payload, false);
  assert.equal('disclosure_registration_id' in h.saves[1].payload, false);
  saveResponse(h, [cninfo, source('BAOSTOCK', { timeout: 22 })], 1);
  await savingOther;
});

test('CNINFO refuses explicit wrong catalog types and registration IDs outside the backend grammar', async () => {
  for (const invalidConfig of [
    { disclosure_enabled: 'false' },
    { disclosure_enabled: 1 },
    { disclosure_enabled: null },
    { disclosure_registration_id: 123 },
    { disclosure_registration_id: null },
  ]) {
    const h = harness();
    h.refresh(accountState('account-a', [cninfoSource(invalidConfig)]));
    h.node('data-source-timeout').value = '21';
    await h.node('data-source-timeout').fire('input');
    const submission = h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0, `invalid persisted types cannot be silently coerced: ${JSON.stringify(invalidConfig)}`);
    await submission;
    assert.match(h.node('data-source-save-status').textContent, /公告|登记|注册|配置|无效/);
  }

  for (const registrationId of ['_starts-with-punctuation', 'has space', '含中文', 'A/B', 'A'.repeat(161), 'valid-id\n']) {
    const h = harness();
    h.refresh(accountState('account-a', [cninfoSource()]));
    await editDisclosure(h, true, registrationId);
    const submission = h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0, `registration ID must match the backend contract: ${registrationId}`);
    await submission;
    assert.equal(h.node('data-source-disclosure-registration-id').value, registrationId, 'invalid text remains available for correction');
    assert.match(h.node('data-source-save-status').textContent, /登记|注册|无效|格式/);
  }
});

test('CNINFO incomplete, mistyped or different save responses retain the draft and never claim success', async () => {
  const requestedId = 'host:cninfo.expected';
  for (const responseFields of [
    {},
    { disclosure_enabled: true },
    { disclosure_registration_id: requestedId },
    { disclosure_enabled: 'true', disclosure_registration_id: requestedId },
    { disclosure_enabled: false, disclosure_registration_id: requestedId },
    { disclosure_enabled: true, disclosure_registration_id: 'host:cninfo.other' },
  ]) {
    const h = harness(null, { controlledReadback: true });
    h.refresh(accountState('account-a', [cninfoSource()]));
    await editDisclosure(h, true, requestedId);
    const saving = h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 1);
    saveResponse(h, [source('CNINFO', { base_url: 'https://www.cninfo.com.cn', ...responseFields })]);
    await saving;
    assert.equal(h.node('data-source-disclosure-enabled').checked, true);
    assert.equal(h.node('data-source-disclosure-registration-id').value, requestedId);
    assert.match(h.node('data-source-save-status').textContent, /保存结果未确认/);
    assert.doesNotMatch(h.node('data-source-save-status').textContent, /已保存/);
    assert.equal(h.node('cancel-data-source').disabled, false);
    assert.equal(h.node('save-data-source').disabled, true);
    assert.equal(h.readbacks.length, 0);
  }
});

test('CNINFO polling preserves a local draft while account changes replace it with that account settings', async () => {
  const h = harness();
  h.refresh(accountState('account-a', [cninfoSource({ disclosure_registration_id: 'account-a.saved' })]));
  await editDisclosure(h, true, 'account-a.unsaved');
  h.refresh(accountState('account-a', [cninfoSource({ disclosure_registration_id: 'account-a.new-snapshot' })]));
  assert.equal(h.node('data-source-disclosure-enabled').checked, true);
  assert.equal(h.node('data-source-disclosure-registration-id').value, 'account-a.unsaved');
  assert.equal(h.node('save-data-source').disabled, false);

  h.refresh(accountState('account-b', [cninfoSource({ disclosure_registration_id: 'account-b.saved' })]));
  assert.equal(h.node('data-source-disclosure-enabled').checked, false);
  assert.equal(h.node('data-source-disclosure-registration-id').value, 'account-b.saved');
  assert.equal(h.node('save-data-source').disabled, true);
  assert.equal(h.node('cancel-data-source').disabled, true);
  assert.equal(h.saves.length, 0);
});

test('CNINFO local check displays production registration NOT_READY without claiming source coverage', async () => {
  const h = harness();
  h.refresh(accountState('account-a', [cninfoSource({ disclosure_enabled: true })]));
  const checking = h.node('test-data-source').fire('click');
  assert.equal(h.pendingTests.length, 1);
  assert.equal(h.pendingTests[0].path, '/api/workbench/test_data_source');
  assert.equal(h.pendingTests[0].payload.provider_id, 'CNINFO');
  h.pendingTests[0].resolve({
    status: 'NOT_READY', code: 'CNINFO_PRODUCTION_REGISTRATION_REQUIRED',
    registration_id: '', paper_data_eligible: false,
    message: 'untrusted raw provider response',
  });
  await checking;
  const status = h.node('data-source-test-status').textContent;
  const cards = textContent(h.node('data-source-list'));
  assert.match(status, /NOT_READY/);
  assert.match(status, /登记|注册|宿主/);
  assert.match(cards, /NOT_READY/);
  assert.match(cards, /未获 Paper 数据资格/);
  assert.doesNotMatch(status + cards, /untrusted raw provider response/);
  assert.equal(h.saves.length, 0);
});

function ifindSource(overrides = {}) {
  return source('IFIND', {
    base_url: 'https://quantapi.51ifind.com/api/v1',
    auth_mode: 'access_token', auth_modes: ['access_token', 'refresh_token'],
    credential_fields: ['access_token'], credential_configured: {access_token:true},
    history_fallback_sources: [], ...overrides,
  });
}

async function editIfindProtocol(h, value) {
  h.node('data-source-history-protocol').value = value;
  await h.node('data-source-history-protocol').fire('change');
}

test('IFIND history protocol renders returned choices and legacy default without probing', async () => {
  const h = harness(accountState('account-a', [ifindSource({history_protocols:['history_data', 'cmd_history_quotation']})]));
  assert.deepEqual(h.node('data-source-history-protocol').options.map(item => [item.value, item.textContent]), [
    ['history_data', 'QuantAPI history_data（reqBody协议）'],
    ['cmd_history_quotation', 'QuantAPI 历史行情（旧协议）'],
  ]);
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.equal(h.node('data-source-credential-access_token').value, '');
  assert.match(textContent(h.node('data-source-config-fields')), /NOT_STORED/);
  assert.match(textContent(h.node('data-source-config-fields')), /无需重填已保存凭据/);
  h.refresh(accountState('account-a', [ifindSource({history_protocol:'history_data', history_protocols:['history_data']})]));
  assert.deepEqual(h.node('data-source-history-protocol').options.map(item => item.value), ['history_data']);
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  const legacy = ifindSource();
  delete legacy.history_protocol;
  delete legacy.history_protocols;
  h.refresh(accountState('account-a', [legacy]));
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.deepEqual(h.node('data-source-history-protocol').options.map(item => item.value), ['cmd_history_quotation']);
  assert.equal(h.saves.length, 0);
  assert.equal(h.pendingTests.length, 0);
});

test('IFIND history protocol saves both selections through the real API wrapper without resubmitting credentials', async () => {
  const h = harness(accountState('account-a', [ifindSource()]));
  const apiSource = fs.readFileSync('src/aq_next/static/js/api.js', 'utf8');
  const wrapper = apiSource.match(/export async function saveDataSource\(payload, commandKey\) \{[\s\S]*?\n\}/)?.[0];
  assert.ok(wrapper);
  const posted = [];
  const apiContext = vm.createContext({post:async (path, payload) => { posted.push({path, payload}); }});
  vm.runInContext(wrapper.replace(/^export /, ''), apiContext);
  for (const history_protocol of ['history_data', 'cmd_history_quotation']) {
    await editIfindProtocol(h, history_protocol);
    assert.equal(h.node('data-source-credential-access_token').value, '');
    const saving = h.node('data-source-form').fire('submit');
    const index = h.saves.length - 1;
    const {payload, commandKey} = h.saves[index];
    assert.equal(payload.provider_id, 'IFIND');
    assert.equal(payload.history_protocol, history_protocol);
    assert.equal(payload.base_url, ifindSource().base_url);
    assert.equal(payload.auth_mode, 'access_token');
    assert.equal('credentials' in payload, false);
    assert.equal(h.node('data-source-history-protocol').disabled, true);
    await apiContext.saveDataSource(payload, commandKey);
    assert.equal(posted[index].path, '/api/workbench/save_data_source');
    assert.equal(posted[index].payload.history_protocol, history_protocol);
    assert.equal(posted[index].payload.command_key, commandKey);
    assert.equal('credentials' in posted[index].payload, false);
    saveResponse(h, [ifindSource({history_protocol})], index);
    await saving;
    assert.equal(h.node('data-source-history-protocol').value, history_protocol);
    assert.match(h.node('data-source-save-status').textContent, /已保存/);
    assert.match(textContent(h.node('data-source-list')), /未获 Paper 数据资格/);
  }
  // Only a protocol change must leave a new, not-yet-submitted secret input alone.
  h.node('data-source-credential-access_token').value = 'controlled-unsent-placeholder';
  await editIfindProtocol(h, 'history_data');
  assert.equal(h.node('data-source-credential-access_token').value, 'controlled-unsent-placeholder');
  assert.equal(h.saves.length, 2);
  assert.equal(h.pendingTests.length, 0);
});

test('IFIND history protocol rejects unknown metadata or draft selections and never emits the field for another provider', async () => {
  for (const bad of [
    {history_protocol:'unknown'}, {history_protocol:null}, {history_protocol:3},
    {history_protocols:null}, {history_protocols:[]}, {history_protocols:['unknown']},
    {history_protocols:['cmd_history_quotation', 'unknown']},
    {history_protocols:['cmd_history_quotation', 'cmd_history_quotation']},
    {history_protocol:'history_data', history_protocols:['cmd_history_quotation']},
  ]) {
    const h = harness(accountState('a', [ifindSource(bad)]));
    h.node('data-source-timeout').value = '21';
    await h.node('data-source-timeout').fire('input');
    await h.node('data-source-form').fire('submit');
    assert.equal(h.saves.length, 0);
    assert.equal(h.node('test-data-source').disabled, true);
    assert.match(h.node('data-source-save-status').textContent, /历史行情协议未确认/);
  }
  const h = harness(accountState('a', [ifindSource(), source('BAOSTOCK', {history_protocol:'history_data'})]));
  await selectProvider(h, 'IFIND');
  await editIfindProtocol(h, 'unknown');
  await h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 0);
  assert.match(h.node('data-source-save-status').textContent, /协议/);
  await h.node('cancel-data-source').fire('click');
  await selectProvider(h, 'BAOSTOCK');
  assert.equal(h.node('data-source-history-protocol'), undefined);
  h.node('data-source-timeout').value = '21';
  await h.node('data-source-timeout').fire('input');
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1);
  assert.equal('history_protocol' in h.saves[0].payload, false);
  saveResponse(h, [ifindSource(), source('BAOSTOCK', {timeout:21})]);
  await saving;
  assert.equal(h.pendingTests.length, 0);
});

test('IFIND history protocol requires an exact explicit save echo and retains an unconfirmed draft', async () => {
  for (const bad of [undefined, null, 1, 'cmd_history_quotation', 'unknown']) {
    const h = harness(accountState('a', [ifindSource()]), {controlledReadback:true});
    await editIfindProtocol(h, 'history_data');
    const saving = h.node('data-source-form').fire('submit');
    const returned = ifindSource({history_protocol:bad});
    if (bad === undefined) delete returned.history_protocol;
    saveResponse(h, [returned]);
    await saving;
    assert.equal(h.node('data-source-history-protocol').value, 'history_data');
    assert.match(h.node('data-source-save-status').textContent, /保存结果未确认/);
    assert.doesNotMatch(h.node('data-source-save-status').textContent, /已保存/);
    assert.equal(h.node('cancel-data-source').disabled, false);
    assert.equal(h.node('save-data-source').disabled, true);
    assert.equal(h.readbacks.length, 0);
  }
  const h = harness(accountState('a', [ifindSource()]));
  await editIfindProtocol(h, 'history_data');
  const saving = h.node('data-source-form').fire('submit');
  h.saves[0].reject(new Error('controlled lost response'));
  await saving;
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  assert.match(h.node('data-source-save-status').textContent, /保存结果未确认/);
});

test('IFIND history protocol draft survives polls and auth redraw while account switching ignores late saves', async () => {
  const h = harness(accountState('a', [ifindSource()]));
  await editIfindProtocol(h, 'history_data');
  h.refresh(accountState('a', [ifindSource({timeout:25})]));
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  h.node('data-source-auth-mode').value = 'refresh_token';
  await h.node('data-source-auth-mode').fire('change');
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  await h.node('cancel-data-source').fire('click');
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.equal(h.node('data-source-timeout').value, '25');
  await editIfindProtocol(h, 'history_data');
  const savingA = h.node('data-source-form').fire('submit');
  h.refresh(accountState('b', [ifindSource({history_protocol:'history_data'})]));
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  assert.equal(h.node('data-source-credential-access_token').value, '');
  await editIfindProtocol(h, 'cmd_history_quotation');
  const savingB = h.node('data-source-form').fire('submit');
  saveResponse(h, [ifindSource({history_protocol:'history_data'})], 0);
  await savingA;
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.equal(h.node('save-data-source').disabled, true, 'old account response cannot release the new save lock');
  saveResponse(h, [ifindSource({history_protocol:'cmd_history_quotation'})], 1);
  await savingB;
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.match(h.node('data-source-save-status').textContent, /已保存/);
  assert.equal(h.pendingTests.length, 0);
});

test('IFIND history protocol readback preserves a newer draft and protocol refresh clears an old probe', async () => {
  const h = harness(accountState('a', [ifindSource()]), {controlledReadback:true});
  await editIfindProtocol(h, 'history_data');
  const saving = h.node('data-source-form').fire('submit');
  saveResponse(h, [ifindSource({history_protocol:'history_data'})]);
  await saving;
  assert.equal(h.readbacks.length, 1);
  await editIfindProtocol(h, 'cmd_history_quotation');
  h.readbacks[0].resolve(accountState('a', [ifindSource({history_protocol:'history_data', timeout:24})]));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  await h.node('cancel-data-source').fire('click');
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  assert.equal(h.node('data-source-timeout').value, '24');
  const checking = h.node('test-data-source').fire('click');
  assert.equal(h.pendingTests.length, 1);
  h.pendingTests[0].resolve({status:'HTTP_REACHABLE', row_count:0});
  await checking;
  assert.match(textContent(h.node('data-source-list')), /HTTP_REACHABLE/);
  h.refresh(accountState('a', [ifindSource({history_protocol:'cmd_history_quotation', timeout:24})]));
  assert.equal(h.node('data-source-history-protocol').value, 'cmd_history_quotation');
  assert.doesNotMatch(textContent(h.node('data-source-list')), /HTTP_REACHABLE/);
  assert.equal(h.pendingTests.length, 1, 'a catalog protocol change does not start a connection probe');
});

test('IFIND history protocol cancels an in-flight connection check after a protocol catalog change', async () => {
  const h = harness(accountState('a', [ifindSource()]));
  const checking = h.node('test-data-source').fire('click');
  assert.equal(h.pendingTests.length, 1);
  assert.equal(h.pendingTests[0].signal.aborted, false);
  h.refresh(accountState('a', [ifindSource({history_protocol:'history_data'})]));
  assert.equal(h.node('data-source-history-protocol').value, 'history_data');
  assert.equal(h.pendingTests[0].signal.aborted, true);
  assert.match(h.node('data-source-test-status').textContent, /来源配置已变化/);
  h.pendingTests[0].resolve({status:'HTTP_REACHABLE', row_count:0});
  await checking;
  assert.doesNotMatch(textContent(h.node('data-source-list')), /HTTP_REACHABLE/);
  assert.match(h.node('data-source-test-status').textContent, /来源配置已变化/);
  assert.equal(h.pendingTests.length, 1, 'refresh cancels the old wait without probing the new protocol');
  assert.equal(h.saves.length, 0);
});


test('PingAn probes saved settings, masks the Key, and permits explicit clearing', async () => {
  const pingan = source('PINGAN_SKILL', {
    display_name: '平安证券 AI Skill（行情/主力资金/研报/资讯/热股）',
    base_url: 'https://ai.stock.pingan.com',
    auth_env: 'PINGAN_SKILL_APIKEY',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    credential_fields: ['api_key'],
    credential_configured: { api_key: true },
    source_revision_status: 'TRACKED',
  });
  const h = harness({ data_sources: [source('AKSHARE'), pingan] });
  const select = h.node('data-source-provider');
  assert.match(select.options.find(item => item.value === 'PINGAN_SKILL').textContent, /平安证券 AI Skill/);
  select.value = 'PINGAN_SKILL';
  await select.fire('change');
  const key = h.node('data-source-credential-api_key');
  assert.equal(key.type, 'password');
  assert.equal(key.value, '');
  assert.equal(h.node('data-source-base-url').readOnly, true);
  assert.equal(h.node('data-source-check-options').open, true);
  const checking = h.node('test-data-source').fire('click');
  const probe = h.pendingTests[0];
  assert.equal(probe.path, '/api/workbench/test_data_source');
  assert.equal(probe.payload.provider_id, 'PINGAN_SKILL');
  assert.equal(Object.hasOwn(probe.payload, 'credentials'), false);
  probe.resolve({ status: 'DATA_AVAILABLE', message: '已连通，贵州茅台，现价 1500 元。' });
  await checking;
  assert.match(h.node('data-source-test-status').textContent, /贵州茅台.*1500/);
  const clear = h.node('data-source-clear-pingan-key');
  clear.checked = true;
  await clear.fire('change');
  assert.equal(key.readOnly, true);
  assert.equal(h.node('test-data-source').disabled, true);
  assert.equal(h.node('save-data-source').disabled, false);
  const saving = h.node('data-source-form').fire('submit');
  assert.equal(h.saves[0].payload.clear_credentials, true);
  assert.equal(Object.hasOwn(h.saves[0].payload, 'credentials'), false);
  h.saves[0].resolve({
    status: 'SAVED',
    data_sources: [source('AKSHARE'), { ...pingan, credential_configured: { api_key: false } }],
  });
  await saving;
  assert.equal(h.node('data-source-credential-api_key').value, '');
  assert.equal(h.node('data-source-clear-pingan-key'), undefined);
});


test('PingAn saving a new API Key immediately auto-verifies and shows result', async () => {
  const pingan = source('PINGAN_SKILL', {
    display_name: '平安证券 AI Skill（行情/主力资金/研报/资讯/热股）',
    base_url: 'https://ai.stock.pingan.com',
    auth_env: 'PINGAN_SKILL_APIKEY',
    auth_mode: 'api_key_header',
    auth_modes: ['api_key_header'],
    credential_fields: ['api_key'],
    credential_configured: { api_key: false },
    source_revision_status: 'UNSAVED',
    verified: false,
  });
  const h = harness({ data_sources: [source('AKSHARE'), pingan] });
  const select = h.node('data-source-provider');
  select.value = 'PINGAN_SKILL';
  await select.fire('change');
  const key = h.node('data-source-credential-api_key');
  key.value = 'new-live-pingan-key';
  await key.fire('input');
  assert.equal(h.node('save-data-source').textContent, '保存并验证连通性');
  const submit = h.node('data-source-form').fire('submit');
  assert.equal(h.saves.length, 1);
  assert.equal(h.saves[0].payload.credentials.api_key, 'new-live-pingan-key');
  h.saves[0].resolve({
    status: 'SAVED',
    data_sources: [source('AKSHARE'), {
      ...pingan,
      source_revision: 'dsr_' + 'b'.repeat(32),
      source_revision_status: 'TRACKED',
      credential_configured: { api_key: true },
    }],
  });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.pendingTests.length, 1);
  assert.equal(h.pendingTests[0].payload.provider_id, 'PINGAN_SKILL');
  h.pendingTests[0].resolve({
    status: 'DATA_AVAILABLE',
    verified: true,
    message: '已连通，贵州茅台，现价 1532.88 元。',
    quotes: [{ symbol: '600519.SH', name: '贵州茅台', price: 1532.88 }],
    latency_ms: 145,
  });
  await submit;
  assert.match(h.node('data-source-save-status').textContent, /已保存并通过验证/);
  assert.match(h.node('data-source-test-status').textContent, /贵州茅台.*1532\.88.*优先调用已生效/);
  assert.match(h.node('data-source-pingan-verify-hint').textContent, /已保存 API Key 并通过连通性验证/);
});
