import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';

const projectRoot = process.env.AQN_PROJECT_ROOT || process.cwd();
const htmlPath = process.env.AQN_SETTINGS_HTML_PATH || path.join(projectRoot, 'src/aq_next/static/settings.html');
const jsPath = process.env.AQN_SETTINGS_JS_PATH || path.join(projectRoot, 'src/aq_next/static/js/pages/settings.js');
const html = fs.readFileSync(htmlPath, 'utf8');
const js = fs.readFileSync(jsPath, 'utf8')
  .replace("new URL(import.meta.url).searchParams.get('surface') === 'setup-data-sources'", 'false')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '');
const formatSource = fs.readFileSync(path.join(projectRoot, 'src/aq_next/static/js/terminal/format.js'), 'utf8')
  .replace(/^export\s+/gm, '');
function harness({refreshWorkbench} = {}) {
  const nodes = new Map(); const timers = new Map(); let timerId = 0; let refresh;
  const pending = []; const modelSaves = [];
  class Element {
    constructor(tag = '') { this.tag = tag; this.value = ''; this.children = []; this.events = {}; this.textContent = ''; this.checked = false; this.disabled = false; this.hidden = false; this.dataset = {}; this.style = {}; this.parentNode = null; }
    set id(value) { this._id = value; nodes.set(value, this); }
    get id() { return this._id; }
    get options() { return this.children; }
    append(...children) { for (const child of children) { child.parentNode = this; this.children.push(child); } }
    replaceChildren(...children) { for (const child of this.children) child.parentNode = null; this.children = []; this.append(...children); }
    addEventListener(type, fn) { (this.events[type] ||= []).push(fn); }
    matches(selector) {
      const tag = selector.match(/^[a-z][a-z0-9-]*/i)?.[0];
      if (tag && this.tag !== tag) return false;
      const attributes = [...selector.matchAll(/\[data-([a-z0-9-]+)(?:="([^"]*)")?\]/gi)];
      return attributes.every(([, rawName, expected]) => {
        const name = rawName.replace(/-([a-z])/g, (_match, letter) => letter.toUpperCase());
        return Object.prototype.hasOwnProperty.call(this.dataset, name)
          && (expected === undefined || String(this.dataset[name]) === expected);
      });
    }
    descendants() {
      const result = [];
      const visit = node => { for (const child of node.children) { result.push(child); visit(child); } };
      visit(this);
      return result;
    }
    querySelector(selector) { return this.descendants().find(node => node.matches(selector)) || null; }
    querySelectorAll(selector) { return this.descendants().filter(node => node.matches(selector)); }
    closest(selector) { for (let node = this; node; node = node.parentNode) if (node.matches(selector)) return node; return null; }
    async fire(type) {
      const event = {type, target:this, currentTarget:this, defaultPrevented:false, preventDefault() { this.defaultPrevented = true; }};
      for (let node = this; node; node = node.parentNode) {
        event.currentTarget = node;
        for (const fn of node.events[type] || []) await fn(event);
        if (node[`on${type}`]) await node[`on${type}`](event);
      }
      return event;
    }
  }
  for (const [, id] of html.matchAll(/id="([^"]+)"/g)) { const node = new Element(); node.id = id; }
  const context = { console, URL, AbortController, document: {getElementById: id => nodes.get(id) || null, querySelector: () => null, createElement: tag => new Element(tag), createTextNode: text => { const node = new Element('#text'); node.textContent = String(text); return node; }, documentElement: {getAttribute: () => 'light'}},
    window: {aqnRefreshWorkbench: refreshWorkbench}, getWorkbench: () => null, onWorkbenchRefresh: fn => { refresh = fn; }, setTheme() {},
    bindConfiguredHistory: () => ({updateSources() {}}), updateDataPluginContext() {},
    renderRuntimeStatus: () => '', renderBackgroundLifecycleGuidance: () => '',
    setTimeout: (fn, ms) => { timers.set(++timerId, {fn, ms}); return timerId; }, clearTimeout: id => timers.delete(id),
    newCommandKey: () => 'test-command', listProviderModels: (payload, options = {}) => new Promise((resolve, reject) => pending.push({payload, signal: options.signal, resolve, reject})),
    saveModelSettings: payload => new Promise((resolve, reject) => modelSaves.push({payload, resolve, reject})),
    testModelSettings: async () => ({}), inferenceTestModel: async () => ({}),
  };
  vm.createContext(context); vm.runInContext(formatSource, context); vm.runInContext(js, context);
  const node = id => nodes.get(id);
  const fill = () => { for (const [id, value] of Object.entries({'model-service':'custom-openai','model-base-url':'http://127.0.0.1:1234/v1','model-protocol':'openai-chat-completions','model-deployment':'USER_CONFIGURED_LOCAL','model-timeout':'30','model-api-key-ref':'MODEL_KEY','model-deep-model':'alpha','model-quick-model':'beta'})) node(id).value = value; };
  fill();
  return {node, pending, modelSaves, refresh: (...args) => refresh(...args), flushTimers: async () => { const fns = [...timers.values()]; timers.clear(); return fns.map(({fn}) => fn()); }};
}
const directory = () => ({status:'MODELS_LISTED',count:2,model_details:[{id:'alpha',context_window:32768},{id:'beta',context_window:131072}]});
const modelSettings = (overrides = {}) => ({
  provider_type:'openai-compatible',base_url:'https://models.example/v1',protocol:'openai-chat-completions',
  deployment:'USER_CONFIGURED_REMOTE',compatibility_profile:'openai-compatible',display_name:'Fixture',
  quick_model:'quick-old',deep_model:'quick-old',api_key_set:false,api_key_ref:'AQN_MODEL_API_KEY',
  reasoning_effort:null,timeout:30,max_retries:0,max_output_tokens:512,max_input_bytes:64000,
  budget_max_calls:16,budget_total_units:'16',budget_max_request_units:'1',enabled:false,...overrides,
});
function resolveModelSave(h, index = 0, apiKeySet = false) {
  const call = h.modelSaves[index]; const result = {...call.payload, api_key_set:apiKeySet || Boolean(call.payload.api_key)};
  delete result.api_key; call.resolve({status:'SAVED',config:result});
}
const teamRoleIds = ['market_analyst','fundamental_analyst','news_announcement_analyst','counter_reviewer','synthesizer'];
const teamConfig = (marketRole = {}) => ({
  schema:'AQN-TEAM-MODEL-CONFIG/1',
  roles:teamRoleIds.map(role_id => ({role_id,override:null,fallbacks:[],...(role_id === 'market_analyst' ? marketRole : {})})),
});

test('changing endpoint invalidates stale directory and reloads the local target', async () => {
  const h = harness(); const first = h.node('fetch-models').fire('click');
  h.node('model-base-url').value = 'http://127.0.0.1:1235/v1';
  await h.node('model-base-url').fire('input');
  h.pending[0].resolve(directory()); await first;
  assert.equal(h.node('model-model-choice').children.length, 1);
  const [second] = await h.flushTimers();
  assert.equal(h.pending[1].payload.base_url, 'http://127.0.0.1:1235/v1');
  h.pending[1].resolve(directory()); await second; await Promise.resolve(); await Promise.resolve();
  assert.equal(h.node('model-model-choice').children.length, 3);
  assert.equal(h.node('fetch-models').disabled, false);
});

test('the one catalog selector fills the default model and shows reported context', async () => {
  const h = harness(); const pending = h.node('fetch-models').fire('click'); h.pending[0].resolve(directory()); await pending;
  h.node('model-model-choice').value = 'beta'; await h.node('model-model-choice').fire('change');
  assert.equal(h.node('model-deep-model').value, 'alpha'); assert.equal(h.node('model-quick-model').value, 'beta');
  assert.match(h.node('model-context-status').textContent, /131,072 tokens/);
});

test('model drafts survive same-account refresh and clear at an account boundary', async () => {
  const h = harness();
  const snapshot = (accountId, maxOutputTokens) => ({
    account_setup: {account: {account_id: accountId}},
    model_settings: modelSettings({max_output_tokens: maxOutputTokens, enabled: false}),
    data_sources: [],
  });
  h.refresh(snapshot('account-a', 128));
  assert.equal(h.node('model-output').value, 128);
  h.node('model-output').value = '4096';
  h.node('model-enabled').checked = true;
  await h.node('model-form').fire('input');
  h.refresh(snapshot('account-a', 128));
  assert.equal(h.node('model-output').value, '4096');
  assert.equal(h.node('model-enabled').checked, true);
  h.refresh(snapshot('account-b', 256));
  assert.equal(h.node('model-output').value, 256);
  assert.equal(h.node('model-enabled').checked, false);
});

test('refresh keeps an explicitly saved legacy output cap', () => {
  const h = harness();
  h.refresh({model_settings:{base_url:'https://saved.example',max_output_tokens:128,enabled:false},data_sources:[]});
  assert.equal(h.node('model-output').value, 128);
});

test('settings page exposes approved data-source controls and isolates Paper qualification', () => {
  for (const id of ['model-calls', 'model-budget-total', 'model-budget-request']) {
    assert.equal(html.includes(`id="${id}"`), false, `${id} is not a user-facing control`);
  }
  for (const id of ['data-source-list', 'data-source-provider', 'data-source-form', 'save-data-source', 'test-data-source']) {
    assert.equal(html.includes(`id="${id}"`), true, `${id} is an approved data-source control`);
  }
  assert.doesNotMatch(html, /模型预算/);
  const paperQualification = js.match(/function dataSourcePaperText\(source\) \{[\s\S]*?\n\}/)?.[0];
  assert.ok(paperQualification, 'Paper qualification has a dedicated presentation boundary');
  assert.match(paperQualification, /paper_data_eligible === false/);
  assert.match(paperQualification, /paper_data_eligible === true && source\?\.paper_eligibility === 'QUALIFIED'/);
  assert.doesNotMatch(paperQualification, /dataSourceProbeResults|probe\.status|DATA_AVAILABLE/);
  assert.match(js, /sourceInfoLine\('[^']*', dataSourcePaperText\(source\)\)/, 'source cards render Paper qualification independently');
});

test('connection editors start collapsed with a model list before manual ID', () => {
  for (const id of ['data-source-editor', 'model-service-editor', 'model-manual-id', 'model-address-options', 'model-key-field', 'model-capacity-details', 'data-source-history-fallback-editor']) {
    const opener = html.match(new RegExp(`<details[^>]*id="${id}"[^>]*>`))?.[0];
    assert.ok(opener, `${id} uses an accessible disclosure`);
    assert.doesNotMatch(opener, /\sopen(?:\s|>)/);
  }
  assert.ok(html.indexOf('id="model-model-choice"') < html.indexOf('id="model-quick-model"'));
  assert.match(html, /<input id="model-api-key"[^>]*type="password"/);
});

test('role override edits save only the changed role fields and do not expose secrets', async () => {
  const h = harness();
  h.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
  const list = h.node('team-model-role-list');
  const toggle = list.querySelector('[data-team-model-override="market_analyst"]');
  assert.ok(toggle, 'the market analyst role exposes an override control');
  toggle.checked = true; await toggle.fire('change');
  const model = list.querySelector('[data-team-model-role="market_analyst"][data-team-model-route-kind="primary"][data-team-model-route-index="0"][data-team-model-field="model_id"]');
  assert.ok(model, 'the role override exposes a model field');
  model.value = 'analyst-model'; await model.fire('input');
  assert.match(h.node('team-model-config-status').textContent, /角色配置有未保存更改/);
  assert.match(list.querySelector('[data-team-model-readiness="market_analyst"]').textContent, /实际调用能力未核验/);
  const saving = h.node('model-form').fire('submit');
  const config = h.modelSaves[0].payload.team_model_config;
  assert.equal(config.schema, 'AQN-TEAM-MODEL-CONFIG/1');
  assert.deepEqual(JSON.parse(JSON.stringify(config.roles.map(role => role.role_id))), teamRoleIds);
  assert.deepEqual(JSON.parse(JSON.stringify(config.roles[0].override)), {model_id:'analyst-model'});
  assert.deepEqual(JSON.parse(JSON.stringify(config.roles[0].fallbacks)), []);
  assert.doesNotMatch(JSON.stringify(config), /api_key|secret|fixture-new-key/i);
  resolveModelSave(h); await saving;
});

test('fallback route controls preserve the explicitly selected order on save', async () => {
  const first = {provider_type:'openai-compatible',base_url:'https://fallback-one.example/v1',protocol:'openai-chat-completions',deployment:'USER_CONFIGURED_REMOTE',credential_ref:'MODEL_KEY',model_id:'fallback-one'};
  const second = {provider_type:'openai-compatible',base_url:'https://fallback-two.example/v1',protocol:'openai-chat-completions',deployment:'USER_CONFIGURED_REMOTE',credential_ref:'MODEL_KEY',model_id:'fallback-two'};
  const h = harness();
  h.refresh({model_settings:modelSettings({team_model_config:teamConfig({fallbacks:[first,second]}),team_model_config_saved:true}),data_sources:[],resource_gaps:[]});
  const list = h.node('team-model-role-list');
  const fallbackCards = list.querySelectorAll('[data-team-model-fallback="market_analyst"]');
  assert.equal(fallbackCards.length, 2);
  const moveUp = fallbackCards[1].querySelector('[data-team-model-action="up"]');
  await moveUp.fire('click');
  const saving = h.node('model-form').fire('submit');
  const savedFallbacks = h.modelSaves[0].payload.team_model_config.roles[0].fallbacks;
  assert.deepEqual(JSON.parse(JSON.stringify(savedFallbacks.map(route => route.model_id))), ['fallback-two','fallback-one']);
  resolveModelSave(h); await saving;
});

test('fallback policy and manual price estimates save explicitly', async () => {
  const h = harness();
  h.refresh({model_settings:modelSettings({
    team_model_config:teamConfig(), team_model_config_saved:true,
  }),data_sources:[],resource_gaps:[]});
  const list = h.node('team-model-role-list');
  const override = list.querySelector('[data-team-model-override="market_analyst"]');
  override.checked = true; await override.fire('change');
  const manualPrice = list.querySelector('[data-team-model-role="market_analyst"][data-team-model-route-kind="primary"][data-team-model-route-index="0"][data-team-model-field="manual_price_per_million_usd"]');
  assert.ok(manualPrice, 'manual estimates have a per-route input');
  manualPrice.value = '4.25'; await manualPrice.fire('input');
  h.node('model-fallback-mode').value = 'RESTRICTED';
  await h.node('model-fallback-mode').fire('change');
  h.node('model-fallback-price-cap').value = '5';
  await h.node('model-fallback-price-cap').fire('input');
  h.node('model-fallback-allowlist').value = 'model-a\nmodel-b';
  await h.node('model-fallback-allowlist').fire('input');

  const saving = h.node('model-form').fire('submit');
  const config = h.modelSaves[0].payload.team_model_config;
  assert.deepEqual(JSON.parse(JSON.stringify(config.fallback_policy)), {
    mode:'RESTRICTED', allowed_models:['model-a','model-b'], max_price_per_million_usd:5,
  });
  assert.equal(config.roles[0].override.manual_price_per_million_usd, 4.25);
  assert.match(html, /估算/);
  assert.match(html, /未知价格/);
  resolveModelSave(h); await saving;
});

test('settings status clarifies preset metadata and keeps source details redacted', () => {
  const h = harness();
  const privateValues = [
    'https://private-source.example/v1',
    'PRIVATE_MODEL_ID',
    'PRIVATE_CREDENTIAL_MARKER',
    'PRIVATE_PROVIDER_IDENTIFIER',
    'PRIVATE_RAW_ERROR_MARKER',
  ];
  h.refresh({
    model_settings: modelSettings(), data_sources: [], resource_gaps: [],
    model_data_status: {
      scope: 'LOCAL_CONFIGURATION_SNAPSHOT',
      model: {
        configuration_status: 'CONFIGURED', enabled: true, credential_present: true,
        connection_status: 'NOT_CHECKED', qualification_status: 'NOT_ASSESSED', ready: false,
        base_url: privateValues[0], model_id: privateValues[1], api_key: privateValues[2], raw_error: privateValues[4],
      },
      data: {
        snapshot_status: 'PRESENT', truncation_status: 'TRUNCATED',
        provider_count: 32, configuration_present_count: 32,
        qualification_status: 'NOT_ASSESSED', ready: false,
        sources: [{
          provider_kind: 'CUSTOM', provider_id: privateValues[3], base_url: privateValues[0],
          credential: privateValues[2], raw_error: privateValues[4],
        }],
      },
    },
  });

  const rendered = h.node('model-data-status').textContent;
  assert.match(rendered, /模型配置：配置字段完整/);
  assert.match(rendered, /凭据配置：已配置/);
  assert.match(rendered, /数据源：32 项来源元数据，其中 32 项带本地配置字段/);
  assert.match(rendered, /仅显示前 32 项，来源列表不完整/);
  assert.match(rendered, /连接未检查，资格未评估/);
  assert.match(rendered, /来源列表可能包含内置预设元数据/);
  assert.match(rendered, /即使字段齐全也不代表用户已保存来源配置或来源可用/);
  assert.match(rendered, /当前不就绪/);
  for (const value of privateValues) {
    assert.equal(rendered.includes(value), false, `status display excludes ${value}`);
  }
});

test('settings usage readout shows only explicit policies, actual calls, null unknown cost, and TEST limits', () => {
  const h = harness();
  h.refresh({
    model_settings: modelSettings(), data_sources: [], resource_gaps: [],
    model_data_status: {scope:'LOCAL_CONFIGURATION_SNAPSHOT',model:{configuration_status:'CONFIGURED'},data:{snapshot_status:'PRESENT',provider_count:0,configuration_present_count:0}},
    model_budget: {
      status:'TRACKING', limit_policy:'UNLIMITED', consumption_policy:'UNLIMITED', active:true,
      used_calls:17, unknown_cost_calls:4, actual_cost_total:null, fee_status:'UNKNOWN', execution_authority:false,
    },
    validation: {budget:{limit_origin:'TEST_CALL',max_calls:10,used_calls:3,remaining_calls:7,active:true}},
  });
  const rendered = h.node('model-data-status').textContent;
  assert.match(rendered, /MODEL：累计政策 UNLIMITED；状态记录中；已记录 17 次；未知成本 4 次；费用未知（null）/);
  assert.match(rendered, /DATA：未知（当前工作台未提供用量状态）/);
  assert.match(rendered, /TEST：受控 LIMITED；状态活动状态已确认；已用 3 \/ 10 次，剩余 7 次/);
  assert.match(rendered, /供应商额度、撤销和单请求容量仍独立生效/);
  assert.doesNotMatch(rendered, /DATA：累计政策 UNLIMITED/);
  assert.doesNotMatch(rendered, /费用未知（null）(?:元|人民币|CNY)/);
});

test('settings usage readout keeps revoked and conflicting or missing policy states unknown', () => {
  const h = harness();
  h.refresh({
    model_settings: modelSettings(), data_sources: [], resource_gaps: [],
    model_data_status: null,
    model_budget: {
      status:'REVOKED', limit_policy:'UNLIMITED', consumption_policy:'LIMITED', active:false,
      used_calls:5, actual_cost_total:null, execution_authority:false,
    },
    data_budget: {status:'TRACKING',active:true,used_calls:2,actual_cost_total:null},
    validation: {budget:{limit_origin:'UNBOUNDED',used_calls:0}},
  });
  const rendered = h.node('model-data-status').textContent;
  assert.match(rendered, /MODEL：累计政策 未知；状态已撤销（REVOKED）；已记录 5 次；费用未知（null）/);
  assert.match(rendered, /DATA：累计政策 未知；状态记录中；已记录 2 次/);
  assert.match(rendered, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
  assert.doesNotMatch(rendered, /模型配置：/);
  assert.doesNotMatch(rendered, /累计政策 UNLIMITED/);
});

test('saving model settings omits retired budget values from old configurations', async () => {
  const h = harness();
  const saved = modelSettings({budget_max_calls:37, budget_total_units:'84', budget_max_request_units:'4'});
  h.refresh({model_settings:saved, data_sources:[], resource_gaps:[]});
  h.node('model-quick-model').value = 'next-model';
  await h.node('model-form').fire('input');
  const saving = h.node('model-form').fire('submit');
  const payload = h.modelSaves[0].payload;
  for (const field of ['budget_max_calls', 'budget_total_units', 'budget_max_request_units']) assert.equal(field in payload, false);
  resolveModelSave(h); await saving;
});
test('new three-field model setup saves quick as default and keeps deep following by default', async () => {
  const h = harness();
  h.refresh({model_settings:modelSettings({provider_type:'offline-demo',deployment:'OFFLINE',base_url:'',quick_model:'',deep_model:'',api_key_set:false}),data_sources:[],resource_gaps:[]});
  assert.equal(h.node('model-service').value, 'unconfigured');
  assert.equal(h.node('model-quick-model').value, '');
  h.node('model-service').value = 'local-openai'; await h.node('model-service').fire('change');
  assert.equal(h.node('model-base-url').value, '');
  h.node('model-base-url').value = 'http://127.0.0.1:9999/v1'; await h.node('model-base-url').fire('input');
  h.node('model-api-key').value = 'fixture-new-key'; await h.node('model-api-key').fire('input');
  h.node('model-quick-model').value = 'local-model'; await h.node('model-quick-model').fire('input');
  const saving = h.node('model-form').fire('submit');
  const payload = h.modelSaves[0].payload;
  assert.equal(payload.base_url,'http://127.0.0.1:9999/v1');
  assert.equal(payload.api_key,'fixture-new-key');
  assert.equal(payload.quick_model,'local-model'); assert.equal(payload.deep_model,'local-model');
  assert.equal(payload.max_output_tokens,512); assert.equal(payload.max_input_bytes,64000);
  assert.equal(h.pending.length,0,'saving does not call the model directory');
  resolveModelSave(h,0,true); await saving;
  const saveStatus = h.node('model-save-status').textContent;
  assert.match(saveStatus,/默认模型 local-model/);
  assert.doesNotMatch(saveStatus,/fixture-new-key|https?:\/\/|PRIVATE_/i);
  assert.equal(h.node('model-quick-model').value,'local-model');
  const inheritedRole = h.node('team-model-role-list').querySelector('[data-team-model-role-card="market_analyst"]');
  const inheritedModel = inheritedRole.querySelector('[data-team-model-role="market_analyst"][data-team-model-route-kind="primary"][data-team-model-field="model_id"]');
  assert.equal(inheritedModel.value,'local-model','role inheritance follows the saved global default');
  assert.equal(inheritedRole.querySelector('fieldset').disabled,true,'inherited route remains read-only');
  assert.equal(h.node('model-api-key').value,'');
});

test('each local service preset is opt-in and preserves an editable endpoint and manual model ID', async () => {
  for (const [service, port] of [['lm-studio',1234], ['ollama',11434], ['llama-cpp',8080]]) {
    const h = harness();
    h.refresh({model_settings:modelSettings({provider_type:'offline-demo',deployment:'OFFLINE',
      base_url:'',quick_model:'',deep_model:''}),data_sources:[]});
    assert.equal(h.node('model-service').value, 'unconfigured');
    assert.equal(h.node('model-base-url').value, '');
    h.node('model-service').value = service;
    await h.node('model-service').fire('change');
    assert.equal(h.node('model-base-url').value, `http://127.0.0.1:${port}/v1`);
    assert.equal(h.node('model-base-url').hidden, false);
    assert.equal(h.node('model-address-options').open, true);
    assert.equal(h.node('model-key-disclosure').hidden, false);
    h.node('model-base-url').value = `http://127.0.0.1:${port + 1}/v1`;
    await h.node('model-base-url').fire('input');
    h.node('model-quick-model').value = 'my-local-model';
    await h.node('model-quick-model').fire('input');
    const save = h.node('model-form').fire('submit');
    assert.equal(h.modelSaves[0].payload.base_url, `http://127.0.0.1:${port + 1}/v1`);
    assert.equal(h.modelSaves[0].payload.protocol, 'openai-chat-completions');
    assert.equal(h.modelSaves[0].payload.deployment, 'USER_CONFIGURED_LOCAL');
    assert.equal(h.modelSaves[0].payload.quick_model, 'my-local-model');
    assert.equal(h.modelSaves[0].payload.api_key, '');
    assert.equal(h.pending.length, 0);
    resolveModelSave(h);
    await save;
  }
});

test('native provider selections bind their protocol, endpoint, and saved route identity', async () => {
  for (const [service, provider, protocol, baseUrl, profile] of [
    ['anthropic', 'anthropic', 'anthropic-messages', 'https://api.anthropic.com/v1', 'anthropic-messages-native'],
    ['google-gemini', 'google-gemini', 'google-gemini-generate-content', 'https://generativelanguage.googleapis.com/v1beta', 'google-gemini-native'],
  ]) {
    const h = harness();
    h.refresh({model_settings:modelSettings({api_key_set:true}),data_sources:[],resource_gaps:[]});
    h.node('model-api-key').value = 'stale-target-key';
    h.node('model-service').value = service;
    await h.node('model-service').fire('change');
    assert.equal(h.node('model-protocol').value, protocol);
    assert.equal(h.node('model-base-url').value, baseUrl);
    assert.equal(h.node('model-api-key').value, '', 'a provider change clears the prior target key');
    h.node('model-api-key').value = 'fake-native-key';
    h.node('model-quick-model').value = 'native-model';
    const saving = h.node('model-form').fire('submit');
    const payload = h.modelSaves[0].payload;
    assert.equal(payload.provider_type, provider);
    assert.equal(payload.protocol, protocol);
    assert.equal(payload.compatibility_profile, profile);
    assert.equal(payload.api_key, 'fake-native-key');
    resolveModelSave(h, 0, true);
    await saving;
  }
});

test('old separate deep model and advanced values survive a quick model change', async () => {
  const h = harness();
  h.refresh({model_settings:modelSettings({
    quick_model:'quick-old',deep_model:'deep-old',api_key_set:true,display_name:'Kept name',api_key_ref:'KEPT_KEY_REF',
    protocol:'openai-responses',timeout:73,max_retries:2,max_output_tokens:128,max_input_bytes:12345,
    budget_max_calls:23,budget_total_units:'29',budget_max_request_units:'3',reasoning_effort:'high',enabled:true,
  }),data_sources:[],resource_gaps:[]});
  assert.equal(h.node('model-separate-deep').checked,true);
  assert.equal(h.node('model-deep-model').value,'deep-old');
  assert.equal(h.node('model-output').value,128); assert.equal(h.node('model-input-bytes').value,'12345');
  h.node('model-quick-model').value='quick-new'; await h.node('model-quick-model').fire('input'); await h.node('model-form').fire('input');
  const saving=h.node('model-form').fire('submit'); const payload=h.modelSaves[0].payload;
  assert.equal(payload.quick_model,'quick-new'); assert.equal(payload.deep_model,'deep-old');
  assert.equal(payload.display_name,'Kept name'); assert.equal(payload.api_key_ref,'KEPT_KEY_REF');
  assert.equal(payload.protocol,'openai-responses'); assert.equal(payload.timeout,73); assert.equal(payload.max_retries,2);
  assert.equal(payload.max_output_tokens,128); assert.equal(payload.max_input_bytes,12345);
  for (const field of ['budget_max_calls', 'budget_total_units', 'budget_max_request_units']) assert.equal(field in payload, false);
  assert.equal(payload.reasoning_effort,'high');
  assert.equal(payload.enabled,true); assert.equal(payload.api_key,'');
  resolveModelSave(h); await saving;
});

test('only an explicit deep-model toggle change makes the deep model follow quick', async () => {
  const h=harness();
  h.refresh({model_settings:modelSettings({quick_model:'quick-old',deep_model:'deep-old'}),data_sources:[],resource_gaps:[]});
  h.node('model-quick-model').value='quick-new'; await h.node('model-quick-model').fire('input'); await h.node('model-form').fire('input');
  assert.equal(h.node('model-deep-model').value,'deep-old');
  h.node('model-separate-deep').checked=false; await h.node('model-separate-deep').fire('change');
  assert.equal(h.node('model-deep-model').value,'quick-new');
  const saving=h.node('model-form').fire('submit');
  assert.equal(h.modelSaves[0].payload.deep_model,'quick-new');
  resolveModelSave(h); await saving;
});

test('unknown saved address and legacy deployment round-trip without changing identity', async () => {
  const saved=modelSettings({base_url:'https://provider.invalid/a/../v1',quick_model:'q',deep_model:'d',deployment:'LEGACY_UNVERIFIED',compatibility_profile:'vendor-profile-fixture',api_key_set:true});
  const h=harness(); h.refresh({model_settings:saved,data_sources:[],resource_gaps:[]});
  assert.equal(h.node('model-service').value,'custom-openai');
  assert.equal(h.node('model-base-url').value,saved.base_url);
  assert.equal(h.node('model-deployment').value,'LEGACY_UNVERIFIED');
  const saving=h.node('model-form').fire('submit');
  assert.equal(h.modelSaves.length,1,'the exact same target may retain its protected key');
  assert.equal(h.modelSaves[0].payload.base_url,saved.base_url);
  assert.equal(h.modelSaves[0].payload.deployment,'LEGACY_UNVERIFIED');
  assert.equal(h.modelSaves[0].payload.api_key,'');
  resolveModelSave(h,0,true); await saving;
});

for (const changed of ['http://2130706433:1234/v1','http://127.0.0.1:1234/a/../v1']) {
  test(`a saved-key URL spelling change to ${changed} requires a new key`, async () => {
    const h=harness(); h.refresh({model_settings:modelSettings({base_url:'http://127.0.0.1:1234/v1',deployment:'USER_CONFIGURED_LOCAL',api_key_set:true}),data_sources:[],resource_gaps:[]});
    h.node('model-api-key').value='fixture-unsaved-key';
    h.node('model-base-url').value=changed; await h.node('model-base-url').fire('input');
    assert.equal(h.node('model-api-key').value,'','an in-memory key is invalidated when the target changes');
    await h.node('model-form').fire('submit');
    assert.equal(h.modelSaves.length,0);
    assert.match(h.node('model-save-status').textContent,/请重新填写 API Key/);
  });
}

test('an unchanged connection permits a blank key so the protected key remains bound', async () => {
  const h=harness(); h.refresh({model_settings:modelSettings({api_key_set:true}),data_sources:[],resource_gaps:[]});
  const saving=h.node('model-form').fire('submit');
  assert.equal(h.modelSaves.length,1);
  assert.equal(h.modelSaves[0].payload.api_key,'');
  resolveModelSave(h,0,true); await saving;
});

test('save failure and edits made during save preserve the current draft', async () => {
  const failed=harness(); failed.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
  failed.node('model-api-key').value='fixture-only-key'; await failed.node('model-api-key').fire('input');
  failed.node('model-quick-model').value='draft-model'; await failed.node('model-quick-model').fire('input'); await failed.node('model-form').fire('input');
  const failing=failed.node('model-form').fire('submit'); failed.modelSaves[0].reject(new Error('fixture save failed')); await failing;
  assert.equal(failed.node('model-api-key').value,'fixture-only-key'); assert.equal(failed.node('model-quick-model').value,'draft-model');

  const editing=harness(); editing.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
  editing.node('model-quick-model').value='submitted-model'; await editing.node('model-quick-model').fire('input'); await editing.node('model-form').fire('input');
  const saving=editing.node('model-form').fire('submit');
  editing.node('model-quick-model').value='newer-draft'; await editing.node('model-quick-model').fire('input'); await editing.node('model-form').fire('input');
  editing.node('model-api-key').value='newer-key'; await editing.node('model-api-key').fire('input'); await editing.node('model-form').fire('input');
  resolveModelSave(editing); await saving;
  assert.equal(editing.modelSaves[0].payload.quick_model, 'submitted-model');
  assert.equal(editing.modelSaves[0].payload.api_key, '');
  assert.equal(editing.node('model-quick-model').value,'newer-draft'); assert.equal(editing.node('model-api-key').value,'newer-key');
  assert.equal(editing.pending.length, 0, 'a save does not trigger another model-directory request');
  assert.match(editing.node('model-save-status').textContent,/保存期间的新修改仍保留在表单中/);
});

test('duplicate submit and stale polls cannot replace a pending model save', async () => {
  const h = harness();
  h.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
  h.node('model-quick-model').value = 'submitted-model';
  const saving = h.node('model-form').fire('submit');
  await h.node('model-form').fire('submit');
  assert.equal(h.modelSaves.length, 1);
  h.refresh({model_settings:modelSettings({quick_model:'stale-poll-model'}),data_sources:[],resource_gaps:[]});
  assert.equal(h.node('model-quick-model').value, 'submitted-model');
  resolveModelSave(h); await saving;
  assert.match(h.node('model-save-status').textContent, /已保存/);
});

test('missing or rejected save receipts keep model drafts and report unconfirmed results', async () => {
  for (const response of [{}, {status:'SAVED'}, {status:'REJECTED',config:modelSettings()}]) {
    const h = harness();
    h.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
    h.node('model-quick-model').value = 'keep-this-draft';
    const saving = h.node('model-form').fire('submit');
    h.modelSaves[0].resolve(response); await saving;
    assert.match(h.node('model-save-status').textContent, /保存结果未确认/);
    assert.equal(h.node('model-quick-model').value, 'keep-this-draft');
    h.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
    assert.equal(h.node('model-quick-model').value, 'keep-this-draft');
  }
});

test('explicit reread resolves an uncertain save and discards only the draft present at the click', async () => {
  let resolve;
  const h = harness({refreshWorkbench: () => new Promise(done => { resolve = done; })});
  h.refresh({model_settings:modelSettings(),data_sources:[],resource_gaps:[]});
  h.node('model-quick-model').value = 'uncertain-draft';
  const saving = h.node('model-form').fire('submit');
  h.modelSaves[0].reject(new Error('disconnected')); await saving;
  const reading = h.node('reload-model').fire('click');
  resolve({model_settings:modelSettings({quick_model:'confirmed-on-server'})}); await reading;
  assert.equal(h.node('model-quick-model').value, 'confirmed-on-server');
  assert.equal(h.modelSaves.length, 1, 'reread never writes model settings');
  const secondRead = h.node('reload-model').fire('click');
  h.node('model-quick-model').value = 'edited-while-reading';
  await h.node('model-form').fire('input');
  resolve({model_settings:modelSettings({quick_model:'server-newer'})}); await secondRead;
  assert.equal(h.node('model-quick-model').value, 'edited-while-reading');
  assert.match(h.node('model-save-status').textContent, /新修改仍保留/);
});

test('same-config refresh does not cancel an in-flight model-directory request', async () => {
  const h=harness(); const saved=modelSettings({base_url:'http://127.0.0.1:1234/v1',deployment:'USER_CONFIGURED_LOCAL'});
  h.refresh({model_settings:saved,data_sources:[],resource_gaps:[]});
  const request=h.node('fetch-models').fire('click'); const signal=h.pending[0].signal;
  h.refresh({model_settings:{...saved},data_sources:[],resource_gaps:[]});
  assert.equal(signal.aborted,false); assert.equal(h.pending.length,1);
  assert.match(h.node('model-list-status').textContent,/正在读取模型目录/);
  h.pending[0].resolve(directory()); await request;
  assert.equal(h.node('model-model-choice').children.length,3);
});

test('stale directory errors and finally blocks cannot overwrite the changed-target status', async () => {
  const h=harness(); h.refresh({model_settings:modelSettings({base_url:'http://127.0.0.1:1234/v1',deployment:'USER_CONFIGURED_LOCAL'}),data_sources:[],resource_gaps:[]});
  const first=h.node('fetch-models').fire('click');
  h.node('model-base-url').value='http://127.0.0.1:1235/v1'; await h.node('model-base-url').fire('input');
  h.pending[0].reject(new Error('stale endpoint failure')); await first;
  assert.match(h.node('model-list-status').textContent,/服务目标已更改/);
  assert.doesNotMatch(h.node('model-list-status').textContent,/stale endpoint failure/);
  assert.equal(h.node('fetch-models').disabled,false);
});
