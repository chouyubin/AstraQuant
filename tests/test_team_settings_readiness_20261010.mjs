import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import test from 'node:test';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const projectRoot = process.env.AQN_PROJECT_ROOT || process.cwd();
const htmlPath = process.env.AQN_SETTINGS_HTML_PATH
  || path.join(projectRoot, 'src', 'aq_next', 'static', 'settings.html');
const html = fs.readFileSync(htmlPath, 'utf8');
const settingsSourcePath = path.join(root, 'src', 'aq_next', 'static', 'js', 'pages', 'settings.js');
const settingsSource = fs.readFileSync(settingsSourcePath, 'utf8')
  .replace("new URL(import.meta.url).searchParams.get('surface') === 'setup-data-sources'", 'false')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '');
const formatSource = fs.readFileSync(path.join(root, 'src', 'aq_next', 'static', 'js', 'terminal', 'format.js'), 'utf8')
  .replace(/^export\s+/gm, '');

const roleIds = [
  'market_analyst',
  'fundamental_analyst',
  'news_announcement_analyst',
  'counter_reviewer',
  'synthesizer',
];
const roleLabels = ['行情分析', '基本面分析', '新闻与公告分析', '反证复核', '组合决策'];

function harness(options = {}) {
  const nodes = new Map();
  const timers = new Map();
  let timerId = 0;
  let refresh;
  const modelSaves = [];
  const modelTests = [];
  const inferenceTests = [];
  class Element {
    constructor(tag = '') {
      this.tag = tag;
      this.value = '';
      this.children = [];
      this.events = {};
      this._textContent = '';
      this.checked = false;
      this.disabled = false;
      this.hidden = false;
      this.dataset = {};
      this.style = {};
      this.parentNode = null;
      this.className = '';
      this._innerHTML = '';
    }
    set id(value) { this._id = value; nodes.set(value, this); }
    get id() { return this._id; }
    set textContent(value) { this._textContent = String(value); }
    get textContent() {
      return this._textContent + this.children.map(child => child.textContent).join('');
    }
    get options() { return this.children; }
    set innerHTML(value) {
      this._innerHTML = String(value);
      this.replaceChildren();
    }
    get innerHTML() { return this._innerHTML; }
    append(...children) {
      for (const child of children) {
        child.parentNode = this;
        this.children.push(child);
      }
    }
    replaceChildren(...children) {
      for (const child of this.children) child.parentNode = null;
      this.children = [];
      this._textContent = '';
      this._innerHTML = '';
      this.append(...children);
    }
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
      const visit = node => {
        for (const child of node.children) {
          result.push(child);
          visit(child);
        }
      };
      visit(this);
      return result;
    }
    querySelector(selector) { return this.descendants().find(node => node.matches(selector)) || null; }
    querySelectorAll(selector) { return this.descendants().filter(node => node.matches(selector)); }
    closest(selector) {
      for (let node = this; node; node = node.parentNode) {
        if (node.matches(selector)) return node;
      }
      return null;
    }
    async fire(type) {
      const event = {
        type,
        target: this,
        currentTarget: this,
        defaultPrevented: false,
        preventDefault() { this.defaultPrevented = true; },
      };
      for (let node = this; node; node = node.parentNode) {
        event.currentTarget = node;
        for (const fn of node.events[type] || []) await fn(event);
        if (node[`on${type}`]) await node[`on${type}`](event);
      }
      return event;
    }
  }

  for (const [, id] of html.matchAll(/id="([^"]+)"/g)) {
    const node = new Element();
    node.id = id;
  }
  const context = {
    console,
    URL,
    AbortController,
    document: {
      getElementById: id => nodes.get(id) || null,
      createElement: tag => new Element(tag),
      createTextNode: text => {
        const node = new Element('#text');
        node.textContent = String(text);
        return node;
      },
      querySelectorAll: () => [],
      documentElement: {getAttribute: () => 'light'},
    },
    window: {aqnRefreshWorkbench() {}},
    localStorage: {getItem: () => null, setItem() {}},
    getWorkbench: () => null,
    onWorkbenchRefresh: fn => { refresh = fn; },
    setTheme() {},
    setTimeout: (fn, ms) => { timers.set(++timerId, {fn, ms}); return timerId; },
    clearTimeout: id => timers.delete(id),
    setInterval: () => 1,
    newCommandKey: () => 'offline-fixture-command',
    listProviderModels: async () => { throw new Error('must not call provider'); },
    saveModelSettings: (payload, key) => new Promise((resolve, reject) => {
      modelSaves.push({payload, key, resolve, reject});
    }),
    testModelSettings: async (...args) => {
      modelTests.push(args);
      if (options.connectionError) throw new Error(options.connectionError);
      return options.connectionResult || {status: 'UNKNOWN'};
    },
    inferenceTestModel: async (...args) => {
      inferenceTests.push(args);
      if (options.inferenceError) throw new Error(options.inferenceError);
      return options.inferenceResult || {status: 'UNKNOWN'};
    },
    saveDataSource: async () => { throw new Error('must not save data source'); },
    post: async () => { throw new Error('must not send data request'); },
  };
  vm.createContext(context);
  vm.runInContext(formatSource, context);
  vm.runInContext(settingsSource, context);
  const node = id => nodes.get(id);
  const fill = () => {
    for (const [id, value] of Object.entries({
      'model-service': 'custom-openai',
      'model-base-url': 'http://127.0.0.1:1234/v1',
      'model-protocol': 'openai-chat-completions',
      'model-deployment': 'USER_CONFIGURED_LOCAL',
      'model-timeout': '30',
      'model-api-key-ref': 'MODEL_KEY',
      'model-deep-model': 'alpha',
      'model-quick-model': 'beta',
    })) {
      if (node(id)) node(id).value = value;
    }
  };
  fill();
  return {
    node,
    modelSaves,
    modelTests,
    inferenceTests,
    refresh: (...args) => refresh(...args),
    flushTimers: async () => {
      const pending = [...timers.values()];
      timers.clear();
      return pending.map(({fn}) => fn());
    },
  };
}

const modelSettings = (overrides = {}) => ({
  provider_type: 'openai-compatible',
  base_url: 'https://models.example/v1',
  protocol: 'openai-chat-completions',
  deployment: 'USER_CONFIGURED_REMOTE',
  compatibility_profile: 'openai-compatible',
  display_name: 'Fixture',
  quick_model: 'quick-model',
  deep_model: 'quick-model',
  api_key_set: false,
  api_key_ref: 'AQN_MODEL_API_KEY',
  reasoning_effort: null,
  timeout: 30,
  max_retries: 0,
  max_output_tokens: 512,
  max_input_bytes: 64000,
  enabled: false,
  ...overrides,
});

const roleConfig = (overrides = {}) => ({
  schema: 'AQN-TEAM-MODEL-CONFIG/1',
  roles: roleIds.map(role_id => ({
    role_id,
    override: null,
    fallbacks: [],
    ...(overrides[role_id] || {}),
  })),
});

const roleStatus = (role_id, overrides = {}) => ({
  role_id,
  configuration: 'CONFIGURED',
  readiness: 'NOT_READY',
  reason: 'CALL_CAPABILITY_NOT_QUALIFIED',
  ...overrides,
});

function resolveModelSave(h, index = 0) {
  const call = h.modelSaves[index];
  const result = {...call.payload, api_key_set: Boolean(call.payload.api_key)};
  delete result.api_key;
  call.resolve({config: result});
}

test('renders five role states in fixed order and separates route configuration from capability', () => {
  const h = harness();
  const statuses = [
    roleStatus('synthesizer', {configuration: 'CONFIGURED', reason: 'MODEL_PROVIDER_NOT_ENABLED'}),
    roleStatus('counter_reviewer'),
    roleStatus('news_announcement_analyst'),
    roleStatus('fundamental_analyst', {configuration: 'NOT_READY', reason: 'TEAM_MODEL_ROUTE_NOT_READY'}),
    roleStatus('market_analyst'),
  ];
  h.refresh({
    model_settings: modelSettings({
      team_model_config: roleConfig({
        fundamental_analyst: {override: {model_id: 'fixture-private-model'}},
      }),
      team_model_config_saved: true,
      team_model_status: statuses,
    }),
    data_sources: [],
    resource_gaps: [],
  });

  const list = h.node('team-model-role-list');
  assert.deepEqual(
    list.children.map(card => card.querySelector('summary')?.textContent),
    roleLabels,
  );
  const market = list.querySelector('[data-team-model-readiness="market_analyst"]');
  assert.match(market.textContent, /继承全局默认设置/);
  assert.match(market.textContent, /路由字段：已配置/);
  assert.match(market.textContent, /实际调用能力：尚未核验/);
  assert.match(market.textContent, /角色调用能力尚未核验/);
  assert.equal(
    list.querySelector('[data-team-model-role-card="market_analyst"]').querySelector('fieldset').disabled,
    true,
    'inherited route fields remain disabled',
  );

  const fundamental = list.querySelector('[data-team-model-readiness="fundamental_analyst"]');
  assert.match(fundamental.textContent, /本角色单独设置/);
  assert.match(fundamental.textContent, /路由字段：需要检查/);
  assert.match(fundamental.textContent, /补全本角色的模型设置/);
  assert.doesNotMatch(fundamental.textContent, /READY|fixture-private-model/);
  assert.equal(
    list.querySelector('[data-team-model-role-card="fundamental_analyst"]').querySelector('fieldset').disabled,
    false,
    'role override fields remain enabled',
  );
});

test('missing, malformed, duplicated, and untrusted readiness fields stay unknown and redact raw details', () => {
  const privateValues = [
    'https://private-endpoint.example/secret',
    'PRIVATE_CREDENTIAL_VALUE',
    'PRIVATE_RAW_RESPONSE_MARKER',
  ];
  const h = harness();
  h.refresh({
    model_settings: modelSettings({
      team_model_config: roleConfig(),
      team_model_config_saved: true,
      team_model_status: [
        roleStatus('market_analyst', {
          readiness: 'READY',
          reason: privateValues[0],
          endpoint: privateValues[0],
          credential: privateValues[1],
          raw_error: privateValues[2],
        }),
        roleStatus('market_analyst'),
        {role_id: 'fundamental_analyst', configuration: 'CONFIGURED'},
      ],
    }),
    data_sources: null,
    model_data_status: {
      scope: 'LOCAL_CONFIGURATION_SNAPSHOT',
      model: {
        configuration_status: 'CONFIGURED',
        enabled: true,
        credential_present: true,
        base_url: privateValues[0],
        api_key: privateValues[1],
        raw_error: privateValues[2],
      },
      data: {
        snapshot_status: 'PRESENT',
        truncation_status: 'UNKNOWN',
        provider_count: 1,
        configuration_present_count: 1,
        endpoint: privateValues[0],
        credential: privateValues[1],
        raw_error: privateValues[2],
      },
    },
  });

  const list = h.node('team-model-role-list');
  const roleText = list.children
    .map(card => card.querySelector('[data-team-model-readiness]')?.textContent || '')
    .join(' ');
  for (const roleId of roleIds) {
    const line = list.querySelector(`[data-team-model-readiness="${roleId}"]`);
    assert.match(line.textContent, /未知|未核验/);
    assert.doesNotMatch(line.textContent, /READY|private-endpoint|PRIVATE_/i);
  }
  assert.match(h.node('model-data-status').textContent, /来源列表是否完整未知/);
  assert.match(h.node('model-data-status').textContent, /连接未检查，资格未评估/);
  for (const value of privateValues) {
    assert.equal(h.node('model-data-status').textContent.includes(value), false);
    assert.equal(roleText.includes(value), false);
  }
  assert.match(h.node('data-source-list').textContent, /连接与配置状态未知/);
});

test('configuration errors and absent status use safe, actionable unknown language', () => {
  for (const model_settings of [
    modelSettings({team_model_config_error: 'PRIVATE_RAW_ERROR'}),
    modelSettings({team_model_status: 'PRIVATE_RESPONSE'}),
    modelSettings({team_model_status: undefined}),
  ]) {
    const h = harness();
    h.refresh({model_settings, data_sources: [], resource_gaps: []});
    const text = h.node('team-model-config-status').textContent
      + h.node('team-model-role-list').textContent;
    assert.match(text, /未知|无法读取|刷新/);
    assert.doesNotMatch(text, /PRIVATE_RAW_ERROR|PRIVATE_RESPONSE/);
    assert.doesNotMatch(text, /READY|已就绪/);
  }
});

test('global connection and single-inference checks never expose endpoint, model, or response text', async () => {
  const privateValues = [
    'https://private-endpoint.example/v1',
    'PRIVATE_MODEL_NAME',
    'PRIVATE_RAW_RESPONSE_MARKER',
    'PRIVATE_CREDENTIAL_VALUE',
  ];
  const h = harness({
    connectionResult: {
      status: 'CONNECTED',
      message: privateValues[2],
      model: privateValues[1],
      base_url: privateValues[0],
      api_key: privateValues[3],
    },
    inferenceResult: {
      status: 'INFERENCE_COMPLETED',
      protocol: 'PRIVATE_PROTOCOL',
      model: privateValues[1],
      content: privateValues[2],
      endpoint: privateValues[0],
    },
  });
  await h.node('test-model').fire('click');
  const connection = h.node('model-connection-status').textContent;
  assert.match(connection, /全局默认模型连接检查：服务已连接/);
  assert.match(connection, /不验证五个角色/);
  await h.node('infer-model').fire('click');
  const inference = h.node('model-inference-status').textContent;
  assert.match(inference, /全局默认模型单次推理已返回/);
  assert.match(inference, /不代表五个角色均可调用/);
  for (const value of privateValues) {
    assert.equal(connection.includes(value), false);
    assert.equal(inference.includes(value), false);
  }
});

test('global probe errors stay generic and never promote role readiness', async () => {
  const h = harness({
    connectionError: 'https://private-endpoint.example PRIVATE_RAW_RESPONSE_MARKER',
    inferenceError: 'PRIVATE_CREDENTIAL_VALUE',
  });
  await h.node('test-model').fire('click');
  await h.node('infer-model').fire('click');
  const status = h.node('model-connection-status').textContent
    + h.node('model-inference-status').textContent;
  assert.match(status, /检查未完成|未完成/);
  assert.match(status, /角色调用能力仍未核验/);
  assert.doesNotMatch(status, /private-endpoint|PRIVATE_/i);
});

test('configured source with no probe, empty catalog, and unknown catalog remain distinct', () => {
  const source = {
    provider_id: 'fixture-provider',
    name: 'Offline fixture source',
    connection_mode: 'http',
    auth_mode: 'none',
    auth_modes: ['none'],
    base_url: 'http://127.0.0.1:8123',
    timeout: 20,
    data_domains: ['daily_ohlcv_raw'],
    adapter_status: 'ADAPTER_REQUIRED',
    paper_data_eligible: false,
    paper_eligibility: 'NOT_QUALIFIED',
  };
  const configured = harness();
  configured.refresh({data_sources: [source], model_settings: modelSettings()});
  const cardText = configured.node('data-source-list').textContent;
  assert.match(cardText, /连接状态：未检查/);
  assert.match(cardText, /Paper 资格：未获 Paper 数据资格/);
  assert.doesNotMatch(cardText, /已验证能力：[^。]*已验证/);

  const empty = harness();
  empty.refresh({data_sources: [], model_settings: modelSettings()});
  assert.match(empty.node('data-source-list').textContent, /目录为空/);
  assert.match(empty.node('data-source-list').textContent, /没有推断任何来源已接入/);

  const unknown = harness();
  unknown.refresh({model_settings: modelSettings()});
  assert.match(unknown.node('data-source-list').textContent, /连接与配置状态未知/);
});

test('draft cancellation restores the last saved data-source fields without probing', async () => {
  const source = {
    provider_id: 'fixture-provider',
    name: 'Offline fixture source',
    connection_mode: 'http',
    auth_mode: 'none',
    auth_modes: ['none'],
    base_url: 'http://127.0.0.1:8123',
    timeout: 20,
  };
  const h = harness();
  h.refresh({data_sources: [source], model_settings: modelSettings()});
  const baseUrl = h.node('data-source-base-url');
  baseUrl.value = 'http://127.0.0.1:9999/unsaved';
  await baseUrl.fire('input');
  assert.match(h.node('data-source-save-status').textContent, /未保存更改/);
  await h.node('cancel-data-source').fire('click');
  assert.equal(h.node('data-source-base-url').value, source.base_url);
  assert.match(h.node('data-source-save-status').textContent, /已取消/);
  assert.equal(h.modelTests.length, 0);
});

test('fallback ordering and role payload remain intact when the model settings are saved', async () => {
  const first = {
    provider_type: 'openai-compatible',
    base_url: 'https://fallback-one.example/v1',
    protocol: 'openai-chat-completions',
    deployment: 'USER_CONFIGURED_REMOTE',
    credential_ref: 'MODEL_KEY',
    model_id: 'fallback-one',
  };
  const second = {...first, base_url: 'https://fallback-two.example/v1', model_id: 'fallback-two'};
  const h = harness();
  h.refresh({
    model_settings: modelSettings({
      team_model_config: roleConfig({market_analyst: {fallbacks: [first, second]}}),
      team_model_config_saved: true,
      team_model_status: roleIds.map(role_id => roleStatus(role_id)),
    }),
    data_sources: [],
  });
  const list = h.node('team-model-role-list');
  const fallbacks = list.querySelectorAll('[data-team-model-fallback="market_analyst"]');
  assert.equal(fallbacks.length, 2);
  await fallbacks[1].querySelector('[data-team-model-action="up"]').fire('click');
  const saving = h.node('model-form').fire('submit');
  const savedConfig = h.modelSaves[0].payload.team_model_config;
  assert.deepEqual(
    JSON.parse(JSON.stringify(savedConfig.roles.map(role => role.role_id))),
    roleIds,
  );
  assert.deepEqual(
    JSON.parse(JSON.stringify(savedConfig.roles[0].fallbacks.map(route => route.model_id))),
    ['fallback-two', 'fallback-one'],
  );
  assert.doesNotMatch(JSON.stringify(savedConfig), /PRIVATE_CREDENTIAL|api_key_value/i);
  resolveModelSave(h);
  await saving;
  assert.match(h.node('model-save-status').textContent, /不会启动研究/);

  const capped = harness();
  const eightFallbacks = Array.from({length: 8}, (_unused, index) => ({
    ...first,
    model_id: `fallback-${index + 1}`,
  }));
  capped.refresh({
    model_settings: modelSettings({
      team_model_config: roleConfig({market_analyst: {fallbacks: eightFallbacks}}),
      team_model_config_saved: true,
    }),
    data_sources: [],
  });
  await capped.node('team-model-role-list')
    .querySelector('[data-team-model-action="add"]')
    .fire('click');
  const cappedStatus = capped.node('team-model-config-status').textContent;
  assert.match(cappedStatus, /最多保存 8 个按序备用/);
  assert.doesNotMatch(cappedStatus, /NOT_READY/);
});
