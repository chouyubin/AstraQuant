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
function harness({refreshWorkbench, initialState = null, hostGet, hostSave} = {}) {
  const nodes = new Map(); const timers = new Map(); let timerId = 0; let refresh;
  const pending = []; const modelSaves = []; const modelChecks = []; const inferenceChecks = [];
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
    getHostPreferences: hostGet, saveHostPreferences: hostSave,
    window: {aqnRefreshWorkbench: refreshWorkbench}, getWorkbench: () => initialState, onWorkbenchRefresh: fn => { refresh = fn; }, setTheme() {},
    bindConfiguredHistory: () => ({updateSources() {}}), updateDataPluginContext() {},
    renderRuntimeStatus: () => '', renderBackgroundLifecycleGuidance: () => '',
    setTimeout: (fn, ms) => { timers.set(++timerId, {fn, ms}); return timerId; }, clearTimeout: id => timers.delete(id),
    newCommandKey: () => 'test-command', listProviderModels: (payload, options = {}) => new Promise((resolve, reject) => pending.push({payload, signal: options.signal, resolve, reject})),
    saveModelSettings: payload => new Promise((resolve, reject) => modelSaves.push({payload, resolve, reject})),
    testModelSettings: () => new Promise((resolve, reject) => modelChecks.push({resolve, reject})), inferenceTestModel: () => new Promise((resolve, reject) => inferenceChecks.push({resolve, reject})),
  };
  vm.createContext(context); vm.runInContext(formatSource, context); vm.runInContext(js, context);
  const node = id => nodes.get(id);
  const fill = () => { for (const [id, value] of Object.entries({'model-service':'custom-openai','model-base-url':'http://127.0.0.1:1234/v1','model-protocol':'openai-chat-completions','model-deployment':'USER_CONFIGURED_LOCAL','model-timeout':'30','model-api-key-ref':'MODEL_KEY','model-deep-model':'alpha','model-quick-model':'beta'})) node(id).value = value; };
  if (!initialState) fill();
  return {node, pending, modelSaves, modelChecks, inferenceChecks, refresh: (...args) => refresh(...args), flushTimers: async () => { const fns = [...timers.values()]; timers.clear(); return fns.map(({fn}) => fn()); }};
}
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


const stateFor = (id, config = {}) => ({account_setup:{account:{account_id:id}}, model_settings:modelSettings(config), data_sources:[], resource_gaps:[]});

test('model draft and credential stay on one account and are cleared before a different account is shown', async () => {
  const h = harness();
  h.refresh(stateFor('A'));
  h.node('model-quick-model').value = 'draft-A';
  h.node('model-api-key').value = 'synthetic-placeholder-A';
  await h.node('model-form').fire('input');
  h.refresh(stateFor('A', {quick_model:'new-server-A'}));
  assert.equal(h.node('model-quick-model').value, 'draft-A');
  assert.equal(h.node('model-api-key').value, 'synthetic-placeholder-A');
  h.refresh(null, new Error('read failed'));
  assert.equal(h.node('model-quick-model').value, 'draft-A');
  h.refresh(stateFor('B', {quick_model:'saved-B', deep_model:'saved-B'}));
  assert.equal(h.node('model-quick-model').value, 'saved-B');
  assert.equal(h.node('model-api-key').value, '');
  assert.equal(h.modelSaves.length, 0);
});

test('late account A model save cannot overwrite B or release B ongoing save controls', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const savingA = h.node('model-form').fire('submit');
  h.refresh(stateFor('B', {quick_model:'saved-B', deep_model:'saved-B'}));
  assert.equal(h.node('model-quick-model').value, 'saved-B');
  h.node('model-quick-model').value = 'draft-B';
  await h.node('model-form').fire('input');
  const savingB = h.node('model-form').fire('submit');
  assert.equal(h.modelSaves.length, 2);
  resolveModelSave(h, 0); await savingA;
  assert.equal(h.node('model-quick-model').value, 'draft-B');
  assert.equal(h.node('save-model').disabled, true);
  assert.doesNotMatch(h.node('model-save-status').textContent, /已保存/);
  resolveModelSave(h, 1); await savingB;
  assert.equal(h.node('model-quick-model').value, 'draft-B');
  assert.equal(h.node('save-model').disabled, false);
  assert.match(h.node('model-save-status').textContent, /已保存/);
});

test('late model connection and inference results cannot describe a different account', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const connection = h.node('test-model').fire('click');
  const inference = h.node('infer-model').fire('click');
  h.refresh(stateFor('B', {quick_model:'saved-B', deep_model:'saved-B'}));
  h.modelChecks[0].resolve({status:'CONNECTED'});
  h.inferenceChecks[0].resolve({status:'SUCCEEDED'});
  await connection; await inference;
  assert.equal(h.node('model-connection-status').textContent, '');
  assert.equal(h.node('model-inference-status').textContent, '');
});


test('directory reply from the previous account is aborted and cannot populate the new selector', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const listing = h.node('fetch-models').fire('click');
  assert.equal(h.pending.length, 1);
  h.refresh(stateFor('B', {quick_model:'saved-B', deep_model:'saved-B'}));
  assert.equal(h.pending[0].signal.aborted, true);
  h.pending[0].resolve({status:'MODELS_LISTED', count:1, model_details:[{id:'account-A-only'}]});
  await listing;
  assert.equal(h.node('model-quick-model').value, 'saved-B');
  assert.equal(h.node('model-model-choice').children.some(child => child.value === 'account-A-only'), false);
});

test('late reload response cannot replace another account draft or its read status', async () => {
  let finish;
  const h = harness({refreshWorkbench: () => new Promise(resolve => {finish = resolve;})});
  h.refresh(stateFor('A'));
  const loading = h.node('reload-model').fire('click');
  h.refresh(stateFor('B', {quick_model:'saved-B', deep_model:'saved-B'}));
  h.node('model-quick-model').value = 'new-draft-B';
  await h.node('model-form').fire('input');
  finish(stateFor('A', {quick_model:'late-A', deep_model:'late-A'}));
  await loading;
  assert.equal(h.node('model-quick-model').value, 'new-draft-B');
  assert.doesNotMatch(h.node('model-save-status').textContent, /已重新读取|读取失败/);
  assert.equal(h.node('save-model').disabled, false);
});

test('dirty model form blocks saved-configuration checks and invalidates older checks on edits', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const checking = h.node('test-model').fire('click');
  h.node('model-quick-model').value = 'unsaved-new-model';
  await h.node('model-form').fire('input');
  h.modelChecks[0].resolve({status:'CONNECTED'}); await checking;
  assert.match(h.node('model-connection-status').textContent, /未保存/);
  assert.doesNotMatch(h.node('model-connection-status').textContent, /服务已连接/);
  await h.node('test-model').fire('click'); await h.node('infer-model').fire('click');
  assert.equal(h.modelChecks.length, 1); assert.equal(h.inferenceChecks.length, 0);
  assert.match(h.node('model-inference-status').textContent, /先读取并保存/);
});

test('already available initial workbench model is rendered without waiting for another refresh', () => {
  const h = harness({initialState:stateFor('A', {quick_model:'initial-model', deep_model:'initial-model'})});
  assert.equal(h.node('model-quick-model').value, 'initial-model');
  assert.equal(h.node('save-model').disabled, false);
});

test('account change with no model snapshot clears role routes and credentials and cannot submit old defaults', async () => {
  const h = harness(); h.refresh(stateFor('A', {
    team_model_config_saved:true, team_model_config:teamConfig({override:{model_id:'analyst-A'}}),
  }));
  const list = h.node('team-model-role-list');
  const oldOverride = list.querySelector('[data-team-model-override="market_analyst"]');
  assert.equal(oldOverride.checked, true);
  h.node('model-api-key').value = 'synthetic-placeholder-A';
  await h.node('model-form').fire('input');
  h.refresh({account_setup:{account:{account_id:'B'}}, data_sources:[], resource_gaps:[]});
  assert.equal(h.node('model-api-key').value, '');
  assert.equal(h.node('model-quick-model').value, '');
  assert.equal(list.querySelector('[data-team-model-override="market_analyst"]').checked, false);
  assert.equal(h.node('save-model').disabled, true);
  await h.node('model-form').fire('submit');
  assert.equal(h.modelSaves.length, 0);
});

test('same-account edits survive confirmed save and unconfirmed response retains the current draft', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const saving = h.node('model-form').fire('submit');
  h.node('model-quick-model').value = 'newer-draft';
  h.node('model-api-key').value = 'synthetic-new-placeholder';
  await h.node('model-form').fire('input');
  resolveModelSave(h, 0); await saving;
  assert.equal(h.node('model-quick-model').value, 'newer-draft');
  assert.equal(h.node('model-api-key').value, 'synthetic-new-placeholder');
  assert.match(h.node('model-save-status').textContent, /新修改仍保留/);
  assert.equal(h.node('test-model').disabled, true);
  const unknown = h.node('model-form').fire('submit');
  h.modelSaves[1].resolve({config:modelSettings()}); await unknown;
  assert.match(h.node('model-save-status').textContent, /未确认/);
  assert.equal(h.node('model-quick-model').value, 'newer-draft');
  assert.equal(h.node('model-api-key').value, 'synthetic-new-placeholder');
});


test('role fallback actions invalidate pending checks even without a form input event', async () => {
  const h = harness(); h.refresh(stateFor('A'));
  const checking = h.node('test-model').fire('click');
  const add = h.node('team-model-role-list').querySelector('[data-team-model-action="add"][data-team-model-role="market_analyst"]');
  assert.ok(add);
  await add.fire('click');
  assert.equal(h.node('test-model').disabled, true);
  assert.match(h.node('model-connection-status').textContent, /未保存/);
  h.modelChecks[0].resolve({status:'CONNECTED'}); await checking;
  assert.doesNotMatch(h.node('model-connection-status').textContent, /服务已连接/);
  const saving = h.node('model-form').fire('submit');
  assert.equal(h.modelSaves[0].payload.team_model_config.roles[0].fallbacks.length, 1);
  resolveModelSave(h); await saving;
  assert.equal(h.node('test-model').disabled, false);
});


const preferenceFields = ['keep_awake', 'login_autostart', 'windows_notifications'];
function preferences(desired) {
  return {schema:'AQN-HOST-PREFERENCES/1', desired:{...desired}, persisted:true,
    runtime:{...Object.fromEntries(preferenceFields.map(key => [key, {desired:desired[key], state:desired[key] ? 'applied' : 'disabled', error:null}])), closed:false},
    notification_cursor:{generation:null,event_id:0}, notification_stream:{state:'RUNNING',error:null},
    start_error:null, apply_error:null, closed:false};
}

test('persisted host preference response must confirm the submitted choices before clearing the draft', async () => {
  const saved = {keep_awake:true, login_autostart:false, windows_notifications:false};
  let submissions = 0;
  const h = harness({hostGet:async () => preferences(saved), hostSave:async draft => {submissions++; assert.equal(draft.login_autostart, true); return preferences(saved);}});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.node('host-pref-login-autostart').disabled, false, h.node('host-preferences-load-status').textContent);
  h.node('host-pref-login-autostart').checked = true;
  await h.node('host-pref-login-autostart').fire('change');
  await h.node('save-host-preferences').fire('click');
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(submissions, 1);
  assert.equal(h.node('host-pref-login-autostart').checked, true);
  assert.match(h.node('host-preferences-save-status').textContent, /未确认/);
  assert.equal(h.node('save-host-preferences').disabled, true);
  assert.equal(h.node('refresh-host-preferences').disabled, false);
});


test('matching persisted host preference choices still complete the original save flow', async () => {
  const h = harness({hostGet:async () => preferences({keep_awake:true,login_autostart:false,windows_notifications:false}), hostSave:async draft => preferences(draft)});
  await new Promise(resolve => setImmediate(resolve));
  h.node('host-pref-login-autostart').checked = true;
  await h.node('host-pref-login-autostart').fire('change');
  await h.node('save-host-preferences').fire('click');
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(h.node('host-pref-login-autostart').checked, true);
  assert.equal(h.node('host-pref-login-autostart').disabled, false);
  assert.match(h.node('host-preferences-save-status').textContent, /偏好已保存；实际状态与当前选择一致/);
  assert.equal(h.node('save-host-preferences').disabled, true);
});
