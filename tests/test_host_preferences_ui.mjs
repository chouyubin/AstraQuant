import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import { classifyRuntimeStatus, renderBackgroundLifecycleGuidance, renderRuntimeStatus } from '../src/aq_next/static/js/terminal/runtime-status.js';
import { getHostPreferences, saveHostPreferences, HOST_PREFERENCES_TIMEOUT_MS } from '../src/aq_next/static/js/api.js';

const settingsHtml = await readFile(new URL('../src/aq_next/static/settings.html', import.meta.url), 'utf8');
assert.match(settingsHtml, /id="host-pref-keep-awake" type="checkbox" checked disabled/, 'keep-awake defaults on but waits for saved settings to load');
assert.match(settingsHtml, /id="host-pref-login-autostart" type="checkbox" disabled/, 'login startup is default off');
assert.match(settingsHtml, /id="host-pref-windows-notifications" type="checkbox" disabled/, 'Windows notifications are default off');
assert.doesNotMatch(settingsHtml.match(/<input id="host-pref-login-autostart"[^>]*>/)?.[0] || '', /checked/);
assert.doesNotMatch(settingsHtml.match(/<input id="host-pref-windows-notifications"[^>]*>/)?.[0] || '', /checked/);

const guidance = renderBackgroundLifecycleGuidance();
assert.match(guidance, /关闭窗口只收起前台界面，后台继续运行/);
assert.match(guidance, /重新打开应用会连接现有后台实例/);
assert.match(guidance, /显式退出应用/);
assert.match(guidance, /暂停只阻止新增自动任务/);
assert.match(guidance, /停止会结束当前计划/);
assert.match(guidance, /不能阻止强制睡眠或关机/);

const now = Date.parse('2026-10-16T03:00:00.000Z');
const state = {
  user_paper_uat: 'NOT_READY',
  application: { status: 'READY', scheduler_worker: { running: true } },
  runtime: { ledger: { new_enabled: true } },
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING' },
};
const activity = { worker_running: true, updated_at: new Date(now).toISOString(), current: null };
const statusOptions = { now, refreshedAt: now, activity, activityRefreshedAt: now };
assert.equal(classifyRuntimeStatus(state, statusOptions).code, 'WAITING');
assert.match(renderRuntimeStatus(state, statusOptions), /自动运行，等待下一轮/);
assert.equal(classifyRuntimeStatus({ ...state, runtime: { ledger: { new_enabled: false } } }, statusOptions).code, 'PAUSED');
assert.equal(classifyRuntimeStatus(state, { ...statusOptions, activityError: new Error('offline') }).code, 'DISCONNECTED');

const calls = [];
globalThis.window = { __AQN_TOKEN: 'controlled-csrf-token' };
globalThis.fetch = async (path, init = {}) => {
  calls.push({ path: String(path), init });
  return {
    ok: true,
    status: 200,
    async json() { return { desired: { keep_awake: true, login_autostart: false, windows_notifications: false } }; },
  };
};

const loaded = await getHostPreferences();
assert.deepEqual(loaded.desired, { keep_awake: true, login_autostart: false, windows_notifications: false });
assert.equal(calls[0].path, '/api/host-preferences');
assert.equal(calls[0].init.method, undefined, 'preference read uses the existing GET path');
assert.ok(calls[0].init.signal instanceof AbortSignal, 'preference read has a finite abort signal');
assert.equal(HOST_PREFERENCES_TIMEOUT_MS, 15_000);

const desired = { keep_awake: false, login_autostart: true, windows_notifications: true };
await saveHostPreferences(desired);
assert.equal(calls[1].path, '/api/host-preferences');
assert.equal(calls[1].init.method, 'POST');
assert.deepEqual(JSON.parse(calls[1].init.body), desired, 'the POST contains exactly the three desired booleans');
assert.equal(calls[1].init.headers['X-AQN-CSRF'], 'controlled-csrf-token');
assert.ok(calls[1].init.signal instanceof AbortSignal, 'preference save has a finite abort signal');
const beforeInvalid = calls.length;
await assert.rejects(saveHostPreferences({ ...desired, extra: true }), /HOST_PREFERENCES_REQUEST_INVALID/);
assert.equal(calls.length, beforeInvalid, 'invalid preference payloads never reach the service');

const settingsSource = (await readFile(new URL('../src/aq_next/static/js/pages/settings.js', import.meta.url), 'utf8'))
  .replace("new URL(import.meta.url).searchParams.get('surface') === 'setup-data-sources'", 'false')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '');

class TestElement {
  constructor(id = '') {
    this.id = id;
    this.value = '';
    this.checked = false;
    this.disabled = false;
    this.textContent = '';
    this.innerHTML = '';
    this.dataset = {};
    this.events = new Map();
    this.children = [];
  }
  addEventListener(type, listener) {
    const listeners = this.events.get(type) || [];
    listeners.push(listener);
    this.events.set(type, listeners);
  }
  async fire(type) {
    for (const listener of this.events.get(type) || []) {
      await listener({ type, target: this, preventDefault() {} });
    }
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = [...children]; }
}

const preferenceFields = ['keep_awake', 'login_autostart', 'windows_notifications'];
function preferenceSnapshot(desired, overrides = {}) {
  return {
    schema: 'AQN-HOST-PREFERENCES/1',
    desired: { ...desired },
    runtime: {
      ...Object.fromEntries(preferenceFields.map((key) => [key, {
        desired: desired[key],
        state: desired[key] ? 'applied' : 'disabled',
        error: null,
      }])),
      closed: false,
    },
    persisted: true,
    notification_cursor: { generation: null, event_id: 0 },
    notification_stream: { state: 'RUNNING', error: null },
    start_error: null,
    apply_error: null,
    closed: false,
    ...overrides,
  };
}

function settingsHarness({ get, save }) {
  const nodes = new Map();
  const applied = new Map();
  for (const [, id] of settingsHtml.matchAll(/id="([^"]+)"/g)) nodes.set(id, new TestElement(id));
  for (const key of preferenceFields) applied.set(key, new TestElement(`applied-${key}`));
  for (const key of preferenceFields) {
    const id = `host-pref-${key.replaceAll('_', '-')}`;
    const tag = settingsHtml.match(new RegExp(`<input[^>]*id="${id}"[^>]*>`))?.[0] || '';
    const element = nodes.get(id);
    element.checked = /\schecked(?:\s|>)/.test(tag);
    element.disabled = /\sdisabled(?:\s|>)/.test(tag);
  }
  let refreshListener = null;
  const document = {
    body: { dataset: { page: 'settings' } },
    hidden: false,
    visibilityState: 'visible',
    documentElement: { getAttribute: () => 'light', setAttribute() {} },
    getElementById: (id) => nodes.get(id) || null,
    createElement: (tag) => new TestElement(tag),
    querySelector: (selector) => {
      const match = selector.match(/^\[data-host-pref-applied="([^"]+)"\]$/);
      return match ? applied.get(match[1]) || null : null;
    },
    querySelectorAll: () => [],
    addEventListener() {},
  };
  const window = { __AQN_TOKEN: 'fixture-token', setInterval() { return 1; }, addEventListener() {} };
  const context = {
    console,
    document,
    window,
    CustomEvent: class { constructor(type, options) { this.type = type; this.detail = options?.detail; } },
    localStorage: { getItem: () => null, setItem() {} },
    setTimeout,
    clearTimeout,
    getWorkbench: () => null,
    onWorkbenchRefresh: (listener) => { refreshListener = listener; return () => {}; },
    setTheme() {},
    bindConfiguredHistory: () => ({updateSources() {}}),
    updateDataPluginContext() {},
    inferenceTestModel: async () => ({}),
    listProviderModels: async () => ({}),
    post: async () => ({}),
    saveDataSource: async () => ({}),
    saveModelSettings: async () => ({}),
    testModelSettings: async () => ({}),
    newCommandKey: () => 'fixture-command-key',
    getHostPreferences: get,
    saveHostPreferences: save,
    fetchRuntimeActivity: async () => ({ worker_running: false, updated_at: new Date().toISOString() }),
    budgetUsageTextForState: () => '',
    renderRuntimeStatus: () => '<runtime-status></runtime-status>',
    renderBackgroundLifecycleGuidance: () => '<p>guidance</p>',
  };
  vm.createContext(context);
  vm.runInContext(settingsSource, context, { filename: 'settings.js' });
  return {
    node: (id) => nodes.get(id),
    applied: (key) => applied.get(key),
    refresh: (...args) => refreshListener?.(...args),
  };
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

{
  const desired = { keep_awake: false, login_autostart: true, windows_notifications: true };
  const initial = preferenceSnapshot(desired, {
    runtime: {
      keep_awake: { desired: false, state: 'not_applied', error: null },
      login_autostart: { desired: true, state: 'disabled', error: null },
      windows_notifications: { desired: true, state: 'unsupported', error: 'fixture unsupported reason' },
      closed: false,
    },
  });
  const saves = [];
  const h = settingsHarness({
    get: async () => initial,
    save: async (draft) => {
      saves.push({ ...draft });
      const saved = preferenceSnapshot(draft);
      saved.runtime.windows_notifications = {
        desired: draft.windows_notifications,
        state: 'error',
        error: 'PRIVATE_RUNTIME_ERROR_MARKER',
      };
      return saved;
    },
  });
  await tick();
  assert.equal(h.node('host-pref-keep-awake').checked, false, 'GET values replace the safe HTML defaults');
  assert.equal(h.node('host-pref-login-autostart').checked, true);
  assert.equal(h.node('host-pref-keep-awake').disabled, false, 'controls unlock after a valid read');
  assert.match(h.applied('keep_awake').textContent, /尚未返回实际生效状态/);
  assert.match(h.applied('login_autostart').textContent, /开启请求尚未生效/);
  assert.match(h.applied('windows_notifications').textContent, /不支持/);

  h.node('host-pref-keep-awake').checked = true;
  await h.node('host-pref-keep-awake').fire('change');
  assert.equal(h.node('save-host-preferences').disabled, false, 'dirty preference enables save');
  assert.match(h.node('host-preferences-save-status').textContent, /未保存更改/);
  await h.node('reset-host-preferences').fire('click');
  assert.equal(h.node('host-pref-keep-awake').checked, false, 'reset restores last confirmed preference');
  assert.equal(h.node('save-host-preferences').disabled, true);

  h.node('host-pref-windows-notifications').checked = false;
  await h.node('host-pref-windows-notifications').fire('change');
  await h.node('save-host-preferences').fire('click');
  await tick();
  assert.deepEqual(saves, [{ keep_awake: false, login_autostart: true, windows_notifications: false }]);
  assert.equal(h.node('host-pref-windows-notifications').checked, false);
  assert.match(h.node('host-preferences-save-status').textContent, /偏好已保存/);
  assert.match(h.node('host-preferences-load-status').textContent, /本机偏好已保存/);
  assert.match(h.applied('windows_notifications').textContent, /未能确认此设置已应用/);
  assert.doesNotMatch(h.applied('windows_notifications').textContent, /PRIVATE_RUNTIME_ERROR_MARKER/);
}

{
  const desired = { keep_awake: true, login_autostart: false, windows_notifications: false };
  let reads = 0;
  let saves = 0;
  const h = settingsHarness({
    get: async () => { reads += 1; return preferenceSnapshot(desired); },
    save: async () => { saves += 1; throw new Error('connection lost after submit'); },
  });
  await tick();
  h.node('host-pref-login-autostart').checked = true;
  await h.node('host-pref-login-autostart').fire('change');
  await h.node('save-host-preferences').fire('click');
  await tick();
  assert.equal(saves, 1);
  assert.equal(h.node('host-pref-login-autostart').disabled, true, 'uncertain save locks changes until a fresh read');
  assert.match(h.node('host-preferences-save-status').textContent, /不会自动重试/);
  await h.node('save-host-preferences').fire('click');
  await tick();
  assert.equal(saves, 1, 'a save with unknown outcome is never retried implicitly');
  await h.node('refresh-host-preferences').fire('click');
  await tick();
  assert.equal(reads, 2, 'the explicit refresh resolves the unknown save state');
  assert.equal(h.node('host-pref-login-autostart').checked, false);
  assert.equal(h.node('host-pref-login-autostart').disabled, false);
}

{
  const desired = { keep_awake: true, login_autostart: false, windows_notifications: false };
  const closed = preferenceSnapshot(desired, {
    closed: true,
    runtime: {
      keep_awake: { desired: true, state: 'not_applied', error: null },
      login_autostart: { desired: false, state: 'disabled', error: null },
      windows_notifications: { desired: false, state: 'disabled', error: null },
      closed: true,
    },
  });
  const h = settingsHarness({ get: async () => closed, save: async () => { throw new Error('must not save'); } });
  await tick();
  assert.equal(h.node('host-pref-keep-awake').disabled, true, 'a closed host cannot accept preference edits');
  assert.equal(h.node('save-host-preferences').disabled, true);
  assert.match(h.node('host-preferences-load-status').textContent, /后台系统服务已关闭/);
  assert.match(h.applied('keep_awake').textContent, /实际状态未确认/);
}

console.log('host preferences UI: safe defaults, lifecycle guidance, status distinctions, draft/save recovery, and bounded APIs passed');
