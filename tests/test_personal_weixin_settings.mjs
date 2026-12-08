import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const html = fs.readFileSync(new URL('../src/aq_next/static/settings.html', import.meta.url), 'utf8');
const script = fs.readFileSync(new URL('../src/aq_next/static/js/pages/settings.js', import.meta.url), 'utf8');
const controller = script.slice(script.indexOf('function bindPersonalWeixinSettings()'),
  script.indexOf('function renderBackgroundRuntimePanel('));

function settings({ advancedOpen = true } = {}) {
  const nodes = new Map();
  const requests = [];
  const timers = new Map();
  let timerId = 0;
  for (const [, id] of html.matchAll(/id="(personal-weixin[^"]*|advanced-services|settings-sections)"/g)) {
    const events = new Map();
    const attributes = new Map();
    nodes.set(id, {
      textContent: '', hidden: false, checked: false, disabled: false, value: '', open: true,
      addEventListener(type, handler) { events.set(type, handler); },
      fire(type, event) { return events.get(type)(event); },
      setAttribute(name, value) { attributes.set(name, value); },
      getAttribute(name) { return attributes.get(name); },
      removeAttribute(name) { attributes.delete(name); },
      set src(value) { this.setAttribute('src', value); },
      get src() { return this.getAttribute('src'); },
    });
  }
  nodes.get('settings-sections').setAttribute('data-active-settings-tab', advancedOpen ? 'weixin' : 'models');
  const context = {
    $: id => nodes.get(id),
    window: { addEventListener() {} },
    setTimeout(fn) { timers.set(++timerId, fn); return timerId; },
    clearTimeout(id) { timers.delete(id); },
    post(route, payload, options) {
      return new Promise((resolve, reject) => requests.push({
        route, payload: JSON.parse(JSON.stringify(payload)), timeout: options.timeoutMs, resolve, reject,
      }));
    },
  };
  vm.runInNewContext(controller + '\nbindPersonalWeixinSettings();', context);
  return { get: name => nodes.get('personal-weixin-' + name), nodes, requests, timers };
}

const settle = () => new Promise(resolve => setImmediate(resolve));
const enabled = {
  enabled: true,
  bound: false,
  connection_file: 'C:\\IsolatedProfile\\connector.json',
  notifications_enabled: false,
  pairing_expires_at: Math.ceil(Date.now() / 1000) + 60,
};
const disabled = { enabled: false, bound: false, notifications_enabled: false };

test('quick settings open and focus the personal Weixin card in its own settings tab', async () => {
  const { renderSetup } = await import('../src/aq_next/static/js/views/setup.js');
  const quick = renderSetup({}, { quick: true });
  const link = quick.match(/<a\b[^>]*href="([^"]+)"[^>]*>配置个人微信<\/a>/);
  assert.ok(link);
  assert.ok(link.index < quick.indexOf('data-quick-section="market"'));
  const destination = new URL(link[1], 'http://localhost');
  assert.equal(destination.pathname, '/settings.html');

  const ancestors = [];
  for (const [tag] of html.matchAll(/<\/?details\b[^>]*>|<section\b[^>]*\bid="personal-weixin"[^>]*>/g)) {
    if (tag.startsWith('<section')) break;
    if (tag.startsWith('</')) ancestors.pop();
    else ancestors.push(tag);
  }
  assert.equal(ancestors.length, 0);

  const settingsTab = tab => ({
    getAttribute: () => tab,
    setAttribute(name, value) { this[name] = value; },
  });
  const tabs = [...html.matchAll(/data-settings-tab="([^"]+)"/g)].map(([, tab]) => settingsTab(tab));
  const advanced = { open: false, parentElement: { closest: () => null } };
  const sections = {
    dataset: { editor: 'model' },
    setAttribute(name, value) { this[name] = value; },
  };
  const target = {
    closest: () => null,
    setAttribute(name, value) { this[name] = value; },
    focus() {
      assert.equal(sections['data-active-settings-tab'], 'weixin');
      assert.equal(sections.dataset.editor, '');
      assert.equal(advanced.open, false);
      this.focused = true;
    },
    scrollIntoView() { this.scrolled = true; },
  };
  const nodes = new Map([
    ['settings-focus-tabs', { querySelectorAll: () => tabs }],
    ['settings-sections', sections],
    ['advanced-services', advanced],
    ['personal-weixin', target],
  ]);
  const callbacks = [];
  const window = {
    location: { hash: destination.hash },
    addEventListener(type, callback) {
      if (type === 'hashchange') callbacks.push(callback);
    },
  };
  const getElementById = id => nodes.get(id);
  vm.runInNewContext(script.slice(script.indexOf('function revealSetting(')), {
    window, document: { readyState: 'complete', getElementById },
    $: getElementById, isTickflowSettingsLink: false,
  });
  assert.equal(tabs.find(tab => tab['aria-selected'] === 'true').getAttribute(), 'weixin');
  assert.equal(target.tabindex, '-1');
  assert.ok(target.focused);
  assert.ok(target.scrolled);

  window.location.hash = '#named-model-services';
  callbacks.forEach(callback => callback());
  assert.equal(sections['data-active-settings-tab'], 'models');
  advanced.open = target.focused = target.scrolled = false;

  window.location.hash = destination.hash;
  callbacks.forEach(callback => callback());
  assert.ok(target.focused);
  assert.ok(target.scrolled);
});

test('personal Weixin settings explain managed setup and keep the legacy connector in advanced options', () => {
  assert.match(html, /href="\/api\/personal-weixin\/connector.zip" download="quantvista-weixin.zip"/);
  assert.match(html, /首次使用需要联网[^<]*自动下载[^<]*专用本机网关/);
  assert.match(html, /<details id="personal-weixin-legacy"[^>]* hidden>/);
  assert.match(script, /\r?\n  bindPersonalWeixinSettings\(\);\r?\n  bindHostPreferenceControls\(\);/);
});

test('opening advanced settings loads the connection without starting a QR login', async () => {
  const { get, nodes, requests } = settings({ advancedOpen: false });
  assert.equal(requests.length, 0);
  nodes.get('settings-sections').fire('settings-tab-changed', { detail: 'weixin' });
  assert.equal(requests[0].route, '/api/personal-weixin/status');
  requests[0].resolve(enabled);
  await settle();
  assert.equal(get('qr-start').disabled, false);
  assert.equal(requests.length, 1);
});

test('enable, bind, save notifications and revoke through the desktop API', async () => {
  const { get, requests } = settings();
  assert.equal(requests[0].route, '/api/personal-weixin/status');
  requests[0].resolve(enabled);
  await settle();
  assert.equal(get('enable').disabled, false);
  const enable = get('enable').fire('click');
  assert.equal(requests[1].route, '/api/personal-weixin/enable');
  assert.deepEqual(requests[1].payload, { notifications_enabled: false });
  assert.equal(requests[1].timeout, 15_000);
  await get('refresh').fire('click');
  assert.equal(requests.length, 2);

  requests[1].resolve({ ...enabled, pairing_code: 'AB12CD34', bridge_token: 'secret' });
  await enable;
  assert.equal(get('connection-file').textContent, enabled.connection_file);
  assert.equal(get('disable').disabled, false);
  assert.equal(get('pairing-command').textContent, '绑定 AB12CD34');

  const refresh = get('refresh').fire('click');
  requests[2].resolve(enabled);
  await refresh;
  assert.equal(get('pairing').hidden, false);

  const binding = get('refresh').fire('click');
  const bound = { ...enabled, bound: true, last_delivery: { ok: false, error: 'secret' } };
  requests[3].resolve(bound);
  await binding;
  assert.match(get('state').textContent, /微信已绑定/);
  assert.match(get('delivery').textContent, /发送失败.*微信私聊.*「看看我的自选」/);
  assert.equal(get('pairing').hidden, true);
  assert.equal(get('pairing-command').textContent, '');
  assert.equal(get('save').disabled, true);

  get('notifications').checked = true;
  get('notifications').fire('change');
  const recheck = get('refresh').fire('click');
  requests[4].resolve(bound);
  await recheck;
  assert.equal(get('notifications').checked, true);
  assert.equal(get('save').disabled, false);
  const save = get('save').fire('click');
  assert.deepEqual(requests[5].payload, { notifications_enabled: true });
  requests[5].resolve({ ...bound, notifications_enabled: true });
  await save;
  assert.match(get('state').textContent, /通知设置：开启/);

  const revoke = get('disable').fire('click');
  assert.equal(requests[6].route, '/api/personal-weixin/disable');
  requests[6].resolve(disabled);
  await revoke;
  assert.equal(get('path').hidden, true);
  assert.equal(get('disable').hidden, true);
  assert.equal(get('connection-file').textContent, '');
});

test('failed status remains retryable and error details are kept out of the page', async () => {
  const { get, requests } = settings();
  requests[0].reject(Object.assign(new Error('bridge_token=secret'), { status: 503 }));
  await settle();
  assert.match(get('state').textContent, /状态未知/);
  assert.match(get('error').textContent, /HTTP 503/);
  assert.doesNotMatch(get('error').textContent, /secret/);
  assert.equal(get('qr-start').disabled, true);
  assert.equal(get('refresh').disabled, false);
  const retry = get('refresh').fire('click');
  requests[1].resolve(disabled);
  await retry;
  assert.equal(get('error').textContent, '');
  assert.equal(get('qr-start').disabled, false);
});

test('the short-lived binding command is removed when it expires', async () => {
  const { get, requests, timers } = settings();
  requests[0].resolve(enabled);
  await settle();
  const enable = get('enable').fire('click');
  requests[1].resolve({ ...enabled, pairing_code: 'AB12CD34' });
  await enable;
  assert.equal(get('pairing').hidden, false);
  assert.equal(timers.size, 1);
  const [expire] = timers.values();
  expire();
  assert.equal(get('pairing').hidden, true);
  assert.equal(get('pairing-command').textContent, '');
  assert.equal(timers.size, 0);
  assert.equal(get('enable').disabled, false);
});

test('changing the sandbox account clears old pairing and guides the user to bind again', async () => {
  const { get, requests } = settings();
  requests[0].resolve(enabled);
  await settle();
  const enable = get('enable').fire('click');
  requests[1].resolve({ ...enabled, pairing_code: 'AB12CD34' });
  await enable;

  const refresh = get('refresh').fire('click');
  requests[2].resolve({ ...enabled, account_changed: true, last_delivery: { ok: true } });
  await refresh;
  assert.match(get('state').textContent, /模拟账户已切换/);
  assert.equal(get('qr-start').textContent, '生成绑定二维码');
  assert.equal(get('enable').disabled, false);
  assert.equal(get('save').hidden, true);
  assert.equal(get('delivery').hidden, true);
  assert.equal(get('pairing-command').textContent, '');

  const rebind = get('enable').fire('click');
  assert.equal(requests[3].route, '/api/personal-weixin/enable');
  requests[3].resolve({ ...enabled, account_changed: false, pairing_code: '1234ABCD' });
  await rebind;
  assert.match(get('state').textContent, /等待绑定/);
  assert.equal(get('pairing-command').textContent, '绑定 1234ABCD');
});

test('an enabled connection can scan, receive a new QR, verify and then pair', async () => {
  const { get, requests, timers } = settings();
  requests[0].resolve(enabled);
  await settle();
  assert.equal(get('qr-start').textContent, '生成绑定二维码');
  const start = get('qr-start').fire('click');
  assert.equal(requests[1].route, '/api/personal-weixin/qr-start');
  assert.deepEqual(requests[1].payload, {});
  const firstQr = 'data:image/png;base64,cXIx';
  requests[1].resolve({ state: 'QR_READY', session_id: 'session-A', qr_data_url: firstQr });
  await start;
  assert.equal(get('qr-image').getAttribute('src'), firstQr);
  await get('qr-start').fire('click');
  assert.equal(requests.length, 2);

  const poll = async (result) => {
    const [, run] = [...timers.entries()].at(-1);
    run();
    assert.equal(requests.at(-1).route, '/api/personal-weixin/qr-status');
    assert.deepEqual(requests.at(-1).payload, {});
    requests.at(-1).resolve({ session_id: 'session-A', ...result });
    await settle();
  };
  const nextQr = 'data:image/png;base64,cXIy';
  await poll({ state: 'QR_READY', qr_data_url: nextQr });
  assert.equal(get('qr-image').getAttribute('src'), nextQr);
  await poll({ state: 'VERIFY_CODE' });
  assert.equal(get('qr-image').getAttribute('src'), undefined);
  assert.equal(get('qr-form').hidden, false);
  get('qr-code').value = '004321';
  const verify = get('qr-form').fire('submit', { preventDefault() {} });
  assert.equal(requests.at(-1).route, '/api/personal-weixin/qr-verify');
  assert.deepEqual(requests.at(-1).payload, { session_id: 'session-A', code: '004321' });
  assert.equal(get('qr-code').value, '');
  requests.at(-1).resolve({ state: 'CONNECTED', session_id: 'session-A',
    pairing_code: 'AB12CD34', pairing_expires_at: enabled.pairing_expires_at });
  await settle();
  assert.equal(timers.size, 0);
  assert.match(get('qr-state').textContent, /微信已登录.*检查绑定状态/);
  assert.match(get('state').textContent, /等待绑定/);
  assert.equal(requests.at(-1).route, '/api/personal-weixin/status');
  requests.at(-1).resolve(enabled);
  await verify;
  assert.equal(requests.at(-1).route, '/api/personal-weixin/status');
  assert.equal(get('pairing-command').textContent, '绑定 AB12CD34');
  assert.match(get('qr-state').textContent, /微信已登录.*绑定命令/);
});

test('a tab change drops a pending QR response and cancels its session', async () => {
  const { get, nodes, requests, timers } = settings();
  requests[0].resolve(enabled);
  await settle();
  const start = get('qr-start').fire('click');
  nodes.get('settings-sections').fire('settings-tab-changed', { detail: 'models' });
  assert.equal(get('qr-panel').hidden, true);
  requests[1].resolve({ state: 'QR_READY', session_id: 'late', qr_data_url: 'data:image/png;base64,cXI=' });
  await start;
  assert.equal(requests[2].route, '/api/personal-weixin/qr-cancel');
  assert.deepEqual(requests[2].payload, { session_id: 'late' });
  requests[2].resolve({ state: 'CANCELLED', session_id: 'late' });
  await settle();
  assert.equal(get('qr-image').getAttribute('src'), undefined);
  assert.equal(timers.size, 0);
});

test('first-time QR setup starts directly and reports preparation failure with retry', async () => {
  const { get, requests, timers } = settings();
  requests[0].resolve(disabled);
  await settle();
  assert.equal(get('legacy').hidden, true);
  const start = get('qr-start').fire('click');
  assert.match(get('qr-state').textContent, /首次会下载组件.*可以取消/);
  assert.equal(requests[1].route, '/api/personal-weixin/qr-start');
  assert.deepEqual(requests[1].payload, {});
  assert.equal(get('pairing-command').textContent, '');
  requests[1].resolve({ state: 'PREPARING', session_id: 'first-session' });
  await start;
  assert.equal(get('qr-start').disabled, true);
  assert.equal(get('qr-cancel').hidden, false);
  [...timers.values()][0]();
  requests.at(-1).resolve({ state: 'FAILED', session_id: 'first-session', error: 'PERSONAL_WEIXIN_SETUP_DOWNLOAD_FAILED' });
  await settle();
  assert.match(get('qr-state').textContent, /下载微信连接组件失败.*重试/);
  assert.equal(get('qr-start').disabled, false);
  assert.equal(timers.size, 0);
});

test('QR login checks the authoritative binding before showing a binding result', async () => {
  const { get, requests } = settings();
  requests[0].resolve(enabled);
  await settle();
  const start = get('qr-start').fire('click');
  requests[1].resolve({ state: 'CONNECTED', session_id: 'known' });
  await settle();
  assert.doesNotMatch(get('state').textContent, /微信已绑定/);
  assert.equal(requests[2].route, '/api/personal-weixin/status');
  requests[2].resolve({ ...enabled, bound: true });
  await start;
  assert.match(get('state').textContent, /微信已绑定/);
  assert.equal(get('qr-panel').hidden, true);
  assert.equal(requests.length, 3);
});

test('an existing binding can renew expired login and recover a failed gateway without re-enabling', async () => {
  const { get, requests, timers } = settings();
  const bound = { ...enabled, bound: true, gateway_state: 'FAILED', gateway_error: 'PERSONAL_WEIXIN_GATEWAY_EXITED' };
  requests[0].resolve(bound);
  await settle();
  assert.match(get('state').textContent, /已绑定.*网关已退出.*重新扫码/);
  assert.equal(get('qr-start').hidden, false);
  assert.equal(get('qr-start').textContent, '重新扫码登录');
  const start = get('qr-start').fire('click');
  assert.equal(requests[1].route, '/api/personal-weixin/qr-start');
  requests[1].resolve({ state: 'QR_READY', session_id: 'renew', qr_data_url: 'data:image/png;base64,cXI=' });
  await start;
  const refresh = get('refresh').fire('click');
  requests[2].resolve(bound);
  await refresh;
  assert.equal(get('qr-image').hidden, false);
  [...timers.values()][0]();
  requests[3].resolve({ state: 'CONNECTED', session_id: 'renew', bound: true });
  await settle();
  assert.equal(requests[4].route, '/api/personal-weixin/status');
  requests[4].resolve({ ...bound, gateway_state: 'READY' });
  await settle();
  assert.equal(get('qr-panel').hidden, true);
  assert.match(get('state').textContent, /微信已绑定/);
  assert.doesNotMatch(get('state').textContent, /网关已退出/);
  assert.equal(get('qr-start').hidden, false);
  assert.equal(requests.length, 5);
});

test('revoking during a QR poll removes the image and ignores the late code', async () => {
  const { get, requests, timers } = settings();
  requests[0].resolve(enabled);
  await settle();
  const start = get('qr-start').fire('click');
  const qr = { state: 'QR_READY', session_id: 'session-A', qr_data_url: 'data:image/png;base64,cXI=' };
  requests[1].resolve(qr);
  await start;
  [...timers.values()][0]();
  assert.equal(requests[2].route, '/api/personal-weixin/qr-status');
  const revoke = get('disable').fire('click');
  assert.equal(requests[3].route, '/api/personal-weixin/qr-cancel');
  assert.equal(requests[4].route, '/api/personal-weixin/disable');
  assert.equal(get('qr-image').getAttribute('src'), undefined);
  requests[4].resolve(disabled);
  requests[3].resolve({ state: 'CANCELLED', session_id: 'session-A' });
  requests[2].resolve(qr);
  await revoke;
  assert.equal(get('qr-panel').hidden, true);
  assert.equal(get('qr-image').getAttribute('src'), undefined);
  assert.equal(timers.size, 0);
});

test('微信联动保留扫码入口和只读授权摘要，授权表单位于模型与连接', () => {
  assert.match(html, /data-settings-tab="weixin"[^>]*>微信联动/);
  assert.match(html, /id="personal-weixin-qr-start"[^>]*>生成绑定二维码/);
  const weixin = html.match(/<section[^>]*id="personal-weixin"[^>]*>[\s\S]+?<\/section>/)[0];
  assert.match(weixin, /id="sandbox-cloud-weixin-status"/);
  assert.match(weixin, /href="\/settings.html\?advanced=1#sandbox-cloud-grants"/);
  assert.doesNotMatch(weixin, /id="sandbox-cloud-enabled"/);
  assert.match(html, /class="card model-setup"[\s\S]*<fieldset[^>]*id="sandbox-cloud-grants"[\s\S]*id="sandbox-cloud-enabled"/);
  assert.doesNotMatch(html, /id="sandbox-cloud-weixin"/);
  assert.doesNotMatch(html, /OpenClaw|ClawBot/);
});

test('test notification guides unbound users, checks the saved preference, and confirms queue acceptance', async () => {
  const { get, requests } = settings();
  requests[0].resolve(disabled);
  await settle();
  await get('test-notification').fire('click');
  assert.match(get('test-status').textContent, /先扫码/);
  assert.equal(requests.length, 1);

  const status = get('refresh').fire('click');
  const bound = { ...enabled, bound: true };
  requests[1].resolve(bound);
  await status;
  assert.match(get('notifications-hint').textContent, /勾选「接收微信通知」并保存/);
  await get('test-notification').fire('click');
  assert.match(get('test-status').textContent, /保存，再发送/);
  assert.equal(requests.length, 2);

  get('notifications').checked = true;
  get('notifications').fire('change');
  const save = get('save').fire('click');
  assert.deepEqual(requests[2].payload, { notifications_enabled: true });
  const ready = { ...bound, notifications_enabled: true };
  requests[2].resolve(ready);
  await save;

  const send = get('test-notification').fire('click');
  assert.equal(requests[3].route, '/api/personal-weixin/test-notification');
  assert.deepEqual(requests[3].payload, {});
  await get('test-notification').fire('click');
  assert.equal(requests.length, 4);
  requests[3].resolve({ ...ready, test_notification: 'QUEUED' });
  await send;
  assert.match(get('test-status').textContent, /已加入发送队列/);
});
