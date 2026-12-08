import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import vm from 'node:vm';

const source = await readFile(new URL('../src/aq_next/static/js/pages/profile-backup.js', import.meta.url), 'utf8');
const selectedSource = source.slice(source.indexOf('function transferDrainHost('), source.indexOf('mountTransferPanel();')) + 'mountTransferPanel();';
const closeId = '12345678-1234-4123-8123-123456789abc';
const transferId = '22345678-1234-4123-8123-123456789abc';
const state = { schema: 'AQN-PROFILE-TRANSFER-STATE/1', phase: 'SOURCE_PREPARED', transfer_id: transferId, account_id: 'a', profile_id: 'p' };
const host = patch => ({ schema: 'AQN-PAPER-HOST-EXIT/1', close_id: closeId, state: 'BUSY', can_retry: false,
  reason_code: 'HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE', host_services: {state: 'BUSY', error: 'HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE', source: 'close_available'}, ...patch });

function harness({ posts = [], statusHost = host({can_retry: true}) } = {}) {
  const fields = new Map();
  const buttons = new Map();
  for (const name of ['status','request','prepare','export','import','receipt','download']) {
    const button = { dataset: { transfer: name }, disabled: false };
    button.closest = () => button;
    buttons.set(name, button);
  }
  const calls = [];
  let listener;
  const panel = { innerHTML: '', contains: node => [...buttons.values()].includes(node),
    addEventListener: (_event, fn) => { listener = fn; },
    querySelector: selector => {
      const button = selector.match(/^\[data-transfer="(.+)"\]$/);
      if (button) return buttons.get(button[1]);
      const match = selector.match(/^\[data-transfer-(.+)\]$/);
      if (!fields.has(match[1])) fields.set(match[1], { value: '', textContent: '' });
      return fields.get(match[1]);
    },
  };
  const parent = {append: () => {}};
  const context = { document: { createElement: () => panel },
    $: id => id === 'profile-backup-title' ? { closest: () => parent } : null,
    safeObject: value => value && typeof value === 'object' && !Array.isArray(value) ? value : null,
    safeCode: value => typeof value === 'string' && /^[A-Z0-9_]{1,96}$/.test(value) ? value : null,
    generateCatalogTargetName: () => 'profile-' + 'a'.repeat(32),
    newCommandKey: () => 'controlled-command', errorCode: () => null,
    errorText: () => '', describeBackupFailure: () => '',
    get: async path => { calls.push(['GET', path]); return path === '/api/host-exit/status' ? statusHost : state; },
    post: async (path, body) => { calls.push(['POST', path, body]); assert.ok(posts.length); return posts.shift(); },
  };
  vm.createContext(context);
  vm.runInContext(selectedSource, context, { filename: 'profile-backup-transfer.js' });
  const field = name => { panel.querySelector(`[data-transfer-${name}]`); return fields.get(name); };
  field('request').value = '{}'; field('target-sha').value = 'a'.repeat(64);
  return {calls, field, button: name => buttons.get(name),
    click: name => listener({target: buttons.get(name)}),
    describe: value => context.describeTransferDrain(value) };
}

test('prepare shows exact busy source and prevents a second export while close worker is active', async () => {
  const h = harness({posts: [{...state, host_drain: {status: 'BUSY', host_exit: host()}}]});
  await h.click('prepare');
  assert.match(h.field('result').textContent, /清仓批次提醒的读取仍在结束/);
  assert.match(h.field('result').textContent, /不会提前释放/);
  assert.equal(h.button('export').disabled, true);
  await h.click('export');
  assert.equal(h.calls.filter(x => x[0] === 'POST').length, 1);
  assert.equal(h.calls.filter(x => x[0] === 'GET').length, 0);
});

test('manual status refresh re-enables original export only for same close id and can_retry true', async () => {
  const h = harness({posts: [{...state, host_drain: {status: 'BUSY', host_exit: host()}},
    {status: 'SOURCE_DRAINING', state, host_exit: host({can_retry:true, reason_code:'HOST_SERVICES_OPERATION_ACTIVE', host_services:{state:'BUSY',error:'HOST_SERVICES_OPERATION_ACTIVE',source:null}})}]});
  await h.click('prepare');
  await h.click('status');
  assert.deepEqual(h.calls.slice(1).map(x => x.slice(0,2)), [['GET','/api/profile-backup/transfer/status'],['GET','/api/host-exit/status']]);
  assert.equal(h.button('export').disabled, false);
  assert.equal(h.calls.filter(x => x[0] === 'POST').length, 1);
  assert.match(h.field('result').textContent, /可以手动点击/);
  await h.click('export');
  assert.equal(h.calls.filter(x => x[0] === 'POST').length, 2);
  assert.match(h.field('result').textContent, /另一项后台设置或通知操作仍在结束/);
  assert.equal(h.field('output').value, '');
});

test('mismatched close id cannot unlock transfer export', async () => {
  const h = harness({posts:[{...state,host_drain:{status:'BUSY',host_exit:host()}}],statusHost:host({close_id:transferId,can_retry:true})});
  await h.click('prepare');
  await h.click('status');
  assert.equal(h.button('export').disabled,true);
  assert.match(h.field('result').textContent,/未能对应本次移交/);
  assert.equal(h.calls.filter(x=>x[0]==='POST').length,1);
});

test('ready preparation keeps manual package generation distinct from completed transfer', async () => {
  const h=harness({posts:[{...state,host_drain:{status:'READY',host_exit:host({can_retry:true})}}]});
  await h.click('prepare');
  assert.equal(h.button('export').disabled,false);
  assert.match(h.field('result').textContent,/还没有完整移交包/);
  assert.equal(h.field('output').value,'');
});

test('unknown raw source and code never leak into user instructions', () => {
  const h=harness();
  const message=h.describe({host_exit:host({reason_code:'PRIVATE_UPPERCASE_VALUE',host_services:{state:'BUSY',error:'<secret>',source:'<script>alert(1)</script>'}})});
  assert.doesNotMatch(message,/secret|script|PRIVATE/);
  assert.match(message,/尚未确认完成/);
  const delivery=h.describe({host_exit:host({can_retry:true,host_services:{state:'BUSY',error:'HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE'}})});
  assert.match(delivery,/Windows 通知投递/);
  assert.match(delivery,/可以手动点击/);
});


test('malformed retry permission does not enable an extra export request', async () => {
  const h=harness({posts:[{...state,host_drain:{status:'BUSY',host_exit:host({can_retry:'true'})}}]});
  await h.click('prepare');
  assert.equal(h.button('export').disabled,true);
  await h.click('export');
  assert.equal(h.calls.filter(x=>x[0]==='POST').length,1);
});
