import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { webcrypto } from 'node:crypto';

const source = readFileSync(new URL('../src/aq_next/static/js/pages/accounts.js', import.meta.url), 'utf8');
const storageKey = 'aqn-account-create-pending-v1';
const accountId = 'paper-account-' + 'a'.repeat(32);
const profileName = 'profile-' + 'b'.repeat(32);
const reply = (body, ok = true) => ({ ok, json: async () => body });
const flush = () => new Promise(resolve => setImmediate(resolve));
const account = (command, fields = {}) => ({ account_id: accountId, profile_name: profileName,
  name: command.name.normalize('NFC'), initial_cash: command.initial_cash, status: 'ACTIVE', ...fields });

function page({ initialPending = null, rawPending } = {}) {
  class Element {
    constructor() { this.value = ''; this.disabled = false; this.hidden = false; this.textContent = ''; this.children = []; this.listeners = {}; }
    appendChild(child) { this.children.push(child); return child; }
    replaceChildren(...children) { this.children = children; }
    addEventListener(name, listener) { this.listeners[name] = listener; }
    click() { if (!this.disabled) return this.listeners.click?.(); }
  }
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, new Element());
    return elements.get(id);
  };
  const storage = new Map(rawPending !== undefined ? [[storageKey, rawPending]]
    : initialPending !== null ? [[storageKey, JSON.stringify(initialPending)]] : []);
  let nextKey = 0;
  const p = { storage, elements, writes: [], opens: [], accounts: [], createReplies: [], storageFails: false };
  p.draft = (name, cash) => { element('account-name').value = name; element('account-cash').value = cash; };
  p.pending = () => JSON.parse(storage.get(storageKey) || 'null');
  p.notice = () => element('accounts-notice').textContent;
  p.submit = () => element('account-create-form').listeners.submit({ preventDefault() {} });
  p.refresh = async () => { element('accounts-refresh').click(); await flush(); };
  vm.runInNewContext(source, {
    document: { getElementById: element, createElement: () => new Element() },
    sessionStorage: { getItem: key => storage.get(key) ?? null, removeItem: key => storage.delete(key),
      setItem(key, value) { if (p.storageFails) throw new Error('storage unavailable'); storage.set(key, value); } },
    window: { __AQN_TOKEN: 'controlled', confirm: () => true },
    crypto: { randomUUID: () => 'controlled-' + (++nextKey), subtle: webcrypto.subtle },
    TextEncoder, URL, AbortController, setTimeout, clearTimeout,
    fetch: async (path, options = {}) => {
      if (path === '/api/accounts') return reply({ accounts: p.accounts.map(value => ({ ...value })), comparison: {
        schema: 'AQN-ACCOUNT-COMPARISON/1', rows: p.accounts.map(value => ({ account_id: value.account_id,
          host_status: value.status === 'ARCHIVED' ? 'ARCHIVED' : 'OFFLINE' })),
      } });
      const command = JSON.parse(options.body);
      if (path === '/api/accounts/create') {
        p.writes.push(command);
        if (p.createReplies.length) return p.createReplies.shift()(command);
        return reply({ account: account(command) });
      }
      if (path === '/api/accounts/open') { p.opens.push(command); return reply({ account_id: command.account_id, status: 'STARTING' }); }
      if (path === '/api/accounts/status') return reply({ account_id: command.account_id, status: 'OFFLINE' });
      throw new Error('Unexpected isolated route ' + path);
    },
  });
  return p;
}

test('unknown creation survives edited terms and list refresh until its original key is confirmed', async () => {
  const p = page();
  await flush();
  p.draft('原账户', '100000');
  p.createReplies.push(command => { p.accounts = [account(command)]; throw new Error('Failed to fetch'); });
  await p.submit();
  const original = p.writes[0];
  assert.deepEqual(p.pending(), original);
  await p.refresh();
  assert.deepEqual(p.pending(), original, 'a list row is not a response to the pending command');
  p.draft('后来想建的账户', '200000');
  await p.submit();
  assert.equal(p.writes.length, 1);
  assert.deepEqual(p.pending(), original);
  assert.equal(p.elements.get('account-name').value, '原账户');
  assert.equal(p.elements.get('account-cash').value, '100000.00');
  assert.match(p.notice(), /原创建请求的结果尚未确认/);
  await p.submit();
  assert.deepEqual(p.writes[1], original);
  assert.equal(p.pending(), null);
  p.draft('后来想建的账户', '200000');
  await p.submit();
  assert.equal(p.writes[2].name, '后来想建的账户');
  assert.notEqual(p.writes[2].command_key, original.command_key);
  assert.equal(p.opens.length, 0);
});

test('reload preserves the exact old key when names and decimal input normalize', async () => {
  const original = { name: 'Cafe\u0301', initial_cash: '10000.00', command_key: 'original-unknown-command' };
  const p = page({ initialPending: original });
  await flush();
  p.draft('Café', '10000');
  await p.submit();
  assert.equal(p.writes.length, 1);
  assert.equal(p.writes[0].command_key, original.command_key);
  assert.equal(p.writes[0].name, 'Café');
  assert.equal(p.pending(), null);
});

for (const [label, corrupt] of [
  ['missing result', () => null],
  ['empty identity', value => ({ account: { ...value, account_id: '' } })],
  ['foreign name', value => ({ account: { ...value, name: '其他账户' } })],
  ['foreign principal', value => ({ account: { ...value, initial_cash: '9999.00' } })],
  ['invalid profile', value => ({ account: { ...value, profile_name: '../foreign' } })],
  ['unknown state', value => ({ account: { ...value, status: 'RUNNING' } })],
]) {
  test('creation ' + label + ' does not clear the original request', async () => {
    const p = page();
    await flush();
    p.draft('待确认', '10000');
    p.createReplies.push(command => reply(corrupt(account(command))));
    await p.submit();
    assert.deepEqual(p.pending(), p.writes[0]);
    assert.match(p.notice(), /尚未确认创建结果/);
    assert.doesNotMatch(p.notice(), /账户已创建/);
    await p.submit();
    assert.deepEqual(p.writes[1], p.writes[0]);
    assert.equal(p.pending(), null);
  });
}

test('a confirmed creation replay can be currently archived without suggesting an immediate open', async () => {
  const p = page({ initialPending: { name: '已归档', initial_cash: '10000.00', command_key: 'known-original' } });
  await flush();
  p.createReplies.push(command => { p.accounts = [account(command, { status: 'ARCHIVED' })]; return reply({ account: p.accounts[0] }); });
  await p.submit();
  assert.equal(p.pending(), null);
  assert.match(p.notice(), /当前已归档.*解除归档后打开/);
  assert.equal(p.elements.get('accounts-list').children[0].children[3].children[0].disabled, true);
  assert.equal(p.opens.length, 0);
});

test('storage failure before submission does not strand an unsent draft as pending', async () => {
  const p = page();
  await flush();
  p.storageFails = true;
  p.draft('尚未提交', '10000');
  await p.submit();
  assert.equal(p.writes.length, 0);
  assert.equal(p.pending(), null);
  p.storageFails = false;
  p.draft('修改后的输入', '20000');
  await p.submit();
  assert.equal(p.writes.length, 1);
  assert.equal(p.writes[0].name, '修改后的输入');
  assert.equal(p.writes[0].initial_cash, '20000.00');
});

test('invalid names are rejected before creating a recoverable request', async () => {
  const p = page();
  await flush();
  for (const name of ['\u0000bad', 'x'.repeat(101), '\uD800']) {
    p.draft(name, '10000');
    await p.submit();
  }
  assert.equal(p.writes.length, 0);
  assert.equal(p.pending(), null);
  p.draft('有效账户', '10000');
  await p.submit();
  assert.equal(p.writes.length, 1);
});

test('invalid stored creation requests stay untouched and never create a replacement command', async () => {
  const good = { name: '原请求', initial_cash: '10000.00', command_key: 'original-command' };
  for (const initialPending of ['text', 12, true, false, [], { ...good, initial_cash: 'bad' },
    { ...good, name: '\u0000' }, { ...good, command_key: '' }]) {
    const p = page({ initialPending });
    await flush();
    const originalBytes = p.storage.get(storageKey);
    p.draft('另一个账户', '20000');
    await p.submit();
    assert.equal(p.writes.length, 0);
    assert.equal(p.storage.get(storageKey), originalBytes);
    assert.match(p.notice(), /保存的创建重试标识无法验证.*本次未提交/);
  }
  const p = page({ rawPending: '{broken' });
  await flush();
  p.draft('另一个账户', '20000');
  await p.submit();
  assert.equal(p.writes.length, 0);
  assert.equal(p.storage.get(storageKey), '{broken');
  assert.match(p.notice(), /保存的创建重试标识无法验证/);
});

test('creation names use the original 100 NFC code-point boundary rather than HTML UTF-16 length', async () => {
  const name = '😀'.repeat(100);
  const original = { name, initial_cash: '10000.00', command_key: 'original-unicode' };
  const p = page({ initialPending: original });
  await flush();
  await p.submit();
  assert.equal(p.writes.length, 1);
  assert.equal(p.writes[0].name, name);
  assert.equal(p.writes[0].command_key, original.command_key);
  assert.equal(p.pending(), null);
  const html = readFileSync(new URL('../src/aq_next/static/accounts.html', import.meta.url), 'utf8');
  const input = html.match(/<input\b[^>]*id="account-name"[^>]*>/)[0];
  assert.doesNotMatch(input, /maxlength=/);
  assert.match(html, /账户名称（最多100个字符）/);
});
