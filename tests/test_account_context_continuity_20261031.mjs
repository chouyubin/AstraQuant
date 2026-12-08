import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const source = fs.readFileSync('src/aq_next/static/js/pages/account-context.js', 'utf8');
const A = 'paper-account-' + 'a'.repeat(32);
const B = 'paper-account-' + 'b'.repeat(32);
const managed = (id) => ({status: 'MANAGED', account: {account_id: id, name: id === A ? 'Account A' : 'Account B'}});
const state = (id) => ({account_setup: {account: {account_id: id}}});
const flush = async () => { for (let i = 0; i < 6; i++) await Promise.resolve(); };

function harness() {
  const handlers = new Map();
  const requests = [];
  const label = {textContent: ''};
  const document = {title: '', getElementById: () => label};
  vm.runInNewContext(source, {
    document, AbortController,
    window: {addEventListener: (name, fn) => handlers.set(name, fn)},
    setTimeout: () => 1, clearTimeout() {},
    fetch: (url, options) => new Promise((resolve, reject) => {
      requests.push({url, signal: options.signal, reject,
        reply: (body) => resolve({ok: true, json: async () => body})});
    }),
  });
  return {requests, label, document, emit: (name, detail) => handlers.get(name)({detail})};
}

test('account label rechecks changed workbench identity and never displays mismatched host reply', async () => {
  const h = harness();
  h.requests[0].reply(managed(A)); await flush();
  assert.match(h.label.textContent, /Account A/);
  h.emit('aqn:workbench', {state: state(B), error: null});
  assert.match(h.label.textContent, /身份暂无法确认/);
  assert.equal(h.requests.length, 2);
  h.requests[1].reply(managed(A)); await flush();
  assert.doesNotMatch(h.label.textContent, /Account A|Account B/);
  h.emit('aqn:workbench', {state: state(B), error: null});
  h.requests[2].reply(managed(B)); await flush();
  assert.match(h.label.textContent, /Account B/);
  assert.match(h.document.title, /Account B/);
  h.emit('aqn:workbench', {state: state(B), error: null});
  assert.equal(h.requests.length, 3, 'unchanged confirmed workbench does not poll identity repeatedly');
  assert.ok(h.requests.every((request) => request.url === '/api/accounts/current'));
});

test('late previous identity response cannot replace the new confirmed label', async () => {
  const h = harness();
  h.emit('aqn:workbench', {state: state(B), error: null});
  assert.equal(h.requests[0].signal.aborted, true);
  h.requests[1].reply(managed(B)); await flush();
  h.requests[0].reply(managed(A)); await flush();
  assert.match(h.label.textContent, /Account B/);
  assert.match(h.document.title, /Account B/);
});

test('lost connection clears confirmation and ignores pending results until a fresh host read', async () => {
  const h = harness();
  h.requests[0].reply(managed(A)); await flush();
  h.emit('focus');
  h.emit('offline');
  assert.equal(h.requests[1].signal.aborted, true);
  h.requests[1].reply(managed(A)); await flush();
  assert.match(h.label.textContent, /身份暂无法确认/);
  h.emit('online');
  h.requests[2].reply(managed(B)); await flush();
  assert.match(h.label.textContent, /Account B/);
  h.emit('aqn:workbench', {state: null, error: new Error('offline')});
  assert.match(h.label.textContent, /身份暂无法确认/);
  assert.equal(h.requests.length, 3, 'failed workbench does not issue another failing read');
});

test('current host legacy identity remains supported and focus refreshes coalesce', async () => {
  const h = harness();
  h.emit('aqn:workbench', {state: state(A), error: null});
  h.requests[1].reply({status: 'LEGACY', account: null}); await flush();
  assert.equal(h.label.textContent, '当前档案（未纳入目录）');
  h.emit('focus'); h.emit('focus');
  assert.equal(h.requests.length, 3);
  h.requests[2].reply({status: 'UNBOUND', account: null}); await flush();
  assert.equal(h.label.textContent, '未绑定账户');
});
