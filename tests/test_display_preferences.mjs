import assert from 'node:assert/strict';
import test from 'node:test';

let instance = 0;
async function page(preferences, fetcher, { storageThrows = false, localTheme = 'light' } = {}) {
  const attributes = new Map();
  const title = { textContent: '' };
  const body = { textContent: '' };
  const messages = [];
  globalThis.window = { __AQN_DISPLAY_PREFERENCES: preferences, __AQN_TOKEN: 'controlled-display-token' };
  globalThis.document = {
    documentElement: { setAttribute: (key, value) => attributes.set(key, value) },
    getElementById: () => ({
      querySelector: selector => selector === '.notice-title' ? title : body,
      classList: { add() { messages.push([title.textContent, body.textContent]); }, remove() {} },
    }),
  };
  globalThis.localStorage = {
    getItem() { if (storageThrows) throw new Error('blocked browser storage'); return localTheme; },
    setItem() { if (storageThrows) throw new Error('blocked browser storage'); },
  };
  globalThis.fetch = fetcher;
  const state = await import(new URL(`../src/aq_next/static/js/state.js?display=${++instance}`, import.meta.url));
  return { state, attributes, messages };
}

function response(theme, persisted = true) {
  return { ok: true, json: async () => ({ theme, persisted }) };
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

test('profile preferences initialize a fresh origin without issuing a write', async () => {
  const calls = [];
  const { state, attributes } = await page({ theme: 'dark', persisted: true }, async (path, options) => {
    calls.push({ path, options });
    return response('light');
  });
  state.initTheme();
  assert.equal(attributes.get('data-theme'), 'dark');
  assert.equal(state.store.get('themePersisted'), true);
  assert.equal(calls.length, 0);
  assert.deepEqual(await state.setTheme('light'), { theme: 'light', persisted: true });
  assert.equal(attributes.get('data-theme'), 'light');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/display-preferences');
  assert.equal(calls[0].options.headers['X-AQN-CSRF'], 'controlled-display-token');
  assert.deepEqual(JSON.parse(calls[0].options.body), { theme: 'light' });
});

test('new profiles start in dark mode and explicit light choices survive', async () => {
  const unexpectedWrite = async () => assert.fail('loading a page must not save preferences');
  const fresh = await page({ theme: 'light', persisted: false }, unexpectedWrite, { localTheme: null });
  fresh.state.initTheme();
  assert.equal(fresh.attributes.get('data-theme'), 'dark');
  const chosen = await page({ theme: 'light', persisted: true }, unexpectedWrite, { localTheme: 'dark' });
  chosen.state.initTheme();
  assert.equal(chosen.attributes.get('data-theme'), 'light');
});

test('blocked browser storage still allows the profile to save a theme', async () => {
  const { state, attributes } = await page(undefined, async () => response('dark'), { storageThrows: true });
  state.initTheme();
  assert.equal(attributes.get('data-theme'), 'light');
  assert.deepEqual(await state.setTheme('dark'), { theme: 'dark', persisted: true });
  assert.equal(state.store.get('themePersisted'), true);
});

test('rapid changes save in intent order and an older result cannot mark the latest intent saved', async () => {
  const first = deferred();
  const second = deferred();
  const calls = [];
  const { state, attributes } = await page({ theme: 'light', persisted: true }, async (_path, options) => {
    calls.push(JSON.parse(options.body));
    return calls.length === 1 ? first.promise : second.promise;
  });
  const dark = state.setTheme('dark');
  const light = state.setTheme('light');
  await Promise.resolve();
  assert.deepEqual(calls, [{ theme: 'dark' }]);
  assert.equal(attributes.get('data-theme'), 'light');
  first.resolve(response('dark'));
  await dark;
  assert.equal(state.store.get('themePersisted'), false);
  assert.deepEqual(calls, [{ theme: 'dark' }, { theme: 'light' }]);
  second.resolve(response('light'));
  await light;
  assert.equal(state.store.get('themePersisted'), true);
  assert.equal(state.store.get('theme'), 'light');
});

test('a failed save remains unconfirmed and a later change can recover', async t => {
  t.mock.method(globalThis, 'setTimeout', () => 0);
  let fail = true;
  const { state, attributes, messages } = await page({ theme: 'light', persisted: true }, async () => {
    if (fail) throw new Error('controlled transport failure');
    return response('light');
  });
  assert.deepEqual(await state.setTheme('dark'), { theme: 'dark', persisted: false });
  assert.equal(state.store.get('themePersisted'), false);
  assert.equal(attributes.get('data-theme'), 'dark');
  assert.match(messages[0][0], /未确认/);
  fail = false;
  assert.deepEqual(await state.setTheme('light'), { theme: 'light', persisted: true });
});

test('an older save failure cannot overwrite the latest display or show a stale warning', async t => {
  t.mock.method(globalThis, 'setTimeout', () => 0);
  const first = deferred();
  const next = deferred();
  let calls = 0;
  const { state, attributes, messages } = await page({ theme: 'light', persisted: true }, async () =>
    ++calls === 1 ? first.promise : next.promise);
  const dark = state.setTheme('dark');
  const light = state.setTheme('light');
  first.reject(new Error('controlled older failure'));
  await dark;
  assert.equal(messages.length, 0);
  assert.equal(attributes.get('data-theme'), 'light');
  next.resolve(response('light'));
  await light;
  assert.equal(state.store.get('themePersisted'), true);
});

test('an unconfirmed response cannot be presented as a durable save', async t => {
  t.mock.method(globalThis, 'setTimeout', () => 0);
  const { state } = await page({ theme: 'light', persisted: true }, async () => response('light'));
  assert.deepEqual(await state.setTheme('dark'), { theme: 'dark', persisted: false });
  assert.equal(state.store.get('themePersisted'), false);
});

test('a corrupt stored preference gives an explicit neutral display without a repair write', async t => {
  t.mock.method(globalThis, 'setTimeout', () => 0);
  let writes = 0;
  const { state, attributes, messages } = await page({
    theme: 'light', persisted: false, code: 'DISPLAY_PREFERENCES_INVALID',
  }, async () => { writes++; return response('dark'); });
  state.initTheme();
  assert.equal(attributes.get('data-theme'), 'light');
  assert.match(messages[0][0], /不可读取/);
  assert.equal(writes, 0);
});

test('invalid themes cannot emit a request or change the current display', async () => {
  let calls = 0;
  const { state, attributes } = await page({ theme: 'dark', persisted: true }, async () => {
    calls++;
    return response('light');
  });
  state.initTheme();
  assert.throws(() => state.setTheme('anything-else'), RangeError);
  assert.equal(calls, 0);
  assert.equal(attributes.get('data-theme'), 'dark');
});
