import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { runInNewContext } from 'node:vm';
import { captureDraft, restoreDraft, shouldDeferBackgroundRender } from '../src/aq_next/static/js/terminal/draft.js';

test('a background update defers to an active keyboard watchlist control', () => {
  const active = { tagName: 'BUTTON', matches: selector => selector.includes('[data-market-symbol]') };
  const root = { contains: child => child === active, querySelector: () => null };
  assert.equal(shouldDeferBackgroundRender(root, { documentRoot: { activeElement: active } }), true);
  assert.equal(shouldDeferBackgroundRender(root, { documentRoot: { activeElement: null } }), false);
});

test('draft restoration preserves a backwards selection without scrolling', () => {
  const input = { id: 'home-chat-message', value: '紫金矿业', selectionStart: 1, selectionEnd: 3, selectionDirection: 'backward' };
  const root = { querySelectorAll: () => [input] };
  const draft = captureDraft(root, { activeElement: input });
  let focused;
  let range;
  const replacement = {
    focus: options => { focused = options; },
    setSelectionRange: (...args) => { range = args; },
  };
  restoreDraft({ querySelector: () => replacement }, draft, id => id);
  assert.equal(replacement.value, input.value);
  assert.deepEqual(focused, { preventScroll: true });
  assert.deepEqual(range, [1, 3, 'backward']);
});

test('normal model options finishing during editing keep the conversation node mounted', async t => {
  const active = { tagName: 'TEXTAREA', value: '紫金矿业', selectionStart: 1, selectionEnd: 3, selectionDirection: 'backward' };
  const host = { contains: child => child === active };
  let repaints = 0;
  Object.defineProperty(host, 'outerHTML', { set() { repaints++; } });
  const root = { querySelector: selector => selector === '[data-home-conversation]' ? host : null };
  const original = { fetch: globalThis.fetch, document: globalThis.document, window: globalThis.window };
  t.after(() => Object.assign(globalThis, original));
  globalThis.window = { location: { search: '?mode=paper', hash: '#/home' }, addEventListener() {} };
  globalThis.document = { activeElement: active, addEventListener() {} };
  let completeRead;
  globalThis.fetch = (path) => {
    assert.equal(path, '/api/workbench/home_personal_chat_options');
    return new Promise(resolve => { completeRead = resolve; });
  };
  const { homeConversationActions } = await import('../src/aq_next/static/js/views/home.js');
  const pending = homeConversationActions['load-personal-models'](root);
  assert.equal(repaints, 0);
  completeRead(Response.json({ models: [{ service_id: 'local', model: 'fixture-model', remote: false }] }));
  await pending;
  assert.equal(repaints, 0);
  assert.equal(globalThis.document.activeElement, active);
  assert.deepEqual([active.value, active.selectionStart, active.selectionEnd, active.selectionDirection], ['紫金矿业', 1, 3, 'backward']);
});

test('a 503 retains and marks the mounted workbench and an unchanged recovery keeps its nodes', async () => {
  const code = readFileSync(new URL('../src/aq_next/static/js/terminal.js', import.meta.url), 'utf8')
    .replace(/^import .*\r?\n/gm, '').replace(/\r?\nstart\(\);\s*$/, '\nrender');
  let state = { local_sandbox: { account_id: 'sandbox' } };
  let error = null;
  let status = null;
  let paints = 0;
  const controlAttributes = new Map();
  const control = {
    hasAttribute: key => controlAttributes.has(key),
    setAttribute: (key, value) => controlAttributes.set(key, value),
    removeAttribute: key => controlAttributes.delete(key),
  };
  const rootAttributes = new Map();
  const handlers = new Map();
  const root = {
    querySelector: selector => selector === '[data-workbench-disconnected]' ? status : null,
    querySelectorAll: () => [control],
    hasAttribute: key => rootAttributes.has(key),
    setAttribute: (key, value) => rootAttributes.set(key, value),
    removeAttribute: key => rootAttributes.delete(key),
    prepend: child => { status = child; },
    set innerHTML(_markup) { paints++; },
    addEventListener: (type, listener, capture) => { if (capture) handlers.set(type, listener); },
  };
  const context = {
    getState: () => state, getError: () => error, isWorkbenchDisconnected: value => value?.status === 503,
    document: {
      getElementById: id => id === 'view-root' ? root : null,
      querySelectorAll: () => [], addEventListener() {},
      createElement: () => ({ setAttribute() {}, remove() { status = null; } }),
    },
    window: { location: { hash: '#/home' }, addEventListener() {} },
    bindActions() {}, shouldDeferBackgroundRender: () => false,
    renderHome: () => '<textarea>draft</textarea>',
    renderSetup() {}, renderStrategy() {}, renderTeam() {}, renderLedger() {},
  };
  const [render, bindShell] = runInNewContext(code + '\n;[render, bindShell]', context);
  bindShell();
  await render();
  state = null;
  error = Object.assign(new Error('HTTP 503'), { status: 503 });
  await render({ background: true });
  assert.equal(paints, 1);
  assert.match(status.textContent, /工作台失联.*HTTP 503/);
  assert.equal(controlAttributes.get('aria-disabled'), 'true');
  let blocked = false;
  handlers.get('click')({ type: 'click', target: { closest: () => control }, preventDefault() { blocked = true; }, stopImmediatePropagation() {} });
  assert.equal(blocked, true);
  state = { local_sandbox: { account_id: 'sandbox' } };
  error = null;
  await render({ background: true });
  assert.equal(paints, 1);
  assert.equal(status, null);
  assert.equal(controlAttributes.has('aria-disabled'), false);
});
