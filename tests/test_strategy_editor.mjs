// CONTROLLED DOM boundary: production editor/API -> original bootstrap HTTP.
// Only the browser DOM and legacy page's refresh host are supplied here.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';

class Element {
  constructor(value = '') { this.value = value; this.textContent = ''; this.listeners = {}; this.dataset = {}; this.style = {}; this.children = []; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  setAttribute() {}
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  async fire(type) { return this.listeners[type]?.({ preventDefault() {} }); }
}
const pageElements = new Map();
const page = id => {
  if (!pageElements.has(id)) pageElements.set(id, new Element());
  return pageElements.get(id);
};
globalThis.document = {
  activeElement: null,
  getElementById: id => id === 'global-notice' ? null : page(id),
  createElement: () => new Element(), createTextNode: text => new Element(text),
  querySelector: () => new Element(), querySelectorAll: () => [],
};
globalThis.window = { __AQN_TOKEN: process.env.AQN_STRATEGY_TOKEN, confirm: () => true, addEventListener() {}, dispatchEvent() {} };
const api = await import('../src/aq_next/static/js/api.js');
const store = await import('../src/aq_next/static/js/terminal/store.js');
const { renderStrategy, strategyActions } = await import('../src/aq_next/static/js/views/strategy.js');
const { captureDraft, restoreDraft } = await import('../src/aq_next/static/js/terminal/draft.js');
const realFetch = globalThis.fetch;
let loseNextSaveResponse = false;
const calls = [];
globalThis.fetch = async (path, options) => {
  const call = { path, body: options?.body ? JSON.parse(options.body) : null };
  calls.push(call);
  const response = await realFetch(new URL(path, process.env.AQN_STRATEGY_URL), options);
  if (path.endsWith('/save_strategy') && loseNextSaveResponse) {
    loseNextSaveResponse = false;
    await response.json();
    throw Error('CONTROLLED_RESPONSE_LOSS_AFTER_COMMIT');
  }
  return response;
};

test('unbound draft zero cannot claim execution; an explicit numeric binding can', () => {
  const strategy = { versions: [{ version: 0, title: 'draft', state: 'DRAFT' }], current: {}, bound_execution_version: null };
  assert.doesNotMatch(renderStrategy({ strategy_workspace: { strategy } }), /执行中/);
  assert.match(renderStrategy({ strategy_workspace: { strategy: { ...strategy, bound_execution_version: 0 } } }), /执行中/);
});

let fields = new Map();
let renderedMarkup = null;
const root = {
  querySelector: selector => fields.get(selector.slice(1)),
  querySelectorAll: () => [...fields].filter(([id]) => id !== 't-strategy-status').map(([, field]) => field),
};
const decode = value => value.replaceAll('&quot;', '"').replaceAll('&#39;', "'").replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&amp;', '&');
function repaint(state) {
  if (!state) return;
  const html = renderStrategy(state);
  // Match terminal.js: unchanged server markup keeps the mounted editor.
  if (html === renderedMarkup) return;
  const draft = captureDraft(root);
  fields = new Map();
  for (const [id, pattern] of [
    ['t-strategy-title', /id="t-strategy-title"[^>]*value="([^"]*)"/],
    ['t-strategy-base', /id="t-strategy-base"[^>]*value="([^"]*)"/],
    ['t-strategy-content', /id="t-strategy-content"[^>]*>([\s\S]*?)<\/textarea>/],
  ]) {
    const match = pattern.exec(html);
    assert.ok(match, `production render must contain ${id}`);
    const field = new Element(decode(match[1])); field.id = id; fields.set(id, field);
  }
  for (const id of ['t-strategy-version', 't-strategy-status']) { const field = new Element(); field.id = id; fields.set(id, field); }
  restoreDraft(root, draft, id => id);
  renderedMarkup = html;
}
const field = id => root.querySelector('#t-strategy-' + id);
const serverState = () => api.fetchWorkbench();
let originalMessages;
let originalArchive;

test('save receipts advance only the own CAS basis; polling, history, clear and response loss retain truth', { skip: !process.env.AQN_STRATEGY_URL }, async () => {
  const unsubscribe = store.subscribe(repaint);
  try {
    await store.refresh();
    originalMessages = store.getState().strategy_workspace.messages;
    originalArchive = await api.loadResearchArchive(process.env.AQN_STRATEGY_ARCHIVE);
    field('title').value = 'CONTROLLED 原生编辑合同';
    field('content').value = '第一版 <script>不能执行</script>';
    const first = await strategyActions['save-strategy'](root);
    assert.equal(first.strategy.version, 1);
    assert.equal(field('base').value, '1');
    field('content').value = '第二版';
    assert.equal((await strategyActions['save-strategy'](root)).strategy.version, 2);
    assert.equal(field('base').value, '2');
    assert.equal(store.getState().strategy_workspace.strategy.current.parent_version, 1);
    await api.saveStrategy({ title: '外部编辑', content: '第三版', baseVersion: 2 }, 'CONTROLLED-external');
    field('content').value = '尚未保存的本地编辑';
    await store.refresh();
    assert.equal(field('base').value, '2');
    assert.equal(field('content').value, '尚未保存的本地编辑');
    await assert.rejects(strategyActions['save-strategy'](root), /STRATEGY_VERSION_CONFLICT/);
    assert.equal(store.getState().strategy_workspace.strategy.current.version, 3);
    field('version').value = '1';
    strategyActions['load-strategy'](root);
    await store.refresh();
    assert.equal(field('base').value, '1');
    assert.equal(field('content').value, first.strategy.content);
    assert.match(field('status').textContent, /历史草稿/);
    await assert.rejects(strategyActions['save-strategy'](root), /STRATEGY_VERSION_CONFLICT/);
    field('version').value = '3';
    strategyActions['load-strategy'](root);
    const beforeClear = calls.length;
    window.confirm = () => false;
    strategyActions['clear-strategy'](root);
    assert.equal(field('content').value, '第三版');
    window.confirm = () => true;
    strategyActions['clear-strategy'](root);
    assert.equal(field('content').value, '');
    assert.equal(field('base').value, '3');
    assert.equal(calls.length, beforeClear, 'clearing the editor has no HTTP write');
    await store.refresh();
    assert.equal(field('content').value, '');
    assert.equal((await serverState()).strategy_workspace.strategy.current.content, '第三版');
    field('version').value = '3';
    strategyActions['load-strategy'](root);
    field('content').value = '第四版：响应丢失后复用原命令';
    loseNextSaveResponse = true;
    await assert.rejects(strategyActions['save-strategy'](root), /CONTROLLED_RESPONSE_LOSS/);
    assert.equal(field('base').value, '3');
    const retried = await strategyActions['save-strategy'](root);
    assert.equal(retried.strategy.version, 4);
    assert.equal(retried.strategy.idempotent, true);
    assert.equal(field('base').value, '4');
    const retryCalls = calls.filter(call => call.body?.content === field('content').value);
    assert.equal(retryCalls.length, 2);
    assert.equal(retryCalls[0].body.command_key, retryCalls[1].body.command_key);
    assert.deepEqual((await serverState()).strategy_workspace.messages, originalMessages);
    assert.deepEqual(await api.loadResearchArchive(process.env.AQN_STRATEGY_ARCHIVE), originalArchive);
    assert.ok(calls.filter(call => call.body).every(call => /\/(save_strategy|load_research_archive)$/.test(call.path)));
  } finally { unsubscribe(); }
});

test('legacy research editor pins historical and local drafts across real refreshes and preserves CAS', { skip: !process.env.AQN_STRATEGY_URL }, async () => {
  // The refresh scheduler is outside this DOM test. Its callback receives the
  // unmodified original HTTP response; the editor and API remain production.
  const appUrl = new URL('../src/aq_next/static/js/app.js', import.meta.url).href;
  registerHooks({ load(url, context, nextLoad) {
    return url === appUrl ? { format: 'module', shortCircuit: true,
      source: 'export function onWorkbenchRefresh(fn) { globalThis.__researchRefresh = fn; }' } : nextLoad(url, context);
  } });
  await import('../src/aq_next/static/js/pages/research.js');
  window.aqnRefreshWorkbench = async () => {
    const state = await serverState(); globalThis.__researchRefresh(state, null); return state;
  };
  await window.aqnRefreshWorkbench();
  // Untouched save is still a write intent. After commit + response loss,
  // polling must not change its body/key by silently adopting the new head.
  const lostStart = calls.length;
  loseNextSaveResponse = true;
  await page('strategy-save').fire('click');
  await window.aqnRefreshWorkbench();
  await page('strategy-save').fire('click');
  const lostSaves = calls.slice(lostStart).filter(call => call.path.endsWith('/save_strategy'));
  assert.equal(lostSaves.length, 2);
  assert.equal(lostSaves[0].body.command_key, lostSaves[1].body.command_key);
  assert.deepEqual(lostSaves[0].body, lostSaves[1].body);
  assert.equal((await serverState()).strategy_workspace.strategy.current.version, 5);
  page('strategy-version-select').value = '1';
  await page('strategy-load').fire('click');
  const oldText = page('strategy-draft').value;
  await window.aqnRefreshWorkbench();
  assert.equal(page('strategy-draft').value, oldText);
  assert.match(page('strategy-status').textContent, /历史草稿/);
  page('strategy-version-select').value = '5';
  await page('strategy-load').fire('click');
  page('strategy-draft').value = '第六版';
  await page('strategy-draft').fire('input');
  await page('strategy-save').fire('click');
  assert.equal((await serverState()).strategy_workspace.strategy.current.version, 6);
  page('strategy-draft').value = '本地未保存';
  await page('strategy-draft').fire('input');
  await api.saveStrategy({ title: '外部编辑二', content: '第七版', baseVersion: 6 }, 'CONTROLLED-external-two');
  await window.aqnRefreshWorkbench();
  assert.equal(page('strategy-draft').value, '本地未保存');
  await page('strategy-save').fire('click');
  assert.equal((await serverState()).strategy_workspace.strategy.current.version, 7);
  assert.match(page('strategy-status').textContent, /冲突/);
  page('strategy-version-select').value = '7';
  await page('strategy-load').fire('click');
  const beforeClear = calls.length;
  await page('strategy-clear').fire('click');
  assert.equal(calls.length, beforeClear);
  await window.aqnRefreshWorkbench();
  assert.equal(page('strategy-draft').value, '');
  assert.equal((await serverState()).strategy_workspace.strategy.current.content, '第七版');
  await page('strategy-save').fire('click');
  const current = (await serverState()).strategy_workspace.strategy.current;
  assert.equal(current.version, 8);
  assert.equal(current.content, '');
  assert.deepEqual((await serverState()).strategy_workspace.messages, originalMessages);
  assert.deepEqual(await api.loadResearchArchive(process.env.AQN_STRATEGY_ARCHIVE), originalArchive);
});
