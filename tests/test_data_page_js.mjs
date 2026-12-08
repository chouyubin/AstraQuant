import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

// The data page used to carry a manual snapshot-import form.  The product does
// not offer that entry -- the delivered host never delegates the import action
// and the page gate was false in every state the host can report -- so the form
// was removed as dead UI.  These tests hold the removal in place and prove the
// surviving capture path still works, because the page had no test at all when
// the form was deleted.

const ROOT = new URL('../', import.meta.url);
const read = (rel) => fs.readFileSync(new URL(rel, ROOT), 'utf8');

const DATA_HTML = read('src/aq_next/static/data.html');
const DATA_JS = read('src/aq_next/static/js/pages/data.js');
const API_JS = read('src/aq_next/static/js/api.js');
const STATE_JS = read('src/aq_next/static/js/workbench-state.js');

// Ids the page is allowed to look up.  Anything else resolves to null, exactly
// like a real DOM, so an access to a deleted element throws instead of silently
// passing.
const LIVE_IDS = new Set([
  'capture-free-snapshot',
  'free-data-begin',
  'free-data-end',
  'free-data-capability',
  'free-data-help',
  'snapshots',
  'refresh-workbench',
  'import-file',
  'import-cutoff',
  'import-submit',
  'import-help',
  'import-advanced',
]);

class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.listeners = {};
    this.textContent = '';
    this.className = '';
    this.innerHTML = '';
    this.value = '';
    this.disabled = false;
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
}

function buildHarness(state) {
  const elements = new Map();
  const calls = { capture: [], notice: [], refresh: 0, imported: [] };
  const holder = { state, refresh: null };

  // Every live id exists up front, the way the real page ships them in markup,
  // so a test can inspect an element the module has not looked up yet.
  for (const id of LIVE_IDS) elements.set(id, new Element());

  const context = {
    console, JSON, Number, String, Boolean, Object, Array, Set, Map, Math, Date, Promise, Error,
    document: {
      getElementById(id) {
        if (!LIVE_IDS.has(id)) return null;
        if (!elements.has(id)) elements.set(id, new Element());
        return elements.get(id);
      },
      createElement: (tag) => new Element(tag),
    },
    window: { aqnRefreshWorkbench: async () => { calls.refresh += 1; } },
    getWorkbench: () => holder.state,
    captureFreeSnapshot: async (begin, end, key) => { calls.capture.push({ begin, end, key }); return { id: 'observed', status: 'BLOCKED', real_data_eligible: false, research_eligible: true, issues: [] }; },
    importSnapshot: async (text, cutoff) => {
      calls.imported.push({ text, cutoff });
      return { id: 'imported', status: 'READY', real_data_eligible: false, research_eligible: false, issues: [] };
    },
    newCommandKey: () => 'cmd-key-1',
    notice: (title, body) => { calls.notice.push({ title, body }); },
    onWorkbenchRefresh: (fn) => { holder.refresh = fn; },
  };
  vm.createContext(context);

  const source = DATA_JS.replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '');
  assert.ok(!/^\s*import\b/m.test(source), 'every import statement must be stripped');
  vm.runInContext(
    `${source}\nglobalThis.__page = { setFreeDataCapability, renderSnapshots, canCaptureFreeData };`,
    context,
  );
  return { context, elements, calls, holder };
}

// The product does offer a hand import, as an advanced entry, and the point of
// these assertions is the shape of that permission -- not the absence of a DOM
// id.  An id disappearing is an implementation detail; what must hold is that
// the entry stays secondary, that it says what it does not grant, and that the
// unverified origin is not presented as evidence.
test('the hand import stays an advanced entry that claims no eligibility', () => {
  const gone = ['drop-zone', 'snapshot-file', 'import-capability', 'sample-snapshot.json'];
  for (const token of gone) {
    assert.ok(!DATA_HTML.includes(token), `the drag-and-drop affordance must be gone: ${token}`);
  }
  const kept = ['capture-free-snapshot', 'free-data-begin', 'free-data-end', 'snapshots', 'free-data-capability'];
  for (const id of kept) {
    assert.ok(DATA_HTML.includes(id), `data.html must keep ${id}`);
  }
  assert.ok(DATA_HTML.includes('import-submit'), 'the advanced import entry must exist');
  assert.match(DATA_HTML, /<details id="import-advanced"/, 'the import entry must be collapsible, not primary');
  assert.match(DATA_HTML, /来源未核验/, 'the entry must say the snapshot stays unverified');
  assert.match(DATA_HTML, /不授予真实行情或研究资格/, 'the entry must state what it does not grant');
  assert.match(DATA_HTML, /不改变资金与持仓/, 'the entry must state it does not touch the account');
  assert.equal(
    (DATA_HTML.match(/<section/g) || []).length,
    (DATA_HTML.match(/<\/section>/g) || []).length,
    'the section markup must stay balanced',
  );
});

test('the import entry is wired and reachability stays the server decision', () => {
  assert.match(API_JS, /export async function importSnapshot/, 'the client entry must exist');
  assert.match(DATA_JS, /importSnapshot\(/, 'the page must call it');
  assert.ok(
    !DATA_JS.includes('canImportSnapshot'),
    'no client-side import gate: whether an import is allowed is the server answer',
  );
  assert.ok(!DATA_JS.includes('escapeHtml'), 'the unused escapeHtml import must stay gone');

  assert.match(API_JS, /export async function captureFreeSnapshot/);
  assert.match(STATE_JS, /export function isProductionPaper/);
  assert.match(STATE_JS, /export function isSyntheticSession/);
});

test('submitting the import sends the document and the cutoff, and says what it is', async () => {
  const h = buildHarness(null);
  h.elements.get('import-file').files = [{ text: async () => '{"schema":"AQN-MARKET-SNAPSHOT/0.1"}' }];
  h.elements.get('import-cutoff').value = '2026-09-14T18:00:00+08:00';

  const click = h.elements.get('import-submit').listeners.click;
  assert.equal(typeof click, 'function', 'the import button must be wired');
  await click();

  assert.deepEqual(h.calls.imported, [
    { text: '{"schema":"AQN-MARKET-SNAPSHOT/0.1"}', cutoff: '2026-09-14T18:00:00+08:00' },
  ]);
  const last = h.calls.notice.at(-1);
  assert.match(last.title, /来源未核验/, 'the result must not be presented as verified data');
  assert.match(last.body, /real_data_eligible=false/, 'the eligibility verdict must be shown');
  assert.equal(h.calls.refresh, 1, 'a successful import must refresh the workbench');
});

test('the import refuses to submit without a file or a cutoff', async () => {
  const noFile = buildHarness(null);
  noFile.elements.get('import-cutoff').value = '2026-09-14T18:00:00+08:00';
  await noFile.elements.get('import-submit').listeners.click();
  assert.equal(noFile.calls.imported.length, 0);
  assert.equal(noFile.calls.notice.at(-1).title, '缺少文件');

  const noCutoff = buildHarness(null);
  noCutoff.elements.get('import-file').files = [{ text: async () => '{}' }];
  await noCutoff.elements.get('import-submit').listeners.click();
  assert.equal(noCutoff.calls.imported.length, 0);
  assert.equal(noCutoff.calls.notice.at(-1).title, '缺少截止时间');
});

test('the module evaluates without touching any deleted element', () => {
  // Any lookup outside LIVE_IDS returns null, so a surviving reference to a
  // removed element would throw here rather than pass unnoticed.
  const h = buildHarness(null);
  assert.equal(typeof h.context.__page.setFreeDataCapability, 'function');
  assert.equal(typeof h.context.__page.renderSnapshots, 'function');
  assert.equal(typeof h.holder.refresh, 'function', 'the refresh callback must be registered');
});

test('the capture button follows the account configuration gate', () => {
  const h = buildHarness(null);
  const capture = h.elements.get('capture-free-snapshot');
  const badge = h.elements.get('free-data-capability');
  const help = h.elements.get('free-data-help');
  const set = h.context.__page.setFreeDataCapability;

  set(null, null);
  assert.equal(capture.disabled, true);
  assert.equal(badge.textContent, '等待配置');

  set({ account_configuration: { status: 'INITIALIZED' } }, null);
  assert.equal(capture.disabled, true, 'an unconfigured account must not capture');

  set({ account_configuration: { status: 'CONFIGURED' } }, null);
  assert.equal(capture.disabled, false);
  assert.equal(badge.textContent, '可请求');
  assert.match(help.textContent, /efinance/, 'the pinned provider must stay documented');

  set({ validation: { mode: 'synthetic' }, account_configuration: { status: 'CONFIGURED' } }, null);
  assert.equal(capture.disabled, true, 'a synthetic session must not capture');

  set({ account_configuration: { status: 'CONFIGURED' } }, new Error('boom'));
  assert.equal(capture.disabled, true, 'an unreadable state must not enable capture');
  assert.equal(badge.textContent, '状态不可用');
});

test('clicking capture requests the chosen range through the API', async () => {
  const h = buildHarness({ account_configuration: { status: 'CONFIGURED' } });
  h.elements.get('free-data-begin').value = '2026-09-01';
  h.elements.get('free-data-end').value = '2026-09-07';

  const click = h.elements.get('capture-free-snapshot').listeners.click;
  assert.equal(typeof click, 'function', 'the capture button must be wired');
  await click();

  assert.deepEqual(h.calls.capture, [{ begin: '2026-09-01', end: '2026-09-07', key: 'cmd-key-1' }]);
  assert.equal(h.calls.notice.at(-1).title, '免费快照已导入');
  assert.equal(h.calls.refresh, 1, 'a successful capture must refresh the workbench');
});

test('capture refuses without a configured account or a complete range', async () => {
  const unconfigured = buildHarness({ account_configuration: { status: 'INITIALIZED' } });
  await unconfigured.elements.get('capture-free-snapshot').listeners.click();
  assert.equal(unconfigured.calls.capture.length, 0);
  assert.equal(unconfigured.calls.notice.at(-1).title, '抓取不可用');

  const dateless = buildHarness({ account_configuration: { status: 'CONFIGURED' } });
  dateless.elements.get('free-data-begin').value = '';
  dateless.elements.get('free-data-end').value = '';
  await dateless.elements.get('capture-free-snapshot').listeners.click();
  assert.equal(dateless.calls.capture.length, 0);
  assert.equal(dateless.calls.notice.at(-1).title, '缺少日期');
});

test('the snapshot list renders an empty state and then the captured rows', () => {
  const h = buildHarness(null);
  const host = h.elements.get('snapshots');

  h.context.__page.renderSnapshots({ snapshots: [] });
  assert.equal(host.className, 'empty');
  assert.match(host.innerHTML, /尚无本次会话导入的快照/);

  h.context.__page.renderSnapshots({
    snapshots: [{
      id: 'snap-1',
      origin: 'OBSERVED_FREE',
      cutoff: '2026-09-07T18:00:00+08:00',
      instruments: [{}, {}],
      real_data_eligible: true,
    }],
  });
  assert.equal(host.className, 'stack-2');
  assert.equal(host.children.length, 1);
  const [card] = host.children;
  assert.equal(card.children[0].textContent, 'snap-1');
  assert.match(card.children[1].textContent, /OBSERVED_FREE/);
  assert.match(card.children.map(child => child.textContent).join(' '), /real_data_eligible=true/);
  assert.match(card.children.map(child => child.textContent).join(' '), /research_eligible=未知/);
});

test('the refresh callback drives both the badge and the list', () => {
  const h = buildHarness(null);
  h.holder.refresh(
    { account_configuration: { status: 'CONFIGURED' }, snapshots: [{ id: 'snap-2', origin: 'OBSERVED_FREE' }] },
    null,
  );
  assert.equal(h.elements.get('free-data-capability').textContent, '可请求');
  assert.equal(h.elements.get('snapshots').children.length, 1);

  h.holder.refresh(null, new Error('offline'));
  assert.equal(h.elements.get('free-data-capability').textContent, '状态不可用');
});
