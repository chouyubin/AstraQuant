import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/data.js', import.meta.url), 'utf8').replace(/^import .*;\r?\n/gm, '');
const receipt = (changes = {}) => ({ id: 'saved-snapshot', status: 'BLOCKED', origin: 'OBSERVED_FREE',
  real_data_eligible: false, research_eligible: true, issues: [{ code: 'FINANCIALS_MISSING', path: 'financials', message: 'reports absent' }], ...changes });
const state = id => ({ account_setup: { account: { account_id: id } }, account_configuration: { status: 'CONFIGURED' }, snapshots: [] });
const deferred = () => { let resolve, reject; const promise = new Promise((a, b) => { resolve = a; reject = b; }); return { promise, resolve, reject }; };
class Element {
  constructor() { this.children = []; this.listeners = {}; this.value = ''; this.disabled = false; this._text = ''; this._html = ''; this.parentElement = null; }
  set textContent(value) { this._text = String(value); this._html = ''; this.children = []; }
  get textContent() { return this._text; }
  set innerHTML(value) { this._html = String(value); this._text = ''; this.children = []; }
  get innerHTML() { return this._html; }
  append(...nodes) { for (const node of nodes) { node.parentElement = this; this.children.push(node); } }
  replaceChildren(...nodes) { this.children = []; this._text = ''; this._html = ''; this.append(...nodes); }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  setAttribute() {}
  allText() { return this._text + this._html + this.children.map(node => node.allText()).join('\n'); }
}
function harness({ capture = async () => receipt(), imported = async () => receipt({ origin: 'IMPORTED_UNVERIFIED', research_eligible: false }), initial = state('a') } = {}) {
  const ids = ['capture-free-snapshot', 'free-data-begin', 'free-data-end', 'free-data-capability', 'free-data-help', 'snapshots', 'refresh-workbench', 'import-file', 'import-cutoff', 'import-submit', 'import-help'];
  const elements = new Map(ids.map(id => [id, new Element()]));
  for (const id of ['free-data-help', 'snapshots']) new Element().append(elements.get(id));
  const notices = [], calls = [], holder = { state: initial, refresh: null, refreshes: 0 };
  const context = vm.createContext({ console, Intl, Date, Promise, Object, Array, String, Boolean, Error,
    document: { getElementById: id => elements.get(id), createElement: () => new Element() },
    window: { aqnRefreshWorkbench: async () => { holder.refreshes++; } },
    getWorkbench: () => holder.state, onWorkbenchRefresh: fn => { holder.refresh = fn; },
    newCommandKey: () => 'controlled', notice: (title, body) => notices.push({ title, body }), renderResearchFollowup,
    captureFreeSnapshot: async (...args) => { calls.push('capture'); return capture(...args); },
    importSnapshot: async (...args) => { calls.push('import'); return imported(...args); },
  });
  vm.runInContext(source, context);
  elements.get('import-file').files = [{ text: async () => '{}' }];
  elements.get('import-cutoff').value = '2026-10-31T10:00:00+08:00';
  return { elements, holder, notices, calls,
    capture: () => elements.get('capture-free-snapshot').listeners.click(),
    import: () => elements.get('import-submit').listeners.click(),
    refresh(next = holder.state, error = null) { holder.state = next; holder.refresh(next, error); },
    text(id) { return elements.get(id).parentElement?.allText() || elements.get(id).allText(); },
  };
}

test('snapshot list shows exact missing domain and scoped eligibility without model authorization', () => {
  const h = harness({ initial: { ...state('a'), snapshots: [receipt()] } });
  const html = h.text('snapshots');
  assert.match(html, /财务：FINANCIALS_MISSING/); assert.match(html, /reports absent/);
  assert.match(html, /research_eligible=true（仅数据层范围判断）/);
  assert.match(html, /不代表模型输入已获准、完整研究就绪或交易资格/);
});

test('capture consumes real summary and unpublished end clamp instead of unconditional HTTP success', async () => {
  const h = harness({ capture: async () => receipt({ requested_end: '2026-10-31', covered_through: '2026-10-30', end_clamped: 'DAILY_BAR_NOT_PUBLISHED' }) });
  await h.capture();
  assert.match(h.notices[0].body, /FINANCIALS_MISSING/);
  assert.match(h.text('free-data-help'), /实际覆盖到 2026-10-30/);
  assert.equal(h.holder.refreshes, 1);
});

test('malformed HTTP success never claims confirmed import or capture', async () => {
  for (const action of ['capture', 'import']) {
    const h = harness({ capture: async () => null, imported: async () => ({ status: 'SAVED' }) });
    await h[action]();
    assert.match(h.notices[0].body, /SNAPSHOT_RECEIPT_UNCONFIRMED/);
    assert.equal(h.holder.refreshes, 0);
    assert.doesNotMatch(h.notices[0].title, /已导入/);
  }
});

test('source and field refusal records use original shared renderer and retain per-domain reasons', () => {
  const h = harness({ initial: { ...state('a'), research_team: {
    source_refresh: { status: 'SAVED', limitations: ['FINANCIAL_FETCH_UNAVAILABLE'], model_input_authorized: false, trade_eligible: false, hold_eligible: false, orders_created: 0 },
    limited_analysis: { status: 'NOT_READY', trade_eligible: false, hold_eligible: false, orders_created: 0,
      source_summary: { entries: [{ kind: 'FINANCIAL', instrument_id: 'CN.SH.600000', status: 'NOT_QUALIFIED', model_input_authorized: false,
        limitations: ['SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED'], field_status: [] }] } },
    news_followup: { status: 'NOT_READY', analysis_status: 'NOT_READY', trade_eligible: false, hold_eligible: false, orders_created: 0,
      resolutions: { 'CN.SH.600000': { status: 'SOURCE_UNAVAILABLE', error_code: 'NEWS_CONTROLLED_FAILURE' } } },
  } } });
  const html = h.text('snapshots');
  assert.match(html, /FINANCIAL_FETCH_UNAVAILABLE/); assert.match(html, /财务/);
  assert.match(html, /SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED/);
  assert.match(html, /NEWS_CONTROLLED_FAILURE/); assert.match(html, /本地保存不代表已获准模型输入/);
});

test('stable source errors remain visible and are not converted into source emptiness', async () => {
  const h = harness({ capture: async () => { throw new Error('ANALYSIS_SOURCE_EF_MARKET_ENTITLEMENT_REQUIRED'); } });
  await h.capture();
  assert.match(h.text('free-data-help'), /行情采集用途尚无可用核验依据/);
  assert.match(h.text('free-data-help'), /ANALYSIS_SOURCE_EF_MARKET_ENTITLEMENT_REQUIRED/);
  assert.equal(h.calls.length, 1);
});

test('refresh while capture or import waits cannot enable duplicate requests', async () => {
  for (const action of ['capture', 'import']) {
    const pending = deferred(); const h = harness({ capture: () => pending.promise, imported: () => pending.promise });
    const request = h[action](); await Promise.resolve(); await Promise.resolve();
    h.refresh(); await h[action]();
    assert.equal(h.calls.length, 1);
    assert.equal(h.elements.get(action === 'capture' ? 'capture-free-snapshot' : 'import-submit').disabled, true);
    pending.resolve(receipt()); await request;
  }
});

test('A-B-A discards stale capture success and import error without clearing the current account', async () => {
  for (const action of ['capture', 'import']) {
    const pending = deferred(); const h = harness({ capture: () => pending.promise, imported: () => pending.promise });
    const request = h[action](); await new Promise(resolve => setImmediate(resolve));
    assert.equal(h.calls.length, 1, 'request reached original import/capture API before account changed');
    h.refresh(state('b')); h.refresh(state('a'));
    if (action === 'capture') pending.resolve(receipt()); else pending.reject(new Error('old-import-error'));
    await request;
    assert.equal(h.notices.length, 0); assert.equal(h.holder.refreshes, 0);
    assert.doesNotMatch(h.text('free-data-help') + h.text('import-help'), /old-import-error|saved-snapshot/);
  }
});

test('account change during file read prevents sending file bytes to another account', async () => {
  const pending = deferred(); const h = harness();
  h.elements.get('import-file').files = [{ text: () => pending.promise }];
  const request = h.import(); h.refresh(state('b')); pending.resolve('{}'); await request;
  assert.equal(h.calls.length, 0); assert.equal(h.notices.length, 0);
});

test('unreadable account state removes old snapshot and source content', () => {
  const h = harness({ initial: { ...state('a'), snapshots: [receipt({ snapshot_id: 'secret-old-id' })] } });
  h.refresh(null, new Error('offline'));
  assert.doesNotMatch(h.text('snapshots'), /saved-snapshot|secret-old-id|reports absent/);
  assert.match(h.text('snapshots'), /状态不可读取/);
  assert.equal(h.elements.get('capture-free-snapshot').disabled, true);
});
