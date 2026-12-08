import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import test from 'node:test';

const listeners = new Map();
globalThis.window = { location: { href: 'http://127.0.0.1/app/?mode=paper', search: '?mode=paper', hash: '#/home' }, addEventListener() {} };
globalThis.document = { querySelector: () => null, getElementById: () => null, addEventListener: (event, handler) => listeners.set(event, handler) };
globalThis.crypto ??= webcrypto;
const { localSandboxActions: actions, resetLocalSandboxUiState } = await import('../src/aq_next/static/js/views/local-sandbox.js');

function ticket() {
  resetLocalSandboxUiState();
  const symbol = { id: 'sandbox-order-symbol', value: '002023.SZ' };
  const price = { value: '8.04' };
  const mode = { value: 'IMMEDIATE_OR_PENDING' };
  const feedback = { innerHTML: '' };
  const fields = new Map([
    ['#sandbox-order-symbol', symbol],
    ['#sandbox-order-price', price],
    ['#sandbox-order-side', { value: 'BUY' }],
    ['#sandbox-order-quantity', { value: '100' }],
    ['#sandbox-order-mode', mode],
    ['[data-sandbox-ticket-resolution]', feedback],
    ['[data-sandbox-ticket-reference]', { textContent: '当前参考 8.04' }],
  ]);
  const form = {
    dataset: { sandboxMarketSymbol: '002023.SZ', sandboxRefPrice: '8.04', sandboxQuoteSource: 'OLD_SYMBOL_QUOTE' },
    querySelector: (selector) => fields.get(selector),
    querySelectorAll: () => [],
  };
  symbol.closest = () => form;
  const root = { querySelector: () => form };
  form.parentElement = root;
  const trigger = { closest: () => form };
  const selectSymbol = (value) => { symbol.value = value; listeners.get('input')({ target: symbol }); };
  return { symbol, price, mode, feedback, root, trigger, selectSymbol };
}

function mockEndpoint(t, directory) {
  const prior = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    const payload = options?.body ? JSON.parse(options.body) : null;
    requests.push({ url, payload });
    const data = url.endsWith('/symbols/resolve') ? await directory(payload.query)
      : url.endsWith('submit_order') ? { status: 'PENDING', order: { order_id: 'SBX-O-TEST', symbol: payload.symbol, limit_price: payload.limit_price, quantity: 100 } }
      : { status: 'OK' };
    return new Response(JSON.stringify(data), { headers: { 'Content-Type': 'application/json' } });
  };
  t.after(() => { globalThis.fetch = prior; });
  return requests;
}

const resolvable = { symbol: '601899.SH', name: '紫金矿业' };

test('quick ticket reuses the unknown receipt key and rotates it after success', async (t) => {
  const priorFetch = globalThis.fetch;
  const priorStorage = globalThis.sessionStorage;
  const storage = new Map();
  globalThis.sessionStorage = {
    getItem: key => storage.get(key),
    setItem: (key, value) => storage.set(key, value),
    removeItem: key => storage.delete(key),
  };
  t.after(() => { globalThis.fetch = priorFetch; globalThis.sessionStorage = priorStorage; });
  const keys = [];
  globalThis.fetch = async (url, options) => {
    if (!url.endsWith('submit_order')) return new Response('{}');
    const payload = JSON.parse(options.body);
    keys.push(payload.command_key);
    if (keys.length === 1) throw new TypeError('network disconnected after submit');
    return new Response(JSON.stringify({
      status: 'PENDING',
      order: { order_id: 'SBX-O-TEST', symbol: payload.symbol, quantity: 100, limit_price: payload.limit_price },
    }), { headers: { 'Content-Type': 'application/json' } });
  };
  const form = ticket();
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  assert.ok([...storage.values()].some(value => JSON.parse(value).key === keys[0]));
  const reopened = ticket();
  assert.equal((await actions['sandbox-submit-order'](reopened.root, reopened.trigger)).status, 'PENDING');
  assert.equal(keys[1], keys[0]);
  assert.ok(![...storage.values()].some(value => JSON.parse(value).key === keys[0]));
  await actions['sandbox-submit-order'](reopened.root, reopened.trigger);
  assert.notEqual(keys[2], keys[1]);
});

test('existing chart ticket retains only its own reference price and source', async (t) => {
  const requests = mockEndpoint(t, () => assert.fail('canonical chart symbol already resolved'));
  const form = ticket();
  await actions['sandbox-preview-order'](form.root, form.trigger);
  assert.deepEqual(requests[0].payload, {
    symbol: '002023.SZ', side: 'BUY', quantity: 100, limit_price: '8.04',
    reference_price: '8.04', quote_source: 'OLD_SYMBOL_QUOTE', execution_mode: 'IMMEDIATE_OR_PENDING',
  });
});

test('a changed Chinese symbol drops the previous quote and requires a new limit', async (t) => {
  const requests = mockEndpoint(t, (query) => {
    assert.equal(query, '紫金矿业');
    return { status: 'RESOLVED', match: resolvable };
  });
  const form = ticket();
  // Simulate a restored draft that changes the symbol without emitting input.
  form.symbol.value = '紫金矿业';
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  assert.deepEqual(requests.map(({ url }) => url), ['/api/local-sandbox/symbols/resolve']);
  assert.equal(form.price.value, '');
  assert.match(form.feedback.innerHTML, /填写限价/);
  form.price.value = '20.50';
  await actions['sandbox-submit-order'](form.root, form.trigger);
  const submitted = requests.find(({ url }) => url.endsWith('submit_order')).payload;
  assert.equal(submitted.symbol, '601899.SH');
  assert.equal(submitted.limit_price, '20.50');
  assert.equal(submitted.execution_mode, 'PENDING_LIMIT');
  assert.ok(!('reference_price' in submitted) && !('quote_source' in submitted));
});

test('unknown and ambiguous symbols block submit until corrected or selected in the ticket', async (t) => {
  const requests = mockEndpoint(t, (query) => query === '火星智造'
    ? { status: 'UNRESOLVED' }
    : { status: 'AMBIGUOUS', candidates: [resolvable, { symbol: '000001.SZ', name: '平安银行' }] });
  const form = ticket();
  form.selectSymbol('火星智造');
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  assert.match(form.feedback.innerHTML, /未识别/);
  form.selectSymbol('紫金');
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  assert.match(form.feedback.innerHTML, /请选择证券|请先选择证券/);
  assert.ok(requests.every(({ url }) => url.endsWith('/symbols/resolve')));
  const choice = { ...form.trigger, getAttribute: () => '601899.SH' };
  actions['sandbox-ticket-select-symbol'](form.root, choice);
  assert.equal(form.symbol.value, '601899.SH');
  assert.equal(await actions['sandbox-submit-order'](form.root, form.trigger), null);
  form.price.value = '20.50';
  await actions['sandbox-preview-order'](form.root, form.trigger);
  const preview = requests.at(-1).payload;
  assert.deepEqual(preview, {
    symbol: '601899.SH', side: 'BUY', quantity: 100, limit_price: '20.50', execution_mode: 'PENDING_LIMIT',
  });
});

test('a lookup returned after the user edits the symbol cannot submit an order', async (t) => {
  let completeLookup;
  const reply = new Promise((resolve) => { completeLookup = resolve; });
  const requests = mockEndpoint(t, () => reply);
  const form = ticket();
  form.selectSymbol('紫金矿业');
  const pending = actions['sandbox-submit-order'](form.root, form.trigger);
  form.selectSymbol('平安银行');
  completeLookup({ status: 'RESOLVED', match: resolvable });
  assert.equal(await pending, null);
  assert.equal(form.symbol.value, '平安银行');
  assert.equal(requests.length, 1);
});

test('a changed numeric code is resolved against the same directory as a name', async (t) => {
  const requests = mockEndpoint(t, (query) => {
    assert.equal(query, '601899');
    return { status: 'RESOLVED', match: resolvable };
  });
  const form = ticket();
  form.selectSymbol('601899');
  assert.equal(await actions['sandbox-preview-order'](form.root, form.trigger), null);
  form.price.value = '20.50';
  await actions['sandbox-preview-order'](form.root, form.trigger);
  assert.equal(requests.at(-1).payload.symbol, '601899.SH');
  assert.equal(requests.at(-1).payload.execution_mode, 'PENDING_LIMIT');
});

test('watchlist receipt focuses the first new stock and repeat focus carries no old quote', async (t) => {
  const sandbox = await import('../src/aq_next/static/js/views/local-sandbox.js');
  const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');
  const { homeConversationActions, homeMarketStatusContext, renderHome, selectHomeSymbol } = await import('../src/aq_next/static/js/views/home.js');
  resetLocalSandboxUiState();
  const previousFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = previousFetch; });
  let symbols = ['002023.SZ'];
  const state = () => ({
    stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [], runtime: null, scheduler: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    application: { mode: 'PAPER', status: 'NOT_READY', broker_capability: false, live_capability: false },
    account_setup: { status: 'NOT_INITIALIZED', account: null, can_initialize: true },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    local_sandbox: {
      account_id: 'sandbox', enabled: true, active: true,
      multi_agent: { watchlist_items: symbols.map(symbol => ({ symbol })) },
    },
  });
  let nextReceipt;
  const requests = [];
  const thread = { account_id: 'sandbox:sandbox', thread_id: 'HOME-THREAD-' + 'a'.repeat(32), title: '自选联动' };
  globalThis.fetch = async (path, options) => {
    if (path === '/api/workbench') return Response.json(state());
    if (path === '/api/workbench/home_thread_create') return Response.json({ status: 'CREATED', thread });
    if (path === '/api/workbench/home_thread_open') return Response.json({ status: 'READY', thread, items: [] });
    assert.equal(path, '/api/local-sandbox/chat/dispatch');
    const body = JSON.parse(options.body);
    assert.equal(body.thread_id, thread.thread_id);
    requests.push(body);
    return Response.json({ ...nextReceipt, thread_id: thread.thread_id, command_key: body.command_key });
  };
  const text = { value: '' };
  const root = { querySelector: selector => selector === '#home-chat-message' || selector === '[data-home-chat-input="message"]' ? text : null };
  const send = async (value, receipt) => {
    text.value = value;
    nextReceipt = receipt;
    return homeConversationActions['send-message'](root);
  };
  assert.ok(await refresh());
  selectHomeSymbol('002023.SZ');
  sandbox.setLocalSandboxMarketContext({
    symbol: '002023.SZ', referencePrice: '8.04', quoteSource: 'OLD_QUOTE', asOf: '2026-12-04T10:30:00+08:00',
  });
  symbols = ['002023.SZ', '601899.SH', '000001.SZ'];
  await send('关注紫金矿业和平安银行', {
    kind: 'ACTION_RECEIPT', receipt_id: 'ACTR-1', action_kind: 'WATCHLIST_ADDED',
    watchlist_focus_symbols: ['601899.SH', '000001.SZ'], display_preferences: { chart_watchlist: symbols },
  });
  assert.equal(homeMarketStatusContext(getState()).symbol, '601899.SH');
  assert.match(await renderHome(getState()), /data-sandbox-focused-strategy[^>]+601899\.SH/);
  assert.match(sandbox.renderLocalSandboxTradingPanel(getState()), /data-sandbox-market-symbol="601899\.SH" data-sandbox-ref-price=""/);

  selectHomeSymbol('002023.SZ');
  await send('再次关注紫金矿业', { kind: 'ACTION_RECEIPT', receipt_id: null, watchlist_focus_symbols: ['601899.SH'] });
  await send('这只股票怎么看', { kind: 'STATUS' });
  assert.deepEqual(requests.at(-1).market_hint, { symbol: '601899.SH', reference_price: '', quote_source: '', as_of: '', bars: [] });

  symbols = ['002023.SZ', '000001.SZ'];
  await send('撤销前一次新增', {
    status: 'UNDONE', receipt: { receipt_id: 'ACTR-1', kind: 'WATCHLIST_ADDED', symbols: ['601899.SH'], undone_at: '2026-12-05T01:00:00Z' },
    display_preferences: { chart_watchlist: symbols },
  });
  await renderHome(getState());
  assert.equal(homeMarketStatusContext(getState()).symbol, '002023.SZ');
});
