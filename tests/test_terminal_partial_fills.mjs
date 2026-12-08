import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';

const jsRoot = path.resolve(process.env.AQN_PARTIAL_UI_JS_ROOT || path.join(process.cwd(), 'src/aq_next/static/js'));
const read = (relative) => fs.readFileSync(path.join(jsRoot, relative), 'utf8');
const between = (source, start, end) => {
  const a = source.indexOf(start);
  const b = source.indexOf(end, a);
  assert.ok(a >= 0 && b > a, `source markers exist: ${start} .. ${end}`);
  return source.slice(a, b);
};
const escape = (value) => String(value ?? '').replace(/[&<>"']/g, (char) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[char]));
const asRows = (value) => Array.isArray(value) ? value.slice() : value && typeof value === 'object' ? Object.values(value) : [];
const ledgerRows = (ledger) => ({ orders: asRows(ledger?.orders) });
const visibleLedger = (state) => state?.runtime?.ledger || null;
const when = (value) => value == null || value === '' ? '—' : String(value);
const money = (value) => value == null || value === '' ? '—' : String(value);
const num = (value) => value == null || value === '' ? '—' : String(value);
const known = (value) => value == null || value === '' ? '—' : escape(value);
const emptyState = (_icon, title) => `<p>${escape(title)}</p>`;
const canControlRuntime = () => true;
const element = (tag) => ({ tag, children: [], listeners: {}, textContent: '', append(...items) { this.children.push(...items); }, addEventListener(name, callback) { this.listeners[name] = callback; }, setAttribute() {}, });

function evaluate(source, bindings, exports) {
  const context = vm.createContext({ ...bindings, Set, Map, Number, String, Boolean, Object, Array, Math, Date, Promise, Error, JSON, console, document: { createElement: element } });
  vm.runInContext(`${source.replace(/^export\s+(?=(?:async\s+)?function\b)/gm, '')}\nglobalThis.__exports = { ${exports.join(', ')} };`, context);
  return context.__exports;
}

const home = read('views/home.js');
const homeFunctions = [
  'let selectedInterval = "1d";',
  between(home, 'function ledgerFillRows(', '\nfunction hasZonedInstant('),
  between(home, 'function hasZonedInstant(', '\nfunction eventBarIndex('),
  between(home, 'function eventBarIndex(', '\nfunction buildOverlays('),
  between(home, 'function buildOverlays(', '\nfunction marketPanel('),
  between(home, 'function terminalFills(', '\nfunction runLogPanel('),
].join('\n');
const ledgerSource = read('views/ledger.js');
assert.match(ledgerSource, /^export function canonicalPaperInstrumentId\(/m, 'home reuses the existing ledger identity helper');
const canonicalizer = between(ledgerSource, 'export function canonicalPaperInstrumentId(', '\nfunction statusPill(')
  .replace(/^export\s+/, '');
const ledgerFunctions = [
  canonicalizer,
  between(ledgerSource, 'const ORDER_STATUS = {', '\nexport function canonicalPaperInstrumentId('),
  between(ledgerSource, 'function statusPill(', '\nfunction holdingsTable('),
  between(ledgerSource, 'export function orderExecutionSummary(', '\nfunction strategySwitchApplication(').replace(/^export\s+/, ''),
  between(ledgerSource, 'function orderFees(', '\nfunction ordersTable('),
  between(ledgerSource, 'function ordersTable(', '\nfunction directoryConfirmationIdentity('),
].join('\n');
const ledgerFns = evaluate(ledgerFunctions, { ledgerRows, canControlRuntime, esc: escape, known, money, num, when, emptyState, pendingManualConfirm: null }, ['canonicalPaperInstrumentId', 'ORDER_STATUS', 'ordersTable']);
const homeFns = evaluate(homeFunctions, { ledgerRows, visibleLedger, when, esc: escape, known, money, num, emptyState, canonicalPaperInstrumentId: ledgerFns.canonicalPaperInstrumentId }, ['buildOverlays', 'terminalFills']);

const simulation = read('pages/simulation.js');
const simulationDeclarations = between(simulation, 'const TERMINAL_ORDER_STATES = new Set(', '\nfunction renderManual(');
const simulationFns = evaluate(simulationDeclarations, { document: { createElement: element }, window: { confirm: () => true, aqnRefreshWorkbench: async () => {} }, cancelOrder: async () => ({}), replaceOrder: async () => ({}), newCommandKey: () => 'test', notice: () => {}, pendingManualConfirm: null }, ['TERMINAL_ORDER_STATES', 'orderControls']);

const F = (quantity, price, fees, event, occurredAt, confirmedAt = '2026-10-05T10:01:02+08:00') => ({
  quantity, price, fees, event_identity: event, occurred_at: occurredAt, confirmed_at: confirmedAt,
});
const ledger = {
  orders: {
    open: {
      order_id: 'open', state: 'PARTIALLY_FILLED', accepted_at: '2026-10-05T09:40:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
      fill_progress: { filled_quantity: 15, remaining_quantity: 85, cumulative_fees: '0.30', fills: [
        F(10, '10.01', '0.20', 'event-open-a', '2026-10-05T10:01:00+08:00'),
        F(5, '10.02', '0.10', 'event-open-b', null),
      ] },
      result: { price: '10.02', fees: '0.10', confirmed_at: '2026-10-05T10:01:02+08:00' },
    },
    cancelled: {
      order_id: 'cancelled', state: 'CANCELLED', accepted_at: '2026-10-05T09:41:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'SELL', quantity: 60, limit_price: '11.00' },
      fill_progress: { filled_quantity: 8, remaining_quantity: 0, cancelled_quantity: 52, cumulative_fees: '0.40', fills: [
        F(8, '11.01', '0.40', 'event-cancel', '2026-10-05T10:02:00+08:00'),
      ] },
      result: { price: '11.01', fees: '0.40', confirmed_at: '2026-10-05T10:02:02+08:00' },
    },
    expired: {
      order_id: 'expired', state: 'EXPIRED_PARTIAL', accepted_at: '2026-10-05T09:42:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 30, limit_price: '10.00' },
      fill_progress: { filled_quantity: 4, remaining_quantity: 0, cancelled_quantity: 26, cumulative_fees: '0.05', fills: [
        F(4, '10.00', '0.05', 'event-expired', '2026-10-05T10:03:00+08:00'),
      ] },
    },
    legacy: {
      order_id: 'legacy', state: 'FILLED', accepted_at: '2026-10-05T09:43:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 3, limit_price: '9.00' },
      result: { price: '9.05', fees: '0.02', confirmed_at: '2026-10-05T10:04:00+08:00' },
    },
    nofill: {
      order_id: 'nofill', state: 'NO_FILL', accepted_at: '2026-10-05T09:44:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
      result: { price: '10.00', fees: '99.00', confirmed_at: '2026-10-05T10:05:00+08:00' },
    },
  },
};
const state = { runtime: { ledger }, portfolio: { positions: [] } };
const bars = [
  { time: '2026-10-05', open: '10.00', high: '11.00', low: '9.00', close: '10.50', volume: 10 },
  { time: '2026-10-06', open: '10.50', high: '11.00', low: '9.50', close: '10.75', volume: 20 },
];

function childElements(node) {
  return [node, ...(node?.children || []).flatMap((child) => typeof child === 'object' && child !== null ? childElements(child) : [])];
}

test('home fill rows and K-line use each ledger fill once, with real event and confirmation times', () => {
  const html = homeFns.terminalFills(state);
  assert.match(html, /10\.01/);
  assert.match(html, /11\.01/);
  assert.match(html, /10\.00/);
  assert.match(html, /参考事件时间/);
  assert.match(html, /账本确认时间/);
  assert.doesNotMatch(html, /99\.00/);
  // The duplicate order.result fee is the last delta, not another fill.
  assert.equal((html.match(/0\.40/g) || []).length, 1);
  assert.match(html, /legacy/);
  const overlays = homeFns.buildOverlays(state, '600000.SH', bars);
  assert.equal(overlays.fills.length, 3, 'only fills with an observed occurred_at get K-line markers; confirmation time is not substituted');
  assert.ok(overlays.fills.every((fill) => fill.index === 0));
  assert.ok(overlays.fills.some((fill) => fill.tooltip.includes('event-open-a')));
  assert.ok(overlays.fills.some((fill) => fill.tooltip.includes('10 股')));
  assert.ok(!overlays.fills.some((fill) => fill.tooltip.includes('event-open-b')));
  assert.match(overlays.pendingLines[0].tooltip, /85 股/, 'the plotted remainder uses Ledger remaining_quantity');
  const incomplete = structuredClone(state);
  incomplete.runtime.ledger.orders.open.fill_progress.remaining_quantity = null;
  assert.equal(homeFns.buildOverlays(incomplete, '600000.SH', bars).pendingLines.length, 0, 'unknown remainder is not presented as the original order size');
});

test('home marks cumulative fee reconciliation failures as incomplete', () => {
  const malformed = structuredClone(ledger);
  malformed.orders.cancelled.fill_progress.cumulative_fees = '9.99';
  const html = homeFns.terminalFills({ runtime: { ledger: malformed } });
  assert.match(html, /部分成交进度字段未完整核验/);
});

test('home overlays match suffix and canonical fills without changing Ledger or weakening event-time requirements', () => {
  const aliasState = structuredClone(state);
  aliasState.runtime.ledger.orders.open.terms.instrument_id = '688001.SH';
  aliasState.runtime.ledger.orders.cancelled.terms.instrument_id = 'CN.SH.688001';
  const before = structuredClone(aliasState.runtime.ledger);
  const overlays = homeFns.buildOverlays(aliasState, '688001.SH', bars);

  assert.equal(overlays.fills.length, 2, 'suffix and canonical fills both map to the displayed instrument');
  assert.ok(overlays.fills.some((fill) => fill.tooltip.includes('event-open-a')));
  assert.ok(overlays.fills.some((fill) => fill.tooltip.includes('event-cancel')));
  assert.ok(!overlays.fills.some((fill) => fill.tooltip.includes('event-open-b')), 'missing occurred_at remains unplaced');
  assert.equal(overlays.pendingLines.length, 1);
  assert.match(overlays.pendingLines[0].tooltip, /85 股/);
  assert.deepEqual(aliasState.runtime.ledger, before, 'display normalization must not mutate authoritative Ledger identifiers');
});

test('ledger and simulation controls match authoritative partial order lifecycle', () => {
  const html = ledgerFns.ordersTable(ledger, { runtime: { ledger_capability: true } });
  const rowFor = (id) => html.split('<tr>').find((row) => row.includes(`<td>${id}</td>`)) || '';
  const openRow = rowFor('open');
  assert.match(openRow, /部分成交/);
  assert.match(openRow, /data-act="cancel-order"/, 'an active PARTIALLY_FILLED order can cancel only its remainder through the existing action');
  assert.match(ledgerFns.ORDER_STATUS.EXPIRED_PARTIAL, /部分成交后到期/);
  const expiredRow = rowFor('expired');
  assert.doesNotMatch(expiredRow, /data-act="cancel-order"/);

  const open = { state: 'PARTIALLY_FILLED', terms: { side: 'BUY', quantity: 100, limit_price: '10.00' } };
  const controls = simulationFns.orderControls('open', open, { application: { status: 'READY' } });
  assert.ok(childElements({ children: controls }).some((node) => node?.textContent === '撤销该订单'));
  for (const terminal of ['CANCELLED', 'EXPIRED_PARTIAL', 'REPLACED', 'FILLED']) {
    const terminalControls = simulationFns.orderControls('terminal', { ...open, state: terminal }, { application: { status: 'READY' } });
    assert.equal(childElements({ children: terminalControls }).filter((node) => node?.tag === 'button').length, 0, `${terminal} has no lifecycle actions`);
  }
});

test('PERSIST-PRODUCT3 ledger separates original decision, target day, acceptance and each fill confirmation', () => {
  const order = {
    order_id: 'daily-facts', state: 'PARTIALLY_FILLED', accepted_at: '2026-11-13T16:30:00+08:00',
    terms: { instrument_id: '600000.SH', side: 'BUY', quantity: 100,
      decision_at: '2026-11-13T16:01:02+08:00', target_date: '2026-11-16',
      timing_policy_id: 'NEXT_TRADING_DAY_DAILY_OPEN@1' },
    fill_progress: { filled_quantity: 20, remaining_quantity: 80, cancelled_quantity: 0, fills: [
      F(10, '10', '0.1', 'one', '2026-11-16T09:30:00+08:00', '2026-11-16T16:02:00+08:00'),
      F(10, '10', '0.1', 'two', null, '2026-11-16T16:01:00+08:00'),
    ] },
  };
  const ledger = { account_id: 'account-a', version: 9, orders: { 'daily-facts': order } };
  const state = { application: { runtime: { ledger }, evidence_polling: [{
    order_id: 'daily-facts', status: 'WAITING_FOR_EVIDENCE', reason: 'WAITING_FOR_KNOWLEDGE_TIME',
    next_retry_seconds: 12, execution_authority: false,
  }] } };
  const html = ledgerFns.ordersTable(ledger, state);
  assert.match(html, /研究／决策时间：2026-11-13T16:01:02/);
  assert.match(html, /目标 D\+1 交易日：2026-11-16/);
  assert.match(html, /受理时间：2026-11-13T16:30:00/);
  assert.match(html, /最近记账确认：2026-11-16T16:02:00/);
  assert.match(html, /模拟开盘时点：2026-11-16T09:30:00.*实际记账时间：2026-11-16T16:02:00/);
  assert.match(html, /模拟开盘时点：未知；实际记账时间：2026-11-16T16:01:00/);
  assert.match(html, /部分模拟成交/);
  assert.match(html, /完整 D\+1 日线后才确认/);
  assert.match(html, /WAITING_FOR_KNOWLEDGE_TIME.*12 秒/);
  assert.match(html, /data-act="cancel-order"/);
  assert.equal(order.state, 'PARTIALLY_FILLED');
});

test('daily order badges separate acceptance, complete-bar confirmation and simulation fill', () => {
  const terms = { instrument_id: 'CN.SH.600000', timing_policy_id: 'NEXT_TRADING_DAY_DAILY_OPEN@1' };
  for (const [state, label] of [
    ['ACCEPTED', '已受理 · 日线委托'],
    ['AWAITING_EVIDENCE', '待目标交易日完整日线确认'],
    ['FILLED', '已模拟成交'],
  ]) {
    const html = ledgerFns.ordersTable({ orders: [{ state, terms }] }, {});
    assert.ok(html.includes(`>${label}</span>`));
    assert.doesNotMatch(html, /模拟开盘时点：2026|实际记账时间：2026/);
  }
});

test('PERSIST-PRODUCT3 ledger does not invent missing times or reuse another account, version or duplicate wait record', () => {
  const order = { order_id: 'pending', state: 'ACCEPTED', created_at: '2026-11-13T16:00:00+08:00',
    terms: { side: 'BUY', quantity: 100, target_date: '2026-02-30' },
    result: { confirmed_at: '2026-11-16T16:01:00+08:00' } };
  const ledger = { account_id: 'account-a', version: 9, orders: { pending: order } };
  const poll = { order_id: 'pending', status: 'WAITING_FOR_EVIDENCE', reason: 'SOURCE_UNAVAILABLE', execution_authority: false };
  for (const [owner, records] of [
    [{ ...ledger, account_id: 'account-b' }, [poll]],
    [{ ...ledger, version: 8 }, [poll]],
    [ledger, [poll, poll]],
    [ledger, [{ ...poll, order_id: 'another-order' }]],
  ]) {
    const html = ledgerFns.ordersTable(ledger, { application: { runtime: { ledger: owner }, evidence_polling: records } });
    assert.match(html, /研究／决策时间：未知/);
    assert.match(html, /目标交易日：未知/);
    assert.match(html, /受理时间：未知/);
    assert.match(html, /原记录创建时间：2026-11-13T16:00:00/);
    assert.match(html, /未提供成交确认记录/);
    assert.match(html, /当前等待原因未提供/);
    assert.doesNotMatch(html, /目标 D\+1|SOURCE_UNAVAILABLE|2026-11-16T16:01:00/);
  }
  const unknownVersion = { ...ledger, version: undefined };
  assert.doesNotMatch(ledgerFns.ordersTable(unknownVersion, { application: {
    runtime: { ledger: unknownVersion }, evidence_polling: [poll],
  } }), /SOURCE_UNAVAILABLE/);
  const oldReceipt = { order_id: 'legacy-status', status: 'FILLED', at: '2026-11-13T16:05:00+08:00',
    result: { confirmed_at: '2026-11-16T16:03:00+08:00' } };
  const oldHtml = ledgerFns.ordersTable({ orders: [oldReceipt] }, {});
  assert.match(oldHtml, /原记录时间：2026-11-13T16:05:00/);
  assert.match(oldHtml, /最近成交确认：2026-11-16T16:03:00/);
  order.result.reason = 'CONFLICT';
  const conflict = ledgerFns.ordersTable(ledger, { application: { runtime: { ledger }, evidence_polling: [poll] } });
  assert.match(conflict, /证据存在冲突（CONFLICT）/);
  order.terms.decision_at = '<img src=x onerror=alert(1)>';
  order.terms.target_date = '<script>alert(1)</script>';
  order.terms.replay_clock_contract_id = 'original-replay-contract';
  const legacy = ledgerFns.ordersTable(ledger, {});
  assert.doesNotMatch(legacy, /<img|<script>/);
  assert.match(legacy, /历史回放记录/);
});
