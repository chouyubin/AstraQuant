import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import {
  CloseAvailableHistoryQuery,
  closeAvailableStatusText,
  closeAvailableCompletionText,
  closeAvailableReasonText,
  closeAvailableQuantityText,
  closeAvailableFeeText,
  closeAvailableDetailKeySupported,
} from '../src/aq_next/static/js/history-records.js';
import {
  visibleLedger, isCreditAccount, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
} from '../src/aq_next/static/js/workbench-state.js';

const ACCOUNT = 'controlled-close-history-account';
const DIGEST = 'a'.repeat(64);
const KEY = 'close:original/<unsafe>&键';
const pagePath = '/api/workbench/close_available_results_page';
const detailPath = '/api/workbench/close_available_result';
const progress = { submitted_quantity: 300, filled_quantity: 100, pending_fill_quantity: 100,
  terminal_without_fill_quantity: 100, residual_quantity: 200 };
function batch(overrides = {}) {
  return { sequence: 499, command_key: KEY, record_status: 'VALID', status: 'PARTIAL',
    completion_state: 'AWAITING_FILLS', current_result_available: true, ledger_version: 10,
    requires_new_preview: false, read_only: true, result_locator: { command_key: KEY },
    state_digest: DIGEST, attention_digest: DIGEST, error_code: null,
    summary: { instrument_count: 1, instruments: ['CN.SH.600000'], instruments_truncated: false,
      initial_held_quantity: 500, planned_quantity: 300, ...progress, estimated_fee_total: null }, ...overrides };
}
function page(overrides = {}) {
  return { schema: 'AQN-CLOSE-AVAILABLE-RESULT-PAGE/1', account_id: ACCOUNT, session_id: 'session-a',
    read_only: true, order: 'SEQUENCE_DESC', through: { sequence: 500, digest: DIGEST },
    financial_state_scope: 'CURRENT_READ_NOT_CUT_SNAPSHOT', items: [batch()], next_cursor: null,
    limit: 20, scanned_count: 2, scan_limit: 256, ...overrides };
}
function detail(overrides = {}) {
  return { schema: 'AQN-CLOSE-AVAILABLE-RESULT/1', status: 'PARTIAL', command_key: KEY,
    account_id: ACCOUNT, ledger_version: 10, read_only: true, requires_new_preview: false,
    receipt_state_meaning: 'ACCEPTED_IS_NOT_FILLED', completion_state: 'AWAITING_FILLS',
    items: [{ instrument_id: '<script>unsafe</script>', initial_held_quantity: 500,
      initial_sellable_quantity: 300, initial_reserved_quantity: 100, planned_quantity: 300,
      accepted_receipt_quantity: 300, ...progress, current_position_quantity: 400,
      residual_scope: 'INITIAL_BATCH_UNSUBMITTED', residual_reasons: ['T1_NOT_SELLABLE', 'RESERVED_BY_PENDING_SELL'],
      order_states: [{ order_id: 'original-order', state: 'PARTIALLY_FILLED' }] }], ...overrides };
}
function transport(responses) {
  const calls = [];
  return { calls, request: async (path, payload, options) => {
    assert.ok([pagePath, detailPath].includes(path), 'history must not call an execution route');
    calls.push({ path, payload, options });
    assert.ok(responses.length, 'no automatic scan or repeated financial requests');
    const response = responses.shift();
    if (response instanceof Error) throw response;
    return response;
  } };
}
const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};
const settle = async () => { await new Promise((resolve) => setImmediate(resolve)); };

test('fixed directory cut supports empty scan segments, previous navigation, and fresh first page', async () => {
  const empty = page({ items: [], next_cursor: 'older-segment', scanned_count: 256 });
  const older = page({ items: [batch({ sequence: 150 })], next_cursor: null });
  const io = transport([empty, older, page({ through: { sequence: 600, digest: 'b'.repeat(64) } })]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT);
  assert.equal(query.error, null);
  assert.equal(query.result.next_cursor, 'older-segment');
  assert.equal(io.calls.length, 1);
  await query.nextPage();
  assert.equal(query.pageIndex, 1);
  assert.equal(query.hasPrevious, true);
  assert.deepEqual(io.calls[1].payload, { cursor: 'older-segment', limit: 20 });
  await query.previousPage();
  assert.equal(query.pageIndex, 0);
  assert.equal(query.cut.sequence, 500);
  assert.equal(io.calls.length, 2, 'returning to the cursorless first page must not acquire a later cut');
  await query.refresh();
  assert.equal(query.cut.sequence, 600);
  assert.deepEqual(io.calls[2].payload, { limit: 20 });
});

test('notification locator reads original key outside first page with transport key preservation', async () => {
  const io = transport([page({ items: [], next_cursor: 'older', scanned_count: 256 }), detail()]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT, { commandKey: KEY });
  assert.equal(query.detail.command_key, KEY);
  assert.equal(io.calls.length, 2);
  assert.deepEqual(io.calls[1].payload, { command_key: KEY });
  assert.equal(io.calls[1].options.preserveCommandKey, true);
  assert.equal(io.calls[1].options.timeoutMs, 20_000);
  assert.ok(io.calls[1].options.signal instanceof AbortSignal);
  await query.select(null);
  assert.equal(query.detail, null);
  assert.equal(query.detailError.code, 'CLOSE_HISTORY_DETAIL_KEY_UNSUPPORTED');
  await query.select('missing-from-visible-page');
  assert.equal(io.calls.length, 2);
});

test('account switch discards late directory and detail responses even if transport ignores abort', async () => {
  const pendingPage = deferred();
  const pendingDetail = deferred();
  const io = transport([pendingPage.promise, page({ account_id: 'account-b' }), pendingDetail.promise,
    page({ account_id: 'account-c' })]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  const first = query.setAccountId(ACCOUNT);
  await query.setAccountId('account-b');
  pendingPage.resolve(page());
  await first;
  assert.equal(query.result.account_id, 'account-b');
  assert.equal(io.calls[0].options.signal.aborted, true);
  const selecting = query.select(KEY);
  await query.setAccountId('account-c');
  pendingDetail.resolve(detail({ account_id: 'account-b' }));
  await selecting;
  assert.equal(query.result.account_id, 'account-c');
  assert.equal(query.detail, null);
  assert.equal(query.detailError, null);
  assert.equal(io.calls[2].options.signal.aborted, true);
});

test('refresh cancels stale detail and replaces the directory without restoring the old result', async () => {
  const pending = deferred();
  const io = transport([page(), pending.promise, page({ items: [], scanned_count: 0 })]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT);
  const selecting = query.select(KEY);
  await query.refresh();
  pending.resolve(detail());
  await selecting;
  assert.equal(query.detail, null);
  assert.equal(query.selectedKey, null);
  assert.deepEqual(query.result.items, []);
  assert.equal(io.calls[1].options.signal.aborted, true);
});

test('page errors, account/session/cut mismatch and malformed cursors fail closed', async () => {
  const variants = [
    page({ account_id: 'another-account' }), page({ read_only: false }),
    page({ session_id: 'another-session' }), page({ through: { sequence: 500, digest: 'b'.repeat(64) } }),
    page({ next_cursor: 'older' }), page({ next_cursor: 'x'.repeat(4097) }),
    page({ scanned_count: 257 }), page({ items: [batch({ command_key: null })] }),
    Object.assign(new Error('PAPER_SESSION_CLOSE_CURSOR_INVALID'), { code: 'PAPER_SESSION_CLOSE_CURSOR_INVALID' }),
  ];
  for (const broken of variants) {
    const io = transport([page({ next_cursor: 'older' }), broken]);
    const query = new CloseAvailableHistoryQuery(() => {}, io.request);
    await query.setAccountId(ACCOUNT);
    await query.nextPage();
    assert.ok(query.error);
    assert.equal(query.result, null);
    assert.equal(query.cut, null);
    assert.equal(query.hasPrevious, false);
    await query.nextPage();
    assert.equal(io.calls.length, 2);
  }
});

test('only twenty page cursors, the first page and current page are retained for long directories', async () => {
  const io = transport(Array.from({ length: 23 }, (_, index) => page({
    items: [batch({ sequence: 499 - index })], next_cursor: `cursor-${index + 1}`,
  })));
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT);
  for (let index = 0; index < 22; index += 1) await query.nextPage();
  assert.equal(query.pageStarts.length, 20);
  assert.equal(query.windowStartPageIndex, 3);
  assert.equal(query.pageIndex, 22);
  assert.equal(query.result.items[0].sequence, 477);
  assert.equal(query.firstPage.items[0].sequence, 499);
  assert.equal(io.calls.length, 23);
});

test('corrupt rows and cold plans remain visible with unknown financial values', async () => {
  const cold = batch({ status: 'UNKNOWN', completion_state: null, current_result_available: false,
    ledger_version: null, requires_new_preview: null, error_code: 'CURRENT_RESULT_UNAVAILABLE',
    summary: { ...batch().summary, submitted_quantity: null, filled_quantity: null, pending_fill_quantity: null,
      terminal_without_fill_quantity: null, residual_quantity: null } });
  const corrupt = batch({ sequence: 498, command_key: null, result_locator: null, record_status: 'CORRUPT',
    summary: null, status: 'UNKNOWN', current_result_available: false, ledger_version: null,
    requires_new_preview: null, completion_state: null, error_code: 'PAPER_SESSION_CLOSE_PLAN_INVALID' });
  const io = transport([page({ items: [cold, corrupt] })]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT);
  assert.equal(query.error, null);
  assert.equal(query.result.items.length, 2);
  assert.equal(query.result.items[0].summary.filled_quantity, null);
  assert.equal(closeAvailableQuantityText(null), '未知');
  assert.equal(closeAvailableFeeText(null), '未知（未确认）');
  assert.equal(closeAvailableFeeText('0'), '0 元');
});

test('detail rejects wrong account, command or write-capable data and preserves UNKNOWN', async () => {
  for (const broken of [detail({ account_id: 'wrong' }), detail({ command_key: 'wrong' }),
    detail({ read_only: false }), detail({ receipt_state_meaning: 'FILLED' })]) {
    const io = transport([page(), broken]);
    const query = new CloseAvailableHistoryQuery(() => {}, io.request);
    await query.setAccountId(ACCOUNT);
    await query.select(KEY);
    assert.equal(query.detail, null);
    assert.equal(query.detailError.code, 'CLOSE_HISTORY_DETAIL_INVALID');
  }
  const io = transport([page(), detail({ status: 'UNKNOWN', items: [], error_code: 'CLOSE_AVAILABLE_PLAN_NOT_FOUND' })]);
  const query = new CloseAvailableHistoryQuery(() => {}, io.request);
  await query.setAccountId(ACCOUNT);
  await query.select(KEY);
  assert.equal(query.detail.status, 'UNKNOWN');
  assert.match(closeAvailableStatusText(query.detail.status), /不能确认/);
});

// Execute only this new UI section. No old panels, browser, server or account is opened.
const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
const uiSource = source.slice(source.indexOf('function closeAvailableDetailElement('), source.indexOf('function strategyMessagePageDto('));
class Element {
  constructor(tag) { this.tagName = tag; this.children = []; this.textContent = ''; this.listeners = new Map(); this.attributes = {}; }
  append(...nodes) { this.children.push(...nodes); }
  insertBefore(node, before) { const index = this.children.indexOf(before); this.children.splice(index < 0 ? this.children.length : index, 0, node); }
  replaceChildren(...nodes) { this.children = nodes; this.textContent = ''; }
  setAttribute(key, value) { this.attributes[key] = value; }
  addEventListener(name, callback) { this.listeners.set(name, callback); }
  click() { if (!this.disabled) this.listeners.get('click')?.(); }
  set innerHTML(value) {
    this.staticHtml = value;
    for (const match of value.matchAll(/<(\w+)\b[^>]*\bid="([^"]+)"[^>]*>/g)) {
      const child = new Element(match[1]); child.id = match[2]; this.append(child);
    }
  }
  querySelector(selector) { return allElements(this).find((element) => element.id === selector.slice(1)) ?? null; }
}
const allElements = (element) => [element, ...element.children.flatMap(allElements)];
const allText = (element) => allElements(element).map((node) => node.textContent).join('\n');
function uiFixture(request) {
  const stack = new Element('div');
  const document = { createElement: (tag) => new Element(tag),
    querySelector: (selector) => selector === '.stack-4' ? stack : null,
    getElementById: (id) => allElements(stack).find((element) => element.id === id) ?? null };
  const context = vm.createContext({ document, post: request, CloseAvailableHistoryQuery,
    closeAvailableStatusText, closeAvailableCompletionText, closeAvailableReasonText,
    closeAvailableQuantityText, closeAvailableFeeText, closeAvailableDetailKeySupported });
  vm.runInContext(uiSource, context);
  return { context, stack, document, query: context.mountCloseAvailableHistory(document, request) };
}

test('DOM shows accepted versus filled, restricted remainder, fee unknown and literal original data', async () => {
  const io = transport([page(), detail()]);
  const { query, document } = uiFixture(io.request);
  await query.setAccountId(ACCOUNT);
  const rows = document.getElementById('close-history-items');
  const buttons = allElements(rows).filter((node) => node.tagName === 'button');
  assert.equal(buttons.length, 1);
  assert.equal(buttons[0].textContent, '查看只读详情');
  buttons[0].click();
  await settle();
  const host = document.getElementById('close-history-detail');
  const text = allText(host);
  assert.match(text, /已接受委托不等于已成交/);
  assert.match(text, /已接受委托数量（非成交）\n300/);
  assert.match(text, /已成交数量\n100/);
  assert.match(text, /本批次未提交余量\n200/);
  assert.match(text, /T\+1 可卖条件/);
  assert.match(text, /已有卖单占用/);
  assert.match(text, /预估费用\n未知（未确认）/);
  assert.match(text, /已记录成交费用\n未知（未确认）/);
  assert.match(text, /<script>unsafe<\/script>/);
  assert.ok(allElements(host).every((node) => node.tagName !== 'script' && node.tagName !== 'button'));
  assert.equal(io.calls.length, 2);
});

test('DOM allows continuing an empty scan and never turns corrupt/null-key rows into detail actions', async () => {
  const corrupt = batch({ command_key: null, result_locator: null, record_status: 'CORRUPT', summary: null,
    status: 'UNKNOWN', current_result_available: false, ledger_version: null, requires_new_preview: null });
  const io = transport([page({ items: [], scanned_count: 256, next_cursor: 'continue' }), page({ items: [corrupt] })]);
  const { query, document } = uiFixture(io.request);
  await query.setAccountId(ACCOUNT);
  assert.match(allText(document.getElementById('close-history-items')), /仍有更早记录/);
  assert.equal(document.getElementById('close-history-next').disabled, false);
  document.getElementById('close-history-next').click();
  await settle();
  const host = document.getElementById('close-history-items');
  assert.match(allText(host), /原记录损坏/);
  assert.match(allText(host), /结果未知，不能确认/);
  assert.equal(allElements(host).filter((node) => node.tagName === 'button').length, 0);
});

test('legacy long, C0 and whitespace keys retain VALID plans while unsupported exact detail requests stay closed', async () => {
  const oldKeys = ['legacy:' + 'x'.repeat(300), 'legacy:\u0000control', '   '];
  const items = oldKeys.map((command_key, index) => batch({ command_key, sequence: 499 - index,
    result_locator: { command_key }, status: 'UNKNOWN', current_result_available: false,
    ledger_version: null, requires_new_preview: null, completion_state: null,
    error_code: 'CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED', summary: { ...batch().summary,
      submitted_quantity: null, filled_quantity: null, pending_fill_quantity: null,
      terminal_without_fill_quantity: null, residual_quantity: null } }));
  const io = transport([page({ items, scanned_count: 3 })]);
  const { query, document } = uiFixture(io.request);
  await query.setAccountId(ACCOUNT, { commandKey: oldKeys[0] });
  assert.equal(query.error, null);
  assert.equal(query.result.items.length, 3);
  assert.ok(query.result.items.every((item) => item.record_status === 'VALID'));
  const host = document.getElementById('close-history-items');
  for (const key of oldKeys) {
    assert.ok(allText(host).includes(key));
    await query.select(key);
    assert.equal(query.detailError.code, 'CLOSE_HISTORY_DETAIL_KEY_UNSUPPORTED');
  }
  assert.match(allText(host), /原持仓 500，计划 300/);
  assert.match(allText(host), /旧批次标识不受原详情接口支持/);
  assert.match(allText(host), /计划仍保留，当前金融结果未知/);
  assert.match(allText(host), /已成交 未知/);
  assert.equal(allElements(host).filter((node) => node.tagName === 'button').length, 0);
  assert.equal(io.calls.length, 1);
});

test('available original UNKNOWN or recovery result may still have entirely unknown financial progress', async () => {
  const items = ['UNKNOWN', 'RECOVERY_REQUIRED'].map((status, index) => batch({ status, sequence: 499 - index,
    error_code: 'CLOSE_AVAILABLE_PROGRESS_UNAVAILABLE', summary: { ...batch().summary,
      submitted_quantity: null, filled_quantity: null, pending_fill_quantity: null,
      terminal_without_fill_quantity: null, residual_quantity: null } }));
  const io = transport([page({ items })]);
  const { query, document } = uiFixture(io.request);
  await query.setAccountId(ACCOUNT);
  assert.equal(query.error, null);
  const text = allText(document.getElementById('close-history-items'));
  assert.match(text, /已接受委托 未知（非成交）/);
  assert.match(text, /已成交 未知/);
  assert.match(text, /不能确认提交或成交/);
  assert.match(text, /结果需核对/);
  assert.doesNotMatch(text, /已成交 0/);
});

test('DOM renders read failures and UNKNOWN explicitly without completion or empty-account claims', async () => {
  const io = transport([page(), detail({ status: 'UNKNOWN', completion_state: null, items: [] }), new Error('source unavailable')]);
  const { query, document } = uiFixture(io.request);
  await query.setAccountId(ACCOUNT);
  await query.select(KEY);
  assert.match(allText(document.getElementById('close-history-detail')), /不能据此认定没有持仓或已经清仓/);
  await query.refresh();
  assert.match(document.getElementById('close-history-status').textContent, /读取失败/);
  assert.equal(document.getElementById('close-history-status').attributes.role, 'alert');
  assert.equal(allText(document.getElementById('close-history-items')).trim(), '');
  assert.equal(allText(document.getElementById('close-history-detail')).trim(), '');
});

test('page binding mounts a deep link and clears on workbench account loss or credit account', async () => {
  const io = transport([page({ items: [], scanned_count: 0 }), detail()]);
  const fixture = uiFixture(io.request);
  // The binding is tested against the same mount function with a fresh host.
  fixture.stack.children = [];
  let refresh;
  Object.assign(fixture.context, { URLSearchParams, visibleLedger, isCreditAccount,
    restoredHistoryAccountId, stoppedProfileHistoryAccountId,
    location: { search: `?account=${ACCOUNT}&close_available_command_key=${encodeURIComponent(KEY)}`, hash: '' },
    getWorkbench: () => ({
      account_setup: { status: 'INITIALIZED', account: { account_id: ACCOUNT, account_type: 'PAPER_SPOT' } },
      account_configuration: { status: 'CONFIGURED' },
    }),
    onWorkbenchRefresh: (callback) => { refresh = callback; },
    requestAnimationFrame: () => {}, $: (id) => fixture.document.getElementById(id),
  });
  const binding = source.slice(source.indexOf('const accountReviewId ='), source.indexOf('const strategyMessagesHistory ='));
  vm.runInContext(binding, fixture.context);
  await settle();
  assert.equal(io.calls.length, 2);
  assert.equal(io.calls[1].payload.command_key, KEY);
  assert.match(allText(fixture.document.getElementById('close-history-detail')), /原批次持仓/);
  await refresh(null, new Error('state unavailable'));
  assert.equal(allText(fixture.document.getElementById('close-history-detail')).trim(), '');
  assert.equal(fixture.document.getElementById('close-history-refresh').disabled, true);
  await refresh({ account_setup: { status: 'INITIALIZED', account: { account_id: 'credit', account_type: 'PAPER_CREDIT' } } });
  assert.equal(io.calls.length, 2);
});

test('page binding queries current close batches only when configured and keeps archive reads available', async () => {
  const io = transport([page({ items: [], scanned_count: 0 })]);
  const fixture = uiFixture(io.request);
  fixture.stack.children = [];
  const callbacks = [];
  const archiveAccountIds = [];
  const initialized = {
    stage: 'ACCOUNT_SETUP_NOT_READY',
    runtime: null,
    account_setup: { status: 'INITIALIZED', account: { account_id: ACCOUNT, account_type: 'PAPER_SPOT' } },
    account_configuration: { status: 'UNCONFIGURED' },
  };
  Object.assign(fixture.context, {
    URLSearchParams, visibleLedger, isCreditAccount, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
    location: { search: '', hash: '' }, getWorkbench: () => initialized,
    onWorkbenchRefresh: (callback) => callbacks.push(callback),
    mountStrategyMessagesHistory: () => null,
    mountCloseAvailableArchives: () => ({ setAccountId: (accountId) => archiveAccountIds.push(accountId) }),
  });
  vm.runInContext(source.slice(source.indexOf('const accountReviewId ='), source.indexOf('const accountReview = mountAccountReview')), fixture.context);
  await settle();
  assert.equal(io.calls.length, 0);
  assert.deepEqual(archiveAccountIds, [ACCOUNT]);
  const configured = { ...initialized, account_configuration: { status: 'CONFIGURED' } };
  for (const callback of callbacks) await callback(configured);
  assert.equal(io.calls.length, 1);
  assert.equal(io.calls[0].path, pagePath);
  assert.deepEqual(archiveAccountIds, [ACCOUNT, ACCOUNT]);
});

test('current and archived close batches keep verified restore and stopped read scopes', () => {
  const binding = source.slice(source.indexOf('const accountReviewId ='), source.indexOf('const closeAvailableHistory ='));
  const scope = vm.runInNewContext(binding + '\ncloseAvailableHistoryAccount', {
    visibleLedger, isCreditAccount,
    restoredHistoryAccountId: state => state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED' ? ACCOUNT : null,
    stoppedProfileHistoryAccountId: state => state.verifiedStoppedScope ? ACCOUNT : null,
  });
  for (const state of [
    { stage: 'PROFILE_RESTORE_COMPLETED_STOPPED', runtime: null },
    { stage: 'ACCOUNT_SETUP_NOT_READY', runtime: null, verifiedStoppedScope: true },
    { stage: 'ENGINEERING_VALIDATION', runtime: { ledger: { account_id: ACCOUNT, account_type: 'PAPER_SPOT' } } },
  ]) {
    assert.equal(scope(state), ACCOUNT);
    assert.equal(scope(state, null, { archives: true }), ACCOUNT);
    assert.equal(scope(state, new Error('unavailable')), null);
  }
});
