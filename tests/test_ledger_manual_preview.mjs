import assert from 'node:assert/strict';

globalThis.crypto ??= { randomUUID: () => 'controlled-order-key' };
const sessionStore = new Map();
globalThis.sessionStorage = { getItem: (key) => sessionStore.get(key) ?? null, setItem: (key, value) => sessionStore.set(key, String(value)), removeItem: (key) => sessionStore.delete(key) };
globalThis.window = {
  location: { hash: '#/ledger' },
  __AQN_TOKEN: 'controlled-token',
  addEventListener() {},
  confirm() { throw new Error('the test must set its confirmation result explicitly'); },
};
globalThis.document = {
  getElementById() { return null; },
  querySelectorAll() { return []; },
  addEventListener() {},
};

const { renderLedger, ledgerActions, orderTicket } = await import('../src/aq_next/static/js/views/ledger.js');
const { refresh } = await import('../src/aq_next/static/js/terminal/store.js');
const { manualOrderPreviewConfirmationText, requestManualOrderPreviewConfirmation } = await import('../src/aq_next/static/js/api.js');

const unknownPhaseText = manualOrderPreviewConfirmationText({
  operation: 'SUBMIT',
  proposed_terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, execution_phase: 'FUTURE_PHASE_V2' },
});
assert.match(unknownPhaseText, /交易阶段：FUTURE_PHASE_V2/,
  'an unknown server-provided phase remains visible verbatim');

const current = {
  stage: 'ENGINEERING_VALIDATION',
  user_paper_uat: 'NOT_READY',
  broker_enabled: false,
  live_enabled: false,
  snapshots: [],
  results: [],
  resource_gaps: [],
  recovery_errors: [],
  application: null,
  scheduler: null,
  readiness: null,
  validation: null,
  runtime: {
    ledger_capability: true,
    ledger: {
      account_id: 'controlled-account',
      version: 23,
      cash: '100000.00',
      initial_cash: '100000.00',
      lots: [],
      orders: {
        'controlled-order': {
          order_id: 'controlled-order',
          state: 'ACCEPTED',
          terms: { side: 'BUY', instrument_id: 'CN.SH.600000', quantity: 100, limit_price: '9.80' },
        },
      },
      events: [],
      new_enabled: false,
    },
  },
};

const requests = [];
const previewsByKey = new Map();
const previewReplies = [];
const confirmReplies = [];
let previewNumber = 0;
function makePreview(request) {
  previewNumber += 1;
  const { command_key: _commandKey, schema: _schema, account_id, expected_ledger_version, operation, ...terms } = request;
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1',
    status: 'PREVIEW_READY',
    preview_id: `preview-${previewNumber}`,
    preview_digest: `digest-${previewNumber}`,
    account_id,
    ledger_version: expected_ledger_version,
    operation,
    original_terms: operation === 'SUBMIT' ? null : { order_id: terms.order_id, side: 'BUY', instrument_id: 'CN.SH.600000', quantity: 100 },
    proposed_terms: operation === 'SUBMIT'
      ? { instrument_id: terms.instrument_id, side: terms.side, quantity: terms.quantity,
          execution_phase: terms.phase_id || 'CONTINUOUS',
          ...(terms.limit_price ? { limit_price: terms.limit_price } : {}), ...(terms.phase_id ? { phase_id: terms.phase_id } : {}) }
      : operation === 'CANCEL'
        ? { order_id: terms.order_id }
        : { order_id: terms.order_id, instrument_id: 'CN.SH.600000', side: 'BUY',
            quantity: terms.quantity ?? 100, limit_price: terms.limit_price ?? '9.80' },
    impact: {
      impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1',
      estimated_fee_total: operation === 'CANCEL' ? '0.00' : '5.00',
      already_incurred_fees: { order_id: terms.order_id ?? null, total: operation === 'SUBMIT' ? '0.00' : '1.20', lines: {} },
      cash: {
        available_before: '100000.00',
        available_after_reservation_change: operation === 'CANCEL' ? '101005.00' : '98995.00',
        ...(operation === 'CANCEL' ? {} : { owner_resource_requirement: '1005.00' }),
      },
      sellable_quantity: {
        total_sellable_shares: 500,
        reserved_shares_before: 100,
        reserved_shares_after_reservation_change: operation === 'CANCEL' ? 0 : 100,
        available_to_sell_before: 400,
        available_to_sell_after_reservation_change: operation === 'CANCEL' ? 500 : 400,
        currently_sellable: 400,
        after_reservation_change: operation === 'CANCEL' ? 500 : 400,
        reservation_available_delta: operation === 'CANCEL' ? 100 : 0,
      },
      order_quantities: operation === 'SUBMIT'
        ? { new_order_after_acceptance: { total_quantity: terms.quantity, filled_quantity: 0, remaining_quantity: terms.quantity, cancelled_quantity: 0 } }
        : {
            original_order: {
              before_confirm: { total_quantity: 100, filled_quantity: 0, remaining_quantity: 100, cancelled_quantity: 0 },
              remaining_quantity_cancelled_on_confirm: 100,
            },
            ...(operation === 'REPLACE'
              ? { new_order_after_acceptance: { total_quantity: terms.quantity ?? 100, filled_quantity: 0, remaining_quantity: terms.quantity ?? 100, cancelled_quantity: 0 } }
              : {}),
          },
      reservation_delta: {
        cash: operation === 'CANCEL' ? '-1005.00' : operation === 'REPLACE' ? '0.00' : '1005.00',
        shares: operation === 'CANCEL' ? -100 : 0,
        cash_released: operation === 'SUBMIT' ? '0.00' : '1005.00',
        shares_released: operation === 'SUBMIT' ? 0 : 100,
      },
    },
    evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1', ledger_digest: 'ledger-digest', quote_ref: { price: '10.00', source: 'controlled-source' }, trusted_clock_ref: 'clock-ref' },
    expires_at: '2026-10-11T03:30:00Z',
    confirmable: true,
  };
}

globalThis.fetch = async (path, options = {}) => {
  const body = options.body ? JSON.parse(options.body) : null;
  requests.push({ path, method: options.method || 'GET', body });
  if (!options.method || options.method === 'GET') {
    assert.equal(path, '/api/workbench');
    return { ok: true, status: 200, json: async () => structuredClone(current) };
  }
  if (path === '/api/workbench/manual_order/preview') {
    const reply = previewReplies.shift() || makePreview(body);
    previewsByKey.set(body.command_key, reply);
    if (reply instanceof Error) throw reply;
    if (reply?.__httpError) {
      return { ok: false, status: reply.httpStatus, json: async () => reply.body };
    }
    return { ok: true, status: 200, json: async () => reply };
  }
  if (path === '/api/workbench/manual_order_confirmation_read') {
    return {
      ok: true,
      status: 200,
      json: async () => ({
        schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1',
        status: 'UNKNOWN',
        account_id: body.expected_account_id,
        command_key: body.command_key,
        preview_id: body.preview_id,
        preview_digest: body.preview_digest,
        expected_ledger_version: body.expected_ledger_version,
        read_only: true,
        error_code: 'MANUAL_CONFIRMATION_NOT_PROVEN',
        result: null,
      }),
    };
  }
  if (path === '/api/workbench/manual_order/confirm') {
    const reply = confirmReplies.shift();
    if (reply instanceof Error) throw reply;
    if (reply?.__httpError) {
      return { ok: false, status: reply.httpStatus, json: async () => reply.body };
    }
    const preview = previewsByKey.get(body.command_key);
    return {
      ok: true,
      status: 200,
      json: async () => (typeof reply === 'function' ? reply(body, preview) : reply) || {
        schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',
        status: { SUBMIT: 'ACCEPTED', CANCEL: 'CANCELLED', REPLACE: 'REPLACED' }[preview.operation],
        preview_id: preview.preview_id,
        account_id: preview.account_id,
        ledger_version: preview.ledger_version + 1,
        operation: preview.operation,
        operation_receipt: { order_id: 'server-receipt', state: 'ACCEPTED' },
      },
    };
  }
  throw new Error(`unexpected write route: ${path}`);
};

await refresh();
const html = renderLedger(current);
assert.match(html, /data-act="submit-order"/, 'the main SPA renders its Paper submit action');
assert.match(html, /预览并确认 Paper 订单/, 'the main SPA presents the user decision without internal contract wording');
assert.match(html, /data-act="cancel-order"/, 'the main SPA renders pending-order cancellation');
assert.match(orderTicket(current), /data-act="submit-order"/);

const fields = new Map([
  ['#t-order-instrument', { value: '600000.SH' }],
  ['#t-order-side', { value: 'BUY' }],
  ['#t-order-phase', { value: '' }],
  ['#t-order-quantity', { value: '100' }],
  ['#t-order-limit', { value: '' }],
]);
const root = { querySelector(selector) { return fields.get(selector) || null; }, querySelectorAll() { return []; } };
let confirmResult = false;
const confirmations = [];
window.confirm = (message) => {
  confirmations.push(message);
  return confirmResult;
};

requests.length = 0;
await ledgerActions['submit-order'](root);
let posts = requests.filter((request) => request.method === 'POST');
assert.deepEqual(posts.map((request) => request.path), ['/api/workbench/manual_order/preview'],
  'declining a server preview never sends a confirmation');
assert.match(confirmations.at(-1), /本次 Paper 操作预览：/);
assert.match(confirmations.at(-1), /操作：提交订单/);
assert.match(confirmations.at(-1), /证券：CN\.SH\.600000/);
assert.match(confirmations.at(-1), /方向：买入/);
assert.match(confirmations.at(-1), /数量：100 股/);
assert.match(confirmations.at(-1), /预计费用（按完整委托数量）：5\.00 元/);
assert.match(confirmations.at(-1), /可用资金（预览前）：100000\.00 元/);
assert.match(confirmations.at(-1), /可用资金（预览后）：98995\.00 元/);
assert.match(confirmations.at(-1), /资金冻结变动（正数增加、负数释放）：1005\.00 元/);
assert.match(confirmations.at(-1), /可卖持仓总量（未扣订单预留）：500 股/);
assert.match(confirmations.at(-1), /当前可卖数量：400 股/);
assert.match(confirmations.at(-1), /操作后可卖数量：400 股/);
assert.match(confirmations.at(-1), /预览有效期至：2026-10-11T03:30:00Z/);
assert.match(confirmations.at(-1), /交易阶段：连续竞价（原路径）/,
  'the server-provided continuous phase uses the ticket’s existing Chinese label');
assert.doesNotMatch(confirmations.at(-1), /preview-1|digest-1|command_key|校验依据|\{"/,
  'the primary confirmation never exposes technical IDs or raw JSON');
assert.equal(posts[0].body.schema, 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1');
assert.equal(posts[0].body.operation, 'SUBMIT');
assert.equal(posts[0].body.account_id, 'controlled-account');
assert.equal(posts[0].body.expected_ledger_version, 23);
assert.equal(posts[0].body.instrument_id, 'CN.SH.600000');
assert.equal(posts[0].body.side, 'BUY');
assert.equal(posts[0].body.quantity, 100);
assert.equal(Object.hasOwn(posts[0].body, 'phase_id'), false, 'the existing continuous path stays implicit');
const declinedPreviewKey = posts[0].body.command_key;

confirmResult = true;
requests.length = 0;
await ledgerActions['submit-order'](root);
posts = requests.filter((request) => request.method === 'POST');
const submitPreview = posts.find((request) => request.path.endsWith('/preview'));
const submitConfirm = posts.find((request) => request.path.endsWith('/confirm'));
assert.ok(submitPreview && submitConfirm, 'the main SPA calls owner preview before owner confirm');
assert.notEqual(submitPreview.body.command_key, declinedPreviewKey, 'a declined preview starts a fresh explicit intent');
assert.equal(submitConfirm.body.command_key, submitPreview.body.command_key,
  'preview and confirm share one command key across separate server idempotency namespaces');
assert.deepEqual(Object.keys(submitConfirm.body).sort(), [
  'command_key', 'expected_account_id', 'expected_ledger_version', 'preview_digest', 'preview_id', 'schema',
]);
assert.equal(submitConfirm.body.schema, 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1');
assert.equal(submitConfirm.body.expected_account_id, 'controlled-account');
assert.equal(submitConfirm.body.expected_ledger_version, 23);
assert.equal(Object.hasOwn(submitConfirm.body, 'quantity'), false, 'confirmation carries no mutable order terms');
assert.equal(requests.some((request) => request.path === '/api/workbench/manual_order'), false,
  'the main SPA no longer bypasses preview with the direct submission route');

requests.length = 0;
await ledgerActions['cancel-order'](null, { getAttribute(name) { return name === 'data-order' ? 'controlled-order' : null; } });
posts = requests.filter((request) => request.method === 'POST');
const cancelPreview = posts.find((request) => request.path.endsWith('/preview'));
const cancelConfirm = posts.find((request) => request.path.endsWith('/confirm'));
assert.equal(cancelPreview.body.operation, 'CANCEL');
assert.equal(cancelPreview.body.order_id, 'controlled-order');
assert.equal(cancelConfirm.body.command_key, cancelPreview.body.command_key);
assert.equal(Object.hasOwn(cancelConfirm.body, 'order_id'), false);

confirmReplies.push((_body, preview) => ({
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'STALE',
  preview_id: preview.preview_id, account_id: preview.account_id,
  ledger_version: preview.ledger_version, operation: 'SUBMIT', error_code: 'MANUAL_ORDER_PREVIEW_STALE',
}));
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /MANUAL_ORDER_PREVIEW_STALE/);
const staleCalls = requests.filter((request) => request.method === 'POST');
const staleConfirm = staleCalls.find((request) => request.path.endsWith('/confirm'));
assert.equal(staleCalls.length, 2, 'a stale confirmation does not auto-confirm a refreshed preview');
const staleKey = staleConfirm.body.command_key;
confirmResult = true;
requests.length = 0;
await ledgerActions['submit-order'](root);
const freshCalls = requests.filter((request) => request.method === 'POST');
assert.equal(freshCalls.filter((request) => request.path.endsWith('/preview')).length, 1,
  'the operator must obtain a fresh owner preview after a stale refusal');
assert.notEqual(freshCalls.find((request) => request.path.endsWith('/preview')).body.command_key, staleKey);

confirmReplies.push(new Error('network outcome unknown'));
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /原确认结果仍未知；可手动查询原持久回执，查询不会重发订单/);
const pendingTicket = orderTicket(current);
assert.match(pendingTicket, /查询原确认结果/);
assert.match(pendingTicket, /原确认结果仍未知；可手动查询原持久回执，查询不会重发订单/);
assert.doesNotMatch(pendingTicket, /preview-\d|digest-\d|command_key|\{"/,
  'the unknown-result main UI does not expose raw preview data');
const firstUnknownConfirm = requests.find((request) => request.path.endsWith('/confirm'));
assert.ok(firstUnknownConfirm);
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /原确认结果仍未知；可手动查询原持久回执，查询不会重发订单/);
const retryPosts = requests.filter((request) => request.method === 'POST');
assert.deepEqual(retryPosts.map((request) => request.path), ['/api/workbench/manual_order_confirmation_read'],
  'unknown confirmation performs a read-only lookup instead of resending the confirmation');
assert.deepEqual(retryPosts[0].body, firstUnknownConfirm.body);
assert.equal(retryPosts[0].body.preview_id, previewsByKey.get(retryPosts[0].body.command_key).preview_id);

await ledgerActions['submit-order'](root, { getAttribute(name) {
  if (name === 'data-manual-recovery') return 'retain';
  if (name === 'data-command') return firstUnknownConfirm.body.command_key;
  return null;
} });
assert.equal(orderTicket(current).includes('保留待核对记录并继续'), false,
  'the retained unknown identity is cleared locally before testing a fresh unknown preview');
previewReplies.push({
  schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'UNKNOWN',
  error_code: 'MANUAL_ORDER_PREVIEW_UNKNOWN',
});
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /原确认结果仍未知；可手动查询原持久回执，查询不会重发订单/);
const unknownPreviewFirst = requests.find((request) => request.path.endsWith('/preview'));
requests.length = 0;
await ledgerActions['submit-order'](root);
const unknownPreviewRetry = requests.filter((request) => request.path.endsWith('/preview'));
assert.equal(unknownPreviewRetry.length, 1, 'an unknown preview result retries the exact read-only intent');
assert.equal(unknownPreviewRetry[0].body.command_key, unknownPreviewFirst.body.command_key);
assert.deepEqual(unknownPreviewRetry[0].body, unknownPreviewFirst.body);

previewReplies.push({
  __httpError: true,
  httpStatus: 503,
  body: {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1',
    status: 'NOT_READY',
    error_code: 'MANUAL_ORDER_PREVIEW_NOT_READY',
    confirmable: false,
  },
});
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /MANUAL_ORDER_PREVIEW_NOT_READY/);
const notReadyCalls = requests.filter((request) => request.method === 'POST');
assert.deepEqual(notReadyCalls.map((request) => request.path), ['/api/workbench/manual_order/preview'],
  'typed HTTP NOT_READY stops before confirm and never falls back to direct submit');
const refusedPreviewKey = notReadyCalls[0].body.command_key;
confirmResult = false;
requests.length = 0;
await ledgerActions['submit-order'](root);
const freshPreview = requests.find((request) => request.path.endsWith('/preview'));
assert.notEqual(freshPreview.body.command_key, refusedPreviewKey,
  'known NOT_READY releases the preview intent for a future attempt');
assert.equal(requests.some((request) => request.path.endsWith('/confirm')), false);

confirmReplies.push({
  __httpError: true,
  httpStatus: 409,
  body: {
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',
    status: 'STALE',
    error_code: 'MANUAL_ORDER_PREVIEW_STALE',
    preview_id: 'http-stale-preview',
  },
});
confirmResult = true;
requests.length = 0;
await assert.rejects(ledgerActions['submit-order'](root), /MANUAL_ORDER_PREVIEW_STALE/);
assert.ok(requests.some((request) => request.path.endsWith('/confirm')),
  'typed HTTP stale status is read from the confirmation response');
assert.equal(orderTicket(current).includes('重试上次'), false,
  'a definitive HTTP stale refusal clears the pending confirmation lock');

class DialogElement {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.listeners = {};
    this.attrs = {};
    this.style = { cssText: '' };
    this.textContent = '';
    this.open = false;
    this.isConnected = true;
    this.returnValue = '';
  }
  append(...nodes) { this.children.push(...nodes); }
  appendChild(node) { this.children.push(node); return node; }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener(type, listener) { this.listeners[type] = listener; }
  showModal() { this.open = true; }
  close(value) {
    this.open = false;
    this.returnValue = value;
    this.listeners.close?.();
  }
  focus() {}
  remove() { this.isConnected = false; }
}
const dialogNodes = [];
document.createElement = (tag) => {
  const node = new DialogElement(tag);
  dialogNodes.push(node);
  return node;
};
document.body = { children: [], appendChild(node) { this.children.push(node); } };
document.activeElement = null;
const treeText = (node) => [node.textContent, ...node.children.map(treeText)].join(' ');
const previewForDialog = {
  ...makePreview({
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1', command_key: 'diag-order-key',
    operation: 'SUBMIT', account_id: 'controlled-account', expected_ledger_version: 23,
    instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '9.80',
  }),
  preview_id: 'diagnostic-preview-id', preview_digest: 'diagnostic-preview-digest',
};
const dialogResult = requestManualOrderPreviewConfirmation(previewForDialog, 'diag-order-key');
const dialog = [...dialogNodes].reverse().find((node) => node.tag === 'dialog');
assert.equal(dialog.tag, 'dialog');
assert.equal(dialog.open, true, 'the browser path opens an explicit accessible confirmation dialog');
const dialogBody = dialog.children[1];
const diagnosticDetails = dialogBody.children.find((child) => child.tag === 'details');
assert.ok(diagnosticDetails, 'technical fields are available under an optional disclosure');
assert.equal(diagnosticDetails.children[0].textContent, '技术诊断（可选）');
const primaryText = treeText(dialogBody).replace(diagnosticDetails.children[1].textContent, '');
assert.match(primaryText, /请核对以下预览内容/);
assert.match(primaryText, /CN\.SH\.600000/);
assert.match(primaryText, /预计费用/);
assert.doesNotMatch(primaryText, /diagnostic-preview-id|diagnostic-preview-digest|diag-order-key|quote_ref|\{"/);
assert.match(diagnosticDetails.children[1].textContent, /diagnostic-preview-id/);
assert.match(diagnosticDetails.children[1].textContent, /diag-order-key/);
const actionButtons = dialog.children[2].children;
assert.equal(actionButtons[0].textContent, '返回修改');
assert.equal(actionButtons[1].textContent, '确认此操作');
actionButtons[1].listeners.click();
assert.equal(await dialogResult, true, 'only the explicit confirmation button accepts the preview');

const cancelledResult = requestManualOrderPreviewConfirmation(previewForDialog, 'diag-order-key-cancel');
const cancelledDialog = [...dialogNodes].reverse().find((node) => node.tag === 'dialog' && node.open);
cancelledDialog.children[2].children[0].listeners.click();
assert.equal(await cancelledResult, false, 'returning to edit does not confirm the order');

console.log('main SPA ledger uses owner preview/confirm DTO, typed HTTP refusal cleanup, stale refresh, and exact unknown-outcome retry');
