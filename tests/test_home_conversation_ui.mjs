// Home conversation and temporary Paper order lifecycle contracts.
// The browser and Paper owners are deterministic local stubs; this is focused
// UI/API verification, not Browser UAT or qualification evidence.

import assert from 'node:assert/strict';
import { createHash, webcrypto } from 'node:crypto';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);
const requestLog = [];
const chatResponses = [];
const paperThreads = new Map();
const savedHomeChatResults = new Map();
const homeChatResultReads = [];
const previewResponses = [];
const confirmResponses = [];
const manualConfirmationDirectoryResponses = [];
const manualConfirmationDirectoryReads = [];
const manualConfirmationLookupResponses = [];
const manualConfirmationLookupReads = [];
const homeRequestTimeouts = [];
const optimizationBatchPosts = [];
const pausePosts = [];
let acceptPreview = false;
let state;
const weixinThreadId = 'HOME-THREAD-000000000000000000000000000000a1';
let weixinOpenFails = false;
let weixinThreadTurns = [];
let nextHomeChatResultReadGate = null;
let nextManualConfirmationDirectoryGate = null;

function jsonResponse(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, async json() { return body; } };
}

function waitUntilAborted(signal) {
  return new Promise((resolve, reject) => {
    const abort = () => {
      const error = new Error('request was aborted locally');
      error.name = 'AbortError';
      reject(error);
    };
    if (!signal) {
      reject(new Error('expected a bounded Home request signal'));
    } else if (signal.aborted) {
      abort();
    } else {
      signal.addEventListener('abort', abort, { once: true });
    }
  });
}

class MockElement {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.listeners = new Map();
    this.attrs = new Map();
    this.style = {};
    this.open = false;
    this.isConnected = false;
    this.disabled = false;
    this.textContent = '';
  }
  append(...items) { this.children.push(...items); }
  appendChild(item) { this.children.push(item); item.isConnected = true; return item; }
  addEventListener(type, fn) {
    const rows = this.listeners.get(type) || [];
    rows.push(fn);
    this.listeners.set(type, rows);
  }
  setAttribute(name, value) { this.attrs.set(name, String(value)); }
  getAttribute(name) { return this.attrs.get(name) ?? null; }
  removeAttribute(name) { this.attrs.delete(name); }
  focus() { globalThis.document.activeElement = this; }
  remove() { this.isConnected = false; }
  close(value) { this.returnValue = value; this.open = false; }
  showModal() {
    this.open = true;
    const visit = (node) => [node, ...(node.children || []).flatMap(visit)];
    const buttons = visit(this).filter((node) => node.tag === 'button');
    const label = acceptPreview ? '确认此操作' : '返回修改';
    const target = buttons.find((node) => node.textContent === label);
    queueMicrotask(() => target?.click());
  }
  click() {
    for (const fn of this.listeners.get('click') || []) fn({ target: this, preventDefault() {} });
  }
}

const selectedThreads = new Map();
const localStorageMock = {
  getItem: key => selectedThreads.get(key) ?? null,
  setItem: (key, value) => selectedThreads.set(key, String(value)),
  removeItem: key => selectedThreads.delete(key),
};
const domListeners = new Map();
const modalBody = new MockElement('body');
globalThis.window = { location: { hash: '#/home' }, localStorage: localStorageMock, __AQN_TOKEN: '', addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= webcrypto;
globalThis.crypto.randomUUID ??= () => `home-ui-${Math.random().toString(16).slice(2)}`;
globalThis.sessionStorage = {
  values: new Map(),
  getItem(key) { return this.values.get(key) ?? null; },
  setItem(key, value) { this.values.set(key, String(value)); },
  removeItem(key) { this.values.delete(key); },
};
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.document = {
  activeElement: null,
  body: modalBody,
  hidden: false,
  visibilityState: 'visible',
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  createElement: (tag) => new MockElement(tag),
  addEventListener(type, fn) {
    const listeners = domListeners.get(type) || [];
    listeners.push(fn);
    domListeners.set(type, listeners);
  },
  removeEventListener() {},
};
globalThis.CustomEvent = class CustomEvent {
  constructor(type, init = {}) { this.type = type; this.detail = init.detail ?? null; }
};

const ledger = {
  account_id: 'paper-home-conversation', account_type: 'PAPER_CASH', version: 4,
  cash: '100000.00', available_cash: '100000.00', initial_cash: '100000.00',
  new_enabled: true, paused: false, lots: [], orders: {},
};
state = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [], readiness: null,
  runtime: { ledger_capability: true, ledger },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: null, validation: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false,
    account: { account_id: ledger.account_id, initial_cash: '100000.00' } },
  account_configuration: { status: 'CONFIGURED', configuration: { digest: 'config-1', symbols: [] } },
  account_assembly: { status: 'ASSEMBLED', assembly: {} },
  strategy_workspace: {
    strategy: { account_id: ledger.account_id, bound_execution_version: 'runtime-paper@1' },
    messages: [],
    executable_presets: {
      configuration_digest: 'config-1',
      activation: { active_reference: { preset_digest: 'preset-1' }, activation_generation: 3 },
      pending_reference: { preset_digest: 'pending-only-is-ignored' },
    },
  },
};

globalThis.fetch = async (path, init = {}) => {
  const method = String(init.method || 'GET').toUpperCase();
  const body = init.body ? JSON.parse(init.body) : null;
  requestLog.push({ path: String(path), method, body, signal: init.signal || null });
  if (method === 'GET' && path === '/api/workbench') return jsonResponse(state);
  if (method === 'POST' && path === '/api/workbench/home_thread_list' && body?.scope === 'sandbox') {
    const accountId = `sandbox:${state.local_sandbox.account_id}`;
    const thread = { thread_id: weixinThreadId, account_id: accountId, title: '个人微信会话', source: 'personal_weixin' };
    return jsonResponse({ status: 'READY', items: [thread], wechat_thread_id: weixinThreadId });
  }
  if (method === 'POST' && path === '/api/workbench/home_thread_open' && body?.thread_id === weixinThreadId) {
    if (weixinOpenFails) return jsonResponse({ error: 'WEIXIN_THREAD_TEMPORARILY_UNAVAILABLE' }, 503);
    return jsonResponse({
      status: 'READY',
      thread: { thread_id: weixinThreadId, account_id: `sandbox:${state.local_sandbox.account_id}`,
        title: '个人微信会话', source: 'personal_weixin' },
      items: weixinThreadTurns, next_cursor: null,
    });
  }
  if (method === 'POST' && path === '/api/workbench/home_thread_create') {
    const thread = {
      thread_id: 'HOME-THREAD-' + (paperThreads.size + 1).toString(16).padStart(32, '0'),
      account_id: state.runtime.ledger.account_id,
      title: body.title, instrument_id: body.instrument_id ?? null,
    };
    paperThreads.set(thread.thread_id, thread);
    return jsonResponse({ status: 'CREATED', thread });
  }
  if (method === 'POST' && path === '/api/workbench/home_thread_open') {
    const thread = paperThreads.get(body.thread_id);
    if (!thread || thread.account_id !== state.runtime.ledger.account_id) {
      return jsonResponse({ error: 'HOME_THREAD_NOT_FOUND' }, 404);
    }
    const items = state.strategy_workspace.messages.filter(row => row.session_id === thread.thread_id
      && row.evidence.home_conversation.account_id === thread.account_id);
    return jsonResponse({ status: 'READY', thread, items, next_cursor: null });
  }
  if (method === 'POST' && path === '/api/workbench/home_chat') {
    if (window.location.search === '?mode=paper') {
      assert.equal(paperThreads.get(body.thread_id)?.account_id, state.runtime.ledger.account_id,
        'Paper chat submits a valid thread belonging to the active account');
    }
    const next = chatResponses.shift();
    if (next?.waitForTimeoutError) {
      return new Promise((resolve, reject) => {
        next.rejectTimeout = () => {
          const error = new Error('REQUEST_TIMEOUT_UNKNOWN');
          error.name = 'TimeoutError';
          error.code = 'REQUEST_TIMEOUT_UNKNOWN';
          reject(error);
        };
        next.onStarted?.();
      });
    }
    if (next?.waitForResponse) {
      return new Promise((resolve) => {
        next.resolveResponse = (value) => {
          const response = {
            ...value,
            action_proposal: value.action_proposal ? {
              ...value.action_proposal,
              command_key: `HOME-PREVIEW-${createHash('sha256').update(body.command_key).digest('hex')}`,
            } : null,
          };
          const identity = next.persist !== false
            ? persistHomeChatResult(body, response, next.origin || 'PARSER') : null;
          resolve(jsonResponse(directModelDispatchResponse(response, next, identity)));
        };
        next.onStarted?.();
      });
    }
    if (next?.waitForAbort) {
      if (next.persistResponse) {
        const response = {
          ...next.persistResponse,
          action_proposal: next.persistResponse.action_proposal ? {
            ...next.persistResponse.action_proposal,
            command_key: `HOME-PREVIEW-${createHash('sha256').update(body.command_key).digest('hex')}`,
          } : null,
        };
        persistHomeChatResult(body, response);
      }
      return waitUntilAborted(init.signal);
    }
    if (next?.httpStatus) return jsonResponse(next.body, next.httpStatus);
    const response = {
      ...next.response,
      action_proposal: next.response.action_proposal ? {
        ...next.response.action_proposal,
        command_key: `HOME-PREVIEW-${createHash('sha256').update(body.command_key).digest('hex')}`,
      } : null,
    };
    const identity = next.persist !== false
      ? persistHomeChatResult(body, response, next.origin || 'PARSER') : null;
    return jsonResponse(directModelDispatchResponse(response, next, identity));
  }
  if (method === 'POST' && path === '/api/workbench/pause') {
    pausePosts.push({ body, signal: init.signal || null });
    return jsonResponse({ status: 'PAUSED', action: 'PAUSE' });
  }
  if (method === 'POST' && path === '/api/workbench/home_chat_result_read') {
    homeChatResultReads.push({ body, signal: init.signal || null });
    if (nextHomeChatResultReadGate) {
      const gate = nextHomeChatResultReadGate;
      nextHomeChatResultReadGate = null;
      const saved = savedHomeChatResults.get(body.command_key);
      return new Promise((resolve) => {
        gate.release = (result = { status: 'COMPLETED', response: saved?.response }) => resolve(jsonResponse(result));
        gate.onStarted?.();
      });
    }
    const saved = savedHomeChatResults.get(body.command_key);
    if (!saved) return jsonResponse({ status: 'PENDING' });
    if (saved.message !== body.message) {
      return jsonResponse({ error: 'HOME_CHAT_RESULT_MESSAGE_MISMATCH' }, 422);
    }
    if (saved.accountId !== state.runtime.ledger.account_id) {
      return jsonResponse({ error: 'HOME_CHAT_RESULT_ACCOUNT_MISMATCH' }, 422);
    }
    return jsonResponse({ status: 'COMPLETED', response: saved.response });
  }
  if (method === 'POST' && path === '/api/workbench/manual_order_confirmation_list') {
    manualConfirmationDirectoryReads.push({ body, signal: init.signal || null });
    const next = manualConfirmationDirectoryResponses.shift();
    const gate = nextManualConfirmationDirectoryGate;
    if (gate) {
      nextManualConfirmationDirectoryGate = null;
      return new Promise((resolve) => {
        gate.release = (response) => resolve(jsonResponse(response));
        gate.onStarted?.();
      });
    }
    return jsonResponse(next ?? manualConfirmationDirectoryPage(body.expected_account_id));
  }
  if (method === 'POST' && path === '/api/workbench/manual_order_confirmation_read') {
    manualConfirmationLookupReads.push({ body, signal: init.signal || null });
    const next = manualConfirmationLookupResponses.shift();
    return jsonResponse(typeof next === 'function' ? next(body) : next ?? manualConfirmationUnknown(body));
  }
  if (method === 'POST' && path === '/api/workbench/create_strategy_optimization_batch') {
    optimizationBatchPosts.push(body);
    return jsonResponse({
      schema: 'AQN-STRATEGY-OPTIMIZATION-BATCH/1',
      batch_id: 'OPT-HOME-RECOMMENDATION-1',
      account_id: ledger.account_id,
    });
  }
  if (method === 'POST' && path === '/api/workbench/manual_order/preview') {
    const next = previewResponses.shift();
    if (next?.waitForAbort) return waitUntilAborted(init.signal);
    if (next?.waitForResponse) {
      return new Promise((resolve) => {
        next.resolveResponse = (response) => resolve(jsonResponse(response));
        next.onStarted?.();
      });
    }
    if (next?.httpStatus) return jsonResponse(next.body, next.httpStatus);
    return jsonResponse(next);
  }
  if (method === 'POST' && path === '/api/workbench/manual_order/confirm') {
    const next = confirmResponses.shift();
    if (next?.waitForAbort) {
      next.onStarted?.();
      return waitUntilAborted(init.signal);
    }
    if (next?.waitForResponse) {
      return new Promise((resolve) => {
        next.resolveResponse = (response) => {
          if (response.status === 'ACCEPTED' || response.status === 'CANCELLED') {
            ledger.version = response.ledger_version;
          }
          resolve(jsonResponse(response));
        };
        next.onStarted?.();
      });
    }
    if (next?.httpStatus) return jsonResponse(next.body, next.httpStatus);
    const response = next;
    if (response.status === 'ACCEPTED' || response.status === 'CANCELLED') ledger.version = response.ledger_version;
    return jsonResponse(response);
  }
  return jsonResponse({ error: 'UNEXPECTED_TEST_REQUEST' }, 404);
};

function persistHomeChatResult(body, response, origin = 'PARSER') {
  const requestId = `HOME-${createHash('sha256').update(body.command_key).digest('hex')}`;
  const assistantMessageId = `agent-${requestLog.length}`;
  const commonEvidence = { home_conversation: {
    account_id: state.runtime.ledger.account_id, origin, response,
  } };
  savedHomeChatResults.set(body.command_key, {
    message: body.message,
    accountId: state.runtime.ledger.account_id,
    response,
  });
  state.strategy_workspace.messages.push(
    { message_id: `user-${requestLog.length}`, request_id: requestId, session_id: body.thread_id ?? 'default', channel: 'room', sender_type: 'USER',
      sender_id: 'user', sender_name: '你', content: body.message, evidence: commonEvidence, status: 'RECORDED', created_at: '2026-10-16T10:00:00+08:00' },
    { message_id: assistantMessageId, request_id: `${requestId}:assistant`, session_id: body.thread_id ?? 'default', channel: 'room', sender_type: 'AGENT',
      sender_id: 'home-parser', sender_name: '首页助手', content: response.reply, evidence: commonEvidence, status: 'RECORDED', created_at: '2026-10-16T10:00:01+08:00' },
  );
  return {
    turn_request_id: requestId,
    assistant_request_id: `${requestId}:assistant`,
    assistant_message_id: assistantMessageId,
  };
}

function directModelDispatchResponse(response, next, persistedIdentity) {
  if (next?.origin !== 'MODEL' || !persistedIdentity) return response;
  return {
    ...response,
    _home_turn: {
      schema: 'AQN-HOME-DISPATCH-IDENTITY/1', status: 'DISPATCHED', origin: 'MODEL',
      account_id: state.runtime.ledger.account_id,
      ...persistedIdentity,
      ...(next.serverTurnOverrides || {}),
    },
  };
}

function manualConfirmationDirectoryPage(accountId, rows = []) {
  const sequence = rows[0]?.sequence ?? 0;
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1', account_id: accountId,
    session_id: 'home-ui-test-session', read_only: true, order: 'SEQUENCE_DESC',
    through: { sequence, digest: sequence ? 'a'.repeat(64) : 'GENESIS' },
    items: rows, next_cursor: null, limit: 20, scanned_count: rows.length,
    scan_limit: 256, coverage_operations: ['SUBMIT', 'CANCEL', 'REPLACE', 'CLOSE_AVAILABLE'],
    evidence_scope: 'PERSISTED_CONFIRMATION_AND_PREVIEW_PLANS_ONLY',
    include_saved_previews: true, undiscoverable_scope: 'REQUEST_WITHOUT_PERSISTED_PREVIEW',
    integrity_scope: 'BOUNDED_REVERSE_JOB_CHAIN_NOT_FULL_HISTORY_AUDIT',
    record_status_meaning: 'VALID_IS_LOCATOR_NOT_EXECUTION_PROOF',
    absence_meaning: 'NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION',
  };
}

function manualConfirmationDirectoryRow(request, { sequence = 1, operation = 'SUBMIT' } = {}) {
  return {
    sequence, record_status: 'VALID', record_kind: 'CONFIRMATION_PLAN', status: 'UNKNOWN', read_only: true,
    error_code: 'MANUAL_ORDER_CONFIRMATION_NOT_QUERIED', operation, target_date: null,
    preview_expires_at: null,
    summary: { instrument_id: '600000.SH', side: 'BUY', quantity: 100, order_id: null },
    command_key: request.command_key, request,
  };
}

function manualConfirmationUnknown(request) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1', status: 'UNKNOWN',
    account_id: request.expected_account_id, command_key: request.command_key,
    preview_id: request.preview_id, preview_digest: request.preview_digest,
    expected_ledger_version: request.expected_ledger_version, read_only: true,
    error_code: 'MANUAL_ORDER_CONFIRMATION_NOT_FOUND', result: null,
  };
}

const { refresh, getState } = await import(new URL('terminal/store.js', staticRoot));
const { homeConversationActions, initHomeRuntimePolicies, renderHomeConversationPanel, renderHome } = await import(new URL('views/home.js', staticRoot));
const { HOME_REQUEST_TIMEOUT_MS, manualOrderPreviewConfirmationText } = await import(new URL('api.js', staticRoot));
const HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS = 120_000;

let renderedConversationHtml = '';
let chatHistoryScrollTop = 0;
let chatHistoryScrollHeight = 0;
const chatHistory = {
  clientHeight: 180,
  get scrollHeight() { return chatHistoryScrollHeight; },
  set scrollHeight(value) {
    chatHistoryScrollHeight = value;
    this.scrollTop = chatHistoryScrollTop;
  },
  get scrollTop() { return chatHistoryScrollTop; },
  set scrollTop(value) {
    chatHistoryScrollTop = Math.max(0, Math.min(Number(value) || 0,
      Math.max(0, chatHistoryScrollHeight - this.clientHeight)));
  },
  matches: (selector) => selector === '[data-home-chat-scroll]',
};
const sandboxThreadFeed = new MockElement('div');
sandboxThreadFeed.contains = () => false;
chatHistory.querySelector = selector => selector === '[data-sandbox-home-thread-feed]' ? sandboxThreadFeed : null;
const renderedHost = {
  get outerHTML() { return renderedConversationHtml; },
  set outerHTML(value) {
    renderedConversationHtml = String(value || '');
    const messages = (renderedConversationHtml.match(/<article class="home-conversation-message /g) || []).length;
    chatHistory.scrollHeight = Math.max(chatHistory.clientHeight, messages * 120);
  },
};
const sessionHost = new MockElement();
sessionHost.dataset = {};
sessionHost.classList = { add() {} };
const sessionNodes = new Map();
sessionHost.querySelector = selector => {
  if (!sessionNodes.has(selector)) sessionNodes.set(selector, new MockElement());
  return sessionNodes.get(selector);
};
const weixinSyncLabel = new MockElement('span');
const weixinSyncButton = new MockElement('button');
weixinSyncButton.setAttribute('data-home-act', 'refresh-weixin-thread');
const weixinSyncStatus = new MockElement('div');
weixinSyncStatus.querySelector = selector => selector === '[data-home-weixin-sync-label]'
  ? weixinSyncLabel : selector === '[data-home-act="refresh-weixin-thread"]' ? weixinSyncButton : null;
const rootListeners = new Map();
const root = {
  addEventListener(type, fn) {
    const rows = rootListeners.get(type) || [];
    rows.push(fn);
    rootListeners.set(type, rows);
  },
  contains: () => true,
  querySelectorAll: () => [],
  querySelector(selector) {
    if (selector === '[data-home-event-stream]') return null;
    if (selector === '[data-home-conversation]') return renderedHost;
    if (selector === '[data-home-chat-scroll]') return chatHistory;
    if (selector === '[data-home-weixin-sync-status]') return weixinSyncStatus;
    if (selector === '[data-home-sessions]' && window.location.search === '?mode=paper' && paperThreads.size) {
      sessionHost.dataset.homeSessions = state.local_sandbox?.enabled === true
        ? `sandbox:${state.local_sandbox.account_id}` : state.runtime.ledger.account_id;
      return sessionHost;
    }
    return null;
  },
};
await refresh();
await initHomeRuntimePolicies({ root, document: globalThis.document });
await settle();

function setMessage(text) {
  const target = {
    value: text,
    matches: (selector) => selector === '[data-home-chat-input="message"]',
    getAttribute: () => null,
  };
  for (const fn of rootListeners.get('input') || []) fn({ target });
}

function setHomeChatHistoryScrollTop(value) {
  chatHistory.scrollTop = value;
  for (const fn of rootListeners.get('scroll') || []) fn({ target: chatHistory });
}

function clickHomeChatLatest() {
  const latest = { getAttribute: (name) => name === 'data-home-float' ? 'latest' : null };
  const target = { closest: (selector) => selector === '[data-home-float]' ? latest : null };
  for (const fn of rootListeners.get('click') || []) fn({ target, preventDefault() {} });
}

function setOrderField(name, value) {
  const target = {
    value,
    matches: () => false,
    getAttribute: (key) => key === 'data-home-order-field' ? name : null,
  };
  for (const fn of rootListeners.get('input') || []) fn({ target });
}

async function settle() {
  for (let i = 0; i < 8; i += 1) await new Promise((resolve) => setImmediate(resolve));
}

async function withFastHomeTimeout(action) {
  const originalSetTimeout = globalThis.setTimeout;
  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay === HOME_REQUEST_TIMEOUT_MS || delay === HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS) {
      homeRequestTimeouts.push(delay);
      return originalSetTimeout(callback, 0, ...args);
    }
    if (delay > 0 && delay <= 2_000) return originalSetTimeout(callback, 0, ...args);
    return originalSetTimeout(callback, delay, ...args);
  };
  try {
    await action();
  } finally {
    globalThis.setTimeout = originalSetTimeout;
  }
}

function installManualOwnerTimeoutClock() {
  const originalSetTimeout = globalThis.setTimeout;
  const originalClearTimeout = globalThis.clearTimeout;
  const pending = new Map();
  const handles = new WeakSet();
  const scheduledDelays = [];
  let elapsed = 0;

  globalThis.setTimeout = (callback, delay, ...args) => {
    if (delay !== HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS) {
      return originalSetTimeout(callback, delay, ...args);
    }
    const handle = {};
    handles.add(handle);
    scheduledDelays.push(delay);
    pending.set(handle, { deadline: elapsed + delay, callback, args });
    return handle;
  };
  globalThis.clearTimeout = (handle) => {
    if (handle && typeof handle === 'object' && handles.has(handle)) {
      pending.delete(handle);
      return;
    }
    originalClearTimeout(handle);
  };

  return {
    scheduledDelays,
    get pendingCount() { return pending.size; },
    advanceBy(milliseconds) {
      elapsed += milliseconds;
      for (const [handle, timer] of [...pending.entries()]) {
        if (timer.deadline > elapsed) continue;
        pending.delete(handle);
        timer.callback(...timer.args);
      }
    },
    restore() {
      globalThis.setTimeout = originalSetTimeout;
      globalThis.clearTimeout = originalClearTimeout;
    },
  };
}

function proposal(suffix, version = ledger.version) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1',
    command_key: `HOME-PREVIEW-${suffix.repeat(64).slice(0, 64)}`,
    operation: 'SUBMIT', account_id: ledger.account_id, expected_ledger_version: version,
    instrument_id: 'CN.SH.600519', side: 'BUY', quantity: 100, limit_price: '10.00',
  };
}

function chatResponse(reply, actionProposal = null, blockers = []) {
  return { reply, action_proposal: actionProposal, blockers };
}

function previewResponse(request, id, expiresAt = new Date(Date.now() + 60_000).toISOString()) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', status: 'PREVIEW_READY',
    preview_id: id, preview_digest: `digest-${id}`, account_id: request.account_id,
    ledger_version: request.expected_ledger_version, operation: request.operation,
    original_terms: null,
    proposed_terms: { instrument_id: request.instrument_id, side: request.side,
      quantity: request.quantity, limit_price: request.limit_price },
    impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1',
      position_quantity_before: 0, sellable_quantity: { held: 0, total_sellable_shares: 0, reserved_shares_before: 0 },
      cash: { available_before: '100000.00', available_after_reservation_change: '98995.00', owner_resource_requirement: '1005.00' },
      reservation_delta: { cash: '1005.00', shares: 0 }, estimated_fee_total: '5.00' },
    evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1', owner: 'PaperApplication' }, expires_at: expiresAt, confirmable: true,
  };
}

async function sendMessage(text, response, options = {}) {
  chatResponses.push({ response, ...options });
  setMessage(text);
  await homeConversationActions['send-message'](root);
}

// A typed chat proposal stays a draft. It sends the exact two-field chat DTO
// and does not reach either original order endpoint until the user asks.
const firstProposal = proposal('a');
await sendMessage('买入 CN.SH.600519 数量100 限价10.00', chatResponse('已整理为可核对草稿。', firstProposal));
const chatPost = requestLog.find((item) => item.path === '/api/workbench/home_chat');
assert.deepEqual(Object.keys(chatPost.body).sort(), ['command_key', 'message']);
assert.match(chatPost.body.command_key, /^terminal:home-chat:/,
  'the retry helper supplies a unique external command key for the shared chat turn');
assert.equal(chatPost.body.message, '买入 CN.SH.600519 数量100 限价10.00');
assert.equal(requestLog.filter((item) => item.path.includes('/manual_order/')).length, 0,
  'chat alone never requests an order preview or confirmation');
assert.match(renderHomeConversationPanel(getState()), /已整理为可核对草稿/);
assert.match(renderHomeConversationPanel(getState()), /建议草稿（尚未预览或执行）/);
const fullHomeHtml = await renderHome(getState());
assert.match(fullHomeHtml, /data-home-market-panel/, 'the existing market/chart panel remains on home');
assert.match(fullHomeHtml, /terminal-ledger-tabs/, 'the current ledger tabs remain on home');
assert.match(fullHomeHtml, /data-home-conversation/, 'the conversation is added alongside the existing workspace');
assert.match(fullHomeHtml, /<div class="home-conversation-body">\s*<div class="home-conversation-history" data-home-chat-scroll/,
  'the history element with CSS overflow is the marked scroll container');
assert.doesNotMatch(fullHomeHtml, /class="home-conversation-body" data-home-chat-scroll/);
assert.ok(chatHistory.scrollTop + chatHistory.clientHeight >= chatHistory.scrollHeight - 2,
  'a new reply remains visible when the history was already following the latest message');

// Existing owner preview is shown first; declining it never sends confirmation.
const previewOne = previewResponse({ ...firstProposal, schema: firstProposal.schema }, 'preview-declined');
const previewText = manualOrderPreviewConfirmationText(previewOne);
assert.match(previewText, /账本持仓总量：0 股/);
assert.match(previewText, /原 owner 按 T\+1 可卖日核验的可卖总量：0 股/);
assert.match(previewText, /其他订单已冻结数量：0 股/);
previewResponses.push(previewOne);
acceptPreview = false;
await homeConversationActions['preview-order'](root);
const previewPosts = () => requestLog.filter((item) => item.path === '/api/workbench/manual_order/preview');
const confirmPosts = () => requestLog.filter((item) => item.path === '/api/workbench/manual_order/confirm');
const homeChatPosts = () => requestLog.filter((item) => item.path === '/api/workbench/home_chat');
const homeChatResultReadPosts = () => requestLog.filter((item) => item.path === '/api/workbench/home_chat_result_read');
const sensitivePostCount = homeChatPosts().length;
setMessage('api_key=TEST_ONLY_SENTINEL');
await homeConversationActions['send-message'](root);
assert.equal(homeChatPosts().length, sensitivePostCount,
  'credential-like text is blocked in the browser before the chat endpoint');
assert.match(renderHomeConversationPanel(getState()), /凭据不会进入首页对话/);
assert.match(renderHomeConversationPanel(getState()), /settings\.html 配置/);
setMessage('');

assert.equal(previewPosts().length, 1);
assert.deepEqual(Object.keys(previewPosts()[0].body).sort(), [
  'account_id', 'command_key', 'expected_ledger_version', 'instrument_id', 'limit_price', 'operation', 'quantity', 'schema', 'side',
]);
assert.equal(previewPosts()[0].body.command_key,
  `HOME-PREVIEW-${createHash('sha256').update(chatPost.body.command_key).digest('hex')}`,
  'an unchanged parser proposal uses its own preview key');
assert.equal(confirmPosts().length, 0, 'declining the existing preview is read-only');
assert.match(renderHomeConversationPanel(getState()), /原订单所有者未收到确认请求/);

// A later explicit confirmation uses the returned preview identity exactly;
// edited terms first get a new persisted parser draft and preview key. Owner
// acceptance is reported as accepted, never as filled.
setOrderField('quantity', '200');
const editedProposal = proposal('x', ledger.version);
editedProposal.quantity = 200;
const editedOrderRunningUnknown = chatResponse(
  'STRATEGY_CHAT_OUTCOME_UNKNOWN', null, ['STRATEGY_CHAT_OUTCOME_UNKNOWN'],
);
chatResponses.push({ response: editedOrderRunningUnknown, persist: false });
previewResponses.push(previewResponse({
  schema: firstProposal.schema, operation: 'SUBMIT', account_id: ledger.account_id,
  expected_ledger_version: ledger.version, instrument_id: 'CN.SH.600519', side: 'BUY',
  quantity: 200, limit_price: '10.00',
}, 'preview-accepted'));
confirmResponses.push({
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
  preview_id: 'preview-accepted', account_id: ledger.account_id, ledger_version: 5,
  operation: 'SUBMIT', operation_receipt: { order_id: 'order-accepted', state: 'ACCEPTED' },
});
acceptPreview = true;
// editedOrderRunningUnknown: recover the saved parser turn before any preview.
let editedOrderReadStarted;
const editedOrderReadStartedPromise = new Promise(resolve => { editedOrderReadStarted = resolve; });
const editedOrderReadGate = { onStarted: editedOrderReadStarted };
nextHomeChatResultReadGate = editedOrderReadGate;
const editedOrderChatStart = homeChatPosts().length;
const editedOrderReadStart = homeChatResultReadPosts().length;
const editedOrderPreviewStart = previewPosts().length;
const editedOrderConfirmStart = confirmPosts().length;
const editedOrderRegistration = withFastHomeTimeout(
  () => homeConversationActions['preview-order'](root),
);
await editedOrderReadStartedPromise;
const editedChatPost = homeChatPosts()[editedOrderChatStart];
assert.equal(homeChatPosts().length, editedOrderChatStart + 1,
  'edited-order RUNNING recovery keeps the original model request count at one');
assert.equal(homeChatResultReadPosts().length, editedOrderReadStart + 1,
  'edited-order RUNNING response enters the read-only result path');
assert.deepEqual(homeChatResultReadPosts()[editedOrderReadStart].body, editedChatPost.body,
  'edited-order recovery reads the exact original command and message');
assert.equal(previewPosts().length, editedOrderPreviewStart,
  'an unresolved edited-order turn cannot request a preview');
assert.equal(confirmPosts().length, editedOrderConfirmStart,
  'an unresolved edited-order turn cannot request confirmation');
const editedSavedProposal = {
  ...editedProposal,
  command_key: `HOME-PREVIEW-${createHash('sha256').update(editedChatPost.body.command_key).digest('hex')}`,
};
persistHomeChatResult(
  editedChatPost.body,
  chatResponse('已按你编辑的数量更新草稿。', editedSavedProposal),
);
editedOrderReadGate.release({ status: 'PENDING' });
await editedOrderRegistration;
assert.equal(homeChatPosts().length, editedOrderChatStart + 1,
  'saved-result recovery never resends the edited-order model request');
assert.equal(homeChatResultReadPosts().length, editedOrderReadStart + 2,
  'edited-order recovery reads PENDING then the saved original result');
assert.ok(homeChatResultReadPosts().slice(editedOrderReadStart).every(item =>
  JSON.stringify(item.body) === JSON.stringify(editedChatPost.body)));
assert.equal(previewPosts().length, 2);
assert.notEqual(previewPosts()[1].body.command_key, previewPosts()[0].body.command_key,
  'an edited proposal gets a fresh backend-linked preview command key');
assert.equal(previewPosts()[1].body.quantity, 200, 'the original owner receives the user-edited quantity');
assert.equal(editedChatPost.body.message, '买入 CN.SH.600519 数量200 限价10.00',
  'edited terms are persisted as an explicit new parser turn before preview');
assert.equal(previewPosts()[1].body.command_key,
  `HOME-PREVIEW-${createHash('sha256').update(editedChatPost.body.command_key).digest('hex')}`);
assert.equal(confirmPosts().length, 1);
assert.deepEqual(confirmPosts()[0].body, {
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',
  command_key: previewPosts()[1].body.command_key,
  preview_id: 'preview-accepted', preview_digest: 'digest-preview-accepted',
  expected_account_id: ledger.account_id, expected_ledger_version: 4,
});
const acceptedHtml = renderHomeConversationPanel(getState());
assert.match(acceptedHtml, /委托已被接受/);
assert.match(acceptedHtml, /order-accepted/);
assert.match(acceptedHtml, /不表示已经成交/);
state.strategy_workspace.messages.push({
  message_id: 'owner-lifecycle-accepted', session_id: 'default', channel: 'room', sender_type: 'AGENT',
  sender_id: 'paper-order-owner', sender_name: 'Paper委托',
  content: '原Paper委托确认所有者返回状态：ACCEPTED。',
  evidence: { home_conversation: {
    account_id: ledger.account_id,
    origin: 'PAPER_OWNER', action_proposal: { ...firstProposal, command_key: previewPosts()[1].body.command_key },
    blockers: [], lifecycle: { phase: 'CONFIRM', status: 'ACCEPTED', owner_result: {
      status: 'ACCEPTED', preview_id: 'preview-accepted',
      operation_receipt: { order_id: 'order-accepted', state: 'ACCEPTED' },
    } },
  } }, status: 'RECORDED', created_at: '2026-10-16T10:00:02+08:00',
});
const lifecycleHtml = renderHomeConversationPanel(getState());
assert.match(lifecycleHtml, /原订单预览/);
assert.match(lifecycleHtml, /preview-accepted/);
assert.match(lifecycleHtml, /order-accepted/);

// An unknown confirmation can only be retried with the exact same request and
// command key; the preview and confirmation identities are not browser storage.
const uncertainProposal = proposal('d', ledger.version);
await sendMessage('重新核对一个买入意图', chatResponse('新的草稿供你核对。', uncertainProposal));
previewResponses.push(previewResponse({ ...uncertainProposal, schema: uncertainProposal.schema }, 'preview-unknown-confirm'));
confirmResponses.push({ httpStatus: 503, body: { error: 'TEMPORARY_CONFIRM_UNKNOWN' } });
confirmResponses.push({
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
  preview_id: 'preview-unknown-confirm', account_id: ledger.account_id, ledger_version: 6,
  operation: 'SUBMIT', operation_receipt: { order_id: 'order-recovered', state: 'ACCEPTED' },
});
await homeConversationActions['preview-order'](root);
assert.equal(confirmPosts().length, 2);
assert.match(renderHomeConversationPanel(getState()), /重试原订单确认/);
await homeConversationActions['retry-confirmation'](root);
assert.equal(confirmPosts().length, 3);
assert.deepEqual(confirmPosts()[2].body, confirmPosts()[1].body,
  'a lost confirmation response retries the original preview identity and command key');
assert.equal(confirmPosts()[2].body.preview_id, 'preview-unknown-confirm');
assert.doesNotMatch(JSON.stringify([...sessionStorage.values.values()]), /preview-unknown-confirm|digest-preview-unknown-confirm/,
  'browser command storage retains only retry identity fingerprints, not preview tokens or digests');

// Null proposal plus blockers stays a clarification and makes no order call.
await sendMessage('解释一下风险', chatResponse('目前缺少明确委托条款。', null, ['HOME_ORDER_TERMS_INCOMPLETE']));
assert.match(renderHomeConversationPanel(getState()), /HOME_ORDER_TERMS_INCOMPLETE/);
assert.doesNotMatch(renderHomeConversationPanel(getState()), /data-home-order-proposal/);
assert.equal(previewPosts().length, 3);
assert.equal(confirmPosts().length, 3);

// An uncertain chat response keeps the same body and command key for retry.
const chatBeforeUnknown = requestLog.filter((item) => item.path === '/api/workbench/home_chat').length;
chatResponses.push({ httpStatus: 503, body: { error: 'TEMPORARY_SERVICE_UNAVAILABLE' } });
chatResponses.push({ response: chatResponse('暂时无法查询订单；风险信息已返回。') });
setMessage('请说明这项操作的风险');
await homeConversationActions['send-message'](root);
const unknownChatPost = requestLog.filter((item) => item.path === '/api/workbench/home_chat')[chatBeforeUnknown];
await homeConversationActions['send-message'](root);
const retriedChatPost = requestLog.filter((item) => item.path === '/api/workbench/home_chat').at(-1);
assert.equal(retriedChatPost.body.command_key, unknownChatPost.body.command_key);
assert.equal(retriedChatPost.body.message, unknownChatPost.body.message);

// A ready response that expires before confirmation never reaches the owner.
const expiringProposal = proposal('b', ledger.version);
await sendMessage('买入 CN.SH.600519 数量100 限价10.00', chatResponse('需要再次核对。', expiringProposal));
previewResponses.push(previewResponse(
  { ...expiringProposal, schema: expiringProposal.schema }, 'preview-expired',
  new Date(Date.now() - 1_000).toISOString(),
));
acceptPreview = true;
await homeConversationActions['preview-order'](root);
assert.equal(confirmPosts().length, 3, 'an expired preview is never confirmed');
assert.match(renderHomeConversationPanel(getState()), /预览已经过期/);

// Unknown preview retries reuse the same original request; resolving it opens
// the existing preview modal but does not auto-confirm after the user declines.
const uncertainPreviewProposal = proposal('e', ledger.version);
await sendMessage('再预览一个明确买入草稿', chatResponse('请核对这份草稿。', uncertainPreviewProposal));
previewResponses.push({ httpStatus: 503, body: { error: 'TEMPORARY_PREVIEW_UNKNOWN' } });
previewResponses.push(previewResponse({ ...uncertainPreviewProposal, schema: uncertainPreviewProposal.schema }, 'preview-recovered'));
acceptPreview = false;
const previewCountBeforeUnknown = previewPosts().length;
await homeConversationActions['preview-order'](root);
assert.match(renderHomeConversationPanel(getState()), /用同一请求重试预览/);
await homeConversationActions['preview-order'](root);
assert.deepEqual(previewPosts().slice(previewCountBeforeUnknown).map((item) => item.body), [
  previewPosts()[previewCountBeforeUnknown].body,
  previewPosts()[previewCountBeforeUnknown].body,
], 'unknown preview response retries the exact request and key');
assert.equal(confirmPosts().length, 3, 'declining the recovered preview sends no confirm');

// A context change while the owner preview dialog is open also prevents the
// confirmation request after the dialog returns an explicit yes.
const staleProposal = proposal('c', ledger.version);
await sendMessage('买入 CN.SH.600519 数量100 限价10.00', chatResponse('再次核对配置。', staleProposal));
previewResponses.push(previewResponse({ ...staleProposal, schema: staleProposal.schema }, 'preview-stale-context'));
const originalShowModal = MockElement.prototype.showModal;
MockElement.prototype.showModal = function showModalChangingContext() {
  this.open = true;
  state.account_configuration.configuration.digest = 'config-changed-during-dialog';
  originalShowModal.call(this);
};
acceptPreview = true;
await homeConversationActions['preview-order'](root);
MockElement.prototype.showModal = originalShowModal;
assert.equal(confirmPosts().length, 3, 'changed active account configuration blocks confirmation');
assert.match(renderHomeConversationPanel(getState()), /配置或生效参数已变化/);

// Refreshed server history remains visible, and rendering it performs no
// automatic preview or confirmation work.
const postsBeforeRender = requestLog.filter((item) => item.path.includes('/manual_order/')).length;
const historyHtml = renderHomeConversationPanel(getState());
assert.match(historyHtml, /解释一下风险/);
assert.match(historyHtml, /目前缺少明确委托条款/);
assert.equal(requestLog.filter((item) => item.path.includes('/manual_order/')).length, postsBeforeRender);

// A Home request timeout is only a local wait bound. Each action becomes
// visibly unknown, remains unlocked for its exact retry path, and is never
// treated as proof that the server cancelled the operation.
assert.equal(HOME_REQUEST_TIMEOUT_MS, 30_000, 'Home API waits have a clear 30 second bound');
state.account_configuration.configuration.digest = 'config-1';
state.strategy_workspace.executable_presets.configuration_digest = 'config-1';
await refresh();

const workbenchGets = () => requestLog.filter((item) => item.method === 'GET' && item.path === '/api/workbench');
const timeoutChatStart = homeChatPosts().length;
const timeoutPreviewStart = previewPosts().length;
const timeoutResultReadStart = homeChatResultReadPosts().length;
setMessage('解释当前 Paper 状态');
chatResponses.push({ waitForAbort: true, persistResponse: chatResponse('超时后从已保存结果自动恢复。') });
await withFastHomeTimeout(() => homeConversationActions['send-message'](root));
const timeoutChatFirst = homeChatPosts()[timeoutChatStart];
assert.equal(timeoutChatFirst.signal.aborted, true, 'the local request signal aborts at the Home timeout');
assert.equal(homeChatPosts().length, timeoutChatStart + 1, 'saved-result recovery never resends the model request');
assert.equal(homeChatResultReadPosts().length, timeoutResultReadStart + 1);
assert.deepEqual(homeChatResultReadPosts()[timeoutResultReadStart].body, timeoutChatFirst.body,
  'saved-result recovery reads the original command key and message');
assert.match(renderHomeConversationPanel(getState()), /超时后从已保存结果自动恢复/);
assert.doesNotMatch(renderHomeConversationPanel(getState()), /用同一消息重试/);
assert.equal(previewPosts().length, timeoutPreviewStart, 'chat timeout recovery never invokes an order endpoint');

const pendingChatStart = homeChatPosts().length;
const pendingReadStart = homeChatResultReadPosts().length;
const pendingRefreshStart = workbenchGets().length;
setMessage('解释仍在运行的对话');
chatResponses.push({ waitForAbort: true });
chatResponses.push({ response: chatResponse('用户明确重试后返回。') });
await withFastHomeTimeout(() => homeConversationActions['send-message'](root));
const pendingChatFirst = homeChatPosts()[pendingChatStart];
assert.equal(pendingChatFirst.signal.aborted, true);
assert.equal(homeChatPosts().length, pendingChatStart + 1, 'PENDING reads do not automatically replay the model request');
assert.equal(homeChatResultReadPosts().length, pendingReadStart + 15, 'PENDING result reads stop at the fixed attempt bound');
assert.ok(homeChatResultReadPosts().slice(pendingReadStart).every(item =>
  JSON.stringify(item.body) === JSON.stringify(pendingChatFirst.body)));
assert.equal(workbenchGets().length, pendingRefreshStart, 'PENDING timeout keeps the current view responsive');
assert.match(renderHomeConversationPanel(getState()), /对话结果尚未确认/);
assert.match(renderHomeConversationPanel(getState()), /用同一消息重试/);
await withFastHomeTimeout(() => homeConversationActions['send-message'](root));
assert.equal(homeChatPosts().length, pendingChatStart + 2);
assert.deepEqual(homeChatPosts()[pendingChatStart + 1].body, pendingChatFirst.body,
  'an explicit retry after PENDING retains the original message and command key');
assert.equal(previewPosts().length, timeoutPreviewStart, 'chat timeout and recovery never invoke an order endpoint');

const timeoutPreviewProposal = proposal('f', ledger.version);
await sendMessage('再读取一份买入预览', chatResponse('预览草稿已准备。', timeoutPreviewProposal));
const timeoutPreviewReady = previewResponse({ ...timeoutPreviewProposal, schema: timeoutPreviewProposal.schema }, 'preview-timeout-recovered');
previewResponses.push({ waitForAbort: true }, timeoutPreviewReady);
acceptPreview = false;
const timeoutPreviewStartIndex = previewPosts().length;
const timeoutPreviewRefreshStart = workbenchGets().length;
await withFastHomeTimeout(() => homeConversationActions['preview-order'](root));
const timeoutPreviewFirst = previewPosts()[timeoutPreviewStartIndex];
assert.equal(timeoutPreviewFirst.signal.aborted, true);
assert.equal(previewPosts().length, timeoutPreviewStartIndex + 1, 'preview timeout does not retry automatically');
assert.equal(workbenchGets().length, timeoutPreviewRefreshStart, 'preview timeout releases the UI without a follow-up refresh wait');
assert.match(renderHomeConversationPanel(getState()), /预览结果尚未确认/);
assert.match(renderHomeConversationPanel(getState()), /用同一请求重试预览/);
assert.equal(confirmPosts().length, 3, 'a timed out preview never sends confirmation');
await withFastHomeTimeout(() => homeConversationActions['retry-preview'](root));
assert.deepEqual(previewPosts()[timeoutPreviewStartIndex + 1].body, timeoutPreviewFirst.body,
  'timed out preview retry preserves the complete request and command key');
assert.equal(confirmPosts().length, 3, 'the recovered preview still requires a separate user confirmation');

const timeoutConfirmProposal = proposal('g', ledger.version);
await sendMessage('准备一份需要明确确认的委托', chatResponse('请核对后决定。', timeoutConfirmProposal));
previewResponses.push(previewResponse({ ...timeoutConfirmProposal, schema: timeoutConfirmProposal.schema }, 'preview-confirm-timeout'));
confirmResponses.push({ waitForAbort: true });
confirmResponses.push({
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
  preview_id: 'preview-confirm-timeout', account_id: ledger.account_id, ledger_version: ledger.version + 1,
  operation: 'SUBMIT', operation_receipt: { order_id: 'order-timeout-recovered', state: 'ACCEPTED' },
});
acceptPreview = true;
const timeoutConfirmStart = confirmPosts().length;
const timeoutPreviewBeforeConfirm = previewPosts().length;
const timeoutConfirmRefreshStart = workbenchGets().length;
await withFastHomeTimeout(() => homeConversationActions['preview-order'](root));
const timeoutConfirmFirst = confirmPosts()[timeoutConfirmStart];
assert.equal(timeoutConfirmFirst.signal.aborted, true);
assert.equal(confirmPosts().length, timeoutConfirmStart + 1, 'confirm timeout does not resend automatically');
assert.equal(workbenchGets().length, timeoutConfirmRefreshStart, 'confirm timeout leaves retry state visible without waiting for refresh');
assert.match(renderHomeConversationPanel(getState()), /确认结果尚未确认/);
assert.match(renderHomeConversationPanel(getState()), /重试原订单确认/);
assert.equal(previewPosts().length, timeoutPreviewBeforeConfirm + 1, 'the initial confirmation path used exactly one preview');
const timeoutPreviewCountAtPendingConfirm = previewPosts().length;
const pendingAccountState = state;
state = { ...state,
  runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, account_id: 'paper-other-account' } },
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, account_id: 'paper-other-account' } },
  strategy_workspace: { ...state.strategy_workspace, messages: [] },
};
await refresh();
assert.doesNotMatch(renderHomeConversationPanel(getState()), /重试原订单确认|preview-confirm-timeout|确认结果尚未确认/);
await homeConversationActions['retry-confirmation'](root);
assert.equal(confirmPosts().length, timeoutConfirmStart + 1, 'another account cannot retry the original confirmation');
state = pendingAccountState;
await refresh();
assert.match(renderHomeConversationPanel(getState()), /重试原订单确认/);
await withFastHomeTimeout(() => homeConversationActions['retry-confirmation'](root));
assert.deepEqual(confirmPosts()[timeoutConfirmStart + 1].body, timeoutConfirmFirst.body,
  'timed out confirmation retry preserves its original command key and preview identity');
assert.equal(confirmPosts()[timeoutConfirmStart + 1].body.preview_id, 'preview-confirm-timeout');
assert.match(renderHomeConversationPanel(getState()), /委托已被接受/);
assert.equal(previewPosts().length, timeoutPreviewCountAtPendingConfirm, 'confirmation retry does not fetch a replacement preview');
assert.equal(homeRequestTimeouts.length, 11,
  'all user initiated Home calls retain bounded timeouts, including edited-order recovery and preview');

// A persisted home recommendation is account/config bound. The primary
// dispatcher loads it into the original Strategy optimization form only.
const recommendation = {
  schema: 'AQN-STRATEGY-OPTIMIZATION-RECOMMENDATION/1',
  account_id: ledger.account_id,
  source: 'MODEL_HOME_CHAT',
  model_source: { model: 'controlled-model', provider_id: 'CONTROLLED_TEST', evidence_origin: 'CONTROLLED_TEST' },
  source_context: {
    account_id: ledger.account_id,
    configuration_schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
    configuration_digest: 'config-1',
    strategy_version: 'strategy-v7',
    data_binding_id: 'EFINANCE',
    account_symbols: ['CN.SH.600519', 'CN.BJ.430047'],
    backtest_symbols: ['600519.SH', '430047.BJ'],
    initial_cash: '100000.00',
  },
  title: '突破策略回测建议',
  goal_description: '在样本外区间验证突破策略并控制最大回撤。',
  target_return_pct: '8',
  max_drawdown_pct: null,
  symbols: ['430047.BJ'],
  intervals: [
    { interval_id: 'period-1', kind: 'IN_SAMPLE', start_date: '2025-01-01', end_date: '2025-06-30', data_binding_id: 'EFINANCE' },
    { interval_id: 'period-2', kind: 'OUT_OF_SAMPLE', start_date: '2025-07-01', end_date: '2025-12-31', data_binding_id: 'EFINANCE' },
  ],
  missing_fields: ['MAX_DRAWDOWN_TARGET_REQUIRED'],
  status: 'NEEDS_INPUT',
};
const recommendationRequestId = 'HOME-RECOMMENDATION-UI:assistant';
state.strategy_workspace.messages.push({
  request_id: recommendationRequestId,
  sender_type: 'AGENT',
  content: '根据讨论整理了可修改的回测建议。',
  evidence: { home_conversation: { account_id: ledger.account_id, origin: 'MODEL', response: {
    reply: '根据讨论整理了可修改的回测建议。', action_proposal: null,
    blockers: ['MAX_DRAWDOWN_TARGET_REQUIRED'], optimization_recommendation: recommendation,
  } } },
});
await refresh();
const recommendationHtml = renderHomeConversationPanel(getState());
assert.match(recommendationHtml, /载入回测表/);
assert.match(recommendationHtml, /430047\.BJ/);
assert.match(recommendationHtml, /同账户模型讨论/);
assert.match(recommendationHtml, /待补：最大回撤目标/);
assert.doesNotMatch(recommendationHtml, /data-act="optimization-create"/);

state = {
  ...state,
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, account_id: 'different-account' } },
};
await refresh();
const crossAccountHtml = renderHomeConversationPanel(getState());
assert.match(crossAccountHtml, /不能跨账户载入/);
const loadKey = `aqn:home-optimization-recommendation:${encodeURIComponent(ledger.account_id)}`;
assert.equal(sessionStorage.getItem(loadKey), null, 'cross-account rendering does not store or reuse the suggestion');

state = {
  ...state,
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, account_id: ledger.account_id } },
  account_configuration: {
    ...state.account_configuration,
    configuration: {
      ...state.account_configuration.configuration,
      strategy_version: recommendation.source_context.strategy_version,
    },
  },
  strategy_optimization: { capabilities: { strategy_version_binding: true } },
  strategy_workspace: {
    ...state.strategy_workspace,
    strategy: {
      account_id: ledger.account_id,
      strategy_id: 'STRAT-DEFAULT',
      versions: [{
        strategy_id: 'STRAT-DEFAULT',
        version_id: recommendation.source_context.strategy_version,
        version: 7,
        title: '已保存的策略版本',
      }],
    },
  },
};
await refresh();
const { bindActions } = await import(new URL('terminal/wiring.js', staticRoot));
bindActions(root);
const navigation = [];
window.aqnTerminal = { go(view) { navigation.push(view); window.location.hash = `#/${view}`; } };
const createPostsBeforeLoad = optimizationBatchPosts.length;
const button = {
  disabled: false, isConnected: true, textContent: '载入回测表',
  getAttribute(name) {
    if (name === 'data-act') return 'home-load-optimization-recommendation';
    if (name === 'data-home-recommendation-request-id') return recommendationRequestId;
    return null;
  },
};
const delegatedClick = rootListeners.get('click').at(-1);
delegatedClick({ target: { closest: () => button }, preventDefault() {} });
for (let i = 0; i < 50 && button.disabled; i += 1) await new Promise(resolve => setImmediate(resolve));
assert.equal(button.disabled, false);
assert.deepEqual(navigation, ['strategy'], 'the original app router opens the Strategy page');
assert.equal(optimizationBatchPosts.length, createPostsBeforeLoad, 'loading a suggestion never creates a batch');

const { renderOptimization, optimizationRequest } = await import(new URL('views/optimization.js', staticRoot));
const optimizationHtml = renderOptimization(getState());
assert.match(optimizationHtml, /突破策略回测建议/);
assert.match(optimizationHtml, /value="430047\.BJ"/);
assert.match(optimizationHtml, /value="2025-01-01"/);
assert.match(optimizationHtml, /value="100000.00"/);
assert.match(optimizationHtml, /value="EFINANCE"/);
assert.match(optimizationHtml, /本人确认框保持未勾/);
const confirmationInput = optimizationHtml.match(/<input\b[^>]*\bid="opt-confirm"[^>]*>/)?.[0];
assert.ok(confirmationInput, 'the user-confirmation checkbox is present');
assert.match(confirmationInput, /\btype="checkbox"/);
assert.doesNotMatch(confirmationInput, /\bchecked(?:\s|=|>)/, 'the user-confirmation checkbox starts unchecked');

const formValues = {
  'opt-title': '本人修改后的回测名称',
  'opt-goal': '本人修改后的样本外目标。',
  'opt-symbols': '430047.BJ',
  'opt-cash': '100000.00',
  'opt-data': 'EFINANCE',
  'opt-strategy-version': recommendation.source_context.strategy_version,
  'opt-return': '9',
  'opt-drawdown': '12',
  'opt-kind-0': 'IN_SAMPLE', 'opt-start-0': '2025-01-01', 'opt-end-0': '2025-06-30',
  'opt-kind-1': 'OUT_OF_SAMPLE', 'opt-start-1': '2025-07-01', 'opt-end-1': '2025-12-31',
};
const confirmationInputState = { checked: false };
const strategyVersionStatus = { textContent: '', classList: { toggle() {} } };
const formRoot = { querySelector(selector) {
  if (selector === '[data-opt-strategy-version-status]') return strategyVersionStatus;
  const id = selector.slice(1);
  return id === 'opt-confirm' ? confirmationInputState : { value: formValues[id] ?? '' };
} };
const confirmationTarget = {
  id: 'opt-confirm',
  get checked() { return confirmationInputState.checked; },
  set checked(value) { confirmationInputState.checked = value; },
  closest(selector) {
    return selector === '#strategy-optimization' || selector === '.optimization-create-fields'
      ? formRoot : null;
  },
};
assert.throws(() => optimizationRequest(formRoot), /本人确认/);
confirmationTarget.checked = true;
for (const listener of domListeners.get('change') || []) {
  listener({ type: 'change', target: confirmationTarget });
}
const reviewedRequest = optimizationRequest(formRoot);
assert.equal(reviewedRequest.title, '本人修改后的回测名称');
assert.equal(reviewedRequest.user_confirmed, true);
assert.deepEqual(reviewedRequest.intervals.map(row => [row.kind, row.start_date, row.end_date, row.data_binding_id]), [
  ['IN_SAMPLE', '2025-01-01', '2025-06-30', 'EFINANCE'],
  ['OUT_OF_SAMPLE', '2025-07-01', '2025-12-31', 'EFINANCE'],
]);
assert.equal(optimizationBatchPosts.length, createPostsBeforeLoad, 'form review alone still does not create a batch');
const createButton = {
  disabled: false, isConnected: true, textContent: '开始本批回测',
  getAttribute(name) { return name === 'data-act' ? 'optimization-create' : null; },
};
const strategyRootListeners = new Map();
const strategyRoot = {
  querySelector: formRoot.querySelector,
  querySelectorAll: () => [],
  contains: () => true,
  addEventListener(type, listener) {
    const rows = strategyRootListeners.get(type) || [];
    rows.push(listener);
    strategyRootListeners.set(type, rows);
  },
};
bindActions(strategyRoot);
const strategyDispatcher = strategyRootListeners.get('click').at(-1);
strategyDispatcher({ target: { closest: () => createButton }, preventDefault() {} });
for (let i = 0; i < 80 && createButton.disabled; i += 1) await new Promise(resolve => setImmediate(resolve));
assert.equal(createButton.disabled, false);
assert.equal(optimizationBatchPosts.length, createPostsBeforeLoad + 1, 'the original batch endpoint receives one explicit user-confirmed create');
assert.equal(optimizationBatchPosts.at(-1).title, formValues['opt-title']);
assert.equal(optimizationBatchPosts.at(-1).user_confirmed, true);
assert.equal(optimizationBatchPosts.at(-1).goal.description, formValues['opt-goal']);
assert.deepEqual(optimizationBatchPosts.at(-1).intervals.map(row => row.symbols), [['430047.BJ'], ['430047.BJ']]);
assert.deepEqual(optimizationBatchPosts.at(-1).intervals.map(row => row.data_binding_id), ['EFINANCE', 'EFINANCE']);

const stateBeforeLateHomeChat = state;
const lateHomeChatMessage = '账户切换后丢弃迟到结果';
const lateHomeChatReply = '该账户切换后的迟到回答不得渲染。';
chatResponses.push({ waitForAbort: true, persistResponse: chatResponse(lateHomeChatReply) });
let lateResultReadStarted;
const lateResultReadStartedPromise = new Promise(resolve => { lateResultReadStarted = resolve; });
const lateResultReadGate = { onStarted: lateResultReadStarted };
nextHomeChatResultReadGate = lateResultReadGate;
setMessage(lateHomeChatMessage);
const lateHomeChatStart = homeChatPosts().length;
const lateHomeChatReadStart = homeChatResultReadPosts().length;
const lateHomeChatSend = withFastHomeTimeout(() => homeConversationActions['send-message'](root));
await lateResultReadStartedPromise;
assert.equal(homeChatPosts().length, lateHomeChatStart + 1);
assert.equal(homeChatResultReadPosts().length, lateHomeChatReadStart + 1);
const switchedAccountId = 'paper-home-conversation-switched';
state = {
  ...state,
  runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, account_id: switchedAccountId } },
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, account_id: switchedAccountId } },
  strategy_workspace: { ...state.strategy_workspace, messages: [] },
};
await refresh();
assert.equal(homeChatResultReadPosts()[lateHomeChatReadStart].signal.aborted, true,
  'switching accounts aborts the local result-read wait');
lateResultReadGate.release();
await lateHomeChatSend;
assert.equal(homeChatPosts().length, lateHomeChatStart + 1, 'a late result never triggers another model request');
assert.doesNotMatch(renderHomeConversationPanel(getState()), new RegExp(lateHomeChatReply));
state = stateBeforeLateHomeChat;
await refresh();
const lateHomeChatOriginalPost = homeChatPosts()[lateHomeChatStart];
assert.equal(savedHomeChatResults.get(lateHomeChatOriginalPost.body.command_key).response.reply, lateHomeChatReply);
chatResponses.push({ response: chatResponse(lateHomeChatReply), persist: false });
setMessage(lateHomeChatMessage);
const lateHomeChatReplayStart = homeChatPosts().length;
await homeConversationActions['send-message'](root);
assert.deepEqual(homeChatPosts()[lateHomeChatReplayStart].body, lateHomeChatOriginalPost.body,
  'returning to the original account retries the same saved command and message');
assert.doesNotMatch(renderHomeConversationPanel(getState()), /对话结果尚未确认/,
  'the explicit original-account retry clears its retained unknown state');

let timeoutRaceStarted;
const timeoutRaceStartedPromise = new Promise(resolve => { timeoutRaceStarted = resolve; });
const timeoutRaceResponse = { waitForTimeoutError: true, onStarted: timeoutRaceStarted };
chatResponses.push(timeoutRaceResponse);
const timeoutRaceMessage = '超时与账户切换同时发生';
setMessage(timeoutRaceMessage);
const timeoutRaceChatStart = homeChatPosts().length;
const timeoutRaceReadStart = homeChatResultReadPosts().length;
const timeoutRaceSend = homeConversationActions['send-message'](root);
await timeoutRaceStartedPromise;
const stateBeforeTimeoutRaceSwitch = state;
const timeoutRaceAccountId = 'paper-home-conversation-timeout-race';
state = {
  ...state,
  runtime: { ...state.runtime, ledger: { ...state.runtime.ledger, account_id: timeoutRaceAccountId } },
  account_setup: { ...state.account_setup, account: { ...state.account_setup.account, account_id: timeoutRaceAccountId } },
  strategy_workspace: { ...state.strategy_workspace, messages: [] },
};
await refresh();
timeoutRaceResponse.rejectTimeout();
await timeoutRaceSend;
assert.equal(homeChatResultReadPosts().length, timeoutRaceReadStart,
  'a timeout arriving after an account switch does not begin result recovery');
assert.doesNotMatch(renderHomeConversationPanel(getState()), /正在核对已保存结果|对话结果尚未确认/,
  'the stale timeout does not overwrite the current account notice');
state = stateBeforeTimeoutRaceSwitch;
await refresh();
const timeoutRaceOriginalPost = homeChatPosts()[timeoutRaceChatStart];
chatResponses.push({ response: chatResponse('账户切换后同命令返回的原结果。'), persist: false });
setMessage(timeoutRaceMessage);
const timeoutRaceReplayStart = homeChatPosts().length;
await homeConversationActions['send-message'](root);
assert.deepEqual(homeChatPosts()[timeoutRaceReplayStart].body, timeoutRaceOriginalPost.body,
  'a timeout after account switch remains retryable with the original command and message');
assert.doesNotMatch(renderHomeConversationPanel(getState()), /对话结果尚未确认/,
  'the explicit retry clears the retained timeout-race state');

const runningUnknownMessage = '重试时原对话仍在运行';
const runningUnknown = chatResponse(
  'STRATEGY_CHAT_OUTCOME_UNKNOWN', null, ['STRATEGY_CHAT_OUTCOME_UNKNOWN'],
);
chatResponses.push({ response: runningUnknown, persist: false });
let runningUnknownReadStarted;
const runningUnknownReadStartedPromise = new Promise(resolve => { runningUnknownReadStarted = resolve; });
const runningUnknownReadGate = { onStarted: runningUnknownReadStarted };
nextHomeChatResultReadGate = runningUnknownReadGate;
setMessage(runningUnknownMessage);
const runningUnknownPostStart = homeChatPosts().length;
const runningUnknownReadStart = homeChatResultReadPosts().length;
const runningUnknownSend = withFastHomeTimeout(() => homeConversationActions['send-message'](root));
await runningUnknownReadStartedPromise;
const runningUnknownPost = homeChatPosts()[runningUnknownPostStart];
assert.equal(homeChatPosts().length, runningUnknownPostStart + 1,
  'an immediate RUNNING unknown response does not resend the model request');
assert.equal(homeChatResultReadPosts().length, runningUnknownReadStart + 1,
  'an immediate RUNNING unknown response starts read-only result recovery');
assert.deepEqual(homeChatResultReadPosts()[runningUnknownReadStart].body, runningUnknownPost.body);
assert.equal(savedHomeChatResults.has(runningUnknownPost.body.command_key), false,
  `the temporary RUNNING response is not treated as saved (key=${runningUnknownPost.body.command_key}; message=${runningUnknownPost.body.message}; saved=${JSON.stringify([...savedHomeChatResults.keys()])})`);
const runningFinalResponse = chatResponse('原请求最终保存的回答。');
persistHomeChatResult(runningUnknownPost.body, runningFinalResponse);
runningUnknownReadGate.release({ status: 'PENDING' });
await runningUnknownSend;
assert.equal(homeChatPosts().length, runningUnknownPostStart + 1,
  'PENDING recovery never resends the original model request');
assert.equal(homeChatResultReadPosts().length, runningUnknownReadStart + 2,
  'recovery reads PENDING then the saved original result');
assert.ok(homeChatResultReadPosts().slice(runningUnknownReadStart).every(item =>
  JSON.stringify(item.body) === JSON.stringify(runningUnknownPost.body)));
assert.equal(state.strategy_workspace.messages.filter(item =>
  item.sender_type === 'AGENT' && item.content === runningFinalResponse.reply).length, 1,
  'the original final answer is stored once');
assert.match(renderHomeConversationPanel(getState()), /原请求最终保存的回答/);
assert.doesNotMatch(renderHomeConversationPanel(getState()), /对话结果尚未确认/);

const cancelledUnknownMessage = '停止本地读取后保留原请求';
const cancelledLateReply = chatResponse('取消后到达的回答不得显示。');
chatResponses.push({ response: runningUnknown, persist: false });
let cancelledReadStarted;
const cancelledReadStartedPromise = new Promise(resolve => { cancelledReadStarted = resolve; });
const cancelledReadGate = { onStarted: cancelledReadStarted };
nextHomeChatResultReadGate = cancelledReadGate;
setMessage(cancelledUnknownMessage);
const cancelledPostStart = homeChatPosts().length;
const cancelledReadStart = homeChatResultReadPosts().length;
const cancelledUnknownSend = homeConversationActions['send-message'](root);
await cancelledReadStartedPromise;
homeConversationActions['cancel-wait'](root);
assert.equal(homeChatResultReadPosts()[cancelledReadStart].signal.aborted, true,
  'cancel-wait aborts only the local result read');
cancelledReadGate.release({ status: 'COMPLETED', response: cancelledLateReply });
await cancelledUnknownSend;
assert.equal(homeChatPosts().length, cancelledPostStart + 1,
  'cancelling result recovery does not resend the model request');
assert.match(renderHomeConversationPanel(getState()), /已停止本地等待/);
assert.doesNotMatch(renderHomeConversationPanel(getState()), /取消后到达的回答不得显示/,
  'a late saved result is discarded after local cancellation');

// A newly visible saved result must preserve an operator's older-history
// position; the latest control can then return to the end of that same scroller.
assert.ok(chatHistory.scrollHeight > chatHistory.clientHeight,
  'the history fixture has enough saved messages to scroll');
setHomeChatHistoryScrollTop(0);
persistHomeChatResult(
  { command_key: 'terminal:home-chat:scroll-follow-fixture', message: '新保存的对话消息' },
  chatResponse('新保存的回复应出现在历史末尾。'),
);
await homeConversationActions['discard-draft'](root);
assert.equal(chatHistory.scrollTop, 0,
  'rendering a newly saved reply preserves the position while the user reads older messages');
clickHomeChatLatest();
assert.ok(chatHistory.scrollTop + chatHistory.clientHeight >= chatHistory.scrollHeight - 2,
  'the latest button scrolls the actual history container to the newest saved reply');

const slowPreviewProposal = proposal('j', ledger.version);
await sendMessage('准备一份慢速预览', chatResponse('草稿已准备。', slowPreviewProposal));
const slowPreviewResponse = {
  waitForResponse: true,
  onStarted: null,
};
let slowPreviewStarted;
const slowPreviewStartedPromise = new Promise(resolve => { slowPreviewStarted = resolve; });
slowPreviewResponse.onStarted = slowPreviewStarted;
previewResponses.push(slowPreviewResponse);
acceptPreview = false;
const slowPreviewPostStart = previewPosts().length;
const slowPreviewConfirmStart = confirmPosts().length;
const slowPreviewClock = installManualOwnerTimeoutClock();
let slowPreviewFinished = false;
const slowPreviewAction = homeConversationActions['preview-order'](root).finally(() => {
  slowPreviewFinished = true;
});
try {
  await slowPreviewStartedPromise;
  assert.deepEqual(slowPreviewClock.scheduledDelays, [HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS]);
  assert.match(renderHomeConversationPanel(getState()), /正在核对数据，可能需要 1 分钟以上，请勿重复提交/);
  slowPreviewClock.advanceBy(30_000);
  await settle();
  assert.equal(slowPreviewFinished, false, 'the original preview request remains pending after 30 seconds');
  assert.equal(previewPosts().length, slowPreviewPostStart + 1, 'waiting past 30 seconds does not send another preview POST');
  assert.equal(previewPosts()[slowPreviewPostStart].signal.aborted, false);
  slowPreviewResponse.resolveResponse(previewResponse(
    { ...slowPreviewProposal, schema: slowPreviewProposal.schema },
    'preview-after-30-seconds',
    new Date(Date.now() + 300_000).toISOString(),
  ));
  await slowPreviewAction;
  assert.equal(slowPreviewFinished, true);
  assert.equal(previewPosts().length, slowPreviewPostStart + 1, 'the original preview receives one final response');
  assert.equal(confirmPosts().length, slowPreviewConfirmStart, 'a slow preview still waits for a separate user confirmation');
  assert.equal(slowPreviewClock.pendingCount, 0, 'the completed preview clears its 120-second timer');
} finally {
  slowPreviewClock.restore();
}

const slowConfirmProposal = proposal('k', ledger.version);
await sendMessage('准备一份慢速确认', chatResponse('请核对后确认。', slowConfirmProposal));
previewResponses.push(previewResponse(
  { ...slowConfirmProposal, schema: slowConfirmProposal.schema },
  'preview-confirm-after-30-seconds',
  new Date(Date.now() + 300_000).toISOString(),
));
const slowConfirm = { waitForAbort: true };
let slowConfirmStarted;
const slowConfirmStartedPromise = new Promise(resolve => { slowConfirmStarted = resolve; });
slowConfirm.onStarted = slowConfirmStarted;
confirmResponses.push(slowConfirm);
acceptPreview = true;
const slowConfirmPreviewStart = previewPosts().length;
const slowConfirmPostStart = confirmPosts().length;
const slowConfirmClock = installManualOwnerTimeoutClock();
let slowConfirmFinished = false;
const slowConfirmAction = homeConversationActions['preview-order'](root).finally(() => {
  slowConfirmFinished = true;
});
try {
  await slowConfirmStartedPromise;
  const originalConfirmRequest = confirmPosts()[slowConfirmPostStart];
  assert.deepEqual(slowConfirmClock.scheduledDelays, [
    HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS,
    HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS,
  ]);
  assert.equal(slowConfirmClock.pendingCount, 1, 'the completed preview timer is cleared while confirmation waits');
  assert.match(renderHomeConversationPanel(getState()), /正在确认委托，可能需要 1 分钟以上，请勿重复提交/);
  slowConfirmClock.advanceBy(30_000);
  await settle();
  assert.equal(slowConfirmFinished, false, 'the original confirmation request remains pending after 30 seconds');
  assert.equal(confirmPosts().length, slowConfirmPostStart + 1, 'waiting past 30 seconds does not send another confirmation POST');
  assert.equal(originalConfirmRequest.signal.aborted, false);
  slowConfirmClock.advanceBy(90_000);
  await slowConfirmAction;
  assert.equal(slowConfirmFinished, true);
  assert.equal(originalConfirmRequest.signal.aborted, true, 'the original request aborts at the finite 120-second deadline');
  assert.equal(confirmPosts().length, slowConfirmPostStart + 1, 'the timeout does not retry confirmation automatically');
  assert.equal(previewPosts().length, slowConfirmPreviewStart + 1);
  assert.equal(slowConfirmClock.pendingCount, 0);
  assert.match(renderHomeConversationPanel(getState()), /确认结果尚未确认/);
  assert.match(renderHomeConversationPanel(getState()), /重试原订单确认/);
  confirmResponses.push({
    schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
    preview_id: 'preview-confirm-after-30-seconds', account_id: ledger.account_id,
    ledger_version: ledger.version + 1, operation: 'SUBMIT',
    operation_receipt: { order_id: 'order-confirm-timeout-recovered', state: 'ACCEPTED' },
  });
  await homeConversationActions['retry-confirmation'](root);
  assert.equal(confirmPosts().length, slowConfirmPostStart + 2, 'only an explicit retry sends the next confirmation POST');
  assert.deepEqual(confirmPosts()[slowConfirmPostStart + 1].body, originalConfirmRequest.body,
    'the retry retains the original account, version, command key, and preview identity');
  assert.equal(confirmPosts()[slowConfirmPostStart + 1].body.preview_id, 'preview-confirm-after-30-seconds');
  assert.equal(previewPosts().length, slowConfirmPreviewStart + 1, 'confirmation retry does not request a replacement preview');
  assert.match(renderHomeConversationPanel(getState()), /委托已被接受/);
} finally {
  slowConfirmClock.restore();
}

// A fresh Home module recovers a persisted confirmation plan by account, then
// leaves any retry to the user with the exact original confirmation request.
const recoveryBaseState = state;
const recoveryAccountId = 'paper-home-confirmation-recovery';
const otherRecoveryAccountId = 'paper-home-confirmation-other';
const recoveryStateFor = (accountId) => ({
  ...recoveryBaseState,
  runtime: { ...recoveryBaseState.runtime, ledger: { ...recoveryBaseState.runtime.ledger, account_id: accountId } },
  account_setup: { ...recoveryBaseState.account_setup,
    account: { ...recoveryBaseState.account_setup.account, account_id: accountId } },
  strategy_workspace: { ...recoveryBaseState.strategy_workspace,
    strategy: { ...recoveryBaseState.strategy_workspace.strategy, account_id: accountId } },
});
const recoveryRequest = {
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',
  command_key: 'original-home-confirm-command', preview_id: 'preview-home-reload',
  preview_digest: 'b'.repeat(64), expected_account_id: recoveryAccountId,
  expected_ledger_version: recoveryBaseState.runtime.ledger.version,
};
const recoveryRow = manualConfirmationDirectoryRow(recoveryRequest);
const recoveryDirectory = manualConfirmationDirectoryPage(recoveryAccountId, [recoveryRow]);
const confirmationPostsBeforeRecovery = confirmPosts().length;
const confirmationReadsBeforeRecovery = manualConfirmationLookupReads.length;
state = recoveryStateFor(recoveryAccountId);
await refresh();
let directoryStarted;
const directoryStartedPromise = new Promise(resolve => { directoryStarted = resolve; });
const firstDirectoryGate = { onStarted: directoryStarted };
nextManualConfirmationDirectoryGate = firstDirectoryGate;
manualConfirmationDirectoryResponses.push(recoveryDirectory);
const recoveredHome = await import(new URL('views/home.js?reload-confirmation-recovery=1', staticRoot));
await recoveredHome.initHomeRuntimePolicies({ root, document: globalThis.document });
await directoryStartedPromise;
state = recoveryStateFor(otherRecoveryAccountId);
await refresh();
recoveredHome.renderHomeConversationPanel(getState());
const directoryRead = manualConfirmationDirectoryReads.at(-1);
assert.equal(directoryRead.body.expected_account_id, recoveryAccountId,
  'the saved confirmation directory is queried for the active account only');
firstDirectoryGate.release(recoveryDirectory);
await settle();
assert.equal(manualConfirmationLookupReads.length, confirmationReadsBeforeRecovery,
  'a directory response arriving after an account switch is discarded before receipt lookup');
assert.doesNotMatch(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/,
  'a late confirmation record is never shown in another account');

state = recoveryStateFor(recoveryAccountId);
await refresh();
recoveredHome.renderHomeConversationPanel(getState());
manualConfirmationDirectoryResponses.push(recoveryDirectory);
manualConfirmationLookupResponses.push(manualConfirmationUnknown(recoveryRequest));
await recoveredHome.initHomeRuntimePolicies({ root, document: globalThis.document });
await settle();
assert.equal(manualConfirmationLookupReads.length, confirmationReadsBeforeRecovery + 1,
  'page reload performs one read-only lookup for the saved confirmation plan');
assert.deepEqual(manualConfirmationLookupReads.at(-1).body, recoveryRequest,
  'lookup reuses the original account, command, preview digest, and ledger version');
assert.equal(confirmPosts().length, confirmationPostsBeforeRecovery,
  'directory and receipt recovery never POSTs a confirmation automatically');
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /查看原确认结果/);
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/);
manualConfirmationLookupResponses.push({
  ...manualConfirmationUnknown(recoveryRequest), account_id: otherRecoveryAccountId,
});
await recoveredHome.homeConversationActions['read-manual-confirmation-result'](root);
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /身份未能核对/);
assert.doesNotMatch(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/,
  'a foreign-account lookup response cannot enable retry');
await recoveredHome.homeConversationActions['retry-confirmation'](root);
assert.equal(confirmPosts().length, confirmationPostsBeforeRecovery,
  'an unverified lookup identity is fail-closed for confirmation retry');
manualConfirmationLookupResponses.push(manualConfirmationUnknown(recoveryRequest));
await recoveredHome.homeConversationActions['read-manual-confirmation-result'](root);
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/,
  'a verified UNKNOWN lookup restores only the explicit original retry action');

state = recoveryStateFor(otherRecoveryAccountId);
await refresh();
assert.doesNotMatch(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/,
  'the recovered confirmation stays hidden when the active account changes');
await recoveredHome.homeConversationActions['retry-confirmation'](root);
assert.equal(confirmPosts().length, confirmationPostsBeforeRecovery,
  'a different account cannot retry the recovered confirmation');

state = recoveryStateFor(recoveryAccountId);
await refresh();
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /重试原订单确认/);
const recoveredResult = {
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', status: 'ACCEPTED',
  preview_id: recoveryRequest.preview_id, account_id: recoveryAccountId,
  ledger_version: recoveryRequest.expected_ledger_version + 1, operation: 'SUBMIT',
  operation_receipt: { order_id: 'order-home-recovered', state: 'ACCEPTED' },
};
confirmResponses.push(recoveredResult);
await recoveredHome.homeConversationActions['retry-confirmation'](root);
assert.equal(confirmPosts().length, confirmationPostsBeforeRecovery + 1,
  'only the explicit retry submits the original confirmation');
assert.deepEqual(confirmPosts().at(-1).body, recoveryRequest,
  'explicit retry preserves the original command and preview digest');
assert.match(recoveredHome.renderHomeConversationPanel(getState()), /委托已被接受/);

manualConfirmationDirectoryResponses.push(recoveryDirectory);
manualConfirmationLookupResponses.push((request) => ({
  ...manualConfirmationUnknown(request), status: 'RESOLVED', error_code: null, result: recoveredResult,
}));
const reloadedAfterReceipt = await import(new URL('views/home.js?reload-confirmation-result=2', staticRoot));
const confirmPostCountAfterExplicitRetry = confirmPosts().length;
await reloadedAfterReceipt.initHomeRuntimePolicies({ root, document: globalThis.document });
await settle();
assert.equal(confirmPosts().length, confirmPostCountAfterExplicitRetry,
  'a later reload reads the saved accepted result without another confirmation POST');
assert.match(reloadedAfterReceipt.renderHomeConversationPanel(getState()), /委托已被接受/);

let chatResponseStarted;
const chatStarted = new Promise(resolve => { chatResponseStarted = resolve; });
const pendingChat = { waitForResponse:true, origin:'MODEL', onStarted:chatResponseStarted };
chatResponses.push(pendingChat);
window.location.search = '?mode=paper';
setMessage('请解释当前运行状态。');
const waitingChat = homeConversationActions['send-message'](root);
await Promise.race([chatStarted, waitingChat.then(() => {
  assert.fail('Paper model request did not start. Recent requests: ' + requestLog.slice(-4).map(row => row.path).join(', '));
})]);
const chatCountWhileWaiting = homeChatPosts().length;
const pauseCountBeforeChatWait = pausePosts.length;
const pauseTrigger = {
  disabled:false,isConnected:true,textContent:'暂停新增',
  getAttribute:name => name === 'data-act' ? 'pause' : null,
};
const pauseClick = {
  target:{closest:selector => selector === '[data-act]' ? pauseTrigger : null},
  preventDefault() {},
};
for (const listener of rootListeners.get('click') || []) listener(pauseClick);
for (let i = 0; i < 50 && pauseTrigger.disabled; i += 1) await new Promise(resolve => setImmediate(resolve));
assert.equal(pausePosts.length, pauseCountBeforeChatWait + 1,
  'the existing pause endpoint remains available while a model response is pending');
assert.equal(pausePosts.at(-1).body.command_key.startsWith('terminal:pause:'), true);
assert.equal(homeChatPosts().length, chatCountWhileWaiting,
  'pause did not wait for or replay the pending conversation request');
pendingChat.resolveResponse(chatResponse('受控的本地回复。'));
await waitingChat;
const justDispatchedHtml = renderedHost.outerHTML;
assert.match(justDispatchedHtml, /本次新派发模型回复/,
  'the current server-identified model response is distinguished from saved history');
assert.equal((justDispatchedHtml.match(/本次新派发模型回复/g) || []).length, 1,
  'only the exact assistant message from this response carries the dispatch label');
assert.match(justDispatchedHtml, /本次新派发的单条模型回复/);
const laterRenderedHtml = renderHomeConversationPanel(getState());
assert.match(laterRenderedHtml, /已保存模型回复/);
assert.doesNotMatch(laterRenderedHtml, /本次新派发的单条模型回复/,
  'a later render always describes the same MODEL row as saved history');

let uncertainResponseStarted;
const uncertainStarted = new Promise(resolve => { uncertainResponseStarted = resolve; });
const uncertainChat = { waitForResponse:true, persist:false, onStarted:uncertainResponseStarted };
chatResponses.push(uncertainChat);
setMessage('只读取已有状态。');
const waitingForUncertainChat = homeConversationActions['send-message'](root);
await Promise.race([uncertainStarted, waitingForUncertainChat.then(() => {
  assert.fail('The second Paper model request did not start');
})]);
uncertainChat.resolveResponse(chatResponse('来源未核实的本地响应。'));
await waitingForUncertainChat;
const uncertainHtml = renderHomeConversationPanel(getState());
assert.match(uncertainHtml, /本次对话返回（来源未核实）/);
assert.match(uncertainHtml, /无法确认是否实际派发模型/);
assert.match(uncertainHtml, /已保存模型回复/,
  'a prior model result becomes saved history after a later turn and is not called fresh');
assert.doesNotMatch(uncertainHtml, /本次新派发的单条模型回复/);

await sendMessage('核对返回的账户身份。', chatResponse('账户身份核对。'), {
  origin: 'MODEL', serverTurnOverrides: { account_id: 'different-paper-account' },
});
assert.match(renderedHost.outerHTML, /已保存模型回复/);
assert.doesNotMatch(renderedHost.outerHTML, /本次新派发的单条模型回复/,
  'a response envelope for another account cannot claim a fresh dispatch');

await sendMessage('核对返回的请求身份。', chatResponse('请求身份核对。'), {
  origin: 'MODEL', serverTurnOverrides: { assistant_request_id: 'HOME-unrelated-turn:assistant' },
});
assert.match(renderedHost.outerHTML, /已保存模型回复/);
assert.doesNotMatch(renderedHost.outerHTML, /本次新派发的单条模型回复/,
  'a mismatched server assistant request identity is rendered as saved history');

const coldHome = await import(new URL('views/home.js?cold-model-history-no-active-turn=1', staticRoot));
const threadReadsBeforeColdOpen = requestLog.filter(row => row.path === '/api/workbench/home_thread_open').length;
await coldHome.initHomeRuntimePolicies({ root, document: globalThis.document });
await settle();
assert.equal(requestLog.filter(row => row.path === '/api/workbench/home_thread_open').length, threadReadsBeforeColdOpen + 1,
  'a cold page reopens the saved thread before displaying the transcript');
const coldLoadedHtml = coldHome.renderHomeConversationPanel(getState());
assert.match(coldLoadedHtml, /已保存模型回复/);
assert.doesNotMatch(coldLoadedHtml, /本次新派发模型回复|本次新派发的单条模型回复/,
  'a cold module has no active local turn and always labels persisted MODEL messages as saved');
state.strategy_workspace.messages.push({
  session_id: homeChatPosts().at(-1).body.thread_id,
  message_id: 'foreign-account-home-history',
  request_id: 'HOME-foreign-account:assistant',
  sender_type: 'AGENT',
  content: 'FOREIGN_ACCOUNT_HOME_HISTORY_SENTINEL',
  evidence: { home_conversation: {
    account_id: 'different-paper-account', origin: 'MODEL',
    response: { reply: 'FOREIGN_ACCOUNT_HOME_HISTORY_SENTINEL', action_proposal: null, blockers: [] },
  } },
});
assert.doesNotMatch(coldHome.renderHomeConversationPanel(getState()), /FOREIGN_ACCOUNT_HOME_HISTORY_SENTINEL/,
  'a cold Paper render with a verified ledger never borrows another account’s saved message');

// Exercise the real restored Weixin thread and six-second refresh entry in an
// isolated DOM/API fixture. The controls stay mounted so an operator can retry
// after repeated failures without losing keyboard focus.
window.location.search = '?mode=paper';
state.local_sandbox = { enabled: true, account_id: 'weixin-sync-fixture', positions: [], orders: [],
  multi_agent: { pending_proposals: [], recent_runs: [], recent_single_chats: [], action_receipts: [], eod_reviews: [] } };
paperThreads.set(weixinThreadId, { thread_id: weixinThreadId });
const weixinAccountId = 'sandbox:weixin-sync-fixture';
const weixinUserRow = {
  session_id: weixinThreadId, message_id: 'weixin-existing-user', request_id: 'weixin-existing',
  sender_type: 'USER', content: '看看持仓', evidence: { home_conversation: { account_id: weixinAccountId } },
};
const weixinAgentRow = {
  session_id: weixinThreadId, message_id: 'weixin-existing-agent', request_id: 'weixin-existing:assistant',
  sender_type: 'AGENT', content: '当前持仓已核对。', evidence: {
    home_conversation: { account_id: weixinAccountId }, weixin_reply: '当前持仓已核对。',
  },
};
weixinThreadTurns = [weixinUserRow, weixinAgentRow];
localStorageMock.setItem(`aqn:home-thread:${weixinAccountId}`, weixinThreadId);
await refresh();
let weixinPoll;
const originalSetInterval = globalThis.setInterval;
const originalClearInterval = globalThis.clearInterval;
globalThis.setInterval = (callback, milliseconds) => {
  if (milliseconds === 6_000) weixinPoll = callback;
  return { unref() {} };
};
globalThis.clearInterval = () => {};
const weixinHome = await import(new URL('views/home.js?weixin-sync-recovery-focus=1', staticRoot));
await weixinHome.initHomeRuntimePolicies({ root, document: globalThis.document });
await settle();
globalThis.setInterval = originalSetInterval;
globalThis.clearInterval = originalClearInterval;
assert.equal(typeof weixinPoll, 'function', 'the existing six-second thread poll is wired');
assert.match(renderedHost.outerHTML, /data-home-weixin-sync-status/);
await weixinPoll();
await settle();
weixinOpenFails = true;
await weixinPoll();
await settle();
await weixinPoll();
await settle();
assert.equal(weixinSyncLabel.hidden, false, 'repeated refresh failures remain visible');
assert.match(weixinSyncLabel.textContent, /微信会话刷新失败；上次同步：/);
assert.equal(weixinSyncButton.disabled, false, 'the direct refresh control remains usable');
weixinSyncButton.focus();
weixinOpenFails = false;
const refreshTarget = {
  disabled: false,
  getAttribute: name => name === 'data-home-act' ? 'refresh-weixin-thread' : null,
  closest: selector => selector === '[data-home-act]' ? weixinSyncButton : null,
};
for (const listener of rootListeners.get('click') || []) {
  listener({ target: refreshTarget, preventDefault() {} });
}
await settle();
assert.equal(weixinSyncLabel.hidden, true, 'a successful manual refresh clears the failure message');
assert.equal(weixinSyncLabel.textContent, '');
assert.equal(globalThis.document.activeElement, weixinSyncButton,
  'clearing the recovery status preserves focus on the direct refresh button');
assert.equal(weixinSyncButton.disabled, false);

console.log('home conversation UI: server-bound dispatch labels, cold history, timeout recovery, order lifecycle, Weixin refresh recovery/focus, and explicit pause passed');

