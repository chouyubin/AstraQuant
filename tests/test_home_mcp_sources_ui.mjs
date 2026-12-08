// Focused homepage MCP source selector and chat attachment contract.
// This exercises the original UI/API path with local HTTP stubs only.

import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import { createHomeSourceSelector, renderHomeAttachedSources } from '../src/aq_next/static/js/home-sources.js';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);
const requestLog = [];
const sourcePageReplies = [];
const chatReplies = [];
let state = createState('paper-home-mcp-a');

function createState(accountId) {
  const ledger = {
    account_id: accountId, account_type: 'PAPER_CASH', version: 4,
    cash: '100000.00', available_cash: '100000.00', initial_cash: '100000.00',
    new_enabled: true, paused: false, lots: [], orders: {},
  };
  return {
    stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [], readiness: null,
    runtime: { ledger_capability: true, ledger },
    application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
    scheduler: null, validation: null,
    account_setup: { status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, initial_cash: '100000.00' } },
    account_configuration: { status: 'CONFIGURED', configuration: { digest: `config-${accountId}`, symbols: [] } },
    account_assembly: { status: 'ASSEMBLED', assembly: {} },
    strategy_workspace: {
      messages: [],
      executable_presets: {
        configuration_digest: `config-${accountId}`,
        activation: { active_reference: { preset_digest: `preset-${accountId}` }, activation_generation: 1 },
      },
    },
  };
}

function source(index) {
  return {
    source_id: `mcp-src-${index.toString(16).padStart(32, '0')}`,
    server_id: 'research-server',
    tool_name: 'search_notes',
    result_digest: `${index.toString(16).padStart(64, '0')}`,
    result_bytes: 100 + index,
    created_at: `2026-10-19T10:${String(index % 60).padStart(2, '0')}:00+08:00`,
    unverified: true,
    paper_data_eligible: false,
  };
}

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
    if (!signal) reject(new Error('expected a bounded Home request signal'));
    else if (signal.aborted) abort();
    else signal.addEventListener('abort', abort, { once: true });
  });
}

function addChatTurn(message, response, commandKey) {
  const evidence = { home_conversation: { origin: 'PARSER', response } };
  state.strategy_workspace.messages.push(
    { message_id: `user-${requestLog.length}`, sender_type: 'USER', content: message, command_key: commandKey, evidence },
    { message_id: `agent-${requestLog.length}`, sender_type: 'AGENT', content: response.reply, command_key: commandKey, evidence },
  );
}

globalThis.window = { __AQN_TOKEN: '', location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= webcrypto;
globalThis.crypto.randomUUID ??= () => `home-mcp-${Math.random().toString(16).slice(2)}`;
globalThis.sessionStorage = {
  values: new Map(),
  getItem(key) { return this.values.get(key) ?? null; },
  setItem(key, value) { this.values.set(key, String(value)); },
  removeItem(key) { this.values.delete(key); },
};
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.document = {
  hidden: false, visibilityState: 'visible',
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [],
  addEventListener() {}, removeEventListener() {},
};

globalThis.fetch = async (path, init = {}) => {
  const method = String(init.method || 'GET').toUpperCase();
  const body = init.body ? JSON.parse(init.body) : null;
  const request = { path: String(path), method, body, signal: init.signal || null };
  requestLog.push(request);
  if (method === 'GET' && path === '/api/workbench') return jsonResponse(state);
  if (method === 'POST' && path === '/api/workbench/mcp_list_sources') {
    const next = sourcePageReplies.shift();
    if (next?.error) throw next.error;
    return jsonResponse(next);
  }
  if (method === 'POST' && path === '/api/workbench/home_chat') {
    const next = chatReplies.shift() || {
      response: { reply: 'API DTO check.', action_proposal: null, blockers: [] }, persist: false,
    };
    if (next?.waitForAbort) return waitUntilAborted(init.signal);
    if (next?.deferred) return next.deferred.promise.then((response) => jsonResponse(response));
    const response = next.response;
    if (next.persist !== false) addChatTurn(body.message, response, body.command_key);
    return jsonResponse(response);
  }
  return jsonResponse({ error: 'UNEXPECTED_TEST_REQUEST' }, 404);
};

const { refresh, getState } = await import(new URL('terminal/store.js', staticRoot));
const { homeConversationActions, initHomeRuntimePolicies, renderHomeConversationPanel } = await import(new URL('views/home.js', staticRoot));
const { HOME_REQUEST_TIMEOUT_MS, homeChat } = await import(new URL('api.js', staticRoot));

const renderedHost = { outerHTML: '' };
const rootListeners = new Map();
const root = {
  addEventListener(type, handler) {
    const handlers = rootListeners.get(type) || [];
    handlers.push(handler);
    rootListeners.set(type, handlers);
  },
  contains: () => true,
  querySelectorAll: () => [],
  querySelector(selector) {
    if (selector === '[data-home-event-stream]') return null;
    if (selector === '[data-home-conversation]') return renderedHost;
    return null;
  },
};

await refresh();
await initHomeRuntimePolicies({ root, document: globalThis.document });

function setMessage(value) {
  const target = { value, matches: (selector) => selector === '[data-home-chat-input="message"]', getAttribute: () => null };
  for (const handler of rootListeners.get('input') || []) handler({ target });
}

function sourceTrigger(sourceId) {
  return { getAttribute: (name) => name === 'data-home-source-id' ? sourceId : null };
}

async function settle() {
  for (let index = 0; index < 12; index += 1) await new Promise((resolve) => setImmediate(resolve));
}

async function waitFor(predicate) {
  for (let index = 0; index < 30; index += 1) {
    if (predicate()) return;
    await settle();
  }
  assert.fail('timed out waiting for test condition');
}

async function withFastHomeTimeout(action) {
  const original = globalThis.setTimeout;
  globalThis.setTimeout = (callback, delay, ...args) => original(callback, delay === HOME_REQUEST_TIMEOUT_MS ? 0 : delay, ...args);
  try { await action(); }
  finally { globalThis.setTimeout = original; }
}

const listPosts = () => requestLog.filter((request) => request.path === '/api/workbench/mcp_list_sources');
const chatPosts = () => requestLog.filter((request) => request.path === '/api/workbench/home_chat');

// Mounting and rendering the homepage keep the selector collapsed and do not fetch sources.
const initialPanel = renderHomeConversationPanel(getState());
assert.match(initialPanel, /aria-expanded="false"/);
assert.equal(listPosts().length, 0);

const firstPage = Array.from({ length: 32 }, (_, index) => source(index + 1));
sourcePageReplies.push({ sources: firstPage, next_cursor: 'cursor-page-2', paper_data_eligible: false });
await homeConversationActions['toggle-home-source-selector'](root);
assert.deepEqual(listPosts()[0].body, { limit: 32 }, 'the explicit open reads one bounded page');
assert.match(renderedHost.outerHTML, /未验证/);
assert.match(renderedHost.outerHTML, /Paper 数据资格：无/);
assert.doesNotMatch(renderedHost.outerHTML, /mcp_get_source/);
assert.equal(requestLog.some((request) => request.path.includes('/mcp_get_source') || request.path.includes('/mcp_run')), false,
  'the selector never reads source bodies or calls MCP tools');

for (const item of firstPage.slice(0, 5)) {
  if (firstPage.slice(0, 4).includes(item)) {
    homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(item.source_id));
  }
}
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(firstPage[4].source_id));
assert.match(renderedHost.outerHTML, /MCP 与插件资料合计最多选择 4 条/);
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(firstPage[1].source_id));

sourcePageReplies.push({ sources: [source(33)], next_cursor: null, paper_data_eligible: false });
await homeConversationActions['next-home-source-page'](root);
assert.deepEqual(listPosts()[1].body, { limit: 32, cursor: 'cursor-page-2' });
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(source(33).source_id));
homeConversationActions['previous-home-source-page'](root);
assert.match(renderedHost.outerHTML, /已选 4\/4 条/);

const selectedIds = [firstPage[0].source_id, firstPage[2].source_id, firstPage[3].source_id, source(33).source_id];
const attachedSources = selectedIds.map((sourceId, index) => ({
  source_id: sourceId, server_id: 'research-server', tool_name: 'search_notes',
  result_digest: `${(index + 1).toString(16).padStart(64, '0')}`,
  created_at: '2026-10-19T10:30:00+08:00', unverified: true,
  paper_data_eligible: false, execution_authority: false,
  truncated: index === 0, context_truncated: index === 1,
}));
chatReplies.push({ response: { reply: '根据这组研究资料的摘要进行分析。', action_proposal: null, blockers: [], attached_sources: attachedSources } });
setMessage('请根据已保存的研究资料解释板块变化。');
await homeConversationActions['send-message'](root);
assert.deepEqual(chatPosts()[0].body.mcp_source_ids, selectedIds);
assert.equal(chatPosts()[0].body.message, '请根据已保存的研究资料解释板块变化。');
const attachedPanel = renderHomeConversationPanel(getState());
assert.match(attachedPanel, /本轮实际引用来源（服务端返回）/);
assert.match(attachedPanel, new RegExp(selectedIds[0]));
assert.match(attachedPanel, /未验证/);
assert.match(attachedPanel, /摘要 SHA-256/);
assert.match(attachedPanel, /来源或引用上下文不完整\/已截断/);
assert.match(attachedPanel, /交易\/批准权限：无/);
assert.doesNotMatch(attachedPanel, /交易权限已批准|Paper 数据资格：有/);

// A timed out request freezes both message and source ids for the same command-key retry.
setMessage('再总结一次这些资料。');
chatReplies.push({ waitForAbort: true });
chatReplies.push({ response: { reply: '重试返回。', action_proposal: null, blockers: [], attached_sources: attachedSources } });
const retryStart = chatPosts().length;
await withFastHomeTimeout(() => homeConversationActions['send-message'](root));
const timedOutPost = chatPosts()[retryStart];
assert.match(renderHomeConversationPanel(getState()), /对话结果尚未确认/);
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(selectedIds[0]));
await homeConversationActions['send-message'](root);
const retryPost = chatPosts()[retryStart + 1];
assert.deepEqual(retryPost.body, timedOutPost.body, 'retry reuses the exact message, source list and command key');

// Account change clears selection and invalidates a late response from the old account.
let resolveLateResponse;
const deferred = { promise: new Promise((resolve) => { resolveLateResponse = resolve; }) };
chatReplies.push({ deferred, persist: false });
setMessage('旧账户请求');
const lateSend = homeConversationActions['send-message'](root);
await waitFor(() => chatPosts().length === retryStart + 3);
state = createState('paper-home-mcp-b');
await refresh();
const switchedPanel = renderHomeConversationPanel(getState());
assert.match(switchedPanel, /已选资料选择 (0\/4)|选择已保存的 MCP 资料（0\/4）/);
resolveLateResponse({ reply: '旧账户迟到回复。', action_proposal: null, blockers: [], attached_sources: attachedSources });
await lateSend;
assert.doesNotMatch(renderHomeConversationPanel(getState()), /旧账户迟到回复|旧账户请求/);

// The unselected path preserves the legacy home_chat DTO shape.
chatReplies.push({ response: { reply: '新账户普通回复。', action_proposal: null, blockers: [] } });
setMessage('新账户普通问题');
await homeConversationActions['send-message'](root);
const unselectedBody = chatPosts().at(-1).body;
assert.deepEqual(Object.keys(unselectedBody).sort(), ['command_key', 'message']);

// Return to the interrupted account: the original identity and attached sources
// survive even when another account sent its own message in between.
const oldAccountRequest = chatPosts()[retryStart + 2].body;
state = createState('paper-home-mcp-a');
await refresh();
assert.match(renderHomeConversationPanel(getState()), /旧账户请求/);
chatReplies.push({ response: { reply: '原账户重试结果。', action_proposal: null, blockers: [], attached_sources: attachedSources } });
await homeConversationActions['send-message'](root);
assert.deepEqual(chatPosts().at(-1).body, oldAccountRequest, 'account switches preserve the exact unresolved command');

setMessage('账户 A 尚未发送的私有草稿');
state = createState('paper-home-mcp-b');
await refresh();
assert.doesNotMatch(renderHomeConversationPanel(getState()), /账户 A 尚未发送的私有草稿|原账户重试结果/);
setMessage('账户 B 尚未发送的私有草稿');
state = createState('paper-home-mcp-a');
await refresh();
assert.match(renderHomeConversationPanel(getState()), /账户 A 尚未发送的私有草稿/);
assert.doesNotMatch(renderHomeConversationPanel(getState()), /账户 B 尚未发送的私有草稿/);

// The exported API helper maps options.mcpSourceIds and omits the field when empty.
const beforeApiCall = chatPosts().length;
await homeChat('普通问题', 'api-command-no-sources');
await homeChat('带来源问题', 'api-command-with-sources', { mcpSourceIds: [source(1).source_id] });
assert.deepEqual(Object.keys(chatPosts()[beforeApiCall].body).sort(), ['command_key', 'message']);
assert.deepEqual(chatPosts()[beforeApiCall + 1].body.mcp_source_ids, [source(1).source_id]);

// Missing attachment details are visible as unconfirmed, never as an accepted citation.
assert.match(renderHomeAttachedSources(undefined, { requestedSourceIds: [source(1).source_id] }), /引用状态未确认/);

let finishStaleSourceList;
const isolatedSelector = createHomeSourceSelector({
  listSources: () => new Promise((resolve) => { finishStaleSourceList = resolve; }),
});
const staleList = isolatedSelector.toggle('paper-source-old');
assert.equal(isolatedSelector.snapshot().loading, true);
isolatedSelector.setAccount('paper-source-new');
finishStaleSourceList({ sources: [source(50)], next_cursor: null, paper_data_eligible: false });
await staleList;
assert.equal(isolatedSelector.snapshot().accountId, 'paper-source-new');
assert.equal(isolatedSelector.snapshot().expanded, false);
assert.equal(isolatedSelector.snapshot().sources.length, 0, 'a late source page cannot populate the next account');

console.log('homepage MCP source selector UI and request contracts passed');
