// Focused homepage mixed MCP/plugin source picker and chat request contract.
// This exercises the original homepage/API path with local fetch stubs only.

import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);
const requestLog = [];
const mcpPageReplies = [];
const pluginPageReplies = [];
const chatReplies = [];
let state = createState('paper-home-plugin-a');

function createState(accountId) {
  const ledger = {
    account_id: accountId, account_type: 'PAPER_CASH', version: 4,
    cash: '100000.00', available_cash: '100000.00', initial_cash: '100000.00',
    new_enabled: true, paused: false, lots: [], orders: {},
  };
  return {
    stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
    broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [], readiness: null,
    runtime: { ledger_capability: true, ledger },
    application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
    scheduler: null, validation: null,
    account_setup: {
      status: 'INITIALIZED', can_initialize: false,
      account: { account_id: accountId, initial_cash: '100000.00' },
    },
    account_configuration: { status: 'CONFIGURED', configuration: { digest: 'config-' + accountId, symbols: [] } },
    account_assembly: { status: 'ASSEMBLED', assembly: {} },
    strategy_workspace: {
      messages: [],
      executable_presets: {
        configuration_digest: 'config-' + accountId,
        activation: { active_reference: { preset_digest: 'preset-' + accountId }, activation_generation: 1 },
      },
    },
  };
}

function mcpSource(index) {
  return {
    source_id: 'mcp-src-' + index.toString(16).padStart(32, '0'),
    server_id: 'research-server',
    tool_name: 'search_notes',
    result_digest: index.toString(16).padStart(64, '0'),
    result_bytes: 100 + index,
    created_at: '2026-10-20T10:' + String(index).padStart(2, '0') + ':00+08:00',
    unverified: true,
    paper_data_eligible: false,
  };
}

function pluginSource(index) {
  const hex = index.toString(16).padStart(12, '0');
  return {
    source_id: '00000000-0000-4000-8000-' + hex,
    plugin_id: 'market-notes',
    active_version: '1.4.2',
    created_at: '2026-10-20T10:' + String(index).padStart(2, '0') + ':30Z',
    result_digest: index.toString(16).padStart(64, '0'),
    source_state: 'UNVERIFIED_LOCAL_PLUGIN',
    paper_data_eligible: false,
    execution_authority: false,
  };
}

function attachedPluginSource(source, contextTruncated = false) {
  return {
    source_id: source.source_id,
    plugin_id: source.plugin_id,
    active_version: source.active_version,
    result_digest: source.result_digest,
    created_at: source.created_at,
    source_state: 'UNVERIFIED_LOCAL_PLUGIN',
    context_truncated: contextTruncated,
    paper_data_eligible: false,
    execution_authority: false,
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
    { message_id: 'user-' + requestLog.length, sender_type: 'USER', content: message, command_key: commandKey, evidence },
    { message_id: 'agent-' + requestLog.length, sender_type: 'AGENT', content: response.reply, command_key: commandKey, evidence },
  );
}

globalThis.window = { __AQN_TOKEN: '', location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= webcrypto;
globalThis.crypto.randomUUID ??= () => 'home-plugin-' + Math.random().toString(16).slice(2);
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
  requestLog.push({ path: String(path), method, body, signal: init.signal || null });
  if (method === 'GET' && path === '/api/workbench') return jsonResponse(state);
  if (method === 'POST' && path === '/api/workbench/mcp_list_sources') {
    const next = mcpPageReplies.shift();
    if (next?.error) throw next.error;
    return jsonResponse(next);
  }
  if (method === 'POST' && path === '/api/workbench/data_plugin_list_sources') {
    const next = pluginPageReplies.shift();
    if (next?.error) throw next.error;
    return jsonResponse(next);
  }
  if (method === 'POST' && path === '/api/workbench/home_chat') {
    const next = chatReplies.shift() || {
      response: { reply: 'API contract response.', action_proposal: null, blockers: [] },
      persist: false,
    };
    if (next?.waitForAbort) return waitUntilAborted(init.signal);
    if (next?.deferred) return next.deferred.promise.then((response) => jsonResponse(response));
    if (next.persist !== false) addChatTurn(body.message, next.response, body.command_key);
    return jsonResponse(next.response);
  }
  return jsonResponse({ error: 'UNEXPECTED_TEST_REQUEST' }, 404);
};

const { refresh, getState } = await import(new URL('terminal/store.js', staticRoot));
const {
  homeConversationActions, initHomeRuntimePolicies, renderHomeConversationPanel,
} = await import(new URL('views/home.js', staticRoot));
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
  const target = {
    value,
    matches: (selector) => selector === '[data-home-chat-input="message"]',
    getAttribute: () => null,
  };
  for (const handler of rootListeners.get('input') || []) handler({ target });
}

function sourceTrigger(sourceId, kind = 'mcp') {
  return {
    getAttribute(name) {
      if (name === 'data-home-source-id') return sourceId;
      if (name === 'data-home-source-kind') return kind;
      return null;
    },
  };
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
  globalThis.setTimeout = (callback, delay, ...args) =>
    original(callback, delay === HOME_REQUEST_TIMEOUT_MS ? 0 : delay, ...args);
  try { await action(); }
  finally { globalThis.setTimeout = original; }
}

const postsAt = (path) => requestLog.filter((request) => request.path === path);
const mcpPosts = () => postsAt('/api/workbench/mcp_list_sources');
const pluginPosts = () => postsAt('/api/workbench/data_plugin_list_sources');
const chatPosts = () => postsAt('/api/workbench/home_chat');
const mcpPage = [mcpSource(1), mcpSource(2), mcpSource(3)];
const pluginPage = [pluginSource(1), pluginSource(2)];

// Opening the selector preserves the MCP path; plugin summaries are an explicit local read.
assert.match(renderHomeConversationPanel(getState()), /aria-expanded="false"/);
assert.equal(mcpPosts().length, 0);
assert.equal(pluginPosts().length, 0);
mcpPageReplies.push({ sources: mcpPage, next_cursor: null, paper_data_eligible: false });
await homeConversationActions['toggle-home-source-selector'](root);
assert.deepEqual(mcpPosts()[0].body, { limit: 32 });
assert.equal(pluginPosts().length, 0, 'opening does not run a plugin or fetch plugin result bodies');

pluginPageReplies.push({ sources: pluginPage, next_cursor: 'plugin-cursor-page-2' });
await homeConversationActions['load-home-plugin-sources'](root);
assert.deepEqual(pluginPosts()[0].body, { limit: 32 });
assert.match(renderedHost.outerHTML, /本机插件资料/);
assert.match(renderedHost.outerHTML, /market-notes/);
assert.match(renderedHost.outerHTML, /1\.4\.2/);
assert.match(renderedHost.outerHTML, /2026-10-20T10:01:30Z/);
assert.equal(requestLog.some((request) =>
  request.path.includes('data_plugin_run') || request.path.includes('data_plugin_install')), false);
pluginPageReplies.push({ sources: [pluginSource(3)], next_cursor: null });
await homeConversationActions['next-home-plugin-source-page'](root);
assert.deepEqual(pluginPosts()[1].body, { limit: 32, cursor: 'plugin-cursor-page-2' });
assert.match(renderedHost.outerHTML, /00000000-0000-4000-8000-000000000003/);
assert.match(renderedHost.outerHTML, /第 2 页/);
homeConversationActions['previous-home-plugin-source-page'](root);
assert.match(renderedHost.outerHTML, /第 1 页/);

for (const item of mcpPage) {
  homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(item.source_id, 'mcp'));
}
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(pluginPage[0].source_id, 'plugin'));
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(pluginPage[1].source_id, 'plugin'));
assert.match(renderedHost.outerHTML, /MCP 与插件资料合计最多选择 4 条/);
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(pluginPage[0].source_id, 'plugin'));
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(pluginPage[0].source_id, 'plugin'));
assert.match(renderedHost.outerHTML, /已选 4\/4 条/);

const selectedMcpIds = mcpPage.map((source) => source.source_id);
const selectedPluginIds = [pluginPage[0].source_id];
const attachedMcp = selectedMcpIds.map((sourceId, index) => ({
  source_id: sourceId,
  server_id: 'research-server',
  tool_name: 'search_notes',
  result_digest: String(index + 1).padStart(64, '0'),
  created_at: '2026-10-20T10:00:00Z',
  unverified: true,
  paper_data_eligible: false,
  execution_authority: false,
  truncated: false,
  context_truncated: false,
}));
const attachedPlugin = [attachedPluginSource(pluginPage[0], true)];
const mixedResponse = {
  reply: '两类已保存资料均已用于本轮讨论。',
  action_proposal: null,
  blockers: [],
  attached_sources: attachedMcp,
  attached_plugin_sources: attachedPlugin,
};
chatReplies.push({ response: mixedResponse });
setMessage('请结合两类已保存资料分析。');
await homeConversationActions['send-message'](root);
assert.deepEqual(chatPosts()[0].body.mcp_source_ids, selectedMcpIds);
assert.deepEqual(chatPosts()[0].body.plugin_source_ids, selectedPluginIds);
assert.equal(chatPosts()[0].body.message, '请结合两类已保存资料分析。');

const mixedPanel = renderHomeConversationPanel(getState());
assert.match(mixedPanel, /本轮实际引用来源（服务端返回）/);
assert.match(mixedPanel, /本轮实际引用的插件资料（服务端返回）/);
assert.match(mixedPanel, /market-notes/);
assert.match(mixedPanel, /1\.4\.2/);
assert.match(mixedPanel, /UNVERIFIED_LOCAL_PLUGIN/);
assert.match(mixedPanel, /引用上下文已截断/);
assert.match(mixedPanel, /Paper 数据资格：无/);
assert.match(mixedPanel, /交易\/批准权限：无/);

// An unknown result freezes the original message and both source lists for the same command key.
setMessage('重试同一组混合资料。');
chatReplies.push({ waitForAbort: true });
chatReplies.push({ response: { ...mixedResponse, reply: '同一请求重试完成。' } });
const retryStart = chatPosts().length;
await withFastHomeTimeout(() => homeConversationActions['send-message'](root));
const timedOutPost = chatPosts()[retryStart];
assert.match(renderHomeConversationPanel(getState()), /对话结果尚未确认/);
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(pluginPage[0].source_id, 'plugin'));
homeConversationActions['toggle-home-source-selection'](root, sourceTrigger(mcpPage[0].source_id, 'mcp'));
await homeConversationActions['send-message'](root);
assert.deepEqual(chatPosts()[retryStart + 1].body, timedOutPost.body);
assert.deepEqual(chatPosts()[retryStart + 1].body.mcp_source_ids, selectedMcpIds);
assert.deepEqual(chatPosts()[retryStart + 1].body.plugin_source_ids, selectedPluginIds);

// Switching accounts clears both selected families and suppresses a late mixed response.
let resolveLateResponse;
const deferred = { promise: new Promise((resolve) => { resolveLateResponse = resolve; }) };
chatReplies.push({ deferred, persist: false });
setMessage('旧账户混合资料问题');
const lateSend = homeConversationActions['send-message'](root);
await waitFor(() => chatPosts().length === retryStart + 3);
state = createState('paper-home-plugin-b');
await refresh();
const switchedPanel = renderHomeConversationPanel(getState());
assert.match(switchedPanel, /选择已保存的 MCP 资料（0\/4）/);
resolveLateResponse({ ...mixedResponse, reply: '旧账户迟到的混合回复。' });
await lateSend;
assert.doesNotMatch(renderHomeConversationPanel(getState()), /旧账户迟到的混合回复|旧账户混合资料问题/);

// The API keeps the legacy MCP field, adds plugin_source_ids, and omits both when empty.
chatReplies.push({ response: { reply: 'API no source response.', action_proposal: null, blockers: [] }, persist: false });
chatReplies.push({ response: { reply: 'API mixed response.', action_proposal: null, blockers: [] }, persist: false });
const apiStart = chatPosts().length;
await homeChat('普通问题', 'api-home-no-sources');
await homeChat('混合资料问题', 'api-home-mixed-sources', {
  mcpSourceIds: [mcpSource(9).source_id],
  pluginSourceIds: [pluginSource(9).source_id],
});
assert.deepEqual(Object.keys(chatPosts()[apiStart].body).sort(), ['command_key', 'message']);
assert.deepEqual(chatPosts()[apiStart + 1].body.mcp_source_ids, [mcpSource(9).source_id]);
assert.deepEqual(chatPosts()[apiStart + 1].body.plugin_source_ids, [pluginSource(9).source_id]);
await assert.rejects(
  homeChat('过多附件', 'api-home-too-many', {
    mcpSourceIds: selectedMcpIds,
    pluginSourceIds: [pluginSource(3).source_id, pluginSource(4).source_id],
  }),
  /HOME_CHAT_SOURCE_SELECTION_LIMIT/,
);

console.log('homepage mixed MCP/plugin source selector and chat contracts passed');
