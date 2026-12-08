import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import { getState, sandboxUiState, withSandboxApi } from './sandbox_ui_test_harness.mjs';
import { firstModelSetupActions, renderFirstModelSetupCard, renderHomeConversationPanel } from '../src/aq_next/static/js/views/home.js';
import {
  executeSandboxUnifiedChat, localSandboxActions, renderLocalSandboxTradingPanel,
  renderSandboxMultiAgentStream, setLocalSandboxMarketContext, setSandboxChatOptionsProvider,
} from '../src/aq_next/static/js/views/local-sandbox.js';
import { renderSetup } from '../src/aq_next/static/js/views/setup.js';

globalThis.window = { location: { search: '?mode=paper', hash: '#/home' } };

test('cloud authorization lists multiple connections and revokes only the selected model', async () => {
  const script = readFileSync(new URL('../src/aq_next/static/js/pages/settings.js', import.meta.url), 'utf8');
  const source = script.slice(script.indexOf('function bindSandboxPreferences'), script.indexOf('function bindPersonalWeixinSettings'));
  const models = [
    { model: 'shared-name', connection_id: 'link-a', service_id: 'provider-a' },
    { model: 'shared-name', connection_id: 'link-b', service_id: 'provider-b' },
  ];
  let grants = [...models];
  const writes = [];
  const events = new Map();
  const nodes = new Map();
  for (const id of ['sandbox-cloud-model', 'sandbox-cloud-enabled', 'sandbox-cloud-save', 'sandbox-cloud-status',
    'sandbox-cloud-grant-list', 'sandbox-cloud-weixin-status', 'settings-sections']) {
    const listeners = new Map();
    nodes.set(id, {
      value: '', children: [],
      addEventListener(type, listener) { listeners.set(type, listener); },
      fire(type, event) { return listeners.get(type)(event); },
      replaceChildren(...children) { this.children = children; },
      getAttribute() { return 'models'; },
    });
  }
  vm.runInNewContext(source + '\nbindSandboxPreferences();', {
    $: id => nodes.get(id),
    window: { addEventListener(type, listener) { events.set(type, listener); } },
    Option: function (text, value) { Object.assign(this, { text, value }); },
    document: { createElement: () => ({}) },
    post: async (path, body) => {
      assert.equal(path, '/api/local-sandbox/cloud-grant');
      if (body.enabled === false) {
        writes.push(JSON.parse(JSON.stringify(body)));
        grants = grants.filter(row => row.connection_id !== body.connection_id);
      }
      return { models, grants };
    },
  });
  await new Promise(resolve => setImmediate(resolve));
  const model = nodes.get('sandbox-cloud-model');
  const toggle = nodes.get('sandbox-cloud-enabled');
  assert.equal(nodes.get('sandbox-cloud-grant-list').children.length, 2);
  model.value = '1';
  model.fire('change');
  assert.equal(toggle.checked, true);
  toggle.checked = false;
  await nodes.get('sandbox-cloud-save').fire('click');
  assert.deepEqual(writes, [{ ...models[1], enabled: false, weixin: false }]);
  assert.equal(model.value, '1');
  assert.equal(toggle.checked, false);
  assert.equal(nodes.get('sandbox-cloud-grant-list').children[0].textContent, 'provider-a · shared-name');
  assert.match(nodes.get('sandbox-cloud-weixin-status').textContent, /已授权 1 个云模型/);
  const added = { model: 'other-model', connection_id: 'link-c', service_id: 'provider-c' };
  models.push(added);
  events.get('model-capabilities-changed')();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(model.children.length, 3);
  assert.equal(model.value, '1');
});

test('first-launch cloud consent is unchecked and only explicit consent enters the request', async () => {
  firstModelSetupActions.reset();
  assert.match(renderFirstModelSetupCard({}), /id="first-model-allow-sandbox-context"[^>]*>/);
  assert.doesNotMatch(renderFirstModelSetupCard({}), /id="first-model-allow-sandbox-context"[^>]*checked/);
  firstModelSetupActions.setMode('local');
  assert.doesNotMatch(renderFirstModelSetupCard({}), /first-model-allow-sandbox-context/);
  let checked = false;
  const nodes = {
    '#first-model-allow-sandbox-context': { get checked() { return checked; } },
    '#first-model-id': { value: 'cloud-model' },
    '#first-model-api-key': { value: 'injected-test-value' },
  };
  const host = { querySelector: selector => nodes[selector] };
  const root = { querySelector: selector => selector === '[data-first-model-setup]' ? host : nodes[selector] };
  await withSandboxApi(sandboxUiState(), () => ({ status: 'SAVED', first_model_setup: { required: false } }), async writes => {
    firstModelSetupActions.setMode('remote');
    await firstModelSetupActions.submit(root);
    checked = true;
    nodes['#first-model-api-key'].value = 'injected-test-value';
    await firstModelSetupActions.submit(root);
    assert.equal(writes.length, 2);
    assert.ok(writes.every(row => row.path === '/api/workbench/test_and_save_first_model_setup'
      && row.body.config.model === 'cloud-model'));
    assert.equal(Object.hasOwn(writes[0].body, 'allow_sandbox_context'), false);
    assert.equal(writes[1].body.allow_sandbox_context, true);
  });
});

test('structured multi-source denial grants its resolved model then re-sends the original message', async () => {
  const authorization_model = { model: 'research-lm', service_id: 'named-cloud', connection_id: 'research-link' };
  const threadId = 'thread-fixture';
  const state = sandboxUiState();
  let activeThread = threadId;
  let requests = 0;
  setSandboxChatOptionsProvider(() => ({ threadId: activeThread, model: '', serviceId: '' }));
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/local-sandbox/cloud-grant') return { grants: [authorization_model] };
    assert.equal(path, '/api/local-sandbox/chat/dispatch');
    const receipt = { kind: 'AGENT', thread_id: body.thread_id, command_key: body.command_key };
    return requests++ ? { ...receipt, status: 'COMPLETED', summary: '研判已完成' }
      : { ...receipt, status: 'FAILED', detail: 'SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED', authorization_model };
  }, async writes => {
    await executeSandboxUnifiedChat({ message: '多源研判紫金矿业', threadId });
    assert.match(renderSandboxMultiAgentStream(getState(), { threadId, threadMessages: [] }),
      /data-act="sandbox-authorize-retry">授权并重发/);
    activeThread = 'another-thread';
    await localSandboxActions['sandbox-authorize-retry'](null, { disabled: false });
    assert.equal(writes.length, 1);
    activeThread = threadId;
    await localSandboxActions['sandbox-authorize-retry'](null, { disabled: false });
    assert.deepEqual(writes[1].body, { ...authorization_model, enabled: true });
    assert.equal(writes[2].body.message, writes[0].body.message);
    assert.equal(writes[2].body.thread_id, threadId);
    assert.notEqual(writes[2].body.command_key, writes[0].body.command_key);
  });
});

test('personal quick settings reflect saved choices, and an empty sandbox order ticket has no symbol', () => {
  const state = sandboxUiState({ multi_agent: { default_chat_model: { model: 'my-local-choice' } } });
  state.data_sources = [{ provider_id: 'PINGAN_SKILL', credential_configured: { api_key: true } }];
  state.model_settings = { quick_model: 'other-preset', enabled: true };
  setLocalSandboxMarketContext({});
  const quick = renderSetup(state, { quick: true });
  assert.match(quick, /平安证券 AI Skill（已配置凭据）/);
  assert.match(quick, /my-local-choice/);
  assert.match(quick, /服务预设：other-preset/);
  assert.doesNotMatch(quick, /当前账户尚未绑定模型/);
  assert.match(renderLocalSandboxTradingPanel(state), /id="sandbox-order-symbol"[^>]*value=""/);
  assert.match(renderHomeConversationPanel(state), /data-home-personal-model[^>]*title="[^"]+"/);
});

