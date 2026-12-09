import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import test from 'node:test';
import { getState, sandboxUiState, withSandboxApi } from './sandbox_ui_test_harness.mjs';

const homeChangeListeners = [];
globalThis.window ??= { location: { href: 'http://127.0.0.1/app/?mode=paper', search: '?mode=paper', hash: '#/home' }, addEventListener: () => {} };
globalThis.document ??= {
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [],
  addEventListener: (event, handler) => { if (event === 'change') homeChangeListeners.push(handler); },
};
globalThis.crypto ??= webcrypto;

const {
  homeConversationActions, renderHomeConversationPanel, getCurrentSandboxChatModel, __resetHomeRuntimeForTest,
  renderHome, selectHomeSymbol, selectHomeInterval,
} = await import('../src/aq_next/static/js/views/home.js');

test('sandbox restores the exact saved model on cold open and falls back if it is unavailable', async () => {
  const model = 'same-name';
  const state = sandboxUiState({ multi_agent: {
    default_chat_model: { service_id: 'named', model },
  } });
  const models = [{ service_id: 'default', model }, { service_id: 'named', model, remote: true, connection_id: 'remote-connection' }];
  __resetHomeRuntimeForTest();
  try {
    await withSandboxApi(state, () => ({ models }), async writes => {
      await homeConversationActions['load-personal-models'](null);
      assert.match(renderHomeConversationPanel(getState()), /<option value="\[&quot;named&quot;,&quot;same-name&quot;\]" selected>✓ /);
      const route = getCurrentSandboxChatModel();
      assert.equal(route.serviceId, 'named');
      assert.equal(route.model, model);
      assert.equal(route.allowRemote, undefined);
      assert.deepEqual(writes.map(row => row.path), ['/api/workbench/home_personal_chat_options']);

      __resetHomeRuntimeForTest();
      models.pop();
      await homeConversationActions['load-personal-models'](null);
      assert.equal(getCurrentSandboxChatModel().serviceId, 'default');
      assert.doesNotMatch(renderHomeConversationPanel(getState()), /<option value="\[&quot;named&quot;/);
    });
  } finally {
    __resetHomeRuntimeForTest();
  }
});

test('sandbox model save coalesces changes, waits for the previous write, and preserves conversation on failure', async () => {
  const configPath = '/api/workbench/local_sandbox_team_config';
  const models = ['first', 'second', 'third'].map(model => ({ service_id: 'default', model }));
  const state = sandboxUiState();
  const change = (model) => {
    for (const handler of homeChangeListeners) handler({
      target: { value: model ? JSON.stringify(['default', model]) : '', matches: selector => selector === '[data-home-personal-model]', closest: () => null },
    });
  };
  const settle = () => new Promise(resolve => setImmediate(resolve));
  const debounce = () => new Promise(resolve => setTimeout(resolve, 230));
  let release;
  const firstWrite = new Promise(resolve => { release = resolve; });
  __resetHomeRuntimeForTest();
  try {
    await withSandboxApi(state, async (path, body) => {
      if (path !== configPath) return { models };
      if (body.default_chat_model?.model === 'second') await firstWrite;
      if (body.default_chat_model?.model === 'third') return { status: 'ERROR' };
      state.local_sandbox.multi_agent.default_chat_model = body.default_chat_model;
      return { status: 'SAVED', model_notice: '请在微信联动中显式保存云端授权。' };
    }, async writes => {
      const configs = () => writes.filter(row => row.path === configPath).map(row => row.body.default_chat_model?.model ?? null);
      await homeConversationActions['load-personal-models'](null);
      change('first');
      await settle();
      change('second');
      await settle();
      change('second');
      await debounce();
      assert.deepEqual(configs(), ['second']);
      change('third');
      await debounce();
      assert.deepEqual(configs(), ['second']);
      assert.equal(getCurrentSandboxChatModel().model, 'third');
      release();
      await settle();
      assert.deepEqual(configs(), ['second', 'third']);
      assert.match(renderHomeConversationPanel(getState()), /模型选择未保存，当前对话可继续/);
      assert.equal(getCurrentSandboxChatModel().model, 'third');
      change('');
      await debounce();
      assert.deepEqual(configs(), ['second', 'third', null]);
      assert.match(renderHomeConversationPanel(getState()), /请在微信联动中显式保存云端授权/);
      assert.equal(state.local_sandbox.multi_agent.default_chat_model, null);
    });
  } finally {
    release();
    __resetHomeRuntimeForTest();
  }
});

test('research selectors persist separately, restore exact routes and reject missing or revoked grants', async () => {
  const cfg = '/api/workbench/local_sandbox_team_config';
  const grantsPath = '/api/local-sandbox/cloud-grant';
  const chat = { service_id: 'default', model: 'chat' };
  const primary = { service_id: 'research-a', model: 'same-research' };
  const backup = { service_id: 'research-b', model: 'same-research' };
  const denied = { service_id: 'ungranted', model: 'not-authorized' };
  const rows = [chat, primary, backup, denied].map(route => ({
    ...route, remote: route !== chat, connection_id: 'connection-' + route.service_id,
  }));
  let grants = rows.slice(1, 3).map(row => ({ ...row, weixin: true }));
  const state = sandboxUiState({ multi_agent: { default_chat_model: chat } });
  const change = (field, model) => {
    for (const handler of homeChangeListeners) handler({ target: {
      name: field, value: model ? JSON.stringify([model.service_id, model.model]) : '',
      matches: selector => selector === (field === 'chat' ? '[data-home-personal-model]' : '[data-home-research-model]'),
      closest: () => null,
    } });
  };
  const settle = () => new Promise(resolve => setImmediate(resolve));
  const researchMarkup = () => renderHomeConversationPanel(getState()).split('data-home-research-model-settings')[1].split('</details>')[0];
  __resetHomeRuntimeForTest();
  try {
    await withSandboxApi(state, (path, body) => {
      if (path === grantsPath) return { grants };
      if (path === cfg) {
        Object.assign(state.local_sandbox.multi_agent, body);
        return { status: 'SAVED', multi_agent: state.local_sandbox.multi_agent };
      }
      return { models: rows };
    }, async writes => {
      await homeConversationActions['load-personal-models'](null);
      await homeConversationActions['reload-research-models'](null);
      assert.match(researchMarkup(), /研究首选模型/);
      assert.match(researchMarkup(), /研究备选模型（可选）/);
      assert.doesNotMatch(researchMarkup(), /not-authorized/);
      const configs = () => writes.filter(row => row.path === cfg).map(row => row.body);
      change('research_backup_model', denied);
      assert.deepEqual(configs(), []);
      change('default_research_model', primary);
      await settle();
      assert.deepEqual(state.local_sandbox.multi_agent.default_chat_model, chat);
      change('research_backup_model', backup);
      await settle();
      assert.deepEqual(configs(), [{ default_research_model: primary }, { research_backup_model: backup }]);
      assert.deepEqual(state.local_sandbox.multi_agent.default_chat_model, chat);
      change('chat', backup);
      await new Promise(resolve => setTimeout(resolve, 230));
      assert.deepEqual(configs(), [{ default_research_model: primary }, { research_backup_model: backup }, { default_chat_model: backup }]);
      assert.deepEqual(state.local_sandbox.multi_agent.default_research_model, primary);

      __resetHomeRuntimeForTest();
      await homeConversationActions['load-personal-models'](null);
      await homeConversationActions['reload-research-models'](null);
      const html = researchMarkup();
      assert.match(html, /name="default_research_model"[^>]*>[\s\S]*?<option value="\[&quot;research-a&quot;,&quot;same-research&quot;\]" selected>/);
      assert.match(html, /name="research_backup_model"[^>]*>[\s\S]*?<option value="\[&quot;research-b&quot;,&quot;same-research&quot;\]" selected>/);
      assert.equal(getCurrentSandboxChatModel().serviceId, backup.service_id);

      grants = [grants[1]];
      change('research_backup_model', primary);
      await settle();
      assert.equal(configs().length, 3);
      assert.match(researchMarkup(), /研究授权已变更，未保存/);
      assert.deepEqual(state.local_sandbox.multi_agent.research_backup_model, backup);
      change('research_backup_model', null);
      await settle();
      assert.deepEqual(configs().at(-1), { research_backup_model: null });
      assert.deepEqual(state.local_sandbox.multi_agent.default_chat_model, backup);
    });
  } finally {
    __resetHomeRuntimeForTest();
  }
});

test('sandbox Home unlocks 1m minute chart and renders Ping An priority daily + minute realtime strip', async () => {
  const state = sandboxUiState({
    multi_agent: { watchlist_items: [{ symbol: '600519.SH', name: '贵州茅台', auto_trade_enabled: false }] },
  });
  state.broker_enabled = false;
  state.live_enabled = false;
  state.validation = null;
  state.application = { mode: 'PAPER', status: 'NOT_READY', broker_capability: false, live_capability: false };
  state.data_sources = [
    {
      provider_id: 'AKSHARE',
      adapter_provider_id: 'akshare-tencent-sina@1.18.95',
      provider_contract_id: 'akshare-tencent-sina@1.18.95',
      adapter_status: 'RESEARCH_ADAPTER_READY',
      display: true,
      connection_mode: 'sdk',
      auth_mode: 'none',
    },
    {
      provider_id: 'PINGAN_SKILL',
      adapter_provider_id: 'PINGAN_SKILL',
      provider_contract_id: 'PINGAN-SKILL-RESEARCH/1',
      adapter_status: 'RESEARCH_ADAPTER_READY',
      display: true,
      connection_mode: 'http',
      auth_mode: 'api_key_header',
      credential_configured: { api_key: true },
      verified: true,
    },
  ];
  const requests = [];
  const marketFetch = async (url, options) => {
    const parsed = new URL(String(url), 'http://127.0.0.1');
    if (parsed.pathname !== '/api/market-data') return innerFetch(url, options);
    requests.push(parsed.pathname + parsed.search);
    const interval = parsed.searchParams.get('interval');
    if (interval === '1m') {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          symbol: '600519.SH',
          instrument_id: 'CN.SH.600519',
          interval: '1m',
          bars: [
            {
              time: '2026-12-07T14:59:00+08:00', open: '1531.00', high: '1532.00', low: '1530.50', close: '1531.50', volume: 500,
              provider_id: 'akshare-tencent-sina@1.18.95', provider_contract_id: 'akshare-stock-zh-a-minute-sina@1.18.95', upstream: 'SINA',
            },
            {
              time: '2026-12-07T15:00:00+08:00', open: '1531.50', high: '1533.00', low: '1531.00', close: '1532.88', volume: 600,
              provider_id: 'akshare-tencent-sina@1.18.95', provider_contract_id: 'akshare-stock-zh-a-minute-sina@1.18.95', upstream: 'SINA',
            },
          ],
          quote: { last: '1532.88', as_of: '2026-12-07T15:00:00+08:00' },
          data: {
            origin: 'OBSERVED_FREE', provider: 'akshare-tencent-sina@1.18.95',
            provider_id: 'akshare-tencent-sina@1.18.95', source_key: 'AKSHARE',
            provider_contract_id: 'akshare-stock-zh-a-minute-sina@1.18.95', upstream: 'SINA',
            display: true, display_only: true, execution_evidence: false, paper_data_eligible: false,
          },
          pingan_realtime: {
            provider_id: 'PINGAN_SKILL', price: '1532.88', change_pct: 0.85,
            main_net_inflow: 128000000, turnover_pct: 0.42, pe_ttm: 20.1, pb: 7.3,
            as_of: '2026-12-07T15:00:00+08:00', minute_kline_supported: false,
          },
        }),
      };
    }
    return {
      ok: true,
      status: 200,
      json: async () => ({
        symbol: '600519.SH',
        instrument_id: 'CN.SH.600519',
        interval: '1d',
        bars: [
          {
            time: '2026-12-04', open: '1510.00', high: '1525.00', low: '1505.00', close: '1520.00', volume: 10000,
            provider_id: 'PINGAN_SKILL', provider_contract_id: 'PINGAN-SKILL-RESEARCH/1', upstream: 'PINGAN_OFFICIAL_AI_SKILL',
          },
          {
            time: '2026-12-07', open: '1522.00', high: '1538.00', low: '1519.00', close: '1532.88', volume: 12000,
            provider_id: 'PINGAN_SKILL', provider_contract_id: 'PINGAN-SKILL-RESEARCH/1', upstream: 'PINGAN_OFFICIAL_AI_SKILL',
          },
        ],
        quote: { last: '1532.88', as_of: '2026-12-07' },
        data: {
          origin: 'OBSERVED_PINGAN_SKILL', provider: 'PINGAN_SKILL', provider_id: 'PINGAN_SKILL',
          source_key: 'PINGAN_SKILL', provider_contract_id: 'PINGAN-SKILL-RESEARCH/1',
          upstream: 'PINGAN_OFFICIAL_AI_SKILL', display: true, display_only: true,
          execution_evidence: false, paper_data_eligible: false,
        },
        pingan_realtime: {
          provider_id: 'PINGAN_SKILL', price: '1532.88', change_pct: 0.85,
          main_net_inflow: 128000000, turnover_pct: 0.42, pe_ttm: 20.1, pb: 7.3,
          as_of: '2026-12-07T15:00:00+08:00', minute_kline_supported: false,
        },
      }),
    };
  };
  let innerFetch;
  __resetHomeRuntimeForTest();
  try {
    await withSandboxApi(state, () => ({ models: [] }), async () => {
      innerFetch = globalThis.fetch;
      globalThis.fetch = marketFetch;
      const liveState = getState();
      selectHomeSymbol('600519.SH');
      selectHomeInterval('1d');
      await renderHome(liveState);
      await new Promise(resolve => setTimeout(resolve, 15));
      const dailyHtml = await renderHome(liveState);
      assert.match(dailyHtml, /data-pingan-realtime-strip/);
      assert.match(dailyHtml, /平安证券 AI Skill/);
      assert.match(dailyHtml, /\+1\.28亿/);
      assert.doesNotMatch(dailyHtml, /data-market-interval="1m"[^>]*disabled/);

      selectHomeInterval('1m');
      await renderHome(liveState);
      await new Promise(resolve => setTimeout(resolve, 15));
      const minuteHtml = await renderHome(liveState);
      assert.ok(requests.some(url => url.includes('/api/market-data?') && url.includes('interval=1m')));
      assert.match(minuteHtml, /data-pingan-realtime-strip/);
      assert.match(minuteHtml, /分钟 K 线：公开分钟源（新浪）/);
      assert.match(minuteHtml, /AKShare 新浪分钟 \+ 平安实时/);
    });
  } finally {
    __resetHomeRuntimeForTest();
  }
});


test('SSE terminal business error precedes identity checks and remains in its originating conversation', async () => {
  const { streamHomeSandboxChat } = await import('../src/aq_next/static/js/views/home.js');
  const { executeSandboxUnifiedChat, renderSandboxMultiAgentStream, resetLocalSandboxUiState } =
    await import('../src/aq_next/static/js/views/local-sandbox.js');
  const state = sandboxUiState();
  const originalFetch = globalThis.fetch;
  const calls = [];
  let mode = 'business';
  globalThis.fetch = async (path, options) => {
    if (path === '/api/workbench') return Response.json(state);
    assert.equal(path, '/api/local-sandbox/chat/stream');
    const payload = JSON.parse(options.body);
    calls.push(payload);
    const result = mode === 'business' ? { error_code: 'SANDBOX_NOT_ENABLED' }
      : { thread_id: mode === 'thread' ? 'another-thread' : payload.thread_id,
          command_key: mode === 'command' ? 'another-command' : payload.command_key,
          kind: 'STATUS', summary: '隔离成功回显' };
    return new Response('event: final\ndata: ' + JSON.stringify({ type: 'final', result }) + '\n\n', {
      headers: { 'Content-Type': 'text/event-stream' },
    });
  };
  const send = () => executeSandboxUnifiedChat({ threadId: 'origin', message: '查询持仓', transport: streamHomeSandboxChat });
  const view = (threadId) => renderSandboxMultiAgentStream(state, { threadId, threadMessages: [] });
  try {
    assert.equal(await send(), null);
    assert.match(view('origin'), /SANDBOX_NOT_ENABLED/);
    assert.doesNotMatch(view('origin'), /SANDBOX_THREAD_RESPONSE_INVALID/);
    assert.doesNotMatch(view('another-thread'), /SANDBOX_NOT_ENABLED/);
    assert.doesNotMatch(view(undefined), /SANDBOX_NOT_ENABLED/);
    for (const mismatch of ['thread', 'command']) {
      mode = mismatch;
      assert.equal(await send(), null);
      assert.match(view('origin'), /SANDBOX_THREAD_RESPONSE_INVALID/);
      assert.doesNotMatch(view('origin'), /隔离成功回显/);
    }
    mode = 'success';
    const response = await send();
    assert.equal(response.summary, '隔离成功回显');
    assert.equal(calls.length, 4); // One transport call per explicit send.
  } finally {
    globalThis.fetch = originalFetch;
    resetLocalSandboxUiState();
  }
});
