// The home composer and research receipts are exercised with local DTOs only: fetch is
// replaced entirely, no profile, account, provider, or real funds are used.
import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';

const windowListeners = new Map();
globalThis.window = {
  location: { search: '?mode=paper', hash: '#/home-pro' },
  __AQN_PAPER_HOME: 'chart-team',
  __AQN_TOKEN: '',
  addEventListener(type, listener) {
    const items = windowListeners.get(type) || [];
    items.push(listener);
    windowListeners.set(type, items);
  },
  removeEventListener() {},
};
globalThis.crypto ??= { randomUUID: () => 'home-research-fixture' };
globalThis.sessionStorage = { values: new Map(), getItem(k) { return this.values.get(k) ?? null; }, setItem(k, v) { this.values.set(k, String(v)); }, removeItem(k) { this.values.delete(k); } };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
const listeners = new Map();
globalThis.document = {
  visibilityState: 'visible',
  activeElement: null,
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener(type, listener) {
    const previous = listeners.get(type);
    listeners.set(type, previous ? event => Promise.all([previous(event), listener(event)]) : listener);
  },
  removeEventListener() {},
};

function response(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, async json() { return body; } };
}

const calls = [];
let fixture;
let researchNowResponder = () => response({ error: 'UNEXPECTED_RESEARCH_REQUEST' }, 500);
let marketResponder = () => response({ error: 'PAPER_HOME_MARKET_WAIT' }, 409);
globalThis.fetch = async (url, init = {}) => {
  const target = String(url);
  calls.push({ url: target, init });
  if (target === '/api/workbench') return response(fixture);
  if (target === '/api/workbench/research_now') return researchNowResponder(target, init);
  if (target === '/api/workbench/research') return response({ error: 'UNEXPECTED_SNAPSHOT_RESEARCH' }, 500);
  if (target === '/api/display-preferences') return response({ chart_watchlist: [], candidate_symbols: [] });
  if (target.startsWith('/api/market-data')) return marketResponder(target, init);
  if (target.startsWith('/api/runtime-activity')) {
    return response({
      schema: 'AQN-RUNTIME-ACTIVITY/1', observed_at: '2026-12-01T23:00:00Z', updated_at: '2026-12-01T23:00:00Z',
      worker_enabled: true, worker_running: true, closed: false, queued_count: 0,
      current: { operation: 'LIMITED_ANALYSIS', task_key: 'limited-analysis', phase: 'RUNNING', started_at: '2026-12-01T22:58:00Z', elapsed_seconds: 96 },
      last_completed: null, last_error: null, execution_authority: false, application_open: true,
    });
  }
  return response({ error: 'UNEXPECTED_REQUEST' }, 500);
};

const {
  renderHome, renderHomeConversationPanel, renderHomeConversationMessage, homeConversationActions,
  selectHomeMarketProvider, __resetHomeRuntimeForTest,
  isFirstModelSetupRequired, renderFirstModelSetupCard, firstModelSetupActions,
  homePersonalConnectionTag, renderHomeAccountResearchCard, homeAccountResearchActions,
} = await import('../src/aq_next/static/js/views/home.js');
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');
const { getActivity, refreshActivity } = await import('../src/aq_next/static/js/terminal/activity-store.js');

const accountId = 'home-research-account';
const digest = 'c'.repeat(64);
const ledger = {
  account_id: accountId, version: 3, initial_cash: '100000.00', available_cash: '100000.00',
  cash: '100000.00', realized_pnl: '0.00', new_enabled: false, paused: true, lots: [], orders: {},
};
const builtin = {
  provider_id: 'AKSHARE', adapter_provider_id: 'akshare-tencent-sina@1.18.95',
  provider_contract_id: 'akshare-tencent-sina@1.18.95', source_revision: 'dsr_fixture',
  display: true, adapter_status: 'RESEARCH_ADAPTER_READY', connection_mode: 'sdk', auth_mode: 'none',
};
const base = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  readiness: { model: true, data: true, clock: true, fill: true, policy: true },
  validation: null,
  scheduler: { plan_state: 'ACTIVE', process_state: 'RUNNING' },
  application: {
    status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false,
    scheduler_worker: { enabled: true, running: true },
    research_team: { enabled: true, limited_analysis: null, limited_analysis_request: null },
  },
  runtime: { ledger_capability: true, ledger },
  account_setup: {
    status: 'INITIALIZED', can_initialize: false,
    account: { account_id: accountId, initial_cash: '100000.00', cash: '100000.00', new_enabled: false },
  },
  account_configuration: { status: 'CONFIGURED', configuration: { account_id: accountId, digest, symbols: ['002023.SZ'] } },
  account_assembly: { status: 'ASSEMBLED', assembly: { account_id: accountId, configuration_digest: digest } },
  model_settings: { enabled: true, provider_type: 'offline-demo' },
  data_sources: [builtin],
  strategy_workspace: { messages: [] },
  portfolio: null,
};

// The first-start gate only renders on the account-setup stage, where the DTO
// guard requires runtime/scheduler/validation to be null.
const gated = {
  ...base,
  stage: 'ACCOUNT_SETUP_NOT_READY',
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  scheduler: null,
  runtime: null,
  portfolio: null,
  application: {
    status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false,
    reasons: ['MODEL_CAPABILITY_NOT_READY', 'REAL_DATA_NOT_READY', 'TRUSTED_CLOCK_NOT_READY', 'PAPER_POLICY_NOT_READY'],
    research_team: { enabled: true, limited_analysis: null, limited_analysis_request: null },
  },
  model_settings: { enabled: false, provider_type: 'offline-demo' },
};

async function setState(fields = {}) {
  __resetHomeRuntimeForTest();
  calls.length = 0;
  window.__AQN_DISPLAY_PREFERENCES = { chart_watchlist: [] };
  marketResponder = () => response({ error: 'PAPER_HOME_MARKET_WAIT' }, 409);
  researchNowResponder = () => response({ error: 'UNEXPECTED_RESEARCH_REQUEST' }, 500);
  fixture = structuredClone({ ...base, ...fields });
  const state = await refresh();
  assert.deepEqual(state, fixture, 'fixture must satisfy the Workbench DTO guard');
  return state;
}

function limitedAnalysis(overrides = {}) {
  return {
    schema_id: 'AQN-LIMITED-ANALYSIS/1', mode: 'ANALYSIS_ONLY', status: 'LIMITED_ANALYSIS',
    run_id: 'limited-run-20261201', state: 'PARTIAL', analysis_context_status: 'SNAPSHOT_BOUND',
    trade_eligible: false, hold_eligible: false, orders_created: 0, intents: [],
    roles: [
      {
        role_id: 'market_analyst', status: 'LIMITED_ANALYSIS',
        analysis: { summary: '日线放量上行，短期动能仍在。', observations: ['收盘创近 20 日新高'], concerns: [], evidence_refs: ['bar:2026-11-28'], limitations: [] },
      },
      {
        role_id: 'synthesizer', status: 'LIMITED_ANALYSIS',
        analysis: { summary: '结论：趋势未破，但只做分析、不加仓；等回踩确认。', observations: [], concerns: ['缺少盘中量能'], evidence_refs: [], limitations: [] },
      },
    ],
    unexecuted_roles: ['fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer'],
    limitations: ['本次只做有限分析。'],
    ...overrides,
  };
}

function domHost(value = '') {
  const host = {
    contains: () => true,
    html: '',
    get outerHTML() { return this.html; },
    set outerHTML(next) { this.html = next; },
  };
  const input = {
    id: 'home-chat-message', value,
    getAttribute: () => null, focus() {}, setSelectionRange() {},
  };
  const root = {
    isConnected: true,
    contains: () => true,
    querySelectorAll: () => [],
    querySelector: selector => selector === '[data-home-conversation]' ? host
      : selector === '[data-home-chat-input="message"]' ? input
        : null,
  };
  return { root, host, input };
}

async function selectRecipient(root, value) {
  renderHomeConversationPanel(getState());
  const target = {
    value,
    matches: selector => selector === '[data-home-recipient]',
    closest: selector => selector === '[data-home-conversation]' ? { parentElement: root } : null,
  };
  await listeners.get('change')({ target });
}
async function sendRound(root) {
  await selectRecipient(root, 'research-round');
  const html = root.querySelector('[data-home-conversation]').html;
  assert.match(html, /<option value="research-round" selected>整轮研究/);
  return homeConversationActions['send-message'](root);
}

async function settle() { for (let i = 0; i < 8; i += 1) await new Promise(setImmediate); }

test('the home composer shares one input and submit control between chat and the research round', async () => {
  const state = await setState();
  const ordinary = renderHomeConversationPanel(state);
  assert.match(ordinary, /data-home-act="send-message"[^>]*>发送消息/);
  assert.match(ordinary, /<option value="research-round">整轮研究/);
  assert.match(ordinary, /placeholder="例如：解释最近一次研究"/);
  const { root, host } = domHost();
  await selectRecipient(root, 'research-round');
  assert.match(host.html, /data-home-act="send-message"[^>]*>运行整轮研究/);
  assert.match(host.html, /整轮研究使用账户范围或可用快照/);
  assert.match(host.html, /具体问题请选「团队问答」或「总控」/);
  for (const markup of [ordinary, host.html]) {
    assert.equal([...markup.matchAll(/data-home-chat-input="message"/g)].length, 1);
    assert.equal([...markup.matchAll(/data-home-act="send-message"/g)].length, 1);
    assert.doesNotMatch(markup, /data-home-act="ask-research"/);
  }
  await selectRecipient(root, 'control');
});

test('an empty question is refused in plain language and the code stays in technical details', async () => {
  const state = await setState();
  const { root, host } = domHost('   ');
  await sendRound(root);
  await settle();
  assert.equal(getState(), state);
  assert.equal(calls.some(call => call.url === '/api/workbench/research_now'), false);
  assert.match(host.html, /data-home-research-run[^>]*data-state="error"/);
  assert.match(host.html, /请先写一句研究备注/);
  assert.match(host.html, /HOME_RESEARCH_QUESTION_REQUIRED/);
  assert.doesNotMatch(host.html, /<p class="home-research-conclusion"[^>]*>HOME_RESEARCH_QUESTION_REQUIRED/);
});

test('a research note starts the account round and the receipt renders the five role records', async () => {
  await setState();
  researchNowResponder = () => response({ status: 'LIMITED_ANALYSIS', limited_analysis: limitedAnalysis() });
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  await sendRound(root);
  await settle();
  const request = calls.find(call => call.url === '/api/workbench/research_now');
  assert.ok(request, 'research_now is the reachable research pipeline');
  const payload = JSON.parse(request.init.body);
  assert.ok(payload.command_key, 'the request carries a command key');
  assert.deepEqual(Object.keys(payload), ['command_key'], 'the note is local, not a model prompt');
  assert.match(host.html, /<strong>账户研究范围<\/strong>/);
  assert.match(host.html, /本页备注：明天 002023\.SZ 还能不能加仓/);
  assert.match(host.html, /data-home-research-run[^>]*data-state="done"/);
  assert.match(host.html, /趋势未破，但只做分析、不加仓/);
  assert.match(host.html, /data-home-research-role="market_analyst"[^>]*data-tone="ok"/);
  assert.match(host.html, /data-home-research-role="synthesizer"[^>]*data-tone="ok"/);
  assert.match(host.html, /未执行角色：基本面分析、新闻公告分析、反证审查/);
  assert.match(host.html, /trade_eligible=false/);
  assert.match(host.html, /limited-run-20261201/);
  assert.match(host.html, /逐角色记录与来源/);
  assert.doesNotMatch(host.html, /data-home-research-run[^>]*data-state="running"/);
});

test('a decision record renders direction, evidence, gaps and the unfinished roles', async () => {
  await setState();
  researchNowResponder = () => response({
    status: 'LIMITED_ANALYSIS',
    limited_analysis: limitedAnalysis({
      // 真实回执里 role_views 只包含真正跑过的角色；没跑的不在里面。
      roles: [
        { role_id: 'market_analyst', status: 'LIMITED_ANALYSIS', analysis: { summary: '日线放量上行。', observations: [], concerns: [], evidence_refs: [], limitations: [] } },
      ],
      decisions: [{
        schema_id: 'AQN-RESEARCH-DECISION/1', run_id: 'limited-run-20261201',
        instrument: 'CN.SZ.002023', direction: 'HOLD', confidence: 55,
        rationale: '量价配合偏正面，但公告面缺证据，本轮只给持有观察。',
        key_evidence: [{ ref: 'bar:2026-11-28', claim: '收盘创近 20 日新高', as_of: '2026-11-28' }],
        invalidation: ['次日放量滞涨'],
        missing_inputs: [
          '缺最新一期财报原文',
          'role news_announcement_analyst did not execute (TIMEOUT)',
          'daily_bars for CN.SZ.002023: UNAVAILABLE (no authorized source)',
        ],
        roles: [
          { role_id: 'market_analyst', status: 'OK', conclusion: '放量上行', evidence_refs: [] },
          { role_id: 'news_announcement_analyst', status: 'TIMEOUT', conclusion: 'not executed: TIMEOUT', evidence_refs: [] },
          { role_id: 'synthesizer', status: 'SKIPPED', conclusion: 'not executed', evidence_refs: [] },
        ],
        trade_eligible: false, orders_created: 0,
      }],
      decision_schema_id: 'AQN-RESEARCH-DECISION/1',
    }),
  });
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  await sendRound(root);
  await settle();
  assert.match(host.html, /data-home-research-decision/);
  assert.match(host.html, /持有观望/, 'direction is translated, never the raw enum');
  assert.doesNotMatch(host.html, />HOLD</);
  assert.match(host.html, /002023\.SZ/, 'the internal instrument id is shown as a market code');
  assert.doesNotMatch(host.html, /CN\.SZ\.002023/);
  assert.match(host.html, /收盘创近 20 日新高/);
  assert.match(host.html, /引用：bar:2026-11-28/, 'the evidence ref stays expandable');
  assert.match(host.html, /缺最新一期财报原文/);
  assert.match(host.html, /「新闻公告分析」没有跑完（超时未返回）/);
  assert.match(host.html, /日线行情缺失（002023\.SZ · 不可用）/);
  assert.match(host.html, /次日放量滞涨/);
  assert.match(host.html, /data-home-research-partial/);
  // 失败/超时与未执行必须分开计数，不能一律说成「未执行」。
  assert.match(host.html, /本轮 1 个角色失败：新闻公告分析（到时间还没返回）/);
  assert.match(host.html, /3 个未执行：基本面分析、反证审查、组合汇总/);
  assert.doesNotMatch(host.html, /没跑完的角色：/);
  assert.match(host.html, /data-home-research-role="news_announcement_analyst"[^>]*data-tone="timeout"/);
  assert.match(host.html, /data-home-research-role="synthesizer"[^>]*data-tone="idle"/);
});

test('a real partial round separates failed roles from unexecuted ones', async () => {
  await setState();
  // 形态取自真实回执（主线 1184a76，profile aq-e2e2）：两个角色跑了但失败，三个没跑。
  researchNowResponder = () => response({
    status: 'LIMITED_ANALYSIS',
    limited_analysis: limitedAnalysis({
      roles: undefined,
      role_views: [
        { role_id: 'market_analyst', status: 'FAILED', error_code: 'LIMITED_ANALYSIS_OUTPUT_INVALID', analysis: null },
        { role_id: 'synthesizer', status: 'FAILED', error_code: 'LIMITED_ANALYSIS_DECISION_EVIDENCE_REF_UNKNOWN', analysis: null },
      ],
      unexecuted_roles: ['fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer'],
      decisions: [{
        schema_id: 'AQN-RESEARCH-DECISION/1', run_id: 'limited-run-20261201',
        instrument: 'CN.SZ.002023', direction: 'ABSTAIN', confidence: 0,
        rationale: 'the synthesizer did not return a usable decision; no conclusion was inferred',
        key_evidence: [],
        invalidation: ['no decision was taken; rerun when the missing roles and inputs exist'],
        missing_inputs: [
          'synthesis did not execute in this run',
          'FINANCIAL for CN.SZ.002023: NOT_QUALIFIED (FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED)',
          'role market_analyst did not execute (SKIPPED)',
        ],
        roles: [
          { role_id: 'market_analyst', status: 'SKIPPED', conclusion: 'not executed: LIMITED_ANALYSIS_OUTPUT_INVALID', evidence_refs: [] },
        ],
        trade_eligible: false, orders_created: 0,
      }],
    }),
  });
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  await sendRound(root);
  await settle();
  assert.match(host.html, /本轮 2 个角色失败：行情分析（模型没按格式回答（输出不符合要求））、组合汇总（结论引用了不存在的证据编号，本轮判废）/);
  assert.match(host.html, /3 个未执行：基本面分析、新闻公告分析、反证审查/);
  assert.match(host.html, /data-home-research-role="market_analyst"[^>]*data-tone="bad"/);
  assert.match(host.html, /data-home-research-role="synthesizer"[^>]*data-tone="bad"/);
  assert.match(host.html, /data-home-research-role="fundamental_analyst"[^>]*data-tone="idle"/);
  assert.match(host.html, /未执行角色：基本面分析、新闻公告分析、反证审查/);
  // 正文不得出现成句英文；原文只留在技术详情里。
  const body = host.html.replace(/<details[\s\S]*?<\/details>/g, '');
  assert.doesNotMatch(body, /the synthesizer did not return a usable decision/);
  assert.match(host.html, /data-home-research-raw/);
  assert.match(host.html, /结论原文：the synthesizer did not return a usable decision/);
  assert.doesNotMatch(host.html, /CN\.SZ\.002023/);
});

test('an abstain decision reads as "no conclusion" rather than a failure', async () => {
  await setState({ account_configuration: { status: 'CONFIGURED', configuration: { account_id: accountId, digest, symbols: ['600519.SH'] } } });
  researchNowResponder = () => response({
    status: 'LIMITED_ANALYSIS',
    limited_analysis: limitedAnalysis({
      decisions: [{
        schema_id: 'AQN-RESEARCH-DECISION/1', run_id: 'limited-run-20261201',
        instrument: 'CN.SH.600519', direction: 'ABSTAIN', confidence: 0,
        rationale: '证据不足，本轮不下结论。', key_evidence: [], invalidation: [],
        missing_inputs: ['role counter_reviewer did not execute (SKIPPED)'],
        roles: [{ role_id: 'counter_reviewer', status: 'SKIPPED', conclusion: 'not executed', evidence_refs: [] }],
        trade_eligible: false, orders_created: 0,
      }],
    }),
  });
  const { root, host } = domHost('600519 现在能不能买');
  await sendRound(root);
  await settle();
  assert.match(host.html, /本轮不下结论（证据不足）/);
  assert.match(host.html, /600519\.SH/);
  assert.doesNotMatch(host.html, /data-state="error"/);
});

test('a round-cooling rejection is phrased with the next time and keeps the raw code folded', async () => {  await setState();
  const nextRunAt = new Date(Date.now() + 45 * 60 * 1000).toISOString();
  researchNowResponder = () => response(
    { error: 'ROUND_COOLDOWN_ACTIVE', code: 'ROUND_COOLDOWN_ACTIVE', next_run_at: nextRunAt },
    409,
  );
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  await sendRound(root);
  await settle();
  const visible = host.html.replace(/<details[\s\S]*?<\/details>/g, '');
  assert.match(visible, /刚跑过一轮，\d{2}:\d{2} 后可再问/);
  assert.doesNotMatch(visible, /ROUND_COOLDOWN_ACTIVE/);
  assert.match(host.html, /ROUND_COOLDOWN_ACTIVE/);
});

test('a NOT_READY research round shows a human sentence and folds the raw code away', async () => {
  await setState();
  researchNowResponder = () => response({ error: 'MODEL_CAPABILITY_NOT_READY', error_code: 'MODEL_CAPABILITY_NOT_READY' }, 409);
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  await sendRound(root);
  await settle();
  const visible = host.html.replace(/<details[\s\S]*?<\/details>/g, '');
  assert.match(visible, /模型还没就绪/);
  assert.doesNotMatch(visible, /MODEL_CAPABILITY_NOT_READY/);
  assert.match(host.html, /技术详情/);
  assert.match(host.html, /MODEL_CAPABILITY_NOT_READY/);
  assert.match(host.html, /\/api\/workbench\/research_now/);
});

test('an outstanding research round cannot update a newly active account', async () => {
  const state = await setState();
  const first = domHost('请检查本轮研究覆盖');
  let resolveRound;
  researchNowResponder = () => new Promise(resolve => { resolveRound = resolve; });
  const pending = sendRound(first.root);
  await settle();
  assert.match(first.host.html, /data-state="running"/);

  const next = structuredClone(state);
  for (const record of [next.account_setup.account, next.account_configuration.configuration,
    next.account_assembly.assembly, next.runtime.ledger]) {
    record.account_id = 'second-fixture-account';
  }
  fixture = next;
  await refresh();
  assert.doesNotMatch(renderHomeConversationPanel(getState()), /data-state="running"/);

  const other = domHost('请检查当前研究状态');
  researchNowResponder = () => response({status:'LIMITED_ANALYSIS',
    limited_analysis:limitedAnalysis({run_id:'second-fixture-run'})});
  await sendRound(other.root);
  assert.match(other.host.html, /second-fixture-run/);

  resolveRound(response({status:'LIMITED_ANALYSIS', limited_analysis:limitedAnalysis({run_id:'first-fixture-run'})}));
  await pending;
  const current = renderHomeConversationPanel(getState());
  assert.match(current, /second-fixture-run/);
  assert.doesNotMatch(current, /first-fixture-run|请检查本轮研究覆盖/);
});

test('personal chat recovers the original command after disconnect without sending again', async () => {
  await setState();
  const ordinary = '请用一句话说明研究覆盖';
  const host = domHost(ordinary);
  const originalFetch = globalThis.fetch;
  const threadId = 'HOME-THREAD-' + 'a'.repeat(32);
  const thread = {thread_id:threadId, account_id:accountId, title:'隔离会话', instrument_id:null};
  const sent = [];
  const reads = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/home_personal_chat_options')) {
      return response({models:[{model:'fixture-model',service_id:'default',reasoning_levels:[],remote:false}]});
    }
    if (route.endsWith('/home_thread_create')) return response({status:'CREATED',thread});
    if (route.endsWith('/home_thread_open')) return response({status:'READY',thread,items:[],next_cursor:null});
    if (route.endsWith('/home_personal_chat')) {
      sent.push(JSON.parse(init.body));
      throw new TypeError('fixture connection closed');
    }
    if (route.endsWith('/home_chat_result_read')) {
      reads.push(JSON.parse(init.body));
      return reads.length === 1 ? response({status:'UNVERIFIED'})
        : response({status:'COMPLETED', response:{reply:'隔离回复',action_proposal:null,blockers:[]}});
    }
    return originalFetch(url, init);
  };
  try {
    await selectRecipient(host.root, 'personal');
    await settle();
    await listeners.get('change')({target:{
      value:JSON.stringify(['default','fixture-model']),
      matches: selector => selector === '[data-home-personal-model]',
      closest: selector => selector === '[data-home-conversation]' ? {parentElement:host.root} : null,
    }});
    await settle();
    await homeConversationActions['send-message'](host.root);
    assert.match(host.host.html, /查询原回复/);
    host.input.value = '这条未提交的草稿不会替代原消息';
    await homeConversationActions['send-message'](host.root);
    assert.equal(sent.length, 1);
    assert.equal(reads.length, 2);
    assert.deepEqual(reads, Array(2).fill({command_key:sent[0].command_key, message:ordinary, thread_id:threadId}));
    assert.match(host.host.html, /已确认原回复/);
    assert.doesNotMatch(host.host.html, /模拟委托 · 系统回复|查询原回复/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('the selected saved model controls which reasoning and context overrides reach a personal turn', async () => {
  await setState({ model_settings: { quick_model: 'fixture-unknown' } });
  const { root, host, input } = domHost('请说明研究覆盖。');
  const originalFetch = globalThis.fetch;
  const threadId = 'HOME-THREAD-' + 'a'.repeat(32);
  const thread = {thread_id:threadId, account_id:accountId, title:'隔离会话', instrument_id:null};
  const named = {model:'fixture-verified', service_id:'fixture-service', remote:false};
  const defaults = {service_id:'default', remote:false, reasoning_levels:[]};
  const sent = [];
  const probes = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/test_model_settings')) {
      probes.push(JSON.parse(init.body));
      return response({ status: 'CONNECTED_NO_MODEL_DIRECTORY', model: probes.at(-1).model });
    }
    if (route.endsWith('/home_personal_chat_options')) {
      const hydrated = JSON.parse(init.body).service_id === named.service_id;
      return response({models:[
        {...named, ...(hydrated ? {reasoning_levels:['low','high'],context_origin:'detected',context_limit:8192} : {})},
        {...defaults, model:'fixture-unknown', context_origin:'unknown', reasoning_effort_status:'UNKNOWN', theoretical_context:131072},
        {...defaults, model:'fixture-manual', context_origin:'manual', context_limit:32768},
      ]});
    }
    if (route.endsWith('/home_thread_create')) return response({status:'CREATED',thread});
    if (route.endsWith('/home_thread_open')) return response({status:'READY',thread,items:[],next_cursor:null});
    if (route.endsWith('/home_personal_chat')) {
      const body = JSON.parse(init.body);
      sent.push(body);
      return response({...body, reply:'隔离回复',execution_authority:false});
    }
    return originalFetch(url, init);
  };
  async function choose(service, model) {
    await listeners.get('change')({target:{
      value:JSON.stringify([service,model]),
      matches: selector => selector === '[data-home-personal-model]',
      closest: selector => selector === '[data-home-conversation]' ? {parentElement:root} : null,
    }});
    await settle();
  }
  try {
    await selectRecipient(root, 'control');
    await homeConversationActions['load-personal-models'](root);
    assert.match(host.html, /总控使用账户模型设置/);
    assert.doesNotMatch(host.html, /data-effort-choice|data-chat-budget/);

    await selectRecipient(root, 'personal');
    assert.match(host.html, /默认 · fixture-unknown/);
    await homeConversationActions['probe-chat-model'](root);
    assert.equal(probes[0].model, 'fixture-unknown');
    assert.equal(Object.hasOwn(probes[0], 'service_id'), false);
    assert.match(host.html, /服务未上报思考档位和上下文上限/);
    await choose(named.service_id, named.model);
    await homeConversationActions['probe-chat-model'](root);
    assert.equal(probes[1].model, named.model);
    assert.equal(probes[1].service_id, named.service_id);
    assert.match(host.html, /data-effort-choice="high"/);
    assert.doesNotMatch(host.html, /data-effort-choice="medium"|<option value="16384"/);
    assert.match(host.html, /id="home-budget-manual" type="number" min="1" max="8192"/);
    const entry = {dataset:{effortChoice:'high'}, setAttribute() {}, lastElementChild:{}};
    const panel = {querySelector: selector => selector === '.chat-effort-current' ? {firstChild:{}} : null,
      querySelectorAll: () => [entry]};
    entry.closest = selector => selector === '.conversation-settings-panel' ? panel : null;
    await listeners.get('click')({target:{closest: selector => selector === '[data-effort-choice]' ? entry : null}});
    await listeners.get('change')({target:{value:'4096',checkValidity:() => true,
      matches: selector => selector === '[data-chat-budget]'}});
    await homeConversationActions['send-message'](root);
    assert.deepEqual([sent[0].model, sent[0].reasoning_effort, sent[0].context_tokens], [named.model, 'high', 4096]);

    await choose('default','fixture-unknown');
    assert.match(host.html, /没有已确认的可调思考档位/);
    assert.match(host.html, /服务上限未知/);
    assert.doesNotMatch(host.html, /data-effort-choice/);
    assert.match(host.html, /value="262144">256K.*value="1048576">1M/);
    await listeners.get('change')({target:{value:'1048576',checkValidity:() => true,
      matches: selector => selector === '[data-chat-budget]'}});
    input.value = '说明上下文预算。';
    await homeConversationActions['send-message'](root);
    assert.equal(sent[1].model, 'fixture-unknown');
    assert.equal(sent[1].reasoning_effort, null);
    assert.equal(sent[1].context_tokens, 1048576);

    await choose('default','fixture-manual');
    assert.match(host.html, /已保存手填上限 .+，尚未确认服务上限/);
    assert.match(host.html, /id="home-budget-manual" type="number" min="1" max="32768"/);
    assert.doesNotMatch(host.html, /value="1048576"/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('research activation suppresses a repeated gesture and unlocks after a refusal', async () => {
  await setState();
  const {root, host} = domHost('请查看研究状态');
  await selectRecipient(root, 'research-round');
  const start = event => homeConversationActions['send-message'](root, null, event);
  const count = () => calls.filter(call => call.url === '/api/workbench/research_now').length;
  let refuse;
  researchNowResponder = () => new Promise(resolve => { refuse = resolve; });
  const first = start({detail:1, timeStamp:1000});
  await settle();
  await selectRecipient(root, 'control');
  await selectRecipient(root, 'research-round');
  await start({detail:1, timeStamp:1700});
  assert.equal(count(), 1);
  refuse(response({error:'RESEARCH_NOW_NOT_RUNNING'}, 409));
  await first;
  assert.match(host.html, /data-state="error"/);

  researchNowResponder = () => response({status:'LIMITED_ANALYSIS', limited_analysis:limitedAnalysis()});
  await start({detail:2, timeStamp:1810});
  await start({detail:1, timeStamp:1830});
  await start({repeat:true, timeStamp:2350});
  assert.equal(count(), 1);
  await start({detail:0, timeStamp:2400});
  assert.equal(count(), 2);
  assert.match(host.html, /data-state="done"/);
});

test('the research progress block reports real activity telemetry instead of a fake role index', async () => {
  await setState();
  await refreshActivity();
  const { activity } = getActivity();
  assert.equal(activity.current.operation, 'LIMITED_ANALYSIS');
  const { root, host } = domHost('明天 002023.SZ 还能不能加仓');
  researchNowResponder = () => new Promise(() => {});
  void sendRound(root);
  await settle();
  assert.match(host.html, /data-home-research-run[^>]*data-state="running"/);
  assert.match(host.html, /研究中/);
  assert.match(host.html, /5 个角色/);
  assert.match(host.html, /LIMITED_ANALYSIS · 进行中，已用 96 秒/);
  assert.match(host.html, /单角色 40–70 秒/);
});

test('paper home gates speak plainly while the original reason codes stay in 运行详情', async () => {
  const state = await setState(gated);
  const html = await renderHome(state);
  assert.match(html, /待确认首次启动/);
  assert.match(html, /自动模拟与团队运行的模型未就绪：请核对本账户绑定。普通对话可在发送对象里选「个人问答 · 已保存模型」/);
  assert.doesNotMatch(html, /模型尚未通过运行资格检查/);
  assert.doesNotMatch(html, /请在模型设置中核对本账户选用的服务和模型/);
  const technical = html.match(/<details[\s\S]*?<\/details>/g)?.join('') || '';
  assert.match(technical, /MODEL_CAPABILITY_NOT_READY/);
  assert.match(technical, /TRUSTED_CLOCK_NOT_READY/);
});

const quoteUrls = () => calls.filter(call => call.url.startsWith('/api/market-data?'))
  .map(call => new URL(call.url, 'http://local.test'));

function selectWatchlistFixture() {
  window.__AQN_DISPLAY_PREFERENCES = {
    chart_watchlist: ['002023.SZ'], chart_selected_symbol: '002023.SZ',
  };
}

test('without watchlist selections there is no quote request or default symbol', async () => {
  const state = await setState(gated);
  const html = await renderHome(state);
  assert.match(html, /添加自选后查看日 K/);
  assert.equal(quoteUrls().length, 0);
});

test('a selected watchlist symbol requests automatic quotes at first render and after reopening', async () => {
  const at = '2026-12-02';
  const payload = {
    symbol: '002023.SZ', instrument_id: 'CN.SZ.002023', interval: '1d',
    bars: [{ time: at, open: '9', high: '10', low: '9', close: '10', volume: 100 }],
    quote: { as_of: at, last: '10' },
    data: {
      provider: builtin.adapter_provider_id, provider_id: builtin.adapter_provider_id,
      provider_contract_id: builtin.provider_contract_id, source_key: 'AKSHARE',
      display: true, display_only: true, execution_evidence: false, paper_data_eligible: false,
    },
    source_selection: {
      purpose: 'QUOTE', state: 'DEGRADED', current_source: 'AKSHARE',
      upstream: 'TENCENT', data_at: at, reason_code: 'FREE_DATA_UPSTREAM_UNAVAILABLE',
    },
  };
  for (let opening = 0; opening < 2; opening += 1) {
    const state = await setState();
    selectWatchlistFixture();
    marketResponder = () => response(payload);
    await renderHome(state);
    assert.equal(quoteUrls().length, 1);
    assert.equal(quoteUrls()[0].searchParams.get('symbol'), '002023.SZ');
    assert.equal(quoteUrls()[0].searchParams.has('provider_id'), false);
    await settle();
    const ready = await renderHome(state);
    assert.match(ready, /备用来源 · 来源 AKSHARE · 上游 TENCENT · 数据时间 2026-12-02/);
    assert.match(ready, /FREE_DATA_UPSTREAM_UNAVAILABLE/);
    assert.equal(calls.some(call => call.init.method === 'POST'), false);
    await settle();
  }
});

test('a failed manual lock never falls back to the default quote route', async () => {
  const state = await setState();
  selectWatchlistFixture();
  assert.equal(selectHomeMarketProvider('AKSHARE'), true);
  marketResponder = () => response({ error: 'MARKET_DATA_EMPTY' }, 503);
  const html = await renderHome(state);
  assert.deepEqual(quoteUrls().map(url => url.searchParams.get('provider_id')), ['AKSHARE']);
  assert.match(html, /value="AKSHARE" selected/);
  assert.match(html, /MARKET_DATA_EMPTY/);
});

test('no eligible automatic quotes shows the returned reason without a chart or a source lock', async () => {
  const state = await setState({ data_sources: [] });
  selectWatchlistFixture();
  marketResponder = () => response({
    error: 'MARKET_SOURCE_NOT_READY',
    source_selection: { purpose: 'QUOTE', state: 'UNAVAILABLE', reason_code: 'MARKET_SOURCE_NOT_READY' },
  }, 503);
  await renderHome(state);
  await settle();
  assert.deepEqual(quoteUrls().map(url => url.searchParams.get('provider_id')), [null]);
  const html = await renderHome(state);
  assert.match(html, /MARKET_SOURCE_NOT_READY/);
  assert.doesNotMatch(html, /尚未选择已确认的行情来源/);
  assert.doesNotMatch(html, /value="AKSHARE" selected/);
  assert.doesNotMatch(html, /data-market-use-builtin/);
  await settle();
});

test('order clarification appears once with unique diagnostic codes only in folded details', async () => {
  const clarification = '请补充明确的证券代码、限价。';
  const blockers = [
    'ORDER_INSTRUMENT_ID_REQUIRED',
    { code: 'ORDER_LIMIT_PRICE_REQUIRED', message: clarification },
    'ORDER_LIMIT_PRICE_REQUIRED',
  ];
  const evidence = { home_conversation: { account_id: accountId, origin: 'PARSER', response: { blockers } } };
  const messages = [
    { sender_type: 'USER', content: '买入100股', blockers, evidence },
    { sender_type: 'AGENT', content: clarification, evidence },
  ];
  const state = await setState({ strategy_workspace: { strategy: { account_id: accountId }, messages } });
  assert.doesNotMatch(renderHomeConversationPanel(state), /买入100股/);
  const html = messages.map(message => renderHomeConversationMessage(message, messages, state)).join('');
  const userBubble = html.match(/<article class="home-conversation-message home-message-user">[\s\S]*?<\/article>/)?.[0];
  assert.match(userBubble, /买入100股/);
  assert.doesNotMatch(userBubble, /诊断详情|ORDER_|证券代码、限价/);
  assert.equal(html.split(clarification).length - 1, 1);
  const details = html.match(/<details class="field-hint home-conversation-blockers">[\s\S]*?<\/details>/)?.[0];
  for (const code of ['ORDER_INSTRUMENT_ID_REQUIRED', 'ORDER_LIMIT_PRICE_REQUIRED']) {
    assert.match(details, new RegExp('<code>' + code + '</code>'));
    assert.equal(html.split(code).length - 1, 1);
  }
});

test('the research panel and its narrow-screen rules live in the shipped stylesheet', async () => {
  const css = readFileSync(new URL('../src/aq_next/static/design-system/single-page.css', import.meta.url), 'utf8');
  assert.match(css, /\.home-research-run \{[^}]*min-inline-size: 0/);
  assert.match(css, /\.home-research-roles \{[^}]*flex-wrap: wrap/);
  assert.match(css, /\.market-source-empty-actions \{[^}]*min-inline-size: 0/);
  assert.match(css, /@media \(max-width: 640px\) \{\s*\.home-research-run \{ padding: 8px; \}/);
  assert.match(css, /\.chart-interactive \.chart-tooltip:not\(\[hidden\]\) \{ opacity: 1; \}/);
  assert.match(css, /\.chart-interactive \.chart-crosshair\[visibility="visible"\] \{ opacity: 0\.85; \}/);
  const paperHomeCss = readFileSync(new URL('../src/aq_next/static/design-system/paper-home.css', import.meta.url), 'utf8');
  assert.match(paperHomeCss, /\.paper-home \.chart-tooltip \{[\s\S]*opacity: 1;[\s\S]*z-index: 20;/);
  assert.match(paperHomeCss, /\.paper-home \.chart-crosshair\[visibility="visible"\] \{ opacity: 0\.85; \}/);
});

test('personal model reasoning_effort_status honors PROVIDER_REPORTED including empty list and never guesses UNKNOWN', async () => {
  await setState();
  const { root, host, input } = domHost('验证思考档位契约');
  const originalFetch = globalThis.fetch;
  const threadId = 'HOME-THREAD-' + 'b'.repeat(32);
  const thread = { thread_id: threadId, account_id: accountId, title: '档位测试', instrument_id: null };
  const sent = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/home_personal_chat_options')) {
      return response({
        models: [
          {
            model: 'provider-advertised', service_id: 'svc-1', remote: true, connection_id: 'conn-1',
            reasoning_effort_status: 'PROVIDER_REPORTED', supported_reasoning_efforts: ['minimal', 'high'],
            reasoning_levels: ['minimal', 'high'], context_origin: 'directory', context_limit: 65536,
          },
          {
            model: 'provider-explicit-empty', service_id: 'svc-1', remote: false,
            reasoning_effort_status: 'PROVIDER_REPORTED', supported_reasoning_efforts: [],
            reasoning_levels: [], context_origin: 'unknown',
          },
          {
            model: 'o3-unknown-do-not-guess', service_id: 'svc-1', remote: false,
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: ['high'],
            context_origin: 'unknown',
          },
        ],
      });
    }
    if (route.endsWith('/home_thread_create')) return response({ status: 'CREATED', thread });
    if (route.endsWith('/home_thread_open')) return response({ status: 'READY', thread, items: [], next_cursor: null });
    if (route.endsWith('/home_personal_chat')) {
      const body = JSON.parse(init.body);
      sent.push(body);
      return response({ ...body, reply: 'ok', execution_authority: false });
    }
    return originalFetch(url, init);
  };
  async function choose(service, model) {
    await listeners.get('change')({ target: {
      value: JSON.stringify([service, model]),
      matches: selector => selector === '[data-home-personal-model]',
      closest: selector => selector === '[data-home-conversation]' ? { parentElement: root } : null,
    } });
    await settle();
  }
  try {
    await selectRecipient(root, 'personal');
    await homeConversationActions['load-personal-models'](root);

    await choose('svc-1', 'provider-advertised');
    assert.match(host.html, /data-effort-choice="minimal"/);
    assert.match(host.html, /data-effort-choice="high"/);
    assert.doesNotMatch(host.html, /data-effort-choice="medium"/);

    await choose('svc-1', 'provider-explicit-empty');
    assert.match(host.html, /服务端明确声明当前模型不支持可调思考档位/);
    assert.doesNotMatch(host.html, /data-effort-choice=/);

    await choose('svc-1', 'o3-unknown-do-not-guess');
    assert.match(host.html, /思考档位能力（UNKNOWN）.*使用服务默认/);
    assert.match(host.html, /<select[^>]*data-home-thinking-select[^>]* disabled>/);
    assert.doesNotMatch(host.html, /data-effort-choice=/);
    input.value = '检查 UNKNOWN 不发送 reasoning_effort';
    await homeConversationActions['send-message'](root);
    assert.equal(sent.length, 1);
    assert.equal(sent[0].reasoning_effort, null);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('send-bar model picker stays visible next to send button, separates same-named local/cloud models, preserves choice across switches, and never auto-sends', async () => {
  await setState({
    model_settings: { enabled: true, provider_type: 'openai-compatible', quick_model: 'qwen-local' },
  });
  const { root, host, input } = domHost('验证发送栏直选模型');
  const originalFetch = globalThis.fetch;
  const threadId = 'HOME-THREAD-' + 'c'.repeat(32);
  const thread = { thread_id: threadId, account_id: accountId, title: '直选测试', instrument_id: null };
  const sent = [];
  const mutations = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/home_personal_chat_options')) {
      return response({
        models: [
          {
            model: 'shared-model', service_id: 'default', service_label: '127.0.0.1',
            remote: false, connection_status: 'OFFLINE',
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
          },
          {
            model: 'shared-model', service_id: 'svc-cloud', service_label: 'api.example.com',
            remote: true, connection_id: 'conn-cloud-1', connection_status: 'ONLINE',
            reasoning_effort_status: 'PROVIDER_REPORTED', supported_reasoning_efforts: ['low', 'high'],
            reasoning_levels: ['low', 'high'], context_origin: 'directory', context_limit: 65536,
          },
        ],
      });
    }
    if (route.endsWith('/home_thread_create')) return response({ status: 'CREATED', thread });
    if (route.endsWith('/home_thread_open')) return response({ status: 'READY', thread, items: [], next_cursor: null });
    if (route.endsWith('/home_personal_chat')) {
      const body = JSON.parse(init.body);
      sent.push(body);
      return response({ ...body, reply: 'cloud ok', execution_authority: false });
    }
    if (route.includes('save_model_settings') || route.includes('configure_account')) {
      mutations.push(route);
    }
    return originalFetch(url, init);
  };
  try {
    // Default recipient is 'control'; fixed send-bar picker MUST still render directly next to Send button
    await selectRecipient(root, 'control');
    await homeConversationActions['load-personal-models'](root);
    assert.match(host.html, /data-home-model-picker[\s\S]*id="home-personal-model"[\s\S]*data-home-act="send-message"/);
    // Same-named models across distinct service_id stay separate and explicitly labeled 本机 vs 云端
    assert.match(host.html, /value="\[&quot;default&quot;,&quot;shared-model&quot;\]"[^>]*>shared-model（本机 · 127\.0\.0\.1 · 离线）/);
    assert.match(host.html, /value="\[&quot;svc-cloud&quot;,&quot;shared-model&quot;\]"[^>]*>shared-model（云端 · api\.example\.com · 在线）/);

    // Choosing directly from send-bar picker while on 'control' activates personal model without sending or mutating binding
    await listeners.get('change')({ target: {
      value: JSON.stringify(['svc-cloud', 'shared-model']),
      matches: selector => selector === '[data-home-personal-model]',
      closest: selector => selector === '[data-home-conversation]' ? { parentElement: root } : null,
    } });
    await settle();
    assert.equal(sent.length, 0, 'switching model itself must never send a message');
    assert.equal(mutations.length, 0, 'switching chat model must never touch account or research model binding');
    assert.match(host.html, /<option value="personal" selected>/);
    assert.match(host.html, /data-effort-choice="high"/, 'reasoning controls stay inside 对话设置');

    // Switching out to control and back to personal preserves the chosen cloud model
    await selectRecipient(root, 'control');
    await selectRecipient(root, 'personal');
    assert.match(host.html, /value="\[&quot;svc-cloud&quot;,&quot;shared-model&quot;\]" selected/);

    // Sending ordinary message goes directly to the selected service_id + model without second confirmation
    input.value = '直接发送普通消息';
    await homeConversationActions['send-message'](root);
    assert.equal(sent.length, 1);
    assert.equal(sent[0].service_id, 'svc-cloud');
    assert.equal(sent[0].model, 'shared-model');
    assert.equal(sent[0].allow_remote, true);
    assert.equal(sent[0].connection_id, 'conn-cloud-1');
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('offline account default model keeps composer unlocked with switch guidance and Paper status separation note', async () => {
  const state = await setState({
    ...gated,
    runtime: base.runtime,
    scheduler: { plan_state: 'PAUSED', process_state: 'STOPPED' },
    stage: 'ENGINEERING_VALIDATION',
    model_settings: { enabled: true, provider_type: 'openai-compatible', quick_model: 'qwen3.6-local' },
  });
  const html = await renderHome(state);
  assert.match(html, /data-paper-home-separation-note/);
  assert.match(html, /自动模拟撮合保持暂停.*发送栏切模型对话不受影响/);
  assert.match(html, /data-home-model-offline-hint/);
  assert.match(html, /data-home-act="focus-chat-model"[^>]*>切换模型继续聊天/);
  assert.match(html, /<textarea[^>]*id="home-chat-message"[^>]*>/);
  assert.doesNotMatch(html, /<textarea[^>]*id="home-chat-message"[^>]*\sdisabled\b/, 'offline bound model must not lock the chat input');
  assert.match(html, /data-home-model-picker/);
});

test('first_model_setup gates strictly on required===true, presets no concrete model ID, and never hijacks old or unverified profiles (90f9d57)', async () => {
  const requiredState = await setState({
    ...gated,
    account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    first_model_setup: { status: 'REQUIRED', required: true },
  });
  assert.equal(isFirstModelSetupRequired(requiredState), true);
  const setupHtml = await renderHome(requiredState);
  assert.match(setupHtml, /data-first-model-setup/);
  assert.match(setupHtml, /data-first-model-mode="local"[^>]*>本机模型/);
  assert.match(setupHtml, /data-first-model-mode="remote"[^>]*>云端模型/);
  assert.match(setupHtml, /id="first-model-id"[^>]*value=""/, 'first-launch setup must never preset a concrete model ID');
  assert.match(setupHtml, /data-first-model-advanced/);
  assert.match(setupHtml, /id="first-model-save"[^>]*>测试并保存/);
  assert.doesNotMatch(setupHtml, /data-home-conversation/, 'first-launch setup takes over the screen cleanly');

  for (const nonRequired of [
    undefined,
    { status: 'NOT_REQUIRED', required: false },
    { status: 'CONFIGURED', required: false },
    { status: 'IN_PROGRESS', required: false },
    { status: 'UNVERIFIED', required: false },
  ]) {
    const state = await setState({
      ...base,
      ...(nonRequired === undefined ? {} : { first_model_setup: nonRequired }),
    });
    assert.equal(isFirstModelSetupRequired(state), false);
    const html = await renderHome(state);
    assert.doesNotMatch(html, /data-first-model-setup/, 'non-required profile must land directly on Home');
    assert.match(html, /data-home-conversation/);
  }
});

test('first_model_setup submits exact 90f9d57 payload, reuses command_key on retry, regenerates on edit, never leaks api_key, and activates defaults.personal_chat', async () => {
  let stateAfterSave = {
    ...base,
    first_model_setup: { status: 'CONFIGURED', required: false },
  };
  await setState({
    ...gated,
    account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    first_model_setup: { status: 'REQUIRED', required: true },
  });
  const originalFetch = globalThis.fetch;
  const setupRequests = [];
  const optionsRequests = [];
  let failOnce = true;
  const secretKey = 'sk-super-secret-first-launch-key-9999';
  const keyInput = { value: '' };
  const statusSlot = { outerHTML: '' };
  const saveBtn = { disabled: false, textContent: '测试并保存' };
  const setupNode = {
    outerHTML: '',
    querySelector(selector) {
      if (selector === '#first-model-api-key') return keyInput;
      if (selector === '[data-first-model-status]') return statusSlot;
      if (selector === '#first-model-save') return saveBtn;
      return null;
    },
  };
  const root = {
    querySelector(selector) {
      if (selector === '[data-first-model-setup]') return setupNode;
      return null;
    },
  };
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route === '/api/workbench') return response(stateAfterSave);
    if (route.endsWith('/test_and_save_first_model_setup')) {
      const body = JSON.parse(init.body);
      setupRequests.push(body);
      if (failOnce) {
        failOnce = false;
        return response({ error: 'FIRST_MODEL_SETUP_CONNECTION_TIMEOUT', detail: `rejected ${secretKey}` }, 422);
      }
      return response({
        status: 'SAVED',
        first_model_setup: { status: 'CONFIGURED', required: false },
        connection_test: { status: 'CONNECTED', model: body.config.model },
        defaults: {
          personal_chat: { service_id: 'default', model: body.config.model },
          read_only_research: { service_id: 'default', model: body.config.model },
        },
      });
    }
    if (route.endsWith('/home_personal_chat_options')) {
      optionsRequests.push(JSON.parse(init.body));
      return response({
        models: [{
          model: 'my-remote-model', service_id: 'default', service_label: 'api.openai.com',
          remote: true, connection_id: 'conn-1', connection_status: 'CONNECTED', connection_freshness: 'RECENT',
          reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
        }],
      });
    }
    return originalFetch(url, init);
  };
  try {
    // 1. Local mode omits empty api_key and display_name and never sends provider_type
    firstModelSetupActions.setMode('local', root);
    firstModelSetupActions.setField('model', 'local-alpha', root);
    await firstModelSetupActions.submit(root);
    assert.equal(setupRequests.length, 1);
    assert.deepEqual(Object.keys(setupRequests[0]).sort(), ['command_key', 'config']);
    assert.deepEqual(Object.keys(setupRequests[0].config).sort(), ['base_url', 'deployment', 'model', 'protocol']);
    assert.equal(setupRequests[0].config.deployment, 'USER_CONFIGURED_LOCAL');
    assert.equal(setupRequests[0].config.model, 'local-alpha');
    assert.ok(!statusSlot.outerHTML.includes(secretKey), 'secret must never leak into status HTML');

    // 2. Retrying unchanged draft reuses exact same command_key
    const firstKey = setupRequests[0].command_key;
    failOnce = true;
    await firstModelSetupActions.submit(root);
    assert.equal(setupRequests.length, 2);
    assert.equal(setupRequests[1].command_key, firstKey, 'unchanged retry must keep command_key stable');

    // 3. Switching to remote mode requires api_key, generates fresh command_key, clears input on SAVED
    firstModelSetupActions.setMode('remote', root);
    firstModelSetupActions.setPreset('openai', root);
    firstModelSetupActions.setField('model', 'my-remote-model', root);
    keyInput.value = '';
    const blocked = await firstModelSetupActions.submit(root);
    assert.equal(blocked, null);
    assert.equal(setupRequests.length, 2, 'remote mode without API key must not send request');

    keyInput.value = secretKey;
    failOnce = false;
    const saved = await firstModelSetupActions.submit(root);
    assert.equal(saved?.status, 'SAVED');
    assert.equal(setupRequests.length, 3);
    assert.notEqual(setupRequests[2].command_key, firstKey, 'changed draft must get fresh command_key');
    assert.deepEqual(setupRequests[2].config, {
      deployment: 'USER_CONFIGURED_REMOTE',
      protocol: 'openai-chat-completions',
      base_url: 'https://api.openai.com/v1',
      model: 'my-remote-model',
      api_key: secretKey,
    });
    assert.equal(keyInput.value, '', 'api_key input must be cleared immediately after SAVED');
    assert.equal(getState().first_model_setup.required, false);
    assert.ok(optionsRequests.length >= 1, 'entering Home loads personal options without live probe');
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('send-bar model picker renders 82fc91f connection_status and connection_freshness (RECENT / STALE / UNVERIFIED) without live probes', async () => {
  assert.equal(homePersonalConnectionTag({ connection_status: 'UNVERIFIED', connection_freshness: 'UNVERIFIED' }), '未核验');
  assert.equal(homePersonalConnectionTag({ connection_status: 'CONNECTED', connection_freshness: 'RECENT' }), '在线');
  assert.equal(homePersonalConnectionTag({ connection_status: 'CONNECTED_NO_MODEL_DIRECTORY', connection_freshness: 'RECENT' }), '在线');
  assert.equal(homePersonalConnectionTag({ connection_status: 'CONNECTED', connection_freshness: 'STALE' }), '旧记录在线 · 待复检');
  assert.equal(homePersonalConnectionTag({ connection_status: 'UNREACHABLE', connection_freshness: 'RECENT' }), '离线');
  assert.equal(homePersonalConnectionTag({ connection_status: 'CONNECTION_FAILED', connection_freshness: 'STALE' }), '旧记录离线 · 待复检');
  assert.equal(homePersonalConnectionTag({ connection_status: 'MODEL_NOT_FOUND', connection_freshness: 'RECENT' }), '离线');
  assert.equal(homePersonalConnectionTag({}), '');

  await setState();
  const { root, host } = domHost('');
  const originalFetch = globalThis.fetch;
  const probeCalls = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.includes('test_model_settings') || route.includes('list_model_directory')) probeCalls.push(route);
    if (route.endsWith('/home_personal_chat_options')) {
      return response({
        models: [
          {
            model: 'm-recent', service_id: 'default', service_label: '127.0.0.1', remote: false,
            connection_status: 'CONNECTED', connection_freshness: 'RECENT', connection_checked_at: '2026-12-03T12:00:00Z',
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
          },
          {
            model: 'm-stale', service_id: 'svc-2', service_label: '127.0.0.1', remote: false,
            connection_status: 'CONNECTED', connection_freshness: 'STALE', connection_checked_at: '2026-12-03T10:00:00Z',
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
          },
          {
            model: 'm-unverified', service_id: 'svc-3', service_label: 'api.example.com', remote: true,
            connection_id: 'conn-u', connection_status: 'UNVERIFIED', connection_freshness: 'UNVERIFIED', connection_checked_at: null,
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
          },
        ],
      });
    }
    return originalFetch(url, init);
  };
  try {
    await homeConversationActions['load-personal-models'](root);
    assert.equal(probeCalls.length, 0, 'listing options on Home must never trigger provider probes');
    assert.match(host.html, /m-recent（本机 · 127\.0\.0\.1 · 在线）/);
    assert.match(host.html, /m-stale（本机 · 127\.0\.0\.1 · 旧记录在线 · 待复检）/);
    assert.match(host.html, /m-unverified（云端 · api\.example\.com · 未核验）/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('readonly account research card follows 907cc36 status strictly while Paper is paused, shows degraded clock badge, and renders COMPLETED report', async () => {
  const pausedState = await setState({
    ...gated,
    runtime: base.runtime,
    scheduler: { plan_state: 'PAUSED', process_state: 'STOPPED' },
    stage: 'ENGINEERING_VALIDATION',
  });
  const researchHost = { innerHTML: '' };
  const root = { querySelector: selector => selector === '[data-home-readonly-research]' ? researchHost : null };
  const originalFetch = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/account_research_status')) {
      requests.push({ route, body: JSON.parse(init.body) });
      return response({
        schema: 'AQN-ACCOUNT-RESEARCH-STATUS/1',
        account_id: accountId,
        date: '2026-12-03',
        default_model: { service_id: 'default', model: 'local-study-model', location: 'LOCAL' },
        can_start: true,
        reason_code: null,
        clock_degraded: true,
        clock_basis: 'LOCAL_SYSTEM_CLOCK_UNVERIFIED',
        clock_trust: 'UNVERIFIED',
        clock_fallback_reason: 'PROBE_TIMEOUT',
        market_input_day: '2026-12-03',
        daily_finality: 'UNVERIFIED',
        point_in_time_qualified: false,
        research_only: true,
        execution_authority: false,
      });
    }
    if (route.endsWith('/account_research_start')) {
      requests.push({ route, body: JSON.parse(init.body) });
      return response({
        schema: 'AQN-ACCOUNT-RESEARCH-RESULT/1',
        state: 'COMPLETED',
        reason_code: null,
        research_only: true,
        execution_authority: false,
        report: {
          review_id: 'AR-readonly-1',
          date: '2026-12-03',
          sections: {
            close_research: {
              market_input_day: '2026-12-03',
              daily_finality: 'UNVERIFIED',
              clock_basis: 'LOCAL_SYSTEM_CLOCK_UNVERIFIED',
              clock_trust: 'UNVERIFIED',
              clock_fallback_reason: 'PROBE_TIMEOUT',
            },
            judgment_and_deviations: {
              status: 'GENERATED',
              text: '留存日线观察总结：<img src=x onerror=alert(1)>',
            },
          },
          missing: [{ source: 'TrustedClock', reason: 'PROBE_TIMEOUT' }],
        },
      });
    }
    return originalFetch(url, init);
  };
  try {
    // Card renders on Paper Home even while Paper is PAUSED / NOT_READY
    const homeHtml = await renderHome(pausedState);
    assert.match(homeHtml, /data-home-readonly-research/);

    await homeAccountResearchActions.loadStatus(root);
    assert.deepEqual(requests[0], { route: '/api/workbench/account_research_status', body: {} });
    assert.match(researchHost.innerHTML, /local-study-model（本机）/);
    assert.match(researchHost.innerHTML, /本机时钟未验证 · 仅供研究参考 · 不可下单/);
    assert.match(researchHost.innerHTML, /data-home-act="start-account-research">开始研究<\/button>/, 'can_start:true enables button even while Paper is paused');

    await homeAccountResearchActions.start(root);
    assert.deepEqual(requests[1], { route: '/api/workbench/account_research_start', body: { date: '2026-12-03' } });
    assert.match(researchHost.innerHTML, /只读研究已完成/);
    assert.match(researchHost.innerHTML, /留存行情日：2026-12-03/);
    assert.match(researchHost.innerHTML, /research_only=true/);
    assert.match(researchHost.innerHTML, /execution_authority=false/);
    assert.match(researchHost.innerHTML, /&lt;img src=x/);
    assert.doesNotMatch(researchHost.innerHTML, /<img src=x/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('readonly account research disables start when server reports can_start:false and renders PARTIAL display-only report without claiming model call (907cc36)', async () => {
  await setState();
  const researchHost = { innerHTML: '' };
  const root = { querySelector: selector => selector === '[data-home-readonly-research]' ? researchHost : null };
  const originalFetch = globalThis.fetch;
  let statusPayload = {
    schema: 'AQN-ACCOUNT-RESEARCH-STATUS/1',
    account_id: accountId,
    date: null,
    default_model: { service_id: null, model: null, location: 'UNCONFIGURED' },
    can_start: false,
    reason_code: 'ACCOUNT_RESEARCH_RETAINED_TRADING_DAY_UNAVAILABLE',
    clock_degraded: false,
    clock_basis: 'TRUSTED_CLOCK',
    clock_trust: 'VERIFIED',
    market_input_day: null,
    daily_finality: 'UNVERIFIED',
    point_in_time_qualified: false,
    research_only: true,
    execution_authority: false,
  };
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/account_research_status')) return response(statusPayload);
    if (route.endsWith('/account_research_start')) {
      return response({
        schema: 'AQN-ACCOUNT-RESEARCH-RESULT/1',
        state: 'PARTIAL',
        reason_code: 'ACCOUNT_REVIEW_DISPLAY_ONLY_NOT_MODEL_AUTHORIZED',
        research_only: true,
        execution_authority: false,
        report: {
          review_id: 'AR-partial-1',
          date: '2026-12-03',
          sections: {
            close_research: {
              market_input_day: '2026-12-03',
              daily_finality: 'UNVERIFIED',
              clock_basis: 'TRUSTED_CLOCK',
              clock_trust: 'VERIFIED',
            },
            judgment_and_deviations: {
              status: 'BLOCKED',
              text: null,
              reason: 'ACCOUNT_REVIEW_DISPLAY_ONLY_NOT_MODEL_AUTHORIZED',
            },
          },
          missing: [{ source: 'CloseResearch', reason: '<script>x</script>' }],
        },
      });
    }
    return originalFetch(url, init);
  };
  try {
    // Even though Paper state is READY, can_start:false keeps button disabled
    await homeAccountResearchActions.loadStatus(root);
    assert.match(researchHost.innerHTML, /data-home-act="start-account-research" disabled/);
    assert.match(researchHost.innerHTML, /尚无已留存的交易日日线快照/);
    assert.match(researchHost.innerHTML, /ACCOUNT_RESEARCH_RETAINED_TRADING_DAY_UNAVAILABLE/);

    // When can_start becomes true and backend returns PARTIAL display-only report
    statusPayload = {
      ...statusPayload,
      date: '2026-12-03',
      market_input_day: '2026-12-03',
      default_model: { service_id: 'default', model: 'cloud-m', location: 'REMOTE' },
      can_start: true,
      reason_code: null,
    };
    await homeAccountResearchActions.loadStatus(root);
    assert.match(researchHost.innerHTML, /cloud-m（云端）/);
    await homeAccountResearchActions.start(root);
    assert.match(researchHost.innerHTML, /部分研究报告/);
    assert.match(researchHost.innerHTML, /仅具备展示授权，未调用模型/);
    assert.match(researchHost.innerHTML, /&lt;script&gt;x&lt;\/script&gt;/);
    assert.doesNotMatch(researchHost.innerHTML, /<script>x<\/script>/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('stateless personal chat works immediately after first model setup before Paper account is initialized', async () => {
  await setState({
    account_setup: { status: 'NOT_INITIALIZED', account: null },
    accounts: [],
    ledger: null,
    first_model_setup: { status: 'NOT_REQUIRED', required: false },
  });
  const { root, host } = domHost('你好，测试无账户纯文本对话');
  host.classList = { contains: (cls) => cls === 'home-control-disabled' };
  const originalFetch = globalThis.fetch;
  const chatBodies = [];
  const historyKey1 = 'a'.repeat(32);
  globalThis.fetch = async (url, init = {}) => {
    const route = String(url);
    if (route.endsWith('/home_personal_chat_options')) {
      return response({
        models: [
          {
            model: 'fresh-local-model', service_id: 'default', service_label: '127.0.0.1', remote: false,
            connection_id: 'conn-fresh', connection_status: 'CONNECTED', connection_freshness: 'RECENT',
            reasoning_effort_status: 'UNKNOWN', reasoning_levels: [], context_origin: 'unknown',
          },
        ],
        history_limit: 4,
      });
    }
    if (route.endsWith('/home_personal_chat')) {
      const body = JSON.parse(init.body);
      chatBodies.push(body);
      return response({
        command_key: body.command_key,
        reply: chatBodies.length === 1 ? 'FIRST_STATELESS_REPLY' : 'SECOND_STATELESS_REPLY',
        model: body.model,
        service_id: body.service_id,
        reasoning_effort: body.reasoning_effort,
        context_scope: body.context_scope,
        history_key: chatBodies.length === 1 ? historyKey1 : 'b'.repeat(32),
        cached: false,
        execution_authority: false,
      });
    }
    return originalFetch(url, init);
  };
  try {
    await homeConversationActions['load-personal-models'](root);
    const selectRes = listeners.get('change')({
      target: {
        value: JSON.stringify(['default', 'fresh-local-model']),
        matches: (selector) => selector === '[data-home-personal-model]',
        closest: (selector) => selector === '[data-home-conversation]' ? { parentElement: root } : null,
      },
    });
    if (selectRes?.then) await selectRes;

    // First turn: message-only, no thread_id, no history_keys
    await homeConversationActions['send-message'](root);
    assert.equal(chatBodies.length, 1);
    assert.equal(chatBodies[0].thread_id, undefined);
    assert.equal(chatBodies[0].context_scope, 'message-only');
    assert.equal(chatBodies[0].history_keys, undefined);
    assert.match(host.html, /data-home-stateless-personal-chat/);
    assert.match(host.html, /FIRST_STATELESS_REPLY/);

    // Second turn: carries history_keys with context_scope=recent-personal
    root.querySelector('[data-home-chat-input="message"]').value = '第二轮追问';
    await homeConversationActions['send-message'](root);
    assert.equal(chatBodies.length, 2);
    assert.equal(chatBodies[1].context_scope, 'recent-personal');
    assert.deepEqual(chatBodies[1].history_keys, [historyKey1]);
    assert.match(host.html, /SECOND_STATELESS_REPLY/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});


