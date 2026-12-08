import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const { renderTeam } = await import('../src/aq_next/static/js/views/team.js');
const schedulerState = {
  stage: 'ENGINEERING_VALIDATION', validation: null,
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  runtime: { ledger_capability: true, ledger: { lots: [], orders: {} } },
  account_configuration: { status: 'CONFIGURED', configuration: {
    universe_mode: 'ALL_MARKET', research_mode: 'LAYERED', symbols: ['600000.SH'],
  } },
  research_team: { status: 'NO_TEAM_RUN_YET', latest_run: null, roles: [], roles_latest: [] },
  strategy_workspace: {},
  scheduler: { last_task: {
    task_key: 'route-task-key', status: 'SUCCEEDED', scheduled_for: '2026-09-28T10:00:00+08:00',
    started_at: '2026-09-28T10:00:01+08:00', finished_at: '2026-09-28T10:00:07+08:00',
    outcome: { task_id: 'route-research-id', status: 'SUCCEEDED', research_completed_at: '2026-09-28T10:00:06+08:00',
      intent_summaries: [{ instrument_id: 'CN.SH.600000', action: 'BUY', target_weight_bps: 2500,
        rationale: '受控路由夹具记录的实际意图理由。' }],
      automatic_acceptances: [{ instrument_id: 'CN.SH.600000', action: 'BUY', status: 'ACCEPTED',
        sizing: { planned_quantity: 100 } }],
      research_scope: { schema: 'AQN-ALL-MARKET-RESEARCH-SCOPE/1', scope_status: 'COMPLETE',
        authorized_count: 10000, candidate_count: 1, fresh_count: 1 },
    },
  } },
};

function loadTerminal({ hash = '#/team', state = schedulerState, error = null } = {}) {
  const source = fs.readFileSync(new URL('../src/aq_next/static/js/terminal.js', import.meta.url), 'utf8');
  const importsRemoved = source.replace(/^import[\s\S]*?;\s*/gm, '').replace(/\nstart\(\);\s*$/, '');
  const root = { innerHTML: '', attributes: {}, setAttribute(name, value) { this.attributes[name] = value; }, addEventListener() {} };
  const nav = ['home', 'ledger', 'setup', 'strategy', 'team'].map((id) => ({
    id, attrs: {}, getAttribute(name) { return name === 'data-nav' ? id : this.attrs[name]; },
    setAttribute(name, value) { this.attrs[name] = value; },
  }));
  const more = { open: false, attrs: {}, setAttribute(name, value) { this.attrs[name] = value; } };
  const listeners = {};
  const document = {
    getElementById(id) { return id === 'view-root' ? root : null; },
    querySelectorAll(selector) { return selector === '#nav button[data-nav]' ? nav : []; },
    querySelector(selector) { return selector === '#more-nav > summary' ? more : null; },
    addEventListener() {},
  };
  const window = { location: { hash }, addEventListener(type, fn) { listeners[type] = fn; }, scrollTo() {} };
  const context = {
    console, document, window,
    getState: () => state, getError: () => error, getRefreshedAt: () => null,
    getActivity: () => ({}), refresh: async () => {}, refreshActivity: async () => {},
    subscribe: () => () => {}, subscribeActivity: () => () => {},
    esc: (value) => String(value), renderRuntimeStatus: () => '',
    notice: () => {}, bindActions: () => {}, captureDraft: () => null, restoreDraft: () => {},
    renderHome: async () => '<home/>', renderStrategy: () => '<strategy/>',
    renderTeam, renderLedger: () => '<ledger/>', renderSetup: () => '<setup/>',
    selectHomeSymbol: () => {}, selectHomeInterval: () => {},
    setInterval: () => 0,
  };
  const wrapper = `${importsRemoved}\nglobalThis.lifecycle={render,go,currentView,bindShell};`;
  // The imports are removed and replaced by injected globals, while the real
  // router body and real renderTeam function remain under test.
  vm.runInNewContext(wrapper, context);
  return { root, nav, more, listeners, window, lifecycle: context.lifecycle };
}

const direct = await loadTerminal();
assert.equal(direct.lifecycle.currentView(), 'team');
await direct.lifecycle.render();
assert.match(direct.root.innerHTML, /全市场分层研究记录/);
assert.match(direct.root.innerHTML, /route-task-key/);
assert.match(direct.root.innerHTML, /route-research-id/);
assert.match(direct.root.innerHTML, /受控路由夹具记录的实际意图理由/);
assert.equal(direct.root.attributes['aria-busy'], 'false');
assert.equal(direct.nav.find((button) => button.id === 'team').attrs['aria-current'], 'page');

// The actual hashchange handler handles navigation back to the terminal and a
// user-triggered navigation into the detail page; a refresh rerenders #/team.
const fromSetup = await loadTerminal({ hash: '#/setup' });
fromSetup.lifecycle.bindShell();
fromSetup.lifecycle.go('team');
assert.equal(fromSetup.window.location.hash, '#/team');
await fromSetup.listeners.hashchange();
assert.match(fromSetup.root.innerHTML, /route-task-key/);
await fromSetup.lifecycle.render();
assert.match(fromSetup.root.innerHTML, /25\.00%/);

const unavailable = await loadTerminal({ hash: '#/team', state: null, error: new Error('controlled GET failed') });
await unavailable.lifecycle.render();
assert.match(unavailable.root.innerHTML, /工作台状态不可用/);
assert.match(unavailable.root.innerHTML, /controlled GET failed/);

// The actual team renderer keeps formal execution records separate from chat
// personas, including when the chat endpoint alone reports READY.
const chatOnly = renderTeam({
  ...schedulerState, scheduler: {},
  strategy_workspace: {
    chat_capability: { status: 'READY', can_submit_order: false, can_change_risk: false, can_write_ledger: false },
    agents: [{ id: 'chat-only-persona', label: '<img src=x onerror=alert(1)>', status: 'READY', responsibility: '讨论视角' }],
    messages: [{ agent_id: 'chat-only-persona', content: '<script>not executable</script>' }],
  },
});
assert.match(chatOnly, /正式研究团队 · 5 个模型角色/);
assert.match(chatOnly, /行情分析师、基本面分析师、新闻公告分析师、反证评审、组合决策/);
assert.match(chatOnly, /程序证据服务.*不是模型角色/);
assert.match(chatOnly, /旧记录保留原角色定义，不补写为五角色已运行/);
assert.match(chatOnly, /聊天室 · 非执行讨论/);
assert.match(chatOnly, /聊天能力就绪，也不代表自动研究或模拟交易已就绪/);
assert.match(chatOnly, /data-act="submit-research"[^>]*>发送讨论问题/);
assert.match(chatOnly, /&lt;img src=x onerror=alert\(1\)&gt;/);
assert.match(chatOnly, /&lt;script&gt;not executable&lt;\/script&gt;/);
assert.doesNotMatch(chatOnly, /<img src=x|<script>|route-research-id|route-task-key/);
const unknownChat = renderTeam({ ...schedulerState, scheduler: {}, strategy_workspace: {} });
assert.equal((unknownChat.match(/后端未明确返回聊天权限，不视为已授权/g) || []).length, 3);
assert.doesNotMatch(unknownChat, /pill-positive">否/);
const contradictoryChat = renderTeam({ ...schedulerState, strategy_workspace: {
  chat_capability: { status: 'READY', can_submit_order: true },
} });
assert.match(contradictoryChat, /pill-negative">是/);
assert.match(contradictoryChat, /与聊天只读边界不符，请核查/);

console.log('terminal #/team direct, hashchange, refresh, real view, and visible error routes passed');
