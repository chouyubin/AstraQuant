import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import ts from '../frontend/node_modules/typescript/lib/typescript.js';

function v4Module(name, bindings = {}) {
  const source = fs.readFileSync(new URL('../frontend/src/' + name, import.meta.url), 'utf8');
  const { outputText } = ts.transpileModule(source, { fileName: name, compilerOptions: {
    module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX,
  } });
  const exports = {};
  vm.runInNewContext(outputText, { exports, require: id => bindings[id] || {}, window: globalThis, AbortController, DOMException });
  return exports;
}
const api = v4Module('api.ts');
await assert.rejects(api.readResponse(new Response('not JSON', { status: 503 })), { status: 503 });
for (const status of [400, 409]) {
  await assert.rejects(api.readResponse(new Response(JSON.stringify({ error: 'CONFIG_DENIED', detail: '配置已变化' }), { status })),
    { status, message: `HTTP ${status} CONFIG_DENIED · 配置已变化` });
}
const timeout = api.deadline(null, 5);
await new Promise(resolve => timeout.signal.addEventListener('abort', resolve, { once: true }));
assert.equal(timeout.signal.reason.name, 'TimeoutError');
timeout.close();
const actions = v4Module('ChatActions.tsx', { './api': api });
for (const [kind, prefix] of [['RULE_CONFIRM', '确认创建规则 '], ['RULE_SCHEDULE_CONFIRM', '确认安排恢复 ']]) {
  const draft = { kind, command_key: 'key', thread_id: 'one', confirmation: {
    session_id: 'one', account_id: 'fixture', draft_id: 'ABC12345', confirmation_text: prefix + 'ABC12345',
  } };
  assert.equal(actions.structuredCard(draft, 'fixture', 'one').message, prefix + 'ABC12345');
  assert.equal(actions.structuredCard(draft, 'other', 'one'), null);
  assert.equal(actions.structuredCard(draft, 'fixture', 'two'), null);
  draft.confirmation.draft_id = 'DEF12345';
  assert.equal(actions.structuredCard(draft, 'fixture', 'one'), null);
}
const config = { kind: 'ACTION_CONFIRM', thread_id: 'one', command_key: 'config-1',
  action: 'update_config', autopilot: { enabled: true } };
const full = { kind: 'ACTION_CONFIRM', thread_id: 'one', command_key: 'full-1', action: 'full_auto' };
assert.equal(actions.structuredCard(full, 'fixture', 'one').action, 'full_auto');
assert.equal(actions.structuredCard({ ...full, autopilot: { execution_mode: 'FULL_AUTO' } }, 'fixture', 'one').action, 'full_auto');
assert.equal(actions.structuredCard({ ...full, autopilot: { execution_mode: 'FULL_AUTO', reset_circuit: true } }, 'fixture', 'one'), null);
const restore = { ...full, action: 'undo_full_auto', receipt_id: 'receipt-1' };
const restoredCard = actions.structuredCard(restore, 'fixture', 'one');
assert.equal(restoredCard.action, 'undo_full_auto');
assert.equal(restoredCard.draftId, 'receipt-1');
assert.equal(actions.structuredCard({ ...restore, receipt_id: '' }, 'fixture', 'one'), null);
assert.equal(actions.structuredCard(restore, 'fixture', 'other'), null);
assert.equal(actions.structuredCard(config, 'fixture', 'one').action, 'update_config');
assert.equal(actions.structuredCard({ ...config, autopilot: { reset_circuit: true } }, 'fixture', 'one'), null);
const undo = { ...config, action: 'undo_config' };
assert.equal(actions.structuredCard(undo, 'fixture', 'one'), null);
assert.equal(actions.structuredCard({ ...undo, receipt_id: 'original' }, 'fixture', 'one').draftId, 'original');
const history = [config, { ...config, command_key: 'config-2' }].map(result => ({
  sender_type: 'AGENT', evidence: { sandbox_chat_result: result },
}));
assert.equal(actions.confirmationCards('one', history, [], null, new Set()).identity, 'config-2');
const market = v4Module('MarketChart.tsx', { './api': api });
assert.equal(market.expiryTime({ observed_at: '2026-12-01T10:00:00+08:00', age_seconds: 299 }, 1000, true), 2000);

// Execute the real team-view renderer. Only DOM is substituted; assertions
// observe the rendered tree, not the source text.
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.className = '';
    this.children = [];
    this.dataset = {};
    this.textContent = '';
    this.hidden = false;
    this.style = {};
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute() {}
  addEventListener() {}
}

const descendants = (node) => [node, ...node.children.flatMap((child) => (child instanceof Element ? descendants(child) : []))];
const context = { console, document: { createElement: (tag) => new Element(tag) } };
vm.createContext(context);

const source = fs
  .readFileSync(new URL('../src/aq_next/static/js/team-view.js', import.meta.url), 'utf8')
  .replace(/^export\s+/gm, '');
vm.runInContext(`${source}\nglobalThis.renderResearchTeam = renderResearchTeam;`, context);
const render = context.renderResearchTeam;

const text = (host) => descendants(host).map((node) => node.textContent).join(' ');
const byClass = (host, cls) => descendants(host).filter((node) => node.className.split(' ').includes(cls));
const roles = (host) => byClass(host, 'team-role');
const pills = (host) => byClass(host, 'team-pill');
const renderState = (team) => { const host = new Element('div'); render({ research_team: team }, host); return host; };

const SPECS = [
  { role_id: 'evidence_service', label: '程序证据服务', role_kind: 'PROGRAM_SERVICE', responsibility: '确定性构造清单', depends_on: [] },
  { role_id: 'market_analyst', label: '行情分析师', role_kind: 'MODEL', responsibility: '行情判断', depends_on: ['evidence_service'] },
  { role_id: 'fundamental_analyst', label: '基本面分析师', role_kind: 'MODEL', responsibility: '基本面判断', depends_on: ['evidence_service'] },
  { role_id: 'news_announcement_analyst', label: '新闻公告分析师', role_kind: 'MODEL', responsibility: '新闻公告判断', depends_on: ['evidence_service'] },
  { role_id: 'counter_reviewer', label: '反证评审', role_kind: 'MODEL', responsibility: '反证条目', depends_on: ['market_analyst', 'fundamental_analyst', 'news_announcement_analyst'] },
  { role_id: 'synthesizer', label: '综合决策', role_kind: 'MODEL', responsibility: '综合意图', depends_on: ['market_analyst', 'fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer'] },
];

function record(roleId, status, extra = {}) {
  const spec = SPECS.find((item) => item.role_id === roleId);
  const hasModel = Object.prototype.hasOwnProperty.call(extra, 'model_version');
  return {
    role_id: roleId,
    role_kind: spec.role_kind,
    status,
    conclusion: extra.conclusion ?? null,
    evidence_refs: [],
    counter_evidence: extra.counter_evidence || [],
    invalidation_conditions: extra.invalidation_conditions || [],
    limitations: extra.limitations || [],
    model_version: hasModel ? extra.model_version : (spec.role_kind === 'MODEL' ? 'aqn-qwen3-4b-pinned-candidate' : null),
    provider_id: extra.provider_id ?? null,
    usage: {},
    error: extra.error ?? null,
    depends_on: spec.depends_on,
    upstream_refs: [],
  };
}

function team(rolesLatest, latestRun) {
  return {
    status: latestRun ? latestRun.status : 'NO_TEAM_RUN_YET',
    role_spec_version: 'research-team-roles@2',
    roles: SPECS,
    latest_run: latestRun,
    roles_latest: rolesLatest,
  };
}

// 1) The six role statuses render distinct, distinguishable labels.
const statuses = [
  ['COMPLETED', '已完成'],
  ['DATA_UNAVAILABLE', '数据缺失'],
  ['FAILED', '失败'],
  ['BLOCKED', '被阻塞'],
  ['WAITING', '等待'],
  ['RUNNING', '进行中'],
];
const labels = new Set();
for (const [status, label] of statuses) {
  const host = renderState(team([record('market_analyst', status)], { status, task_id: 't1', intent_actions: [], limitations: [] }));
  const cards = roles(host);
  assert.equal(cards.length, 1);
  assert.equal(cards[0].dataset.status, status, `${status} must be exposed as data-status`);
  assert(text(host).includes(label), `${status} label missing: ${label}`);
  const pill = pills(host).find((item) => item.dataset.status === status);
  assert(pill, `${status} status pill missing`);
  assert.equal(pill.textContent, label);
  labels.add(label);
}
assert.equal(labels.size, 6, 'the six statuses must render distinct labels');
assert(!labels.has('HOLD'), 'HOLD is an action, never a status label');

// 2) HOLD is rendered as an action and never as a status.
//    The runner emits intent actions as {instrument_id, action} records.
const holdHost = renderState(team(
  [record('synthesizer', 'COMPLETED', { conclusion: { items: [] } })],
  { status: 'COMPLETED', task_id: 't1', intent_actions: [{ instrument_id: 'CN.SH.600000', action: 'HOLD' }], limitations: [] },
));
const runLine = byClass(holdHost, 'team-view-run')[0];
assert(runLine && runLine.textContent.includes('动作 CN.SH.600000 HOLD'), 'HOLD must render as an intent action with its instrument');
assert(!runLine.textContent.includes('[object Object]'), 'intent actions must never render as [object Object]');
assert(pills(holdHost).every((pill) => pill.textContent !== 'HOLD'), 'HOLD must never be a status pill');
assert(pills(holdHost).some((pill) => pill.textContent === '已完成'), 'the run status stays COMPLETED');

// 3) The program service is labelled deterministically and is not a model.
const svcHost = renderState(team([record('evidence_service', 'COMPLETED')], { status: 'COMPLETED', task_id: 't1', intent_actions: [], limitations: [] }));
assert(text(svcHost).includes('程序服务（确定性）'), 'program service must be labelled as deterministic');
assert(!text(roles(svcHost)[0]).includes('模型：'), 'program service must not be shown as a model');

// 4) DATA_UNAVAILABLE exposes the program limitation text.
const duHost = renderState(team(
  [record('fundamental_analyst', 'DATA_UNAVAILABLE', { limitations: ['FUNDAMENTAL_EVIDENCE_UNAVAILABLE'] })],
  { status: 'COMPLETED', task_id: 't1', intent_actions: [], limitations: ['FUNDAMENTAL_EVIDENCE_UNAVAILABLE'] },
));
assert(text(duHost).includes('FUNDAMENTAL_EVIDENCE_UNAVAILABLE'), 'limitation text must be visible');
assert(text(duHost).includes('数据缺失'));

// 5) Model roles show the real model version; missing identity is unknown + reason.
const modelHost = renderState(team([record('market_analyst', 'COMPLETED')], { status: 'COMPLETED', task_id: 't1', intent_actions: [], limitations: [] }));
assert(text(modelHost).includes('模型：aqn-qwen3-4b-pinned-candidate'), 'the actual model version must be shown');
const unknownHost = renderState(team([record('market_analyst', 'COMPLETED', { model_version: null })], { status: 'COMPLETED', task_id: 't1', intent_actions: [], limitations: [] }));
assert(text(unknownHost).includes('未知（角色未返回模型标识）'), 'a missing model must be unknown with a reason');

// 6) The empty state is honest and never fabricates success.
const emptyHost = renderState(team([], null));
assert(text(emptyHost).includes('尚无团队运行'), 'empty state must say there is no run yet');
assert(!text(emptyHost).includes('已完成'), 'empty state must not fabricate a completed run');
assert.equal(roles(emptyHost).length, SPECS.length, 'the roster is still shown before any run');
assert.equal(SPECS.filter((spec) => spec.role_kind === 'MODEL').length, 5);
assert(text(emptyHost).includes('新闻公告分析师'));
assert(roles(emptyHost).every((card) => card.dataset.status === 'NOT_RUN'));

// 7) The view is read-only: no controls that could trade, configure or write.
const readOnlyHost = renderState(team([record('market_analyst', 'COMPLETED')], { status: 'COMPLETED', task_id: 't1', intent_actions: [{ instrument_id: 'CN.SH.600000', action: 'BUY' }], limitations: [] }));
const interactive = descendants(readOnlyHost).filter((node) => ['button', 'form', 'input', 'select', 'textarea', 'a'].includes(node.tag));
assert.equal(interactive.length, 0, 'the team view must be read-only');

// 8) Missing team state is reported, not silently blank.
const badHost = new Element('div');
render(null, badHost);
assert(text(badHost).includes('团队研究状态不可用'));
render({}, badHost);
assert(text(badHost).includes('团队研究状态不可用'));

console.log('research team view rendering checks passed');

// A delayed chat response can arrive after a workbench poll has already added
// newer messages.  The page must merge both sets rather than replacing the
// polled messages with the stale response window.
const researchSource = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/research.js', import.meta.url),
  'utf8',
);
const mergeFunction = researchSource.match(/function mergeMessages\(existing, incoming\) \{[\s\S]*?\n\}/)?.[0];
assert.ok(mergeFunction, 'the research page must keep its message merge helper');
const mergeContext = { Map, Array, String };
vm.createContext(mergeContext);
vm.runInContext(`${mergeFunction}\nglobalThis.merge = mergeMessages;`, mergeContext);

const lateResponse = [{
  message_id: 'agent-late', request_id: 'turn-1', channel: 'room',
  sender_type: 'AGENT', created_at: '2026-10-11T10:00:00+08:00', content: '先前请求的回答',
}];
const alreadyPolled = [{
  message_id: 'user-newer', channel: 'room', sender_type: 'USER',
  created_at: '2026-10-11T10:01:00+08:00', content: '用户后来追加的问题',
}];
const mergedLateReply = JSON.parse(JSON.stringify(
  mergeContext.merge(alreadyPolled, lateResponse),
));
assert.deepEqual(mergedLateReply.map((item) => item.message_id), ['agent-late', 'user-newer'],
  'a late response must retain messages that arrived in a newer poll');
assert.deepEqual(mergedLateReply.map((item) => item.content), ['先前请求的回答', '用户后来追加的问题']);

const duplicateMessage = { ...lateResponse[0], content: '同一请求的重复回包' };
const mergedDuplicate = JSON.parse(JSON.stringify(
  mergeContext.merge([...alreadyPolled, lateResponse[0]], [duplicateMessage]),
));
assert.equal(mergedDuplicate.filter((item) => item.message_id === 'agent-late').length, 1,
  'replayed message IDs are deduplicated');
assert.equal(mergedDuplicate.find((item) => item.message_id === 'agent-late').content,
  '同一请求的重复回包', 'the current server response is authoritative for a repeated message ID');
console.log('PASS: late chat responses merge with polled messages and deduplicate replayed IDs');
