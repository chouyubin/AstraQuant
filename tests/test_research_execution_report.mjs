import assert from 'node:assert/strict';
import test from 'node:test';
import { renderResearchExecution, serializeBacktestReport } from '../src/aq_next/static/js/backtest-report-export.js';

const ROLE_IDS = ['market_analyst', 'fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer', 'synthesizer'];
const report = (execution) => ({ backtest_id: 'bt-controlled', coverage: { research_execution: execution } });
const role = (id, fields = {}) => ({
  role_id: id, role_kind: 'MODEL', status: 'COMPLETED', model_version: 'controlled-model',
  usage: { calls: 1, actual_cost_total: null, actual_cost_status: 'UNKNOWN', actual_cost_currency: null },
  limitations: [], error: null, ...fields,
});
const round = (fields = {}) => ({
  execution_mode: 'FIVE_ROLE_TEAM', replay_at: '2026-10-01T09:31:00+08:00',
  status: 'SUCCEEDED', record_status: 'RECORDED', run_status: 'COMPLETED',
  five_role_execution_completed: true, model_roles_recorded: 5, model_roles_completed: 5,
  request_count: 5, attempt_count: 6, reason_code: null, error: null, limitations: [],
  roles: [role('evidence_service', { role_kind: 'PROGRAM_SERVICE', model_version: null }), ...ROLE_IDS.map(id => role(id))],
  usage: { calls: 5, input_tokens: 120, output_tokens: 24, actual_cost_total: null, actual_cost_status: 'UNKNOWN' },
  task_id: 'TASK-1', team_run_id: 'TEAMRUN2-1', team_binding_hash: 'BINDING-1', result_id: 'RESULT-1',
  snapshot_id: 'SNAPSHOT-1', snapshot_hash: 'HASH-1', created_at: '2026-10-01T09:31:00+08:00',
  completed_at: '2026-10-01T09:31:30+08:00', ...fields,
});
const execution = (fields = {}) => ({
  mode: 'FIVE_ROLE_TEAM', readiness: 'READY', completed_team_rounds: 1, model_roles_completed: 5,
  limitations: [], rounds: [round()], ...fields,
});

function tableRows(html) {
  return [...html.matchAll(/<tr>(.*?)<\/tr>/g)].map(([, row]) =>
    [...row.matchAll(/<td>(.*?)<\/td>/g)].map(([, cell]) => cell)).filter(row => row.length);
}

test('unrecorded legacy reports and malformed execution do not fabricate a path or successful totals', () => {
  for (const value of [undefined, null, {}, { coverage: [] }, { coverage: { research_execution: null } },
    { coverage: { research_execution: [] } }]) {
    const html = renderResearchExecution(value);
    assert.match(html, /本报告未记录实际研究执行详情/);
    assert.doesNotMatch(html, /轮次：0|总数：0|已成功返回|完整五角色执行：是/);
  }
  const html = renderResearchExecution(report(execution({
    mode: 'LEGACY_SINGLE_CLIENT', readiness: 'NOT_CONFIGURED', completed_team_rounds: 0,
    model_roles_completed: 0, rounds: [round({ execution_mode: 'LEGACY_SINGLE_CLIENT', roles: [],
      model_roles_recorded: 0, model_roles_completed: 0, five_role_execution_completed: false,
      record_status: 'NOT_RUN', run_status: null, reason_code: 'BACKTEST_RESEARCH_RUN_NOT_RECORDED' })],
  })));
  assert.match(html, /兼容单客户端路径（LEGACY_SINGLE_CLIENT）/);
  assert.match(html, /本轮没有团队角色记录/);
  assert.match(html, /BACKTEST_RESEARCH_RUN_NOT_RECORDED/);
  assert.doesNotMatch(html, /完整五角色执行：是|market_analyst/);
});

test('recorded completed team renders exact round identity, actual roles and original counts without counting the program service', () => {
  const html = renderResearchExecution(report(execution()));
  assert.match(html, /五角色团队路径（FIVE_ROLE_TEAM）/);
  assert.match(html, /完整五角色轮次：1；实际完成模型角色记录总数：5/);
  assert.match(html, /完整五角色执行：是（原报告记录）/);
  assert.match(html, /请求数：5；尝试数：6/);
  for (const value of ROLE_IDS.concat(['TEAMRUN2-1', 'TASK-1', 'BINDING-1', 'RESULT-1', 'SNAPSHOT-1', 'HASH-1'])) {
    assert.ok(html.includes(value));
  }
  const evidence = tableRows(html).find(row => row[0].includes('evidence_service'));
  assert.equal(evidence[2], '不适用（程序服务）');
  const model = tableRows(html).find(row => row[0].includes('market_analyst'));
  assert.equal(model[4], '未知', 'unknown model cost never becomes zero');
  assert.match(html, /路径选择和调用次数不代表五角色全部完成/);
});

test('limited three-call research keeps missing inputs and uncalled roles distinct from full completion', () => {
  const html = renderResearchExecution(report(execution({
    readiness: 'LIMITED_ANALYSIS', completed_team_rounds: 0, model_roles_completed: 0,
    limitations: ['TEAM_REQUIRED_EVIDENCE_UNAVAILABLE'], rounds: [round({
      status: 'LIMITED_ANALYSIS', run_status: 'LIMITED_ANALYSIS', five_role_execution_completed: false,
      model_roles_completed: 0, request_count: 3, attempt_count: 3,
      limitations: ['FUNDAMENTAL_NOT_PROVIDED', 'NEWS_NOT_QUALIFIED'],
      error: 'TEAM_REQUIRED_EVIDENCE_UNAVAILABLE', roles: [
        role('market_analyst', { status: 'LIMITED_ANALYSIS', limitations: ['NEWS_NOT_QUALIFIED'] }),
        role('fundamental_analyst', { status: 'LIMITED_ANALYSIS', model_version: null, usage: { calls: 0 }, limitations: ['FUNDAMENTAL_NOT_PROVIDED'] }),
        role('news_announcement_analyst', { status: 'LIMITED_ANALYSIS' }),
        role('counter_reviewer', { status: 'LIMITED_ANALYSIS' }),
        role('synthesizer', { status: 'BLOCKED', model_version: null, usage: { calls: 0 }, error: 'TEAM_REQUIRED_EVIDENCE_UNAVAILABLE' }),
      ],
    })],
  })));
  assert.match(html, /有限分析（LIMITED_ANALYSIS）/);
  assert.match(html, /完整五角色执行：否（原报告记录）/);
  assert.match(html, /完整五角色轮次：0/);
  assert.match(html, /FUNDAMENTAL_NOT_PROVIDED/);
  assert.match(html, /NEWS_NOT_QUALIFIED/);
  const blocked = tableRows(html).find(row => row[0].includes('synthesizer'));
  assert.equal(blocked[1], '已阻塞（BLOCKED）');
  assert.equal(blocked[2], '0（未调用模型）');
  assert.equal(blocked[5], '团队所需证据不可用（TEAM_REQUIRED_EVIDENCE_UNAVAILABLE）');
  assert.doesNotMatch(html, /完整五角色执行：是/);
});

test('unavailable records expose the read failure without inventing expected role entries', () => {
  const html = renderResearchExecution(report(execution({
    readiness: 'NOT_READY', completed_team_rounds: 0, model_roles_completed: 0,
    rounds: [round({ record_status: 'NOT_READY', run_status: null, roles: [],
      reason_code: 'BACKTEST_RESEARCH_RUN_BINDING_MISMATCH', five_role_execution_completed: false,
      model_roles_recorded: 0, model_roles_completed: 0 })],
  })));
  assert.match(html, /未就绪（NOT_READY）/);
  assert.match(html, /BACKTEST_RESEARCH_RUN_BINDING_MISMATCH/);
  assert.match(html, /本轮没有团队角色记录，无法据此确认各角色执行情况/);
  for (const id of ROLE_IDS) assert.ok(!html.includes(id));
  assert.doesNotMatch(html, /0（未调用模型）/);
});

test('unknown and malformed values remain unknown while explicit zero and known cost stay visible', () => {
  for (const unknown of [null, undefined, -1, 1.5, '5', NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    const html = renderResearchExecution(report(execution({ completed_team_rounds: unknown,
      model_roles_completed: unknown, rounds: [round({ model_roles_recorded: unknown,
        model_roles_completed: unknown, request_count: unknown, attempt_count: unknown,
        five_role_execution_completed: unknown, roles: [role('market_analyst', { usage: { calls: unknown } })] })] })));
    assert.match(html, /完整五角色轮次：未知；实际完成模型角色记录总数：未知/);
    assert.match(html, /完整五角色执行：未知（未记录）/);
    assert.match(html, /已记录模型角色数：未知；已完成模型角色数：未知；请求数：未知；尝试数：未知/);
  }
  const html = renderResearchExecution(report(execution({ rounds: [round({ roles: [role('market_analyst', {
    usage: { calls: 0, actual_cost_status: 'KNOWN', actual_cost_total: '0.00', actual_cost_currency: 'CNY' },
  })] })] })));
  const row = tableRows(html).find(value => value[0].includes('market_analyst'));
  assert.equal(row[2], '0（未调用模型）');
  assert.equal(row[4], '0.00 CNY');
  const decimal = renderResearchExecution(report(execution({ rounds: [round({ roles: [role('market_analyst', {
    usage: { calls: 1, actual_cost_status: 'KNOWN', actual_cost_total: '1E-8', actual_cost_currency: 'CNY' },
  })] })] })));
  assert.equal(tableRows(decimal).find(value => value[0].includes('market_analyst'))[4], '1E-8 CNY');
  assert.match(renderResearchExecution(report(execution({ rounds: [] }))), /本报告没有逐轮团队执行记录/);
  assert.match(renderResearchExecution(report(execution({ rounds: null }))), /逐轮执行记录未提供/);
  assert.match(renderResearchExecution(report(execution({ rounds: [null, round({ roles: null })] }))), /角色记录未提供/);
});

test('every external text field is escaped, including role labels, missing reasons, identifiers and currency', () => {
  const hostile = name => `<${name}>&"'`;
  const roundFields = ['execution_mode', 'replay_at', 'status', 'record_status', 'run_status', 'reason_code',
    'error', 'task_id', 'team_run_id', 'team_binding_hash', 'result_id', 'snapshot_id', 'snapshot_hash', 'created_at', 'completed_at'];
  const fields = Object.fromEntries(roundFields.map(name => [name, hostile(name)]));
  const html = renderResearchExecution(report(execution({ mode: hostile('mode'), readiness: hostile('readiness'),
    limitations: [hostile('overall-limit')], rounds: [round({ ...fields, limitations: [hostile('round-limit')],
      roles: [role(hostile('role'), { role_kind: hostile('kind'), status: hostile('role-status'),
        model_version: hostile('model'), error: hostile('role-error'), limitations: [hostile('role-limit')],
        usage: { calls: 1, actual_cost_status: 'KNOWN', actual_cost_total: '1.23', actual_cost_currency: hostile('currency') } })],
    })] })));
  for (const name of [...roundFields, 'mode', 'readiness', 'overall-limit', 'round-limit', 'role', 'kind', 'role-status',
    'model', 'role-error', 'role-limit', 'currency']) {
    assert.ok(html.includes(`&lt;${name}&gt;&amp;&quot;&#39;`), name);
    assert.ok(!html.includes(hostile(name)), name);
  }
});

test('rendering is read-only and original JSON keeps every coverage field and round usage unchanged', () => {
  const value = report(execution());
  value.coverage.future_coverage = { unknown: null, nested: ['preserved'] };
  value.coverage.research_execution.rounds[0].future_round_field = { untouched: true };
  const serialized = serializeBacktestReport(value);
  function freeze(item) {
    if (item && typeof item === 'object') { Object.values(item).forEach(freeze); Object.freeze(item); }
  }
  freeze(value);
  renderResearchExecution(value);
  assert.equal(serializeBacktestReport(value), serialized);
  assert.deepEqual(JSON.parse(serialized), value);
});

test('waiting and known diagnostics use source-backed explanations while replay and original record times stay distinct', () => {
  const html = renderResearchExecution(report(execution({
    readiness: 'PAPER_TEAM_MINUTE_SOURCE_NOT_READY',
    limitations: ['LIMITED_ANALYSIS_ONLY', 'NO_TRADING_OR_HOLD_QUALIFICATION', 'FUTURE_UNMAPPED_REASON'],
    rounds: [round({ status: 'LIMITED_ANALYSIS_WAITING', run_status: null,
      record_status: 'NOT_RUN', reason_code: 'TEAM_RESEARCH_LIMITED_ANALYSIS',
      error: 'BACKTEST_RESEARCH_RECORD_READ_FAILED', five_role_execution_completed: false,
      replay_at: '2024-05-06T09:31:00+08:00', created_at: '2026-10-27T16:00:00+08:00',
      completed_at: '2026-10-27T16:00:08+08:00', roles: [],
      limitations: ['BACKTEST_RESEARCH_RUN_NOT_RECORDED', 'BACKTEST_RESEARCH_RUN_RECORD_MISSING',
        'BACKTEST_RESEARCH_RUN_BINDING_MISMATCH', 'BACKTEST_RESEARCH_ROLE_RECORDS_MISSING',
        'BACKTEST_RESEARCH_RECORD_STORE_UNAVAILABLE', 'NOT_FULL_FIVE_ROLE_RESEARCH',
        'PAPER_TEAM_CAPACITY_NOT_QUALIFIED'],
    })],
  })));
  assert.match(html, /有限分析等待（LIMITED_ANALYSIS_WAITING）/);
  assert.match(html, /团队分钟行情来源未就绪（PAPER_TEAM_MINUTE_SOURCE_NOT_READY）/);
  assert.match(html, /本轮为有限分析，未形成可执行交易决策（TEAM_RESEARCH_LIMITED_ANALYSIS）/);
  assert.match(html, /团队记录读取失败（BACKTEST_RESEARCH_RECORD_READ_FAILED）/);
  assert.match(html, /仅供有限分析（LIMITED_ANALYSIS_ONLY）/);
  assert.match(html, /不具备交易或 HOLD 决策资格（NO_TRADING_OR_HOLD_QUALIFICATION）/);
  assert.match(html, /团队运行记录与本轮标识不一致（BACKTEST_RESEARCH_RUN_BINDING_MISMATCH）/);
  assert.match(html, /团队角色记录缺失（BACKTEST_RESEARCH_ROLE_RECORDS_MISSING）/);
  assert.match(html, /团队记录存储不可用（BACKTEST_RESEARCH_RECORD_STORE_UNAVAILABLE）/);
  assert.match(html, /非完整五角色研究（NOT_FULL_FIVE_ROLE_RESEARCH）/);
  assert.match(html, /团队模型容量资格未确认（PAPER_TEAM_CAPACITY_NOT_QUALIFIED）/);
  assert.match(html, /；FUTURE_UNMAPPED_REASON。/);
  assert.match(html, /回放时点 2024-05-06T09:31:00\+08:00/);
  const rows = tableRows(html);
  assert.deepEqual(rows.find(row => row[0] === '原记录创建时间'), ['原记录创建时间', '2026-10-27T16:00:00+08:00']);
  assert.deepEqual(rows.find(row => row[0] === '原记录完成时间'), ['原记录完成时间', '2026-10-27T16:00:08+08:00']);
  assert.doesNotMatch(html, /完整五角色执行：是/);
});
