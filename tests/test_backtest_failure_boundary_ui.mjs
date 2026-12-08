import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
import { renderResearchExecution, serializeBacktestReport, renderHistorySourceChain } from '../src/aq_next/static/js/backtest-report-export.js';

function originalReport() {
  return { backtest_id: 'bt-20261031T060000Z-aaaaaaaa', status: 'COMPLETED', failure_code: null,
    evidence_label: 'CONTROLLED/REPLAY', opaque_extension: { original: [null, 'unchanged'] },
    coverage: { research_execution: { mode: 'FIVE_ROLE_TEAM', readiness: 'NOT_READY',
      completed_team_rounds: 0, model_roles_completed: 0, limitations: ['PAPER_TEAM_CAPACITY_NOT_QUALIFIED'],
      rounds: [{ status: 'FAILED', run_status: 'BLOCKED', record_status: 'RECORDED', error: 'TEAM_ROLE_CAPACITY_UNAVAILABLE',
        team_run_id: 'child-original-team-run', task_id: 'child-original-task', team_binding_hash: 'a'.repeat(64),
        snapshot_id: 'child-snapshot:ref', snapshot_hash: 'b'.repeat(64), result_id: null,
        five_role_execution_completed: false, model_roles_recorded: 0, model_roles_completed: 0,
        reason_code: null, limitations: [], roles: [], usage: { request_ids: ['child-original-request'],
          calls: 0, actual_cost_status: 'UNKNOWN', actual_cost_total: null, actual_cost_currency: null } }],
    } } };
}

test('completed host exposes failed child research immediately and never invents current-account navigation', () => {
  const original = originalReport(); const html = renderResearchExecution(original);
  assert.match(html, /回测流程结束不代表每轮研究成功/);
  assert.match(html, /失败\/阻塞：1 轮/);
  assert.match(html, /原团队角色所需模型容量不可用（TEAM_ROLE_CAPACITY_UNAVAILABLE）/);
  assert.match(html, /这些编号属于本次回放的原始记录/); assert.match(html, /不能据此定位当前账户的研究档案/);
  assert.match(html, /child-original-team-run/); assert.match(html, /child-original-request/);
  assert.match(html, /实际费用<\/td><td>未知/);
  assert.doesNotMatch(html, /archive-locate-team-run|href=|research_archives/);
});

test('failed host with no research projection still displays the original host failure', () => {
  const html = renderResearchExecution({ status: 'FAILED', failure_code: 'ORPHANED_LEASE' });
  assert.match(html, /回测流程状态：失败（FAILED）/);
  assert.match(html, /回测流程原失败码：ORPHANED_LEASE/);
  assert.match(html, /未记录实际研究执行详情/);
  assert.doesNotMatch(html, /完整五角色轮次：0/);
});

test('failed and limited outcomes remain separate and malformed records never imply success', () => {
  const original = originalReport();
  original.coverage.research_execution.rounds.push(
    { status: 'TEAM_RESEARCH_LIMITED_ANALYSIS', run_status: 'LIMITED_ANALYSIS', limitations: ['FINANCIALS_MISSING'], roles: [] },
    { status: 'FAILED', run_status: 'LIMITED_ANALYSIS', reason_code: 'TEAM_RUNTIME_RESEARCH_FAILED', error: '<unsafe>', roles: [] },
    null,
  );
  const html = renderResearchExecution(original);
  assert.match(html, /失败\/阻塞：2 轮；有限\/观察结果：1 轮/);
  assert.match(html, /其余记录不由这两个计数推断为成功/);
  assert.match(html, /&lt;unsafe&gt;/); assert.doesNotMatch(html, /<unsafe>/);
  assert.match(html, /第 4 轮记录无法读取/);
  assert.match(html, /FINANCIALS_MISSING/);
});

test('active and archived History reports label host status without a fabricated COMPLETED fallback', () => {
  const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
  const functions = source.slice(source.indexOf('function btKv('), source.indexOf('function btWireReportExport('));
  const context = vm.createContext({ renderResearchExecution, renderHistorySourceChain,
    escapeHtml: value => String(value ?? '').replace(/</g, '&lt;'),
    minuteReplayReportHtml: () => '', btEvidenceBadge: () => 'CONTROLLED/REPLAY',
    btStatusPill: value => `<span>${value}</span>`, btRunId: null });
  vm.runInContext(functions + '\nglobalThis.render = btReportHtml;', context);
  for (const archived of [false, true]) {
    const html = context.render({ ...originalReport(), failure_code: 'HOST_ORIGINAL_CAUSE' }, { status: 'COMPLETED' }, { archived });
    assert.match(html, /回测流程状态 <span>COMPLETED<\/span>/);
    assert.match(html, /回测流程原失败码：HOST_ORIGINAL_CAUSE/);
    assert.match(html, /失败\/阻塞：1 轮/);
    assert.match(html, /导出本次回测报告 JSON/);
  }
  const unknown = context.render({ backtest_id: 'unknown-state' }, {}, {});
  assert.match(unknown, /回测流程状态 <span>UNKNOWN<\/span>/);
  assert.doesNotMatch(unknown, /<span>COMPLETED<\/span>/);
});

test('display additions do not mutate original failed references or invent projection fields in full JSON', () => {
  const original = originalReport(); const before = JSON.stringify(original);
  renderResearchExecution(original);
  const exported = serializeBacktestReport(original);
  assert.deepEqual(JSON.parse(exported), JSON.parse(before));
  assert.equal(JSON.stringify(original), before);
  assert.equal(JSON.parse(exported).coverage.research_execution.rounds[0].result_id, null);
  assert.equal(JSON.parse(exported).coverage.research_execution.rounds[0].usage.actual_cost_total, null);
  assert.equal(JSON.parse(exported).opaque_extension.original[0], null);
});
