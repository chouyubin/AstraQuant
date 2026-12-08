import test from 'node:test';
import assert from 'node:assert/strict';
import { renderStrategySummary } from '../src/aq_next/static/js/strategy-summary.js';

test('unavailable reference source shows unknown coverage and counts', () => {
  const summary = baseSummary();
  summary.order_source_references = {
    status:'UNAVAILABLE', rows:[], coverage:{status:'UNKNOWN', qualified_references:null, unknown_orders:null},
  };
  const html = renderStrategySummary(summary);
  assert.match(html, /来源不可用，无法判断此区间的订单引用/);
  assert.match(html, /覆盖：未知/);
  assert.match(html, /已引用 未知 条 · 未知 未知 条/);
  assert.doesNotMatch(html, /已引用 0 条/);
});

function baseSummary() {
  return {
    summary_id: 'STRATSUM-attribution-ui',
    account_id: 'account-attribution-ui',
    status: 'PARTIAL',
    period: {start_date: '2026-10-01', end_date: '2026-10-02', date_basis: 'ASIA_SHANGHAI'},
    generated_at: '2026-10-02T10:00:00+08:00',
    metrics: {orders: {}, fills: {}, actual_fees: {}, realized_pnl: {}},
    position_changes: {status: 'TRADE_FLOW_ONLY', by_instrument: {}},
    strategy_groups: [],
    research_deviation: {
      status: 'UNAVAILABLE',
      causal_attribution: 'NOT_PROVEN',
      method: 'EXACT_STRATEGY_VERSION_AND_INSTRUMENT_SIDE_AGGREGATES',
      note: null,
      by_strategy_version: [],
    },
    return_pct: {value: null, status: 'UNAVAILABLE', reason: 'OWNER_NOT_BOUND'},
    max_drawdown_pct: {value: null, status: 'UNAVAILABLE', reason: 'OWNER_NOT_BOUND'},
    sources: [],
    source_digest: 'a'.repeat(64),
    missing: [],
    advice: {status: 'NOT_REQUESTED', authority: 'ADVISORY_ONLY', suggestions: []},
    authority: 'READ_ONLY_FINANCIAL_STRATEGY_AND_RISK',
  };
}

test('known source references and unknown reasons render escaped and never as profit causality', () => {
  const summary = baseSummary();
  summary.order_source_references = {
    schema_id: 'AQN-STRATEGY-SUMMARY-SOURCE-REFERENCE/1',
    status: 'QUALIFIED_SOURCE_REFERENCES',
    boundary: 'SOURCE_REFERENCE_ONLY_NOT_ADVICE_CAUSALITY_NOT_HISTORICAL_RISK_APPROVAL_NOT_CURRENT_EXECUTION_ELIGIBILITY',
    causal_attribution: 'NOT_PROVEN',
    historical_risk_upgraded: false,
    rows: [
      {
        status: 'SOURCE_REFERENCE_QUALIFIED',
        reason: null,
        evidence_type: 'RISK_ADMISSION_ROUND_KEY',
        order_id: 'O-<script>alert(1)</script>',
        round_key: 'task-<b>',
        run: {run_id: 'run-1', task_id: 'task-<b>', result_id: 'result-1'},
        binding: {binding_hash: 'c'.repeat(64)},
      },
      {
        status: 'UNKNOWN',
        reason: 'TEAM_RESULT_MISMATCH',
        evidence_type: 'HISTORICAL_SOURCE_ONLY_PROOF',
        order_id: 'O-legacy',
        run: null,
      },
    ],
    coverage: {
      orders_in_range: 2,
      orders_with_round_binding: 1,
      qualified_references: 1,
      unknown_orders: 1,
      runs_considered: 1,
      ledger_scan_truncated: false,
      report_scan_truncated: false,
      status: 'COMPLETE',
    },
  };

  const html = renderStrategySummary(summary);

  assert.equal(html.includes('<script>'), false);
  assert.match(html, /O-&lt;script&gt;alert\(1\)&lt;\/script&gt;/);
  assert.match(html, /task-&lt;b&gt;/);
  assert.match(html, /TEAM_RESULT_MISMATCH/);
  assert.match(html, /run-1/);
  assert.match(html, /result-1/);
  assert.match(html, /已引用 1 条/);
  assert.match(html, /未知 1 条/);
  assert.match(html, /不表示盈利因果、历史风控批准或当前执行资格/);
  assert.match(html, /NOT_PROVEN/);
});

test('older reports without source-reference facts state that the field is absent', () => {
  const html = renderStrategySummary(baseSummary());
  assert.match(html, /旧报告未提供该字段/);
  assert.doesNotMatch(html, /已引用轮次/);
});
