import assert from 'node:assert/strict';
import test from 'node:test';
import { renderHistorySourceChain, serializeBacktestReport } from '../src/aq_next/static/js/backtest-report-export.js';

const REPORT = {
  backtest_id: 'bt-20261001T120000Z-1a2b3c4d',
  request_key: 'btreq-0123456789abcdef',
  evidence_label: 'CONTROLLED/REPLAY',
  report_path: 'data/backtest/bt-20261001T120000Z-1a2b3c4d/reports/report-bt-20261001T120000Z-1a2b3c4d.json',
  period: { start_date: '2026-06-01', end_date: '2026-09-30' },
  initial_cash: 1000000.5,
  final_equity: 1032154.32,
  return_pct: 3.2154,
  daily_equity: [
    { date: '2026-06-01', equity: 1000000.5, cash: 1000000.5 },
    { date: '2026-06-02', equity: 1001234.56, cash: 900123.46 },
  ],
  orders: [{ order_id: 'ord-0001', instrument_id: '600519.SH', side: 'BUY', state: 'FILLED' }],
  fills: [{ order_id: 'ord-0001', price: 1500, quantity: 100 }],
  fees: { commission: 15, stamp_duty: 0, transfer_fee: 0.12 },
  decisions: [{
    date: '2026-06-01', symbol: '600519.SH', action: 'BUY',
    snapshot_id: 'snap-0001', knowledge_cutoff: '2026-06-01T15:00:00+08:00', provider_id: 'EFINANCE',
  }],
  coverage: [{ symbol: '600519.SH', first_date: '2026-06-01', last_date: '2026-09-30' }],
  data_gap: [{ symbol: '000001.SZ', date: '2026-08-03', reason: 'NO_EVENT_CANDIDATE' }],
  discarded_after_stop: 2,
  finished_at: '2026-10-01T12:00:00Z',
  provider_id: 'EFINANCE',
};

test('serializes the exact controlled replay report and round-trips without projection', () => {
  const serialized = serializeBacktestReport(REPORT);
  assert.equal(serialized, JSON.stringify(REPORT, null, 2));

  const decoded = JSON.parse(serialized);
  assert.deepEqual(Object.keys(decoded), Object.keys(REPORT));
  assert.deepEqual(decoded, REPORT);
  assert.equal(decoded.evidence_label, 'CONTROLLED/REPLAY');
  assert.deepEqual(decoded.orders, REPORT.orders);
  assert.deepEqual(decoded.fills, REPORT.fills);
  assert.deepEqual(decoded.fees, REPORT.fees);
});

function tableBodies(html) {
  return [...html.matchAll(/<tbody>([\s\S]*?)<\/tbody>/g)].map(([, body]) =>
    [...body.matchAll(/<tr>([\s\S]*?)<\/tr>/g)].map(([, row]) =>
      [...row.matchAll(/<td>([\s\S]*?)<\/td>/g)].map(([, cell]) => cell)));
}

function resolution(sourceChain = {}, fields = {}) {
  return { symbol: '600519.SH', adjustment: 'raw', source_chain: sourceChain, ...fields };
}

test('history renderer preserves security, adjustment and attempt order while distinguishing configured and blocked sources', () => {
  const html = renderHistorySourceChain({
    provider_id: 'LEGACY_PROVIDER_NOT_ACTUAL_CHAIN',
    history_source_chain: [
      resolution({
        primary_provider_id: 'IFIND',
        configured_fallback_provider_ids: ['TUSHARE', 'EFINANCE', 'AKSHARE'],
        attempts: [
          { provider_id: 'IFIND', outcome: 'ERROR', error_code: 'HISTORY_UNAVAILABLE', row_count: 0, merged_row_count: 0, gap_dates: ['2026-06-01'] },
          { provider_id: 'TUSHARE', outcome: 'PARTIAL', error_code: 'BACKTEST_DATA_GAP', row_count: 11, merged_row_count: 7, gap_dates: ['2026-06-02'] },
          { provider_id: 'EFINANCE', outcome: 'SUCCESS', error_code: null, row_count: 4, merged_row_count: 4, gap_dates: [] },
        ],
        blocked_sources: [{ provider_id: 'AKSHARE', code: 'CREDENTIAL_REQUIRED' }],
      }, { symbol: '900001.SZ', adjustment: 'qfq' }),
      resolution({}, { symbol: '900001.SZ', adjustment: 'raw' }),
      resolution({}, { symbol: '000001.SH', adjustment: 'raw' }),
    ],
  });
  const summaries = [...html.matchAll(/<summary>(.*?)<\/summary>/g)]
    .map(([, summary]) => summary).filter((summary) => summary.includes(' / '));
  assert.deepEqual(summaries, [
    '900001.SZ / qfq（前复权研究价格）',
    '900001.SZ / raw（不复权）',
    '000001.SH / raw（不复权）',
  ]);
  assert.match(html, /配置主来源：IFIND；配置备用顺序：TUSHARE → EFINANCE → AKSHARE/);
  const [attempts, blocked] = tableBodies(html);
  assert.deepEqual(attempts.map((row) => row.slice(0, 2)), [['1', 'IFIND'], ['2', 'TUSHARE'], ['3', 'EFINANCE']]);
  assert.match(attempts[1][2], /PARTIAL/);
  assert.deepEqual(attempts[1].slice(3, 6), ['BACKTEST_DATA_GAP', '11', '7']);
  assert.match(attempts[1][6], /2026-06-02/);
  assert.equal(attempts[2][3], '无', 'an explicit null error differs from an omitted diagnostic');
  assert.deepEqual(blocked, [['AKSHARE', 'CREDENTIAL_REQUIRED']]);
  assert.match(html, /未就绪备用（未列为实际成功来源）/);
  assert.match(html, /本次尝试缺口日期/);
  assert.match(html, /各次尝试的缺口不等于最终缺口/);
  assert.match(html, /此处不改变 Paper 资格/);
  assert.doesNotMatch(html, /LEGACY_PROVIDER_NOT_ACTUAL_CHAIN|已获 Paper|授予 Paper/);
});

test('history renderer distinguishes absent and empty chains and never converts unknown counts into zero', () => {
  for (const report of [null, undefined, {}, { provider_id: 'LEGACY_ONLY' }, { history_source_chain: null }]) {
    const html = renderHistorySourceChain(report);
    assert.match(html, /未提供逐证券历史来源记录/);
    assert.doesNotMatch(html, /LEGACY_ONLY|<tbody>/);
  }
  assert.match(renderHistorySourceChain({ history_source_chain: [] }), /尚无逐证券历史来源记录/);
  const unknownCounts = [null, undefined, '12', NaN, Infinity, -1, 2.5, Number.MAX_SAFE_INTEGER + 1];
  const html = renderHistorySourceChain({ history_source_chain: [resolution({
    attempts: [
      ...unknownCounts.map((value) => ({ provider_id: 'UNKNOWN_COUNT', row_count: value, merged_row_count: value })),
      { provider_id: 'KNOWN_ZERO', row_count: 0, merged_row_count: 0 },
    ],
  })] });
  const rows = tableBodies(html)[0];
  for (const row of rows.slice(0, -1)) {
    assert.deepEqual(row.slice(4, 6), ['未知', '未知']);
    assert.equal(row[3], '未提供', 'missing diagnostic cannot be promoted to a successful result');
    assert.equal(row[6], '未提供', 'missing dates cannot mean an empty gap list');
  }
  assert.deepEqual(rows.at(-1).slice(4, 6), ['0', '0']);
});

test('history renderer displays provider-specific units and separate research adjustment method, dates and failure', () => {
  const html = renderHistorySourceChain({ history_source_chain: [resolution({
    normalized_units: {
      TUSHARE: { price: 'CNY_PER_SHARE', volume: 'SHARES', amount: 'CNY' },
      EFINANCE: { price: 'REPORTED_PRICE_UNIT', volume: 'REPORTED_VOLUME_UNIT', amount: null },
    },
  }, {
    adjustment: 'qfq',
    research_adjustment: {
      method: 'TUSHARE_POINT_IN_TIME_RAW_FACTORS', provider_id: 'TUSHARE', dates: ['2026-06-01', '2026-06-03'],
    },
    adjustment_error: 'TUSHARE_ADJUSTMENT_FACTOR_MISSING',
  })] });
  assert.deepEqual(tableBodies(html)[0], [
    ['TUSHARE', 'CNY_PER_SHARE', 'SHARES', 'CNY'],
    ['EFINANCE', 'REPORTED_PRICE_UNIT', 'REPORTED_VOLUME_UNIT', '未提供'],
  ]);
  assert.match(html, /来源标准化单位（报告记录）/);
  assert.match(html, /研究复权<\/h4>[\s\S]*来源：TUSHARE；方法：TUSHARE_POINT_IN_TIME_RAW_FACTORS/);
  assert.match(html, /研究复权日期[\s\S]*2026-06-01、2026-06-03/);
  assert.match(html, /研究复权缺失：TUSHARE_ADJUSTMENT_FACTOR_MISSING/);
});

test('history renderer keeps every attempt-gap and research-adjustment date in expandable disclosures', () => {
  const dates = Array.from({ length: 90 }, (_, index) => new Date(Date.UTC(2026, 0, index + 1)).toISOString().slice(0, 10));
  const researchDates = [...dates].reverse();
  const html = renderHistorySourceChain({ history_source_chain: [resolution({
    attempts: [{ provider_id: 'TUSHARE', gap_dates: dates }],
  }, {
    research_adjustment: { method: 'TUSHARE_POINT_IN_TIME_RAW_FACTORS', provider_id: 'TUSHARE', dates: researchDates },
  })] });
  const attemptDateCell = tableBodies(html)[0][0][6];
  assert.match(attemptDateCell, /<details><summary>查看日期（90 条）<\/summary>/);
  assert.ok(attemptDateCell.includes(dates.join('、')), 'all 90 dates remain in their supplied order');
  assert.ok(html.includes(`<summary>研究复权日期（90 条）</summary><p>${researchDates.join('、')}</p>`));
  assert.doesNotMatch(html, /仅显示前|已截断|省略剩余/);
});

test('history renderer escapes every external text field including provider keys and diagnostic dates', () => {
  const tokens = [
    'symbol', 'adjustment', 'primary', 'fallback', 'attempt-provider', 'outcome', 'error', 'gap-date',
    'blocked-provider', 'blocked-code', 'unit-provider', 'price-unit', 'volume-unit', 'amount-unit',
    'research-method', 'research-provider', 'research-date', 'adjustment-error',
  ];
  const hostile = (token) => `<${token}>&"'`;
  const html = renderHistorySourceChain({ history_source_chain: [resolution({
    primary_provider_id: hostile('primary'),
    configured_fallback_provider_ids: [hostile('fallback')],
    attempts: [{
      provider_id: hostile('attempt-provider'), outcome: hostile('outcome'), error_code: hostile('error'),
      row_count: '<script>not a number</script>', gap_dates: [hostile('gap-date')],
    }],
    blocked_sources: [{ provider_id: hostile('blocked-provider'), code: hostile('blocked-code') }],
    normalized_units: {
      [hostile('unit-provider')]: { price: hostile('price-unit'), volume: hostile('volume-unit'), amount: hostile('amount-unit') },
    },
  }, {
    symbol: hostile('symbol'), adjustment: hostile('adjustment'),
    research_adjustment: { method: hostile('research-method'), provider_id: hostile('research-provider'), dates: [hostile('research-date')] },
    adjustment_error: hostile('adjustment-error'),
  })] });
  for (const token of tokens) {
    assert.ok(html.includes(`&lt;${token}&gt;&amp;&quot;&#39;`), `${token} is rendered as text`);
    assert.ok(!html.includes(hostile(token)), `${token} cannot add markup or attributes`);
  }
  assert.doesNotMatch(html, /<script>/);
  assert.equal(tableBodies(html)[0][0][4], '未知');
});

test('history renderer tolerates malformed nested records without mutation or projecting the exported report', () => {
  const malformed = [
    null, false, 42, 'unknown', [], {},
    resolution(null),
    resolution({ attempts: null, blocked_sources: {}, normalized_units: [] }, { research_adjustment: null, adjustment_error: null }),
    resolution({
      primary_provider_id: {}, configured_fallback_provider_ids: [null, {}, 5],
      attempts: [null, [], false, {}, { gap_dates: [null, {}, 7] }],
      blocked_sources: [null, [], false, {}],
      normalized_units: { TUSHARE: null, EFINANCE: [], AKSHARE: { price: {}, volume: false } },
    }, { research_adjustment: { method: {}, provider_id: null, dates: [null, {}] }, adjustment_error: {} }),
  ];
  const report = { ...REPORT, history_source_chain: malformed, future_provenance_field: { preserve: true } };
  const serializedBefore = serializeBacktestReport(report);
  const freeze = (value) => {
    if (!value || typeof value !== 'object' || Object.isFrozen(value)) return;
    Object.values(value).forEach(freeze);
    Object.freeze(value);
  };
  freeze(report);
  let html;
  assert.doesNotThrow(() => { html = renderHistorySourceChain(report); });
  assert.match(html, /记录无法读取/);
  assert.match(html, /未提供|未知/);
  assert.doesNotMatch(html, /\[object Object\]|undefined|NaN/);
  assert.equal(serializeBacktestReport(report), serializedBefore);
  assert.deepEqual(JSON.parse(serializeBacktestReport(report)), JSON.parse(serializedBefore));
  assert.equal(JSON.parse(serializedBefore).future_provenance_field.preserve, true);
});
