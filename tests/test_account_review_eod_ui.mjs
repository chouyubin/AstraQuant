import assert from 'node:assert/strict';
import test from 'node:test';
import { renderAccountReview } from '../src/aq_next/static/js/account-review.js';

const baseReport = () => ({
  review_id: 'AR-eod',
  account_id: 'account-a',
  date: '2026-10-18',
  generated_at: '2026-10-19T10:00:00+08:00',
  revision: 1,
  status: 'PARTIAL',
  sections: {
    orders_and_fills: {order_count: 0, fill_count: 0, fees: {value: null, status: 'UNAVAILABLE'}},
    judgment_and_deviations: {status: 'NOT_CONFIGURED'},
    positions: {time_basis: 'GENERATION_TIME_SNAPSHOT'},
  },
  sources: [],
  missing: [],
});

test('invalid historical lot projection stays unknown instead of claiming a verified position', () => {
  for (const status of ['KNOWN', 'PARTIAL']) {
    const report = baseReport();
    report.sections.positions.historical_end_of_day = {status, lots: null};
    const html = renderAccountReview(report);
    assert.match(html, /历史日终持仓：未知/);
    assert.match(html, /历史持仓明细缺失或格式不正确/);
    assert.doesNotMatch(html, /历史日终持仓：已验证/);
  }
});

test('daily closing observation shows actual receipt and confirmation times separately', () => {
  const report = baseReport();
  report.sections.positions.historical_end_of_day = {
    status:'KNOWN', trading_day:'2026-10-18', as_of:'2026-10-18T15:10:00+08:00', lots:[],
    daily_close:{contract_id:'AQN-PAPER-DAILY-CLOSE-NAV/1',
      source_received_at:{'CN.SH.600000':'2026-10-18T15:06:00+08:00'},
      latest_confirmation_at:'2026-10-18T15:07:00+08:00'},
  };
  const html = renderAccountReview(report);
  assert.match(html, /日线日终基准/);
  assert.match(html, /实际数据接收 CN.SH.600000: 2026-10-18T15:06:00\+08:00/);
  assert.match(html, /最近成交确认 2026-10-18T15:07:00\+08:00/);
  assert.match(html, /交易日 2026-10-18/);
});

test('renderer separates verified historical EOD from the generation-time current snapshot', () => {
  const report = baseReport();
  report.sections.positions = {
    time_basis: 'GENERATION_TIME_SNAPSHOT',
    current: [{instrument_id: 'CN.SH.600001', quantity: 55, cost: '550.00', sellable_date: '2026-10-19'}],
    historical_end_of_day: {
      status: 'KNOWN',
      reason: null,
      trading_day: '2026-10-18',
      as_of: '2026-10-18T07:01:00+00:00',
      source: 'QUALIFIED_LEDGER_VALUATION',
      ledger_version: 42,
      observation_digest: 'f'.repeat(64),
      lots: [{instrument_id: '<script>bad</script>', quantity: 100, cost: '1000.00', sellable_date: '2026-10-19', order_id: 'lot-1'}],
      lot_count: 1,
      returned_lot_count: 1,
      truncated: false,
      time_basis: 'QUALIFIED_STORED_END_OF_DAY_OBSERVATION',
    },
  };
  const html = renderAccountReview(report);

  assert.match(html, /历史日终持仓：已验证，1 笔/);
  assert.match(html, /当前快照（生成报告时）：1 笔持仓/);
  assert.match(html, /不能作为历史日终持仓/);
  assert.match(html, /交易日 2026-10-18/);
  assert.match(html, /来源 QUALIFIED_LEDGER_VALUATION/);
  assert.match(html, /账本版本 42/);
  assert.match(html, /观察 digest f{64}/);
  assert.match(html, /&lt;script&gt;bad&lt;\/script&gt;/);
  assert.doesNotMatch(html, /<script>bad/);
});

test('renderer marks bounded historical lots PARTIAL and preserves a true empty observation', () => {
  const partial = baseReport();
  partial.sections.positions = {
    time_basis: 'GENERATION_TIME_SNAPSHOT',
    current: [],
    historical_end_of_day: {
      status: 'PARTIAL',
      reason: 'HISTORICAL_POSITION_PROJECTION_TRUNCATED',
      trading_day: '2026-10-18',
      as_of: '2026-10-18T07:01:00+00:00',
      source: 'QUALIFIED_LEDGER_VALUATION',
      ledger_version: 7,
      observation_digest: 'a'.repeat(64),
      lots: [{instrument_id: 'CN.SH.600000', quantity: 100}],
      lot_count: 3,
      returned_lot_count: 1,
      truncated: true,
      time_basis: 'QUALIFIED_STORED_END_OF_DAY_OBSERVATION',
    },
  };
  const partialHtml = renderAccountReview(partial);
  assert.match(partialHtml, /已验证但仅展示 1 \/ 3 笔（PARTIAL）/);
  assert.match(partialHtml, /持仓数量超过显示界限/);
  assert.match(partialHtml, /当前快照为空仓（0 笔）/);

  const empty = baseReport();
  empty.sections.positions = {
    time_basis: 'GENERATION_TIME_SNAPSHOT',
    current: null,
    historical_end_of_day: {
      status: 'KNOWN',
      reason: null,
      trading_day: '2026-10-18',
      as_of: '2026-10-18T07:01:00+00:00',
      source: 'QUALIFIED_LEDGER_VALUATION',
      ledger_version: 8,
      observation_digest: 'b'.repeat(64),
      lots: [],
      lot_count: 0,
      returned_lot_count: 0,
      truncated: false,
      time_basis: 'QUALIFIED_STORED_END_OF_DAY_OBSERVATION',
    },
  };
  const emptyHtml = renderAccountReview(empty);
  assert.match(emptyHtml, /历史日终持仓：已验证，0 笔/);
  assert.match(emptyHtml, /已验证观察为空仓（0 笔）/);
  assert.match(emptyHtml, /当前快照（生成报告时）：不可用/);
});

test('renderer shows precise unknown and unavailable reasons without leaking raw markup', () => {
  const unknown = baseReport();
  unknown.sections.positions.historical_end_of_day = {
    status: 'UNKNOWN',
    reason: '<img src=x onerror=alert(1)>',
    trading_day: '2026-10-18',
    lots: null,
  };
  const unknownHtml = renderAccountReview(unknown);
  assert.match(unknownHtml, /历史日终持仓：未知/);
  assert.match(unknownHtml, /服务返回：&lt;img src=x/);
  assert.doesNotMatch(unknownHtml, /<img src=x/);

  const unavailable = baseReport();
  unavailable.sections.positions.historical_end_of_day = {
    status: 'UNAVAILABLE',
    reason: 'DAILY_NAV_STORE_FILE_MISSING',
    trading_day: '2026-10-18',
    lots: null,
  };
  assert.match(renderAccountReview(unavailable), /历史日终持仓：不可用；原始日终观察库文件不存在/);

  const legacy = baseReport();
  legacy.missing = [{source: 'PaperLedgerStore', reason: '<script>old</script>'}];
  const legacyHtml = renderAccountReview(legacy);
  assert.match(legacyHtml, /旧报告未绑定历史日终持仓观察所有者/);
  assert.match(legacyHtml, /不能作为历史日终持仓/);
  assert.match(legacyHtml, /&lt;script&gt;old&lt;\/script&gt;/);
  assert.doesNotMatch(legacyHtml, /<script>old/);
});
