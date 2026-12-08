// The daily (D-007/D-012) session contract, and the ticket's use of it.
//
// The bound workbench now publishes one of two envelopes: the original
// intraday session list, or the daily next-open contract.  Only the second is
// a *verified contract* rather than a clock window, so:
//
//   1. the advisor must recognise it exactly -- a wrong bar granularity, a
//      high/low-touch price rule, a dropped field or a forged ``sessions``
//      list stays unknown and is never re-read as intraday minutes;
//   2. a verified daily answer never reports `open` from the browser clock:
//      the contract names the price an order would be judged against, not
//      whether the ledger accepts one right now;
//   3. the ticket shows one disabled empty-value phase option in daily mode,
//      so no operator can submit -- or be told -- an intraday phase name.
//
// The intraday path keeps its old shape: one compatibility case below pins it.

import assert from 'node:assert/strict';
import fs from 'node:fs';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);
function read(relative) {
  return fs.readFileSync(new URL(relative, staticRoot), 'utf8');
}

const { sessionAdvisor } = await import(new URL('js/session-window.js', staticRoot));

// The exact envelope paper_bootstrap.execution_timing_envelope() publishes for
// a bound daily policy (policy paper-default-policy/10).  Copied field for
// field so a drift between server and UI fails here first.
const DAILY = {
  policy_id: 'NEXT_TRADING_DAY_DAILY_OPEN@1',
  timezone: 'Asia/Shanghai',
  decision_day_rule: 'EARLIER_TRADING_DAY',
  decision_not_before: '15:35:00',
  price_time: '09:30:00',
  confirmation_rule: 'FIRST_QUALIFIED_COMPLETE_TARGET_DAY_BAR',
  bar_interval: '1d',
  price_rule: 'TARGET_DAY_OPEN_IF_LIMIT_ALLOWS',
  missing_bar_behavior: 'AWAIT_EVIDENCE_KEEP_RESERVATIONS_NOTIFY',
  remaining_behavior: 'END_AFTER_FIRST_COMPLETE_BAR_RELEASE_RESERVATIONS',
  cancellation_rule: 'BEFORE_TARGET_DAY_OPEN_ONLY',
  exchange_queue_priority_claim: 'NONE',
  last_acceptable_instant: 'TARGET_TRADING_DAY_OPEN_EXCLUSIVE',
  source: 'BOUND_POLICY_MANIFEST',
};

const INTRADAY = {
  policy_id: 'INTRADAY_QUALIFIED_MARKET_EVENT@1',
  timezone: 'Asia/Shanghai',
  sessions: [
    { start: '09:30:00', end: '11:30:00' },
    { start: '13:00:00', end: '15:00:00' },
  ],
  last_acceptable_instant: 'exclusive_session_end',
  source: 'BOUND_POLICY_MANIFEST',
};

// Different browser clocks -- morning, mid-afternoon, after hours, weekend.
const at = (iso) => new Date(iso);
const CLOCKS = [
  '2026-11-04T01:00:00Z',  // 09:00 Asia/Shanghai, before the open
  '2026-11-04T02:30:00Z',  // 10:30, inside an intraday session
  '2026-11-04T08:00:00Z',  // 16:00, after the close
  '2026-11-08T06:00:00Z',  // Sunday
];

let exitCode = 0;
try {
  // -------------------------------------------------------------------------
  // 1. A complete daily envelope is a verified contract at *every* browser
  //    time: known, daily mode, and open stays null -- the clock never makes
  //    it "tradable".
  // -------------------------------------------------------------------------
  for (const iso of CLOCKS) {
    const advisor = sessionAdvisor(DAILY, at(iso));
    assert.equal(advisor.known, true, iso + ': the daily contract is published');
    assert.equal(advisor.mode, 'DAILY_OPEN', iso + ': marked as the verified daily contract');
    assert.equal(advisor.open, null, iso + ': open is unknown regardless of the browser clock');
    assert.deepEqual(advisor.sessions, [], iso + ': a daily contract declares no session list');
    assert.match(advisor.text, /参考价为目标交易日开盘价（09:30，Asia\/Shanghai）/,
      iso + ': the daily open reference price is stated');
    assert.match(advisor.text, /完整目标日日线后确认一次/, iso + ': confirmation after one complete bar');
    assert.match(advisor.text, /未成交剩余结束并释放预留/, iso + ': the remainder ends and reservations release');
    assert.match(advisor.text, /缺日线时保留资金与持仓预留并告警/, iso + ': a missing bar keeps reservations and warns');
    assert.match(advisor.hint, /不主张交易所队列优先级（非真实开盘队列）/, iso + ': no real queue claim');
    assert.match(advisor.hint, /当前开闭状态未知/, iso + ': the open state is never invented');
  }

  // -------------------------------------------------------------------------
  // 2. Wrong granularity, a high/low-touch price rule, a missing field, or a
  //    forged sessions list are all *daily-shaped but invalid*: unknown, and
  //    never a fallback intraday window.
  // -------------------------------------------------------------------------
  const badDaily = [
    ['wrong granularity', { ...DAILY, bar_interval: '5m' }],
    ['high/low touch price rule', { ...DAILY, price_rule: 'HIGH_LOW_TOUCH' }],
    ['missing field', Object.fromEntries(Object.entries(DAILY).filter(([key]) => key !== 'source'))],
    ['forged sessions', { ...DAILY, sessions: INTRADAY.sessions }],
    ['daily id, intraday fields only', { policy_id: DAILY.policy_id }],
  ];
  for (const [label, envelope] of badDaily) {
    const advisor = sessionAdvisor(envelope, at(CLOCKS[1]));
    assert.equal(advisor.known, false, label + ': an invalid daily contract is unknown');
    assert.equal(advisor.open, null, label + ': unknown is not open and not closed');
    assert.equal(advisor.mode, undefined, label + ': unverified means no daily mode');
    assert.match(advisor.text, /日线执行合同字段缺失或与绑定策略不一致，未按分钟时段解释/,
      label + ': the refusal names the daily contract, not a minute window');
    assert.doesNotMatch(advisor.text, /本账户公布的交易时段|本账户仅在这些时段内/,
      label + ': never falls back to the intraday session wording');
  }

  // -------------------------------------------------------------------------
  // 3. An envelope without sessions is *minute-path* unknown, not daily: the
  //    intraday shape keeps its own wording, and a sessionless intraday
  //    payload is never promoted to the daily contract.
  // -------------------------------------------------------------------------
  const noSessions = sessionAdvisor({ ...INTRADAY, sessions: undefined }, at(CLOCKS[1]));
  assert.equal(noSessions.known, false, 'no sessions means the intraday window is unknown');
  assert.equal(noSessions.open, null);
  assert.equal(noSessions.mode, undefined, 'a sessionless intraday payload is not daily mode');
  assert.match(noSessions.text, /账户策略未声明可解析的盘中时段/,
    'it stays on the minute/intraday wording');

  // -------------------------------------------------------------------------
  // 4. The ticket renders exactly one disabled empty-value phase option in
  //    verified daily mode: no auction/after-hours names, no "continuous"
  //    mislabel, DOM id and empty-value request untouched.
  // -------------------------------------------------------------------------
  globalThis.crypto ??= { randomUUID: () => 'controlled-key' };
  globalThis.window = {
    location: { hash: '#/ledger' },
    __AQN_TOKEN: 'controlled-token',
    addEventListener() {},
    confirm() { return true; },
  };
  globalThis.document = {
    getElementById() { return null; },
    querySelectorAll() { return []; },
    addEventListener() {},
  };
  const { orderTicket } = await import(new URL('js/views/ledger.js', staticRoot));

  const stateWith = (executionTiming, ledgerCapability) => ({
    stage: 'ENGINEERING_VALIDATION',
    execution_timing: executionTiming,
    runtime: {
      ledger_capability: ledgerCapability,
      ledger: {
        account_id: 'controlled-account',
        version: 1,
        cash: '100000.00',
        initial_cash: '100000.00',
        lots: [],
        orders: {},
        events: [],
        new_enabled: false,
      },
    },
  });

  const phaseBlock = (html) => {
    const match = /<select id="t-order-phase"[\s\S]*?<\/select>/.exec(html);
    assert.ok(match, 'the phase select keeps its DOM id');
    return match[0];
  };

  const dailyHtml = orderTicket(stateWith(DAILY, true));
  const dailyPhase = phaseBlock(dailyHtml);
  assert.match(dailyPhase, /<option value="" selected disabled>日线：次交易日开盘价模拟<\/option>/,
    'daily mode offers only one disabled empty-value option, named for the daily contract');
  assert.doesNotMatch(dailyPhase, /OPEN_AUCTION|CLOSE_AUCTION|FIXED_PRICE_MATCH/,
    'no intraday phase value is offered in daily mode');
  assert.doesNotMatch(dailyPhase, /连续竞价|开盘集合竞价|收盘集合竞价|盘后固定价格/,
    'daily mode never names an intraday phase to the operator');
  assert.match(dailyPhase, /disabled/, 'the daily phase control cannot be changed');
  assert.match(dailyHtml, /限价在提交前确认；是否允许以目标交易日开盘价判定/,
    'the daily limit hint confirms before submission and judges at the target-day open');
  assert.match(dailyHtml, /不支持日内高低价触及。留空时由后台按已核验日线参考价生成保护限价/,
    'no intraday high/low touch, no unimplemented auto pricing');
  assert.doesNotMatch(dailyHtml, /0\.5%|留空自动取价/,
    'the intraday protection-price hint stays out of daily mode');
  assert.match(dailyHtml, /session-hint/, 'the verified contract text is shown through the session hint');

  // A daily envelope must not open runtime control on its own: capability is
  // still the only thing that enables the submit button.
  const lockedHtml = orderTicket(stateWith(DAILY, false));
  assert.match(lockedHtml, /data-act="submit-order" disabled/,
    'daily mode does not bypass runtime capability');

  // -------------------------------------------------------------------------
  // 5. One intraday compatibility case: the original four options, the
  //    original 0.5% hint, and no daily mode marker.
  // -------------------------------------------------------------------------
  const intradayHtml = orderTicket(stateWith(INTRADAY, true));
  const intradayPhase = phaseBlock(intradayHtml);
  assert.match(intradayPhase, /<option value=""[^>]*>连续竞价（原路径）<\/option>/);
  assert.match(intradayPhase, /value="OPEN_AUCTION"/);
  assert.match(intradayPhase, /value="CLOSE_AUCTION"/);
  assert.match(intradayPhase, /value="FIXED_PRICE_MATCH"/);
  assert.match(intradayPhase, /开盘集合竞价/);
  assert.match(intradayHtml, /0\.5%/, 'the intraday protection-price hint is unchanged');
  const intradayAdvisor = sessionAdvisor(INTRADAY, at('2026-11-04T02:30:00Z'));
  assert.equal(intradayAdvisor.mode, undefined, 'the intraday answer keeps its old shape');
  assert.notEqual(intradayAdvisor.open, null, 'the intraday answer still reports a clock reading');

  // -------------------------------------------------------------------------
  // 6. Source-level: the submit handler still requests the owner preview and
  //    sends the phase only when non-empty -- daily mode therefore posts the
  //    original empty-value request, and nothing skips user confirmation.
  // -------------------------------------------------------------------------
  const ledgerSource = read('js/views/ledger.js');
  const submitSource = ledgerSource.split("async 'submit-order'(root,trigger)")[1]
    .split("async 'cancel-order'")[0];
  assert.match(submitSource, /previewAndConfirmManualOrder\('SUBMIT'/,
    'the owner preview and explicit confirmation flow is untouched');
  assert.match(submitSource, /\.\.\.\(phaseId \? \{ phase_id: phaseId \} : \{\}\)/,
    'an empty phase is still omitted from the request');
  assert.doesNotMatch(submitSource, /submitManualOrder\(/,
    'nothing bypasses the preview and confirmation');
} catch (error) {
  console.error(error);
  exitCode = 1;
}

if (exitCode === 0) {
  console.log('daily session window: exact daily contract, unknown-on-bad-envelope, open stays null, daily phase option, intraday compatibility passed');
}
process.exit(exitCode);
