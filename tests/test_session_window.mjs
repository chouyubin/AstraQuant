// The trading-session advisor, and the ticket's use of it.
//
// Background: ``PaperCoordinator._manual_plan`` refuses a manual Paper order
// with ``INTRADAY_SESSION_CLOSED`` unless the trusted clock reading falls
// inside exactly one of the policy's declared sessions.  Nothing in the UI
// said so, and the operator learned the rule by having an order rejected.
//
// The advisor has two jobs, and both are tested here because getting either
// wrong is a silent failure:
//
//   1. report the window the *server* published, without inventing one
//   2. refuse *locally* only when the window is known AND closed -- a wrong
//      "closed" would block a legal order, which is worse than the unclear
//      error this replaces
//
// The browser clock cannot read the trusted clock the ledger judges by, so the
// local refusal is advisory.  Every "should not refuse" case below is
// therefore as important as the "should refuse" one.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';

const staticRoot = new URL('../src/aq_next/static/', import.meta.url);

function read(relative) {
  return fs.readFileSync(new URL(relative, staticRoot), 'utf8');
}

const {
  sessionAdvisor,
  sessionBounds,
  clockMinutes,
  policyLabel,
} = await import(new URL('js/session-window.js', staticRoot));

// The exact envelope the workbench publishes for a bound Paper default policy.
// Copied from a real GET /api/workbench response so the shapes cannot drift.
const ENVELOPE = {
  policy_id: 'INTRADAY_QUALIFIED_MARKET_EVENT@1',
  timezone: 'Asia/Shanghai',
  sessions: [
    { start: '09:30:00', end: '11:30:00' },
    { start: '13:00:00', end: '15:00:00' },
  ],
  last_acceptable_instant: 'exclusive_session_end',
  source: 'BOUND_POLICY_MANIFEST',
};

// A local-time Date, so the comparison is against whatever zone the browser is
// in -- which is the same thing the advisor does.
const at = (hours, minutes, day = 21) => new Date(Date.UTC(2026, 8, day, hours - 8, minutes, 0));
const TRADING_DAYS = ['2026-09-21', '2026-09-22'];

let exitCode = 0;
try {
  // -------------------------------------------------------------------------
  // 1. Clock parsing must fail closed on anything it cannot read.
  // -------------------------------------------------------------------------
  assert.equal(clockMinutes('09:30:00'), 570);
  assert.equal(clockMinutes('09:30'), 570, 'HH:MM is accepted as well as HH:MM:SS');
  assert.equal(clockMinutes('15:00:00'), 900);
  assert.equal(clockMinutes('00:00:00'), 0);
  assert.equal(clockMinutes('24:00:00'), null, 'hour 24 is not a clock time');
  assert.equal(clockMinutes('09:60:00'), null, 'minute 60 is not a clock time');
  assert.equal(clockMinutes('9:30'), null, 'a single-digit hour is not the wire format');
  assert.equal(clockMinutes(''), null);
  assert.equal(clockMinutes(null), null);
  assert.equal(clockMinutes(930), null);

  // A malformed session is dropped rather than clamped.  Clamping would
  // understate the window and could read as "closed" while the ledger accepts.
  assert.deepEqual(
    sessionBounds({ sessions: [{ start: 'nonsense', end: '11:30:00' }] }),
    [],
    'an unparseable session is dropped, not guessed',
  );
  assert.deepEqual(
    sessionBounds({ sessions: [{ start: '11:30:00', end: '09:30:00' }] }),
    [],
    'a reversed session is dropped',
  );
  assert.equal(sessionBounds({ sessions: [{ start: '09:30:00', end: '11:30:00' }] }).length, 1);
  assert.deepEqual(sessionBounds({}), []);
  assert.deepEqual(sessionBounds(null), []);

  // -------------------------------------------------------------------------
  // 2. With no published envelope the answer is "unknown", never "closed".
  //    A workbench that has not published a window is not evidence the window
  //    is shut, and reporting it as shut would block legal orders.
  // -------------------------------------------------------------------------
  for (const absent of [undefined, null, 'x', 42, {}]) {
    const advisor = sessionAdvisor(absent, at(10, 0));
    assert.equal(advisor.known, false, `absent envelope ${JSON.stringify(absent)} must be unknown`);
    assert.equal(advisor.open, null, 'unknown is not "open" and not "closed"');
    assert.match(advisor.text, /交易时段未知/);
  }
  const noSessions = sessionAdvisor({ sessions: [] }, at(10, 0));
  assert.equal(noSessions.known, false, 'an envelope with no readable session is unknown');

  // -------------------------------------------------------------------------
  // 3. Inside a session: known, open, and it names the window it will be
  //    judged against.  The boundary is exclusive at the end, matching
  //    ``start <= lower and upper < end`` in the ledger.
  // -------------------------------------------------------------------------
  const openCases = [
    ['09:29:59', false, 'one second before the open is still closed'],
    ['09:30:00', true, 'the opening instant is inside'],
    ['10:00:00', true, 'the scheduled run time is inside'],
    ['11:29:59', true, 'the last second before the break is inside'],
    ['11:30:00', false, 'the break boundary is outside: the ledger requires upper < end'],
    ['12:00:00', false, 'the lunch break is outside'],
    ['12:59:59', false, 'one second before the afternoon open is outside'],
    ['13:00:00', true, 'the afternoon opening instant is inside'],
    ['14:00:00', true, 'the second scheduled run time is inside'],
    ['14:59:59', true, 'the last second of the day is inside'],
    ['15:00:00', false, 'the close boundary is outside'],
    ['20:00:00', false, 'the evening is outside'],
    ['02:00:00', false, 'the small hours are outside'],
  ];
  for (const [clock, expected, why] of openCases) {
    const [h, m] = clock.split(':').map(Number);
    const advisor = sessionAdvisor(ENVELOPE, at(h, m), TRADING_DAYS);
    assert.equal(advisor.known, true, `${clock}: the window is published`);
    assert.equal(advisor.open, expected, `${clock}: ${why}`);
  }

  const openAdvisor = sessionAdvisor(ENVELOPE, at(10, 0), TRADING_DAYS);
  assert.equal(openAdvisor.window, '09:30–11:30、13:00–15:00',
    'the window is stated in the operator\'s reading order, earliest first');
  assert.match(openAdvisor.text, /09:30–11:30/, 'the text carries the real sessions');
  assert.match(openAdvisor.text, /13:00–15:00/);
  assert.match(openAdvisor.text, /Asia\/Shanghai/, 'the zone is named, not implied');
  assert.match(openAdvisor.hint, /当前处于交易时段内/);
  // The hint must not promise a fill: a session order is still subject to
  // qualified market-event evidence before it fills.
  assert.match(openAdvisor.hint, /可能不立即成交/,
    'being inside the session must not be described as a guaranteed fill');

  const closedAdvisor = sessionAdvisor(ENVELOPE, at(12, 0), TRADING_DAYS);
  assert.match(closedAdvisor.hint, /当前不在交易时段内/);
  assert.match(closedAdvisor.hint, /INTRADAY_SESSION_CLOSED/,
    'the refusal the operator would otherwise meet is named');
  // The advice must name the *nearest* opening.  "Wait until 09:30" at midday
  // would send the operator away for a session they could still trade.
  assert.match(closedAdvisor.hint, /等到 13:00（今日）后重试/,
    'at midday the next opening is the afternoon, not the morning');
  assert.match(sessionAdvisor(ENVELOPE, at(8, 0), TRADING_DAYS).hint, /等到 09:30（今日）后重试/,
    'before the open the next opening is the morning of the same day');
  assert.match(sessionAdvisor(ENVELOPE, at(16, 0), TRADING_DAYS).hint, /等到 2026-09-22 09:30后重试/,
    'after the close the next opening is taken from the bound trading calendar');
  assert.match(sessionAdvisor(ENVELOPE, at(11, 45), TRADING_DAYS).hint, /等到 13:00（今日）后重试/,
    'during the lunch break the next opening is the afternoon');

  // A closed exchange date inside the session clock must still be closed. The
  // next opening date comes from the account's bound calendar, never weekday
  // arithmetic in the browser.
  const holiday = sessionAdvisor(
    ENVELOPE,
    new Date(Date.UTC(2026, 8, 25, 2, 0, 0)),
    ['2026-09-24', '2026-09-28', '2026-09-29'],
  );
  assert.equal(holiday.known, true);
  assert.equal(holiday.open, false, 'a holiday remains closed during the published clock window');
  assert.match(holiday.hint, /今日（2026-09-25）不在账户绑定的交易日历中/);
  assert.match(holiday.hint, /下一交易日为 2026-09-28，等到 09:30 后重试/);

  const expiredCalendar = sessionAdvisor(
    ENVELOPE,
    new Date(Date.UTC(2026, 8, 25, 2, 0, 0)),
    ['2026-09-18', '2026-09-21'],
  );
  assert.equal(expiredCalendar.known, false, 'an expired calendar cannot establish the current date');
  assert.equal(expiredCalendar.open, null, 'an expired calendar is unknown, never falsely closed');
  const malformedCalendar = sessionAdvisor(ENVELOPE, at(10, 0), ['2026-02-30']);
  assert.equal(malformedCalendar.open, null, 'an invalid date does not locally block orders');

  // -------------------------------------------------------------------------
  // 4. An unknown policy id is shown verbatim rather than mistranslated.
  // -------------------------------------------------------------------------
  assert.equal(policyLabel('INTRADAY_QUALIFIED_MARKET_EVENT@1'), '盘中合格市场事件');
  assert.equal(policyLabel('SOME_FUTURE_POLICY@9'), 'SOME_FUTURE_POLICY@9',
    'an unrecognised policy id must not be hidden or guessed at');
  assert.equal(policyLabel(''), '');
  assert.equal(policyLabel(null), '');

  // -------------------------------------------------------------------------
  // 5. The ticket and the handler must both consult the advisor.  Asserted
  //    against the source because both are render/closure-internal, and the
  //    failure being prevented is "someone reverted the wiring".
  // -------------------------------------------------------------------------
  const ledgerSource = read('js/views/ledger.js');
  assert.match(ledgerSource, /import \{ sessionAdvisor \} from '\.\.\/session-window\.js';/,
    'the ledger view must share the advisor rather than reimplement the rule');
  assert.match(ledgerSource, /account_configuration\?\.configuration\?\.schedule\?\.trading_days/,
    'the ticket must use the account-bound trading calendar');
  assert.match(ledgerSource, /const advisor = sessionAdvisorForState\(state\);/,
    'the ticket must render the published window with the bound calendar');
  const submitSource = ledgerSource.split("async 'submit-order'(root,trigger)")[1].split("async 'cancel-order'")[0];
  assert.match(submitSource, /previewAndConfirmManualOrder\('SUBMIT'/,
    'the phase-aware handler must request the owner preview and explicit confirmation');
  assert.match(submitSource, /phase_id: phaseId/,
    'the selected phase must be included in the owner preview request');
  assert.doesNotMatch(submitSource, /submitManualOrder\(/,
    'the SPA must not bypass the preview and confirmation flow');
  assert.doesNotMatch(submitSource, /advisor\.known|advisor\.open/,
    'a continuous-window advisory must not block a legal selected auction or PAF phase');
  const apiSource = read('js/api.js');
  assert.match(apiSource, /post\('\/api\/workbench\/manual_order\/preview'/,
    'the original server owner produces the preview');
  assert.match(apiSource, /post\('\/api\/workbench\/manual_order\/confirm'/,
    'the original server owner receives the confirmation');
  assert.match(ledgerSource, /session-hint/,
    'the ticket must show the hint');
  assert.doesNotMatch(ledgerSource, /'09:30'/,
    'the session times must come from the payload, never be hardcoded in the view');

  // The advisor must not be reachable in a way that could gate the button;
  // a pending unknown confirmation keeps the same-key retry available.
  assert.match(ledgerSource, /data-act="submit-order" \$\{canControl \|\| resolvingUnknown \? '' : 'disabled'\}/,
    'the submit button uses runtime capability or an exact pending retry, never the browser clock');

  // The CSS must not read "unknown" as a warning state.
  const css = read('design-system/single-page.css');
  assert.match(css, /\.session-open \{[\s\S]*?--color-positive/);
  assert.match(css, /\.session-closed \{[\s\S]*?--color-warning/);
  assert.match(css, /\.session-unknown \{[\s\S]*?--color-line-strong/,
    'unknown must be neutral, not styled as a warning');
} catch (error) {
  console.error(error);
  exitCode = 1;
}

if (exitCode === 0) {
  console.log('session window: envelope parsing, open/closed boundaries, unknown-is-not-closed, ticket wiring passed');
}
process.exit(exitCode);
