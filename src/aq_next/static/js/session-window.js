// The trading-session advisor shared by both frontends.
//
// ``PaperCoordinator._manual_plan`` refuses a user order with
// ``INTRADAY_SESSION_CLOSED`` unless the trusted clock reading sits inside
// exactly one of the policy's declared sessions.  Until this module existed
// nothing in the UI said so, and the operator only learned the rule by having
// an order rejected.
//
// Two things are deliberately kept apart here:
//
//   * **The window** is a fact the server publishes from the bound policy
//     (``execution_timing``).  It is authoritative and this module never
//     invents it -- an absent envelope means "unknown", never "open".
//   * **"Is it open now"** is derived from the *browser* clock and (when
//     published) the account-bound trading calendar. The handler may decline
//     an obvious closed-window submission to explain the refusal before a
//     write; the Paper ledger remains authoritative for every submitted order.
//
// The names carried by the envelope are the machine's, not the operator's, so
// they are translated for display; an unrecognised policy id is shown verbatim
// rather than guessed at, exactly like ``format.js`` does for reason codes.

const POLICY_LABELS = {
  'INTRADAY_QUALIFIED_MARKET_EVENT@1': '盘中合格市场事件',
  'NEXT_TRADING_DAY_DAILY_OPEN@1': '日线次交易日开盘',
};

export function policyLabel(policyId) {
  if (typeof policyId !== 'string' || !policyId) return '';
  return POLICY_LABELS[policyId] || policyId;
}

// The daily (D-007/D-012) contract the workbench publishes instead of a
// session list.  Where the intraday envelope says *when* the ledger accepts an
// order, this one says *how* a simulated daily-open order is judged: the
// reference price is the target trading day's open, the decision lands on the
// earlier trading day, and only the first qualified complete target-day bar
// confirms it.  ``sessions``/``open``/``ready`` do not exist here on purpose --
// there is no window for a browser clock to compare against, so ``open`` stays
// null no matter what time it is where the operator sits.
const DAILY_POLICY_ID = 'NEXT_TRADING_DAY_DAILY_OPEN@1';

const DAILY_CONTRACT = {
  policy_id: DAILY_POLICY_ID,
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

// Fields the intraday envelope never carries.  Their presence (or the daily
// policy id itself) marks a payload as a daily *claim* even when the values
// are wrong, so a broken daily envelope is rejected as daily instead of being
// quietly re-read as intraday sessions.
const DAILY_MARKER_KEYS = [
  'decision_day_rule', 'decision_not_before', 'price_time', 'confirmation_rule',
  'bar_interval', 'price_rule', 'missing_bar_behavior', 'remaining_behavior',
  'cancellation_rule', 'exchange_queue_priority_claim',
];

function claimsDailyTiming(envelope) {
  if (!envelope || typeof envelope !== 'object') return false;
  if (envelope.policy_id === DAILY_POLICY_ID) return true;
  return DAILY_MARKER_KEYS.some((key) => Object.hasOwn(envelope, key));
}

// Exact key set *and* exact values: the bound manifest is one fixed contract,
// so a partially readable copy is not "close enough" -- it is unknown.  This
// rejects a wrong bar granularity, a high/low-touch price rule, a dropped
// field, or a forged ``sessions`` list (an extra key breaks the key count).
function dailyTimingContract(envelope) {
  const expected = Object.keys(DAILY_CONTRACT);
  if (Object.keys(envelope).length !== expected.length) return null;
  for (const key of expected) {
    if (envelope[key] !== DAILY_CONTRACT[key]) return null;
  }
  return { ...DAILY_CONTRACT };
}

// "09:30:00" -> 570 minutes past midnight.  Returns null for anything that is
// not a plain session clock, so a malformed envelope degrades to "unknown"
// instead of producing a NaN comparison that would silently read as open.
export function clockMinutes(value) {
  if (typeof value !== 'string') return null;
  const match = /^(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(value.trim());
  if (!match) return null;
  const hours = Number(match[1]);
  const minutes = Number(match[2]);
  if (hours > 23 || minutes > 59) return null;
  return hours * 60 + minutes;
}

// Session bounds as comparable minute offsets.  Sessions whose clocks do not
// parse are dropped rather than clamped: a partially readable list is worse
// than an empty one, because it would understate the window.
export function sessionBounds(envelope) {
  const sessions = Array.isArray(envelope?.sessions) ? envelope.sessions : [];
  const bounds = [];
  for (const session of sessions) {
    const start = clockMinutes(session?.start);
    const end = clockMinutes(session?.end);
    if (start === null || end === null || start >= end) continue;
    bounds.push({ start, end, startText: session.start, endText: session.end });
  }
  return bounds;
}

function localMinutes(now) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return Number(values.hour) * 60 + Number(values.minute) + Number(values.second) / 60;
}

function shanghaiDate(now) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return values.year + '-' + values.month + '-' + values.day;
}

function normalizedTradingDays(days) {
  if (!Array.isArray(days) || days.length === 0) return null;
  const normalized = [];
  for (const day of days) {
    if (typeof day !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(day)) return null;
    const parsed = new Date(day + 'T00:00:00Z');
    if (Number.isNaN(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== day) return null;
    normalized.push(day);
  }
  return [...new Set(normalized)].sort();
}

// Describe the trading window, and (when a clock is supplied) whether it is
// open right now.  ``now`` is injected so the answer is testable without
// freezing the process clock.
export function sessionAdvisor(envelope, now = new Date(), tradingDays = undefined) {
  if (!envelope || typeof envelope !== 'object') {
    return {
      known: false,
      open: null,
      sessions: [],
      text: '交易时段未知：工作台未返回该账户的执行时段，下单前请以账本判定为准。',
      hint: '',
    };
  }
  if (claimsDailyTiming(envelope)) {
    const contract = dailyTimingContract(envelope);
    if (!contract) {
      // A daily-shaped payload that fails the exact contract stays unknown and
      // is never re-read as intraday sessions: that window is not this
      // policy's rule, and showing it would invent one.
      return {
        known: false,
        open: null,
        sessions: [],
        text: '交易时段未知：日线执行合同字段缺失或与绑定策略不一致，未按分钟时段解释。',
        hint: '',
      };
    }
    const price = contract.price_time.slice(0, 5);
    return {
      known: true,
      // Marks the verified daily contract; intraday answers omit it so old
      // consumers keep their existing shape.
      mode: 'DAILY_OPEN',
      // Never derived from the browser clock: the contract names the price an
      // order would be judged against, not whether the ledger accepts one now.
      open: null,
      sessions: [],
      text: `日线模式（已验证合同）：参考价为目标交易日开盘价（${price}，${contract.timezone}），最早下一交易日、限价允许才模拟；取得完整目标日日线后确认一次，未成交剩余结束并释放预留；缺日线时保留资金与持仓预留并告警。`,
      hint: '当前开闭状态未知：不按浏览器时钟判断可交易，也不主张交易所队列优先级（非真实开盘队列）；下单前请以 Paper 账本判定为准。',
    };
  }
  const bounds = sessionBounds(envelope);
  if (!bounds.length) {
    return {
      known: false,
      open: null,
      sessions: [],
      text: '交易时段未知：账户策略未声明可解析的盘中时段。',
      hint: '',
    };
  }
  const at = localMinutes(now);
  const today = shanghaiDate(now);
  const active = bounds.find((bound) => bound.start <= at && at < bound.end) || null;
  const window = bounds.map((bound) => `${bound.startText.slice(0, 5)}–${bound.endText.slice(0, 5)}`).join('、');
  const close = bounds[bounds.length - 1].endText.slice(0, 5);

  if (tradingDays !== undefined) {
    const days = normalizedTradingDays(tradingDays);
    if (!days) {
      return {
        known: false,
        open: null,
        sessions: bounds,
        window,
        text: `本账户公布的交易时段为：${window}（Asia/Shanghai）。`,
        hint: '绑定交易日历缺失或格式无效；当前日期是否可交易未知，请以 Paper 账本判定为准。',
      };
    }

    const todayIndex = days.indexOf(today);
    const nextDate = days.find((day) => day > today) || null;
    if (todayIndex < 0) {
      if (!nextDate) {
        return {
          known: false,
          open: null,
          sessions: bounds,
          window,
          text: `本账户公布的交易时段为：${window}（Asia/Shanghai）。`,
          hint: '绑定交易日历未覆盖当前日期及未来日期，无法判断是否可下单；请以 Paper 账本判定为准。',
        };
      }
      return {
        known: true,
        open: false,
        active: null,
        next: null,
        sessions: bounds,
        window,
        close,
        text: `本账户仅在这些时段内接受下单：${window}（Asia/Shanghai）。`,
        hint: `今日（${today}）不在账户绑定的交易日历中；下一交易日为 ${nextDate}，等到 ${bounds[0].startText.slice(0, 5)} 后重试。Paper 账本仍为下单权威。`,
      };
    }

    const next = bounds.find((bound) => at < bound.start) || null;
    const resumes = next
      ? `${next.startText.slice(0, 5)}（今日）`
      : nextDate
        ? `${nextDate} ${bounds[0].startText.slice(0, 5)}`
        : null;
    return {
      known: true,
      open: active !== null,
      active,
      next,
      sessions: bounds,
      window,
      close,
      text: `本账户仅在这些时段内接受下单：${window}（Asia/Shanghai）。`,
      hint: active
        ? `当前处于交易时段内，${close} 前提交。成交仍以账本记录的行情事件为准，可能不立即成交。`
        : resumes
          ? `当前不在交易时段内：账本会以 INTRADAY_SESSION_CLOSED 拒绝下单，等到 ${resumes}后重试。`
          : '今日最后一个已知交易日的交易时段已结束；绑定日历未包含下一交易日，请以 Paper 账本判定为准。',
    };
  }

  // Advise the *next* opening, not the first one of the day: at 12:00 the
  // nearest session is the afternoon, and "wait until 09:30" would send the
  // operator away for the rest of the session they could still trade.
  const next = bounds.find((bound) => at < bound.start) || null;
  const resumes = next
    ? `${next.startText.slice(0, 5)}（今日）`
    : `${bounds[0].startText.slice(0, 5)}（下一交易日）`;
  return {
    known: true,
    open: active !== null,
    active,
    next,
    sessions: bounds,
    window,
    close,
    // The ledger compares the whole trusted reading against a session, so the
    // last instant it accepts is just before the session end.  Saying "before
    // 11:30" rather than "until 11:30" is the same boundary the refusal uses.
    text: `本账户仅在这些时段内接受下单：${window}（Asia/Shanghai）。`,
    hint: active
      ? `当前处于交易时段内，${close} 前提交。成交仍以账本记录的行情事件为准，可能不立即成交。`
      : `当前不在交易时段内：账本会以 INTRADAY_SESSION_CLOSED 拒绝下单，等到 ${resumes}后重试。`,
  };
}
