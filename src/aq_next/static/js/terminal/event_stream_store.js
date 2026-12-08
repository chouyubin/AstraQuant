// Event-stream store client (T09 前端事件流面板).
//
// Data source is GET /api/events only (contract: team run _contract-extract.md
// 「GET /api/events」节 + PLAN 事件类型词表 26 型逐字).  This module is transport
// and vocabulary: no caching, no polling loop, no second copy of the event
// log.  The pagination cursor (since / next_since / latest_event_id) is owned
// by the caller, so the T10 mount decides the refresh cadence (H5: 2s 级受控
// 轮询, 复用既有 HTTP 服务, 无 WebSocket); 刷新不丢 = appendPage 按 event_id
// 去重合并, 断线后以 latest_event_id 补拉即可续流.
//
// GET is side-effect free: no CSRF header, matching terminal/risk_store.js.
// Filters pass through verbatim — role/result are backend filter parameters
// (PLAN fix FIND-5); the frontend must not pre-filter them client-side.

export const EVENTS_PATH = '/api/events';

// 事件类型词表（PLAN 逐字, 26 型; 顺序即筛选下拉顺序）
export const EVENT_TYPES = [
  'SCHEDULE_TICK_SKIPPED',
  'SCHEDULE_TASK_STARTED',
  'SCHEDULE_TASK_FINISHED',
  'RESEARCH_SNAPSHOT_CAPTURED',
  'RESEARCH_ROLE_VIEW',
  'RESEARCH_TEAM_CONCLUSION',
  'DECISION_PRODUCED',
  'DECISION_SUMMARY',
  'RISK_PROMPT_INJECTION_BLOCKED',
  'RISK_EVALUATED',
  'RISK_BLOCKED',
  'RISK_LOCK_TRIGGERED',
  'RISK_LOCK_RELEASED',
  'RISK_POLICY_UPDATED',
  'QUOTA_RESERVATION_ACCEPTED',
  'QUOTA_RESERVATION_REJECTED',
  'QUOTA_RESERVATION_RELEASED',
  'ORDER_SUBMITTED',
  'ORDER_REJECTED',
  'ORDER_ACCEPTED',
  'ORDER_REPLACED',
  'ORDER_CANCELED',
  'FILL_RECORDED',
  'LEDGER_TRANSACTION_COMMITTED',
  'SETTLEMENT_COMPLETED',
  'ERROR_RECOVERABLE',
];

// 中文映射表：逐型 → 中文名 + 图标字符。未知类型原样显示英文码不隐藏
// （format.js reasonText 同则）。
export const EVENT_TYPE_META = {
  SCHEDULE_TICK_SKIPPED: { label: '调度跳过', icon: '»' },
  SCHEDULE_TASK_STARTED: { label: '研究轮开始', icon: '▶' },
  SCHEDULE_TASK_FINISHED: { label: '研究轮结束', icon: '■' },
  RESEARCH_SNAPSHOT_CAPTURED: { label: '快照采集', icon: '▦' },
  RESEARCH_ROLE_VIEW: { label: '角色观点', icon: '☰' },
  RESEARCH_TEAM_CONCLUSION: { label: '团队结论', icon: '∑' },
  DECISION_PRODUCED: { label: '产出决策', icon: '◆' },
  DECISION_SUMMARY: { label: '决策摘要', icon: '⬖' },
  RISK_PROMPT_INJECTION_BLOCKED: { label: '注入拦截', icon: '⚠' },
  RISK_EVALUATED: { label: '风控评估', icon: '⚖' },
  RISK_BLOCKED: { label: '风控阻断', icon: '⛔' },
  RISK_LOCK_TRIGGERED: { label: '触发风控锁', icon: '⛁' },
  RISK_LOCK_RELEASED: { label: '风控锁解除', icon: '✓' },
  RISK_POLICY_UPDATED: { label: '风控配置更新', icon: '§' },
  QUOTA_RESERVATION_ACCEPTED: { label: '额度预留成功', icon: '⊞' },
  QUOTA_RESERVATION_REJECTED: { label: '额度预留拒绝', icon: '⊟' },
  QUOTA_RESERVATION_RELEASED: { label: '额度预留释放', icon: '⊡' },
  ORDER_SUBMITTED: { label: '委托已提交', icon: '↥' },
  ORDER_REJECTED: { label: '委托被拒', icon: '↯' },
  ORDER_ACCEPTED: { label: '委托已受理', icon: '✔' },
  ORDER_REPLACED: { label: '委托已改单', icon: '⇄' },
  ORDER_CANCELED: { label: '委托已撤单', icon: '✕' },
  FILL_RECORDED: { label: '成交回报', icon: '◉' },
  LEDGER_TRANSACTION_COMMITTED: { label: '账本已记账', icon: '≡' },
  SETTLEMENT_COMPLETED: { label: '结算完成', icon: '✦' },
  ERROR_RECOVERABLE: { label: '可恢复错误', icon: '⚡' },
};

export function eventTypeMeta(type) {
  return EVENT_TYPE_META[type] || { label: String(type == null ? '—' : type), icon: '◇' };
}

// severity 词表（PLAN EventView 契约: INFO / WARN / BLOCK）
export const SEVERITY_META = {
  INFO: { label: '信息', cls: 'pill-neutral' },
  WARN: { label: '警告', cls: 'pill-warning' },
  BLOCK: { label: '阻断', cls: 'pill-negative' },
};
export const SEVERITY_OPTIONS = [
  { value: 'INFO', label: '信息' },
  { value: 'WARN', label: '警告' },
  { value: 'BLOCK', label: '阻断' },
];
export function severityMeta(severity) {
  return SEVERITY_META[severity]
    || { label: String(severity == null ? '—' : severity), cls: 'pill-neutral' };
}

// result 筛选枚举（PLAN 逐字: PASS/REJECT/HOLD/SETTLED/FAILED, 后端过滤）
export const RESULT_OPTIONS = [
  { value: 'PASS', label: '通过' },
  { value: 'REJECT', label: '拒绝' },
  { value: 'HOLD', label: '观望' },
  { value: 'SETTLED', label: '已结算' },
  { value: 'FAILED', label: '失败' },
];

export const OUTCOME_TEXT = {
  PASS: '通过',
  REJECT: '拒绝',
  LOCK: '触发锁',
  HOLD: '观望',
  SETTLED: '已结算',
  FAILED: '失败',
};
export const DECISION_TEXT = { BUY: '买入', SELL: '卖出', HOLD: '观望' };
export const SIDE_TEXT = { BUY: '买入', SELL: '卖出' };

// 调度跳过原因（paper_scheduler 既有跳过码 → 中文; 未知码原样显示）
export const SCHEDULE_REASON_TEXT = {
  SKIPPED_NON_TRADING_DAY: '非交易日',
  SKIPPED_OUTSIDE_WINDOW: '交易窗口外',
  SKIPPED_FREEZE_REACHED: '已到冻结时刻',
  SKIPPED_PLAN_PAUSED: '计划已暂停',
  SKIPPED_PLAN_STOPPED: '计划已停止',
};
export function scheduleReasonText(reason) {
  if (typeof reason !== 'string' || !reason) return '—';
  return SCHEDULE_REASON_TEXT[reason] || reason;
}

// 额度释放原因（PLAN: SETTLE/RELEASE/REPLACE/对账）
export const RELEASE_REASON_TEXT = {
  SETTLE: '轮次结算',
  RELEASE: '预留释放',
  REPLACE: '改单释放',
  对账: '对账修正',
};
export function releaseReasonText(reason) {
  if (typeof reason !== 'string' || !reason) return '—';
  return RELEASE_REASON_TEXT[reason] || reason;
}

// 注入来源（PLAN RISK_PROMPT_INJECTION_BLOCKED source_kind 枚举）
export const SOURCE_KIND_TEXT = {
  MODEL_OUTPUT: '模型输出',
  NEWS: '新闻',
  WEB: '网页',
  STRATEGY_TEXT: '策略文本',
};
export function sourceKindText(kind) {
  if (typeof kind !== 'string' || !kind) return '—';
  return SOURCE_KIND_TEXT[kind] || kind;
}

// 风控规则字段 → 中文（payload.metrics/thresholds 的键; 未知键原样显示）
const RULE_FIELD_TEXT = {
  net_worth_floor: '净值保护下限',
  profit_target: '盈利达标目标',
  round_max_buy_qty: '每轮最大买入数量',
  round_max_sell_qty: '每轮最大卖出数量',
  round_max_total_qty: '每轮买卖合计上限',
  per_order_max_qty: '单笔最大数量',
  max_order_amount: '单笔最大金额',
  round_max_amount: '每轮最大金额',
  round_max_orders: '每轮最大订单数',
  max_position_pct: '单只仓位上限',
  max_total_position_pct: '总仓位上限',
  min_cash: '最低可用现金',
  max_daily_loss: '当日最大亏损',
  max_drawdown_pct: '最大回撤',
  trading_window: '交易窗口',
  trading_window_start: '交易窗口开始',
  trading_window_end: '交易窗口结束',
  research_interval_minutes: '研究间隔',
  order_cooldown_seconds: '订单冷却',
  max_quote_age_s: '行情最大时效',
  max_snapshot_age_s: '账户快照时效',
  max_conclusion_age_s: '研究结论时效',
};
export function ruleText(rule) {
  if (typeof rule !== 'string' || !rule) return '—';
  return RULE_FIELD_TEXT[rule] || rule;
}

// 风控/执行错误码 → 中文原因（PLAN 错误码词表子集; 未知码原样显示不隐藏）
const RISK_CODE_TEXT = {
  RISK_LOCK_ACTIVE: '风控锁生效中',
  STRICT_RESEARCH_ONLY_ACTIVE: '严格只研究模式生效，禁止新增买卖',
  REDUCE_ONLY_LIMIT_EXCEEDED: '仅减仓模式下超出可减数量',
  QUOTA_EXCEEDED_ROUND_BUY: '每轮买入数量超限',
  QUOTA_EXCEEDED_ROUND_SELL: '每轮卖出数量超限',
  QUOTA_EXCEEDED_ROUND_TOTAL: '每轮买卖合计数量超限',
  QUOTA_EXCEEDED_PER_ORDER: '单笔数量超限',
  QUOTA_EXCEEDED_AMOUNT: '金额超限',
  QUOTA_EXCEEDED_ORDER_COUNT: '每轮订单数超限',
  POSITION_LIMIT_EXCEEDED: '仓位上限',
  CASH_FLOOR_LIMIT: '买后可用现金低于下限',
  QUOTA_POLICY_SHRUNK: '上限收缩后已无剩余额度',
  TRADING_WINDOW_CLOSED: '交易时间窗关闭',
  ORDER_COOLDOWN_ACTIVE: '同标的订单冷却未过',
  ROUND_COOLDOWN_ACTIVE: '研究轮冷却未到',
  STALE_QUOTE: '行情超龄',
  STALE_SNAPSHOT: '账户快照超龄',
  STALE_CONCLUSION: '研究结论超龄',
  DATA_STALE: '估值数据过期，不判安全',
  RISK_POLICY_VERSION_CONFLICT: '风控配置版本冲突',
  SELL_QUANTITY_EXCEEDS_AVAILABLE: '卖出超过可卖数量',
  SELL_LOT_CONSTRAINT: '卖出数量不符合手数约束',
  INSUFFICIENT_SELLABLE: '卖出超过可卖数量',
  INSUFFICIENT_ALLOCATED_LOT: '卖出超过已分配批次可卖数量',
  IDEMPOTENCY_CONFLICT: '同幂等键携带不同输入',
  DUPLICATE_EVENT: '重复事件',
  RISK_CHECK_REQUIRED: '缺少当前版本风控通过记录',
  RISK_UNLOCK_CONDITIONS_UNMET: '解锁重查未通过',
  RISK_PROMPT_INJECTION_BLOCKED: '不可信内容夹带指令，已拦截',
  RISK_POLICY_FIELD_INVALID: '风控字段校验失败',
  RISK_POLICY_VALUE_INVALID: '风控数值非法（0 既不是无限制也不是关闭）',
  FORBIDDEN_RISK_WRITE: '硬风控仅限用户修改',
  INSTRUMENT_UNKNOWN: '未知标的',
  ACCOUNT_NOT_READY: '账户未就绪',
};
export function riskCodeText(code) {
  if (typeof code !== 'string' || !code) return '';
  return RISK_CODE_TEXT[code] || code;
}

// 轮次汇总口径（组头「N 决策 / M 单成交 / K 阻断」）
export const DECISION_TYPES = ['DECISION_PRODUCED', 'DECISION_SUMMARY'];
export const FILL_TYPES = ['FILL_RECORDED'];
export const BLOCKED_TYPES = [
  'RISK_BLOCKED',
  'RISK_PROMPT_INJECTION_BLOCKED',
  'QUOTA_RESERVATION_REJECTED',
  'ORDER_REJECTED',
];

// limit 收口（任务书: 1..200, 默认 50; 始终显式发送, 不依赖后端默认值 200）
export const LIMIT_DEFAULT = 50;
export const LIMIT_MIN = 1;
export const LIMIT_MAX = 200;

export function clampLimit(limit) {
  if (limit === undefined || limit === null || limit === '') return LIMIT_DEFAULT;
  const parsed = Math.trunc(Number(limit));
  if (!Number.isFinite(parsed)) return LIMIT_DEFAULT;
  return Math.min(LIMIT_MAX, Math.max(LIMIT_MIN, parsed));
}

const FILTER_KEYS = ['event_type', 'instrument_id', 'round_key', 'role', 'result', 'severity', 'from_day', 'to_day'];

export function buildEventsQuery(options = {}) {
  const params = new URLSearchParams();
  const since = options.since;
  if (since !== undefined && since !== null && since !== '') {
    const parsed = Math.trunc(Number(since));
    if (Number.isFinite(parsed)) params.set('since', String(parsed));
  }
  params.set('limit', String(clampLimit(options.limit)));
  if (options.through !== undefined && options.through !== null) params.set('through', String(options.through));
  if (options.generation) params.set('generation', String(options.generation));
  for (const key of FILTER_KEYS) {
    const value = options[key];
    if (value !== undefined && value !== null && value !== '') params.set(key, String(value));
  }
  return params.toString();
}

// 响应字段规范化: 合同字段名为主, 兼容任务书别名（created_at/instrument_id）,
// payload 只透传对象, 不在客户端二次脱敏。
function normalizeEvent(raw) {
  const payload = raw?.payload && typeof raw.payload === 'object' ? raw.payload : {};
  return {
    event_id: Number(raw?.event_id),
    type: String(raw?.type ?? ''),
    ts: raw?.ts ?? null,
    occurred_at: raw?.occurred_at ?? null,
    recorded_at: raw?.recorded_at ?? null,
    time_basis: raw?.time_basis ?? 'LEGACY_TIME_UNCLASSIFIED',
    source: raw?.source ?? null,
    source_seq: raw?.source_seq ?? null,
    account_id: raw?.account_id ?? null,
    references: raw?.references && typeof raw.references === 'object' ? raw.references : {},
    cache_integrity: raw?.cache_integrity ?? null,
    trading_day: raw?.trading_day ?? null,
    round_key: raw?.round_key ?? null,
    task_key: raw?.task_key ?? null,
    symbol: raw?.symbol ?? raw?.instrument_id ?? null,
    severity: raw?.severity ?? 'INFO',
    payload,
    digest: raw?.digest ?? null,
  };
}

export async function fetchEvents(options = {}, fetchImpl) {
  const doFetch = fetchImpl || globalThis.fetch;
  const query = buildEventsQuery(options);
  const request = {
    method: 'GET',
    headers: { Accept: 'application/json' },
  };
  if (options.signal) request.signal = options.signal;
  const res = await doFetch(EVENTS_PATH + '?' + query, request);
  let body = null;
  try {
    body = await res.json();
  } catch {
    body = null;
  }
  if (!res.ok) {
    const err = new Error(body?.error || '事件查询失败（HTTP ' + res.status + '）。');
    err.status = res.status;
    err.body = body;
    if (body?.code) err.code = body.code;
    throw err;
  }
  if (
    !body
    || !Array.isArray(body.events)
    || typeof body.has_more !== 'boolean'
    || typeof body.latest_event_id !== 'number'
    || !(body.next_since === null || typeof body.next_since === 'number')
  ) {
    const err = new Error('事件响应不符合合同形状（events/next_since/has_more/latest_event_id）。');
    err.status = res.status;
    err.code = 'EVENTS_RESPONSE_INVALID';
    throw err;
  }
  return {
    events: body.events.map(normalizeEvent),
    next_since: body.next_since,
    has_more: body.has_more,
    latest_event_id: body.latest_event_id,
    projection: body.projection ?? null,
    generation: body.generation ?? null,
    through_event_id: body.through_event_id ?? null,
    account_id: body.account_id ?? null,
  };
}

// 分页合并：按 event_id 去重（重放/断线补拉不重复入列）后升序排列;
// 先到者为准, 重放不覆盖既有行（刷新不丢）。
export function appendPage(existing, page) {
  const byId = new Map();
  for (const ev of existing || []) byId.set(ev.event_id, ev);
  for (const ev of page || []) {
    if (!byId.has(ev.event_id)) byId.set(ev.event_id, ev);
  }
  return [...byId.values()].sort((a, b) => a.event_id - b.event_id);
}

// 按轮分组（保持首次出现顺序; 无 round_key 的事件归入「未关联轮次」组）。
// summary 口径: decisions=DECISION_PRODUCED+DECISION_SUMMARY, fills=FILL_RECORDED,
// blocked=RISK_BLOCKED/注入拦截/额度预留拒绝/委托被拒。
export function groupByRound(events) {
  const groups = new Map();
  for (const ev of events || []) {
    const key = ev.round_key || '';
    let group = groups.get(key);
    if (!group) {
      group = {
        round_key: ev.round_key || null,
        trading_day: '',
        events: [],
        summary: { decisions: 0, fills: 0, blocked: 0, total: 0 },
      };
      groups.set(key, group);
    }
    if (!group.trading_day && ev.trading_day) group.trading_day = ev.trading_day;
    group.events.push(ev);
    group.summary.total += 1;
    if (DECISION_TYPES.indexOf(ev.type) !== -1) group.summary.decisions += 1;
    if (FILL_TYPES.indexOf(ev.type) !== -1) group.summary.fills += 1;
    if (BLOCKED_TYPES.indexOf(ev.type) !== -1 || ev.severity === 'BLOCK') group.summary.blocked += 1;
  }
  return [...groups.values()];
}

// 「有新事件」判定（任务书: latest_event_id > 当前最大且用户不在底部才提示）。
// 轮询拿到新游标后由挂载方调用; atBottom !== false（用户在底部）时不打扰,
// 不做自动滚动打断。
export function hasNewerEvents(events, latestEventId, options = {}) {
  if (options.atBottom !== false) return false;
  const latest = Number(latestEventId);
  if (!Number.isFinite(latest)) return false;
  const max = (events || []).reduce((acc, ev) => Math.max(acc, Number(ev.event_id) || 0), 0);
  return latest > max;
}

// 研究角色词表（PLAN: role 取自 RESEARCH_ROLE_VIEW/DECISION_PRODUCED payload.roles;
// 角色名 = research/team.py DEFAULT_ROLE_SPECS 逐字。role 是后端过滤参数, 前端
// 只透传 id, 不做客户端过滤。）
export const ROLE_OPTIONS = [
  { value: 'evidence_service', label: '程序证据服务' },
  { value: 'market_analyst', label: '行情分析师' },
  { value: 'fundamental_analyst', label: '基本面分析师' },
  { value: 'news_announcement_analyst', label: '新闻公告分析师' },
  { value: 'counter_reviewer', label: '反证评审' },
  { value: 'synthesizer', label: '综合' },
];
const ROLE_NAME = Object.fromEntries(ROLE_OPTIONS.map((o) => [o.value, o.label]));
export function roleText(role) {
  if (typeof role !== 'string' || !role) return '—';
  return ROLE_NAME[role] || role;
}
