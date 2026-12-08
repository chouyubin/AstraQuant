// Shared helpers for the single-page terminal (option E).
//
// The terminal reads the whole workbench from one GET and writes through POST
// actions; that is the only interface the bootstrap host exposes (see the
// architecture audit, §12.5.4).  Nothing here invents data: every value either
// comes from the workbench payload or is rendered as an explicit "unknown".

export function esc(value) {
  if (value === null || value === undefined) return '';
  return String(value)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

// Render a value that may legitimately be absent.  Absence is shown as a
// dash with a title, never as a zero or an empty string, so the user can tell
// "no data" from "zero".

export function known(value, fallback = '—') {
  if (value === null || value === undefined || value === '') return fallback;
  return esc(value);
}

export function minimumListingCalendarMonthsText(configuration) {
  if (!configuration || typeof configuration !== 'object' || Array.isArray(configuration)) {
    return '未知（未读取账户配置）';
  }
  if (!Object.hasOwn(configuration, 'minimum_listing_calendar_months')) {
    return '12 个自然月（旧配置兼容默认；未写回）';
  }
  const months = configuration.minimum_listing_calendar_months;
  if (!Number.isSafeInteger(months) || months < 1 || months > 120) {
    return '未知（后端配置值无效）';
  }
  return `${months} 个自然月（后端配置）`;
}

export function money(value, fallback = '—') {
  if (value === null || value === undefined || value === '') return fallback;
  const text = String(value);
  if (!/^-?\d+(\.\d+)?$/.test(text)) return esc(text);
  const negative = text.startsWith('-');
  const [whole, frac = ''] = text.replace('-', '').split('.');
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  return `${negative ? '-' : ''}${grouped}${frac ? `.${frac}` : ''}`;
}

export function num(value, fallback = '—') {
  if (value === null || value === undefined || value === '') return fallback;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return esc(value);
  return parsed.toLocaleString('zh-CN');
}

function usageRecord(value) {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
}

function usageCount(value) {
  return Number.isSafeInteger(value) && value >= 0
    ? value.toLocaleString('zh-CN') : '未知';
}

function usagePolicyLabel(value) {
  const explicit = [value.consumption_policy, value.limit_policy]
    .filter((item) => typeof item === 'string' && item.length > 0);
  if (!explicit.length || explicit.some((item) => item !== explicit[0])) return '未知';
  return explicit[0] === 'UNLIMITED' ? 'UNLIMITED'
    : explicit[0] === 'LIMITED' ? 'LIMITED' : '未知';
}

function usageStateLabel(value) {
  if (value.status === 'REVOKED' || value.active === false) return '已撤销（REVOKED）';
  if (value.status === 'TRACKING' && value.active === true) return '记录中';
  if (value.status === 'TRACKING' && value.active === false) return '未知（活动状态冲突）';
  if (value.status === 'EXHAUSTED') return '额度已用尽';
  if (value.status === 'AVAILABLE') return '额度可用';
  if (value.status === 'OWNER_REQUIRED') return '当前 owner 授权缺失（OWNER_REQUIRED）';
  if (value.status === 'NOT_APPLICABLE') return '不适用（NOT_APPLICABLE）';
  if (value.status === 'PASS') return '校验通过（PASS）';
  if (value.status === 'UNKNOWN' || value.status === 'UNAVAILABLE') return '未知（UNKNOWN）';
  if (value.status === 'UNVERIFIED') return '未核验（UNVERIFIED）';
  return '未知';
}

function ownerUsageLine(label, raw) {
  const value = usageRecord(raw);
  if (!value) return `${label}：未知（当前工作台未提供用量状态）`;
  const policy = usagePolicyLabel(value);
  const calls = usageCount(value.used_calls);
  const state = usageStateLabel(value);
  const unknownCost = Number.isSafeInteger(value.unknown_cost_calls) && value.unknown_cost_calls >= 0
    ? `；未知成本 ${usageCount(value.unknown_cost_calls)} 次`
    : Number.isSafeInteger(value.unknown_cost_reservation_count) && value.unknown_cost_reservation_count >= 0
      ? `；未知成本预留 ${usageCount(value.unknown_cost_reservation_count)} 次` : '';
  const hasActualCost = Object.prototype.hasOwnProperty.call(value, 'actual_cost_total');
  const amountIsValid = (typeof value.actual_cost_total === 'number' && Number.isFinite(value.actual_cost_total))
    || (typeof value.actual_cost_total === 'string' && /^-?\d+(\.\d+)?$/.test(value.actual_cost_total));
  const unit = typeof value.unit === 'string' && value.unit ? ` ${value.unit}` : '';
  const fee = !hasActualCost ? '费用未知（未提供）'
    : value.actual_cost_total === null ? '费用未知（null）'
      : amountIsValid ? `已报告费用 ${value.actual_cost_total}${unit}`
        : '费用未知（金额格式无效）';
  return `${label}：累计政策 ${policy}；状态${state}；已记录 ${calls} 次${unknownCost}；${fee}`;
}

function testUsageLine(raw) {
  const value = usageRecord(raw);
  if (!value || value.limit_origin !== 'TEST_CALL') {
    return 'TEST：未知（当前工作台未提供 TEST_CALL 限额状态）';
  }
  const used = usageCount(value.used_calls);
  const limit = usageCount(value.max_calls);
  const remaining = usageCount(value.remaining_calls);
  const capIsKnown = Number.isSafeInteger(value.max_calls) && value.max_calls >= 0;
  const state = value.status === 'REVOKED' || value.active === false
    ? '已撤销（REVOKED）'
    : typeof value.status === 'string' && value.status
      ? usageStateLabel(value)
      : value.active === true ? '活动状态已确认' : '未知（活动状态未确认）';
  return `TEST：受控 ${capIsKnown ? 'LIMITED' : '额度参数未知'}；状态${state}；已用 ${used} / ${limit} 次，剩余 ${remaining} 次`;
}

// This is display-only telemetry. It never issues owner policy or execution
// authority, and missing MODEL/DATA/TEST DTOs remain unknown instead of being
// inferred from settings or from one another.
export function budgetUsageText({ model = null, data = null, test = null } = {}) {
  return `${ownerUsageLine('MODEL', model)}；${ownerUsageLine('DATA', data)}；${testUsageLine(test)}。` +
    ' 用量显示不会授予调用或 Paper 资格；供应商额度、撤销和单请求容量仍独立生效。';
}

// Prefer the explicit owner-issued bootstrap DTO, with the legacy validation
// field retained for workbench responses produced before that contract landed.
export function budgetUsageTextForState(state) {
  const hasOwnerTestBudget = state != null && Object.prototype.hasOwnProperty.call(state, 'test_call_budget');
  return budgetUsageText({
    model: state?.model_budget,
    data: state?.data_budget,
    test: hasOwnerTestBudget ? state.test_call_budget : state?.validation?.budget,
  });
}

export function signed(value) {
  if (value === null || value === undefined || value === '') return '—';
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return esc(value);
  const cls = parsed > 0 ? 'pos' : parsed < 0 ? 'neg' : '';
  const sign = parsed > 0 ? '+' : '';
  return `<span class="${cls}">${sign}${parsed.toLocaleString('zh-CN')}</span>`;
}

// Chinese labels for the backend's stable reason codes.  An unknown code is
// shown verbatim rather than hidden, so a new backend reason is visible.
const REASONS = {
  MODEL_CAPABILITY_NOT_READY: '模型未就绪',
  REAL_DATA_NOT_READY: '可信数据未就绪',
  TRUSTED_CLOCK_NOT_READY: '可信时钟未就绪',
  PAPER_FILL_NOT_READY: '模拟成交未就绪',
  PAPER_POLICY_NOT_READY: '执行策略未绑定',
  DAILY_SCOPE_BUY_OUTSIDE_CURRENT_UNIVERSE: '该证券不在当前已生效的买入范围内，未提交新买入；已有持仓仍按原退出与风控规则处理。',
  PAPER_DAILY_HELD_EXIT_CONTRACT_NOT_READY: '当前持仓退出所需的交易规则尚未就绪；请查看账户状态，已有委托仍按其原规则处理。',
  DAILY_HELD_EXIT_SELL_ONLY: '本次持仓退出方案仅允许卖出。',
  DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND: '该证券不在本次持仓退出方案的范围内。',
  DAILY_HELD_EXIT_CALENDAR_BINDING_MISMATCH: '本次持仓退出方案的交易日历核对失败。',
  DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED: '持仓原交易合同不兼容，当前不能合并提交退出委托。',
  DAILY_HELD_EXIT_VERSION_UNBOUND: '当前范围所需的持仓退出版本尚未登记就绪。',
  DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_MISSING: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_ACCEPTANCE_ORDER_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_BOOK_NOT_CURRENT: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_EXECUTION_NOT_CURRENT: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_EXPECTED_VERSION_STALE: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_INTENTS_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_LEDGER_RECEIPT_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_PREPARED_HANDLE_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_PREPARED_HANDLE_MISSING: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_RESEARCH_HANDLE_INVALID: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_RESEARCH_HANDLE_MISSING: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_SESSION_FOREIGN_HANDLE: "研究与委托记录待核对",
  DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT: "研究与委托记录待核对",
  PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT: "日线数据读取范围待核对",
  PAPER_DAILY_SCOPE_FINANCIAL_ONLY: "研究提交服务状态待核对",
  DAILY_HELD_EXIT_VERSION_BINDING_INVALID: "持仓退出规则登记未能核对",
  DAILY_HELD_EXIT_VERSION_SELECTION_INVALID: "当前持仓退出版本未能核对",
  PAPER_RUNTIME_QUALIFICATION_REQUIRED: '运行资格尚未验证',
  PAPER_RUNTIME_QUALIFICATION_REVOKED: '运行资格已撤销',
  ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE: '当前模型服务不能用于此账户配置，账户配置仍未保存。请使用本页“模型服务设置”入口，选择产品支持的可执行模型服务，并核对默认模型与授权/凭据状态后重试；最终仍由服务端决定是否可配置。',
  OFFLINE_DEMO_CONFIGURATION_NOT_ALLOWED: '离线演示只允许 OFFLINE 部署并保持关闭；请在模型服务设置中修正部署与启用状态。',
  OFFLINE_DEMO_CREDENTIAL_MUST_BE_CLEARED: '离线演示不能保留 API 密钥；请在模型服务设置中清除密钥后重试。',
  RESEARCH_UNIVERSE_EXCLUDED: '被研究范围排除',
  RESEARCH_UNIVERSE_EXHAUSTED: '研究范围已用尽',
  RESEARCH_BUDGET_EXHAUSTED: '模型研究暂不可用',
};

export function reasonText(code) {
  if (typeof code !== 'string') return '';
  return REASONS[code] || code;
}

// Diagnostic text never enables controls or replaces the backend capability.
export function runtimeQualificationText(report) {
  if (report?.schema !== 'AQN-PAPER-RUNTIME-QUALIFICATION/1') return '';
  const states = {
    NOT_READY: '运行资格尚未就绪', READY_FOR_PUBLICATION: '运行资格待启动时验证',
    QUALIFIED: '运行资格已验证', REVOKED: '运行资格已撤销',
  };
  const labels = {
    configuration: '账户配置', profile_lease: '账户占用身份', resources: '运行资源身份',
    execution_policy: '执行规则', ledger: '账本规则绑定',
    'account.authority': '账户权限与恢复状态', trusted_clock: '可信时钟',
    'model.inference': '五角色真实推理', 'market.pit': '历史行情与数据时点',
    'news.coverage': '公告新闻覆盖', 'model.usage_store': '模型用量记账',
    'research.scope': '全市场分层研究', valuation: '持仓估值',
  };
  const dependencies = Array.isArray(report.dependencies) ? report.dependencies : [];
  const gaps = [...new Set(dependencies.filter((row) => row?.state !== 'VERIFIED').map((row) => {
    const key = String(row?.key || '');
    return labels[key] || (key.startsWith('execution.phase.') ? '交易阶段行情'
      : key.startsWith('model.') ? '模型路由、授权或容量' : '运行证据');
  }))];
  const state = states[report.state] || '运行资格未知';
  return gaps.length ? `${state}；待核验：${gaps.join('、')}。` : `${state}。`;
}

const SIZING_REASONS = {
  OPPOSITE_PENDING: '已有反向委托',
  PENDING_COVERS_TARGET: '已有委托覆盖目标',
  TARGET_ALREADY_MET: '目标已达到',
  SINGLE_ORDER_QUANTITY_CAP: '单笔委托上限',
  POSITION_LIMIT: '持仓上限',
  CASH_ALLOWANCE_LIMIT: '可用资金上限',
  AVAILABLE_CASH_LIMIT: '可用现金不足',
  FEES_OR_CASH_LIMIT: '资金或费用不足',
  FEE_LIMIT: '费用限制',
  T1_UNAVAILABLE: '未到可卖日',
  WAITING_PENDING_ODD_LOT: '零股委托处理中',
  SELL_LOT_CONSTRAINT: '卖出数量不符合交易规则',
  STAR_LOT_OR_POLICY_LIMIT: '科创板手数或账户上限',
  LOT_BELOW_MIN: '数量不足一手',
  LOT_STEP_ROUND_DOWN: '按交易单位向下调整',
  SELL_CONSTRAINT: '卖出条件限制',
  PAPER_VALUATION_MARKS_UNAVAILABLE: '持仓行情不完整',
};

export function sizingReasonText(value) {
  if (typeof value !== 'string' || !value) return '需查看原因';
  const codes = value.split('+');
  const labels = codes.map((code) => SIZING_REASONS[code]);
  return labels.every(Boolean) ? [...new Set(labels)].join('、') : '需查看原因';
}

const MARKET_ERRORS = {
  FREE_DATA_VOLUME_INVALID: '行情来源的成交量格式未通过校验，已停止显示。请稍后重试或切换数据源。',
  FREE_DATA_VALUE_INVALID: '行情来源的价格或数值格式未通过校验，已停止显示。请切换数据源或稍后重试。',
  FREE_DATA_OHLC_INVALID: '行情来源的开高低收数据不一致，已停止显示。请切换数据源或稍后重试。',
  FREE_DATA_DUPLICATE_ROW: '行情来源包含重复记录，已停止显示。请稍后重试或切换数据源。',
  FREE_DATA_SECURITY_MISMATCH: '行情返回的证券代码与请求不一致，已停止显示。请检查标的代码。',
  FREE_DATA_UPSTREAM_UNAVAILABLE: '行情提供方暂时无法连接。请检查网络或稍后重试。',
  FREE_DATA_INTRADAY_UNAVAILABLE: '分钟行情暂时无法读取。请稍后重试或在设置中切换数据源。',
  FREE_DATA_BSE_HISTORY_MISSING: '当前数据源没有该北交所证券的日线历史记录；已保留原始缺失状态，请稍后重试或查看其他来源。',
  FREE_DATA_BSE_INTRADAY_MISSING: '当前数据源没有该北交所证券的分钟行情；日线可用性不会推断分钟数据可用。',
  MARKET_UPSTREAM_UNAVAILABLE: '行情提供方暂时不可用。请检查网络或稍后重试。',
  MARKET_DATA_EMPTY: '该证券当前没有可显示的行情记录。请检查标的代码或切换周期。',
};

export function marketErrorText(error) {
  const code = typeof error === 'string'
    ? error
    : error?.body?.error || error?.message || '';
  if (typeof code !== 'string' || !code) return '行情暂时不可用；未显示示例价格。请稍后重试。';
  return `${MARKET_ERRORS[code] || '行情未通过后端校验，已停止显示。请检查标的代码、网络或数据源。'}（诊断码：${code}）`;
}

const STAGES = {
  BOOTSTRAP_NOT_READY: { label: '启动未就绪', cls: 'pill-warning' },
  ACCOUNT_SETUP_NOT_READY: { label: '账户待设置', cls: 'pill-warning' },
  ENGINEERING_VALIDATION: { label: '工程验证中', cls: 'pill-warning' },
};

export function stageBadge(stage, state = null) {
  const creditAccount = state?.account_setup?.account?.account_type === 'PAPER_CREDIT';
  const info = stage === 'ACCOUNT_SETUP_NOT_READY' && creditAccount
    ? { label: '信用交易未接入', cls: 'pill-warning' }
    : stage === 'ACCOUNT_SETUP_NOT_READY' && state?.account_assembly?.status === 'ASSEMBLED'
      ? { label: '已装配 · 待启动检查', cls: 'pill-warning' }
      : STAGES[stage] || { label: stage || '未知', cls: 'pill-neutral' };
  return `<span class="pill ${info.cls}"><span class="pill-dot" aria-hidden="true"></span>${esc(info.label)}</span>`;
}

export function emptyState(icon, title, detail = '') {
  return `<div class="empty" role="status">
    <div class="empty-icon" aria-hidden="true">${esc(icon)}</div>
    <p>${esc(title)}</p>
    ${detail ? `<p class="field-hint">${esc(detail)}</p>` : ''}
  </div>`;
}

export function tile(key, value, detail = '') {
  return `<div class="tile"><div class="k">${esc(key)}</div>
    <div class="v">${value}</div>
    ${detail ? `<div class="d">${esc(detail)}</div>` : ''}</div>`;
}

export function notes(title, body) {
  return `<div class="wrapnote"><strong>${esc(title)}</strong>${esc(body)}</div>`;
}

// The backend formats timestamps as ISO strings.  Display them in local time
// without inventing a value when the input is not parseable.
export function when(value) {
  if (!value) return '—';
  // A daily bar carries a date, not an observed instant at local 08:00.
  if (/^\d{4}-\d{2}-\d{2}$/.test(String(value))) return String(value);
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) return esc(value);
  const pad = (n) => String(n).padStart(2, '0');
  return `${parsed.getFullYear()}-${pad(parsed.getMonth() + 1)}-${pad(parsed.getDate())} ` +
    `${pad(parsed.getHours())}:${pad(parsed.getMinutes())}`;
}
