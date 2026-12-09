// Local sandbox simulated paper trading + A-share 5-role multi-agent team & autopilot UI.
// Strictly opt-in local virtual practice (no broker / no live capital).

import {
  newCommandKey,
  get,
  post,
  enableLocalSandbox,
  queryLocalSandboxHistory,
  pauseLocalSandbox,
  resumeLocalSandbox,
  disableLocalSandbox,
  resetLocalSandbox,
  advanceLocalSandboxDay,
  previewLocalSandboxOrder,
  submitLocalSandboxOrder,
  adjustLocalSandboxCash,
  cancelLocalSandboxOrder,
  closeLocalSandboxPosition,
  updateLocalSandboxPrice,
  runLocalSandboxResearch,
  saveLocalSandboxTeamConfig,
  observeLocalSandboxNow,
  decideLocalSandboxProposal,
  dispatchSandboxChat,
  resolveSandboxSymbol,
  updateSandboxWatchlist,
  updateSandboxStrategy,
  undoSandboxAction,
  runSandboxEodReview,
  manageLocalSandboxIntradayAlerts,
  cancelLocalSandboxCooldown,
} from '../api.js';
import { esc, money, num, when } from '../terminal/format.js';
import { getState, mutate, refresh } from '../terminal/store.js';
import { completeCommandIntent, retryCommandKey } from '../terminal/command.js';

let sandboxFeedback = null;
let sandboxScheduledTaskAction = null;
let sandboxScheduledTaskEditor = null;
let sandboxScheduledTaskHistory = null;
let sandboxPreview = null;
let sandboxCashPending = false;
let sandboxCashRequest = null;
let sandboxCashReceipt = null;
let sandboxTicketResolution = null;
const sandboxTicketRequests = new WeakMap();
const sandboxTicketOrderIntent = 'sandbox-ticket-order';
let sandboxTicketSubmitting = false;
let sandboxResearchRunning = false;
let sandboxResearchError = '';
let sandboxLastMarketContext = { symbol: '', referencePrice: '', quoteSource: '', bars: [] };
let restoredActionCards = new Map();
const sandboxHistoryPages = { orders: null, fills: null };
let sandboxHistoryAccountId = '';

// Multi-agent team & autopilot UI state
let sandboxDockTab = 'positions'; // 'positions' | 'ticket' | 'autopilot'
let sandboxChatMode = 'auto';
let sandboxPositionsTab = 'holdings';
let sandboxEditingStrategy = '';
let sandboxDispatchCards = [];
let sandboxDispatchSeq = 0;
let sandboxPreferencesHandler = null;
let sandboxChatOptionsProvider = null;
let sandboxIncludeContext = true;
let sandboxTeamRunning = false;
let sandboxTeamError = '';
let sandboxGrantRetry = null;
let sandboxLastFailedRequest = null;
let sandboxCooldownAction = null;
let sandboxIntradayAlertAction = null;
let sandboxProposalFeedback = null;
let sandboxProposalBusy = false;
let sandboxErrorThreadId;
let sandboxObserveRunning = false;
let sandboxConfigNotice = '';
let sandboxAvailableModels = [];
let sandboxRoleCatalogLoaded = false;
let sandboxRoleCatalogRequest = null;
let sandboxRoleCatalogError = '';
let sandboxRoleEntryMounted = false;
const sandboxRoleSaving = new Set();
const sandboxRoleNotices = new Map();

function sandboxRoleDeepLink() {
  return (globalThis.location?.hash ?? globalThis.window?.location?.hash) === '#/sandbox-roles';
}

async function loadSandboxRoleModels() {
  if (sandboxRoleCatalogRequest) return sandboxRoleCatalogRequest;
  sandboxRoleCatalogRequest = (async () => {
    try {
      const result = await post('/api/workbench/home_personal_chat_options', {});
      setLocalSandboxAvailableModels(result.models);
      sandboxRoleCatalogLoaded = true;
      sandboxRoleCatalogError = '';
    } catch (error) {
      sandboxRoleCatalogError = sandboxErrorMessage(error);
    }
  })();
  try {
    await sandboxRoleCatalogRequest;
  } finally {
    sandboxRoleCatalogRequest = null;
  }
}

export function setLocalSandboxAvailableModels(models) {
  sandboxAvailableModels = Array.isArray(models) ? models.slice() : [];
}

export function setSandboxDisplayPreferencesHandler(handler) {
  sandboxPreferencesHandler = handler;
}

export function setSandboxChatOptionsProvider(provider) {
  sandboxChatOptionsProvider = provider;
}

export function selectSandboxWatchlistSymbol(symbol, sandbox = getState()?.local_sandbox) {
  if (sandbox?.multi_agent?.symbol_strategies?.[symbol]) {
    sandboxDockTab = 'positions';
    sandboxPositionsTab = 'strategies';
  }
}

function syncSandboxDisplayPreferences(result, originSymbol) {
  if (result) sandboxPreferencesHandler?.(result.display_preferences, result, originSymbol);
}

const SANDBOX_ERROR_LABELS = {
  SANDBOX_NOT_ACTIVE: '本地沙盒模拟当前已暂停，请先点击「恢复模拟」后再下单。',
  SANDBOX_NOT_ENABLED: '本地沙盒模拟尚未开启，请先点击「进入手动模拟」。',
  SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED: '此云模型尚未获准读取沙盒脱敏上下文。',
  SANDBOX_SYMBOL_INVALID: '证券代码格式无效，请输入沪深京 A 股代码（如 002023.SZ、600519.SH 或 6 位代码）。',
  SANDBOX_SIDE_INVALID: '买卖方向无效，请选择买入或卖出。',
  SANDBOX_QUANTITY_INVALID: '数量必须是正整数。',
  SANDBOX_LOT_SIZE_REQUIRED: 'A 股买入须为 100 股（1 手）整数倍；卖出须为 100 股整数倍或一次性清仓全部可卖零股。',
  SANDBOX_PRICE_REQUIRED: '请填写限价，或先加载该标的的参考行情价。',
  SANDBOX_PRICE_INVALID: '价格必须是大于 0 的合法数字。',
  SANDBOX_INSUFFICIENT_CASH: '沙盒可用资金不足，请减少买入数量或调整限价。',
  SANDBOX_POSITION_NOT_FOUND: '当前沙盒账本中没有该标的持仓。',
  SANDBOX_T1_LOCKED: '今日买入受 A 股 T+1 限制，当日不可卖出；可点击顶部「推进至下一交易日 (T+1)」解锁后卖出。',
  SANDBOX_INSUFFICIENT_POSITION: '当前可卖数量不足。',
  SANDBOX_ORDER_NOT_FOUND: '未找到指定沙盒委托。',
  SANDBOX_LEDGER_RECOVERY_REQUIRED: '本地沙盒账本需要恢复。请保留原账本并从可用备份恢复。',
  SANDBOX_ORDER_NOT_CANCELLABLE: '该委托已成交或已撤单，无法再次撤销。',
  SANDBOX_RESEARCH_MODEL_UNAVAILABLE: '尚未保存可用模型，请先在设置页配置模型服务。',
  SANDBOX_TEAM_ALL_ROLES_FAILED: '五角色模型调用全部失败，请检查已保存的模型连接与网络状态。',
};

const ORDER_STATE_LABELS = {
  FILLED: ['已成交', 'pill-positive'],
  PENDING: ['挂单待触发', 'pill-warning'],
  CANCELLED: ['已撤单', 'pill-neutral'],
  EXPIRED: ['委托已到期', 'pill-neutral'],
};

const PENDING_ORDER_LABELS = {
  MARKET_CLOSED: '休市预约已受理',
  QUOTE_UNAVAILABLE: '等待合格盘中行情',
  LIMIT_NOT_REACHED: '等待触及限价',
  INSUFFICIENT_QUOTE_LIQUIDITY: '等待可撮合数量',
  WAITING_NEXT_OBSERVATION: '等待下一笔合格盘中行情',
  INSUFFICIENT_CASH_FOR_FEES: '可用资金暂不足以支付本次撮合费用',
};

function orderStatusLabel(order, status = order?.state) {
  const stateText = ORDER_STATE_LABELS[status]?.[0] || status || '状态未知';
  const reason = status === 'PENDING' ? PENDING_ORDER_LABELS[order?.pending_reason] : '';
  const progress = ['PENDING', 'CANCELLED', 'EXPIRED'].includes(status) && Number(order?.filled_quantity) > 0
    ? `已成交 ${num(order.filled_quantity)} 股，余 ${num(order.remaining_quantity)} 股` : '';
  const session = ['PENDING', 'EXPIRED'].includes(status) && order?.target_trade_date
    ? `目标交易日 ${order.target_trade_date}` : '';
  return [progress, reason || stateText, session].filter(Boolean).join(' · ');
}

function sandboxPreviewTerms(preview) {
  const filled = preview.expected_state === 'FILLED';
  const pending = preview.pending_reason === 'MARKET_CLOSED' ? '休市预约'
    : PENDING_ORDER_LABELS[preview.pending_reason] || '挂单待触发';
  const date = preview.target_trade_date ? ` · 目标交易日 ${preview.target_trade_date}` : '';
  const status = filled ? '预计模拟成交' : `提交后${pending}${date}`;
  const price = filled ? preview.expected_fill_price : preview.limit_price;
  return { status, price: price == null ? '' : `${filled ? '' : '限价 '}¥${price}`, filled };
}

function acceptedSandboxReceipt(receipt) {
  return ['PENDING', 'FILLED', 'CANCELLED', 'EXPIRED'].includes(receipt?.status) && Boolean(receipt.order?.order_id);
}

function sandboxRecoveryNotice(sandbox) {
  return `<p class="lock-hint" data-sandbox-recovery-required role="alert">${esc(sandbox.message || SANDBOX_ERROR_LABELS.SANDBOX_LEDGER_RECOVERY_REQUIRED)}</p>`;
}

const ACTION_BADGES = {
  BUY: ['建议买入', 'pill-rise'],
  ADD: ['建议加仓', 'pill-rise'],
  REDUCE: ['建议减仓', 'pill-fall'],
  EXIT: ['建议清仓', 'pill-fall'],
  HOLD: ['建议观望', 'pill-neutral'],
};

const TRIGGER_LABELS = {
  USER_CHAT: '对话召集',
  MANUAL_OBSERVATION: '手动巡检',
  SCHEDULED_PATROL: '定时巡检',
  PRICE_ALERT_TRIGGERED: '价格异动',
  STOP_LOSS_TRIGGERED: '止损预警',
  TAKE_PROFIT_TRIGGERED: '止盈预警',
};

function sandboxWorkbenchStatus(sandbox) {
  const ap = sandbox?.multi_agent?.autopilot || {};
  if (sandbox?.status === 'RECOVERY_REQUIRED') return { key: 'recovery', label: '沙盒账本需恢复', tone: 'negative' };
  if (!sandbox?.enabled) return { key: 'disabled', label: '沙盒未开启', tone: 'neutral' };
  if (!sandbox.active) return { key: 'paused', label: '沙盒已暂停', tone: 'warning' };
  if (ap.circuit_tripped_at) return { key: 'circuit', label: '已触发回撤熔断', tone: 'negative' };
  if (!ap.enabled) return { key: 'running', label: '沙盒运行中 · 盯盘已关闭', tone: 'neutral' };
  if (ap.worker_running === false) return { key: 'waiting', label: '后台巡检未运行', tone: 'warning' };
  if (ap.trading_hours_only !== false && ap.in_trading_session === false) {
    return { key: 'sleeping', label: '休市休眠', tone: 'warning' };
  }
  return { key: 'watching', label: ap.in_trading_session === true ? '盘中盯盘' : '全天盯盘', tone: 'positive' };
}

export function renderSandboxStatusControl(sandbox) {
  const { key, label, tone } = sandboxWorkbenchStatus(sandbox);
  const mode = sandbox?.multi_agent?.autopilot?.execution_mode === 'FULL_AUTO' ? '全自动' : '半自动';
  return `<span class="sandbox-status-control" data-sandbox-workbench-state="${key}">
    <span class="pill pill-${tone}">${label}${['watching', 'sleeping', 'waiting'].includes(key) ? ` · ${mode}` : ''}</span>
    ${key === 'recovery' ? '' : renderSandboxRunButton(sandbox)}
    ${key === 'circuit' ? '<button type="button" class="btn btn-sm" data-act="sandbox-stage-circuit-reset">解除熔断</button>' : ''}
  </span>`;
}

function renderSandboxRunButton(sandbox) {
  const ap = sandbox?.multi_agent?.autopilot || {};
  if (!sandbox?.enabled) return '<button type="button" class="btn btn-primary btn-sm" data-act="sandbox-enable-manual">进入手动模拟</button>';
  if (!sandbox.active) return '<button type="button" class="btn btn-primary btn-sm" data-act="sandbox-resume">恢复模拟</button>';
  if (sandbox?.active && (ap.circuit_tripped_at || (ap.enabled && ap.execution_mode === 'FULL_AUTO'))) {
    return (ap.enabled && ap.execution_mode === 'FULL_AUTO'
      ? '<button type="button" class="btn btn-sm" data-act="sandbox-stop-automatic">停止全自动模拟</button>' : '')
      + '<button type="button" class="btn btn-sm" data-act="sandbox-pause">暂停沙盒</button>';
  }
  return `<button type="button" class="btn btn-primary btn-sm" data-act="sandbox-enable"${ap.circuit_tripped_at ? ' disabled' : ''}>启动全自动模拟</button>
    ${sandbox?.active ? '<button type="button" class="btn btn-sm" data-act="sandbox-pause">暂停沙盒</button>' : '<button type="button" class="btn btn-sm" data-act="sandbox-enable-manual">进入手动模拟</button>'}`;
}

function sandboxErrorMessage(error) {
  const code = error?.body?.code || error?.body?.error || error?.code || '';
  const serverMsg = typeof error?.body?.message === 'string' && error.body.message !== code
    ? error.body.message : '';
  return serverMsg || SANDBOX_ERROR_LABELS[code] || error?.message || '沙盒操作未完成，请重试。';
}

export function signedSandboxMoney(raw) {
  const n = Number(raw);
  if (!Number.isFinite(n)) return '¥0.00';
  const fixed = money(Math.abs(n).toFixed(2));
  if (n > 0) return `+¥${fixed}`;
  if (n < 0) return `−¥${fixed}`;
  return '¥0.00';
}

function signedMoney(raw) {
  return signedSandboxMoney(raw);
}

function pnlTone(raw) {
  const n = Number(raw);
  if (!Number.isFinite(n) || n === 0) return '';
  return n > 0 ? 'pos' : 'neg';
}

export function getSandboxChatMode() {
  return sandboxChatMode;
}

export function getSandboxIncludeContext() {
  return sandboxIncludeContext;
}

export function isSandboxTeamBusy() {
  return sandboxTeamRunning || sandboxObserveRunning;
}

export function setLocalSandboxMarketContext({ symbol = '', referencePrice = '', quoteSource = '', asOf = '', bars = [] } = {}) {
  const nextSymbol = String(symbol || '').trim();
  if (nextSymbol !== sandboxLastMarketContext.symbol) sandboxTicketResolution = null;
  sandboxLastMarketContext = {
    symbol: nextSymbol,
    referencePrice: referencePrice !== null && referencePrice !== undefined && String(referencePrice).trim() !== ''
      ? String(referencePrice).trim()
      : '',
    quoteSource: String(quoteSource || '').trim(),
    asOf,
    bars: Array.isArray(bars) ? bars.slice(-30) : [],
  };
}

export function getLocalSandboxMarketContext() {
  return { ...sandboxLastMarketContext };
}

export function renderLocalSandboxKpiMetrics(sandbox) {
  if (sandbox?.status === 'RECOVERY_REQUIRED') return sandboxRecoveryNotice(sandbox);
  if (!sandbox?.enabled) return null;
  const amount = (value, signed = false) => value == null || value === '' || !Number.isFinite(Number(value))
    ? '—' : signed ? signedMoney(value) : `¥${money(value)}`;
  const metrics = [
    ['net-assets', '总资产', amount(sandbox.total_equity), '沙盒总权益', ''],
    ['daily', '持仓浮动盈亏', amount(sandbox.unrealized_pnl, true), `已实现 ${amount(sandbox.realized_pnl, true)}`, pnlTone(sandbox.unrealized_pnl)],
    ['positions', '持仓市值', amount(sandbox.market_value), `持仓 ${sandbox.position_count ?? '—'} 只`, ''],
    ['available', '可用资金', amount(sandbox.available_cash), `挂单冻结 ${amount(sandbox.reserved_cash)}`, ''],
    ['cumulative', '累计盈亏', amount(sandbox.cumulative_pnl, true), `净投入本金 ${amount(sandbox.contributed_capital ?? sandbox.initial_cash)}`, pnlTone(sandbox.cumulative_pnl)],
  ];
  return `<section class="desk-overview" data-sandbox-kpi aria-label="账户总览">
    <header><h2>账户总览</h2>${sandbox.sandbox_day ? `<span>模拟交易日 ${esc(sandbox.sandbox_day)}</span>` : ''}
      <button type="button" class="paper-home-text-button" data-act="nav" data-view="ledger">查看账本 ›</button></header>
    <div class="paper-home-metrics paper-home-metrics-sandbox">${metrics.map(([key, label, text, note, tone]) =>
      `<div class="paper-home-metric" data-pnl="${key}"><span>${esc(label)}</span><strong class="${tone}">${esc(text)}</strong><small>${esc(note)}</small></div>`
    ).join('')}</div></section>`;
}

function patrolSeconds(ap) {
  return ap.poll_interval_seconds ?? (ap.poll_interval_minutes ?? 15) * 60;
}

function patrolLabel(seconds) {
  return seconds % 60 ? `${seconds} 秒` : `${seconds / 60} 分钟`;
}

export function renderLocalSandboxControlBanner(state, { showRunControl = true } = {}) {
  const sandbox = state?.local_sandbox;
  if (sandbox?.status === 'RECOVERY_REQUIRED') return sandboxRecoveryNotice(sandbox);
  if (!sandbox?.enabled) {
    return `<div class="local-sandbox-entry" data-local-sandbox-entry data-sandbox-workbench-state="disabled">
      <div class="local-sandbox-entry-copy">
        <strong>开启研究工作台</strong>
        <p class="field-hint">用中文管理自选、制定逐票策略。委托只进入本地模拟账本。</p>
      </div>
      <div class="toolbar-inline">
        ${showRunControl ? renderSandboxRunButton(sandbox) : ''}
      </div>
    </div>`;
  }
  const active = sandbox.active === true;
  const ap = sandbox.multi_agent?.autopilot || {};
  const apEnabled = ap.enabled === true;
  const transferControl = sandbox.multi_agent?.transfer_control;
  const apModeLabel = ap.execution_mode === 'FULL_AUTO' ? '全自动闭环' : '半自动确认';
  const apSleeping = apEnabled && ap.trading_hours_only !== false && ap.in_trading_session === false;
  const apBadgeText = apEnabled
    ? (apSleeping
      ? `自动盯盘待机中 · ${apModeLabel}（休市休眠）`
      : ap.worker_running === false ? `后台巡检未运行 · ${apModeLabel}` : `自动盯盘运行中 · ${apModeLabel}（每 ${patrolLabel(patrolSeconds(ap))}）`)
    : '自动盯盘未开启';
  return `<div class="local-sandbox-bar" data-local-sandbox-bar data-sandbox-status="${esc(sandbox.status)}" data-sandbox-workbench-state="${sandboxWorkbenchStatus(sandbox).key}">
    <div class="local-sandbox-bar-head">
      <div class="local-sandbox-bar-title">
        <span class="pill ${active ? 'pill-positive' : 'pill-warning'}">${active ? '运行中 · 本地沙盒模拟' : '已暂停 · 本地沙盒模拟'}</span>
        <strong>交易日 ${esc(sandbox.sandbox_day || '—')}</strong>
        <span class="pill ${!active ? 'pill-neutral' : apEnabled ? (apSleeping ? 'pill-warning' : 'pill-positive') : 'pill-neutral'}" data-sandbox-autopilot-pill>${esc(active ? apBadgeText : '沙盒暂停期间停止自动盯盘')}</span>
        ${ap.circuit_tripped_at ? '<span class="pill pill-negative" data-sandbox-circuit-pill>⚡ 已触发回撤熔断</span>' : ''}
        ${ap.last_cycle_summary ? `<span class="field-hint sandbox-last-cycle">${esc(ap.last_cycle_summary)}</span>` : ''}
      </div>
      <div class="toolbar-inline local-sandbox-bar-actions">
        <button type="button" class="btn btn-sm" data-act="sandbox-observe-now"${sandboxObserveRunning || !active ? ' disabled' : ''}>${sandboxObserveRunning ? '巡检研判中…' : '立即巡检'}</button>
        ${showRunControl ? renderSandboxRunButton(sandbox) : ''}
        ${showRunControl && ap.circuit_tripped_at ? '<button type="button" class="btn btn-sm" data-act="sandbox-stage-circuit-reset">解除熔断</button>' : ''}
        <button type="button" class="btn btn-sm" data-act="sandbox-advance-day" title="模拟进入下一个交易日，解锁今日买入持仓的 A 股 T+1 可卖额度">推进至下一交易日 (T+1)</button>
        <details class="sandbox-more-menu">
          <summary class="btn btn-sm">更多 ▾</summary>
          <div class="sandbox-more-menu-pop">
            <button type="button" class="btn btn-sm" data-act="sandbox-reset">清空并重置沙盒账本</button>
            <button type="button" class="btn btn-sm" data-act="sandbox-disable">退出沙盒</button>
          </div>
        </details>
      </div>
    </div>
    ${['RETIRED', 'RECEIVED_MANUAL'].includes(transferControl?.state)
      ? `<p class="lock-hint" data-sandbox-transfer-control role="status">此模拟账户已迁出/接收移交，当前保持暂停和手动模式。另一设备可能仍保有副本；离线移交无法强制停掉副本。若明确要由本机重新取得执行权，请先关闭应用，再运行 <code>QuantVista-Simulation-x64.exe --sandbox-transfer-reacquire ${esc(transferControl.transfer_id)}</code>，随后手动启用。账户 ${esc(transferControl.account_id)} · 导出时间 ${esc(transferControl.exported_at || '未知')}。</p>`
      : ''}
    <div data-sandbox-cash-form>
      <h3>模拟资金</h3>
      <p class="field-hint" id="sandbox-cash-help">当前可用资金 ¥${money(sandbox.available_cash)}。修改时填写调整后的目标可用资金，追加时填写新增金额。资金调整不计入盈亏，持仓和挂单冻结资金保持原状。</p>
      <div class="toolbar-inline">
        <label class="field"><span>资金操作</span><select id="sandbox-cash-action" class="select" data-draft-preserve><option value="deposit">追加资金</option><option value="set_available">修改可用资金</option></select></label>
        <label class="field"><span>金额（元）</span><input id="sandbox-cash-amount" class="input" inputmode="decimal" autocomplete="off" aria-describedby="sandbox-cash-help" data-draft-preserve></label>
        <button type="button" class="btn btn-sm" data-act="sandbox-adjust-cash"${sandboxCashPending ? ' disabled' : ''}>确认资金调整</button>
      </div>
      <div data-sandbox-cash-result role="status">${esc(sandboxCashReceipt || '')}</div>
    </div>
  </div>`;
}

function renderSandboxFeedbackMarkup() {
  const parts = [];
  if (sandboxPreview) {
    const p = sandboxPreview;
    const terms = sandboxPreviewTerms(p);
    parts.push(`<div class="local-sandbox-preview" data-sandbox-preview role="status">
      <strong>委托预览</strong> · ${esc(p.side === 'BUY' ? '买入' : '卖出')} <strong>${esc(p.symbol)}</strong> ${num(p.quantity)} 股${terms.price ? ` @ ${esc(terms.price)}` : ''} · ${esc(terms.status)}
      <div class="field-hint">${terms.filled ? '预计成交额' : '按限价估算金额'} ¥${esc(p.notional)} · 佣金 ¥${esc(p.fees?.commission)} · 过户费 ¥${esc(p.fees?.transfer_fee)} · 印花税 ¥${esc(p.fees?.stamp_duty)} · 合计费用 ¥${esc(p.fees?.total)} · 预计交易后可用资金 ¥${esc(p.estimated_cash_after)}</div>
    </div>`);
  }
  if (sandboxFeedback) {
    const cls = sandboxFeedback.kind === 'error' ? 'lock-hint' : 'local-sandbox-notice';
    parts.push(`<div class="${cls}" data-sandbox-feedback role="status" aria-live="polite">${esc(sandboxFeedback.text)}</div>`);
  }
  return parts.join('');
}

function renderSandboxPositionsTable(sandbox, active) {
  const positions = Array.isArray(sandbox?.positions) ? sandbox.positions : [];
  if (!positions.length) {
    return '<p class="field-hint" data-sandbox-positions-empty>当前沙盒空仓。可在右侧「五角色联席」直接商讨买入，或切到「快捷下单」演练。</p>';
  }
  return `<div class="table-wrap" data-sandbox-positions><table class="data-table">
    <thead><tr><th>标的</th><th>总持仓</th><th>可卖 (T+1)</th><th>成本均价</th><th>持仓标记价</th><th>市值</th><th>浮动盈亏</th><th>操作</th></tr></thead>
    <tbody>${positions.map((pos) => {
      const canSell = active && Number(pos.available_quantity) > 0;
      const t1Locked = Number(pos.t1_locked_quantity || 0) > 0;
      const name = sandboxWatchlistItem(sandbox.multi_agent || {}, pos.symbol)?.name;
      const strategy = sandbox.multi_agent?.symbol_strategies?.[pos.symbol];
      const strategyLabel = { ACTIVE: '策略生效', DRAFT: '草稿', PAUSED: '已暂停' }[strategy?.status];
      return `<tr>
        <td class="desk-position-name"><strong>${esc(name || pos.symbol)}</strong>
          ${name ? `<small>${esc(pos.symbol)}</small>` : ''}${strategyLabel ? `<small class="desk-position-strategy">${strategyLabel}</small>` : ''}</td>
        <td class="tabular-nums">${num(pos.quantity)}</td>
        <td class="tabular-nums">${num(pos.available_quantity)}${t1Locked ? ` <span class="field-hint">(T+1锁 ${num(pos.t1_locked_quantity)})</span>` : ''}</td>
        <td class="tabular-nums">¥${money(pos.avg_cost)}</td>
        <td class="tabular-nums">¥${money(pos.last_price)}</td>
        <td class="tabular-nums">¥${money(pos.market_value)}</td>
        <td class="tabular-nums ${pnlTone(pos.unrealized_pnl)}">${esc(signedMoney(pos.unrealized_pnl))} (${esc(pos.unrealized_pnl_pct)}%)</td>
        <td><details class="workbench-details" data-sandbox-close-options><summary>${t1Locked ? '卖出可卖部分' : '平仓'}</summary>
          <p>可卖 ${num(pos.available_quantity)} 股 · 标记价 ¥${money(pos.last_price)}。${t1Locked ? 'T+1 锁定的股份将保留。' : ''}已有挂单仍按原委托处理。</p>
          ${[['仅卖出，保留自动设置', false], ['卖出并关闭该票自动交易', true]].map(([label, stop]) =>
            `<button type="button" class="btn btn-sm" data-act="sandbox-close-position" data-sandbox-account="${esc(sandbox.account_id)}" data-sandbox-symbol="${esc(pos.symbol)}" data-sandbox-price="${esc(pos.last_price)}" data-close-quantity="${esc(pos.available_quantity)}" data-stop-auto="${stop}"${canSell ? '' : ' disabled'}>${label}</button>`).join(' ')}
        </details></td>
      </tr>`;
    }).join('')}</tbody>
    <tfoot><tr><td colspan="5">合计（${positions.length} 只）</td><td>¥${money(sandbox.market_value)}</td><td>${esc(signedMoney(sandbox.unrealized_pnl))}</td><td></td></tr></tfoot>
  </table></div>`;
}

const QUOTE_CHANNEL_LABELS = { LOCAL_BRIDGE: '本地授权盘口桥', COMMERCIAL_API: '商业授权盘口',
  PUBLIC_L1_PRACTICE: '公开五档演练', NONE: '暂无可用盘口' };

function quoteModeText(sandbox) {
  return (sandbox.execution_quote_mode || sandbox.multi_agent?.execution_quote_mode) === 'STRICT_AUTHORIZED_BRIDGE_ONLY'
    ? '仅使用本地或商业授权盘口' : '优先使用授权盘口，缺少时使用公开五档演练';
}

function renderSandboxOrdersTable(sandbox, { limit = 8, useHistoryPage = true } = {}) {
  const fullPage = useHistoryPage ? sandboxHistoryPages.orders : null;
  const rawOrders = Array.isArray(sandbox?.orders) ? sandbox.orders : [];
  const orders = fullPage ? fullPage.items : rawOrders.slice().reverse().slice(0, limit);
  if (!orders.length) {
    return '<p class="field-hint" data-sandbox-orders-empty>暂无沙盒委托记录。</p>';
  }
  const waitingForBook = orders.some((order) => order.state === 'PENDING' && order.pending_reason === 'QUOTE_UNAVAILABLE');
  const bookHelp = waitingForBook ? `<details class="workbench-details" data-sandbox-execution-quote-help>
    <summary>如何接入模拟撮合盘口</summary>
    <p>当前设置：${quoteModeText(sandbox)}。连续竞价时有新盘口且对手价满足限价后，按可见数量模拟成交。公开参考盘口模拟成交，非交易所撮合。</p>
    <p><a href="/assets/miniqmt_execution_quotes.py.txt" download="miniqmt_execution_quotes.py">下载 MiniQMT 盘口脚本</a>，运行 <code>python miniqmt_execution_quotes.py --help</code> 查看参数。</p>
    <p>登录已获相应用途授权的 MiniQMT，使用装有券商配套 xtquant 的 Python，将脚本指向当前账户的本地资料目录。按提供方的盘口数量单位选择 <code>SHARE</code>（股）或 <code>LOT_100</code>（每手 100 股）。</p>
  </details>` : '';
  return `${bookHelp}<div class="table-wrap" data-sandbox-orders><table class="data-table">
    <thead><tr><th>时间</th><th>方向</th><th>标的</th><th>数量</th><th>限价 / 成交价</th><th>费用</th><th>状态</th><th>操作</th></tr></thead>
    <tbody>${orders.map((order) => {
      const label = orderStatusLabel(order);
      const pill = ORDER_STATE_LABELS[order.state]?.[1] || 'pill-neutral';
      const pending = order.state === 'PENDING';
      const priceText = order.fill_price ? `限 ¥${money(order.limit_price)} / 成 ¥${money(order.fill_price)}` : `限 ¥${money(order.limit_price)}`;
      return `<tr>
        <td>${esc(when(order.filled_at || order.created_at))}</td>
        <td><strong>${esc(order.side === 'BUY' ? '买入' : '卖出')}</strong></td>
        <td>${esc(order.symbol)}${order.price_rule ? `<details><summary>规则来源</summary>${esc(order.price_rule.rule_id)} · 第 ${esc(order.price_rule.trigger_no)} 次<p>${esc(ruleTermsText(order.price_rule.terms || {}))}</p>${esc(order.price_rule.trigger_quote?.as_of || '')}</details>` : ''}</td>
        <td class="tabular-nums">${num(order.quantity)}</td>
        <td class="tabular-nums">${esc(priceText)}</td>
        <td class="tabular-nums">${order.fees?.total ? `¥${money(order.fees.total)}` : '—'}</td>
        <td><span class="pill ${pill}">${esc(label)}</span>${pending ? ` <small>${QUOTE_CHANNEL_LABELS[order.last_execution_channel] || QUOTE_CHANNEL_LABELS.NONE}</small>` : ''}</td>
        <td>${pending ? `<button type="button" class="btn btn-sm" data-act="sandbox-cancel-order" data-sandbox-order="${esc(order.order_id)}">撤单</button>` : '—'}</td>
      </tr>`;
    }).join('')}</tbody>
  </table></div>`;
}

function renderSandboxHistoryControls(kind, compact) {
  if (compact) return '';
  const page = sandboxHistoryPages[kind];
  const filters = page?.filters || {};
  const title = kind === 'orders' ? '委托' : '成交';
  const pager = page
    ? `<span class="field-hint" data-sandbox-history-count>共 ${num(page.total_count)} 条 · 第 ${num(page.page_index || 1)} 页</span>
      <button type="button" class="btn btn-sm" data-act="sandbox-history-page" data-kind="${kind}" data-direction="newer"${page.newer_cursor ? '' : ' disabled'}>上一页</button>
      <button type="button" class="btn btn-sm" data-act="sandbox-history-page" data-kind="${kind}" data-direction="older"${page.older_cursor ? '' : ' disabled'}>下一页</button>`
    : `<button type="button" class="btn btn-sm" data-act="sandbox-history-page" data-kind="${kind}" data-direction="latest">载入完整${title}历史</button>`;
  return `<div class="toolbar-inline sandbox-history-controls" data-sandbox-history-controls data-kind="${kind}">
    <label class="field"><span>证券筛选</span><input type="text" maxlength="16" data-sandbox-history-symbol value="${esc(filters.symbol || '')}" placeholder="如 600519.SH"></label>
    <label class="field"><span>方向筛选</span><select data-sandbox-history-side>
      <option value=""${!filters.side ? ' selected' : ''}>全部</option>
      <option value="BUY"${filters.side === 'BUY' ? ' selected' : ''}>买入</option>
      <option value="SELL"${filters.side === 'SELL' ? ' selected' : ''}>卖出</option>
    </select></label>
    <button type="button" class="btn btn-sm" data-act="sandbox-history-filter" data-kind="${kind}">查询${title}历史</button>
    ${pager}
  </div>`;
}

function renderSandboxFillsTable(sandbox, compact) {
  const page = compact ? null : sandboxHistoryPages.fills;
  const fills = page ? page.items : Array.isArray(sandbox?.fills) ? sandbox.fills.slice().reverse().slice(0, 20) : [];
  return `${renderSandboxHistoryControls('fills', compact)}${fills.length
    ? `<div class="table-wrap"><table class="data-table"><thead><tr><th>成交时间</th><th>成交号</th><th>方向</th><th>标的</th><th>数量</th><th>成交价</th><th>成交额</th><th>总费用</th><th>已实现盈亏</th></tr></thead><tbody>${fills.map((f) => `<tr><td>${esc(when(f.filled_at))}</td><td>${esc(f.fill_id)}${f.quote_tier === 'PUBLIC_L1_PRACTICE' ? '<small>公开参考盘口模拟成交，非交易所撮合</small>' : ''}</td><td>${esc(f.side === 'BUY' ? '买入' : '卖出')}</td><td>${esc(f.symbol)}</td><td class="tabular-nums">${num(f.quantity)}</td><td class="tabular-nums">¥${money(f.fill_price)}</td><td class="tabular-nums">¥${money(f.notional)}</td><td class="tabular-nums">¥${money(f.fees?.total)}</td><td class="tabular-nums ${pnlTone(f.realized_pnl)}">${esc(signedMoney(f.realized_pnl))}</td></tr>`).join('')}</tbody></table></div>`
    : '<p class="field-hint">暂无成交明细。</p>'}`;
}

function renderObservationsMiniTable(multiAgent) {
  const obsMap = multiAgent?.last_observations || {};
  const rows = Object.values(obsMap);
  if (!rows.length) return '';
  return `<div class="sandbox-obs-section">
    <h4>最新自动巡检行情（${rows.length}）</h4>
    <div class="table-wrap"><table class="data-table">
      <thead><tr><th>标的</th><th>参考价 / 行情时间</th><th>巡检变动</th><th>MA5 / MA20</th><th>状态</th></tr></thead>
      <tbody>${rows.slice(0, 8).map((row) => `<tr>
        <td><strong>${esc(row.symbol)}</strong></td>
        <td class="tabular-nums">${row.last_price ? `¥${esc(row.last_price)}${row.as_of ? ` <small class="field-hint">${esc(row.as_of)}</small>` : ''}` : '—'}</td>
        <td class="tabular-nums ${pnlTone(row.change_since_obs_pct)}">${row.change_since_obs_pct != null ? `${row.change_since_obs_pct > 0 ? '+' : ''}${esc(row.change_since_obs_pct)}%` : '首次记录'}</td>
        <td class="tabular-nums">${row.ma5 ? `¥${esc(row.ma5)}` : '—'} / ${row.ma20 ? `¥${esc(row.ma20)}` : '—'}</td>
        <td><span class="field-hint">${esc(row.alert_reason || '正常观测')}</span></td>
      </tr>`).join('')}</tbody>
    </table></div>
  </div>`;
}

function renderSandboxRoleSettings(ma, availableModels = []) {
  const roles = Array.isArray(ma.roles) && ma.roles.length ? ma.roles : [
    { role_id: 'market_analyst', label: '行情技术分析师' },
    { role_id: 'fundamental_analyst', label: '基本面研究员' },
    { role_id: 'news_announcement_analyst', label: '公告与舆情情报员' },
    { role_id: 'counter_reviewer', label: '反方风控质疑官' },
    { role_id: 'synthesizer', label: '首席策略决策官' },
  ];
  const roleModels = ma.role_models || {};
  const modelList = availableModels.length ? availableModels : sandboxAvailableModels;
  const modelOptionsMarkup = (current) => {
    const curVal = current?.model ? JSON.stringify([current.service_id || 'default', current.model]) : '';
    const opts = ['<option value="">跟随默认模型</option>'];
    for (const row of modelList) {
      const val = JSON.stringify([row.service_id || 'default', row.model]);
      const tag = `${row.remote ? '云端' : '本机'} · ${row.service_label || row.service_id || 'default'}`;
      opts.push(`<option value="${esc(val)}"${val === curVal ? ' selected' : ''}>${esc(row.model)}（${esc(tag)}）</option>`);
    }
    if (curVal && !modelList.some((r) => JSON.stringify([r.service_id || 'default', r.model]) === curVal)) {
      opts.push(`<option value="${esc(curVal)}" selected>${esc(current.model)}（当前目录不可用）</option>`);
    }
    return opts.join('');
  };
  return `<section class="sandbox-cfg-group" id="sandbox-role-models" aria-labelledby="sandbox-role-models-title">
    <h4 id="sandbox-role-models-title" tabindex="-1">五角色模型分配</h4>
    <p class="field-hint">从已保存服务的快速模型和深度模型中选择。添加其他模型时，请先在<a href="/settings.html?advanced=1#named-model-services">模型服务设置</a>保存。每个角色单独保存。</p>
    ${sandboxRoleCatalogError ? `<p class="lock-hint" role="status">${esc(sandboxRoleCatalogError)}</p>` : ''}
    ${!modelList.length && sandboxRoleCatalogLoaded ? '<p class="field-hint">当前没有已保存的可用模型。</p>' : ''}
    <button type="button" class="btn btn-sm" data-act="sandbox-refresh-role-models">刷新可选模型</button>
    <div class="sandbox-role-models-list">
      ${roles.map((role) => {
        const id = esc(role.role_id);
        const current = roleModels[role.role_id];
        const scope = esc(JSON.stringify([role.role_id, current?.service_id, current?.model]));
        const modelId = `sandbox-role-model-${id}`;
        return `<div class="sandbox-role-model-row" data-sandbox-role-config data-draft-scope="${scope}">
          <label for="${modelId}">${esc(role.label)}</label>
          <select class="select" id="${modelId}" data-role-model-select="${id}">${modelOptionsMarkup(current)}</select>
          <button type="button" class="btn btn-sm" data-act="sandbox-save-role-model"${sandboxRoleSaving.has(role.role_id) ? ' disabled' : ''}>保存该角色</button>
          <span class="field-hint" role="status">${esc(sandboxRoleNotices.get(role.role_id) || '')}</span>
        </div>`;
      }).join('')}
    </div>
  </section>`;
}

export function renderSandboxRoleSettingsEntry(state) {
  if (!sandboxRoleDeepLink()) {
    sandboxRoleEntryMounted = false;
    return '';
  }
  if (!sandboxRoleEntryMounted) {
    sandboxRoleEntryMounted = true;
    setTimeout(async () => {
      const title = globalThis.document?.getElementById('sandbox-role-models-title');
      if (!title) {
        sandboxRoleEntryMounted = false;
        return;
      }
      await loadSandboxRoleModels();
      if (!sandboxRoleDeepLink()) return;
      await refresh();
      const refreshedTitle = globalThis.document?.getElementById('sandbox-role-models-title');
      refreshedTitle?.scrollIntoView?.({ block: 'nearest' });
      refreshedTitle?.focus?.({ preventScroll: true });
    });
  }
  return `<div class="card">${renderSandboxRoleSettings(state?.local_sandbox?.multi_agent || {})}</div>`;
}

const ruleConditions = { ABOVE: '高于', BELOW: '低于', AT_OR_ABOVE: '达到或高于', AT_OR_BELOW: '达到或低于', CROSS_UP: '向上穿过', CROSS_DOWN: '向下穿过' };
const ruleStates = { ACTIVE: '已登记', PAUSED: '已暂停', CANCELLED: '已取消', COMPLETED: '已完成', EXPIRED: '已到期' };

function ruleTermsText(rule) {
  const terms = [];
  if (rule.condition_any?.length) terms.push(rule.condition_any.map(p => `${ruleConditions[p.condition]} ¥${p.threshold}`).join(' 或 '));
  else if (rule.threshold != null) terms.push(`${ruleConditions[rule.condition] || rule.condition} ¥${rule.threshold}`);
  if (rule.action === 'ADD') {
    terms.push(...(rule.add_ladder || []).map(step => `下跌 ${step.drop_pct}% 用预算的 ${step.budget_pct}% 加仓`));
  } else if (rule.action === 'ALERT') terms.push('提醒');
  else if (rule.quantity != null) terms.push(`${rule.action === 'SELL' ? '卖出' : '买入'} ${rule.quantity} 股`);
  if (rule.execution_limit_price != null) terms.push(`委托限价 ¥${rule.execution_limit_price}`);
  if (rule.total_budget != null) terms.push(`总预算 ¥${rule.total_budget}`);
  if (rule.schedule) terms.push(`交易日周${rule.schedule.weekdays.join('、')} 的 ${rule.schedule.times.join('、')}`);
  if (rule.filters?.moving_average_days) terms.push(`站上 ${rule.filters.moving_average_days} 日均线`);
  if (rule.filters?.volume_ratio_min) terms.push(`量比至少 ${rule.filters.volume_ratio_min} 倍`);
  const candles = rule.filters?.consecutive_candles;
  if (candles) terms.push(`连续 ${candles.count} 根已收盘 5 分钟 K 线${candles.direction === 'ABOVE' ? '收在阈值上方' : '收在阈值下方'}`);
  return terms.join(' · ');
}

function renderPriceRuleBook(ma, commitments) {
  const rules = ma.price_rules?.rules || [];
  const running = rules.filter(rule => rule.status === 'ACTIVE');
  const rows = [...rules].reverse().map(rule => {
    const actions = rule.status === 'ACTIVE' ? ['暂停', '取消'] : rule.status === 'PAUSED' ? ['恢复', '取消'] : [];
    const result = rule.last_execution;
    const used = Number(commitments?.[rule.rule_id] || 0);
    const stateText = rule.status === 'COMPLETED' && /RISK|REJECTED/.test(result?.outcome || '') ? '已结束，末次未执行' : ruleStates[rule.status] || rule.status;
    return `<details class="workbench-details" data-sandbox-rule-id="${esc(rule.rule_id)}">
      <summary>${esc(rule.symbol)} · ${esc(ruleTermsText(rule))} · ${esc(stateText)}</summary>
      <p>${esc(rule.rule_id)} · 已触发 ${esc(rule.trigger_count)} / ${esc(rule.max_triggers)} 次 · ${rule.valid_from ? esc(rule.valid_from) + ' 起，' : ''}有效至 ${esc(rule.valid_until)}</p>
      ${rule.total_budget != null ? `<p>已成交及挂单占用 ¥${money(used)} · 剩余预算 ¥${money(Number(rule.total_budget) - used)}</p>` : ''}
      ${result ? `<p>最近记录 · ${esc(result.summary)} ${esc(result.order_receipt?.order_id || '')}</p>` : ''}
      <button type="button" class="btn btn-sm" data-act="sandbox-price-rule-command" data-rule-command="查看规则 ${esc(rule.rule_id)} 执行记录">执行记录</button>
      ${actions.map(label => `<button type="button" class="btn btn-sm" data-act="sandbox-price-rule-command" data-rule-command="${esc(label + '规则 ' + rule.rule_id)}">${label}规则</button>`).join(' ')}
    </details>`;
  });
  return `<div class="sandbox-cfg-group" data-sandbox-price-rules><h4>价格规则 · 已登记 ${running.length} 条</h4>
    ${(ma.price_rules?.watchlist_groups || []).map(group => `<details><summary>动态自选 · ${esc(group.id)} · 已纳入 ${esc(group.seen.length)} / ${esc(group.max_members)} 只</summary>
      <p>${esc(ruleTermsText(group.terms))} · 有效至 ${esc(group.terms.valid_until)}</p>${group.last_skip ? `<p>${esc(group.last_skip)}</p>` : ''}
      ${group.cancelled ? '已取消' : `<button type="button" class="btn btn-sm" data-act="sandbox-price-rule-command" data-rule-command="取消动态规则 ${esc(group.id)}">停止动态规则</button>`}</details>`).join('')}
    ${ma.autopilot?.calendar_covered === false ? '<p class="field-hint">当前日期缺少已核实的交易日历，持仓自动解锁与定时规则需等待日历更新。</p>' : ''}
    ${running.length && !ma.autopilot?.worker_running ? '<p class="field-hint">巡检未运行，当前规则等待巡检。</p>' : ''}
    ${rows.join('') || '<p class="field-hint">暂无价格规则。可在对话中输入“今天海特高新跌破 8 元时提醒我一次”。</p>'}</div>`;
}

const scheduledTaskStatusLabels = {
  ACTIVE: '已启用', PAUSED: '已暂停', RUNNING: '运行中', COMPLETED: '已完成',
  FAILED: '运行失败', INTERRUPTED: '运行中断', MISSED: '漏跑',
};

const scheduledFrequencies = {
  trading_days: 'A 股交易日', daily: '每日', weekly: '每周', once: '仅一次', intraday_interval: '盘中间隔',
};
const scheduledWeekdays = ['星期一', '星期二', '星期三', '星期四', '星期五', '星期六', '星期日'];
const scheduledTierLabels = {
  research_only: '1 档 · 仅研判推送',
  proposal_confirm: '2 档 · 推送提案待确认',
  notify_then_auto_cooldown: '3 档 · 冷静期后自动模拟',
  notify_then_auto_immediate: '4 档 · 通知后立即自动模拟',
};
const scheduledTierTone = {
  research_only: 'pill-neutral',
  proposal_confirm: 'pill-info',
  notify_then_auto_cooldown: 'pill-warning',
  notify_then_auto_immediate: 'pill-danger',
};

function formatCooldownRemaining(expiresAt, nowMs = Date.now()) {
  const target = Date.parse(expiresAt || '');
  if (!Number.isFinite(target)) return '即将执行';
  const secs = Math.max(0, Math.ceil((target - nowMs) / 1000));
  const mins = Math.floor(secs / 60);
  const rem = secs % 60;
  return mins > 0 ? `${mins} 分 ${rem} 秒` : `${rem} 秒`;
}

function renderScheduledTaskEditor(task, pending, draft) {
  const taskId = task?.task_id;
  task = { ...task, ...draft };
  const selection = task?.schedule_kind || 'trading_days';
  const tier = task?.execution_tier || 'research_only';
  const option = (value, text, selected) => `<option value="${esc(value)}"${selected ? ' selected' : ''}>${esc(text)}</option>`;
  const field = (name, label, attrs) => `<label class="field"><span>${label}</span><input class="input" name="${name}" ${attrs}></label>`;
  return `<form class="local-sandbox-form-grid" data-sandbox-scheduled-form>
    ${field('name', '任务名', `required maxlength="64" value="${esc(task?.name || '')}"`)}
    <label class="field"><span>频率</span><select class="select" name="schedule_kind">${Object.entries(scheduledFrequencies)
      .map(([key, value]) => option(key, value, key === selection)).join('')}</select></label>
    <label class="field local-sandbox-span-2"><span>执行权限档位（仅沙盒模拟，实盘保持关闭）</span><select class="select" name="execution_tier">${Object.entries(scheduledTierLabels)
      .map(([key, value]) => option(key, value, key === tier)).join('')}</select></label>
    ${field('max_amount_per_stock', '单只最大金额（元 · 2/3/4 档）', `type="number" min="100" step="100" value="${esc(task?.max_amount_per_stock ?? 10000)}"`)}
    ${field('max_position_pct', '单只持仓上限（% · 2/3/4 档）', `type="number" min="1" max="100" step="1" value="${esc(task?.max_position_pct ?? 25)}"`)}
    ${field('cooldown_seconds', '3 档冷静期（秒 · 60–300）', `type="number" min="60" max="300" step="10" value="${esc(task?.cooldown_seconds ?? 120)}"`)}
    <p class="field-hint local-sandbox-span-2">冷静期默认 2 分钟（120 秒），可设 1–5 分钟，也可随时在首页或微信对话中直接说「把冷静期改成3分钟」进行更改。</p>
    <label class="field local-sandbox-span-2"><span>研判目标</span><textarea class="input" name="goal" required maxlength="600" rows="2">${esc(task?.goal || '')}</textarea></label>
    ${field('run_time', '时间（盘中间隔以外）', `type="time" value="${esc(task?.run_time || '09:30')}"`)}
    ${field('run_date', '日期（一次性任务）', `type="date" value="${esc(task?.run_date || '')}"`)}
    <label class="field"><span>星期（每周任务）</span><select class="select" name="weekday">${scheduledWeekdays
      .map((name, i) => option(i, name, i === (task?.weekday ?? 0))).join('')}</select></label>
    ${field('interval_minutes', '间隔分钟（盘中任务）', `type="number" min="1" max="120" value="${esc(task?.interval_minutes || 30)}"`)}
    <fieldset class="local-sandbox-span-2"><legend>推送渠道</legend>
      <label><input type="checkbox" name="notify_desktop"${task?.notify_desktop !== false ? ' checked' : ''}> 桌面通知</label>
      <label><input type="checkbox" name="notify_weixin"${task?.notify_weixin ? ' checked' : ''}> 微信推送</label>
    </fieldset>
    <div class="toolbar-inline local-sandbox-span-2">
      <button type="button" class="btn btn-primary btn-sm" data-act="sandbox-scheduled-task" data-task-action="${taskId ? 'update' : 'create'}" data-task-id="${esc(taskId || '')}"${pending ? ' disabled' : ''}>保存任务</button>
      <button type="button" class="btn btn-sm" data-act="sandbox-scheduled-task-editor" data-task-action="close"${pending ? ' disabled' : ''}>取消</button>
    </div>
  </form>`;
}

function renderScheduledRunHistory(runs) {
  return runs.slice().reverse().map(run => `<article class="sandbox-v4-card">
    <strong>${esc(scheduledTaskStatusLabels[run.status] || run.status)}</strong>
    <p class="field-hint">${esc(when(run.executed_at))}${run.elapsed_ms != null ? ' · ' + esc(run.elapsed_ms) + ' ms' : ''}
      ${run.model ? ' · ' + esc(run.model) : ''}${run.error_code ? ' · ' + esc(run.error_code) : ''}</p>
    ${/^[A-F0-9]{16}$/.test(run.run_id || '') && (run.tier_outcome?.tier === 'research_only' || run.weixin_delivery_thread)
      ? `<a class="btn btn-sm" href="/history.html#sandbox-report-${run.run_id}">查看报告 #${run.run_id}</a>` : ''}
    ${sandboxPlainMarkdown(run.summary)}
    ${renderSandboxToolTrace(run.tool_trace)}
  </article>`).join('') || '<p class="field-hint">尚无运行历史。</p>';
}

export function renderScheduledTasks(sandbox) {
  const {
    scheduled_tasks: tasks = [],
    scheduled_task_runs: runs = [],
    scheduled_cooldowns: cooldowns = [],
  } = sandbox.multi_agent || {};
  const feedback = sandboxScheduledTaskAction?.accountId === sandbox.account_id ? sandboxScheduledTaskAction : null;
  const cdFeedback = sandboxCooldownAction?.accountId === sandbox.account_id ? sandboxCooldownAction : null;
  const latestRuns = new Map();
  for (const run of runs) {
    const latest = latestRuns.get(run.task_id);
    if (!latest || run.executed_at >= latest.executed_at) latestRuns.set(run.task_id, run);
  }
  const editor = sandboxScheduledTaskEditor?.accountId === sandbox.account_id ? sandboxScheduledTaskEditor : null;
  const editingTask = tasks.find(task => task.task_id === editor?.taskId);
  const history = sandboxScheduledTaskHistory?.accountId === sandbox.account_id ? sandboxScheduledTaskHistory : null;
  const missed = tasks.filter(task => task.status === 'MISSED');
  const activeCooldowns = cooldowns.filter(row => row?.status === 'PENDING');
  const button = (task, action, label) => `<button type="button" class="btn btn-sm" data-act="sandbox-scheduled-task" data-task-id="${esc(task.task_id)}" data-task-action="${action}"${feedback?.pending ? ' disabled' : ''}>${label}</button>`;
  return `<section class="sandbox-cfg-group" data-sandbox-scheduled-tasks>
    <h4>定时自动化任务</h4>
    <p class="field-hint">支持 1–4 档分级自动化（仅本地沙盒模拟，实盘关闭） · 上海时间</p>
    <button type="button" class="btn btn-sm" data-act="sandbox-scheduled-task-editor" data-task-action="new"${feedback?.pending ? ' disabled' : ''}>+ 新建定时任务</button>
    ${editor && (!editor.taskId || editingTask) ? renderScheduledTaskEditor(editingTask, feedback?.pending, editor.draft) : ''}
    ${feedback?.message ? `<p class="local-sandbox-notice" role="status">${esc(feedback.message)}</p>` : ''}
    ${cdFeedback?.message ? `<p class="local-sandbox-notice" role="status">${esc(cdFeedback.message)}</p>` : ''}
    ${activeCooldowns.length ? `<div class="sandbox-cooldown-banner" role="status" data-sandbox-active-cooldowns>
      <strong>3 档冷静期倒计时中（${activeCooldowns.length} 笔待执行模拟委托）</strong>
      ${activeCooldowns.map(cd => {
        const ord = cd.order || {};
        const sym = ord.symbol || cd.symbol || '';
        const side = (ord.side || cd.side) === 'SELL' ? '卖出' : '买入';
        const amt = ord.amount_cny ?? cd.amount_cny;
        const qty = ord.quantity ?? cd.quantity;
        return `<div class="sandbox-cooldown-row" data-cooldown-id="${esc(cd.cooldown_id)}">
        <span>${esc(sym)} · ${side}${amt ? ` ¥${money(amt)}` : qty ? ` ${num(qty)} 股` : ''}${ord.limit_price ? ` @ ¥${esc(ord.limit_price)}` : ''} · 剩余 <b>${esc(formatCooldownRemaining(cd.expires_at))}</b></span>
        <button type="button" class="btn btn-sm btn-danger" data-act="sandbox-cancel-cooldown" data-cooldown-id="${esc(cd.cooldown_id)}"${cdFeedback?.pending ? ' disabled' : ''}>立即拦截取消</button>
      </div>`;
      }).join('')}
      <p class="field-hint">在手机微信中直接回复「取消」也可立即拦截。</p>
    </div>` : ''}
    ${missed.length ? `<div class="lock-hint" role="status" data-sandbox-missed-tasks>
      <strong>${missed.length} 项定时任务漏跑</strong>${missed.map(task => `<div class="toolbar-inline">
        <span>${esc(task.name)} · ${esc(task.missed_day)} ${esc(task.missed_time)}</span>
        ${button(task, 'catch_up', '一键补跑')}${button(task, 'dismiss_missed', '忽略')}
      </div>`).join('')}</div>` : ''}
    ${tasks.length ? tasks.map(task => {
      const latest = latestRuns.get(task.task_id);
      const tier = task.execution_tier || 'research_only';
      const tierBadge = `<span class="pill sandbox-tier-pill ${scheduledTierTone[tier] || 'pill-neutral'}">${esc(scheduledTierLabels[tier] || tier)}</span>`;
      const capParts = [];
      if (tier !== 'research_only') {
        if (task.max_amount_per_stock != null) capParts.push(`单只上限 ¥${money(task.max_amount_per_stock)}`);
        if (task.max_position_pct != null) capParts.push(`持仓上限 ${esc(task.max_position_pct)}%`);
      }
      if (tier === 'notify_then_auto_cooldown') {
        capParts.push(`冷静期 ${esc(task.cooldown_seconds ?? 120)} 秒`);
      }
      return `<article class="sandbox-v4-card" data-sandbox-scheduled-task="${esc(task.task_id)}" data-execution-tier="${esc(tier)}">
        <div class="sandbox-task-head"><strong>${esc(task.name)}</strong>${tierBadge}</div>
        <p class="field-hint">${esc(task.task_id)} · ${esc(scheduledFrequencies[task.schedule_kind] || task.schedule_kind)}
          ${task.schedule_kind === 'once' ? esc(task.run_date) : ''}${task.schedule_kind === 'weekly' ? esc(scheduledWeekdays[task.weekday]) : ''}
          ${task.schedule_kind === 'intraday_interval' ? esc(task.interval_minutes) + ' 分钟' : esc(task.run_time)}
          · ${esc(scheduledTaskStatusLabels[task.status] || task.status)}
          · ${[task.notify_desktop !== false && '桌面通知', task.notify_weixin && '微信推送'].filter(Boolean).join(' / ') || '不推送'}${capParts.length ? ' · ' + capParts.join(' · ') : ''}</p>
        ${task.last_status ? `<p>上次运行 · ${esc(scheduledTaskStatusLabels[task.last_status] || task.last_status)}${task.last_summary ? ' · ' + esc(task.last_summary.slice(0, 140)) + (task.last_summary.length > 140 ? '…' : '') : ''}</p>` : '<p class="field-hint">尚未运行</p>'}
        ${renderSandboxToolTrace(latest?.tool_trace)}
        <div class="toolbar-inline">
          ${button(task, 'run_now', '立即运行')}
          ${task.status === 'PAUSED' ? button(task, 'resume', '恢复') : task.status === 'ACTIVE' ? button(task, 'pause', '暂停') : ''}
          <button type="button" class="btn btn-sm" data-act="sandbox-scheduled-task-editor" data-task-id="${esc(task.task_id)}"${feedback?.pending ? ' disabled' : ''}>编辑</button>
          ${button(task, 'delete', '删除')}
        </div>
        <details data-sandbox-task-history${history?.taskId === task.task_id ? ' open' : ''}>
          <summary data-act="sandbox-scheduled-task-history" data-task-id="${esc(task.task_id)}">运行历史</summary>
          <div data-sandbox-task-history-content>${history?.taskId === task.task_id
            ? history.error ? `<p role="status">${esc(history.error)}</p>` : renderScheduledRunHistory(history.runs) : ''}</div>
        </details>
      </article>`;
    }).join('') : '<p class="field-hint">暂无任务。可在首页或微信对话中创建 1–4 档定时任务。</p>'}
  </section>`;
}

function describeIntradayAlertCondition(alert) {
  const kind = alert?.kind || alert?.condition_kind;
  const params = alert?.params || {};
  const low = alert?.low ?? params.below;
  const high = alert?.high ?? params.above;
  const pct = alert?.pct ?? params.pct;
  const windowMin = alert?.window_minutes ?? params.window_minutes;
  if (kind === 'price_range' || kind === 'price_band') {
    const parts = [];
    if (low != null) parts.push(`跌破 ¥${low}`);
    if (high != null) parts.push(`涨破 ¥${high}`);
    return parts.join(' 或 ') || '价格区间监控';
  }
  if (kind === 'intraday_pct' || kind === 'intraday_pct_range') {
    return `日内涨跌超 ${pct ?? 3}%`;
  }
  if (kind === 'short_window_pct' || kind === 'rapid_window_move') {
    return `${windowMin ?? 5} 分钟波动超 ${pct ?? 1.5}%`;
  }
  if (kind === 'stop_take_hit') return '策略止盈 / 止损线触及';
  return kind || '盘中波动提醒';
}

export function renderIntradayAlerts(sandbox) {
  const { intraday_alerts: alerts = [], intraday_alert_events: events = [] } = sandbox.multi_agent || {};
  const feedback = sandboxIntradayAlertAction?.accountId === sandbox.account_id ? sandboxIntradayAlertAction : null;
  const scopeLabel = (alert) => alert.symbol || (alert.scope === 'watchlist' ? '全部自选股' : alert.scope === 'positions' ? '全部持仓股' : '全部自选与持仓');
  return `<section class="sandbox-cfg-group" data-sandbox-intraday-alerts>
    <h4>盘中价格与浮动范围提醒</h4>
    <p class="field-hint">可在首页或微信直接说「海特高新今天涨跌超过3%推微信」「贵州茅台跌破1400或涨破1550提醒我」「持仓股5分钟波动超1.5%提醒」。</p>
    ${feedback?.message ? `<p class="local-sandbox-notice" role="status">${esc(feedback.message)}</p>` : ''}
    ${alerts.length ? alerts.map(alert => {
      const ruleId = alert.rule_id || alert.alert_id || '';
      const cooldownMins = alert.cooldown_seconds != null ? Math.max(1, Math.round(Number(alert.cooldown_seconds) / 60)) : (alert.cooldown_minutes ?? 15);
      const lastAt = alert.last_trigger_at || (typeof alert.last_triggered_at === 'string' ? alert.last_triggered_at : '');
      return `<article class="sandbox-v4-card sandbox-alert-card" data-sandbox-intraday-alert="${esc(ruleId)}">
      <div class="sandbox-task-head">
        <strong>${esc(scopeLabel(alert))} · ${esc(describeIntradayAlertCondition(alert))}</strong>
        <span class="pill ${alert.status === 'ACTIVE' ? 'pill-positive' : 'pill-neutral'}">${alert.status === 'ACTIVE' ? '监控中' : '已暂停'}</span>
      </div>
      <p class="field-hint">${esc(ruleId)} · 冷却 ${esc(cooldownMins)} 分钟${lastAt ? ' · 最近触发 ' + esc(when(lastAt)) : ''} · ${[alert.notify_desktop !== false && '桌面', alert.notify_weixin !== false && '微信'].filter(Boolean).join(' / ')}</p>
      <div class="toolbar-inline">
        ${alert.status === 'ACTIVE'
          ? `<button type="button" class="btn btn-sm" data-act="sandbox-intraday-alert" data-alert-id="${esc(ruleId)}" data-alert-action="pause"${feedback?.pending ? ' disabled' : ''}>暂停</button>`
          : `<button type="button" class="btn btn-sm" data-act="sandbox-intraday-alert" data-alert-id="${esc(ruleId)}" data-alert-action="resume"${feedback?.pending ? ' disabled' : ''}>恢复</button>`}
        <button type="button" class="btn btn-sm" data-act="sandbox-intraday-alert" data-alert-id="${esc(ruleId)}" data-alert-action="delete"${feedback?.pending ? ' disabled' : ''}>删除</button>
      </div>
    </article>`;
    }).join('') : '<p class="field-hint">暂无盘中波动提醒规则。</p>'}
    ${events.length ? `<details class="advanced-config"><summary>最近触发记录（${events.length}）</summary><ul class="sandbox-activity-list">${events.slice(-6).reverse().map(ev => `<li><span class="sandbox-act-time">${esc(when(ev.triggered_at || ev.at))}</span><span class="sandbox-act-tag">${esc(ev.symbol || ev.rule_id || ev.alert_id)}</span><span class="sandbox-act-msg">${esc(ev.summary)}</span></li>`).join('')}</ul></details>` : ''}
  </section>`;
}

function renderAutopilotAndTeamConfigPanel(sandbox, availableModels = []) {
  const ma = sandbox?.multi_agent || {};
  const ap = ma.autopilot || {};
  const styles = Array.isArray(ma.strategy_styles) && ma.strategy_styles.length ? ma.strategy_styles : [
    { id: 'BALANCED_SWING', label: '稳健波段（默认）' },
    { id: 'TREND_MOMENTUM', label: '趋势动量' },
    { id: 'VALUE_DEFENSIVE', label: '价值防御' },
    { id: 'CUSTOM', label: '自定义风格' },
  ];
  const activities = Array.isArray(ma.activity_log) ? ma.activity_log.slice().reverse().slice(0, 8) : [];
  const seconds = patrolSeconds(ap);
  const draftScope = `sandbox-ap-${ap.enabled ? '1' : '0'}-${ap.execution_mode || 'SEMI_AUTO'}-${ma.strategy_style || 'BALANCED_SWING'}-${seconds}-${ap.trailing_stop_pct ?? ''}-${ap.trailing_activation_pct ?? 0}-${ap.exit_slippage_bps ?? 0}-${ap.max_single_order_amount || 20000}-${ap.trading_hours_only === false ? '0' : '1'}-${ap.drawdown_circuit_pct ?? 8}-${ap.direct_stop_take_exit !== false}-${ap.eod_review_enabled !== false}`;

  return `<div class="sandbox-autopilot-config" data-sandbox-autopilot-form data-draft-scope="${esc(draftScope)}">
    ${renderPriceRuleBook(ma, sandbox?.price_rule_commitments)}
    <div class="sandbox-cfg-group">
      <h4>团队研究风格</h4>
      <div class="local-sandbox-form-grid">
        <label class="field local-sandbox-span-2"><span>团队交易风格</span>
          <select id="sandbox-team-style" class="select">${styles.map((s) => `<option value="${esc(s.id)}"${s.id === (ma.strategy_style || 'BALANCED_SWING') ? ' selected' : ''}>${esc(s.label)}</option>`).join('')}</select>
        </label>
        <label class="field local-sandbox-span-2"><span>自定义策略纪律（选填，注入全部 5 个 Agent）</span>
          <textarea id="sandbox-team-guidance" class="input" rows="2" placeholder="如：优先回踩均线低吸，不追高超5%的阳线，重视低空经济/军工电子主线">${esc(ma.custom_guidance || '')}</textarea>
        </label>
      </div>
    </div>
    ${sandboxRoleDeepLink() ? '' : renderSandboxRoleSettings(ma, availableModels)}

    <div class="sandbox-cfg-group">
      <h4>盯盘与风控</h4>
      ${ap.circuit_tripped_at ? `<div class="lock-hint" data-sandbox-circuit-banner role="status">${esc(ap.circuit_reason || '已触发沙盒当日回撤熔断，自动降级为半自动确认。')}
        ${sandbox?.active ? '<button type="button" class="btn btn-sm" data-act="sandbox-stage-circuit-reset">解除熔断</button>' : ''}
      </div>` : ''}
      <div class="local-sandbox-form-grid">
        <label class="field"><span>A 股交易时段门禁</span>
          <select id="sandbox-ap-trading-hours" class="select">
            <option value="true"${ap.trading_hours_only === false ? '' : ' selected'}>仅 A 股交易时段 (09:25–15:00)</option>
            <option value="false"${ap.trading_hours_only === false ? ' selected' : ''}>全天候 24×7（含盘后测试）</option>
          </select>
        </label>
        <label class="field"><span>当日回撤熔断线（-%，0关闭）</span>
          <input id="sandbox-ap-circuit-pct" class="input" type="number" step="0.5" min="0" max="50" value="${esc(ap.drawdown_circuit_pct ?? 8)}">
        </label>
        <label class="field"><span>定时巡检间隔</span>
          <select id="sandbox-ap-interval" class="select">
            ${[...new Set([10, 30, 60, 300, 900, 1800, 3600, seconds])].sort((a, b) => a - b).map((s) => `<option value="${s}"${s === seconds ? ' selected' : ''}>每 ${patrolLabel(s)}</option>`).join('')}
          </select>
        </label>
        <label class="field"><span>异动立即唤醒阈值（±%）</span>
          <input id="sandbox-ap-alert-pct" class="input" type="number" step="0.5" min="0.5" max="15" value="${esc(ap.price_alert_pct ?? 2.0)}">
        </label>
        <label class="field"><span>硬止损／止盈直出</span>
          <input id="sandbox-ap-direct-exit" type="checkbox"${ap.direct_stop_take_exit === false ? '' : ' checked'}>
        </label>
        <label class="field"><span>盘后自动复盘</span>
          <input id="sandbox-ap-eod-review" type="checkbox"${ap.eod_review_enabled === false ? '' : ' checked'}>
        </label>
        <label class="field"><span>单笔最大金额（元）</span>
          <input id="sandbox-ap-max-order" class="input" type="number" step="1000" min="500" value="${esc(ap.max_single_order_amount ?? 20000)}">
        </label>
        <label class="field"><span>单票最大仓位（%）</span>
          <input id="sandbox-ap-max-pos" class="input" type="number" step="5" min="5" max="100" value="${esc(ap.max_position_pct ?? 25)}">
        </label>
        <label class="field"><span>自动止损线（-%）</span>
          <input id="sandbox-ap-sl" class="input" type="number" step="0.5" min="1" max="50" value="${esc(ap.stop_loss_pct ?? 5)}">
        </label>
        <label class="field"><span>自动止盈线（+%）</span>
          <input id="sandbox-ap-tp" class="input" type="number" step="1" min="1" max="200" value="${esc(ap.take_profit_pct ?? 12)}">
        </label>
        <label class="field"><span>移动止盈回撤（%，留空关闭）</span>
          <input id="sandbox-ap-trailing" class="input" type="number" min="0.01" max="100" step="0.01" value="${esc(ap.trailing_stop_pct ?? '')}">
        </label>
        <label class="field"><span>激活移动止盈的浮盈（%）</span>
          <input id="sandbox-ap-activation" class="input" type="number" min="0" max="1000" step="0.01" value="${esc(ap.trailing_activation_pct ?? 0)}">
        </label>
        <label class="field"><span>保护卖出让价（基点，100 基点 = 1%）</span>
          <input id="sandbox-ap-slippage" class="input" type="number" min="0" max="9999" step="1" value="${esc(ap.exit_slippage_bps ?? 0)}">
        </label>
        <label class="field"><span>每日最多自动成交（笔）</span>
          <input id="sandbox-ap-max-daily" class="input" type="number" step="1" min="1" max="50" value="${esc(ap.max_daily_auto_trades ?? 5)}">
        </label>
        <label class="field"><span>自动执行最低置信度</span>
          <input id="sandbox-ap-min-conf" class="input" type="number" step="0.05" min="0.1" max="0.99" value="${esc(ap.min_confidence ?? 0.65)}">
        </label>
      </div>
      <div class="toolbar-inline" style="margin-top:8px">
        <button type="button" class="btn btn-primary btn-sm" data-act="sandbox-save-team-config">保存团队与自动盯盘配置</button>
        <button type="button" class="btn btn-sm" data-act="sandbox-observe-now"${sandboxObserveRunning ? ' disabled' : ''}>${sandboxObserveRunning ? '巡检中…' : '立即巡检一轮'}</button>
        <button type="button" class="btn btn-sm" data-act="sandbox-eod-review">立即复盘</button>
      </div>
      ${sandboxConfigNotice ? `<p class="local-sandbox-notice" role="status">${esc(sandboxConfigNotice)}</p>` : ''}
    </div>

    ${renderScheduledTasks(sandbox)}
    ${renderIntradayAlerts(sandbox)}
    <div class="sandbox-cfg-group">
      <h4>模拟撮合盘口</h4>
      <div class="toolbar-inline">
        <label class="field"><span>盘口模式</span>
          <select class="select" data-sandbox-execution-quote-mode>
            <option value="PRACTICE_PUBLIC_L1"${sandbox.execution_quote_mode !== 'STRICT_AUTHORIZED_BRIDGE_ONLY' ? ' selected' : ''}>公开五档演练</option>
            <option value="STRICT_AUTHORIZED_BRIDGE_ONLY"${sandbox.execution_quote_mode === 'STRICT_AUTHORIZED_BRIDGE_ONLY' ? ' selected' : ''}>MiniQMT 授权盘口</option>
          </select>
        </label>
        <button type="button" class="btn btn-sm" data-act="sandbox-save-execution-quote-mode">保存盘口模式</button>
      </div>
    </div>
    ${activities.length ? `<div class="sandbox-cfg-group">
      <h4>最近自动观测与执行日志（今日自动成交 ${num(ap.today_auto_trades || 0)}/${num(ap.max_daily_auto_trades || 5)}）</h4>
      <ul class="sandbox-activity-list">${activities.map((ev) => `<li><span class="sandbox-act-time">${esc(when(ev.at))}</span><span class="sandbox-act-tag">${esc(ev.symbol || ev.kind)}</span><span class="sandbox-act-msg">${esc(ev.summary)}</span></li>`).join('')}</ul>
    </div>` : ''}
  </div>`;
}

export function renderLocalSandboxTradingPanel(
  state,
  { symbol = '', referencePrice = '', quoteSource = '', compact = true, availableModels = [] } = {},
) {
  const sandbox = state?.local_sandbox;
  if (sandbox?.status === 'RECOVERY_REQUIRED') return sandboxRecoveryNotice(sandbox);
  if (!sandbox?.enabled) return '';
  if (sandboxHistoryAccountId !== sandbox.account_id) {
    sandboxHistoryAccountId = sandbox.account_id || '';
    sandboxHistoryPages.orders = null;
    sandboxHistoryPages.fills = null;
  }
  const active = sandbox.active === true;
  const effectiveSymbol = symbol || sandboxLastMarketContext.symbol || sandbox.positions?.[0]?.symbol || '';
  const hasMatchingMarketContext = effectiveSymbol === sandboxLastMarketContext.symbol;
  const effectivePrice = referencePrice || (hasMatchingMarketContext ? sandboxLastMarketContext.referencePrice : '') || '';
  const effectiveSource = effectivePrice ? quoteSource || (hasMatchingMarketContext ? sandboxLastMarketContext.quoteSource : '') : '';

  const fillPage = sandboxHistoryPages.fills;
  const fillCount = fillPage ? fillPage.total_count : Array.isArray(sandbox.fills) ? sandbox.fills.length : 0;
  const orderCount = sandboxHistoryPages.orders ? sandboxHistoryPages.orders.total_count : (sandbox.orders || []).length;
  const events = Array.isArray(sandbox.events) ? sandbox.events.slice().reverse().slice(0, 12) : [];

  const ticketMarkup = `<div class="local-sandbox-ticket" data-sandbox-order-form data-draft-scope="${esc(effectiveSymbol)}" data-sandbox-market-symbol="${esc(effectiveSymbol)}" data-sandbox-ref-price="${esc(effectivePrice)}" data-sandbox-quote-source="${esc(effectiveSource)}">
    <h3>快捷模拟下单</h3>
    <p class="field-hint" data-sandbox-quote-channel>${quoteModeText(sandbox)}。最近通道：${QUOTE_CHANNEL_LABELS[sandbox.last_execution_channel] || QUOTE_CHANNEL_LABELS.NONE}。</p>
    <div class="local-sandbox-form-grid">
      <label class="field"><span>证券名称或代码</span><input id="sandbox-order-symbol" class="input" value="${esc(effectiveSymbol)}" placeholder="如 海特高新 / 002023.SZ" autocomplete="off"></label>
      <label class="field"><span>方向</span><select id="sandbox-order-side" class="select"><option value="BUY">买入 / 加仓</option><option value="SELL">卖出 / 减仓</option></select></label>
      <label class="field"><span>数量（股，1手=100股）</span><input id="sandbox-order-quantity" class="input" type="number" min="100" step="100" value="100"></label>
      <label class="field"><span>限价（元）<span data-sandbox-ticket-reference>${effectivePrice ? ` · 当前参考 ¥${esc(effectivePrice)}` : ''}</span></span><input id="sandbox-order-price" class="input" inputmode="decimal" value="${esc(effectivePrice)}" placeholder="${effectivePrice ? `默认 ¥${esc(effectivePrice)}` : '请输入价格，如 8.05'}" autocomplete="off"></label>
      <label class="field local-sandbox-span-2"><span>撮合方式</span><select id="sandbox-order-mode" class="select"><option value="IMMEDIATE_OR_PENDING">按合格盘中行情与限价撮合</option><option value="PENDING_LIMIT">仅挂限价单（等待行情触发或手动撤单）</option></select></label>
    </div>
    <div data-sandbox-ticket-resolution aria-live="polite">${renderTicketResolution()}</div>
    <div class="toolbar-inline local-sandbox-ticket-actions">
      <button type="button" class="btn btn-sm" data-act="sandbox-preview-order"${active ? '' : ' disabled'}>预览费用</button>
      <button type="button" class="btn btn-primary btn-sm" data-act="sandbox-submit-order"${active ? '' : ' disabled'}>提交模拟单</button>
    </div>
    ${renderSandboxFeedbackMarkup()}
    <p class="field-hint">A 股现金规则（佣金 0.025% 最低 ¥5 · 过户费 0.001% · 卖出印花税 0.05% · T+1），仅记入本地沙盒账本。</p>
  </div>`;

  const booksMarkup = `<div class="local-sandbox-books">
    <h3>沙盒持仓（${num(sandbox.position_count || 0)}）</h3>
    ${renderSandboxPositionsTable(sandbox, active)}
    <h3 style="margin-top:10px">最近沙盒委托（${num(orderCount)}）</h3>
    ${renderSandboxHistoryControls('orders', compact)}
    ${renderSandboxOrdersTable(sandbox, { limit: compact ? 5 : 30, useHistoryPage: !compact })}
    ${compact ? renderObservationsMiniTable(sandbox.multi_agent) : ''}
  </div>`;

  if (compact) {
    const tab = sandboxDockTab;
    return `<section class="card local-sandbox-panel local-sandbox-panel-compact" data-home-local-sandbox-panel aria-labelledby="local-sandbox-panel-title">
      <div class="sandbox-dock-topline">
        <h2 id="local-sandbox-panel-title" class="sr-only">交易管理</h2>
        <div class="sandbox-dock-tabs" role="tablist" aria-label="沙盒面板切换">
          <button type="button" class="btn btn-sm" role="tab" data-act="sandbox-dock-tab" data-tab="positions" aria-selected="${tab === 'positions'}">持仓与策略</button>
          <button type="button" class="btn btn-sm" role="tab" data-act="sandbox-dock-tab" data-tab="ticket" aria-selected="${tab === 'ticket'}">快捷下单</button>
          <button type="button" class="btn btn-sm" role="tab" data-act="sandbox-dock-tab" data-tab="autopilot" aria-selected="${tab === 'autopilot'}">盯盘与风控</button>
        </div>
        <div class="toolbar-inline">
          ${effectivePrice ? `<button type="button" class="btn btn-sm" data-act="sandbox-sync-quote" data-sandbox-symbol="${esc(effectiveSymbol)}" data-sandbox-price="${esc(effectivePrice)}" data-sandbox-source="${esc(effectiveSource)}">按 ¥${esc(effectivePrice)} 估值</button>` : ''}
          <button type="button" class="btn btn-sm" data-act="nav" data-view="ledger">完整账本 ›</button>
        </div>
      </div>
      <div class="card-b sandbox-dock-body">
        <div data-sandbox-tab-panel="positions"${tab === 'positions' ? '' : ' hidden'}>${renderSandboxPositionsPane(sandbox, booksMarkup, effectiveSymbol)}</div>
        <div data-sandbox-tab-panel="ticket"${tab === 'ticket' ? '' : ' hidden'}>${ticketMarkup}</div>
        <div data-sandbox-tab-panel="autopilot"${tab === 'autopilot' ? '' : ' hidden'}>${renderAutopilotAndTeamConfigPanel(sandbox, availableModels)}</div>
      </div>
    </section>`;
  }

  return `<section class="card local-sandbox-panel" data-home-local-sandbox-panel aria-labelledby="local-sandbox-panel-title">
    <div class="card-h">
      <div>
        <span class="eyebrow">本地沙盒模拟 · A股 T+1</span>
        <h2 id="local-sandbox-panel-title">本地沙盒模拟账本与委托</h2>
      </div>
      <div class="toolbar-inline">
        ${effectivePrice ? `<button type="button" class="btn btn-sm" data-act="sandbox-sync-quote" data-sandbox-symbol="${esc(effectiveSymbol)}" data-sandbox-price="${esc(effectivePrice)}" data-sandbox-source="${esc(effectiveSource)}">按现价 ¥${esc(effectivePrice)} 刷新估值</button>` : ''}
        <button type="button" class="btn btn-sm" data-act="nav" data-view="home">返回首页</button>
      </div>
    </div>
    <div class="card-b local-sandbox-grid">
      ${booksMarkup}
      ${ticketMarkup}
    </div>
    <div class="card-b local-sandbox-extra">
      <details class="workbench-details" open><summary>成交明细（${num(fillCount)}）</summary>
        ${renderSandboxFillsTable(sandbox, compact)}
      </details>
      <details class="workbench-details"><summary>沙盒运行日志（${num(events.length)}）</summary>
        ${events.length ? `<ul class="compact-list">${events.map((ev) => `<li><span>${esc(when(ev.at))}</span> <strong>${esc(ev.kind)}</strong> — ${esc(ev.summary)}</li>`).join('')}</ul>` : '<p class="field-hint">暂无日志。</p>'}
      </details>
    </div>
  </section>`;
}

const STRATEGY_FIELDS = [
  ['entry_low', '建仓下限', 'number'],
  ['entry_high', '建仓上限', 'number'],
  ['target_position_pct', '目标仓位（%）', 'number'],
  ['thesis', '策略依据', 'text'],
  ['entry_trigger_note', '建仓触发条件', 'text'],
  ['batch_plan', '分批计划', 'plan'],
  ['invalidation_conditions', '失效条件（每行一条）', 'multiline'],
];

function sandboxSymbolFrom(trigger) {
  return trigger?.dataset?.sandboxSymbol || '';
}

function sandboxWatchlistItem(multiAgent, symbol) {
  const items = multiAgent.watchlist_items;
  return Array.isArray(items) ? items.find((item) => item.symbol === symbol) : items?.[symbol];
}

export function renderSandboxWatchlistCapsule(symbol, { sandbox, quote = null, active = false, pending = false, removable = true, name = '', title = '' } = {}) {
  const ma = sandbox?.multi_agent || {};
  const item = sandboxWatchlistItem(ma, symbol);
  const strategy = ma.symbol_strategies?.[symbol];
  const monitoring = item?.monitor_enabled ?? (ma.autopilot?.watchlist || []).includes(symbol);
  const strategyActive = strategy?.status === 'ACTIVE';
  const observingOnly = monitoring && item?.auto_trade_enabled === false;
  const status = strategyActive ? '策略生效' : strategy?.status === 'PAUSED' ? '策略暂停' : '待建策';
  const label = item?.name || name || '';
  const observation = ma.last_observations?.[symbol];
  const position = sandbox?.positions?.find(row => row.symbol === symbol);
  const meeting = ma.recent_runs?.find(row => row.symbol === symbol && row.market_snapshot?.last_price != null);
  const price = quote?.last ?? observation?.last_price ?? position?.last_price ?? meeting?.market_snapshot?.last_price;
  const rawChange = quote?.change_pct;
  const change = rawChange == null || rawChange === '' ? NaN : Number(rawChange);
  const source = quote?.last != null ? '日线收盘' : observation?.last_price != null ? '巡检记录价' : position?.last_price != null ? '持仓标记价' : '最近联席参考价';
  return `<span class="sandbox-watch-capsule" data-selected="${active}" data-sandbox-watchlist-item="${esc(symbol)}">
    <button class="btn btn-sm" type="button" data-market-symbol="${esc(symbol)}" data-sandbox-chart-symbol aria-pressed="${active}" title="${esc(title || symbol)}">
      <span class="sandbox-strategy-dot" data-active="${strategyActive}" title="${status}"><span class="sr-only">${status}</span></span>
      <span class="desk-stock-label">${esc(label || symbol)}${label ? ` <small>${esc(symbol)}</small>` : ''}${pending ? ' …' : ''}<span class="desk-watch-quote" data-desk-watch-quote>
        ${price != null ? `<span title="${esc(source)}">${money(price)}</span>` : '<span title="暂无报价">—</span>'}
        ${Number.isFinite(change) ? `<span class="${pnlTone(change)}">${change >= 0 ? '+' : ''}${change.toFixed(2)}%</span>` : ''}</span></span>
    </button>
    <button class="btn btn-sm" type="button" data-act="sandbox-watchlist-monitor" data-sandbox-symbol="${esc(symbol)}" data-monitor-enabled="${monitoring}" aria-pressed="${monitoring}" aria-label="盯盘 ${esc(symbol)}" title="${monitoring ? '关闭' : '开启'}此股盯盘">${observingOnly ? '仅观察' : monitoring ? '盯盘中' : '盯盘'}</button>
    ${removable ? `<button class="btn btn-sm" type="button" data-chart-watchlist-remove="${esc(symbol)}" aria-label="移除自选 ${esc(symbol)}">×</button>` : ''}
  </span>`;
}

function renderStrategyLevels(strategy) {
  return `<dl class="sandbox-v4-levels">
    <div><dt>建仓区间</dt><dd>${esc(strategy.entry_low || '—')} – ${esc(strategy.entry_high || '—')}</dd></div>
    <div><dt>目标仓位</dt><dd>${strategy.target_position_pct == null ? '—' : `${esc(strategy.target_position_pct)}%`}</dd></div>
    <div><dt>止损</dt><dd>${esc(strategy.stop_loss_price || (strategy.stop_loss_pct ? `${strategy.stop_loss_pct}%` : '—'))}</dd></div>
    <div><dt>止盈</dt><dd>${esc(strategy.take_profit_price || (strategy.take_profit_pct ? `${strategy.take_profit_pct}%` : '—'))}</dd></div>
  </dl>`;
}

const batchLabels = { quantity: '股数', price: '价格', limit_price: '限价', target_position_pct: '目标仓位（%）',
  fraction: '比例', pct: '百分比', condition: '条件', trigger: '触发条件', note: '说明', action: '操作', stage: '阶段' };

function batchLine(value) {
  if (Array.isArray(value)) return value.map(batchLine).join('、');
  if (value && typeof value === 'object') {
    return Object.entries(value).map(([key, part]) => `${batchLabels[key] || key}：${batchLine(part)}`).join('，');
  }
  return String(value ?? '');
}

export function renderStrategyEditor(strategy) {
  return `<div class="local-sandbox-form-grid" data-sandbox-strategy-editor data-draft-scope="sandbox-strategy-${esc(strategy.symbol)}">
    ${[['stop_loss', '止损'], ['take_profit', '止盈']].map(([prefix, label]) => {
      const kind = strategy[prefix + '_price'] == null && strategy[prefix + '_pct'] != null ? 'pct' : 'price';
      const group = 'threshold-' + esc(strategy.symbol) + '-' + prefix;
      return `<fieldset class="sandbox-threshold" data-threshold="${prefix}"><legend>${label}</legend>
        ${[['price', '按价格', '元'], ['pct', '按百分比', '%']].map(([unit, title, suffix]) => `
          <label><input type="radio" id="${group}-${unit}" name="${group}" value="${unit}"${kind === unit ? ' checked' : ''}> ${title}</label>
          <label class="field threshold-amount" data-unit="${unit}">${label}（${suffix}）
          <input type="number" min="0" step="any" class="input" id="sandbox-strategy-${esc(strategy.symbol)}-${prefix}_${unit}" data-strategy-field="${prefix}_${unit}" value="${esc(strategy[prefix + '_' + unit] ?? '')}"></label>`).join('')}</fieldset>`;
    }).join('')}
    ${STRATEGY_FIELDS.map(([key, label, type]) => {
      const attrs = `id="sandbox-strategy-${esc(strategy.symbol)}-${key}" data-strategy-field="${key}"`;
      return `<label class="field"><span>${label}</span>
      ${type === 'multiline'
        ? `<textarea class="input" rows="2" ${attrs}>${esc((strategy[key] || []).join('\n'))}</textarea>`
        : type === 'plan'
          ? `<textarea class="input" rows="3" ${attrs} placeholder="每行一批，例如：回到支撑位时买入 100 股">${esc(Array.isArray(strategy[key]) ? strategy[key].map(batchLine).join('\n') : strategy[key] || '')}</textarea>`
          : `<input class="input" ${attrs} type="${type}" ${type === 'number' ? 'min="0" step="any"' : ''} value="${esc(strategy[key] ?? '')}">`}
    </label>`;
    }).join('')}
    <div class="toolbar-inline local-sandbox-span-2">
      <button class="btn btn-primary btn-sm" type="button" data-act="sandbox-strategy-save" data-sandbox-symbol="${esc(strategy.symbol)}">保存策略</button>
      <button class="btn btn-sm" type="button" data-act="sandbox-strategy-edit">取消</button>
    </div>
  </div>`;
}

function renderSandboxPositionsPane(sandbox, booksMarkup, chartSymbol) {
  const ma = sandbox.multi_agent || {};
  const strategies = Object.entries(ma.symbol_strategies || {}).map(([symbol, card]) => ({ ...card, symbol }));
  const holdings = sandboxPositionsTab === 'holdings';
  const canCreate = chartSymbol && !ma.symbol_strategies?.[chartSymbol];
  const newStrategy = sandboxEditingStrategy && !ma.symbol_strategies?.[sandboxEditingStrategy];
  return `<div class="toolbar-inline sandbox-v4-subtabs" role="group" aria-label="持仓与策略切换">
    <button class="btn btn-sm" type="button" data-act="sandbox-positions-tab" data-tab="holdings" aria-pressed="${holdings}">沙盒持仓</button>
    <button class="btn btn-sm" type="button" data-act="sandbox-positions-tab" data-tab="strategies" aria-pressed="${!holdings}">单票策略卡（${strategies.length}）</button>
    ${!holdings && canCreate && !newStrategy ? `<button class="btn btn-sm" type="button" data-act="sandbox-strategy-edit" data-sandbox-symbol="${esc(chartSymbol)}">为 ${esc(chartSymbol)} 新增策略</button>` : ''}
  </div>
  ${holdings ? booksMarkup : `<div class="sandbox-v4-stack">
    ${newStrategy ? `<article class="sandbox-v4-card"><strong>新增 ${esc(sandboxEditingStrategy)} 策略草稿</strong>${renderStrategyEditor({ symbol: sandboxEditingStrategy })}</article>` : ''}
    ${strategies.map((strategy) => {
    const symbol = esc(strategy.symbol);
    const active = strategy.status === 'ACTIVE';
    const autoTrade = sandboxWatchlistItem(ma, strategy.symbol)?.auto_trade_enabled;
    return `<article class="sandbox-v4-card" data-sandbox-strategy-card="${symbol}" data-chart-selected="${strategy.symbol === chartSymbol}">
      <div class="sandbox-v4-head"><strong>${esc(strategy.name || strategy.symbol)}${strategy.name ? ` · ${symbol}` : ''}</strong>
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-toggle" data-sandbox-symbol="${symbol}" data-enabled="${active}" aria-pressed="${active}">${active ? '策略生效' : strategy.status === 'DRAFT' ? '策略草稿' : '策略暂停'}</button></div>
      ${renderStrategyLevels(strategy)}
      ${strategy.thesis ? `<p>${esc(strategy.thesis)}</p>` : ''}
      ${sandboxEditingStrategy === strategy.symbol ? renderStrategyEditor(strategy) : `<div class="toolbar-inline">
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-edit" data-sandbox-symbol="${symbol}">编辑</button>
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-chat" data-sandbox-symbol="${symbol}">对话微调</button>
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-research" data-sandbox-symbol="${symbol}"${sandboxTeamRunning ? ' disabled' : ''}>重研</button>
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-delete" data-sandbox-symbol="${symbol}">删除策略</button>
        ${autoTrade == null ? '' : `<button class="btn btn-sm" type="button" data-act="sandbox-watchlist-auto-trade" data-sandbox-symbol="${symbol}" data-enabled="${autoTrade}" aria-pressed="${autoTrade}">${autoTrade ? '允许该股自动模拟' : '仅观察'}</button>`}
      </div>`}
    </article>`;
  }).join('') || (newStrategy ? '' : '<p class="field-hint">暂无单票策略，可为当前标的新增，或在对话中建策。</p>')}</div>`}
  ${sandboxConfigNotice ? `<p class="local-sandbox-notice" role="status">${esc(sandboxConfigNotice)}</p>` : ''}`;
}

// ---------------------------------------------------------------------------
// Right 58% Multi-Agent Team Mode Bar & Editorial Stream
// ---------------------------------------------------------------------------

export function renderSandboxMultiAgentModeBar(state) {
  const ma = state?.local_sandbox?.multi_agent || {};
  const pendingCount = (ma.pending_proposals || []).filter((p) => p.status === 'PENDING').length;
  return `<div class="sandbox-chat-mode-bar" data-sandbox-chat-mode-bar>
    <div class="sandbox-mode-switch" role="group" aria-label="对话模式">
      <button type="button" class="btn btn-sm" data-act="sandbox-chat-mode" data-mode="auto" aria-pressed="${sandboxChatMode === 'auto'}">智能调度</button>
      <button type="button" class="btn btn-sm" data-act="sandbox-chat-mode" data-mode="team" aria-pressed="${sandboxChatMode === 'team'}">强制五角色联席</button>
    </div>
    <div class="toolbar-inline">
      ${pendingCount > 0 ? `<span class="pill pill-warning">${pendingCount} 笔待确认提案</span>` : ''}
      ${renderSandboxStatusControl(state?.local_sandbox)}
      <a class="btn btn-sm" href="/app/?mode=paper#/sandbox-roles">角色模型</a>
      ${state?.local_sandbox?.enabled ? '<button type="button" class="btn btn-sm" data-act="sandbox-open-autopilot-tab">盯盘设置</button>' : ''}
    </div>
  </div>`;
}

function renderPendingProposalCard(prop) {
  const sideText = prop.side === 'BUY' ? '买入' : '卖出';
  const sideClass = prop.side === 'BUY' ? 'chat-sandbox-order-buy' : 'chat-sandbox-order-sell';
  const rc = prop.risk_check || {};
  const trigLabel = TRIGGER_LABELS[prop.trigger] || prop.trigger || '团队建议';
  const feedback = sandboxProposalFeedback?.proposalId === prop.proposal_id ? sandboxProposalFeedback : null;
  return `<div class="chat-sandbox-order-card ${sideClass} sandbox-proposal-card" data-chat-sandbox-order-card="${esc(prop.proposal_id)}" data-sandbox-proposal-card="${esc(prop.proposal_id)}" data-order-done="false">
    <div class="chat-sandbox-order-head">
      <div class="chat-sandbox-order-title">
        <span class="pill ${prop.side === 'BUY' ? 'pill-positive' : 'pill-warning'}">${sideText}</span>
        <strong>${esc(prop.symbol)}</strong>
        <span class="pill pill-neutral">${esc(trigLabel)}</span>
        ${prop.confidence != null ? `<span class="field-hint">置信度 ${Math.round(Number(prop.confidence) * 100)}%</span>` : ''}
      </div>
      <span class="pill ${rc.approved ? 'pill-positive' : 'pill-warning'}">${rc.approved ? '提案生成时风控通过 · 待确认' : '需核对风控提示'}</span>
    </div>
    ${prop.rationale ? `<p class="sandbox-proposal-rationale">${esc(prop.rationale)}</p>` : ''}
    <div class="chat-sandbox-order-inputs">
      <label><span>数量（股）</span><input class="input" type="number" min="1" step="1" data-prop-qty value="${esc(feedback?.quantity ?? prop.quantity)}"></label>
      <label><span>限价（元）</span><input class="input" inputmode="decimal" data-prop-price value="${esc(feedback?.limitPrice ?? prop.limit_price ?? '')}" placeholder="填写限价"></label>
    </div>
    <div class="chat-sandbox-order-fees">
      ${prop.stop_loss_price ? `止损参考 <strong>¥${esc(prop.stop_loss_price)}</strong> · ` : ''}
      ${prop.take_profit_price ? `止盈参考 <strong>¥${esc(prop.take_profit_price)}</strong> · ` : ''}
      ${(rc.notes || []).length ? esc(rc.notes.join(' ')) : '点击确认后立即写入本地沙盒账本（无实盘）'}
    </div>
    ${feedback ? `<p class="lock-hint" role="status">${esc(feedback.message)}</p>` : ''}
    <div class="toolbar-inline chat-sandbox-order-actions">
      <button type="button" class="btn btn-primary btn-sm" data-act="sandbox-proposal-approve" data-proposal-id="${esc(prop.proposal_id)}">确认沙盒${sideText}</button>
      <button type="button" class="btn btn-sm" data-act="sandbox-proposal-dismiss" data-proposal-id="${esc(prop.proposal_id)}">忽略</button>
    </div>
  </div>`;
}

function renderTeamMeetingCard(run, renderMarkdown, orders) {
  const decision = run.decision || {};
  const [actLabel, actPill] = ACTION_BADGES[decision.action] || [decision.action || '观望', 'pill-neutral'];
  const trigLabel = TRIGGER_LABELS[run.trigger] || run.trigger || '团队联席';
  const roles = Array.isArray(run.roles) ? run.roles : [];
  const analysts = roles.filter((r) => r.role_id !== 'synthesizer');
  const synth = roles.find((r) => r.role_id === 'synthesizer');
  const rc = run.risk_check || {};
  const mkt = run.market_snapshot || {};
  const news = run.news || null;
  const newsItems = Array.isArray(news?.items) ? news.items : [];
  const original = run.execution_receipt;
  const current = original?.order_id && orders?.find(order => order.order_id === original.order_id);
  const execution = current
    ? { ...current, status: current.state, fees_total: current.fees?.total }
    : original;
  const executed = execution?.status === 'FILLED';
  const automaticOrder = run.auto_executed || run.proposal_status === 'AUTO_SUBMITTED';
  const execBadge = execution?.order_id
    ? `<span class="pill ${executed ? 'pill-positive' : 'pill-warning'}">${automaticOrder ? '自动模拟 · ' : ''}${esc(orderStatusLabel(execution, execution.status))}</span>`
    : run.proposal_status === 'PENDING'
      ? '<span class="pill pill-warning">已生成一键确认单</span>'
      : rc.verdict === 'BLOCKED'
        ? '<span class="pill pill-negative">风控护栏拦截</span>'
        : '';

  const newsMarkup = newsItems.length
    ? `<details class="sandbox-news-disclosure" data-sandbox-run-news>
        <summary>公开公告与新闻依据（近 7 日 ${newsItems.length} 条 · 点击查看）</summary>
        <ul class="sandbox-news-list">${newsItems.map((it) => {
          const tag = it.kind === 'OFFICIAL_ANNOUNCEMENT' ? '公告' : '媒体';
          const safeUrl = typeof it.url === 'string' && /^https?:\/\//i.test(it.url) ? it.url : '';
          const titleNode = safeUrl
            ? `<a href="${esc(safeUrl)}" target="_blank" rel="noopener noreferrer">${esc(it.title)}</a>`
            : `<span>${esc(it.title)}</span>`;
          return `<li><span class="pill pill-neutral">${tag}</span><span class="field-hint">${esc(it.date || '日期未知')}</span>${titleNode}</li>`;
        }).join('')}</ul>
      </details>`
    : (news?.note ? `<div class="field-hint sandbox-news-note">公告/新闻：${esc(news.note)}</div>` : '');

  return `<article class="sandbox-team-run-card" data-sandbox-team-run="${esc(run.run_id)}">
    ${run.user_message && run.trigger === 'USER_CHAT' ? `<div class="home-conversation-message home-message-user"><div class="home-message-heading"><strong>你</strong></div><p>${esc(run.user_message).replaceAll('\n', '<br>')}</p></div>` : ''}
    <div class="sandbox-team-run-head">
      <div class="sandbox-team-run-title">
        <span class="sandbox-team-dot" aria-hidden="true"></span>
        <strong>五角色 A 股联席决议</strong>
        ${run.symbol ? `<span class="pill pill-neutral">${esc(run.symbol)}${mkt.last_price ? ` · ¥${esc(mkt.last_price)}` : ''}</span>` : ''}
        <span class="pill pill-neutral">${esc(trigLabel)}</span>
        ${decision.synth_failed ? '' : `<span class="pill ${actPill}">${esc(actLabel)}</span>`}
        ${!decision.synth_failed && decision.confidence != null ? `<span class="field-hint">置信度 ${Math.round(Number(decision.confidence) * 100)}%</span>` : ''}
        ${execBadge}
      </div>
      <time class="field-hint">${esc(when(run.created_at))}</time>
    </div>

    <div class="sandbox-synth-block">
      <div class="sandbox-synth-head">
        <strong>首席策略决策官 · 综合结论</strong>
        <span class="field-hint">${esc(synth?.model || '')}${synth?.reasoning_effort ? ` · 思考:${esc(synth.reasoning_effort)}` : ''}</span>
      </div>
      ${decision.synth_failed ? `<div class="lock-hint" role="status" data-sandbox-synth-failed>
        <strong>首席汇总失败</strong><p>${esc(decision.synth_error || run.synth_error || synth?.error || '首席未返回有效结论。')}</p>
        <ul>${analysts.map((role) => `<li><strong>${esc(role.label || role.role_id)}</strong> ${esc(String(role.content || role.error || '无发言').trim().slice(0, 180))}</li>`).join('')}</ul>
        ${run.symbol ? `<button type="button" class="btn btn-sm" data-act="sandbox-strategy-research" data-sandbox-symbol="${esc(run.symbol)}">重新汇总</button>` : ''}
      </div>` : `<div class="sandbox-decision-pills">
        ${decision.suggested_price ? `<span class="pill pill-neutral">建议价 ¥${esc(decision.suggested_price)}</span>` : ''}
        ${decision.suggested_quantity ? `<span class="pill pill-neutral">建议数量 ${num(decision.suggested_quantity)} 股</span>` : ''}
        ${decision.stop_loss_price ? `<span class="pill pill-warning">止损 ¥${esc(decision.stop_loss_price)}</span>` : ''}
        ${decision.take_profit_price ? `<span class="pill pill-rise">止盈 ¥${esc(decision.take_profit_price)}</span>` : ''}
      </div>
      <div class="home-chat-md">${renderMarkdown(decision.narrative || synth?.content || '')}</div>`}
      ${(rc.notes || []).length ? `<div class="sandbox-risk-verdict ${rc.approved ? 'sandbox-risk-ok' : 'sandbox-risk-warn'}"><strong>硬风控核验：</strong>${esc(rc.notes.join(' '))}</div>` : ''}
      ${newsMarkup}
      ${execution?.order_id ? `<div class="chat-sandbox-order-card chat-sandbox-order-done" data-order-done="true"><div class="chat-sandbox-order-head"><strong>本地沙盒委托 ${esc(execution.order_id)}${execution.fill_price ? ` @ ¥${esc(execution.fill_price)}` : ''}</strong><span class="pill ${executed ? 'pill-positive' : 'pill-warning'}">${esc(orderStatusLabel(execution, execution.status))}</span></div>${execution.fees_total ? `<div class="field-hint">手续费 ¥${esc(execution.fees_total)}</div>` : ''}</div>` : ''}
    </div>

    ${analysts.length ? `<div class="sandbox-role-drawer" data-sandbox-role-drawer>
      <div class="sandbox-role-drawer-label">各角色详细讨论（点击展开查看完整发言）</div>
      <div class="sandbox-role-grid">
        ${analysts.map((role) => {
          const isCounter = role.role_id === 'counter_reviewer';
          const failed = role.status === 'FAILED';
          return `<details class="sandbox-role-card${isCounter ? ' sandbox-role-counter' : ''}${failed ? ' sandbox-role-failed' : ''}" data-sandbox-role="${esc(role.role_id)}">
            <summary>
              <span class="sandbox-role-summary-row">
                <strong>${esc(role.label || role.role_id)}</strong>
                <span class="field-hint">${esc(role.model || '')}${role.latency_ms ? ` · ${(role.latency_ms / 1000).toFixed(1)}s` : ''}</span>
                <span class="sandbox-role-chevron" aria-hidden="true">${failed ? '失败' : '详情 ▾'}</span>
              </span>
            </summary>
            <div class="sandbox-role-body home-chat-md">${failed ? `<p class="lock-hint">${esc(role.error || '调用失败')}</p>` : renderMarkdown(role.content || '')}</div>
          </details>`;
        }).join('')}
      </div>
    </div>` : ''}
  </article>`;
}

function renderSingleChatTurnCard(turn, renderMarkdown) {
  return `<div class="sandbox-single-turn" data-sandbox-single-turn="${esc(turn.turn_id)}">
    <article class="home-conversation-message home-message-user">
      <div class="home-message-heading"><strong>你</strong></div>
      <p>${esc(turn.user_message).replaceAll('\n', '<br>')}</p>
    </article>
    <article class="home-conversation-message home-message-assistant">
      <div class="home-message-heading">
        <strong>${esc(turn.model || '沙盒模型')}</strong>
        ${turn.include_context ? `<span class="pill pill-neutral">已同步行情与沙盒仓位${turn.market_price ? ` · ¥${esc(turn.market_price)}` : ''}</span>` : ''}
        ${turn.reasoning_effort ? `<span class="pill pill-neutral">思考:${esc(turn.reasoning_effort)}</span>` : ''}
        <time>${esc(when(turn.created_at))}</time>
      </div>
      <div class="home-chat-md">${renderMarkdown(turn.reply || '')}</div>
      ${renderSandboxToolTrace(turn.tool_trace)}
    </article>
  </div>`;
}

function sandboxPlainMarkdown(content) {
  return `<p>${esc(content || '').replaceAll('\n', '<br>')}</p>`;
}

function renderSandboxToolTrace(trace) {
  if (!Array.isArray(trace) || !trace.length) return '';
  return `<details data-sandbox-tool-trace>
    <summary>工具调用 · ${trace.length} 步</summary>
    <ol>${trace.map(row => `<li>${esc(row.tool)} · ${row.ok ? '成功' : '失败'}${Number.isFinite(row.elapsed_ms) ? ` · ${esc(row.elapsed_ms)} 毫秒` : ''}${row.summary ? ' · ' + esc(row.summary) : ''}</li>`).join('')}</ol>
  </details>`;
}

function dispatchCardButton(action, label, card, primary = false) {
  return `<button type="button" class="btn btn-sm${primary ? ' btn-primary' : ''}" data-act="${action}" data-card-id="${esc(card.clientId || card.receipt_id || '')}"${sandboxTeamRunning ? ' disabled' : ''}>${esc(label)}</button>`;
}

function sandboxReceiptFollowup(card) {
  const followup = card.followups?.find((item) => Array.isArray(item?.symbols) && item.symbols.length);
  if (followup) return followup;
  if ((card.action_kind || card.kind) === 'WATCHLIST_ADDED' && card.symbols?.length) {
    return { symbols: card.symbols, label: `一键召集团队为这 ${card.symbols.length} 只股票制定策略` };
  }
  return null;
}

function renderSandboxResearchFollowup(card) {
  const followup = sandboxReceiptFollowup(card);
  if (!followup || card.handled || card.built) return '';
  return `<div class="toolbar-inline">${dispatchCardButton('sandbox-receipt-build', followup.label || '继续建策', card, true)}</div>`;
}

export function renderSandboxDispatchCard(card, { renderMarkdown = sandboxPlainMarkdown, orders } = {}) {
  const kind = card.kind;
  const summary = card.summary || card.message || '';
  const error = card.error ? `<p class="lock-hint" role="status">${esc(card.error)}</p>` : '';
  const states = {NOT_STARTED: '尚未提交', AWAITING_CONFIRMATION: '待确认', FILLED: '已成交',
    REJECTED: '被拒绝', RETRY_PENDING: '等待重试'};
  const batch = card.per_symbol_results?.length ? `<ul data-sandbox-batch-results>${card.per_symbol_results.map(row =>
    `<li>${esc(row.name || '')} ${esc(row.symbol)} · ${esc(row.quantity)} 股 · ${esc(states[row.status] || orderStatusLabel(row, row.status))}${row.detail ? ' · ' + esc(row.detail) : ''}</li>`).join('')}</ul>
    ${card.retry_symbols?.length ? '<p class="field-hint">处理拒单原因后，在本会话发送“重试失败项”即可。</p>' : ''}` : '';
  const canResume = card.resume && !card.resumeDone && card.handled !== '已取消'
    && !['REJECTED', 'CANCELLED', 'EXPIRED'].includes(card.receiptStatus);
  const resumeLabel = card.receiptStatus === 'PENDING' && !card.per_symbol_results?.length
    ? '核对成交并继续' : '继续剩余指令';
  const buttons = (confirm, label, extra = '') => card.handled
    ? `<p class="field-hint" role="status">${esc(card.handled)}</p>${canResume ? dispatchCardButton('sandbox-action-resume', resumeLabel, card) : ''}`
    : `<div class="toolbar-inline">${confirm ? dispatchCardButton(confirm, label, card, true) : ''}${extra}${dispatchCardButton('sandbox-dispatch-dismiss', '取消', card)}</div>`;
  if (kind === 'RULE_CONFIRM' || kind === 'RULE_SCHEDULE_CONFIRM') {
    const draft = card.confirmation;
    const scheduledResume = kind === 'RULE_SCHEDULE_CONFIRM';
    const actionLabel = scheduledResume ? '确认安排恢复' : '确认登记规则';
    return `<article class="sandbox-v4-card" data-sandbox-rule-preview${scheduledResume ? ' data-sandbox-scheduled-control' : ''}><strong>价格规则 · ${scheduledResume ? '未来恢复待确认' : card.handled ? '历史草稿' : '待确认'}</strong>
      <p>${esc(summary)}</p>${draft?.scope_token ? `<p>${esc(ruleTermsText(draft.terms))}</p>` : ''}${error}
      ${!card.handled && draft?.confirmation_text ? `<button type="button" class="btn btn-primary btn-sm" data-act="sandbox-price-rule-command" data-rule-thread="${esc(draft.session_id)}" data-rule-command="${esc(draft.confirmation_text)}"${sandboxTeamRunning ? ' disabled' : ''}>${actionLabel}</button>` : ''}</article>`;
  }
  if (kind === 'RULE_RECEIPT' || kind === 'RULE_STATUS') {
    if (kind === 'RULE_RECEIPT' && ['schedule_resume', 'cancel_scheduled_resume'].includes(card.action)) {
      const schedule = card.scheduled_control?.scheduled_control || {};
      const cancelCommand = schedule.schedule_id ? `取消未来恢复安排 ${schedule.schedule_id}` : '';
      return `<article class="sandbox-v4-card" data-sandbox-scheduled-control><strong>未来恢复安排</strong><p>${esc(summary)}</p>
        ${schedule.effective_date ? `<p>生效日期：${esc(schedule.effective_date)}</p>` : ''}
        ${schedule.schedule_id ? `<p>安排编号：${esc(schedule.schedule_id)}</p>` : ''}
        ${schedule.status === 'SCHEDULED' ? `<button type="button" class="btn btn-sm" data-act="sandbox-price-rule-command" data-rule-thread="${esc(card.thread_id || '')}" data-rule-command="${esc(cancelCommand)}"${sandboxTeamRunning ? ' disabled' : ''}>取消恢复安排</button>` : ''}</article>`;
    }
    return `<article class="sandbox-v4-card" data-sandbox-rule-result><strong>${kind === 'RULE_RECEIPT' ? '价格规则回执' : '价格规则'}</strong><p>${esc(summary)}</p></article>`;
  }
  if (kind === 'RULE_HISTORY') {
    return `<article class="sandbox-v4-card" data-sandbox-rule-history><strong>规则执行记录</strong>
      ${(card.history || []).map(row => `<details><summary>${esc(when(row.at))} · ${esc(row.symbol)} · ${esc(row.summary)}</summary>
        <p>${esc(row.rule_id)} · ${esc(ruleTermsText(row.rule_terms || {}))}</p>
        ${row.rule_terms?.origin ? `<p>原始指令 · ${esc(row.rule_terms.origin.message || '')}</p>${row.rule_terms.origin.last_correction ? `<p>最近更正 · ${esc(row.rule_terms.origin.last_correction)}</p>` : ''}` : ''}
        <p>${[row.quote_source, row.quote_as_of, row.trigger_price != null ? '行情 ¥' + row.trigger_price : '', row.order_receipt?.order_id, row.order_receipt?.fill_id].filter(Boolean).map(esc).join(' · ')}</p></details>`).join('') || `<p>${esc(summary)}</p>`}
      ${card.next_query ? `<button class="btn btn-sm" type="button" data-act="sandbox-price-rule-command" data-rule-thread="${esc(card.thread_id || '')}" data-rule-command="${esc(card.next_query)}">更早的记录</button>` : ''}</article>`;
  }
  if (kind === 'CANDIDATE_CONFIRM') {
    const candidates = card.candidates || [];
    const grouped = new Set(candidates.map((item) => item.query).filter(Boolean)).size > 1;
    const inputType = grouped || card.selection_mode === 'single' ? 'radio' : 'checkbox';
    const ambiguous = grouped || card.selection_mode === 'single';
    return `<article class="sandbox-v4-card" data-sandbox-candidate-confirm data-draft-scope="sandbox-candidate-${esc(card.clientId || '')}">
      <strong>${ambiguous ? '确认同名标的' : '确认候选标的'}</strong><p>${esc(summary)}</p>
      ${card.confirmation?.message ? `<p class="field-hint">原请求：${esc(card.confirmation.message)}</p>` : ''}
      ${card.handled ? '' : `<fieldset class="sandbox-v4-options"><legend>选择证券</legend>
        ${candidates.map((item, index) => `<label class="sandbox-v4-candidate"><input id="sandbox-candidate-${esc(card.clientId || '')}-${index}" type="${inputType}" name="${esc(`sandbox-candidate-${card.clientId || ''}-${grouped ? item.query : ''}`)}" data-sandbox-candidate value="${esc(item.symbol)}"${card.selectedSymbols?.includes(item.symbol) ? ' checked' : ''}>
          <span>${item.query && grouped ? `${esc(item.query)} · ` : ''}${esc(item.name || '')} ${esc(item.symbol)}
            <small class="field-hint">现价 ${item.last_price == null ? '暂无' : `¥${esc(item.last_price)}`}${item.reason ? ` · ${esc(item.reason)}` : ''}</small>
          </span></label>`).join('')}
      </fieldset>`}
      ${error}${buttons(candidates.length ? 'sandbox-candidate-confirm' : '', ambiguous ? '按原请求继续' : '加入所选',
        !ambiguous && candidates.length ? dispatchCardButton('sandbox-candidate-build', '加入并建策', card) : '')}
    </article>`;
  }
  if (kind === 'ACTION_CONFIRM') {
    if (card.action === 'clear_watchlist') {
      return `<article class="sandbox-v4-card" data-sandbox-action-confirm><strong>确认清空自选</strong>
        <p>${esc(summary)}</p>${error}${buttons('sandbox-action-confirm', '确认清空自选')}</article>`;
    }
    if (['adjust_cash', 'corporate_action', 'sandbox_reset', 'scheduled_task_confirm', 'cooldown_cancel'].includes(card.action)) {
      const titles = {
        adjust_cash: '确认调整模拟账户资金',
        corporate_action: '确认登记除权除息',
        sandbox_reset: '确认重置本地沙盒账本',
        scheduled_task_confirm: '确认定时自动化任务',
        cooldown_cancel: '确认拦截冷静期委托',
      };
      const labels = {
        adjust_cash: '确认调整资金',
        corporate_action: '确认登记除权除息',
        sandbox_reset: '确认重置沙盒',
        scheduled_task_confirm: '确认保存任务',
        cooldown_cancel: '立即拦截取消',
      };
      return `<article class="sandbox-v4-card" data-sandbox-action-confirm data-confirm-action="${esc(card.action)}">
        <strong>${esc(titles[card.action])}</strong>
        <p>${esc(summary)}</p>${renderSandboxToolTrace(card.tool_trace)}
        ${error}${buttons('sandbox-action-confirm', labels[card.action])}
      </article>`;
    }
    if (card.action === 'cancel_orders' || card.action === 'cancel_draft_order') {
      const draft = card.action === 'cancel_draft_order';
      return `<article class="sandbox-v4-card" data-sandbox-action-confirm data-draft-scope="sandbox-action-${esc(card.clientId || '')}">
        <strong>${draft ? '选择要取消的待确认单' : '确认撤销沙盒挂单'}</strong>
        <p>${esc(summary)}</p>
        ${card.handled ? '' : `<fieldset class="sandbox-v4-options"><legend>${draft ? '选择待确认单' : '将撤销以下挂单'}</legend>
          ${(card.orders || []).map((order) => `<label class="sandbox-v4-candidate">
            ${draft ? `<input type="radio" data-sandbox-cancel-order name="sandbox-cancel-${esc(card.clientId)}" value="${esc(order.order_id)}">` : ''}
            <span>${esc(order.symbol)} · ${order.side === 'SELL' ? '卖出' : '买入'}${order.quantity ? ` · ${esc(order.quantity)} 股` : ''}${order.limit_price ? ` · 限价 ¥${esc(order.limit_price)}` : ''} · ${esc(order.order_id)}</span></label>`).join('')}
        </fieldset>`}
        ${error}${buttons('sandbox-action-confirm', draft ? '取消所选确认单' : '确认撤单')}
      </article>`;
    }
    const order = card.order || {};
    const undoFullAuto = card.action === 'undo_full_auto';
    const fullAuto = card.action === 'full_auto' || undoFullAuto;
    const side = order.side === 'SELL' ? '卖出' : '买入';
    return `<article class="sandbox-v4-card" data-sandbox-action-confirm data-draft-scope="sandbox-action-${esc(card.clientId || '')}">
      <strong>${fullAuto ? '确认开启全自动' : '确认沙盒模拟下单'}</strong>
      <p>${esc(summary)}</p>${batch}${renderSandboxToolTrace(card.tool_trace)}
      ${fullAuto ? '<p class="field-hint">开启后，风控通过的信号可自动执行沙盒模拟委托。</p>' : `
        <p>${side} ${esc(order.symbol)}${order.reference_price ? ` · 参考价 ¥${esc(order.reference_price)}` : ''}${order.reference_price && order.quote_source ? ` · ${esc(order.quote_source)}` : ''}</p>
        ${!card.handled && !order.reference_price ? '<p class="field-hint">暂无参考行情，请填写限价。</p>' : ''}
        ${card.handled ? `<p>${order.quantity ? `${esc(order.quantity)} 股 · ` : ''}${order.limit_price ? `限价 ¥${esc(order.limit_price)}` : '未填写限价'}</p>` : `<div class="chat-sandbox-order-inputs">
          <label><span>数量（股）</span><input id="sandbox-action-${esc(card.clientId || '')}-quantity" class="input" type="number" step="1" min="1" data-dispatch-order-quantity value="${esc(order.quantity ?? '')}"></label>
          <label><span>限价（元）</span><input id="sandbox-action-${esc(card.clientId || '')}-price" class="input" inputmode="decimal" data-dispatch-order-price value="${esc(order.limit_price ?? '')}" placeholder="请输入限价"></label>
        </div>`}`}
      ${error}${buttons('sandbox-action-confirm', undoFullAuto ? '撤销并恢复全自动' : fullAuto ? '开启全自动' : `确认模拟${side}`)}
    </article>`;
  }
  if (kind === 'PORTFOLIO') {
    const run = card.run || card;
    const allocations = run.allocations || [];
    const bySymbol = new Map((run.stocks || []).map(stock => [stock.symbol, stock]));
    const ranked = (run.synth_failed ? [] : allocations).flatMap((row, index) => {
      const stock = bySymbol.get(row.symbol);
      if (!stock) return [];
      bySymbol.delete(row.symbol);
      return [{ stock, rank: row.rank ?? index + 1, allocation: row }];
    });
    const rows = ranked.concat(Array.from(bySymbol.values(), stock => ({ stock })));
    return `<article class="sandbox-v4-card" data-sandbox-portfolio data-sandbox-portfolio-run="${esc(run.run_id || '')}">
      <strong>组合联席决议</strong><div class="home-chat-md">${renderMarkdown(run.summary || summary)}</div>
      ${run.synth_failed ? `<div class="lock-hint" role="status"><p>组合汇总失败：${esc(run.synth_error || '首席未返回有效结论。')}</p>
        <button class="btn btn-sm" type="button" data-act="sandbox-strategy-research" data-research-symbols="${esc((run.stocks || []).map((item) => item.symbol).join(','))}">重新汇总</button>
      </div>` : ''}
      <div class="desk-ranking"><div class="desk-ranking-labels" aria-hidden="true"><span>排序</span><span>股票</span><span>核心观点</span><span>止盈目标</span></div>
        ${rows.map(({ stock, rank, allocation }) => `<section class="desk-rank-row">
          <div class="desk-rank-head">
            <span class="desk-rank" data-rank="${esc(rank || '')}" aria-label="${rank ? '优先级 ' + esc(rank) : '未排序'}">${esc(rank || '—')}</span>
            <strong>${esc(stock.strategy_card?.name || stock.symbol)}${stock.strategy_card?.name ? `<small>${esc(stock.symbol)}</small>` : ''}</strong>
            <span class="desk-viewpoint">${esc(stock.strategy_card?.thesis || allocation?.reason || '暂无观点')}</span>
            <span class="desk-target">${stock.strategy_card?.take_profit_pct != null ? `+${esc(stock.strategy_card.take_profit_pct)}%` : stock.strategy_card?.take_profit_price != null ? `¥${money(stock.strategy_card.take_profit_price)}` : '—'}</span>
          </div>
          ${stock.decision?.synth_failed ? renderTeamMeetingCard(stock, renderMarkdown, orders) : `<details><summary>查看研究详情</summary>${allocation?.reason ? `<p>${esc(allocation.reason)}</p>` : ''}${stock.strategy_card ? renderStrategyLevels(stock.strategy_card) : ''}${renderTeamMeetingCard(stock, renderMarkdown, orders)}</details>`}
        </section>`).join('')}</div>
      ${ranked.length ? `<div class="desk-allocation"><strong>组合建议</strong>${ranked.map(({stock, allocation}) => `<span>${esc(stock.strategy_card?.name || stock.symbol)} · 目标仓位 ${esc(allocation.target_position_pct ?? '—')}%</span>`).join('')}</div>` : ''}
      ${renderSandboxResearchFollowup(card)}
    </article>`;
  }
  if (kind === 'TEAM' || kind === 'TEAM_RUN') {
    return card.run ? renderTeamMeetingCard(card.run, renderMarkdown, orders) + renderSandboxResearchFollowup(card) : '';
  }
  if (kind === 'SINGLE' || kind === 'CHAT' || kind === 'SINGLE_CHAT') {
    return card.turn ? renderSingleChatTurnCard({ ...card.turn, tool_trace: card.tool_trace || card.turn.tool_trace }, renderMarkdown) : '';
  }
  const followup = card.built ? null : sandboxReceiptFollowup(card);
  const orderReceipt = card.action === 'order_submitted' && acceptedSandboxReceipt(card)
    ? `<p class="field-hint">${esc(orderStatusLabel(card.order, card.status))}</p>` : '';
  return `<article class="sandbox-v4-card" data-sandbox-receipt="${esc(card.receipt_id || '')}"${card.receipt_id || kind === 'ACTION_RECEIPT' ? ' data-sandbox-action-receipt' : ''}${kind === 'EOD_REVIEW' ? ' data-sandbox-eod-review' : ''}>
    <strong>${card.receipt_id ? '操作回执' : kind === 'EOD_REVIEW' ? '盘后复盘' : '沙盒调度结果'}</strong>
    <div class="home-chat-md">${kind === 'STATUS' && /\n【/.test(summary) ? sandboxPlainMarkdown(summary) : renderMarkdown(summary || card.reply || '')}</div>
    ${renderSandboxToolTrace(card.tool_trace)}
    ${orderReceipt}
    ${batch}
    ${card.handled ? `<p class="field-hint" role="status">${esc(card.handled)}</p>` : ''}
    ${error}${!card.handled && (card.undoable && card.receipt_id || followup) ? `<div class="toolbar-inline">
      ${card.undoable && card.receipt_id ? dispatchCardButton('sandbox-receipt-undo', '撤销', card) : ''}
      ${followup ? dispatchCardButton('sandbox-receipt-build', followup.label || '一键建策', card, true) : ''}
    </div>` : ''}
  </article>`;
}

function sandboxResultCards(result, message, at) {
  if (result?.sub_results?.length) return result.sub_results.flatMap((child, index) =>
    sandboxResultCards(child, index === 0 ? message : '', at));
  const cards = [];
  if (result?.action_receipt) {
    cards.push(...sandboxResultCards({ ...result.action_receipt, built: true }, message, at));
    message = '';
  }
  if (result?.kind) cards.push({
    ...result,
    userMessage: result.run?.trigger === 'USER_CHAT' || result.turn?.user_message ? '' : message,
    at,
  });
  return cards;
}

function restoredSandboxResultCards(messages, liveCards, threadId, pendingConfirmations) {
  const liveKeys = new Set(liveCards.map(card => card.requestKey).filter(Boolean));
  const receipts = new Map();
  const originKeys = new Set(messages.map(row => row.evidence?.sandbox_chat_result?.command_key).filter(Boolean));
  for (const row of messages) {
    const result = row.evidence?.sandbox_chat_result;
    const key = result?.source_card_key || result?.chat_command_key;
    if (key) receipts.set(key, row.evidence.weixin_reply || result.summary);
  }
  const users = new Map(messages.filter(row => row.sender_type === 'USER' && !row.evidence?.implicit_confirmation
    && !/^(?:\/qv\s+)?(?:确认|批准|忽略|撤单确认)\s+(?:[0-9]{4,6}|WX-[0-9A-F]{16})$/i.test(row.content.trim()))
    .map(row => [row.request_id, row.content]));
  restoredActionCards = new Map();
  const cards = messages.flatMap(row => {
    if (row.sender_type !== 'AGENT' || row.evidence?.weixin_internal === true) return [];
    const userRequest = row.request_id?.replace(/:assistant$/, '');
    const result = row.evidence?.sandbox_chat_result;
    if (originKeys.has(result?.source_card_key || result?.chat_command_key)) return [];
    const key = result?.command_key || userRequest;
    const ticket = pendingConfirmations?.find(item => (item.card_key || item.id) === key);
    if (liveKeys.has(key)) {
      const card = liveCards.find(item => item.requestKey === key && item.action === 'order');
      if (card && receipts.has(key)) card.handled = receipts.get(key);
      if (card && !card.handled && pendingConfirmations) {
        if (ticket?.status === 'draft') card.order = { ...card.order, quantity: ticket.quantity, limit_price: ticket.limit_price };
        else card.handled = ticket?.order_id ? '已提交沙盒委托 · ' + ticket.order_id : '草稿已处理或已过期。';
      }
      return [];
    }
    if (typeof row.evidence?.weixin_reply === 'string' && !(result?.action === 'order' && (ticket || receipts.has(key)))) return [{
      kind: 'WEIXIN_REPLY', at: row.created_at, userMessage: users.get(userRequest),
      summary: row.evidence.weixin_reply, tool_trace: result?.tool_trace,
    }];
    if (!result) return [];
    return sandboxResultCards(result, users.get(userRequest) || '', row.created_at || '').map(card => {
      if (!['ACTION_CONFIRM', 'CANDIDATE_CONFIRM'].includes(card.kind)) return card;
      if (card.action === 'order' && ticket?.status === 'draft' && !receipts.has(key)) {
        const restored = { ...card, order: { ...card.order, quantity: ticket.quantity, limit_price: ticket.limit_price },
          clientId: 'restored-' + key, threadId, requestKey: key, commandKey: newCommandKey() };
        restoredActionCards.set(restored.clientId, restored);
        return restored;
      }
      const receipt = receipts.get(key);
      return { ...card, handled: receipt ? (card.action === 'order' && !receipt.includes('取消待确认') ? '沙盒委托回执 · ' : '') + receipt
        : '已恢复历史确认记录。请发送新指令后确认。', resume: null, confirmation: null };
    });
  });
  for (const ticket of pendingConfirmations || []) {
    const key = ticket.card_key || ticket.id;
    if (ticket.status !== 'draft' || ticket.continuation_card || originKeys.has(key) || liveKeys.has(key)) continue;
    const { symbol, side, quantity, limit_price } = ticket;
    const card = { kind: 'ACTION_CONFIRM', action: 'order', clientId: 'restored-' + key,
      threadId, requestKey: key, commandKey: newCommandKey(), summary: '核对待确认委托',
      order: { symbol, side, quantity, limit_price } };
    restoredActionCards.set(card.clientId, card);
    cards.push(card);
  }
  return cards;
}

export function renderSandboxMultiAgentStream(state, { renderMarkdown, threadId, threadMessages, pendingConfirmations } = {}) {
  const md = typeof renderMarkdown === 'function' ? renderMarkdown : sandboxPlainMarkdown;
  const orders = state?.local_sandbox?.orders;
  const ma = state?.local_sandbox?.multi_agent || {};
  const pending = (ma.pending_proposals || []).filter((p) => p.status === 'PENDING');
  const threaded = Array.isArray(threadMessages);
  const activeCards = threaded ? (threadId ? sandboxDispatchCards.filter(card => card.threadId === threadId) : []) : sandboxDispatchCards;
  const recentRuns = threaded ? [] : ma.recent_runs || [];
  const portfolioIds = new Set(recentRuns.filter((run) => run.run_kind === 'PORTFOLIO').map((run) => run.run_id));
  const runIds = new Set(activeCards.map((card) => card.run?.run_id).filter(Boolean));
  const turnIds = new Set(activeCards.map((card) => card.turn?.turn_id).filter(Boolean));
  const knownReceipts = new Set(activeCards.filter((card) => card.kind !== 'ACTION_CONFIRM').map((card) => card.receipt_id).filter(Boolean));
  const runs = recentRuns.filter((run) => !runIds.has(run.run_id) && !portfolioIds.has(run.portfolio_run_id))
    .map((run) => ({ kind: run.run_kind === 'PORTFOLIO' ? 'result' : 'run', at: run.created_at || '', item: run.run_kind === 'PORTFOLIO' ? { kind: 'PORTFOLIO', run, userMessage: run.user_message } : run }));
  const chats = (threaded ? [] : ma.recent_single_chats || []).filter((turn) => !turnIds.has(turn.turn_id))
    .map((c) => ({ kind: 'chat', at: c.created_at || '', item: c }));
  const storedCards = (threaded ? [] : ma.action_receipts || []).filter((item) => !knownReceipts.has(item.receipt_id))
    .map((item) => ({ ...item, at: item.created_at, handled: item.undone_at ? '已撤销' : '' }));
  const reviews = (threaded ? [] : ma.eod_reviews || []).map((item) => ({ ...item, kind: 'EOD_REVIEW', at: item.created_at }));
  const undoneReceipts = new Set((ma.action_receipts || []).filter((item) => item.undone_at).map((item) => item.receipt_id));
  const localCards = activeCards.map((card) => card.kind !== 'ACTION_CONFIRM' && undoneReceipts.has(card.receipt_id)
    ? { ...card, handled: '已撤销' } : card);
  const results = [...storedCards, ...reviews, ...restoredSandboxResultCards(threadMessages || [], localCards, threadId, pendingConfirmations), ...localCards].map((item) => ({ kind: 'result', at: item.at, item }));
  const timeline = [...runs, ...chats, ...results].sort((a, b) => (Date.parse(a.at) || 0) - (Date.parse(b.at) || 0));

  const pendingMarkup = pending.length
    ? `<div class="sandbox-pending-proposals" data-sandbox-pending-proposals aria-label="沙盒账户待确认提案">${pending.map(renderPendingProposalCard).join('')}</div>`
    : '';
  const proposalReceipt = sandboxProposalFeedback?.receipt && sandboxProposalFeedback.accountId === state?.local_sandbox?.account_id
    ? `<article class="sandbox-v4-card" data-sandbox-proposal-receipt role="status">${esc(sandboxProposalFeedback.receipt)}</article>` : '';

  const feedMarkup = timeline.length
    ? timeline.map(({ kind, item }, index) => {
      if (kind === 'run') return renderTeamMeetingCard(item, md, orders);
      if (kind === 'chat') return renderSingleChatTurnCard(item, md);
      const weixin = item.kind === 'WEIXIN_REPLY';
      const message = item.userMessage ? `<article class="home-conversation-message home-message-user"><div class="home-message-heading"><strong>${weixin ? '你 · 微信' : '你'}</strong></div>${sandboxPlainMarkdown(item.userMessage)}</article>` : '';
      if (weixin) return message + `<article class="home-conversation-message home-message-assistant"><div class="home-message-heading"><strong>QuantVista · 微信</strong></div>${sandboxPlainMarkdown(item.summary)}${renderSandboxToolTrace(item.tool_trace)}</article>`;
      const historicalDraft = threaded && item.kind === 'RULE_CONFIRM' && index !== timeline.length - 1;
      return message + renderSandboxDispatchCard(historicalDraft ? { ...item, handled: true } : item, { renderMarkdown: md, orders });
    }).join('')
    : `<div class="sandbox-welcome-empty">
        <h3>输入公司名、股票代码或交易想法</h3>
        <p class="field-hint">可以管理自选、查风控、确认模拟委托或召集团队建策。</p>
      </div>`;

  const busyMarkup = sandboxTeamRunning
    ? `<div class="sandbox-team-busy" role="status" aria-live="polite">
        <strong>${threaded && sandboxErrorThreadId && sandboxErrorThreadId !== threadId ? '正在处理另一会话的沙盒请求…' : '正在处理沙盒请求…'}</strong>
      </div>`
    : '';

  const canRetryChat = Boolean(sandboxLastFailedRequest && !sandboxGrantRetry
    && (!threaded || sandboxLastFailedRequest.thread_id === threadId));
  const errMarkup = sandboxTeamError && sandboxErrorThreadId === threadId
    ? `<div class="lock-hint sandbox-retry-row" role="status"><span>${esc(sandboxTeamError)}</span>${sandboxGrantRetry
      ? `<button class="btn btn-sm" type="button" data-act="sandbox-authorize-retry">授权并重发</button><span class="field-hint">允许 ${esc(sandboxGrantRetry.model)} 读取沙盒脱敏上下文（桌面与已绑定微信共享）。</span>`
      : canRetryChat ? `<button class="btn btn-sm" type="button" data-act="sandbox-retry-last-chat">一键重试</button>` : ''}</div>`
    : '';

  return `${feedMarkup}${busyMarkup}${errMarkup}${pendingMarkup}${proposalReceipt}`;
}

export async function executeSandboxUnifiedChat({
  message = '',
  model = '',
  serviceId = '',
  reasoningEffort = null,
  reasoningEffortManual = false,
  contextTokens = null,
  threadId,
  allowRemote = false,
  connectionId = '',
  onStateChange = null,
  transport = null,
  mode = sandboxChatMode,
  symbols = [],
} = {}) {
  const typed = String(message || '').trim();
  if (!typed || sandboxTeamRunning) return null;
  const draftCancel = !threadId && cancelSandboxDraftFromChat(typed, threadId);
  if (draftCancel) {
    addSandboxDispatchResult(draftCancel, typed, { threadId });
    await refresh();
    return draftCancel;
  }
  const marketHint = sandboxLastMarketContext.symbol ? {
    symbol: sandboxLastMarketContext.symbol,
    reference_price: sandboxLastMarketContext.referencePrice,
    quote_source: sandboxLastMarketContext.quoteSource,
    as_of: sandboxLastMarketContext.asOf,
    bars: sandboxLastMarketContext.bars,
  } : null;
  return dispatchSandboxRequest({
    command_key: newCommandKey(),
    route_mode: mode,
    message: typed,
    ...(threadId ? { thread_id: threadId } : {}),
    ...(connectionId ? { connection_id: connectionId } : {}),
    ...(threadId && allowRemote && connectionId ? { allow_remote: true } : {}),
    ...(model ? { model } : {}),
    ...(serviceId ? { service_id: serviceId } : {}),
    ...(reasoningEffort ? { reasoning_effort: reasoningEffort } : {}),
    ...(reasoningEffortManual ? { reasoning_effort_manual: true } : {}),
    ...(contextTokens === null ? {} : { context_tokens: contextTokens }),
    ...(symbols.length ? { symbols } : {}),
    ...(marketHint ? { market_hint: marketHint } : {}),
  }, { onStateChange, transport });
}

function pendingSandboxDraftOrders(threadId) {
  return [
    ...sandboxDispatchCards.filter((card) => card.threadId === threadId && card.kind === 'ACTION_CONFIRM' && card.action === 'order' && card.order && !card.handled)
      .map((card) => ({ ...card.order, order_id: card.clientId })),

  ];
}

function cancelSandboxDraftOrder(id) {
  const dispatch = sandboxDispatchCards.find((card) => card.clientId === id);
  if (dispatch) {
    dispatch.handled = '已取消';
    dispatch.error = '';
    return;
  }

}

function cancelSandboxDraftFromChat(message, threadId) {
  const match = /^(?:(?:请|帮我|麻烦)[，,\s]*)*(?:取消|撤销|撤回)(?:刚才|刚刚|上一笔|上个|这笔|那笔)?的?\s*(?:(CN\.(?:SH|SZ|BJ)\.\d{6}|\d{6}(?:\.(?:SH|SZ|BJ))?)\s*的?\s*)?(待确认(?:的)?|未提交(?:的)?)?\s*(买入|卖出|买|卖)?(?:单|订单|委托|确认单)[。！!\s]*$/i.exec(message);
  if (!match) return null;
  const [, symbolText, draftOnly, sideText] = match;
  const symbol = symbolText ? normalizeClientSymbol(symbolText) : '';
  const side = sideText ? (sideText.startsWith('卖') ? 'SELL' : 'BUY') : '';
  const orders = pendingSandboxDraftOrders(threadId).filter((order) =>
    (!symbol || order.symbol === symbol) && (!side || order.side === side));
  if (orders.length === 1) {
    cancelSandboxDraftOrder(orders[0].order_id);
    return { kind: 'STATUS', summary: `已取消 ${orders[0].symbol} 的待确认单。` };
  }
  if (orders.length > 1) {
    return { kind: 'ACTION_CONFIRM', action: 'cancel_draft_order', orders, summary: '有多张符合条件的待确认单，请选择一张。' };
  }
  return draftOnly ? { kind: 'STATUS', summary: '当前没有符合条件的待确认单。' } : null;
}

function addSandboxDispatchResult(result, message = '', { threadId, requestKey, modelRequest = {} } = {}) {
  if (threadId && Array.isArray(result?.pending_confirmations)) {
    for (const card of sandboxDispatchCards) {
      if (card.threadId !== threadId || card.action !== 'order' || card.handled) continue;
      const draft = result.pending_confirmations.find(row => row.id === card.requestKey || row.card_key === card.requestKey);
      if (!draft) {
        card.handled = '已取消';
        card.resume = null;
      } else if (draft.status === 'draft') {
        card.order = { ...card.order, quantity: draft.quantity, limit_price: draft.limit_price ?? card.order.limit_price };
      }
    }
  }
  const cards = sandboxResultCards(result, message, new Date().toISOString());
  if (!cards.length) return;
  sandboxDispatchCards = [...sandboxDispatchCards, ...cards.map(card => ({
    ...card,
    threadId,
    requestKey,
    modelRequest,
    clientId: String(++sandboxDispatchSeq),
    ...(card.kind === 'ACTION_CONFIRM' ? { commandKey: newCommandKey() } : {}),
  }))].slice(-100);
}

function sandboxThreadFollowup(card) {
  if (!card.threadId) return {};
  return { ...card.modelRequest, thread_id: card.threadId, command_key: newCommandKey() };
}

async function dispatchSandboxRequest(payload, { onStateChange, sourceCard, successLabel = '已确认', transport } = {}) {
  if (sandboxTeamRunning) return null;
  sandboxTeamRunning = true;
  sandboxTeamError = '';
  sandboxErrorThreadId = payload.thread_id;
  sandboxGrantRetry = null;
  if (!sourceCard) sandboxLastFailedRequest = null;
  if (sourceCard) sourceCard.error = '';
  try {
    onStateChange?.();
    const originSymbol = sandboxLastMarketContext.symbol;
    const result = await (transport || dispatchSandboxChat)(payload);
    if (result === null) return null;
    // A terminal error belongs to this transport call, not to a response card.
    // Only successful cards may assert a conversation or command identity.
    if (result && (Object.hasOwn(result, 'error_code') || (!result.kind && Object.hasOwn(result, 'error')))) {
      const rawCode = result.error_code ?? result.code ?? result.error;
      const code = typeof rawCode === 'string' && /^[A-Z][A-Z0-9_]{2,95}$/.test(rawCode)
        ? rawCode : 'SANDBOX_CHAT_STREAM_FAILED';
      throw Object.assign(new Error(code), { code, sandboxTerminal: true });
    }
    if (payload.thread_id && (result?.thread_id !== payload.thread_id || result.command_key !== payload.command_key)) {
      throw new Error('SANDBOX_THREAD_RESPONSE_INVALID');
    }
    if (!sourceCard && result?.detail === 'SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED') {
      const model = result.authorization_model || payload;
      if (model.model && model.connection_id && model.service_id) {
        sandboxGrantRetry = { ...model, request: payload };
      }
      sandboxTeamError = sandboxErrorMessage({ code: result.detail });
    }
    syncSandboxDisplayPreferences(result, originSymbol);
    const modelRequest = Object.fromEntries(['service_id', 'model', 'reasoning_effort', 'reasoning_effort_manual',
      'context_tokens', 'allow_remote', 'connection_id'].filter(key => key in payload).map(key => [key, payload[key]]));
    if (!payload.implicit_confirmation) addSandboxDispatchResult(result, sourceCard ? '' : payload.message, {
      threadId: payload.thread_id, requestKey: payload.command_key, modelRequest,
    });
    if (sourceCard) {
      if (result?.kind === 'ERROR') {
        sourceCard.error = result.summary || result.message || '确认失败。';
      } else {
        sourceCard.handled = payload.implicit_confirmation ? (result.summary || successLabel) : successLabel;
      }
    }
    return result;
  } catch (error) {
    const label = sandboxErrorMessage(error);
    const code = error?.body?.error_code || (error?.sandboxTerminal ? error.code : null);
    const message = code && label !== code && /^[A-Z][A-Z0-9_]{2,95}$/.test(code)
      ? `${label}（${code}）` : label;
    if (sourceCard) sourceCard.error = message;
    else {
      sandboxTeamError = message;
      if ((error.code || error.body?.error) === 'SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED' && payload.model && payload.connection_id && payload.service_id) {
        const { model, connection_id, service_id } = payload;
        sandboxGrantRetry = { model, connection_id, service_id, request: payload };
      } else if (payload?.message) {
        sandboxLastFailedRequest = { ...payload };
      }
    }
    return null;
  } finally {
    sandboxTeamRunning = false;
    await refresh({ afterMutation: true });
  }
}

export function renderLocalSandboxResearchAddon(state) {
  const sandbox = state?.local_sandbox;
  if (!sandbox?.enabled) return '';
  const last = sandbox.last_research;
  return `<div class="local-sandbox-research-addon" data-sandbox-research-addon>
    <div class="toolbar-inline">
      <button type="button" class="btn btn-sm" data-act="sandbox-research"${sandboxResearchRunning ? ' disabled' : ''}>${sandboxResearchRunning ? '正在生成沙盒研究…' : '沙盒快速研究（支持已保存的云端/本机模型）'}</button>
      <span class="field-hint">跳过严格时钟限制，基于当前标的与沙盒持仓生成研究备忘（仅供参考 · 无自动下单权限）。</span>
    </div>
    ${sandboxResearchError ? `<p class="lock-hint" role="status">${esc(sandboxResearchError)}</p>` : ''}
    ${last && typeof last.content === 'string' ? `<div class="home-readonly-research-result" data-sandbox-research-result>
      <div class="home-readonly-research-result-head">
        <span class="pill pill-positive">本地沙盒研究已完成</span>
        <strong>${esc(last.symbol || '沙盒组合')}</strong>
        <span class="field-hint">模型：${esc(last.model || '—')}（${last.remote ? '云端' : '本机'}）· ${esc(when(last.generated_at))}</span>
      </div>
      <div class="home-readonly-clock-badge" role="note">本地沙盒研究 · 仅供参考 · 无自动下单权限</div>
      <div class="home-readonly-research-answer">${esc(last.content).replace(/\n/g, '<br>')}</div>
    </div>` : ''}
  </div>`;
}

function orderTicketForm(root, trigger) {
  return trigger?.closest?.('[data-sandbox-order-form]')
    || root?.querySelector?.('[data-sandbox-order-form]')
    || globalThis.document?.querySelector?.('[data-sandbox-order-form]');
}

function renderTicketResolution() {
  if (!sandboxTicketResolution) return '';
  return '<p class="field-hint">' + esc(sandboxTicketResolution.message) + '</p>'
    + (sandboxTicketResolution.candidates || []).map(({ symbol, name }) =>
      '<button type="button" class="btn btn-sm" data-act="sandbox-ticket-select-symbol" data-sandbox-symbol="' + esc(symbol)
      + '">' + esc(name || symbol) + ' ' + esc(symbol) + '</button>').join('');
}

function setTicketResolution(form, resolution) {
  sandboxTicketResolution = resolution;
  const region = form.querySelector('[data-sandbox-ticket-resolution]');
  if (region) region.innerHTML = renderTicketResolution();
}

function clearTicketQuote(form, { clearPrice = false } = {}) {
  const price = form.querySelector('#sandbox-order-price');
  const oldPrice = form.dataset.sandboxRefPrice || '';
  if (price && (clearPrice || price.value.trim() === oldPrice)) price.value = '';
  if (price) price.placeholder = '请输入价格，如 8.05';
  form.dataset.sandboxRefPrice = '';
  form.dataset.sandboxQuoteSource = '';
  const reference = form.querySelector('[data-sandbox-ticket-reference]');
  if (reference) reference.textContent = '';
}

globalThis.document?.addEventListener?.('input', (event) => {
  if (event.target?.id !== 'sandbox-order-symbol') return;
  const form = event.target.closest('[data-sandbox-order-form]');
  if (!form) return;
  if (normalizeClientSymbol(event.target.value) !== form.dataset.sandboxMarketSymbol) {
    clearTicketQuote(form, { clearPrice: true });
  }
  sandboxTicketRequests.delete(form);
  sandboxPreview = null;
  sandboxFeedback = null;
  setTicketResolution(form, null);
  repaintSandboxFeedback(form.parentElement);
});

async function readOrderFormValues(root, trigger) {
  const form = orderTicketForm(root, trigger);
  const input = form?.querySelector('#sandbox-order-symbol');
  if (!input || sandboxTicketRequests.has(form)) return null;
  const query = input.value.trim();
  if (!query) {
    setTicketResolution(form, { message: '请输入证券名称或代码。' });
    return null;
  }

  const marketSymbol = form.dataset.sandboxMarketSymbol;
  let symbol = marketSymbol && normalizeClientSymbol(query) === marketSymbol ? marketSymbol : '';
  if (!symbol && sandboxTicketResolution?.query === query && sandboxTicketResolution.match) {
    symbol = sandboxTicketResolution.match.symbol;
  }
  if (!symbol) {
    if (sandboxTicketResolution?.query === query && sandboxTicketResolution.candidates?.length) return null;
    clearTicketQuote(form);
    const request = {};
    sandboxTicketRequests.set(form, request);
    setTicketResolution(form, { query, message: '正在识别证券…' });
    try {
      const result = await resolveSandboxSymbol({ query });
      if (sandboxTicketRequests.get(form) !== request || input.value.trim() !== query || form.isConnected === false) return null;
      if (result?.status === 'AMBIGUOUS') {
        setTicketResolution(form, { query, message: '找到多个匹配，请先选择证券。', candidates: result.candidates });
        return null;
      }
      if (result?.status !== 'RESOLVED' || !result.match?.symbol) {
        setTicketResolution(form, { query, message: '未识别该证券，请核对名称或输入完整代码。' });
        return null;
      }
      symbol = result.match.symbol;
      setTicketResolution(form, { query, match: result.match, message: '已识别 ' + (result.match.name || symbol) + ' ' + symbol + '。' });
    } catch (error) {
      if (sandboxTicketRequests.get(form) === request && input.value.trim() === query) {
        setTicketResolution(form, { query, message: sandboxErrorMessage(error) });
      }
      return null;
    } finally {
      if (sandboxTicketRequests.get(form) === request) sandboxTicketRequests.delete(form);
    }
  }

  if (symbol !== marketSymbol && form.dataset.sandboxRefPrice) clearTicketQuote(form);
  const side = (form.querySelector('#sandbox-order-side')?.value || 'BUY').trim().toUpperCase();
  const quantity = Number(form.querySelector('#sandbox-order-quantity')?.value || '');
  const price = (form.querySelector('#sandbox-order-price')?.value || '').trim();
  const mode = form.querySelector('#sandbox-order-mode');
  const sameMarketSymbol = symbol === marketSymbol;
  const referencePrice = sameMarketSymbol ? form.dataset.sandboxRefPrice?.trim() || '' : '';
  const quoteSource = referencePrice ? form.dataset.sandboxQuoteSource?.trim() || '' : '';
  if (!price && !referencePrice) {
    if (mode) mode.value = 'PENDING_LIMIT';
    setTicketResolution(form, { ...sandboxTicketResolution, query, message: '当前标的没有匹配的参考价，请填写限价后提交挂单。' });
    return null;
  }
  if (!referencePrice && mode?.value !== 'PENDING_LIMIT') {
    if (mode) mode.value = 'PENDING_LIMIT';
    setTicketResolution(form, { ...sandboxTicketResolution, query, message: '当前标的没有匹配的参考价，已切换为仅挂限价单。请重新预览或提交。' });
    return null;
  }
  return {
    symbol,
    side,
    quantity,
    ...(price ? { limit_price: price } : {}),
    ...(referencePrice ? { reference_price: referencePrice } : {}),
    ...(quoteSource ? { quote_source: quoteSource } : {}),
    execution_mode: referencePrice ? mode?.value || 'IMMEDIATE_OR_PENDING' : 'PENDING_LIMIT',
  };
}

function readAutopilotFormValues(root) {
  const form = root?.querySelector?.('[data-sandbox-autopilot-form]')
    || globalThis.document?.querySelector?.('[data-sandbox-autopilot-form]');
  if (!form) return null;
  return {
    strategy_style: form.querySelector('#sandbox-team-style')?.value || 'BALANCED_SWING',
    custom_guidance: form.querySelector('#sandbox-team-guidance')?.value || '',
    autopilot: {
      trading_hours_only: form.querySelector('#sandbox-ap-trading-hours')?.value !== 'false',
      drawdown_circuit_pct: Number(form.querySelector('#sandbox-ap-circuit-pct')?.value ?? 8),
      poll_interval_seconds: Number(form.querySelector('#sandbox-ap-interval')?.value || 900),
      trailing_stop_pct: form.querySelector('#sandbox-ap-trailing')?.value || null,
      trailing_activation_pct: form.querySelector('#sandbox-ap-activation')?.value || '0',
      exit_slippage_bps: Number(form.querySelector('#sandbox-ap-slippage')?.value || 0),
      price_alert_pct: Number(form.querySelector('#sandbox-ap-alert-pct')?.value || 2.0),
      direct_stop_take_exit: form.querySelector('#sandbox-ap-direct-exit')?.checked === true,
      eod_review_enabled: form.querySelector('#sandbox-ap-eod-review')?.checked === true,
      max_single_order_amount: Number(form.querySelector('#sandbox-ap-max-order')?.value || 20000),
      max_position_pct: Number(form.querySelector('#sandbox-ap-max-pos')?.value || 25),
      stop_loss_pct: Number(form.querySelector('#sandbox-ap-sl')?.value || 5),
      take_profit_pct: Number(form.querySelector('#sandbox-ap-tp')?.value || 12),
      max_daily_auto_trades: Number(form.querySelector('#sandbox-ap-max-daily')?.value || 5),
      min_confidence: Number(form.querySelector('#sandbox-ap-min-conf')?.value || 0.65),
    },
  };
}

function repaintSandboxFeedback(root) {
  const scope = root || globalThis.document;
  const host = scope?.querySelector?.('[data-sandbox-order-form]');
  if (!host) return;
  for (const node of host.querySelectorAll('[data-sandbox-preview], [data-sandbox-feedback]')) {
    node.remove();
  }
  const actions = host.querySelector('.local-sandbox-ticket-actions');
  if (actions) actions.insertAdjacentHTML('afterend', renderSandboxFeedbackMarkup());
}

export function resetLocalSandboxUiState() {
  sandboxFeedback = null;
  sandboxScheduledTaskAction = null;
  sandboxScheduledTaskEditor = null;
  sandboxScheduledTaskHistory = null;
  sandboxPreview = null;
  sandboxCashRequest = null;
  sandboxCashReceipt = null;
  sandboxTicketResolution = null;
  sandboxResearchRunning = false;
  sandboxResearchError = '';
  restoredActionCards.clear();
  sandboxDockTab = 'positions';
  sandboxChatMode = 'auto';
  sandboxPositionsTab = 'holdings';
  sandboxEditingStrategy = '';
  sandboxDispatchCards = [];
  sandboxIncludeContext = true;
  sandboxTeamRunning = false;
  sandboxTeamError = '';
  sandboxGrantRetry = null;
  sandboxLastFailedRequest = null;
  sandboxCooldownAction = null;
  sandboxIntradayAlertAction = null;
  sandboxProposalFeedback = null;
  sandboxObserveRunning = false;
  sandboxConfigNotice = '';
}

function normalizeClientSymbol(raw) {
  const s = String(raw || '').trim().toUpperCase();
  const mFull = /^(\d{6})\.(SH|SZ|BJ)$/.exec(s);
  if (mFull) return `${mFull[1]}.${mFull[2]}`;
  const mCn = /^CN\.(SH|SZ|BJ)\.(\d{6})$/.exec(s);
  if (mCn) return `${mCn[2]}.${mCn[1]}`;
  const mBare = /^(\d{6})$/.exec(s);
  if (mBare) {
    const code = mBare[1];
    if (/^(60|68|90)/.test(code)) return `${code}.SH`;
    if (/^(00|30|20)/.test(code)) return `${code}.SZ`;
    if (/^(43|83|87|88|92)/.test(code)) return `${code}.BJ`;
  }
  return '';
}

export function parseSandboxChatOrderIntent(text, { defaultSymbol = '', defaultPrice = '' } = {}) {
  const raw = String(text || '').trim();
  if (!raw) return null;
  const sideMatch = /(买入|买进|加仓|建仓|买|卖出|卖掉|减仓|清仓|卖)/.exec(raw);
  if (!sideMatch) return null;
  const sideWord = sideMatch[1];
  const side = /^(买入|买进|加仓|建仓|买)$/.test(sideWord) ? 'BUY' : 'SELL';
  const symMatch = /(?:CN\.(?:SH|SZ|BJ)\.\d{6}|\d{6}\.(?:SH|SZ|BJ)|(?<!\d)\d{6}(?!\d))/i.exec(raw);
  const symbol = normalizeClientSymbol(symMatch ? symMatch[0] : defaultSymbol);
  if (!symbol) return null;
  const qtyMatch = /(\d{1,7})\s*(股|手)/.exec(raw);
  if (!qtyMatch && sideWord !== '清仓') return null;
  const quantity = qtyMatch
    ? (qtyMatch[2] === '手' ? Number(qtyMatch[1]) * 100 : Number(qtyMatch[1]))
    : 0;
  if (qtyMatch && (!Number.isSafeInteger(quantity) || quantity <= 0)) return null;
  const priceMatch = /(?:限价|价格|价位|按|@)\s*¥?\s*(\d+(?:\.\d{1,4})?)|(\d+(?:\.\d{1,4})?)\s*元/.exec(raw);
  const explicitPrice = priceMatch ? (priceMatch[1] || priceMatch[2] || '') : '';
  const limitPrice = explicitPrice || (symbol === defaultSymbol ? String(defaultPrice || '').trim() : '');
  return {
    side,
    symbol,
    quantity,
    closeAll: sideWord === '清仓' && !qtyMatch,
    limitPrice,
    explicitPrice: Boolean(explicitPrice),
  };
}

function getSandboxDispatchCard(trigger) {
  const id = trigger?.dataset?.cardId;
  const local = sandboxDispatchCards.find((card) => (card.clientId || card.receipt_id) === id);
  if (local || !id) return local;
  if (restoredActionCards.has(id)) {
    const card = restoredActionCards.get(id);
    sandboxDispatchCards.push(card);
    return card;
  }
  const stored = getState()?.local_sandbox?.multi_agent?.action_receipts?.find((card) => card.receipt_id === id);
  if (!stored) return null;
  const card = { ...stored, at: stored.created_at };
  sandboxDispatchCards.push(card);
  return card;
}

async function applySandboxV4Action(action, { card, onSuccess } = {}) {
  if (sandboxTeamRunning) return null;
  sandboxTeamRunning = true;
  sandboxConfigNotice = '';
  sandboxTeamError = '';
  if (card) card.error = '';
  try {
    const result = await action();
    syncSandboxDisplayPreferences(result);
    onSuccess?.(result);
    return result;
  } catch (error) {
    if (card) card.error = sandboxErrorMessage(error);
    else sandboxConfigNotice = sandboxErrorMessage(error);
    return null;
  } finally {
    sandboxTeamRunning = false;
    await refresh({ afterMutation: true });
  }
}

function notifySandboxInteractionIdle(root) {
  if (typeof Event === 'function') root?.dispatchEvent?.(new Event('aqn-interaction-idle', { bubbles: true }));
}

function setSandboxWatchlistFlag(trigger, key, enabled) {
  const symbol = sandboxSymbolFrom(trigger);
  if (!symbol) return null;
  return applySandboxV4Action(() => updateSandboxWatchlist({ action: 'toggle', symbols: [symbol], [key]: enabled }), {
    onSuccess: addSandboxDispatchResult,
  });
}

async function confirmSandboxCandidates(root, trigger, buildStrategy = false) {
  const card = getSandboxDispatchCard(trigger);
  const host = trigger?.closest?.('[data-sandbox-candidate-confirm]');
  if (!card?.confirmation || card.handled || !host || sandboxTeamRunning) return null;
  const chosen = [...host.querySelectorAll('[data-sandbox-candidate]:checked')];
  card.selectedSymbols = [...new Set(chosen.map((input) => input.value))];
  const groups = new Set((card.candidates || []).map((item) => item.query).filter(Boolean));
  notifySandboxInteractionIdle(root);
  if (!chosen.length || (groups.size > 1 && chosen.length !== groups.size)) {
    card.error = groups.size > 1 ? '请为每个简称选择一只股票。' : '请至少选择一只股票。';
    await refresh();
    return null;
  }
  return dispatchSandboxRequest({
    ...card.confirmation,
    ...sandboxThreadFollowup(card),
    ...(buildStrategy ? { build_strategy: true } : {}),
    selected_symbols: card.selectedSymbols,
  }, { sourceCard: card });
}

async function continueSandboxAction(card) {
  if (!card?.handled || !card.resume || card.resumeDone || sandboxTeamRunning
      || ['REJECTED', 'CANCELLED', 'EXPIRED'].includes(card.receiptStatus)) return null;
  if (card.receiptStatus === 'PENDING' && !card.per_symbol_results?.length) {
    const current = getState()?.local_sandbox?.orders?.find(order => order.order_id === card.receiptOrderId);
    if (current && current.state !== 'FILLED') {
      card.handled = `${orderStatusLabel(current)} · ${card.receiptOrderId}`;
      card.receiptStatus = current.state;
      card.error = current.state === 'PENDING' ? '等待本笔委托全部成交后继续。' : '原委托已结束，剩余指令未提交。';
      await refresh();
      return null;
    }
  }
  const result = await dispatchSandboxRequest({ ...card.resume, ...sandboxThreadFollowup(card) });
  if (result && result.kind !== 'STATUS') {
    card.resumeDone = true;
    await refresh();
  } else if (result?.kind === 'STATUS') {
    card.error = result.summary;
    await refresh();
  }
  return result;
}

async function applySandboxConfirmedAction(card, action, onSuccess) {
  const result = await applySandboxV4Action(action, { card, onSuccess });
  if (card.resume && (result?.status === 'FILLED' || (result?.status === 'PENDING' && card.per_symbol_results?.length))) {
    await continueSandboxAction(card);
  }
  return result;
}

async function loadSandboxHistoryPage(trigger, { applyFilters = false } = {}) {
  const controls = trigger?.closest?.('[data-sandbox-history-controls]');
  const kind = controls?.dataset?.kind;
  if (!controls || !['orders', 'fills'].includes(kind)) return null;
  const direction = trigger.dataset.direction || (applyFilters ? 'latest' : 'older');
  const current = sandboxHistoryPages[kind];
  const filters = applyFilters || direction === 'latest'
    ? {
      symbol: controls.querySelector('[data-sandbox-history-symbol]')?.value?.trim() || undefined,
      side: controls.querySelector('[data-sandbox-history-side]')?.value || undefined,
    }
    : current?.filters || {};
  const cursor = direction === 'older' ? current?.older_cursor
    : direction === 'newer' ? current?.newer_cursor : undefined;
  if ((direction === 'older' || direction === 'newer') && !cursor) return null;
  const nextIndex = direction === 'older' ? (current?.page_index || 1) + 1
    : direction === 'newer' ? Math.max(1, (current?.page_index || 1) - 1) : 1;
  trigger.disabled = true;
  try {
    const page = await queryLocalSandboxHistory({
      kind, limit: 30, cursor, ...filters,
    });
    sandboxHistoryPages[kind] = { ...page, page_index: nextIndex };
    sandboxFeedback = null;
    await refresh();
    return page;
  } catch (error) {
    sandboxFeedback = { kind: 'error', text: sandboxErrorMessage(error) };
    await refresh();
    return null;
  } finally {
    trigger.disabled = false;
  }
}

export const localSandboxActions = {
  'sandbox-scheduled-task-editor': async (_root, trigger) => {
    const sandbox = getState()?.local_sandbox;
    if (!sandbox?.account_id || sandboxScheduledTaskAction?.pending) return;
    sandboxScheduledTaskEditor = trigger.dataset.taskAction === 'close' ? null :
      { accountId: sandbox.account_id, taskId: trigger.dataset.taskId };
    await refresh();
  },
  'sandbox-scheduled-task-history': async (_root, trigger) => {
    const sandbox = getState()?.local_sandbox;
    const taskId = trigger?.dataset?.taskId;
    const drawer = trigger?.closest?.('[data-sandbox-task-history]');
    if (!sandbox?.account_id || !taskId || !drawer) return;
    if (drawer.open) {
      drawer.open = false;
      sandboxScheduledTaskHistory = null;
      return;
    }
    drawer.open = true;
    const content = drawer.querySelector('[data-sandbox-task-history-content]');
    if (!content) return;
    content.textContent = '正在读取运行历史…';
    const history = sandboxScheduledTaskHistory = { accountId: sandbox.account_id, taskId, runs: [] };
    try {
      const result = await get('/api/local-sandbox/scheduled-tasks/runs?' + new URLSearchParams({ task_id: taskId }));
      if (!Array.isArray(result?.runs) || result.runs.some(run => run.task_id !== taskId)) {
        throw new Error('SANDBOX_SCHEDULED_TASKS_UNCONFIRMED');
      }
      history.runs = result.runs;
      if (sandboxScheduledTaskHistory === history) content.innerHTML = renderScheduledRunHistory(history.runs);
    } catch (error) {
      history.error = sandboxErrorMessage(error);
      if (sandboxScheduledTaskHistory === history) content.textContent = history.error;
    }
  },
  'sandbox-save-execution-quote-mode': async (_root, trigger) => {
    const mode = trigger?.closest?.('.sandbox-cfg-group')?.querySelector('[data-sandbox-execution-quote-mode]')?.value;
    if (!['PRACTICE_PUBLIC_L1', 'STRICT_AUTHORIZED_BRIDGE_ONLY'].includes(mode)) return null;
    trigger.disabled = true;
    try {
      return await mutate(() => saveLocalSandboxTeamConfig({ execution_quote_mode: mode }), '保存盘口模式');
    } finally {
      trigger.disabled = false;
    }
  },
  'sandbox-scheduled-task': async (_root, trigger) => {
    const sandbox = getState()?.local_sandbox;
    const { taskId, taskAction: action } = trigger?.dataset || {};
    const task = sandbox?.multi_agent?.scheduled_tasks?.find(row => row.task_id === taskId);
    const labels = { pause: '已暂停任务', resume: '已恢复任务', delete: '已删除任务', run_now: '试跑已返回',
      create: '已新建任务', update: '任务已更新', catch_up: '补跑已返回', dismiss_missed: '已忽略漏跑' };
    if (!sandbox || (!task && action !== 'create') || !Object.hasOwn(labels, action)
        || (sandboxScheduledTaskAction?.pending && sandboxScheduledTaskAction.accountId === sandbox.account_id)) return null;
    if (action === 'delete' && !globalThis.window?.confirm?.(`删除定时任务「${task.name}」？`)) return null;
    const payload = { action, ...(taskId ? { task_id: taskId } : {}) };
    if (action === 'create' || action === 'update') {
      const form = trigger.closest('[data-sandbox-scheduled-form]');
      if (!form?.reportValidity()) return null;
      const fields = new FormData(form);
      const kind = fields.get('schedule_kind');
      const tier = String(fields.get('execution_tier') || 'research_only');
      const maxAmount = Number(fields.get('max_amount_per_stock'));
      const maxPosPct = Number(fields.get('max_position_pct'));
      const cooldownSecs = Number(fields.get('cooldown_seconds'));
      const draft = {
        name: fields.get('name'), goal: fields.get('goal'), schedule_kind: kind,
        execution_tier: tier,
        ...(tier !== 'research_only' && Number.isFinite(maxAmount) && maxAmount > 0 ? { max_amount_per_stock: maxAmount } : {}),
        ...(tier !== 'research_only' && Number.isFinite(maxPosPct) && maxPosPct > 0 ? { max_position_pct: maxPosPct } : {}),
        ...(tier === 'notify_then_auto_cooldown' && Number.isFinite(cooldownSecs) ? { cooldown_seconds: Math.max(60, Math.min(300, Math.round(cooldownSecs))) } : {}),
        run_time: kind !== 'intraday_interval' ? fields.get('run_time') : null,
        run_date: kind === 'once' ? fields.get('run_date') : null,
        weekday: kind === 'weekly' ? Number(fields.get('weekday')) : null,
        interval_minutes: kind === 'intraday_interval' ? Number(fields.get('interval_minutes')) : null,
        notify_desktop: fields.has('notify_desktop'), notify_weixin: fields.has('notify_weixin'),
      };
      if (sandboxScheduledTaskEditor) sandboxScheduledTaskEditor.draft = draft;
      Object.assign(payload, draft);
    }
    const feedback = sandboxScheduledTaskAction = { accountId: sandbox.account_id, pending: true };
    const buttons = trigger.closest?.('[data-sandbox-scheduled-tasks]')?.querySelectorAll('[data-act="sandbox-scheduled-task"]') || [];
    for (const button of buttons) button.disabled = true;
    try {
      const result = await post('/api/local-sandbox/scheduled-tasks', payload, { timeoutMs: 300_000 });
      if (result?.kind !== 'SCHEDULED_TASK' || result.action !== action) {
        throw new Error('SANDBOX_SCHEDULED_TASKS_UNCONFIRMED');
      }
      feedback.message = result.summary || labels[action];
      if (action === 'create' || action === 'update') sandboxScheduledTaskEditor = null;
      sandboxScheduledTaskHistory = null;
      return result;
    } catch (error) {
      feedback.message = sandboxErrorMessage(error);
      return null;
    } finally {
      feedback.pending = false;
      for (const button of buttons) button.disabled = false;
      await refresh({ afterMutation: true });
    }
  },
  'sandbox-cancel-cooldown': async (_root, trigger) => {
    const sandbox = getState()?.local_sandbox;
    const cooldownId = trigger?.dataset?.cooldownId;
    if (!sandbox?.account_id || !cooldownId || sandboxCooldownAction?.pending) return null;
    const feedback = sandboxCooldownAction = { accountId: sandbox.account_id, pending: true };
    if (trigger) trigger.disabled = true;
    try {
      const result = await cancelLocalSandboxCooldown(cooldownId);
      feedback.message = result?.summary || '已拦截取消该笔冷静期委托。';
      return result;
    } catch (error) {
      feedback.message = sandboxErrorMessage(error);
      return null;
    } finally {
      feedback.pending = false;
      if (trigger) trigger.disabled = false;
      await refresh({ afterMutation: true });
    }
  },
  'sandbox-intraday-alert': async (_root, trigger) => {
    const sandbox = getState()?.local_sandbox;
    const { alertId, alertAction: action } = trigger?.dataset || {};
    if (!sandbox?.account_id || !alertId || !['pause', 'resume', 'delete'].includes(action)
        || sandboxIntradayAlertAction?.pending) return null;
    const feedback = sandboxIntradayAlertAction = { accountId: sandbox.account_id, pending: true };
    if (trigger) trigger.disabled = true;
    try {
      const result = await manageLocalSandboxIntradayAlerts({ action, rule_id: alertId });
      feedback.message = result?.summary || '盘中提醒已更新。';
      return result;
    } catch (error) {
      feedback.message = sandboxErrorMessage(error);
      return null;
    } finally {
      feedback.pending = false;
      if (trigger) trigger.disabled = false;
      await refresh({ afterMutation: true });
    }
  },
  'sandbox-retry-last-chat': async (_root, trigger) => {
    const req = sandboxLastFailedRequest;
    if (!req || trigger?.disabled || sandboxTeamRunning) return null;
    if (trigger) trigger.disabled = true;
    try {
      return await dispatchSandboxRequest({ ...req, command_key: newCommandKey() });
    } finally {
      if (trigger) trigger.disabled = false;
    }
  },
  'sandbox-authorize-retry': async (_root, trigger) => {
    const retry = sandboxGrantRetry;
    const request = retry?.request;
    const stillSelected = () => {
      const selected = sandboxChatOptionsProvider?.();
      return selected && request.thread_id === selected.threadId
        && (selected.model || '') === (request.model || '')
        && (selected.connectionId || '') === (request.connection_id || '')
        && (selected.serviceId || '') === (request.service_id || '');
    };
    if (!request || trigger.disabled || sandboxTeamRunning || !stillSelected()) return null;
    trigger.disabled = true;
    try {
      await post('/api/local-sandbox/cloud-grant', { enabled: true, model: retry.model,
        service_id: retry.service_id, connection_id: retry.connection_id });
      if (!stillSelected() || sandboxTeamRunning) return null;
      return await dispatchSandboxRequest({ ...request, command_key: newCommandKey() });
    } catch (error) {
      sandboxTeamError = sandboxErrorMessage(error);
      await refresh();
    } finally { trigger.disabled = false; }
  },
  'sandbox-history-page': async (_root, trigger) => loadSandboxHistoryPage(trigger),
  'sandbox-history-filter': async (_root, trigger) => loadSandboxHistoryPage(trigger, { applyFilters: true }),
  'sandbox-watchlist-monitor': (_root, trigger) => setSandboxWatchlistFlag(trigger, 'monitor_enabled', trigger?.dataset?.monitorEnabled !== 'true'),
  'sandbox-watchlist-auto-trade': (_root, trigger) => setSandboxWatchlistFlag(trigger, 'auto_trade_enabled', trigger?.dataset?.enabled !== 'true'),
  'sandbox-positions-tab': async (_root, trigger) => {
    sandboxPositionsTab = trigger?.dataset?.tab === 'strategies' ? 'strategies' : 'holdings';
    sandboxEditingStrategy = '';
    await refresh();
  },
  'sandbox-strategy-edit': async (_root, trigger) => {
    sandboxEditingStrategy = sandboxSymbolFrom(trigger);
    sandboxConfigNotice = '';
    await refresh();
  },
  'sandbox-strategy-save': (root, trigger) => {
    const symbol = sandboxSymbolFrom(trigger);
    const editor = trigger?.closest?.('[data-sandbox-strategy-editor]');
    if (!symbol || !editor) return null;
    const patch = {};
    for (const prefix of ['stop_loss', 'take_profit']) {
      const unit = editor.querySelector(`[data-threshold="${prefix}"] input:checked`).value;
      const input = editor.querySelector(`[data-strategy-field="${prefix}_${unit}"]`);
      if (!input.reportValidity()) return null;
      patch[prefix + '_' + unit] = input.value.trim();
      patch[prefix + (unit === 'price' ? '_pct' : '_price')] = null;
    }
    for (const [key, , type] of STRATEGY_FIELDS) {
      const input = editor.querySelector(`[data-strategy-field="${key}"]`);
      if (!input || !input.reportValidity()) return null;
      const value = input.value.trim();
      if (type === 'multiline') patch[key] = value.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
      else if (type === 'plan') {
        if (value !== input.defaultValue.trim()) patch[key] = value.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
      } else patch[key] = value;
    }
    notifySandboxInteractionIdle(root);
    return applySandboxV4Action(() => updateSandboxStrategy({ action: 'upsert', symbol, patch }), {
      onSuccess: (result) => {
        sandboxEditingStrategy = '';
        sandboxConfigNotice = '策略已保存。';
        addSandboxDispatchResult(result);
      },
    });
  },
  'sandbox-strategy-toggle': (_root, trigger) => {
    const symbol = sandboxSymbolFrom(trigger);
    if (!symbol) return null;
    const enabled = trigger?.dataset?.enabled !== 'true';
    return applySandboxV4Action(() => updateSandboxStrategy({ action: 'toggle', symbol, enabled }), {
      onSuccess: addSandboxDispatchResult,
    });
  },
  'sandbox-strategy-delete': (_root, trigger) => {
    const symbol = sandboxSymbolFrom(trigger);
    if (!symbol || globalThis.window?.confirm?.(`删除 ${symbol} 的策略卡？可从操作回执撤销。`) !== true) return null;
    return applySandboxV4Action(() => updateSandboxStrategy({ action: 'delete', symbol }), {
      onSuccess: (result) => {
        sandboxConfigNotice = '策略卡已删除。';
        addSandboxDispatchResult(result);
      },
    });
  },
  'sandbox-strategy-chat': (root, trigger) => {
    const scope = root || globalThis.document;
    scope?.querySelector?.('[data-pro-section="team"][aria-pressed="false"]')?.click();
    scope?.querySelector?.('[data-home-float="open"]:not([hidden])')?.click();
    const input = scope?.querySelector?.('#home-chat-message:not(:disabled)');
    const symbol = sandboxSymbolFrom(trigger);
    if (!input || !symbol) return null;
    if (!input.value.trim()) {
      input.value = `调整 ${symbol} 的策略：`;
      input.dispatchEvent(new Event('input', { bubbles: true }));
    }
    input.focus();
    input.setSelectionRange(input.value.length, input.value.length);
    return null;
  },
  'sandbox-strategy-research': (_root, trigger) => {
    const symbols = (trigger?.dataset?.researchSymbols || sandboxSymbolFrom(trigger)).split(',').filter(Boolean);
    if (!symbols.length) return null;
    return executeSandboxUnifiedChat({
      ...sandboxChatOptionsProvider?.(),
      mode: 'team',
      symbols,
      message: `为 ${symbols.join('、')} 重新研究并制定策略`,
    });
  },
  'sandbox-eod-review': () => applySandboxV4Action(() => runSandboxEodReview({}), {
    onSuccess: (result) => {
      sandboxConfigNotice = result?.review ? '盘后复盘已完成。' : '当前设置未生成盘后复盘。';
    },
  }),
  'sandbox-price-rule-command': (_root, trigger) => {
    const options = sandboxChatOptionsProvider?.() || {};
    if (trigger.dataset.ruleThread && options.threadId !== trigger.dataset.ruleThread) return null;
    return executeSandboxUnifiedChat({ ...options, message: trigger.dataset.ruleCommand });
  },
  'sandbox-stage-circuit-reset': () => {
    const sandbox = getState()?.local_sandbox;
    if (sandboxWorkbenchStatus(sandbox).key !== 'circuit' || sandboxTeamRunning) return null;
    if (globalThis.window?.confirm?.('确认解除回撤熔断？将以当前权益重新计算回撤，执行模式保持半自动。') !== true) return null;
    return applySandboxV4Action(() => saveLocalSandboxTeamConfig({ autopilot: { reset_circuit: true } }), {
      onSuccess: () => { sandboxConfigNotice = '回撤熔断已解除，执行模式保持半自动。'; },
    });
  },
  'sandbox-receipt-undo': (_root, trigger) => {
    const card = getSandboxDispatchCard(trigger);
    if (!card?.undoable || card.handled) return null;
    return applySandboxV4Action(() => undoSandboxAction({ receipt_id: card.receipt_id }), {
      card,
      onSuccess: (result) => {
        if (result?.kind === 'ACTION_CONFIRM') {
          const pending = sandboxDispatchCards.find((entry) => entry.kind === 'ACTION_CONFIRM' && entry.receipt_id === card.receipt_id && !entry.handled);
          if (!pending) addSandboxDispatchResult(result, '', { threadId: card.threadId });
        } else {
          card.handled = '已撤销';
        }
      },
    });
  },
  'sandbox-receipt-build': async (_root, trigger) => {
    const card = getSandboxDispatchCard(trigger);
    if (!card || card.handled || card.built || card.buildRunning || sandboxTeamRunning) return null;
    const symbols = sandboxReceiptFollowup(card)?.symbols;
    if (!symbols?.length) return null;
    card.buildRunning = true;
    try {
      const result = await executeSandboxUnifiedChat({
        ...sandboxChatOptionsProvider?.(),
        threadId: card.threadId,
        mode: 'team',
        symbols,
        message: `为 ${symbols.join('、')} 制定策略`,
      });
      if (result?.kind !== 'TEAM' && result?.kind !== 'PORTFOLIO') return result;
      card.built = true;
      return result;
    } finally {
      card.buildRunning = false;
      await refresh();
    }
  },
  'sandbox-dispatch-dismiss': async (root, trigger) => {
    const card = getSandboxDispatchCard(trigger);
    if (!card || card.handled || sandboxTeamRunning) return null;
    if (card.threadId && card.action === 'order') {
      return dispatchSandboxRequest({ ...sandboxThreadFollowup(card), message: '取消待确认委托',
        source_card_key: card.requestKey, card_decision: 'dismiss_order', implicit_confirmation: true }, { sourceCard: card });
    }
    card.handled = '已取消';
    notifySandboxInteractionIdle(root);
    await refresh();
    return null;
  },
  'sandbox-candidate-confirm': (root, trigger) => confirmSandboxCandidates(root, trigger),
  'sandbox-candidate-build': (root, trigger) => confirmSandboxCandidates(root, trigger, true),
  'sandbox-action-resume': (_root, trigger) => continueSandboxAction(getSandboxDispatchCard(trigger)),
  'sandbox-action-confirm': async (root, trigger) => {
    const card = getSandboxDispatchCard(trigger);
    if (!card || card.handled || sandboxTeamRunning) return null;
    notifySandboxInteractionIdle(root);
    if (card.action === 'clear_watchlist') {
      return dispatchSandboxRequest({ ...sandboxThreadFollowup(card), message: '确认清空自选',
        implicit_confirmation: true, source_card_key: card.requestKey },
        { sourceCard: card, successLabel: '已处理清空请求' });
    }
    if (card.action === 'cooldown_cancel' && card.cooldown_id) {
      return applySandboxConfirmedAction(card, () => cancelLocalSandboxCooldown(card.cooldown_id),
        () => { card.handled = '已拦截取消冷静期委托'; });
    }
    if (['adjust_cash', 'corporate_action', 'sandbox_reset', 'scheduled_task_confirm'].includes(card.action)) {
      return dispatchSandboxRequest({
        ...sandboxThreadFollowup(card),
        message: '确认执行',
        implicit_confirmation: true,
        source_card_key: card.requestKey,
        card_decision: card.action,
      }, { sourceCard: card, successLabel: '已确认执行' });
    }
    if (card.action === 'cancel_draft_order') {
      const id = trigger?.closest?.('[data-sandbox-action-confirm]')?.querySelector?.('[data-sandbox-cancel-order]:checked')?.value;
      if (!card.orders?.some((order) => order.order_id === id)) {
        card.error = '请选择要取消的待确认单。';
        await refresh();
        return null;
      }
      const pending = pendingSandboxDraftOrders(card.threadId).some((order) => order.order_id === id);
      if (pending) cancelSandboxDraftOrder(id);
      card.handled = pending ? '已取消所选确认单' : '所选确认单已处理';
      card.error = '';
      await refresh();
      return null;
    }
    if (card.action === 'cancel_orders' && card.orders?.length) {
      if (card.threadId) return dispatchSandboxRequest({ ...sandboxThreadFollowup(card), message: '确认撤销所列挂单',
        implicit_confirmation: true, source_card_key: card.requestKey, card_decision: 'cancel_orders' }, { sourceCard: card });
      return applySandboxV4Action(async () => {
        const outcomes = [];
        for (const order of card.orders) {
          try {
            await cancelLocalSandboxOrder(order.order_id);
            outcomes.push(`${order.order_id} 已撤单`);
          } catch (error) {
            outcomes.push(`${order.order_id}：${sandboxErrorMessage(error)}`);
          }
        }
        card.handled = outcomes.join('；');
        return outcomes;
      }, { card });
    }
    if (card.action === 'undo_full_auto') {
      return applySandboxConfirmedAction(card, () => undoSandboxAction({ receipt_id: card.receipt_id, confirmed: true }),
        () => {
          card.handled = '已撤销并恢复全自动';
          for (const receipt of sandboxDispatchCards) {
            if (receipt !== card && receipt.receipt_id === card.receipt_id && receipt.kind !== 'ACTION_CONFIRM') receipt.handled = '已撤销';
          }
        });
    }
    if (card.action === 'full_auto') {
      return applySandboxConfirmedAction(card, () => saveLocalSandboxTeamConfig({ autopilot: { enabled: true, execution_mode: 'FULL_AUTO' } }),
        () => { card.handled = '全自动已开启'; });
    }
    if (card.action !== 'order' || !card.order) return null;
    const host = trigger?.closest?.('[data-sandbox-action-confirm]');
    const quantity = Number(host?.querySelector?.('[data-dispatch-order-quantity]')?.value);
    const price = host?.querySelector?.('[data-dispatch-order-price]')?.value.trim() || '';
    card.order = { ...card.order, quantity: Number.isFinite(quantity) && quantity > 0 ? quantity : '', limit_price: price };
    if (!Number.isSafeInteger(quantity) || quantity <= 0 || !Number.isFinite(Number(price)) || Number(price) <= 0) {
      card.error = '请填写正整数股数和有效限价。';
      await refresh();
      return null;
    }
    const threaded = Boolean(card.threadId && card.requestKey);
    return applySandboxConfirmedAction(card, async () => {
      const result = await submitLocalSandboxOrder({
        command_key: card.commandKey,
        ...card.order,
        ...(threaded ? { thread_id: card.threadId, chat_command_key: card.requestKey } : {}),
        execution_mode: 'IMMEDIATE_OR_PENDING',
      });
      if (threaded && (result?.thread_id !== card.threadId || result.command_key !== card.commandKey
          || result.chat_command_key !== card.requestKey || result.action !== 'order_submitted')) {
        throw new Error('SANDBOX_THREAD_ORDER_RECEIPT_INVALID');
      }
      if (!acceptedSandboxReceipt(result) && result?.status !== 'REJECTED') throw new Error('SANDBOX_ORDER_RECEIPT_UNKNOWN');
      return result;
    }, (result) => {
      const orderId = result.order?.order_id;
      const status = result.status === 'REJECTED' ? '模拟委托被拒绝'
        : result.status === 'FILLED' ? '已模拟成交' : orderStatusLabel(result.order, result.status);
      card.handled = [orderId ? `${status} · ${orderId}` : status, result.summary].filter(Boolean).join(' · ');
      card.receiptStatus = result.status;
      card.receiptOrderId = orderId;
      if (!threaded && result.status === 'REJECTED') card.error = result.error || result.summary || result.code;
      if (result.per_symbol_results) card.per_symbol_results = result.per_symbol_results;
    });
  },
  'sandbox-enable': async () => {
    sandboxFeedback = null;
    sandboxPreview = null;
    const res = await mutate(() => enableLocalSandbox({ start_automatic: true }), '启动全自动模拟');
    return res;
  },
  'sandbox-stop-automatic': () =>
    mutate(() => saveLocalSandboxTeamConfig({ autopilot: { enabled: false, execution_mode: 'SEMI_AUTO' } }), '停止全自动模拟'),
  'sandbox-enable-manual': () =>
    mutate(() => enableLocalSandbox({ start_automatic: false }), '进入手动模拟'),
  'sandbox-pause': async () => {
    sandboxPreview = null;
    const res = await mutate(() => pauseLocalSandbox(), '暂停本地沙盒模拟');
    sandboxFeedback = { kind: 'ok', text: '本地沙盒模拟已暂停（自动盯盘同步暂停，持仓与挂单保留）。' };
    return res;
  },
  'sandbox-resume': async () => {
    sandboxPreview = null;
    const res = await mutate(() => resumeLocalSandbox(), '恢复本地沙盒模拟');
    sandboxFeedback = { kind: 'ok', text: '本地沙盒模拟已恢复运行。' };
    return res;
  },
  'sandbox-disable': async () => {
    if (globalThis.window?.confirm?.('退出本地沙盒并停止自动盯盘？账户记录将保留。') !== true) return null;
    sandboxPreview = null;
    sandboxFeedback = null;
    return mutate(() => disableLocalSandbox(), '退出本地沙盒模拟');
  },
  'sandbox-adjust-cash': async (_root, trigger) => {
    if (sandboxCashPending) return null;
    const panel = trigger?.closest?.('[data-sandbox-cash-form]');
    const action = panel?.querySelector('#sandbox-cash-action')?.value;
    const input = panel?.querySelector('#sandbox-cash-amount');
    const amount = String(input?.value || '').trim();
    const status = panel?.querySelector('[data-sandbox-cash-result]');
    if (!status || !['deposit', 'set_available'].includes(action)) return null;
    if (!/^\d+(?:\.\d{1,2})?$/.test(amount) || !Number.isFinite(Number(amount)) || (action === 'deposit' && Number(amount) === 0)) {
      status.textContent = action === 'deposit' ? '请输入大于 0 的金额，最多两位小数。' : '请输入不小于 0 的目标金额，最多两位小数。';
      input?.focus();
      return null;
    }
    const summary = action === 'deposit' ? `追加 ¥${money(amount)}` : `将可用资金调整至 ¥${money(amount)}`;
    if (!window.confirm(`确认${summary}？这项操作仅影响模拟账户，资金调整不计入盈亏。`)) return null;
    if (sandboxCashRequest?.action !== action || sandboxCashRequest?.amount !== amount) {
      sandboxCashRequest = { action, amount, command_key: newCommandKey() };
    }
    sandboxCashPending = true;
    trigger.disabled = true;
    sandboxCashReceipt = null;
    status.textContent = '正在提交资金调整…';
    try {
      return await mutate(async () => {
        const result = await adjustLocalSandboxCash(sandboxCashRequest);
        sandboxCashRequest = null;
        sandboxCashReceipt = `资金已调整，当前可用资金 ¥${money(result.sandbox?.available_cash ?? result.adjustment.available_cash)}。`;
        if (input.value.trim() === amount) input.value = '';
        return result;
      }, '调整本地沙盒模拟资金');
    } catch (error) {
      sandboxCashReceipt = sandboxErrorMessage(error);
      const currentStatus = document.querySelector('[data-sandbox-cash-result]') || status;
      currentStatus.textContent = sandboxCashReceipt;
      throw error;
    } finally {
      sandboxCashPending = false;
      trigger.disabled = false;
      const current = document.querySelector('[data-act="sandbox-adjust-cash"]');
      if (current) current.disabled = false;
    }
  },
  'sandbox-reset': async () => {
    if (typeof window !== 'undefined' && typeof window.confirm === 'function') {
      if (!window.confirm('确认重置本地沙盒模拟账户？这会清空沙盒持仓、委托和盈亏记录，并将资金恢复为初始本金（不影响严格模式账本）。')) {
        return null;
      }
    }
    sandboxPreview = null;
    const res = await mutate(() => resetLocalSandbox({}), '重置本地沙盒模拟资金');
    sandboxFeedback = { kind: 'ok', text: '已重置本地沙盒模拟账户并恢复初始资金。' };
    return res;
  },
  'sandbox-advance-day': async () => {
    sandboxPreview = null;
    const res = await mutate(() => advanceLocalSandboxDay(), '模拟推进至下一交易日 (T+1)');
    sandboxFeedback = { kind: 'ok', text: `已推进至沙盒交易日 ${res?.sandbox_day || ''}，原 T+1 持仓已解锁可卖。` };
    return res;
  },
  'sandbox-dock-tab': async (_root, trigger) => {
    const tab = trigger?.getAttribute?.('data-tab');
    if (['positions', 'ticket', 'autopilot'].includes(tab)) {
      sandboxDockTab = tab;
      if (tab === 'autopilot' && !sandboxRoleCatalogLoaded) await loadSandboxRoleModels();
      await refresh();
    }
    return null;
  },
  'sandbox-open-autopilot-tab': async () => {
    sandboxDockTab = 'autopilot';
    if (!sandboxRoleCatalogLoaded) await loadSandboxRoleModels();
    await refresh();
    globalThis.document?.querySelector?.('[data-sandbox-autopilot-form]')?.scrollIntoView?.({ behavior: 'smooth', block: 'nearest' });
    return null;
  },
  'sandbox-chat-mode': async (_root, trigger) => {
    const mode = trigger?.getAttribute?.('data-mode');
    if (['team', 'auto'].includes(mode)) {
      sandboxChatMode = mode;
      await refresh();
    }
    return null;
  },
  'sandbox-toggle-ctx': async () => {
    sandboxIncludeContext = !sandboxIncludeContext;
    await refresh();
    return null;
  },
  'sandbox-refresh-role-models': async () => {
    await loadSandboxRoleModels();
    await refresh();
    return null;
  },
  'sandbox-save-role-model': async (_root, trigger) => {
    const select = trigger?.closest?.('[data-sandbox-role-config]')?.querySelector('[data-role-model-select]');
    const role = select?.dataset?.roleModelSelect;
    if (!role || sandboxRoleSaving.has(role)) return null;
    const selection = select.value ? JSON.parse(select.value) : null;
    const route = selection ? { service_id: selection[0], model: selection[1] } : null;
    sandboxRoleSaving.add(role);
    trigger.disabled = true;
    try {
      const result = await mutate(() => saveLocalSandboxTeamConfig({ role_models: { [role]: route } }), '保存角色模型');
      sandboxRoleNotices.set(role, '已保存');
      return result;
    } catch (error) {
      sandboxRoleNotices.set(role, sandboxErrorMessage(error));
      return null;
    } finally {
      sandboxRoleSaving.delete(role);
      trigger.disabled = false;
      await refresh();
    }
  },
  'sandbox-save-team-config': async (root) => {
    const payload = readAutopilotFormValues(root);
    if (!payload) return null;
    sandboxConfigNotice = '';
    try {
      const res = await mutate(() => saveLocalSandboxTeamConfig(payload), '保存五角色团队与自动盯盘配置');
      sandboxConfigNotice = '配置已保存并立即生效（风控护栏与后台自动盯盘已同步）。';
      await refresh();
      return res;
    } catch (error) {
      sandboxConfigNotice = sandboxErrorMessage(error);
      await refresh();
      return null;
    }
  },
  'sandbox-observe-now': async () => {
    if (sandboxObserveRunning) return null;
    sandboxObserveRunning = true;
    sandboxTeamError = '';
    await refresh();
    try {
      const res = await mutate(
        () => observeLocalSandboxNow({ force_research: true, trigger: 'MANUAL_OBSERVATION' }),
        '立即执行行情巡检与多 Agent 研判',
      );
      sandboxConfigNotice = res?.summary || '巡检已完成。';
      sandboxObserveRunning = false;
      await refresh();
      return res;
    } catch (error) {
      sandboxTeamError = sandboxErrorMessage(error);
      sandboxObserveRunning = false;
      await refresh();
      return null;
    } finally {
      sandboxObserveRunning = false;
    }
  },
  'sandbox-proposal-approve': async (root, trigger) => {
    const proposalId = trigger?.getAttribute?.('data-proposal-id') || '';
    if (!proposalId || sandboxProposalBusy) return null;
    const cardEl = trigger?.closest?.('[data-sandbox-proposal-card]');
    const qtyInput = cardEl?.querySelector?.('[data-prop-qty]');
    const priceInput = cardEl?.querySelector?.('[data-prop-price]');
    const qtyVal = Number(qtyInput?.value);
    const priceVal = String(priceInput?.value || '').trim();
    const edited = { proposalId, quantity: qtyInput?.value, limitPrice: priceInput ? priceVal : undefined };
    if ((qtyInput && (!Number.isSafeInteger(qtyVal) || qtyVal <= 0))
        || (priceInput && (!priceVal || !Number.isFinite(Number(priceVal)) || Number(priceVal) <= 0))) {
      sandboxProposalFeedback = { ...edited, message: '请输入正整数股数和有效限价，再确认团队提案。' };
      await refresh();
      return null;
    }
    sandboxProposalFeedback = null;
    sandboxProposalBusy = true;
    try {
      const res = await mutate(
        () => decideLocalSandboxProposal({
          proposal_id: proposalId,
          decision: 'APPROVE',
          ...(qtyVal > 0 ? { quantity: qtyVal } : {}),
          ...(priceVal ? { limit_price: priceVal } : {}),
        }),
        '确认执行团队沙盒提案',
      );
      sandboxProposalFeedback = { accountId: getState()?.local_sandbox?.account_id,
        receipt: `已批准提案 ${proposalId} · ${orderStatusLabel(res.order, res.status)} ${res.order?.order_id || ''}` };
      if (typeof Event === 'function') root?.dispatchEvent?.(new Event('aqn-interaction-idle', { bubbles: true }));
      await refresh();
      return res;
    } catch (error) {
      sandboxProposalFeedback = { ...edited, message: sandboxErrorMessage(error) };
      await refresh();
      return null;
    } finally {
      sandboxProposalBusy = false;
    }
  },
  'sandbox-proposal-dismiss': async (root, trigger) => {
    const proposalId = trigger?.getAttribute?.('data-proposal-id') || '';
    if (!proposalId || sandboxProposalBusy) return null;
    sandboxProposalBusy = true;
    try {
      const res = await mutate(
        () => decideLocalSandboxProposal({ proposal_id: proposalId, decision: 'DISMISS' }),
        '忽略团队提案',
      );
      sandboxProposalFeedback = { accountId: getState()?.local_sandbox?.account_id, receipt: `已忽略提案 ${proposalId}` };
      if (typeof Event === 'function') root?.dispatchEvent?.(new Event('aqn-interaction-idle', { bubbles: true }));
      await refresh();
      return res;
    } catch (error) {
      sandboxTeamError = sandboxErrorMessage(error);
      await refresh();
      return null;
    } finally {
      sandboxProposalBusy = false;
    }
  },
  'sandbox-ticket-select-symbol': (root, trigger) => {
    const form = orderTicketForm(root, trigger);
    const input = form?.querySelector('#sandbox-order-symbol');
    const choice = trigger?.getAttribute('data-sandbox-symbol');
    if (!input || sandboxTicketResolution?.query !== input.value.trim()) return null;
    const match = sandboxTicketResolution.candidates?.find(({ symbol }) => symbol === choice);
    if (!match) return null;
    clearTicketQuote(form);
    input.value = match.symbol;
    setTicketResolution(form, {
      query: match.symbol, match, message: '已选定 ' + (match.name || match.symbol) + ' ' + match.symbol + '。',
    });
    return match;
  },
  'sandbox-preview-order': async (root, trigger) => {
    const payload = await readOrderFormValues(root, trigger);
    if (!payload) return null;
    sandboxFeedback = null;
    try {
      sandboxPreview = await previewLocalSandboxOrder(payload);
    } catch (error) {
      sandboxPreview = null;
      sandboxFeedback = { kind: 'error', text: sandboxErrorMessage(error) };
    }
    repaintSandboxFeedback(root);
    return sandboxPreview;
  },
  'sandbox-submit-order': async (root, trigger) => {
    if (sandboxTicketSubmitting) return null;
    const payload = await readOrderFormValues(root, trigger);
    if (!payload || sandboxTicketSubmitting) return null;
    sandboxTicketSubmitting = true;
    const identity = { account_id: getState()?.local_sandbox?.account_id || '', ...payload };
    const commandKey = retryCommandKey(sandboxTicketOrderIntent, identity);
    sandboxPreview = null;
    sandboxFeedback = null;
    try {
      const result = await mutate(
        async () => {
          const receipt = await submitLocalSandboxOrder({ command_key: commandKey, ...payload });
          if (!acceptedSandboxReceipt(receipt)) {
            throw new Error('SANDBOX_ORDER_RECEIPT_UNKNOWN');
          }
          completeCommandIntent(sandboxTicketOrderIntent, identity);
          return receipt;
        },
        '提交本地沙盒模拟单',
      );
      const order = result?.order;
      const sideText = order?.side === 'BUY' ? '买入' : '卖出';
      sandboxFeedback = {
        kind: 'ok',
        text: result?.status === 'FILLED'
          ? `模拟${sideText} ${order.symbol} ${order.quantity} 股 @ ¥${order.fill_price} 已成交（费用 ¥${order.fees?.total || '0.00'}）。`
          : `模拟${sideText} ${order.symbol} ${order.quantity} 股 @ 限价 ¥${order.limit_price} · ${orderStatusLabel(order, result.status)}。`,
      };
      await refresh();
      return result;
    } catch (error) {
      const rejected = [400, 401, 403, 404, 409, 413, 415, 422].includes(error?.status);
      if (rejected) completeCommandIntent(sandboxTicketOrderIntent, identity);
      sandboxFeedback = {
        kind: 'error',
        text: rejected ? sandboxErrorMessage(error)
          : '委托回执暂未确认。请先查看委托记录，或保留原参数重试以核对同一笔委托。',
      };
      repaintSandboxFeedback(root);
      return null;
    } finally {
      sandboxTicketSubmitting = false;
    }
  },
  'sandbox-cancel-order': async (_root, trigger) => {
    const orderId = trigger?.getAttribute?.('data-sandbox-order') || '';
    if (!orderId) return null;
    sandboxPreview = null;
    try {
      const res = await mutate(() => cancelLocalSandboxOrder(orderId), '撤销本地沙盒挂单');
      sandboxFeedback = { kind: 'ok', text: `已撤销沙盒挂单 ${orderId}，冻结资金/股份已退回。` };
      await refresh();
      return res;
    } catch (error) {
      sandboxFeedback = { kind: 'error', text: sandboxErrorMessage(error) };
      await refresh();
      return null;
    }
  },
  'sandbox-close-position': async (_root, trigger) => {
    const symbol = trigger?.getAttribute?.('data-sandbox-symbol') || '';
    const price = trigger?.getAttribute?.('data-sandbox-price') || '';
    if (!symbol || trigger.disabled) return null;
    const account = trigger.dataset.sandboxAccount;
    if (account !== getState()?.local_sandbox?.account_id) return null;
    const intent = `sandbox-close-${account}-${symbol}`;
    const body = {
      symbol, expected_available_quantity: Number(trigger.dataset.closeQuantity),
      pause_auto_reentry: trigger.dataset.stopAuto === 'true',
      ...(price ? { reference_price: price, limit_price: price } : {}),
    };
    const controls = trigger.closest('[data-sandbox-close-options]').querySelectorAll('button');
    for (const button of controls) button.disabled = true;
    sandboxPreview = null;
    try {
      const res = await mutate(
        () => closeLocalSandboxPosition({ ...body, command_key: retryCommandKey(intent, body) }),
        `一键卖出沙盒持仓 ${symbol}`,
      );
      const order = res?.order;
      completeCommandIntent(intent, body);
      sandboxFeedback = {
        kind: 'ok',
        text: `模拟委托 ${order?.order_id || ''} · ${symbol} ${order?.quantity || ''} 股 · ${orderStatusLabel(order, res?.status)}${res?.fill ? ` · 成交价 ¥${res.fill.fill_price}，本次已实现盈亏 ${signedMoney(res.fill.realized_pnl)}` : ''}。${res?.auto_reentry_notice || ''}`,
      };
      await refresh();
      return res;
    } catch (error) {
      sandboxFeedback = { kind: 'error', text: sandboxErrorMessage(error) };
      await refresh();
      return null;
    } finally {
      for (const button of controls) button.disabled = false;
    }
  },
  'sandbox-sync-quote': async (_root, trigger) => {
    const symbol = trigger?.getAttribute?.('data-sandbox-symbol') || sandboxLastMarketContext.symbol;
    const price = trigger?.getAttribute?.('data-sandbox-price') || sandboxLastMarketContext.referencePrice;
    const source = trigger?.getAttribute?.('data-sandbox-source') || sandboxLastMarketContext.quoteSource || 'LOCAL_RETAINED_DAILY';
    if (!symbol || !price) return null;
    try {
      const res = await mutate(
        () => updateLocalSandboxPrice({ symbol, price, quote_source: source }),
        `按现价刷新沙盒估值 ${symbol}`,
      );
      const matchedCount = Array.isArray(res?.matched_orders) ? res.matched_orders.length : 0;
      sandboxFeedback = {
        kind: 'ok',
        text: matchedCount > 0
          ? `已按 ${symbol} ¥${res.price} 更新估值，实际撮合 ${matchedCount} 笔成交。`
          : `已按 ${symbol} ¥${res.price} 更新估值，本次无新增成交。`,
      };
      await refresh();
      return res;
    } catch (error) {
      sandboxFeedback = { kind: 'error', text: sandboxErrorMessage(error) };
      await refresh();
      return null;
    }
  },
  'sandbox-research': async () => {
    if (sandboxResearchRunning) return null;
    sandboxResearchRunning = true;
    sandboxResearchError = '';
    const state = getState() || {};
    const symbol = sandboxLastMarketContext.symbol || state?.local_sandbox?.positions?.[0]?.symbol || '';
    const referencePrice = sandboxLastMarketContext.referencePrice || '';
    try {
      const res = await mutate(
        () => runLocalSandboxResearch({
          command_key: newCommandKey(),
          ...(symbol ? { symbol } : {}),
          ...(referencePrice ? { reference_price: referencePrice } : {}),
        }),
        '运行本地沙盒快速研究',
      );
      await refresh();
      return res;
    } catch (error) {
      sandboxResearchError = sandboxErrorMessage(error);
      await refresh();
      return null;
    } finally {
      sandboxResearchRunning = false;
    }
  },

};
