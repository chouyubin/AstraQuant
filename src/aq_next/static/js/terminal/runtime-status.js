// Persistent, read-only runtime status for the terminal shell.
//
// This deliberately derives every automatic-running claim from the current
// workbench DTO.  A READY application describes capabilities, not a live
// scheduler worker; it therefore never becomes "自动运行" on its own.

import { budgetUsageTextForState, esc } from './format.js';
import { isCreditAccount, visibleLedger } from '../workbench-state.js';

export const STATUS_MAX_AGE_MS = 45_000;
export const SCHEDULER_HEARTBEAT_MAX_AGE_MS = 45_000;
export const ACTIVITY_MAX_AGE_MS = 15_000;

export function accountRunReadinessText(state) {
  const application = state?.application;
  const status = application?.mode && application.mode !== 'PAPER' ? null : application?.status;
  return status === 'READY' ? '当前账户运行条件：已通过，运行状态见工作台'
    : status === 'NOT_READY' ? '当前账户运行条件：未通过'
      : '当前账户运行条件：待核对';
}

function object(value) {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
}

function text(value, fallback = '未提供') {
  return typeof value === 'string' && value.trim() ? value : fallback;
}

function bool(value) {
  return value === true;
}

function clockAge(timestamp, now) {
  if (typeof timestamp !== 'string') return null;
  const parsed = Date.parse(timestamp);
  return Number.isFinite(parsed) ? now - parsed : null;
}

// A bound read-only control projection, not evidence or permission to submit.
export function personalResearchControlFor(state) {
  const control = object(state?.application?.personal_research_admission);
  const ledger = visibleLedger(state);
  const config = state?.account_configuration?.configuration;
  if (!control || control.schema !== 'AQN-PERSONAL-RESEARCH-CONTROL/1'
    || control.status !== 'ADMISSIBLE' || control.resume_candidate !== true
    || control.requires_recheck !== true || control.execution_authority !== false
    || control.execution_mode !== 'PER_TASK_VALIDATION' || control.rights_status !== 'UNKNOWN'
    || !Array.isArray(control.reason_codes) || control.reason_codes.length !== 0
    || typeof control.account_id !== 'string' || !control.account_id
    || control.account_id !== ledger?.account_id || control.account_id !== state?.account_setup?.account?.account_id
    || typeof control.configuration_digest !== 'string' || !/^[0-9a-f]{64}$/.test(control.configuration_digest)
    || control.configuration_digest !== config?.digest
    || !Number.isSafeInteger(control.ledger_version) || control.ledger_version !== ledger?.version
    || !Number.isSafeInteger(control.intervention_epoch) || control.intervention_epoch < 0
    || state?.application?.mode !== 'PAPER' || !['READY', 'NOT_READY'].includes(state.application.status)
    || state.application.broker_capability !== false || state.application.live_capability !== false
    || state?.runtime?.ledger_capability !== true || isCreditAccount(ledger)) return null;
  return control;
}

// The order is intentional: a user pause must never be hidden by a running
// process, and a missing worker must never be converted into an active claim.
export function classifyRuntimeStatus(state, {
  error = null,
  refreshedAt = null,
  now = Date.now(),
  activity = null,
  activityError = null,
  activityRefreshedAt = null,
} = {}) {
  const activityFresh = activity && Number.isFinite(activityRefreshedAt) && now - activityRefreshedAt <= ACTIVITY_MAX_AGE_MS;
  const stateFresh = state && !error && Number.isFinite(refreshedAt) && now - refreshedAt <= STATUS_MAX_AGE_MS;
  const modelServiceBlocked = stateFresh && ['EXHAUSTED', 'REVOKED'].includes(state?.model_budget?.status);
  const modelServiceBlock = { code: 'MODEL_SERVICE_UNAVAILABLE', label: '模型研究暂不可用', tone: 'warning', detail: '模型服务当前不可用；既有订单仍按授权继续收尾。' };
  const scheduler = object(state?.scheduler);
  const application = object(state?.application);
  const runtime = object(state?.runtime);
  const ledger = visibleLedger(state);
  const worker = object(application?.scheduler_worker);
  const workerRunning = activityFresh ? activity.worker_running : worker?.running;
  const plan = text(scheduler?.plan_state, '');
  const process = text(scheduler?.process_state, '');
  const newEnabled = ledger?.new_enabled;
  const personal = personalResearchControlFor(state);
  const personalActive = personal !== null && plan === 'ACTIVE' && process === 'RUNNING';

  if (error || !state) {
    return { code: 'DISCONNECTED', label: '连接中断', tone: 'negative', detail: '无法读取本地工作台的权威状态。' };
  }
  if (activityError) {
    return { code: 'DISCONNECTED', label: '运行状态连接中断', tone: 'negative', detail: '无法读取独立的后台活动状态。' };
  }
  if (stateFresh && scheduler?.emergency_stop != null) {
    return { code: 'EMERGENCY_STOP', label: '紧急停止：禁止自动恢复', tone: 'negative', detail: '仅本人可解除；重启与团队恢复均不能解除，解除后仍保持停止。' };
  }
  if (stateFresh && (ledger?.hard_lock === true || ledger?.execution_status === 'RECOVERY_REQUIRED' || ledger?.timing_pending?.length)) {
    return { code: 'RECOVERY_REQUIRED', label: '账户待恢复', tone: 'warning', detail: '账本锁定或写入确认未完成，不能确认新的自动执行。' };
  }
  if (stateFresh && plan === 'STOPPED') {
    return { code: 'NOT_STARTED', label: '已停止', tone: 'neutral', detail: '普通停止允许团队自主判断恢复，恢复仍须满足账户与策略条件。' };
  }
  // Match Home's explicit bootstrap receipts, never new_enabled=false alone.
  // This surface also has independent activity; conflicting host evidence must
  // retain its original classification instead of becoming first preparation.
  const activityConflictsWithPreparation = activityFresh && (activity.application_open === true
    || activity.worker_running === true || activity.closed === true
    || activity.current != null || Boolean(activity.last_error));
  const firstPreparation = stateFresh && state.stage === 'ACCOUNT_SETUP_NOT_READY'
    && state.account_setup?.status === 'INITIALIZED'
    && Boolean(state.account_setup?.account?.account_id)
    && state.account_configuration?.status === 'UNCONFIGURED'
    && state.account_configuration.configuration === null
    && state.account_assembly?.status === 'NOT_ASSEMBLED'
    && state.account_assembly.assembly === null
    && state.runtime === null && state.scheduler === null
    && application?.status === 'NOT_READY' && worker?.running !== true
    && !isCreditAccount(ledger) && ledger?.paused !== true && state.runtime_state !== 'STOPPED'
    && !activityConflictsWithPreparation;
  if (firstPreparation) {
    return { code: 'FIRST_PREPARATION', label: '首次准备未完成', tone: 'warning', detail: '账户已创建，尚未保存研究配置或准备运行组件。请在首页点击「继续首次准备」，核对研究模型、日线来源和风险，再预览并保存配置。' };
  }
  if (stateFresh && (plan === 'PAUSED' || !personalActive && (ledger?.paused === true || newEnabled === false))) {
    return { code: 'PAUSED', label: '已暂停', tone: 'warning', detail: '新增自动任务已暂停；已接受订单仍按原规则处理。' };
  }
  const workerError = activityFresh ? activity.last_error : worker?.last_error;
  const current = activityFresh && object(activity.current);
  if (activityFresh && activity.closed) {
    // A closed host can retain its last activity; that is not a running task.
    if (modelServiceBlocked) return modelServiceBlock;
    return { code: 'NOT_STARTED', label: '已停止', tone: 'neutral', detail: '模拟盘运行宿主已关闭。' };
  }
  if (current?.phase === 'RUNNING') {
    const operation = { SCHEDULER_TICK: '调度检查与处理中', FILL_SETTLEMENT: '订单收尾检查中', CLOSE_AVAILABLE: '批量平仓处理中' }[current.operation] || '后台任务处理中';
    const elapsed = Math.max(0, Number(current.elapsed_seconds) || 0);
    return { code: 'EXECUTING', label: operation, tone: elapsed > 120 || workerError ? 'warning' : 'positive', detail: `${workerError ? `上次后台错误：${text(workerError)}；` : ''}已执行 ${elapsed} 秒${elapsed > 120 ? '，耗时较长，尚未返回结果' : ''}。` };
  }
  if (workerError) {
    return { code: 'WORKER_ERROR', label: '后台运行异常', tone: 'negative', detail: `最近错误：${text(workerError)}。` };
  }
  if (current?.phase === 'QUEUED') {
    return { code: 'QUEUED', label: '任务等待执行', tone: 'warning', detail: '正在等待当前操作结束。' };
  }
  if (!stateFresh) {
    return { code: 'STALE', label: '状态已过期', tone: 'warning', detail: '前端超过 45 秒未取得新的工作台状态。' };
  }
  if (modelServiceBlocked) return modelServiceBlock;

  if (!application && !runtime && !scheduler) {
    return { code: 'NOT_STARTED', label: '尚未启动', tone: 'neutral', detail: '尚未取得已启动的 Paper 运行宿主。' };
  }
  if (application?.status !== 'READY' && personal === null) {
    return { code: 'NOT_READY', label: '启动未就绪', tone: 'warning', detail: '尚未完成启动检查，请查看首页的运行条件。' };
  }
  if (activity && !activityFresh) {
    return { code: 'HEARTBEAT_STALE', label: '后台状态已过期', tone: 'warning', detail: '超过 15 秒未取得后台活动状态。' };
  }
  if (activityFresh && activity.worker_running === false) {
    return { code: 'NOT_STARTED', label: '尚未启动', tone: 'neutral', detail: '后台自动任务当前未运行。' };
  }
  if (text(scheduler?.last_task?.status, '') === 'FAILED') {
    return { code: 'LAST_TASK_FAILED', label: '上轮任务失败', tone: 'warning', detail: '请查看研究详情中的失败原因；后续计划仍以调度状态为准。' };
  }
  if (workerRunning === true && process === 'RUNNING' && plan === 'ACTIVE' && (bool(newEnabled) || personalActive)) {
    if (!activityFresh) {
      return { code: 'UNCONFIRMED', label: '自动运行未确认', tone: 'warning', detail: '尚未取得独立的后台活动状态。' };
    }
    const progressAge = clockAge(activity.updated_at, now);
    if (progressAge === null || progressAge > SCHEDULER_HEARTBEAT_MAX_AGE_MS) {
      return { code: 'HEARTBEAT_STALE', label: '后台活动未更新', tone: 'warning', detail: '后台线程存在，但超过 45 秒没有新的活动记录。' };
    }
    if (personalActive) {
      return newEnabled === true
        ? { code: 'PERSONAL_TASK_VALIDATION', label: '研究运行，逐任务校验', tone: 'positive', detail: '个人研究计划已启用；每项新增模拟交易仍须通过该任务的证据、策略和风控校验，全局资格状态保持原值。' }
        : { code: 'PERSONAL_RESEARCH_ONLY', label: '研究运行，新增暂停', tone: 'warning', detail: '研究计划运行中，账本新增权限仍暂停；明确恢复后，每项模拟交易仍须逐任务校验。' };
    }
    return { code: 'WAITING', label: '自动运行，等待下一轮', tone: 'positive', detail: '后台已运行，将按计划开展下一轮研究。' };
  }
  if (workerRunning === false || process === 'STOPPED') {
    return { code: 'NOT_STARTED', label: '尚未启动', tone: 'neutral', detail: '运行资源已就绪，后台自动任务尚未启动。' };
  }
  return { code: 'UNCONFIRMED', label: '自动运行未确认', tone: 'warning', detail: '自动任务、计划或执行权限尚未全部就绪。' };
}

const LABELS = { ACTIVE: '已启用', PAUSED: '已暂停', STOPPED: '已停止', RUNNING: '运行中', SUCCEEDED: '已完成', FAILED: '失败', SKIPPED: '已跳过', NOT_READY: '尚未通过', READY: '已就绪', EXHAUSTED: '计划已结束' };
function label(value) { return LABELS[value] || text(value); }
function dateTime(value) {
  if (!value || !Number.isFinite(Date.parse(value))) return '未提供';
  return new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }).format(new Date(value));
}

function row(label, value, className = '') {
  return `<div class="runtime-status-row"><dt>${esc(label)}</dt><dd${className ? ` class="${className}"` : ''}>${esc(text(value))}</dd></div>`;
}

function lastTask(scheduler) {
  const task = object(scheduler?.last_task);
  const outcome = object(scheduler?.last_outcome) || object(task?.outcome);
  if (!task && !outcome) return '未提供';
  return label(task?.status || outcome?.status);
}

function sandboxStatusForHeader(sandbox) {
  if (sandbox?.enabled !== true) return null;
  const autopilot = object(sandbox.multi_agent?.autopilot) || {};
  if (sandbox.active !== true) return { label: '沙盒已暂停', tone: 'warning' };
  if (autopilot.circuit_tripped_at) return { label: '已触发回撤熔断', tone: 'negative' };
  if (autopilot.enabled !== true) return { label: '沙盒运行中 · 盯盘已关闭', tone: 'neutral' };
  if (autopilot.worker_running === false) return { label: '后台巡检未运行', tone: 'warning' };
  if (autopilot.trading_hours_only !== false && autopilot.in_trading_session === false) {
    return { label: '休市休眠', tone: 'warning' };
  }
  return { label: autopilot.in_trading_session === true ? '盘中盯盘' : '全天盯盘', tone: 'positive' };
}

function evidenceLabel(records) {
  if (!Array.isArray(records)) return '未提供';
  if (!records.length) return '无等待记录';
  const blocked = records.filter((record) => ['LEGACY_EVIDENCE_BLOCKED', 'EVIDENCE_BLOCKED'].includes(record?.status)).length;
  const maturing = records.filter((record) => record?.status === 'WAITING_FOR_EVIDENCE'
    && record?.reason === 'WAITING_FOR_KNOWLEDGE_TIME').length;
  const waiting = records.length - blocked - maturing;
  return [waiting ? `${waiting} 笔等待补证` : '', maturing ? `${maturing} 笔等待证据可用时间` : '',
    blocked ? `${blocked} 笔已达重试上限` : ''].filter(Boolean).join('，') + '；保留原预留';
}

export function renderRuntimeStatus(state, options = {}) {
  const classification = classifyRuntimeStatus(state, options);
  const sandboxStatus = sandboxStatusForHeader(state?.local_sandbox);
  const scheduler = object(state?.scheduler);
  const application = object(state?.application);
  const runtime = object(state?.runtime);
  const ledger = visibleLedger(state);
  const activity = options.activity;
  const workerRunning = activity?.worker_running ?? application?.scheduler_worker?.running;
  const personal = personalResearchControlFor(state);
  const refreshed = Number.isFinite(options.refreshedAt)
    ? dateTime(new Date(options.refreshedAt).toISOString())
    : '未成功刷新';

  return `<details class="runtime-status"${options.expanded ? ' open' : ''}>
    <summary aria-label="严格 Paper：${esc(classification.label)}${sandboxStatus ? `；本地沙盒：${esc(sandboxStatus.label)}` : ''}，展开查看详情"><span class="runtime-status-title">严格 Paper</span><span class="runtime-status-pill runtime-status-${classification.tone}">${esc(classification.label)}</span>${sandboxStatus ? `<span class="runtime-status-title">本地沙盒</span><span class="runtime-status-pill runtime-status-${sandboxStatus.tone}">${esc(sandboxStatus.label)}</span>` : ''}<span class="runtime-status-summary">详情</span></summary>
    <div class="runtime-status-body">
      <p class="runtime-status-note runtime-status-detail">${esc(classification.detail)}</p>
      <dl class="runtime-status-grid">
        ${sandboxStatus ? row('严格 Paper 状态', classification.label) : ''}
        ${sandboxStatus ? row('本地沙盒账户', state.local_sandbox.account_id) : ''}
        ${sandboxStatus ? row('本地沙盒状态', sandboxStatus.label) : ''}
        ${state?.stage ? row('工程阶段', state.stage, 'runtime-status-long') : ''}
        ${row('调度计划', label(scheduler?.plan_state))}
        ${row('后台任务', workerRunning === true ? '运行中' : workerRunning === false ? '已停止' : '未确认')}
        ${row('新增权限', ledger?.new_enabled === true ? (personal ? '已启用，仍须逐任务校验' : '已启用') : ledger?.new_enabled === false ? (classification.code === 'FIRST_PREPARATION' ? '尚未启用' : '已暂停') : '未提供')}
        ${row('下一轮', dateTime(scheduler?.next_run_at))}
        ${row('最近后台活动', dateTime(activity?.updated_at))}
        ${row('最近调度观察', dateTime(scheduler?.clock_upper_watermark))}
        ${row('上次运行', dateTime(scheduler?.last_run_at))}
        ${row('最后任务结果', lastTask(scheduler), 'runtime-status-long')}
        ${row('未决订单取证', evidenceLabel(activity?.evidence_polling ?? application?.evidence_polling), 'runtime-status-long')}
        ${row('页面刷新', refreshed)}
        ${row('验收状态', label(state?.user_paper_uat), 'runtime-status-uat')}
        ${row('模型、数据与 TEST 用量', budgetUsageTextForState(state), 'runtime-status-long')}
      </dl>
      <p class="runtime-status-note">时间为北京时间。后台活动每 5 秒更新，账户与计划每 15 秒更新；任务执行期间仍可查看活动状态。工程验收状态不表示自动运行。</p>
    </div>
  </details>`;
}

export function renderBackgroundLifecycleGuidance() {
  return `<div class="stack-2 background-lifecycle-guidance" aria-label="后台运行说明">
    <p class="field-hint">托盘可用时，关闭窗口只收起前台界面，后台继续运行。托盘不可用时，关闭窗口会请求安全退出；取消或尚未完成退出时，窗口保持可见。重新打开应用会连接现有后台实例，不会另起一个账户或运行器。</p>
    <p class="field-hint">显式退出应用会请求安全关闭后台并收尾已接受工作；关闭未确认时会保留重新连接能力。暂停只阻止新增自动任务，停止会结束当前计划，两者都不等于关闭应用。</p>
    <p class="field-hint">保持唤醒只请求系统避免自动睡眠，不会阻止屏幕关闭或锁屏，也不能阻止强制睡眠或关机。唤醒后按后台返回的状态处理，不假定会补跑错过的任务。</p>
  </div>`;
}
