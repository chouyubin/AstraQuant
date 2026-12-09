import { developerMode } from '../shell.js';
import { marketBarNumber, refreshExpandedMarketChart, renderMarketChart, renderTimeshareChart } from '../market-chart.js';
import { marketSourceDetails, marketSourceSelectionText } from '../market-source-status.js';
import { HOME_MEMORY_CSS, mountHomeMemory } from '../home-memory.js';
import { mountConversationSessions } from '../terminal/conversation-sessions.js';
import { homeResearchSidebarMarkup, mountHomeResearchSidebar, renderLocalResearchEvidence } from '../home-research-sidebar.js';
import { homeObservationsMarkup, mountHomeObservations } from '../home-observations.js';
import { RESEARCH_DOCUMENTS_CSS, mountResearchDocuments } from '../research-documents.js';
import { homeThreadAdapter, homeThreadModel, readSelectedHomeThread, readWeixinThreadUpdates, saveSelectedHomeThread } from '../terminal/home-threads.js';
import { renderTeamRecovery } from '../terminal/team-recovery.js';
import { isInitialPreparationPending } from './setup.js';
// Home view: a compact A-share Paper trading workbench.
// Display estimates remain separate from ledger cash and order admission.

import { canControlRuntime, isCreditAccount, visibleLedger, ledgerRows } from '../workbench-state.js';
import {
  get, post, newCommandKey, research, saveStrategy, control, startPaperApplication, openPaperApplication, preparePaperApplication, bindExecutionPolicy,
  paperStartReviewIdentity, createReviewedPaperStartKey,
  inspectPaperUserUatCandidate, paperUserUatEvidenceOptions,
  confirmPaperUserUatTask, readPaperUserUatRecords,
  requestPaperUserUatFinalAcceptance,
  homeChat, readHomeChatResult, paperRoleAsk, previewManualOrder, confirmManualOrderPreview, HOME_REQUEST_TIMEOUT_MS,
  createManualOrderPreviewRequest, createManualOrderConfirmRequest,
  validateManualOrderPreview, validateManualOrderConfirm,
  createManualConfirmationDirectoryRequest, validateManualConfirmationDirectory,
  readManualConfirmationDirectory, readManualOrderConfirmation,
  validateManualOrderConfirmationLookup,
  requestManualOrderPreviewConfirmation, manualOrderPreviewSummaryText, MANUAL_ORDER_UNKNOWN_MESSAGE,
  testAndSaveFirstModelSetup, fetchAccountResearchStatus, startAccountResearch, listProviderModels,
  resolveSandboxSymbol, updateSandboxWatchlist, saveLocalSandboxTeamConfig, MODEL_CAPABILITIES_CHANGED_KEY,
} from '../api.js';
import { esc, known, money, num, reasonText, notes, emptyState, tile, when, marketErrorText } from '../terminal/format.js';
import { dailyListingGuidance } from '../terminal/daily-listing-guidance.js';
import { dailySourceGuidance } from '../terminal/daily-source-guidance.js';
import { personalResearchControlFor } from '../terminal/runtime-status.js';
import { getState, isWorkbenchDisconnected, mutate, refresh, subscribe } from '../terminal/store.js';
import { captureDraft, restoreDraft, shouldDeferBackgroundRender } from '../terminal/draft.js';
import { loadRiskPolicy, previewRiskPolicy, confirmRiskPolicy, acknowledgeLock, releaseLock, riskPolicyDraftScope, riskPendingFingerprint } from '../terminal/risk_store.js';
import { notice } from '../components.js';
import { renderRiskWorkspace, renderRiskApprovalPreview, RULE_DEFINITIONS, validateRuleValue } from './risk.js';
import { renderEventStream, wireEventStream } from './event_stream.js';
import { fetchEvents, appendPage, LIMIT_DEFAULT } from '../terminal/event_stream_store.js';
import { currentCommandKey, readRetryCommandKey, retryCommandKey, completeCommandIntent } from '../terminal/command.js';
import { closeBatchPanel, closeBatchResultMarkup } from '../terminal/close-batch.js';
import { canonicalPaperInstrumentId, orderTicket } from './ledger.js';
import {
  renderLocalSandboxKpiMetrics,
  renderLocalSandboxControlBanner,
  renderSandboxStatusControl,
  renderLocalSandboxTradingPanel,
  renderLocalSandboxResearchAddon,
  setLocalSandboxMarketContext,
  getLocalSandboxMarketContext,
  setLocalSandboxAvailableModels,
  renderSandboxWatchlistCapsule,
  renderSandboxRoleSettingsEntry,
  selectSandboxWatchlistSymbol,
  setSandboxChatOptionsProvider,
  setSandboxDisplayPreferencesHandler,
  getSandboxChatMode,
  isSandboxTeamBusy,
  renderSandboxMultiAgentModeBar,
  renderSandboxMultiAgentStream,
  executeSandboxUnifiedChat,
} from './local-sandbox.js';
import { renderAllMarketResearchOutcome, renderResearchFollowup } from './research-outcome.js';
import { PAPER_RESEARCH_STRATEGIES, paperStrategyObservation, paperStrategyReceipt } from './paper-research-strategy.js';
import { getActivity } from '../terminal/activity-store.js';
import { renderOptimization, readHomePaperFeedbackSources } from './optimization.js';
import { renderPaperPresetControl, renderStrategyDraftEditor } from './strategy.js';
import {
  createHomeSourceSelector, createHomeChatSourceSnapshot, homeChatSourceOptions,
  renderHomeSourceSelector, renderHomeAttachedSources, renderHomeAttachedPluginSources,
} from '../home-sources.js';
import { renderTickflowDailyPanel, wireTickflowDailyPanel } from './tickflow-daily.js';

const HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS = 120_000;
const homeManualConfirmationRecoveryInFlight = new Set();
const homeManualConfirmationRecoveryLoaded = new Set();
let paperStartView = { epoch: 0, key: '', offer: null };
let paperStartIntent = null;
let paperStartMessage = '';

let selectedSymbol = '';
let selectedInterval = '1d';
let selectedMarketProviderId = '';
// Unlocked charts use the existing display-only automatic quote route.
let paperMarketAuto = true;
let selectedIfindChart = null;
let paperMarketApproval = null;
let paperChartViewRevision = 0;
const PAPER_USER_UAT_TASKS = Object.freeze([
  { id: 'START', label: '启动模拟盘', help: '首次试用请使用首页原有“启动模拟盘”按钮；已在运行时无需暂停后重启。' },
  { id: 'EXPLAIN_ROUND', label: '查看并理解一次研究轮', help: '查看本次体验期间保存的一次研究结果。' },
  { id: 'VIEW_ORDERS', label: '查看当前订单', help: '打开订单页，再返回此处核对刚才看到的订单。' },
  { id: 'PAUSE_OR_EMERGENCY', label: '暂停或紧急停止', help: '使用首页原有暂停或紧急停止按钮。' },
  { id: 'RESUME', label: '恢复模拟运行', help: '使用首页原有恢复按钮。' },
  { id: 'REVIEW', label: '查看一份复盘报告', help: '打开一份复盘报告后再回来核对。' },
]);
const PAPER_USER_UAT_OUTCOME_LABELS = Object.freeze({
  COMPLETED: '已完成', BLOCKED: '遇到阻碍', NEEDS_GUIDANCE: '需要指引',
});
const PAPER_USER_UAT_BLOCKER_LABELS = Object.freeze({
  SAME_CANDIDATE_TECHNICAL_ACCEPTANCE_NOT_ESTABLISHED: '当前版本的技术验收尚未完成。',
  NATURAL_DAY_OBSERVATION_NOT_ESTABLISHED: '当前绑定的完整自然日观察覆盖尚未建立。',
  FORMAL_FIVE_DAY_ACCEPTANCE_WINDOW_NOT_ESTABLISHED: '技术验收完成后的正式五日观察窗口尚未建立；此前覆盖不能补算。',
  FIVE_COMPLETE_NATURAL_TRADING_DAYS_NOT_ESTABLISHED: '还没有五个完整自然交易日的观察记录。',
  PAPER_USER_UAT_SESSION_PENDING_FIRST_START: '请先使用原有启动按钮完成首次启动，再核对启动体验。',
  PAPER_USER_UAT_PAPER_SESSION_NOT_OPEN: '当前模拟盘会话未打开，无法读取其观察记录。',
  PAPER_USER_UAT_CANDIDATE_CONTEXT_REQUIRED: '请先核对当前安装版本，再读取当前绑定的观察记录。',
  CURRENT_CANDIDATE_CHANGED_OR_NOT_ESTABLISHED: '当前安装候选与已核对版本不一致，请重新核对。',
  PAPER_USER_UAT_CONTEXT_CHANGED: '账户或配置身份已变化；旧记录只能作为历史查看。',
  PAPER_USER_UAT_FINAL_TOKEN_STALE: '候选、复核、观察日或体验记录已有变化，请重新读取验收状态。',
  PAPER_USER_UAT_FINAL_TOKEN_UNKNOWN_OR_EVICTED: '接受凭据已过期，请重新读取验收状态。',
  PAPER_USER_UAT_FINAL_TIME_NOT_AFTER_EVIDENCE: '可信记录时间尚未晚于全部复核和观察证据。',
});
const PAPER_USER_UAT_OBSERVATION_STATUS_LABELS = Object.freeze({
  COVERAGE_ESTABLISHED: '已记录完整观察覆盖（仅覆盖）',
  INCOMPLETE: '观察记录不完整',
  NOT_READY: '当前观察状态未就绪',
});
const PAPER_USER_UAT_OBSERVATION_REASON_LABELS = Object.freeze({
  OBSERVATION_START_MISSING_OR_DUPLICATED: '缺少唯一的交易日开始边界。',
  DAY_END_MISSING_OR_DUPLICATED: '缺少唯一的交易日结束边界。',
  OBSERVATION_STARTED_AFTER_MARKET_OPEN: '开始观察晚于市场开盘。',
  OBSERVATION_ENDED_BEFORE_FINAL_DEADLINE: '结束观察早于市场或最后计划任务的截止时间。',
  OBSERVATION_GAP_OVER_MAXIMUM: '可信观察间隔超过 120 秒规则上限。',
  SCHEDULER_OBSERVATION_GAP_OVER_MAXIMUM: 'Scheduler 时钟事件间隔超过 120 秒规则上限。',
  TRUSTED_CLOCK_OBSERVATION_MISSING: '缺少可信时钟上下界。',
  TRUSTED_CLOCK_SOURCE_CHANGED_DURING_WINDOW: '观察期间可信时钟来源发生变化。',
  SCHEDULER_NOT_CONTINUOUSLY_ACTIVE: '观察期间 Scheduler 未保持活动。',
  SCHEDULER_PAUSED_OR_STOPPED_DURING_WINDOW: '观察期间发生暂停或停止。',
  STARTED_TASK_NOT_TERMINAL: '有已开始任务尚未进入终态。',
  STARTED_TASK_INTERRUPTED_WITHOUT_TERMINAL_TIME: '已开始任务中断且缺少终态时间。',
  STARTED_TASK_TERMINAL_TIME_MISSING: '任务终态缺少可信结束时间。',
  PROCESS_RESTART_OR_IDENTITY_CHANGE_DURING_DAY: '交易日观察跨进程重启或身份变化。',
  OBSERVATION_IDENTITY_CHANGED: '观察期间账户、配置或策略身份发生变化。',
  INSTALLED_CANDIDATE_CHANGED: '记录来自不同安装候选。',
  INSTALLATION_INSTANCE_CHANGED: '记录来自不同安装实例。',
  EFFECTIVE_STRATEGY_CHANGED_DURING_WINDOW: '观察期间有效策略发生变化。',
  BOUND_SOURCE_CHANGED_DURING_WINDOW: '观察期间绑定的日历来源发生变化。',
  CONFIGURED_CALENDAR_NOT_MATCHED_TO_SOURCE_CACHE: '配置交易日未与受保护日历缓存匹配。',
  CALENDAR_COVERAGE_MISSING_FOR_DAY: '日历来源未覆盖该交易日。',
  SCHEDULE_MANIFEST_CHANGED: '观察期间调度清单发生变化。',
  SCHEDULER_CLOCK_EVENT_NOT_LINKED: '缺少关联的 Scheduler 时钟事件。',
  SCHEDULER_CLOCK_REGRESSION: 'Scheduler 时钟事件出现回退。',
  SCHEDULER_SEGMENT_CURSOR_GAP: 'Scheduler 事件区间游标存在缺口。',
  SCHEDULER_TASK_EVENT_INVALID: 'Scheduler 任务事件无法核验。',
  SESSION_OBSERVATION_EVIDENCE_UNAVAILABLE: 'Session 观察证据不可读。',
  SESSION_OBSERVATION_EVIDENCE_INVALID: 'Session 观察证据完整性校验失败。',
  SOURCE_VERIFIED_CALENDAR_NOT_READY: '受保护交易日历来源尚未就绪。',
  SCHEDULE_NOT_READY: '当前交易日调度配置不可用。',
  NO_BOUND_NATURAL_DAY_OBSERVATIONS: '当前身份下没有可核对的自然日边界。',
});
const paperUserUat = {
  candidate: null, records: null, readiness: null,
  finalAcceptanceToken: null, finalAcceptance: null,
  options: new Map(), selected: new Map(), outcomes: new Map(), notes: new Map(),
  busy: false, message: '', technicalDetail: '', scope: null, requestSequence: 0,
};

function paperUserUatScope(state) {
  const accountId = state?.account_setup?.account?.account_id
    || state?.runtime?.ledger?.account_id || '';
  const configurationDigest = state?.account_configuration?.digest
    || state?.account_configuration?.configuration?.digest
    || state?.application?.configuration_digest || '';
  const profileId = state?.profile?.profile_id || state?.profile_id
    || state?.profile_restore?.profile_id || '';
  return JSON.stringify([accountId, configurationDigest, profileId]);
}

function syncPaperUserUatScope(state) {
  const next = paperUserUatScope(state);
  if (paperUserUat.scope === null) {
    paperUserUat.scope = next;
    return;
  }
  if (paperUserUat.scope === next) return;
  paperUserUat.scope = next;
  paperUserUat.candidate = null;
  paperUserUat.records = null;
  paperUserUat.readiness = null;
  paperUserUat.finalAcceptanceToken = null;
  paperUserUat.finalAcceptance = null;
  paperUserUat.options.clear();
  paperUserUat.selected.clear();
  paperUserUat.outcomes.clear();
  paperUserUat.notes.clear();
  paperUserUat.requestSequence += 1;
  paperUserUat.busy = false;
  paperUserUat.message = '账户设置或当前版本已变化，请重新核对版本和体验。';
  paperUserUat.technicalDetail = 'UAT_CONTEXT_CHANGED';
}

function beginPaperUserUatRequest() {
  syncPaperUserUatScope(getState() || {});
  paperUserUat.requestSequence += 1;
  return {scope: paperUserUat.scope, sequence: paperUserUat.requestSequence, epoch: homeScopeEpoch};
}

function isCurrentPaperUserUatRequest(request) {
  syncPaperUserUatScope(getState() || {});
  return Boolean(request && request.scope === paperUserUat.scope
    && request.sequence === paperUserUat.requestSequence && request.epoch === homeScopeEpoch);
}

function paperUserUatShortDigest(value) {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value)
    ? value.slice(0, 12) : '未建立';
}

function paperUserUatRecordsMarkup(records) {
  if (!records) return '<p class="field-hint">点击“读取试用记录”后查看已保存的体验结果。</p>';
  const current = records.current?.task_confirmations || [];
  const history = records.history?.task_confirmations || [];
  const taskLabel = id => PAPER_USER_UAT_TASKS.find(item => item.id === id)?.label || '其他体验';
  const row = item => `<li><strong>${esc(taskLabel(item.task_id))}</strong> · ${esc(PAPER_USER_UAT_OUTCOME_LABELS[item.outcome] || '已记录')}${item.user_note ? `<p>${esc(item.user_note)}</p>` : ''}</li>`;
  const technicalRows = [...current, ...history].map(item => `<li>${esc(item.task_id)} · ${esc(item.attempt_id)} · ${esc(item.record_key)}</li>`).join('');
  return `${current.length ? `<p><strong>当前版本的体验</strong></p><ul>${current.map(row).join('')}</ul>` : '<p>当前版本还没有已记录的体验。</p>'}
    ${history.length ? `<details><summary>历史记录（${history.length}）</summary><ul>${history.map(row).join('')}</ul></details>` : ''}
    <details><summary>技术详情</summary><p>Session 完整性：${esc(records.integrity?.session_chain || '未知')}；记录性质：${esc(records.assessment || 'USER_REPORTED_ONLY')}。</p><ul>${technicalRows}</ul></details>`;
}

function paperUserUatFriendlyError(error) {
  const rawCode = error?.body?.error || error?.code || error?.message || 'UNKNOWN';
  const code = typeof rawCode === 'string' && /^[A-Z][A-Z0-9_]{0,95}$/.test(rawCode)
    ? rawCode : 'UNKNOWN';
  const messages = {
    INSTALL_IDENTITY_NOT_FROZEN: '当前运行环境不是已安装版本，请从已安装程序打开后再核对。',
    PAPER_USER_UAT_PAPER_SESSION_NOT_OPEN: '请先使用首页原有启动按钮打开模拟盘，再核对体验。',
    PAPER_USER_UAT_CANDIDATE_CONTEXT_REQUIRED: '请先核对当前版本。',
    PAPER_USER_UAT_CONTEXT_CHANGED: '账户或版本已变化，请重新核对。',
    PAPER_USER_UAT_EVIDENCE_STALE: '原始情况已有变化，请重新核对本次体验。',
    PAPER_USER_UAT_BLOCKER_COMPLETION_FORBIDDEN: '这项证据只支持记录“遇到阻碍”或“需要指引”。',
    PAPER_USER_UAT_EVIDENCE_TOKEN_UNKNOWN_OR_EVICTED: '核对结果已过期，请重新核对本次体验。',
  };
  return {message: messages[code] || '暂时无法核对，请查看技术详情。', detail: code};
}

function paperUserUatBlockerLabel(code) {
  return PAPER_USER_UAT_BLOCKER_LABELS[code]
    || PAPER_USER_UAT_OBSERVATION_REASON_LABELS[code]
    || `仍需处理：${code}`;
}

function paperUserUatObservationMarkup(progress, readiness) {
  const status = progress?.status;
  const statusText = PAPER_USER_UAT_OBSERVATION_STATUS_LABELS[status] || '观察状态尚未读取';
  const rawCount = progress?.complete_natural_trading_days;
  const completeDays = Number.isSafeInteger(rawCount) && rawCount >= 0 ? rawCount : null;
  const requiredDays = Number.isSafeInteger(progress?.required_natural_trading_days)
    && progress.required_natural_trading_days > 0
    ? progress.required_natural_trading_days : 5;
  const countText = status === 'NOT_READY' || completeDays === null
    ? '当前不可核对' : `${Math.min(completeDays, requiredDays)}/${requiredDays}`;
  const days = Array.isArray(progress?.observation_days) ? progress.observation_days : [];
  const dayRows = days.map(day => {
    const reasons = Array.isArray(day?.reasons) ? day.reasons : [];
    const state = day?.status === 'COMPLETE' ? '完整观察' : '不完整';
    const detail = reasons.length
      ? `<ul>${reasons.map(code => `<li>${esc(paperUserUatBlockerLabel(code))}</li>`).join('')}</ul>`
      : '';
    return `<li><strong>${esc(day?.trading_day || '日期未知')}</strong> · ${state}${detail}</li>`;
  }).join('');
  const reasons = Array.isArray(progress?.reasons) ? progress.reasons : [];
  const reasonRows = reasons.length
    ? `<ul>${reasons.map(code => `<li>${esc(paperUserUatBlockerLabel(code))}</li>`).join('')}</ul>`
    : '';
  const formal = progress?.formal_acceptance_window;
  const eligible = readiness?.eligible_days === 'NOT_ESTABLISHED'
    ? '尚未建立（当前版本尚无可用工程复核；既有覆盖不能补算）'
    : `${readiness?.eligible_days ?? '未知'}/5 · ${formal?.status || 'NOT_ESTABLISHED'}`;
  const formalDays = Array.isArray(formal?.days) ? formal.days : [];
  const formalRows = formalDays.map(day => {
    const reasons = Array.isArray(day?.reasons) ? day.reasons : [];
    return `<li><strong>${esc(day?.trading_day || '日期未知')}</strong> · ${day?.status === 'COMPLETE' ? '正式观察完整' : '正式观察不完整'}${reasons.length ? `<ul>${reasons.map(code => `<li>${esc(paperUserUatBlockerLabel(code))}</li>`).join('')}</ul>` : ''}</li>`;
  }).join('');
  const technical = readiness?.technical_acceptance === 'REVIEWER_ATTESTED'
    ? '工程复核者人工记录（REVIEWER_ATTESTED）'
    : 'NOT_ESTABLISHED';
  return `<div class="paper-user-uat-observation"><p>自然日观察：${esc(statusText)}。</p>
    <p>已记录完整观察日：${esc(countText)}（只表示覆盖，不代表技术验收或正式资格）。</p>
    <p>同候选技术复核：${esc(technical)}；复核后的正式五日计入：${esc(eligible)}。</p>
    ${formalRows ? `<details><summary>正式观察日及缺项</summary><ul>${formalRows}</ul></details>` : ''}
    ${reasonRows}${dayRows ? `<ul>${dayRows}</ul>` : '<p class="field-hint">当前结果未包含可核对的交易日边界。</p>'}</div>`;
}

function paperUserUatCardMarkup(state) {
  if (!developerMode()) return '';
  syncPaperUserUatScope(state);
  const candidate = paperUserUat.candidate;
  const candidateStatus = candidate?.current_context === 'CANDIDATE_BOUND_SESSION_PENDING'
    ? '当前版本已核对。首次启动后，请回来核对本次启动结果。'
    : candidate?.status === 'IDENTITY_VERIFIED_ONLY'
      ? '当前版本已核对；最终验收尚未完成。'
      : '当前版本尚未核对。请从已安装程序打开模拟盘后，明确核对当前版本。';
  const candidateFacts = candidate?.candidate_fingerprint_sha256
    ? `<details><summary>技术详情</summary><p>当前版本摘要 ${paperUserUatShortDigest(candidate.candidate_fingerprint_sha256)} · 安装副本摘要 ${paperUserUatShortDigest(candidate.installation_instance_fingerprint_sha256)}</p></details>` : '';
  const taskRows = PAPER_USER_UAT_TASKS.map((task) => {
    const options = paperUserUat.options.get(task.id) || [];
    const selected = paperUserUat.selected.get(task.id);
    const allowed = Array.isArray(selected?.allowed_outcomes) ? selected.allowed_outcomes : null;
    const savedOutcome = paperUserUat.outcomes.get(task.id) || 'COMPLETED';
    const outcome = allowed && !allowed.includes(savedOutcome) ? allowed[0] : savedOutcome;
    const note = paperUserUat.notes.get(task.id) || '';
    const choices = options.length ? `<ul class="paper-user-uat-options">${options.map((item, index) => `<li><button type="button" class="btn btn-sm" data-paper-user-uat="select" data-task-id="${task.id}" data-option-index="${index}" ${selected === item ? 'aria-pressed="true"' : ''}>${esc(item.label || '本次可核对的内容')}</button></li>`).join('')}</ul>`
      : paperUserUat.options.has(task.id) ? '<p class="field-hint">本次没有可核对的记录。请按上方提示完成体验后再试；账户或版本变化后需重新核对。</p>'
        : '<p class="field-hint">点击“核对本次体验”后，选择与你刚才实际看到的内容相符的一项。</p>';
    const noteRequired = outcome !== 'COMPLETED' && !note.trim();
    return `<details class="paper-user-uat-task"><summary>${esc(task.label)}</summary><div class="card-b"><p>${esc(task.help)}</p>${choices}
      ${selected ? `<p class="field-hint">已选择：${esc(selected.label || '本次体验证据')}</p>` : ''}
      ${allowed && allowed.length < 3 ? '<p class="field-hint">当前只能记录遇到阻碍或需要指引；不能据此记录已完成。</p>' : ''}
      <label class="field">体验结果<select data-task-outcome="${task.id}"><option value="COMPLETED" ${outcome === 'COMPLETED' ? 'selected' : ''} ${allowed && !allowed.includes('COMPLETED') ? 'disabled' : ''}>已完成</option><option value="BLOCKED" ${outcome === 'BLOCKED' ? 'selected' : ''}>遇到阻碍</option><option value="NEEDS_GUIDANCE" ${outcome === 'NEEDS_GUIDANCE' ? 'selected' : ''}>需要指引</option></select></label>
      <label class="field">补充说明（遇到阻碍或需要指引时必填）<textarea data-task-note="${task.id}" maxlength="500">${esc(note)}</textarea></label>
      <div class="toolbar-inline"><button type="button" class="btn" data-paper-user-uat="options" data-task-id="${task.id}" ${paperUserUat.busy ? 'disabled' : ''}>核对本次体验</button><button type="button" class="btn btn-primary" data-paper-user-uat="confirm" data-task-id="${task.id}" ${!selected || noteRequired || paperUserUat.busy ? 'disabled' : ''}>记录体验</button></div></div></details>`;
  }).join('');
  const readiness = paperUserUat.readiness || paperUserUat.records?.readiness;
  const blockers = Array.isArray(readiness?.blockers) ? readiness.blockers : null;
  const progress = paperUserUat.records?.natural_day_observation;
  const accepted = paperUserUat.records?.final_acceptance?.status === 'ACCEPTED'
    || paperUserUat.finalAcceptance?.status === 'ACCEPTED';
  const blockerList = blockers ? `<ul>${blockers.map(code => `<li>${esc(paperUserUatBlockerLabel(code))}</li>`).join('')}</ul>` : '';
  return `<section class="card" id="paper-user-uat-card" aria-labelledby="paper-user-uat-title"><div class="card-h"><div><span class="eyebrow">模拟盘试用记录</span><h2 id="paper-user-uat-title">记录本次体验</h2><div class="sub">请先核对当前版本，再按提示完成体验并记录结果。</div></div></div><div class="card-b">
    <p role="status">${esc(paperUserUat.message || candidateStatus)}</p>${candidateFacts}
    <p class="field-hint">首次试用：完成账户设置与装配后，先核对当前版本，再点击首页原有“启动模拟盘”。启动后回来核对启动记录。已运行的模拟盘无需暂停后重新启动。</p>
    <div class="toolbar-inline"><button type="button" class="btn" data-paper-user-uat="inspect" ${paperUserUat.busy ? 'disabled' : ''}>核对当前版本</button><button type="button" class="btn" data-paper-user-uat="read" ${paperUserUat.busy ? 'disabled' : ''}>读取试用记录</button></div>
    <div class="paper-user-uat-tasks">${taskRows}</div>
    <section class="paper-user-uat-records"><h3>已记录的体验</h3>${paperUserUatRecordsMarkup(paperUserUat.records)}</section>
    <section class="paper-user-uat-final"><h3>最终验收</h3><p>${accepted ? '本人已明确提交最终接受记录；这不授予交易权限。' : '查看缺项只读；只有下方独立的明确接受按钮会提交 ACCEPT。'}</p>${paperUserUatObservationMarkup(progress, readiness)}${blockerList}<div class="toolbar-inline"><button type="button" class="btn" data-paper-user-uat="final" ${paperUserUat.busy ? 'disabled' : ''}>查看还需完成的事项</button>${!accepted && readiness?.status === 'READY' && paperUserUat.finalAcceptanceToken ? `<button type="button" class="btn btn-primary" data-paper-user-uat="accept" ${paperUserUat.busy ? 'disabled' : ''}>明确接受最终验收</button>` : ''}</div></section>
    ${paperUserUat.technicalDetail ? `<details><summary>技术详情</summary><pre>${esc(paperUserUat.technicalDetail)}</pre></details>` : ''}
  </div></section>`;
}

function refreshPaperUserUatCard() {
  const card = globalThis.document?.getElementById?.('paper-user-uat-card');
  if (card) card.outerHTML = paperUserUatCardMarkup(getState() || {});
}

export async function handlePaperUserUatClick(event) {
  const button = event?.target?.closest?.('[data-paper-user-uat]');
  if (!button) return false;
  syncPaperUserUatScope(getState() || {});
  if (paperUserUat.busy) return false;
  const action = button.getAttribute('data-paper-user-uat');
  const taskId = button.getAttribute('data-task-id');
  if (!['inspect', 'read', 'options', 'select', 'confirm', 'final', 'accept'].includes(action)) return false;
  event.preventDefault?.();
  const card = globalThis.document?.getElementById?.('paper-user-uat-card');
  if (action === 'select') {
    const index = Number(button.getAttribute('data-option-index'));
    const options = paperUserUat.options.get(taskId) || [];
    if (!Number.isInteger(index) || index < 0 || index >= options.length) return true;
    paperUserUat.selected.set(taskId, options[index]);
    const allowed = options[index]?.allowed_outcomes;
    if (Array.isArray(allowed) && !allowed.includes(paperUserUat.outcomes.get(taskId) || 'COMPLETED')) {
      paperUserUat.outcomes.set(taskId, allowed[0]);
    }
    paperUserUat.message = '已选择本次体验记录；请核对结果并明确保存。';
    refreshPaperUserUatCard();
    return true;
  }
  if (action === 'confirm') {
    const outcome = card?.querySelector?.(`[data-task-outcome="${taskId}"]`)?.value || 'COMPLETED';
    const userNote = card?.querySelector?.(`[data-task-note="${taskId}"]`)?.value || '';
    const selected = paperUserUat.selected.get(taskId);
    if (!selected) return true;
    if (selected.allowed_outcomes && !selected.allowed_outcomes.includes(outcome)) {
      paperUserUat.message = '当前证据不支持所选结果，请重新选择。';
      refreshPaperUserUatCard();
      return true;
    }
    if (outcome !== 'COMPLETED' && !userNote.trim()) {
      paperUserUat.message = '请填写遇到的阻碍或需要的指引。';
      refreshPaperUserUatCard();
      return true;
    }
    const request = beginPaperUserUatRequest();
    paperUserUat.busy = true;
    paperUserUat.message = '正在保存你的体验记录…';
    refreshPaperUserUatCard();
    try {
      await confirmPaperUserUatTask({ taskId, outcome, userNote, evidenceToken: selected.selection_token });
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.selected.delete(taskId);
      paperUserUat.options.delete(taskId);
      const records = await readPaperUserUatRecords();
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.records = records;
      paperUserUat.readiness = records?.readiness || null;
      paperUserUat.finalAcceptanceToken = records?.final_acceptance?.acceptance_token || null;
      paperUserUat.finalAcceptance = records?.final_acceptance || null;
      paperUserUat.message = '体验记录已保存。最终验收仍需当前版本技术验收和完整自然日观察。';
    } catch (error) {
      if (!isCurrentPaperUserUatRequest(request)) return true;
      const friendly = paperUserUatFriendlyError(error);
      paperUserUat.message = friendly.message;
      paperUserUat.technicalDetail = friendly.detail;
    } finally {
      if (isCurrentPaperUserUatRequest(request)) {
        paperUserUat.busy = false;
        refreshPaperUserUatCard();
      }
    }
    return true;
  }
  if (action === 'accept') {
    const token = paperUserUat.finalAcceptanceToken;
    if (typeof token !== 'string' || !token) return true;
    const request = beginPaperUserUatRequest();
    paperUserUat.busy = true;
    paperUserUat.message = '正在提交你明确确认的最终接受记录…';
    refreshPaperUserUatCard();
    try {
      const accepted = await requestPaperUserUatFinalAcceptance(token);
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.finalAcceptance = accepted;
      paperUserUat.finalAcceptanceToken = null;
      paperUserUat.message = accepted?.status === 'ACCEPTED'
        ? '你的最终接受记录已由原 Session 保存；这不会启用交易权限。'
        : '最终接受记录尚未确认保存。';
      const records = await readPaperUserUatRecords();
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.records = records;
      paperUserUat.readiness = records?.readiness || null;
      paperUserUat.finalAcceptance = records?.final_acceptance || accepted;
      paperUserUat.finalAcceptanceToken = records?.final_acceptance?.acceptance_token || null;
    } catch (error) {
      if (!isCurrentPaperUserUatRequest(request)) return true;
      const friendly = paperUserUatFriendlyError(error);
      paperUserUat.message = friendly.message;
      paperUserUat.technicalDetail = friendly.detail;
      paperUserUat.finalAcceptanceToken = null;
    } finally {
      if (isCurrentPaperUserUatRequest(request)) {
        paperUserUat.busy = false;
        refreshPaperUserUatCard();
      }
    }
    return true;
  }
  const request = beginPaperUserUatRequest();
  paperUserUat.busy = true;
  paperUserUat.message = action === 'inspect' ? '正在核对当前版本…' : '正在读取试用记录…';
  if (action === 'options') {
    paperUserUat.selected.delete(taskId);
    paperUserUat.options.delete(taskId);
    paperUserUat.message = '正在核对本次体验…';
  }
  refreshPaperUserUatCard();
  try {
    if (action === 'inspect') {
      const candidate = await inspectPaperUserUatCandidate();
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.candidate = candidate;
      paperUserUat.options.clear();
      paperUserUat.selected.clear();
      paperUserUat.records = null;
      paperUserUat.readiness = null;
      paperUserUat.finalAcceptanceToken = null;
      paperUserUat.finalAcceptance = null;
      paperUserUat.technicalDetail = (paperUserUat.candidate?.blockers || []).join('\n');
      paperUserUat.message = paperUserUat.candidate?.current_context === 'CANDIDATE_BOUND_SESSION_PENDING'
        ? '当前版本已核对。首次启动后，请回来核对启动体验。'
        : paperUserUat.candidate?.status === 'IDENTITY_VERIFIED_ONLY'
          ? '当前版本已核对；最终验收尚未完成。'
          : '当前版本尚未核对，请从已安装程序打开模拟盘后重试。';
    } else if (action === 'read') {
      const records = await readPaperUserUatRecords();
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.records = records;
      paperUserUat.readiness = records?.readiness || null;
      paperUserUat.finalAcceptanceToken = records?.final_acceptance?.acceptance_token || null;
      paperUserUat.finalAcceptance = records?.final_acceptance || null;
      paperUserUat.message = '已读取试用记录。';
    } else if (action === 'options') {
      const result = await paperUserUatEvidenceOptions(taskId);
      if (!isCurrentPaperUserUatRequest(request)) return true;
      const options = Array.isArray(result?.options) ? result.options : [];
      paperUserUat.options.set(taskId, options);
      paperUserUat.message = options.length
        ? '请选择与你刚才实际体验相符的一项。'
        : '暂时没有可供核对的记录；请按提示完成体验后再试。';
      paperUserUat.technicalDetail = (result?.blockers || []).join('\n');
    } else if (action === 'final') {
      const records = await readPaperUserUatRecords();
      if (!isCurrentPaperUserUatRequest(request)) return true;
      paperUserUat.records = records;
      paperUserUat.readiness = records?.readiness || null;
      paperUserUat.finalAcceptanceToken = records?.final_acceptance?.acceptance_token || null;
      paperUserUat.finalAcceptance = records?.final_acceptance || null;
      paperUserUat.message = '已按只读方式读取当前验收缺项；没有提交接受记录。';
      paperUserUat.technicalDetail = (paperUserUat.readiness?.blockers || []).join('\n');
    }
  } catch (error) {
    if (!isCurrentPaperUserUatRequest(request)) return true;
    const friendly = paperUserUatFriendlyError(error);
    paperUserUat.message = friendly.message;
    paperUserUat.technicalDetail = friendly.detail;
  } finally {
    if (isCurrentPaperUserUatRequest(request)) {
      paperUserUat.busy = false;
      refreshPaperUserUatCard();
    }
  }
  return true;
}

export function handlePaperUserUatFieldChange(event) {
  syncPaperUserUatScope(getState() || {});
  const field = event?.target;
  const outcomeTask = field?.getAttribute?.('data-task-outcome');
  const noteTask = field?.getAttribute?.('data-task-note');
  if (outcomeTask) {
    const selected = paperUserUat.selected.get(outcomeTask);
    if (Array.isArray(selected?.allowed_outcomes)
        && !selected.allowed_outcomes.includes(field.value)) {
      paperUserUat.outcomes.set(outcomeTask, selected.allowed_outcomes[0]);
      paperUserUat.message = '当前证据只支持记录遇到阻碍或需要指引。';
      refreshPaperUserUatCard();
      return true;
    }
    paperUserUat.outcomes.set(outcomeTask, field.value);
    return true;
  }
  if (noteTask) {
    paperUserUat.notes.set(noteTask, String(field.value || '').slice(0, 500));
    return true;
  }
  return false;
}

if (typeof globalThis.document?.addEventListener === 'function') {
  globalThis.document.addEventListener('click', (event) => { void handlePaperUserUatClick(event); });
  globalThis.document.addEventListener('input', handlePaperUserUatFieldChange);
  globalThis.document.addEventListener('change', handlePaperUserUatFieldChange);
}
const INTERVALS = {
  '1d': '日 K', 'timeshare': '分时', '1m': '1 分', '1w': '周 K', '1mo': '月 K', '5m': '5 分', '15m': '15 分', '30m': '30 分', '60m': '60 分',
};
const INTRADAY_UI_INTERVALS = new Set(['timeshare', '1m', '5m', '15m', '30m', '60m']);
let marketAutoRefreshEnabled = true;
let marketAutoRefreshTimer = null;
let marketAutoRefreshVisibilityBound = false;

export function isAshareAutoRefreshWindow(now = new Date()) {
  try {
    const parts = new Intl.DateTimeFormat('en-GB', {
      timeZone: 'Asia/Shanghai',
      weekday: 'short',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(now);
    const weekday = parts.find((p) => p.type === 'weekday')?.value || '';
    if (weekday === 'Sat' || weekday === 'Sun') return false;
    const hour = Number(parts.find((p) => p.type === 'hour')?.value);
    const minute = Number(parts.find((p) => p.type === 'minute')?.value);
    if (!Number.isFinite(hour) || !Number.isFinite(minute)) return false;
    const total = hour * 60 + minute;
    return (total >= 9 * 60 + 15 && total <= 11 * 60 + 30)
      || (total >= 13 * 60 && total <= 15 * 60 + 5);
  } catch {
    return false;
  }
}

function stopMarketAutoRefresh() {
  if (marketAutoRefreshTimer !== null) {
    globalThis.clearInterval?.(marketAutoRefreshTimer);
    marketAutoRefreshTimer = null;
  }
}

function maybeTickMarketAutoRefresh() {
  if (!marketAutoRefreshEnabled || !INTRADAY_UI_INTERVALS.has(selectedInterval)) return;
  if (typeof document === 'undefined' || document.hidden || document.visibilityState === 'hidden') return;
  if (!isAshareAutoRefreshWindow()) return;
  const panel = document.querySelector?.('[data-home-market-panel]');
  if (!panel || marketInFlight || !selectedSymbol) return;
  const state = getState();
  if (!state) return;
  const providerId = homeChartProvider(state, selectedSymbol, selectedInterval);
  if (providerId === 'IFIND' || providerId === 'IFIND_LOCAL') return;
  void readMarket(selectedSymbol, selectedInterval, providerId, { manual: false }).then((completed) => {
    if (completed && !completed.superseded) {
      void repaintMarketPanelForProvider(panel, false, completed);
    }
  });
}

function syncMarketAutoRefreshTimer() {
  stopMarketAutoRefresh();
  if (typeof document === 'undefined' || typeof globalThis.setInterval !== 'function') return;
  if (!marketAutoRefreshEnabled || !INTRADAY_UI_INTERVALS.has(selectedInterval)) return;
  marketAutoRefreshTimer = globalThis.setInterval(maybeTickMarketAutoRefresh, 15_000);
  marketAutoRefreshTimer?.unref?.();
  if (!marketAutoRefreshVisibilityBound) {
    marketAutoRefreshVisibilityBound = true;
    document.addEventListener?.('visibilitychange', () => {
      if (!document.hidden) maybeTickMarketAutoRefresh();
    });
  }
}
const HOME_CHAT_INTENT = 'home-chat';
const HOME_CHAT_SENSITIVE_TEXT = /(?:bearer\s+\S+|(?:api[_ -]?key|password|secret|token)\s*[:=]\s*\S+|sk-[A-Za-z0-9_-]{16,})/i;
const MANUAL_PREVIEW_DEFINITIVE_REFUSALS = new Set([
  'MANUAL_PREVIEW_OWNER_NOT_READY', 'MANUAL_ORDER_PREVIEW_NOT_READY',
  'MANUAL_ORDER_PREVIEW_REQUEST_INVALID', 'MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID',
  'MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT', 'MANUAL_ORDER_PREVIEW_STALE',
  'MANUAL_ORDER_PREVIEW_EXPIRED', 'MANUAL_ORDER_PREVIEW_INVALIDATED',
]);
let homeChatMessageDraft = '';
let homeChatContextOptions = {context_mode: 'message_only', history_limit: 0};
let homeWatchlistProposal = null;
let homeWatchlistNotice = '';
let homeWatchlistSequence = 0;
let homeWatchlistSaving = false;
let homePersonalOptions = null;
let homeModelCapabilitiesSignal = null;
let homeModelCapabilitiesStale = false;
let homePersonalModel = '';
let sandboxModelSave = null;
let sandboxResearchSettings = null;
let sandboxModelWrite = Promise.resolve();
// These topics need the account controller's advisory path. The server still owns order parsing.
const HOME_ACCOUNT_SETTINGS_HINT = new RegExp([
  '(?:风险|风控)(?:限额|限制|上限|额度|配置|设置|建议)',
  '(?:调整|修改|提高|放宽|降低|收紧).{0,6}(?:风险|风控|仓位)',
  '单只仓位|总仓位|最大持仓|每日亏损|当日亏损|最大回撤',
  '(?:调整|修改|替换|更换|优化).{0,8}(?:策略|股票池|自选)',
  '(?:恢复|暂停|停止)(?:自动|团队|模拟|运行)',
].join('|'), 'u');
let cloudChatPermission = '';
let homeRiskActionResult = null;
let homePersonalReasoning = '';
let homeManualReasoning = false;
let homeContextTokens = null;
let homePersonalLoading = false;
let homeOverrideIdentity = '';
let homeModelProbe = null;
let homePersonalBusy = false;
const homePersonalPendingByThread = new Map();
let homePersonalNotice = '';
let homeStatelessPersonalTurns = [];
let homeChatTurnFallback = null;
let homeChatServerDispatch = null;
let homeChatNotice = null;
let homeChatUnknownMessage = null;
let homeChatRetrySnapshot = null;
let activeHomeChatSend = null;
let homeChatSendSequence = 0;
let homeProposalDraft = null;
let homeOrderNotice = null;
let homeStrategyFeedbackOpen = false;

function dailyListingNoticeText(code, text) {
  const guidance = dailyListingGuidance(code);
  return guidance ? `${text}\n${guidance}` : text;
}
let homePendingConfirmation = null;
let homePendingPreview = null;
let homeConversationBusy = false;
let homeScopeAccount = null;
let homeThreads = null;
let homeScopeEpoch = 0;
const homeAccountDrafts = new Map();
const homeConversationRoots = new WeakMap();
let activeHomeConversationRoot = null;
let homeChatExpanded = true;
let homeChatScrollTop = 0;
let homeChatFollowLatest = true;
let homeIfindQuote = { symbol: '', initialized: false, response: null, error: '', busy: false };
let homeIfindQuoteSequence = 0;
let homeIfindQuoteController = null;
let homeIfindQuoteRoot = null;
let homeIfindQuoteCleanup = null;
let homeIfindQuoteConfigurationContext = null;
let homeIfindSecuritySearch = {query:'',response:null,error:'',busy:false,selected:null};
let homeIfindSecuritySequence = 0;
let homeIfindSecurityController = null;
let homeResearchRequest = null;
let homeResearchRequestSequence = 0;
const homeSourceSelector = createHomeSourceSelector({
  listSources: (payload, options) => post('/api/workbench/mcp_list_sources', payload, options),
  listPluginSources: (payload, options) => post('/api/workbench/data_plugin_list_sources', payload, options),
});
let loadedHomeRiskRecommendation = null;
const MARKET_SOURCES = [
  { id: '', label: '自动（已验证平安证券优先 · 分钟盘用公开源）', dailyOnly: false },
  { id: 'PINGAN_SKILL', label: '平安证券 AI Skill · 实时快照 / 日线', dailyOnly: false },
  { id: 'IFIND', label: '同花顺 iFinD · 日线 / 一分钟', dailyOnly: false },
  { id: 'IFIND_LOCAL', label: '同花顺 iFinD · 已保存日线', dailyOnly: true },
  { id: 'EFINANCE', label: 'EFinance · Eastmoney（日线 / 分钟）', dailyOnly: false },
  { id: 'AKSHARE', label: 'AKShare · 腾讯日线 / 新浪分钟', dailyOnly: false },
  { id: 'BAOSTOCK', label: 'BaoStock · 历史日线', dailyOnly: true },
  { id: 'YAHOO_FINANCE', label: 'Yahoo Finance · 日线（上游标记延迟 30 分钟）', dailyOnly: true },
  { id: 'HITHINK_FINANCE_API', label: 'HiThink / Fuyao · 历史日线', dailyOnly: true },
];
const MARKET_SOURCE_BY_ID = new Map(MARKET_SOURCES.map((source) => [source.id, source]));
const DAILY_ONLY_MARKET_SOURCES = new Set(MARKET_SOURCES.filter((source) => source.dailyOnly).map((source) => source.id));

function allMarketMode(state) {
  return state.account_configuration?.configuration?.universe_mode === 'ALL_MARKET'
    && state.account_configuration?.configuration?.research_mode === 'LAYERED';
}

function latestResearchScope(state) {
  const outcome = state.scheduler?.last_task?.outcome;
  const scope = outcome?.research_scope;
  return scope && typeof scope === 'object' && !Array.isArray(scope)
    && scope.schema === 'AQN-ALL-MARKET-RESEARCH-SCOPE/1' ? scope : null;
}

function safeScopeSymbols(value, limit) {
  return Array.isArray(value) && value.length <= limit
    ? value.filter((symbol) => typeof symbol === 'string' && /^\d{6}\.(SH|SZ|BJ)$/.test(symbol))
    : [];
}

function symbolsFor(state) {
  const configured = state.account_configuration?.configuration?.symbols;
  const held = ledgerRows(visibleLedger(state)).holdings.map((item) => item.instrument_id || item.symbol).filter(Boolean);
  const scope = allMarketMode(state) ? latestResearchScope(state) : null;
  const primary = allMarketMode(state)
    ? (scope
      ? [...safeScopeSymbols(scope.candidate_symbols, 128), ...safeScopeSymbols(scope.selected_symbols, 8)]
      : [])
    : (Array.isArray(configured) ? configured : []);
  return [...new Set([...primary, ...held].map((value) => {
    const text = String(value).toUpperCase();
    const cn = text.match(/^CN\.(SH|SZ|BJ)\.(\d{6})$/);
    return cn ? `${cn[2]}.${cn[1]}` : text;
  }))].filter((value) => /^\d{6}\.(SH|SZ|BJ)$/.test(value));
}

let updatedChartWatchlist;
let updatedChartSelectedSymbol;
function publicChartSymbol(value) {
  const symbol = String(value || '').trim().toUpperCase();
  return /^(?:(?:60[0135]|68[89])\d{3}\.SH|(?:00[0123]|30[01])\d{3}\.SZ)$/.test(symbol) ? symbol : '';
}

function chartWatchlist() {
  const saved = updatedChartWatchlist ?? globalThis.window?.__AQN_DISPLAY_PREFERENCES?.chart_watchlist;
  return Array.isArray(saved) ? [...new Set(saved.map(publicChartSymbol).filter(Boolean))].slice(0, 16) : [];
}

let chartWatchlistSaves = Promise.resolve();
function savePaperDisplaySelection(payload) {
  const save = chartWatchlistSaves.then(async () => {
    const receipt = await post('/api/display-preferences', payload);
    if (!Array.isArray(receipt?.chart_watchlist)) throw new Error('DISPLAY_WATCHLIST_RECEIPT_MISSING');
    syncPaperChartPreferences(receipt);
    return receipt;
  });
  chartWatchlistSaves = save.catch(() => {});
  return save;
}

export async function setPaperChartWatchlistSymbol(value, present, expectedWatchlist) {
  const symbol = publicChartSymbol(value);
  if (!isPaperHome() || !symbol || typeof present !== 'boolean') return false;
  const save = chartWatchlistSaves.then(async () => {
    if (present && chartWatchlist().length >= 16 && !chartWatchlist().includes(symbol)) return false;
    const payload = {watchlist_symbol:symbol, watchlist_present:present};
    if (expectedWatchlist !== undefined) payload.expected_watchlist = expectedWatchlist;
    const receipt = await post('/api/display-preferences', payload);
    syncPaperChartPreferences(receipt);
    if (!Array.isArray(receipt?.chart_watchlist)) throw new Error('DISPLAY_WATCHLIST_RECEIPT_MISSING');
    invalidateMarketRequest();
    return true;
  });
  chartWatchlistSaves = save.catch(() => {});
  return save;
}

let updatedCandidateSymbols;
function syncPaperChartPreferences(receipt) {
  if (Array.isArray(receipt?.chart_watchlist)) {
    updatedChartWatchlist = receipt.chart_watchlist;
    updatedChartSelectedSymbol = publicChartSymbol(receipt.chart_selected_symbol);
    if (globalThis.window) {
      globalThis.window.__AQN_DISPLAY_PREFERENCES = {
        ...globalThis.window.__AQN_DISPLAY_PREFERENCES,
        chart_watchlist: updatedChartWatchlist,
        chart_selected_symbol: updatedChartSelectedSymbol,
      };
    }
  }
  if (Array.isArray(receipt?.candidate_symbols)) {
    updatedCandidateSymbols = receipt.candidate_symbols;
    globalThis.window.__AQN_DISPLAY_PREFERENCES = {
      ...globalThis.window.__AQN_DISPLAY_PREFERENCES, candidate_symbols:receipt.candidate_symbols,
    };
  }
}

function sandboxWatchlistAdditions(result) {
  if (Array.isArray(result?.sub_results)) return result.sub_results.flatMap(sandboxWatchlistAdditions);
  if (result?.action_receipt) return sandboxWatchlistAdditions(result.action_receipt);
  if (Array.isArray(result?.watchlist_focus_symbols)) return result.watchlist_focus_symbols.map(homeSymbolFor).filter(Boolean);
  return result?.kind === 'ACTION_RECEIPT' && !result.undone_at
    && result.action_kind === 'WATCHLIST_ADDED' && Array.isArray(result.symbols)
    ? result.symbols.map(homeSymbolFor).filter(Boolean) : [];
}

function syncSandboxChartPreferences(receipt, result, dispatchSymbol) {
  if (Array.isArray(receipt?.chart_watchlist)) {
    const previous = chartWatchlist();
    syncPaperChartPreferences(receipt);
    if (previous.length !== receipt.chart_watchlist.length
        || previous.some((symbol, index) => symbol !== receipt.chart_watchlist[index])) {
      invalidateMarketRequest();
    }
  }
  if (dispatchSymbol === undefined || dispatchSymbol !== selectedSymbol || !isActivePaperHome()) return;
  const state = getState();
  const added = [...new Set(sandboxWatchlistAdditions(result))];
  if (added.length && state?.local_sandbox?.enabled === true) {
    selectSandboxChartSymbol(state, added[0]);
  }
}

setSandboxDisplayPreferencesHandler(syncSandboxChartPreferences);

async function savePaperCandidatePool(before, after) {
  const receipt = await post('/api/display-preferences', {
    candidate_symbols: after, expected_candidate_symbols: before,
  });
  syncPaperChartPreferences(receipt);
  return receipt;
}

function candidateSymbols() {
  return updatedCandidateSymbols ?? globalThis.window?.__AQN_DISPLAY_PREFERENCES?.candidate_symbols ?? [];
}

let candidatePoolPreview = null;
let stockPoolAddition = null;
let sandboxChartCandidates = null;
let sandboxChartAddBusy = false;
function chartSymbolsFor(state) {
  const local = sandboxWatchlistSymbols(state);
  return [...new Set([...(paperHomeReadAccount(state) ? symbolsFor(state) : []), ...chartWatchlist(), ...local])];
}

function sandboxWatchlistSymbols(state) {
  if (state?.local_sandbox?.enabled !== true) return [];
  const items = state.local_sandbox.multi_agent?.watchlist_items;
  const rows = Array.isArray(items) ? items : Object.values(items || {});
  return rows.map(row => homeSymbolFor(row?.symbol)).filter(Boolean);
}

let pendingSandboxChartSelection;

function sandboxChartSelectionKey(state) {
  const account = state?.local_sandbox;
  return account?.enabled === true && account.account_id
    ? `aqn.sandbox.chart-symbol.${account.account_id}` : '';
}

function savedSandboxChartSelection(state) {
  const key = sandboxChartSelectionKey(state);
  if (!key) return '';
  try {
    return homeSymbolFor(globalThis.window?.sessionStorage?.getItem(key));
  } catch {
    return '';
  }
}

function selectSandboxChartSymbol(state, symbol, { showStrategy = false } = {}) {
  const next = homeSymbolFor(symbol);
  if (!next) return;
  const key = sandboxChartSelectionKey(state);
  pendingSandboxChartSelection = { key, symbol: next };
  if (key) {
    try {
      globalThis.window?.sessionStorage?.setItem(key, next);
    } catch {
      // The in-page selection still works when browser storage is unavailable.
    }
  }
  if (!paperChartAccountKey(state) && state?.local_sandbox?.enabled !== true) selectHomeInterval('1d');
  const switched = next !== selectedSymbol;
  selectHomeSymbol(next);
  if (showStrategy) selectSandboxWatchlistSymbol(next, state.local_sandbox);
  if (switched && globalThis.document) {
    refreshSandboxTicketQuote(next, null);
    document.querySelector('[data-home-local-sandbox-panel] [data-act="sandbox-sync-quote"]')?.remove();
    const shortcut = document.querySelector('[data-sandbox-focused-strategy]');
    if (shortcut) {
      shortcut.dataset.homePrompt = `请结合 ${next} 近期量价与均线走势，制定建仓与止损策略`;
      shortcut.textContent = `制定 ${next} 策略`;
    }
  }
}

function paperAccountDiscussionSymbol(state, symbol) {
  return paperHomeReadAccount(state) && symbolsFor(state).includes(symbol) ? symbol : '';
}

export let eventPinnedSymbol = '';
export function selectHomeSymbol(symbol) {
  const next = homeSymbolFor(symbol);
  if (isPaperHome() && next === selectedSymbol && !eventPinnedSymbol && !selectedIfindChart) return;
  eventPinnedSymbol = '';
  selectedIfindChart = null;
  selectedSymbol = next;
  if (getState()?.local_sandbox?.enabled === true) setLocalSandboxMarketContext({ symbol: next });
  invalidateMarketRequest();
  if (isPaperHome()) syncPaperDiscussion(getState(), paperAccountDiscussionSymbol(getState(), next), {repaint:true});
}

export function selectHomeSandboxWatchlistButton(button) {
  const state = getState();
  const symbol = button.getAttribute('data-market-symbol');
  const panel = button.closest('[data-home-market-panel]');
  if (!panel || !button.hasAttribute('data-sandbox-chart-symbol') || state?.local_sandbox?.enabled !== true) return false;
  const previous = selectedSymbol;
  selectSandboxChartSymbol(state, symbol, { showStrategy: true });
  if (previous !== selectedSymbol) {
    const provider = homeChartProvider(state, selectedSymbol, selectedInterval);
    const pending = marketPanel(state, selectedSymbol, selectedInterval, null, null, false, provider, false, false, true);
    patchSandboxMarketPanel(panel, pending);
    panel.setAttribute('aria-busy', 'true');
    patchSandboxDockSelection(state);
    void repaintMarketPanelForProvider(panel, false, null, { keepWatchlist: true });
  } else if (state.local_sandbox.multi_agent?.symbol_strategies?.[symbol]) {
    patchSandboxDockSelection(state);
  }
  return true;
}
export function selectHomeInterval(interval) {
  if (!Object.hasOwn(INTERVALS, interval) || (isPaperHome() && interval === selectedInterval)) return;
  selectedInterval = interval;
  if (interval !== '1m') selectedIfindChart = null;
  invalidateMarketRequest();
  syncMarketAutoRefreshTimer();
}
export function selectHomeMarketProvider(providerId) {
  const normalized = String(providerId || '');
  if (!MARKET_SOURCE_BY_ID.has(normalized)) return false;
  if (isPaperHome()) {
    const state = getState();
    const {symbol, interval} = homeMarketStatusContext(state);
    const approval = normalized ? paperMarketSelectionKey(state, normalized) : null;
    const canUsePublicSource = normalized === 'AKSHARE' && publicDailyChartSource(state, symbol, interval);
    if (normalized && !approval && !canUsePublicSource) return false;
    if (!normalized && !paperAutoQuoteAllowed(state, symbol, interval)) return false;
    if (selectedMarketProviderId === normalized && paperMarketApproval === approval && paperMarketAuto === !normalized) return true;
    paperMarketAuto = !normalized;
    if (normalized !== 'IFIND') resetHomeIfindQuote();
    paperMarketApproval = approval;
  } else if (selectedMarketProviderId === normalized) return true;
  selectedMarketProviderId = normalized;
  if (normalized !== 'IFIND') selectedIfindChart = null;
  invalidateMarketRequest();
  return true;
}

// Race guard: a slow response for one symbol must never repaint the chart
// after the operator switched to another. Each fetch carries a token; only
// the newest one may commit. A same-key last-good payload is kept so a
// transient failure can be shown as stale data instead of an empty chart.
let marketRequestToken = 0;
let marketRequestController = null;
let marketInFlight = null;
let marketObservedContext = null;
let lastGoodMarket = null;
let lastGoodMarketKey = '';
let automaticMarket = null;
let savedDailyHistory = null;

function marketSourceLabel(providerId = selectedMarketProviderId) {
  return MARKET_SOURCE_BY_ID.get(providerId)?.label || '未知数据源';
}

function markMarketPanelPending(panel) {
  if (!panel) return;
  panel.setAttribute('aria-busy', 'true');
  const status = panel.querySelector('[data-market-source-status]');
  if (status) {
    status.textContent = `请求来源 ${marketSourceLabel()} · ${selectedSymbol || '未选择标的'} · ${INTERVALS[selectedInterval] || selectedInterval}；正在读取，返回来源与时间证据尚未确认。`;
  }
  const evidence = panel.querySelector('[data-market-evidence]');
  if (evidence) evidence.textContent = '正在读取本次响应；上一组来源、行情与时间证据已隐藏。';
  const body = panel.querySelector('[data-market-body]');
  if (body) body.textContent = `正在读取所选行情；${selectedSymbol || '未选择标的'} 的旧图表已隐藏。`;
}

function invalidateMarketRequest() {
  automaticMarket = null;
  marketRequestToken += 1;
  // Explicit invalidation hides the old chart immediately. Even if the
  // operator flips back before the response, let the shell repaint it.
  // Ordinary, unchanged workbench polling leaves the mounted crosshair alone.
  if (isPaperHome()) paperChartViewRevision += 1;
  marketRequestController?.abort();
  marketRequestController = null;
  marketInFlight = null;
  if (typeof document !== 'undefined') {
    markMarketPanelPending(document.querySelector?.('[data-home-market-panel]'));
  }
}

function marketIntervalSupported(providerId, interval) {
  const effective = interval === 'timeshare' ? '1m' : interval;
  if (providerId === 'IFIND') return effective === '1d' || effective === '1m';
  if (providerId === 'PINGAN_SKILL') return ['1d', '1w', '1mo'].includes(effective);
  if (providerId === 'EFINANCE') return effective !== '1m';
  if (DAILY_ONLY_MARKET_SOURCES.has(providerId)) return effective === '1d';
  return true;
}

function validIfindMarketIdentity(payload, symbol, interval, selection = null) {
  const data = payload?.data;
  const instrument = symbol.match(/^(\d{6})\.(SH|SZ|BJ)$/);
  if (!instrument || (instrument[2] === 'BJ' && !selection)) return false;
  if (selection && (!isHomeRecord(payload?.security)
      || payload.security.query !== selection.query || payload.security.name !== selection.name
      || payload.security.symbol !== symbol || payload.security.verification !== 'IFIND_GET_ENTITIES_RECHECKED')) return false;
  return payload?.symbol === symbol && payload.interval === interval
    && payload.instrument_id === `CN.${instrument[2]}.${instrument[1]}`
    && Array.isArray(payload.bars) && isHomeRecord(payload.quote)
    && (payload.bars.length
      ? payload.quote.last === payload.bars.at(-1)?.close && payload.quote.as_of === payload.bars.at(-1)?.time
      : payload.quote.last === null && payload.quote.as_of === null)
    && isHomeRecord(data) && data.provider_id === 'IFIND' && data.provider === 'IFIND'
    && data.source_key === 'IFIND' && data.display_only === true
    && data.execution_evidence === false && data.model_input_authorized === false
    && data.execution_authority === false && data.paper_data_eligible === false
    && payload.quote.price_basis === 'BAR_CLOSE' && payload.quote.previous_close === null
    && payload.quote.change === null && payload.quote.change_pct === null;
}

function homeIfindSourceRevision() {
  const source = getState()?.data_sources?.find?.(item => item?.provider_id === 'IFIND');
  const revision = source?.source_revision;
  return source?.source_revision_status === 'TRACKED' && typeof revision === 'string'
    && /^dsr_[a-f0-9]{32}$/.test(revision) && !source.configuration_error ? revision : null;
}

function marketConfigurationSignature() {
  const state = getState();
  // Only public configuration metadata; never inspect saved credential values.
  return JSON.stringify([state?.account_configuration?.configuration?.digest ?? null,
    isPaperHome() ? paperChartAccountKey(state) : null,
    (Array.isArray(state?.data_sources) ? state.data_sources : []).map(source => [
      source?.provider_id, source?.connection_mode, source?.configuration_error,
      source?.source_revision, source?.source_revision_status, source?.verified === true,
      source?.history_protocol, source?.history_protocols,
      Object.entries(source?.credential_configured || {}).map(([name, present]) => [name, present === true]),
    ])]);
}

// Actual Paper is an explicit launch mode, not a synonym for an offline
// preview or a synthetic validation session.
function isPaperHome() {
  return new URLSearchParams(globalThis.window?.location?.search || '').get('mode') === 'paper';
}

const chartTeamHash = () => globalThis.window?.location?.hash;
let chartTeamLayout = ['#/home-pro', '#/home-pro-sample'].includes(chartTeamHash());
let labeledSample = chartTeamHash() === '#/home-pro-sample';

function paperHomeReadAccount(state) {
  const runtimeLedger = scopedPaperLedger(state);
  if (runtimeLedger || !chartTeamLayout) return runtimeLedger;
  const account = state?.account_setup?.account;
  const config = state?.account_configuration?.configuration;
  return state?.stage === 'ACCOUNT_SETUP_NOT_READY' && state.runtime === null
    && state.validation === null && state.broker_enabled === false && state.live_enabled === false
    && state.application?.mode === 'PAPER' && state.application.broker_capability === false
    && state.application.live_capability === false && state.account_setup?.status === 'INITIALIZED'
    && typeof account?.account_id === 'string' && account.account_id.trim()
    && (!config || config.account_id === account.account_id) && !isCreditAccount(account) ? account : null;
}

function scopedPaperLedger(state) {
  const ledger = state?.runtime?.ledger_capability === true ? state.runtime.ledger : null;
  const accountId = state?.account_setup?.account?.account_id;
  return state?.validation === null && state.broker_enabled === false && state.live_enabled === false
    && state.application?.mode === 'PAPER' && state.application.broker_capability === false
    && state.application.live_capability === false && state.account_setup?.status === 'INITIALIZED'
    && isHomeRecord(ledger)
    && typeof accountId === 'string' && accountId.trim() && accountId === ledger.account_id
    && !isCreditAccount(ledger) ? ledger : null;
}

function paperChartAccountKey(state) {
  const ledger = paperHomeReadAccount(state);
  const config = state?.account_configuration?.configuration;
  const assembly = state?.account_assembly?.assembly;
  return ledger && (chartTeamLayout || (state.stage === 'ENGINEERING_VALIDATION'
    && state.runtime?.ledger_capability === true && state.readiness?.data === true))
    && ['READY', 'NOT_READY'].includes(state.application.status)
    && state.account_configuration?.status === 'CONFIGURED' && config?.account_id === ledger.account_id
    && typeof config.digest === 'string' && config.digest.trim()
    && state.account_assembly?.status === 'ASSEMBLED' && assembly?.account_id === ledger.account_id
    && assembly.configuration_digest === config.digest
    ? [ledger.account_id, config.digest] : null;
}

function paperMarketSource(state, providerId) {
  const rows = state?.data_sources;
  if (!Array.isArray(rows)) return null;
  const matches = rows.filter(source => source?.provider_id === providerId);
  return matches.length === 1 ? matches[0] : null;
}

function sandboxChartModeAllowed(state, symbol) {
  return Boolean(
    symbol
    && state?.local_sandbox?.enabled === true
    && state.validation === null
    && state.broker_enabled === false
    && state.live_enabled === false
    && state.application?.mode === 'PAPER'
    && state.application.broker_capability === false
    && state.application.live_capability === false
  );
}

function paperMarketSelectionKey(state, providerId) {
  const account = paperChartAccountKey(state)
    || (state?.local_sandbox?.enabled === true && state?.local_sandbox?.account_id
      ? ['sandbox', state.local_sandbox.account_id] : null);
  if (!account || !providerId || !MARKET_SOURCE_BY_ID.has(providerId)) return null;
  // Local iFinD history is rechecked separately against its saved receipts,
  // with no need for that account to supply online credentials.
  if (providerId === 'IFIND_LOCAL') return JSON.stringify([account, providerId]);
  const source = paperMarketSource(state, providerId);
  if (source?.display !== true || source.adapter_status !== 'RESEARCH_ADAPTER_READY'
    || source.configuration_error) return null;
  if (providerId === 'IFIND') {
    if (source.connection_mode !== 'http' || !Object.values(source.credential_configured || {}).some(flag => flag === true)) return null;
  } else if (typeof source.adapter_provider_id !== 'string' || !source.adapter_provider_id
    || typeof source.provider_contract_id !== 'string' || !source.provider_contract_id) return null;
  if (providerId === 'PINGAN_SKILL' && source.credential_configured?.api_key !== true) return null;
  if (providerId === 'HITHINK_FINANCE_API' && (state.hithink_transport?.status !== 'KEY_CONFIGURED'
      || state.hithink_transport?.key_configured !== true)) return null;
  // Bind a choice to the exact public owner/configuration and source contract.
  // Catalog rows prove only adapter availability, not an operator selection.
  return JSON.stringify([account, providerId, source.adapter_provider_id, source.provider_contract_id,
    source.connection_mode, source.auth_mode, source.source_revision, source.source_revision_status,
    source.history_protocol, Object.entries(source.credential_configured || {}).sort()]);
}

function publicDailyChartSource(state, symbol, interval) {
  if (interval !== '1d' || !publicChartSymbol(symbol) || !chartWatchlist().includes(symbol)
    || state?.stage !== 'ACCOUNT_SETUP_NOT_READY' || state.runtime !== null
    || state.validation !== null || state.broker_enabled !== false || state.live_enabled !== false
    || state.application?.mode !== 'PAPER' || state.application.broker_capability !== false
    || state.application.live_capability !== false || paperChartAccountKey(state)) return null;
  const setup = state.account_setup;
  if (!(setup?.status === 'NOT_INITIALIZED' && setup.account === null
        && state.account_configuration?.configuration === null)
      && !paperHomeReadAccount(state)) return null;
  const source = paperMarketSource(state, 'AKSHARE');
  return source?.display === true && source.adapter_status === 'RESEARCH_ADAPTER_READY'
    && !source.configuration_error && source.connection_mode === 'sdk' && source.auth_mode === 'none'
    && typeof source.adapter_provider_id === 'string' && source.adapter_provider_id.startsWith('akshare-tencent-sina@')
    && source.provider_contract_id === source.adapter_provider_id ? source : null;
}

function paperAutoQuoteAllowed(state, symbol, interval) {
  return Boolean(
    symbol && (
      paperChartAccountKey(state)
      || sandboxChartModeAllowed(state, symbol)
      || publicDailyChartSource(state, symbol, interval)
    )
  );
}

function homeChartProvider(state, symbol, interval) {
  if (isPaperHome() && paperMarketAuto && paperAutoQuoteAllowed(state, symbol, interval)) return '';
  return selectedMarketProviderId || (isPaperHome() && publicDailyChartSource(state, symbol, interval) ? 'AKSHARE' : '');
}

export function homeMarketStatusContext(state) {
  const saved = globalThis.window?.__AQN_DISPLAY_PREFERENCES?.chart_selected_symbol;
  const symbol = selectedSymbol || publicChartSymbol(saved) || chartWatchlist()[0] || '';
  const provider = homeChartProvider(state, symbol, selectedInterval);
  return {symbol, interval:selectedInterval, provider, controls:renderMarketQuotePicker(state, symbol, selectedInterval, provider)};
}

function paperMarketSelectionCurrent(state, providerId) {
  return paperMarketApproval !== null && paperMarketApproval === paperMarketSelectionKey(state, providerId);
}

function paperChartWaitMessage(state, providerId) {
  if (!paperChartAccountKey(state)) return '暂未取得可显示的 AKShare 公开日线。请检查来源或切回日 K。';
  if (!providerId) return '请选择行情来源。这里不会连接默认来源；内置免 Key 源已就绪时，可直接点下方按钮。';
  if (!paperMarketSelectionCurrent(state, providerId)) return '当前账户未确认这项行情来源；请核对来源设置并重新选择。';
  return '';
}

function matchesPaperChartContract(payload, source) {
  const data = payload.data;
  if (data.provider_contract_id === source.provider_contract_id) return true;
  // The catalog identifies the AKShare adapter; its SH/SZ daily rows identify
  // the narrower Tencent endpoint and its minute bars identify Sina.
  if (source.provider_id === 'AKSHARE'
      && source.provider_contract_id === 'akshare-tencent-sina@1.18.95'
      && source.adapter_provider_id === source.provider_contract_id) {
    const tencentDaily = payload.interval === '1d' && /^\d{6}\.(SH|SZ)$/.test(payload.symbol)
      && data.provider_contract_id === 'akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95'
      && data.upstream === 'TENCENT';
    const eastmoneyBjDaily = payload.interval === '1d' && /^\d{6}\.BJ$/.test(payload.symbol)
      && data.provider_contract_id === 'akshare-stock-zh-a-hist-eastmoney-daily@1.18.95'
      && data.upstream === 'EASTMONEY';
    const sinaMinute = ['1m', '5m', '15m', '30m', '60m'].includes(payload.interval)
      && data.provider_contract_id === 'akshare-stock-zh-a-minute-sina@1.18.95'
      && data.upstream === 'SINA';
    if (tencentDaily || eastmoneyBjDaily || sinaMinute) {
      return payload.bars.every(bar => bar?.provider_id === source.adapter_provider_id
        && bar.provider_contract_id === data.provider_contract_id && bar.upstream === data.upstream);
    }
  }
  return false;
}

function validPaperMarketIdentity(payload, symbol, interval, source) {
  const data = payload?.data;
  return source && payload?.symbol === symbol && payload.interval === interval
    && payload.instrument_id === canonicalPaperInstrumentId(symbol)
    && Array.isArray(payload.bars) && payload.bars.length > 0 && isHomeRecord(payload.quote)
    && payload.quote.last === payload.bars.at(-1)?.close && payload.quote.as_of === payload.bars.at(-1)?.time
    && data?.source_key === source.provider_id && data.provider_id === source.adapter_provider_id
    && data.provider === source.adapter_provider_id && matchesPaperChartContract(payload, source)
    && data.display === true && data.display_only === true && data.execution_evidence === false && data.paper_data_eligible === false;
}

function activeIfindChartSelection(symbol, interval, providerId, configuration) {
  const chart = selectedIfindChart;
  const selected = homeIfindSecuritySearch.selected;
  return chart && chart.selected === selected && selected?.generation === homeIfindSecuritySequence
    && selected.query === homeIfindSecuritySearch.query && selected.symbol === symbol
    && interval === '1m' && providerId === 'IFIND' && chart.scope.accountId === homeScopeAccount
    && chart.scope.epoch === homeScopeEpoch && chart.configuration === configuration ? selected : null;
}

async function readMarket(symbol, interval, providerId = selectedMarketProviderId, {manual = false} = {}) {
  const state = getState();
  const actual = isPaperHome();
  if (!symbol) return {payload:null,error:null,stale:false,token:marketRequestToken};
  const publicDaily = () => !manual && providerId === 'AKSHARE'
    && publicDailyChartSource(getState(), symbol, interval);
  const autoQuote = () => !providerId && paperMarketAuto && paperAutoQuoteAllowed(getState(), symbol, interval);
  if (actual && !publicDaily() && !autoQuote()) {
    const wait = paperChartWaitMessage(state, providerId);
    if (wait) {
      const error = new Error(wait);
      error.code = 'PAPER_HOME_MARKET_WAIT';
      return {payload:null,error,stale:false,unavailable:true,token:marketRequestToken};
    }
  }
  const configuration = marketConfigurationSignature();
  const securitySelection = activeIfindChartSelection(symbol, interval, providerId, configuration);
  const requestKey = JSON.stringify([homeScopeEpoch, homeScopeAccount, configuration, symbol, interval, providerId,
    securitySelection?.query ?? null, securitySelection?.generation ?? null]);
  const expectedRevision = providerId === 'IFIND' ? homeIfindSourceRevision() : null;
  const localIfind = providerId === 'IFIND_LOCAL';
  const untracked = providerId === 'IFIND' && !expectedRevision;
  const untrackedError = () => new Error('来源配置变更无法核验；自动图表读取已暂停。可手动读取一次，只作本次观察，不复用请求或回退旧图。');
  // An automatic refresh neither starts nor cancels a deliberate one-off read.
  // It receives no reuse of that result; the manual handler paints its own receipt.
  if (untracked && !manual && marketInFlight?.key === requestKey && marketInFlight.manual) {
    return {payload:null,error:new Error('正在完成本次手动读取；来源配置变更无法核验。'),stale:false,unavailable:true,token:marketRequestToken};
  }
  // Whole-page refresh may overlap a slow paid provider call. Reuse only the
  // pending same-context request; a later explicit refresh still reads anew.
  if (!untracked && marketInFlight?.key === requestKey) return marketInFlight.promise;
  marketInFlight = null;
  marketRequestController?.abort();
  marketRequestController = null;
  const token = ++marketRequestToken;
  const accountEpoch = homeScopeEpoch;
  const accountId = homeScopeAccount;
  const limit = ['1d', '1w', '1mo'].includes(interval) ? 120 : 240;
  const key = requestKey;
  if (!marketIntervalSupported(providerId, interval)) {
    const error = new Error(localIfind
      ? '已保存 iFinD 历史图表只支持日 K。请选择日 K；不会联网、自动聚合或切换来源。'
      : providerId === 'IFIND'
      ? 'iFinD 图表只支持日 K 和一分钟。请选择其一；不会自动改周期、聚合或切换来源。'
      : providerId === 'PINGAN_SKILL'
      ? '平安证券 AI Skill 官方仅提供日线 K 线与实时快照，暂不提供分钟 K 线；切换数据源为「自动」即可查看分钟盘并叠加平安实时快照。'
      : interval === '1m' ? '一分钟目前仅接入 iFinD，请明确选择该来源；不会自动切换来源。'
        : '该数据源仅支持日线。请选择日 K，或改选支持当前周期的数据源；界面不会自动改周期或切换数据源。');
    error.code = 'MARKET_PROVIDER_CAPABILITY_UNAVAILABLE';
    return { payload: null, error, stale: false, unavailable: true, token };
  }
  if ((providerId === 'IFIND' || localIfind) && (!accountId
      || (!/^\d{6}\.(SH|SZ)$/.test(symbol) && !(securitySelection && /^\d{6}\.BJ$/.test(symbol))))) {
    return {payload:null,error:new Error('当前账户身份未确认，或北交所证券尚未通过名称检索选择；未向 iFinD 请求。'),stale:false,unavailable:true,token};
  }
  if (untracked && !manual) {
    lastGoodMarket = null;
    lastGoodMarketKey = '';
    return {payload:null,error:untrackedError(),stale:false,unavailable:true,token};
  }
  const controller = new AbortController();
  marketRequestController = controller;
  const isCurrent = () => token === marketRequestToken && accountEpoch === homeScopeEpoch
    && accountId === homeScopeAccount && configuration === marketConfigurationSignature()
    && (!actual || (isPaperHome() && (publicDaily() || autoQuote() || paperMarketSelectionCurrent(getState(), providerId))))
    && (!securitySelection || activeIfindChartSelection(symbol, interval, providerId, configuration) === securitySelection);
  const pending = {key:requestKey,promise:null,manual};
  marketInFlight = pending;
  pending.promise = (async () => {
    try {
      const sourceQuery = (providerId ? `&provider_id=${encodeURIComponent(localIfind ? 'IFIND' : providerId)}` : '')
        + (localIfind ? '&history_mode=LOCAL_HISTORY' : '')
        + (expectedRevision ? `&expected_source_revision=${encodeURIComponent(expectedRevision)}` : '')
        + (securitySelection ? `&security_query=${encodeURIComponent(securitySelection.query)}` : '');
      const apiInterval = interval === 'timeshare' ? '1m' : interval;
      const payload = await get(`/api/market-data?symbol=${encodeURIComponent(symbol)}&interval=${encodeURIComponent(apiInterval)}&limit=${limit}${sourceQuery}`, {signal:controller.signal,timeoutMs:90_000});
      if (!isCurrent()) return { payload: null, error: null, stale: true, superseded: true, token };
      if (expectedRevision && (payload?.data?.source_revision !== expectedRevision
        || payload?.data?.source_revision_status !== 'TRACKED')) {
        return {payload:null,error:new Error('返回图表未证明使用本次 iFinD 配置版本；旧服务或配置变化均不会当作已确认结果，请刷新来源设置。'),stale:false,unavailable:true,token};
      }
      if ((providerId === 'IFIND' || localIfind) && !validIfindMarketIdentity(payload, symbol, interval, securitySelection)) {
        return {payload:null,error:new Error('iFinD 返回的证券、周期、来源或只读边界与请求不一致，未显示该图表。'),stale:false,unavailable:true,token};
      }
      if (providerId === 'IFIND' && (payload?.source_mode === 'LOCAL_HISTORY'
        || payload?.data?.transport === 'LOCAL_RECEIPT'
        || payload?.data?.origin === 'LOCAL_IFIND_HISTORY_UNVERIFIED')) {
        return {payload:null,error:new Error('本次请求为 iFinD 联网行情，返回却标为本地历史；未自动切换来源。'),stale:false,unavailable:true,token};
      }
      if (localIfind && (payload?.source_mode !== 'LOCAL_HISTORY'
        || payload?.data?.transport !== 'LOCAL_RECEIPT'
        || payload?.data?.origin !== 'LOCAL_IFIND_HISTORY_UNVERIFIED'
        || payload?.data?.fresh_at !== null || payload?.data?.rights_status !== 'UNKNOWN')) {
        return {payload:null,error:new Error('已保存历史的来源或只读身份无法确认，未显示该图表。'),stale:false,unavailable:true,token};
      }
      if (providerId !== 'IFIND' && !localIfind) {
        const returned = payload?.data?.source_key;
        const apiInterval = interval === 'timeshare' ? '1m' : interval;
        const verifiedProvider = autoQuote() && ['AKSHARE', 'EFINANCE', 'PINGAN_SKILL', 'TENCENT_MINUTE'].includes(returned) ? returned : providerId;
        const sourceDescriptor = verifiedProvider === 'TENCENT_MINUTE'
          ? { provider_id: 'TENCENT_MINUTE', adapter_provider_id: 'TENCENT_MINUTE', provider_contract_id: 'TENCENT-MINUTE-DISPLAY/1' }
          : paperMarketSource(state, verifiedProvider);
        if (actual && !validPaperMarketIdentity(payload, symbol, apiInterval, sourceDescriptor)) {
          lastGoodMarket = null;
          lastGoodMarketKey = '';
          return {payload:null,error:new Error('返回行情与所选标的、周期或来源不一致；未显示，也不会自动换源。'),stale:false,unavailable:true,token};
        }
        lastGoodMarket = payload;
        lastGoodMarketKey = key;
      }
      return { payload, error: null, stale: false, token, revisionUnverified:untracked };
    } catch (error) {
      if (!isCurrent()) return { payload: null, error: null, stale: true, superseded: true, token };
      if (localIfind) {
        const labels = {
          BACKTEST_HISTORY_CACHE_MISSING: '当前账户尚无已保存的 iFinD 日线记录；请先在数据设置中获取。此处未联网。',
          IFIND_STORED_HISTORY_EMPTY: '已保存记录中没有此证券及区间的可用日线；此处不会自动连接提供方。',
          IFIND_STORED_SOURCE_MISMATCH: '已保存记录的证券或交易所不匹配，未显示其他证券。',
          IFIND_STORED_PRICE_CONFLICT: '已保存来源在同一天出现不同价格，无法确认正确值；未自动选择。',
        };
        if (Object.hasOwn(labels, error?.code)) {
          const localError = new Error(labels[error.code]);
          localError.code = error.code;
          return { payload: null, error: localError, stale: false, token };
        }
      }
      if (providerId !== 'IFIND' && !localIfind && lastGoodMarket && lastGoodMarketKey === key) return { payload: lastGoodMarket, error, stale: true, token };
      return { payload: null, error, stale: false, token };
    } finally {
      if (marketRequestController === controller) marketRequestController = null;
      if (marketInFlight === pending) marketInFlight = null;
    }
  })();
  return pending.promise;
}

function creditPortfolioFor(state, ledger) {
  const value = state?.portfolio;
  return value?.ledger_version === ledger?.version
    && value?.display_only === true
    && value?.execution_authority === false
    && value?.credit?.scope === 'SHORT_KERNEL_ONLY'
    ? value : null;
}

// ---------------------------------------------------------------------------
// PnL strip. Amounts only; a rate without a verifiable denominator stays "—".
// Sources: 参考净值/浮动/市值 = /api/workbench state.portfolio (backend
// indicative valuation, ledger-version bound); 初始本金/已实现/可用现金 =
// authoritative ledger fields; 累计费用 = sum of ledger-confirmed order fees.
// 当日净盈亏: the backend has no previous-session equity baseline, so it is
// reported as "暂不可计算" instead of being fabricated from floating PnL.
// ---------------------------------------------------------------------------
function pnlTone(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || value === null || value === undefined || value === '') return '';
  return n > 0 ? 'pos' : n < 0 ? 'neg' : '';
}

function pnlText(value) {
  if (value === null || value === undefined || value === '') return { text: '—', cls: '', label: '' };
  const n = Number(value);
  if (!Number.isFinite(n)) return { text: esc(value), cls: '', label: '' };
  const sign = n > 0 ? '+' : '';
  return {
    text: `${sign}${money(n.toFixed(2))}`,
    cls: n > 0 ? 'pos' : n < 0 ? 'neg' : '',
    label: n > 0 ? '盈利' : n < 0 ? '亏损' : '持平',
  };
}

function pnlCard({ key, label, value, note, cls = '', big = false }) {
  return `<div class="pnl-card${big ? ' pnl-big' : ''}" data-pnl="${key}">
    <span class="pnl-label">${esc(label)}</span>
    <strong class="pnl-value ${cls}">${value}</strong>
    <span class="pnl-note">${esc(note)}</span>
  </div>`;
}

function paidFeeText(valuation) {
  const fees = valuation?.paid_fees;
  return fees?.status === 'COMPLETE' && fees.total != null
    ? `${fees.total} CNY`
    : '—（已成交费用记录未完整核验）';
}

function phaseReferenceHint(valuation) {
  const reference = valuation?.valuation_reference;
  if (!reference?.phase_id) return '';
  if (reference.status !== 'CURRENT') {
    return `阶段参考估值不可用：${reference.status || 'UNKNOWN'}`;
  }
  const dates = Array.isArray(reference.reference_dates) ? reference.reference_dates.join('、') : '';
  return `${reference.price_kind || '参考价'} · 参考日 ${dates || '未知'} · 核验 ${reference.verified_at || '未知'} · 有效至 ${reference.valid_until || '未知'}`;
}

function markReferenceText(mark) {
  if (mark?.price_kind === 'PREVIOUS_CLOSE' || mark?.price_kind === 'OFFICIAL_CLOSE') {
    return `${mark.price_kind} · 事件 ${mark.event_time || '未知'} · 参考日 ${mark.reference_date || '未知'} · 核验 ${mark.verified_at || '未知'} · 有效至 ${mark.valid_until || '未知'} · ${mark.status || '状态未知'}`;
  }
  return mark?.as_of ? when(mark.as_of) : '';
}

function pnlStrip(state, ledger) {
  const valuation = state.portfolio?.ledger_version === ledger.version
    && state.portfolio?.display_only === true
    && state.portfolio?.execution_authority === false ? state.portfolio : null;
  const rows = ledgerRows(ledger);
  const initialRaw = ledger.initial_cash ?? state.account_setup?.account?.initial_cash ?? null;
  const initial = initialRaw === null ? null : Number(initialRaw);

  // 累计净盈亏 = 参考净值(含已实现与浮动估算，费用已扣) − 初始本金。均为后端值。
  const nav = valuation?.status === 'INDICATIVE' ? Number(valuation.net_asset_estimate) : null;
  let cumulative = { text: '—', cls: '', label: '', note: '口径：参考净值 − 初始本金' };
  if (nav !== null && initial !== null && Number.isFinite(initial)) {
    const tone = pnlText((nav - initial).toFixed(2));
    cumulative = {
      text: `${tone.text} CNY`, cls: tone.cls, label: tone.label ? `（${tone.label}）` : '（持平）',
      note: `口径：参考净值 − 初始本金 · 含已实现与浮动、已扣费用${phaseReferenceHint(valuation) ? ` · ${phaseReferenceHint(valuation)}` : ''}`,
    };
  } else if (nav === null) {
    cumulative.note = phaseReferenceHint(valuation)
      ? `口径：参考净值 − 初始本金 · ${phaseReferenceHint(valuation)}`
      : valuation?.missing_instruments?.length
      ? `口径：参考净值 − 初始本金 · 暂不可计算：${valuation.missing_instruments.length} 只持仓缺少近期行情`
      : '口径：参考净值 − 初始本金 · 暂不可计算：当前没有可用估值';
  } else {
    cumulative.note = '口径：参考净值 − 初始本金 · 暂不可计算：初始本金缺失';
  }

  // 持仓浮动盈亏：后端行情估算；空仓=确认 0；缺行情=缺失状态。
  let floating = { text: '—', cls: '', note: '行情估算 · 缺少可用估值' };
  if (valuation) {
    if (!rows.holdings.length) {
      floating = { text: '+0.00 CNY', cls: '', note: '行情估算 · 空仓时为确认零值' };
    } else if (valuation.status === 'INDICATIVE' && valuation.unrealized_pnl_estimate != null) {
      const tone = pnlText(valuation.unrealized_pnl_estimate);
      const phaseHint = phaseReferenceHint(valuation);
      const dates = [...new Set((valuation.positions || []).map((row) => row.mark?.event_time || row.mark?.as_of).filter(Boolean))].map(when).join('、');
      floating = { text: `${tone.text} CNY`, cls: tone.cls, note: phaseHint || `行情估算 · 已含费用${dates ? ` · 估值截至 ${dates}` : ''}` };
    } else {
      floating = { text: '—', cls: '', note: `行情估算 · ${valuation.missing_instruments?.length || 0} 只持仓缺少近期行情` };
    }
  }

  const realized = pnlText(ledger.realized_pnl ?? null);
  // 当日净盈亏：后端没有上一交易日净值基准 → 明确"暂不可计算"。
  const daily = { text: '暂不可计算', note: '后端尚无前一交易日净值基准；浮盈不能替代当日盈亏' };
  const rate = nav !== null && initial > 0 ? `${((nav - initial) / initial * 100).toFixed(2)}%` : '—';

  const cards = [
    pnlCard({ key: 'daily', label: '当日净盈亏（CNY）', value: `<span class="pnl-unknown">${daily.text}</span>`, note: daily.note }),
    pnlCard({ key: 'cumulative', label: '累计净盈亏（CNY）', value: `<span class="${cumulative.cls}">${cumulative.text}</span>`, note: `${cumulative.note}${rate !== '—' ? ` · 收益率 ${rate}（分母=初始本金）` : ' · 收益率 —'}`, big: true }),
    pnlCard({ key: 'floating', label: '持仓浮动盈亏（CNY）', value: `<span class="${floating.cls}">${floating.text}</span>`, note: floating.note }),
    pnlCard({ key: 'nav', label: '参考净值（CNY）', value: nav !== null ? money(nav.toFixed(2)) : '暂无估值', note: '行情估算 · 现金+持仓市值 · 非实时净值' }),
    pnlCard({ key: 'available', label: '可用资金（CNY）', value: money(ledger.available_cash), note: '账本确定值 · 已含订单预留' }),
  ];
  const secondary = [
    `账户现金 ${money(ledger.cash)}（账本）`,
    `持仓市值 ${valuation?.market_value_estimate != null ? money(valuation.market_value_estimate) : '—'}（行情估算）`,
    `已实现盈亏 ${realized.text} CNY${realized.label ? `（${realized.label}）` : ''}（账本确定值，含费用）`,
    `累计费用 ${paidFeeText(valuation)}（按账本累计费用）`,
    `账本版本 v${num(ledger.version)}`,
  ];
  return `<section class="card pnl-strip" aria-label="账户盈亏与资金">
    <div class="pnl-cards">${cards.join('')}</div>
    <div class="pnl-secondary">${secondary.map((item) => `<span>${esc(item)}</span>`).join('')}</div>
  </section>`;
}

function validChartBar(bar, interval) {
  if (!isHomeRecord(bar) || typeof bar.time !== 'string') return false;
  const day = bar.time.slice(0,10);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(day) || !Number.isFinite(Date.parse(day))
      || new Date(`${day}T00:00:00Z`).toISOString().slice(0,10) !== day) return false;
  if ((!['1d','1w','1mo'].includes(interval) || bar.time !== day)
      && (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(bar.time)
        || !Number.isFinite(Date.parse(bar.time)))) return false;
  const values = ['open','high','low','close'].map(field => marketBarNumber(bar[field], true));
  if (values.some(value => value === null)) return false;
  const [open,high,low,close] = values;
  return high >= Math.max(open,close,low) && low <= Math.min(open,close,high);
}

function dailyBarCompletionLabel(status) {
  if (status === 'COMPLETED_BY_POLICY') return '日 K 已达设定完成时间';
  if (status === 'UNFINISHED') return '日 K 尚未到设定完成时间';
  return '';
}

function marketChart(bars, overlays = {}, interval = '1d', market = null) {
  if (interval === 'timeshare') {
    const prevClose = market?.pingan_realtime?.prev_close ?? market?.quote?.previous_close ?? null;
    return renderTimeshareChart(bars, overlays, {
      validBar: bar => validChartBar(bar, '1m'),
      axisLabel: bar => String(bar.time || '').slice(11, 16),
      interactive: isPaperHome(),
      prevClose,
    });
  }
  return renderMarketChart(bars, overlays, {
    validBar: bar => validChartBar(bar, interval),
    axisLabel: bar => bar.time.slice(0, ['1d', '1w', '1mo'].includes(interval) ? 10 : 16),
    interactive: isPaperHome(),
    barStatusLabel: interval === '1d' ? bar => dailyBarCompletionLabel(bar.completion_status) : undefined,
  });
}

function ledgerFillRows(order) {
  const state = String(order?.state || order?.status || '').toUpperCase();
  const terms = order?.terms && typeof order.terms === 'object' ? order.terms : order;
  if (order && Object.hasOwn(order, 'fill_progress')) {
    const progress = order.fill_progress;
    if (!progress || typeof progress !== 'object' || Array.isArray(progress) || !Array.isArray(progress.fills)) {
      return { fills: [], incomplete: true };
    }
    const fills = [];
    let quantityTotal = 0;
    let feeTotal = 0;
    let incomplete = !Number.isSafeInteger(progress.filled_quantity) || progress.filled_quantity < 0;
    const cumulativeFees = progress.cumulative_fees;
    if (cumulativeFees == null || cumulativeFees === '' || !Number.isFinite(Number(cumulativeFees)) || Number(cumulativeFees) < 0) incomplete = true;
    for (const row of progress.fills) {
      if (!row || typeof row !== 'object' || Array.isArray(row)) {
        incomplete = true;
        continue;
      }
      if (!Number.isSafeInteger(row.quantity) || row.quantity <= 0) incomplete = true;
      else quantityTotal += row.quantity;
      if (row.fees == null || row.fees === '' || !Number.isFinite(Number(row.fees)) || Number(row.fees) < 0) incomplete = true;
      else feeTotal += Number(row.fees);
      if (row.price == null || row.fees == null || row.confirmed_at == null || row.occurred_at == null) incomplete = true;
      fills.push({
        ...row,
        order_id: order.order_id || order.id || '',
        state,
        side: terms?.side,
        instrument_id: terms?.instrument_id || order.instrument_id || order.symbol,
        legacy: false,
      });
    }
    if (Number.isSafeInteger(progress.filled_quantity) && quantityTotal !== progress.filled_quantity) incomplete = true;
    if (cumulativeFees != null && cumulativeFees !== '' && Number.isFinite(Number(cumulativeFees))
      && Math.abs(feeTotal - Number(cumulativeFees)) > 1e-8) incomplete = true;
    return { fills, incomplete };
  }
  if (state !== 'FILLED') return { fills: [], incomplete: false };
  const result = order.result && typeof order.result === 'object' ? order.result : null;
  if (!result) return { fills: [], incomplete: true };
  const occurredAt = result.occurred_at || result.evidence?.occurred_at || null;
  return {
    fills: [{
      order_id: order.order_id || order.id || '', state, side: terms?.side,
      instrument_id: terms?.instrument_id || order.instrument_id || order.symbol,
      quantity: result.fill_quantity ?? result.filled_quantity ?? terms?.quantity ?? order.quantity,
      price: result.price, fees: result.fees, occurred_at: occurredAt,
      confirmed_at: result.confirmed_at, event_identity: result.event_identity, legacy: true,
    }],
    incomplete: result.price == null || result.fees == null || result.confirmed_at == null,
  };
}

function hasZonedInstant(value) {
  return typeof value === 'string'
    && /^\d{4}-\d{2}-\d{2}T.*(?:Z|[+-]\d{2}:\d{2})$/.test(value)
    && Number.isFinite(Date.parse(value));
}

function eventBarIndex(bars, occurredAt) {
  if (!hasZonedInstant(occurredAt)) return null;
  const wantedDay = occurredAt.slice(0, 10);
  if (selectedInterval === '1d') {
    return bars.findIndex((bar) => String(bar.time || '').slice(0, 10) === wantedDay);
  }
  if (['1w', '1mo'].includes(selectedInterval)) {
    return bars.findIndex((bar) => bar.period_start <= wantedDay && wantedDay <= bar.period_end);
  }
  const wantedInstant = Date.parse(occurredAt);
  return bars.findIndex((bar) => hasZonedInstant(bar.time) && Date.parse(bar.time) === wantedInstant);
}

function buildOverlays(state, selected, bars) {
  // Markers come from immutable fills, not the mutable last-result receipt.
  // Missing event time stays unplaced; confirmed_at is displayed separately.
  const ledger = visibleLedger(state);
  if (!ledger || !Array.isArray(bars) || !bars.length) return {};
  const instrument = canonicalPaperInstrumentId('CN.' + selected.slice(-2) + '.' + selected.slice(0, 6));
  const fills = [];
  for (const order of ledgerRows(ledger).orders) {
    const projected = ledgerFillRows(order);
    for (const fill of projected.fills) {
      if (canonicalPaperInstrumentId(fill.instrument_id) !== instrument) continue;
      const index = eventBarIndex(bars, fill.occurred_at);
      if (index == null || index < 0) continue;
      fills.push({
        side: fill.side, price: fill.price, quantity: fill.quantity, fees: fill.fees,
        index,
        tooltip: `${fill.side || '—'} ${fill.quantity ?? '—'} 股 @ ${fill.price ?? '—'} · 费用 ${fill.fees ?? '—'} · 参考事件 ${when(fill.occurred_at)} · 账本确认 ${when(fill.confirmed_at)} · ${fill.order_id || ''} · ${fill.event_identity || ''}`,
      });
    }
  }
  const pendingLines = [];
  for (const order of ledgerRows(ledger).orders) {
    const status = String(order.state || order.status || '').toUpperCase();
    if (!['ACCEPTED', 'AWAITING_EVIDENCE', 'UNRESOLVED', 'PENDING', 'SUBMITTED', 'PARTIAL', 'PARTIALLY_FILLED'].includes(status)) continue;
    const terms = order.terms || order;
    if (canonicalPaperInstrumentId(terms.instrument_id || '') !== instrument) continue;
    const remaining = status === 'PARTIALLY_FILLED'
      ? order.fill_progress?.remaining_quantity
      : terms.quantity ?? '';
    if (status === 'PARTIALLY_FILLED' && (!Number.isSafeInteger(remaining) || remaining < 0)) continue;
    if (remaining == null || remaining === '') continue;
    if (remaining === 0) continue;
    pendingLines.push({
      price: terms.limit_price,
      tooltip: '剩余未成交委托 ' + terms.side + ' ' + remaining + ' 股 @ ' + (terms.limit_price ?? '?') + ' — ' + status,
    });
  }
  const positions = state.portfolio?.positions || [];
  const held = positions.find((row) => canonicalPaperInstrumentId(row.instrument_id) === instrument && Number(row.quantity) > 0);
  const costLine = held ? { price: Number(held.cost) / Number(held.quantity) } : null;
  return { fills, pendingLines, costLine };
}

function marketTimestamp(value) {
  return value == null || value === '' ? '未知' : when(value);
}

function marketDelayLabel(value) {
  if (value == null || value === '' || String(value).toUpperCase() === 'UNKNOWN') return '未知';
  if (value === 'DELAYED_30M') return '约 30 分钟延迟（上游标记）';
  if (String(value).includes('17:30')) return '历史日线通常在北京时间 17:30 后入库；逐行可用时间未知';
  return String(value);
}

function marketQualificationText(data) {
  if (data?.paper_data_eligible === true && data?.paper_eligibility === 'QUALIFIED') return '后端标记为已资格确认';
  if (data?.paper_data_eligible === false || data?.paper_eligibility === 'NOT_QUALIFIED' || data?.paper_confirmation === false) return '未获 Paper 资格';
  return '未知';
}

function marketEvidence(market) {
  const data = market?.data || {};
  const bars = Array.isArray(market?.bars) ? market.bars : [];
  const lastBar = bars.length ? bars[bars.length - 1] : null;
  const sourceAvailableAt = data.source_available_at ?? lastBar?.source_available_at ?? null;
  const rowDigest = data.raw_row_sha256 ?? lastBar?.raw_row_sha256 ?? null;
  if (data.provider_id === 'IFIND') {
    const missing = Array.isArray(market.missing) ? market.missing : [];
    const localHistory = market?.source_mode === 'LOCAL_HISTORY' && data.transport === 'LOCAL_RECEIPT';
    const gaps = Number.isSafeInteger(data.price_gap_count) && data.price_gap_count >= 0
      ? data.price_gap_count : null;
    const priceCoverage = data.price_completeness === 'PARTIAL' && gaps !== null
      ? `<div>本次返回有 ${gaps} 个时间点缺少价格，图表省略这些点；不代表当时没有交易。</div>`
      : data.price_completeness === 'UNATTESTED'
        ? '<div>未发现提供方明确的价格空值；数据时间覆盖仍未核验。</div>' : '';
    return `<div class="field-hint market-evidence" data-market-evidence aria-live="polite">
      <div>返回来源：同花顺 iFinD · ${esc(localHistory ? '本地保存的历史观察，来源尚未独立核验' : data.origin === 'OBSERVED_PROVIDER_UNVERIFIED' ? '来源观察记录，尚未独立核验' : '来源分类未知')}</div>
      <div>提供方 K 线原时间：${esc(market?.quote?.as_of || '未提供')} · 时效未知</div>
      ${localHistory
        ? `<div>原采集时间区间：${esc(market?.source?.acquired_at_start || '未知')} 至 ${esc(market?.source?.acquired_at_end || '未知')}；本次只读本地记录，不代表当前行情。</div>`
        : `<div>本机取得时间：${esc(data.retrieved_at ?? data.fresh_at ?? '未知')}（不是提供方行情时间）</div>`}
      <div>显示价格为末根 K 线收盘，不是实时最新价；未提供可信昨收，不计算涨跌幅。</div>
      <div>成交量状态：${esc(data.volume_status || 'UNKNOWN')} · 使用权状态：${esc(data.rights_status || 'UNKNOWN')} · 仅作观察，未授予模型、Paper 数据或执行权限。</div>
      ${priceCoverage}
      ${missing.length ? `<ul>${missing.slice(0,100).map(item => {
        const field = { open: '开盘价', high: '最高价', low: '最低价', close: '收盘价' }[item?.field]
          || (typeof item?.field === 'string' ? item.field : '字段未知');
        const time = typeof item?.timestamp === 'string' && item.timestamp.length <= 48
          && Number.isFinite(Date.parse(item.timestamp)) ? ` · ${esc(item.timestamp)}` : '';
        return `<li>${esc(field)}${time}：${esc(homeQuoteCode(item?.code) || '缺失原因未提供')}</li>`;
      }).join('')}</ul>` : ''}
    </div>`;
  }
  const sourceParts = [
    data.provider ? `实际适配器 ${data.provider}` : '',
    data.source_key ? `来源键 ${data.source_key}` : '',
    data.provider_contract_id ? `合同 ${data.provider_contract_id}` : '',
    data.upstream || data.source_upstream ? `上游 ${data.upstream || data.source_upstream}` : '',
  ].filter(Boolean);
  return `<div class="field-hint market-evidence" data-market-evidence aria-live="polite">
    <div>返回来源：${esc(sourceParts.length ? sourceParts.join(' · ') : '尚未返回')}</div>
    <div>行情时间：${esc(marketTimestamp(market?.quote?.as_of))} · 来源可用时间：${esc(marketTimestamp(sourceAvailableAt))} · 时效标签：${esc(marketDelayLabel(data.delay_label))}</div>
    <div>读取时间：${esc(marketTimestamp(data.fresh_at))} · 行摘要 SHA-256：${esc(rowDigest || '未知')}</div>
    <div>Paper 资格：${esc(marketQualificationText(data))} · 此图表仅作行情观察；缺少有效报价不会自动建单。</div>
  </div>`;
}

function homeIfindConfiguration(state) {
  const sources = Array.isArray(state?.data_sources) ? state.data_sources : [];
  const source = sources.find(item => item?.provider_id === 'IFIND');
  if (!homeAccountId(state)) return { ready: false, label: '当前账户身份未确认，无法请求报价。' };
  if (isPaperHome() && !paperMarketSelectionCurrent(state, 'IFIND')) {
    return {ready:false,label:'请先为当前账户明确选择 iFinD 联网行情来源。'};
  }
  if (!source) return { ready: false, label: '当前账户尚未确认 iFinD 来源配置，请到设置页查看。' };
  if (source.configuration_error) return { ready: false, label: 'iFinD 来源配置暂时无法读取，未发起请求。' };
  if (source.connection_mode !== 'http') return { ready: false, label: '当前 iFinD 连接方式尚未接入此报价入口。' };
  const stored = source.credential_configured;
  if (!stored || !Object.values(stored).some(value => value === true)) {
    return { ready: false, label: '未确认已保存 iFinD 凭据；请通过设置页原入口配置，不在此输入密钥。' };
  }
  return { ready: true, label: '沿用已保存的 iFinD 配置；接口权限与实际返回仍以本次请求为准。' };
}

function homeIfindQuoteConfigurationSignature(state) {
  const source = state?.data_sources?.find?.(item => item?.provider_id === 'IFIND');
  // Public provider metadata only. The revision is random, not secret-derived.
  return JSON.stringify([source?.source_revision, source?.source_revision_status,
    source?.connection_mode, source?.configuration_error,
    Object.entries(source?.credential_configured || {}).map(([name,present]) => [name,present === true])]);
}

function syncHomeIfindQuoteConfiguration(state) {
  const accountId = homeAccountId(state || {});
  const signature = homeIfindQuoteConfigurationSignature(state);
  const previous = homeIfindQuoteConfigurationContext;
  homeIfindQuoteConfigurationContext = {accountId,signature};
  if (!previous || previous.accountId !== accountId || previous.signature === signature) return false;
  const {symbol,initialized} = homeIfindQuote;
  const query = homeIfindSecuritySearch.query;
  resetHomeIfindQuote();
  homeIfindSecuritySearch.query = query;
  // Preserve the user's observed symbol; discard only the old request/receipt.
  homeIfindQuote = {...homeIfindQuote,symbol,initialized,error:'来源配置已变化，旧报价已清除，旧搜索候选也已清除；请按当前配置手动获取。'};
  return true;
}

function resetHomeIfindQuote() {
  resetHomeIfindSecuritySearch();
  homeIfindQuoteSequence += 1;
  homeIfindQuoteController?.abort();
  homeIfindQuoteController = null;
  homeIfindQuote = { symbol: '', initialized: false, response: null, error: '', busy: false };
}

function clearSelectedIfindChart() {
  if (!selectedIfindChart) return;
  selectedIfindChart = null;
  invalidateMarketRequest();
  const panel = typeof document === 'undefined' ? null : document.querySelector?.('[data-home-market-panel]');
  if (!panel) return;
  panel.setAttribute('aria-busy', 'false');
  const status = panel.querySelector?.('[data-market-source-status]');
  const evidence = panel.querySelector?.('[data-market-evidence]');
  const body = panel.querySelector?.('[data-market-body]');
  if (status) status.textContent = '证券选择已变化；请重新选择并读取一分钟图。';
  if (evidence) evidence.textContent = '';
  if (body) body.textContent = '原证券图表已隐藏。';
}

function resetHomeIfindSecuritySearch(preserveQuery = false) {
  clearSelectedIfindChart();
  const query = preserveQuery ? homeIfindSecuritySearch.query : '';
  homeIfindSecuritySequence += 1;
  homeIfindSecurityController?.abort();
  homeIfindSecurityController = null;
  homeIfindSecuritySearch = {query,response:null,error:'',busy:false,selected:null};
}

function invalidateHomeIfindQuoteOnly() {
  homeIfindQuoteSequence += 1;
  homeIfindQuoteController?.abort();
  homeIfindQuoteController = null;
  homeIfindQuote = {...homeIfindQuote,response:null,error:'',busy:false};
}

function validHomeIfindSecurityQuery(query) {
  return typeof query === 'string' && query.length >= 1 && query.length <= 30 && query.trim() === query
    && !/[\x00-\x1f\x7f]/.test(query) && !/https?:\/\/|www\./i.test(query);
}

function validHomeIfindSecuritySearch(response, query) {
  const source = response?.source;
  return isHomeRecord(response) && response.provider_id === 'IFIND' && response.operation === 'search_security'
    && response.query === query && Array.isArray(response.candidates) && response.candidates.length <= 20
    && response.candidates.every(candidate => isHomeRecord(candidate) && typeof candidate.name === 'string'
      && candidate.name.trim().length > 0 && candidate.name.length <= 128 && !/[\x00-\x1f\x7f]/.test(candidate.name)
      && /^\d{6}\.(SH|SZ|BJ)$/.test(candidate.symbol || ''))
    && isHomeRecord(source) && source.provider_id === 'IFIND' && source.query === query
    && source.provider_contract_id === 'ifind_security_search' && source.upstream === 'THS_QUANTAPI_GET_ENTITIES'
    && source.endpoint === '/ds_service_basic/api/v1/get_entities' && source.market === 'A股'
    && ['OK','NO_MATCH','UNAVAILABLE'].includes(source.status)
    && (source.status === 'OK' ? response.candidates.length > 0 : response.candidates.length === 0)
    && source.rights_status === 'UNKNOWN' && typeof source.retrieved_at === 'string'
    && (response.error_code === null || Boolean(homeQuoteCode(response.error_code)))
    && response.paper_data_eligible === false && response.model_input_authorized === false
    && response.execution_authority === false && response.cache_status === 'NOT_STORED';
}

async function searchHomeIfindSecurity(root) {
  const scope = currentHomeScope();
  syncHomeIfindQuoteConfiguration(getState() || {});
  if (homeIfindSecuritySearch.busy || !scope.accountId || !homeIfindConfiguration(getState()).ready) return;
  const query = homeIfindSecuritySearch.query;
  if (!validHomeIfindSecurityQuery(query)) {
    homeIfindSecuritySearch.error = '请输入 1–30 字的证券名称；不接受首尾空格、网址或控制字符，不会自动修改查询文字。';
    repaintHomeIfindQuote(root); return;
  }
  invalidateHomeIfindQuoteOnly();
  const configuration = homeIfindQuoteConfigurationSignature(getState());
  const expectedRevision = homeIfindSourceRevision();
  const sequence = ++homeIfindSecuritySequence;
  const controller = new AbortController();
  homeIfindSecurityController = controller;
  homeIfindSecuritySearch = {query,response:null,error:'',busy:true,selected:null,revisionUnverified:!expectedRevision};
  repaintHomeIfindQuote(root);
  const isCurrent = () => homeScopeIsCurrent(scope) && sequence === homeIfindSecuritySequence
    && homeIfindSecurityController === controller && homeIfindSecuritySearch.query === query
    && (!isPaperHome() || paperMarketSelectionCurrent(getState(), 'IFIND'))
    && configuration === homeIfindQuoteConfigurationSignature(getState());
  try {
    const response = await post('/api/workbench/configured_history_fetch',
      {provider_id:'IFIND',operation:'search_security',query,...(expectedRevision ? {expected_source_revision:expectedRevision} : {})},
      {signal:controller.signal,timeoutMs:90_000});
    if (!isCurrent()) return;
    if (expectedRevision && (response?.source?.source_revision !== expectedRevision || response?.source?.source_revision_status !== 'TRACKED')) {
      homeIfindSecuritySearch.error = '搜索回执未证明使用本次来源配置版本，旧配置候选未显示；请按当前配置重新搜索。';
    } else if (!validHomeIfindSecuritySearch(response,query)) {
      homeIfindSecuritySearch.error = '搜索返回的查询文字、证券候选、来源或权限边界无法确认，候选未显示。';
    } else homeIfindSecuritySearch.response = response;
  } catch (error) {
    if (!isCurrent()) return;
    const code = homeQuoteCode(manualPreviewErrorCode(error)) || 'IFIND_SECURITY_SEARCH_FAILED';
    homeIfindSecuritySearch.error = `iFinD 名称搜索未取得：${code}。请检查接口权限或来源设置；不会自动重试或猜测证券代码。`;
  } finally {
    if (isCurrent()) { homeIfindSecurityController = null; homeIfindSecuritySearch.busy = false; repaintHomeIfindQuote(root); }
  }
}

function selectHomeIfindSecurity(root, index, generation) {
  currentHomeScope(); syncHomeIfindQuoteConfiguration(getState() || {});
  if (generation !== homeIfindSecuritySequence || homeIfindSecuritySearch.busy || !homeIfindConfiguration(getState()).ready) return;
  const candidate = homeIfindSecuritySearch.response?.candidates?.[index];
  if (!Number.isSafeInteger(index) || index < 0 || !candidate) return;
  invalidateHomeIfindQuoteOnly();
  clearSelectedIfindChart();
  homeIfindSecuritySearch.selected = {...candidate,query:homeIfindSecuritySearch.query,generation};
  repaintHomeIfindQuote(root);
}

function homeQuoteAge(providerTime, now = Date.now()) {
  if (providerTime === null || providerTime === undefined || providerTime === '') return '提供方时间未提供，报价时效未知。';
  if (typeof providerTime !== 'string' || !/T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/.test(providerTime)) {
    return '提供方时间无法解析或缺少时区，报价时效未知。';
  }
  const value = Date.parse(providerTime);
  if (!Number.isFinite(value) || value > now) return '提供方时间无法确认或晚于本机时钟，报价时效未知。';
  return `提供方时间距本机时钟约 ${Math.floor((now - value) / 60000).toLocaleString('zh-CN')} 分钟（仅参考）；不能据此确认实时性。`;
}

function homeQuoteCode(value) {
  return typeof value === 'string' && /^[A-Z0-9][A-Z0-9_.:-]{0,127}$/.test(value) ? value : '';
}

function validHomeIfindQuote(response, symbol) {
  const source = response?.source;
  return isHomeRecord(response) && response.provider_id === 'IFIND' && response.operation === 'quote'
    && response.symbol === symbol && isHomeRecord(response.quote)
    && ['open', 'high', 'low', 'latest'].every(field => Object.hasOwn(response.quote, field)
      && (response.quote[field] === null || ((typeof response.quote[field] === 'number'
        || (typeof response.quote[field] === 'string' && response.quote[field].trim()))
        && Number.isFinite(Number(response.quote[field])) && Number(response.quote[field]) > 0)))
    && isHomeRecord(source) && source.provider_id === 'IFIND' && source.symbol === symbol
    && source.provider_contract_id === 'ifind_realtime_quote'
    && source.upstream === 'THS_QUANTAPI_REAL_TIME_QUOTATION' && source.endpoint === '/real_time_quotation'
    && ['OK', 'PARTIAL', 'UNAVAILABLE'].includes(source.status)
    && source.freshness_status === 'UNVERIFIED'
    && (source.provider_time === null || typeof source.provider_time === 'string')
    && typeof source.retrieved_at === 'string'
    && Array.isArray(response.missing) && response.missing.every(item => isHomeRecord(item)
      && typeof item.field === 'string' && item.field.length <= 96 && Boolean(homeQuoteCode(item.code)))
    && (response.error_code === null || Boolean(homeQuoteCode(response.error_code)))
    && response.paper_data_eligible === false && response.model_input_authorized === false
    && response.execution_authority === false && response.cache_status === 'NOT_STORED';
}

function renderHomeIfindSecuritySearch(configuration) {
  const search = homeIfindSecuritySearch;
  const candidates = search.response?.candidates || [];
  const selected = search.selected;
  const status = search.busy ? '正在按原名称查询 iFinD；不会自动选择或自动报价。'
    : search.error || (search.response ? search.response.source.status === 'UNAVAILABLE'
      ? `名称检索不可用：${search.response.error_code || '未提供原因'}。请检查接口权限。`
      : candidates.length ? `返回 ${candidates.length} 个候选，请先明确选择，再读取报价。`
      : '未找到匹配证券；没有猜测代码，也没有回退其他来源。'
      : '尚未搜索。输入名称后主动点击，候选仅来自提供方本次返回。');
  return `<form class="home-ifind-form" data-home-ifind-search-form><label for="home-ifind-query">按证券名称查找<input id="home-ifind-query" class="input" data-home-ifind-query type="text" maxlength="30" autocomplete="off" placeholder="输入证券名称" value="${esc(search.query)}"></label>
    <button type="submit" class="btn" ${search.busy || !configuration.ready || !validHomeIfindSecurityQuery(search.query) ? 'disabled' : ''}>${search.busy ? '正在搜索…' : '搜索 iFinD 证券'}</button></form>
    <div data-home-ifind-search-results><p class="field-hint" role="status" aria-live="polite">${esc(status)}</p>
    ${candidates.length ? `<ul aria-label="iFinD 证券候选">${candidates.map((candidate,index) => `<li><button type="button" class="btn btn-sm" data-home-ifind-candidate="${index}" data-home-ifind-search-generation="${homeIfindSecuritySequence}" aria-pressed="${selected?.symbol === candidate.symbol && selected?.name === candidate.name}">${esc(candidate.name)} · ${esc(candidate.symbol)}</button></li>`).join('')}</ul>` : ''}
    ${selected ? `<form class="home-ifind-form" data-home-ifind-selected-form data-home-ifind-selected-generation="${selected.generation}" data-home-ifind-selected-symbol="${esc(selected.symbol)}"><p>已选择 ${esc(selected.name)} · ${esc(selected.symbol)}。本次报价将重新核对原名称与证券，不会修改图表或订单标的。</p>
      <button type="submit" class="btn btn-primary" ${homeIfindQuote.busy || search.busy || !configuration.ready ? 'disabled' : ''}>读取所选证券最新价</button>
      <button type="button" class="btn" data-home-ifind-selected-chart data-home-ifind-selected-generation="${selected.generation}" data-home-ifind-selected-symbol="${esc(selected.symbol)}" ${search.busy || !configuration.ready ? 'disabled' : ''}>查看所选证券一分钟图</button></form>` : ''}
    ${search.response && search.revisionUnverified ? '<p class="stale-hint">搜索来源配置变更无法核验；仅为本次手动候选，报价时仍须重新核对，不授予交易权限。</p>' : ''}</div>
    <p class="field-hint">名称检索最多接受 30 字，不自动修改输入。北交所证券须从提供方候选中明确选择，一分钟图将在读取前再次核对；直接代码和其他图表周期保持原限制。</p>`;
}

export function renderHomeIfindQuote(state, preferredSymbol = '') {
  syncHomeSourceAccount(state || {});
  syncHomeIfindQuoteConfiguration(state || {});
  const configuration = homeIfindConfiguration(state || {});
  if (!homeIfindQuote.initialized) {
    const raw = String(preferredSymbol || symbolsFor(state || {})[0] || '').trim().toUpperCase();
    const canonical = raw.match(/^CN\.(SH|SZ)\.(\d{6})$/);
    const candidate = canonical ? `${canonical[2]}.${canonical[1]}` : raw;
    homeIfindQuote.symbol = /^\d{6}\.(SH|SZ)$/.test(candidate) ? candidate : '';
    homeIfindQuote.initialized = true;
  }
  const response = homeIfindQuote.response;
  const source = response?.source;
  const validSymbol = /^\d{6}\.(SH|SZ)$/.test(homeIfindQuote.symbol);
  const status = homeIfindQuote.busy ? '正在向 iFinD 请求所选证券最新价；不会自动重试。'
    : homeIfindQuote.error || (response ? `提供方状态：${({OK:'已返回',PARTIAL:'部分返回',UNAVAILABLE:'不可用'})[source.status]}（${source.status}）。`
      : '尚未请求报价。只有主动点击获取才会连接提供方。');
  const prices = response ? `<dl class="home-ifind-prices">${[['latest','最新价'],['open','开盘'],['high','最高'],['low','最低']].map(([field,label]) =>
    `<div><dt>${label}</dt><dd>${response.quote[field] === null ? '未返回' : esc(response.quote[field])}</dd></div>`).join('')}</dl>
    <div class="home-ifind-times"><span>证券：${homeIfindQuote.viaSecurity ? `${esc(response.security.name)} · ` : ''}${esc(response.symbol)} · 来源：同花顺 iFinD</span>
    <span>提供方时间：${esc(source.provider_time || '未提供')}</span><span>${esc(homeQuoteAge(source.provider_time))}</span>
    <span>本机获取记录时间：${esc(source.retrieved_at || '未提供')}（不是提供方行情时间）</span></div>
    ${homeIfindQuote.revisionUnverified ? '<p class="stale-hint">来源配置变更无法核验。本次仅为手动只读观察，不能认定报价来自当前配置；没有自动重试或旧报价回退。</p>' : '<p class="field-hint">报价回执与本次请求的来源配置版本一致；不代表行情新鲜或获得交易授权。</p>'}
    ${response.error_code ? `<p class="field-hint">原原因：${esc(response.error_code)}</p>` : ''}
    ${response.missing.length ? `<ul class="field-hint">${response.missing.map(item => `<li>${esc(item.field)}：${esc(item.code)}</li>`).join('')}</ul>` : ''}` : '';
  return `<section class="home-ifind-quote" data-home-ifind-quote aria-labelledby="home-ifind-title" aria-busy="${homeIfindQuote.busy || homeIfindSecuritySearch.busy}">
    <div class="home-ifind-heading"><div><h3 id="home-ifind-title">iFinD 最新价 · 手动读取</h3><p class="field-hint">单证券独立观察，不替换上方图表、账户估值或订单价格。</p></div><a class="btn btn-sm" href="/settings.html#configured-history-panel">来源设置</a></div>
    ${renderHomeIfindSecuritySearch(configuration)}
    <form class="home-ifind-form" data-home-ifind-form><label for="home-ifind-symbol">按沪深代码观察证券<input id="home-ifind-symbol" class="input" data-home-ifind-symbol type="text" maxlength="9" autocomplete="off" placeholder="600000.SH" value="${esc(homeIfindQuote.symbol)}" ${homeIfindQuote.busy ? 'disabled' : ''}></label>
    <button type="submit" class="btn btn-primary" ${homeIfindQuote.busy || !configuration.ready || !validSymbol ? 'disabled' : ''}>${homeIfindQuote.busy ? '正在读取…' : '获取 iFinD 最新价'}</button></form>
    <p class="field-hint">${esc(configuration.label)}</p>${!homeIfindSourceRevision() ? '<p class="field-hint">来源配置变更无法核验；仅保留用户主动读取，不自动联网。</p>' : ''}${!validSymbol && homeIfindQuote.symbol ? '<p class="field-hint">请输入六位证券代码及 .SH 或 .SZ；此入口不猜测市场或回退其他来源。</p>' : ''}
    <div data-home-ifind-quote-result role="status" aria-live="polite"><p class="field-hint">${esc(status)}</p>${prices}</div>
    <p class="field-hint">仅展示本次返回。没有自动刷新，不保存为快照，也未获得模型分析、Paper 数据或交易执行授权。</p>
  </section>`;
}

function repaintHomeIfindQuote(root) {
  const host = root?.querySelector?.('[data-home-ifind-quote]');
  if (host) host.outerHTML = renderHomeIfindQuote(getState() || {}, selectedSymbol);
}

async function fetchHomeIfindQuote(root, selectedSecurity = null) {
  const scope = currentHomeScope();
  syncHomeIfindQuoteConfiguration(getState() || {});
  if (homeIfindQuote.busy || !scope.accountId || !homeIfindConfiguration(getState()).ready) return;
  const symbol = selectedSecurity?.symbol || homeIfindQuote.symbol;
  if (selectedSecurity) {
    if (selectedSecurity !== homeIfindSecuritySearch.selected || selectedSecurity.generation !== homeIfindSecuritySequence
        || selectedSecurity.query !== homeIfindSecuritySearch.query || !/^\d{6}\.(SH|SZ|BJ)$/.test(symbol)
        || !homeIfindSecuritySearch.response?.candidates?.some(item => item.symbol === symbol && item.name === selectedSecurity.name)) return;
  } else {
    if (!/^\d{6}\.(SH|SZ)$/.test(symbol)) return;
    resetHomeIfindSecuritySearch(true);
  }
  const configuration = homeIfindQuoteConfigurationSignature(getState());
  const expectedRevision = homeIfindSourceRevision();
  const sequence = ++homeIfindQuoteSequence;
  const controller = new AbortController();
  homeIfindQuoteController = controller;
  homeIfindQuote = {symbol,initialized:true,response:null,error:'',busy:true,revisionUnverified:!expectedRevision,viaSecurity:Boolean(selectedSecurity)};
  repaintHomeIfindQuote(root);
  const isCurrent = () => homeScopeIsCurrent(scope) && sequence === homeIfindQuoteSequence
    && homeIfindQuoteController === controller && homeIfindQuote.symbol === symbol
    && (!selectedSecurity || (homeIfindSecuritySearch.selected === selectedSecurity && selectedSecurity.generation === homeIfindSecuritySequence))
    && (!isPaperHome() || paperMarketSelectionCurrent(getState(), 'IFIND'))
    && configuration === homeIfindQuoteConfigurationSignature(getState());
  try {
    const response = await post('/api/workbench/configured_history_fetch',
      {provider_id:'IFIND',operation:selectedSecurity ? 'quote_by_security' : 'quote',symbol,
        ...(selectedSecurity ? {query:selectedSecurity.query} : {}),...(expectedRevision ? {expected_source_revision:expectedRevision} : {})}, {signal:controller.signal,timeoutMs:90_000});
    if (!isCurrent()) return;
    if (expectedRevision && (response?.source?.source_revision !== expectedRevision
      || response?.source?.source_revision_status !== 'TRACKED')) {
      homeIfindQuote.error = '报价回执未证明使用本次来源配置版本；旧版本或不同配置的报价未显示，请刷新来源设置后手动读取。';
    } else if (selectedSecurity && (!isHomeRecord(response?.security) || response.security.query !== selectedSecurity.query
      || response.security.symbol !== symbol || response.security.verification !== 'IFIND_GET_ENTITIES_RECHECKED'
      || typeof response.security.name !== 'string' || !response.security.name.trim() || response.security.name.length > 128)) {
      const code = homeQuoteCode(response?.error_code);
      homeIfindQuote.error = `所选证券未取得可核对的复查报价${code ? `：${code}` : ''}；未回退到直接代码报价。`;
    } else if (!validHomeIfindQuote(response, symbol)) {
      homeIfindQuote.error = '报价返回的证券、来源、价格字段或授权边界无法确认，未显示为成功。';
    } else homeIfindQuote.response = response;
  } catch (error) {
    if (!isCurrent()) return;
    const code = homeQuoteCode(manualPreviewErrorCode(error)) || 'IFIND_QUOTE_REQUEST_FAILED';
    homeIfindQuote.error = `iFinD 报价未取得：${code}。请检查来源配置或接口权限；不会自动重试或改用其他来源。`;
  } finally {
    if (isCurrent()) { homeIfindQuoteController = null; homeIfindQuote.busy = false; repaintHomeIfindQuote(root); }
  }
}

function stopHomeIfindQuote() {
  homeIfindQuoteCleanup?.();
  homeIfindQuoteCleanup = null;
  homeIfindQuoteRoot = null;
  resetHomeIfindQuote();
}

function wireHomeIfindQuote(root) {
  if (!root?.querySelector?.('[data-home-ifind-quote]') || homeIfindQuoteRoot === root) return;
  homeIfindQuoteCleanup?.();
  homeIfindQuoteRoot = root;
  const onSubmit = event => {
    if (!root.contains?.(event.target)) return;
    if (event.target?.matches?.('[data-home-ifind-search-form]')) {
      event.preventDefault?.(); return searchHomeIfindSecurity(root);
    }
    if (event.target?.matches?.('[data-home-ifind-selected-form]')) {
      event.preventDefault?.();
      const selected = homeIfindSecuritySearch.selected;
      if (selected && Number(event.target.getAttribute?.('data-home-ifind-selected-generation')) === selected.generation
        && event.target.getAttribute?.('data-home-ifind-selected-symbol') === selected.symbol) return fetchHomeIfindQuote(root,selected);
      return;
    }
    if (!event.target?.matches?.('[data-home-ifind-form]')) return;
    event.preventDefault?.();
    return fetchHomeIfindQuote(root);
  };
  const onClick = event => {
    const chartButton = event.target?.closest?.('[data-home-ifind-selected-chart]');
    if (chartButton && root.contains?.(chartButton) && !chartButton.disabled) {
      event.preventDefault?.();
      const scope = currentHomeScope();
      syncHomeIfindQuoteConfiguration(getState() || {});
      const selected = homeIfindSecuritySearch.selected;
      if (!scope.accountId || !selected || selected.generation !== homeIfindSecuritySequence
          || Number(chartButton.getAttribute?.('data-home-ifind-selected-generation')) !== selected.generation
          || chartButton.getAttribute?.('data-home-ifind-selected-symbol') !== selected.symbol
          || !homeIfindConfiguration(getState()).ready
          || !homeIfindSecuritySearch.response?.candidates?.some(item => item.symbol === selected.symbol && item.name === selected.name)) return;
      selectHomeSymbol(selected.symbol);
      selectHomeInterval('1m');
      selectHomeMarketProvider('IFIND');
      selectedIfindChart = {selected, scope, configuration:marketConfigurationSignature()};
      invalidateMarketRequest();
      const panel = chartButton.closest?.('[data-home-market-panel]');
      if (panel) {
        markMarketPanelPending(panel);
        void repaintMarketPanelForProvider(panel, true).catch(() => {
          if (panel.isConnected === false) return;
          const body = panel.querySelector?.('[data-market-body]');
          if (body) body.textContent = '一分钟图读取失败，请重新读取所选证券。';
          panel.setAttribute('aria-busy', 'false');
        });
      }
      return;
    }
    const button = event.target?.closest?.('[data-home-ifind-candidate]');
    if (!button || !root.contains?.(button) || button.disabled) return;
    event.preventDefault?.();
    return selectHomeIfindSecurity(root,Number(button.getAttribute('data-home-ifind-candidate')),
      Number(button.getAttribute('data-home-ifind-search-generation')));
  };
  const onInput = event => {
    if (!root.contains?.(event.target)) return;
    if (event.target?.matches?.('[data-home-ifind-query]')) {
      const input = event.target;
      const value = String(input.value || '');
      const start = input.selectionStart, end = input.selectionEnd;
      resetHomeIfindSecuritySearch(); invalidateHomeIfindQuoteOnly();
      homeIfindSecuritySearch.query = value;
      if (event.isComposing) {
        // Keep the live Chinese IME input mounted; invalidate only old results.
        const host = root.querySelector?.('[data-home-ifind-quote]');
        const results = host?.querySelector?.('[data-home-ifind-search-results]');
        const quote = host?.querySelector?.('[data-home-ifind-quote-result]');
        if (results) results.textContent = '正在编辑名称，旧候选已清除。';
        if (quote) quote.textContent = '观察证券正在修改，旧报价已清除。';
        return;
      }
      repaintHomeIfindQuote(root);
      const next = root.querySelector?.('[data-home-ifind-query]');
      next?.focus?.({preventScroll:true});
      if (typeof start === 'number') next?.setSelectionRange?.(start,end);
      return;
    }
    if (!event.target?.matches?.('[data-home-ifind-symbol]')) return;
    const value = String(event.target.value || '').trim().toUpperCase();
    resetHomeIfindSecuritySearch(true);
    homeIfindQuoteSequence += 1;
    homeIfindQuoteController?.abort(); homeIfindQuoteController = null;
    homeIfindQuote = {symbol:value,initialized:true,response:null,error:'',busy:false};
    const input = event.target;
    const start = input.selectionStart, end = input.selectionEnd;
    repaintHomeIfindQuote(root);
    const next = root.querySelector?.('[data-home-ifind-symbol]');
    next?.focus?.({preventScroll:true});
    if (typeof start === 'number') next?.setSelectionRange?.(start,end);
  };
  const onCompositionEnd = event => {
    if (event.target?.matches?.('[data-home-ifind-query]')) return onInput({target:event.target,isComposing:false});
  };
  const onNavigation = () => {
    const view = String(globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
    if (view && view !== 'home') stopHomeIfindQuote();
  };
  const onPageHide = event => {
    stopHomeIfindQuote();
    if (event.persisted) globalThis.window?.addEventListener?.('pageshow', () => {
      const view = String(globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
      if ((!view || view === 'home') && root.isConnected !== false) {
        repaintHomeIfindQuote(root); wireHomeIfindQuote(root);
      }
    }, {once:true});
  };
  root.addEventListener?.('submit',onSubmit); root.addEventListener?.('input',onInput); root.addEventListener?.('click',onClick); root.addEventListener?.('compositionend',onCompositionEnd);
  globalThis.window?.addEventListener?.('hashchange',onNavigation);
  globalThis.window?.addEventListener?.('pagehide',onPageHide);
  homeIfindQuoteCleanup = () => {
    root.removeEventListener?.('submit',onSubmit); root.removeEventListener?.('input',onInput); root.removeEventListener?.('click',onClick); root.removeEventListener?.('compositionend',onCompositionEnd);
    globalThis.window?.removeEventListener?.('hashchange',onNavigation);
    globalThis.window?.removeEventListener?.('pagehide',onPageHide);
  };
}

// 空态只给能真的发生的事：只有后端确实报告「内置免 Key 源对本账户就绪」时才给
// 一键按钮，否则只给设置入口，不伪造能力。
export function sourceWaitAction(state) {
  if (!paperChartAccountKey(state)) {
    const message = state?.local_sandbox?.enabled === true
      ? '本图表行情来源绑定严格 Paper 账户。本地沙盒是独立账户，不能代替严格 Paper 账户准备；完成首次启动确认并准备严格 Paper 账户后，才能为该账户选择行情来源。'
      : '完成首次启动确认并准备账户后，这里才能选择行情来源。';
    return '<div class="market-source-empty-actions"><p class="field-hint">' + esc(message) + '</p>'
      + '<div class="toolbar-inline"><button type="button" class="btn btn-sm" data-act="nav" data-view="setup">查看账户准备与启动条件</button></div></div>';
  }
  if (paperMarketSelectionKey(state, 'AKSHARE')) {
    return '<div class="market-source-empty-actions"><p class="field-hint">内置免 Key 数据源（腾讯 / 东财日线）已就绪，可以直接看图。</p>'
      + '<div class="toolbar-inline"><button type="button" class="btn btn-sm btn-primary" data-market-use-builtin>用内置源看日线</button>'
      + '<a class="btn btn-sm" href="/settings.html#data-source-title">来源设置</a></div></div>';
  }
  return '<div class="market-source-empty-actions"><p class="field-hint">这台机器还没有就绪的内置数据源；到来源设置里注册一个之后就能看图。</p>'
    + '<div class="toolbar-inline"><a class="btn btn-sm" href="/settings.html#data-source-title">去来源设置</a></div></div>';
}

function renderMarketQuotePicker(state, selected, interval, providerId) {
  const actual = isPaperHome();
  const accountReady = actual && Boolean(paperChartAccountKey(state));
  const publicDaily = actual && publicDailyChartSource(state, selected, interval);
  const autoAllowed = actual && paperAutoQuoteAllowed(state, selected, interval);

  const sourceOptions = MARKET_SOURCES.map((source) => {
    const unavailable = actual && source.id && !(publicDaily && source.id === 'AKSHARE') && !paperMarketSelectionKey(state, source.id);
    const label = actual
      ? source.id ? '本次锁定 · ' + source.label : autoAllowed ? '自动选择报价来源' : '请选择行情来源'
      : source.label;
    const selectedOption = source.id === providerId;
    return `<option value="${esc(source.id)}"${selectedOption ? ' selected' : ''}${unavailable ? ' disabled' : ''}>${esc(label)}${unavailable && accountReady ? '（未就绪）' : ''}</option>`;
  }).join('');
  return '<div class="market-source-picker"><label class="field-hint">本图表数据源<select class="select" data-market-provider aria-label="本图表数据源"'
    + (actual && !autoAllowed ? ' disabled' : '') + '>' + sourceOptions + '</select></label>'
    + '<p class="field-hint">自动或锁定仅针对本窗口报价请求。<a href="/settings.html#data-source-title">查看账户来源设置</a></p></div>';
}

function savedDailyScope(state, symbol, interval, providerId) {
  if (!isPaperHome() || interval !== '1d' || (providerId && providerId !== 'AKSHARE')
      || !publicChartSymbol(symbol) || !chartSymbolsFor(state).includes(symbol)) return null;
  const source = paperMarketSource(state, 'AKSHARE');
  const config = state?.account_configuration?.configuration;
  if (state?.account_configuration?.status !== 'CONFIGURED' || config?.data_binding_id !== 'AKSHARE'
      || !config.account_id || !config.digest || source?.display !== true || source.configuration_error
      || source.adapter_status !== 'RESEARCH_ADAPTER_READY'
      || typeof source.adapter_provider_id !== 'string'
      || !source.adapter_provider_id.startsWith('akshare-tencent-sina@')) return null;
  return {key:JSON.stringify([homeScopeEpoch, config.account_id, config.digest, symbol,
    source.adapter_provider_id, source.source_revision]),
    symbol, adapter:source.adapter_provider_id};
}

const savedDailyReceivedAt = new Intl.DateTimeFormat('zh-CN', {
  timeZone:'Asia/Shanghai', year:'numeric', month:'2-digit', day:'2-digit',
  hour:'2-digit', minute:'2-digit', hourCycle:'h23',
});

function renderSavedDailyResult(result) {
  if (!result) return '<p class="field-hint" role="status">正在读取已保存日线…</p>';
  if (result.error) return `<p class="field-hint" role="status">${esc(result.error)}</p>`;
  const {bars, data} = result;
  const last = bars.at(-1);
  return `<p class="field-hint">历史留存 · 腾讯日线（AKShare）· 不复权</p>
    <div class="quote-line"><strong>${esc(money(last.close))}</strong><span class="quote-context">${esc(last.time)} 留存收盘</span></div>
    <p class="field-hint">留存数据接收时间 ${esc(savedDailyReceivedAt.format(new Date(data.retrieved_at)))}（北京时间）</p>
    ${marketChart(bars)}`;
}

function renderSavedDailyHistory(state, symbol, interval, providerId) {
  const scope = savedDailyScope(state, symbol, interval, providerId);
  if (!scope) return '';
  const open = savedDailyHistory?.key === scope.key;
  return `<details class="paper-home-disclosure" data-market-saved-daily="${esc(scope.key)}"${open ? ' open' : ''}>
    <summary data-market-saved-daily-toggle>已保存日线</summary>
    <div data-market-saved-daily-result>${open ? renderSavedDailyResult(savedDailyHistory.result) : ''}</div>
  </details>`;
}

async function readSavedDailyHistory(details) {
  if (!details.isConnected) return;
  const key = details.dataset.marketSavedDaily;
  if (!details.open) {
    if (savedDailyHistory?.key === key) savedDailyHistory = null;
    details.querySelector('[data-market-saved-daily-result]').replaceChildren();
    return;
  }
  const currentScope = () => {
    const state = getState();
    return savedDailyScope(state, selectedSymbol, selectedInterval, homeChartProvider(state, selectedSymbol, selectedInterval));
  };
  const scope = currentScope();
  if (!scope || scope.key !== key || savedDailyHistory?.key === key) return;
  const slot = savedDailyHistory = {key, result:null};
  details.querySelector('[data-market-saved-daily-result]').innerHTML = renderSavedDailyResult(null);
  try {
    const result = await get('/api/market-data?' + new URLSearchParams({
      symbol:scope.symbol, interval:'1d', provider_id:'AKSHARE', history_mode:'LOCAL_HISTORY',
    }));
    const {data, bars, quote} = result ?? {};
    if (result?.symbol !== scope.symbol || result.interval !== '1d' || result.source_mode !== 'LOCAL_HISTORY'
        || result.instrument_id !== canonicalPaperInstrumentId(scope.symbol)
        || data?.source_key !== 'AKSHARE' || data.provider_id !== scope.adapter || data.upstream !== 'TENCENT'
        || typeof data.provider_contract_id !== 'string'
        || !data.provider_contract_id.startsWith('akshare-stock-zh-a-hist-tx-tencent-daily@')
        || data.origin !== 'LOCAL_TENCENT_DAILY_HISTORY' || data.transport !== 'LOCAL_RECEIPT'
        || data.cache_status !== 'STORED' || data.freshness_status !== 'HISTORICAL' || data.price_basis !== 'RAW'
        || data.fresh_at !== null || data.display_only !== true || data.paper_data_eligible !== false
        || data.model_input_authorized !== false || data.execution_authority !== false
        || !Number.isFinite(Date.parse(data.retrieved_at)) || !Array.isArray(bars) || !bars.length
        || !bars.every(bar => validChartBar(bar, '1d'))
        || quote?.last !== bars.at(-1).close || quote.as_of !== bars.at(-1).time) {
      throw new Error('SAVED_DAILY_RESPONSE_INVALID');
    }
    slot.result = result;
  } catch (error) {
    slot.result = {error:error?.code === 'MARKET_TENCENT_HISTORY_NOT_RETAINED' || error?.body?.error === 'MARKET_TENCENT_HISTORY_NOT_RETAINED'
      ? '当前账户尚未留存此标的的腾讯日线。' : '未能确认所选标的的历史留存。请收起后重试。'};
  }
  // Only paint the archive disclosure. Quotation state owns its own request and DOM regions.
  if (savedDailyHistory !== slot || currentScope()?.key !== key || !isActivePaperHome()) return;
  const active = document.querySelector('[data-market-saved-daily][open]');
  if (active?.dataset.marketSavedDaily === key) {
    active.querySelector('[data-market-saved-daily-result]').innerHTML = renderSavedDailyResult(slot.result);
  }
}

function formatCompactCnyFlow(value) {
  const n = Number(value);
  if (value == null || value === '' || !Number.isFinite(n)) return '';
  const sign = n > 0 ? '+' : n < 0 ? '-' : '';
  const abs = Math.abs(n);
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`;
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(1)}万`;
  return `${sign}${abs.toFixed(0)}元`;
}

function renderPinganRealtimeStrip(state, market, interval) {
  const pa = market?.pingan_realtime;
  const isMinute = ['timeshare', '1m', '5m', '15m', '30m', '60m'].includes(interval);
  if (pa && pa.price != null) {
    const pctNum = Number(pa.change_pct);
    const pctTone = Number.isFinite(pctNum) ? (pctNum > 0 ? 'pos' : pctNum < 0 ? 'neg' : '') : '';
    const pctText = pa.change_pct != null && Number.isFinite(pctNum)
      ? `${pctNum >= 0 ? '+' : ''}${pctNum.toFixed(2)}%` : '';
    const flowText = formatCompactCnyFlow(pa.main_net_inflow);
    const flowTone = Number(pa.main_net_inflow) > 0 ? 'pos' : Number(pa.main_net_inflow) < 0 ? 'neg' : '';
    const metrics = [
      `<strong class="${pctTone}">¥${esc(money(pa.price))}${pctText ? ` (${esc(pctText)})` : ''}</strong>`,
      flowText ? `<span>主力净流入 <strong class="${flowTone}">${esc(flowText)}</strong></span>` : '',
      pa.turnover_pct != null ? `<span>换手 ${esc(String(pa.turnover_pct))}%</span>` : '',
      pa.pe_ttm != null || pa.pb != null
        ? `<span>PE ${esc(pa.pe_ttm != null ? String(pa.pe_ttm) : '—')} / PB ${esc(pa.pb != null ? String(pa.pb) : '—')}</span>`
        : '',
      pa.as_of ? `<span class="pingan-rt-time">${esc(marketTimestamp(pa.as_of))}</span>` : '',
    ].filter(Boolean).join('');
    const minuteUpstream = String(market?.data?.upstream || market?.data?.source_key || '').toUpperCase();
    const minuteSourceCn = minuteUpstream.includes('TENCENT') ? '腾讯分钟'
      : minuteUpstream.includes('EASTMONEY') || minuteUpstream.includes('EFINANCE') ? '东财分钟'
      : '新浪';
    const note = isMinute
      ? `<span class="pingan-rt-note">分钟 K 线：公开分钟源（${minuteSourceCn}） · 实时快照与资金流：平安证券 AI Skill（仅展示与投研）</span>`
      : '<span class="pingan-rt-note">平安证券 AI Skill 优先数据源（仅展示与投研，不作撮合依据）</span>';
    return `<div class="pingan-realtime-strip" data-pingan-realtime-strip>
      <div class="pingan-rt-row"><span class="pill pill-positive">平安实时</span>${metrics}</div>
      ${note}
    </div>`;
  }
  const source = paperMarketSource(state, 'PINGAN_SKILL');
  if (market?.pingan_fallback_reason && source?.verified === true) {
    return `<p class="field-hint" data-pingan-fallback-hint>平安证券 API 本次暂未返回（${esc(market.pingan_fallback_reason)}），已自动回退到公开行情源。</p>`;
  }
  return '';
}

function friendlyMarketSourceName(returnedSource, market, interval) {
  if (!returnedSource) return '';
  const isMinute = ['timeshare', '1m', '5m', '15m', '30m', '60m'].includes(interval);
  if (returnedSource === 'PINGAN_SKILL') return '平安证券 AI Skill';
  if (returnedSource === 'TENCENT_MINUTE' && isMinute) {
    return market?.pingan_realtime ? '腾讯分钟 + 平安实时' : '腾讯分钟';
  }
  if (String(returnedSource).startsWith('akshare') && isMinute) {
    return market?.pingan_realtime ? 'AKShare 新浪分钟 + 平安实时' : 'AKShare · 新浪分钟';
  }
  if (market?.pingan_realtime) return `${returnedSource} + 平安实时`;
  return returnedSource;
}

function marketPanel(state, selected, interval, market, error, stale = false, providerId = selectedMarketProviderId, unavailable = false, revisionUnverified = false, pending = false) {
  const actual = isPaperHome();
  const accountReady = actual && Boolean(paperChartAccountKey(state));
  const waitForSource = actual && error?.code === 'PAPER_HOME_MARKET_WAIT';
  const publicDaily = actual && publicDailyChartSource(state, selected, interval);
  const quote = market?.quote;
  const data = market?.data || {};
  const returnedSource = data.provider || data.provider_id || data.source_key;
  const change = quote?.change == null ? '—' : (Number(quote.change) >= 0 ? '+' : '') + money(quote.change);
  const percentage = quote?.change_pct == null ? '' : ' (' + (Number(quote.change_pct) >= 0 ? '+' : '') + Number(quote.change_pct).toFixed(2) + '%)';
  const tone = Number(quote?.change) > 0 ? 'pos' : Number(quote?.change) < 0 ? 'neg' : '';
  const isDaily = interval === '1d';
  const basisLabel = data.provider_id === 'IFIND' ? '末根 K 线收盘 · 无可信昨收，不计算涨跌' : isDaily ? (chartTeamLayout ? '较上一条可核对日线收盘' : '较上一交易日') : interval === '1w' ? '较上一周 K' : interval === '1mo' ? '较上一月 K' : '较上一根 K 线';
  const aggregation = data.aggregation;
  const aggregationHint = aggregation
    ? '<p class="field-hint">由 RAW 日线聚合；仅含已取得日线，不承诺完整周期。观察范围 '
      + esc(aggregation.first_observed) + ' 至 ' + esc(aggregation.last_observed) + '。</p>'
    : '';
  const staleHint = stale && market
    ? '<div class="stale-hint">当前同一标的、周期与来源请求读取失败，暂显上次成功数据；实际来源 '
      + esc(returnedSource || '尚未返回') + '，行情时间 ' + esc(marketTimestamp(quote?.as_of)) + '。请求错误：'
      + esc(marketErrorText(error)) + '。仅供参考。</div>'
    : '';
  const overlays = selected ? buildOverlays(state, selected, market?.bars) : {};
  const retryButton = error && (!actual || !unavailable)
    ? '<button class="btn btn-sm" type="button" data-act="refresh">重试行情</button>'
    : '';
  const observedSelection = error?.body?.source_selection || market?.source_selection;
  const quoteSelection = observedSelection?.QUOTE || observedSelection;
  const selectionText = !stale && !unavailable ? marketSourceSelectionText(quoteSelection) : '';
  const waitingStatus = !selected ? '添加自选后查看日 K' : pending ? '正在读取自动行情'
    : waitForSource ? (accountReady ? '尚未选择已确认的行情来源' : '数据尚未就绪')
      : '未取得本次行情';
  const dataTime = quote?.as_of ? marketTimestamp(quote.as_of) : '未知';
  const compactSourceStatus = selectionText ? marketSourceSelectionText({
    ...quoteSelection, current_source: quoteSelection.current_source || returnedSource || '未知',
    data_at: quote?.as_of ? dataTime : quoteSelection.data_at || dataTime,
  }) : [
    stale ? '上次成功行情' : quote?.as_of ? '' : waitingStatus,
    '来源 ' + (returnedSource || '未知'), '数据时间 ' + dataTime,
  ].filter(Boolean).join(' · ');
  const sourceStatus = actual && chartTeamLayout ? esc(compactSourceStatus)
    : !selected && actual ? '添加自选后查看日 K' : pending ? '正在读取自动行情' : selectionText
      ? esc(selectionText) : quote?.as_of
      ? '行情时间 ' + esc(marketTimestamp(quote.as_of)) + ' · 返回来源 ' + esc(returnedSource || '尚未返回')
      : actual ? waitingStatus : '请求来源 ' + esc(marketSourceLabel(providerId)) + ' · 等待实际来源响应';
  const lastBarStatus = isDaily ? dailyBarCompletionLabel(market?.bars?.at(-1)?.completion_status) : '';
  const quoteStatus = isDaily ? dailyBarCompletionLabel(quote?.observation_status)
    : quote?.observation_status === 'STALE' ? '分钟报价已过时'
      : quote?.observation_status === 'RECENT_LABEL' ? '分钟报价时间标签较近' : '';
  const sourceTiming = [...new Set([lastBarStatus, quoteStatus,
    data.fresh_at ? '本机读取时间 ' + marketTimestamp(data.fresh_at) : '',
  ].filter(Boolean))].map(value => ' · ' + esc(value)).join('');
  const intervalNotice = providerId === 'IFIND'
    ? '<p class="field-hint">iFinD 只提供日 K 与一分钟；其他周期不自动聚合、不切换来源。末根收盘与下方手动最新价独立展示。</p>'
    : DAILY_ONLY_MARKET_SOURCES.has(providerId)
    ? '<p class="field-hint">所选来源只接受日线。其他周期会明确显示不可用，不会改周期、换来源或回退到自动路线。</p>'
    : '';
  const unavailableMessage = pending
    ? '<p class="field-hint" role="status">正在读取行情…</p>'
    : unavailable ? '<div class="lock-hint" role="status">' + esc(error?.message || '所选来源不支持当前周期。') + '</div>' + (waitForSource ? sourceWaitAction(state) : '')
    : error && !stale
      ? '<div class="lock-hint">' + esc(marketErrorText(error)) + '</div>' + (waitForSource ? sourceWaitAction(state) : '')
      : marketChart(market?.bars, overlays, interval, market);
  const technical = marketEvidence(market);
  const ifindQuote = (!actual || (providerId === 'IFIND' && paperMarketSelectionCurrent(state, providerId)))
    ? renderHomeIfindQuote(state, selected) : '';
  const chartTools = actual ? paperHomeChartSymbols(state, selected, interval === '1d' ? quote : null) : '';
  const sourcePicker = renderMarketQuotePicker(state, selected, interval, providerId);
  const desk = actual && state.local_sandbox?.enabled;
  const watch = desk ? state.local_sandbox.multi_agent?.watchlist_items : null;
  const selectedItem = Array.isArray(watch) ? watch.find(item => item.symbol === selected) : watch?.[selected];
  const stockName = selectedItem?.name || state.local_sandbox?.chart_watchlist_names?.[selected];
  const deskTitle = stockName && stockName !== selected ? esc(stockName) : esc(selected || '选择标的');
  const permission = typeof selectedItem?.auto_trade_enabled === 'boolean' ? `<button type="button" class="btn btn-sm" data-act="sandbox-watchlist-auto-trade" data-sandbox-symbol="${esc(selected)}" data-enabled="${selectedItem.auto_trade_enabled}" aria-pressed="${selectedItem.auto_trade_enabled}">${selectedItem.auto_trade_enabled ? '允许自动模拟交易' : '仅观察'}</button>` : '';
  const friendlySource = friendlyMarketSourceName(returnedSource, market, interval);
  const deskSource = `<div class="desk-quote-source" data-market-brief>${esc(stale ? '上次成功行情' : friendlySource || waitingStatus)}${quote?.as_of ? ' · ' + esc(dataTime) : ''}</div>`;
  const lastBar = market?.bars?.at(-1);
  const deskPrices = `<div class="desk-price-line" data-desk-price>
    <strong class="${tone}">${known(quote?.last)}</strong>${quote?.change != null ? `<span class="${tone}" title="${esc(basisLabel)}">${change}${percentage}</span>` : ''}
    ${lastBar ? `<dl>${[['开', 'open'], ['高', 'high'], ['低', 'low']].map(([label, key]) => `<div><dt>${label}</dt><dd>${known(lastBar[key])}</dd></div>`).join('')}</dl>` : ''}
    ${retryButton}</div>`;
  return '<section class="card workbench-market" data-home-market-panel aria-busy="false"'
    + (actual ? ' data-paper-home-chart-revision="' + paperChartViewRevision + '"' : '')
    + '>' + (desk ? chartTools + `<div class="desk-instrument"><div><h3>${deskTitle}</h3>${stockName && stockName !== selected ? ` <span>${esc(selected)}</span>` : ''}${deskSource}</div>${deskPrices}${permission}</div>` : '<div class="card-h"><div><span class="eyebrow">行情观察</span><h2>' + esc(actual ? '专业 K 线' : (selected || '未选择标的')) + '</h2><div class="sub" data-market-source-status>'
    + (actual ? esc(selected || '未选择标的') + ' · ' : '') + sourceStatus + sourceTiming + '</div></div></div>'
    + chartTools)
    + (actual ? '' : sourcePicker)
    + (providerId === 'IFIND' && (!actual || !waitForSource) ? '<p class="field-hint">' + (homeIfindSourceRevision() ? '按已确认的来源配置版本读取。' : '来源配置变更无法核验；不会自动请求或回退旧图。')
      + ' <button type="button" class="btn btn-sm" data-market-fetch-once' + (marketInFlight ? ' disabled' : '') + '>手动读取一次</button></p>' : '')
    + (revisionUnverified && market ? '<p class="stale-hint">本次为手动只读观察；来源配置变更无法核验，不能认定这是当前配置的有效回执。刷新后需重新手动获取，不作新鲜性或执行依据。</p>' : '')
    + (actual ? '' : intervalNotice + technical)
    + '<div class="interval-tabs" role="group" aria-label="K 线周期">' + Object.entries(INTERVALS).map(([value, label]) => '<button type="button" class="btn btn-sm ' + (value === interval ? 'is-selected' : '') + '" data-market-interval="' + value + '" aria-pressed="' + (value === interval) + '"' + (marketIntervalSupported(providerId,value) ? '' : ' disabled title="当前来源不支持此周期"') + '>' + label + '</button>').join('')
    + (INTRADAY_UI_INTERVALS.has(interval) ? '<button type="button" class="btn btn-sm market-auto-refresh-btn" data-market-auto-refresh aria-pressed="' + marketAutoRefreshEnabled + '" title="仅在 A 股盘中时段且页面可见时每 15 秒自动刷新">' + (marketAutoRefreshEnabled ? '盘中自动刷新：开' : '盘中自动刷新：关') + '</button>' : '')
    + '</div>'
    + renderSavedDailyHistory(state, selected, interval, providerId)
    + '<div data-market-body>'
    + (!desk && selected && (!actual || !waitForSource) ? '<div class="quote-line"><strong>' + known(quote?.last) + '</strong><span class="' + tone + '">' + change + percentage + '</span><span class="quote-context">' + basisLabel + (isDaily ? '' : ' · 非当日涨跌') + '</span>' + retryButton + '</div>' : '')
    + renderPinganRealtimeStrip(state, market, interval) + staleHint + aggregationHint + unavailableMessage + '</div>'
    + (actual ? marketSourceDetails(selected, interval, providerId,
      (desk ? '<p data-market-source-status>' + sourceStatus + sourceTiming + '</p>' : '') + sourcePicker + intervalNotice + '<div data-market-technical>' + technical + '</div>' + ifindQuote,
      paperHomeDetailOpen('[data-market-purpose-details]')) : ifindQuote) + '</section>';
}

function updateSandboxChartMarketContext(symbol, payload) {
  const referencePrice = String(payload?.quote?.last ?? '');
  const quoteSource = referencePrice
    ? String(payload?.data?.origin || payload?.data?.source_key || 'LOCAL_RETAINED_DAILY') : '';
  const bars = Array.isArray(payload?.bars) ? payload.bars : [];
  setLocalSandboxMarketContext({ symbol, referencePrice, quoteSource, asOf: payload?.quote?.as_of, bars });
  return { symbol, referencePrice, quoteSource };
}

function refreshSandboxTicketQuote(symbol, payload) {
  const prior = getLocalSandboxMarketContext();
  const next = updateSandboxChartMarketContext(symbol, payload);
  const ticket = document.querySelector?.('[data-home-local-sandbox-panel] [data-sandbox-order-form]');
  const input = ticket?.querySelector('#sandbox-order-symbol');
  const price = ticket?.querySelector('#sandbox-order-price');
  if (!ticket || !input || !price) return;
  const oldSymbol = ticket.dataset.sandboxMarketSymbol;
  const followsChart = input.value === oldSymbol;
  const switched = oldSymbol !== symbol;
  if (switched) {
    ticket.dataset.sandboxMarketSymbol = symbol;
    ticket.dataset.draftScope = symbol;
    if (followsChart) {
      input.value = symbol;
      price.value = '';
      ticket.querySelector('[data-sandbox-ticket-resolution]')?.replaceChildren();
      for (const stale of ticket.querySelectorAll('[data-sandbox-preview], [data-sandbox-feedback]')) stale.remove();
    }
  }
  const wasDefaultPrice = (switched || price.value === (ticket.dataset.sandboxRefPrice || (prior.symbol === symbol ? prior.referencePrice : '')))
    && document.activeElement !== price;
  ticket.dataset.sandboxRefPrice = next.referencePrice;
  ticket.dataset.sandboxQuoteSource = next.quoteSource;
  const reference = ticket.querySelector('[data-sandbox-ticket-reference]');
  const visibleReference = input.value === symbol ? next.referencePrice : '';
  if (wasDefaultPrice && followsChart) price.value = visibleReference;
  if (reference) reference.textContent = visibleReference ? ` · 当前参考 ¥${visibleReference}` : '';
  price.placeholder = visibleReference ? `默认 ¥${visibleReference}` : '请输入价格，如 8.05';
}

function patchSandboxDockSelection(state, { quoteOnly = false } = {}) {
  const dock = document.querySelector('[data-home-local-sandbox-panel]');
  if (!dock) return;
  const template = document.createElement('template');
  template.innerHTML = renderLocalSandboxTradingPanel(state, getLocalSandboxMarketContext());
  if (quoteOnly) {
    const quote = template.content.querySelector('[data-act="sandbox-sync-quote"]');
    const ledger = dock.querySelector('.sandbox-dock-topline [data-act="nav"]');
    if (quote && ledger) ledger.before(quote);
    return;
  }
  for (const selector of ['.sandbox-dock-topline', '[data-sandbox-tab-panel="positions"]']) {
    const next = template.content.querySelector(selector);
    if (next) dock.querySelector(selector)?.replaceWith(next);
  }
  for (const selector of ['[data-sandbox-tab-panel="ticket"]', '[data-sandbox-tab-panel="autopilot"]']) {
    const next = template.content.querySelector(selector);
    if (next) {
      const current = dock.querySelector(selector);
      if (current) current.hidden = next.hidden;
    }
  }
}

function patchSandboxMarketPanel(panel, markup) {
  const template = document.createElement('template');
  template.innerHTML = markup;
  const nextPanel = template.content.firstElementChild;
  panel.setAttribute('data-paper-home-chart-revision', nextPanel.getAttribute('data-paper-home-chart-revision'));
  for (const capsule of panel.querySelectorAll('[data-sandbox-watchlist-item]')) {
    const next = nextPanel.querySelector(`[data-sandbox-watchlist-item="${CSS.escape(capsule.dataset.sandboxWatchlistItem)}"]`);
    if (!next) continue;
    capsule.dataset.selected = next.dataset.selected;
    capsule.querySelector('[data-market-symbol]').setAttribute('aria-pressed', next.dataset.selected);
    capsule.querySelector('[data-desk-watch-quote]').replaceChildren(...next.querySelector('[data-desk-watch-quote]').childNodes);
  }
  for (const child of [...panel.children]) {
    if (!child.matches('.desk-watch-tools, .desk-watch-strip')) child.remove();
  }
  for (const child of [...nextPanel.children]) {
    if (!child.matches('.desk-watch-tools, .desk-watch-strip')) panel.append(child);
  }
}

async function repaintMarketPanelForProvider(panel, manual = false, completed = null, { keepWatchlist = false } = {}) {
  const state = getState();
  if (!state && isWorkbenchDisconnected()) return;
  if (!state) {
    const body = panel?.querySelector('[data-market-body]');
    if (body) body.textContent = '工作台状态不可用，当前图表无法读取。';
    panel?.setAttribute('aria-busy', 'false');
    return;
  }
  const symbol = selectedSymbol;
  const interval = selectedInterval;
  const providerId = homeChartProvider(state, symbol, interval);
  const result = completed || await readMarket(symbol, interval, providerId, {manual});
  if (result.superseded || result.token !== marketRequestToken || !getState()) return;
  if (typeof document === 'undefined') return;
  const activePanel = document.querySelector?.('[data-home-market-panel]');
  if (!activePanel || (!manual && activePanel !== panel)) return;
  if (isPaperHome() && state.local_sandbox?.enabled === true) refreshSandboxTicketQuote(symbol, result.payload);
  const activeElement = document.activeElement;
  const focusTarget = isPaperHome() && activePanel.contains?.(activeElement)
    ? ['[data-market-provider]', '[data-market-fetch-once]'].find(selector => activeElement?.matches?.(selector)) : null;
  const markup = marketPanel(state, symbol, interval, result.payload, result.error, result.stale, providerId, result.unavailable, result.revisionUnverified);
  if (keepWatchlist) {
    patchSandboxMarketPanel(activePanel, markup);
    activePanel.setAttribute('aria-busy', 'false');
    patchSandboxDockSelection(state, { quoteOnly: true });
    wireHomeIfindQuote(document.getElementById?.('view-root'));
    return;
  }
  if (completed) {
    // Keep the watchlist form, interval tabs, and source controls in place while a background quote resolves.
    const template = document.createElement('template');
    template.innerHTML = markup;
    for (const selector of ['[data-market-source-status]', '[data-market-brief]', '[data-desk-price]', '[data-selected="true"] [data-desk-watch-quote]', '[data-market-body]', '[data-market-technical]']) {
      const current = activePanel.querySelector(selector);
      const next = template.content.querySelector(selector);
      if (selector === '[data-market-body]' && current && next && refreshExpandedMarketChart(current, next)) continue;
      if (current && next) current.replaceChildren(...next.childNodes);
    }
    return;
  }
  activePanel.outerHTML = markup;
  if (isPaperHome()) {
    if (focusTarget) document.querySelector?.('[data-home-market-panel]')?.querySelector(focusTarget)?.focus({preventScroll:true});
    wireHomeIfindQuote(document.getElementById?.('view-root'));
  }
}


function paperChartReadout(svg, index) {
  const tooltip = svg.parentElement?.querySelector('[data-role="chart-tooltip"]');
  const vertical = svg.querySelector('[data-role="ch-x"]');
  const horizontal = svg.querySelector('[data-role="ch-y"]');
  if (!tooltip || !vertical || !horizontal) return;
  if (index === null) {
    svg.removeAttribute('data-paper-chart-index');
    tooltip.hidden = true;
    tooltip.classList?.remove?.('visible');
    vertical.setAttribute('visibility', 'hidden');
    horizontal.setAttribute('visibility', 'hidden');
    return;
  }
  if (svg.getAttribute('data-paper-chart-index') === String(index)) return;
  const candle = svg.querySelector(`[data-paper-chart-candle][data-idx="${index}"]`);
  const x = candle?.getAttribute('x1'), y = candle?.getAttribute('data-close-y');
  const text = candle?.getAttribute('data-paper-chart-readout');
  if (!text || x === null || y === null) return;
  svg.setAttribute('data-paper-chart-index', String(index));
  vertical.setAttribute('x1', x);
  vertical.setAttribute('x2', x);
  horizontal.setAttribute('y1', y);
  horizontal.setAttribute('y2', y);
  vertical.setAttribute('visibility', 'visible');
  horizontal.setAttribute('visibility', 'visible');
  tooltip.textContent = text;
  tooltip.hidden = false;
  tooltip.classList?.add?.('visible');
}

function wirePaperHomeChartReadouts(doc) {
  const chartFor = event => isPaperHome() && event.target?.closest?.('.paper-home [data-paper-home-chart]');
  const locate = event => {
    const svg = chartFor(event);
    if (!svg) return;
    const rect = svg.getBoundingClientRect();
    const width = Number(svg.getAttribute('data-plot-width'));
    const start = Number(svg.getAttribute('data-plot-start'));
    const end = Number(svg.getAttribute('data-plot-end'));
    const count = Number(svg.getAttribute('data-chart-bars'));
    if (!(rect.width > 0 && width > 0 && end > start && Number.isSafeInteger(count) && count > 0)) return;
    const plotX = (event.clientX - rect.left) * width / rect.width;
    paperChartReadout(svg, plotX >= start && plotX <= end
      ? Math.min(count - 1, Math.floor((plotX - start) * count / (end - start))) : null);
  };
  const clear = event => {
    const svg = chartFor(event);
    if (svg && !svg.contains(event.relatedTarget)) paperChartReadout(svg, null);
  };
  doc.addEventListener('pointermove', locate);
  doc.addEventListener('pointerdown', locate);
  doc.addEventListener('pointerout', clear);
  doc.addEventListener('focusout', clear);
  doc.addEventListener('keydown', event => {
    const svg = chartFor(event);
    if (!svg) return;
    const count = Number(svg.getAttribute('data-chart-bars'));
    if (!Number.isSafeInteger(count) || count <= 0) return;
    const raw = svg.getAttribute('data-paper-chart-index');
    const active = raw === null ? (event.key === 'ArrowRight' ? 0 : count - 1) : Number(raw);
    let next;
    if (event.key === 'ArrowLeft') next = raw === null ? active : Math.max(0, active - 1);
    else if (event.key === 'ArrowRight') next = raw === null ? active : Math.min(count - 1, active + 1);
    else if (event.key === 'Home') next = 0;
    else if (event.key === 'End') next = count - 1;
    else if (event.key === 'Escape') next = null;
    else return;
    event.preventDefault();
    paperChartReadout(svg, next);
  });
}

if (typeof document !== 'undefined' && document.addEventListener) {
  wirePaperHomeChartReadouts(document);
  document.addEventListener('toggle', event => {
    const details = event.target;
    if (details.matches?.('[data-home-research-model-settings]')) {
      if (details.open) void loadSandboxResearchModels(details.closest('[data-home-conversation]')?.parentElement);
      return;
    }
    if (!details.matches?.('[data-chat-settings]')) return;
    if (!details.open) {
      const menu = details.querySelector('[data-effort-menu]');
      if (menu) menu.hidden = true;
      details.querySelector('[data-effort-row]')?.setAttribute('aria-expanded','false');
      return;
    }
  }, true);
  document.addEventListener('input', event => {
    if (!event.target.matches?.('[data-chat-model-filter]')) return;
    const query = event.target.value.trim().toLowerCase();
    for (const option of document.querySelectorAll('#home-personal-model optgroup option')) {
      option.hidden = !(option.textContent + option.parentElement.label).toLowerCase().includes(query);
    }
  });
  document.addEventListener('focusin', (event) => {
    const target = event.target;
    if (!target?.matches?.('[data-home-personal-model]')) return;
    if (homePersonalOptions || homePersonalLoading || homePersonalBusy) return;
    const liveState = getState();
    if (!paperHomeReadAccount(liveState) && !liveState?.local_sandbox?.enabled) return;
    const root = target.closest('[data-home-conversation]')?.parentElement;
    void loadHomePersonalModels(root);
  });
  document.addEventListener('click', event => {
    const autoRefreshBtn = event.target.closest?.('[data-market-auto-refresh]');
    if (autoRefreshBtn) {
      event.preventDefault();
      marketAutoRefreshEnabled = !marketAutoRefreshEnabled;
      autoRefreshBtn.setAttribute('aria-pressed', String(marketAutoRefreshEnabled));
      autoRefreshBtn.textContent = marketAutoRefreshEnabled ? '盘中自动刷新：开' : '盘中自动刷新：关';
      syncMarketAutoRefreshTimer();
      return;
    }
    const savedDailyToggle = event.target.closest?.('[data-market-saved-daily-toggle]');
    if (savedDailyToggle) {
      event.preventDefault();
      const details = savedDailyToggle.parentElement;
      details.open = !details.open;
      return readSavedDailyHistory(details);
    }
    const row = event.target.closest?.('[data-effort-row]');
    const choice = event.target.closest?.('[data-effort-choice]');
    if (row || choice) {
      const panel = (row || choice).closest('.conversation-settings-panel');
      if (choice) {
        const level = choice.dataset.effortChoice;
        if (homePersonalLoading || homePersonalBusy
            || (level && !homePersonalReasoningLevels(homeChatModelFor(getState())).includes(level))) return;
        setHomeModelOverride(homeChatModelFor(getState()), { reasoningEffort: level });
        panel.querySelector('.chat-effort-current').firstChild.textContent = homeModelEffortLabel(level, homePersonalReasoningState(homeChatModelFor(getState())).manual) + ' ';
        const thinkingSelect = panel.closest?.('[data-home-conversation]')?.querySelector?.('[data-home-thinking-select]');
        if (thinkingSelect) thinkingSelect.value = level;
        for (const entry of panel.querySelectorAll('[data-effort-choice]')) {
          const checked = entry === choice;
          entry.setAttribute('aria-checked', String(checked));
          entry.lastElementChild.textContent = checked ? '✓' : '';
        }
      }
      showEffortChoices(panel, Boolean(row));
      return;
    }
    const toggle = event.target.closest?.('#home-settings-toggle');
    if (toggle && !toggle.parentElement.open && homeRecipient === 'personal' && !homePersonalOptions) {
      const root = toggle.closest('[data-home-conversation]')?.parentElement;
      setTimeout(() => loadHomePersonalModels(root), 0);
    }
    const opened = document.querySelector('[data-chat-settings][open]');
    if (opened && !opened.contains(event.target)) opened.open = false;
  });
  document.addEventListener('keydown', event => {
    if (event.isComposing || homeConversationComposing) return;
    const opened = event.target.closest?.('[data-chat-settings][open]');
    const menu = opened?.querySelector('[data-effort-menu]:not([hidden])');
    if (menu) {
      if (['Escape','ArrowLeft','Tab'].includes(event.key)) {
        if (event.key !== 'Tab') event.preventDefault();
        event.stopImmediatePropagation();
        showEffortChoices(menu.parentElement, false);
        return;
      }
      const entries = [...menu.querySelectorAll('[data-effort-choice]')];
      const index = entries.indexOf(event.target);
      if (['ArrowDown','ArrowUp','Home','End'].includes(event.key)) {
        event.preventDefault();
        const step = event.key === 'ArrowDown' ? 1 : -1;
        const next = event.key === 'Home' ? 0 : event.key === 'End' ? entries.length - 1 : (index + step + entries.length) % entries.length;
        entries[next].focus();
        return;
      }
    } else if (opened && event.target.matches('[data-effort-row]') && ['ArrowRight','ArrowDown'].includes(event.key)) {
      event.preventDefault();
      showEffortChoices(event.target.parentElement, true);
      return;
    }
    if (opened && event.key === 'Escape') {
      event.preventDefault(); event.stopImmediatePropagation();
      opened.open = false; opened.querySelector('summary').focus();
    }
  }, true);
  document.addEventListener('click', async (event) => {
    if (handlePaperDiscussionQuestion(event)) return;
    const control = event.target?.closest?.('[data-market-fetch-once]');
    if (!control || control.disabled || marketInFlight) return;
    const panel = control.closest?.('[data-home-market-panel]');
    if (!panel) return;
    control.disabled = true;
    markMarketPanelPending(panel);
    try { await repaintMarketPanelForProvider(panel, true); }
    finally { if (control.isConnected) control.disabled = false; }
  });
  document.addEventListener('change', (event) => {
    const target = event.target;
    if (target?.matches?.('[data-home-recipient]')) {
      homeRecipient = target.value;
      const selected = selectedHomePersonalOption();
      cloudChatPermission = homeRecipient === 'personal' && selected?.remote
        ? cloudChatScope(selected, 'recent-personal') : '';
      const root = target.closest('[data-home-conversation]')?.parentElement;
      if (homeRecipient === 'personal' && !homePersonalOptions) void loadHomePersonalModels(root);
      else renderHomeActionState(root);
      return;
    }
    if (target?.matches?.('[data-home-research-model]')) {
      void saveSandboxResearchModel(target.name, target.value, target.closest('[data-home-conversation]')?.parentElement);
      return;
    }
    if (target?.matches?.('[data-home-personal-model]')) {
      target.title = target.selectedOptions?.[0]?.textContent || '';
      const root = target.closest('[data-home-conversation]')?.parentElement;
      if (!target.value) {
        homePersonalModel = '';
        homeContextTokens = null;
        homePersonalReasoning = '';
        cloudChatPermission = '';
        queueSandboxDefaultModelSave(null, root);
        if (homeRecipient === 'personal' && getState()?.local_sandbox?.enabled !== true && !pickSavedHomeDefault(getState())) homeRecipient = 'control';
        renderHomeConversationInto(root);
        return;
      }
      const candidate = homePersonalOptions?.models?.find(row => homePersonalOptionId(row) === target.value);
      if (!candidate) return;
      homeRecipient = 'personal';
      homePersonalModel = target.value;
      homeContextTokens = null;
      homePersonalReasoning = '';
      cloudChatPermission = candidate.remote ? cloudChatScope(candidate, 'recent-personal') : '';
      queueSandboxDefaultModelSave(candidate, root);
      renderHomeConversationInto(root);
      void loadHomePersonalModels(root, candidate.service_id);
    } else if (target?.matches?.('[data-home-thinking-select]')) {
      const level = String(target.value || '');
      if (homePersonalLoading || homePersonalBusy
          || (level && !homePersonalReasoningLevels(homeChatModelFor(getState())).includes(level))) return;
      setHomeModelOverride(homeChatModelFor(getState()), { reasoningEffort: level });
      const root = target.closest('[data-home-conversation]')?.parentElement;
      renderHomeConversationInto(root);
    } else if (target?.matches?.('[data-chat-budget]')) {
      if (!target.checkValidity()) { target.reportValidity(); return; }
      const model = homeChatModelFor(getState());
      if (!model) return;
      const limit = homeBudgetCeiling(model);
      const budget = target.value ? Number(target.value) : null;
      if (homePersonalLoading || homePersonalBusy || !limit
          || (budget !== null && !validHomeContextBudget(budget, limit))) return;
      setHomeModelOverride(model, { contextTokens: budget });
      renderHomeConversationInto(target.closest?.('[data-home-conversation]')?.parentElement);
    } else if (target?.matches?.('[data-home-chat-context]')) {
      homeChatContextOptions = {context_mode: target.value, history_limit: isPaperHome() && target.value === 'account' ? 8 : 0};
      renderHomeConversationInto(target.closest('[data-home-conversation]')?.parentElement);
    } else if (target?.matches?.('[data-home-chat-history-limit]')) {
      homeChatContextOptions.history_limit = Number(target.value);
    }
  });
  document.addEventListener('submit', (event) => {
    const form = event.target?.closest?.('[data-paper-role-ask-form]');
    if (!form || !isActivePaperHome()) return;
    event.preventDefault();
    const refreshOnly = event.submitter?.hasAttribute('data-account-evidence-refresh');
    if (refreshOnly) void sendPaperResearch(form, 'team', true);
  });
  document.addEventListener('submit', async (event) => {
    const form = event.target?.closest?.('[data-chart-candidate-pool]');
    if (!form || !isPaperHome()) return;
    event.preventDefault();
    const status = form.querySelector('[data-chart-candidate-status]');
    if (event.submitter?.matches('[data-chart-candidate-confirm]')) {
      const preview = candidatePoolPreview;
      if (!preview || preview.form !== form) return;
      candidatePoolPreview = null;
      event.submitter.disabled = true;
      try {
        const receipt = await savePaperCandidatePool(preview.before, preview.after);
        status.textContent = '待采用股票池已保存。正式账户范围未更改。';
        form.querySelector('[data-current-candidate-pool]').textContent = receipt.candidate_symbols.join('、');
      } catch (error) {
        if (error.code === 'DISPLAY_WATCHLIST_CHANGED') {
          try { syncPaperChartPreferences(await get('/api/display-preferences')); } catch {}
        }
        status.textContent = '待采用范围未保存。请检查自选或已有草稿，再重新预览。';
      }
      return;
    }
    const after = [...form.querySelectorAll('[data-chart-candidate-symbol]:checked')].map(row => row.value);
    const before = [...candidateSymbols()];
    const confirm = form.querySelector('[data-chart-candidate-confirm]');
    candidatePoolPreview = after.length ? {form, before, after} : null;
    confirm.disabled = !candidatePoolPreview;
    const additions = after.filter(symbol => !before.includes(symbol));
    const removals = before.filter(symbol => !after.includes(symbol));
    status.textContent = after.length
      ? '新增：' + (additions.join('、') || '无') + '；移除：' + (removals.join('、') || '无') + '。确认只保存待采用范围。'
      : '请选择至少一只股票。';
  });
  document.addEventListener('change', (event) => {
    const input = event.target?.closest?.('[data-chart-candidate-symbol], [data-chart-candidate-all]');
    const form = input?.closest?.('[data-chart-candidate-pool]');
    if (!form) return;
    if (input.matches('[data-chart-candidate-all]')) {
      for (const row of form.querySelectorAll('[data-chart-candidate-symbol]')) row.checked = input.checked;
    }
    candidatePoolPreview = null;
    form.querySelector('[data-chart-candidate-confirm]').disabled = true;
    form.querySelector('[data-chart-candidate-status]').textContent = '请预览当前选择。';
  });
  document.addEventListener('submit', async (event) => {
    const form = event.target?.closest?.('[data-chart-watchlist-add]');
    if (!form || !isPaperHome()) return;
    event.preventDefault();
    if (homeConversationComposing) return;
    const input = form.elements.namedItem('symbol');
    const state = getState();
    const sandboxEnabled = state?.local_sandbox?.enabled === true;
    if (sandboxEnabled || !publicChartSymbol(input.value)) {
      const query = input.value.trim();
      const pending = form.querySelector('[data-sandbox-chart-candidates]');
      if (!pending || sandboxChartAddBusy || !query) return;
      const selection = pending.querySelector('select');
      const submit = form.querySelector('[type="submit"]');
      const currentForm = () => document.querySelector('[data-chart-watchlist-add]') || form;
      const status = message => {
        currentForm().querySelector('[data-chart-watchlist-status]').textContent = message;
      };
      const candidates = sandboxChartCandidates?.query === query ? sandboxChartCandidates.rows : [];
      sandboxChartAddBusy = true;
      submit.disabled = true;
      input.readOnly = true;
      try {
        let symbol = candidates.some(candidate => candidate.symbol === selection.value) ? selection.value : '';
        if (candidates.length && !symbol) {
          status('请选择一家公司后确认添加。');
          return;
        }
        if (!symbol) {
          const resolution = await resolveSandboxSymbol({ query });
          if (resolution.status === 'AMBIGUOUS') {
            const currentPending = currentForm().querySelector('[data-sandbox-chart-candidates]');
            if (!currentPending || currentForm().elements.namedItem('symbol').value.trim() !== query) return;
            sandboxChartCandidates = { query, rows: resolution.candidates };
            const currentSelection = currentPending.querySelector('select');
            currentSelection.innerHTML = sandboxChartCandidateOptions(resolution.candidates);
            currentPending.hidden = false;
            status('找到多只股票，选择标的后点击「添加自选」确认。');
            currentSelection.focus();
            return;
          }
          if (resolution.status !== 'RESOLVED' || !resolution.match?.symbol) {
            pending.hidden = true;
            status('未找到匹配的 A 股，请核对公司名称或代码。');
            return;
          }
          symbol = resolution.match.symbol;
        }
        if (sandboxEnabled) {
          const receipt = await updateSandboxWatchlist({ action: 'add', symbols: [symbol] });
          syncSandboxChartPreferences(receipt.display_preferences);
          const current = getState();
          if (isActivePaperHome() && current?.local_sandbox?.account_id === state.local_sandbox.account_id) {
            selectSandboxChartSymbol(current, symbol);
          }
        } else {
          if (!publicChartSymbol(symbol)) {
            status('此自选图表支持沪深 A 股，请选择沪深标的。');
            return;
          }
          if (!await setPaperChartWatchlistSymbol(symbol, true)) {
            status('自选最多 16 只，请先移除一只。');
            return;
          }
          if (!paperChartAccountKey(getState())) selectedInterval = '1d';
          selectHomeSymbol(symbol);
        }
        currentForm().elements.namedItem('symbol').value = '';
        sandboxChartCandidates = null;
        await refresh({ afterMutation: true });
      } catch {
        status('自选更新失败，请重试。');
      } finally {
        sandboxChartAddBusy = false;
        input.readOnly = false;
        submit.disabled = false;
      }
      return;
    }
    const symbol = publicChartSymbol(input.value);
    try {
      if (!await setPaperChartWatchlistSymbol(symbol, true)) {
        form.querySelector('[data-chart-watchlist-status]').textContent = !symbol
          ? '请输入沪深 A 股完整代码，例如 600519.SH。' : '自选最多 16 只，请先移除一只。';
        return;
      }
      if (!paperChartAccountKey(getState())) selectedInterval = '1d';
      selectHomeSymbol(symbol);
      await refresh();
    } catch {
      form.querySelector('[data-chart-watchlist-status]').textContent = '自选未保存，请重试。';
    }
  });
  document.addEventListener('input', event => {
    const input = event.target;
    const form = input?.closest?.('[data-chart-watchlist-add]');
    if (!sandboxChartCandidates || input.name !== 'symbol' || !form) return;
    if (input.value.trim() !== sandboxChartCandidates.query) {
      sandboxChartCandidates = null;
      const candidates = form.querySelector('[data-sandbox-chart-candidates]');
      if (candidates) candidates.hidden = true;
      form.querySelector('[data-chart-watchlist-status]').textContent = '';
    }
  });
  document.addEventListener('click', async (event) => {
    const switcher = event.target?.closest?.('[data-pro-section]');
    if (switcher) {
      selectPaperHomeSection(switcher);
      return;
    }
    const builtin = event.target?.closest?.('[data-market-use-builtin]');
    if (builtin && isPaperHome()) {
      event.preventDefault?.();
      const panel = builtin.closest?.('[data-home-market-panel]') || document.querySelector?.('[data-home-market-panel]');
      if (!selectHomeMarketProvider('AKSHARE')) {
        builtin.closest('[data-home-market-panel]')?.querySelector('[data-chart-watchlist-status]')
          ?.replaceChildren('内置源当前不可用，请到来源设置核对。');
        return;
      }
      markMarketPanelPending(panel);
      try {
        await repaintMarketPanelForProvider(panel);
      } catch {
        if (!panel) return;
        const body = panel.querySelector('[data-market-body]');
        if (body) body.textContent = '内置源图表刷新失败；请重试或选择其他数据源。';
        panel.setAttribute('aria-busy', 'false');
      }
      return;
    }
    const button = event.target?.closest?.('[data-chart-watchlist-remove]');
    if (!button || !isPaperHome()) return;
    try {
      const symbol = button.dataset.chartWatchlistRemove;
      if (getState()?.local_sandbox?.enabled === true) {
        const receipt = await updateSandboxWatchlist({ action: 'remove', symbols: [symbol] });
        syncSandboxChartPreferences(receipt.display_preferences);
        await refresh({ afterMutation: true });
      } else if (await setPaperChartWatchlistSymbol(symbol, false)) {
        await refresh();
      }
    } catch {
      button.closest('[data-home-market-panel]')?.querySelector('[data-chart-watchlist-status]')
        ?.replaceChildren('自选未移除，请重试。');
    }
  });
  document.addEventListener('change', (event) => {
    const control = event.target?.closest?.('[data-market-provider]');
    if (!control) return;
    if (!selectHomeMarketProvider(control.value)) {
      control.value = selectedMarketProviderId;
      return;
    }
    const panel = control.closest?.('[data-home-market-panel]')
      || document.querySelector?.('[data-home-market-panel]');
    if (!panel) {
      const details = control.closest('[data-market-purpose-details]');
      if (details) {
        details.dataset.provider = control.value;
        details.querySelector('[data-market-purpose-refresh]')?.click();
      }
      return;
    }
    markMarketPanelPending(panel);
    repaintMarketPanelForProvider(panel).catch(() => {
      if (!panel) return;
      const body = panel.querySelector('[data-market-body]');
      if (body) body.textContent = '图表刷新失败；请重试或选择其他数据源。';
      panel.setAttribute('aria-busy', 'false');
    });
  });
  document.addEventListener('click', (event) => {
    const shortcut = event.target?.closest?.('[data-first-model-choice]');
    if (shortcut && isPaperHome()) {
      const model = shortcut.dataset.firstModelChoice;
      setFirstModelField('model', model, shortcut.closest('#view-root'));
      shortcut.closest('[data-first-model-form]').querySelector('#first-model-id').value = model;
      return;
    }
    const modeBtn = event.target?.closest?.('[data-first-model-mode]');
    if (modeBtn && isPaperHome()) {
      event.preventDefault?.();
      setFirstModelMode(modeBtn.getAttribute('data-first-model-mode'), modeBtn.closest?.('#view-root'));
      return;
    }
    const discoverBtn = event.target?.closest?.('[data-first-model-act="discover"]');
    if (discoverBtn && isPaperHome()) {
      event.preventDefault?.();
      void discoverFirstModelDirectory(discoverBtn.closest?.('#view-root'));
    }
  });
  document.addEventListener('change', (event) => {
    const target = event.target;
    if (target?.matches?.('[data-first-model-preset]') && isPaperHome()) {
      setFirstModelPreset(target.value, target.closest?.('#view-root'));
      return;
    }
    if (target?.matches?.('[data-first-model-discovered]') && isPaperHome()) {
      const value = String(target.value || '').trim();
      if (!value) return;
      setFirstModelField('model', value, target.closest?.('#view-root'));
      const modelInput = target.closest?.('[data-first-model-setup]')?.querySelector?.('#first-model-id');
      if (modelInput) modelInput.value = value;
      return;
    }
    if (target?.id === 'first-model-allow-sandbox-context' && isPaperHome()) {
      setFirstModelField('allow_sandbox_context', target.checked, target.closest?.('#view-root'));
      return;
    }
    const field = target?.getAttribute?.('data-first-model-field');
    if (field && isPaperHome()) {
      setFirstModelField(field, target.value, target.closest?.('#view-root'));
    }
  });
  document.addEventListener('input', (event) => {
    const target = event.target;
    const field = target?.getAttribute?.('data-first-model-field');
    if (field && isPaperHome()) {
      setFirstModelField(field, target.value, target.closest?.('#view-root'));
    }
  });
  document.addEventListener('submit', (event) => {
    const form = event.target?.closest?.('[data-first-model-form]');
    if (!form || !isPaperHome()) return;
    event.preventDefault?.();
    void submitFirstModelSetup(form.closest?.('#view-root'));
  });
}

function holdingsRows(state) {
  return ledgerRows(visibleLedger(state)).holdings;
}

function watchlistPanel(state, symbols, selected, market) {
  const visibleSymbols = symbols.slice(0, 32);
  const allMarket = allMarketMode(state);
  const scope = allMarket ? latestResearchScope(state) : null;
  const queueCount = Number.isSafeInteger(scope?.candidate_count) && scope.candidate_count >= 0
    ? scope.candidate_count : 0;
  const selectedCount = safeScopeSymbols(scope?.selected_symbols, 8).length;
  const items = visibleSymbols.length
    ? visibleSymbols.map((symbol) => `<button type="button" class="watch-item ${symbol === selected ? 'is-selected' : ''}" data-market-symbol="${esc(symbol)}"><span>${esc(symbol)}</span><strong>${symbol === selected ? known(market?.quote?.last) : (allMarket ? '关注' : '已绑定')}</strong></button>`).join('')
    : `<p class="field-hint">${allMarket ? '等待首轮行情筛选。' : '尚未绑定 A 股标的。'}</p>`;
  const holdings = holdingsRows(state);
  const held = holdings.length
    ? `<ul class="terminal-holdings-list">${holdings.map((item) => `<li><button type="button" data-market-symbol="${esc(item.instrument_id || item.symbol || '')}">${esc(item.instrument_id || item.symbol || '未知标的')}</button><span>${num(item.quantity ?? item.lots)} 股</span></li>`).join('')}</ul>`
    : '<p class="field-hint">当前没有已成交持仓。</p>';
  const scopeSummary = scope
    ? `研究范围 ${num(scope.authorized_count)} 只 · 报价有效 ${num(scope.fresh_count)} 只 · 缺失 ${num(scope.missing_count)} 只`
    : allMarket ? '等待首轮行情筛选' : `固定股票范围 ${num(symbols.length)} 只`;
  return `<div class="terminal-left-stack">
    <section class="card terminal-watchlist"><div class="card-h"><div><span class="eyebrow">本轮关注</span><h2>关注标的</h2><div class="sub">${scopeSummary}</div></div></div><div class="watch-list">${items}</div><details class="terminal-scope-details"><summary>查看账户范围</summary><div class="field-hint">${allMarket ? `已授权 ${num(state.account_configuration?.configuration?.symbols?.length || 0)} 只标的，列表只显示真实候选、研究队列和持仓。授权全集不会全部载入此列表。` : '当前按账户绑定的固定股票范围显示。'}</div><button class="btn btn-sm" type="button" data-act="nav" data-view="setup">账户设置</button></details></section>
    <section class="card terminal-candidates"><div class="card-h"><div><span class="eyebrow">候选观察</span><h2>候选机会</h2></div></div>${allMarket ? candidateQueuePanel(scope) : '<p class="field-hint">当前使用固定股票范围。</p>'}</section>
    <section class="card terminal-holdings"><div class="card-h"><div><span class="eyebrow">账户持仓</span><h2>持仓标的</h2></div></div>${held}<button class="btn btn-sm" type="button" data-act="nav" data-view="ledger">打开持仓与账本</button></section>
  </div>`;
}

function candidateQueuePanel(scope) {
  if (!scope) return '<p class="field-hint" role="status">等待首轮行情筛选。</p>';
  const candidates = safeScopeSymbols(scope.candidate_symbols, 128);
  const observed = scope.quote_observed_at ? `报价观察 ${esc(when(scope.quote_observed_at))}` : '报价时间未知';
  const detailUnsupportedCount = Number.isSafeInteger(scope.detail_snapshot_unsupported_count)
    && scope.detail_snapshot_unsupported_count >= 0 ? scope.detail_snapshot_unsupported_count : 0;
  const statusText = detailUnsupportedCount > 0 && !scope.deep_research_symbol_count
    ? '北交所现货候选已保留在队列；当前明细快照源不支持北交所，本轮不会把现货报价当作深度研究数据。'
    : scope.reason_code === 'OUTSIDE_SESSION'
    ? '非开市时段，等待下一轮有效行情。'
    : scope.reason_code === 'DIRECTORY_INCOMPLETE' || scope.reason_code === 'WAITING_MARKET_DATA'
      ? '行情批次不完整或不可用，本轮不生成新机会候选。'
      : scope.reason_code === 'NO_FRESH_VALID_AUTHORIZED_QUOTES'
        ? '授权范围内暂无符合时效的有效报价。'
        : scope.reason_code === 'OUTPUT_BUDGET_TOO_SMALL'
          ? '模型输出额度不足以规划单只深度研究，本轮未发研究请求。'
          : scope.reason_code === 'ACCOUNT_SCOPE_MISMATCH'
            ? '账本风险标的超出已绑定范围，研究已暂停等待核对。'
              : scope.quote_coverage === 'PARTIAL'
              ? '部分股票暂无有效报价，本轮仅研究有效报价覆盖的股票。'
              : scope.quote_coverage === 'COMPLETE'
                ? '候选只来自本轮完整报价中有效且已授权的交集。'
                : '等待有效报价。';
  const rows = candidates.length
    ? `<div class="watch-list">${candidates.slice(0, 32).map((symbol) => `<button type="button" class="watch-item" data-market-symbol="${esc(symbol)}"><span>${esc(symbol)}</span><strong>本轮候选</strong></button>`).join('')}</div>${candidates.length > 32 ? `<div class="field-hint">列表显示前 32 只；本轮队列共 ${num(scope.candidate_count)} 只。</div>` : ''}`
    : '<p class="field-hint">本轮没有可展示的新机会候选。</p>';
  const sourceCoverage = Array.isArray(scope.source_coverage)
    ? scope.source_coverage.slice(0, 2).filter((item) => item && typeof item === 'object'
      && typeof item.partition_id === 'string' && typeof item.coverage === 'string')
      .map((item) => `${esc(item.partition_id)}：${esc(item.coverage)}`).join(' · ')
    : '';
  const sourceGaps = Array.isArray(scope.source_gaps)
    ? scope.source_gaps.slice(0, 2).filter((item) => item && typeof item === 'object'
      && typeof item.partition_id === 'string' && typeof item.error_code === 'string')
      .map((item) => `${esc(item.partition_id)}：${esc(item.error_code)}`).join(' · ')
    : '';
  const sourceDetails = sourceCoverage
    ? `<div class="field-hint">来源分区：${sourceCoverage}</div>` : '';
  const gapDetails = sourceGaps
    ? `<div class="lock-hint">来源缺口：${sourceGaps}</div>` : '';
  const detailGap = detailUnsupportedCount
    ? `<div class="field-hint">明细快照暂不支持 ${num(detailUnsupportedCount)} 个北交所候选或风险标的；现货筛选结果不具备 Paper 数据资格或交易授权。</div>` : '';
  return `<div class="terminal-scope-status" role="status"><p>${statusText}</p><div class="field-hint">研究范围 ${num(scope.authorized_count)} 只 · 报价有效 ${num(scope.fresh_count)} 只 · 缺失 ${num(scope.missing_count)} 只 · ${observed}</div><details><summary>范围与研究详情</summary><div class="field-hint">行情匹配 ${num(scope.matched_count)} · 陈旧 ${num(scope.stale_count)} · 无效 ${num(scope.invalid_count)}。本轮研究 ${num(scope.deep_research_symbol_count)} 只 · 其余等待后续轮次（本轮上限 ${num(scope.deep_research_cap)}，延后 ${num(scope.deferred_count)} 只）。</div>${sourceDetails}${gapDetails}${detailGap}</details></div>${rows}`;
}

function decisionPanel(state) {
  if (allMarketMode(state)) return renderAllMarketResearchOutcome(state);
  const run = state.research_team?.latest_run || null;
  const intents = Array.isArray(run?.intent_actions) ? run.intent_actions : [];
  const intent = intents[0] || null;
  const action = intent?.action;
  const rationale = intent?.rationale || intent?.reason || intent?.summary || null;
  const currentWeight = intent?.current_weight_bps;
  const targetWeight = intent?.target_weight_bps;
  const actionLabel = ({ BUY: '买入候选', ADD: '加仓候选', REDUCE: '减仓候选', EXIT: '退出候选', HOLD: '观望' })[action] || action || '暂无研究动作';
  const fmtWeight = (value) => Number.isInteger(value) && value >= 0 && value <= 10000
    ? `${(value / 100).toFixed(2)}%`
    : '—';
  const runTime = run?.completed_at || run?.created_at;
  return `<section class="card terminal-decision"><div class="card-h"><div><span class="eyebrow">AI 当前动作</span><h2>AI 建议</h2><div class="sub">实际委托数量会按资金、持仓和风险调整。</div></div></div>
    <div class="decision-action">${esc(actionLabel)}</div>
    <div class="decision-rationale"><span class="field-hint">理由</span><p>${rationale ? esc(rationale) : '当前研究结果没有结构化理由可展示。'}</p></div>
    <dl class="decision-weights"><div><dt>当前净值权重</dt><dd>${esc(fmtWeight(currentWeight))}</dd></div><div><dt>目标净值权重</dt><dd>${esc(fmtWeight(targetWeight))}</dd></div></dl>
    <div class="lock-hint">${runTime ? `最近研究 ${esc(when(runTime))}。` : '等待首次研究。'} ${targetWeight === undefined ? '暂无目标仓位。' : ''}</div>
    ${intent?.instrument_id ? `<div class="fl-hint">标的 ${esc(intent.instrument_id)}</div>` : ''}
    ${run?.error ? `<div class="lock-hint">研究未完成：${esc(run.error)}</div>` : ''}
  </section>`;
}

function positionLotTable(lots) {
  return '<table class="data-table"><thead><tr><th>买入批次</th><th>数量（股）</th><th>成本（CNY）</th><th>可卖日期</th><th>T+1/预留后数量</th></tr></thead><tbody>'
    + lots.map((lot) => `<tr><td>${known(lot.lot_id ?? lot.order_id)}</td><td>${num(lot.quantity)}</td><td>${money(lot.cost)}</td><td>${known(lot.sellable_date)}</td><td>${known(lot.available_quantity)}</td></tr>`).join('')
    + '</tbody></table>';
}

function positionTable(state) {
  const ledger = visibleLedger(state), holdings = ledgerRows(ledger).holdings;
  if (!ledger) return '<p class="field-hint">账户准备后显示持仓。</p>';
  if (!holdings.length) return '<p class="field-hint">暂无持仓（真实空仓：数量与市值均为账本确认零值）。</p>';
  const valuation = state.portfolio?.ledger_version === ledger.version
    && state.portfolio.display_only === true && state.portfolio.execution_authority === false
    && ['INDICATIVE', 'INCOMPLETE'].includes(state.portfolio.status)
    && Array.isArray(state.portfolio.positions) ? state.portfolio : null;
  if (!valuation) return '<p class="field-hint">当前估值视图未核验。以下仅为原账本买入批次；可卖数量和市值未知。</p>' + positionLotTable(holdings);
  // The backend owns per-instrument aggregates. Rendering that one row once
  // avoids attaching its full value/PnL to each of the instrument's lots.
  const rows = valuation.positions.map((position) => {
    const instrument = String(position.instrument_id || '');
    const mark = position?.mark || null;
    const cost = position.cost;
    const value = position?.market_value_estimate ?? null;
    const pnl = position?.unrealized_pnl_estimate ?? null;
    const rate = position && Number(position.cost) > 0 && pnl != null
      ? ((Number(pnl) / Number(position.cost)) * 100).toFixed(2) + '%' : '—';
    const tone = pnlTone(pnl);
    const pnlCell = pnl == null
      ? '<span class="pnl-unknown" title="缺少近期行情，无法估算">—（缺行情）</span>'
      : `<span class="${tone}">${pnlText(pnl).text}（${pnlText(pnl).label}）</span>`;
    const lots = Array.isArray(position.lots) ? position.lots : [];
    return `<tr data-position-instrument="${esc(instrument)}"><td><button type="button" class="linklike" data-market-symbol="${esc(instrument)}">${esc(instrument)}</button></td>
      <td class="tabular-nums">${num(position.quantity)}</td>
      <td class="tabular-nums">${known(position.available_quantity)}</td>
      <td class="tabular-nums">${known(position.reserved_quantity)}</td>
      <td class="tabular-nums">${money(cost)}</td>
      <td class="tabular-nums">${mark ? money(mark.price) : '<span class="pnl-unknown">—（缺行情）</span>'}${mark ? `<span class="quote-context">（${esc(markReferenceText(mark))}）</span>` : ''}</td>
      <td class="tabular-nums">${value != null ? money(value) : '—'}</td>
      <td>${pnlCell}</td>
      <td>${rate}</td>
      <td><details><summary>买入批次（${lots.length} 笔）</summary>${positionLotTable(lots)}</details></td></tr>`;
  });
  const valued = valuation?.status === 'INDICATIVE';
  const availability = valuation.availability;
  const asOf = availability?.status === 'AVAILABLE'
    ? `可信时间下界 ${when(availability.clock_lower)}` : '可信时间或批次预留尚未核验，数量未知';
  const phaseHint = phaseReferenceHint(valuation);
  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>标的</th><th>数量（股）</th><th>可卖数量*</th><th>卖单预留（股）</th><th>持仓成本（CNY）</th><th>估值价格${valued ? '' : '（缺）'}</th><th>持仓市值（CNY）</th><th>浮动盈亏（CNY）</th><th>浮动盈亏率</th><th>批次明细</th></tr></thead><tbody>${rows.join('')}</tbody></table></div>
  <p class="field-hint">* 按 T+1 日期及原卖单预留计算；${esc(asOf)}。风险、行情与实际受理仍由后端裁定。${phaseHint ? `${esc(phaseHint)}。` : valued ? '估值为行情估算（非成交价）' : '缺行情的市值与浮盈显示未知'}。点击标的切换图表。</p>`;
}

function dailyOrderEvidenceMarkup(order, terms, status) {
  const timingPolicy = 'NEXT_TRADING_DAY_DAILY_OPEN@1';
  const result = order?.result && typeof order.result === 'object' && !Array.isArray(order.result)
    ? order.result : null;
  const evidence = result?.evidence && typeof result.evidence === 'object' && !Array.isArray(result.evidence)
    ? result.evidence : null;
  const isDailyOrder = terms?.timing_policy_id === timingPolicy
    || evidence?.timing_policy_id === timingPolicy;
  if (!isDailyOrder || !['AWAITING_EVIDENCE', 'UNRESOLVED'].includes(status)) return '';

  const code = evidence?.code;
  const validStatusEvidence = evidence?.definition === 'LOCAL_DAILY_EVIDENCE_STATUS';
  const pending = validStatusEvidence && status === 'AWAITING_EVIDENCE'
    && result?.reason === 'MISSING' && evidence.kind === 'MISSING';
  const conflict = validStatusEvidence && status === 'UNRESOLVED'
    && result?.reason === 'CONFLICT' && evidence.kind === 'CONFLICT';
  const guidance = pending || conflict ? dailySourceGuidance(code) : null;
  const heading = pending ? '日线开盘证据待核验'
    : conflict ? '日线开盘证据存在冲突，成交未确认'
      : '日线委托处理状态未知';
  const stateText = pending
    ? '这是已承诺委托，原委托与预留仍按账本保留；当前没有成交确认。'
    : conflict
      ? '原委托与预留仍按账本状态保留；当前没有成交确认，请核对来源记录。'
      : `原委托状态为 ${esc(status)}；记录不足以确认当前处理结果，请核对原始证据。`;
  const rawCode = typeof code === 'string' && code ? code
    : code == null ? '未知（记录未提供）' : JSON.stringify(code);
  const rawResult = result ? esc(JSON.stringify(result, null, 2)) : '记录未提供';
  const tone = conflict ? 'lock-hint' : 'field-hint';
  return `<div class="${tone}"><strong>${heading}</strong><div>${stateText}</div>
    ${guidance ? `<div>${esc(guidance)}</div>` : ''}
    <div>原始原因码：${esc(rawCode || '未知（记录未提供）')}</div>
    <details><summary>查看日线委托原始证据</summary><pre class="log-raw">${rawResult}</pre></details></div>`;
}

function terminalOrders(state) {
  const ledger = visibleLedger(state), orders = ledgerRows(ledger).orders;
  if (!ledger) return '<p class="field-hint">账户准备后显示委托。</p>';
  if (!orders.length) return '<p class="field-hint">暂无委托。</p>';
  const canControl = canControlRuntime(state);
  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>时间</th><th>方向</th><th>标的</th><th>数量</th><th>限价</th><th>状态</th><th>操作</th></tr></thead><tbody>${orders.slice().reverse().map((order) => {
    const terms = order.terms && typeof order.terms === 'object' ? order.terms : order;
    const status = order.state || order.status || 'UNKNOWN';
    const pending = ['ACCEPTED', 'AWAITING_EVIDENCE', 'UNRESOLVED', 'PENDING', 'SUBMITTED', 'PARTIAL', 'PARTIALLY_FILLED'].includes(status);
    const cancel = canControl && pending
      ? `<button class="btn btn-sm" type="button" data-act="cancel-order" data-order="${esc(order.order_id || order.id || '')}">撤单</button>`
      : '—';
    return `<tr><td>${esc(when(order.accepted_at || order.created_at || order.at))}</td><td>${esc(terms.side === 'BUY' ? '买入' : terms.side === 'SELL' ? '卖出' : terms.side || '—')}</td><td>${known(terms.instrument_id || order.instrument_id || order.symbol)}</td><td>${num(terms.quantity ?? order.quantity)}</td><td>${money(terms.limit_price ?? order.limit_price)}</td><td>${esc(status)}${dailyOrderEvidenceMarkup(order, terms, status)}</td><td>${cancel}</td></tr>`;
  }).join('')}</tbody></table></div>`;
}
function terminalFills(state) {
  const ledger = visibleLedger(state);
  if (!ledger) return '<p class="field-hint">账户准备后显示成交。</p>';
  const fills = [];
  let incomplete = false;
  for (const order of ledgerRows(ledger).orders) {
    const projected = ledgerFillRows(order);
    incomplete ||= projected.incomplete;
    fills.push(...projected.fills);
  }
  if (!fills.length) return incomplete
    ? '<p class="field-hint">成交进度字段未完整核验，暂不能列出成交。</p>'
    : '<p class="field-hint">暂无成交。</p>';
  const rows = fills.slice().reverse().map((fill) => `<tr data-order-id="${esc(fill.order_id)}" data-fill-event="${esc(fill.event_identity || '')}">
    <td>${esc(when(fill.occurred_at))}</td><td>${esc(when(fill.confirmed_at))}</td>
    <td>${esc(fill.side === 'BUY' ? '买入' : fill.side === 'SELL' ? '卖出' : fill.side || '—')}</td>
    <td>${known(fill.instrument_id)}</td><td>${num(fill.quantity)}</td><td>${money(fill.price)}</td><td>${money(fill.fees)}</td>
    <td>${known(fill.order_id)}</td><td>${known(fill.event_identity)}</td><td>${esc(fill.state || 'UNKNOWN')}</td>
  </tr>`).join('');
  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>参考事件时间</th><th>账本确认时间</th><th>方向</th><th>标的</th><th>数量</th><th>成交价</th><th>单笔费用差额</th><th>订单</th><th>事件ID</th><th>订单状态</th></tr></thead><tbody>${rows}</tbody></table></div>
    <p class="field-hint">每行对应一笔 Ledger 成交；费用显示该笔累计费用差额，同一订单只在费用汇总中使用一次 cumulative_fees。账本确认时间不代替参考事件时间，未知时间显示为未知。</p>
    ${incomplete ? '<p class="lock-hint">部分成交进度字段未完整核验；请以账本恢复诊断为准。</p>' : ''}`;
}

function runLogPanel(state) {
  const task = state.scheduler?.last_task || null;
  const outcome = task?.outcome && typeof task.outcome === 'object' ? task.outcome : null;
  const rows = [];
  if (task) {
    rows.push(`调度任务 ${esc(task.task_key || task.task_id || '编号未提供')} · ${esc(task.status || '状态未知')}${task.scheduled_for ? ` · 计划 ${esc(when(task.scheduled_for))}` : ''}`);
    if (outcome?.automatic_acceptance) rows.push(`自动接受处理：${esc(outcome.automatic_acceptance)}`);
    if (Array.isArray(outcome?.automatic_acceptances)) {
      for (const acceptance of outcome.automatic_acceptances.slice(0, 8)) {
        rows.push(`· ${esc(acceptance.instrument_id || '未提供标的')} ${esc(acceptance.action || '')} ${esc(acceptance.status || '')}${acceptance.error?.code ? `（${esc(acceptance.error.code)}）` : ''}`);
      }
    }
    if (outcome?.research_scope) rows.push(`研究范围 ${num(outcome.research_scope.authorized_count)} 只 · 报价有效 ${num(outcome.research_scope.fresh_count)} 只`);
  } else {
    rows.push('尚无调度任务记录（自动计划启用后，第一轮研究完成时会出现在这里）。');
  }
  for (const error of (state.recovery_errors || []).slice(0, 4)) rows.push('恢复告警：' + error);
  const detail = `<details class="decision-reason-details"><summary>原始字段（可复制）</summary><pre class="log-raw">${esc(JSON.stringify({ last_task: task, recovery_errors: state.recovery_errors || [] }, null, 2))}</pre></details>`;
  return `<div class="run-log"><ul class="run-log-list">${rows.map((row) => `<li>${row}</li>`).join('')}</ul>${detail}</div>`;
}

function ledgerTabs(state, selectedSymbol) {
  return `<section class="card terminal-ledger-tabs"><div class="card-h"><div><h2>持仓 / 委托 / 成交 / 运行日志</h2></div></div>
    <div class="terminal-tabs">
      <input type="radio" name="terminal-ledger-tab" id="terminal-tab-positions" checked><label for="terminal-tab-positions">持仓</label>
      <input type="radio" name="terminal-ledger-tab" id="terminal-tab-orders"><label for="terminal-tab-orders">委托 / 下单</label>
      <input type="radio" name="terminal-ledger-tab" id="terminal-tab-fills"><label for="terminal-tab-fills">成交</label>
      <input type="radio" name="terminal-ledger-tab" id="terminal-tab-runlog"><label for="terminal-tab-runlog">运行日志</label>
      <div class="terminal-tabpanes">
        <section class="terminal-pane" data-pane="positions">${positionTable(state)}<div class="terminal-position-actions">${closeBatchPanel(state)}</div></section>
        <section class="terminal-pane" data-pane="orders"><div class="terminal-order-table">${terminalOrders(state)}</div>${orderTicket(state, selectedSymbol || '')}</section>
        <section class="terminal-pane" data-pane="fills">${terminalFills(state)}</section>
        <section class="terminal-pane" data-pane="runlog">${runLogPanel(state)}</section>
      </div>
    </div>
  </section>`;
}

function diagnosticsPanel(state, market, error, selected) {
  const ledger = visibleLedger(state);
  const config = state.account_configuration?.configuration;
  const settings = state.model_settings || {};
  const data = market?.data || {};
  return `<details class="card terminal-diagnostics"><summary>诊断与来源</summary><div class="terminal-diagnostics-body"><dl class="deflist">
    <dt>账户身份</dt><dd>${known(ledger?.account_id || state.account_setup?.account?.account_id)}</dd>
    <dt>账本版本</dt><dd>${known(ledger?.version)}</dd>
    <dt>配置摘要</dt><dd>${known(config?.digest)}</dd>
    <dt>策略版本</dt><dd>${known(config?.strategy_version)}</dd>
    <dt>模型</dt><dd>${known(config?.model_name || settings.quick_model || settings.deep_model)}</dd>
    <dt>行情代码</dt><dd>${known(selected)}</dd>
    <dt>行情来源</dt><dd>${known(data.provider)}</dd>
    <dt>行情时间</dt><dd>${known(data.as_of || market?.quote?.as_of)}</dd>
    <dt>成交资格</dt><dd>${data.display_only === true ? '展示行情，不作成交依据' : '未由此面板确认'}</dd>
    <dt>行情读取状态</dt><dd>${error ? esc(error.body?.error || error.message) : market ? '已返回' : '尚无返回'}</dd>
    <dt>Paper / Broker / Live</dt><dd>Paper · Broker 关闭 · Live 关闭</dd>
  </dl></div></details>`;
}

function accountPanel(state) {
  const ledger = visibleLedger(state), account = state.account_setup?.account;
  if (!ledger) return `<section class="terminal-account-summary"><div class="terminal-summary-label"><span class="eyebrow">现金模拟账户</span><strong>尚未初始化</strong></div><div class="terminal-account-metrics"><div class="terminal-metric"><span>可用现金</span><strong>—</strong></div><div class="terminal-metric"><span>账户现金</span><strong>—</strong></div><div class="terminal-metric"><span>参考净值</span><strong>暂无估值</strong></div></div><button class="btn btn-sm" type="button" data-act="nav" data-view="setup">设置虚拟本金</button></section>`;
  if (isCreditAccount(ledger)) {
    const view = creditPortfolioFor(state, ledger), credit = view?.credit;
    if (!credit) return `<section class="card workbench-account"><div class="card-h"><div><span class="eyebrow">Paper 信用账户</span><h2>信用账本待核验</h2><div class="sub">无法从现货字段推断信用账户现金或负债。</div></div></div><div class="lock-hint">${esc(view?.unavailable_reason || '信用只读视图尚未返回')}。交易与净值显示保持关闭。</div></section>`;
    const valued = view.status === 'INDICATIVE';
    return `<section class="card workbench-account"><div class="card-h"><div><span class="eyebrow">Paper 信用账户 · 只读</span><h2>信用资金与融券风险</h2><div class="sub">账本版本 ${known(view.ledger_version)} · 仅覆盖已接入的开空与全额还券内核</div></div></div><div class="tiles tiles-compact">${tile('账面现金', money(credit.cash_balance), '信用内核权威投影')}${tile('可用现金', money(credit.free_cash), '扣除受限所得、保证金与预留')}${tile('参考净值', valued ? money(view.net_asset_estimate) : '—', valued ? '含未入账利息估算' : '缺少所需的近期展示行情')}${tile('融券负债估算', money(credit.open_short_liability_estimate), '不是成交价格')}${tile('未入账利息估算', money(credit.unposted_interest_estimate), '只读预估，尚未写入账本')}${tile('已实现盈亏', money(credit.realized_pnl_estimate), '由已成交开空与还券记录计算')}</div><div class="account-counts"><span>未结融券债务 ${num(credit.open_short_debt_count)} 笔</span><span>信用订单 ${num(credit.orders.length)} 笔</span><span>执行权限关闭</span></div><div class="fl-hint">${esc(credit.valuation_note)}</div></section>`;
  }
  const rows = ledgerRows(ledger);
  const available = ledger.available_cash;
  const valuation = state.portfolio?.ledger_version === ledger.version && state.portfolio?.display_only === true
    && state.portfolio?.execution_authority === false ? state.portfolio : null;
  const valued = valuation?.status === 'INDICATIVE';
  const dates = [...new Set((valuation?.positions || []).map((row) => row.mark?.event_time || row.mark?.as_of).filter(Boolean))];
  const phaseHint = phaseReferenceHint(valuation);
  const estimateHint = valued ? rows.holdings.length ? phaseHint || `行情估算，截至 ${dates.map(when).join('、')}` : phaseHint || '空仓时等于账面现金'
    : valuation?.missing_instruments?.length ? `${valuation.missing_instruments.length}只持仓缺少近期行情` : '暂无估值';
  const floatingPnl = valued ? money(valuation.unrealized_pnl_estimate) : estimateHint;
  const accountId = String(account?.account_id || ledger.account_id || '未知账户');
  const suffix = accountId.length > 10 ? `…${accountId.slice(-8)}` : accountId;
  return `<section class="terminal-account-summary"><div class="terminal-summary-label"><span class="eyebrow">现金模拟账户</span><strong>${esc(suffix)}</strong></div><div class="terminal-account-metrics"><div class="terminal-metric"><span>可用现金</span><strong>${money(available)}</strong></div><div class="terminal-metric"><span>账户现金</span><strong>${money(ledger.cash)}</strong></div><div class="terminal-metric"><span>参考净值</span><strong aria-label="参考净值 ${valued ? money(valuation.net_asset_estimate) : '暂无估值'}；${esc(estimateHint)}" title="${esc(estimateHint)}">${valued ? money(valuation.net_asset_estimate) : '暂无估值'}</strong></div></div><div class="account-counts terminal-account-counts"><span>持仓 ${num(rows.holdings.length)}</span><span>委托 ${num(rows.orders.length)}</span><span>已实现盈亏 ${money(ledger.realized_pnl)}</span><span>${valued ? '浮动盈亏估算' : '行情状态'} ${floatingPnl}</span></div></section>`;
}

function limitedResearchRequestCandidate(state) {
  const value = state?.application?.research_team?.limited_analysis_request;
  const accountId = homeAccountId(state || {});
  const digest = state?.account_configuration?.configuration?.digest;
  if (!accountId || typeof digest !== 'string' || !/^[a-f0-9]{64}$/.test(digest)
    || value?.schema !== 'AQN-LIMITED-ANALYSIS-REQUEST-CANDIDATE/1'
    || value.account_id !== accountId || value.configuration_digest !== digest
    || !['CANDIDATE','IN_PROGRESS','UNAVAILABLE'].includes(value.status)
    || value.candidate !== (value.status === 'CANDIDATE')
    || value.requires_recheck !== true || value.trade_eligible !== false || value.orders_created !== 0) return null;
  return value;
}

function canRequestCandidateResearch(state) {
  const candidate = limitedResearchRequestCandidate(state);
  const ledger = visibleLedger(state);
  const app = state?.application;
  return candidate?.candidate === true && !isCreditAccount(ledger)
    && app?.mode === 'PAPER' && app.broker_capability === false && app.live_capability === false
    && state.runtime?.ledger_capability === true && ledger?.hard_lock !== true
    && ledger?.execution_status !== 'RECOVERY_REQUIRED' && ledger?.paused !== true
    && !(Array.isArray(ledger?.timing_pending) && ledger.timing_pending.length)
    && state.scheduler?.plan_state === 'ACTIVE' && state.scheduler.process_state === 'RUNNING'
    && state.scheduler.emergency_stop == null;
}

function homeResearchRequestMarkup(state) {
  const candidate = limitedResearchRequestCandidate(state);
  let text = candidate?.status === 'IN_PROGRESS' ? '有限研究正在处理中；候选状态不授予交易资格，也不是研究完成回执。' : '';
  if (homeResearchRequest?.accountId === homeAccountId(state || {}) && homeResearchRequest.epoch === homeScopeEpoch
    && homeResearchRequest.configurationDigest === state?.account_configuration?.configuration?.digest) {
    text = text || homeResearchRequest.text;
  }
  return `<div data-home-research-request role="status" aria-live="polite">${text ? `<p class="field-hint">${esc(text)}</p>` : ''}</div>`;
}

function researchWakeReceiptText(value) {
  if (!isHomeRecord(value)) throw new Error('RESEARCH_REQUEST_RESULT_UNVERIFIED');
  const limited = value.status === 'LIMITED_ANALYSIS_RUNNING' || value.research_mode === 'LIMITED_ANALYSIS';
  if (limited && (value.task_key !== null || value.trade_eligible !== false || value.orders_created !== 0)) {
    throw new Error('RESEARCH_REQUEST_RESULT_UNVERIFIED');
  }
  if (value.status === 'LIMITED_ANALYSIS_RUNNING' && value.reused === true) {
    return '有限研究正在处理中；本回执没有创建交易任务或订单，不代表研究已完成。';
  }
  if (value.status === 'PENDING_TICK' && value.reused === false
    && (value.task_key === null || (typeof value.task_key === 'string' && value.task_key.length > 0))) {
    return '最近请求回执：已请求研究，等待调度；实际模式由运行时资格决定。尚无研究完成回执。';
  }
  if (value.status === 'RUNNING' && value.reused === true && typeof value.round_key === 'string' && value.round_key.length > 0) {
    return '已有研究任务正在处理；本次复用原运行任务，不代表研究已完成。';
  }
  throw new Error('RESEARCH_REQUEST_RESULT_UNVERIFIED');
}

async function requestHomeResearchNow() {
  const scope = currentHomeScope();
  if (!scope.accountId) throw new Error('当前账户身份未确认，未发送研究请求。');
  if (homeResearchRequest?.busy && homeResearchRequest.accountId === scope.accountId) return;
  const state = getState();
  if (dailyPaperScopeLabel(state?.account_configuration?.configuration) === '') {
    throw new Error('当前账户尚未绑定正式研究范围，未发送研究请求。');
  }
  const ledger = visibleLedger(state);
  const full = canControlRuntime(state) && state?.stage === 'ENGINEERING_VALIDATION' && state.validation === null
    && state.application?.mode === 'PAPER' && state.application.status === 'READY'
    && state.application.broker_capability === false && state.application.live_capability === false
    && state.runtime?.ledger_capability === true && ledger?.new_enabled === true && ledger.paused !== true
    && ledger.hard_lock !== true && ledger.execution_status !== 'RECOVERY_REQUIRED'
    && !(Array.isArray(ledger.timing_pending) && ledger.timing_pending.length)
    && state.scheduler?.plan_state === 'ACTIVE' && state.scheduler.process_state === 'RUNNING'
    && state.scheduler.emergency_stop == null;
  if (!full && !canRequestCandidateResearch(state)) throw new Error('当前没有可尝试的研究请求候选；请刷新账户状态。');
  const configurationDigest = state?.account_configuration?.configuration?.digest;
  const sequence = ++homeResearchRequestSequence;
  const isCurrent = () => homeScopeIsCurrent(scope) && sequence === homeResearchRequestSequence
    && getState()?.account_configuration?.configuration?.digest === configurationDigest;
  const repaint = () => {
    if (!isCurrent()) return;
    const target = typeof document === 'undefined' ? null : document.querySelector?.('[data-home-research-request]');
    if (target) target.outerHTML = homeResearchRequestMarkup(getState());
  };
  homeResearchRequest = {...scope,configurationDigest,busy:true,text:'正在发送研究请求；尚未取得调度回执，不会自动重试。'};
  repaint();
  try {
    const response = await post('/api/workbench/research_now', {command_key:retryCommandKey('home-research-wake', {account_id:scope.accountId,configuration_digest:configurationDigest ?? null})});
    if (!isCurrent()) return;
    if (response?.account_id !== undefined && response.account_id !== scope.accountId) throw new Error('RESEARCH_REQUEST_RESULT_UNVERIFIED');
    homeResearchRequest.text = researchWakeReceiptText(response);
    repaint();
    await refresh({afterMutation:true});
    if (!isCurrent()) return;
    notice('研究请求回执', homeResearchRequest.text);
    return response;
  } catch (error) {
    if (!isCurrent()) return;
    const code = homeQuoteCode(manualPreviewErrorCode(error)) || homeQuoteCode(error?.message) || 'RESEARCH_REQUEST_RESULT_UNKNOWN';
    if (code === 'ROUND_COOLDOWN_ACTIVE') {
      const nextRun = error?.body?.next_run_at ?? getState()?.scheduler?.next_run_at;
      const nextTime = typeof nextRun === 'string' && Number.isFinite(Date.parse(nextRun)) ? when(nextRun) : null;
      homeResearchRequest.text = `尚未到计划运行时间，本次未启动任务。${nextTime ? `下次计划：${nextTime}。` : ''}（${code}）`;
    } else {
      homeResearchRequest.text = `研究请求未取得可确认回执：${code}。请查看当前研究与调度状态；不会自动重试。`;
    }
    repaint();
    notice(code === 'ROUND_COOLDOWN_ACTIVE' ? '尚未到计划时间' : '研究请求状态未确认',homeResearchRequest.text);
    return null;
  } finally {
    if (isCurrent()) { homeResearchRequest.busy = false; repaint(); }
  }
}

const PAPER_START_SCOPE_CHANGED = '账户或已保存配置已变化，请重新打开并核对当前设置。';
const PAPER_START_UNCERTAIN = '没有收到可核实的启动回执。请先看当前运行状态；如需再试，只能明确点击重试同一请求。';
const PAPER_START_STALE_CODES = new Set(['PAPER_START_REVIEW_STALE', 'PAPER_START_REVIEW_OWNER_CHANGED',
  'PAPER_START_REVIEW_CONTROL_UNAVAILABLE', 'PAPER_OPERATOR_INTERVENTION_PENDING']);

function dailyPaperScopeLabel(configuration) {
  if (configuration?.schema !== 'AQN-PAPER-ACCOUNT-CONFIG/7') return null;
  if (configuration.universe_mode === 'ALL_MARKET' && configuration.research_mode === 'LAYERED') return '已绑定全市场分层研究';
  return Array.isArray(configuration.symbols) && configuration.symbols.length
    && configuration.symbols.every(symbol => typeof symbol === 'string' && /^\d{6}\.(SH|SZ|BJ)$/.test(symbol))
    ? configuration.symbols.join('、') : '';
}

function paperStartOffer(state) {
  const identity = paperStartReviewIdentity(state?.paper_start_review);
  const account = state?.account_setup?.account;
  const configuration = state?.account_configuration?.configuration;
  const assembly = state?.account_assembly?.assembly;
  const app = state?.application;
  if (!identity || !account || !configuration || !assembly || isCreditAccount(account)
      || state.validation !== null || state.broker_enabled !== false || state.live_enabled !== false
      || app?.mode !== 'PAPER' || app.broker_capability !== false || app.live_capability !== false
      || state.account_setup.status !== 'INITIALIZED' || state.account_configuration.status !== 'CONFIGURED'
      || state.account_assembly.status !== 'ASSEMBLED' || homeAccountId(state) !== identity.account_id
      || account.account_id !== identity.account_id || configuration.account_id !== identity.account_id
      || assembly.account_id !== identity.account_id || configuration.digest !== identity.configuration_digest
      || assembly.digest !== identity.assembly_digest || assembly.configuration_digest !== identity.configuration_digest
      || account.initial_cash !== configuration.initial_cash || account.initial_cash !== assembly.initial_cash) return null;

  const label = (value) => typeof value === 'string' && value.trim() && value.length <= 192 ? value.trim() : '';
  const source = label(configuration.data_binding_id);
  const sourceTitle = {
    EFINANCE: '东方财富（Efinance）', AKSHARE: 'AKShare', 'PAPER-DEFAULT-DATA': '已保存的默认行情绑定',
  }[source];
  const cash = typeof account.initial_cash === 'string' && /^\d+\.\d{2}$/.test(account.initial_cash)
    ? `${money(account.initial_cash)} CNY` : '';
  const schedule = configuration.schedule;
  const times = schedule?.timezone === 'Asia/Shanghai' && Array.isArray(schedule.run_times) && schedule.run_times.length
    && schedule.run_times.every((time) => typeof time === 'string' && /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$/.test(time))
    ? `${schedule.run_times.join('、')}（北京时间）` : '';
  const fraction = configuration.max_cash_fraction;
  const cashLimit = typeof fraction === 'string' && /^\d+(?:\.\d+)?$/.test(fraction)
    && Number(fraction) > 0 && Number(fraction) <= 1 ? `${fraction} × 初始本金` : '';
  const positiveInteger = (value) => Number.isSafeInteger(value) && value > 0;
  const lots = positiveInteger(configuration.max_position_lots)
    ? `${configuration.max_position_lots} ${configuration.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7' ? '个板块交易单位' : '手'}` : '';
  const months = positiveInteger(configuration.minimum_listing_calendar_months)
    ? `${configuration.minimum_listing_calendar_months} 个自然月` : '';
  const facts = [
    ['账户', `${label(account.name) || '模拟账户'} · ${identity.account_id.slice(-8)}`],
    ['初始本金', cash], ['已保存的行情来源', typeof sourceTitle === 'string' ? sourceTitle : source],
    ['已保存的研究模型', label(configuration.model_name)], ['已保存的策略', label(configuration.strategy_version)],
    ['研究时点', times], ['每笔订单现金上限', cashLimit], ['单标的持仓上限', lots],
    ['新股最短上市期限', months],
  ];
  if (positiveInteger(configuration.max_order_quantity)) facts.push(['每笔订单数量上限', `${configuration.max_order_quantity} 股`]);
  const dailyScope = dailyPaperScopeLabel(configuration);
  if (dailyScope !== null) facts.push(['已生效的研究与模拟范围', dailyScope]);
  const complete = facts.every(([, value]) => value !== '');
  return { identity, facts, complete, key: JSON.stringify([identity, facts]) };
}

function paperStartHomeView() {
  // Match the existing terminal route ids; empty/unknown hashes fall back to Home.
  const route = (globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
  return isPaperHome() && !['strategy', 'team', 'ledger', 'setup'].includes(route);
}

function syncPaperStartReview(state) {
  const scopeOffer = isPaperHome() ? paperStartOffer(state) : null;
  const offer = paperStartHomeView() ? scopeOffer : null;
  const key = offer?.key || '';
  // Do not create another command key if a read failed or the user changed
  // views while this exact request might already have reached the server.
  if (scopeOffer && paperStartIntent?.key !== scopeOffer.key) paperStartIntent = null;
  if (key === paperStartView.key) return paperStartView;
  if (paperStartView.offer) paperStartMessage = PAPER_START_SCOPE_CHANGED;
  paperStartView = { epoch: paperStartView.epoch + 1, key, offer };
  const panel = globalThis.document?.querySelector?.('[data-paper-start-review]');
  if (panel) {
    const button = panel.querySelector('[data-paper-start-submit]');
    const acknowledgement = panel.querySelector('#paper-start-ack');
    const status = panel.querySelector('[data-paper-start-status]');
    if (button) button.disabled = true;
    if (acknowledgement) { acknowledgement.checked = false; acknowledgement.disabled = true; }
    if (status) status.textContent = PAPER_START_SCOPE_CHANGED;
  }
  return paperStartView;
}

function paperControlState(state) {
  const ledger = visibleLedger(state);
  const app = state?.application || {};
  const ready = app.status === 'READY';
  const plan = state?.scheduler?.plan_state;
  const recoveryRequired = ledger?.hard_lock === true || ledger?.execution_status === 'RECOVERY_REQUIRED'
    || (Array.isArray(ledger?.timing_pending) && ledger.timing_pending.length > 0);
  const stopped = plan === 'STOPPED';
  const emergency = state?.scheduler?.emergency_stop != null;
  const personal = personalResearchControlFor(state || {});
  const schedulerRunning = plan === 'ACTIVE' && state.scheduler?.process_state === 'RUNNING';
  const personalActive = personal !== null && schedulerRunning;
  const paused = plan === 'PAUSED' || !personalActive && (ledger?.paused === true || ledger?.new_enabled === false);
  const controlHost = canControlRuntime(state) && state?.stage === 'ENGINEERING_VALIDATION' && state.validation === null
    && app.mode === 'PAPER' && ['READY', 'NOT_READY'].includes(app.status)
    && app.broker_capability === false && app.live_capability === false && state.runtime?.ledger_capability === true;
  const resumeCandidate = controlHost && !recoveryRequired && !emergency && (ready || personal !== null);
  const active = resumeCandidate && ledger?.new_enabled === true && !paused && schedulerRunning;
  const activationRecorded = state?.scheduler?.activation_recorded === true;
  const canResume = resumeCandidate && (!isPaperHome() || activationRecorded && Boolean(homeAccountId(state)));
  const chainReady = state?.account_setup?.status === 'INITIALIZED'
    && state.account_configuration?.status === 'CONFIGURED' && state.account_assembly?.status === 'ASSEMBLED';
  const preparation = state?.paper_preparation || {};
  const hostPrepared = ['PREPARED', 'PREPARED_NOT_READY'].includes(preparation.status)
    && preparation.policy_calendar_bound === true
    && preparation.new_orders_enabled === false && plan === 'PAUSED'
    && ledger?.new_enabled === false;
  const worker = state?.scheduler_worker || app.scheduler_worker || {};
  const safeUnstartedHost = state?.runtime === null && state?.scheduler === null
    || ledger?.new_enabled === false && worker.enabled === false && worker.running === false
      && state?.scheduler?.activation_recorded !== true;
  const canPrepare = chainReady && !hostPrepared && safeUnstartedHost
    && !recoveryRequired && !stopped && !emergency;
  return {
    ledger, app, ready, recoveryRequired, stopped, emergency, personal, schedulerRunning, personalActive,
    paused, controlHost, active, activationRecorded, canResume: canResume && !isPaperHome(),
    chainReady, hostPrepared, canPrepare,
  };
}

function mayOfferReviewedPaperStart(state, controls = paperControlState(state)) {
  const { ledger, ready, stopped, emergency, recoveryRequired, active, personalActive, controlHost,
    paused, activationRecorded, chainReady, hostPrepared } = controls;
  // An initial host PAUSE or a bound policy is not an established runtime.
  // The original scheduler journal distinguishes it before the first task.
  return Boolean(state && !isCreditAccount(ledger) && !stopped && !emergency && !recoveryRequired
    && !active && !activationRecorded && hostPrepared && !(personalActive && controlHost) && !canRequestCandidateResearch(state)
    && (ready || (chainReady && state.model_settings?.enabled === true)));
}

function paperStartReviewMarkup(view, { open = false, checked = false } = {}) {
  const offer = view.offer;
  const intent = paperStartIntent?.key === view.key ? paperStartIntent : null;
  const status = intent?.message || paperStartMessage;
  if (!offer) return `<p class="field-hint" role="status">当前账户的已保存配置无法核对，暂不能启动。 ${esc(status || '请刷新状态或回到设置。')}</p>`;
  const disabled = !offer.complete || intent?.busy === true || intent?.settled === true;
  return `<details id="paper-start-review" class="paper-start-review" data-paper-start-review="${view.epoch}" data-draft-scope="paper-start-${view.epoch}"${open ? ' open' : ''}>
    <summary>核对并启动模拟盘${paperStartMessage ? '<span class="paper-start-review-changed">请重新核对</span>' : ''}</summary>
    <div class="paper-start-review-body">
      <p><strong>真实行情，资金和成交均为模拟。</strong></p>
      <p class="field-hint">以下是当前账户已保存的基础配置，不代表来源或模型已经就绪。启动后仍由服务端核验并按原计划运行。</p>
      <dl>${offer.facts.map(([label, text]) => `<dt>${label}</dt><dd>${esc(text || '未知')}</dd>`).join('')}</dl>
      <label class="paper-start-ack"><input id="paper-start-ack" type="checkbox"${checked ? ' checked' : ''}${disabled ? ' disabled' : ''}>我已核对上面这份账户配置，同意启动模拟盘。</label>
      <div class="toolbar-inline"><button type="button" class="btn btn-primary" data-act="start-app" data-paper-start-submit${disabled ? ' disabled' : ''}>${intent?.unknown && !intent.busy ? '重试同一启动请求' : '启动模拟盘'}</button></div>
      <p class="field-hint" role="status" data-paper-start-status>${esc(!offer.complete ? '有已保存字段尚未核实。请回到设置核对；不会替你选择默认值。' : status)}</p>
    </div>
  </details>`;
}

function repaintPaperStartReview(view) {
  const panel = globalThis.document?.querySelector?.('[data-paper-start-review]');
  if (panel?.getAttribute('data-paper-start-review') !== String(view.epoch)) return;
  panel.outerHTML = paperStartReviewMarkup(view, {
    open: panel.open === true, checked: panel.querySelector('#paper-start-ack')?.checked === true,
  });
}

async function submitReviewedPaperStart(root, trigger) {
  const panel = trigger?.closest?.('[data-paper-start-review]');
  const view = syncPaperStartReview(getState());
  if (!panel || !root?.contains(panel) || !trigger.hasAttribute('data-paper-start-submit')
      || panel.getAttribute('data-paper-start-review') !== String(view.epoch) || !view.offer?.complete
      || !mayOfferReviewedPaperStart(getState())) return null;
  const acknowledgement = panel.querySelector('#paper-start-ack');
  if (!panel.open || acknowledgement?.checked !== true) {
    const status = panel.querySelector('[data-paper-start-status]');
    if (status) status.textContent = '请先核对并勾选上方确认，不会发送启动请求。';
    acknowledgement?.focus();
    return null;
  }
  if (paperStartIntent?.busy || paperStartIntent?.settled) return null;
  const intent = paperStartIntent || { key: view.key, identity: view.offer.identity, commandKey: '', unknown: false };
  paperStartIntent = intent;
  paperStartMessage = '';
  intent.busy = true;
  intent.message = '正在等待本次启动回执。请勿重复提交；暂停和停止仍沿用原控制。';
  repaintPaperStartReview(view);
  const current = () => paperStartIntent === intent && syncPaperStartReview(getState()) === view;
  const uatRequest = beginPaperUserUatRequest();
  let sent = false;
  try {
    if (!intent.commandKey) intent.commandKey = await createReviewedPaperStartKey(intent.identity);
    if (!current() || !mayOfferReviewedPaperStart(getState())) return null;
    // Fixed to what was in the opened review, never to a later poll's DTO.
    sent = true;
    // If the view changes before the response, never apply the old result.
    // A later explicit replay in the same scope must still use this key.
    intent.unknown = true;
    const result = await startPaperApplication(intent.commandKey, intent.identity);
    if (!current()) return null;
    const started = result?.status === 'STARTED' && result.steps?.review?.status === 'VERIFIED'
      && ['ACTIVE', 'ALREADY_ACTIVE'].includes(result.steps?.resume?.status);
    const refused = result?.status === 'NOT_READY' && Array.isArray(result.reasons);
    if ((!started && !refused) || result.broker_capability !== false || result.live_capability !== false) {
      throw new Error('PAPER_START_RESULT_UNVERIFIED');
    }
    intent.settled = true;
    intent.unknown = false;
    const reasons = result.reasons?.filter((code) => typeof code === 'string' && /^[A-Z][A-Z0-9_]{0,95}$/.test(code)) || [];
    const stale = reasons.some((code) => PAPER_START_STALE_CODES.has(code));
    intent.message = started ? (result.steps.resume.status === 'ALREADY_ACTIVE' ? '已核实原计划已在运行，未重复启动。' : '已收到启动回执；当前运行以服务端状态为准。')
      : stale ? '原启动条件已变化，未完成启动。请刷新并重新核对当前配置。'
        : `服务端未确认启动。${reasons.map(reasonText).join('、') || '请查看当前运行条件。'}`;
    await refresh({ afterMutation: true });
    if (!current()) return null;
    if (stale) {
      paperStartMessage = intent.message;
      paperStartIntent = null;
      paperStartView = { ...view, epoch: view.epoch + 1 };
      const old = globalThis.document?.querySelector?.('[data-paper-start-review]');
      if (old?.getAttribute('data-paper-start-review') === String(view.epoch)) old.outerHTML = paperStartReviewMarkup(paperStartView);
      return result;
    }
    await notePaperStartUat(uatRequest, result, null, current);
    if (!current()) return null;
    notice(started ? '启动请求已确认' : '未完成启动', intent.message);
    return result;
  } catch (error) {
    if (!current()) return null;
    intent.unknown = sent;
    intent.message = sent ? PAPER_START_UNCERTAIN : '当前环境无法核对启动请求，未发送。请刷新后再试。';
    return null;
  } finally {
    if (paperStartIntent === intent) {
      intent.busy = false;
      if (current()) repaintPaperStartReview(view);
      else if (paperStartView.key === intent.key && intent.unknown) {
        intent.message = PAPER_START_UNCERTAIN;
        repaintPaperStartReview(paperStartView);
      } else if (intent.unknown) intent.message = PAPER_START_UNCERTAIN;
    }
  }
}

// 门禁只给一句人话；原始原因码留在「运行详情」的折叠里，不把人挡在英文码前面。
function firstStartBlocker(app) {
  const code = app?.reasons?.[0];
  if (code === 'PAPER_HOST_RECOVERY_CLOCK_NOT_READY' || code === 'TRUSTED_CLOCK_NOT_READY') {
    return `本机时间还没有可信样本${app.clock?.initialization_failure === 'PROBE_TIMEOUT' ? '（上次取样超时）' : ''}：检查这台电脑能否访问授时服务器（原始码见「运行详情」）`;
  }
  if (code === 'MODEL_CAPABILITY_NOT_READY') {
    return '自动模拟与团队运行的模型未就绪：请核对本账户绑定。普通对话可在发送对象里选「个人问答 · 已保存模型」';
  }
  if (code === 'REAL_DATA_NOT_READY' || code === 'PAPER_DAILY_SOURCE_RIGHTS_NOT_READY') {
    return '日线来源未就绪：在行情设置里核对来源用途（原始码见「运行详情」）';
  }
  if (code === 'RISK_GATE_NOT_READY' || code === 'PAPER_POLICY_NOT_READY') return '风控策略未确认：确认策略后才能启动模拟（原始码见「运行详情」）';
  const label = reasonText(code);
  return label && label !== code ? label + '（原始码见「运行详情」）' : '还有未就绪项，展开「运行详情」逐条核对';
}

function controlsPanel(state, showFacts = false) {
  const paperControls = paperControlState(state);
  const { app, ledger, ready, recoveryRequired, stopped, emergency, personal, schedulerRunning, personalActive,
    paused, controlHost, active, activationRecorded, canResume, chainReady } = paperControls;
  const settings = state.model_settings || {};
  if (isCreditAccount(ledger)) {
    const account = state.account_setup?.account;
    const controls = state.credit_controls;
    const verified = controls?.schema === 'AQN-CREDIT-RISK-CONTROLS/1'
      && controls.account_id === account?.account_id
      && controls.ledger_version === account?.version;
    const canPause = verified && controls.can_pause === true;
    const canStop = verified && controls.can_stop === true;
    const status = verified ? ({
      ACTIVE: '新增风险可控制', PAUSED: '新增风险已暂停', DISABLED: '新增风险已关闭',
      NOT_INITIALIZED: '信用风险内核未初始化', RECOVERY_REQUIRED: '账本待恢复', HOST_PRESENT: '运行组件存在',
    }[controls.status] || '状态未知') : '控制状态待核验';
    const reason = verified && controls.reason !== 'NONE' ? `当前不可操作：${esc(controls.reason)}。` : '';
    return `<section class="card workbench-controls"><div class="card-h"><div><span class="eyebrow">信用账户保护</span><h2>信用交易未接通</h2><div class="sub">${status} · 仅控制是否允许新增信用风险。</div></div></div><div class="toolbar-inline"><button class="btn" type="button" data-act="credit-pause" ${canPause ? '' : 'disabled'}>暂停新增风险</button><button class="btn" type="button" data-act="credit-stop" ${canStop ? '' : 'disabled'}>停止新增风险</button></div><div class="lock-hint">暂停与停止都会关闭新增风险；本页不提供恢复，也不会撤单、平仓或偿还债务。信用下单、自动研究和模拟运行仍保持关闭。${reason}</div></section>`;
  }
  // A new bootstrap ledger starts with new_enabled=false. Only explicit,
  // unbound setup receipts distinguish that initial state from a real pause.
  const firstPreparation = state.stage === 'ACCOUNT_SETUP_NOT_READY'
    && state.account_setup?.status === 'INITIALIZED'
    && Boolean(state.account_setup?.account?.account_id)
    && state.account_configuration?.status === 'UNCONFIGURED'
    && state.account_configuration.configuration === null
    && state.account_assembly?.status === 'NOT_ASSEMBLED'
    && state.account_assembly.assembly === null
    && state.runtime === null && state.scheduler === null
    && app.status === 'NOT_READY' && app.scheduler_worker?.running !== true
    && !recoveryRequired && ledger?.paused !== true && state.runtime_state !== 'STOPPED';
  const canPrepare = paperControls.canPrepare;
  const canReduceRisk = controlHost && !recoveryRequired && !stopped && !emergency;
  const canReleaseEmergency = controlHost && emergency && stopped && ledger?.new_enabled === false && !recoveryRequired;
  // A configured compatible endpoint may legitimately need no key. The
  // start command still performs the backend's actual capability checks.
  const modelReady = settings.enabled === true;
  const paperHome = isPaperHome();
  const awaitingFirstStart = isPaperHome() && chainReady && !activationRecorded;
  const hasRun = Boolean(state.scheduler && state.scheduler.last_task)
    || (state.research_team && state.research_team.status !== 'NO_TEAM_RUN_YET');
  const waitingFirst = !hasRun && schedulerRunning && ledger && ledger.new_enabled === true && !paused;
  const runtimeLabel = emergency ? '紧急停止：禁止自动恢复' : recoveryRequired ? '账户待恢复' : stopped ? '已停止'
    : firstPreparation ? '首次准备未完成' : paused ? (awaitingFirstStart ? '待确认首次启动' : '已暂停')
      : personalActive ? (app.scheduler_worker?.running === true
        ? ledger?.new_enabled === true ? '研究运行，逐任务校验' : '研究运行，新增暂停'
        : '研究计划已启用，后台待确认') : !ready ? '等待准备'
      : schedulerRunning && waitingFirst ? '自动计划已启用，等待首次研究'
        : schedulerRunning ? (paperHome ? '自动计划运行中' : '运行中')
        : state.scheduler?.plan_state === 'ACTIVE' ? '运行状态待确认'
          : paperHome ? '等待启动检查' : '已就绪，待启动';
  const schedule = state.account_configuration?.configuration?.schedule;
  const until = Array.isArray(schedule?.trading_days) ? schedule.trading_days.at(-1) : null;
  const runs = Array.isArray(schedule?.run_times) ? schedule.run_times : [];
  const nextDue = state.scheduler?.next_run_at ?? state.scheduler?.next_due ?? state.scheduler?.next_due_at;
  const dailyPaper = isPaperHome() && state.account_configuration?.configuration?.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7';
  const researchLabel = dailyPaper ? '检查计划任务' : '请求研究';
  const nextRunText = paused && !awaitingFirstStart && !firstPreparation
    ? (paperHome ? '暂停中 · 恢复仍需通过运行检查' : '暂停中 · 恢复后按计划运行')
    : nextDue ? `${dailyPaper ? '下次计划' : '下一研究'} ${esc(when(nextDue))}`
    : runs.length
      ? dailyPaper ? '等待下次日线任务排程' : `计划内 ${num(runs.length)} 个日内时点`
      : '等待账户研究计划';
  const primary = emergency
    ? '<div class="lock-hint">紧急停止已锁定，重启与团队恢复均不能解除。仅你本人可解除；解除后仍保持停止。</div>'
    : recoveryRequired
    ? '<div class="lock-hint">账本锁定或写入确认未完成，请先查看实时状态与恢复信息。</div>'
    : stopped
    ? '<div class="lock-hint">当前为普通停止；团队可自主判断恢复，恢复仍须满足账户与策略条件。可继续查看账户与订单。</div>'
    : firstPreparation
    ? '<button class="btn btn-primary btn-start" type="button" data-act="nav" data-view="setup">继续首次准备</button><span class="field-hint">账户已创建；下一步核对研究模型、日线来源和风险，预览并保存配置后再准备账户。</span>'
    : isPaperHome() && canPrepare
    ? '<button class="btn btn-primary btn-start" type="button" data-act="prepare-app">\u51c6\u5907\u6a21\u62df\u73af\u5883</button><span class="field-hint">\u53ea\u51c6\u5907\u8d26\u6237\u3001\u65f6\u949f\u3001\u7b56\u7565\uff0c\u4e0d\u542f\u52a8\u6a21\u62df\u3002</span>'
    : active || (personalActive && controlHost)
    ? `<span class="pill pill-positive">${personal ? '个人研究计划已启用' : '自动计划已启用'}</span><button class="btn btn-sm" type="button" data-act="research-now">${researchLabel}</button>`
    : canRequestCandidateResearch(state)
      ? '<button class="btn btn-sm" type="button" data-act="research-now">请求研究</button><span class="field-hint">当前可尝试研究请求；实际模式以运行时资格为准，候选状态不是交易授权。</span>'
    : (ready || personal !== null) && paused
      ? ''
      : ready || (chainReady && modelReady)
    ? (isPaperHome() ? '' : '<button class="btn btn-primary btn-start" type="button" data-act="start-app">\u4e00\u952e\u542f\u52a8\u6a21\u62df\u76d8</button>')
    : !state.account_setup?.account
      ? '<button class="btn btn-primary btn-start" type="button" data-act="nav" data-view="setup">前往首次设置</button>'
      : !modelReady
        ? '<a class="btn btn-primary btn-start" href="/settings.html?advanced=1#model-config-title">前往模型设置</a>'
        : '<button class="btn btn-primary btn-start" type="button" data-act="nav" data-view="setup">查看未就绪项</button>';
  const recoverySummary = app.recovery_summary;
  let personalGuidance = null;
  if (personal && controlHost && !ready && !recoveryRequired && !stopped && !emergency
    && recoverySummary?.execution_mode === 'PER_TASK_VALIDATION'
    && recoverySummary.global_model_qualification_required_for_personal_admission === false
    && recoverySummary.primary_reason_code === null
    && app.reasons?.[0] === 'MODEL_CAPABILITY_NOT_READY') {
    if (paused) {
      personalGuidance = awaitingFirstStart ? '当前已暂停，确认后可开始个人研究' : '当前已暂停，确认后可恢复个人研究';
    } else {
      personalGuidance = personalActive ? '个人研究计划已启用' : '确认后可开始个人研究';
    }
  }
  const preparingAccount = app.reasons?.[0] === 'MODEL_CAPABILITY_NOT_READY' && isInitialPreparationPending(state);
  const reasons = preparingAccount ? '正在准备账户' : personalGuidance ?? firstStartBlocker(app);
  const personalExecutionDetail = personal
    ? '<p class="fl-hint">正式任务仍须逐项验证证据、策略和风控。此准入回执无执行权限。</p>' : '';
  const controlHint = !personal && !ready && canReduceRisk ? '资源尚未就绪；仍可暂停或停止新增风险。' : '';
  const startReview = app.reasons?.[0] !== 'PAPER_HOST_RECOVERY_CLOCK_NOT_READY' && paperStartHomeView() && mayOfferReviewedPaperStart(state, paperControls)
    ? paperStartReviewMarkup(syncPaperStartReview(state)) : '';
  // Opening and binding remain legacy/operator paths, not alternate first
  // activation affordances on the actual-data product Home.
  const minuteFill = paperHome && state.account_configuration?.status === 'CONFIGURED' && paperHomeReadAccount(state)
    ? '<p class="field-hint" data-home-minute-fill role="status">正在核对分钟模拟成交条件…</p>' : '';
  const separationNote = paperHome && !ready && !state?.local_sandbox?.enabled
    ? '<p class="field-hint paper-home-separation-note" data-paper-home-separation-note>自动模拟撮合保持暂停（无实盘或券商连接）；自选新闻、已保存复盘、历史回看与发送栏切模型对话不受影响。</p>' : '';
  const sandboxBanner = paperHome ? renderLocalSandboxControlBanner(state) : '';
  const legacyPreparation = paperHome ? '' : `<div class="toolbar-inline"><button class="btn btn-sm" type="button" data-act="open-app" ${chainReady ? '' : 'disabled'}>打开宿主</button><button class="btn btn-sm" type="button" data-act="bind-policy" ${state.runtime ? '' : 'disabled'}>绑定策略</button></div>`;
  if (paperHome && state?.local_sandbox?.enabled === true) {
    return `<section class="terminal-control-summary terminal-control-summary-sandbox">${sandboxBanner}<details class="workbench-details sandbox-strict-details"><summary>严格模式 Paper 状态与运行详情（${runtimeLabel} · 保持隔离）</summary><div class="terminal-control-top"><strong>${runtimeLabel}</strong><span class="terminal-next-run">${nextRunText}</span></div><div class="terminal-control-actions">${primary}<button class="btn btn-sm" type="button" data-act="pause" ${canReduceRisk && !paused ? '' : 'disabled'}>暂停</button><button class="btn btn-sm" type="button" data-act="resume" ${canResume && !active ? '' : 'disabled'}>恢复</button><button class="btn btn-sm btn-danger" type="button" data-act="stop" ${canReduceRisk ? '' : 'disabled'}>停止</button><button class="btn btn-sm btn-danger" type="button" data-act="emergency-stop" ${controlHost && !emergency ? '' : 'disabled'}>紧急停止</button>${emergency ? `<button class="btn btn-sm" type="button" data-act="release-emergency-stop" ${canReleaseEmergency ? '' : 'disabled'}>本人解除紧急停止</button>` : ''}</div>${minuteFill}${startReview}${homeResearchRequestMarkup(state)}${renderTeamRecovery(state)}${showFacts ? riskGateLine(null) : ''}<div class="fl-hint">普通暂停或停止允许团队自主判断恢复；禁止自动恢复请使用紧急停止。</div>${personalExecutionDetail}${Array.isArray(app.reasons) && app.reasons.length ? `<p class="fl-hint">诊断记录：${esc(app.reasons.join(' · '))}</p>` : ''}<div class="fl-hint">仅 Paper · Broker / Live 关闭 · 模型${modelReady ? '已启用' : '待启用'}。账户：${esc(state.account_setup?.status || '未初始化')} · 配置：${esc(state.account_configuration?.status || '未配置')} · 运行组件：${esc(state.account_assembly?.status || '未装配')}。${until ? `有效至 ${esc(until)}。` : ''}${runs.length ? `日内时点：${esc(runs.join('、'))}。` : ''}模型连接在 <a href="/settings.html#model-config-title">模型服务</a> 中配置。</div>${showFacts ? runFactsGrid(state, personalGuidance) : ''}</details></section>`;
  }
  return `<section class="terminal-control-summary"><div class="terminal-control-top"><strong>${runtimeLabel}</strong><span class="terminal-next-run">${nextRunText}</span></div><div class="terminal-control-actions">${primary}<button class="btn btn-sm" type="button" data-act="pause" ${canReduceRisk && !paused ? '' : 'disabled'}>暂停</button><button class="btn btn-sm" type="button" data-act="resume" ${canResume && !active ? '' : 'disabled'}>恢复</button><button class="btn btn-sm btn-danger" type="button" data-act="stop" ${canReduceRisk ? '' : 'disabled'}>停止</button><button class="btn btn-sm btn-danger" type="button" data-act="emergency-stop" ${controlHost && !emergency ? '' : 'disabled'}>紧急停止</button>${emergency ? `<button class="btn btn-sm" type="button" data-act="release-emergency-stop" ${canReleaseEmergency ? '' : 'disabled'}>本人解除紧急停止</button>` : ''}</div>${sandboxBanner}${minuteFill}${startReview}${homeResearchRequestMarkup(state)}${ready || state?.local_sandbox?.enabled ? '' : `<div class="terminal-block-reason">${reasons ? `${esc(reasons)}。` : '完成条件后将开放启动与运行控制。'} ${controlHint}</div>`}${separationNote}${renderTeamRecovery(state)}${showFacts ? riskGateLine(null) : ''}<details class="workbench-details"><summary>运行详情</summary><div class="fl-hint">普通暂停或停止允许团队自主判断恢复；禁止自动恢复请使用紧急停止。</div>${personalExecutionDetail}${Array.isArray(app.reasons) && app.reasons.length ? `<p class="fl-hint">诊断记录：${esc(app.reasons.join(' · '))}</p>` : ''}<div class="fl-hint">仅 Paper · Broker / Live 关闭 · 模型${modelReady ? '已启用' : '待启用'}。账户：${esc(state.account_setup?.status || '未初始化')} · 配置：${esc(state.account_configuration?.status || '未配置')} · 运行组件：${esc(state.account_assembly?.status || '未装配')}。${until ? `有效至 ${esc(until)}。` : ''}${runs.length ? `日内时点：${esc(runs.join('、'))}。` : ''}模型连接在 <a href="/settings.html#model-config-title">模型服务</a> 中配置。</div>${showFacts ? runFactsGrid(state, personalGuidance) : ""}${legacyPreparation}</details></section>`;
}

function activityPanel(state) {
  const ledger = visibleLedger(state), rows = ledgerRows(ledger), orders = rows.orders.slice().reverse().slice(0, 6);
  if (isCreditAccount(ledger)) {
    const view = creditPortfolioFor(state, ledger), credit = view?.credit;
    if (!credit) return `<section class="card workbench-activity"><div class="card-h"><div><span class="eyebrow">信用账户动态</span><h2>账户明细待核验</h2></div></div><div class="lock-hint">${esc(view?.unavailable_reason || '信用只读视图尚未返回')}。</div></section>`;
    const debtRows = credit.debts.map((debt) => `<tr><td>${known(debt.instrument_id)}</td><td>${num(debt.quantity)}</td><td>${money(debt.open_price)}</td><td>${money(debt.mark?.price, '行情缺失')}</td><td>${money(debt.liability_estimate, '未知')}</td><td>${money(debt.unposted_interest_estimate)}</td><td>${known(debt.maturity_date)}</td></tr>`).join('');
    const orderRows = credit.orders.slice().reverse().slice(0, 8).map((order) => `<li><span>${esc(when(order.accepted_at))}</span><strong>${esc(order.business_type === 'SHORT_SELL' ? '开空' : order.business_type === 'BUY_TO_RETURN' ? '买券还券' : order.business_type)} ${known(order.instrument_id)}</strong><em>${esc(order.status || 'UNKNOWN')} · ${num(order.quantity)} 股</em></li>`).join('');
    return `<section class="card workbench-activity"><div class="card-h"><div><span class="eyebrow">信用账户动态 · 只读</span><h2>融券债务与订单</h2></div></div><div class="activity-grid"><div><h3>未结债务</h3>${debtRows ? `<div class="table-wrap"><table class="data-table"><thead><tr><th>标的</th><th>数量</th><th>开仓价</th><th>展示价</th><th>负债估算</th><th>利息估算</th><th>到期日</th></tr></thead><tbody>${debtRows}</tbody></table></div>` : '<p class="field-hint">当前没有未结融券债务。</p>'}</div><div><h3>最近订单</h3>${orderRows ? `<ul class="compact-list">${orderRows}</ul>` : '<p class="field-hint">当前没有信用订单。</p>'}</div></div><div class="fl-hint">${view.status === 'INCOMPLETE' ? `总净值未知；缺少行情：${(view.missing_instruments || []).map(esc).join('、')}` : esc(credit.valuation_note)}</div></section>`;
  }
  const holdings = rows.holdings;
  const holdingBlock = holdings.length ? `<div class="table-wrap"><table class="data-table"><caption class="sr-only">持仓</caption><thead><tr><th>标的</th><th>数量</th><th>成本</th><th>可卖日期</th></tr></thead><tbody>${holdings.map((holding) => `<tr><td>${known(holding.instrument_id || holding.symbol)}</td><td class="tabular-nums">${num(holding.quantity ?? holding.lots)}</td><td class="tabular-nums">${money(holding.cost ?? holding.average_cost)}</td><td>${known(holding.sellable_date ?? holding.sellable)}</td></tr>`).join('')}</tbody></table></div>` : '<p class="field-hint">当前空仓。</p>';
  return `<section class="card workbench-activity"><div class="card-h"><div><span class="eyebrow">账户动态</span><h2>持仓与订单</h2></div><div class="spacer"></div><button class="btn btn-sm" type="button" data-act="nav" data-view="ledger">查看全部</button></div>${ledger ? `<div class="activity-grid"><div><h3>持仓</h3>${holdingBlock}</div><div><h3>订单</h3>${orders.length ? `<ul class="compact-list">${orders.map((order) => { const terms = order.terms || order; return `<li><span>${esc(when(order.accepted_at || order.created_at))}</span><strong>${esc(terms.side === 'BUY' ? '买入' : terms.side === 'SELL' ? '卖出' : terms.side || '—')} ${esc(terms.instrument_id || '—')}</strong><em>${esc(order.state || order.status || '—')}</em></li>`; }).join('')}</ul>` : '<p class="field-hint">暂无订单。</p>'}</div></div>` : emptyState('◷', '账户初始化后显示持仓与订单')}</section>`;
}

// ---------------------------------------------------------------------------
// Unified run status. Maps the authoritative workbench DTO (scheduler plan /
// process state, application readiness, last task, next run) onto operator
// language. A green "运行中" claim requires an ACTIVE plan, a RUNNING worker
// process and a truthy new_enabled; anything less shows the real state.
// ---------------------------------------------------------------------------
function runFactsGrid(state, personalGuidance) {
  const ledger = visibleLedger(state);
  const app = state.application || {};
  const scheduler = state.scheduler || {};
  const plan = String(scheduler.plan_state || '');
  const process = String(scheduler.process_state || '');
  const worker = app.scheduler_worker || {};
  const ready = app.status === 'READY';
  const paused = ledger?.paused === true || ledger?.new_enabled === false || plan === 'PAUSED';
  const stopped = plan === 'STOPPED';
  const recovery = ledger?.hard_lock === true || ledger?.execution_status === 'RECOVERY_REQUIRED'
    || (Array.isArray(ledger?.timing_pending) && ledger.timing_pending.length > 0);
  const lastTask = scheduler.last_task || null;
  const hasRun = lastTask !== null || (state.research_team?.status || '') !== 'NO_TEAM_RUN_YET';
  const workerAlive = worker.running === true && process === 'RUNNING';

  let tone = 'unknown', headline, detail;
  if (scheduler.emergency_stop != null) { tone = 'blocked'; headline = '紧急停止：禁止自动恢复'; detail = '仅本人可解除，重启与团队恢复均不能解除；解除后仍保持停止。'; }
  else if (stopped) { tone = 'stopped'; headline = '已停止'; detail = '普通停止允许团队自主判断恢复，仍须满足账户与策略条件；账户与订单仍可查看。'; }
  else if (paused) { tone = 'paused'; headline = '已暂停'; detail = '新增自动任务已暂停；已接受订单仍按原规则处理。'; }
  else if (recovery) { tone = 'blocked'; headline = '运行受阻'; detail = '账本锁定或写入确认未完成，不能确认新的自动执行。'; }
  else if (personalGuidance) { headline = '个人研究'; detail = personalGuidance + '。'; }
  else if (!ready) { tone = 'blocked'; headline = '启动未就绪'; detail = firstStartBlocker(app); }
  else if (plan === 'ACTIVE' && workerAlive && ledger?.new_enabled === true) {
    if (!hasRun) { tone = 'waiting'; headline = '自动计划已启用，等待首次研究'; detail = '后台进程在运行；还没有任何已完成的研究任务记录。'; }
    else if (String(lastTask?.status || '') === 'FAILED') { tone = 'blocked'; headline = '上轮任务失败'; detail = '最近一次任务以失败结束；后续计划仍以调度状态为准。'; }
    else { tone = 'running'; headline = '本轮完成，等待下一轮'; detail = '后台自动任务运行中，将按计划开展下一轮研究。'; }
  } else { tone = 'unknown'; headline = '运行状态待确认'; detail = '计划、进程或执行权限尚未全部确认，不能声称正在运行。'; }

  const nextDue = scheduler.next_run_at || null;
  const pill = { running: 'pill-positive', waiting: 'pill-positive', paused: 'pill-warning', blocked: 'pill-negative', stopped: 'pill-neutral', unknown: 'pill-neutral' }[tone];
  const lastOk = String(lastTask?.status || '') === 'SUCCEEDED' ? lastTask : null;
  return `<dl class="run-status-facts">
    <div><dt>自动计划</dt><dd>${esc(plan ? ({ ACTIVE: '已启用', PAUSED: '已暂停', STOPPED: '已停止' }[plan] || plan) : '未提供')}</dd></div>
    <div><dt>执行进程</dt><dd>${esc(process ? ({ RUNNING: '运行中', STOPPED: '已停止', EXITED: '已退出', STARTING: '启动中' }[process] || process) : '未提供')}</dd></div>
    <div><dt>当前任务</dt><dd>${esc(worker.running === true ? '执行中' : hasRun ? '空闲' : '尚未开始')}</dd></div>
    <div><dt>最近成功</dt><dd>${esc(lastOk?.finished_at ? when(lastOk.finished_at) : hasRun ? '查看任务记录' : '尚无')}</dd></div>
    <div><dt>下一计划</dt><dd>${esc(nextDue ? when(nextDue) : '未提供')}</dd></div>
    <div><dt>最近失败/阻断</dt><dd>${esc(lastTask && String(lastTask.status) === 'FAILED' ? (lastTask.outcome?.code || '查看研究详情') : '未提供')}</dd></div>
  </dl>`;

}

// 当前任务（进行中的活动）与最近一次已完成研究，分开展示。
function taskAndResearchPanel(state) {
  const task = state.scheduler?.last_task || null;
  const outcome = task?.outcome && typeof task.outcome === 'object' ? task.outcome : null;
  const teamRun = state.research_team?.latest_run || null;
  const completed = task ? String(task.status) === 'SUCCEEDED' : Boolean(teamRun && teamRun.status === 'COMPLETED');
  const current = task ? '调度器最近任务：' + String(task.status || '状态未知') : '尚无调度任务记录';
  return `<div class="terminal-right-stack">
    <section class="card terminal-task"><div class="card-h"><div><span class="eyebrow">当前任务</span><h2>正在执行</h2></div></div>
      <p class="field-hint">${esc(current)}。</p>
      ${task?.scheduled_for ? `<div class="field-hint">计划运行 ${esc(when(task.scheduled_for))}。${task?.started_at ? ` 开始 ${esc(when(task.started_at))}。` : ''}</div>` : ''}
      ${!completed && !task ? `<p class="field-hint">自动计划已启用但还没有任务记录时，这里显示等待状态。</p>` : ''}
    </section>
    ${allMarketMode(state)
      ? renderAllMarketResearchOutcome(state, { heading: '最近研究结果', eyebrow: '最近一次已完成研究' })
      : researchConclusionPanel(state, teamRun)}
  </div>`;
}

function wLegacyCurrent(intent) {
  const value = intent && typeof intent === "object" ? intent.current_weight_bps : null;
  if (!Number.isInteger(value) || value < 0 || value > 10000) return "暂无目标仓位"; return (value / 100).toFixed(2) + "%";
}
function wLegacyTarget(intent) {
  const value = intent ? intent.target_weight_bps : null;
  if (!Number.isInteger(value) || value < 0 || value > 10000) return "暂无目标仓位"; return (value / 100).toFixed(2) + "%";
}

function researchConclusionPanel(state, run) {
  const intents = Array.isArray(run?.intent_actions) ? run.intent_actions : [];
  const intent = intents[0] || null;
  const action = intent?.action;
  const rationale = intent?.rationale || intent?.reason || intent?.summary || null;
  const actionLabel = ({ BUY: '买入', ADD: '加仓', REDUCE: '减仓', EXIT: '退出', HOLD: '观望' })[action] || action || '—';
  const completedAt = run?.completed_at || run?.created_at;
  if (!run || run.status !== 'COMPLETED') {
    return `<section class="card terminal-decision"><div class="card-h"><div><span class="eyebrow">最近一次已完成研究</span><h2>尚无已完成研究</h2></div></div>
      <p class="field-hint">自动研究完成后，这里显示账本中已保存的结论；不把进行中的过程当作结论。</p></section>`;
  }
  return `<section class="card terminal-decision research-outcome"><div class="card-h"><div><span class="eyebrow">最近一次已完成研究</span><h2>研究结论</h2><div class="sub">已保存到研究记录的结论，不是进行中的过程。</div></div></div>
    <div class="decision-action">${esc(actionLabel)}</div>\n        <dl class="decision-weights"><div><dt>当前净值权重</dt><dd>${esc(wLegacyCurrent(intent))}</dd></div><div><dt>目标净值权重</dt><dd>${esc(wLegacyTarget(intent))}</dd></div></dl>
    <div class="decision-rationale"><span class="field-hint">理由</span><p>${rationale ? esc(rationale) : '该记录没有结构化理由可展示。'}</p></div>
    <div class="lock-hint">${completedAt ? `研究完成 ${esc(when(completedAt))}。` : ''}${intent?.instrument_id ? ` 标的 ${esc(intent.instrument_id)}。` : ''}${run?.error ? ` 研究未完成：${esc(run.error)}。` : ''}</div>
  </section>`;
}

function isHomeRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function homeConversationProjection(state) {
  const workspace = state?.strategy_workspace;
  const accountId = homeConversationAccountId(state);
  if (isPaperHome() && !accountId) return null;
  const strategyAccountMatches = workspace?.strategy?.account_id === accountId;
  if (isPaperHome() && !strategyAccountMatches) {
    // A cold Bootstrap can read persisted turns before a runtime strategy owner exists.
    // Expose only messages carrying this verified account's own receipt.
    if (state.stage === 'ACCOUNT_SETUP_NOT_READY' && state.runtime === null
        && workspace?.strategy?.account_id == null && Array.isArray(workspace?.messages)) {
      return { messages: workspace.messages };
    }
    return null;
  }
  const candidates = [
    workspace?.home_conversation, workspace?.home_chat, workspace?.conversation,
    state?.home_conversation, state?.home_chat,
  ];
  const matchesAccount = value => isHomeRecord(value) && (isPaperHome()
    ? value === workspace ? strategyAccountMatches : value.account_id === accountId
    : value.account_id === undefined || value.account_id === accountId);
  const found = candidates.find(matchesAccount);
  if (found) return found;
  if (matchesAccount(workspace) && [workspace.strategy_messages, workspace.messages, workspace.strategy_chat_turns]
    .some(Array.isArray)) return workspace;
  return null;
}

function homeConversationMessages(projection, accountId = '') {
  if (!projection) return [];
  const forCurrentAccount = rows => rows.filter(isHomeRecord).filter((message) => !isPaperHome()
    || (accountId && message.evidence?.home_conversation?.account_id === accountId));
  const messages = [projection.strategy_messages, projection.messages, projection.history]
    .find(Array.isArray);
  if (messages) return forCurrentAccount(messages);
  const turns = [projection.strategy_chat_turns, projection.turns].find(Array.isArray);
  if (!turns) return [];
  return forCurrentAccount(turns.flatMap((turn) => {
    if (!isHomeRecord(turn)) return [];
    const user = turn.user_message || turn.user;
    const assistant = turn.assistant_message || turn.assistant;
    const rows = [];
    if (typeof user === 'string') rows.push({ sender_type: 'USER', content: user, command_key: turn.command_key });
    else if (isHomeRecord(user)) rows.push(user);
    if (typeof assistant === 'string') rows.push({ sender_type: 'AGENT', content: assistant, command_key: turn.command_key });
    else if (isHomeRecord(assistant)) rows.push(assistant);
    return rows;
  }));
}

function homeAccountId(state) {
  const setup = state?.account_setup?.account?.account_id;
  const ledger = visibleLedger(state)?.account_id;
  if (setup && ledger && setup !== ledger) return '';
  return setup || ledger || '';
}

function homeConversationAccountId(state) {
  return isPaperHome() ? paperHomeReadAccount(state)?.account_id || '' : homeAccountId(state);
}

function syncHomeSourceAccount(state) {
  if (!state?.stage && !getState() && isWorkbenchDisconnected()) return homeScopeAccount;
  const accountId = homeAccountId(state);
  if (homeScopeAccount === accountId) return accountId;
  const active = activeHomeChatSend;
  if (active) {
    // Aborting a browser request does not cancel the owner's turn. Keep the
    // exact intent in its original account so returning there can read/retry it.
    if (!active.settled) {
      homeChatUnknownMessage = active.message;
      homeChatRetrySnapshot = active.snapshot;
      homeChatNotice = { kind: 'unknown', title: '对话结果尚未确认', text: '账户切换中断了等待；可用原消息与原命令键确认结果。' };
    }
    activeHomeChatSend = null;
    homeChatSendSequence += 1;
    active.controller?.abort();
  }
  homeChatServerDispatch = null;
  if (homeScopeAccount !== null) {
    homeAccountDrafts.set(homeScopeAccount, {
      homeChatMessageDraft, homeChatTurnFallback, homeChatNotice, homeChatUnknownMessage,
      homeChatRetrySnapshot, homeProposalDraft, homeOrderNotice, homePendingConfirmation,
      homePendingPreview, loadedHomeRiskRecommendation, homeChatExpanded, homeChatScrollTop,
      homeChatFollowLatest, homeStrategyFeedbackOpen,
    });
  }
  homeScopeAccount = accountId;
  homeThreads?.controller.abort();
  homeThreads = null;
  disposeHomeResearchSidebar();
  disposeRestoredResearchDocuments();
  homeRiskActionResult = null;
  cloudChatPermission = '';
  homeContextTokens = null;
  homePersonalOptions = null;
  homeOverrideIdentity = '';
  homeModelProbe = null;
  homePersonalModel = '';
  homePersonalReasoning = '';
  homeStatelessPersonalTurns = [];
  homeStrategyChat = null;
  homeWatchlistProposal = null;
  homeWatchlistNotice = '';
  homePersonalNotice = '';
  resetSandboxModelSave();
  homeChatContextOptions = {context_mode: 'message_only', history_limit: 0};
  homeScopeEpoch += 1;
  homeSourceSelector.setAccount(accountId);
  ({ homeChatMessageDraft = '', homeChatTurnFallback = null, homeChatNotice = null,
    homeChatUnknownMessage = null, homeChatRetrySnapshot = null, homeProposalDraft = null,
    homeOrderNotice = null, homePendingConfirmation = null, homePendingPreview = null,
    loadedHomeRiskRecommendation = null, homeChatExpanded = true,
    homeStrategyFeedbackOpen = false,
    homeChatScrollTop = 0, homeChatFollowLatest = true } = homeAccountDrafts.get(accountId) || {});
  homeConversationBusy = false;
  resetHomeAccountRuntime();
  return accountId;
}

function currentHomeThreads(state = getState() || {}) {
  const sandbox = isPaperHome() && state?.local_sandbox?.enabled === true;
  const sandboxAccount = state?.local_sandbox?.account_id;
  const account = sandbox
    ? typeof sandboxAccount === 'string' && sandboxAccount && 'sandbox:' + sandboxAccount
    : isPaperHome() && homeConversationAccountId(state);
  if (!account) return null;
  if (homeThreads?.account !== account) {
    if (sandbox && homeThreads) homeChatMessageDraft = '';
    homeThreads?.controller?.abort();
    homeThreads = {
      account, sandbox, drafts: new Map(), api: homeThreadAdapter(account, { sandbox }), controller: new AbortController(),
      active: null, starting: false, switching: false, restoring: false, restored: false, paging: false,
      expanded: false, notice: '', weixinLastSyncedAt: null, weixinSyncError: false, weixinSyncing: false,
    };
  }
  return homeThreads;
}

function homeThreadSelectionLocked(scope) {
  if (scope.starting || scope.switching || scope.restoring || scope.paging) return true;
  if (scope.sandbox) return false;
  return homePersonalBusy || homeConversationBusy || homeChatUnknownMessage
    || homePendingPreview || homePendingConfirmation || paperRoleAskInFlight;
}

function homeThreadSendBlock(scope) {
  if (!scope) return '';
  if (scope.restoring) return '正在恢复当前会话…';
  if (scope.starting) return '正在创建会话…';
  if (scope.switching) return '正在切换会话…';
  if (scope.active?.session.readOnly) return '以往对话只读。点击「新会话」即可继续。';
  if (scope.sandbox) return '';
  const chart = publicChartSymbol(selectedSymbol);
  if (scope.active && chart && scope.active.session.symbol !== chart) {
    return '当前图表标的与会话不同。请为 ' + chart + ' 新建会话，或切回原标的。';
  }
  return '';
}

function homeThreadSummary(scope) {
  if (!scope?.active) return null;
  const model = homeChatModelFor(getState())?.model
    || homeThreadModel(scope.active.turns.findLast(homeThreadModel))
    || '';
  return { ...scope.active.session, model };
}

function resetHomeThreadTurn() {
  homeChatMessageDraft = '';
  homeChatTurnFallback = null;
  homeChatServerDispatch = null;
  homeChatNotice = null;
  homeOrderNotice = null;
  homeProposalDraft = null;
  loadedHomeRiskRecommendation = null;
  homeStrategyFeedbackOpen = false;
  homePersonalNotice = '';
  homeChatFollowLatest = true;
}

function applyHomeThread(scope, result, root, { preserveDraft = false, restoreModel = true } = {}) {
  if (scope !== currentHomeThreads()) return;
  if (scope.sandbox && !preserveDraft) {
    const currentId = scope.active?.session.id;
    if (currentId) scope.drafts.set(currentId, homeChatMessageDraft);
  }
  scope.active = result;
  if (result.session.weixin) {
    scope.weixinLatest = result.turns.at(-1)?.message_id || '';
    scope.weixinUnread = false;
    updateHomeWeixinUnread(scope);
  }
  scope.notice = '';
  scope.restored = true;
  saveSelectedHomeThread(scope.account, result.session.id);
  if (!preserveDraft) {
    resetHomeThreadTurn();
    if (scope.sandbox) homeChatMessageDraft = scope.drafts.get(result.session.id) || '';
  }
  if (scope.sandbox) return;
  if (restoreModel) {
    homeRecipient = 'control';
    homePersonalModel = '';
    homePersonalReasoning = '';
    homeContextTokens = null;
    cloudChatPermission = '';
    const lastModel = result.turns.findLast(homeThreadModel);
    const personal = lastModel?.evidence?.personal_chat_result;
    if (personal && !personal.research_role && !result.session.readOnly) {
      const id = homePersonalOptionId(personal);
      const known = homePersonalOptions?.models?.find(row => !row.remote && homePersonalOptionId(row) === id);
      if (known) {
        homePersonalModel = id;
        homeRecipient = 'personal';
      }
      else if (!homePersonalOptions) {
        void loadHomePersonalModels(root, undefined, { sessionId: result.session.id, preferredModel: id });
      } else {
        scope.notice = '此会话曾使用个人模型。请在对话设置中核对并选择该连接。';
      }
    }
  }
}

let homeThreadMount = null;
let homeResearchSidebar = null;
let sandboxHomeMemory = null;
let restoredResearchDocuments = null;

function disposeHomeResearchSidebar() {
  homeResearchSidebar?.view.dispose();
  homeResearchSidebar = null;
}

function wireHomeResearchSidebar(root, scope) {
  const host = scope && root.querySelector?.('[data-home-research-sidebar]');
  const session = scope?.active?.session;
  if (host && homeResearchSidebar?.scope === scope && homeResearchSidebar.threadId === session?.id) {
    if (host !== homeResearchSidebar.view.host) host.replaceWith(homeResearchSidebar.view.host);
    return;
  }
  disposeHomeResearchSidebar();
  if (!host) return;
  const view = mountHomeResearchSidebar(host, {
    threadId: session?.id, readOnly: session?.readOnly,
    onModeChange: () => renderHomeActionState(root),
  });
  homeResearchSidebar = { scope, threadId: session?.id, view };
}

function restoredResearchDocumentScope(state) {
  return state?.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED' && state.runtime_state === 'STOPPED'
    ? state.profile_restore?.completion_id : null;
}

function disposeRestoredResearchDocuments() {
  restoredResearchDocuments?.dispose();
  restoredResearchDocuments = null;
}

function wireRestoredResearchDocuments(root) {
  const host = root.querySelector?.('[data-restored-research-documents]');
  const scope = host && restoredResearchDocumentScope(getState());
  if (scope && restoredResearchDocuments?.scope === scope) {
    if (host !== restoredResearchDocuments.host) host.replaceWith(restoredResearchDocuments.host);
    return;
  }
  disposeRestoredResearchDocuments();
  if (scope) restoredResearchDocuments = { scope, host, dispose: mountResearchDocuments(host, { readOnly: true }) };
}

function wireSandboxHomeMemory(root, scope) {
  const host = scope?.sandbox && root.querySelector?.('[data-sandbox-home-memory]');
  const session = scope?.active?.session;
  if (host && sandboxHomeMemory?.scope === scope && sandboxHomeMemory.threadId === session?.id) {
    if (host !== sandboxHomeMemory.host) host.replaceWith(sandboxHomeMemory.host);
    return;
  }
  sandboxHomeMemory?.dispose();
  sandboxHomeMemory = null;
  if (!host) return;
  const dispose = mountHomeMemory(host, {
    threadId: session?.id, readOnly: session?.readOnly, sandbox: true,
    call: (action, payload, options) => post('/api/workbench/' + action, { ...payload, scope: 'sandbox' }, options),
  });
  sandboxHomeMemory = { scope, threadId: session?.id, host, dispose };
}

function wireHomeThreads(root) {
  const host = root.querySelector?.('[data-home-sessions]');
  const scope = host && currentHomeThreads();
  wireHomeResearchSidebar(root, scope);
  wireSandboxHomeMemory(root, scope);
  wireRestoredResearchDocuments(root);
  if (scope && homeThreadMount?.scope === scope) {
    if (host !== homeThreadMount.host) host.replaceWith(homeThreadMount.host);
    homeThreadMount.view.setCurrent(homeThreadSummary(scope));
    return;
  }
  homeThreadMount?.view.destroy();
  homeThreadMount = null;
  if (!scope || scope.account !== host.dataset.homeSessions) return;
  const { api, controller: { signal } } = scope;
  const view = mountConversationSessions(host, {
    currentSession: homeThreadSummary(scope),
    nameNewSession: scope.sandbox, initialExpanded: scope.expanded,
    onDisclosureChange: expanded => { scope.expanded = expanded; },
    canSelect: () => !homeThreadSelectionLocked(scope) && scope === currentHomeThreads(),
    onSelectingChange: selecting => { scope.switching = selecting; },
    list: options => api.list(options),
    openWeixin: scope.sandbox ? () => api.openWeixin({ signal }) : undefined,
    create: ({ title } = {}) => api.create(scope.sandbox ? null : publicChartSymbol(selectedSymbol),
      { signal, title: title || newHomeThreadTitle() }),
    open: id => api.open(id, { signal }),
    onSessionChange: (result, { creating }) => {
      applyHomeThread(scope, result, root, { restoreModel: !creating });
      queueMicrotask(() => renderHomeActionState(root));
    },
  });
  homeThreadMount = { host, view, scope };
  updateHomeWeixinUnread(scope);
  if (scope.restored || scope.restoring) return;
  const saved = readSelectedHomeThread(scope.account);
  if (!saved) {
    scope.restored = true;
    return;
  }
  scope.restoring = true;
  queueMicrotask(() => renderHomeActionState(root));
  void api.open(saved, { signal }).then(result => {
    applyHomeThread(scope, result, root, { preserveDraft: true });
  }).catch(error => {
    if (scope !== currentHomeThreads()) return;
    if (error?.code === 'HOME_THREAD_NOT_FOUND') {
      saveSelectedHomeThread(scope.account, null);
      scope.restored = true;
    }
    scope.notice = '未能恢复上次会话。请从「最近会话」重开，或新建。';
    scope.restored = true;
  }).finally(() => {
    scope.restoring = false;
    if (scope === currentHomeThreads()) renderHomeActionState(root);
  });
}

function newHomeThreadTitle() {
  const time = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
  }).format(new Date());
  return '新会话 · ' + time;
}

async function ensureHomeThread(scope, root) {
  if (!scope || scope.active) return scope?.active?.session.id;
  scope.starting = true;
  renderHomeActionState(root);
  try {
    const result = await scope.api.create(scope.sandbox ? null : publicChartSymbol(selectedSymbol), {
      signal: scope.controller.signal, title: newHomeThreadTitle(),
    });
    if (scope !== currentHomeThreads()) return null;
    applyHomeThread(scope, result, root, { preserveDraft: true, restoreModel: false });
    return result.session.id;
  } catch {
    if (scope === currentHomeThreads()) scope.notice = '未能创建会话。请重试，消息尚未发送。';
    return null;
  } finally {
    scope.starting = false;
    renderHomeActionState(root);
  }
}

async function readHomeThreadPage(scope, root, older = false) {
  const current = scope?.active;
  if (!current || scope.paging || (older && !current.nextCursor)) return;
  scope.paging = true;
  try {
    const result = await scope.api.open(current.session.id, {
      signal: scope.controller.signal,
      ...(older ? { cursor: current.nextCursor } : {}),
    });
    if (scope !== currentHomeThreads() || scope.active !== current) return;
    const rows = older ? [...result.turns, ...current.turns] : [...current.turns, ...result.turns];
    scope.active = {
      ...result, session: older ? current.session : result.session, turns: Array.from(new Map(rows.map(row => [row.message_id, row])).values()),
      nextCursor: older || !current.turns.length ? result.nextCursor : current.nextCursor,
    };
    scope.notice = '';
  } catch {
    if (scope === currentHomeThreads()) scope.notice = '会话记录暂时未能读取，请从最近会话重新打开。';
  } finally {
    scope.paging = false;
    if (older && scope === currentHomeThreads()) renderHomeActionState(root);
  }
}

function renderHomeSandboxThread(state, active) {
  return renderSandboxMultiAgentStream(state, {
    renderMarkdown: renderHomeMarkdown,
    ...(active !== undefined ? { threadId: active?.session.id, threadMessages: active?.turns || [], pendingConfirmations: active?.session.pendingConfirmations } : {}),
  });
}

function updateHomeWeixinUnread(scope) {
  if (homeThreadMount?.scope !== scope) return;
  const button = homeThreadMount.host.querySelector?.('[data-session-weixin]');
  if (!button) return;
  const unread = scope.weixinUnread === true;
  button.setAttribute?.('aria-label', unread ? '个人微信会话，有未读消息' : '个人微信会话');
  if (unread && !button.querySelector?.('[data-home-weixin-unread]')) {
    button.insertAdjacentHTML?.('beforeend', '<span data-home-weixin-unread aria-hidden="true" style="color:#c92a2a;margin-inline-start:.35em">●</span>');
  }
  if (!unread) button.querySelector?.('[data-home-weixin-unread]')?.remove();
}

async function syncHomeWeixinThread(root, signal) {
  if (signal?.aborted || document.hidden || !homeChatExpanded || isWorkbenchDisconnected()) return;
  const scope = currentHomeThreads();
  const current = scope?.active;
  if (!scope?.sandbox || scope.weixinSyncing || homeThreadSelectionLocked(scope)) return;
  scope.weixinSyncing = true;
  updateHomeWeixinSyncStatus(root, scope);
  try {
    if (!current?.session.weixin) {
      const remote = await scope.api.openWeixin({ signal });
      if (signal?.aborted || scope !== currentHomeThreads() || current !== scope.active) return;
      const latest = remote?.turns.at(-1)?.message_id || '';
      if (scope.weixinLatest !== undefined && scope.weixinLatest !== latest && latest) scope.weixinUnread = true;
      scope.weixinLatest = latest;
      updateHomeWeixinUnread(scope);
      return;
    }
    if (isSandboxTeamBusy()) return;
    const update = await readWeixinThreadUpdates(scope.api, current, signal);
    scope.weixinLastSyncedAt = Date.now();
    scope.weixinSyncError = false;
    updateHomeWeixinSyncStatus(root, scope);
    if (!update || signal.aborted || scope !== currentHomeThreads() || scope.active !== current
        || scope.switching || scope.paging) return;
    const history = root.querySelector('[data-home-chat-scroll]');
    const feed = history?.querySelector('[data-sandbox-home-thread-feed]');
    if (!feed || feed.contains(document.activeElement)) return;
    const atLatest = homeChatHistoryIsAtLatest(history);
    const scrollTop = history.scrollTop;
    scope.active = update;
    scope.weixinLatest = update.turns.at(-1)?.message_id || '';
    const older = history.querySelector('[data-home-act="older-thread-messages"]');
    if (update.nextCursor && !older) feed.insertAdjacentHTML('beforebegin', HOME_OLDER_MESSAGES_BUTTON);
    feed.innerHTML = renderHomeSandboxThread(getState(), update);
    history.scrollTop = atLatest ? history.scrollHeight : scrollTop;
  } catch {
    if (scope === currentHomeThreads() && scope.active === current) {
      scope.weixinSyncError = true;
      updateHomeWeixinSyncStatus(root, scope);
    }
  } finally {
    scope.weixinSyncing = false;
    updateHomeWeixinSyncStatus(root, scope);
  }
}

function updateHomeWeixinSyncStatus(root, scope) {
  const status = root?.querySelector?.('[data-home-weixin-sync-status]');
  if (!status || scope !== currentHomeThreads()) return;
  const failed = scope.weixinSyncError;
  status.hidden = false;
  status.setAttribute?.('aria-busy', String(scope.weixinSyncing));
  const label = status.querySelector?.('[data-home-weixin-sync-label]');
  if (label) {
    label.hidden = !failed;
  }
  if (label && failed) {
    const last = scope.weixinLastSyncedAt
      ? new Date(scope.weixinLastSyncedAt).toLocaleString('zh-CN', { hour12: false }) : '暂无成功同步记录';
    label.textContent = `微信会话刷新失败；上次同步：${last}。`;
  } else if (label) {
    label.textContent = '';
  }
}

function homeWeixinSyncStatus(scope) {
  if (!scope?.active?.session.weixin) return '';
  return `<div data-home-weixin-sync-status role="status" aria-busy="${scope.weixinSyncing}">
    <span data-home-weixin-sync-label${scope.weixinSyncError ? '' : ' hidden'}>${scope.weixinSyncError
      ? `微信会话刷新失败；上次同步：${scope.weixinLastSyncedAt ? esc(new Date(scope.weixinLastSyncedAt).toLocaleString('zh-CN', { hour12: false })) : '暂无成功同步记录'}。` : ''}</span>
    <button type="button" class="btn btn-sm" data-home-act="refresh-weixin-thread">直接刷新</button>
  </div>`;
}

function homeChatIntent(accountId = homeScopeAccount, threadId) {
  return `${HOME_CHAT_INTENT}:${threadId || accountId || 'unbound'}`;
}

function threadChatSnapshot(snapshot, threadId) {
  if (!threadId) return snapshot;
  return { ...snapshot, body: { ...snapshot.body, thread_id: threadId } };
}

function currentHomeScope() {
  const accountId = syncHomeSourceAccount(getState() || {});
  return { accountId, epoch: homeScopeEpoch };
}

function homeScopeIsCurrent(scope) {
  if (isWorkbenchDisconnected()) return false;
  syncHomeSourceAccount(getState() || {});
  return !!scope.accountId && scope.accountId === homeScopeAccount && scope.epoch === homeScopeEpoch;
}
function homeChatSendIsCurrent(request, root) {
  const state = getState() || {};
  if (activeHomeChatSend === request && request.sequence === homeChatSendSequence
      && homeAccountId(state) !== request.accountId) {
    syncHomeSourceAccount(state);
  }
  const current = activeHomeChatSend === request
    && request.sequence === homeChatSendSequence
    && homeAccountId(state) === request.accountId
    && (!request.threadId || homeThreads?.active?.session.id === request.threadId);
  if (!current) renderHomeActionState(root);
  return current;
}

const HOME_CHAT_RESULT_READ_WINDOW_MS = 30_000;
const HOME_CHAT_RESULT_READ_MAX_ATTEMPTS = 15;
const HOME_CHAT_RESULT_READ_INTERVAL_MS = 2_000;
const HOME_CHAT_RESULT_READ_TIMEOUT_MS = 3_000;

function waitForHomeChatResultRead(delayMs, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve(false);
      return;
    }
    let settled = false;
    let timer = null;
    const finish = () => {
      if (settled) return;
      settled = true;
      if (timer !== null) globalThis.clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve(!signal?.aborted);
    };
    timer = globalThis.setTimeout(finish, delayMs);
    signal?.addEventListener('abort', finish, { once: true });
    if (signal?.aborted) finish();
  });
}

async function readHomeChatResultAfterTimeout(request) {
  const isCurrent = request.isCurrent || (() => homeChatSendIsCurrent(request, request.root));
  const deadline = Date.now() + HOME_CHAT_RESULT_READ_WINDOW_MS;
  for (let attempt = 0; attempt < HOME_CHAT_RESULT_READ_MAX_ATTEMPTS; attempt += 1) {
    if (!isCurrent() || request.controller.signal.aborted) return null;
    const remainingMs = deadline - Date.now();
    if (remainingMs <= 0) return null;
    let result;
    try {
      result = await readHomeChatResult(request.message, request.commandKey, {
        timeoutMs: Math.min(HOME_CHAT_RESULT_READ_TIMEOUT_MS, remainingMs),
        signal: request.controller.signal,
        threadId: request.threadId,
      });
    } catch (error) {
      if (!isCurrent() || request.controller.signal.aborted) return null;
      if ([400, 403, 404, 409, 413, 415, 422].includes(Number(error?.status))) throw error;
    }
    if (!isCurrent() || request.controller.signal.aborted) return null;
    if (result?.status === 'COMPLETED' && isHomeRecord(result.response)) return result.response;
    if (result && result.status !== 'PENDING') return null;
    if (attempt + 1 >= HOME_CHAT_RESULT_READ_MAX_ATTEMPTS) return null;
    const delayMs = Math.min(HOME_CHAT_RESULT_READ_INTERVAL_MS, deadline - Date.now());
    if (delayMs <= 0 || !(await waitForHomeChatResultRead(delayMs, request.controller.signal))) return null;
  }
  return null;
}

function isHomeChatRunningUnknownResponse(response) {
  return isHomeRecord(response)
    && response.reply === 'STRATEGY_CHAT_OUTCOME_UNKNOWN'
    && response.action_proposal === null
    && Array.isArray(response.blockers)
    && response.blockers.length === 1
    && response.blockers[0] === 'STRATEGY_CHAT_OUTCOME_UNKNOWN';
}

async function readHomeChatRunningUnknownResult(request) {
  if (!homeChatSendIsCurrent(request, request.root) || request.controller.signal.aborted) return null;
  homeChatNotice = {
    kind: 'info', title: '正在核对已保存结果',
    text: '只读取当前账户中原命令和原消息的结果，不会重新调用模型。',
  };
  renderHomeActionState(request.root);
  return readHomeChatResultAfterTimeout(request);
}

function homeConfigurationDigest(state) {
  return state?.account_configuration?.configuration?.digest
    ?? state?.strategy_workspace?.executable_presets?.configuration_digest
    ?? state?.executable_presets?.configuration_digest
    ?? null;
}

const optimizationRecommendationFields = [
  'account_id','goal_description','intervals','max_drawdown_pct','missing_fields','model_source',
  'schema','source','source_context','status','symbols','target_return_pct','title',
];
const optimizationSourceFields = [
  'account_id','account_symbols','backtest_symbols','configuration_digest','configuration_schema',
  'data_binding_id','initial_cash','strategy_version',
];
const riskRecommendationFields = [
  'account_id','clarification_questions','model_source','rationale','recommendation_id',
  'rules','schema','source','source_context','status',
];
const riskSourceFields = [
  'account_id','daily_loss_basis','pending_candidate_digest','policy_digest','risk_policy_version',
];
const riskRecommendationRuleSpecs = {
  max_position_pct: { rule: 'R9', unit: 'PERCENT', optional: false },
  max_total_position_pct: { rule: 'R10', unit: 'PERCENT', optional: false },
  max_holdings: { rule: 'R15', unit: 'SECURITIES', optional: true },
  max_daily_loss: { rule: 'R11', unit: 'CNY', optional: true },
  max_drawdown_pct: { rule: 'R12', unit: 'PERCENT', optional: true },
};

function backtestSymbolsFromAccountSymbols(values) {
  const projected = [];
  for (const raw of values) {
    if (typeof raw !== 'string') continue;
    const symbol = raw.trim().toUpperCase();
    const cn = symbol.match(/^CN\.(SH|SZ|BJ)\.(\d{6})$/);
    const normalized = cn ? `${cn[2]}.${cn[1]}`
      : (/^\d{6}\.(SH|SZ|BJ)$/.test(symbol) ? symbol : null);
    if (normalized && !projected.includes(normalized)) projected.push(normalized);
  }
  return projected.slice(0, 10);
}

function validHomeOptimizationRecommendation(value) {
  if (!isHomeRecord(value) || Object.keys(value).sort().join('|') !== [...optimizationRecommendationFields].sort().join('|')
    || value.schema !== 'AQN-STRATEGY-OPTIMIZATION-RECOMMENDATION/1'
    || value.source !== 'MODEL_HOME_CHAT' || !['NEEDS_INPUT','READY_TO_LOAD'].includes(value.status)) return false;
  const source = value.source_context;
  if (!isHomeRecord(source) || Object.keys(source).sort().join('|') !== [...optimizationSourceFields].sort().join('|')
    || source.account_id !== value.account_id || typeof source.account_symbols === 'undefined'
    || !Array.isArray(source.account_symbols) || source.account_symbols.length > 256
    || source.account_symbols.some(item => typeof item !== 'string' || !item.trim())
    || new Set(source.account_symbols).size !== source.account_symbols.length
    || !Array.isArray(source.backtest_symbols)
    || source.backtest_symbols.some(item => typeof item !== 'string' || !/^\d{6}\.(SH|SZ|BJ)$/.test(item))
    || JSON.stringify(source.backtest_symbols) !== JSON.stringify(backtestSymbolsFromAccountSymbols(source.account_symbols))) return false;
  if (!isHomeRecord(value.model_source) || Object.keys(value.model_source).sort().join('|') !== ['evidence_origin','model','provider_id'].sort().join('|')
    || Object.values(value.model_source).some(item => item !== null && typeof item !== 'string')) return false;
  if (value.title !== null && typeof value.title !== 'string') return false;
  if (value.goal_description !== null && typeof value.goal_description !== 'string') return false;
  if (value.target_return_pct !== null && (typeof value.target_return_pct !== 'string' || !/^-?\d{1,8}(?:\.\d{1,4})?$/.test(value.target_return_pct))) return false;
  if (value.max_drawdown_pct !== null && (typeof value.max_drawdown_pct !== 'string' || !/^\d{1,8}(?:\.\d{1,4})?$/.test(value.max_drawdown_pct)
    || Number(value.max_drawdown_pct) > 100)) return false;
  if (!Array.isArray(value.symbols) || value.symbols.some(item => !source.backtest_symbols.includes(item))
    || new Set(value.symbols).size !== value.symbols.length) return false;
  if (!Array.isArray(value.intervals) || value.intervals.length < 2 || value.intervals.length > 4) return false;
  for (let index = 0; index < value.intervals.length; index += 1) {
    const row = value.intervals[index];
    if (!isHomeRecord(row) || Object.keys(row).sort().join('|') !== ['data_binding_id','end_date','interval_id','kind','start_date'].sort().join('|')
      || row.interval_id !== `period-${index + 1}` || !['IN_SAMPLE','OUT_OF_SAMPLE'].includes(row.kind)
      || (row.start_date !== null && !/^\d{4}-\d{2}-\d{2}$/.test(row.start_date))
      || (row.end_date !== null && !/^\d{4}-\d{2}-\d{2}$/.test(row.end_date))
      || (row.start_date && row.end_date && row.start_date > row.end_date)
      || row.data_binding_id !== source.data_binding_id) return false;
  }
  return Array.isArray(value.missing_fields)
    && value.missing_fields.every(code => typeof code === 'string')
    && new Set(value.missing_fields).size === value.missing_fields.length;
}

function validHomeRiskRecommendation(value) {
  if (!isHomeRecord(value) || Object.keys(value).sort().join('|') !== [...riskRecommendationFields].sort().join('|')
    || value.schema !== 'AQN-PAPER-RISK-RECOMMENDATION/1'
    || value.source !== 'MODEL_HOME_CHAT'
    || !/^HOME-RISK-[0-9a-f]{32}$/.test(value.recommendation_id)
    || !['NEEDS_CLARIFICATION', 'READY_TO_LOAD'].includes(value.status)) return false;
  const source = value.source_context;
  if (!isHomeRecord(source) || Object.keys(source).sort().join('|') !== [...riskSourceFields].sort().join('|')
    || typeof source.account_id !== 'string' || !source.account_id.trim()
    || !Number.isSafeInteger(source.risk_policy_version) || source.risk_policy_version < 1
    || !/^[0-9a-f]{64}$/.test(source.policy_digest)
    || (source.pending_candidate_digest !== null && !/^[0-9a-f]{64}$/.test(source.pending_candidate_digest))
    || !['CUMULATIVE_NET', 'DAILY_NET', 'DAILY_REALIZED'].includes(source.daily_loss_basis)) return false;
  if (value.account_id !== source.account_id || typeof value.rationale !== 'string'
    || !value.rationale.trim() || value.rationale.length > 1_000) return false;
  if (!isHomeRecord(value.model_source)
    || Object.keys(value.model_source).sort().join('|') !== ['evidence_origin','model','provider_id'].sort().join('|')
    || Object.values(value.model_source).some(item => item !== null && (typeof item !== 'string' || item.length > 128))) return false;
  if (!Array.isArray(value.rules) || value.rules.length > Object.keys(riskRecommendationRuleSpecs).length) return false;
  const seen = new Set();
  for (const row of value.rules) {
    if (!isHomeRecord(row)) return false;
    const spec = riskRecommendationRuleSpecs[row.key];
    if (!spec || seen.has(row.key) || row.rule !== spec.rule || row.unit !== spec.unit
      || typeof row.rationale !== 'string' || !row.rationale.trim() || row.rationale.length > 800) return false;
    seen.add(row.key);
    const expected = ['key','rationale','rule','unit','value', ...(spec.optional ? ['enabled'] : [])].sort().join('|');
    if (Object.keys(row).sort().join('|') !== expected) return false;
    if (spec.optional && typeof row.enabled !== 'boolean') return false;
    if (spec.optional && row.enabled === false) {
      if (row.value !== null) return false;
      continue;
    }
    if (row.key === 'max_holdings') {
      if (!Number.isSafeInteger(row.value) || row.value <= 0) return false;
    } else {
      if (typeof row.value !== 'string' || !/^[0-9]{1,8}(?:\.[0-9]{1,4})?$/.test(row.value)) return false;
      const number = Number(row.value);
      if (!Number.isFinite(number) || number <= 0) return false;
      if (row.unit === 'PERCENT' && number > 100) return false;
    }
  }
  if (!Array.isArray(value.clarification_questions) || value.clarification_questions.length > 8
    || value.clarification_questions.some(item => typeof item !== 'string' || !item.trim() || item.length > 500)
    || new Set(value.clarification_questions).size !== value.clarification_questions.length) return false;
  const needsClarification = value.clarification_questions.length > 0 || value.rules.length === 0;
  return value.status === (needsClarification ? 'NEEDS_CLARIFICATION' : 'READY_TO_LOAD');
}

function homeRiskRuleValueLabel(row) {
  if (row.enabled === false) return '关闭';
  const suffix = row.unit === 'PERCENT' ? '%' : row.unit === 'CNY' ? ' 元' : ' 种证券';
  return `${row.value}${suffix}`;
}

function homeRiskRecommendationIsCurrentMessage(message, messages) {
  const index = messages.indexOf(message);
  if (index < 0) return false;
  return !messages.slice(index + 1).some(row => ['user', 'assistant'].includes(homeMessageRole(row)));
}

function homeRiskRecommendationMarkup(recommendation, message, state, messages) {
  if (!recommendation) return '';
  if (!validHomeRiskRecommendation(recommendation)) {
    return '<p class="field-hint pill-warning">首页风控建议结构无效，未提供载入操作。</p>';
  }
  const currentAccount = homeAccountId(state);
  const accountMatches = Boolean(currentAccount) && recommendation.account_id === currentAccount;
  const requestId = message?.request_id || message?.message_id || '';
  const currentMessage = homeRiskRecommendationIsCurrentMessage(message, messages);
  const consumed = accountMatches && homeRiskRecommendationConsumed(currentAccount, recommendation.recommendation_id);
  const cachedVersionMatches = !riskPolicyCache || Number(riskPolicyCache.risk_policy_version)
    === recommendation.source_context.risk_policy_version;
  const disabledReason = !accountMatches ? '建议属于其他账户，不能跨账户载入。'
    : !currentMessage ? '后续对话已更新；这条旧建议不能再载入。'
      : consumed ? '这条建议已用于一次本人确认；请重新讨论后再载入。'
        : recommendation.status !== 'READY_TO_LOAD' ? '请先在对话中补齐规则或单位歧义。'
          : !cachedVersionMatches ? '活动风控版本已变化；请在当前版本重新讨论。'
            : !requestId ? '找不到已保存的来源消息，暂不能载入。' : '';
  const labels = {
    max_position_pct: 'R9 单只仓位上限',
    max_total_position_pct: 'R10 总仓位上限',
    max_holdings: 'R15 持有证券种类上限',
    max_daily_loss: 'R11 当日最大亏损',
    max_drawdown_pct: 'R12 最大回撤',
  };
  const rows = recommendation.rules.map(row => `<div><dt>${esc(labels[row.key])}</dt><dd>${esc(homeRiskRuleValueLabel(row))} · ${esc(row.rationale)}</dd></div>`).join('');
  const questions = recommendation.clarification_questions.length
    ? `<ul class="field-hint">${recommendation.clarification_questions.map(item => `<li>${esc(item)}</li>`).join('')}</ul>` : '';
  const basis = { CUMULATIVE_NET: '累计净盈亏', DAILY_NET: '当日净盈亏', DAILY_REALIZED: '当日已实现净盈亏' }[
    recommendation.source_context.daily_loss_basis
  ];
  return `<details class="home-risk-recommendation"><summary>模型风控建议 · ${recommendation.status === 'READY_TO_LOAD' ? '待本人核对' : '需要澄清'}</summary>
    <dl class="deflist"><div><dt>来源</dt><dd>首页同账户模型讨论 · ${esc(recommendation.model_source.provider_id || recommendation.model_source.model || '模型来源未提供')}</dd></div>
      <div><dt>活动版本</dt><dd>v${esc(recommendation.source_context.risk_policy_version)} · 策略摘要 ${esc(recommendation.source_context.policy_digest.slice(0, 16))}…</dd></div>
      ${rows}<div><dt>建议依据</dt><dd>${esc(recommendation.rationale)}</dd></div>
      <div><dt>当日亏损口径</dt><dd>沿用当前 R2：${esc(basis)}</dd></div></dl>
    ${questions}${disabledReason ? `<p class="field-hint pill-warning">${esc(disabledReason)}</p>` : ''}
    <p class="field-hint">载入只填入可编辑风险表草稿；需要你重新读取原服务端差异预览，再单独本人确认，下一合法研究轮才会应用。</p>
    ${homeRiskActionResult && homeRiskActionResult.account === currentAccount && homeRiskActionResult.id === recommendation.recommendation_id
      ? `<p role="status">${esc(homeRiskActionResult.text)}</p>` : ''}
    ${riskPreviewCache && riskPreviewCache.recommendationAccountId === currentAccount && riskPreviewCache.recommendationId === recommendation.recommendation_id
      ? renderRiskApprovalPreview(riskPreviewCache.preview, riskPolicyCache?.activation?.pending, recommendation.recommendation_id) : ''}
    <button type="button" class="btn" data-home-act="load-risk-recommendation" data-home-risk-recommendation-request-id="${esc(requestId)}" ${disabledReason ? 'disabled' : ''}>载入风险表草稿</button></details>`;
}

function homeOptimizationRecommendationMarkup(recommendation, message, state) {
  if (!recommendation) return '';
  if (!validHomeOptimizationRecommendation(recommendation)) {
    return '<p class="field-hint pill-warning">首页回测建议结构无效，未提供载入操作。</p>';
  }
  const currentAccount = homeAccountId(state);
  const currentDigest = homeConfigurationDigest(state);
  const accountMatches = Boolean(currentAccount) && recommendation.account_id === currentAccount;
  const digestMatches = typeof currentDigest === 'string'
    && recommendation.source_context.configuration_digest === currentDigest;
  const requestId = message?.request_id || message?.message_id || '';
  const disabledReason = !accountMatches ? '建议属于其他账户，不能跨账户载入。'
    : !digestMatches ? '建议所依据的账户配置版本已变化或不可核对；请在当前账户重新讨论。'
      : !requestId ? '找不到已保存的来源消息，暂不能载入。' : '';
  const missingLabels = {
    BATCH_TITLE_REQUIRED:'批次名称',GOAL_DESCRIPTION_REQUIRED:'目标说明',RETURN_TARGET_REQUIRED:'收益目标',
    MAX_DRAWDOWN_TARGET_REQUIRED:'最大回撤目标',SYMBOLS_REQUIRED:'股票范围',INITIAL_CASH_REQUIRED:'虚拟本金',
    DATA_BINDING_REQUIRED:'历史数据绑定',ACCOUNT_CONFIGURATION_VERSION_REQUIRED:'账户配置版本',
    IN_SAMPLE_INTERVAL_REQUIRED:'样本内区间',OUT_OF_SAMPLE_INTERVAL_REQUIRED:'样本外区间',
    OUT_OF_SAMPLE_INTERVAL_MUST_FOLLOW_IN_SAMPLE:'样本外区间顺序',
  };
  const periods = recommendation.intervals.map(row =>
    `${row.kind === 'IN_SAMPLE' ? '样本内' : '样本外'} ${row.start_date || '待补开始日期'} 至 ${row.end_date || '待补结束日期'}`
  ).join('；');
  const missing = recommendation.missing_fields.length
    ? `<p class="field-hint">待补：${recommendation.missing_fields.map(code => esc(missingLabels[code] || code)).join('、')}</p>` : '';
  const source = recommendation.source_context;
  return `<details class="home-optimization-recommendation"><summary>模型回测建议 · ${recommendation.status === 'READY_TO_LOAD' ? '字段齐全待本人核对' : '仍有字段待补'}</summary>
    <dl class="deflist"><div><dt>来源</dt><dd>首页同账户模型讨论 · ${esc(recommendation.model_source.provider_id || recommendation.model_source.model || '模型来源未提供')}</dd></div>
      <div><dt>配置版本</dt><dd>${esc(source.configuration_schema || '未知')} · ${esc(source.configuration_digest || '未知')}</dd></div>
      <div><dt>策略版本</dt><dd>${esc(source.strategy_version || '未知')}</dd></div>
      <div><dt>历史数据绑定</dt><dd>${esc(source.data_binding_id || '待补')}</dd></div>
      <div><dt>股票</dt><dd>${recommendation.symbols.length ? recommendation.symbols.map(esc).join('、') : '待补'}</dd></div>
      <div><dt>区间</dt><dd>${esc(periods)}</dd></div>
    </dl>${missing}${disabledReason ? `<p class="field-hint pill-warning">${esc(disabledReason)}</p>` : ''}
    <p class="field-hint">这只是可修改的研究建议，不是批准或执行指令；载入不会创建批次。</p>
    <button type="button" class="btn" data-act="home-load-optimization-recommendation" data-home-recommendation-request-id="${esc(requestId)}" ${disabledReason?'disabled':''}>载入回测表</button></details>`;
}

function homeMessageRole(message) {
  const raw = String(message?.sender_type || message?.role || message?.sender || '').toUpperCase();
  if (['USER', 'HUMAN'].includes(raw)) return 'user';
  if (['AGENT', 'ASSISTANT', 'MODEL'].includes(raw)) return 'assistant';
  return 'system';
}

function homeMessageContent(message) {
  for (const key of ['content', 'text', 'message', 'reply', 'assistant_message']) {
    if (typeof message?.[key] === 'string' && message[key].trim()) return message[key];
  }
  return '';
}

function homeMessageBlockers(message) {
  const evidence = message?.evidence;
  const homeEvidence = evidence?.home_conversation;
  const storedResponse = homeEvidence?.response;
  const storedHomeEvidence = homeMessageRole(message) === 'user' ? null : homeEvidence;
  for (const values of [message?.blockers, message?.action_blockers,
    evidence?.blockers, evidence?.action_blockers,
    storedHomeEvidence?.blockers, storedResponse?.blockers]) {
    if (Array.isArray(values) && values.length) return values;
  }
  return [];
}

function homeBlockersMarkup(blockers) {
  if (!Array.isArray(blockers) || !blockers.length) return '';
  return `<ul class="field-hint home-conversation-blockers">${blockers.map((blocker) => {
    const item = isHomeRecord(blocker) ? blocker : { code: String(blocker) };
    const code = item.code || item.reason_code || item.reason || 'OWNER_BLOCKER_UNKNOWN';
    const text = typeof item.message === 'string' && item.message.trim()
      ? item.message.trim() : reasonText(String(code));
    return `<li>${esc(text)} <code>${esc(code)}</code></li>`;
  }).join('')}</ul>`;
}

function homeConversationDiagnostics(blockers) {
  const codes = [...new Set((blockers || []).map(blocker => isHomeRecord(blocker)
    ? blocker.code || blocker.reason_code || blocker.reason || 'OWNER_BLOCKER_UNKNOWN' : String(blocker)))];
  if (!codes.length) return '';
  return `<details class="field-hint home-conversation-blockers"><summary>查看诊断详情</summary><ul>${codes.map(code =>
    `<li><code>${esc(code)}</code></li>`).join('')}</ul></details>`;
}

const HOME_TEAM_ROLE_LABELS = Object.freeze({
  market_analyst: '行情分析师',
  fundamental_analyst: '基本面分析师',
  news_announcement_analyst: '新闻与公告分析师',
  counter_reviewer: '反方复核',
  synthesizer: '综合研究员',
});

function renderHomeTeamResearchReferences(value, state) {
  if (!isHomeRecord(value)) return '';
  if (value.status !== 'SAVED_RESEARCH' || value.account_id !== homeAccountId(state)) {
    const explanation = value.status === 'UNAVAILABLE'
      ? '当前账户的团队研究引用暂不可核对。'
      : '没有可核对的当前账户已保存团队研究。';
    return `<div class="home-team-references field-hint"><strong>团队研究引用</strong><p>${explanation}本条对话没有启动五角色研究。</p></div>`;
  }
  const roles = Array.isArray(value.roles) ? value.roles : [];
  const completed = roles.filter(role => role?.status === 'COMPLETED').length;
  const roleRows = roles.map(role => {
    const label = HOME_TEAM_ROLE_LABELS[role.role_id] || role.role_id;
    const refs = Array.isArray(role.evidence_refs) ? role.evidence_refs : [];
    const limits = Array.isArray(role.limitations) ? role.limitations : [];
    return `<li><strong>${esc(label)}</strong> · ${esc(role.status || 'UNKNOWN')}${role.completed_at ? ` · ${esc(when(role.completed_at))}` : ''}${refs.length ? `<div>证据引用：${refs.map(ref => `<code>${esc(ref)}</code>`).join('、')}</div>` : '<div>该角色记录没有证据引用。</div>'}${limits.length ? `<div>限制：${limits.map(item => esc(item)).join('；')}</div>` : ''}</li>`;
  }).join('');
  const recordedRoles = new Set(roles.map(role => role?.role_id));
  const missingRoles = Object.entries(HOME_TEAM_ROLE_LABELS)
    .filter(([roleId]) => !recordedRoles.has(roleId))
    .map(([, label]) => `<li>${esc(label)} · 没有角色记录</li>`).join('');
  const limitations = Array.isArray(value.limitations) ? value.limitations : [];
  const strategyNote = value.current_strategy_match === false
    ? '研究记录使用的策略版本与当前配置不同，作为历史研究引用。'
    : value.current_strategy_match === null
      ? '无法确认研究记录与当前策略版本一致。'
      : '研究记录绑定当前账户的策略版本。';
  return `<details class="home-team-references field-hint"><summary>引用已保存团队研究 · ${value.research_time ? `<time datetime="${esc(value.research_time)}">${esc(when(value.research_time))}</time>` : '时间未记录'}</summary><p>本条助手回复没有启动五角色推理（0 次）；已保存角色记录 ${roles.length}/5，其中 ${completed}/5 为已完成。${esc(strategyNote)}</p><p>研究运行 ${esc(value.run_id || '编号未记录')} · 数据来源标记 ${esc(value.data_origin || '未记录')}</p><ul>${roleRows}${missingRoles}</ul>${limitations.length ? `<p>研究整体限制：${limitations.map(item => esc(item)).join('；')}</p>` : '<p>团队记录没有保存整体限制说明。</p>'}</details>`;
}

function homeProposalSummary(proposal) {
  if (!isHomeRecord(proposal)) return '';
  const terms = proposal.operation === 'SUBMIT'
    ? `${proposal.side === 'BUY' ? '买入' : proposal.side === 'SELL' ? '卖出' : '订单'} ${proposal.instrument_id || '未识别标的'} ${proposal.quantity ?? '未提供数量'} 股 · 限价 ${proposal.limit_price ?? '未提供'}`
    : proposal.operation === 'CANCEL' ? `撤销订单 ${proposal.order_id || '未提供订单号'}`
    : proposal.operation === 'REPLACE' ? `改单 ${proposal.order_id || '未提供订单号'} · 撤销旧单未成交部分，新委托 ${proposal.quantity ?? '未提供数量'} 股 · 限价 ${proposal.limit_price ?? '未提供'}；历史已成交保留`
    : proposal.operation === 'CLOSE_AVAILABLE' ? '清可卖部分：由当前账户持仓生成冻结清单；逐项核对可卖、受限、已冻结、报价与费用后确认' : '';
  return terms ? `<p class="field-hint">建议草稿（尚未预览或执行）：${esc(terms)}</p>` : '';
}

function homeReceiptMarkup(value) {
  if (!isHomeRecord(value)) return '';
  const status = typeof value.status === 'string' ? value.status : '';
  const orderId = value.order_id || value.operation_receipt?.order_id || value.receipt?.order_id;
  const previewId = value.preview_id || value.preview_reference?.preview_id;
  const receipt = value.operation_receipt || value.receipt;
  const rows = [];
  if (previewId) rows.push(`<dt>原订单预览</dt><dd><code>${esc(previewId)}</code></dd>`);
  if (status) rows.push(`<dt>订单所有者状态</dt><dd>${esc(status)}</dd>`);
  if (orderId) rows.push(`<dt>订单号</dt><dd><code>${esc(orderId)}</code></dd>`);
  if (isHomeRecord(receipt) && receipt.state) rows.push(`<dt>回执状态</dt><dd>${esc(receipt.state)}</dd>`);
  const closeResult = receipt?.schema === 'AQN-CLOSE-AVAILABLE-RESULT/1'
    ? closeBatchResultMarkup(receipt) : '';
  if (!rows.length) return '';
  return `<dl class="deflist home-conversation-receipt">${rows.join('')}</dl>${closeResult}`;
}

export function renderHomeConversationMessage(message, messages, state, currentModelDispatch = false, readOnly = false) {
  const role = homeMessageRole(message);
  const content = homeMessageContent(message);
  if (role === 'user' && content) return `<article class="home-conversation-message home-message-user">
    <div class="home-message-heading"><strong>你</strong></div>
    <p>${esc(content).replaceAll('\n', '<br>')}</p>
  </article>`;
  if (!content) return '';
  const homeEvidence = message.evidence?.home_conversation;
  const origin = homeEvidence?.origin;
  const requestId = typeof message.request_id === 'string' ? message.request_id : '';
  const currentConversationTurn = homeChatTurnFallback?.accountId === homeConversationAccountId(state)
    && requestId === `${homeChatTurnFallback.requestId}:assistant`;
  const isCurrentModelDispatch = role === 'assistant' && origin === 'MODEL' && currentModelDispatch;
  const actualModel = homeThreadModel(message);
  const localResearch = renderLocalResearchEvidence(message.evidence?.personal_chat_result);
  const label = role === 'assistant'
    ? actualModel || (isPaperHome() && origin === 'MODEL' ? isCurrentModelDispatch ? '本次新派发模型回复' : '已保存模型回复'
      : isPaperHome() && origin === 'UNVERIFIED' && currentConversationTurn ? '本次对话返回（来源未核实）'
      : isPaperHome() && origin === 'PARSER' ? '本地解析回复'
        : isPaperHome() && origin === 'OWNER_REASON' ? '服务端返回结果'
          : isPaperHome() && origin === 'PAPER_OWNER' ? 'Paper 操作回执' : '助手回复')
    : '系统记录';
  const createdAt = message.created_at || message.timestamp || message.recorded_at;
  const originNote = isPaperHome() && role === 'assistant' && origin === 'MODEL' && isCurrentModelDispatch
    ? '<p class="field-hint home-conversation-origin">本次新派发的单条模型回复，使用服务端本次读取的当前账户、账本与已保存配置上下文；没有启动新五角色研究。下方团队研究若有列出，属于已保存历史回执。</p>'
    : isPaperHome() && role === 'assistant' && origin === 'MODEL'
      ? '<p class="field-hint home-conversation-origin">已保存的模型回复记录；当前页面只是读取历史，没有为显示它重新派发模型或团队研究。下方团队研究若有列出，属于已保存历史回执。</p>'
    : isPaperHome() && role === 'assistant' && origin === 'UNVERIFIED' && currentConversationTurn
      ? '<p class="field-hint home-conversation-origin">本次对话返回的内容没有服务端来源标记；无法确认是否实际派发模型，也没有新五角色研究回执。显示此结果不会重新派发调用。</p>'
    : isPaperHome() && role === 'assistant' && origin === 'PARSER'
      ? '<p class="field-hint home-conversation-origin">本地受限解析结果；没有派发模型，也没有请求订单预览或确认。</p>'
      : isPaperHome() && role === 'assistant' && origin === 'OWNER_REASON'
        ? '<p class="field-hint home-conversation-origin">服务端返回的原因或结果；只有明确的服务端回执才表示操作状态。</p>'
        : isPaperHome() && role === 'assistant' && origin === 'PAPER_OWNER'
          ? '<p class="field-hint home-conversation-origin">Paper 操作所有者返回的回执；状态以显示的回执字段为准。</p>' : '';
  const proposal = role === 'assistant' && homeEvidence?.origin !== 'PAPER_OWNER'
    ? (message.action_proposal || message.evidence?.action_proposal
      || message.evidence?.home_conversation?.action_proposal
      || message.evidence?.home_conversation?.response?.action_proposal)
    : null;
  const optimizationRecommendation = role === 'assistant'
    ? homeEvidence?.response?.optimization_recommendation ?? message.optimization_recommendation
    : null;
  const riskRecommendation = role === 'assistant'
    ? homeEvidence?.response?.risk_recommendation ?? message.risk_recommendation
    : null;
  const teamResearchReferences = role === 'assistant'
    ? homeEvidence?.response?.team_research_references ?? message.team_research_references
    : null;
  const strategyFeedbackRequested = role === 'assistant'
    && (homeEvidence?.response?.strategy_feedback_requested === true
      || message.strategy_feedback_requested === true);
  let attachedSources = role === 'assistant'
    ? renderHomeAttachedSources(homeEvidence?.response?.attached_sources, {
        requestedSourceIds: homeEvidence?.request?.mcp_source_ids
          ?? homeEvidence?.response?.mcp_source_ids,
      })
    : '';
  if (role === 'assistant') {
    attachedSources += renderHomeAttachedPluginSources(homeEvidence?.response?.attached_plugin_sources, {
      requestedPluginSourceIds: homeEvidence?.request?.plugin_source_ids
        ?? homeEvidence?.response?.plugin_source_ids,
    });
  }
  const lifecycle = homeEvidence?.lifecycle;
  const savedPreview = homeEvidence?.origin === 'PAPER_OWNER' && lifecycle?.phase === 'PREVIEW'
    && lifecycle.owner_result?.schema === 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1'
    && ['REPLACE', 'CLOSE_AVAILABLE'].includes(lifecycle.owner_result?.operation)
    && lifecycle.owner_result?.account_id === homeAccountId(state)
    ? lifecycle.owner_result : null;
  const savedPreviewMarkup = savedPreview
    ? `<details class="home-saved-order-preview"><summary>查看当时的操作预览</summary><p class="field-hint">这是当时保存的预览，不代表当前仍可执行；新的操作需要重新预览并确认。</p><p>${esc(manualOrderPreviewSummaryText(savedPreview)).replaceAll('\n', '<br>')}</p></details>`
    : '';
  const lifecycleOutcome = isHomeRecord(lifecycle) ? {
    status: lifecycle.status,
    preview_id: lifecycle.owner_result?.preview_id,
    operation_receipt: lifecycle.owner_result?.operation_receipt,
    error_code: lifecycle.owner_result?.error_code,
  } : null;
  const outcome = message.order_outcome || message.evidence?.order_outcome
    || message.preview_receipt || message.evidence?.preview_receipt
    || message.evidence?.home_conversation?.order_outcome || lifecycleOutcome;
  return `<article class="home-conversation-message home-message-${role}">
    <div class="home-message-heading"><strong>${esc(label)}</strong>${createdAt ? `<time>${esc(when(createdAt))}</time>` : ''}</div>
    <div class="home-chat-md">${renderHomeMarkdown(content)}</div>
    ${localResearch || originNote}
    ${attachedSources}
    ${renderHomeTeamResearchReferences(teamResearchReferences, state)}
    ${homeConversationDiagnostics(homeMessageBlockers(message))}
    ${strategyFeedbackRequested && !readOnly ? '<button type="button" class="btn btn-sm" data-home-act="open-paper-feedback">查看方向与策略变更</button>' : ''}
    ${homeProposalSummary(proposal)}${readOnly ? '' : homeOptimizationRecommendationMarkup(optimizationRecommendation, message, state) + homeRiskRecommendationMarkup(riskRecommendation, message, state, messages)}${savedPreviewMarkup}${homeReceiptMarkup(outcome)}
  </article>`;
}

function conversationHasLocalTurn(messages, turn) {
  if (!turn) return true;
  if (messages.some((message) => message.request_id === turn.requestId
    || message.request_id === `${turn.requestId}:assistant`
    || message.command_key === turn.commandKey
    || message.evidence?.command_key === turn.commandKey)) return true;
  const normalized = messages.map((message) => ({ role: homeMessageRole(message), content: homeMessageContent(message) }));
  for (let index = Math.max(0, normalized.length - 4); index < normalized.length - 1; index += 1) {
    if (normalized[index].role === 'user' && normalized[index].content === turn.userMessage
      && normalized.slice(index + 1).some((row) => row.role === 'assistant' && row.content === turn.reply)) return true;
  }
  return false;
}

function normalizeHomeActionProposal(value) {
  if (value === null) return { valid: true, request: null };
  if (!isHomeRecord(value) || value.schema !== 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1'
    || typeof value.command_key !== 'string' || !value.command_key.trim()
    || value.command_key !== value.command_key.trim()
    || !/^HOME-PREVIEW-[0-9a-f]{64}$/.test(value.command_key)
    || typeof value.account_id !== 'string' || !value.account_id.trim()
    || !Number.isSafeInteger(value.expected_ledger_version) || value.expected_ledger_version < 0) {
    return { valid: false };
  }
  const common = ['schema', 'command_key', 'operation', 'account_id', 'expected_ledger_version'];
  if (value.operation === 'SUBMIT') {
    const allowed = new Set([...common, 'instrument_id', 'side', 'quantity', 'limit_price', 'phase_id']);
    if (Object.keys(value).some((key) => !allowed.has(key))
      || typeof value.instrument_id !== 'string' || !value.instrument_id
      || canonicalPaperInstrumentId(value.instrument_id) !== value.instrument_id
      || !['BUY', 'SELL'].includes(value.side)
      || !Number.isSafeInteger(value.quantity) || value.quantity <= 0
      || (typeof value.limit_price !== 'string' && typeof value.limit_price !== 'number')
      || !String(value.limit_price).trim() || !Number.isFinite(Number(value.limit_price))
      || Number(value.limit_price) <= 0
      || (Object.hasOwn(value, 'phase_id') && (typeof value.phase_id !== 'string' || !value.phase_id.trim()))) {
      return { valid: false };
    }
    const request = { ...value };
    return { valid: true, request };
  }
  if (value.operation === 'CANCEL') {
    const allowed = new Set([...common, 'order_id']);
    if (Object.keys(value).some((key) => !allowed.has(key))
      || typeof value.order_id !== 'string' || !value.order_id.trim() || value.order_id !== value.order_id.trim()) {
      return { valid: false };
    }
    return { valid: true, request: { ...value } };
  }
  if (value.operation === 'REPLACE') {
    const allowed = new Set([...common, 'order_id', 'quantity', 'limit_price']);
    if (Object.keys(value).some((key) => !allowed.has(key))
      || typeof value.order_id !== 'string' || !/^O-[0-9a-f]{24}$/.test(value.order_id)
      || !Number.isSafeInteger(value.quantity) || value.quantity <= 0
      || (typeof value.limit_price !== 'string' && typeof value.limit_price !== 'number')
      || !/^\d+(?:\.\d+)?$/.test(String(value.limit_price))
      || !Number.isFinite(Number(value.limit_price)) || Number(value.limit_price) <= 0) {
      return { valid: false };
    }
    return { valid: true, request: { ...value } };
  }
  if (value.operation === 'CLOSE_AVAILABLE') {
    if (Object.keys(value).some((key) => !common.includes(key))) return { valid: false };
    return { valid: true, request: { ...value } };
  }
  return { valid: false };
}

function homeOrderDraftFromRequest(request) {
  if (!request) return null;
  return {
    sourceRequest: { ...request },
    operation: request.operation,
    instrument_id: request.instrument_id || '',
    side: request.side || 'BUY',
    quantity: request.quantity == null ? '' : String(request.quantity),
    limit_price: request.limit_price == null ? '' : String(request.limit_price),
    // Phase selection is always an explicit user edit in the order form.
    // Parser/model output alone must not add a phase to an order request.
    phase_id: '',
    order_id: request.order_id || '',
    requireFreshProposal: false,
  };
}

function proposalContextMatches(state, request) {
  const ledger = visibleLedger(state);
  return Boolean(ledger && !isCreditAccount(ledger)
    && ledger.account_id === request.account_id
    && ledger.version === request.expected_ledger_version
    && state?.runtime?.ledger_capability === true
    && canControlRuntime(state));
}

function renderHomeProposalDraft(state) {
  if (!homeProposalDraft) return '';
  const request = homeProposalDraft.sourceRequest;
  const pending = Boolean(homePendingConfirmation);
  const previewUnknown = Boolean(homePendingPreview);
  const confirmationRecoveryPending = homeManualConfirmationRecoveryInFlight.has(homeScopeAccount);
  const contextMatches = proposalContextMatches(state, request);
  const locked = pending || previewUnknown || confirmationRecoveryPending
    || Boolean(homeChatUnknownMessage) || !contextMatches || homeConversationBusy;
  const operation = homeProposalDraft.operation;
  const commonLock = locked ? 'disabled' : '';
  const proposalFields = operation === 'SUBMIT' ? `
    <div class="grid-2">
      <div class="field"><label for="home-proposal-instrument">证券代码</label><input id="home-proposal-instrument" class="input" data-home-order-field="instrument_id" value="${esc(homeProposalDraft.instrument_id)}" autocomplete="off" ${commonLock}></div>
      <div class="field"><label for="home-proposal-side">方向</label><select id="home-proposal-side" class="input" data-home-order-field="side" ${commonLock}><option value="BUY" ${homeProposalDraft.side === 'BUY' ? 'selected' : ''}>买入</option><option value="SELL" ${homeProposalDraft.side === 'SELL' ? 'selected' : ''}>卖出</option></select></div>
      <div class="field"><label for="home-proposal-quantity">数量（股）</label><input id="home-proposal-quantity" class="input" type="number" min="1" step="1" data-home-order-field="quantity" value="${esc(homeProposalDraft.quantity)}" ${commonLock}></div>
      <div class="field"><label for="home-proposal-price">限价（元/股）</label><input id="home-proposal-price" class="input" type="text" inputmode="decimal" data-home-order-field="limit_price" value="${esc(homeProposalDraft.limit_price)}" ${commonLock}></div>
      <div class="field"><label for="home-proposal-phase">交易阶段（可选）</label><input id="home-proposal-phase" class="input" data-home-order-field="phase_id" value="${esc(homeProposalDraft.phase_id)}" placeholder="仅在你明确要求时填写" ${commonLock}></div>
    </div>` : operation === 'REPLACE' ? `
    <div class="grid-2">
      <div class="field"><label for="home-proposal-order-id">待改单的原订单号</label><input id="home-proposal-order-id" class="input" data-home-order-field="order_id" value="${esc(homeProposalDraft.order_id)}" autocomplete="off" ${commonLock}></div>
      <div class="field"><label for="home-proposal-quantity">新单数量（股）</label><input id="home-proposal-quantity" class="input" type="number" min="1" step="1" data-home-order-field="quantity" value="${esc(homeProposalDraft.quantity)}" ${commonLock}></div>
      <div class="field"><label for="home-proposal-price">新单限价（元/股）</label><input id="home-proposal-price" class="input" type="text" inputmode="decimal" data-home-order-field="limit_price" value="${esc(homeProposalDraft.limit_price)}" ${commonLock}></div>
    </div><p class="field-hint">撤销旧单未成交部分，再按新单数量委托；旧单历史已成交保留。新单数量不包含旧单已成交量，也不是追加量。</p>` : operation === 'CLOSE_AVAILABLE' ? `
    <p class="field-hint">仅预览当前账户可卖现货。清单由服务端按持仓、已冻结数量、交易限制和有效报价生成；不能在聊天中指定证券、数量或价格。确认只针对显示的冻结清单，重试不会纳入新增持仓。</p>` : `
    <div class="field"><label for="home-proposal-order-id">待撤订单号</label><input id="home-proposal-order-id" class="input" data-home-order-field="order_id" value="${esc(homeProposalDraft.order_id)}" autocomplete="off" ${commonLock}></div>`;
  const reason = pending
    ? '确认结果尚未确定；只能用相同预览和命令重试，不能修改草稿后再提交。'
    : confirmationRecoveryPending ? '正在找回原确认记录，请稍候；不会重新提交订单。'
    : previewUnknown ? '预览结果尚未确认；只能用相同条款和命令重试，不能打开确认或修改草稿。'
    : homeChatUnknownMessage ? '条款更新结果尚未确认；请先用同一消息重试对话，再读取预览。'
    : !contextMatches ? '账户、账本版本或运行能力已变化；请重新发送请求，读取最新账户上下文。'
      : '这是可编辑草稿。消息只生成回复和草稿；必须先读取原订单 owner 的预览，再由你明确确认一次。';
  return `<section class="card home-order-proposal" data-home-order-proposal>
    <div class="card-h"><div><span class="eyebrow">临时 Paper 操作</span><h2>${({ CANCEL: '撤单建议', REPLACE: '改单建议', CLOSE_AVAILABLE: '清可卖部分' })[operation] || '买卖建议'} · ${pending ? '原确认待核对' : operation === 'CLOSE_AVAILABLE' ? '待预览清单' : '可编辑草稿'}</h2></div><span class="pill pill-warning">${pending ? '执行结果待确认' : '尚未执行'}</span></div>
    <p class="field-hint">${esc(reason)}</p>
    ${proposalFields}
    <div class="toolbar-inline">
      ${pending ? `<button type="button" class="btn btn-primary" data-home-act="retry-confirmation" ${confirmationRecoveryPending || homeConversationBusy ? 'disabled' : ''}>重试原订单确认</button>` : `<button type="button" class="btn btn-primary" data-home-act="preview-order" ${(!previewUnknown && !contextMatches) || confirmationRecoveryPending || homeConversationBusy || Boolean(homeChatUnknownMessage) ? 'disabled' : ''}>${previewUnknown ? '用同一请求重试预览' : '读取原订单预览'}</button>`}
      <button type="button" class="btn" data-home-act="discard-draft" ${pending || previewUnknown ? 'disabled' : ''}>丢弃草稿</button>
    </div>
  </section>`;
}

function homeConversationNoticeMarkup() {
  if (!homeChatNotice) return '';
  const cls = homeChatNotice.kind === 'error' || homeChatNotice.kind === 'warning' ? 'pill-warning' : 'pill-neutral';
  return `<div class="field-hint home-chat-notice" role="status"><span class="pill ${cls}">${esc(homeChatNotice.title)}</span><p>${esc(homeChatNotice.text)}</p>${homeConversationDiagnostics(homeChatNotice.blockers)}</div>`;
}

function homeOrderNoticeMarkup() {
  if (!homeOrderNotice) return '';
  const cls = homeOrderNotice.kind === 'success' ? 'pill-positive'
    : homeOrderNotice.kind === 'info' ? 'pill-neutral' : 'pill-warning';
  const recovery = homeOrderNotice.manualRecovery;
  const recoveryBusy = homeConversationBusy || homeManualConfirmationRecoveryInFlight.has(homeScopeAccount);
  const recoverySummary = recovery?.summaryText
    ? `<p class="field-hint">${esc(recovery.summaryText)}</p>` : '';
  const recoveryActions = recovery
    ? `${recovery.canRead ? `<button type="button" class="btn btn-sm" data-home-act="read-manual-confirmation-result" ${recoveryBusy ? 'disabled' : ''}>查看原确认结果</button>` : ''}${recovery.canRetry ? `<button type="button" class="btn btn-sm btn-primary" data-home-act="retry-confirmation" ${recoveryBusy ? 'disabled' : ''}>重试原订单确认</button>` : ''}${recovery.refreshDirectory ? `<button type="button" class="btn btn-sm" data-home-act="refresh-manual-confirmation-directory" ${recoveryBusy ? 'disabled' : ''}>重新查询确认记录</button>` : ''}`
    : '';
  return `<div class="field-hint home-order-notice" role="status"><span class="pill ${cls}">${esc(homeOrderNotice.title)}</span><p>${esc(homeOrderNotice.text).replaceAll('\n', '<br>')}</p>${recoverySummary}<div class="toolbar-inline">${recoveryActions}</div>${homeOrderNotice.receipt ? homeReceiptMarkup({ status: homeOrderNotice.status, preview_id: homeOrderNotice.previewId, operation_receipt: homeOrderNotice.receipt }) : ''}${homeOrderNotice.receipt ? '<button type="button" class="btn btn-sm" data-act="nav" data-view="ledger">查看持仓与订单账本</button>' : ''}${homeBlockersMarkup(homeOrderNotice.blockers || [])}</div>`;
}

function renderHomeRuntimeEvidence(state) {
  const controls = paperControlState(state || {});
  const configuration = state?.account_configuration?.configuration || {};
  const accountId = paperHomeReadAccount(state)?.account_id || '';
  const ledger = controls.ledger;
  const runtimeStrategyVersion = state?.runtime?.ledger_capability === true
    && ledger?.account_id === accountId ? state.runtime.strategy_version : null;
  const boundExecutionVersion = typeof runtimeStrategyVersion === 'string'
    && runtimeStrategyVersion.trim() ? runtimeStrategyVersion : '未知/未绑定';
  const scheduler = state?.scheduler || {};
  const worker = state?.scheduler_worker || state?.application?.scheduler_worker || {};
  const enabledText = ledger?.paused === true || ledger?.new_enabled === false || scheduler.plan_state === 'PAUSED'
    ? '新增已暂停'
    : ledger?.new_enabled === true ? '新增已启用' : '未知';
  const processText = typeof scheduler.process_state === 'string' ? scheduler.process_state
    : worker.running === true ? 'RUNNING' : worker.running === false ? 'STOPPED' : '未知';
  const rows = [
    ['账户', accountId ? `…${accountId.slice(-8)}` : '未知'],
    ['Paper 应用', state?.application?.status || '未知'],
    ['账本版本', Number.isSafeInteger(ledger?.version) && ledger.version >= 0 ? String(ledger.version) : '未知'],
    ['新增控制', controls.emergency ? '紧急停止锁定' : enabledText],
    ['调度计划', typeof scheduler.plan_state === 'string' ? scheduler.plan_state : '未知'],
    ...(chartTeamLayout ? [
      ['调度记录中的进程状态', scheduler.process_state || '未知'],
      ['当前调度线程', worker.running === true ? '运行中' : worker.running === false ? '未运行' : '未知'],
    ] : [['后台进程', processText]]),
    ['配置保存的策略版本', configuration.strategy_version || '未知'],
    ['运行时有效绑定版本', boundExecutionVersion],
    ['数据绑定', configuration.data_binding_id || '未知'],
    ['模型设置开关', state?.model_settings?.enabled === true ? '已启用' : state?.model_settings?.enabled === false ? '未启用' : '未知'],
  ];
  return `<details class="home-runtime-evidence" data-home-runtime-evidence><summary>当前账户与运行状态证据</summary>
    <dl class="deflist">${rows.map(([label, value]) => `<div><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join('')}</dl>
    <p class="field-hint">来源：本页最近读取的 Workbench 账户、配置、账本与调度状态。缺失字段显示“未知”；这里不推断行情新鲜度或执行资格。</p></details>`;
}

function renderHomeStrategyDraft(state) {
  const editor = renderStrategyDraftEditor(state, {review: true});
  return editor ? `<details data-home-strategy-draft${paperHomeDetailOpen('[data-home-strategy-draft]')}>
    <summary>策略草稿与历史版本</summary><p class="field-hint">主控输入「查看策略草稿」或「修订策略：新的草稿内容」。</p>${editor}</details>` : '';
}

function renderHomeControlEntrypoints(state) {
  if (!isPaperHome()) return '';
  const controls = paperControlState(state || {});
  const ledger = scopedPaperLedger(state);
  const canPause = controls.controlHost && !controls.recoveryRequired && !controls.stopped
    && !controls.emergency && !controls.paused;
  return `<section class="home-control-entrypoints" aria-labelledby="home-control-entrypoints-title">
    <h3 id="home-control-entrypoints-title">模拟盘主控入口</h3>
    <p class="field-hint">模型只解释或整理建议草稿，不能应用策略、风险或账户设置。暂停直接调用现有 Paper 控制接口，不等待对话；订单文字不会由模型执行。</p>
    <div class="home-chat-shortcuts" aria-label="模拟盘主控入口">
      <button type="button" class="btn btn-sm" data-act="nav" data-view="team">查看研究记录</button>
      <button type="button" class="btn btn-sm" data-home-act="open-strategy-draft">创建与编辑策略草稿</button>
      <button type="button" class="btn btn-sm" data-act="nav" data-view="setup">查看或设置研究与模拟范围</button>
      <button type="button" class="btn btn-sm" data-home-act="open-chart-watchlist">管理看盘自选</button>
      <button type="button" class="btn btn-sm" data-home-act="open-chart-candidates">编辑待采用股票池</button>
      <button type="button" class="btn btn-sm" data-home-act="open-paper-feedback">策略研究建议草稿</button>
      <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请基于本账户当前活动风控版本整理一份风控建议草稿，列出当前值、建议值、理由、生效时点和所需本人确认；不要保存或应用。">风险建议草稿</button>
      <button type="button" class="btn btn-sm" data-act="nav" data-view="setup">首次账户设置与当前配置</button>
      <a class="btn btn-sm" href="/settings.html#data-source-title">行情来源设置</a>
      <a class="btn btn-sm" href="/settings.html#model-config-title">模型服务与凭据设置</a>
      <button type="button" class="btn btn-sm" data-home-act="show-runtime-evidence">查看运行状态与来源</button>
      <button type="button" class="btn btn-sm" data-act="pause" ${canPause ? '' : 'disabled'}>${controls.paused ? '新增已暂停' : '暂停新增'}</button>
    </div>
    <p class="field-hint">首页共用一个输入框。发送消息使用主控；选择收件人可询问研究角色或团队。选择未来轮次的策略版本不会启动模拟。行情、模型服务与凭据通过设置页管理。</p>
    ${renderHomeStrategyDraft(state)}
    <details class="home-control-supported-flow"><summary>策略版本：服务器差异预览与本人批准</summary>
      <p class="field-hint">策略文本只是描述性草稿。类型化预设只有通过下方服务器预览，并由本人批准后才预约下一未认领轮次；最终状态以服务器回执为准。</p>
      ${renderPaperPresetControl(state)}
    </details>
    ${ledger && state.stage === 'ENGINEERING_VALIDATION' && state.runtime?.ledger_capability === true
      ? riskSidebar(riskPolicyCache, ledger.account_id, state.account_configuration?.configuration ?? null)
      : '<p class="lock-hint">当前 Workbench 未提供可核验的 Paper 运行时风控上下文；首页不提供风控预览或修改。请完成账户准备并刷新 Paper 状态后重试。</p>'}
    ${renderHomeRuntimeEvidence(state)}
  </section>`;
}

function homeStrategyFeedbackGoal(messages, accountId) {
  if (!Array.isArray(messages) || typeof accountId !== 'string' || !accountId) return null;
  for (let index=messages.length-1;index>=0;index--) {
    const assistant=messages[index];
    if(homeMessageRole(assistant)!=='assistant') continue;
    const response=assistant?.evidence?.home_conversation?.response;
    if(response?.strategy_feedback_requested!==true&&assistant.strategy_feedback_requested!==true) continue;
    const reference=response.strategy_feedback_reference;
    if(!isHomeRecord(reference) || reference.schema!=='AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1'
        || typeof reference.request_id!=='string' || !/^HOME-[0-9a-f]{64}$/.test(reference.request_id)) {
      const oldRequest=typeof assistant.request_id==='string'
        ? assistant.request_id.replace(/:assistant$/,'') : null;
      const oldUser=oldRequest?messages.find(item=>homeMessageRole(item)==='user'&&item.request_id===oldRequest):null;
      return {reference:null,text:oldUser&&typeof oldUser.content==='string'?oldUser.content:null,required:true};
    }
    if(reference.account_id!==accountId) continue;
    const requestId=reference.request_id;
    const user=messages.find(item=>homeMessageRole(item)==='user'&&item.request_id===requestId);
    const validReference=assistant.request_id===`${requestId}:assistant`;
    return {
      reference:validReference?reference:null,
      text:user&&typeof user.content==='string'?user.content:null,
      required:true,
    };
  }
  return null;
}

let homeStrategyChat = null;
let homeStrategyChatSequence = 0;
let homeStrategyChatSaving = false;
const MAX_DIRECT_DRAFT_CHANGE = 280;

function smallDraftChange(before, after) {
  let start = 0;
  while (start < before.length && start < after.length && before[start] === after[start]) start += 1;
  let end = 0;
  while (end < before.length - start && end < after.length - start
      && before[before.length - 1 - end] === after[after.length - 1 - end]) end += 1;
  return before.length + after.length - 2 * (start + end) <= MAX_DIRECT_DRAFT_CHANGE;
}

function visibleStrategyDraft(state) {
  const owner = paperHomeReadAccount(state)?.account_id;
  const current = state?.strategy_workspace?.strategy?.current;
  return owner && homeAccountId(state) === owner && Number.isSafeInteger(current?.version)
    && current.version >= 0 && typeof current.title === 'string' && typeof current.content === 'string'
    ? {owner, version: current.version, title:current.title, content:current.content} : null;
}

function renderHomeStrategyChat(state) {
  const item = homeStrategyChat;
  if (!item || item.owner !== homeAccountId(state)) return '';
  const before = item.before;
  return `<div data-home-strategy-chat aria-live="polite">
    ${item.request ? `<p class="home-request-text">${esc(item.request)}</p>` : ''}
    ${item.message ? `<p class="field-hint">${esc(item.message)}</p>` : ''}
    ${before ? `<dl class="deflist">
      <div><dt>账户绑定策略</dt><dd>${esc(state?.account_configuration?.configuration?.strategy_version || '未绑定')}</dd></div>
      <div><dt>当前描述性草稿 v${before.version}</dt><dd><strong>${esc(before.title || '无标题')}</strong><p style="white-space:pre-wrap">${esc(before.content || '空')}</p></dd></div>
      ${item.after ? `<div><dt>拟保存的新草稿</dt><dd><strong>${esc(item.after.title)}</strong><p style="white-space:pre-wrap">${esc(item.after.content)}</p></dd></div>` : ''}
    </dl>` : ''}
    ${item.after && !item.direct ? `<p class="field-hint">这次修订将大幅修改描述性草稿。运行策略、风险额度和委托保持原状。</p>
    <div class="chat-decision-actions"><button class="btn btn-primary" type="button" data-home-act="confirm-strategy-chat" data-home-strategy-chat-id="${item.id}"${homeStrategyChatSaving ? ' disabled' : ''}>确认这一次</button>
    <button class="btn" type="button" data-home-act="cancel-strategy-chat"${homeStrategyChatSaving ? ' disabled' : ''}>取消</button></div>` : ''}
    ${item.after && item.direct && !homeStrategyChatSaving ? `<button class="btn btn-sm" type="button" data-home-act="retry-strategy-chat" data-home-strategy-chat-id="${item.id}">重试保存草稿</button>` : ''}
  </div>`;
}

function handleHomeStrategyChat(root, text, state) {
  if (!isPaperHome()) return false;
  const view = /^(?:查看(?:当前)?策略(?:草稿)?|当前策略(?:草稿)?)[。？?]?$/.test(text);
  const edit = /^(修订|修改|追加)策略(?:草稿)?[：:]\s*([\s\S]+)$/.exec(text);
  if (!view && !edit) return false;
  if (homeStrategyChatSaving) return true;
  const owner = homeAccountId(state);
  const current = visibleStrategyDraft(state);
  const entry = edit?.[2].trim();
  const content = edit?.[1] === '追加' && current?.content ? current.content + '\n' + entry : entry;
  let message = '';
  let after = null;
  if (!current) message = '尚无可核对的当前账户策略草稿。';
  else if (edit && (!entry || content.length > 20000 || HOME_CHAT_SENSITIVE_TEXT.test(entry))) {
    message = '请输入有效草稿内容。凭据只能在安全设置页管理。';
  } else if (edit && content === current.content) message = '草稿内容没有变化。';
  else if (edit) after = {title:current.title || '策略草稿', content, baseVersion:current.version};
  const direct = Boolean(after && smallDraftChange(current.content, content));
  homeStrategyChat = {owner, request:text, id:++homeStrategyChatSequence, before:direct ? null : current,
    base:current, after, direct, message};
  homeChatMessageDraft = '';
  if (direct) void saveHomeStrategyChat(root, homeStrategyChat);
  else renderHomeActionState(root);
  return true;
}

async function saveHomeStrategyChat(root, item) {
  if (homeStrategyChatSaving || !item?.after || homeStrategyChat !== item) return;
  const matches = () => {
    const current = visibleStrategyDraft(getState());
    return current?.owner === item.owner && current.version === item.base.version
      && current.title === item.base.title && current.content === item.base.content;
  };
  if (!matches()) {
    homeStrategyChat = {...item, before:visibleStrategyDraft(getState()), after:null, message:'草稿版本已变化。请查看最新版本后重新修订。'};
    return renderHomeActionState(root);
  }
  const intent = 'home-strategy-draft-' + item.owner;
  homeStrategyChatSaving = true;
  homeStrategyChat = item = {...item, message:'正在保存策略草稿…'};
  renderHomeActionState(root);
  try {
    const result = await saveStrategy(item.after, retryCommandKey(intent, item.after));
    if (result?.status !== 'SAVED' || result.strategy?.version !== item.after.baseVersion + 1) throw new Error('STRATEGY_RECEIPT_UNAVAILABLE');
    completeCommandIntent(intent, item.after);
    if (homeAccountId(getState()) === item.owner && homeStrategyChat === item) {
      homeStrategyChat = {...item, before:null, after:null, message:`已保存策略草稿 v${result.strategy.version}，未激活。`};
    }
    await refresh({afterMutation:true});
  } catch (error) {
    if (homeAccountId(getState()) !== item.owner || homeStrategyChat !== item) return;
    if (error?.code === 'STRATEGY_VERSION_CONFLICT') {
      completeCommandIntent(intent, item.after);
      await refresh();
      if (homeStrategyChat === item) homeStrategyChat = {...item, before:visibleStrategyDraft(getState()), after:null,
        message:'草稿版本已变化，未覆盖最新版本。请重新修订。'};
    } else {
      const reason = error?.code || error?.message || 'STRATEGY_RECEIPT_UNAVAILABLE';
      homeStrategyChat = {...item, message:`保存结果未确认（${reason}）。请核对当前草稿或重试本次保存。`};
    }
  } finally {
    homeStrategyChatSaving = false;
    renderHomeActionState(root);
  }
}

function renderHomeWatchlistProposal(state) {
  const proposal = homeWatchlistProposal;
  const stockPool = renderStockPoolAddition(state);
  if (!proposal && !homeWatchlistNotice && !stockPool) return '';
  return `<div data-home-watchlist-proposal aria-live="polite">
    ${homeWatchlistNotice ? `<p class="field-hint">${esc(homeWatchlistNotice)}</p>` : ''}
    ${proposal ? `${proposal.after ? `<dl class="deflist">
      <div><dt>待采用股票池（当前）</dt><dd>${esc(proposal.before.join('、') || '空')}</dd></div>
      <div><dt>确认后</dt><dd>${esc(proposal.after.join('、'))}</dd></div>
    </dl><p class="field-hint">仅保存候选，正式账户的策略范围与委托不受影响。</p>`
      : `<dl class="deflist">
      <div><dt>看盘自选</dt><dd>${esc(proposal.symbol)}</dd></div>
      <div><dt>当前</dt><dd>${proposal.present ? '未加入' : '已加入'}</dd></div>
      <div><dt>确认后</dt><dd>${proposal.replacement ? '替换为 ' + esc(proposal.replacement) : proposal.present ? '加入自选' : '移除自选'}</dd></div>
    </dl>
    <p class="field-hint">仅修改看盘自选，不变更策略股票池或委托。</p>`}
    <button type="button" class="btn btn-primary" data-home-act="confirm-watchlist" data-home-watchlist-id="${proposal.id}"${homeWatchlistSaving ? ' disabled' : ''}>确认这一次</button> <button type="button" class="btn" data-home-act="cancel-watchlist" ${homeWatchlistSaving ? 'disabled' : ''}>取消</button>` : ''}
    ${stockPool}
  </div>`;
}

function stockPoolConfiguration(state) {
  const configuration = state?.account_configuration?.configuration;
  if (isPaperHome() && state?.validation === null && state.broker_enabled === false && state.live_enabled === false
      && state.account_setup?.status === 'INITIALIZED' && state.account_configuration?.status === 'CONFIGURED'
      && configuration?.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7' && configuration.universe_mode == null
      && configuration.account_id && configuration.account_id === homeAccountId(state)
      && typeof configuration.digest === 'string' && Array.isArray(configuration.symbols)) return configuration;
  return null;
}

function stockPoolCandidates(configuration) {
  const watchlist = chartWatchlist();
  return candidateSymbols().filter(symbol => publicChartSymbol(symbol) === symbol
    && watchlist.includes(symbol) && !configuration.symbols.includes(symbol));
}

function renderStockPoolAddition(state) {
  const configuration = stockPoolConfiguration(state);
  if (!configuration) return '';
  const operation = stockPoolAddition?.accountId === configuration.account_id
    && [stockPoolAddition.digest, stockPoolAddition.appliedDigest].includes(configuration.digest)
    ? stockPoolAddition : null;
  const candidates = stockPoolCandidates(configuration);
  const preview = operation?.digest === configuration.digest && candidates.includes(operation.symbol)
    ? operation.preview : null;
  if (!candidates.length && !operation?.message) return '';
  const disabled = operation?.busy ? ' disabled' : '';
  return `<section data-home-stock-pool-addition aria-label="待采用股票池">
    <strong>待采用股票池</strong>
    ${candidates.length ? '<p class="field-hint">每次可预览一只。加入模拟范围须经服务端核对账户资格。</p>' : ''}
    ${operation?.message ? `<p role="status" class="field-hint">${esc(operation.message)}</p>` : ''}
    ${preview ? `<dl class="deflist">
      <div><dt>当前模拟范围</dt><dd>${esc(preview.previous_symbols.join('、'))}</dd></div>
      <div><dt>确认后</dt><dd>${esc(preview.symbols.join('、'))}</dd></div>
      <div><dt>新增标的</dt><dd>${esc(preview.added_symbol)}</dd></div>
      <div><dt>预览有效期</dt><dd>生成后 ${preview.expires_in_seconds} 秒，确认时由服务端复核</dd></div>
    </dl>
    <p class="field-hint">现有风险上限、行情来源和调度计划保持原设置。确认后账户继续暂停。</p>
    <button type="button" class="btn btn-primary" data-home-act="confirm-stock-pool-addition" data-stock-pool-preview-ref="${esc(preview.preview_ref)}"${disabled}>确认加入模拟范围</button>
    <button type="button" class="btn" data-home-act="cancel-stock-pool-addition"${disabled}>取消</button>`
      : candidates.map(symbol => `<button type="button" class="btn btn-sm" data-home-act="preview-stock-pool-addition" data-stock-pool-symbol="${esc(symbol)}"${disabled}>预览加入模拟范围 · ${esc(symbol)}</button>`).join(' ')}
  </section>`;
}

const STOCK_POOL_REFUSALS = {
  PAPER_STOCK_POOL_PAUSE_REQUIRED: '账户须暂停，才能加入模拟范围。',
  PAPER_STOCK_POOL_NOT_QUIESCENT: '只支持尚未启动、没有委托或持仓记录且状态稳定的暂停账户。',
  PAPER_STOCK_POOL_PRIOR_TRANSITION_UNSUPPORTED: '账户已有行情迁移或股票池变更记录，当前不支持再次变更。',
  PAPER_STOCK_POOL_ASSEMBLY_REQUIRED: '请先完成账户装配，再预览加入模拟范围。',
  PAPER_STOCK_POOL_CONFIGURATION_UNSUPPORTED: '当前账户配置不支持加入单只股票。',
  PAPER_STOCK_POOL_PREVIEW_UNKNOWN: '本次预览已失效，请重新预览。',
  PAPER_STOCK_POOL_PREVIEW_EXPIRED: '本次预览已过期，请重新预览。',
  PAPER_STOCK_POOL_PREVIEW_STALE: '账户或资料已有变化，请重新预览。',
};

function stockPoolRefusal(error) {
  const code = error?.body?.error || error?.code || error?.message || 'PAPER_STOCK_POOL_OPERATION_FAILED';
  const guidance = Object.hasOwn(STOCK_POOL_REFUSALS, code) ? STOCK_POOL_REFUSALS[code] : '模拟范围变更未获确认。';
  return `${guidance}（${code}）`;
}

async function previewStockPoolAddition(root, trigger) {
  const configuration = stockPoolConfiguration(getState());
  const symbol = trigger?.getAttribute?.('data-stock-pool-symbol');
  if (!isActivePaperHome() || !configuration || !stockPoolCandidates(configuration).includes(symbol)
      || stockPoolAddition?.busy) return;
  const operation = stockPoolAddition = {
    accountId: configuration.account_id, digest: configuration.digest, symbol,
    key: newCommandKey(), busy: true, preview: null, message: '正在读取变更预览…',
  };
  renderHomeActionState(root);
  try {
    const preview = await post('/api/workbench/preview_stock_pool_addition', {
      command_key:operation.key, symbol,
    }, {preserveCommandKey:true});
    if (stockPoolAddition !== operation) return;
    if (!isActivePaperHome() || stockPoolConfiguration(getState())?.digest !== operation.digest) {
      stockPoolAddition = null;
      return;
    }
    if (preview?.status !== 'PREVIEW_AVAILABLE' || preview.command_key !== operation.key
        || preview.account_id !== operation.accountId || preview.configuration_digest !== operation.digest
        || preview.added_symbol !== symbol || preview.execution_authority !== false
        || !/^POOL-[a-f0-9]{32}$/.test(preview.preview_ref)
        || !Number.isSafeInteger(preview.expires_in_seconds) || preview.expires_in_seconds <= 0
        || stableHomeJson(preview.previous_symbols) !== stableHomeJson(configuration.symbols)
        || stableHomeJson(preview.symbols) !== stableHomeJson([...configuration.symbols, symbol])) {
      throw new Error('PAPER_STOCK_POOL_PREVIEW_UNVERIFIED');
    }
    operation.preview = preview;
    operation.message = '';
  } catch (error) {
    operation.message = stockPoolRefusal(error);
  } finally {
    operation.busy = false;
    if (stockPoolAddition === operation && isActivePaperHome()) renderHomeActionState(root);
  }
}

async function confirmStockPoolAddition(root, trigger) {
  const operation = stockPoolAddition;
  const preview = operation?.preview;
  const configuration = stockPoolConfiguration(getState());
  if (!isActivePaperHome() || !preview || operation.busy || !configuration
      || configuration.account_id !== operation.accountId || configuration.digest !== operation.digest
      || !stockPoolCandidates(configuration).includes(operation.symbol)
      || trigger?.getAttribute?.('data-stock-pool-preview-ref') !== preview.preview_ref) return;
  operation.busy = true;
  operation.message = '正在确认并保存模拟范围…';
  renderHomeActionState(root);
  try {
    const receipt = await post('/api/workbench/confirm_stock_pool_addition', {
      command_key:operation.key, preview_ref:preview.preview_ref,
    }, {preserveCommandKey:true});
    if (stockPoolAddition !== operation) return;
    if (receipt?.status !== 'APPLIED' || receipt.command_key !== operation.key
        || receipt.account_id !== operation.accountId || receipt.previous_configuration_digest !== operation.digest
        || !/^[a-f0-9]{64}$/.test(receipt.configuration_digest)
        || stableHomeJson(receipt.symbols) !== stableHomeJson(preview.symbols)
        || receipt.execution_authority !== false || receipt.orders_created !== 0
        || receipt.plan_state_at_apply !== 'PAUSED') throw new Error('PAPER_STOCK_POOL_CONFIRMATION_UNVERIFIED');
    operation.preview = null;
    operation.appliedDigest = receipt.configuration_digest;
    operation.message = '已收到保存回执，正在读取正式模拟范围…';
    const latest = stockPoolConfiguration(await refresh({afterMutation:true}));
    if (stockPoolAddition !== operation) return;
    operation.message = latest?.account_id === operation.accountId && latest.digest === receipt.configuration_digest
        && stableHomeJson(latest.symbols) === stableHomeJson(receipt.symbols)
      ? `已将 ${operation.symbol} 加入模拟范围。` : '已收到保存回执，尚未读回新配置。请刷新核对。';
  } catch (error) {
    if (['PAPER_STOCK_POOL_PREVIEW_UNKNOWN', 'PAPER_STOCK_POOL_PREVIEW_EXPIRED', 'PAPER_STOCK_POOL_PREVIEW_STALE']
      .includes(error?.body?.error || error?.code)) operation.preview = null;
    operation.message = stockPoolRefusal(error);
  } finally {
    operation.busy = false;
    if (stockPoolAddition === operation && isActivePaperHome()) renderHomeActionState(root);
  }
}

function homePersonalOptionId(entry) {
  return JSON.stringify([entry.service_id || 'default', entry.model]);
}

function selectedHomePersonalOption() {
  return homePersonalOptions?.models?.find(entry => homePersonalOptionId(entry) === homePersonalModel);
}

const effortLabels = { '':'自动', minimal:'最低', low:'低', medium:'中', high:'高', xhigh:'极高', max:'极致', ultra:'极限' };
function homeEffortLabel(level) {
  return level && Object.hasOwn(effortLabels, level) ? `${effortLabels[level]} (${level})` : level || effortLabels[''];
}
const homeContextOrigins = {detected:'已探测 · 当前加载窗口', preset:'已知模型 · 服务上限', directory:'已保存目录 · 服务声明上限', input_limit:'服务声明 · 输入预算上限'};

function homePersonalReasoningState(option) {
  const advertised = Array.isArray(option?.supported_reasoning_efforts);
  const control = option?.reasoning_control;
  const budgetOnly = control === 'budget' && !option.reasoning_levels?.length && !option.supported_reasoning_efforts?.length;
  const switchOnly = control === 'switch' && !option.reasoning_levels?.length && !option.supported_reasoning_efforts?.length;
  const reported = option?.reasoning_effort_status === 'PROVIDER_REPORTED' || advertised || budgetOnly || switchOnly;
  const preset = option?.reasoning_effort_status === 'PRESET';
  const unknown = !option || (option.reasoning_effort_status === 'UNKNOWN' && !budgetOnly && !switchOnly)
    || (!reported && !preset && option.context_origin === 'preset');
  const manual = unknown && Boolean(homePersonalModel) && homePersonalOptionId(option || {}) === homePersonalModel
    && Array.isArray(option?.manual_reasoning_levels);
  const raw = manual ? option.manual_reasoning_levels : unknown ? [] : advertised ? option.supported_reasoning_efforts : option.reasoning_levels;
  const values = Array.isArray(raw) ? [...new Set(raw.filter(level => typeof level === 'string' && level.trim() && level.trim() === level))] : [];
  const levels = values.filter(level => !['none', 'enabled', 'disabled'].includes(level));
  return { status: unknown ? 'UNKNOWN' : reported ? 'PROVIDER_REPORTED' : preset ? 'PRESET' : 'LEGACY', levels, manual, budgetOnly, switchOnly: switchOnly || (values.length > 0 && !levels.length) };
}

function homePersonalReasoningLevels(option) {
  return homePersonalReasoningState(option).levels;
}

function homePersonalContextLimit(option) {
  const tokens = option?.context_limit;
  return Object.hasOwn(homeContextOrigins, option?.context_origin) && Number.isSafeInteger(tokens) && tokens > 0
    ? Math.min(tokens, 16_777_216) : null;
}

function homeBudgetCeiling(model) {
  if (!model) return null;
  return homePersonalContextLimit(model) || (model.context_origin === 'manual' && Number.isSafeInteger(model.context_limit) && model.context_limit > 0
    ? Math.min(model.context_limit, 16_777_216) : 16_777_216);
}

function validHomeContextBudget(tokens, limit) {
  return Number.isSafeInteger(tokens) && tokens > 0 && tokens <= limit;
}

function showEffortChoices(panel, show) {
  const row = panel.querySelector('[data-effort-row]');
  const menu = panel.querySelector('[data-effort-menu]');
  if (!row || !menu) return;
  row.setAttribute('aria-expanded', String(show));
  menu.hidden = !show;
  if (show) menu.querySelector('[aria-checked="true"]')?.focus();
  else row.focus();
}

export function homePersonalConnectionTag(row) {
  const raw = String(row?.connection_status ?? row?.health_status ?? row?.status ?? '').trim().toUpperCase();
  const freshness = String(row?.connection_freshness ?? '').trim().toUpperCase();
  if (!raw) return freshness === 'UNVERIFIED' ? '未核验' : '';
  if (['UNKNOWN', 'UNVERIFIED'].includes(raw) || freshness === 'UNVERIFIED') return '未核验';
  const online = ['ONLINE', 'READY', 'CONNECTED', 'CONNECTED_NO_MODEL_DIRECTORY', 'OK', 'AVAILABLE'].includes(raw);
  if (online) return freshness === 'STALE' ? '旧记录在线 · 待复检' : '在线';
  const offline = [
    'OFFLINE', 'UNAVAILABLE', 'UNREACHABLE', 'DISCONNECTED', 'FAILED', 'ERROR',
    'CONNECTION_FAILED', 'AUTH_FAILED', 'MODEL_NOT_FOUND', 'TIMEOUT',
    'REDIRECT_REJECTED', 'OFFLINE_DEMO_PROVIDER', 'ENDPOINT_INVALID',
  ].includes(raw) || /(?:_FAILED|_ERROR|_TIMEOUT|_REJECTED)$/.test(raw);
  if (offline) return freshness === 'STALE' ? '旧记录离线 · 待复检' : '离线';
  return '';
}

function homePersonalModelLabel(row, allModels = []) {
  const locality = row.remote ? '云端' : '本机';
  const serviceLabel = String(row.service_label || '').trim();
  const serviceId = String(row.service_id || 'default').trim();
  const duplicateVisible = allModels.filter((item) =>
    item.model === row.model
    && Boolean(item.remote) === Boolean(row.remote)
    && String(item.service_label || '').trim() === serviceLabel
  ).length > 1;
  const serviceTag = duplicateVisible
    ? (serviceLabel ? `${serviceLabel} / ${serviceId}` : serviceId)
    : (serviceLabel || (serviceId !== 'default' ? serviceId : ''));
  const connTag = homePersonalConnectionTag(row);
  const parts = [locality, serviceTag, connTag].filter(Boolean);
  return `${row.model}（${parts.join(' · ')}）`;
}

function homeAccountModelOffline(state) {
  if (!isPaperHome() || homeRecipient !== 'control') return false;
  const reasons = Array.isArray(state?.application?.reasons) ? state.application.reasons : [];
  return reasons.includes('MODEL_CAPABILITY_NOT_READY') || reasons.includes('PAPER_MODEL_ROUTE_NOT_READY');
}

function renderHomeOfflineModelSwitchHint(state) {
  if (!homeAccountModelOffline(state)) return '';
  const options = homePersonalOptions?.models || [];
  const boundModel = String(state?.model_settings?.quick_model || '').trim();
  const alternativeCount = options.filter((row) =>
    !(row.service_id === 'default' && row.model === boundModel)
  ).length;
  const detail = alternativeCount > 0
    ? `当前账户绑定模型${boundModel ? `（${boundModel}）` : ''}未就绪；可直接切换已保存模型继续聊天（不改研究绑定）。`
    : `当前账户绑定模型${boundModel ? `（${boundModel}）` : ''}未就绪；可直接在发送栏切换其他已保存模型继续聊天。`;
  return `<div class="home-offline-switch-hint" data-home-model-offline-hint role="status">
    <span>${esc(detail)}</span>
    <button type="button" class="btn btn-sm" data-home-act="focus-chat-model">切换模型继续聊天</button>
  </div>`;
}

function renderHomeSendBarModelPicker(state, disabled = false) {
  const options = homePersonalOptions?.models || [];
  const locked = disabled || homePersonalBusy || homePersonalLoading;
  const boundModel = String(state?.model_settings?.quick_model || '').trim();
  const offline = homeAccountModelOffline(state);
  const sandbox = isPaperHome() && state?.local_sandbox?.enabled === true;
  const defaultModel = sandbox ? pickDefaultSandboxPersonalModel(homePersonalOptions, state)
    : homeRecipient === 'personal' ? pickSavedHomeDefault(state) : null;
  const defaultLabel = defaultModel ? `默认 · ${homePersonalModelLabel(defaultModel, options)}` : sandbox ? '默认模型'
    : boundModel
    ? `账户默认 · ${boundModel}${offline ? '（离线）' : ''}`
    : '账户默认 · 总控';
  const picked = (homeRecipient === 'personal' ? selectedHomePersonalOption() : null)
    || (sandbox && !homePersonalModel ? savedSandboxPersonalModel(homePersonalOptions, state) : null);
  const groups = [...new Set(options.map((row) => {
    const label = row.service_label || row.provider || row.service_id || '已保存连接';
    return `${row.remote ? '云端' : '本机'} · ${label}`;
  }))];
  const groupOptions = groups.map((group) => `<optgroup label="${esc(group)}">${options.filter((row) => {
    const label = row.service_label || row.provider || row.service_id || '已保存连接';
    return `${row.remote ? '云端' : '本机'} · ${label}` === group;
  }).map((row) => {
    const id = homePersonalOptionId(row);
    const chosen = picked && id === homePersonalOptionId(picked);
    return `<option value="${esc(id)}"${chosen ? ' selected' : ''}>${chosen ? '✓ ' : ''}${esc(homePersonalModelLabel(row, options))}</option>`;
  }).join('')}</optgroup>`).join('');
  const saveNotice = sandbox && sandboxModelSave?.notice;
  const title = picked ? homePersonalModelLabel(picked, options) : defaultLabel;
  return `<label class="field home-model-picker" data-home-model-picker><span class="home-model-picker-prefix">模型</span><select class="select home-model-picker-select" id="home-personal-model" data-home-personal-model aria-label="对话模型" title="${esc(title)}"${locked ? ' disabled' : ''}><option value=""${picked ? '' : ' selected'}>${esc(defaultLabel)}</option>${homePersonalLoading && !options.length ? '<option value="" disabled>正在读取已保存模型…</option>' : ''}${groupOptions}</select></label>${saveNotice ? `<small role="status" data-sandbox-model-save-notice>${esc(saveNotice)}</small>` : ''}`;
}

const RESEARCH_MODEL_FIELDS = {
  default_research_model: ['研究首选模型', '使用已保存服务的默认模型'],
  research_backup_model: ['研究备选模型（可选）', '不设置备选'],
};

function sandboxResearchAccount(state = getState()) {
  return isPaperHome() && state?.local_sandbox?.enabled === true ? state.local_sandbox.account_id : null;
}

function researchModelAllowed(model, grants) {
  return !model.remote || grants.some(grant => grant.weixin === true
    && ['service_id', 'model', 'connection_id'].every(key => model[key] && grant[key] === model[key]));
}

async function readSandboxResearchGrants() {
  const { grants } = await post('/api/local-sandbox/cloud-grant', {});
  if (!Array.isArray(grants)) throw new Error('SANDBOX_RESEARCH_GRANTS_UNAVAILABLE');
  return grants;
}

async function loadSandboxResearchModels(root, retry = false) {
  const account = sandboxResearchAccount();
  if (!account || (sandboxResearchSettings?.account === account && (!retry || sandboxResearchSettings.busy))) return;
  const settings = sandboxResearchSettings = { account, grants: null, busy: true, notice: '' };
  if (!homePersonalOptions) void loadHomePersonalModels(root);
  try {
    settings.grants = await readSandboxResearchGrants();
  } catch {
    settings.notice = '未能读取研究模型授权，请重试。';
  } finally {
    settings.busy = false;
    if (sandboxResearchSettings === settings && sandboxResearchAccount() === account) renderHomeActionState(root);
  }
}

async function saveSandboxResearchModel(field, value, root) {
  const settings = sandboxResearchSettings;
  if (!settings?.grants || settings.busy || settings.account !== sandboxResearchAccount()
      || !Object.hasOwn(RESEARCH_MODEL_FIELDS, field)) return;
  const model = value && homePersonalOptions?.models?.find(row => homePersonalOptionId(row) === value);
  if (value && (!model || !researchModelAllowed(model, settings.grants))) {
    settings.notice = '该模型没有有效的研究授权，未保存。';
    renderHomeActionState(root);
    return;
  }
  const team = getState()?.local_sandbox?.multi_agent;
  if ((team?.[field]?.model ? homePersonalOptionId(team[field]) : '') === value) return;
  settings.busy = true;
  settings.notice = '正在保存研究模型…';
  renderHomeActionState(root);
  try {
    if (model?.remote) {
      settings.grants = await readSandboxResearchGrants();
      if (!researchModelAllowed(model, settings.grants)) {
        settings.notice = '研究授权已变更，未保存。';
        return;
      }
    }
    if (sandboxResearchSettings !== settings || sandboxResearchAccount() !== settings.account) return;
    const result = await saveLocalSandboxTeamConfig({ [field]: model ? { service_id: model.service_id, model: model.model } : null });
    if (result?.status !== 'SAVED') throw new Error('SANDBOX_RESEARCH_MODEL_SAVE_UNCONFIRMED');
    settings.notice = '已保存研究模型，对话模型不变。';
    await refresh({ afterMutation: true, background: true });
  } catch {
    settings.notice = '未确认研究模型已保存，请刷新后核对。';
  } finally {
    settings.busy = false;
    if (sandboxResearchSettings === settings && sandboxResearchAccount() === settings.account) renderHomeActionState(root);
  }
}

function renderSandboxResearchModelSettings(state) {
  const settings = sandboxResearchSettings?.account === sandboxResearchAccount(state) ? sandboxResearchSettings : null;
  const models = (homePersonalOptions?.models || []).filter(row => settings?.grants && researchModelAllowed(row, settings.grants));
  const team = state.local_sandbox.multi_agent || {};
  const fields = Object.entries(RESEARCH_MODEL_FIELDS).map(([field, [label, empty]]) => {
    const saved = team[field];
    const key = saved?.model ? homePersonalOptionId(saved) : '';
    const resolved = models.some(row => homePersonalOptionId(row) === key);
    const options = models.map(row => {
      const id = homePersonalOptionId(row);
      return `<option value="${esc(id)}"${id === key ? ' selected' : ''}>${esc(homePersonalModelLabel(row, models))}</option>`;
    }).join('');
    return `<label class="field"><span>${label}</span><select class="select" id="home-${field}" name="${field}" data-home-research-model${!settings?.grants || settings.busy || !homePersonalOptions ? ' disabled' : ''}>
      <option value=""${key ? '' : ' selected'}>${empty}</option>
      ${key && !resolved ? `<option value="${esc(key)}" selected disabled>${esc(saved.model)}（${settings?.grants && homePersonalOptions ? '连接不可用或未授权' : '授权待核对'}）</option>` : ''}
      ${options}</select></label>`;
  }).join('');
  return `<details class="conversation-settings" data-home-research-model-settings${paperHomeDetailOpen('[data-home-research-model-settings]')}>
    <summary class="btn">研究模型</summary>
    <section class="conversation-settings-panel" aria-label="研究模型设置">${fields}
      <p class="field-hint">用于沙盒定时研究，不影响对话。云端仅列出已授权读取沙盒脱敏上下文的模型。</p>
      ${settings?.notice ? `<small role="status">${esc(settings.notice)}</small>` : ''}
      ${settings && !settings.busy && (!settings.grants || (!homePersonalOptions && !homePersonalLoading)) ? '<button type="button" class="btn btn-sm" data-home-act="reload-research-models">重试读取</button>' : ''}
    </section></details>`;
}

function pickSavedHomeDefault(state, models = homePersonalOptions?.models || []) {
  const saved = state?.first_model_setup?.defaults?.personal_chat;
  const match = (model, serviceId = 'default') => models.find(row =>
    row.model === model && (row.service_id || 'default') === serviceId);
  return (saved?.model && match(saved.model, saved.service_id || 'default'))
    || match(String(state?.model_settings?.quick_model || '').trim()) || null;
}

function savedSandboxPersonalModel(options, state) {
  const saved = sandboxModelSave ? sandboxModelSave.model : state?.local_sandbox?.multi_agent?.default_chat_model;
  return saved?.model ? options?.models?.find(row => homePersonalOptionId(row) === homePersonalOptionId(saved)) : null;
}

function pickDefaultSandboxPersonalModel(options, state) {
  const models = options?.models || [];
  return savedSandboxPersonalModel(options, state) || pickSavedHomeDefault(state, models)
    || models.find(row => homePersonalConnectionTag(row) === '在线') || models[0] || null;
}

function resetSandboxModelSave() {
  clearTimeout(sandboxModelSave?.timer);
  sandboxModelSave = null;
}

function queueSandboxDefaultModelSave(candidate, root) {
  const sandbox = getState()?.local_sandbox;
  if (!isPaperHome() || sandbox?.enabled !== true) return;
  const model = candidate ? { service_id: candidate.service_id || 'default', model: candidate.model } : null;
  const key = model ? homePersonalOptionId(model) : '';
  const previous = sandboxModelSave;
  if (previous?.key === key && !previous.failed) return;
  const stored = sandbox.multi_agent?.default_chat_model;
  if (!previous && key === (stored?.model ? homePersonalOptionId(stored) : '')) return;
  clearTimeout(previous?.timer);
  const selection = sandboxModelSave = { model, key, notice: '', failed: false };
  selection.timer = setTimeout(() => {
    sandboxModelWrite = sandboxModelWrite.then(async () => {
      if (selection !== sandboxModelSave) return;
      try {
        const result = await saveLocalSandboxTeamConfig({ default_chat_model: model });
        if (result?.status !== 'SAVED') throw new Error('SANDBOX_DEFAULT_CHAT_MODEL_SAVE_UNCONFIRMED');
        if (selection !== sandboxModelSave) return;
        selection.notice = typeof result.model_notice === 'string' ? result.model_notice : '';
        await refresh({ afterMutation: true, background: true });
      } catch {
        if (selection !== sandboxModelSave) return;
        selection.failed = true;
        selection.notice = '模型选择未保存，当前对话可继续。请重新选择模型后再试。';
        renderHomeActionState(root, { background: true });
      }
    });
  }, 180);
}

function homeChatModelFor(state) {
  const sandbox = isPaperHome() && state?.local_sandbox?.enabled === true;
  if (!sandbox && homeRecipient !== 'personal') return null;
  if (homePersonalModel) return selectedHomePersonalOption() || null;
  return sandbox ? pickDefaultSandboxPersonalModel(homePersonalOptions, state) : pickSavedHomeDefault(state);
}

function homeModelIdentity(model) {
  return model ? JSON.stringify([homeScopeEpoch, homePersonalOptionId(model), model.connection_id]) : '';
}

function setHomeModelOverride(model, options) {
  const identity = homeModelIdentity(model);
  if (identity !== homeOverrideIdentity) {
    homePersonalReasoning = '';
    homeManualReasoning = false;
    homeContextTokens = null;
    homeOverrideIdentity = identity;
  }
  if ('reasoningEffort' in options) {
    homePersonalReasoning = options.reasoningEffort;
    homeManualReasoning = Boolean(options.reasoningEffort && homePersonalReasoningState(model).manual);
  }
  if ('contextTokens' in options) homeContextTokens = options.contextTokens;
}

function homeModelOverrides(model) {
  const identity = homeModelIdentity(model);
  if (!identity || identity !== homeOverrideIdentity || homePersonalLoading
      || (homeModelProbe?.identity === identity && homeModelProbe.pending)) {
    return { reasoningEffort: null, reasoningEffortManual: false, contextTokens: null };
  }
  const reasoning = homePersonalReasoningState(model);
  const reasoningEffort = reasoning.levels.includes(homePersonalReasoning) && reasoning.manual === homeManualReasoning
    ? homePersonalReasoning : null;
  return {
    reasoningEffort,
    reasoningEffortManual: Boolean(reasoningEffort && homeManualReasoning),
    contextTokens: validHomeContextBudget(homeContextTokens, homeBudgetCeiling(model)) ? homeContextTokens : null,
  };
}

export function getCurrentSandboxChatModel(state = getState()) {
  const picked = homeChatModelFor(state);
  const thread = state?.local_sandbox?.enabled === true ? currentHomeThreads(state) : null;
  return {
    ...(thread?.sandbox && thread.active ? { threadId: thread.active.session.id } : {}),
    model: picked?.model || '',
    serviceId: picked?.service_id || '',
    ...(picked?.remote ? { connectionId: picked.connection_id } : {}),
    ...((!thread?.sandbox && picked?.remote && picked.connection_id && cloudChatPermission === cloudChatScope(picked, 'recent-personal'))
      ? { allowRemote: true, connectionId: picked.connection_id } : {}),
    ...homeModelOverrides(picked),
  };
}

setSandboxChatOptionsProvider(getCurrentSandboxChatModel);

export function renderHomeSendBarThinkingPicker(disabled = false, {
  sandboxOn = false, selected = homeChatModelFor(getState()),
} = {}) {
  if (!sandboxOn && homeRecipient !== 'personal') return '';
  const reasoningState = homePersonalReasoningState(selected);
  const levels = reasoningState.levels;
  const locked = disabled || homePersonalBusy || homePersonalLoading || homeModelProbe?.pending || !levels.length;
  const effort = homeModelOverrides(selected).reasoningEffort || '';
  const unavailable = reasoningState.switchOnly ? '无可调深度'
    : reasoningState.budgetOnly ? 'Token 预算模式'
    : reasoningState.status === 'PROVIDER_REPORTED' ? '不支持调节'
    : selected?.capability_checked_at ? '服务未公布档位' : '未探测';
  const choices = levels.length
    ? ['', ...levels].map(level => `<option value="${esc(level)}"${level === effort ? ' selected' : ''}>${esc(homeModelEffortLabel(level, reasoningState.manual))}</option>`).join('')
    : `<option value="">${unavailable}</option>`;
  return `<label class="field home-thinking-picker" data-home-thinking-picker><span class="home-model-picker-prefix">思考深度</span><select class="select home-thinking-picker-select" id="home-personal-thinking" data-home-thinking-select aria-label="思考深度"${locked ? ' disabled' : ''}>${choices}</select></label>`;
}

function homeModelEffortLabel(level, manual) {
  return manual && level ? `手动试用 · ${homeEffortLabel(level)}` : homeEffortLabel(level);
}

function homeTokenLabel(tokens) {
  const exact = `${tokens.toLocaleString()} tokens`;
  if (tokens === 1_000_000 || tokens === 1_048_576) return `1M（${exact}）`;
  if (tokens === 256_000 || tokens === 262_144) return `256K（${exact}）`;
  return exact;
}

function renderHomeContextPicker(model, id, label, disabled) {
  if (!model) return '';
  const ceiling = homeBudgetCeiling(model);
  const budget = homeModelOverrides(model).contextTokens;
  const sizes = [...new Set([1024, 2048, 4096, 8192, 16_384, 32_768, 65_536, 131_072,
    ceiling >= 262_144 ? 262_144 : 256_000, ceiling >= 1_048_576 ? 1_048_576 : 1_000_000,
    homePersonalContextLimit(model), model.context_origin === 'manual' ? ceiling : null, budget]
    .filter(tokens => validHomeContextBudget(tokens, ceiling)))].sort((a, b) => a - b);
  const choices = sizes.map(tokens => `<option value="${tokens}"${tokens === budget ? ' selected' : ''}>${homeTokenLabel(tokens)}</option>`).join('');
  const automatic = homePersonalContextLimit(model) ? '自动' : '自动 · 服务上限未知';
  return `<label class="field home-thinking-picker"><span class="home-model-picker-prefix">${label}</span><select class="select home-thinking-picker-select" id="${id}" data-chat-budget aria-label="${label}"${disabled || homePersonalLoading || homePersonalBusy || homeModelProbe?.pending ? ' disabled' : ''}><option value="">${automatic}</option>${choices}</select></label>`;
}

export function renderHomePersonalModelOptions(disabled = false, {
  sandboxOn = false, selected = homeChatModelFor(getState()),
} = {}) {
  const options = homePersonalOptions?.models || [];
  const locked = disabled || homePersonalBusy || homePersonalLoading || homeModelProbe?.pending;
  const reasoningState = homePersonalReasoningState(selected);
  const levels = reasoningState.levels;
  let noReasoningMessage = '当前模型没有已确认的可调思考档位，使用服务默认。';
  if (reasoningState.switchOnly) {
    noReasoningMessage = '服务端仅声明思考开关或关闭模式，没有已确认的可调思考深度，使用服务默认。';
  } else if (reasoningState.budgetOnly) {
    noReasoningMessage = '服务端声明按 Token 预算控制思考，没有命名思考深度。';
  } else if (reasoningState.status === 'PROVIDER_REPORTED') {
    noReasoningMessage = '服务端明确声明当前模型不支持可调思考档位，使用服务默认。';
  } else if (reasoningState.status === 'UNKNOWN') {
    noReasoningMessage = selected?.capability_checked_at
      ? '已探测，服务未公布可调思考档位，使用服务默认。'
      : '尚未取得思考档位能力（UNKNOWN），没有已确认的可调思考档位，使用服务默认。';
    if (selected?.manual_reasoning_levels?.length && !reasoningState.manual) {
      noReasoningMessage += '如需手动试用，请从发送栏「模型」下拉明确选择该模型。';
    }
  }
  const limit = homePersonalContextLimit(selected);
  const budget = homeModelOverrides(selected).contextTokens;
  const effort = homeModelOverrides(selected).reasoningEffort || '';
  const origin = homeContextOrigins[selected?.context_origin];
  const contextStatus = limit ? `${origin} ${homeTokenLabel(selected.context_limit)}`
    : selected?.context_origin === 'manual' && Number.isSafeInteger(selected.context_limit) && selected.context_limit > 0
      ? `已保存手填上限 ${homeTokenLabel(selected.context_limit)}，尚未确认服务上限。`
      : '服务上限未知。';
  const ceiling = homeBudgetCeiling(selected);
  const probe = homeModelProbe?.identity === homeModelIdentity(selected) ? homeModelProbe : null;
  const personalStatus = homePersonalLoading ? '正在读取已保存模型…'
    : options.length ? sandboxOn ? '发送栏模型用于沙盒对话。团队角色可在「盯盘与风控」中配置。'
      : '普通对话：已读取可选模型，切换只影响当前会话，不改研究默认模型。'
      : homePersonalOptions?.blocker ? '普通对话：当前没有可选模型。'
        : '普通对话：尚未读取已保存连接。';
  return `<details class="conversation-settings" data-chat-settings${paperHomeDetailOpen('[data-chat-settings]')}>
    <summary id="home-settings-toggle" class="btn" aria-label="对话设置"><span class="chat-slider-icon" aria-hidden="true"></span>对话设置</summary>
    <section class="conversation-settings-panel" aria-label="对话设置"><header><strong>对话设置</strong><small>从下一条消息生效</small></header>
    ${!sandboxOn && homeRecipient === 'control' ? `<small>总控使用账户模型设置。账户操作沿用原确认流程。普通聊天可直接在发送栏「模型」下拉切换已保存模型，不影响研究绑定。</small>${renderHomeChatOptions(disabled)}` : !sandboxOn && homeRecipient !== 'personal' ? '<p>研究问答和整轮研究沿用账户模型与角色设置。<a href="/app/?mode=paper#/quick">查看账户绑定</a>。</p>' : `
    <small role="status">${personalStatus}${!options.length && !homePersonalLoading ? ' <a href="/settings.html#named-model-services">管理已保存的连接</a>' : ''}</small>
    ${options.some(row => row.remote) ? sandboxOn
      ? '<small>云端沙盒对话或研判可能向所选服务发送消息及本次相关沙盒行情和研究资料。</small>'
      : '<small>选择云端模型后，本条普通消息会发给该服务。会同时发送本会话中使用同一连接与模型的近期对话，不附带账户、行情或团队资料。</small>' : ''}
    ${options.length ? '<input class="input" type="search" data-chat-model-filter aria-label="搜索已保存的模型" placeholder="搜索模型或服务">' : ''}
    ${selected ? `
      <small>当前对话模型：<strong>${esc(homePersonalModelLabel(selected, options))}</strong></small>
      <button type="button" class="btn btn-sm" data-home-act="probe-chat-model"${locked || homeModelProbe?.pending ? ' disabled' : ''}>重新探测</button>
      ${probe?.message ? `<small role="status">${esc(probe.message)}</small>` : ''}
      ${selected.capability_freshness === 'STALE' ? '<small class="field-hint">显示上次探测记录，可重新探测以刷新。</small>' : ''}
      ${reasoningState.manual ? '<small>服务未声明思考档位，可手动试用。服务可能拒绝所选档位。</small>' : ''}
      ${levels.length ? `<button type="button" class="chat-effort-row" data-effort-row aria-haspopup="menu" aria-controls="home-effort-menu" aria-expanded="false"${locked ? ' disabled' : ''}><span>思考深度</span><span class="chat-effort-current">${esc(homeModelEffortLabel(effort, reasoningState.manual))} <span aria-hidden="true">›</span></span></button>
      <div class="chat-effort-menu" id="home-effort-menu" data-effort-menu role="menu" aria-label="思考深度" hidden>
        ${['', ...levels].map(level => `<button type="button" role="menuitemradio" aria-checked="${level === effort}" tabindex="-1" data-effort-choice="${esc(level)}"><span>${esc(homeModelEffortLabel(level, reasoningState.manual))}</span><span aria-hidden="true">${level === effort ? '✓' : ''}</span></button>`).join('')}
      </div>` : `<button type="button" class="chat-effort-row" data-effort-row disabled>思考深度</button><small>${noReasoningMessage}</small>`}
      ${renderHomeContextPicker(selected, 'home-chat-budget', '输入上下文预算', locked)}
      <details><summary>高级选项</summary><label>手填本条预算<input id="home-budget-manual" type="number" min="1" max="${ceiling}" data-chat-budget value="${budget ?? ''}"${locked ? ' disabled' : ''}></label></details>
      <small role="status">${contextStatus} 所选数值用于本次请求预算。</small>
      <p class="field-hint">个人模型会读取本会话中同一连接与模型的近期对话。</p>
    ` : sandboxOn
      ? '<button type="button" class="chat-effort-row" data-effort-row disabled>思考深度</button><small>模型思考档位未探测。</small>'
      : '<small>在发送栏「模型」下拉选定模型后可查看可调思考深度与上下文预算。操作账户请在发送对象中选「总控 · 账户模型」。</small>'}
    `}</section></details>`;
}
function personalReplyMarkup() {
  const statusMarkup = homeRecipient === 'personal' ? `<div role="status">${esc(homePersonalNotice)}</div>` : '';
  if (currentHomeThreads() || !homeStatelessPersonalTurns.length) return statusMarkup;
  const turnsMarkup = homeStatelessPersonalTurns.map((turn) => `
    <article class="home-chat-turn home-chat-turn-user"><div class="home-chat-turn-meta"><strong>你</strong><span>纯文本对话</span></div><div class="home-chat-turn-body">${esc(turn.userMessage)}</div></article>
    <article class="home-chat-turn home-chat-turn-assistant"><div class="home-chat-turn-meta"><strong>${esc(turn.model || '已保存模型')}</strong><span class="pill pill-neutral">${esc(turn.kind === 'paper-action' ? '系统提示 · 未执行账户操作' : '个人模型纯文本回复 · 无执行权限')}</span></div><div class="home-chat-turn-body">${renderHomeMarkdown(turn.reply)}</div></article>
  `).join('');
  return `${statusMarkup}<div class="home-chat-scroll home-stateless-personal-chat" data-home-stateless-personal-chat>${turnsMarkup}</div>`;
}
function homeMarkdownInline(text) {
  return text
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/`([^`]+)`/g, '<code>$1</code>');
}
function homeMarkdownCells(line) {
  return line.replace(/^\s*\|/, '').replace(/\|\s*$/, '').split('|').map((cell) => cell.trim());
}
function homeMarkdownIsDivider(line) {
  return /^\s*\|?[\s:|-]+\|?\s*$/.test(line) && line.includes('-');
}
// Render the assistant answer as readable blocks. Everything is escaped first,
// so a model that emits HTML still shows it as text instead of running it.
function renderHomeMarkdown(source) {
  const lines = String(source ?? '').replace(/\r\n/g, '\n').split('\n');
  const out = [];
  let index = 0;
  let paragraph = [];
  const flush = () => {
    if (!paragraph.length) return;
    out.push('<p>' + homeMarkdownInline(paragraph.join(' ')) + '</p>');
    paragraph = [];
  };
  while (index < lines.length) {
    const raw = lines[index];
    const line = esc(raw);
    const trimmed = raw.trim();
    if (!trimmed) { flush(); index += 1; continue; }
    if (trimmed.startsWith('```')) {
      flush();
      const body = [];
      index += 1;
      while (index < lines.length && !lines[index].trim().startsWith('```')) {
        body.push(esc(lines[index]));
        index += 1;
      }
      index += 1;
      out.push('<pre><code>' + body.join('\n') + '</code></pre>');
      continue;
    }
    const heading = /^(#{1,6})\s+(.*)$/.exec(trimmed);
    if (heading) {
      flush();
      const level = Math.min(6, heading[1].length + 2);
      out.push('<h' + level + '>' + homeMarkdownInline(esc(heading[2])) + '</h' + level + '>');
      index += 1;
      continue;
    }
    if (trimmed === '---' || trimmed === '***' || trimmed === '___') {
      flush(); out.push('<hr>'); index += 1; continue;
    }
    if (trimmed.startsWith('|') && index + 1 < lines.length && homeMarkdownIsDivider(lines[index + 1])) {
      flush();
      const head = homeMarkdownCells(lines[index]);
      index += 2;
      const rows = [];
      while (index < lines.length && lines[index].trim().startsWith('|')) {
        rows.push(homeMarkdownCells(lines[index]));
        index += 1;
      }
      out.push('<table><thead><tr>' + head.map((cell) => '<th>' + homeMarkdownInline(esc(cell)) + '</th>').join('') + '</tr></thead><tbody>'
        + rows.map((row) => '<tr>' + row.map((cell) => '<td>' + homeMarkdownInline(esc(cell)) + '</td>').join('') + '</tr>').join('')
        + '</tbody></table>');
      continue;
    }
    const bullet = /^[-*+]\s+(.*)$/.exec(trimmed);
    const ordered = /^(\d+)[.)]\s+(.*)$/.exec(trimmed);
    if (bullet || ordered) {
      flush();
      const tag = bullet ? 'ul' : 'ol';
      const items = [];
      while (index < lines.length) {
        const next = lines[index].trim();
        const hit = bullet ? /^[-*+]\s+(.*)$/.exec(next) : /^(\d+)[.)]\s+(.*)$/.exec(next);
        if (!hit) break;
        items.push('<li>' + homeMarkdownInline(esc(bullet ? hit[1] : hit[2])) + '</li>');
        index += 1;
      }
      out.push('<' + tag + '>' + items.join('') + '</' + tag + '>');
      continue;
    }
    if (trimmed.startsWith('>')) {
      flush();
      const quoted = [];
      while (index < lines.length && lines[index].trim().startsWith('>')) {
        quoted.push(homeMarkdownInline(esc(lines[index].trim().slice(1).trimStart())));
        index += 1;
      }
      out.push('<blockquote>' + quoted.join('<br>') + '</blockquote>');
      continue;
    }
    paragraph.push(line);
    index += 1;
  }
  flush();
  return out.join('');
}
function renderHomeChatOptions(disabled) {
  const includeAccount = homeChatContextOptions.context_mode === 'account';
  const locked = disabled ? ' disabled' : '';
  return `<div class="home-chat-options">
    <details data-home-chat-options${paperHomeDetailOpen('[data-home-chat-options]')}>
    <summary>上下文设置</summary>
    <label for="home-chat-context">主控上下文</label>
    <select class="select" id="home-chat-context" data-home-chat-context${locked}>
      <option value="message_only"${includeAccount ? '' : ' selected'}>仅本条消息</option>
      <option value="account"${includeAccount ? ' selected' : ''}>包含当前账户资料</option>
    </select>
    <label for="home-chat-history-limit">历史消息上限</label>
    <select class="select" id="home-chat-history-limit" data-home-chat-history-limit${disabled || !includeAccount ? ' disabled' : ''}>
      ${[0, 2, 4, 8].map(limit => `<option value="${limit}"${homeChatContextOptions.history_limit === limit ? ' selected' : ''}>${limit}</option>`).join('')}
    </select>
    <p class="field-hint">选择账户资料时，资料会发给当前模型服务。角色问答与整轮研究沿用各自的账户授权。</p>
    </details>
  </div>`;
}

function renderHomeComposerContext(accountId) {
  if (!isPaperHome()) return '';
  const symbol = publicChartSymbol(selectedSymbol);
  let context = '仅本条消息';
  let sourceCount = 0;
  if (homeChatUnknownMessage) {
    context = '按原消息重试';
  } else if (homeRecipient === 'research-round') {
    context = '整轮研究';
  } else if (homeRecipient === 'personal') {
    context = '个人问答 · 同连接与模型历史';
  } else if (homeRecipient !== 'control') {
    context = '账户绑定研究';
  } else if (homeChatContextOptions.context_mode === 'account') {
    context = '包含账户资料';
    sourceCount = homeSourceSelector.selectedIds(accountId).length
      + homeSourceSelector.selectedPluginIds(accountId).length;
  }
  return `<div class="home-composer-context" role="group" aria-label="当前对话上下文">
    ${symbol ? `<span class="pill pill-neutral">看盘 · ${esc(symbol)}</span>` : ''}
    <span class="pill pill-neutral">${context}</span>
    ${sourceCount ? `<span class="pill pill-neutral">已选资料 · ${sourceCount}</span>` : ''}
  </div>`;
}

const HOME_OLDER_MESSAGES_BUTTON = '<button class="btn btn-sm" type="button" data-home-act="older-thread-messages">读取更早的消息</button>';

export function renderHomeConversationPanel(state) {
  const sandboxOn = isPaperHome() && state?.local_sandbox?.enabled === true;
  if (sandboxOn) {
    const teamMode = getSandboxChatMode() === 'team';
    const teamBusy = isSandboxTeamBusy();
    const sandboxSending = homeConversationBusy || homePersonalBusy || teamBusy;
    const threads = currentHomeThreads(state);
    const threadBlock = homeThreadSendBlock(threads);
    const sandboxLocked = sandboxSending || Boolean(threadBlock);
    const selectedModel = homeChatModelFor(state);
    const sym = selectedSymbol || state?.local_sandbox?.positions?.[0]?.symbol || '';
    const sandboxPlaceholder = teamMode
      ? '输入股票名称、代码或研究问题，召集五角色联席研判'
      : '试试「添加紫金矿业到自选」或「为松霖科技制定策略」';
    const sendBtnText = teamBusy
      ? '处理中…'
      : (teamMode ? '召集团队决策' : '发送消息');
    return `<section class="home-conversation home-conversation-inline home-conversation-editorial home-conversation-sandbox" data-home-conversation data-home-chat-sending="${sandboxSending ? 'true' : 'false'}" aria-label="专属 A 股多 Agent 交易与策略台">
      <button type="button" class="btn home-conversation-launcher" data-home-float="open" aria-controls="home-conversation-drawer" aria-expanded="${homeChatExpanded}" ${homeChatExpanded ? 'hidden' : ''}><span><strong>多 Agent 联席对话${sandboxSending ? ' · 处理中' : ''}</strong><span class="home-conversation-preview">${teamMode ? '强制五角色联席' : '智能调度'}</span></span><span aria-hidden="true">↗</span></button>
      <div id="home-conversation-drawer" class="card home-conversation-drawer" role="region" aria-labelledby="home-conversation-title" ${homeChatExpanded ? '' : 'hidden'}>
        <div class="card-h home-conversation-heading">
          <h2 id="home-conversation-title" tabindex="-1">研究团队</h2>
          ${renderSandboxMultiAgentModeBar(state)}
          <button type="button" class="btn btn-sm" data-home-float="close" aria-label="收起首页讨论" aria-controls="home-conversation-drawer" aria-expanded="true">收起</button>
        </div>
        <div class="home-conversation-body">
          ${threads ? `<link rel="stylesheet" href="/design-system/conversation-sessions.css"><div data-home-sessions="${esc(threads.account)}"></div>
            <link rel="stylesheet" href="${HOME_MEMORY_CSS}"><div data-sandbox-home-memory></div><a class="btn btn-sm" href="/history.html#sandbox-history">查看沙盒账户记录</a>` : ''}
          ${threads?.notice || threadBlock ? `<p role="status">${esc(threads?.notice || threadBlock)}</p>` : ''}
          ${homeWeixinSyncStatus(threads)}
          <div class="home-conversation-history" data-home-chat-scroll aria-live="polite" aria-relevant="additions text">
            ${threads?.active?.nextCursor ? HOME_OLDER_MESSAGES_BUTTON : ''}
            <div data-sandbox-home-thread-feed style="display:contents">${renderHomeSandboxThread(state, threads?.active)}</div></div>
          ${homeConversationNoticeMarkup()}
          <div data-home-sandbox-stream>${activeSandboxStream && activeSandboxStream.threadId === threads?.active?.session.id
            ? sandboxStreamTimeline(activeSandboxStream) : ''}</div>
          <div class="home-chat-shortcuts" aria-label="快捷研判指令">
            ${sym ? `<button type="button" class="btn btn-sm" data-home-act="quick-question" data-sandbox-focused-strategy data-home-prompt="请结合 ${esc(sym)} 近期量价与均线走势，制定建仓与止损策略" ${sandboxLocked ? 'disabled' : ''}>制定 ${esc(sym)} 策略</button>` : ''}
            <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请全面体检我当前本地沙盒的持仓、T+1 解锁与可用资金，给出调仓或风控建议" ${sandboxLocked ? 'disabled' : ''}>体检沙盒持仓</button>
            <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请查询平安热股榜与主力资金流向，标注来源和时间" ${sandboxLocked ? 'disabled' : ''}>平安热股与主力资金</button>
            <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请汇总${esc(sym || '我自选股')}的近期研报与公告，标注来源与日期" ${sandboxLocked ? 'disabled' : ''}>研报与公告深读</button>
            <button type="button" class="btn btn-sm" data-home-act="prepare-sandbox-question" data-home-prompt="以损定仓测算：风险预算 500 元，计划买入价 __ 元，止损价 __ 元" ${sandboxLocked ? 'disabled' : ''}>以损定仓测算</button>
            <button type="button" class="btn btn-sm" data-home-act="prepare-sandbox-question" data-home-prompt="创建定时任务，每个交易日早上09:30研判持仓和风险" ${sandboxLocked ? 'disabled' : ''}>创建早盘定时任务</button>
          </div>

          <div class="home-message-composer">
            <div class="field">
              <label class="sr-only" for="home-chat-message">你的消息</label>
              <textarea id="home-chat-message" class="input" rows="3" data-home-chat-input="message" placeholder="${esc(sandboxPlaceholder)}" ${sandboxLocked ? 'disabled' : ''}>${esc(homeChatMessageDraft)}</textarea>
            </div>
            <div class="toolbar-inline home-send-bar">
              ${renderHomePersonalModelOptions(sandboxLocked, { sandboxOn: true, selected: selectedModel })}
              ${renderHomeSendBarModelPicker(state, sandboxLocked)}
              ${renderSandboxResearchModelSettings(state)}

              <button type="button" class="btn btn-primary" data-home-act="send-message"${sandboxLocked ? ' disabled' : ''}>${esc(sendBtnText)}</button>
              ${activeSandboxStream ? '<button type="button" class="btn" data-home-act="stop-sandbox-stream">停止生成</button>' : ''}
            </div>
          </div>
        </div>
        <div class="home-conversation-footer">
          <span class="field-hint">Enter 发送 · Shift+Enter 换行 · 仅本地沙盒虚拟模拟，无实盘资金</span>
          <button type="button" class="btn btn-sm" data-home-float="latest">查看最新内容 ↓</button>
        </div>
      </div>
    </section>`;
  }
  if (isPaperHome() && !paperHomeReadAccount(state)) return renderPaperHomeControlGate(null, state);
  syncHomeSourceAccount(state);
  const serverDispatch = homeChatServerDispatch;
  homeChatServerDispatch = null;
  const currentAccountId = homeConversationAccountId(state);
  const threads = currentHomeThreads(state);
  const threadBlock = homeThreadSendBlock(threads);
  const localResearch = threads && homeResearchSidebar?.scope === threads
    && homeResearchSidebar.threadId === threads.active?.session.id && homeResearchSidebar.view.enabled;
  const messages = threads ? threads.active?.turns || []
    : homeConversationMessages(homeConversationProjection(state), currentAccountId);
  const workspaceAccountId = state?.strategy_workspace?.strategy?.account_id;
  const currentModelMessage = isPaperHome() && serverDispatch
    && serverDispatch.account_id === currentAccountId
    && workspaceAccountId === serverDispatch.account_id
    ? messages.find(message => homeMessageRole(message) === 'assistant'
      && message.message_id === serverDispatch.assistant_message_id
      && message.request_id === serverDispatch.assistant_request_id
      && message.evidence?.home_conversation?.origin === 'MODEL') : null;
  const displayMessages = messages.slice();
  if (homeChatTurnFallback && homeChatTurnFallback.accountId === homeAccountId(state)
    && !conversationHasLocalTurn(messages, homeChatTurnFallback)) {
    displayMessages.push({ sender_type: 'USER', content: homeChatTurnFallback.userMessage,
      request_id: homeChatTurnFallback.requestId });
    displayMessages.push({
      sender_type: 'AGENT', content: homeChatTurnFallback.reply,
      request_id: `${homeChatTurnFallback.requestId}:assistant`,
      blockers: homeChatTurnFallback.blockers,
      action_proposal: homeChatTurnFallback.actionProposal,
      evidence: { home_conversation: {
        origin: 'UNVERIFIED',
        ...((homeChatTurnFallback.requestedSourceIds.length
          || homeChatTurnFallback.requestedPluginSourceIds.length) ? {
          request: {
            ...(homeChatTurnFallback.requestedSourceIds.length
              ? { mcp_source_ids: homeChatTurnFallback.requestedSourceIds } : {}),
            ...(homeChatTurnFallback.requestedPluginSourceIds.length
              ? { plugin_source_ids: homeChatTurnFallback.requestedPluginSourceIds } : {}),
          },
        } : {}),
        response: {
          reply: homeChatTurnFallback.reply,
          action_proposal: homeChatTurnFallback.actionProposal,
          blockers: homeChatTurnFallback.blockers,
          optimization_recommendation: homeChatTurnFallback.optimizationRecommendation,
          risk_recommendation: homeChatTurnFallback.riskRecommendation,
          team_research_references: homeChatTurnFallback.teamResearchReferences,
          strategy_feedback_requested: homeChatTurnFallback.strategyFeedbackRequested,
          ...(homeChatTurnFallback.strategyFeedbackReference
            ? { strategy_feedback_reference: homeChatTurnFallback.strategyFeedbackReference } : {}),
          ...(homeChatTurnFallback.attachedSources !== null
            ? { attached_sources: homeChatTurnFallback.attachedSources } : {}),
          ...(homeChatTurnFallback.attachedPluginSources !== null
            ? { attached_plugin_sources: homeChatTurnFallback.attachedPluginSources } : {}),
        },
      } },
    });
  }
  const history = displayMessages.map((message) => renderHomeConversationMessage(
    message, displayMessages, state, message === currentModelMessage, threads?.active?.session.readOnly,
  )).filter(Boolean).join('');
  const feedbackGoal = homeStrategyFeedbackGoal(displayMessages, currentAccountId)
    || {reference:null,text:null,required:true};
  const accountReady = Boolean(currentAccountId);
  const personalPending = Boolean(pendingHomePersonalChat(threads));
  const confirmationRecoveryPending = homeManualConfirmationRecoveryInFlight.has(currentAccountId);
  const inputLocked = !accountReady || Boolean(threadBlock) || homeConversationBusy || homePersonalBusy || paperRoleAskInFlight || confirmationRecoveryPending || Boolean(homePendingConfirmation)
    || Boolean(homePendingPreview) || Boolean(homeChatUnknownMessage) || personalPending;
  const disabled = !accountReady || Boolean(threadBlock) || homeConversationBusy || homePersonalBusy || paperRoleAskInFlight || confirmationRecoveryPending
    || Boolean(homePendingConfirmation) || Boolean(homePendingPreview);
  const observation = isPaperHome() && !localResearch ? currentPaperStrategyObservation(state) : null;
  const researchRound = isPaperHome() && !localResearch && homeRecipient === 'research-round';
  const shortcutsDisabled = disabled || Boolean(homeChatUnknownMessage) || Boolean(observation) || personalPending;
  const busyLabel = !accountReady ? '当前账户身份尚未确认，请刷新账户状态后再发送。'
    : confirmationRecoveryPending ? '正在找回原确认记录，请稍候；不会重新提交订单。'
    : threadBlock || (homeConversationBusy || homePersonalBusy ? '正在联系现有对话能力…'
      : homeRecipient === 'personal' ? '个人模型用于普通问答。账户操作请选总控。' : '普通消息只产生回复，不会执行订单。');
  const latestReply = [...displayMessages].reverse().find(message =>
    homeMessageRole(message) === 'assistant' && homeMessageContent(message));
  const compactText = homeConversationBusy ? '正在等待回复，已有订单与保护规则继续运行。'
    : homeChatUnknownMessage ? '上一条消息的结果尚未确认，请展开查看。'
      : (latestReply ? (homeMessageBlockers(latestReply).length ? '有一条系统回复，展开查看。' : homeMessageContent(latestReply).slice(0, 100)) : '') || '解释研究、讨论想法，或准备临时操作草稿。';
  const controlEntrypoints = renderHomeControlEntrypoints(state);
  const chatSending = homeConversationBusy || homePersonalBusy;
  const chatPlaceholder = researchRound
    ? '例如：关注 002023.SZ'
    : '例如：解释最近一次研究';
  return `<section class="home-conversation home-conversation-inline home-conversation-editorial" data-home-conversation data-home-chat-sending="${chatSending ? 'true' : 'false'}" aria-label="${isPaperHome() ? 'Paper 首页主控对话' : '首页团队对话'}">
    ${isPaperHome() ? renderSandboxStatusControl(state?.local_sandbox) : ''}
    ${chartTeamLayout ? `<details class="pro-control-tools" data-pro-tools${paperHomeDetailOpen('[data-pro-tools]')}><summary>策略、风控与运行设置</summary>${controlEntrypoints}</details>` : controlEntrypoints}
    <button type="button" class="btn home-conversation-launcher" data-home-float="open" aria-controls="home-conversation-drawer" aria-expanded="${homeChatExpanded}" ${homeChatExpanded ? 'hidden' : ''}><span><strong>首页讨论${homeConversationBusy ? ' · 等待回复' : ''}</strong><span class="home-conversation-preview">${esc(compactText)}</span></span><span aria-hidden="true">↗</span></button>
    <div id="home-conversation-drawer" class="card home-conversation-drawer" role="region" aria-labelledby="home-conversation-title" ${homeChatExpanded ? '' : 'hidden'}>
    <div class="card-h home-conversation-heading"><div><span class="eyebrow">当前账户 · 团队对话</span><h2 id="home-conversation-title" tabindex="-1">对话</h2></div><button type="button" class="btn btn-sm" data-home-float="close" aria-label="收起首页讨论" aria-controls="home-conversation-drawer" aria-expanded="true">收起</button></div>
    ${threads ? '<link rel="stylesheet" href="/design-system/conversation-sessions.css"><div data-home-sessions="' + esc(threads.account) + '"></div>' : ''}
    <div class="home-conversation-body">
    ${threads?.notice ? '<p class="field-hint" role="status">' + esc(threads.notice) + '</p>' : ''}
    <div class="home-conversation-history" data-home-chat-scroll aria-live="polite" aria-relevant="additions text">${threads?.active?.nextCursor ? '<button class="btn btn-sm" type="button" data-home-act="older-thread-messages">读取更早的消息</button>' : ''}${history || emptyState('◇', '暂无对话记录', '发送消息后显示服务端保存的用户消息、真实回复和原因。')}</div>
    ${homeConversationNoticeMarkup()}${homeOrderNoticeMarkup()}
    <div class="home-chat-shortcuts" aria-label="常用问题"${localResearch ? ' hidden' : ''}>
      <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请根据当前账户账本解释我的持仓分布与主要限制。" ${shortcutsDisabled ? 'disabled' : ''}>查看持仓</button>
      <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="解释本账户最近一次已保存研究的结论、实际引用和数据限制。" ${shortcutsDisabled ? 'disabled' : ''}>解释本轮研究</button>
      <button type="button" class="btn btn-sm" data-home-act="quick-question" data-home-prompt="请基于当前账户最近已保存的团队研究，提出下一轮研究方向建议；列出依据和数据限制，不修改配置。" ${shortcutsDisabled ? 'disabled' : ''}>讨论下轮方向</button>
      <button type="button" class="btn btn-sm" data-home-act="open-paper-feedback">调整研究方向与策略</button>
    </div>
    ${personalReplyMarkup()}<div class="home-message-composer">${localResearch ? '<p class="field-hint">发送模式 · 本地角色研究</p>' : renderHomeComposerContext(currentAccountId)}<div class="field"><label class="sr-only" for="home-chat-message">${researchRound ? '研究备注' : '你的消息'}</label><textarea id="home-chat-message" class="input" rows="3" data-home-chat-input="message" placeholder="${chatPlaceholder}" ${inputLocked || observation ? 'disabled' : ''}>${esc(homeChatMessageDraft)}</textarea></div>

    ${!localResearch && (!isPaperHome() || (homeRecipient === 'control' && homeChatContextOptions.context_mode === 'account')) ? renderHomeSourceSelector(homeSourceSelector.snapshot(), { disabled: homeConversationBusy || Boolean(homeChatUnknownMessage) || Boolean(homePendingConfirmation) || Boolean(homePendingPreview) }) : ''}
    ${isPaperHome() && !localResearch && !observation ? renderHomeOfflineModelSwitchHint(state) : ''}
    <div class="toolbar-inline home-send-bar">${isPaperHome() && !localResearch ? renderHomeRecipient(state, inputLocked || paperRoleAskInFlight) + (observation ? '' : renderHomePersonalModelOptions(inputLocked, { selected: homeChatModelFor(state) }) + renderHomeSendBarModelPicker(state, inputLocked) + renderHomeSendBarThinkingPicker(inputLocked, { selected: homeChatModelFor(state) }) + renderHomeContextPicker(homeChatModelFor(state), 'home-send-context', '上下文预算', inputLocked)) : ''}<button type="button" class="btn btn-primary" data-home-act="send-message"${disabled || (observation && (!observation.endpoint || homeChatUnknownMessage)) || (researchRound && homeResearchRun.status === 'running') ? ' disabled' : ''}>${localResearch ? '发送本地研究' : observation ? '提交观察研究' : personalPending ? '查询原回复' : homeChatNotice?.kind === 'unknown' ? '用同一消息重试' : researchRound ? '运行整轮研究' : '发送消息'}</button>${homeConversationBusy ? '<button type="button" class="btn" data-home-act="cancel-wait">取消本地等待</button>' : ''}<span class="field-hint">${esc(localResearch && !threadBlock ? '只在本机读取选中的资料。' : observation?.hint || (researchRound && !threadBlock ? '整轮研究使用账户范围或可用快照。备注只在本页记录，并可用于匹配快照标的。具体问题请选「团队问答」或「总控」。' : busyLabel))}</span></div></div>
    ${threads ? homeResearchSidebarMarkup : ''}
    ${isPaperHome() ? renderHomeResearchRun(state) : ''}
    ${isPaperHome() && !threadBlock ? renderHomeWatchlistProposal(state) + renderHomeStrategyChat(state) + renderPaperRoleAsk(state) : ''}
    ${threadBlock ? '' : renderHomeProposalDraft(state)}
    ${homeStrategyFeedbackOpen && !threadBlock ? `<section class="home-paper-feedback"><h3>调整研究方向与策略</h3><p class="field-hint">系统读取本账户已有复盘、总结和研究，并预选当前页最近一条可匹配记录；提交时会重新核验账户与证据。先确认创建候选，再查看变更差异；本人另行确认是否选择，并按显示的生效时点另行确认是否激活。缺失来源或不支持的目标会明确显示。</p>${renderOptimization(state, { mode: 'PAPER_FEEDBACK', feedbackGoal })}</section>` : ''}
    </div><div class="home-conversation-footer"><span class="field-hint">Enter 发送 · Shift+Enter 换行 · Esc 收起</span><button type="button" class="btn btn-sm" data-home-float="latest">查看最新内容 ↓</button></div>
    </div>
  </section>`;
}

function homeChatHistoryIsAtLatest(history) {
  return history.scrollHeight - history.clientHeight - history.scrollTop <= 2;
}

function restoreHomeChatHistoryScroll(history) {
  history.scrollTop = homeChatFollowLatest ? history.scrollHeight : homeChatScrollTop;
  homeChatScrollTop = history.scrollTop;
  homeChatFollowLatest = homeChatHistoryIsAtLatest(history);
}

let homeConversationComposing = false;
let deferredHomeConversation = null;

function renderHomeConversationInto(root, { background = false } = {}) {
  const host = root?.querySelector?.('[data-home-conversation]');
  if (!host || isWorkbenchDisconnected()) return;
  if (background && shouldDeferBackgroundRender(host, {
    imeComposing: homeConversationComposing, preserveChatDraft: false,
  })) {
    deferredHomeConversation = root;
    return;
  }
  if (deferredHomeConversation === root) deferredHomeConversation = null;
  const accountUnchanged = homeScopeAccount === homeAccountId(getState() || {});
  const previousHistory = root.querySelector?.('[data-home-chat-scroll]');
  if (previousHistory) {
    homeChatScrollTop = previousHistory.scrollTop;
    homeChatFollowLatest = homeChatHistoryIsAtLatest(previousHistory);
  }
  const focused = globalThis.document?.activeElement;
  const focusId = accountUnchanged && host.contains?.(focused) ? focused?.id : null;
  const sandboxDraft = accountUnchanged && host.querySelector?.('[data-sandbox-chat-mode-bar]') ? captureDraft(host) : null;
  if (sandboxDraft) {
    for (const id of sandboxDraft.values.keys()) {
      if (!id.startsWith('sandbox-')) sandboxDraft.values.delete(id);
    }
    if (!sandboxDraft.focus?.id.startsWith('sandbox-')) sandboxDraft.focus = null;
  }
  const start = focused?.selectionStart;
  const end = focused?.selectionEnd;
  const direction = focused?.selectionDirection;
  const state = getState() || {};
  const gated = host.classList?.contains('home-control-disabled') && isPaperHome() && !state.local_sandbox?.enabled;
  host.outerHTML = gated
    ? renderPaperHomeControlGate(scopedPaperLedger(state), state)
    : renderHomeConversationPanel(state);
  wireHomeThreads(root);
  const history = root.querySelector?.('[data-home-chat-scroll]');
  if (history) restoreHomeChatHistoryScroll(history);
  if (sandboxDraft) restoreDraft(root, sandboxDraft);
  const restored = focusId && !sandboxDraft?.focus ? root.querySelector?.(`#${CSS.escape(focusId)}`) : null;
  if (restored && !restored.disabled) {
    restored.focus?.({ preventScroll: true });
    if (typeof start === 'number') restored.setSelectionRange?.(start, end, direction);
  }
}

function stableHomeJson(value) {
  if (Array.isArray(value)) return `[${value.map(stableHomeJson).join(',')}]`;
  if (isHomeRecord(value)) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${stableHomeJson(value[key])}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

async function homeRiskPolicyDigest(policy) {
  const cryptoApi = globalThis.crypto;
  if (!cryptoApi?.subtle?.digest || typeof TextEncoder !== 'function') {
    throw new Error('浏览器无法校验当前风控策略摘要。');
  }
  const bytes = new TextEncoder().encode(stableHomeJson(policy));
  const digest = await cryptoApi.subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(digest), value => value.toString(16).padStart(2, '0')).join('');
}

function riskRecommendationConsumedKey(accountId, recommendationId) {
  return `aqn:home-risk-recommendation-consumed:${encodeURIComponent(accountId)}:${recommendationId}`;
}

function homeRiskRecommendationConsumed(accountId, recommendationId) {
  try {
    return globalThis.localStorage?.getItem(riskRecommendationConsumedKey(accountId, recommendationId)) === '1';
  } catch {
    return true;
  }
}

function consumeHomeRiskRecommendation(accountId, recommendationId) {
  try {
    if (!globalThis.localStorage?.setItem) throw new Error('STORAGE_UNAVAILABLE');
    globalThis.localStorage.setItem(riskRecommendationConsumedKey(accountId, recommendationId), '1');
  } catch {
    throw new Error('浏览器无法保存这条建议的已确认状态；本次风控确认没有发送。');
  }
}

function percentPointsToRiskFraction(value) {
  const [whole, fraction = ''] = String(value).split('.');
  const digits = `${whole}${fraction}`.replace(/^0+(?=\d)/, '');
  const scale = fraction.length + 2;
  const padded = digits.padStart(scale + 1, '0');
  const split = padded.length - scale;
  const integer = padded.slice(0, split).replace(/^0+(?=\d)/, '');
  const decimals = padded.slice(split).replace(/0+$/, '');
  return decimals ? `${integer}.${decimals}` : integer;
}

function homeRiskDailyLossBasis(policy) {
  const value = policy?.rules?.profit_target?.basis;
  return value || 'CUMULATIVE_NET';
}

function homeOrderContextIdentity(state) {
  const ledger = visibleLedger(state);
  const presets = state?.executable_presets ?? state?.strategy_workspace?.executable_presets ?? {};
  const activation = isHomeRecord(presets?.activation) ? presets.activation : {};
  const activeReference = activation.active_reference
    ?? presets.active_reference ?? presets.active ?? presets.active_preset ?? null;
  const activationGeneration = activation.activation_generation
    ?? activation.generation ?? presets.activation_generation ?? null;
  return stableHomeJson({
    account_id: ledger?.account_id ?? null,
    ledger_version: ledger?.version ?? null,
    account_configuration_digest: state?.account_configuration?.configuration?.digest ?? null,
    preset_configuration_digest: presets?.configuration_digest ?? null,
    active_reference: activeReference,
    activation_generation: activationGeneration,
    ledger_capability: state?.runtime?.ledger_capability === true,
  });
}

function manualPreviewErrorCode(error) {
  return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code || error?.message;
}

function isHomeRequestTimeout(error) {
  return error?.code === 'REQUEST_TIMEOUT_UNKNOWN';
}

async function homeProposalCommandKey(commandKey) {
  const encoder = globalThis.TextEncoder ? new TextEncoder() : null;
  if (!encoder || !globalThis.crypto?.subtle?.digest) throw new Error('HOME_CHAT_COMMAND_KEY_UNAVAILABLE');
  const digest = await globalThis.crypto.subtle.digest('SHA-256', encoder.encode(commandKey));
  const suffix = [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('');
  return `HOME-PREVIEW-${suffix}`;
}

function validateHomeChatResponse(response, expectedProposalCommandKey) {
  const expected = ['action_proposal', 'blockers', 'reply'];
  const allowed = new Set([
    ...expected, 'optimization_recommendation', 'risk_recommendation',
    'attached_sources', 'attached_plugin_sources', 'team_research_references',
    'strategy_feedback_requested', 'strategy_feedback_reference', '_home_turn',
  ]);
  if (!isHomeRecord(response) || expected.some((key) => !Object.hasOwn(response, key))
    || Object.keys(response).some((key) => !allowed.has(key))
    || typeof response.reply !== 'string' || !Array.isArray(response.blockers)
    || response.blockers.some((item) => typeof item !== 'string' || !item.trim())) {
    throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  if (Object.hasOwn(response, 'attached_sources')
      && (!Array.isArray(response.attached_sources) || response.attached_sources.length > 4
        || response.attached_sources.some((source) => !isHomeRecord(source)
          || typeof source.source_id !== 'string' || !/^mcp-src-[0-9a-f]{32}$/.test(source.source_id)))) {
    throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  if (Object.hasOwn(response, 'attached_plugin_sources')
      && (!Array.isArray(response.attached_plugin_sources)
        || response.attached_plugin_sources.length > 4
        || response.attached_plugin_sources.some((source) => !isHomeRecord(source)
          || typeof source.source_id !== 'string'
          || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(source.source_id)
          || typeof source.plugin_id !== 'string' || !source.plugin_id.trim()
          || typeof source.active_version !== 'string' || !source.active_version.trim()
          || typeof source.result_digest !== 'string' || !/^[0-9a-f]{64}$/.test(source.result_digest)
          || typeof source.created_at !== 'string' || !source.created_at.trim()
          || source.source_state !== 'UNVERIFIED_LOCAL_PLUGIN'
          || typeof source.context_truncated !== 'boolean'
          || source.paper_data_eligible !== false
          || source.execution_authority !== false)
        || new Set(response.attached_plugin_sources.map((source) => source.source_id)).size
          !== response.attached_plugin_sources.length)) {
    throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  const mcpCount = Array.isArray(response.attached_sources) ? response.attached_sources.length : 0;
  const pluginCount = Array.isArray(response.attached_plugin_sources) ? response.attached_plugin_sources.length : 0;
  if (mcpCount + pluginCount > 4) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  let optimizationRecommendation = null;
  let riskRecommendation = null;
  if (Object.hasOwn(response, 'optimization_recommendation')) {
    optimizationRecommendation = response.optimization_recommendation;
    if (optimizationRecommendation !== null && !validHomeOptimizationRecommendation(optimizationRecommendation)) {
      throw new Error('HOME_CHAT_RESPONSE_INVALID');
    }
    if (optimizationRecommendation && response.action_proposal !== null) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  if (Object.hasOwn(response, 'risk_recommendation')) {
    riskRecommendation = response.risk_recommendation;
    if (riskRecommendation !== null && !validHomeRiskRecommendation(riskRecommendation)) {
      throw new Error('HOME_CHAT_RESPONSE_INVALID');
    }
    if (riskRecommendation && response.action_proposal !== null) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  if (optimizationRecommendation && riskRecommendation) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  const teamResearchReferences = response.team_research_references ?? null;
  if (teamResearchReferences !== null && !validHomeTeamResearchReferences(teamResearchReferences)) {
    throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  const strategyFeedbackRequested = response.strategy_feedback_requested ?? false;
  if (typeof strategyFeedbackRequested !== 'boolean') throw new Error('HOME_CHAT_RESPONSE_INVALID');
  const strategyFeedbackReference = response.strategy_feedback_reference ?? null;
  if (strategyFeedbackReference !== null
      && (!isHomeRecord(strategyFeedbackReference)
        || Object.keys(strategyFeedbackReference).sort().join('|')!=='account_id|request_id|schema'
        || strategyFeedbackReference.schema!=='AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1'
        || strategyFeedbackReference.account_id!==homeAccountId(getState()||{})
        || typeof strategyFeedbackReference.request_id!=='string'
        || !/^HOME-[0-9a-f]{64}$/.test(strategyFeedbackReference.request_id)
        || strategyFeedbackRequested!==true)) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  const normalized = normalizeHomeActionProposal(response.action_proposal);
  if (normalized.valid && normalized.request
    && normalized.request.command_key !== expectedProposalCommandKey) normalized.valid = false;
  const dispatch = response._home_turn;
  const currentAccountId = homeConversationAccountId(getState() || {});
  const expectedTurnRequestId = expectedProposalCommandKey.replace(/^HOME-PREVIEW-/, 'HOME-');
  const validDispatch = isPaperHome() && isHomeRecord(dispatch)
    && Object.keys(dispatch).sort().join('|') === [
      'account_id', 'assistant_message_id', 'assistant_request_id', 'origin', 'schema', 'status', 'turn_request_id',
    ].sort().join('|')
    && dispatch.schema === 'AQN-HOME-DISPATCH-IDENTITY/1'
    && dispatch.status === 'DISPATCHED' && dispatch.origin === 'MODEL'
    && typeof dispatch.account_id === 'string' && dispatch.account_id === currentAccountId
    && typeof dispatch.turn_request_id === 'string' && dispatch.turn_request_id === expectedTurnRequestId
    && dispatch.assistant_request_id === `${dispatch.turn_request_id}:assistant`
    && typeof dispatch.assistant_message_id === 'string' && Boolean(dispatch.assistant_message_id.trim());
  return {
    ...normalized, optimizationRecommendation, riskRecommendation,
    teamResearchReferences, strategyFeedbackRequested, strategyFeedbackReference,
    serverTurn: validDispatch ? {
      account_id: dispatch.account_id,
      turn_request_id: dispatch.turn_request_id,
      assistant_request_id: dispatch.assistant_request_id,
      assistant_message_id: dispatch.assistant_message_id,
    } : null,
  };
}

function validHomeTeamResearchReferences(value) {
  if (!isHomeRecord(value) || Object.keys(value).sort().join('|') !== [
    'account_id', 'current_strategy_match', 'data_origin', 'limitations', 'reason_code',
    'research_time', 'roles', 'run_id', 'schema', 'status',
  ].sort().join('|') || value.schema !== 'AQN-HOME-TEAM-RESEARCH-REFERENCES/1'
      || !['SAVED_RESEARCH', 'NOT_AVAILABLE', 'UNAVAILABLE'].includes(value.status)
      || (value.account_id !== null && (typeof value.account_id !== 'string' || value.account_id.length > 256))
      || (value.account_id && value.account_id !== homeAccountId(getState() || {}))
      || (value.run_id !== null && (typeof value.run_id !== 'string' || !value.run_id || value.run_id.length > 256))
      || (value.research_time !== null && (typeof value.research_time !== 'string' || !value.research_time || value.research_time.length > 128))
      || (value.data_origin !== null && (typeof value.data_origin !== 'string' || value.data_origin.length > 160))
      || (value.current_strategy_match !== null && typeof value.current_strategy_match !== 'boolean')
      || (value.reason_code !== null && (typeof value.reason_code !== 'string' || !/^[A-Z][A-Z0-9_]{0,95}$/.test(value.reason_code)))
      || !Array.isArray(value.roles) || value.roles.length > 5
      || !Array.isArray(value.limitations) || value.limitations.length > 12
      || (value.status === 'SAVED_RESEARCH' && (!value.account_id || !value.run_id || !value.research_time || value.reason_code !== null))
      || (value.status !== 'SAVED_RESEARCH' && !value.reason_code)) return false;
  const allowed = new Set(['market_analyst', 'fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer', 'synthesizer']);
  const seen = new Set();
  for (const role of value.roles) {
    if (!isHomeRecord(role) || Object.keys(role).sort().join('|') !== 'completed_at|evidence_refs|limitations|role_id|status'
        || !allowed.has(role.role_id) || seen.has(role.role_id)
        || typeof role.status !== 'string' || !/^[A-Z][A-Z0-9_]{0,63}$/.test(role.status)
        || (role.completed_at !== null && (typeof role.completed_at !== 'string' || role.completed_at.length > 128))
        || !Array.isArray(role.evidence_refs) || role.evidence_refs.length > 8
        || role.evidence_refs.some(item => typeof item !== 'string' || !item || item.length > 512)
        || !Array.isArray(role.limitations) || role.limitations.length > 8
        || role.limitations.some(item => typeof item !== 'string' || item.length > 512)) return false;
    seen.add(role.role_id);
  }
  return value.limitations.every(item => typeof item === 'string' && item.length <= 512);
}

function rememberHomeChatTurn(
  message, response, commandKey, normalized, requestId,
  requestedSourceIds = [], requestedPluginSourceIds = [],
) {
  homeChatTurnFallback = {
    commandKey,
    requestId,
    accountId: homeAccountId(getState() || {}),
    userMessage: message,
    reply: response.reply,
    blockers: response.blockers,
    actionProposal: normalized.valid && response.blockers.length === 0 ? normalized.request : null,
    optimizationRecommendation: normalized.optimizationRecommendation,
    riskRecommendation: normalized.riskRecommendation,
    teamResearchReferences: normalized.teamResearchReferences,
    strategyFeedbackRequested: normalized.strategyFeedbackRequested,
    strategyFeedbackReference: normalized.strategyFeedbackReference,
    requestedSourceIds: requestedSourceIds.slice(),
    requestedPluginSourceIds: requestedPluginSourceIds.slice(),
    attachedSources: Array.isArray(response.attached_sources) ? response.attached_sources : null,
    attachedPluginSources: Array.isArray(response.attached_plugin_sources)
      ? response.attached_plugin_sources : null,
  };
  if (!normalized.valid) {
    homeChatNotice = {
      kind: 'warning', title: '建议条款无法使用',
      text: '回复已保留，但建议条款格式不完整或无法与本轮对话关联。不会请求订单预览。',
      blockers: ['HOME_ACTION_PROPOSAL_INVALID'],
    };

  } else {
    homeChatNotice = null;
  }
}

function isDefinitiveManualPreviewError(error) {
  return MANUAL_PREVIEW_DEFINITIVE_REFUSALS.has(manualPreviewErrorCode(error));
}

function isDefinitiveHomeChatError(error) {
  const status = Number(error?.status);
  return ['HOME_CHAT_REQUEST_INVALID', 'HOME_CHAT_COMMAND_CONFLICT', 'HOME_CHAT_ORIGIN_INVALID']
    .includes(manualPreviewErrorCode(error))
    || [400, 403, 404, 409, 413, 415, 422].includes(status);
}

function homePreviewRequestFromDraft(root, state) {
  const draft = homeProposalDraft;
  if (!draft) throw new Error('没有可预览的 Paper 操作草稿。');
  if (!proposalContextMatches(state, draft.sourceRequest)) {
    throw new Error('账户、账本版本或运行能力已变化；请重新发送请求并读取最新上下文。');
  }
  const ledger = visibleLedger(state);
  const readField = (name) => root?.querySelector?.(`[data-home-order-field="${name}"]`)?.value
    ?? draft[name] ?? '';
  let terms;
  if (draft.operation === 'SUBMIT') {
    const rawInstrument = String(readField('instrument_id')).trim();
    const instrumentId = canonicalPaperInstrumentId(rawInstrument);
    const side = String(readField('side')).trim().toUpperCase();
    const rawQuantity = String(readField('quantity')).trim();
    const rawPrice = String(readField('limit_price')).trim();
    const phaseId = String(readField('phase_id')).trim();
    if (!instrumentId || !['BUY', 'SELL'].includes(side)
      || !/^[1-9]\d*$/.test(rawQuantity) || !rawPrice) {
      throw new Error('请填写有效证券代码、买卖方向、正整数数量和明确限价。');
    }
    const quantity = Number(rawQuantity);
    if (!Number.isSafeInteger(quantity) || quantity <= 0) throw new Error('订单数量超出可识别范围。');
    terms = { instrument_id: instrumentId, side, quantity, limit_price: rawPrice };
    if (phaseId) terms.phase_id = phaseId;
    draft.instrument_id = instrumentId;
    draft.side = side;
    draft.quantity = String(quantity);
    draft.limit_price = rawPrice;
    draft.phase_id = phaseId;
  } else if (draft.operation === 'REPLACE') {
    const orderId = String(readField('order_id')).trim();
    const rawQuantity = String(readField('quantity')).trim();
    const rawPrice = String(readField('limit_price')).trim();
    if (!/^O-[0-9a-f]{24}$/.test(orderId) || !/^[1-9]\d*$/.test(rawQuantity)
      || !/^\d+(?:\.\d+)?$/.test(rawPrice)
      || !Number.isFinite(Number(rawPrice)) || Number(rawPrice) <= 0) {
      throw new Error('请填写完整原订单号、正整数新单数量和明确的正数限价；新单数量不包含旧单已成交量。');
    }
    const quantity = Number(rawQuantity);
    if (!Number.isSafeInteger(quantity)) throw new Error('新单数量超出可识别范围。');
    terms = { order_id: orderId, quantity, limit_price: rawPrice };
    draft.order_id = orderId;
    draft.quantity = String(quantity);
    draft.limit_price = rawPrice;
  } else if (draft.operation === 'CLOSE_AVAILABLE') {
    // The owner freezes eligible lots and prices; chat/form fields cannot
    // supply a different list or enlarge a previously confirmed batch.
    terms = {};
  } else if (draft.operation === 'CANCEL') {
    const orderId = String(readField('order_id')).trim();
    if (!orderId) throw new Error('请填写待撤订单号。');
    terms = { order_id: orderId };
    draft.order_id = orderId;
  } else {
    throw new Error('没有可识别的 Paper 操作草稿。');
  }
  const body = createManualOrderPreviewRequest(ledger, draft.operation, terms);
  const sameAsSource = !draft.requireFreshProposal
    && stableHomeJson(body) === stableHomeJson(Object.fromEntries(
      Object.entries(draft.sourceRequest).filter(([key]) => key !== 'command_key'),
    ));
  return {
    body,
    sameAsSource,
    contextIdentity: homeOrderContextIdentity(state),
  };
}

function editedHomeActionMessage(body) {
  if (body.operation === 'CANCEL') return `撤单 ${body.order_id}`;
  if (body.operation === 'REPLACE') return `改单 ${body.order_id} 新单数量 ${body.quantity} 限价 ${body.limit_price}`;
  if (body.operation === 'CLOSE_AVAILABLE') return '清可卖部分';
  return `${body.side === 'BUY' ? '买入' : '卖出'} ${body.instrument_id} 数量${body.quantity} 限价${body.limit_price}`;
}

async function reissueHomeProposalForEditedTerms(root, identity) {
  const scope = currentHomeScope();
  if (!scope.accountId) return null;
  const message = editedHomeActionMessage(identity.body);
  const threadScope = currentHomeThreads();
  if (homeThreadSendBlock(threadScope)) return null;
  const threadId = await ensureHomeThread(threadScope, root);
  if (threadScope && (!threadId || threadScope !== currentHomeThreads() || homeThreadSendBlock(threadScope))) return null;
  const snapshot = threadChatSnapshot(createHomeChatSourceSnapshot(scope.accountId, message), threadId);
  const chatBody = snapshot.body;
  const intent = homeChatIntent(scope.accountId, threadId);
  const commandKey = retryCommandKey(intent, chatBody);
  const request = {
    accountId: scope.accountId, message, commandKey, threadId, root, snapshot,
    sequence: ++homeChatSendSequence, controller: new AbortController(),
  };
  activeHomeChatSend = request;
  try {
    const expectedProposalCommandKey = await homeProposalCommandKey(commandKey);
    if (!homeScopeIsCurrent(scope) || !homeChatSendIsCurrent(request, root)) return null;
    let response = await homeChat(message, commandKey, {
      timeoutMs: HOME_REQUEST_TIMEOUT_MS, signal: request.controller.signal, threadId,
    });
    if (!homeScopeIsCurrent(scope) || !homeChatSendIsCurrent(request, root)) return null;
    if (isHomeChatRunningUnknownResponse(response)) {
      response = await readHomeChatRunningUnknownResult(request);
      if (!homeScopeIsCurrent(scope) || !homeChatSendIsCurrent(request, root)) return null;
      if (!response || isHomeChatRunningUnknownResponse(response)) {
        homeChatUnknownMessage = message;
        homeChatRetrySnapshot = snapshot;
        homeChatMessageDraft = message;
        homeChatNotice = {
          kind: 'unknown', title: '条款更新结果尚未确认',
          text: '请用同一条款消息重试；确认新草稿前不会请求订单预览。',
        };
        if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
        homeOrderNotice = { kind: 'unknown', title: '未请求订单预览', text: '条款更新结果尚未确认。请先用同一消息重试对话。' };
        return null;
      }
    }
    const normalized = validateHomeChatResponse(response, expectedProposalCommandKey);
    activeHomeChatSend = null;
    completeCommandIntent(intent, chatBody);
    homeChatUnknownMessage = null;
    homeChatRetrySnapshot = null;
    homeChatMessageDraft = '';
    rememberHomeChatTurn(
      message, response, commandKey, normalized,
      expectedProposalCommandKey.replace('HOME-PREVIEW-', 'HOME-'),
    );

    if (threadScope) await readHomeThreadPage(threadScope, root);
    const proposedBody = normalized.valid && normalized.request
      ? Object.fromEntries(Object.entries(normalized.request).filter(([key]) => key !== 'command_key'))
      : null;
    if (normalized.valid && normalized.request && response.blockers.length === 0
      && stableHomeJson(proposedBody) === stableHomeJson(identity.body)
      && homeContextStillCurrent(getState() || {}, normalized.request, identity.contextIdentity)) {
      homeProposalDraft.sourceRequest = normalized.request;
      homeProposalDraft.requireFreshProposal = false;
      homeOrderNotice = { kind: 'info', title: '条款已更新', text: '已将你编辑的条款记录为新的预览草稿；现在读取原订单所有者预览。' };
      await refreshHomeAfterOrder();
      return normalized.request;
    }

    if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
    if (normalized.valid && normalized.request && response.blockers.length === 0) {
      homeOrderNotice = {
        kind: 'warning', title: '新草稿与编辑条款不一致',
        text: '对话返回的账户、账本版本或委托条款与当前编辑内容不同；未请求订单预览。请检查状态并重新发送明确指令。',
      };
    } else {
      homeOrderNotice = {
        kind: 'warning', title: '新委托草稿尚不完整',
        text: '已保存对话回复和原因，但没有完整匹配的订单预览草稿。请补充或重新发送明确指令。',
        blockers: response.blockers,
      };
    }
    await refreshHomeAfterOrder();
    return null;
  } catch (error) {
    if (!homeScopeIsCurrent(scope)) return null;
    const code = manualPreviewErrorCode(error);
    if (isDefinitiveHomeChatError(error)) {
      completeCommandIntent(intent, chatBody);
      homeChatUnknownMessage = null;
      homeChatRetrySnapshot = null;
      homeChatNotice = { kind: 'error', title: '更新草稿请求未完成', text: String(code || 'HOME_CHAT_REQUEST_FAILED') };
      if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
      homeOrderNotice = { kind: 'warning', title: '未请求订单预览', text: String(code || 'HOME_CHAT_REQUEST_FAILED') };
    } else {
      homeChatUnknownMessage = message;
      homeChatRetrySnapshot = snapshot;
      homeChatMessageDraft = message;
      homeChatNotice = {
        kind: 'unknown', title: '条款更新结果尚未确认',
        text: '请用同一条款消息重试；确认新草稿前不会请求订单预览。',
      };
      if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
      homeOrderNotice = { kind: 'unknown', title: '未请求订单预览', text: '条款更新结果尚未确认。请先用同一消息重试对话。' };
    }
    if (!isHomeRequestTimeout(error)) await refreshHomeAfterOrder();
    return null;
  } finally {
    if (activeHomeChatSend === request) activeHomeChatSend = null;
  }
}

function releaseHomePreviewIntent(pending, { advance = false } = {}) {
  if (homePendingPreview === pending) homePendingPreview = null;
  if (advance && homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
}

function homeUnknownConfirmationNotice(text = MANUAL_ORDER_UNKNOWN_MESSAGE, canRetry = true) {
  return {
    kind: 'unknown', title: '确认结果尚未确认', text,
    manualRecovery: {
      summaryText: canRetry
        ? '已找回当前账户的原确认请求。查询只读取原结果；如仍未知，可由你明确重试原请求。'
        : '当前回执身份尚未核对；不会显示其他账户的回执，也不会重试订单。',
      canRead: true, canRetry,
    },
  };
}

function homeUnverifiedConfirmationNotice() {
  return {
    kind: 'warning', title: '确认记录身份未能核对',
    text: '没有显示其他账户的回执，也没有重发订单。请重新读取当前账户的确认结果。',
    manualRecovery: { summaryText: '身份核对通过前，原确认不会重试。', canRead: true, canRetry: false },
  };
}

function isUnverifiedHomeConfirmationLookup(error) {
  const code = error?.message || error?.body?.error || error?.body?.code || '';
  return code === 'MANUAL_CONFIRM_LOOKUP_IDENTITY_UNVERIFIED' || /ACCOUNT_MISMATCH/.test(String(code));
}

function homeConfirmationDirectoryUnavailableNotice() {
  return {
    kind: 'warning', title: '暂时无法查询原确认记录',
    text: '本次没有重新提交订单。你可以重新查询当前账户的确认记录。',
    manualRecovery: { summaryText: '查询只读取已保存记录，不会发送订单。', refreshDirectory: true },
  };
}

async function applyHomeConfirmationResult(root, pending, response) {
  const expected = { SUBMIT: ['ACCEPTED'], CANCEL: ['CANCELLED'], REPLACE: ['REPLACED'],
    CLOSE_AVAILABLE: ['SUBMITTED', 'PARTIAL', 'NO_AVAILABLE'] }[pending.operation] || [];
  if (response.status === 'UNKNOWN') {
    homeOrderNotice = homeUnknownConfirmationNotice();
    return;
  }
  if (pending.operation === 'CLOSE_AVAILABLE'
    && (response.status === 'RECOVERY_REQUIRED' || response.retry_same_confirmation === true)) {
    homeOrderNotice = {
      ...homeUnknownConfirmationNotice(
        `${homeOwnerStatusMessage(response.status, pending.operation)}只能用原确认重试尚未确认的执行结果。`,
      ),
      title: '清仓批次需要恢复确认',
      status: response.status, receipt: response.operation_receipt, previewId: response.preview_id,
    };
    return;
  }
  releaseHomePreviewIntent(pending);
  homePendingConfirmation = null;
  if (!expected.includes(response.status)) {
    if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
    homeOrderNotice = {
      kind: 'warning', title: '原订单所有者未接受操作',
      text: dailyListingNoticeText(response.error_code, response.error_code || `MANUAL_ORDER_PREVIEW_${response.status}`),
      status: response.status,
    };
    return;
  }
  homeOrderNotice = {
    kind: ['PARTIAL', 'NO_AVAILABLE'].includes(response.status) ? 'warning' : 'success',
    title: ({ ACCEPTED: '委托已被接受', CANCELLED: '撤单已确认', REPLACED: '改单已确认',
      SUBMITTED: response.operation_receipt?.completion_state === 'ORDERS_TERMINAL'
        ? '清仓批次委托已收尾' : '清仓委托已提交，等待成交', PARTIAL: '仅部分清仓委托已提交',
      NO_AVAILABLE: '本次未提交卖出委托' })[response.status],
    text: homeOwnerStatusMessage(response.status, pending.operation)
      + (response.requires_new_preview === true ? '未提交的剩余部分需要重新预览并由你确认；本次不会自动继续提交。' : ''),
    status: response.status,
    receipt: response.operation_receipt,
    previewId: response.preview_id,
  };
  homeProposalDraft = null;
  homeChatNotice = null;
  await refreshHomeAfterOrder();
}

async function readHomeConfirmationResult(root) {
  const scope = currentHomeScope();
  const pending = homePendingConfirmation;
  if (!scope.accountId || !pending || homeConversationBusy
      || homeManualConfirmationRecoveryInFlight.has(scope.accountId)
      || pending.body.account_id !== scope.accountId
      || pending.confirmRequest.expected_account_id !== scope.accountId) return;
  homeConversationBusy = true;
  homeOrderNotice = { kind: 'info', title: '正在读取原确认结果', text: '只读取当前账户的原确认记录，不会重新提交订单。' };
  renderHomeActionState(root);
  try {
    const raw = await readManualOrderConfirmation(pending.confirmRequest);
    if (!homeScopeIsCurrent(scope)) return;
    const lookup = validateManualOrderConfirmationLookup(raw, pending.confirmRequest, pending.operation);
    if (lookup.status === 'RESOLVED') {
      await applyHomeConfirmationResult(root, pending, lookup.result);
    } else {
      homeOrderNotice = homeUnknownConfirmationNotice();
    }
  } catch (error) {
    if (!homeScopeIsCurrent(scope)) return;
    homeOrderNotice = isUnverifiedHomeConfirmationLookup(error)
      ? homeUnverifiedConfirmationNotice()
      : homeUnknownConfirmationNotice('暂时无法读取原确认结果；可以再次查询，或明确重试原确认请求。');
  } finally {
    if (homeScopeIsCurrent(scope)) {
      homeConversationBusy = false;
      renderHomeActionState(root);
    }
  }
}

async function recoverHomeConfirmationDirectory(root, { force = false } = {}) {
  const scope = currentHomeScope();
  const state = getState() || {};
  if (!scope.accountId || state.runtime?.ledger_capability !== true
      || visibleLedger(state)?.account_id !== scope.accountId
      || homePendingConfirmation || homeManualConfirmationRecoveryInFlight.has(scope.accountId)) return;
  if (force) homeManualConfirmationRecoveryLoaded.delete(scope.accountId);
  if (homeManualConfirmationRecoveryLoaded.has(scope.accountId)) return;
  homeManualConfirmationRecoveryInFlight.add(scope.accountId);
  renderHomeActionState(root);
  let pending = null;
  try {
    const directoryRequest = createManualConfirmationDirectoryRequest(scope.accountId);
    const rawDirectory = await readManualConfirmationDirectory(directoryRequest);
    if (!homeScopeIsCurrent(scope)) return;
    const directory = validateManualConfirmationDirectory(rawDirectory, directoryRequest);
    homeManualConfirmationRecoveryLoaded.add(scope.accountId);
    const row = directory.items.find(item => item.record_status === 'VALID'
      && item.record_kind === 'CONFIRMATION_PLAN'
      && item.request?.expected_account_id === scope.accountId);
    if (!row) {
      if (homeOrderNotice?.manualRecovery?.refreshDirectory) homeOrderNotice = null;
      return;
    }
    const confirmRequest = row.request;
    pending = {
      commandKey: confirmRequest.command_key,
      body: { account_id: scope.accountId, operation: row.operation,
        expected_ledger_version: confirmRequest.expected_ledger_version },
      confirmRequest, operation: row.operation, recoveredFromDirectory: true,
    };
    homePendingConfirmation = pending;
    homeOrderNotice = homeUnknownConfirmationNotice();
    renderHomeActionState(root);
    const rawLookup = await readManualOrderConfirmation(confirmRequest);
    if (!homeScopeIsCurrent(scope)) return;
    const lookup = validateManualOrderConfirmationLookup(rawLookup, confirmRequest, row.operation);
    if (lookup.status === 'RESOLVED') await applyHomeConfirmationResult(root, pending, lookup.result);
    else homeOrderNotice = homeUnknownConfirmationNotice();
  } catch (error) {
    if (!homeScopeIsCurrent(scope)) return;
    homeOrderNotice = pending
      ? isUnverifiedHomeConfirmationLookup(error)
        ? homeUnverifiedConfirmationNotice()
        : homeUnknownConfirmationNotice('已找回原确认请求，但暂时无法读取结果。可以再次查询，或明确重试原请求。')
      : homeConfirmationDirectoryUnavailableNotice();
  } finally {
    homeManualConfirmationRecoveryInFlight.delete(scope.accountId);
    if (homeScopeIsCurrent(scope)) renderHomeActionState(root);
  }
}

function homeContextStillCurrent(state, request, contextIdentity) {
  const ledger = visibleLedger(state);
  return proposalContextMatches(state, request)
    && ledger?.account_id === request.account_id
    && ledger?.version === request.expected_ledger_version
    && homeOrderContextIdentity(state) === contextIdentity;
}

function homePreviewIsCurrent(preview) {
  const expiry = Date.parse(preview?.expires_at || '');
  return Number.isFinite(expiry) && expiry > Date.now();
}

function homeOwnerStatusMessage(status, operation) {
  if (status === 'ACCEPTED') return '原订单所有者已接受本次委托；这不表示已经成交。';
  if (status === 'CANCELLED') return '原订单所有者已确认撤单。';
  if (status === 'REPLACED') return '原订单未成交部分已替换；旧单历史已成交保留，新单接受不表示已经成交。';
  if (status === 'SUBMITTED') return '冻结清单中的卖出委托已提交，接受不表示成交；成交进度以订单账本为准。';
  if (status === 'PARTIAL') return '仅部分冻结清单已提交；受限、已冻结、缺报价及未委托数量见逐证券结果。接受不表示成交。';
  if (status === 'NO_AVAILABLE') return '本次没有提交卖出委托；请查看清单内的不可卖或未执行原因。';
  if (status === 'RECOVERY_REQUIRED') return '本批仍有执行结果待确认；保留原冻结清单和确认标识重试，不纳入新增持仓。';
  if (status === 'UNKNOWN') return MANUAL_ORDER_UNKNOWN_MESSAGE;
  return `原订单所有者未确认本次${({ CANCEL: '撤单', REPLACE: '改单', CLOSE_AVAILABLE: '清可卖部分' })[operation] || '委托'}：${status || '结果未知'}。请重新读取预览后再决定。`;
}

async function refreshHomeAfterOrder() {
  await refresh({ afterMutation: true });
}

function renderHomeActionState(root, options) {
  renderHomeConversationInto(root, options);
}

async function viewHomeWatchlistSymbol(root, value) {
  const symbol = publicChartSymbol(value);
  if (!symbol || !chartWatchlist().includes(symbol)) {
    homeWatchlistNotice = '请指定已加入看盘自选的完整沪深 A 股代码。';
    renderHomeActionState(root);
    return;
  }
  homeWatchlistSaving = true;
  try {
    const receipt = await savePaperDisplaySelection({chart_selected_symbol: symbol});
    if (receipt.chart_selected_symbol !== symbol) throw new Error('DISPLAY_SELECTION_RECEIPT_MISSING');
    selectHomeSymbol(symbol);
    if (!paperChartAccountKey(getState()) && getState()?.local_sandbox?.enabled !== true) selectHomeInterval('1d');
    homeWatchlistNotice = `正在查看 ${symbol} 的行情图。`;
    await refresh();
  } catch (error) {
    homeWatchlistNotice = error?.code === 'DISPLAY_WATCHLIST_CHANGED'
      ? '该标的已从自选移除，请刷新重新查看。'
      : '未能保存图表选中项，请刷新后核对。';
  } finally {
    homeWatchlistSaving = false;
    renderHomeActionState(root);
  }
}

function handleHomeWatchlist(root, message) {
  if (!isPaperHome() || homeChatUnknownMessage || homePendingPreview || homePendingConfirmation
      || homeWatchlistSaving || homeConversationBusy || homePersonalBusy || paperRoleAskInFlight) return false;
  const intent = /^(添加|移除|删除)自选\s*(\S+)\s*$/u.exec(message);
  homeWatchlistProposal = null;
  homeWatchlistNotice = '';
  const view = /^查看自选\s*(\S+)$/u.exec(message);
  if (view) {
    void viewHomeWatchlistSymbol(root, view[1]);
    return true;
  }
  const replace = /^替换自选\s*(\S+)\s*为\s*(\S+)$/u.exec(message);
  if (replace) {
    const symbol = publicChartSymbol(replace[1]);
    const replacement = publicChartSymbol(replace[2]);
    const before = chartWatchlist();
    if (!symbol || !replacement || !before.includes(symbol) || before.includes(replacement)) {
      homeWatchlistNotice = '请选择自选内要移除的股票和一个未加入自选的沪深 A 股代码。';
    } else {
      void applyHomeWatchlist(root, {symbol, replacement, before});
      return true;
    }
    renderHomeActionState(root);
    return true;
  }
  const candidate = /^(?:指定|设置)待采用股票池(?:为)?\s+(.+)$/u.exec(message);
  if (candidate) {
    const after = [...new Set(candidate[1].split(/[\s,，、]+/).map(publicChartSymbol))];
    const before = [...candidateSymbols()];
    const available = chartWatchlist();
    if (!after.length || after.some(symbol => !symbol || !available.includes(symbol))) {
      homeWatchlistNotice = '请仅列出已加入看盘自选的完整股票代码。';
    } else if (before.length === after.length && after.every(symbol => before.includes(symbol))) {
      homeWatchlistNotice = '待采用股票池无变更。';
    } else {
      const added = after.filter(symbol => !before.includes(symbol)).length;
      const removed = before.filter(symbol => !after.includes(symbol)).length;
      if (added <= 1 && removed <= 1) {
        void applyHomeWatchlist(root, {before, after});
        return true;
      }
      homeWatchlistProposal = {id: ++homeWatchlistSequence, before, after};
    }
    renderHomeActionState(root);
    return true;
  }
  if (!intent) return false;
  const symbol = publicChartSymbol(intent[2]);
  if (!symbol) {
    homeWatchlistNotice = '请输入完整的沪深 A 股代码，例如 600519.SH。';
  } else {
    const before = chartWatchlist();
    const present = intent[1] === '添加';
    if (before.includes(symbol) === present) {
      homeWatchlistNotice = present ? '已在看盘自选中。' : '当前未加入看盘自选。';
    } else {
      void applyHomeWatchlist(root, {symbol, present, before});
      return true;
    }
  }
  renderHomeActionState(root);
  return true;
}

async function confirmHomeWatchlist(root, trigger) {
  const proposal = homeWatchlistProposal;
  if (!isActivePaperHome() || !proposal || homeWatchlistSaving
      || trigger?.getAttribute?.('data-home-watchlist-id') !== String(proposal.id)) return;
  return applyHomeWatchlist(root, proposal);
}

async function applyHomeWatchlist(root, proposal) {
  if (!isActivePaperHome() || homeWatchlistSaving) return;
  homeWatchlistSaving = true;
  renderHomeActionState(root);
  try {
    let saved;
    if (proposal.replacement) {
      const receipt = await savePaperDisplaySelection({
        replace_watchlist_symbol: proposal.symbol, with_watchlist_symbol: proposal.replacement,
        expected_watchlist: proposal.before,
      });
      saved = receipt.chart_watchlist.includes(proposal.replacement) && !receipt.chart_watchlist.includes(proposal.symbol);
      if (saved && selectedSymbol === proposal.symbol) selectHomeSymbol(proposal.replacement);
    } else {
      saved = proposal.after
        ? Array.isArray((await savePaperCandidatePool(proposal.before, proposal.after))?.candidate_symbols)
        : await setPaperChartWatchlistSymbol(proposal.symbol, proposal.present, proposal.before);
    }
    homeWatchlistNotice = saved
      ? (proposal.after ? '已保存待采用股票池。' : '已保存看盘自选。')
      : '自选已变更或达到上限，请刷新后重试。';
    if (saved) {
      if (!proposal.id) homeChatMessageDraft = '';
      await refresh();
    }
  } catch (error) {
    homeWatchlistNotice = error?.code === 'DISPLAY_WATCHLIST_CHANGED'
      ? '自选已变更，请刷新后重试。'
      : '未能确认自选结果，请刷新后重新核对。';
  } finally {
    homeWatchlistSaving = false;
    if (homeWatchlistProposal === proposal) homeWatchlistProposal = null;
    renderHomeActionState(root);
  }
}

async function loadHomePersonalModels(root, serviceId, { sessionId, preferredModel } = {}) {
  if (homePersonalLoading || homePersonalBusy) return;
  const epoch = homeScopeEpoch;
  const capabilitiesSignal = homeModelCapabilitiesSignal;
  homePersonalLoading = true;
  renderHomeActionState(root, { background: true });
  try {
    const options = await post('/api/workbench/home_personal_chat_options', serviceId ? {service_id:serviceId} : {});
    if (!Array.isArray(options?.models)) throw new Error('HOME_PERSONAL_CHAT_OPTIONS_INVALID');
    if (epoch !== homeScopeEpoch) return;
    homePersonalOptions = options;
    if (homeModelCapabilitiesSignal === capabilitiesSignal) homeModelCapabilitiesStale = false;
    setLocalSandboxAvailableModels(options.models);
    if (pendingFirstModelChatDefault) {
      const targetId = homePersonalOptionId(pendingFirstModelChatDefault);
      const matched = options.models.find(row => homePersonalOptionId(row) === targetId);
      if (matched) {
        homePersonalModel = targetId;
        homeRecipient = 'personal';
        cloudChatPermission = matched.remote ? cloudChatScope(matched, 'recent-personal') : '';
      }
      pendingFirstModelChatDefault = null;
    }
    if (sessionId && currentHomeThreads()?.active?.session.id === sessionId) {
      if (options.models.some(row => !row.remote && homePersonalOptionId(row) === preferredModel)) {
        homePersonalModel = preferredModel;
        homeRecipient = 'personal';
      } else {
        currentHomeThreads().notice = '此会话曾使用个人模型。请在对话设置中核对并选择该连接。';
      }
    }
    if (homePersonalModel && !selectedHomePersonalOption()) homePersonalModel = '';
    const selected = homeChatModelFor(getState());
    if (!homePersonalReasoningLevels(selected).includes(homePersonalReasoning)) homePersonalReasoning = '';
    if (!validHomeContextBudget(homeContextTokens, homeBudgetCeiling(selected))) homeContextTokens = null;
    homePersonalNotice = '';
    return options;
  } catch (error) {
    if (epoch === homeScopeEpoch) {
      const reason = error?.code || error?.message;
      homePersonalNotice = '未能读取已保存的模型' + (reason ? '（' + reason + '）' : '') + '。关闭后重新展开对话设置重试。';
    }
  } finally {
    homePersonalLoading = false;
    renderHomeActionState(root, { background: true });
    if (epoch === homeScopeEpoch && homeModelCapabilitiesSignal !== capabilitiesSignal && isActivePaperHome()) {
      void loadHomePersonalModels(root);
    }
  }
}

async function probeHomeChatModel(root) {
  const model = homeChatModelFor(getState());
  if (!model || homeModelProbe?.pending || homePersonalLoading || homePersonalBusy) return;
  const identity = homeModelIdentity(model);
  const probe = homeModelProbe = { identity, pending: true, message: '正在重新探测当前模型…' };
  const isCurrent = () => homeModelProbe === probe && homeModelIdentity(homeChatModelFor(getState())) === identity;
  renderHomeActionState(root);
  try {
    const serviceId = model.service_id || 'default';
    const result = await post('/api/workbench/test_model_settings', {
      command_key: newCommandKey(), model: model.model, ...(serviceId === 'default' ? {} : { service_id: serviceId }),
    });
    if (!isCurrent()) return;
    const options = await loadHomePersonalModels(root, serviceId);
    if (!isCurrent()) return;
    const updated = options && homeChatModelFor(getState());
    if (!updated) probe.message = '探测结束，未能读回当前模型能力。请重试。';
    else if (!['CONNECTED', 'CONNECTED_NO_MODEL_DIRECTORY'].includes(result?.status)) {
      probe.message = `连接检测结果：${result?.status || 'UNKNOWN'}。`;
    } else {
      const unknown = [];
      if (homePersonalReasoningState(updated).status === 'UNKNOWN') unknown.push('思考档位');
      if (!homePersonalContextLimit(updated)) unknown.push('上下文上限');
      probe.message = unknown.length ? `连接成功，服务未上报${unknown.join('和')}。` : '已更新当前模型能力。';
    }
  } catch (error) {
    probe.message = `重新探测失败（${error?.code || error?.message || 'UNKNOWN'}）。`;
  } finally {
    probe.pending = false;
    if (homeModelProbe === probe) {
      if (!isCurrent()) homeModelProbe = null;
      renderHomeActionState(root);
    }
  }
}

function updateHomeModelCapabilitiesSignal(signal) {
  if (signal === homeModelCapabilitiesSignal) return false;
  homeModelCapabilitiesSignal = signal;
  homeModelCapabilitiesStale = true;
  return true;
}

function refreshHomeModelCapabilities(signal) {
  if (!updateHomeModelCapabilitiesSignal(signal) || !isActivePaperHome()) return;
  const root = globalThis.document?.getElementById?.('view-root');
  if (root?.querySelector('[data-home-conversation]')) void loadHomePersonalModels(root);
}

function savedHomeModelCapabilitiesSignal() {
  try {
    return globalThis.localStorage?.getItem(MODEL_CAPABILITIES_CHANGED_KEY) ?? null;
  } catch {
    return null;
  }
}

globalThis.window?.addEventListener?.('storage', (event) => {
  if (event.key === MODEL_CAPABILITIES_CHANGED_KEY) refreshHomeModelCapabilities(event.newValue);
});

globalThis.window?.addEventListener?.('pageshow', (event) => {
  if (event.persisted) refreshHomeModelCapabilities(savedHomeModelCapabilitiesSignal());
});

function cloudChatScope(option, turns) {
  return JSON.stringify([homeScopeEpoch, homeRecipient, option.service_id, option.connection_id, option.model, turns]);
}

async function receiveHomePaperAction(result, { commandKey, accountId, isCurrent }) {
  if (result?.command_key !== commandKey) throw new Error('HOME_CHAT_RESPONSE_INVALID');
  const expectedProposalKey = await homeProposalCommandKey(commandKey);
  if (!isCurrent()) return;
  const response = result.paper_action;
  const normalized = validateHomeChatResponse(response, expectedProposalKey);
  const request = normalized.request;
  if (response.action_proposal !== null && (!normalized.valid || !request
      || request.account_id !== accountId || response.blockers.length)) {
    throw new Error('HOME_CHAT_RESPONSE_INVALID');
  }
  homeProposalDraft = request ? homeOrderDraftFromRequest(request) : null;
  homeOrderNotice = null;
  homeChatMessageDraft = '';
  homeChatNotice = {
    kind: response.blockers.length ? 'warning' : 'info',
    title: '模拟委托 · 系统回复',
    text: response.reply,
    blockers: response.blockers,
  };
}

function pendingHomePersonalChat(scope) {
  const pending = homePersonalPendingByThread.get(scope?.active?.session.id);
  return pending?.accountId === scope?.account ? pending : null;
}

async function sendStatelessHomePersonalMessage(root, message) {
  if (!message || HOME_CHAT_SENSITIVE_TEXT.test(message)) {
    homePersonalNotice = '请输入一条不含凭据的消息。';
    renderHomeActionState(root);
    return;
  }
  const selected = homeChatModelFor(getState());
  if (!selected) {
    homePersonalNotice = '请先在发送栏选择已保存的模型。';
    renderHomeActionState(root);
    return;
  }
  if (selected.remote && cloudChatPermission !== cloudChatScope(selected, 'recent-personal')) {
    homePersonalNotice = '连接或发送范围已变更，请在发送栏或对话设置中重新选择云端模型。';
    renderHomeActionState(root);
    return;
  }
  const { reasoningEffort, reasoningEffortManual, contextTokens } = homeModelOverrides(selected);
  const scopeEpoch = homeScopeEpoch;
  const serviceId = selected.service_id || 'default';
  const connectionId = selected.connection_id || '';
  const historyLimit = Math.max(0, Math.min(4, Number(homePersonalOptions?.history_limit) || 4));
  const historyKeys = historyLimit > 0
    ? homeStatelessPersonalTurns
      .filter((turn) => turn.serviceId === serviceId && turn.connectionId === connectionId
        && turn.model === selected.model && typeof turn.historyKey === 'string' && turn.historyKey.length === 32)
      .map((turn) => turn.historyKey)
      .slice(-historyLimit)
    : [];
  const contextScope = historyKeys.length ? 'recent-personal' : 'message-only';
  const body = {
    message,
    model: selected.model,
    service_id: serviceId,
    reasoning_effort: reasoningEffort,
    ...(contextTokens === null ? {} : { context_tokens: contextTokens }),
    ...(reasoningEffortManual ? { reasoning_effort_manual: true } : {}),
    context_scope: contextScope,
    ...(historyKeys.length ? { history_keys: historyKeys } : {}),
    ...(selected.remote ? { allow_remote: true, connection_id: selected.connection_id } : {}),
  };
  const commandKey = newCommandKey();
  homeChatNotice = null;
  homePersonalBusy = true;
  homePersonalNotice = '正在处理消息…';
  renderHomeActionState(root);
  try {
    const result = await post('/api/workbench/home_personal_chat', { command_key: commandKey, ...body }, {
      preserveCommandKey: true,
      timeoutMs: HOME_REQUEST_TIMEOUT_MS,
    });
    if (scopeEpoch !== homeScopeEpoch) return;
    if (result && Object.hasOwn(result, 'paper_action') && typeof result.paper_action?.reply === 'string') {
      homeStatelessPersonalTurns = [
        ...homeStatelessPersonalTurns.slice(-15),
        {
          userMessage: message,
          reply: result.paper_action.reply,
          model: selected.model,
          serviceId,
          connectionId,
          historyKey: null,
          kind: 'paper-action',
        },
      ];
      homePersonalNotice = '系统已返回提示（未执行任何账户操作）。';
      homeChatMessageDraft = '';
      return;
    }
    if (result?.command_key !== commandKey || result?.model !== body.model || result?.execution_authority !== false
        || result.service_id !== body.service_id || result.context_scope !== body.context_scope
        || result.reasoning_effort !== body.reasoning_effort
        || typeof result.reply !== 'string') {
      throw new Error('HOME_PERSONAL_CHAT_RESPONSE_INVALID');
    }
    homeStatelessPersonalTurns = [
      ...homeStatelessPersonalTurns.slice(-15),
      {
        userMessage: message,
        reply: result.reply,
        model: result.model,
        serviceId,
        connectionId,
        historyKey: typeof result.history_key === 'string' && result.history_key.length === 32 ? result.history_key : null,
        kind: 'model',
      },
    ];
    homePersonalNotice = (result.cached ? '已读回原回复。' : '所选模型已回复。')
      + (result.omitted_history_turns ? ` 已按预算省略最早 ${result.omitted_history_turns} 轮。` : '');
    homeChatMessageDraft = '';
  } catch (error) {
    if (scopeEpoch !== homeScopeEpoch) return;
    const code = typeof error?.code === 'string' && /^[A-Z][A-Z0-9_]{1,95}$/.test(error.code)
      ? error.code : 'HOME_PERSONAL_CHAT_UNAVAILABLE';
    homePersonalNotice = ({
      PERSONAL_CHAT_CONTEXT_TOO_SMALL: '当前预算容纳不下本条消息及预留输出，请增大上下文长度或缩短消息。',
      PERSONAL_CHAT_CONTEXT_LIMIT_CHANGED: '服务的可用窗口已变化，请重新选择上下文长度。',
      PERSONAL_CHAT_HISTORY_UNAVAILABLE: '会话上下文已过期，请重新发送消息。',
    })[code] || '未取得所选模型回复：' + code;
    if (code === 'PERSONAL_CHAT_HISTORY_UNAVAILABLE') {
      homeStatelessPersonalTurns = homeStatelessPersonalTurns.map((turn) => ({ ...turn, historyKey: null }));
    }
  } finally {
    homePersonalBusy = false;
    renderHomeActionState(root);
  }
}

async function sendHomePersonalMessage(root, message) {
  if (homePersonalBusy || homeConversationBusy || paperRoleAskInFlight
      || homePendingPreview || homePendingConfirmation || homeChatUnknownMessage) return;
  const threadScope = currentHomeThreads();
  if (!threadScope) return sendStatelessHomePersonalMessage(root, message);
  if (homeThreadSendBlock(threadScope)) return;
  let pending = pendingHomePersonalChat(threadScope);
  if (!pending && (!message || HOME_CHAT_SENSITIVE_TEXT.test(message))) {
    homePersonalNotice = '请输入一条不含凭据的消息。';
    renderHomeActionState(root);
    return;
  }
  const selected = pending ? null : homeChatModelFor(getState());
  if (!pending && !selected) return;
  if (selected?.remote && cloudChatPermission !== cloudChatScope(selected, 'recent-personal')) {
    homePersonalNotice = '连接或发送范围已变更，请在对话设置中重新选择云端模型。';
    renderHomeActionState(root);
    return;
  }
  const { reasoningEffort, reasoningEffortManual, contextTokens } = homeModelOverrides(selected);
  const scopeEpoch = homeScopeEpoch;
  const accountId = threadScope.account;
  const threadId = await ensureHomeThread(threadScope, root);
  if (!threadId || threadScope !== currentHomeThreads() || homeThreadSendBlock(threadScope) || homePersonalBusy) return;
  const isCurrent = () => scopeEpoch === homeScopeEpoch && threadScope.active?.session.id === threadId;
  const intent = 'home-personal-chat:' + threadId;
  let readBack = Boolean(pending);
  if (!pending) {
    const body = {message, model: selected.model, service_id: selected.service_id || 'default',
      reasoning_effort: reasoningEffort,
      ...(contextTokens === null ? {} : { context_tokens: contextTokens }),
      ...(reasoningEffortManual ? { reasoning_effort_manual: true } : {}),
      thread_id: threadId, context_scope: 'recent-personal',
      ...(selected.remote ? {allow_remote:true, connection_id:selected.connection_id} : {})};
    const priorKey = readRetryCommandKey(intent, body);
    readBack = Boolean(priorKey);
    pending = { accountId, commandKey: priorKey || retryCommandKey(intent, body), body };
    homePersonalPendingByThread.set(threadId, pending);
  }

  const { body, commandKey } = pending;
  const settle = () => {
    completeCommandIntent(intent, body);
    homePersonalPendingByThread.delete(threadId);
  };
  homeChatNotice = null;
  homePersonalBusy = true;
  homePersonalNotice = readBack ? '正在查询原回复…' : '正在处理消息…';
  renderHomeActionState(root);
  try {
    let result;
    if (!readBack) {
      try {
        result = await post('/api/workbench/home_personal_chat', {command_key: commandKey, ...body}, {
          preserveCommandKey: true, timeoutMs: HOME_REQUEST_TIMEOUT_MS, signal: threadScope.controller.signal,
        });
      } catch (error) {
        if (isDefinitiveHomeChatError(error) && error?.code !== 'PERSONAL_CHAT_OUTCOME_PENDING') {
          settle();
          throw error;
        }
        if (!isCurrent()) return;
        readBack = true;
      }
    }
    if (!isCurrent()) return;
    if (readBack) {
      homePersonalNotice = '正在查询原回复…';
      renderHomeActionState(root);
      const recovered = await readHomeChatResultAfterTimeout({
        message: body.message, commandKey, threadId, isCurrent, controller: threadScope.controller,
      });
      if (!isCurrent()) return;
      if (!recovered || typeof recovered.reply !== 'string'
          || !Object.hasOwn(recovered, 'action_proposal') || !Array.isArray(recovered.blockers)) {
        throw new Error('HOME_PERSONAL_CHAT_RESULT_UNKNOWN');
      }
      // The persisted personal-model response is a plain reply with no action or blockers.
      if (recovered.action_proposal !== null || recovered.blockers.length) {
        await receiveHomePaperAction({ command_key: commandKey, paper_action: recovered }, {
          commandKey, accountId, isCurrent,
        });
      }
      settle();
      await readHomeThreadPage(threadScope, root);
      if (isCurrent()) {
        homeChatMessageDraft = '';
        homePersonalNotice = '已确认原回复，请查看当前会话。';
      }
      return;
    }
    if (result && Object.hasOwn(result, 'paper_action')) {
      await receiveHomePaperAction(result, {commandKey, accountId, isCurrent});
      settle();
      if (isCurrent()) {
        homePersonalNotice = '';
        await readHomeThreadPage(threadScope, root);
      }
      return;
    }
    if (result?.thread_id !== threadId || result?.model !== body.model || result?.command_key !== commandKey || result?.execution_authority !== false
        || result.service_id !== body.service_id || result.context_scope !== body.context_scope
        || result.reasoning_effort !== body.reasoning_effort
        || typeof result.reply !== 'string') throw new Error('HOME_PERSONAL_CHAT_RESPONSE_INVALID');
    settle();
    await readHomeThreadPage(threadScope, root);
    if (!isCurrent()) return;
    homePersonalNotice = (result.cached ? '已读回原回复。' : '所选模型已回复。') + (result.omitted_history_turns ? ` 已按预算省略最早 ${result.omitted_history_turns} 轮。` : '');
    homeChatMessageDraft = '';
  } catch (error) {
    if (!isCurrent()) return;
    if (pendingHomePersonalChat(threadScope)) {
      homePersonalNotice = '原回复尚未确认。可继续查询，或另开会话。';
      return;
    }
    const code = typeof error?.code === 'string' && /^[A-Z][A-Z0-9_]{1,95}$/.test(error.code)
      ? error.code : 'HOME_PERSONAL_CHAT_UNAVAILABLE';
    homePersonalNotice = ({
      PERSONAL_CHAT_CONTEXT_TOO_SMALL:'当前预算容纳不下本条消息及预留输出，请增大上下文长度或缩短消息。',
      PERSONAL_CHAT_CONTEXT_LIMIT_CHANGED:'服务的可用窗口已变化，请重新选择上下文长度。',
    })[code] || '未取得所选模型回复：' + code;
  } finally {
    homePersonalBusy = false;
    renderHomeActionState(root);
  }
}

async function sendHomeLocalResearch(root, message, research) {
  const { scope, view, threadId } = research;
  if (homeThreadSelectionLocked(scope) || homeManualConfirmationRecoveryInFlight.has(scope.account)) return;
  if (!message || HOME_CHAT_SENSITIVE_TEXT.test(message)) {
    view.update({ status: '请输入一条不含凭据的研究问题。' });
    return;
  }
  let body;
  try {
    body = view.request(message);
  } catch (error) {
    view.update({ status: error.message });
    return;
  }
  const intent = 'home-research:' + threadId;
  const commandKey = retryCommandKey(intent, body);
  homePersonalBusy = true;
  homeChatMessageDraft = message;
  view.update({ busy: true, status: '正在等待本机研究模型…' });
  renderHomeActionState(root);
  try {
    const result = await post('/api/workbench/home_research_chat', { ...body, command_key: commandKey }, {
      timeoutMs: HOME_REQUEST_TIMEOUT_MS, preserveCommandKey: true, signal: scope.controller.signal,
    });
    if (scope !== currentHomeThreads() || scope.active?.session.id !== threadId) return;
    if (result?.thread_id !== threadId || result?.command_key !== commandKey || result?.model !== body.model
        || result.research_role !== body.research_role || result.execution_authority !== false
        || typeof result.reply !== 'string' || !Array.isArray(result.references)
        || result.references.some(ref => !body.document_ids.includes(ref?.document_id))) {
      throw new Error('HOME_RESEARCH_RESPONSE_INVALID');
    }
    completeCommandIntent(intent, body);
    homeChatMessageDraft = '';
    await readHomeThreadPage(scope, root);
    if (homeResearchSidebar === research) view.update({ status: scope.notice || '本机研究结果已保存。' });
  } catch (error) {
    if (homeResearchSidebar === research) {
      view.update({ status: isHomeRequestTimeout(error)
        ? '本次结果尚未取得，请原样重发以核对原命令。'
        : '本地研究未返回已核对的结果。请检查模型与资料选择。' });
    }
  } finally {
    homePersonalBusy = false;
    if (homeResearchSidebar === research) view.update();
    renderHomeActionState(root);
  }
}

let activeSandboxStream = null;

export async function streamHomeSandboxChat(payload, { signal, onEvent = () => {} } = {}) {
  const response = await fetch('/api/local-sandbox/chat/stream', {
    method: 'POST', signal,
    headers: {
      Accept: 'text/event-stream',
      'Content-Type': 'application/json',
      'X-AQN-CSRF': globalThis.window?.__AQN_TOKEN || '',
    },
    body: JSON.stringify(payload),
  });
  if ([404, 405, 501].includes(response.status)) {
    return post('/api/local-sandbox/chat/dispatch', payload, { signal, timeoutMs: 300_000 });
  }
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const error = new Error(body?.error_code || body?.error || body?.code || 'SANDBOX_CHAT_STREAM_UNAVAILABLE');
    error.code = error.message;
    throw error;
  }
  if (!response.headers.get('content-type')?.startsWith('text/event-stream') || !response.body?.getReader) {
    throw new Error('SANDBOX_CHAT_STREAM_INVALID');
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let pending = '';
  try {
    for (;;) {
      const { value, done } = await reader.read();
      pending += decoder.decode(value, { stream: !done });
      let boundary;
      while ((boundary = /\r?\n\r?\n/.exec(pending))) {
        const frame = pending.slice(0, boundary.index);
        pending = pending.slice(boundary.index + boundary[0].length);
        const data = frame.split(/\r?\n/).filter(line => line.startsWith('data:'))
          .map(line => line.slice(5).trimStart()).join('\n');
        if (!data) continue;
        const event = JSON.parse(data);
        onEvent(event);
        if (event.type === 'final') return event.result;
        if (event.type === 'cancelled') return null;
      }
      if (done) throw new Error('SANDBOX_CHAT_STREAM_INTERRUPTED');
      if (pending.length > 2_000_000) throw new Error('SANDBOX_CHAT_STREAM_INVALID');
    }
  } catch (error) {
    if (signal?.aborted) return null;
    throw error;
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

function sandboxStreamTimeline(run) {
  if (!run) return '';
  const doneCount = run.steps.filter((s) => s.ok != null).length;
  const totalCount = run.steps.length;
  const progressText = totalCount ? `（已完成 ${doneCount}/${totalCount} 步）` : '';
  const lines = run.steps.map((step) => {
    const pillClass = step.ok == null ? 'pill-info' : step.ok ? 'pill-positive' : 'pill-warning';
    const status = step.ok == null ? '执行中…' :
      `${step.ok ? '已完成' : '未完成'}${Number.isFinite(step.elapsed_ms) ? ' · ' + step.elapsed_ms + ' ms' : ''}`;
    return `<li><span class="pill ${pillClass}">${esc(status)}</span><span>${esc(step.label)}${step.source ? ' · ' + esc(step.source) : ''}</span></li>`;
  });
  return `<div class="sandbox-stream-card" data-sandbox-stream-card role="status" aria-live="polite">
    <div class="sandbox-stream-head">
      <span class="sandbox-stream-dot" aria-hidden="true"></span>
      <strong>${esc(run.status)}${esc(progressText)}</strong>
      <button type="button" class="btn btn-sm" data-home-act="stop-sandbox-stream">停止生成</button>
    </div>
    ${lines.length ? '<ol class="sandbox-stream-steps">' + lines.join('') + '</ol>' : ''}
  </div>`;
}

function updateSandboxStream(root, run, event) {
  if (activeSandboxStream !== run) return;
  if (event.type === 'dispatch_routed') run.status = '已选择研判流程';
  if (event.type === 'tool_start' && run.steps.length < 48) {
    run.steps.push({ step: event.step, tool: event.tool, label: String(event.label || event.tool || '读取研究证据') });
  }
  if (event.type === 'tool_end') {
    const step = run.steps.find(row => row.step === event.step && row.tool === event.tool && row.ok == null);
    if (step) {
      Object.assign(step, { ok: event.ok === true, elapsed_ms: event.elapsed_ms, source: event.source });
    }
  }
  if (event.type === 'synthesis_start') run.status = '正在综合研判结果…';
  if (event.type === 'cancelled') run.status = '已停止生成';
  const panel = root?.querySelector?.('[data-home-sandbox-stream]');
  if (panel && currentHomeThreads()?.active?.session.id === run.threadId) panel.innerHTML = sandboxStreamTimeline(run);
}

async function sendHomeMessage(root) {
  const state = getState() || {};
  const entered = root?.querySelector?.('[data-home-chat-input="message"]')?.value;
  const typed = String(entered ?? homeChatMessageDraft).trim();
  const sandboxEnabled = isPaperHome() && state?.local_sandbox?.enabled === true;
  if (sandboxEnabled) {
    if (!typed || homeConversationBusy || homePersonalBusy || isSandboxTeamBusy()) return;
    if (HOME_CHAT_SENSITIVE_TEXT.test(typed)) {
      homeChatMessageDraft = '';
      homeChatNotice = {
        kind: 'error', title: '凭据不会进入首页对话',
        text: '本条消息未发送或保存。API Key、token、password 等凭据只能通过模型服务安全设置页 /settings.html 配置。',
      };
      renderHomeActionState(root);
      return;
    }
    const scope = currentHomeThreads(state);
    if (homeThreadSendBlock(scope)) return;
    const threadId = await ensureHomeThread(scope, root);
    if (scope && (!threadId || scope !== currentHomeThreads() || scope.active?.session.id !== threadId)) return;
    homeChatMessageDraft = '';
    const textarea = root?.querySelector?.('#home-chat-message');
    if (textarea) textarea.value = '';
    homeChatNotice = null;
    const run = typeof globalThis.window?.ReadableStream === 'function' && typeof globalThis.window?.TextDecoder === 'function'
      ? { threadId, controller: new AbortController(), status: '正在分派研判…', steps: [] } : null;
    activeSandboxStream = run;
    let result;
    try {
      result = await executeSandboxUnifiedChat({
        root, state, message: typed, threadId, ...getCurrentSandboxChatModel(state),
        onStateChange: () => renderHomeActionState(root),
        transport: run ? payload => streamHomeSandboxChat(payload, {
          signal: run.controller.signal, onEvent: event => updateSandboxStream(root, run, event),
        }).catch(error => {
          if (run.controller.signal.aborted) return null;
          throw error;
        }) : null,
      });
    } finally {
      if (activeSandboxStream === run) activeSandboxStream = null;
      if (run?.stopRequested && scope === currentHomeThreads() && scope?.active?.session.id === threadId) {
        homeChatNotice = { kind: 'info', title: '已停止生成', text: '可继续发送新的研判消息。' };
      }
      renderHomeActionState(root);
    }
    if (scope && scope === currentHomeThreads() && scope.active?.session.id === threadId) {
      await readHomeThreadPage(scope, root);
      renderHomeActionState(root);
    }
    return result;
  }
  if (homeWatchlistSaving || paperRoleAskInFlight) return;
  const accountId = syncHomeSourceAccount(state);
  const threadScope = currentHomeThreads(state);
  const threadBlock = homeThreadSendBlock(threadScope);
  if (threadBlock) {
    renderHomeActionState(root);
    return;
  }
  const personal = isPaperHome() && homeRecipient === 'personal';
  const research = homeResearchSidebar;
  if (research && research.scope === threadScope && research.threadId === threadScope.active?.session.id
      && research.view.enabled) return sendHomeLocalResearch(root, typed, research);
  if (isPaperHome() && (homeRecipient === 'control' || personal) && ['确认', '确认执行', '同意'].includes(typed)) {
    homeChatNotice = {kind:'info', title:'本条文字没有执行操作',
      text:'如有待处理的变更，请核对相应差异或服务端回执，使用该项旁的确认按钮。'};
    homeWatchlistNotice = homeChatNotice.text;
    renderHomeActionState(root);
    return;
  }
  if (isPaperHome() && (homeRecipient === 'control' || personal) && ['暂停','暂停新增','暂停模拟','暂停运行','停止模拟'].includes(typed)) {
    const action = typed === '停止模拟' ? 'stop' : 'pause';
    const button = root?.closest?.('.paper-home')?.querySelector(`[data-act="${action}"]:not(:disabled)`)
      || root?.querySelector?.(`[data-act="${action}"]:not(:disabled)`);
    if (button) {
      homeChatMessageDraft = '';
      button.click();
      renderHomeActionState(root);
    }
    else {
      homeWatchlistNotice = '当前账户的运行控制未开放，请查看工作台运行状态。';
      renderHomeActionState(root);
    }
    return;
  }
  if (pendingHomePersonalChat(threadScope)) return sendHomePersonalMessage(root);
  if (isPaperHome() && PAPER_RESEARCH_STRATEGIES.has(homeRecipient)) {
    return sendPaperStrategyObservation(root, state, homeRecipient);
  }
  if (isPaperHome() && homeRecipient === 'research-round') {
    return askHomeResearch(root);
  }
  if (isPaperHome() && homeRecipient !== 'control' && !personal) {
    const form = root?.querySelector?.('[data-paper-role-ask-form]');
    if (form) await sendPaperResearch(form, homeRecipient);
    return;
  }
  if (!homeConversationBusy && !homePersonalBusy && !homeChatUnknownMessage && !homePendingPreview && !homePendingConfirmation) {
    if (handleHomeWatchlist(root, typed)) return;
    if (handleHomeStrategyChat(root, typed, state)) return;
  }
  if (personal) {
    if (!homeChatModelFor(state)) {
      homePersonalNotice = '请先在对话设置中选择已保存的个人模型。';
    } else if (HOME_ACCOUNT_SETTINGS_HINT.test(typed)) {
      // Leave the draft in the composer. The account controller owns these requests.
      homePersonalNotice = '这条消息涉及账户设置。请选择「总控 · 账户模型」发送。';
    } else {
      return sendHomePersonalMessage(root, typed);
    }
    renderHomeActionState(root);
    return;
  }
  if (!accountId) {
    if (isPaperHome()) {
      homeWatchlistNotice = '帐户尚未就绪。可以先输入「添加自选 600519.SH」。';
      renderHomeActionState(root);
    }
    return;
  }
  if (isPaperHome() && !paperHomeReadAccount(state)) {
    homeChatMessageDraft = '';
    homeChatNotice = {
      kind: 'warning', title: '首次设置尚未完成',
      text: '请先完成首次模拟账户设置并核对当前账户与账本；在此之前不会读取对话历史或发送消息。',
    };
    renderHomeActionState(root);
    return;
  }
  if (homeConversationBusy || paperRoleAskInFlight || homePendingConfirmation || homePendingPreview
      || homeManualConfirmationRecoveryInFlight.has(accountId)) return;
  const retrySnapshot = homeChatUnknownMessage && homeChatRetrySnapshot?.accountId === accountId
      && homeChatRetrySnapshot.message === homeChatUnknownMessage
    ? homeChatRetrySnapshot : null;
  const message = homeChatUnknownMessage ?? String(homeChatMessageDraft || '').trim();
  if (!message) {
    homeChatNotice = { kind: 'warning', title: '消息为空', text: '请输入消息后再发送。' };
    renderHomeActionState(root);
    return;
  }
  if (HOME_CHAT_SENSITIVE_TEXT.test(message)) {
    homeChatMessageDraft = '';
    homeChatNotice = {
      kind: 'error', title: '凭据不会进入首页对话',
      text: '本条消息未发送或保存。API Key、token、password 等凭据只能通过模型服务安全设置页 /settings.html 配置。',
    };
    renderHomeActionState(root);
    return;
  }
  homeChatServerDispatch = null;
  if (!homeChatUnknownMessage) homeChatMessageDraft = message;
  const threadId = await ensureHomeThread(threadScope, root);
  if (threadScope && (!threadId || threadScope !== currentHomeThreads()
      || homeThreadSendBlock(threadScope))) return;
  const contextOptions = isPaperHome() ? {...homeChatContextOptions} : null;
  const includeAccount = contextOptions?.context_mode !== 'message_only';
  const sourceIds = retrySnapshot
    ? [...retrySnapshot.sourceIds]
    : homeChatUnknownMessage || !includeAccount ? [] : homeSourceSelector.selectedIds(accountId);
  const pluginSourceIds = retrySnapshot
    ? [...retrySnapshot.pluginSourceIds]
    : homeChatUnknownMessage || !includeAccount ? [] : homeSourceSelector.selectedPluginIds(accountId);
  const requestSnapshot = retrySnapshot
    || threadChatSnapshot(createHomeChatSourceSnapshot(accountId, message, sourceIds, pluginSourceIds, contextOptions), threadId);
  const body = requestSnapshot.body;
  if (body.thread_id !== threadId) return;
  const intent = homeChatIntent(accountId, threadId);
  const commandKey = retryCommandKey(intent, body);
  const request = {
    accountId,
    message,
    commandKey,
    threadId,
    root,
    snapshot: requestSnapshot,
    sequence: ++homeChatSendSequence,
    controller: new AbortController(),
  };
  activeHomeChatSend = request;
  homeConversationBusy = true;
  homeChatNotice = { kind: 'info', title: '正在处理', text: '等待首页对话返回真实回复；不会执行 Paper 操作。' };
  renderHomeActionState(root);
  try {
    const expectedProposalCommandKey = await homeProposalCommandKey(commandKey);
    if (!homeChatSendIsCurrent(request, root)) return;
    let response;
    let receivedDirectResponse = false;
    try {
      response = await homeChat(message, commandKey, {
        timeoutMs: HOME_REQUEST_TIMEOUT_MS,
        signal: request.controller.signal,
        ...homeChatSourceOptions(requestSnapshot),
        threadId,
      });
      receivedDirectResponse = true;
    } catch (error) {
      if (!isHomeRequestTimeout(error)) throw error;
      if (!homeChatSendIsCurrent(request, root) || request.controller.signal.aborted) return;
      homeChatNotice = {
        kind: 'info', title: '正在核对已保存结果',
        text: '只读取当前账户中原命令和原消息的结果，不会重新调用模型。',
      };
      renderHomeActionState(root);
      response = await readHomeChatResultAfterTimeout(request);
      if (!response) throw error;
    }
    if (isHomeChatRunningUnknownResponse(response)) {
      response = await readHomeChatRunningUnknownResult(request);
      if (!homeChatSendIsCurrent(request, root)) return;
      if (!response || isHomeChatRunningUnknownResponse(response)) {
        homeChatUnknownMessage = message;
        homeChatRetrySnapshot = requestSnapshot;
        homeChatNotice = {
          kind: 'unknown', title: '对话结果尚未确认',
          text: requestSnapshot.sourceIds.length || requestSnapshot.pluginSourceIds.length
            ? '请用同一消息和资料引用重试；消息、来源和命令键均保持不变。'
            : '请使用同一消息重试；重试沿用同一个命令键，不会创建新的会话意图。',
        };
        return;
      }
    }
    if (!homeChatSendIsCurrent(request, root)) return;
    const normalized = validateHomeChatResponse(response, expectedProposalCommandKey);
    completeCommandIntent(intent, body);
    if (normalized.strategyFeedbackRequested) homeStrategyFeedbackOpen = true;
    request.settled = true;
    homeChatUnknownMessage = null;
    homeChatRetrySnapshot = null;
    homeChatMessageDraft = '';
    rememberHomeChatTurn(
      message, response, commandKey, normalized,
      expectedProposalCommandKey.replace('HOME-PREVIEW-', 'HOME-'),
      requestSnapshot.sourceIds,
      requestSnapshot.pluginSourceIds,
    );
    request.serverDispatch = receivedDirectResponse ? normalized.serverTurn : null;
    // Any later turn supersedes a previously loaded recommendation link. Its
    // values remain an editable table draft if the user already loaded them.
    loadedHomeRiskRecommendation = null;
    homeProposalDraft = normalized.valid && normalized.request && response.blockers.length === 0
      ? homeOrderDraftFromRequest(normalized.request) : null;
    homeOrderNotice = null;
    if (threadScope) await readHomeThreadPage(threadScope, root);
    await refreshHomeAfterOrder();
    if (normalized.strategyFeedbackRequested && homeChatSendIsCurrent(request, root)) {
      const latestState=getState()||{};
      const savedMessages=threadScope?.active?.turns || homeConversationMessages(
        homeConversationProjection(latestState),homeConversationAccountId(latestState),
      );
      const savedGoal=homeStrategyFeedbackGoal(savedMessages,homeConversationAccountId(latestState));
      await readHomePaperFeedbackSources(savedGoal || {
        reference:normalized.strategyFeedbackReference,
        text:message.trim(),
        required:true,
      });
    }
  } catch (error) {
    if (!homeChatSendIsCurrent(request, root)) return;
    const code = manualPreviewErrorCode(error);
    if (isDefinitiveHomeChatError(error)) {
      completeCommandIntent(intent, body);
      request.settled = true;
      homeChatUnknownMessage = null;
      homeChatRetrySnapshot = null;
      homeChatNotice = { kind: 'error', title: '对话请求未完成', text: String(code || 'HOME_CHAT_REQUEST_FAILED') };
    } else {
      homeChatUnknownMessage = message;
      homeChatRetrySnapshot = requestSnapshot;
      homeChatNotice = {
        kind: 'unknown', title: '对话结果尚未确认',
        text: requestSnapshot.sourceIds.length || requestSnapshot.pluginSourceIds.length
          ? '请用同一消息和资料引用重试；消息、来源和命令键均保持不变。'
          : '请使用同一消息重试；重试沿用同一个命令键，不会创建新的会话意图。',
      };
    }
    if (!isHomeRequestTimeout(error)) await refreshHomeAfterOrder();
  } finally {
    if (activeHomeChatSend === request) {
      activeHomeChatSend = null;
      homeConversationBusy = false;
      homeChatServerDispatch = request.serverDispatch?.account_id === homeConversationAccountId(getState() || {})
        ? request.serverDispatch : null;
      renderHomeActionState(root);
    }
  }
}

async function runHomeManualPreview(root, { retry = false } = {}) {
  const scope = currentHomeScope();
  if (!scope.accountId) return;
  if (homeConversationBusy || homePendingConfirmation || homeChatUnknownMessage
      || homeManualConfirmationRecoveryInFlight.has(scope.accountId)) return;
  let pending = retry || homePendingPreview ? homePendingPreview : null;
  if (retry && !pending) return;
  homeConversationBusy = true;
  try {
    if (!pending) {
      const initialState = getState() || {};
      const identity = homePreviewRequestFromDraft(root, initialState);
      if (!identity.sameAsSource) {
        homeOrderNotice = {
          kind: 'info', title: '正在登记编辑后的草稿',
          text: '先将编辑条款作为新的、可追溯对话草稿保存，再请求原订单所有者预览。',
        };
        renderHomeActionState(root);
        const updatedProposal = await reissueHomeProposalForEditedTerms(root, identity);
        if (!homeScopeIsCurrent(scope)) return;
        if (!updatedProposal) return;
      }
      const currentState = getState() || initialState;
      const sourceRequest = homeProposalDraft?.sourceRequest;
      if (!sourceRequest || !homeContextStillCurrent(currentState, sourceRequest, identity.contextIdentity)) {
        if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
        homeOrderNotice = {
          kind: 'warning', title: '订单上下文已变化',
          text: '账户、账本版本、配置或生效参数已变化；没有请求订单预览。请重新发送明确指令。',
        };
        return;
      }
      pending = {
        body: identity.body,
        commandKey: sourceRequest.command_key,
        contextIdentity: identity.contextIdentity,
        request: { ...identity.body, command_key: sourceRequest.command_key },
      };
      homePendingPreview = pending;
    }
    homeOrderNotice = {
      kind: 'info', title: retry ? '重试原订单预览' : '正在读取原订单预览',
      text: '正在核对数据，可能需要 1 分钟以上，请勿重复提交。',
    };
    renderHomeActionState(root);
    const raw = await previewManualOrder(pending.request, {
      timeoutMs: HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS,
    }).catch(error => {
      if (error?.body?.schema === 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1') return error.body;
      throw error;
    });
    if (!homeScopeIsCurrent(scope)) return;
    const preview = validateManualOrderPreview(raw, pending.request);
    if (preview.status === 'UNKNOWN') {
      homePendingPreview = pending;
      homeOrderNotice = { kind: 'unknown', title: '预览结果尚未确认', text: '请用同一请求重试预览；未确认前不会打开确认或执行订单。' };
      return;
    }
    if (preview.status !== 'PREVIEW_READY') {
      releaseHomePreviewIntent(pending, { advance: true });
      const frozenDetails = pending.request.operation === 'CLOSE_AVAILABLE'
        && preview.account_id === pending.request.account_id
        && preview.ledger_version === pending.request.expected_ledger_version
        && preview.operation === 'CLOSE_AVAILABLE' && Array.isArray(preview.impact?.items)
        ? `\n${manualOrderPreviewSummaryText(preview)}` : '';
      homeOrderNotice = {
        kind: 'warning', title: '原订单所有者未提供可确认预览',
        text: dailyListingNoticeText(preview.error_code, `${preview.error_code || `MANUAL_ORDER_PREVIEW_${preview.status}`}${frozenDetails}`),
        status: preview.status,
      };
      return;
    }
    homePendingPreview = null;
    const stateBeforeDialog = getState() || {};
    if (!homeContextStillCurrent(stateBeforeDialog, pending.body, pending.contextIdentity)
      || !homePreviewIsCurrent(preview)) {
      releaseHomePreviewIntent(pending, { advance: true });
      homeOrderNotice = {
        kind: 'warning', title: '预览已失效',
        text: !homePreviewIsCurrent(preview)
          ? '预览已经过期或有效期不可识别。请重新请求并核对新预览。'
          : '账户、账本版本、配置或生效参数已变化。请重新请求并核对新预览。',
        status: 'STALE',
      };
      return;
    }
    const accepted = await requestManualOrderPreviewConfirmation(preview, pending.commandKey);
    if (!homeScopeIsCurrent(scope)) return;
    if (!accepted) {
      releaseHomePreviewIntent(pending, { advance: true });
      homeOrderNotice = { kind: 'info', title: '已返回草稿', text: '你没有确认本次操作；原订单所有者未收到确认请求。' };
      return;
    }
    const stateAfterDialog = getState() || {};
    if (!homeContextStillCurrent(stateAfterDialog, pending.body, pending.contextIdentity)
      || !homePreviewIsCurrent(preview)) {
      releaseHomePreviewIntent(pending, { advance: true });
      homeOrderNotice = {
        kind: 'warning', title: '确认前状态已变化',
        text: !homePreviewIsCurrent(preview)
          ? '预览在确认前已过期；没有发送确认。请重新请求并核对新预览。'
          : '账户、账本版本、配置或生效参数已变化；没有发送确认。请重新请求并核对新预览。',
        status: 'STALE',
      };
      return;
    }
    const confirmRequest = createManualOrderConfirmRequest(preview, pending.commandKey);
    homePendingConfirmation = {
      ...pending,
      confirmRequest,
      operation: pending.body.operation,
      preview,
      contextIdentity: pending.contextIdentity,
    };
    await retryHomeConfirmation(root, false, true);
  } catch (error) {
    if (!homeScopeIsCurrent(scope)) return;
    const code = manualPreviewErrorCode(error);
    if (pending && isDefinitiveManualPreviewError(error)) {
      releaseHomePreviewIntent(pending, { advance: true });
      homeOrderNotice = { kind: 'warning', title: '原订单所有者拒绝预览', text: dailyListingNoticeText(code, String(code || 'MANUAL_ORDER_PREVIEW_REJECTED')) };
    } else if (homePendingConfirmation) {
      homeOrderNotice = homeUnknownConfirmationNotice();
    } else if (pending) {
      homePendingPreview = pending;
      homeOrderNotice = { kind: 'unknown', title: '预览结果尚未确认', text: '请用同一请求重试预览；未确认前不会打开确认或执行订单。' };
    } else {
      homeOrderNotice = { kind: 'warning', title: '无法读取订单预览', text: dailyListingNoticeText(code || error?.message, error?.message || String(error)) };
    }
    if (!isHomeRequestTimeout(error)) await refreshHomeAfterOrder();
  } finally {
    if (homeScopeIsCurrent(scope)) {
      homeConversationBusy = false;
      renderHomeActionState(root);
    }
  }
}

async function retryHomeConfirmation(root, retry = true, alreadyBusy = false) {
  const scope = currentHomeScope();
  if (!scope.accountId) return;
  const pending = homePendingConfirmation;
  if (!pending || homeManualConfirmationRecoveryInFlight.has(scope.accountId)
      || homeOrderNotice?.manualRecovery?.canRetry === false
      || (homeConversationBusy && !alreadyBusy)) return;
  if (pending.body.account_id !== scope.accountId
      || pending.confirmRequest?.expected_account_id !== scope.accountId) return;
  homeConversationBusy = true;
  homeOrderNotice = {
    kind: 'info', title: retry ? '重试原订单确认' : '正在发送确认',
    text: '正在确认委托，可能需要 1 分钟以上，请勿重复提交。',
  };
  renderHomeActionState(root);
  try {
    const raw = await confirmManualOrderPreview(pending.confirmRequest, {
      timeoutMs: HOME_MANUAL_OWNER_REQUEST_TIMEOUT_MS,
    }).catch(error => {
      if (error?.body?.schema === 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1') return error.body;
      throw error;
    });
    if (!homeScopeIsCurrent(scope)) return;
    const response = validateManualOrderConfirm(raw, pending.confirmRequest, pending.operation);
    await applyHomeConfirmationResult(root, pending, response);
  } catch (error) {
    if (!homeScopeIsCurrent(scope)) return;
    if (isDefinitiveManualPreviewError(error)) {
      releaseHomePreviewIntent(pending);
      homePendingConfirmation = null;
      if (homeProposalDraft) homeProposalDraft.requireFreshProposal = true;
      homeOrderNotice = {
        kind: 'warning', title: '原订单所有者拒绝确认',
        text: dailyListingNoticeText(manualPreviewErrorCode(error), String(manualPreviewErrorCode(error) || 'MANUAL_ORDER_PREVIEW_CONFIRM_REJECTED')),
      };
      await refreshHomeAfterOrder();
    } else {
      homeOrderNotice = homeUnknownConfirmationNotice();
    }
  } finally {
    if (homeScopeIsCurrent(scope)) {
      homeConversationBusy = false;
      renderHomeActionState(root);
    }
  }
}

function discardHomeDraft(root) {
  if (homePendingPreview || homePendingConfirmation) return;
  homeProposalDraft = null;
  homeOrderNotice = { kind: 'info', title: '草稿已丢弃', text: '没有请求预览或执行 Paper 操作。' };
  renderHomeActionState(root);
}

function loadHomeOptimizationRecommendation(_root, trigger) {
  const state = getState() || {};
  const requestId = trigger?.getAttribute?.('data-home-recommendation-request-id') || '';
  if (!requestId) throw new Error('找不到首页建议的已保存来源消息。');
  const messages = homeConversationMessages(homeConversationProjection(state),homeConversationAccountId(state));
  const row = messages.find(message => message.request_id === requestId);
  const stored = row?.evidence?.home_conversation?.response?.optimization_recommendation;
  const fallback = homeChatTurnFallback?.requestId && `${homeChatTurnFallback.requestId}:assistant` === requestId
    ? homeChatTurnFallback.optimizationRecommendation : null;
  const recommendation = stored ?? fallback;
  if (!validHomeOptimizationRecommendation(recommendation)) {
    throw new Error('首页建议结构无效或已失效，请重新读取对话。');
  }
  if (recommendation.account_id !== homeAccountId(state)) {
    throw new Error('首页建议属于其他账户，不能跨账户载入。');
  }
  const currentDigest = homeConfigurationDigest(state);
  if (typeof currentDigest !== 'string' || recommendation.source_context.configuration_digest !== currentDigest) {
    throw new Error('首页建议所依据的账户配置版本已变化或不可核对，请重新讨论。');
  }
  try {
    sessionStorage.setItem(
      `aqn:home-optimization-recommendation:${encodeURIComponent(recommendation.account_id)}`,
      JSON.stringify(recommendation),
    );
  } catch {
    throw new Error('浏览器无法暂存首页建议，请检查会话存储后重试。');
  }
  if (typeof window.aqnTerminal?.go === 'function') window.aqnTerminal.go('strategy');
  else window.location.hash = '#/strategy';
  return { status: 'LOADED_FOR_USER_REVIEW' };
}

async function loadHomeRiskRecommendation(root, trigger) {
  const scope = currentHomeScope();
  try {
    const state = getState() || {};
    const requestId = trigger?.getAttribute?.('data-home-risk-recommendation-request-id') || '';
    if (!requestId) throw new Error('找不到风控建议的已保存来源消息。');
    const messages = homeConversationMessages(homeConversationProjection(state),homeConversationAccountId(state));
    let row = messages.find(message => (message.request_id || message.message_id) === requestId);
    if (!row && homeChatTurnFallback?.requestId
        && `${homeChatTurnFallback.requestId}:assistant` === requestId) {
      row = {
        request_id: requestId,
        sender_type: 'AGENT',
        evidence: { home_conversation: { response: {
          risk_recommendation: homeChatTurnFallback.riskRecommendation,
        } } },
      };
      messages.push(row);
    }
    const recommendation = row?.evidence?.home_conversation?.response?.risk_recommendation
      ?? row?.risk_recommendation;
    if (!validHomeRiskRecommendation(recommendation)) {
      throw new Error('风控建议结构无效或已失效，请重新读取对话。');
    }
    if (!homeRiskRecommendationIsCurrentMessage(row, messages)) {
      throw new Error('后续对话已更新；请基于当前话题重新讨论风控建议。');
    }
    if (recommendation.status !== 'READY_TO_LOAD') {
      throw new Error('这条建议仍有澄清项；请先在对话中补齐规则与单位。');
    }
    if (recommendation.account_id !== homeAccountId(state)) {
      throw new Error('首页风控建议属于其他账户，不能跨账户载入。');
    }
    if (homeRiskRecommendationConsumed(recommendation.account_id, recommendation.recommendation_id)) {
      throw new Error('这条建议已用于一次本人确认；请重新讨论后再载入。');
    }
    const host = root?.querySelector?.('[data-home-risk-details]');
    if (!host) throw new Error('当前首页未装载可编辑风险表，请先打开已启动的 Paper 风控工作区。');

    await reloadRiskPolicy({ strict: true });
    const currentState = getState() || state;
    const accountId = homeAccountId(currentState);
    const source = recommendation.source_context;
    const policy = riskPolicyCache?.policy;
    if (!accountId || accountId !== recommendation.account_id || riskAccountId(host) !== accountId) {
      throw new Error('当前 Paper 账户已变化；这条建议不能跨账户载入。');
    }
    if (Number(riskPolicyCache?.risk_policy_version) !== source.risk_policy_version
        || !policy || typeof policy !== 'object') {
      throw new Error('活动风控版本已变化或不可读取；请在当前版本重新讨论。');
    }
    const policyDigest = await homeRiskPolicyDigest(policy);
    if (!homeScopeIsCurrent(scope)) return;
    if (policyDigest !== source.policy_digest) {
      throw new Error('当前风控策略摘要已变化；旧建议已失效，请重新讨论。');
    }
    const pendingDigest = riskPolicyCache?.activation?.pending?.candidate_digest ?? null;
    if (pendingDigest !== source.pending_candidate_digest) {
      throw new Error('待生效风控状态已变化；旧建议已失效，请重新讨论。');
    }
    if (homeRiskDailyLossBasis(policy) !== source.daily_loss_basis) {
      throw new Error('当日亏损口径已变化；请重新讨论并核对当前口径。');
    }
    const mapped = recommendation.rules.map(item => {
      const input = host.querySelector(`[data-risk-field="${item.key}"]`);
      const spec = riskRecommendationRuleSpecs[item.key];
      const toggle = spec?.optional ? host.querySelector(`[data-risk-switch="${item.key}"]`) : null;
      if (!input || (spec?.optional && !toggle)) throw new Error(`风险表缺少 ${item.rule} 编辑项。`);
      const inputValue = item.value === null ? null
        : item.unit === 'PERCENT' ? percentPointsToRiskFraction(item.value)
          : String(item.value);
      return { item, input, toggle, inputValue };
    });
    host.setAttribute('open', '');
    host.open = true;
    renderRiskSidebarContent(host);
    // Re-query after the sidebar renderer replaces its controls.
    const controls = mapped.map(({ item }) => {
      const input = host.querySelector(`[data-risk-field="${item.key}"]`);
      const toggle = riskRecommendationRuleSpecs[item.key].optional
        ? host.querySelector(`[data-risk-switch="${item.key}"]`) : null;
      if (!input || (riskRecommendationRuleSpecs[item.key].optional && !toggle)) {
        throw new Error(`风险表缺少 ${item.rule} 编辑项。`);
      }
      return { item, input, toggle };
    });
    for (const { item, input, toggle } of controls) {
      if (item.value !== null) input.value = item.unit === 'PERCENT'
        ? percentPointsToRiskFraction(item.value) : String(item.value);
      if (toggle) toggle.checked = item.enabled === true;
    }
    riskPreviewCache = null;
    const previewHost = host.querySelector('[data-risk-preview]');
    if (previewHost) previewHost.replaceChildren();
    loadedHomeRiskRecommendation = {
      recommendationId: recommendation.recommendation_id,
      accountId,
      riskPolicyVersion: source.risk_policy_version,
      edited: false,
    };
    homeChatNotice = {
      kind: 'success', title: '已载入风控表草稿',
      text: '条目已填入原风险表，仍需你编辑核对、重新读取服务端差异预览，再单独本人确认。',
    };
    renderHomeActionState(root);
    return { status: 'LOADED_FOR_USER_REVIEW' };
  } catch (error) {
    homeChatNotice = {
      kind: 'warning', title: '风控建议未载入', text: error?.message || 'HOME_RISK_RECOMMENDATION_LOAD_FAILED',
    };
    renderHomeActionState(root);
    return { status: 'REFUSED' };
  }
}

async function toggleHomeSourceSelector(root) {
  const accountId = syncHomeSourceAccount(getState() || {});
  const pending = homeSourceSelector.toggle(accountId);
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

async function retryHomeSourcePage(root) {
  const pending = homeSourceSelector.retry();
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

async function nextHomeSourcePage(root) {
  const pending = homeSourceSelector.next();
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

function previousHomeSourcePage(root) {
  homeSourceSelector.previous();
  renderHomeActionState(root);
}

async function loadHomePluginSources(root) {
  const pending = homeSourceSelector.loadPluginSources();
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

async function retryHomePluginSourcePage(root) {
  const pending = homeSourceSelector.retryPlugin();
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

async function nextHomePluginSourcePage(root) {
  const pending = homeSourceSelector.nextPlugin();
  renderHomeActionState(root);
  await pending;
  renderHomeActionState(root);
}

function previousHomePluginSourcePage(root) {
  homeSourceSelector.previousPlugin();
  renderHomeActionState(root);
}

function toggleHomeSourceSelection(root, trigger) {
  if (homeConversationBusy || homeChatUnknownMessage || homePendingConfirmation || homePendingPreview) return;
  const sourceId = trigger?.getAttribute?.('data-home-source-id');
  const sourceKind = trigger?.getAttribute?.('data-home-source-kind') || 'mcp';
  homeSourceSelector.toggleSelection(sourceId, sourceKind);
  renderHomeActionState(root);
}

// ---- 首页「问研究」：主控输入 → 研究管线 ----
// 这条产品路径上唯一可达的多角色管线是 research_now，投影落在
// application.research_team.limited_analysis。/api/workbench/research 需要
// research_eligible 快照，还要一个该 DTO 从不提供的 expires_at，因此只在快照
// 确实同时带这两项时才走 research()，其余情况如实走 research_now。
const HOME_RESEARCH_ROLES = [
  ['market_analyst', '行情分析'],
  ['fundamental_analyst', '基本面分析'],
  ['news_announcement_analyst', '新闻公告分析'],
  ['counter_reviewer', '反证审查'],
  ['synthesizer', '组合汇总'],
];
const HOME_RESEARCH_CONTEXT_TEXT = new Map([
  ['SNAPSHOT_BOUND', '基于本轮快照'],
  ['HISTORICAL_PARTIAL', '历史资料不完整'],
  ['VALIDATION_FAILED', '证据校验未通过'],
  ['UNVERIFIED', '证据未经核验'],
]);
const HOME_RESEARCH_DIRECTION = new Map([
  ['BUY', { label: '看多买入', tone: 'ok' }],
  ['ADD', { label: '加仓', tone: 'ok' }],
  ['HOLD', { label: '持有观望', tone: 'idle' }],
  ['REDUCE', { label: '减仓', tone: 'warn' }],
  ['EXIT', { label: '清仓', tone: 'warn' }],
  ['ABSTAIN', { label: '本轮不下结论（证据不足）', tone: 'idle' }],
]);
const HOME_RESEARCH_ROLE_STATUS = new Map([
  ['OK', '已完成'],
  ['TIMEOUT', '超时未返回'],
  ['SKIPPED', '未执行'],
  ['FAILED', '失败'],
]);
const HOME_RESEARCH_INPUT_KIND = new Map([
  ['daily_bars', '日线行情'],
  ['MARKET', '日线行情'],
  ['fundamentals', '财务数据'],
  ['FINANCIAL', '财务数据'],
  ['announcements', '公告'],
  ['NEWS_ANNOUNCEMENT', '新闻公告'],
  ['news', '新闻'],
  ['filings', '披露文件'],
  ['quotes', '实时行情'],
  ['account', '账户资料'],
  ['ACCOUNT_SUMMARY', '账户汇总'],
  ['positions', '持仓'],
]);
const HOME_RESEARCH_INPUT_STATUS = new Map([
  ['NOT_QUALIFIED', '未通过资格核验'],
  ['NOT_PROVIDED', '未提供'],
  ['UNAVAILABLE', '不可用'],
  ['AVAILABLE', '可用'],
]);
// 后端把「程序兜底句」连同原始码一起放进 decisions。这些是产品自己的固定文案，
// 统一翻成人话；翻不出来的英文一律只留在「技术详情」，不漏到正文。
const HOME_RESEARCH_SENTENCE = new Map([
  ['the synthesizer did not return a usable decision; no conclusion was inferred',
    '汇总角色没有给出可用的结论，本轮没有推断结论。'],
  ['no decision was taken; rerun when the missing roles and inputs exist',
    '本轮没有作出决策；补齐缺失的角色与数据后再跑一轮。'],
  ['synthesis did not execute in this run', '汇总这一步本轮没有跑起来。'],
  ['not executed: this run stopped before this role', '这一轮在轮到它之前就结束了，没有执行。'],
]);
const HOME_RESEARCH_CODE_TEXT = new Map([
  ['LIMITED_ANALYSIS_OUTPUT_INVALID', '模型没按格式回答（输出不符合要求）'],
  ['LIMITED_ANALYSIS_DECISION_EVIDENCE_REF_UNKNOWN', '结论引用了不存在的证据编号，本轮判废'],
  ['FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED', '财务数据的使用权还没核验'],
  ['MINUTE_OBSERVATION_NOT_DAILY', '只有分钟级观察，不是日线'],
  ['COVERAGE_GAP', '没有可用的公告或新闻覆盖'],
  ['ACCOUNT_STATE_ONLY_NOT_MARKET_VALUATION', '只有账户状态，没有市值估值'],
  ['SNAPSHOT_MODEL_INPUT_DAILY_CAPTURE_AFTER_CUTOFF', '日线快照在截点之后才抓到'],
  ['NO_TRADING_OR_HOLD_QUALIFICATION', '不具备交易或持有资格'],
  ['NOT_EXECUTION_QUALIFIED', '不具备执行资格'],
  ['LIMITED_ANALYSIS_ONLY', '只做有限分析'],
  ['NOT_FULL_RESEARCH', '不是完整研究'],
  ['MODEL_ROLE_TIMEOUT', '角色超时没有返回'],
]);
const HOME_RESEARCH_HAN = /[\u3400-\u9fff]/;

function homeResearchCodeText(code) {
  const key = String(code || '').trim();
  if (!key) return '';
  return HOME_RESEARCH_CODE_TEXT.get(key) || HOME_RESEARCH_CODE_TEXT.get(key.toUpperCase()) || '';
}

// 返回 {label, raw}：label 是给人看的中文，raw 是原始英文/代码，只进技术详情。
// 没有中文可说的英文句子返回 label=''，由调用方决定怎么兜底，绝不直接上屏。
function homeResearchSentence(value) {
  const text = typeof value === 'string' ? value.trim() : '';
  if (!text) return null;
  const mapped = HOME_RESEARCH_SENTENCE.get(text.toLowerCase());
  if (mapped) return { label: mapped, raw: text };
  const notExecuted = /^not executed:\s*([A-Za-z_]+)$/.exec(text);
  if (notExecuted) {
    const reason = homeResearchCodeText(notExecuted[1]);
    return { label: reason ? `没有执行：${reason}` : '没有执行。', raw: text };
  }
  if (HOME_RESEARCH_HAN.test(text)) return { label: text, raw: '' };
  return { label: '', raw: text };
}
let homeResearchRun = { status: 'idle' };
const homeResearchRequestsInFlight = new Set();
const lastHomeResearchActivation = new Map();
const HOME_RESEARCH_ACTIVATION_WINDOW_MS = 500;
let homeResearchTicker = null;

function homeResearchClockText(value) {
  const at = new Date(String(value || ''));
  if (Number.isNaN(at.getTime())) return '';
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(at.getHours())}:${pad(at.getMinutes())}`;
}

function homeResearchReasonLine(code, nextRunAt) {
  const value = typeof code === 'string' ? code : '';
  if (!value) return '这次没有拿到研究结果，下面技术详情里有可核对的回执。';
  if (value === 'ROUND_COOLDOWN_ACTIVE') {
    const clock = homeResearchClockText(nextRunAt);
    return clock
      ? `刚跑过一轮，${clock} 后可再问。`
      : '刚跑过一轮，还在冷却；过一会儿再问一次。';
  }
  if (value === 'LIMITED_ANALYSIS_RUNNING') return '正在研究，请稍候：上一轮还没结束，结束后结果会出现在这里。';
  if (value === 'LIMITED_ANALYSIS_PENDING' || value === 'PENDING_TICK') {
    return '已排队，下一次调度就开始研究；本地模型较慢，通常 3–5 分钟。';
  }
  if (/^(?:MODEL_|GRAPH_LOCAL_CAPABILITY_NOT_READY$)/.test(value)) {
    return '模型还没就绪，这一轮没能跑起来。到「设置 · 模型服务」核对本账户选用的服务与模型。';
  }
  if (/^(?:REAL_DATA_NOT_READY|PAPER_DAILY_SOURCE_RIGHTS_NOT_READY|GRAPH_RESEARCH_SNAPSHOT_NOT_FOUND|GRAPH_SNAPSHOT_NOT_RESEARCH_ELIGIBLE)/.test(value)) {
    return '行情数据还不够：先在上方「本图表数据源」选一个可读来源，再问一次。';
  }
  if (/CLOCK_NOT_READY$/.test(value)) return '本机时间还没有可信样本，模拟盘暂时不能开工。';
  if (/^(?:RISK_GATE_NOT_READY$|PAPER_POLICY_NOT_READY$|RISK_)/.test(value)) {
    return '风控策略还没确认，研究暂时不能开工。';
  }
  if (/^(?:PAPER_APPLICATION_NOT_READY$|PAPER_APPLICATION_CLOSED$|RESEARCH_NOW_NOT_RUNNING$|PAPER_HOST_RECOVERY_REQUIRED$)/.test(value)) {
    return '模拟盘还没启动，先完成首次启动再问研究。';
  }
  if (/^(?:RESEARCH_NOW_REQUEST_INVALID$|GRAPH_RESEARCH_)/.test(value)) {
    return '这次研究请求没有拿到可核对回执，页面不会自动重试。';
  }
  if (/^(?:DAILY_OBSERVATION_|OBSERVATION_)/.test(value)) {
    return '这一轮的观察数据还没就绪，没能形成结论；可以在「行情观察」里选一个可读来源，或点「用内置源看日线」再问一次。';
  }
  return '这次没有拿到研究结果，下面技术详情里有可核对的回执。';
}

function homeResearchSymbols(state) {
  const pool = [...chartWatchlist(), ...symbolsFor(state || {})]
    .map(publicChartSymbol).filter(Boolean);
  return [...new Set(pool)];
}

function homeResearchSymbol(state, question) {
  const pool = homeResearchSymbols(state);
  const text = String(question || '');
  for (const match of text.matchAll(/(\d{6})(?:\s*\.\s*(SH|SZ|BJ))?/gi)) {
    const code = match[1];
    const direct = match[2] ? publicChartSymbol(`${code}.${match[2].toUpperCase()}`) : '';
    if (direct && pool.includes(direct)) return direct;
    const hit = pool.find(item => item.startsWith(code));
    if (hit) return hit;
  }
  return publicChartSymbol(selectedSymbol) || pool[0] || '';
}

function homeResearchEligibleSnapshot(state, symbol) {
  const snapshots = Array.isArray(state?.snapshots) ? state.snapshots : [];
  return snapshots.find(snapshot => snapshot?.research_eligible === true
    && typeof snapshot.snapshot_id === 'string' && snapshot.snapshot_id
    && typeof snapshot.expires_at === 'string' && snapshot.expires_at
    && (!Array.isArray(snapshot.instruments) || snapshot.instruments.map(String).includes(symbol))) || null;
}

// 研究结论是持久化的：后端重启后会把它从调度器检查点恢复回
// research_team.limited_analysis（restored_from_checkpoint=true）。首页第一帧就该
// 把它显示出来，而不是让人再花 1–3 分钟重跑一轮。
function homeResearchPersisted(state) {
  const limited = state?.application?.research_team?.limited_analysis;
  if (!isHomeRecord(limited)) return null;
  const name = String(limited.state || '');
  const hasOutcome = homeResearchDecisions(limited).length > 0
    || name === 'COMPLETED' || name === 'PARTIAL';
  if (hasOutcome) return { kind: 'outcome', limited };
  const status = String(limited.status || '');
  if (status === 'NOT_READY' || status === 'INTERRUPTED'
      || limited.reason_code || limited.error_code) {
    return { kind: 'not-ready', limited };
  }
  return null;
}

// 真实回执里没有「完成时间」时不要编一个：只有拿到时间字段才报时间，
// 否则如实说这是保存下来的结果。返回的 kind 区分「这一轮跑的时间」和「数据截至的时间」。
function homeResearchPersistedTime(limited) {
  const runAt = [limited?.completed_at, limited?.finished_at, limited?.checked_at, limited?.observed_at]
    .find(value => typeof value === 'string' && value.trim());
  const cutoff = [limited?.source_summary?.knowledge_cutoff, limited?.research_scope?.knowledge_cutoff]
    .find(value => typeof value === 'string' && value.trim());
  const raw = runAt || cutoff;
  if (!raw) return { text: '', kind: '' };
  const at = new Date(raw);
  if (Number.isNaN(at.getTime())) return { text: '', kind: '' };
  const text = `${String(at.getHours()).padStart(2, '0')}:${String(at.getMinutes()).padStart(2, '0')}`;
  return { text, kind: runAt ? 'run' : 'cutoff' };
}

function renderHomeResearchPersisted(state, persisted) {
  const limited = persisted.limited;
  if (persisted.kind === 'not-ready') {
    const code = String(limited.reason_code || limited.error_code || '');
    const interrupted = String(limited.status || '') === 'INTERRUPTED';
    const title = interrupted ? '上一轮研究中断了' : '上一轮研究没跑成';
    return `<section class="home-research-run" data-home-research-run data-state="restored-empty" aria-label="最近一轮研究未完成" aria-live="polite">
      <div class="home-research-run-head"><span class="home-research-pill" data-tone="warn">${esc(title)}</span>${limited.restored_from_checkpoint ? '<span class="field-hint">这是最近一轮保存下来的状态</span>' : ''}</div>
      <p class="home-research-conclusion" role="status">${esc(homeResearchReasonLine(code))}</p>
      <p class="field-hint">重新问一次即可再跑一轮；本地模型较慢，通常 3–5 分钟。</p>
      <details class="home-research-details"><summary>技术详情</summary><pre class="home-research-technical">${esc([
        `状态：${limited.status || 'NOT_READY'}`,
        `原因代码：${code || '（无）'}`,
        limited.run_id ? `运行 ID：${limited.run_id}` : '',
        limited.restored_from_checkpoint ? '来源：调度器检查点恢复（restored_from_checkpoint=true）' : '',
      ].filter(Boolean).join('\n'))}</pre></details>
    </section>`;
  }
  const decision = homeResearchDecisions(limited)[0] || null;
  const symbol = decision ? homeResearchInstrumentLabel(decision.instrument) : '';
  const time = homeResearchPersistedTime(limited);
  const timeNote = time.text
    ? (time.kind === 'cutoff' ? `（数据截至 ${time.text}）` : `（${time.text}）`)
    : '';
  const chips = homeResearchRoleChipsMarkup(limited);
  const gaps = homeResearchGapMarkup(limited);
  const partial = limited?.state === 'PARTIAL' || gaps.summary.failed.length > 0 || gaps.summary.skipped.length > 0;
  const contextText = HOME_RESEARCH_CONTEXT_TEXT.get(limited?.analysis_context_status) || '';
  const augmented = {
    ...(state || {}),
    application: {
      ...((state || {}).application || {}),
      research_team: { ...(((state || {}).application || {}).research_team || {}), limited_analysis: limited },
    },
  };
  return `<section class="home-research-run" data-home-research-run data-state="restored" aria-label="最近一轮研究结果" aria-live="polite">
    <div class="home-research-run-head"><span class="home-research-pill" data-tone="${partial ? 'warn' : 'ok'}">${partial ? '最近一轮（局部）' : '最近一轮结果'}</span>${symbol ? `<strong>${esc(symbol)}</strong>` : ''}<span class="field-hint" data-home-research-restored-hint>这是最近一轮的结果${esc(timeNote)}，重启后仍在；不是刚跑的。</span></div>
    ${gaps.notice}
    ${homeResearchDecisionBlock(limited)}
    ${!decision && homeResearchConclusion(limited).text ? `<div class="home-research-conclusion-block"><span class="eyebrow">结论</span><p class="home-research-conclusion">${esc(homeResearchConclusion(limited).text)}</p></div>` : ''}
    <ul class="home-research-roles" aria-label="${HOME_RESEARCH_ROLES.length} 个研究角色">${chips}</ul>
    ${gaps.unexecutedLine}
    <p class="field-hint">${esc(contextText ? `${contextText}。` : '')}边界：只做分析，不生成订单（trade_eligible=false、hold_eligible=false）。</p>
    <details class="home-research-details"><summary>逐角色记录与来源</summary>${renderResearchFollowup(augmented)}</details>
    <details class="home-research-details"><summary>技术详情</summary><pre class="home-research-technical">${esc([
      `回执状态：${limited?.status || 'LIMITED_ANALYSIS'}`,
      limited?.run_id ? `运行 ID：${limited.run_id}` : '',
      limited?.state ? `运行状态：${limited.state}` : '',
      limited?.analysis_context_status ? `证据范围：${limited.analysis_context_status}` : '',
      limited?.error_code ? `错误码：${limited.error_code}` : '',
      ...homeResearchRoleViews(limited).filter(item => item.error_code).map(item => `${item.role_id}：${item.error_code}`),
      limited?.restored_from_checkpoint ? '来源：调度器检查点恢复（restored_from_checkpoint=true）' : '',
    ].filter(Boolean).join('\n'))}</pre></details>
  </section>`;
}

function homeResearchRoleViews(limited) {
  const views = [limited?.role_views, limited?.roles].find(list => Array.isArray(list));
  return (views || []).filter(item => isHomeRecord(item));
}

// 角色状态只认 limited.role_views（回退 limited.roles）：跑过但失败的不能写「未执行」。
function homeResearchRoleOutcome(limited, roleId) {
  const view = homeResearchRoleViews(limited).find(item => item?.role_id === roleId);
  const row = homeResearchDecisionRoles(limited).find(item => item?.role_id === roleId);
  const status = String(view?.status || row?.status || '').toUpperCase();
  const executedCode = /^not executed:\s*([A-Za-z_]+)/.exec(String(row?.conclusion || ''))?.[1] || '';
  const code = String(view?.error_code || row?.error_code || executedCode || '').trim();
  const reason = homeResearchCodeText(code);
  if (status === 'FAILED') {
    return { kind: 'failed', label: '失败', tone: 'bad', reason: reason || '没有拿到可用输出', code };
  }
  if (status === 'TIMEOUT') {
    return { kind: 'timeout', label: '超时', tone: 'timeout', reason: reason || '到时间还没返回', code };
  }
  if (status === 'OK' || status === 'LIMITED_ANALYSIS' || status === 'COMPLETED' || status === 'SUCCEEDED') {
    return { kind: 'ok', label: '成功', tone: 'ok', reason: '', code };
  }
  if (status === 'SKIPPED') return { kind: 'skipped', label: '未执行', tone: 'idle', reason: '', code };
  // 后端把没跑的角色单独列在 unexecuted_roles；没有 role_views 也没有这个标记，
  // 同样只能算没跑（不能凭空说成功）。
  const unexecuted = Array.isArray(limited?.unexecuted_roles) ? limited.unexecuted_roles : [];
  if (unexecuted.map(String).includes(roleId)) {
    return { kind: 'skipped', label: '未执行', tone: 'idle', reason: '', code };
  }
  return { kind: 'skipped', label: '未执行', tone: 'idle', reason: '', code };
}

// 「失败 / 超时」与「未执行」分开计数：这是产品真实缺口，不能一律说成没跑。
function homeResearchIncompleteSummary(limited) {
  const failed = [];
  const skipped = [];
  HOME_RESEARCH_ROLES.forEach(([id, label]) => {
    const outcome = homeResearchRoleOutcome(limited, id);
    if (outcome.kind === 'failed' || outcome.kind === 'timeout') failed.push({ ...outcome, id, label });
    else if (outcome.kind === 'skipped') skipped.push({ id, label });
  });
  return { failed, skipped };
}

// 五个角色片：失败(bad) / 超时(timeout) / 成功(ok) / 未执行(idle, 虚线)，右上角如实计数。
function homeResearchRoleChipsMarkup(limited) {
  return HOME_RESEARCH_ROLES.map(([id, label]) => {
    const role = homeResearchRoleOutcome(limited, id);
    const detail = role.reason ? ` title="${esc(role.reason)}"` : '';
    const note = role.reason
      ? `<span>${esc(role.label)}：${esc(role.reason)}</span>`
      : `<span>${esc(role.label)}</span>`;
    return `<li class="home-research-role" data-home-research-role="${esc(id)}" data-tone="${esc(role.tone)}"${detail}>${esc(label)}${note}</li>`;
  }).join('');
}

function homeResearchGapMarkup(limited) {
  const summary = homeResearchIncompleteSummary(limited);
  const parts = [];
  if (summary.failed.length) {
    parts.push(`本轮 ${summary.failed.length} 个角色失败：${summary.failed.map(row => `${row.label}（${row.reason}）`).join('、')}`);
  }
  if (summary.skipped.length) {
    parts.push(`${summary.skipped.length} 个未执行：${summary.skipped.map(row => row.label).join('、')}`);
  }
  const notice = parts.length
    ? `<p class="home-research-gap-notice" data-home-research-partial>${esc(parts.join('；'))}。下面只是已完成或已返回角色的局部结论，不能当成完整研究。</p>`
    : '';
  const unexecuted = Array.isArray(limited?.unexecuted_roles)
    ? limited.unexecuted_roles.filter(id => typeof id === 'string' && id.trim()) : [];
  const unexecutedLine = unexecuted.length
    ? `<p class="field-hint" data-home-research-unexecuted>未执行角色：${esc(unexecuted.map(id => HOME_RESEARCH_ROLES.find(([role]) => role === id)?.[1] || id).join('、'))}</p>`
    : '';
  return { notice, unexecutedLine, summary };
}

// 后端把标的存成产品内部 id（CN.SZ.002023），给人看的必须是 002023.SZ。
function homeResearchInstrumentLabel(value) {
  const text = typeof value === 'string' ? value.trim() : '';
  const match = /^CN\.(SZ|SH|BJ)\.(\d{6})$/.exec(text);
  return match ? `${match[2]}.${match[1]}` : text;
}

function homeResearchDecisions(limited) {
  const list = Array.isArray(limited?.decisions) ? limited.decisions
    : (isHomeRecord(limited?.decision) ? [limited.decision] : []);
  return list.filter(item => isHomeRecord(item));
}

function homeResearchDecisionRoles(limited) {
  const decision = homeResearchDecisions(limited)[0];
  const rows = Array.isArray(decision?.roles) ? decision.roles : [];
  return rows.filter(item => isHomeRecord(item));
}

// 决策记录里的 missing_inputs 是「程序证明的缺口 + 模型自述」拼起来的串。
// 程序句翻成中文，原始英文/代码放进返回的 raw，由调用方收进技术详情。
function homeResearchMissingInput(value) {
  const text = typeof value === 'string' ? value.trim() : '';
  if (!text) return null;
  const role = /^role ([a-z_]+) did not execute \(([A-Z_]+)\)$/.exec(text);
  if (role) {
    const label = HOME_RESEARCH_ROLES.find(([id]) => id === role[1])?.[1] || role[1];
    const status = HOME_RESEARCH_ROLE_STATUS.get(role[2]) || '未执行';
    return { label: `「${label}」没有跑完（${status}）`, raw: text };
  }
  const input = /^([A-Za-z_]+) for (\S+): ([A-Z_]+)(?: \((.*)\))?$/.exec(text);
  if (input) {
    // 真实回执里 kind 是大写（MARKET / FINANCIAL / NEWS_ANNOUNCEMENT），小写别名也认。
    const kind = HOME_RESEARCH_INPUT_KIND.get(input[1])
      || HOME_RESEARCH_INPUT_KIND.get(String(input[1]).toUpperCase()) || '数据';
    const status = HOME_RESEARCH_INPUT_STATUS.get(input[3]) || '不可用';
    const reason = homeResearchCodeText(input[4] || '');
    const because = reason ? `：${reason}` : '';
    return { label: `${kind}缺失（${homeResearchInstrumentLabel(input[2])} · ${status}）${because}`, raw: text };
  }
  return homeResearchSentence(text);
}

// 技术详情里允许出现原始记录，但产品内部 id 一律还原成行情代码再上屏。
function homeResearchRawText(value) {
  return String(value || '').replace(/CN\.(SZ|SH|BJ)\.(\d{6})/g, (_, market, code) => `${code}.${market}`);
}

function homeResearchEvidenceRow(item, index) {
  if (!isHomeRecord(item)) return '';
  const claim = homeResearchSentence(item.claim);
  const ref = typeof item.ref === 'string' ? item.ref.trim() : '';
  const asOf = typeof item.as_of === 'string' ? item.as_of.trim() : '';
  if (!claim?.label && !ref && !claim?.raw) return '';
  // 只显示「证据 1/2/3」；claim 是中文才上屏，长 handle（saved-analysis:…）一律折叠。
  const label = claim?.label ? `证据 ${index + 1}：${claim.label}` : `证据 ${index + 1}`;
  const meta = [claim?.raw ? `原文：${homeResearchRawText(claim.raw)}` : '', ref ? `引用：${homeResearchRawText(ref)}` : '', asOf ? `时点：${asOf}` : '']
    .filter(Boolean).join('\n');
  return `<li data-home-research-evidence data-evidence-index="${index + 1}">${esc(label)}${meta ? `<details class="home-research-details"><summary>来源</summary><p class="field-hint">${esc(meta)}</p></details>` : ''}</li>`;
}

function homeResearchDecisionBlock(limited) {
  const decision = homeResearchDecisions(limited)[0];
  if (!decision) return '';
  const direction = HOME_RESEARCH_DIRECTION.get(decision.direction)
    || { label: '未给出方向', tone: 'idle' };
  const confidence = Number.isFinite(decision.confidence) ? `置信度 ${decision.confidence}%` : '';
  const rationale = homeResearchSentence(decision.rationale);
  const evidence = (Array.isArray(decision.key_evidence) ? decision.key_evidence : [])
    .map(homeResearchEvidenceRow).filter(Boolean);
  const invalidationItems = (Array.isArray(decision.invalidation) ? decision.invalidation : [])
    .map(homeResearchSentence).filter(Boolean);
  const invalidation = invalidationItems.map(item => item.label).filter(Boolean);
  const missingItems = (Array.isArray(decision.missing_inputs) ? decision.missing_inputs : [])
    .map(homeResearchMissingInput).filter(Boolean);
  const missing = missingItems.map(item => item.label).filter(Boolean);
  const instrument = homeResearchInstrumentLabel(decision.instrument);
  // 原始英文/代码只进这里，正文里一句都不留。
  const raw = [
    rationale?.raw ? `结论原文：${homeResearchRawText(rationale.raw)}` : '',
    ...invalidationItems.filter(item => item.raw).map(item => `作废条件原文：${homeResearchRawText(item.raw)}`),
    ...missingItems.filter(item => item.raw).map(item => `缺口原文：${homeResearchRawText(item.raw)}`),
  ].filter(Boolean);
  return `<div class="home-research-decision" data-home-research-decision>
    <div class="home-research-run-head">
      <span class="home-research-pill" data-tone="${esc(direction.tone)}">${esc(direction.label)}</span>
      ${instrument ? `<strong>${esc(instrument)}</strong>` : ''}
      ${confidence ? `<span class="field-hint">${esc(confidence)}</span>` : ''}
    </div>
    ${rationale?.label ? `<p class="home-research-conclusion">${esc(rationale.label)}</p>` : ''}
    ${evidence.length ? `<div><span class="eyebrow">关键证据</span><ul class="home-research-evidence">${evidence.join('')}</ul></div>` : ''}
    ${missing.length ? `<div data-home-research-missing><span class="eyebrow">数据缺口（结论可信度看这里）</span><ul class="home-research-gaps">${missing.map(item => `<li>${esc(item)}</li>`).join('')}</ul></div>` : ''}
    ${invalidation.length ? `<div><span class="eyebrow">什么情况下作废</span><ul class="home-research-gaps">${invalidation.map(item => `<li>${esc(item)}</li>`).join('')}</ul></div>` : ''}
    ${raw.length ? `<details class="home-research-details" data-home-research-raw><summary>技术详情（原始记录）</summary><pre class="home-research-technical">${esc(raw.join('\n'))}</pre></details>` : ''}
  </div>`;
}

function homeResearchConclusion(limited) {
  const decision = homeResearchDecisions(limited)[0] || null;
  if (decision) {
    const text = [decision.rationale, decision.conclusion, decision.summary, decision.intent?.summary]
      .find(item => typeof item === 'string' && item.trim());
    if (text) return { text, decision };
  }
  const synth = homeResearchRoleViews(limited).find(item => item?.role_id === 'synthesizer');
  const analysis = isHomeRecord(synth?.analysis) ? synth.analysis : null;
  const text = analysis && [analysis.summary, analysis.conclusion]
    .find(item => typeof item === 'string' && item.trim());
  return { text: text || '', decision };
}

function homeResearchElapsedText(from, to) {
  if (typeof from !== 'number' || !Number.isFinite(from)) return '00:00';
  const seconds = Math.max(0, Math.round(((typeof to === 'number' ? to : Date.now()) - from) / 1000));
  return `${String(Math.floor(seconds / 60)).padStart(2, '0')}:${String(seconds % 60).padStart(2, '0')}`;
}

function homeResearchWindowText(from, to) {
  const seconds = Math.max(0, Math.round(((to || Date.now()) - from) / 1000));
  return seconds >= 60 ? `${Math.floor(seconds / 60)} 分 ${seconds % 60} 秒` : `${seconds} 秒`;
}

// 真实可得的研究中遥测只有 runtime-activity：如实展示当前活动与已用秒数，
// 不用假的「第几个角色」进度。
function homeResearchActivityText() {
  const { activity } = getActivity() || {};
  const current = activity?.current;
  if (!isHomeRecord(current)) return '当前活动：后端还没有可读取的运行遥测。';
  const phase = current.phase === 'QUEUED' ? '排队中'
    : current.phase === 'RUNNING' ? '进行中' : String(current.phase || '进行中');
  const elapsed = Number.isFinite(Number(current.elapsed_seconds)) && current.elapsed_seconds !== null
    ? `，已用 ${Number(current.elapsed_seconds)} 秒` : '';
  return `当前活动：${String(current.operation || '研究')} · ${phase}${elapsed}`;
}

function stopHomeResearchTicker() {
  if (homeResearchTicker !== null) {
    clearInterval(homeResearchTicker);
    homeResearchTicker = null;
  }
}

function startHomeResearchTicker() {
  stopHomeResearchTicker();
  const doc = globalThis.document;
  if (!doc?.querySelector) return;
  homeResearchTicker = setInterval(() => {
    if (homeResearchRun.status !== 'running') {
      stopHomeResearchTicker();
      return;
    }
    const elapsed = doc.querySelector('[data-home-research-elapsed]');
    if (elapsed) elapsed.textContent = homeResearchElapsedText(homeResearchRun.startedAt);
    const activity = doc.querySelector('[data-home-research-activity]');
    if (activity) activity.textContent = homeResearchActivityText();
  }, 1000);
  if (typeof homeResearchTicker?.unref === 'function') homeResearchTicker.unref();
}

function renderHomeResearchRun(state) {
  const run = homeResearchRun.accountId === homeAccountId(state) ? homeResearchRun : { status: 'idle' };
  const limited = run.limited;
  const chips = run.status === 'done' && limited
    ? homeResearchRoleChipsMarkup(limited)
    : HOME_RESEARCH_ROLES.map(([id, label]) => `<li class="home-research-role" data-home-research-role="${esc(id)}" data-tone="idle">${esc(label)}<span>待跑</span></li>`).join('');
  const roleCount = HOME_RESEARCH_ROLES.length;
  const runScopeLabel = run.path === 'snapshot' ? `快照 · ${run.symbol}` : '账户研究范围';
  if (run.status === 'running') {
    return `<section class="home-research-run" data-home-research-run data-state="running" aria-label="研究进行中" aria-live="polite">
      <div class="home-research-run-head"><span class="home-research-pill" data-tone="busy">研究中</span><strong>${esc(runScopeLabel)}</strong><span class="field-hint" data-home-research-elapsed>${esc(homeResearchElapsedText(run.startedAt))}</span></div>
      <p class="home-research-question">本页备注：${esc(run.question)}</p>
      <ul class="home-research-roles" aria-label="${roleCount} 个研究角色">${chips}</ul>
      <p class="field-hint">已交给本地研究团队（${roleCount} 个角色）。本地模型较慢：单角色 40–70 秒，整轮通常 3–5 分钟，可以先做别的。</p>
      <p class="field-hint" data-home-research-activity>${esc(homeResearchActivityText())}</p>
    </section>`;
  }
  if (run.status === 'idle') {
    // 首帧：状态里已经有上一轮（或重启后从检查点恢复的）研究结果就先显示它，
    // 不要让人以为「暂无对话记录」。
    const persisted = homeResearchPersisted(state);
    if (persisted) return renderHomeResearchPersisted(state, persisted);
    return homeRecipient === 'research-round'
      ? '<p class="field-hint" data-home-research-run>整轮研究由五个角色分析并返回证据与结论。</p>'
      : '';
  }
  if (run.status === 'error' || run.status === 'timeout' || run.status === 'pending') {
    const title = run.status === 'timeout' ? '研究还在后台跑'
      : run.status === 'pending' ? '研究已提交' : '这一轮没跑起来';
    return `<section class="home-research-run" data-home-research-run data-state="${esc(run.status)}" aria-label="研究未完成" aria-live="polite">
      <div class="home-research-run-head"><span class="home-research-pill" data-tone="warn">${esc(title)}</span><strong>${esc(runScopeLabel)}</strong>${run.startedAt ? `<span class="field-hint">${esc(homeResearchElapsedText(run.startedAt, run.finishedAt))}</span>` : ''}</div>
      ${run.question ? `<p class="home-research-question">本页备注：${esc(run.question)}</p>` : ''}
      <p class="home-research-conclusion" role="status">${esc(run.message || homeResearchReasonLine(run.code))}</p>
      ${run.note ? `<p class="field-hint">${esc(run.note)}</p>` : ''}
      <details class="home-research-details"><summary>技术详情</summary><pre class="home-research-technical">${esc([
        `状态：${run.status}`,
        `代码：${run.code || '（无）'}`,
        `路径：${run.path === 'snapshot' ? '/api/workbench/research' : '/api/workbench/research_now'}`,
        run.symbol ? `标的：${run.symbol}` : '',
        run.nextRunAt ? `下次计划：${String(run.nextRunAt)}` : '',
        run.startedAt ? `提交时间：${new Date(run.startedAt).toISOString()}` : '',
      ].filter(Boolean).join('\n'))}</pre></details>
    </section>`;
  }
  // done
  const conclusion = homeResearchConclusion(limited);
  const contextText = HOME_RESEARCH_CONTEXT_TEXT.get(limited?.analysis_context_status) || '';
  const gaps = homeResearchGapMarkup(limited);
  const partial = limited?.state === 'PARTIAL' || gaps.summary.failed.length > 0 || gaps.summary.skipped.length > 0;
  const augmented = {
    ...(state || {}),
    application: {
      ...((state || {}).application || {}),
      research_team: { ...(((state || {}).application || {}).research_team || {}), limited_analysis: limited },
    },
  };
  const limitLine = limited?.trade_eligible === false && limited?.hold_eligible === false
    ? '边界：只做分析，不生成订单（trade_eligible=false、hold_eligible=false）。'
    : '边界：研究结论不授予交易权限，下单仍需风控与账本核验。';
  // 每个角色的原始码都留在技术详情里，正文只出现人话。
  const roleCodes = homeResearchRoleViews(limited)
    .filter(item => item.error_code)
    .map(item => `${item.role_id}：${item.error_code}`);
  return `<section class="home-research-run" data-home-research-run data-state="done" aria-label="研究结果" aria-live="polite">
    <div class="home-research-run-head"><span class="home-research-pill" data-tone="${partial ? 'warn' : 'ok'}">${partial ? '研究完成（局部）' : '研究完成'}</span><strong>${esc(runScopeLabel)}</strong><span class="field-hint">${esc(homeResearchElapsedText(run.startedAt, run.finishedAt))}${contextText ? ` · ${esc(contextText)}` : ''}</span></div>
    <p class="home-research-question">本页备注：${esc(run.question)}</p>
    ${gaps.notice}
    ${homeResearchDecisionBlock(limited)}
    ${conclusion.text && !homeResearchDecisions(limited)[0] ? `<div class="home-research-conclusion-block"><span class="eyebrow">结论</span><p class="home-research-conclusion">${esc(conclusion.text)}</p></div>`
      : (!conclusion.text && !homeResearchDecisions(limited)[0] ? '<p class="home-research-conclusion">本轮没有汇总结论，下面逐角色看已返回的记录。</p>' : '')}
    <ul class="home-research-roles" aria-label="${roleCount} 个研究角色">${chips}</ul>
    ${gaps.unexecutedLine}
    <p class="field-hint">${esc(limitLine)}</p>
    <details class="home-research-details"><summary>逐角色记录与来源</summary>${renderResearchFollowup(augmented)}</details>
    <details class="home-research-details"><summary>技术详情</summary><pre class="home-research-technical">${esc([
      `回执状态：${limited?.status || 'LIMITED_ANALYSIS'}`,
      limited?.run_id ? `运行 ID：${limited.run_id}` : '',
      limited?.state ? `运行状态：${limited.state}` : '',
      limited?.analysis_context_status ? `证据范围：${limited.analysis_context_status}` : '',
      limited?.error_code ? `错误码：${limited.error_code}` : '',
      ...roleCodes,
      `请求路径：${run.path === 'snapshot' ? '/api/workbench/research' : '/api/workbench/research_now'}`,
      run.symbol ? `标的：${run.symbol}` : '',
      `提交时间：${new Date(run.startedAt).toISOString()}`,
    ].filter(Boolean).join('\n'))}</pre></details>
  </section>`;
}

function homeResearchRunIsCurrent(run) {
  return homeResearchRun === run && run.accountId === homeAccountId(getState() || {});
}

function finishHomeResearch(run, patch, root) {
  if (!homeResearchRunIsCurrent(run)) return;
  stopHomeResearchTicker();
  homeResearchRun = { ...run, ...patch, finishedAt: typeof patch.finishedAt === 'number' ? patch.finishedAt : Date.now() };
  // 结果必须当场落到页面上：轮询与请求的回执都不经过 action 分发，不重绘就只剩计时器文案在变。
  if (root && root.isConnected !== false) renderHomeActionState(root);
}

async function askHomeResearch(root) {
  const state = getState() || {};
  const typed = String(root?.querySelector?.('[data-home-chat-input="message"]')?.value ?? homeChatMessageDraft).trim();
  const accountId = syncHomeSourceAccount(state);
  if (homeResearchRequestsInFlight.has(accountId)) return;
  const reject = (message, code) => {
    homeResearchRun = { status: 'error', accountId, message, code, path: 'round', symbol: '' };
    renderHomeActionState(root);
  };
  if (!isPaperHome() || !accountId || !paperHomeReadAccount(state)) {
    return reject('模拟账户还没就绪；研究需要先绑定账户与账本。', 'PAPER_APPLICATION_NOT_READY');
  }
  if (!typed) return reject('请先写一句研究备注，例如「关注 002023.SZ」。', 'HOME_RESEARCH_QUESTION_REQUIRED');
  if (HOME_CHAT_SENSITIVE_TEXT.test(typed)) {
    return reject('这条消息含疑似凭据（Key / token / 密码），没有发送；凭据只在 /settings.html 配置。', 'HOME_RESEARCH_SENSITIVE_TEXT');
  }
  const symbol = homeResearchSymbol(state, typed);
  const snapshot = homeResearchEligibleSnapshot(state, symbol);
  const baselineRunId = state.application?.research_team?.limited_analysis?.run_id || null;
  const run = {
    status: 'running',
    question: typed,
    symbol: snapshot ? symbol : '',
    path: snapshot ? 'snapshot' : 'round',
    accountId,
    startedAt: Date.now(),
    baselineRunId,
    limited: null,
    message: '',
    code: '',
    note: '',
  };
  homeResearchRequestsInFlight.add(accountId);
  try {
    homeResearchRun = run;
    homeChatMessageDraft = typed;
    renderHomeActionState(root);
    startHomeResearchTicker();
    if (snapshot) {
      const commandKey = retryCommandKey('home-research-graph', { account_id: accountId, snapshot_id: snapshot.snapshot_id, symbol });
      const response = await research({
        snapshot_id: snapshot.snapshot_id,
        task_id: commandKey,
        expires_at: snapshot.expires_at,
        symbols: [symbol],
      }, commandKey);
      if (!homeResearchRunIsCurrent(run)) return;
      const limited = isHomeRecord(response?.limited_analysis) ? response.limited_analysis
        : isHomeRecord(response) && Array.isArray(response.graph_records)
          ? { status: 'LIMITED_ANALYSIS', state: 'COMPLETED', role_views: [], graph_records: response.graph_records, trade_eligible: false, hold_eligible: false }
          : null;
      if (limited) return finishHomeResearch(run, { status: 'done', limited }, root);
      return finishHomeResearch(run, { status: 'error', code: 'RESEARCH_RESULT_UNVERIFIED', message: '研究返回结构无法核对，请查看技术详情。' }, root);
    }
    const commandKey = retryCommandKey('home-research-wake', { account_id: accountId, configuration_digest: homeConfigurationDigest(state) });
    const response = await post('/api/workbench/research_now', { command_key: commandKey }, { timeoutMs: HOME_REQUEST_TIMEOUT_MS });
    if (!homeResearchRunIsCurrent(run)) return;
    if (isHomeRecord(response?.limited_analysis)) {
      return finishHomeResearch(run, { status: 'done', limited: response.limited_analysis }, root);
    }
    return await pollHomeResearch(run, response, root);
  } catch (error) {
    if (!homeResearchRunIsCurrent(run)) return;
    const code = typeof error?.code === 'string' ? error.code : '';
    const nextRunAt = error?.body?.next_run_at;
    return finishHomeResearch(run, {
      status: 'error',
      code: code || 'HOME_RESEARCH_REQUEST_FAILED',
      message: homeResearchReasonLine(code, nextRunAt),
      nextRunAt: typeof nextRunAt === 'string' ? nextRunAt : '',
      note: '',
    }, root);
  } finally {
    homeResearchRequestsInFlight.delete(accountId);
  }
}

async function pollHomeResearch(run, receipt, root) {
  const startedAt = Date.now();
  const deadline = startedAt + 7 * 60 * 1000;
  while (homeResearchRunIsCurrent(run) && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 5000));
    if (!homeResearchRunIsCurrent(run)) return;
    try {
      await refresh();
    } catch (error) {
      // 读状态失败不代表研究失败；继续按时限轮询。
    }
    if (!homeResearchRunIsCurrent(run)) return;
    const next = getState() || {};
    const limited = next.application?.research_team?.limited_analysis;
    if (isHomeRecord(limited) && ['LIMITED_ANALYSIS', 'INTERRUPTED'].includes(limited.status)
        && limited.run_id && limited.run_id !== run.baselineRunId) {
      return finishHomeResearch(run, { status: 'done', limited }, root);
    }
    if (isHomeRecord(limited) && limited.status === 'NOT_READY'
        && limited.run_id && limited.run_id !== run.baselineRunId) {
      return finishHomeResearch(run, {
        status: 'error', code: limited.reason_code || '', message: homeResearchReasonLine(limited.reason_code),
      }, root);
    }
  }
  if (!homeResearchRunIsCurrent(run)) return;
  const receiptStatus = isHomeRecord(receipt) ? String(receipt.status || '') : '';
  return finishHomeResearch(run, {
    status: 'timeout',
    code: receiptStatus || 'HOME_RESEARCH_STILL_RUNNING',
    message: '研究还在后台跑，页面先不等了；结果出来后会在「最近研究结果」和这里出现。',
    note: `已等待 ${homeResearchWindowText(run.startedAt, Date.now())}；本地模型一轮通常 3–5 分钟，超过可能是模型服务很慢或已中断。`,
  }, root);
}

function activateHomeComposer(root, event) {
  if (event && isPaperHome() && homeRecipient === 'research-round') {
    if (event.repeat || event.detail > 1) return;
    const accountId = homeAccountId(getState() || {});
    const timestamp = event.timeStamp;
    const previous = lastHomeResearchActivation.get(accountId);
    // A repaint after a fast refusal can replace the button between two clicks.
    // In that case the browser may restart its click count.
    if (Number.isFinite(timestamp) && previous !== undefined
        && timestamp >= previous && timestamp - previous < HOME_RESEARCH_ACTIVATION_WINDOW_MS) return;
    if (Number.isFinite(timestamp)) lastHomeResearchActivation.set(accountId, timestamp);
  }
  return sendHomeMessage(root);
}

export const homeConversationActions = {
  'send-message': (root, _trigger, event) => activateHomeComposer(root, event),
  'stop-sandbox-stream': (root, trigger) => {
    if (!activeSandboxStream || activeSandboxStream.controller.signal.aborted) return;
    trigger.disabled = true;
    activeSandboxStream.stopRequested = true;
    activeSandboxStream.status = '正在停止生成…';
    const panel = root?.querySelector?.('[data-home-sandbox-stream]');
    if (panel) panel.innerHTML = sandboxStreamTimeline(activeSandboxStream);
    activeSandboxStream.controller.abort();
  },
  'prepare-sandbox-question': (root, trigger) => {
    const prompt = trigger?.getAttribute?.('data-home-prompt');
    const input = root?.querySelector?.('[data-home-chat-input="message"]');
    if (!prompt || !input) return;
    homeChatMessageDraft = input.value = prompt;
    input.focus();
  },
  'older-thread-messages': (root) => readHomeThreadPage(currentHomeThreads(), root, true),
  'refresh-weixin-thread': (root) => syncHomeWeixinThread(root, currentHomeThreads()?.controller.signal),
  'risk-card-decision': (root, trigger) => {
    if (!riskPreviewCache || !trigger?.dataset?.previewDigest || riskPreviewCache.preview?.candidate_digest !== trigger.dataset.previewDigest
        || riskPreviewCache.recommendationId !== trigger.dataset.recommendation
        || riskPreviewCache.recommendationAccountId !== homeAccountId(getState())) return;
    const action = trigger.dataset.decision;
    if (['confirm-policy','cancel-policy'].includes(action))
      root.querySelector(`[data-home-risk-details] [data-risk-act="${action}"]`)?.click();
  },
  'cancel-watchlist': (root) => {
    if (homeWatchlistSaving) return;
    homeWatchlistProposal = null;
    homeWatchlistNotice = '已放弃本次变更。';
    renderHomeActionState(root);
  },
  'confirm-watchlist': (root, trigger) => confirmHomeWatchlist(root, trigger),
  'preview-stock-pool-addition': previewStockPoolAddition,
  'confirm-stock-pool-addition': confirmStockPoolAddition,
  'cancel-stock-pool-addition': (root) => {
    if (stockPoolAddition?.busy) return;
    stockPoolAddition = null;
    renderHomeActionState(root);
  },
  'confirm-strategy-chat': (root, trigger) => {
    const item = homeStrategyChat;
    if (item?.after && !item.direct && String(item.id) === trigger?.dataset?.homeStrategyChatId) {
      return saveHomeStrategyChat(root, item);
    }
  },
  'retry-strategy-chat': (root, trigger) => {
    const item = homeStrategyChat;
    if (item?.after && item.direct && String(item.id) === trigger?.dataset?.homeStrategyChatId) {
      return saveHomeStrategyChat(root, item);
    }
  },
  'cancel-strategy-chat': (root) => {
    if (homeStrategyChatSaving) return;
    if (homeStrategyChat) homeStrategyChat = {...homeStrategyChat, before:null, after:null, message:"已取消本次修订。"};
    renderHomeActionState(root);
  },
  'load-personal-models': (root) => loadHomePersonalModels(root),
  'reload-research-models': (root) => loadSandboxResearchModels(root, true),
  'probe-chat-model': (root) => probeHomeChatModel(root),
  'focus-chat-model': (root) => {
    if (!homePersonalOptions && !homePersonalLoading && !homePersonalBusy) {
      void loadHomePersonalModels(root);
    }
    const select = root?.querySelector?.('#home-personal-model') || globalThis.document?.getElementById?.('home-personal-model');
    select?.focus?.();
  },
  'open-strategy-draft': (root) => {
    const editor = root?.querySelector?.('[data-home-strategy-draft]');
    if (editor) editor.open = true;
    const fields = editor?.querySelector?.('#t-strategy-editor');
    if (fields) fields.open = true;
    fields?.querySelector?.('#t-strategy-title')?.focus?.();
  },
  'open-chart-watchlist': (root) => {
    const input = root?.querySelector?.('[data-chart-watchlist-add] input[name="symbol"]');
    input?.focus?.();
  },
  'open-chart-candidates': (root) => {
    const panel = root?.querySelector?.('[data-chart-candidate-pool]');
    panel?.closest?.('details')?.setAttribute('open', '');
    panel?.querySelector?.('input, button')?.focus?.();
  },
  'show-runtime-evidence': (root) => {
    const evidence = root?.querySelector?.('[data-home-runtime-evidence]');
    if (!evidence) return null;
    evidence.open = true;
    evidence.querySelector?.('summary')?.focus?.({ preventScroll: true });
    return true;
  },
  'quick-question': (root, trigger) => {
    const prompt = trigger?.getAttribute?.('data-home-prompt');
    if (typeof prompt !== 'string' || !prompt.trim()) return;
    homeChatMessageDraft = prompt;
    if (isPaperHome() && getState()?.local_sandbox?.enabled === true) {
      const input = root?.querySelector?.('[data-home-chat-input="message"]');
      if (input) input.value = prompt;
    }
    return sendHomeMessage(root);
  },
  'open-paper-feedback': (root) => {
    const opening=!homeStrategyFeedbackOpen;
    homeStrategyFeedbackOpen = opening;
    renderHomeActionState(root);
    if(opening) {
      const state=getState()||{};
      const goal=homeStrategyFeedbackGoal(
        homeConversationMessages(homeConversationProjection(state),homeConversationAccountId(state)),
        homeConversationAccountId(state),
      );
      return readHomePaperFeedbackSources(goal||{reference:null,text:null,required:true});
    }
  },
  'cancel-wait': (root) => {
    const request = activeHomeChatSend;
    if (!request || request.settled) return;
    homeChatUnknownMessage = request.message;
    homeChatRetrySnapshot = request.snapshot;
    homeChatMessageDraft = request.message;
    homeChatNotice = {
      kind: 'unknown', title: '已停止本地等待',
      text: '服务端可能仍在处理；用同一消息重试会复用原命令键核对结果。',
    };
    activeHomeChatSend = null;
    homeChatSendSequence += 1;
    homeConversationBusy = false;
    request.controller?.abort();
    renderHomeActionState(root);
  },
  'toggle-home-source-selector': (root) => toggleHomeSourceSelector(root),
  'retry-home-source-page': (root) => retryHomeSourcePage(root),
  'next-home-source-page': (root) => nextHomeSourcePage(root),
  'previous-home-source-page': (root) => previousHomeSourcePage(root),
  'load-home-plugin-sources': (root) => loadHomePluginSources(root),
  'retry-home-plugin-source-page': (root) => retryHomePluginSourcePage(root),
  'next-home-plugin-source-page': (root) => nextHomePluginSourcePage(root),
  'previous-home-plugin-source-page': (root) => previousHomePluginSourcePage(root),
  'toggle-home-source-selection': (root, trigger) => toggleHomeSourceSelection(root, trigger),
  'preview-order': (root) => runHomeManualPreview(root, { retry: Boolean(homePendingPreview) }),
  'retry-preview': (root) => runHomeManualPreview(root, { retry: true }),
  'retry-confirmation': (root) => retryHomeConfirmation(root, true),
  'read-manual-confirmation-result': (root) => readHomeConfirmationResult(root),
  'refresh-manual-confirmation-directory': (root) => recoverHomeConfirmationDirectory(root, { force: true }),
  'discard-draft': (root) => discardHomeDraft(root),
  'load-optimization-recommendation': loadHomeOptimizationRecommendation,
  'load-risk-recommendation': (root, trigger) => loadHomeRiskRecommendation(root, trigger),
  'start-account-research': (root) => runHomeAccountResearch(root),
  'refresh-account-research-status': (root) => loadHomeAccountResearchStatus(root),
};

function setHomeConversationExpanded(root, expanded) {
  syncHomeSourceAccount(getState() || {});
  homeChatExpanded = expanded;
  const drawer = root.querySelector?.('#home-conversation-drawer');
  const launcher = root.querySelector?.('[data-home-float="open"]');
  if (drawer) drawer.hidden = !expanded;
  if (launcher) {
    launcher.hidden = expanded;
    launcher.setAttribute?.('aria-expanded', String(expanded));
  }
  if (expanded) root.querySelector?.('#home-conversation-title')?.focus?.({ preventScroll: true });
  else launcher?.focus?.({ preventScroll: true });
}

function stopHomeConversation() {
  if (activeHomeConversationRoot) homeConversationRoots.get(activeHomeConversationRoot)?.();
  activeHomeConversationRoot = null;
  disposeHomeResearchSidebar();
  disposeRestoredResearchDocuments();
  const active = activeHomeChatSend;
  if (!active) return;
  // Leaving the page only stops the local wait. Never turn that into an owner
  // cancellation or issue a fresh request when the operator returns.
  if (!active.settled) {
    homeChatUnknownMessage = active.message;
    homeChatRetrySnapshot = active.snapshot;
    homeChatNotice = { kind: 'unknown', title: '对话结果尚未确认', text: '离开首页中断了等待；返回后可用原消息与原命令键确认结果。' };
  }
  activeHomeChatSend = null;
  homeChatSendSequence += 1;
  homeConversationBusy = false;
  active.controller?.abort();
}

function wireHomeConversation(root) {
  if (!root?.querySelector?.('[data-home-conversation]')) return;
  wireHomeThreads(root);
  const history = root.querySelector?.('[data-home-chat-scroll]');
  if (history) restoreHomeChatHistoryScroll(history);
  if (homeConversationRoots.has(root)) return;
  if (activeHomeConversationRoot && activeHomeConversationRoot !== root) stopHomeConversation();
  activeHomeConversationRoot = root;
  const weixinRefresh = new AbortController();
  const weixinTimer = setInterval(() => void syncHomeWeixinThread(root, weixinRefresh.signal), 6_000);
  weixinTimer?.unref?.();
  const onClick = (event) => {
    const floating = event.target?.closest?.('[data-home-float]');
    if (floating && root.contains?.(floating)) {
      event.preventDefault?.();
      const action = floating.getAttribute('data-home-float');
      if (action === 'open' || action === 'close') setHomeConversationExpanded(root, action === 'open');
      else if (action === 'latest') {
        const history = root.querySelector?.('[data-home-chat-scroll]');
        if (history) {
          history.scrollTop = history.scrollHeight;
          homeChatScrollTop = history.scrollTop;
          homeChatFollowLatest = true;
        }
      }
      return;
    }
    const target = event.target?.closest?.('[data-home-act]');
    if (!target || !root.contains?.(target)) return;
    const action = target.getAttribute('data-home-act');
    const handler = homeConversationActions[action];
    if (typeof handler !== 'function') return;
    event.preventDefault?.();
    if (target.disabled || (homeConversationBusy && !['cancel-wait', 'start-account-research', 'refresh-account-research-status', 'refresh-weixin-thread'].includes(action))) return;
    if (homeThreadSendBlock(currentHomeThreads()) && ['preview-order','retry-preview','confirm-order',
      'retry-confirm','apply-risk-recommendation','open-paper-feedback'].includes(action)) return;
    if (action === 'preview-order' && homePendingPreview) {
      void homeConversationActions['retry-preview'](root);
      return;
    }
    void handler(root, target, event);
  };
  const onInput = (event) => {
    const target = event.target;
    if (target?.matches?.('[data-home-chat-input="message"]')) {
      homeChatMessageDraft = String(target.value || '');
      return;
    }
    const field = target?.getAttribute?.('data-home-order-field');
    if (field && homeProposalDraft && Object.hasOwn(homeProposalDraft, field)) {
      homeProposalDraft[field] = String(target.value || '');
    }
  };
  const onKeydown = (event) => {
    if (!event.target?.closest?.('[data-home-conversation]') || event.isComposing || homeConversationComposing) return;
    if (event.key === 'Escape' && homeChatExpanded) {
      event.preventDefault?.(); event.stopPropagation?.();
      setHomeConversationExpanded(root, false);
    } else if (event.key === 'Enter' && !event.shiftKey
        && event.target?.matches?.('[data-home-chat-input="message"]') && !event.target.disabled) {
      event.preventDefault?.();
      void activateHomeComposer(root, event);
    }
  };
  const onScroll = (event) => {
    const history = event.target;
    if (history?.matches?.('[data-home-chat-scroll]')) {
      homeChatScrollTop = history.scrollTop;
      homeChatFollowLatest = homeChatHistoryIsAtLatest(history);
    }
  };
  const flushDeferred = () => {
    if (deferredHomeConversation === root) setTimeout(() => {
      if (deferredHomeConversation === root) renderHomeConversationInto(root, { background: true });
    }, 0);
  };
  const onCompositionStart = () => { homeConversationComposing = true; };
  const onCompositionEnd = () => {
    homeConversationComposing = false;
    flushDeferred();
  };
  const onNavigation = () => {
    const view = String(globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
    if (view && view !== 'home') stopHomeConversation();
  };
  const onPageHide = (event) => {
    stopHomeConversation();
    if (event.persisted) {
      globalThis.window?.addEventListener?.('pageshow', () => {
        const view = String(globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
        if ((!view || view === 'home') && root.isConnected !== false) {
          void initHomeRuntimePolicies({ root }).catch(() => {});
        }
      }, { once: true });
    }
  };
  const cleanup = () => {
    activeSandboxStream?.controller.abort();
    weixinRefresh.abort();
    clearInterval(weixinTimer);
    root.removeEventListener?.('click', onClick);
    root.removeEventListener?.('input', onInput);
    root.removeEventListener?.('change', onInput);
    root.removeEventListener?.('keydown', onKeydown);
    root.removeEventListener?.('scroll', onScroll, true);
    root.removeEventListener?.('focusout', flushDeferred);
    root.removeEventListener?.('toggle', flushDeferred, true);
    root.removeEventListener?.('aqn-interaction-idle', flushDeferred);
    root.removeEventListener?.('compositionstart', onCompositionStart);
    root.removeEventListener?.('compositionend', onCompositionEnd);
    homeConversationComposing = false;
    if (deferredHomeConversation === root) deferredHomeConversation = null;
    globalThis.window?.removeEventListener?.('hashchange', onNavigation);
    globalThis.window?.removeEventListener?.('pagehide', onPageHide);
    homeConversationRoots.delete(root);
  };
  homeConversationRoots.set(root, cleanup);
  root.addEventListener?.('click', onClick);
  root.addEventListener?.('input', onInput);
  root.addEventListener?.('change', onInput);
  root.addEventListener?.('keydown', onKeydown);
  root.addEventListener?.('scroll', onScroll, true);
  root.addEventListener?.('focusout', flushDeferred);
  root.addEventListener?.('toggle', flushDeferred, true);
  root.addEventListener?.('aqn-interaction-idle', flushDeferred);
  root.addEventListener?.('compositionstart', onCompositionStart);
  root.addEventListener?.('compositionend', onCompositionEnd);
  globalThis.window?.addEventListener?.('hashchange', onNavigation);
  globalThis.window?.addEventListener?.('pagehide', onPageHide);
}


function paperCashCents(value) {
  if (typeof value !== 'string' && typeof value !== 'number') return null;
  const match = /^(-?)(\d{1,18})(?:\.(\d{1,2}))?$/.exec(String(value));
  if (!match) return null;
  const cents = BigInt(match[2]) * 100n + BigInt((match[3] || '').padEnd(2, '0'));
  return match[1] ? -cents : cents;
}

function paperCashText(cents, signed = false) {
  if (cents === null) return '暂不可用';
  const absolute = cents < 0n ? -cents : cents;
  const sign = cents < 0n ? '−' : signed && cents > 0n ? '+' : '';
  return `${sign}¥${money(`${absolute / 100n}.${String(absolute % 100n).padStart(2, '0')}`)}`;
}

function paperPositionCount(ledger) {
  const source = ledger?.holdings ?? ledger?.lots;
  const lots = Array.isArray(source) ? source : isHomeRecord(source) ? Object.values(source) : null;
  if (!lots) return null;
  const instruments = new Set();
  for (const lot of lots) {
    const raw = lot?.quantity ?? lot?.lots;
    const quantity = typeof raw === 'number' || (typeof raw === 'string' && /^\d+$/.test(raw)) ? Number(raw) : null;
    if (!Number.isSafeInteger(quantity) || quantity < 0) return null;
    if (!quantity) continue;
    const instrument = canonicalPaperInstrumentId(lot.instrument_id || lot.symbol);
    if (!/^CN\.(SH|SZ|BJ)\.\d{6}$/.test(instrument)) return null;
    instruments.add(instrument);
  }
  return instruments.size;
}

function paperHomeNav(view, label) {
  return `<button type="button" class="paper-home-text-button" data-act="nav" data-view="${view}">${label}</button>`;
}

function paperHomeSummary(state, ledger) {
  if (state?.local_sandbox?.enabled === true || state?.local_sandbox?.status === 'RECOVERY_REQUIRED') {
    return renderLocalSandboxKpiMetrics(state.local_sandbox);
  }
  const portfolio = state?.portfolio;
  const valuation = ledger && Number.isSafeInteger(ledger.version) && ledger.version >= 0
    && portfolio?.schema === 'AQN-INDICATIVE-PORTFOLIO/1' && portfolio.ledger_version === ledger.version
    && portfolio.display_only === true && portfolio.execution_authority === false && portfolio.status === 'INDICATIVE'
    ? portfolio : null;
  const netAsset = paperCashCents(valuation?.net_asset_estimate);
  const initialCash = paperCashCents(ledger?.initial_cash ?? (ledger ? state.account_setup?.account?.initial_cash : null));
  const previous = /^\d{4}-\d{2}-\d{2}$/.test(valuation?.previous_session_day || '')
    ? paperCashCents(valuation.previous_session_nav) : null;
  const daily = netAsset !== null && previous !== null ? netAsset - previous : null;
  const cumulative = netAsset !== null && initialCash !== null && initialCash > 0n ? netAsset - initialCash : null;
  const available = paperCashCents(ledger?.available_cash);
  const positionCount = paperPositionCount(ledger);
  const reference = phaseReferenceHint(valuation);
  const metrics = [
    ['net-assets', chartTeamLayout ? '账户总权益' : '账户净资产', chartTeamLayout && netAsset === null ? '暂无估值' : paperCashText(netAsset), netAsset === null ? '缺少可核对的估值' : reference || '参考估值 · 仅供观察', ''],
    ['daily', chartTeamLayout ? '较上一交易日' : '预计当日盈亏', daily === null ? '暂无对比' : paperCashText(daily, true),
      daily === null ? '缺少上一交易日净资产基准或当前估值' : `较 ${valuation.previous_session_day} 收盘净资产`,
      daily > 0n ? 'pos' : daily < 0n ? 'neg' : ''],
    ['cumulative', '累计盈亏', paperCashText(cumulative, true),
      cumulative === null ? '待核对估值与初始本金' : '参考净资产减初始本金',
      cumulative > 0n ? 'pos' : cumulative < 0n ? 'neg' : ''],
    ['available', '可用资金', paperCashText(available), available === null ? '尚无已核对金额' : '账本可用现金 · 不含持仓市值', ''],
    ['positions', '当前持仓', positionCount === null ? '暂不可用' : `${positionCount} 只`,
      positionCount === null ? '尚无已核对持仓' : positionCount === 0 ? '当前空仓' : '按证券计数，不按批次', ''],
  ];
  return `<section class="paper-home-metrics" aria-label="账户数据与持仓">${metrics.map(([key, label, text, note, tone]) =>
    `<div class="paper-home-metric" data-pnl="${key}"><span>${label}</span><strong class="${tone}">${text}</strong>
    <span>${esc(note)}</span>${key === 'positions' && ledger ? paperHomeNav('ledger', '查看持仓 ›') : ''}</div>`
  ).join('')}</section>`;
}

function paperHomeDetailOpen(selector) {
  return globalThis.document?.querySelector?.(selector)?.open === true ? ' open' : '';
}

function paperHomeCandidatePool(saved) {
  const pending = candidateSymbols();
  if (!saved.length && !pending.length) return '';
  const options = saved.map(symbol => '<label><input type="checkbox" data-chart-candidate-symbol value="' + symbol
    + '"' + (pending.includes(symbol) ? ' checked' : '') + '> ' + symbol + '</label>').join('');
  return `<details class="paper-home-disclosure"><summary>指定待采用股票池</summary>
    <form data-chart-candidate-pool>
      <p>当前待采用：<span data-current-candidate-pool>${pending.join('、') || '暂无'}</span>。保存后可从设置载入，现有研究与模拟范围保持原绑定。</p>
      <label><input type="checkbox" data-chart-candidate-all> 全选自选</label>
      <div class="paper-home-symbols">${options}</div>
      <button class="btn btn-sm" type="submit">预览差异</button>
      <button class="btn btn-sm" type="submit" data-chart-candidate-confirm disabled>确认保存待采用范围</button>
      <span role="status" data-chart-candidate-status></span>
      <a href="#/setup">去设置采用</a>
    </form></details>`;
}

function sandboxChartCandidateOptions(candidates) {
  return '<option value="">请选择公司</option>' + candidates.map(candidate =>
    `<option value="${esc(candidate.symbol)}">${esc(candidate.name)} ${esc(candidate.symbol)}</option>`
  ).join('');
}

export function paperHomeChartSymbols(state, selected, quote = null) {
  const saved = chartWatchlist();
  const symbols = chartSymbolsFor(state);
  if (state?.local_sandbox?.enabled === true) {
    const sandbox = state.local_sandbox;
    const teamSymbols = sandboxWatchlistSymbols(state);
    const rows = symbols.map(symbol => renderSandboxWatchlistCapsule(symbol, {
      sandbox, quote: symbol === selected ? quote : null, active: symbol === selected, removable: saved.includes(symbol) || teamSymbols.includes(symbol),
      name: sandbox.chart_watchlist_names?.[symbol],
    })).join('');
    return `<div class="desk-watch-tools"><h2>自选行情 <small>${symbols.length}</small></h2>
      <form class="paper-home-symbols" data-chart-watchlist-add>
        <label><span class="sr-only">自选股票</span><input class="input" id="sandbox-chart-watchlist-input" name="symbol" value="${esc(sandboxChartCandidates?.query || '')}" placeholder="中文名或代码" maxlength="80" data-draft-preserve required></label>
        <label data-sandbox-chart-candidates${sandboxChartCandidates ? '' : ' hidden'}>匹配公司 <select class="select" id="sandbox-chart-watchlist-match" aria-label="确认公司">${sandboxChartCandidates ? sandboxChartCandidateOptions(sandboxChartCandidates.rows) : ''}</select></label>
        <button class="btn btn-sm" type="submit">添加自选</button>
        <span role="status" data-chart-watchlist-status>${sandboxChartCandidates ? '找到多只股票，选择标的后点击「添加自选」确认。' : symbols.length ? '' : '暂无自选。'}</span>
      </form></div>
      <div class="paper-home-symbols desk-watch-strip" role="group" aria-label="统一自选与行情标的">${rows}</div>`;
  }
  const rows = symbols.map(symbol =>
    `<span><button class="btn btn-sm" type="button" data-market-symbol="${symbol}" aria-pressed="${symbol === selected}">${symbol}</button>${saved.includes(symbol)
      ? `<button class="btn btn-sm" type="button" data-chart-watchlist-remove="${symbol}" aria-label="移除自选 ${symbol}">×</button>` : ''}</span>`
  ).join('');
  return `<div class="paper-home-symbols" role="group" aria-label="切换行情标的">${rows}</div>
    <form class="paper-home-symbols" data-chart-watchlist-add>
      <label>自选股票 <input id="home-chart-watchlist-input" class="input" name="symbol" placeholder="中文名或沪深代码" value="${esc(sandboxChartCandidates?.query || '')}" maxlength="80" data-draft-preserve required></label>
      <label data-sandbox-chart-candidates${sandboxChartCandidates ? '' : ' hidden'}>匹配公司 <select class="select" aria-label="确认公司">${sandboxChartCandidates ? sandboxChartCandidateOptions(sandboxChartCandidates.rows) : ''}</select></label>
      <button class="btn btn-sm" type="submit">添加自选</button>
      <span role="status" data-chart-watchlist-status>${symbols.length ? '' : '暂无自选。添加沪深 A 股即可查看公开日 K。'}</span>
    </form>${paperHomeCandidatePool(saved)}`;
}


const PAPER_HOME_ROLES = Object.freeze([
  ['market_analyst', '行情分析'],
  ['fundamental_analyst', '基本面分析'],
  ['news_announcement_analyst', '新闻与公告'],
  ['counter_reviewer', '反证评审'],
  ['synthesizer', '综合决策'],
]);
const PAPER_HOME_RESEARCH_STATUS = new Map([
  ['WAITING', '等待研究'], ['RUNNING', '研究进行中'], ['COMPLETED', '已完成'],
  ['DATA_UNAVAILABLE', '证据不足'], ['LIMITED_ANALYSIS', '有限观察'],
  ['FAILED', '未完成'], ['BLOCKED', '已阻断'],
]);


const PAPER_DISCUSSION_TOPIC = new Map([
  ['status', '本轮进行到哪了？'],
  ['conclusion', '记录了什么结论？'],
  ['evidence', '用了哪些证据？'],
  ['limits', '哪些还不能确认？'],
]);
const PAPER_DISCUSSION_ROLE = new Map([['team', '团队总览'], ...PAPER_HOME_ROLES]);
const PAPER_DISCUSSION_MAX_TURNS = 6;
const PAPER_DISCUSSION_ACCEPTED = new Set(['COMPLETED', 'LIMITED_ANALYSIS']);
const PAPER_DISCUSSION_EVIDENCE_KIND = new Map([
  ['MARKET', '行情'], ['FINANCIAL', '财务'], ['NEWS', '新闻公告'], ['NEWS_ANNOUNCEMENT', '新闻公告'],
]);
const PAPER_DISCUSSION_NEWS_MISSING = new Map([
  ['SOURCE_NOT_CONFIGURED', '公告来源未配置'],
  ['SOURCE_UNAVAILABLE', '公告来源不可用'],
  ['RIGHTS_UNAVAILABLE', '公告使用权未确认'],
  ['COVERAGE_GAP', '公告覆盖不足'],
]);

// Current tab only. Store question keys, never a second copy of role output.
let paperDiscussion = {fingerprint:null, revision:0, turns:[]};
let paperDiscussionProjection = null;
let homeRecipient = 'control';
let paperRoleAskInFlight = false;
const PAPER_ROLE_ASK_IDLE = '尚未提交；不会自动加载模型。';
let paperRoleAskGeneration = 0;
let paperRoleAskPageState = {scope:null, status:PAPER_ROLE_ASK_IDLE, answer:''};
const paperStrategyObservations = new Map();

function paperRoleAskScope(state) {
  const accountId = state?.account_setup?.account?.account_id
    || state?.runtime?.ledger?.account_id;
  if (typeof accountId !== 'string' || !accountId.trim()) return null;
  const configuration = state?.account_configuration?.configuration;
  const configDigest = state?.account_configuration?.status === 'CONFIGURED'
    && typeof configuration?.digest === 'string' ? configuration.digest : 'unconfigured';
  return JSON.stringify([accountId, configDigest]);
}

function syncPaperRoleAskScope(state) {
  const scope = paperRoleAskScope(state);
  if (scope !== paperRoleAskPageState.scope) {
    paperStrategyObservations.clear();
    homeRecipient = 'control';
    paperRoleAskGeneration += 1;
    paperRoleAskPageState = {
      scope,
      status: scope ? PAPER_ROLE_ASK_IDLE : '当前账户身份未确认，问答不会发送。',
      answer: '',
    };
  }
  return paperRoleAskPageState;
}

function clearPaperRoleAskPageState() {
  paperStrategyObservations.clear();
  if (paperRoleAskPageState.scope !== null || paperRoleAskPageState.status !== PAPER_ROLE_ASK_IDLE) {
    paperRoleAskGeneration += 1;
  }
  paperRoleAskPageState = {scope:null, status:PAPER_ROLE_ASK_IDLE, answer:''};
}

function isActivePaperHome() {
  const view = (globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
  return isPaperHome() && ['', 'home', 'home-pro', 'home-pro-sample'].includes(view);
}

function paperRoleAskRequestIsCurrent(generation, scope) {
  return generation === paperRoleAskGeneration
    && isActivePaperHome()
    && scope === paperRoleAskPageState.scope
    && scope === paperRoleAskScope(getState());
}

function paperHomeResearchRun(state, ledger) {
  const run = state?.research_team?.latest_run;
  return ledger && state.stage === 'ENGINEERING_VALIDATION' && state.runtime?.ledger_capability === true
    && run?.mode === 'PAPER' && typeof run.run_id === 'string' && run.run_id.trim() ? run : null;
}


function paperDiscussionSymbol(value) {
  if (typeof value !== 'string') return '';
  const symbol = canonicalPaperInstrumentId(value);
  return /^CN\.(SH|SZ|BJ)\.\d{6}$/.test(symbol) ? symbol : '';
}

function paperDiscussionStrings(values) {
  return Array.isArray(values)
    ? [...new Set(values.filter(value => typeof value === 'string' && value.trim()))] : [];
}

function paperDiscussionExcerpt(value, max = 280) {
  return value.length > max ? value.slice(0, max) + '…' : value;
}

function paperDiscussionScope(state, selected) {
  const ledger = scopedPaperLedger(state);
  const run = paperHomeResearchRun(state, ledger);
  const configuration = state?.account_configuration;
  const assembly = state?.account_assembly;
  const config = configuration?.configuration;
  if (!run || configuration?.status !== 'CONFIGURED' || config?.account_id !== ledger.account_id
    || typeof config.digest !== 'string' || !config.digest.trim()
    || assembly?.status !== 'ASSEMBLED' || assembly.assembly?.account_id !== ledger.account_id
    || assembly.assembly.configuration_digest !== config.digest) return null;

  // The status DTO supplies the latest run and its role rows from the same
  // profile owner's TeamStore read. It has no per-row revision field; compare
  // the exact public values (order-stable objects) rather than trusting only
  // the run ID or a prefix/truncated conclusion.
  const raw = state.research_team.roles_latest;
  const rows = Array.isArray(raw) ? raw.filter(row => isHomeRecord(row)
    && (PAPER_HOME_ROLES.some(([id]) => row.role_kind === 'MODEL' && row.role_id === id)
      || (row.role_id === 'evidence_service' && row.role_kind === 'PROGRAM_SERVICE'))) : [];
  const unique = key => {
    const matches = rows.filter(row => row.role_id === key);
    return matches.length === 1 ? matches[0] : null;
  };
  const symbol = paperDiscussionSymbol(selected);
  return {
    run, symbol, roles:new Map(PAPER_HOME_ROLES.map(([key]) => [key, unique(key)])), program:unique('evidence_service'),
    fingerprint:JSON.stringify([ledger.account_id, config.digest, assembly.assembly.digest ?? null, symbol, run, rows],
      (_key, value) => isHomeRecord(value) ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value),
  };
}

function paperDiscussionRoleRows(record, symbol) {
  if (!record) return [];
  const field = record.role_id === 'counter_reviewer' ? 'items' : record.role_id === 'synthesizer' ? 'intents' : 'analyses';
  const rows = record.conclusion?.[field];
  return Array.isArray(rows) ? rows.filter(row => {
    const owner = paperDiscussionSymbol(row?.instrument_id);
    return owner && (!symbol || owner === symbol);
  }) : [];
}

function paperDiscussionUsable(row) {
  return row.analysis_status === undefined || PAPER_DISCUSSION_ACCEPTED.has(row.analysis_status);
}

function paperDiscussionRoleStatus(record) {
  return record ? PAPER_HOME_RESEARCH_STATUS.get(record.status) || '状态待核对' : '尚无回执';
}

function paperDiscussionRowsText(record, symbol) {
  if (!PAPER_DISCUSSION_ACCEPTED.has(record?.status)) return [];
  return paperDiscussionRoleRows(record, symbol).filter(paperDiscussionUsable).flatMap(row => {
    const text = record.role_id === 'counter_reviewer' ? row.claim : row.rationale;
    if (typeof text !== 'string' || !text.trim()) return [];
    return [`${!symbol ? homeSymbolFor(row.instrument_id) + '：' : ''}${paperDiscussionExcerpt(text)}`];
  });
}

function paperDiscussionRoleRefs(record, symbol) {
  if (!PAPER_DISCUSSION_ACCEPTED.has(record?.status)) return [];
  // Read only citations in usable per-instrument rows. Without a symbol this
  // covers the round, still without attributing aggregated or missing rows.
  return paperDiscussionStrings(paperDiscussionRoleRows(record, symbol).filter(paperDiscussionUsable)
    .flatMap(row => paperDiscussionStrings(row.evidence_refs)));
}

function paperDiscussionScopedLimits(values, symbol) {
  return paperDiscussionStrings(values).filter(text => {
    const instrument = /^(CN\.(?:SH|SZ|BJ)\.\d{6}):/.exec(text)?.[1];
    return !symbol || !instrument || instrument === symbol;
  });
}

function paperDiscussionRoleLimits(record, symbol) {
  if (!record) return [];
  const rows = paperDiscussionRoleRows(record, symbol);
  const missing = paperDiscussionStrings(rows.flatMap(row => paperDiscussionStrings(row.missing_evidence)));
  const conditions = paperDiscussionStrings(rows.flatMap(row => paperDiscussionStrings(row.invalidation_conditions)));
  return [
    ...missing.map(kind => `记录缺少：${PAPER_DISCUSSION_EVIDENCE_KIND.get(kind) || paperDiscussionExcerpt(kind, 80)}。`),
    ...paperDiscussionScopedLimits(record.limitations, symbol).map(text => `回执限制：${paperDiscussionExcerpt(text)}`),
    ...conditions.map(text => `已记录的失效条件：${paperDiscussionExcerpt(text)}`),
  ].slice(0, 4);
}

function paperDiscussionNews(scope) {
  const symbol = scope.symbol;
  const resolutions = scope.program?.conclusion?.news_resolutions;
  const row = symbol && isHomeRecord(resolutions) && Object.hasOwn(resolutions, symbol) ? resolutions[symbol] : null;
  const unknown = '当前标的没有可核对的公告覆盖结论，不能判断有无公告。';
  if (row?.schema_id !== 'AQN-ISSUER-DISCLOSURE-RESOLUTION/1' || row.instrument_id !== symbol) return unknown;
  const reason = PAPER_DISCUSSION_NEWS_MISSING.get(row.status);
  if (reason) return row.coverage === null && typeof row.error_code === 'string' && row.error_code.trim()
    ? `本轮保存的公告核对：${reason}，不能判断有无公告。` : unknown;
  const coverage = row.coverage;
  if (!['PRESENT', 'NO_EVENT'].includes(row.status)
    || typeof row.provider_contract_id !== 'string' || !row.provider_contract_id.trim()
    || coverage?.schema_id !== 'AQN-EQUITY-DISCLOSURE-COVERAGE/1' || coverage.status !== row.status
    || coverage.instrument_id !== symbol || coverage.provider_contract_id !== row.provider_contract_id
    || typeof coverage.result_digest !== 'string' || !/^[a-f0-9]{64}$/.test(coverage.result_digest)
    || !Array.isArray(coverage.records) || (row.status === 'PRESENT') !== Boolean(coverage.records.length)
    || typeof row.knowledge_cutoff !== 'string' || !Number.isFinite(Date.parse(row.knowledge_cutoff))
    || typeof coverage.knowledge_cutoff !== 'string'
    || Date.parse(coverage.knowledge_cutoff) !== Date.parse(row.knowledge_cutoff)) return unknown;
  const cutoff = when(row.knowledge_cutoff);
  return row.status === 'PRESENT'
    ? `本轮保存的公告核对：在已核验范围内有公告记录（截至 ${cutoff}）。`
    : `本轮保存的公告核对：已核验范围内无匹配公告（截至 ${cutoff}）；不能外推为市场无新闻。`;
}

function paperDiscussionAnswer(scope, topic, role) {
  const {symbol, run, roles} = scope;
  const team = role === 'team';
  const record = roles.get(team ? 'synthesizer' : role);
  const selectedLabel = PAPER_DISCUSSION_ROLE.get(role);
  if (topic === 'status') {
    const status = PAPER_HOME_RESEARCH_STATUS.get(run.status) || '状态待核对';
    const completion = typeof run.completed_at === 'string' && Number.isFinite(Date.parse(run.completed_at))
      ? `完成时间：${when(run.completed_at)}。` : '';
    return team ? [`本轮保存状态：${status}。${completion}`,
      ...[...roles].map(([id, receipt]) => `${PAPER_DISCUSSION_ROLE.get(id)}：${paperDiscussionRoleStatus(receipt)}`)]
      : [`${selectedLabel}回执：${paperDiscussionRoleStatus(record)}。${!record ? '未记录该角色的结论。' : ''}`];
  }

  if (topic === 'conclusion') {
    if (!record) return [team ? '尚无可核对的综合回执。可选择有回执的角色查看，不把单个角色当成团队结论。'
      : `${selectedLabel}尚无回执。`];
    const lines = paperDiscussionRowsText(record, symbol);
    if (lines.length) return lines.slice(0, 3).map(text => `回执摘录：${text}`);
    const limited = record.conclusion;
    if (record.role_id === 'synthesizer' && record.status === 'LIMITED_ANALYSIS'
      && limited?.schema_id === 'AQN-PERSONAL-LIMITED-SYNTHESIS/1'
      && Array.isArray(limited.intents) && !limited.intents.length
      && typeof limited.summary === 'string' && limited.summary.trim()) {
      return [`整轮有限观察（非单标的结论，不产生交易意图）：${paperDiscussionExcerpt(limited.summary)}`];
    }
    return [`回执状态：${paperDiscussionRoleStatus(record)}。没有${symbol ? '当前标的的' : ''}可核对结论。`];
  }

  const rows = team ? [...roles] : [[role, record]];
  const showNews = Boolean(symbol && (team || role === 'news_announcement_analyst'));
  if (topic === 'evidence') {
    const lines = rows.flatMap(([id, receipt]) => {
      const refs = paperDiscussionRoleRefs(receipt, symbol);
      if (!refs.length) return [];
      return [`${PAPER_DISCUSSION_ROLE.get(id)}：${refs.slice(0, 3).map(ref => paperDiscussionExcerpt(ref, 180)).join('、')}${
        refs.length > 3 ? `（另有 ${refs.length - 3} 条见完整记录）` : ''}`];
    });
    if (!lines.length) lines.push(symbol ? '当前标的没有可核对的逐条证据引用；不以整轮引用代替。' : '没有可核对的证据引用。');
    if (showNews) lines.push(paperDiscussionNews(scope));
    return lines;
  }

  const limits = team
    ? [...paperDiscussionScopedLimits(run.limitations, symbol).slice(0, 4).map(text => `整轮记录：${paperDiscussionExcerpt(text)}`)]
    : paperDiscussionRoleLimits(record, symbol);
  if (!limits.length) limits.push('未记录可核对的限制；这不代表没有限制。');
  if (showNews) limits.push(paperDiscussionNews(scope));
  return limits;
}

function paperDiscussionTurn(scope, turn) {
  const scopeText = scope.symbol ? homeSymbolFor(scope.symbol) : '整轮 · 未选择标的';
  return `<article class="paper-home-discussion-exchange" data-paper-discussion-exchange>
    <p class="paper-home-discussion-question">${PAPER_DISCUSSION_TOPIC.get(turn.topic)} <span>${PAPER_DISCUSSION_ROLE.get(turn.role)}</span></p>
    <div class="paper-home-discussion-answer"><strong>保存记录 · ${esc(scopeText)}</strong>
      ${paperDiscussionAnswer(scope, turn.topic, turn.role).map(text => `<p>${esc(text)}</p>`).join('')}
    </div>
  </article>`;
}

function renderPaperDiscussion(scope, session) {
  const active = scope && session.fingerprint === scope.fingerprint;
  const turns = active ? session.turns.map(turn => paperDiscussionTurn(scope, turn)).join('') : '';
  return `<div class="paper-home-discussion" data-paper-home-discussion data-paper-discussion-revision="${active ? session.revision : ''}"
      data-draft-scope="paper-discussion:${active ? session.revision : 'unavailable'}">
    <p class="field-hint">从已保存的研究回执找答案。不调用模型，不启动研究，也不能下单或改策略。</p>
    <label class="paper-home-discussion-role" for="paper-home-discussion-role">查看角色
      <select class="select" id="paper-home-discussion-role" data-paper-discussion-role${active ? '' : ' disabled'}>
        ${[...PAPER_DISCUSSION_ROLE].map(([id, label]) => `<option value="${id}">${label}</option>`).join('')}
      </select>
    </label>
    <div class="paper-home-discussion-topics" role="group" aria-label="研究对话的可选问题">
      ${[...PAPER_DISCUSSION_TOPIC].map(([id, label]) =>
        `<button class="btn btn-sm" type="button" data-paper-discussion-topic="${id}"${active ? '' : ' disabled'}>${label}</button>`
      ).join('')}
    </div>
    <div class="paper-home-discussion-log" data-paper-discussion-log role="log" aria-live="polite"
      aria-relevant="additions" aria-label="只读研究对话记录" tabindex="0">
      ${turns || `<p class="field-hint" data-paper-discussion-empty>${active
        ? (scope.symbol ? `当前标的：${esc(homeSymbolFor(scope.symbol))}。选一个问题查看回执。` : '尚未选择标的，可从整轮回执查看问题。')
        : '当前没有可用于对话的已核对回执；不会生成答案。'}</p>`}
    </div>
  </div>`;
}

function currentPaperStrategyObservation(state) {
  if (!PAPER_RESEARCH_STRATEGIES.has(homeRecipient)) return null;
  const scope = paperRoleAskScope(state);
  const [accountId, digest] = scope ? JSON.parse(scope) : [];
  const configuration = state?.account_configuration?.configuration;
  const selected = canonicalPaperInstrumentId(selectedSymbol);
  const pool = (Array.isArray(configuration?.symbols) ? configuration.symbols : []).map(canonicalPaperInstrumentId);
  const excluded = (Array.isArray(configuration?.exclude_symbols) ? configuration.exclude_symbols : []).map(canonicalPaperInstrumentId);
  const symbol = pool.includes(selected) && !excluded.includes(selected) ? selectedSymbol : '';
  return paperStrategyObservation(homeRecipient, accountId, digest, symbol, state?.scheduler?.plan_state,
    configuration?.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7' && Boolean(paperHomeReadAccount(state) && state.runtime));
}

async function sendPaperStrategyObservation(root, state, mode) {
  if (!isActivePaperHome() || paperRoleAskInFlight || homeConversationBusy || homePersonalBusy
      || homeChatUnknownMessage || homePendingPreview || homePendingConfirmation) return;
  const request = currentPaperStrategyObservation(state);
  if (!request?.endpoint) return;
  const scope = paperRoleAskScope(state);
  const generation = paperRoleAskGeneration;
  if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
  const label = PAPER_RESEARCH_STRATEGIES.get(mode);
  const {body} = request;
  paperRoleAskInFlight = true;
  paperStrategyObservations.set(mode, {status:label + ' · 正在研究 ' + request.target, answer:''});
  renderHomeActionState(root);
  try {
    const intent = mode + ':' + body.account_id;
    const report = await post(request.endpoint, {...body, command_key:retryCommandKey(intent, body)});
    completeCommandIntent(intent, body);
    if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
    paperStrategyObservations.set(mode, paperStrategyReceipt(mode, body, report, new Map(PAPER_HOME_ROLES)));
  } catch (error) {
    if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
    const code = typeof error?.code === 'string' && /^[A-Z0-9_]{1,96}$/.test(error.code)
      ? error.code : 'PAPER_RESEARCH_OBSERVATION_REQUEST_FAILED';
    paperStrategyObservations.set(mode, {status:label + ' · 请求未完成（' + code + '）', answer:''});
  } finally {
    paperRoleAskInFlight = false;
    if (isActivePaperHome()) renderHomeActionState(root);
  }
}

function renderHomeRecipient(state, locked = false) {
  const scope = syncPaperRoleAskScope(state).scope;
  const choices = [...PAPER_HOME_ROLES, ['team','团队问答'], ['research-round','整轮研究']];
  const roundAvailable = Boolean(paperHomeReadAccount(state));
  return `<label class="field">发送对象<select class="select" id="home-recipient" data-home-recipient${locked ? ' disabled' : ''}>
    <option value="control"${homeRecipient === 'control' ? ' selected' : ''}>总控 · 账户模型</option>
    <option value="personal"${homeRecipient === 'personal' ? ' selected' : ''}>个人问答 · 已保存模型</option>
    <optgroup label="研究团队 · 账户模型">
      ${choices.map(([id,label]) => `<option value="${id}"${homeRecipient === id ? ' selected' : ''}${(id === 'research-round' ? !roundAvailable : !scope) ? ' disabled' : ''}>${label}</option>`).join('')}
    </optgroup>
    <optgroup label="观察策略">
      ${[...PAPER_RESEARCH_STRATEGIES].map(([id, label]) => `<option value="${id}"${homeRecipient === id ? ' selected' : ''}>${label}</option>`).join('')}
    </optgroup>
  </select></label>`;
}

function researchRouteReason(reason) {
  if (reason === 'PERSONAL_CHAT_LOOPBACK_MODEL_REQUIRED') return '个人研究需要账户绑定的本机模型。请在账户设置查看已保存的研究绑定。首次设置已锁定的账户无法在此更换绑定；普通问答可选择「个人问答 · 已保存模型」。';
  if (reason === 'ROLE_ROUTE_BINDING_MISMATCH') return '研究角色与账户保存的模型路由不一致。请查看账户设置中的已绑定模型，再对照研究服务设置；保存服务本身不会更新已绑定账户。';
  return reason === 'PAPER_ROLE_CHAT_ROUTE_NOT_PINNED_LOCAL_QWEN'
    ? '此研究入口需要账户已绑定的本地 Qwen。请核对账户模型设置；普通聊天仍可使用其他已保存的模型。'
    : String(reason || '研究回执未提供原因');
}

async function sendPaperResearch(form, recipient, refreshOnly = false) {
  const team = recipient === 'team';
  if (!team && !PAPER_HOME_ROLES.some(([id]) => id === recipient)) return;
  const question = form.closest('[data-home-conversation]')?.querySelector('[data-home-chat-input=message]');
  const submit = form.closest('[data-home-conversation]')?.querySelector('[data-home-act=send-message]');
  const status = form.querySelector('[data-paper-role-ask-status]');
  const answer = form.querySelector('[data-paper-role-ask-answer]');
  if (!question || !submit || !status || !answer) return;
  if (paperRoleAskInFlight || homePersonalBusy || homeConversationBusy || homeChatUnknownMessage || homePendingPreview || homePendingConfirmation) {
    status.textContent = '上一条本地模型请求仍在处理；为避免并行启动模型，请稍后再提交。';
    return;
  }
  const scope = form.getAttribute('data-paper-role-ask-scope');
  const generation = paperRoleAskGeneration;
  if (!scope || scope !== paperRoleAskPageState.scope
      || paperRoleAskScope(getState()) !== scope) {
    status.textContent = '当前账户或配置身份未确认；问题未发送。';
    return;
  }
  if (!refreshOnly && !question.value.trim()) {
    status.textContent = '请先输入问题。';
    question.focus?.();
    return;
  }
  if (!refreshOnly && HOME_CHAT_SENSITIVE_TEXT.test(question.value)) {
    status.textContent = '问题包含疑似凭据，未发送。';
    return;
  }
  paperRoleAskInFlight = true;
  submit.disabled = true;
  form.setAttribute('aria-busy', 'true');
  paperRoleAskPageState = {
    scope,
    status: refreshOnly ? '正在核对当前账户与研究来源…' : '正在核对当前账户保存的本地模型与授权…',
    answer: '',
  };
  status.textContent = paperRoleAskPageState.status;
  answer.textContent = paperRoleAskPageState.answer;
  try {
    if (refreshOnly) {
      const [account, digest] = JSON.parse(scope);
      const report = await post('/api/workbench/research_observation_only', {
        account_id: account, configuration_digest: digest,
        command_key: currentCommandKey('paper-account-evidence-refresh'), refresh_only:true,
      });
      if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
      if (report.account_id !== account || report.configuration_digest !== digest) {
        throw new Error('账户或配置已更换，请重新查看当前账户。');
      }
      const saved = report.state === 'DATA_REFRESHED' && report.trade_eligible === false
        && report.model_input_authorized === false && report.orders_created === 0
        && report.snapshot_id && report.knowledge_cutoff;
      paperRoleAskPageState = {
        scope, status: saved ? '研究资料已刷新并核对存档' :
          `资料未刷新 · ${report.reason_code || report.error_code || report.state}`,
        answer: saved ? [
          `股票池：${(report.symbols || []).join('、')}`,
          `行情日：${report.market_input_day || '未知'}`,
          `资料截止：${report.knowledge_cutoff}`,
          `快照：${report.snapshot_id}`,
          '仅供研究查阅。本次未调用模型，未生成模拟委托。',
          ...(report.limitations?.includes('DAILY_FINANCIAL_NOT_COLLECTED')
            ? ['本次只刷新日线行情，未采集财务或上市资料。'] : []),
        ].join('\n') : '',
      };
      return;
    }
    if (team) {
      const [account_id, configuration_digest] = JSON.parse(scope);
      const intent = 'paper-team-ask';
      const body = {material: question.value.trim(), account_id, configuration_digest};
      const commandKey = retryCommandKey(intent, body);
      const report = await post('/api/workbench/paper_team_ask', {
        command_key: commandKey, ...body,
      }, {preserveCommandKey: true});
      const isCurrent = () => paperRoleAskRequestIsCurrent(generation, scope);
      if (!isCurrent()) return;
      if (report && Object.hasOwn(report, 'paper_action')) {
        await receiveHomePaperAction(report, {commandKey, accountId: account_id, isCurrent});
        completeCommandIntent(intent, body);
        if (isCurrent()) paperRoleAskPageState = {scope, status: PAPER_ROLE_ASK_IDLE, answer: ''};
        return;
      }
      completeCommandIntent(intent, body);
      const labels = new Map(PAPER_HOME_ROLES);
      paperRoleAskPageState = {scope,
        status: report.status === 'COMPLETED' ? '五角色讨论完成 · 仅使用本次资料' :
          `讨论未完成：${labels.get(report.failed_role) || '研究团队'} · ${researchRouteReason(report.reason)}`,
        reason: report.status === 'COMPLETED' ? '' : report.reason,
        answer: (report.stages || []).map(row => {
          const prior = (row.depends_on || []).map(role => labels.get(role)).filter(Boolean);
          const context = prior.length ? ` · 已参考${prior.join('、')}` : '';
          return `${labels.get(row.role)}${context}\n${row.answer}`;
        }).join('\n\n'),
      };
      return;
    }
    const result = await paperRoleAsk(
      recipient, question.value, currentCommandKey('paper-role-ask'),
    );
    if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
    if (result?.status === 'COMPLETED'
        && typeof result.assistant_message?.content === 'string') {
      paperRoleAskPageState = {
        scope,
        status: '本次单角色问答已完成；未启动研究或 Paper。',
        answer: result.assistant_message.content,
      };
    } else if (result?.status === 'NOT_READY') {
      paperRoleAskPageState = {
        scope,
        status: `模型未调用：${researchRouteReason(result.reason)}`,
        reason: result.reason,
        answer: '',
      };
    } else {
      paperRoleAskPageState = {
        scope,
        status: `本次问答未完成：${String(result?.reason || result?.status || 'PAPER_ROLE_CHAT_FAILED')}`,
        answer: '',
      };
    }
  } catch (error) {
    if (!paperRoleAskRequestIsCurrent(generation, scope)) return;
    const code = typeof error?.code === 'string' && /^[A-Z0-9_]{1,96}$/.test(error.code)
      ? error.code : 'PAPER_ROLE_CHAT_REQUEST_FAILED';
    paperRoleAskPageState = {scope, status:`${refreshOnly ? '资料未刷新' : '本次问答未完成'}：${code}`, answer:''};
  } finally {
    paperRoleAskInFlight = false;
    if (paperRoleAskRequestIsCurrent(generation, scope)) {
      if (form.isConnected !== false
          && form.getAttribute('data-paper-role-ask-scope') === scope) {
        submit.disabled = false;
        form.setAttribute('aria-busy', 'false');
        status.textContent = paperRoleAskPageState.status;
        answer.textContent = paperRoleAskPageState.answer;
      }
      await refresh();
    } else if (isActivePaperHome()) {
      await refresh();
    }
  }
}

function renderPaperRoleAsk(state) {
  const pageState = syncPaperRoleAskScope(state);
  const scope = pageState.scope;
  const serializedScope = esc(scope || 'unverified');
  const busy = paperRoleAskInFlight;
  const strategy = PAPER_RESEARCH_STRATEGIES.get(homeRecipient);
  if (strategy) {
    const result = paperStrategyObservations.get(homeRecipient);
    return `<div class="paper-home-role-ask" aria-busy="${busy}">
      <p class="field-hint" role="status">${esc(result?.status || (strategy + ' · 尚未提交'))}</p>
      <div class="paper-home-role-ask-answer" role="log" aria-live="polite" aria-label="${strategy}回执">${esc(result?.answer || '')}</div>
    </div>`;
  }
  const status = busy && pageState.status === PAPER_ROLE_ASK_IDLE
    ? '上一条本地模型请求仍在处理；不会显示离页后的迟到答案。' : pageState.status;
  return `<div class="paper-home-role-ask">
    <form data-paper-role-ask-form data-paper-role-ask-scope="${serializedScope}"
        data-draft-scope="paper-role-ask:${serializedScope}" aria-busy="${busy}">
      ${state.account_configuration?.configuration?.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7' && state.runtime
        ? `<button class="btn" type="submit" formnovalidate data-account-evidence-refresh${busy || !scope || !['PAUSED', 'STOPPED'].includes(state.scheduler?.plan_state) ? ' disabled' : ''}>仅刷新研究资料</button>` : ''}
      ${homeRecipient === 'team' || PAPER_HOME_ROLES.some(([id]) => id === homeRecipient) ? '<p class="field-hint">研究问答使用账户绑定模型，问题最多 1000 字。</p>' : ''}
      <p ${['control', 'personal', 'research-round'].includes(homeRecipient) && !busy && pageState.status === PAPER_ROLE_ASK_IDLE ? 'hidden' : ''} class="field-hint" data-paper-role-ask-status role="status" aria-live="polite">${esc(status)}${pageState.reason === 'PERSONAL_CHAT_LOOPBACK_MODEL_REQUIRED' ? ' <a href="/app/?mode=paper#/quick">查看账户绑定</a> <span>已锁定账户只能查看。普通聊天连接不能更改研究绑定。</span>' : ''}</p>
      <div class="paper-home-role-ask-answer" data-paper-role-ask-answer role="log" aria-live="polite" aria-label="单角色只读回答" tabindex="0">${esc(pageState.answer)}</div>
    </form>
  </div>`;
}

function syncPaperDiscussion(state, selected, {repaint = false} = {}) {
  if (!paperDiscussionProjection || paperDiscussionProjection.state !== state || paperDiscussionProjection.selected !== selected) {
    paperDiscussionProjection = {state, selected, scope:paperDiscussionScope(state, selected)};
  }
  const {scope} = paperDiscussionProjection;
  const fingerprint = scope?.fingerprint ?? null;
  if (fingerprint !== paperDiscussion.fingerprint) {
    paperDiscussion = {fingerprint, revision:paperDiscussion.revision + 1, turns:[]};
    if (repaint) {
      const panel = globalThis.document?.querySelector?.('[data-paper-home-research]');
      if (panel) {
        const hadFocus = panel.contains?.(document.activeElement);
        const ledger = scopedPaperLedger(state);
        panel.outerHTML = paperHomeResearch(state || {}, ledger, paperHomeResearchRun(state, ledger), selected, scope);
        if (hadFocus) {
          const current = document.querySelector('[data-paper-home-research]');
          const focus = current?.querySelector('[data-paper-discussion-role]:not(:disabled)')
            || current?.querySelector('#paper-home-research-title');
          focus?.focus({preventScroll:true});
        }
      }
    }
  }
  return scope;
}

function handlePaperDiscussionQuestion(event) {
  if (!isPaperHome()) return false;
  const button = event.target?.closest?.('[data-paper-discussion-topic]');
  if (!button) return false;
  const view = (globalThis.window?.location?.hash || '').replace(/^#\/?/, '');
  if (['setup', 'ledger', 'strategy', 'team'].includes(view) || button.disabled) return true;
  const panel = button.closest?.('[data-paper-home-discussion]');
  const scope = syncPaperDiscussion(getState(), paperAccountDiscussionSymbol(getState(), selectedSymbol), {repaint:true});
  if (!scope || !panel || panel.isConnected !== true
    || panel !== document.querySelector('[data-paper-home-discussion]')
    || panel.getAttribute('data-paper-discussion-revision') !== String(paperDiscussion.revision)) return true;
  const role = panel.querySelector('[data-paper-discussion-role]')?.value;
  const topic = button.getAttribute('data-paper-discussion-topic');
  const log = panel.querySelector('[data-paper-discussion-log]');
  if (!log || !PAPER_DISCUSSION_TOPIC.has(topic) || !PAPER_DISCUSSION_ROLE.has(role)) return true;
  const turn = {topic, role};
  paperDiscussion.turns.push(turn);
  if (paperDiscussion.turns.length > PAPER_DISCUSSION_MAX_TURNS) {
    paperDiscussion.turns.shift();
    log.querySelector('[data-paper-discussion-exchange]')?.remove();
  }
  log.querySelector('[data-paper-discussion-empty]')?.remove();
  log.insertAdjacentHTML('beforeend', paperDiscussionTurn(scope, turn));
  log.scrollTop = log.scrollHeight;
  return true;
}

function paperHomeRoleNotes(record, selected) {
  const notes = paperDiscussionRowsText(record, paperDiscussionSymbol(selected));
  const limitations = Array.isArray(record.limitations) ? record.limitations.filter(text => typeof text === 'string' && text.trim()) : [];
  const referenceCount = Array.isArray(record.evidence_refs)
    ? new Set(record.evidence_refs.filter(ref => typeof ref === 'string' && ref.trim())).size : 0;
  return `${notes.length ? `<p>${esc(notes[0])}</p>` : ''}${
    limitations.length ? `<p class="field-hint">限制：${esc(limitations[0].slice(0, 180))}</p>` : ''
  }<p class="field-hint">${referenceCount ? `整条回执已记录 ${referenceCount} 条证据引用。` : '此回执未附证据引用。'}</p>`;
}

function paperHomeResearch(state, ledger, run, selected, discussionScope) {
  const rows = run && Array.isArray(state.research_team?.roles_latest) ? state.research_team.roles_latest : [];
  const runStatus = run ? PAPER_HOME_RESEARCH_STATUS.get(run.status) || '状态待核对' : '';
  const headline = run
    ? `最近保存的研究：${runStatus}${run.completed_at ? ' · ' + esc(when(run.completed_at)) : ''}。`
    : '尚无研究回执。完成准备并开始运行后，有保存结果才会显示。';
  return `<section class="card paper-home-research" data-paper-home-research aria-labelledby="paper-home-research-title">
    <div class="card-h"><div><span class="eyebrow">只读研究</span><h2 id="paper-home-research-title" tabindex="-1">研究回执</h2></div></div>
    <p class="paper-home-research-status" role="status">${headline}</p>
    ${homeObservationsMarkup({accountId:homeConversationAccountId(state), symbols:chartWatchlist(), symbol:selectedSymbol,
      open:paperHomeDetailOpen('[data-home-observations]')})}
    ${renderPaperDiscussion(discussionScope, paperDiscussion)}
    <details class="paper-home-role-receipts" data-paper-home-role-receipts${paperHomeDetailOpen('[data-paper-home-role-receipts]')}>
      <summary>五角色回执与说明</summary><ul aria-label="五角色研究回执">${PAPER_HOME_ROLES.map(([id, label]) => {
      const matches = rows.filter(row => row?.role_id === id && row.role_kind === 'MODEL');
      const record = matches.length === 1 ? matches[0] : null;
      const status = record ? PAPER_HOME_RESEARCH_STATUS.get(record.status) || '状态待核对' : '尚无回执';
      return `<li data-paper-home-role="${id}">${record
        ? `<details><summary><span>${label}</span> <span class="paper-home-role-state">${status}</span></summary>${paperHomeRoleNotes(record, selected)}</details>`
        : `<div><span>${label}</span> <span class="paper-home-role-state">${status}</span></div>`}</li>`;
    }).join('')}</ul></details>
    <p class="field-hint">角色回执用于核对研究与来源，不等于委托或成交。</p>
    ${ledger ? paperHomeNav('team', '查看研究与证据 ›') : ''}
  </section>`;
}

function paperHomeBoundRound(state, ledger, run, selected) {
  const symbol = paperDiscussionSymbol(selected);
  const task = state.scheduler?.last_task;
  const result = task?.outcome;
  const owner = paperChartAccountKey(state);
  const waiting = '尚无能与当前账户及所选标的核对的同轮回执。切换图表不会创建研究任务。';
  const section = body => `<section class="card paper-home-round" data-paper-bound-round aria-labelledby="paper-bound-round-title">
    <h2 id="paper-bound-round-title">研究队列与最近一轮</h2>${body}</section>`;
  if (!ledger || !owner || !symbol || !result || !task.task_key
    || task.task_key !== state.scheduler.last_task_key
    || task.schedule_id !== state.scheduler.schedule_id
    || task.manifest_version !== state.scheduler.manifest_version
    || result.task_id !== task.task_key
    || [task, result, run].some(row => row?.account_id && row.account_id !== owner[0])) {
    return section(`<p class="field-hint">${waiting}</p>${paperHomeNav('team', '查看研究与调度')}`);
  }

  const team = state.scheduler.team_reference_validation?.status !== 'UNVERIFIED'
    && run?.run_id && result.team_run_id === run.run_id && run.task_id === task.task_key
    && (!result.snapshot_hash || result.snapshot_hash === run.snapshot_hash) ? run : null;
  const hash = result.snapshot_hash || team?.snapshot_hash;
  const one = (rows, predicate) => {
    const matches = Array.isArray(rows) ? rows.filter(predicate) : [];
    return matches.length === 1 ? matches[0] : null;
  };
  const firstForSymbol = rows => one(rows, row => paperDiscussionSymbol(row?.instrument_id) === symbol);
  const snapshot = hash && result.snapshot_id && one(state.snapshots, row =>
    row?.snapshot_id === result.snapshot_id && row.content_hash === hash
      && Array.isArray(row.instruments)
      && row.instruments.some(instrument => paperDiscussionSymbol(instrument?.instrument_id) === symbol));
  const intent = firstForSymbol(result.intent_summaries);
  const accepted = firstForSymbol(result.automatic_acceptances);
  const acceptance = result.acceptance_binding?.task_key === task.task_key
    && result.acceptance_binding.schedule_id === task.schedule_id
    && result.acceptance_binding.manifest_version === task.manifest_version
    && (!intent || accepted?.action === intent.action) ? accepted : null;
  if (!snapshot && !intent && !acceptance) return section(`<p class="field-hint">${waiting}</p>`);

  const failedResearch = team && ['FAILED', 'BLOCKED'].includes(team.status)
    && result.code === 'TEAM_RUNTIME_RESEARCH_FAILED';
  const count = team ? PAPER_HOME_ROLES.filter(([role]) =>
    one(state.research_team.roles_latest, row => row?.role_kind === 'MODEL' && row.role_id === role)?.status === 'COMPLETED').length : null;
  const pending = '待证（本轮无对应回执）';
  const fields = [
    ['标的', homeSymbolFor(symbol)],
    ['调度任务 ID', task.task_key],
    ['同轮快照', result.snapshot_id || pending],
    ['快照资料截止', snapshot?.cutoff ? when(snapshot.cutoff) : pending],
    ['快照来源', snapshot?.source_provider_id || pending],
    ['快照用途', snapshot?.research_eligible === true ? '已标记可用于研究，撮合资格另核对' :
      snapshot?.research_eligible === false ? '未获研究资格' : pending],
    ['团队运行 ID', team?.run_id || pending],
    ['研究角色（整轮）', team ? `${count}/5 已完成 · ${PAPER_HOME_RESEARCH_STATUS.get(team.status) || team.status}` : pending],
    ...(failedResearch ? [['研究拒绝', result.runner_reason || result.code]] : []),
    ['所选标的意图', intent?.action || acceptance?.action || (failedResearch ? '未进入意图' : pending)],
    ['风控及受理', acceptance?.error?.code || acceptance?.receipt?.reason_code || acceptance?.status
      || (failedResearch ? '未进入风控' : pending)],
    ['模拟订单', acceptance?.receipt?.order_id || (failedResearch ? '未进入订单'
      : ['HOLD', 'NO_ORDER'].includes(acceptance?.status) ? '未生成订单' : pending)],
  ];
  return section(`<dl class="deflist">${fields.map(([label, value]) =>
    `<div><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join('')}</dl>
    <p class="field-hint">本区读取已保存的调度、团队和快照回执。展开面板或切换图表不会发送研究请求。快照时间是资料截止时间。</p>`);
}

function paperHomeRound(ledger, run) {
  const orders = ledgerRows(ledger).orders;
  const ordersKnown = ledger && (Array.isArray(ledger.orders) || isHomeRecord(ledger.orders));
  const fills = orders.flatMap(ledgerFillRows);
  const tasks = [
    ['研究', run ? PAPER_HOME_RESEARCH_STATUS.get(run.status) || '状态待核对' : '尚无研究回执', 'team', '查看研究 ›'],
    ['订单', ordersKnown ? (orders.length ? `账户记录 ${orders.length} 笔` : '账户暂无订单') : '账户订单未核对', 'ledger', '查看订单 ›'],
    ['成交', fills.length ? `账户可见 ${fills.length} 笔` : '暂无可见成交记录', 'ledger', '查看成交 ›'],
  ];
  return `<section class="card paper-home-round" aria-labelledby="paper-home-round-title">
    <h2 id="paper-home-round-title">最近一轮</h2>
    <p class="field-hint">研究单独记录；下方订单和成交为当前账户记录，不默认归入这轮研究。</p>
    <ul>${tasks.map(([label, status, view, link]) =>
      `<li><div><strong>${label}</strong><span>${status}</span></div>${ledger ? paperHomeNav(view, link) : ''}</li>`
    ).join('')}</ul>
  </section>`;
}

function renderPaperHomeControlGate(ledger, state) {
  if (isPaperHome() && state?.local_sandbox?.enabled === true) {
    return renderHomeConversationPanel(state);
  }
  const setupComplete = Boolean(ledger);
  const observation = currentPaperStrategyObservation(state);
  const title = setupComplete ? '主控对话等待首次启动确认' : '请先完成首次模拟账户设置';
  const guidance = setupComplete
    ? '当前账户与账本已核对；完成账户准备并按现有流程确认首次启动后，主控对话才会启用。此等待页不会读取对话历史或发送消息。'
    : '完成首次模拟账户设置后，首页才会核对当前账户与账本并启用主控对话。在核对前不会读取账户对话或历史；仍可维护看盘自选，或选择已保存的模型进行纯文本对话。';
  return `<section class="home-conversation home-conversation-inline home-control-entrypoints home-control-disabled" data-home-conversation aria-labelledby="paper-home-control-gate-title">
    <h3 id="paper-home-control-gate-title">模拟盘主控入口</h3>
    ${isPaperHome() ? renderSandboxStatusControl(state?.local_sandbox) : ''}
    <p class="lock-hint">${title}</p>
    <p class="field-hint">${guidance}</p>
    ${restoredResearchDocumentScope(state) ? `<link rel="stylesheet" href="${RESEARCH_DOCUMENTS_CSS}"><div data-restored-research-documents></div>` : ''}
    ${homeConversationNoticeMarkup()}${homeOrderNoticeMarkup()}
    ${personalReplyMarkup()}<div class="home-message-composer"><label for="home-chat-message">主控消息</label>
    <textarea class="input" id="home-chat-message" data-home-chat-input="message" rows="2"
      placeholder="${state?.local_sandbox?.enabled ? '输入策略问题或下单指令，如：买入002023.SZ 100股并制定策略' : '添加自选 600519.SH'}"${observation ? ' disabled' : ''}>${esc(homeChatMessageDraft)}</textarea>
    ${observation ? '' : renderHomeOfflineModelSwitchHint(state)}
    <div class="toolbar-inline home-send-bar">${renderHomeRecipient(state, paperRoleAskInFlight)}${observation ? '' : renderHomePersonalModelOptions(false, { selected: homeChatModelFor(state) }) + renderHomeSendBarModelPicker(state, paperRoleAskInFlight) + renderHomeSendBarThinkingPicker(paperRoleAskInFlight, { selected: homeChatModelFor(state) }) + renderHomeContextPicker(homeChatModelFor(state), 'home-send-context', '上下文预算', paperRoleAskInFlight)}<button type="button" class="btn btn-primary" data-home-act="send-message"${homePersonalBusy || paperRoleAskInFlight || (observation && !observation.endpoint) ? ' disabled' : ''}>${observation ? '提交观察研究' : '发送消息'}</button><span class="field-hint">${esc(observation?.hint || '')}</span></div></div>
    ${renderHomeWatchlistProposal(state)}
    ${renderHomeStrategyChat(state)}

    ${renderPaperRoleAsk(state)}
    ${state.account_setup?.status === 'INITIALIZED' ? renderHomeStrategyDraft(state) : ''}
    <button type="button" class="btn btn-primary" data-act="nav" data-view="setup">${setupComplete ? '查看账户准备与启动条件' : '前往完成首次账户设置'}</button>
    <p class="field-hint">模型服务、数据来源和凭据只在安全设置页管理：<a href="/settings.html?advanced=1#named-model-services">打开设置</a>。凭据不会进入首页对话。</p>
  </section>`;
}



let paperHomeSection = 'overview';

function selectPaperHomeSection(button) {
  const view = button.closest('.paper-home-pro');
  const section = button.dataset.proSection;
  if (!view || !['overview', 'team'].includes(section)) return;
  paperHomeSection = section;
  view.dataset.proActive = section;
  for (const control of view.querySelectorAll('[data-pro-section]')) {
    control.setAttribute('aria-pressed', String(control === button));
  }
  const panel = view.querySelector(section === 'team' ? '#pro-team' : '#pro-overview');
  const focus = section === 'team' ? panel?.querySelector('#home-chat-message:not(:disabled)') : null;
  (focus || panel)?.focus();
}

// ---------------------------------------------------------------------------
// First-launch model onboarding (90f9d57): triggered strictly when
// GET /api/workbench reports first_model_setup.required === true.
// Never presets a concrete model ID; never stores or echoes api_key.
// ---------------------------------------------------------------------------
const FIRST_MODEL_LOCAL_PRESETS = Object.freeze([
  { id: 'lm-studio', label: 'LM Studio', base_url: 'http://127.0.0.1:1234/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL' },
  { id: 'ollama', label: 'Ollama', base_url: 'http://127.0.0.1:11434/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL' },
  { id: 'llama-cpp', label: 'llama.cpp', base_url: 'http://127.0.0.1:8080/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL' },
  { id: 'custom-local', label: '自定义本机兼容服务', base_url: 'http://127.0.0.1:8000/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL' },
]);
const FIRST_MODEL_REMOTE_PRESETS = Object.freeze([
  { id: 'openai', label: 'OpenAI', base_url: 'https://api.openai.com/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'deepseek', label: 'DeepSeek', base_url: 'https://api.deepseek.com/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'qwen', label: '通义千问（中国内地）', base_url: 'https://dashscope.aliyuncs.com/compatible-mode/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'kimi', label: 'Kimi', base_url: 'https://api.moonshot.cn/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'zhipu', label: '智谱 GLM', base_url: 'https://open.bigmodel.cn/api/paas/v4', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'minimax', label: 'MiniMax', base_url: 'https://api.minimax.io/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'mimo-token-plan', label: '小米 MiMo（Token Plan 中国区）', base_url: 'https://token-plan-cn.xiaomimimo.com/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'mimo', label: '小米 MiMo（按量）', base_url: 'https://api.xiaomimimo.com/v1', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'anthropic', label: 'Anthropic Claude', base_url: 'https://api.anthropic.com/v1', protocol: 'anthropic-messages', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'google-gemini', label: 'Google Gemini', base_url: 'https://generativelanguage.googleapis.com/v1beta', protocol: 'google-gemini-generate-content', deployment: 'USER_CONFIGURED_REMOTE' },
  { id: 'custom-remote', label: '自定义云端兼容服务', base_url: '', protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE' },
]);
const FIRST_MODEL_PROTOCOLS = Object.freeze([
  ['openai-chat-completions', 'OpenAI Chat Completions'],
  ['openai-responses', 'OpenAI Responses'],
  ['anthropic-messages', 'Anthropic Messages'],
  ['google-gemini-generate-content', 'Gemini GenerateContent'],
]);

function defaultFirstModelSetupState() {
  const initial = FIRST_MODEL_REMOTE_PRESETS.find(preset => preset.id === 'deepseek');
  return {
    mode: 'remote',
    presetId: initial.id,
    base_url: initial.base_url,
    protocol: initial.protocol,
    model: '',
    display_name: '',
    discoveredModels: [],
    discoverBusy: false,
    discoverMessage: '',
    busy: false,
    error: '',
    errorCode: '',
    statusMessage: '',
    pendingCommandKey: '',
  };
}

let firstModelSetupState = defaultFirstModelSetupState();
let pendingFirstModelChatDefault = null;

function firstModelPresetsFor(mode) {
  return mode === 'remote' ? FIRST_MODEL_REMOTE_PRESETS : FIRST_MODEL_LOCAL_PRESETS;
}

function firstModelProviderType(protocol) {
  if (protocol === 'anthropic-messages') return 'anthropic';
  if (protocol === 'google-gemini-generate-content') return 'google-gemini';
  return 'openai-compatible';
}

function redactFirstModelSecret(text, apiKey) {
  const raw = String(text || '');
  return apiKey && raw.includes(apiKey) ? raw.split(apiKey).join('[已隐藏]') : raw;
}

function firstModelSetupErrorInfo(error, apiKey = '') {
  const rawCode = String(error?.body?.error || error?.body?.code || error?.code || error?.message || '').trim();
  const code = /^[A-Z][A-Z0-9_]{0,95}$/.test(rawCode) ? rawCode : 'FIRST_MODEL_SETUP_FAILED';
  const messages = {
    FIRST_MODEL_SETUP_KEY_REQUIRED: '云端模型需要填写 API Key 后才能验证并保存。',
    FIRST_MODEL_SETUP_CONNECTION_UNREACHABLE: '无法连接到目标模型服务；请确认本机服务已启动或云端地址可访问后重试。',
    FIRST_MODEL_SETUP_CONNECTION_TIMEOUT: '连接模型服务超时；请确认服务已就绪后重试。',
    FIRST_MODEL_SETUP_CONNECTION_AUTH_FAILED: '模型服务鉴权未通过；请核对 API Key 是否正确。',
    FIRST_MODEL_SETUP_CONNECTION_MODEL_NOT_FOUND: '目标服务未找到该模型 ID；请先点「发现模型」或核对模型名称后重试。',
    FIRST_MODEL_SETUP_CONNECTION_REDIRECT_REJECTED: '服务地址发生未受信任重定向，已被安全拒绝；请核对 Base URL。',
    FIRST_MODEL_SETUP_CONNECTION_UNAVAILABLE: '模型连接验证暂不可用；请检查服务状态后重试。',
    FIRST_MODEL_SETUP_NOT_REQUIRED: '当前档案无需首次配置，正在刷新进入首页…',
    FIRST_MODEL_SETUP_IN_PROGRESS: '首次模型配置正在提交中，请稍候。',
    FIRST_MODEL_SETUP_COMMAND_CONFLICT: '本次配置内容已变化，请再次点击「测试并保存」以提交最新配置。',
    FIRST_MODEL_SETUP_STORAGE_UNAVAILABLE: '本地受保护存储暂不可用，配置未保存；请稍后重试。',
    FIRST_MODEL_SETUP_REQUEST_INVALID: '输入项不完整或格式无效；请检查服务地址、协议和模型 ID。',
  };
  return {
    code,
    message: redactFirstModelSecret(messages[code] || '连接测试或保存未完成；请核对服务地址、模型 ID 与网络状态后重试。', apiKey),
  };
}

export function isFirstModelSetupRequired(state) {
  return Boolean(isPaperHome() && state?.first_model_setup?.required === true);
}

function renderFirstModelDiscoverRegion() {
  const s = firstModelSetupState;
  const isLocal = s.mode !== 'remote';
  const options = s.discoveredModels.map((id) =>
    `<option value="${esc(id)}"${id === s.model ? ' selected' : ''}>${esc(id)}</option>`
  ).join('');
  return `<div class="first-model-discover" data-first-model-discover-region>
    <div class="toolbar-inline">
      <button type="button" class="btn btn-sm" data-first-model-act="discover"${s.busy || s.discoverBusy ? ' disabled' : ''}>${s.discoverBusy ? '正在读取模型目录…' : isLocal ? '发现本机运行中的模型' : '读取该服务可用模型列表'}</button>
      ${s.discoveredModels.length ? `<select class="select" id="first-model-discovered" data-first-model-discovered aria-label="从目录选择模型"${s.busy ? ' disabled' : ''}><option value="">从目录选择模型（共 ${s.discoveredModels.length} 个）</option>${options}</select>` : ''}
    </div>
    ${s.discoverMessage ? `<p class="field-hint" data-first-model-discover-status role="status">${esc(s.discoverMessage)}</p>` : ''}
  </div>`;
}

function renderFirstModelStatusRegion() {
  const s = firstModelSetupState;
  return `<div class="first-model-status" data-first-model-status role="status" aria-live="polite">
    ${s.statusMessage ? `<p class="field-hint">${esc(s.statusMessage)}</p>` : ''}
    ${s.error ? `<p class="lock-hint">${esc(s.error)}</p>` : ''}
    ${s.errorCode ? `<details class="workbench-details"><summary>技术详情</summary><p class="field-hint">原因码：<code>${esc(s.errorCode)}</code></p></details>` : ''}
  </div>`;
}

export function renderFirstModelSetupCard(_state) {
  const s = firstModelSetupState;
  const isLocal = s.mode !== 'remote';
  const presets = firstModelPresetsFor(s.mode);
  const presetOptions = presets.map((item) =>
    `<option value="${esc(item.id)}"${item.id === s.presetId ? ' selected' : ''}>${esc(item.label)}</option>`
  ).join('');
  const protocolOptions = FIRST_MODEL_PROTOCOLS.map(([id, label]) =>
    `<option value="${esc(id)}"${id === s.protocol ? ' selected' : ''}>${esc(label)}</option>`
  ).join('');
  const advancedOpen = paperHomeDetailOpen('[data-first-model-advanced]');
  return `<section class="card first-model-setup" data-first-model-setup aria-labelledby="first-model-setup-title">
    <div class="card-h">
      <div>
        <h2 id="first-model-setup-title">第 1 步：连接 AI 模型</h2>
        <div class="sub">选择服务并测试连接，保存后可用于首页聊天与研究。</div>
      </div>
    </div>
    <div class="card-b">
      <div class="first-model-mode-tabs" role="group" aria-label="选择模型来源类型">
        <button type="button" class="btn${isLocal ? ' btn-primary' : ''}" data-first-model-mode="local" aria-pressed="${isLocal}"${s.busy ? ' disabled' : ''}>本机模型</button>
        <button type="button" class="btn${!isLocal ? ' btn-primary' : ''}" data-first-model-mode="remote" aria-pressed="${!isLocal}"${s.busy ? ' disabled' : ''}>云端模型</button>
      </div>
      <form class="first-model-form" data-first-model-form novalidate>
        <label class="field" for="first-model-preset">
          <span>${isLocal ? '本机服务类型' : '云端厂商'}</span>
          <select class="select" id="first-model-preset" data-first-model-preset${s.busy ? ' disabled' : ''}>${presetOptions}</select>
        </label>
        ${!isLocal ? `<label class="field" for="first-model-api-key">
          <span>API Key（必填）</span>
          <input class="input" id="first-model-api-key" type="password" autocomplete="new-password" data-first-model-field="api_key" placeholder="粘贴该厂商的 API Key（仅提交验证保存，不回传）"${s.busy ? ' disabled' : ''}>
        </label>` : ''}
        <label class="field" for="first-model-id">
          <span>模型 ID</span>
          <input class="input" id="first-model-id" type="text" autocomplete="off" maxlength="512" data-first-model-field="model" value="${esc(s.model)}" placeholder="${isLocal ? '点击下方发现运行中的模型，或手填模型 ID' : '填写该厂商的模型 ID（不预设型号）'}"${s.busy ? ' disabled' : ''}>
        </label>
        ${s.presetId === 'deepseek' || ['mimo', 'mimo-token-plan'].includes(s.presetId) ? `<div class="toolbar-inline" aria-label="常用模型">${(s.presetId === 'deepseek' ? ['deepseek-chat', 'deepseek-reasoner'] : ['mimo-v2.6-flash']).map(model => `<button type="button" class="btn btn-sm" data-first-model-choice="${esc(model)}"${s.busy ? ' disabled' : ''}>${esc(model)}</button>`).join('')}</div>` : ''}
        ${renderFirstModelDiscoverRegion()}
        <details class="first-model-advanced" data-first-model-advanced${advancedOpen}>
          <summary>高级地址与参数</summary>
          <div class="first-model-advanced-body">
            <label class="field" for="first-model-base-url">
              <span>服务端点（Base URL）</span>
              <input class="input" id="first-model-base-url" type="url" autocomplete="off" maxlength="512" data-first-model-field="base_url" value="${esc(s.base_url)}" placeholder="${isLocal ? 'http://127.0.0.1:1234/v1' : 'https://api.example.com/v1'}"${s.busy ? ' disabled' : ''}>
            </label>
            <label class="field" for="first-model-protocol">
              <span>接口协议</span>
              <select class="select" id="first-model-protocol" data-first-model-field="protocol"${s.busy ? ' disabled' : ''}>${protocolOptions}</select>
            </label>
            <label class="field" for="first-model-display-name">
              <span>连接名称（可选）</span>
              <input class="input" id="first-model-display-name" type="text" autocomplete="off" maxlength="128" data-first-model-field="display_name" value="${esc(s.display_name)}" placeholder="可选，便于在首页发送栏区分"${s.busy ? ' disabled' : ''}>
            </label>
            ${isLocal ? `<label class="field" for="first-model-api-key">
              <span>本机鉴权 Key（可选，无鉴权留空）</span>
              <input class="input" id="first-model-api-key" type="password" autocomplete="new-password" data-first-model-field="api_key" placeholder="如本机服务无需鉴权请留空"${s.busy ? ' disabled' : ''}>
            </label>` : ''}
          </div>
        </details>
        ${!isLocal ? `<label class="check first-model-consent">
          <input type="checkbox" id="first-model-allow-sandbox-context"${s.busy ? ' disabled' : ''}>
          允许此模型读取沙盒脱敏上下文（桌面与已绑定微信共享）
        </label>` : ''}
        <div class="toolbar-inline first-model-actions">
          <button type="submit" class="btn btn-primary" id="first-model-save" data-first-model-act="save"${s.busy ? ' disabled' : ''}>${s.busy ? '正在测试并保存…' : '测试并保存'}</button>
          <span class="field-hint">仅测试连接并保存默认模型，不启动 Paper 模拟撮合，不开启券商或实盘。</span>
        </div>
        ${renderFirstModelStatusRegion()}
      </form>
    </div>
  </section>`;
}

function repaintFirstModelSetup(root) {
  const host = root?.querySelector?.('[data-first-model-setup]')
    || globalThis.document?.querySelector?.('[data-first-model-setup]');
  if (host) host.outerHTML = renderFirstModelSetupCard(getState() || {});
}

function updateFirstModelStatusInPlace(root) {
  const host = root?.querySelector?.('[data-first-model-setup]')
    || globalThis.document?.querySelector?.('[data-first-model-setup]');
  if (!host) return;
  const statusEl = host.querySelector?.('[data-first-model-status]');
  if (statusEl) statusEl.outerHTML = renderFirstModelStatusRegion();
  const consent = host.querySelector?.('#first-model-allow-sandbox-context');
  if (consent) consent.disabled = firstModelSetupState.busy;
  const saveBtn = host.querySelector?.('#first-model-save');
  if (saveBtn) {
    saveBtn.disabled = firstModelSetupState.busy;
    saveBtn.textContent = firstModelSetupState.busy ? '正在测试并保存…' : '测试并保存';
  }
}

function updateFirstModelDiscoverInPlace(root) {
  const host = root?.querySelector?.('[data-first-model-setup]')
    || globalThis.document?.querySelector?.('[data-first-model-setup]');
  if (!host) return;
  const region = host.querySelector?.('[data-first-model-discover-region]');
  if (region) region.outerHTML = renderFirstModelDiscoverRegion();
}

function setFirstModelMode(mode, root) {
  if (firstModelSetupState.busy) return;
  const normalized = mode === 'remote' ? 'remote' : 'local';
  const preset = firstModelPresetsFor(normalized)[0];
  const keyInput = root?.querySelector?.('#first-model-api-key')
    || globalThis.document?.getElementById?.('first-model-api-key');
  if (keyInput) keyInput.value = '';
  firstModelSetupState = {
    ...defaultFirstModelSetupState(),
    mode: normalized,
    presetId: preset.id,
    base_url: preset.base_url,
    protocol: preset.protocol,
  };
  repaintFirstModelSetup(root);
}

function setFirstModelPreset(presetId, root) {
  if (firstModelSetupState.busy) return;
  const preset = firstModelPresetsFor(firstModelSetupState.mode).find((item) => item.id === presetId);
  if (!preset) return;
  const keyInput = root?.querySelector?.('#first-model-api-key')
    || globalThis.document?.getElementById?.('first-model-api-key');
  if (keyInput) keyInput.value = '';
  firstModelSetupState.presetId = preset.id;
  firstModelSetupState.model = '';
  firstModelSetupState.base_url = preset.base_url;
  firstModelSetupState.protocol = preset.protocol;
  firstModelSetupState.discoveredModels = [];
  firstModelSetupState.discoverMessage = '';
  firstModelSetupState.error = '';
  firstModelSetupState.errorCode = '';
  firstModelSetupState.statusMessage = '';
  firstModelSetupState.pendingCommandKey = '';
  repaintFirstModelSetup(root);
}

function setFirstModelField(field, value, root) {
  if (firstModelSetupState.busy) return;
  firstModelSetupState.pendingCommandKey = '';
  if (firstModelSetupState.error || firstModelSetupState.errorCode) {
    firstModelSetupState.error = '';
    firstModelSetupState.errorCode = '';
    updateFirstModelStatusInPlace(root);
  }
  if (field === 'api_key') return; // Never persist api_key in module state.
  if (['model', 'base_url', 'protocol', 'display_name'].includes(field)) {
    const next = String(value ?? '');
    if (field !== 'display_name' && firstModelSetupState[field] !== next) {
      const consent = root?.querySelector?.('#first-model-allow-sandbox-context')
        || globalThis.document?.getElementById?.('first-model-allow-sandbox-context');
      if (consent) consent.checked = false;
    }
    firstModelSetupState[field] = next;
  }
}

async function discoverFirstModelDirectory(root, { apiKeyOverride } = {}) {
  if (firstModelSetupState.busy || firstModelSetupState.discoverBusy) return;
  const host = root?.querySelector?.('[data-first-model-setup]')
    || globalThis.document?.querySelector?.('[data-first-model-setup]');
  const baseUrl = String(host?.querySelector?.('#first-model-base-url')?.value ?? firstModelSetupState.base_url).trim();
  const protocol = String(host?.querySelector?.('#first-model-protocol')?.value ?? firstModelSetupState.protocol).trim();
  const deployment = firstModelSetupState.mode === 'remote' ? 'USER_CONFIGURED_REMOTE' : 'USER_CONFIGURED_LOCAL';
  const apiKey = typeof apiKeyOverride === 'string'
    ? apiKeyOverride
    : String(host?.querySelector?.('#first-model-api-key')?.value || '');
  if (!baseUrl) {
    firstModelSetupState.discoverMessage = '请先在「高级地址与参数」填写服务端点（Base URL）。';
    updateFirstModelDiscoverInPlace(root);
    return;
  }
  if (deployment === 'USER_CONFIGURED_REMOTE' && !apiKey.trim()) {
    firstModelSetupState.discoverMessage = '云端服务读取模型目录前请先填写 API Key，或直接手动填写模型 ID。';
    updateFirstModelDiscoverInPlace(root);
    return;
  }
  firstModelSetupState.discoverBusy = true;
  firstModelSetupState.discoverMessage = '正在探测模型目录（不保存配置）…';
  updateFirstModelDiscoverInPlace(root);
  try {
    const result = await listProviderModels({
      provider_type: firstModelProviderType(protocol),
      base_url: baseUrl,
      deployment,
      protocol,
      timeout: 5,
      api_key: apiKey,
    });
    const rawList = Array.isArray(result?.model_details) && result.model_details.length
      ? result.model_details
      : Array.isArray(result?.models) ? result.models : [];
    const ids = [...new Set(rawList.map((item) => {
      if (typeof item === 'string') return item.trim();
      return String(item?.id || item?.model_id || '').trim();
    }).filter(Boolean))];
    firstModelSetupState.discoveredModels = ids;
    firstModelSetupState.discoverMessage = ids.length
      ? `发现 ${ids.length} 个模型；请在下方列表选择或手动输入模型 ID。`
      : '目标服务未返回可用模型列表；请手动输入模型 ID 后点击「测试并保存」。';
  } catch (error) {
    firstModelSetupState.discoveredModels = [];
    const raw = redactFirstModelSecret(error?.code || error?.message || '', apiKey);
    firstModelSetupState.discoverMessage = `模型目录读取失败${raw ? `（${raw}）` : ''}；请确认服务已启动，或直接手动填写模型 ID。`;
  } finally {
    firstModelSetupState.discoverBusy = false;
    updateFirstModelDiscoverInPlace(root);
  }
}

async function submitFirstModelSetup(root, { apiKeyOverride } = {}) {
  if (firstModelSetupState.busy) return null;
  const host = root?.querySelector?.('[data-first-model-setup]')
    || globalThis.document?.querySelector?.('[data-first-model-setup]');
  const keyInput = host?.querySelector?.('#first-model-api-key');
  const deployment = firstModelSetupState.mode === 'remote' ? 'USER_CONFIGURED_REMOTE' : 'USER_CONFIGURED_LOCAL';
  const allowSandboxContext = deployment === 'USER_CONFIGURED_REMOTE'
    && host?.querySelector?.('#first-model-allow-sandbox-context')?.checked === true;
  const baseUrl = String(host?.querySelector?.('#first-model-base-url')?.value ?? firstModelSetupState.base_url).trim();
  const protocol = String(host?.querySelector?.('#first-model-protocol')?.value ?? firstModelSetupState.protocol).trim();
  const model = String(host?.querySelector?.('#first-model-id')?.value ?? firstModelSetupState.model).trim();
  const displayName = String(host?.querySelector?.('#first-model-display-name')?.value ?? firstModelSetupState.display_name).trim();
  const apiKey = typeof apiKeyOverride === 'string' ? apiKeyOverride : String(keyInput?.value || '');

  firstModelSetupState.base_url = baseUrl;
  firstModelSetupState.protocol = protocol;
  firstModelSetupState.model = model;
  firstModelSetupState.display_name = displayName;

  if (!baseUrl) {
    firstModelSetupState.error = '请展开「高级地址与参数」填写有效的服务端点（Base URL）。';
    firstModelSetupState.errorCode = 'FIRST_MODEL_SETUP_REQUEST_INVALID';
    updateFirstModelStatusInPlace(root);
    return null;
  }
  if (!model) {
    firstModelSetupState.error = '请先输入或从发现列表选择一个模型 ID（首启不预设具体型号）。';
    firstModelSetupState.errorCode = 'FIRST_MODEL_SETUP_REQUEST_INVALID';
    updateFirstModelStatusInPlace(root);
    return null;
  }
  if (deployment === 'USER_CONFIGURED_REMOTE' && !apiKey.trim()) {
    firstModelSetupState.error = '云端模型请先填写 API Key。';
    firstModelSetupState.errorCode = 'FIRST_MODEL_SETUP_KEY_REQUIRED';
    updateFirstModelStatusInPlace(root);
    return null;
  }

  // Exact 90f9d57 config envelope: required {deployment, protocol, base_url, model},
  // optional non-empty {api_key, display_name}; no extra keys (no provider_type).
  const config = { deployment, protocol, base_url: baseUrl, model };
  if (displayName) config.display_name = displayName;
  if (apiKey.trim()) config.api_key = apiKey;

  if (!firstModelSetupState.pendingCommandKey) {
    firstModelSetupState.pendingCommandKey = newCommandKey();
  }
  const commandKey = firstModelSetupState.pendingCommandKey;
  firstModelSetupState.busy = true;
  firstModelSetupState.error = '';
  firstModelSetupState.errorCode = '';
  firstModelSetupState.statusMessage = '正在连接测试并保存初始默认模型…';
  updateFirstModelStatusInPlace(root);

  try {
    const result = await testAndSaveFirstModelSetup(config, commandKey, allowSandboxContext);
    if (result?.status !== 'SAVED' || result?.first_model_setup?.required !== false) {
      throw Object.assign(new Error('FIRST_MODEL_SETUP_UNCONFIRMED'), { code: 'FIRST_MODEL_SETUP_UNCONFIRMED' });
    }
    if (keyInput) keyInput.value = '';
    const chatDefault = result?.defaults?.personal_chat;
    const savedChatDefault = chatDefault && typeof chatDefault.model === 'string' && chatDefault.model.trim()
      ? { service_id: String(chatDefault.service_id || 'default'), model: chatDefault.model.trim() }
      : null;
    if (savedChatDefault) pendingFirstModelChatDefault = savedChatDefault;
    firstModelSetupState = defaultFirstModelSetupState();
    homePersonalOptions = null;
    await refresh({ afterMutation: true });
    if (savedChatDefault) {
      pendingFirstModelChatDefault = savedChatDefault;
      homePersonalModel = homePersonalOptionId(savedChatDefault);
      homeRecipient = 'personal';
      const liveRoot = root || globalThis.document?.getElementById?.('view-root');
      if (liveRoot && !homePersonalLoading && !homePersonalBusy) {
        await loadHomePersonalModels(liveRoot);
      }
    }
    if (allowSandboxContext && typeof result.sandbox_authorization_notice === 'string'
        && result.sandbox_authorization_notice.trim()) {
      notice('模型已保存', result.sandbox_authorization_notice);
    }
    return result;
  } catch (error) {
    const info = firstModelSetupErrorInfo(error, apiKey);
    firstModelSetupState.busy = false;
    firstModelSetupState.statusMessage = '';
    if (info.code === 'FIRST_MODEL_SETUP_NOT_REQUIRED') {
      if (keyInput) keyInput.value = '';
      firstModelSetupState = defaultFirstModelSetupState();
      await refresh({ afterMutation: true });
      return null;
    }
    if (info.code === 'FIRST_MODEL_SETUP_COMMAND_CONFLICT') {
      firstModelSetupState.pendingCommandKey = '';
    }
    firstModelSetupState.error = info.message;
    firstModelSetupState.errorCode = info.code;
    updateFirstModelStatusInPlace(root);
    return null;
  }
}

export const firstModelSetupActions = {
  setMode: setFirstModelMode,
  setPreset: setFirstModelPreset,
  setField: setFirstModelField,
  discover: discoverFirstModelDirectory,
  submit: submitFirstModelSetup,
  reset: () => {
    firstModelSetupState = defaultFirstModelSetupState();
    pendingFirstModelChatDefault = null;
  },
};

// ---------------------------------------------------------------------------
// Read-only account research entry on Paper Home (907cc36):
// Independent of Paper auto-execution start. Eligibility comes strictly from
// POST /api/workbench/account_research_status; never guessed from Paper state.
// ---------------------------------------------------------------------------
function defaultHomeAccountResearchState() {
  return {
    accountId: '',
    loading: false,
    running: false,
    status: null,
    result: null,
    statusError: '',
    statusErrorCode: '',
    runError: '',
    runErrorCode: '',
    unsupported: false,
  };
}

let homeAccountResearchState = defaultHomeAccountResearchState();
let homeAccountResearchSequence = 0;

function syncHomeAccountResearchScope(state) {
  const accountId = homeAccountId(state || {});
  if (homeAccountResearchState.accountId && homeAccountResearchState.accountId !== accountId) {
    homeAccountResearchSequence += 1;
    homeAccountResearchState = defaultHomeAccountResearchState();
  }
  return accountId;
}

function accountResearchReasonText(code) {
  const key = String(code || '').trim();
  if (!key) return '';
  const map = {
    ACCOUNT_RESEARCH_DATA_OWNER_REQUIRED: '当前账户尚未完成基础配置，暂无法读取留存行情。',
    ACCOUNT_RESEARCH_MODEL_SETTINGS_UNAVAILABLE: '受保护的模型配置暂不可读取，请刷新后重试。',
    ACCOUNT_RESEARCH_MODEL_NOT_CONFIGURED: '尚未配置并启用默认研究模型；请先在设置页保存模型服务。',
    ACCOUNT_RESEARCH_MODEL_CONNECTION_INVALID: '已保存的模型服务地址或协议无效，请在设置页核对后保存。',
    ACCOUNT_RESEARCH_MODEL_CREDENTIAL_REQUIRED: '云端研究模型缺少 API Key，请在设置页补齐后保存。',
    LOCAL_RESEARCH_HOST_NOT_PREPARED: '只读研究本地宿主尚未准备；无需开启模拟撮合，请先完成账户基础准备。',
    ACCOUNT_RESEARCH_RETAINED_TRADING_DAY_UNAVAILABLE: '尚无已留存的交易日日线快照，当前无法启动只读研究。',
    ACCOUNT_RESEARCH_RETAINED_INPUT_UNAVAILABLE: '所选交易日的留存行情暂不可用；不把旧行情当作当天数据。',
    ACCOUNT_RESEARCH_RETAINED_DISCOVERY_FAILED: '读取留存交易日列表失败，请刷新状态后重试。',
    ACCOUNT_RESEARCH_CLOCK_UNAVAILABLE: '时钟状态暂不可核验，请刷新状态后重试。',
    ACCOUNT_RESEARCH_MODEL_TIMEOUT: '模型响应超时，已保留部分研究报告；可稍后重新点击「开始研究」。',
    ACCOUNT_RESEARCH_LOCAL_MODEL_REQUIRED: '当前时钟未验证，严格只读研究仅允许本机模型；可切回本机模型，或开启上方「本地沙盒模拟」使用当前模型做沙盒快速研究。',
    ACCOUNT_RESEARCH_MODEL_INPUT_NOT_QUALIFIED: '所选交易日尚无获准给当前模型使用的留存日线输入；可刷新行情，或开启「本地沙盒模拟」运行沙盒快速研究。',
    ACCOUNT_REVIEW_CLOSE_NOT_REACHED: '目标交易日尚未收盘，暂未生成收盘复盘输入。',
    MODEL_CAPABILITY_NOT_READY: '当前账户绑定的研究模型尚未就绪；请检查模型设置，或开启本地沙盒模式使用已保存模型研究。',
    ACCOUNT_REVIEW_DISPLAY_ONLY_NOT_MODEL_AUTHORIZED: '当前行情来源仅具备展示授权，未调用模型；已输出部分报告并保留新闻/历史核对。',
    MODEL_CONFIGURATION_SAVE_REQUIRED: '尚未保存默认研究模型；请先在设置页配置模型服务。',
    MODEL_RUNTIME_NOT_QUIESCENT: '研究模型正在执行其他任务，请稍后再试。',
    MODEL_EXPLANATION_UNAVAILABLE: '模型本次未能返回可用解读，已保留部分研究报告。',
    MODEL_NOT_CONFIGURED: '尚未配置可用研究模型，仅生成部分报告（未调用模型）。',
    MODEL_BUSY_RETRY: '模型服务正忙，请稍后重试。',
    PROBE_TIMEOUT: '可信授时超时，已按本机未验证时钟继续只读研究（不可下单）。',
    CLOCK_NOT_TRUSTED: '本机校时尚未通过，已降级为只读研究口径（不可下单）。',
    PAPER_TRUSTED_CLOCK_STALE: '可信时钟样本已过期，已降级为只读研究口径（不可下单）。',
  };
  return map[key] || '当前尚未满足完整只读研究条件，请查看技术详情。';
}

function isAccountResearchClockDegraded(status, result) {
  const close = result?.report?.sections?.close_research;
  return Boolean(
    status?.clock_degraded === true
    || status?.clock_trust === 'UNVERIFIED'
    || status?.clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close?.clock_trust === 'UNVERIFIED'
    || close?.clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close?.observation_clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || (typeof close?.clock_fallback_reason === 'string' && close.clock_fallback_reason.trim())
  );
}

function accountResearchClockBasisText(basis, trust) {
  if (basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED' || trust === 'UNVERIFIED') {
    return '本机未验证时钟（UNVERIFIED）';
  }
  if (basis === 'TRUSTED_CLOCK' && trust === 'VERIFIED') {
    return '可信时钟（VERIFIED）';
  }
  if ((!basis || basis === 'UNKNOWN') && (!trust || trust === 'UNKNOWN')) return '时钟待核验';
  return `${basis || '未知'} / ${trust || '未知'}`;
}

function accountResearchDailyFinalityText(value) {
  if (value === 'VERIFIED') return '已核验（VERIFIED）';
  if (value === 'UNVERIFIED') return '未核验（UNVERIFIED）';
  return value ? String(value) : '待核验';
}

function repaintHomeAccountResearch(root) {
  const host = root?.querySelector?.('[data-home-readonly-research]')
    || globalThis.document?.querySelector?.('[data-home-readonly-research]');
  if (host) host.innerHTML = renderHomeAccountResearchCard(getState() || {});
}

async function loadHomeAccountResearchStatus(root, { date = null } = {}) {
  const state = getState() || {};
  const accountId = syncHomeAccountResearchScope(state);
  if (!isPaperHome() || !accountId || homeAccountResearchState.loading) return null;
  const epoch = homeScopeEpoch;
  const sequence = ++homeAccountResearchSequence;
  homeAccountResearchState.accountId = accountId;
  homeAccountResearchState.loading = true;
  homeAccountResearchState.statusError = '';
  homeAccountResearchState.statusErrorCode = '';
  homeAccountResearchState.unsupported = false;
  repaintHomeAccountResearch(root);
  try {
    const response = await fetchAccountResearchStatus(date);
    if (epoch !== homeScopeEpoch || sequence !== homeAccountResearchSequence) return null;
    if (!isHomeRecord(response) || response.schema !== 'AQN-ACCOUNT-RESEARCH-STATUS/1'
        || response.research_only !== true || response.execution_authority !== false) {
      throw Object.assign(new Error('ACCOUNT_RESEARCH_STATUS_INVALID'), { code: 'ACCOUNT_RESEARCH_STATUS_INVALID' });
    }
    homeAccountResearchState.status = response;
    return response;
  } catch (error) {
    if (epoch !== homeScopeEpoch || sequence !== homeAccountResearchSequence) return null;
    const code = String(error?.body?.error || error?.body?.code || error?.code || error?.message || '').trim();
    if ([400, 404, 405, 501].includes(Number(error?.status))
        || /^(?:ACTION_NOT_SUPPORTED|UNKNOWN_ACTION|NOT_FOUND)$/.test(code)) {
      homeAccountResearchState.unsupported = true;
      homeAccountResearchState.status = null;
    } else {
      homeAccountResearchState.statusError = '未能读取只读研究状态，请点击「刷新研究状态」重试。';
      homeAccountResearchState.statusErrorCode = /^[A-Z][A-Z0-9_]{0,95}$/.test(code) ? code : 'ACCOUNT_RESEARCH_STATUS_UNAVAILABLE';
    }
    return null;
  } finally {
    if (epoch === homeScopeEpoch && sequence === homeAccountResearchSequence) {
      homeAccountResearchState.loading = false;
      repaintHomeAccountResearch(root);
    }
  }
}

async function runHomeAccountResearch(root) {
  const state = getState() || {};
  const accountId = syncHomeAccountResearchScope(state);
  const status = homeAccountResearchState.status;
  if (!isPaperHome() || !accountId || homeAccountResearchState.running || homeAccountResearchState.loading) return null;
  if (status?.can_start !== true || typeof status.date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(status.date)) {
    return null;
  }
  const epoch = homeScopeEpoch;
  const sequence = ++homeAccountResearchSequence;
  homeAccountResearchState.running = true;
  homeAccountResearchState.runError = '';
  homeAccountResearchState.runErrorCode = '';
  repaintHomeAccountResearch(root);
  try {
    const result = await startAccountResearch(status.date);
    if (epoch !== homeScopeEpoch || sequence !== homeAccountResearchSequence) return null;
    if (!isHomeRecord(result) || result.schema !== 'AQN-ACCOUNT-RESEARCH-RESULT/1'
        || !['COMPLETED', 'PARTIAL'].includes(result.state)
        || result.research_only !== true || result.execution_authority !== false
        || !isHomeRecord(result.report)) {
      throw Object.assign(new Error('ACCOUNT_RESEARCH_RESULT_INVALID'), { code: 'ACCOUNT_RESEARCH_RESULT_INVALID' });
    }
    homeAccountResearchState.result = result;
    return result;
  } catch (error) {
    if (epoch !== homeScopeEpoch || sequence !== homeAccountResearchSequence) return null;
    const code = String(error?.body?.error || error?.body?.code || error?.code || error?.message || '').trim();
    const cleanCode = /^[A-Z][A-Z0-9_]{0,95}$/.test(code) ? code : 'ACCOUNT_RESEARCH_START_FAILED';
    homeAccountResearchState.runError = cleanCode === 'REQUEST_TIMEOUT_UNKNOWN'
      ? '本次只读研究等待超时，后台可能仍在处理；请先查看历史复盘或稍后重试。'
      : accountResearchReasonText(cleanCode);
    homeAccountResearchState.runErrorCode = cleanCode;
    return null;
  } finally {
    if (epoch === homeScopeEpoch && sequence === homeAccountResearchSequence) {
      homeAccountResearchState.running = false;
      repaintHomeAccountResearch(root);
    }
  }
}

export function renderHomeAccountResearchCard(state) {
  const accountId = syncHomeAccountResearchScope(state || {});
  if (!isPaperHome() || !accountId) return '';
  const s = homeAccountResearchState;
  const status = s.status;
  const result = s.result;
  const degraded = isAccountResearchClockDegraded(status, result);
  const defaultModel = status?.default_model;
  const rawLocation = String(defaultModel?.location ?? defaultModel?.deployment ?? '').trim().toUpperCase();
  const locationLabel = ['LOCAL', 'USER_CONFIGURED_LOCAL'].includes(rawLocation) ? '本机'
    : ['REMOTE', 'USER_CONFIGURED_REMOTE'].includes(rawLocation) ? '云端' : '';
  const modelLabel = defaultModel && typeof defaultModel.model === 'string' && defaultModel.model.trim()
    ? `${defaultModel.model}${locationLabel ? `（${locationLabel}）` : ''}`
    : status ? '未配置' : s.loading ? '读取中…' : '待读取';
  const canStart = Boolean(
    !s.loading && !s.running && status?.can_start === true
    && typeof status?.date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(status.date)
  );
  const closeSection = result?.report?.sections?.close_research || null;
  const judgment = result?.report?.sections?.judgment_and_deviations || null;
  const resultDay = closeSection?.market_input_day || status?.market_input_day || '待核验';
  const resultFinality = closeSection?.daily_finality || status?.daily_finality || 'UNVERIFIED';
  const resultClockBasis = closeSection?.clock_basis || status?.clock_basis || '';
  const resultClockTrust = closeSection?.clock_trust || status?.clock_trust || '';
  const resultClockFallback = closeSection?.clock_fallback_reason || status?.clock_fallback_reason || '';
  const missingRows = Array.isArray(result?.report?.missing) ? result.report.missing : [];

  let statusLine = '点击「刷新研究状态」核对只读研究默认模型与留存行情。';
  if (s.loading) statusLine = '正在读取只读研究状态（不探测模型服务，不启动模拟撮合）…';
  else if (s.unsupported) statusLine = '当前运行环境尚未开放只读研究接口；可前往历史页查看已保存复盘。';
  else if (s.statusError) statusLine = s.statusError;
  else if (status?.can_start === true) statusLine = '已具备只读研究条件，无需启动 Paper 模拟撮合；点击「开始研究」按留存行情生成报告。';
  else if (status) statusLine = accountResearchReasonText(status.reason_code) || '当前暂不可启动只读研究。';

  const resultMarkup = result ? `<div class="home-readonly-research-result" data-home-readonly-research-result>
    <div class="home-readonly-research-result-head">
      <span class="pill ${result.state === 'COMPLETED' ? 'pill-positive' : 'pill-warning'}">${result.state === 'COMPLETED' ? '只读研究已完成' : '部分研究报告'}</span>
      <strong>${esc(result.report?.date || status?.date || '日期未知')}</strong>
      <span class="field-hint">留存行情日：${esc(resultDay)} · 日线终态：${esc(accountResearchDailyFinalityText(resultFinality))}</span>
    </div>
    ${degraded ? '<div class="home-readonly-clock-badge" data-home-research-result-clock-badge role="note">本机时钟未验证 · 仅供研究参考 · 不可下单</div>' : ''}
    <p class="field-hint">时钟口径：${esc(accountResearchClockBasisText(resultClockBasis, resultClockTrust))} · 权限边界：仅只读研究（research_only=true，execution_authority=false，账本零变更）。</p>
    ${judgment?.status === 'GENERATED' && typeof judgment.text === 'string' && judgment.text.trim()
      ? `<div class="home-readonly-research-answer">${renderHomeMarkdown(judgment.text)}</div>`
      : `<p class="lock-hint" role="status">${esc(accountResearchReasonText(result.reason_code || judgment?.reason) || '本次生成了部分报告，未输出完整模型解读。')}</p>`}
    ${missingRows.length ? `<ul class="field-hint home-readonly-research-missing">${missingRows.slice(0, 6).map((item) => `<li>缺项 · ${esc(item?.source || '未知来源')}：${esc(item?.reason || '未说明')}</li>`).join('')}</ul>` : ''}
    <details class="workbench-details"><summary>研究报告技术详情</summary><pre class="home-research-technical">${esc([
      `协议：${result.schema}`,
      `状态：${result.state}`,
      result.reason_code ? `原因码：${result.reason_code}` : '',
      result.report?.review_id ? `报告 ID：${result.report.review_id}` : '',
      `留存行情日：${resultDay}`,
      `日线终态：${resultFinality}`,
      `时钟基准：${resultClockBasis || '未知'}（${resultClockTrust || '未知'}）`,
      resultClockFallback ? `降级原因：${resultClockFallback}` : '',
      `research_only=${String(result.research_only)} · execution_authority=${String(result.execution_authority)}`,
    ].filter(Boolean).join('\n'))}</pre></details>
  </div>` : '';

  return `<section class="card home-readonly-research" aria-labelledby="home-readonly-research-title" aria-busy="${s.loading || s.running}">
    <div class="card-h">
      <div>
        <span class="eyebrow">只读研究 · 独立于模拟撮合</span>
        <h2 id="home-readonly-research-title">账户只读研究</h2>
      </div>
      <div class="home-readonly-research-badges">
        <span class="pill pill-neutral">不启动 Paper · 不可下单</span>
        ${degraded ? '<span class="pill pill-warning home-readonly-clock-badge" data-home-research-clock-badge>本机时钟未验证 · 仅供研究参考 · 不可下单</span>' : ''}
      </div>
    </div>
    <div class="card-b">
      <dl class="deflist home-readonly-research-meta">
        <div><dt>研究默认模型</dt><dd data-home-research-default-model>${esc(modelLabel)}</dd></div>
        <div><dt>研究交易日</dt><dd>${esc(status?.date || '待核验')}</dd></div>
        <div><dt>留存行情日</dt><dd>${esc(status?.market_input_day || '待核验')}</dd></div>
        <div><dt>日线终态 / 时钟</dt><dd>${esc(accountResearchDailyFinalityText(status?.daily_finality))} · ${esc(accountResearchClockBasisText(status?.clock_basis, status?.clock_trust))}</dd></div>
      </dl>
      <div class="toolbar-inline home-readonly-research-actions">
        <button type="button" class="btn btn-primary" data-home-act="start-account-research"${canStart ? '' : ' disabled'}>${s.running ? '正在生成只读研究…' : '开始研究'}</button>
        <button type="button" class="btn btn-sm" data-home-act="refresh-account-research-status"${s.loading || s.running ? ' disabled' : ''}>刷新研究状态</button>
        <a class="btn btn-sm" href="/history.html#account-review-block">历史复盘</a>
      </div>
      <p class="field-hint" data-home-research-status-line role="status" aria-live="polite">${esc(statusLine)}</p>
      ${s.runError ? `<p class="lock-hint" role="status">${esc(s.runError)}${s.runErrorCode ? `（<code>${esc(s.runErrorCode)}</code>）` : ''}</p>` : ''}
      ${(status && !status.can_start && status.reason_code) || s.statusErrorCode ? `<details class="workbench-details"><summary>状态技术详情</summary><p class="field-hint">原因码：<code>${esc(s.statusErrorCode || status.reason_code)}</code>${status?.clock_fallback_reason ? ` · 时钟降级：<code>${esc(status.clock_fallback_reason)}</code>` : ''}</p></details>` : ''}
      ${resultMarkup}
      ${renderLocalSandboxResearchAddon(state)}
    </div>
  </section>`;
}

export const homeAccountResearchActions = {
  loadStatus: loadHomeAccountResearchStatus,
  start: runHomeAccountResearch,
};

function renderDeskHeader(sandbox) {
  return `<header class="research-desk-heading"><h1>研究工作台</h1>
    <span class="desk-environment">${sandbox?.enabled ? '本地沙盒' : 'Paper 模拟'}</span></header>`;
}

function renderPaperHome(state, symbols, symbol, interval, providerId, market, discussionScope) {
  const accountSymbol = paperAccountDiscussionSymbol(state, symbol);
  const ledger = scopedPaperLedger(state);
  const controls = paperControlState(state);
  const conversationAvailable = Boolean(ledger);
  const run = paperHomeResearchRun(state, ledger);
  const runtime = Boolean(ledger && state.stage === 'ENGINEERING_VALIDATION' && state.runtime?.ledger_capability === true);
  const chart = marketPanel(state, symbol, interval, market.payload, market.error, market.stale, providerId, market.unavailable, market.revisionUnverified, market.pending);
  const sandboxMarketContext = updateSandboxChartMarketContext(symbol, market?.payload);
  const sandboxTradingPanel = renderLocalSandboxTradingPanel(state, {
    ...sandboxMarketContext,
    compact: true,
    availableModels: homePersonalOptions?.models || [],
  });
  const initialScopeNotice = globalThis.window?.__AQN_DISPLAY_PREFERENCES?.initial_scope_skipped === true
    && state.account_configuration?.status === 'UNCONFIGURED'
    ? '<p class="field-hint" role="status" data-initial-scope-saved>已保存暂不选股状态，尚未绑定研究与模拟范围。补齐设置并确认范围后才能启动模拟。</p>' : '';

  const sandboxEnabled = state?.local_sandbox?.enabled === true;
  if (!sandboxEnabled && isFirstModelSetupRequired(state)) {
    return `<link rel="stylesheet" href="/design-system/paper-home.css">
      <div class="paper-home paper-home-pro research-desk desk-first-visit">
        ${renderDeskHeader(state.local_sandbox)}
        <div class="pro-workspace">
          <section class="pro-chart" aria-label="自选行情">${chart}</section>
          <aside class="pro-team" aria-label="研究团队"><div data-first-connection>${renderFirstModelSetupCard(state)}</div><section class="card">
            <div class="card-h"><h2>第 2 步：开启研究工作台</h2></div>${renderLocalSandboxControlBanner(state)}</section>
          </aside>
        </div>
      </div>`;
  }
  if (chartTeamLayout || sandboxEnabled) {
    const account = paperHomeReadAccount(state);
    if (sandboxEnabled) {
      return `<link rel="stylesheet" href="/design-system/paper-home.css">
        <div class="paper-home paper-home-pro paper-home-sandbox-active research-desk" data-pro-active="${paperHomeSection}">
          ${labeledSample ? '<div class="pro-sample">隔离测试账户 · 界面验收样本</div>' : ''}
          <div class="desk-topbar">
            ${renderDeskHeader(state.local_sandbox)}
            <details class="desk-account" data-desk-account${paperHomeDetailOpen('[data-desk-account]')}>
              <summary>资金与运行控制</summary>
              <section class="paper-home-status" aria-label="本地沙盒与自动盯盘状态">${controlsPanel(state)}${initialScopeNotice}</section>
            </details>
          </div>
          ${paperHomeSummary(state, account)}
          <div class="pro-section-switch" role="group" aria-label="首页区域">
            <button class="btn btn-sm" type="button" data-pro-section="overview" aria-controls="pro-overview" aria-pressed="${paperHomeSection === 'overview'}">行情与沙盒</button>
            <button class="btn btn-sm" type="button" data-pro-section="team" aria-controls="pro-team" aria-pressed="${paperHomeSection === 'team'}">多 Agent 决策台</button>
          </div>
          <div class="pro-workspace">
            <div class="pro-chart" id="pro-overview" role="region" aria-label="行情概览" tabindex="-1">${chart}</div>
            <div class="pro-sandbox-dock">${sandboxTradingPanel}</div>
            <aside class="pro-team" id="pro-team" aria-label="专属 A 股多 Agent 交易与策略台" tabindex="-1">
              ${renderHomeConversationPanel(state)}
            </aside>
          </div>
          ${developerMode() ? `<details class="card paper-home-disclosure sandbox-legacy-drawer" data-sandbox-legacy-drawer${paperHomeDetailOpen('[data-sandbox-legacy-drawer]')}>
            <summary>严格模式 Paper 账本、只读研究与高级诊断（本地沙盒期间默认折叠）</summary>
            <div class="sandbox-legacy-drawer-body">
              <details class="pro-control-tools" data-pro-tools${paperHomeDetailOpen('[data-pro-tools]')}><summary>严格模式策略、风控与运行设置</summary>${renderHomeControlEntrypoints(state)}</details>
              ${paperHomeBoundRound(state, ledger, run, accountSymbol)}
              <details class="card paper-home-disclosure" data-pro-evidence${paperHomeDetailOpen('[data-pro-evidence]')}>
                <summary>已保存的严格模式研究与依据</summary>
                <div class="toolbar-inline">
                  ${paperHomeNav('team', '研究详情')}
                  ${paperHomeNav('strategy', '策略与草稿')}
                  <a class="btn btn-sm" href="/data.html">数据查询</a>
                </div>
                ${paperHomeResearch(state, ledger, run, accountSymbol, discussionScope)}
              </details>
              ${account ? `<details class="card paper-home-disclosure pro-ledger"><summary>严格模式 Paper 账本（只读 · 保持隔离）</summary>${ledgerTabs(state, accountSymbol)}</details>` : ''}
              ${account ? `<div data-home-readonly-research>${renderHomeAccountResearchCard(state)}</div>` : ''}
              ${ledger ? `<details class="card paper-home-disclosure" data-paper-home-diagnostics${paperHomeDetailOpen('[data-paper-home-diagnostics]')}>
                <summary>诊断与手工执行</summary>${diagnosticsPanel(state, accountSymbol ? market.payload : null, market.error, accountSymbol)}${watchlistPanel(state, symbols, symbol, market.payload)}${runtime ? eventStreamPanel() : ''}${paperUserUatCardMarkup(state)}
              </details>` : ''}
            </div>
          </details>` : ''}
        </div>`;
    }
    return `<link rel="stylesheet" href="/design-system/paper-home.css">
      <div class="paper-home paper-home-pro research-desk" data-pro-active="${paperHomeSection}">
        ${renderDeskHeader(state.local_sandbox)}
        ${labeledSample ? '<div class="pro-sample">隔离测试账户 · 界面验收样本</div>' : ''}
        ${account ? paperHomeSummary(state, account) : ''}
        <section class="card paper-home-status" aria-label="模拟运行状态">${controlsPanel(state)}${initialScopeNotice}</section>
        ${account ? `<div data-home-readonly-research>${renderHomeAccountResearchCard(state)}</div>` : ''}
        <div class="pro-section-switch" role="group" aria-label="首页区域">
          <button class="btn btn-sm" type="button" data-pro-section="overview" aria-controls="pro-overview" aria-pressed="${paperHomeSection === 'overview'}">行情与持仓</button>
          <button class="btn btn-sm" type="button" data-pro-section="team" aria-controls="pro-team" aria-pressed="${paperHomeSection === 'team'}">AI 对话与策略</button>
        </div>
        <div class="pro-workspace">
          <div class="pro-chart" id="pro-overview" role="region" aria-label="行情概览" tabindex="-1">${chart}</div>
          <aside class="pro-team" id="pro-team" aria-label="AI 交易对话与研究" tabindex="-1">
            ${account ? renderHomeConversationPanel(state) : renderPaperHomeControlGate(ledger, state)}
            ${paperHomeBoundRound(state, ledger, run, accountSymbol)}
            <details class="card paper-home-disclosure" data-pro-evidence${paperHomeDetailOpen('[data-pro-evidence]')}>
              <summary>已保存的研究与依据</summary>
              <div class="toolbar-inline">
                ${paperHomeNav('team', '研究详情')}
                ${paperHomeNav('strategy', '策略与草稿')}
                <a class="btn btn-sm" href="/data.html">数据查询</a>
              </div>
              ${paperHomeResearch(state, ledger, run, accountSymbol, discussionScope)}
            </details>
          </aside>
          ${account ? `<section class="pro-ledger" aria-label="持仓与委托">${ledgerTabs(state, accountSymbol)}</section>` : ''}
        </div>
        ${ledger ? `<details class="card paper-home-disclosure" data-paper-home-diagnostics${paperHomeDetailOpen('[data-paper-home-diagnostics]')}>
          <summary>诊断与手工执行</summary>${diagnosticsPanel(state, accountSymbol ? market.payload : null, market.error, accountSymbol)}${watchlistPanel(state, symbols, symbol, market.payload)}${runtime ? eventStreamPanel() : ''}${paperUserUatCardMarkup(state)}
        </details>` : ''}
      </div>`;
  }
  const readAccount = paperHomeReadAccount(state);
  return `<link rel="stylesheet" href="/design-system/paper-home.css">
    <div class="paper-home${sandboxEnabled ? ' paper-home-sandbox-active' : ''}">
      ${paperHomeSummary(state, ledger)}
      <section class="card paper-home-status" aria-labelledby="paper-home-status-title"><h2 id="paper-home-status-title">日频模拟盘</h2>${controlsPanel(state)}${initialScopeNotice}${state.account_configuration?.configuration?.schema === 'AQN-PAPER-ACCOUNT-CONFIG/7' ? '<p class="field-hint">使用完整日线按计划运行，不是盘中模拟。「检查计划任务」不会提前运行或直接下单。</p>' : ''}</section>
      ${!sandboxEnabled && readAccount ? `<div data-home-readonly-research>${renderHomeAccountResearchCard(state)}</div>` : ''}
      <div class="paper-home-grid">
        <div class="paper-home-left-col">${chart}${sandboxTradingPanel}</div>
        <aside class="paper-home-agent" aria-label="研究主控与研究依据">
          ${conversationAvailable ? renderHomeConversationPanel(state) : renderPaperHomeControlGate(ledger, state)}
          ${paperHomeResearch(state, ledger, run, accountSymbol, discussionScope)}
        </aside>
      </div>
      ${sandboxEnabled && readAccount ? `<div data-home-readonly-research>${renderHomeAccountResearchCard(state)}</div>` : ''}
      ${paperHomeRound(ledger, run)}
      ${ledger ? `<details class="card paper-home-disclosure" data-paper-home-ledger${paperHomeDetailOpen('[data-paper-home-ledger]')}><summary>持仓、委托与成交明细</summary>${ledgerTabs(state, accountSymbol)}</details>` : ''}
      ${ledger ? `<details class="card paper-home-disclosure" data-paper-home-diagnostics${paperHomeDetailOpen('[data-paper-home-diagnostics]')}><summary>技术详情与手动工具</summary>
        ${watchlistPanel(state, symbols, symbol, market.payload)}
        ${diagnosticsPanel(state, accountSymbol ? market.payload : null, market.error, accountSymbol)}${runtime ? eventStreamPanel() : ''}
        ${paperUserUatCardMarkup(state)}
        <p class="field-hint">仅 A 股现货现金模拟盘。行情估值与模型研究不授予交易权限；订单由实际风控、策略与权威账本核验。不连接券商或实盘。</p>
      </details>` : ''}
    </div>`;
}

function automaticMarketFor(symbol, interval) {
  const key = JSON.stringify([homeScopeEpoch, homeScopeAccount, marketConfigurationSignature(), symbol, interval]);
  if (automaticMarket?.key !== key) automaticMarket = {key, result:null, pending:false};
  const slot = automaticMarket;
  if (!slot.pending) {
    slot.pending = true;
    void readMarket(symbol, interval, '').then(result => {
      slot.pending = false;
      if (automaticMarket !== slot || result.superseded || result.token !== marketRequestToken) return;
      const before = slot.result;
      slot.result = result;
      const sameResult = before && before.stale === result.stale && before.unavailable === result.unavailable
        && before.error?.message === result.error?.message
        && JSON.stringify(before.error?.body) === JSON.stringify(result.error?.body)
        && JSON.stringify(before.payload) === JSON.stringify(result.payload);
      if (sameResult) return;
      setTimeout(() => {
        if (automaticMarket !== slot || !isActivePaperHome() || result.token !== marketRequestToken
            || selectedSymbol !== symbol || selectedInterval !== interval) return;
        const panel = globalThis.document?.querySelector?.('[data-home-market-panel]');
        if (panel) void repaintMarketPanelForProvider(panel, false, result);
      }, 0);
    });
  }
  return slot.result || {payload:null, error:null, stale:false, pending:true};
}

export async function renderHome(state) {
  if (chartTeamHash() === '#/home-pro-sample') labeledSample = true;
  if (globalThis.window?.__AQN_PAPER_HOME === 'chart-team' || labeledSample || chartTeamHash() === '#/home-pro') chartTeamLayout = true;
  const actual = isPaperHome();
  if (actual && state !== getState()) return '';
  syncHomeSourceAccount(state);
  syncPaperUserUatScope(state);
  const roleSettings = actual ? renderSandboxRoleSettingsEntry(state) : '';
  if (roleSettings) {
    return `<link rel="stylesheet" href="/design-system/paper-home.css"><div class="paper-home research-desk">
      ${renderDeskHeader(state.local_sandbox)}<a href="/app/?mode=paper#/home">返回研究工作台</a>${roleSettings}</div>`;
  }
  if (isFirstModelSetupRequired(state) && !state.local_sandbox) {
    return `<link rel="stylesheet" href="/design-system/paper-home.css"><div class="paper-home research-desk">
      ${renderDeskHeader(state.local_sandbox)}${renderFirstModelSetupCard(state)}</div>`;
  }
  const scopeEpoch = homeScopeEpoch;
  const symbols = !actual || paperHomeReadAccount(state) ? symbolsFor(state) : [];
  const chartSymbols = actual ? chartSymbolsFor(state) : symbols;
  if (actual && pendingSandboxChartSelection?.key === sandboxChartSelectionKey(state)
      && chartSymbols.includes(pendingSandboxChartSelection.symbol)) {
    selectedSymbol = pendingSandboxChartSelection.symbol;
    pendingSandboxChartSelection = undefined;
  }
  if (!chartSymbols.includes(selectedSymbol)) {
    const savedSelection = actual
      ? savedSandboxChartSelection(state) || (updatedChartSelectedSymbol
        ?? publicChartSymbol(globalThis.window?.__AQN_DISPLAY_PREFERENCES?.chart_selected_symbol))
      : '';
    selectedSymbol = chartSymbols.includes(savedSelection) ? savedSelection
      : (actual ? chartWatchlist()[0] || sandboxWatchlistSymbols(state)[0] : chartSymbols[0]) || '';
  }
  const selectedChart = selectedIfindChart?.selected;
  if (selectedChart && activeIfindChartSelection(selectedChart.symbol, selectedInterval, selectedMarketProviderId, marketConfigurationSignature())) selectedSymbol = selectedChart.symbol;
  // 事件联动标的优先：事件选择的标的即使不在关注清单内也应切图（用户§九 联动）；显式点击关注/持仓时清除钉住。
  if (eventPinnedSymbol && (!isPaperHome() || scopedPaperLedger(state))) { selectedSymbol = eventPinnedSymbol; }
  const chartSymbol = selectedSymbol;
  const chartInterval = selectedInterval;
  const chartProviderId = homeChartProvider(state, chartSymbol, chartInterval);
  if (actual) syncPaperDiscussion(state, paperAccountDiscussionSymbol(state, chartSymbol), {repaint:true});
  const useAutomaticMarket = actual && !chartProviderId && paperMarketAuto && chartSymbol
    && paperAutoQuoteAllowed(state, chartSymbol, chartInterval);
  const marketResult = useAutomaticMarket
    ? automaticMarketFor(chartSymbol, chartInterval)
    : await readMarket(chartSymbol, chartInterval, chartProviderId);
  if (scopeEpoch !== homeScopeEpoch || marketResult.superseded
    || (actual && (state !== getState() || chartSymbol !== selectedSymbol))) return '';
  const discussionScope = actual ? syncPaperDiscussion(state, paperAccountDiscussionSymbol(state, chartSymbol)) : null;
  const { payload, error, stale, unavailable, revisionUnverified } = marketResult;
  const ledger = visibleLedger(state);
  // T10 lifecycle: schedule the one-time mount after this HTML lands. The
  // shell paints innerHTML inside its own microtask, so a macrotask here is
  // the earliest point the mount points are queryable — and it still runs
  // before the next view could ever call initHomeRuntimePolicies() (later
  // view wins: the previous runtime self-stops once its mounts disappear).
  // Bootstrap account summaries are validated read-only balances, not an
  // opened Paper host. Credit / no-ledger / Bootstrap layouts have no runtime
  // mount points. An opened host still polls when paused or not ready.
  // initHomeRuntimePolicies() returns without starting any polling.
  setTimeout(() => { initHomeRuntimePolicies().catch((err) => console.warn('[home] T10 挂载失败:', err?.message || err)); }, 0);
  if (isCreditAccount(ledger)) {
    return `${renderTickflowDailyPanel()}<div class="terminal-summary-strip">${accountPanel(state)}${controlsPanel(state)}</div><div class="terminal-workspace">${watchlistPanel(state, symbols, chartSymbol, payload)}${marketPanel(state, chartSymbol, chartInterval, payload, error, stale, chartProviderId, unavailable, revisionUnverified)}${decisionPanel(state)}</div>${activityPanel(state)}<details class="card"><summary>运行说明</summary><div class="card-b">当前信用视图只读展示受控开空与全额还券内核；融资买入、部分还券、直接还券、计息入账、自动研究和一键平仓尚未接入。首页控制只允许暂停或停止新增信用风险。</div></details>`;
  }
  if (actual) return renderPaperHome(state, symbols, chartSymbol, chartInterval, chartProviderId, marketResult, discussionScope);
  if (!ledger) {
    const accountReady = state?.account_configuration?.status === 'CONFIGURED'
      && state?.account_assembly?.status === 'ASSEMBLED';
    return `${renderTickflowDailyPanel()}${controlsPanel(state)}${accountReady ? renderHomeConversationPanel(state) : ''}${accountReady ? paperUserUatCardMarkup(state) : ''}`;
  }
  const runtimeOpened = state.stage !== 'ACCOUNT_SETUP_NOT_READY';
  const riskPanel = runtimeOpened ? riskSidebar(
    riskPolicyCache,
    homeAccountId(state),
    state.account_configuration?.configuration ?? null,
  )
    : '<section class="card"><div class="card-b">完成账户准备并打开模拟盘后，可查看风控与研究交易事件。</div></section>';
  const eventsPanel = runtimeOpened ? eventStreamPanel() : '';
  return `${renderTickflowDailyPanel()}${pnlStrip(state, ledger)}${controlsPanel(state, true)}${renderHomeConversationPanel(state)}${paperUserUatCardMarkup(state)}<div class="terminal-workspace">${watchlistPanel(state, symbols, chartSymbol, payload)}${marketPanel(state, chartSymbol, chartInterval, payload, error, stale, chartProviderId, unavailable, revisionUnverified)}${taskAndResearchPanel(state)}</div>${riskPanel}${ledgerTabs(state, chartSymbol)}${diagnosticsPanel(state, payload, error, chartSymbol)}${eventsPanel}<details class="card"><summary>产品范围</summary><div class="card-b">${notes('A 股现货现金 Paper', '模型提供受限研究意图；Risk、PreTrade、账户数量和权威账本由确定性后端控制。手动委托、撤单与按可卖数量收尾仍受当前账户和市场检查约束。信用交易、Broker 与 Live 通道保持关闭。')}</div></details>`;
}

async function notePaperStartUat(uatRequest, result, startError, scopeIsCurrent = () => true) {
  const current = () => scopeIsCurrent() && isCurrentPaperUserUatRequest(uatRequest);
  if (current() && paperUserUat.candidate?.status === 'IDENTITY_VERIFIED_ONLY') {
    try {
      const evidence = await paperUserUatEvidenceOptions('START');
      if (!current()) return;
      paperUserUat.options.set('START', Array.isArray(evidence?.options) ? evidence.options : []);
      paperUserUat.selected.delete('START');
      paperUserUat.message = evidence?.options?.length
        ? '已核对本次启动结果。请在试用记录中选择结果并明确保存。'
        : '启动结果暂不能核对；请查看当前运行状态和技术详情。';
      paperUserUat.technicalDetail = [
        ...(result?.reasons || []), ...(evidence?.blockers || []),
      ].filter(code => typeof code === 'string' && /^[A-Z][A-Z0-9_]{0,95}$/.test(code)).join('\n');
    } catch (error) {
      if (current()) {
        const friendly = paperUserUatFriendlyError(error);
        paperUserUat.message = friendly.message;
        paperUserUat.technicalDetail = friendly.detail;
      }
    }
    if (current()) refreshPaperUserUatCard();
  }
  if (!startError && result?.status !== 'STARTED' && current()) {
    paperUserUat.message = '模拟盘尚未完成启动，请查看当前状态和试用记录。';
    paperUserUat.technicalDetail = (result?.reasons || []).filter(
      code => typeof code === 'string' && /^[A-Z][A-Z0-9_]{0,95}$/.test(code),
    ).join('\n') || 'PAPER_START_RESULT_INVALID';
    refreshPaperUserUatCard();
  }
}

function startLegacyPaperApplication() {
  return mutate(async () => {
    const uatRequest = beginPaperUserUatRequest();
    const commandKey = currentCommandKey('start');
    let result = null;
    let startError = null;
    try {
      result = await startPaperApplication(commandKey);
    } catch (error) {
      startError = error;
    }
    await notePaperStartUat(uatRequest, result, startError);
    if (startError) throw new Error(paperUserUatFriendlyError(startError).message);
    if (result?.status !== 'STARTED') throw new Error('模拟盘尚未完成启动，请查看当前状态和试用记录。');
    return result;
  }, '启动模拟盘');
}

export const homeActions = {
  'prepare-app': () => {
    if (!isPaperHome() || !paperControlState(getState()).canPrepare) return null;
    return mutate(
      () => preparePaperApplication(currentCommandKey('prepare')),
      '\u51c6\u5907\u6a21\u62df\u73af\u5883',
    );
  },
  'open-app': () => isPaperHome() ? null
    : mutate(() => openPaperApplication(currentCommandKey('open')), '打开模拟盘宿主'),
  'bind-policy': () => isPaperHome() ? null
    : mutate(() => bindExecutionPolicy(currentCommandKey('bind')), '绑定执行策略'),
  'start-app': (root, trigger) => isPaperHome()
    ? submitReviewedPaperStart(root, trigger) : startLegacyPaperApplication(),
  pause: () => mutate(() => control('pause', currentCommandKey('pause')), '暂停新增'),
  'research-now': requestHomeResearchNow,
  resume: () => {
    if (isPaperHome()) {
      const { canResume, active } = paperControlState(getState());
      if (!paperStartHomeView() || !canResume || active) return null;
    }
    return mutate(() => control('resume', currentCommandKey('resume')), '恢复新增');
  },
  stop: () => mutate(() => control('stop', currentCommandKey('stop')), '停止新增'),
  'emergency-stop': () => mutate(() => post('/api/workbench/emergency_stop', {
    command_key: currentCommandKey('emergency-stop'),
    reason: '用户在交易终端触发紧急停止',
  }), '紧急停止'),
  'release-emergency-stop': (root, trigger) => {
    if (!trigger || trigger.parentElement?.querySelector('[data-release-review]')) return;
    const scope = currentHomeScope();
    const card = document.createElement('section');
    card.className = 'card chat-decision-actions';
    card.dataset.releaseReview = '';
    card.innerHTML = '<strong>解除本账户紧急停止</strong><p>当前：紧急停止。确认后：解除紧急锁，仍保持停止。</p><button type="button" class="btn btn-primary">确认这一次</button><button type="button" class="btn">取消</button><span role="status"></span>';
    trigger.after(card);
    const [confirm, cancel] = card.querySelectorAll('button');
    const status = card.querySelector('[role="status"]');
    cancel.onclick = () => { confirm.remove(); cancel.remove(); status.textContent = '已取消。'; delete card.dataset.releaseReview; };
    confirm.onclick = async () => {
      if (confirm.disabled || !homeScopeIsCurrent(scope)) return;
      confirm.disabled = cancel.disabled = true;
      try {
        await mutate(() => post('/api/workbench/release_emergency_stop', {command_key:currentCommandKey('release-emergency-stop')}), '解除紧急停止');
        status.textContent = '服务端已确认解除紧急停止。';
      } catch (e) { status.textContent = '未取得成功回执：' + (e.code || '请查看运行状态'); }
      confirm.remove(); cancel.remove(); delete card.dataset.releaseReview;
    };
    confirm.focus();
  },
  'credit-pause': () => creditRiskAction('credit_pause', 'can_pause', '暂停新增信用风险'),
  'credit-stop': () => creditRiskAction('credit_stop', 'can_stop', '停止新增信用风险'),
};

function creditRiskAction(action, capability, description) {
  const state = getState();
  const account = state?.account_setup?.account;
  const controls = state?.credit_controls;
  if (state?.stage !== 'ACCOUNT_SETUP_NOT_READY'
    || !isCreditAccount(account)
    || controls?.schema !== 'AQN-CREDIT-RISK-CONTROLS/1'
    || controls.account_id !== account.account_id
    || controls.ledger_version !== account.version
    || controls.status !== 'ACTIVE'
    || controls[capability] !== true) {
    throw new Error('CREDIT_CONTROL_STATE_STALE');
  }
  return mutate(() => post(`/api/workbench/${action}`, {
    command_key: currentCommandKey(action),
    account_id: account.account_id,
    expected_version: controls.ledger_version,
  }), description);
}



// ---------------------------------------------------------------------------
// T10 mount: 首页风控与额度侧栏 + 研究决策流 + aqn-event-select 联动.
//
// Reuse contract (T08/T09, no second copy of either store):
//   * renderRiskWorkspace({ policy }) (views/risk.js) and
//     renderEventStream(state) (views/event_stream.js) are pure HTML string
//     renderers — they never touch the DOM, so the shell may repaint them.
//   * wireEventStream(root, controller) binds delegated handlers once per root
//     (重渲染不重绑). risk.js ships no wiring of its own, so this mount owns
//     the data-risk-act buttons it embeds (acknowledge / release via
//     terminal/risk_store.js).
//   * loadRiskPolicy() (GET /api/risk-policy) is this page's only risk-policy
//     read: the quota summary row AND the gate line inside the status card are
//     projections of that same response — no new polling endpoint.
//   * fetchEvents({ since }) + appendPage() keep the stream cursor; this mount
//     decides the cadence (PLAN H5: 2s 级受控轮询, 复用既有 HTTP 服务).
//
// Lifecycle (用户§十一.4「退出页面不得继续写入」): every timer here drives
// GET-only polls and is stopped when the home mounts disappear from the DOM
// (left the view) or when the page hides (document.hidden pauses the cadence).
// 缺值纪律（A11）: an unread policy shows 待读取, a round without quota shows
// —; absent values are never rendered as 0.
// ---------------------------------------------------------------------------

const HOME_POLL_INTERVAL_MS = 2000;
const HOME_EVENT_PAGE = LIMIT_DEFAULT;
const HOME_EVENT_CACHE_MAX = 600;

const GATE_MODE_TEXT = {
  NORMAL: { label: '正常交易', cls: 'pill-positive' },
  RESEARCH_ONLY: { label: '严格只研究', cls: 'pill-warning' },
  REDUCE_ONLY: { label: '仅减仓', cls: 'pill-warning' },
};

// Module-level caches: the stream and the policy survive the shell's 15s full
// repaints so a refresh does not blank the panels or refetch history.
let riskPolicyCache = null;        // latest GET /api/risk-policy body
let renderedRiskStateKey = null;   // version/activation/scheduler projection painted into the sidebar
let riskPreviewCache = null;       // exact server preview plus its retry-stable approval id
let activeHomeRuntime = null;      // the single active poll manager for home
const eventStreamUi = {
  events: [], nextSince: 0, hasMore: false, loading: false,
  error: '', hasNew: false, filters: {}, dirty: true, generation: null, projectionPending: false,
};

function eventStreamViewState() {
  return {
    events: eventStreamUi.events, has_more: eventStreamUi.hasMore,
    next_since: eventStreamUi.nextSince, has_new_events: eventStreamUi.hasNew,
    loading: eventStreamUi.loading, error: eventStreamUi.error,
    filters: eventStreamUi.filters,
    projection_pending: eventStreamUi.projectionPending,
  };
}

function mergeEventPage(page) {
  if (page.generation && eventStreamUi.generation && page.generation !== eventStreamUi.generation) {
    eventStreamUi.generation = page.generation;
    eventStreamUi.events = [];
    eventStreamUi.nextSince = 0;
    eventStreamUi.hasMore = false;
    eventStreamUi.projectionPending = true;
    return true; // The next bounded poll starts at zero in the rebuilt cache.
  }
  if (page.generation) eventStreamUi.generation = page.generation;
  const before = eventStreamUi.events.length;
  const merged = appendPage(eventStreamUi.events, page.events).slice(-HOME_EVENT_CACHE_MAX);
  const pending = page.projection?.has_more === true;
  const changed = merged.length !== before || eventStreamUi.hasMore !== (page.has_more === true)
    || eventStreamUi.projectionPending !== pending;
  eventStreamUi.events = merged;
  if (page.next_since != null) eventStreamUi.nextSince = page.next_since;
  else if (merged.length) eventStreamUi.nextSince = merged[merged.length - 1].event_id;
  eventStreamUi.hasMore = page.has_more === true;
  eventStreamUi.projectionPending = pending;
  return changed;
}

// ---- 纯渲染 helpers（导出供合同测试；缺值显示「—」，不填 0） ----

export function quotaSummaryRow(quota, { unread = false } = {}) {
  if (!quota || typeof quota !== 'object') {
    return '<div class="home-quota-summary" data-home-quota-summary>本轮额度：—（' + (unread ? '待读取' : '无活动轮') + '）</div>';
  }
  const caps = quota.caps || {};
  const remaining = quota.remaining || {};
  const cell = (label, used, cap, left) =>
    '<span class="home-quota-cell"><span class="home-quota-label">' + esc(label) + '</span><strong class="home-quota-value">' + known(used) + ' / ' + known(cap) + '</strong><span class="home-quota-left">剩 ' + known(left) + '</span></span>';
  const cells = [
    cell('买入', quota.bought_qty, caps.round_max_buy_qty, remaining.buy),
    cell('卖出', quota.sold_qty, caps.round_max_sell_qty, remaining.sell),
    cell('合计', quota.total_qty, caps.round_max_total_qty, remaining.total),
  ];
  const head = quota.round_key ? 'round_key ' + esc(quota.round_key) : 'round_key —';
  return '<div class="home-quota-summary" data-home-quota-summary><div class="home-quota-head"><strong>本轮额度</strong><span>' + head + (quota.trading_day ? ' · ' + esc(quota.trading_day) : '') + '</span></div><div class="home-quota-cells">' + cells.join('') + '<span class="home-quota-cell"><span class="home-quota-label">本轮订单数</span><strong class="home-quota-value">' + known(quota.orders_used) + ' / ' + known(caps.round_max_orders) + '</strong><span class="home-quota-left">金额剩 ' + money(quota.remaining_amount) + '</span></span></div></div>';
}

export function riskGateLine(policy) {
  if (!policy || typeof policy !== 'object') {
    return '<div class="risk-gate-line" data-risk-gate-line data-gate-mode="">风控门禁：待读取</div>';
  }
  const mode = String(policy.mode || 'NORMAL');
  const meta = GATE_MODE_TEXT[mode] || { label: esc(mode), cls: 'pill-neutral' };
  const locks = Array.isArray(policy.active_locks) ? policy.active_locks : [];
  const lockNote = locks.length
    ? ' · 生效锁 ' + num(locks.length) + ' 把（与模式并存取最严格）'
    : ' · 无生效锁';
  return '<div class="risk-gate-line" data-risk-gate-line>风控门禁：<span class="pill ' + meta.cls + '" data-gate-mode="' + esc(mode) + '">' + (chartTeamLayout && mode === 'NORMAL' ? '无附加风控锁' : meta.label) + '</span><span class="field-hint">' + lockNote + '</span></div>';
}

function riskDraftContext(payload, accountId) {
  return {
    scope: riskPolicyDraftScope(accountId, payload?.risk_policy_version),
    pendingKey: riskPendingFingerprint(payload?.activation?.pending),
  };
}

function riskAccountId(host) {
  return host?.getAttribute?.('data-risk-account-id') || homeAccountId(getState() || {});
}

function riskApprovalOwnsPending(preview, pending) {
  return Boolean(preview?.approvalId && pending
    && pending.approval_id === preview.approvalId
    && pending.base_risk_policy_version === preview.baseVersion
    && pending.candidate_digest === preview.preview?.candidate_digest);
}

function riskSidebar(policy, accountId, accountConfiguration) {
  const payload = policy || {};
  const activePolicy = {
    ...(payload.policy || payload),
    risk_policy_version: payload.risk_policy_version,
    active_locks: payload.active_locks,
    quota: payload.quota,
  };
  const draft = riskDraftContext(payload, accountId);
  return `<details class="card terminal-risk" data-home-risk-details data-risk-account-id="${esc(accountId || '')}"><summary>风控与额度</summary><div class="card-b">`
    + quotaSummaryRow(payload.quota, { unread: !policy })
    + renderRiskWorkspace({ ...payload, policy: activePolicy, accountConfiguration, draftScope: draft.scope, pendingFingerprint: draft.pendingKey })
    + '</div></details>';
}

function eventStreamPanel() {
  return '<div class="home-event-stream" data-home-event-stream>' + renderEventStream(eventStreamViewState()) + '</div>';
}

// ---- aqn-event-select 联动（instrument_id 为空时不动作） ----
// Event rows carry the backend symbol column (600519 / CN.SH.600000 …) while
// the home chart switches on the ledger's 600519.SH form: normalize, never
// guess. round_key / order_id stay console-visible only (超范围 UI 不做).

export function homeSymbolFor(instrumentId) {
  const raw = String(instrumentId || '').trim().toUpperCase();
  if (!raw) return '';
  const full = raw.match(/^CN\.(SH|SZ|BJ)\.(\d{6})$/);
  if (full) return full[2] + '.' + full[1];
  const short = raw.match(/^(\d{6})\.(SH|SZ|BJ)$/);
  if (short) return short[1] + '.' + short[2];
  const bare = raw.match(/^(\d{6})$/);
  if (bare) return bare[1] + '.SH';
  return '';
}

export async function applyEventSelection(detail = {}) {
  if (!detail || typeof detail !== 'object') return { switched: false, symbol: '' };
  const symbol = homeSymbolFor(detail.instrument_id);
  if (!symbol) return { switched: false, symbol: '' };
  selectHomeSymbol(symbol);
  eventPinnedSymbol = symbol;
  try { await refresh(); } catch { /* store.refresh never rethrows; defensive */ }
  if (detail.round_key || detail.order_id) {
    console.info('[home] 事件联动 round_key=%s order_id=%s', detail.round_key ?? '—', detail.order_id ?? '—');
  }
  return { switched: true, symbol };
}

// ---- 读取通道（同一响应喂给侧栏 + 状态卡门禁行） ----

export async function reloadRiskPolicy({ strict = false } = {}) {
  const scope = currentHomeScope();
  try {
    const payload = await loadRiskPolicy();
    if (!homeScopeIsCurrent(scope)) {
      if (strict) throw new Error('账户已变化，请重新读取当前账户风控。');
      return null;
    }
    if (payload && typeof payload === 'object') riskPolicyCache = payload;
    else if (strict) throw new Error('服务端未返回有效风控状态。');
  } catch (err) {
    console.warn('[home] 风控配置读取失败:', err?.message || err);
    if (strict) throw err;
  }
  return riskPolicyCache;
}

function renderRiskSidebarContent(host) {
  if (!host) return;
  const open = host.hasAttribute('open');
  const payload = riskPolicyCache || {};
  const accountId = riskAccountId(host);
  const draftContext = riskDraftContext(payload, accountId);
  if (loadedHomeRiskRecommendation
      && (loadedHomeRiskRecommendation.accountId !== accountId
        || loadedHomeRiskRecommendation.riskPolicyVersion !== Number(payload.risk_policy_version))) {
    loadedHomeRiskRecommendation = null;
  }
  const editorBefore = host.querySelector('[data-risk-policy-editor]');
  const oldScope = editorBefore?.getAttribute('data-draft-scope') || '';
  const oldBaseline = editorBefore?.querySelector('[data-risk-pending-baseline]');
  const oldPendingKey = oldBaseline?.value ?? null;
  const draft = captureDraft(host);
  const sameScope = Boolean(draftContext.scope && oldScope === draftContext.scope);
  const pending = payload.activation?.pending || null;
  const ownPending = riskApprovalOwnsPending(riskPreviewCache, pending);
  let pendingChanged = sameScope && oldPendingKey !== null
    && oldPendingKey !== draftContext.pendingKey && !ownPending;

  if (riskPreviewCache) {
    if (!draftContext.scope || riskPreviewCache.scope !== draftContext.scope
        || riskPreviewCache.baseVersion !== Number(payload.risk_policy_version)) {
      riskPreviewCache = null;
    } else if (riskPreviewCache.pendingKey !== draftContext.pendingKey) {
      if (ownPending) {
        riskPreviewCache.pendingKey = draftContext.pendingKey;
      } else {
        riskPreviewCache = null;
        if (sameScope) pendingChanged = true;
      }
    }
  }

  const activePolicy = {
    ...(payload.policy || payload),
    risk_policy_version: payload.risk_policy_version,
    active_locks: payload.active_locks,
    quota: payload.quota,
  };
  host.innerHTML = '<summary>风控与额度</summary><div class="card-b">'
    + quotaSummaryRow(payload.quota, { unread: !riskPolicyCache })
    + renderRiskWorkspace({
      ...payload,
      policy: activePolicy,
      accountConfiguration: getState()?.account_configuration?.configuration ?? null,
      draftScope: draftContext.scope,
      pendingFingerprint: draftContext.pendingKey,
      pendingChanged,
    })
    + '</div>';
  restoreDraft(host, draft);

  // A server-side pending row carrying this exact retry key is the same user
  // confirmation after an unknown response, not an external approval change.
  if (ownPending) {
    const baseline = host.querySelector('[data-risk-pending-baseline]');
    if (baseline) baseline.value = draftContext.pendingKey;
  }
  if (riskPreviewCache?.preview
      && riskPreviewCache.scope === draftContext.scope
      && riskPreviewCache.baseVersion === Number(payload.risk_policy_version)
      && riskPreviewCache.pendingKey === draftContext.pendingKey) {
    const previewHost = host.querySelector('[data-risk-preview]');
    if (previewHost) previewHost.innerHTML = renderRiskApprovalPreview(
      riskPreviewCache.preview, pending,
    );
  }
  if (open) host.setAttribute('open', '');
}

function updateRiskDynamic(root) {
  if (!root || typeof root.querySelector !== 'function') return;
  const line = root.querySelector('[data-risk-gate-line]');
  if (line) line.outerHTML = riskGateLine(riskGateProjection(riskPolicyCache));
  const quota = root.querySelector('[data-home-quota-summary]');
  if (quota) quota.outerHTML = quotaSummaryRow(riskPolicyCache?.quota, { unread: !riskPolicyCache });
}

function riskGateProjection(payload) {
  return {
    ...(payload?.policy || payload || {}),
    active_locks: payload?.active_locks,
  };
}

function riskRuleValue(rules, def) {
  if (def.key === 'trading_window_start') return rules?.trading_window?.start;
  if (def.key === 'trading_window_end') return rules?.trading_window?.end;
  return def.sub ? rules?.[def.key]?.[def.sub] : rules?.[def.key];
}

function setRiskPatchValue(rules, key, sub, value) {
  if (!rules[key]) rules[key] = {};
  rules[key][sub] = value;
}

function buildRiskPolicyPatch(host, payload) {
  const active = payload?.policy || payload || {};
  const currentRules = active.rules || {};
  const patch = {};
  const rules = {};
  const mode = host.querySelector('input[name="risk-mode"]:checked')?.value;
  if (mode && mode !== (active.mode || 'NORMAL')) patch.mode = mode;

  for (const def of RULE_DEFINITIONS) {
    if (def.key.startsWith('trading_window_')) continue;
    const input = host.querySelector(`[data-risk-field="${def.key}"]`);
    if (!input) continue;
    const raw = String(input.value ?? '').trim();
    if (!raw) continue;
    const checked = validateRuleValue(def, raw);
    if (!checked.ok) throw new Error(`${def.name}：${checked.reason}`);
    const current = riskRuleValue(currentRules, def);
    if (String(checked.value) === String(current ?? '')) continue;
    if (def.sub) setRiskPatchValue(rules, def.key, def.sub, checked.value);
    else rules[def.key] = checked.value;
  }

  const profitBasis = host.querySelector('[data-risk-field="profit_target.basis"]')?.value;
  if (profitBasis && profitBasis !== (currentRules.profit_target?.basis || 'CUMULATIVE_NET')) {
    setRiskPatchValue(rules, 'profit_target', 'basis', profitBasis);
  }
  const positionBasis = host.querySelector('[data-risk-field="max_position_basis"]')?.value;
  if (positionBasis && positionBasis !== (currentRules.max_position_basis || 'PCT')) {
    rules.max_position_basis = positionBasis;
  }
  const positionLots = host.querySelector('[data-risk-field="max_position_lots"]');
  if (positionLots?.value.trim()) {
    const checked = validateRuleValue({ kind: 'int' }, positionLots.value);
    if (!checked.ok) throw new Error(`单只仓位手数上限：${checked.reason}`);
    if (String(checked.value) !== String(currentRules.max_position_lots ?? '')) {
      rules.max_position_lots = checked.value;
    }
  }
  const percentInput = host.querySelector('[data-risk-field="max_position_pct"]');
  if (Object.prototype.hasOwnProperty.call(rules, 'max_position_pct')
      && percentInput?.value.trim() && currentRules.max_position_basis == null
      && !Object.prototype.hasOwnProperty.call(rules, 'max_position_basis')) {
    rules.max_position_basis = 'PCT';
  }
  const effectivePositionBasis = positionBasis || currentRules.max_position_basis || 'PCT';
  const positionChanged = ['max_position_basis', 'max_position_lots', 'max_position_pct']
    .some((key) => Object.prototype.hasOwnProperty.call(rules, key));
  if (positionChanged && effectivePositionBasis === 'LOTS'
      && currentRules.max_position_lots == null
      && !Object.prototype.hasOwnProperty.call(rules, 'max_position_lots')) {
    throw new Error('单只仓位口径选择了手数，请填写手数上限。');
  }
  if (positionChanged && effectivePositionBasis === 'PCT'
      && currentRules.max_position_pct == null
      && !Object.prototype.hasOwnProperty.call(rules, 'max_position_pct')) {
    throw new Error('单只仓位口径选择了净值占比，请填写比例上限。');
  }

  const startInput = host.querySelector('[data-risk-field="trading_window_start"]');
  const endInput = host.querySelector('[data-risk-field="trading_window_end"]');
  if (startInput && endInput) {
    const start = String(startInput.value ?? '').trim();
    const end = String(endInput.value ?? '').trim();
    const currentStart = currentRules.trading_window?.start ?? '';
    const currentEnd = currentRules.trading_window?.end ?? '';
    if (start !== currentStart || end !== currentEnd) {
      if (!start || !end) throw new Error('修改交易窗口时，开始与结束时间必须同时填写。');
      const timeDef = RULE_DEFINITIONS.find((item) => item.kind === 'time');
      const startCheck = validateRuleValue(timeDef, start);
      const endCheck = validateRuleValue(timeDef, end);
      if (!startCheck.ok || !endCheck.ok) throw new Error('请输入完整的 HH:MM 交易窗口。');
      rules.trading_window = { start, end };
    }
  }

  for (const toggle of host.querySelectorAll('[data-risk-switch]')) {
    const key = toggle.getAttribute('data-risk-switch');
    const def = RULE_DEFINITIONS.find((item) => item.key === key && item.optional);
    if (!def) continue;
    if (toggle.checked !== (currentRules[key]?.enabled === true)) {
      if (typeof rules[key] !== 'object' || rules[key] === null) rules[key] = {};
      rules[key].enabled = toggle.checked;
    }
    if (toggle.checked) {
      const input = host.querySelector(`[data-risk-field="${key}"]`);
      const current = def.sub ? currentRules[key]?.[def.sub] : currentRules[key]?.[def.sub || 'threshold'];
      if (!String(input?.value ?? '').trim() && current == null) {
        throw new Error(`${def.name}已启用，请填写阈值。`);
      }
    }
  }

  const holdingsToggle = host.querySelector('[data-risk-switch="max_holdings"]');
  if (Object.prototype.hasOwnProperty.call(rules.max_holdings || {}, 'limit')
      && currentRules.max_holdings?.enabled !== true && holdingsToggle?.checked !== true) {
    throw new Error('证券种类上限当前未启用，请先勾选启用后再修改阈值。');
  }

  if (Object.keys(rules).length) patch.rules = rules;
  if (!Object.keys(patch).length) throw new Error('没有检测到变化，请先修改一项支持中的风控值。');
  return patch;
}

function riskStateKey(payload, accountId) {
  return JSON.stringify({
    account_id: accountId || '',
    version: payload?.risk_policy_version,
    activation: payload?.activation,
    plan_state: payload?.research_round?.plan_state,
    task_key: payload?.research_round?.task_key,
    task_status: payload?.research_round?.task_status,
    emergency_stop_active: payload?.research_round?.emergency_stop_active,
    locks: (payload?.active_locks || []).map((lock) => [lock.lock_id, lock.status]),
  });
}

// The embedded workspace owns its data-risk-act buttons (risk.js ships the
// markup only). Buttons re-read the policy after every action; the failure
// path surfaces the backend message and keeps the UI on real state.
function wireRiskSidebarActions(host, root) {
  if (!host || host.__riskActWired) return;
  host.__riskActWired = true;
  const clearPreview = () => {
    riskPreviewCache = null;
    const previewHost = host.querySelector('[data-risk-preview]');
    if (previewHost) previewHost.replaceChildren();
  };
  const editorScope = () => host.querySelector('[data-risk-policy-editor]')?.getAttribute('data-draft-scope') || '';
  const pendingBaseline = () => host.querySelector('[data-risk-pending-baseline]');
  const refreshMarkup = () => {
    renderRiskSidebarContent(host);
    renderedRiskStateKey = riskStateKey(riskPolicyCache, riskAccountId(host));
  };
  host.addEventListener('input', (event) => {
    if (event.target?.closest?.('[data-risk-field], [data-risk-switch], input[name="risk-mode"]')) {
      if (loadedHomeRiskRecommendation) loadedHomeRiskRecommendation.edited = true;
      clearPreview();
    }
  });
  host.addEventListener('change', (event) => {
    if (event.target?.closest?.('[data-risk-field], [data-risk-switch], input[name="risk-mode"]')) {
      if (loadedHomeRiskRecommendation) loadedHomeRiskRecommendation.edited = true;
      clearPreview();
    }
  });
  host.addEventListener('click', async (event) => {
    const actionScope = currentHomeScope();
    if (!actionScope.accountId || riskAccountId(host) !== actionScope.accountId) return;
    const previewButton = event.target?.closest?.('[data-risk-act="preview-policy"]');
    if (previewButton) {
      const expectedScope = editorScope();
      const previousPendingKey = pendingBaseline()?.value ?? null;
      try {
        if (!expectedScope) throw new Error('账户或活动风控版本不可用，无法创建可恢复的风控草稿。');
        await reloadRiskPolicy({ strict: true });
        if (!homeScopeIsCurrent(actionScope)) return;
        const context = riskDraftContext(riskPolicyCache, riskAccountId(host));
        if (context.scope !== expectedScope) {
          riskPreviewCache = null;
          refreshMarkup();
          notice('风控草稿已过期', '账户或活动版本已变化；旧输入、预览与本人确认已清除，请按当前版本重新编辑。');
          return;
        }
        const pendingChanged = previousPendingKey !== null && previousPendingKey !== context.pendingKey;
        if (pendingChanged || (riskPreviewCache
            && (riskPreviewCache.scope !== context.scope
              || riskPreviewCache.baseVersion !== Number(riskPolicyCache?.risk_policy_version)
              || riskPreviewCache.pendingKey !== context.pendingKey))) {
          riskPreviewCache = null;
          refreshMarkup();
        }
        const baseVersion = Number(riskPolicyCache?.risk_policy_version);
        if (!Number.isSafeInteger(baseVersion) || baseVersion < 1) throw new Error('当前风控版本不可用，请刷新后重试。');
        const patch = buildRiskPolicyPatch(host, riskPolicyCache || {});
        const result = await previewRiskPolicy(baseVersion, patch);
        if (!homeScopeIsCurrent(actionScope)) return;
        const after = riskDraftContext(riskPolicyCache, riskAccountId(host));
        if (after.scope !== context.scope || after.pendingKey !== context.pendingKey
            || editorScope() !== context.scope) {
          riskPreviewCache = null;
          refreshMarkup();
          notice('风控差异预览已失效', '账户、活动版本或待生效状态在预览期间变化；请检查最新状态后重新预览。');
          return;
        }
        riskPreviewCache = {
          scope: context.scope,
          baseVersion,
          pendingKey: context.pendingKey,
          patch,
          preview: result,
          approvalId: null,
          recommendationId: loadedHomeRiskRecommendation?.accountId === riskAccountId(host)
            && loadedHomeRiskRecommendation?.riskPolicyVersion === baseVersion
            ? loadedHomeRiskRecommendation.recommendationId : null,
          recommendationAccountId: loadedHomeRiskRecommendation?.accountId === riskAccountId(host)
            && loadedHomeRiskRecommendation?.riskPolicyVersion === baseVersion
            ? loadedHomeRiskRecommendation.accountId : null,
        };
        const previewHost = host.querySelector('[data-risk-preview]');
        if (previewHost) previewHost.innerHTML = renderRiskApprovalPreview(result, riskPolicyCache.activation?.pending || null);
        if (riskPreviewCache.recommendationId) renderHomeConversationInto(root);
      } catch (err) {
        if (!homeScopeIsCurrent(actionScope)) return;
        notice('风控差异预览未完成', err.message);
        if (err.status === 409) {
          riskPreviewCache = null;
          await reloadRiskPolicy();
          refreshMarkup();
        }
      }
      return;
    }
    if (event.target?.closest?.('[data-risk-act="cancel-policy"]')) {
      const item = riskPreviewCache;
      if (item?.submitting) return;
      clearPreview();
      if (item?.recommendationId) {
        homeRiskActionResult = {account:actionScope.accountId, id:item.recommendationId, text:'已取消本次风控变更。'};
        renderHomeConversationInto(root);
      }
      notice('已取消本次风控变更', '当前规则保持原状。');
      return;
    }
    const confirmPolicy = event.target?.closest?.('[data-risk-act="confirm-policy"]');
    if (confirmPolicy) {
      const cached = riskPreviewCache;
      if (cached?.submitting) return;
      const failed = (reason) => {
        if (cached?.recommendationId && homeScopeIsCurrent(actionScope)) {
          homeRiskActionResult = {account:actionScope.accountId, id:cached.recommendationId, text:'本人确认未完成：' + reason};
          renderHomeConversationInto(root);
        }
        notice('本人确认未完成', reason);
      };
      const scope = editorScope();
      if (!cached || !scope || cached.scope !== scope
          || cached.baseVersion !== Number(riskPolicyCache?.risk_policy_version)) {
        clearPreview();
        failed('预览属于其他账户或活动版本，或预览已过期；请按当前版本重新查看差异。');
        return;
      }
      cached.submitting = true;
      try {
        await reloadRiskPolicy({ strict: true });
        if (!homeScopeIsCurrent(actionScope)) return;
        const context = riskDraftContext(riskPolicyCache, riskAccountId(host));
        if (context.scope !== cached.scope
            || cached.baseVersion !== Number(riskPolicyCache?.risk_policy_version)) {
          riskPreviewCache = null;
          refreshMarkup();
          failed('账户或活动版本已变化；旧输入、预览与本人确认已清除，请按当前版本重新编辑。');
          return;
        }
        const pending = riskPolicyCache?.activation?.pending || null;
        const ownPending = riskApprovalOwnsPending(cached, pending);
        if (context.pendingKey !== cached.pendingKey && !ownPending) {
          riskPreviewCache = null;
          refreshMarkup();
          failed('待生效状态已被其他操作改变，旧预览已作废。请核对最新状态并重新预览。');
          return;
        }
        const currentPatch = buildRiskPolicyPatch(host, riskPolicyCache || {});
        if (JSON.stringify(currentPatch) !== JSON.stringify(cached.patch)) {
          clearPreview();
          failed('当前输入与服务端预览不一致；请重新查看完整差异。');
          return;
        }
        if (ownPending) {
          cached.pendingKey = context.pendingKey;
          const baseline = pendingBaseline();
          if (baseline) baseline.value = context.pendingKey;
        }
        if (typeof cached.approvalId !== 'string' || !cached.approvalId) {
          const uuid = globalThis.crypto?.randomUUID?.();
          if (typeof uuid !== 'string' || !uuid) {
            failed('浏览器无法生成幂等确认编号，请刷新页面后重试。');
            return;
          }
          cached.approvalId = uuid;
        }
        if (cached.recommendationId && cached.recommendationAccountId) {
          consumeHomeRiskRecommendation(cached.recommendationAccountId, cached.recommendationId);
          renderHomeConversationInto(root);
        }
        const result = await confirmRiskPolicy(
          cached.baseVersion, cached.patch, cached.approvalId,
          cached.preview?.candidate_digest,
        );
        if (!homeScopeIsCurrent(actionScope)) return;
        if (cached.recommendationId) homeRiskActionResult = {account:actionScope.accountId, id:cached.recommendationId, text:result.status === 'UNCHANGED' ? '服务端确认规则未变化。' : '服务端已保存待生效版本。当前研究轮沿用原规则。'};
        if (result.status === 'UNCHANGED') {
          notice('没有创建待生效版本', '确认时策略已与当前活动值一致。');
        } else {
          notice('待生效版本已保存', '当前研究轮保持原版本；下一合法研究轮才会应用。现有锁和紧急停止保持原状态。');
        }
        if (loadedHomeRiskRecommendation?.recommendationId === cached.recommendationId) {
          loadedHomeRiskRecommendation = null;
        }
        riskPreviewCache = null;
        if (cached.recommendationId) renderHomeConversationInto(root);
        await reloadRiskPolicy();
        if (!homeScopeIsCurrent(actionScope)) return;
        const baseline = pendingBaseline();
        if (baseline) baseline.value = riskPendingFingerprint(riskPolicyCache?.activation?.pending);
        refreshMarkup();
      } catch (err) {
        if (!homeScopeIsCurrent(actionScope)) return;
        failed(err.message);
        if (err.status === 409) {
          riskPreviewCache = null;
          await reloadRiskPolicy();
          refreshMarkup();
        }
      } finally {
        cached.submitting = false;
      }
      return;
    }
    const ack = event.target?.closest?.('[data-risk-act="ack-lock"]');
    if (ack) {
      try {
        await acknowledgeLock(ack.getAttribute('data-lock-id') || '');
        if (!homeScopeIsCurrent(actionScope)) return;
        notice('已确认知晓', '服务端已记录用户已知悉；该操作不解除任何限制。');
      } catch (err) {
        if (!homeScopeIsCurrent(actionScope)) return;
        notice('确认知晓未完成', err.message);
      }
      await reloadRiskPolicy();
      if (!homeScopeIsCurrent(actionScope)) return;
      refreshMarkup();
      return;
    }
    const release = event.target?.closest?.('[data-risk-act="release-lock"]');
    if (release) {
      const lockId = release.getAttribute('data-lock-id') || '';
      const baseVersion = Number(release.getAttribute('data-base-version'));
      if (!lockId || !Number.isSafeInteger(baseVersion) || baseVersion < 1) {
        notice('申请释放未完成', '缺少 lock_id 或当前风控版本；请展开风控工作区后重试。');
        return;
      }
      try {
        await releaseLock(lockId, baseVersion);
        if (!homeScopeIsCurrent(actionScope)) return;
        notice('解锁申请已提交', '服务端已重查全部规则与数据新鲜度；未通过时保持锁定并给出原因。');
      } catch (err) {
        if (!homeScopeIsCurrent(actionScope)) return;
        notice('申请释放被拒绝', err.message);
      }
      await reloadRiskPolicy();
      if (!homeScopeIsCurrent(actionScope)) return;
      refreshMarkup();
    }
  });
}
function renderEventStreamInto(host) {
  if (!host) return;
  const scroller = host.querySelector('[data-es-stream]');
  const scrollTop = scroller ? scroller.scrollTop : 0;
  const open = host.hasAttribute('open');
  host.innerHTML = renderEventStream(eventStreamViewState());
  if (open) host.setAttribute('open', '');
  const next = host.querySelector('[data-es-stream]');
  if (next && scrollTop) next.scrollTop = scrollTop;
}

// ---- 2s 轮询管理（scheduler/document/fetch 可注入供测试） ----
// start() 即刻拉取一次并进入 2s 节奏；document.hidden 暂停；hasMount() 为假
//（已离开首页）时自停 —— 退出页面不得继续轮询（用户§十一.4）。

export function createHomeRuntimeManager(options = {}) {
  const scopeEpoch = homeScopeEpoch;
  const doc = options.document || globalThis.document;
  const tickMs = options.intervalMs ?? HOME_POLL_INTERVAL_MS;
  const sched = options.scheduler || {
    setInterval: (fn, ms) => setInterval(fn, ms),
    clearInterval: (id) => clearInterval(id),
  };
  let stopped = false;
  let timer = null;
  let pollBusy = false;

  function stop() {
    stopped = true;
    if (timer !== null) { sched.clearInterval(timer); timer = null; }
    doc.removeEventListener?.('visibilitychange', onVisibilityChange);
  }

  async function pollTick() {
    if (stopped) return;
    if (options.hasMount && !options.hasMount()) { stop(); return; }
    // 隐藏页面不发请求：定时器已由 visibilitychange 暂停，这里兜底跳过。
    if (doc.hidden === true) return;
    if (pollBusy) return;
    pollBusy = true;
    let changed = false;
    try {
      const page = await fetchEvents({ since: eventStreamUi.nextSince, limit: HOME_EVENT_PAGE, ...(eventStreamUi.filters || {}) }, options.fetchImpl);
      if (stopped || scopeEpoch !== homeScopeEpoch) return;
      changed = mergeEventPage(page);
      eventStreamUi.hasNew = false;
      if (eventStreamUi.error) { eventStreamUi.error = ''; changed = true; }
    } catch (err) {
      if (stopped || scopeEpoch !== homeScopeEpoch) return;
      const msg = '事件流刷新失败：' + (err?.message || err);
      if (eventStreamUi.error !== msg) { eventStreamUi.error = msg; changed = true; }
    } finally {
      pollBusy = false;
      if (changed) eventStreamUi.dirty = true;
      try { if (!stopped) options.onPollSettled?.(); } catch {}
    }
  }

  function onVisibilityChange() {
    if (stopped) return;
    if (doc.visibilityState === 'visible') {
      if (timer === null) { void pollTick(); timer = sched.setInterval(pollTick, tickMs); }
    } else if (timer !== null) {
      sched.clearInterval(timer);
      timer = null;
    }
  }

  return {
    get running() { return !stopped; },
    get polling() { return timer !== null; },
    start() {
      if (stopped || timer !== null) return;
      void pollTick();
      timer = sched.setInterval(pollTick, tickMs);
      doc.addEventListener?.('visibilitychange', onVisibilityChange);
    },
    stop,
    async refreshNow() { await pollTick(); },
  };
}

// Home 挂载入口：读取策略 → 状态卡门禁行 → 风控侧栏 → 事件流 wire → 轮询。
// 幂等：同一页面只允许一个活跃轮询；信用/未初始化布局无挂载点，不启动。
async function readHomeMinuteFill(root, scope) {
  const status = root.querySelector('[data-home-minute-fill]');
  if (!status || !scope.accountId || status.dataset.requested) return;
  status.dataset.requested = 'true';
  const digest = getState()?.account_configuration?.configuration?.digest;
  let message = '分钟模拟成交状态待核对；可在 K 线的「按用途查看行情状态」重新读取。';
  try {
    // Status only: the Workbench reads the account binding without fetching a quote.
    const response = await get('/api/market-data?status=1', { timeoutMs: 5000 });
    const row = response?.source_selection?.MINUTE_FILL;
    if (row?.purpose === 'MINUTE_FILL') {
      if (row.state === 'BOUND') {
        message = '分钟来源已绑定；成交仍须通过订单时段、报价和风控检查，定时买入另需日内撮合路径。';
      } else if (row.state === 'UNAVAILABLE' && row.reason_code === 'ACCOUNT_CONFIG_DAILY_MODE') {
        message = '当前账户使用日线计划。分钟模拟成交与需要日内撮合路径的定时买入均不可用。';
      } else if (row.state === 'UNAVAILABLE' && row.reason_code === 'ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY') {
        message = '分钟模拟成交受阻，账户尚无合格的分钟来源。可在 K 线的「按用途查看行情状态」核对。';
      } else if (row.state === 'UNAVAILABLE') {
        message = '分钟模拟成交受阻；可在 K 线的「按用途查看行情状态」核对原因。';
      }
    }
  } catch {
    // A failed status read leaves the execution capability unverified.
  }
  if (status.isConnected && isActivePaperHome() && homeScopeIsCurrent(scope)
    && getState()?.account_configuration?.configuration?.digest === digest) {
    status.textContent = message;
  }
}

export async function initHomeRuntimePolicies(options = {}) {
  const scope = currentHomeScope();
  const doc = options.document || globalThis.document;
  const root = options.root || doc?.getElementById?.('view-root');
  if (!root) return null;
  wireHomeConversation(root);
  wireHomeIfindQuote(root);
  if (isActivePaperHome()) {
    updateHomeModelCapabilitiesSignal(savedHomeModelCapabilitiesSignal());
    const latestState = getState();
    const hasReadAccount = Boolean(paperHomeReadAccount(latestState));
    void readHomeMinuteFill(root, scope);
    mountHomeObservations(root, scope, () => isActivePaperHome() && homeScopeIsCurrent(scope));
    if ((hasReadAccount || latestState?.first_model_setup?.required === false || latestState?.local_sandbox?.enabled === true || Boolean(pendingFirstModelChatDefault))
        && (!homePersonalOptions || homeModelCapabilitiesStale) && !homePersonalLoading && !homePersonalBusy) {
      void loadHomePersonalModels(root);
    }
    if (hasReadAccount
        && !homeAccountResearchState.loading && !homeAccountResearchState.running
        && !homeAccountResearchState.unsupported
        && (!homeAccountResearchState.status || homeAccountResearchState.accountId !== homeAccountId(latestState))) {
      void loadHomeAccountResearchStatus(root);
    }
  }
  if (!isPaperHome()) wireTickflowDailyPanel(root);
  if (activeHomeRuntime) activeHomeRuntime.stop();
  activeHomeRuntime = null;
  if (!isPaperHome() || root.querySelector?.('[data-home-conversation]')) {
    void recoverHomeConfirmationDirectory(root);
  }

  const streamHost = root.querySelector('[data-home-event-stream]');
  const riskHost = root.querySelector('[data-home-risk-details]');
  if (!streamHost) return null;

  await reloadRiskPolicy();
  if (!homeScopeIsCurrent(scope)) return null;

  const anchor = root.querySelector('.terminal-control-summary');
  if (anchor && typeof anchor.insertAdjacentHTML === 'function' && !root.querySelector('[data-risk-gate-line]')) {
    anchor.insertAdjacentHTML('beforeend', riskGateLine(riskGateProjection(riskPolicyCache)));
  }
  if (riskHost) {
    wireRiskSidebarActions(riskHost, root);
    const stateKey = riskStateKey(riskPolicyCache, riskAccountId(riskHost));
    renderRiskSidebarContent(riskHost);
    renderedRiskStateKey = stateKey;
  }
  updateRiskDynamic(root);

  let manager = null;
  const controller = {
    onFilter: async (filters) => {
      if (!homeScopeIsCurrent(scope)) return;
      eventStreamUi.filters = { ...filters };
      eventStreamUi.nextSince = 0;
      eventStreamUi.events = [];
      eventStreamUi.dirty = true;
      await manager?.refreshNow();
    },
    onLoadMore: async (since) => {
      try {
        const page = await fetchEvents({ since: Number(since) || 0, limit: HOME_EVENT_PAGE, ...(eventStreamUi.filters || {}) }, options.fetchImpl);
        if (!homeScopeIsCurrent(scope)) return;
        mergeEventPage(page);
        eventStreamUi.dirty = true;
      } catch (err) {
        if (!homeScopeIsCurrent(scope)) return;
        eventStreamUi.error = '事件流加载失败：' + (err?.message || err);
        eventStreamUi.dirty = true;
      }
      renderEventStreamInto(root.querySelector('[data-home-event-stream]'));
    },
    onNewEvents: async () => {
      if (!homeScopeIsCurrent(scope)) return;
      eventStreamUi.nextSince = 0;
      await manager?.refreshNow();
    },
  };

  manager = createHomeRuntimeManager({
    ...options,
    document: doc,
    hasMount: () => {
      if (!homeScopeIsCurrent(scope)) return false;
      const live = doc?.getElementById?.('view-root') || root;
      return Boolean(live?.querySelector?.('[data-home-event-stream]'));
    },
    onPollSettled: () => {
      const live = doc?.getElementById?.('view-root') || root;
      if (!live) return;
      updateRiskDynamic(live);
      if (eventStreamUi.dirty) {
        eventStreamUi.dirty = false;
        renderEventStreamInto(live.querySelector('[data-home-event-stream]'));
      }
    },
  });
  activeHomeRuntime = manager;

  wireEventStream(streamHost, controller);
  renderEventStreamInto(streamHost);
  eventStreamUi.dirty = false;

  // One delegated listener per view-root, guarded: the shell re-mounts home
  // panels on every repaint but the root element itself persists.
  if (!root.__homeEventSelectWired) {
    root.__homeEventSelectWired = true;
    root.addEventListener('aqn-event-select', (event) => { void applyEventSelection(event.detail || {}); });
  }

  manager.start();
  return manager;
}

// 页面离开 home 时可显式调用（terminal 后续接线）；导航离开也由 hasMount 自停兜底。
export function stopHomeRuntimePolicies() {
  stopHomeConversation();
  stopHomeIfindQuote();
  if (activeHomeRuntime) {
    activeHomeRuntime.stop();
    activeHomeRuntime = null;
  }
}

export function homeRiskPolicySnapshot() {
  return riskPolicyCache ? { ...riskPolicyCache } : null;
}

// Test seam only: reset the module's runtime so one import can exercise the
// mount lifecycle many times (production code never calls this).
function resetHomeAccountRuntime() {
  stockPoolAddition = null;
  stopHomeResearchTicker();
  homeResearchRun = { status: 'idle' };
  homeRecipient = 'control';
  homePersonalOptions = null;
  homeOverrideIdentity = '';
  homeModelProbe = null;
  homePersonalModel = '';
  homePersonalReasoning = '';
  homeStatelessPersonalTurns = [];
  homeContextTokens = null;
  cloudChatPermission = '';
  resetSandboxModelSave();
  sandboxResearchSettings = null;
  firstModelSetupState = defaultFirstModelSetupState();
  pendingFirstModelChatDefault = null;
  homeAccountResearchSequence += 1;
  homeAccountResearchState = defaultHomeAccountResearchState();
  clearPaperRoleAskPageState();
  homeResearchRequestSequence += 1;
  homeResearchRequest = null;
  if (typeof document !== 'undefined') {
    const status = document.querySelector?.('[data-home-research-request]');
    if (status) status.textContent = '账户已变化，上一研究请求状态已隐藏。';
  }
  resetHomeIfindQuote();
  selectedIfindChart = null;
  if (activeHomeRuntime) activeHomeRuntime.stop();
  activeHomeRuntime = null;
  riskPolicyCache = null;
  homeChatServerDispatch = null;
  renderedRiskStateKey = null;
  riskPreviewCache = null;
  loadedHomeRiskRecommendation = null;
  eventStreamUi.events = [];
  eventStreamUi.nextSince = 0;
  eventStreamUi.hasMore = false;
  eventStreamUi.loading = false;
  eventStreamUi.error = '';
  eventStreamUi.hasNew = false;
  eventStreamUi.filters = {};
  eventStreamUi.dirty = true;
  eventStreamUi.generation = null;
  eventStreamUi.projectionPending = false;
  marketRequestToken += 1;
  marketRequestController?.abort();
  marketRequestController = null;
  marketInFlight = null;
  lastGoodMarket = null;
  lastGoodMarketKey = '';
  savedDailyHistory = null;
  pendingSandboxChartSelection = undefined;
  selectedSymbol = '';
  selectedMarketProviderId = '';
  paperMarketAuto = true;
  paperMarketApproval = null;
  eventPinnedSymbol = '';
}

export function __resetHomeRuntimeForTest() {
  stopMarketAutoRefresh();
  marketAutoRefreshEnabled = true;
  homeThreads?.controller.abort();
  homeThreads = null;
  homeThreadMount?.view.destroy();
  homeThreadMount = null;
  sandboxHomeMemory?.dispose();
  sandboxHomeMemory = null;
  resetHomeAccountRuntime();
  syncPaperDiscussion(null, '');
}

globalThis.window?.addEventListener?.('hashchange', () => {
  if (!isActivePaperHome()) {
    clearPaperRoleAskPageState();
    stopMarketAutoRefresh();
  }
  if (isPaperHome()) syncPaperStartReview(getState());
});

subscribe((state, error) => {
  if (!state && isWorkbenchDisconnected(error)) return;
  const previousAccount = homeScopeAccount;
  syncHomeSourceAccount(state || {});
  if (isActivePaperHome()) syncPaperRoleAskScope(state || null);
  else clearPaperRoleAskPageState();
  syncPaperStartReview(state);
  if (isPaperHome()) syncPaperDiscussion(state, paperAccountDiscussionSymbol(state, selectedSymbol), {repaint:true});
  const marketApprovalRevoked = isPaperHome() && selectedMarketProviderId && paperMarketApproval !== null
    && !paperMarketSelectionCurrent(state, selectedMarketProviderId);
  if (marketApprovalRevoked) {
    paperMarketApproval = null;
    selectedIfindChart = null;
    resetHomeIfindQuote();
  }
  const context = JSON.stringify([homeScopeEpoch, homeScopeAccount, marketConfigurationSignature()]);
  if (marketApprovalRevoked || marketObservedContext !== context) {
    marketObservedContext = context;
    lastGoodMarket = null;
    lastGoodMarketKey = '';
    invalidateMarketRequest();
    const panel = typeof document === 'undefined' ? null : document.querySelector?.('[data-home-market-panel]');
    if (panel) {
      const message = homeScopeAccount ? '账户或来源配置已变化，旧图表已清除；按当前配置重新读取。' : '当前账户身份未确认，旧图表已清除；未发起行情请求。';
      for (const selector of ['[data-market-body]', '[data-market-evidence]', '[data-market-source-status]']) {
        const element = panel.querySelector?.(selector);
        if (element) element.textContent = message;
      }
      panel.setAttribute?.('aria-busy','false');
    }
  }
  if (homeResearchRequest && homeResearchRequest.configurationDigest !== state?.account_configuration?.configuration?.digest) {
    homeResearchRequestSequence += 1;
    homeResearchRequest = null;
    const requestStatus = typeof document === 'undefined' ? null : document.querySelector?.('[data-home-research-request]');
    if (requestStatus) requestStatus.textContent = '账户配置已变化，上一研究请求状态已隐藏。';
  }
  const quoteConfigurationChanged = syncHomeIfindQuoteConfiguration(state || {});
  if (quoteConfigurationChanged && homeIfindQuoteRoot) repaintHomeIfindQuote(homeIfindQuoteRoot);
  // Clear the old account's floating content immediately, before an unrelated
  // chart read can delay the shell's next full Home render.
  if (previousAccount !== homeScopeAccount) {
    if (activeHomeConversationRoot) renderHomeConversationInto(activeHomeConversationRoot);
    if (homeIfindQuoteRoot) repaintHomeIfindQuote(homeIfindQuoteRoot);
  }
});
