import { onWorkbenchRefresh } from '../app.js';
import { getWorkbench } from '../state.js';
import {
  initializeAccount,
  deriveAccountConfiguration,
  configureAccount,
  assembleAccount,
  reassembleAccount,
  openPaperApplication,
  startPaperApplication,
  bindExecutionPolicy,
  previewManualOrder,
  confirmManualOrderPreview,
  createManualOrderPreviewRequest,
  createManualOrderConfirmRequest,
  validateManualOrderPreview,
  validateManualOrderConfirm,
  requestManualOrderPreviewConfirmation,
  MANUAL_CONFIRM_LOOKUP_UNKNOWN_MESSAGE as MANUAL_ORDER_UNKNOWN_MESSAGE,
  createManualConfirmationDirectoryRequest, readManualConfirmationDirectory, validateManualConfirmationDirectory,
  readManualOrderConfirmation,
  validateManualOrderConfirmationLookup,
  control,
  newCommandKey,
} from '../api.js';
import {
  canInitializeAccount,
  canConfigureAccount,
  canAssembleAccount,
  canControlRuntime,
  isCreditAccount,
  isProductionPaper,
  initialCashCents,
  readAccountConfigurationForm,
  readMinimalAccountConfigurationForm,
  visibleLedger,
} from '../workbench-state.js';
import { escapeHtml } from '../format.js';
import { minimumListingCalendarMonthsText } from '../terminal/format.js';
import { notice } from '../components.js';
import { retryCommandKey, completeCommandIntent, readPendingManualConfirmation, rememberPendingManualConfirmation, forgetPendingManualConfirmation, readRetainedManualConfirmations, retainPendingManualConfirmation } from '../terminal/command.js';
import { renderTeamRecovery } from '../terminal/team-recovery.js';
import { orderExecutionSummary, renderStrategyControlSummary, manualConfirmationDirectoryMarkup } from '../views/ledger.js';

const $ = (id) => document.getElementById(id);
const inFlight = new WeakSet();
const pendingControls = new Map();
let controlInFlight = false;
let pendingBindKey = null;
let manualOrderInFlight = false;
let pendingManualConfirm = null;

const manualPendingByAccount = new Map();
const manualDraftsByAccount = new Map();
const manualPreviewsInFlight = new Set();
let manualAccountId = null;
let manualAccountEpoch = 0;
let manualOpenDialog = null;
let manualConfirmationDirectory = null;
let manualDirectoryGeneration = 0;
const manualDirectoryQueries = new Set();

function syncManualOrderAccount(state = getWorkbench()) {
  const ledgerId = visibleLedger(state)?.account_id || '';
  const setupId = state?.account_setup?.account?.account_id || '';
  const accountId = ledgerId && (!setupId || setupId === ledgerId) ? ledgerId : '';
  if (accountId !== manualAccountId) {
    // Close only this entry's own dialog; its pending Promise resolves as cancel.
    manualOpenDialog?.close?.('cancel');
    manualOpenDialog = null;
    const fields = ['manual-symbol','manual-side','manual-quantity','manual-limit','manual-phase'];
    if (manualAccountId) manualDraftsByAccount.set(manualAccountId,
      Object.fromEntries(fields.map(id => [id, document.getElementById(id)?.value || ''])));
    const draft = manualDraftsByAccount.get(accountId) || {};
    for (const id of fields) {
      const field = document.getElementById(id);
      if (field) field.value = draft[id] ?? (id === 'manual-side' ? 'BUY' : '');
    }
    manualOrderInFlight = false;
    manualAccountId = accountId;
    manualAccountEpoch += 1;
    manualConfirmationDirectory = null;
    manualDirectoryGeneration += 1;
    pendingManualConfirm = manualPendingByAccount.get(accountId) || null;
    // Clear account-bound ticket content immediately, even when another part
    // of the page is waiting for data before its next render.
    if (typeof document !== 'undefined') {
      for (const ticket of document.querySelectorAll?.('[data-manual-order-account]') || []) {
        if (ticket.getAttribute?.('data-manual-order-account') !== accountId) {
          ticket.textContent = '账户身份已变化，旧订单确认内容已隐藏；请查看当前账户。';
        }
      }
    }
  }
  if (accountId && pendingManualConfirm?.confirmRequest && !pendingManualConfirm.inFlight) {
    const active = readPendingManualConfirmation(accountId);
    const retained = readRetainedManualConfirmations(accountId);
    if (!active && retained.status === 'AVAILABLE' && retained.records.some(row => row.confirm_request.command_key === pendingManualConfirm.confirmRequest.command_key)) {
      manualPendingByAccount.delete(accountId);
      pendingManualConfirm = null;
    }
  }
  if (accountId && !pendingManualConfirm) {
    const saved = readPendingManualConfirmation(accountId);
    if (saved) {
      pendingManualConfirm = saved.status === 'RECOVERED'
        ? {accountId,operation:saved.operation,confirmRequest:saved.confirm_request,restored:true,persistence:saved.persistence,inFlight:false}
        : {accountId,restored:true,recoveryInvalid:true,inFlight:false};
      manualPendingByAccount.set(accountId,pendingManualConfirm);
    }
  }
  return {accountId,epoch:manualAccountEpoch};
}

const manualRetainedQueries = new Set();

function preserveUnknownAndContinue() {
  const scope = syncManualOrderAccount();
  const pending = pendingManualConfirm;
  if (!scope.accountId || !pending || pending.inFlight || pending.recoveryInvalid || !pending.confirmRequest) return false;
  const accepted = window.confirm('此前确认结果仍为 UNKNOWN：可能已经执行，也可能仍在处理中。请先核对订单账本，避免重复下单。继续仅解除本地界面阻塞，原身份仍保留供只读查询；不会撤销、重发或判定此前订单未执行。是否保留待核对记录并继续？');
  if (!accepted || !manualOrderScopeCurrent(scope) || pendingManualConfirm !== pending || pending.inFlight) return false;
  retainPendingManualConfirmation(scope.accountId,pending.operation,pending.confirmRequest);
  if (pending.intent && pending.previewBody) completeCommandIntent(pending.intent,pending.previewBody);
  if (manualPendingByAccount.get(scope.accountId) === pending) manualPendingByAccount.delete(scope.accountId);
  pendingManualConfirm = null;
  return true;
}

async function queryRetainedManualConfirmation(commandKey) {
  const scope = syncManualOrderAccount();
  if (!scope.accountId) return null;
  const saved = readRetainedManualConfirmations(scope.accountId);
  const row = saved.status === 'AVAILABLE' && saved.records.find(item => item.confirm_request.command_key === commandKey);
  if (!row) throw new Error('原待核对身份不可用，未发起查询。');
  const key = JSON.stringify([scope.accountId,commandKey]);
  if (manualRetainedQueries.has(key)) return null;
  manualRetainedQueries.add(key);
  try {
    const raw = await readManualOrderConfirmation(row.confirm_request);
    if (!manualOrderScopeCurrent(scope)) return null;
    const result = validateManualOrderConfirmationLookup(raw,row.confirm_request,row.operation);
    if (result.status === 'RESOLVED') forgetPendingManualConfirmation(scope.accountId,row.confirm_request);
    return result;
  } catch (error) {
    if (!manualOrderScopeCurrent(scope)) return null;
    if (manualPreviewErrorCode(error) === 'PAPER_APPLICATION_REQUIRED') {
      throw new Error('请先通过原流程打开当前模拟账户，再手动查询原确认结果；不会自动打开账户或重发订单。');
    }
    throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE,{cause:error});
  } finally { manualRetainedQueries.delete(key); }
}

function manualDirectoryCurrent(scope, generation) {
  return manualOrderScopeCurrent(scope) && manualDirectoryGeneration === generation;
}

async function discoverManualConfirmationDirectory(next = false) {
  const scope = syncManualOrderAccount();
  if (!scope.accountId || manualConfirmationDirectory?.status === 'LOADING') return null;
  const previousPage = next ? manualConfirmationDirectory?.page : null;
  if (next && !previousPage?.next_cursor) return null;
  const request = createManualConfirmationDirectoryRequest(scope.accountId,previousPage?.next_cursor ?? null);
  const generation = ++manualDirectoryGeneration;
  manualConfirmationDirectory = {status:'LOADING',page:null,generation,error:null};
  try {
    const raw = await readManualConfirmationDirectory(request);
    if (!manualDirectoryCurrent(scope,generation)) return null;
    const page = validateManualConfirmationDirectory(raw,request,previousPage);
    manualConfirmationDirectory = {status:'LOADED',page,generation,error:null,results:new Map()};
    return page;
  } catch (error) {
    if (!manualDirectoryCurrent(scope,generation)) return null;
    const code = manualPreviewErrorCode(error);
    const detail = code === 'PAPER_APPLICATION_REQUIRED'
      ? '请先通过原流程打开当前模拟账户，再手动发现原预览与确认记录；不会自动启动账户。'
      : code === 'MANUAL_ORDER_CONFIRMATION_CURSOR_INVALID'
        ? '原目录游标已失效，请手动重新发现；不会自动回退或清除未决记录。'
        : '目录未能可靠读取，原确认结果仍未知；可手动重新发现，不据此判定未执行。';
    manualConfirmationDirectory = {status:'ERROR',page:null,generation,error:detail};
    return null;
  }
}

async function queryDiscoveredManualConfirmation(sequence, generation) {
  const scope = syncManualOrderAccount();
  const directory = manualConfirmationDirectory;
  if (!scope.accountId || directory?.status !== 'LOADED' || directory.generation !== generation) return null;
  const row = directory.page.items.find(item => item.sequence === sequence);
  if (row?.record_status !== 'VALID' || !row.request || row.request.expected_account_id !== scope.accountId) return null;
  const key = JSON.stringify([scope.accountId,scope.epoch,generation,sequence]);
  if (manualDirectoryQueries.has(key)) return null;
  manualDirectoryQueries.add(key);
  directory.results.set(sequence,{status:'READING'});
  try {
    const raw = await readManualOrderConfirmation(row.request);
    if (!manualDirectoryCurrent(scope,generation)) return null;
    const result = validateManualOrderConfirmationLookup(raw,row.request,row.operation);
    directory.results.set(sequence,{status:result.status,result});
    return result;
  } catch (error) {
    if (!manualDirectoryCurrent(scope,generation)) return null;
    const message = manualPreviewErrorCode(error) === 'PAPER_APPLICATION_REQUIRED'
      ? '请先通过原流程打开当前模拟账户，再手动查询。不会自动启动或重发。'
      : '原确认结果仍未知，未取得可核对的回执；不会自动确认或补发。';
    directory.results.set(sequence,{status:'UNKNOWN',message});
    return null;
  } finally { manualDirectoryQueries.delete(key); }
}

function discoveredManualResultText(sequence) {
  const result = manualConfirmationDirectory?.results?.get(sequence);
  if (!result) return 'UNKNOWN · 尚未查询原回执';
  if (result.status === 'READING') return '正在只读核对原回执…';
  if (result.status === 'RESOLVED') return `已找到原确认回执：${result.result.result.status}。这是原记录，不是当前成交状态。`;
  return result.message || `UNKNOWN · ${result.result?.error_code || '结果尚未证实'}；不能据此判断未执行。`;
}

function manualOrderScopeCurrent(scope) {
  const current = syncManualOrderAccount();
  return Boolean(scope?.accountId) && current.accountId === scope.accountId && current.epoch === scope.epoch;
}


const DEFINITIVE_PREVIEW_REFUSALS = new Set([
  'MANUAL_PREVIEW_OWNER_NOT_READY',
  'MANUAL_ORDER_PREVIEW_NOT_READY',
  'MANUAL_ORDER_PREVIEW_REQUEST_INVALID',
  'MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID',
  'MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT',
  'MANUAL_ORDER_PREVIEW_STALE',
  'MANUAL_ORDER_PREVIEW_EXPIRED',
  'MANUAL_ORDER_PREVIEW_INVALIDATED',
]);

function manualPreviewErrorCode(error) {
  return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code;
}

function intentCommandKey(intent, body) {
  return typeof retryCommandKey === 'function' ? retryCommandKey(intent, body) : newCommandKey();
}

function completeIntent(intent, body) {
  if (typeof completeCommandIntent === 'function') completeCommandIntent(intent, body);
}

function releasePendingManualConfirm(pending = pendingManualConfirm) {
  if (!pending) return;
  if (pending.intent && pending.previewBody) completeIntent(pending.intent, pending.previewBody);
  if (pending.confirmRequest) forgetPendingManualConfirmation(pending.accountId,pending.confirmRequest);
  if (manualPendingByAccount.get(pending.accountId) === pending) manualPendingByAccount.delete(pending.accountId);
  if (pendingManualConfirm === pending) pendingManualConfirm = null;
}

async function retryPendingManualConfirm(description = '原确认回执查询', {sendOriginal = false} = {}) {
  const scope = syncManualOrderAccount();
  const pending = pendingManualConfirm;
  if (!scope.accountId || !pending || pending.accountId !== scope.accountId) throw new Error('当前账户没有待核对的原订单确认。');
  if (pending.recoveryInvalid || !pending.confirmRequest) throw new Error('原确认身份不完整，不能查询或重发；请查看当前账户的订单历史。');
  if (sendOriginal && pending.restored) throw new Error('恢复的记录仅供查询，不允许重发确认。');
  if (pending.inFlight) return null;
  pending.inFlight = true;
  try {
    let raw;
    try {
      if (sendOriginal) raw = await confirmManualOrderPreview(pending.confirmRequest);
      else {
        const lookup = await readManualOrderConfirmation(pending.confirmRequest);
        if (!manualOrderScopeCurrent(scope)) return null;
        const checked = validateManualOrderConfirmationLookup(lookup,pending.confirmRequest,pending.operation);
        if (checked.status === 'UNKNOWN') {
          pending.lookupCode = checked.error_code;
          throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
        }
        raw = checked.result;
      }
    } catch (error) {
      if (!manualOrderScopeCurrent(scope)) return null;
      if (sendOriginal && DEFINITIVE_PREVIEW_REFUSALS.has(manualPreviewErrorCode(error))) {
        releasePendingManualConfirm(pending);
        throw error;
      }
      if (!sendOriginal && manualPreviewErrorCode(error) === 'PAPER_APPLICATION_REQUIRED') {
        throw new Error('请先通过原流程打开当前模拟账户，再手动查询原确认结果；不会自动打开账户或重发订单。');
      }
      throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE, {cause:error});
    }
    // An already sent command may have committed. Switching accounts only
    // hides its reply; retain its exact confirmation for an explicit retry.
    if (!manualOrderScopeCurrent(scope)) return null;
    let response;
    try { response = validateManualOrderConfirm(raw, pending.confirmRequest, pending.operation); }
    catch (error) { throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE, {cause:error}); }
    if (response.status === 'UNKNOWN') throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
    const expected = {SUBMIT:'ACCEPTED',CANCEL:'CANCELLED',REPLACE:'REPLACED'}[pending.operation];
    if (response.status !== expected) {
      releasePendingManualConfirm(pending);
      throw new Error(response.error_code || `MANUAL_ORDER_PREVIEW_${response.status}`);
    }
    releasePendingManualConfirm(pending);
    return response.operation_receipt;
  } finally { pending.inFlight = false; }
}

async function previewAndConfirmManualOrder(operation, terms, intent) {
  const scope = syncManualOrderAccount();
  if (!scope.accountId) throw new Error('当前账户身份未确认，未发起订单预览。');
  if (pendingManualConfirm) throw new Error('上一笔订单确认结果仍未确定，请先核对原确认。');
  if (manualPreviewsInFlight.has(scope.accountId)) return null;
  manualPreviewsInFlight.add(scope.accountId);
  try {
    const ledger = visibleLedger(getWorkbench());
    const previewBody = createManualOrderPreviewRequest(ledger, operation, terms);
  
    let commandKey = intentCommandKey(intent, previewBody);
    if (readRetainedManualConfirmations(scope.accountId).records.some(row => row.confirm_request.command_key === commandKey)) {
      // A preserved unknown confirmation is never the next user intent.
      completeCommandIntent(intent,previewBody);
      commandKey = intentCommandKey(intent,previewBody);
    }
    const previewRequest = {...previewBody,command_key:commandKey};
    let raw;
    try { raw = await previewManualOrder(previewRequest); }
    catch (error) {
      if (!manualOrderScopeCurrent(scope)) return null;
      if (DEFINITIVE_PREVIEW_REFUSALS.has(manualPreviewErrorCode(error))) completeIntent(intent,previewBody);
      throw error;
    }
    if (!manualOrderScopeCurrent(scope)) return null;
    const preview = validateManualOrderPreview(raw, previewRequest);
    if (preview.status !== 'PREVIEW_READY') {
      if (preview.status !== 'UNKNOWN') completeIntent(intent, previewBody);
      if (preview.status === 'UNKNOWN') throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
      throw new Error(preview.error_code || `MANUAL_ORDER_PREVIEW_${preview.status}`);
    }
    const matchingLedger = () => {
      const current = visibleLedger(getWorkbench());
      return manualOrderScopeCurrent(scope) && current?.account_id === preview.account_id && current?.version === preview.ledger_version;
    };
    if (!matchingLedger()) {
      completeIntent(intent,previewBody);
      throw new Error('账户或账本版本已变化，请重新查看最新预览。');
    }
    const confirmation = requestManualOrderPreviewConfirmation(preview,commandKey);
    const dialog = typeof document === 'undefined' ? null : document.querySelector?.('dialog.manual-order-preview-dialog');
    manualOpenDialog = dialog;
    const approved = await confirmation;
    if (manualOpenDialog === dialog) manualOpenDialog = null;
    // Re-check after the asynchronous owner dialog, including A→B→A epochs.
    if (!manualOrderScopeCurrent(scope)) { completeIntent(intent,previewBody); return null; }
    if (!approved) { completeIntent(intent,previewBody); return null; }
    if (!matchingLedger()) {
      completeIntent(intent,previewBody);
      throw new Error('账本版本已变化，原确认未发送；请重新查看最新预览。');
    }
    const confirmRequest = createManualOrderConfirmRequest(preview,commandKey);
    const saved = rememberPendingManualConfirmation(scope.accountId,operation,confirmRequest);
    pendingManualConfirm = {accountId:scope.accountId,intent,previewBody,operation,preview,
      confirmRequest,persistence:saved.persistence,inFlight:false};
    manualPendingByAccount.set(scope.accountId,pendingManualConfirm);
    return await retryPendingManualConfirm('订单确认', {sendOriginal:true});
  } finally { manualPreviewsInFlight.delete(scope.accountId); }
}

function normalizeMoneyInput(value) {
  const cleaned = String(value || '').replace(/[^\d.]/g, '');
  if (!cleaned) return '';
  const parts = cleaned.split('.');
  const whole = (parts.shift() || '0').replace(/^0+(?=\d)/, '');
  const fraction = parts.join('').slice(0, 2).padEnd(2, '0');
  return `${whole}.${fraction}`;
}

function runtimeQualificationSummary(report) {
  if (!report || report.schema !== 'AQN-PAPER-RUNTIME-QUALIFICATION/1') return '';
  const states = {
    NOT_READY: '运行资格尚未就绪', READY_FOR_PUBLICATION: '运行资格待启动时验证',
    QUALIFIED: '运行资格已验证', REVOKED: '运行资格已撤销',
  };
  const labels = {
    configuration: '账户配置', profile_lease: '账户占用身份', resources: '运行资源身份',
    execution_policy: '执行规则', ledger: '账本规则绑定', 'account.authority': '账户权限与恢复状态', trusted_clock: '可信时钟',
    'model.inference': '五角色真实推理', 'market.pit': '历史行情与数据时点',
    'news.coverage': '公告新闻覆盖', 'model.usage_store': '模型用量记账',
    'research.scope': '全市场分层研究', valuation: '持仓估值',
  };
  const dependencies = Array.isArray(report.dependencies) ? report.dependencies : [];
  const gaps = [...new Set(dependencies.filter((row) => row?.state !== 'VERIFIED')
    .map((row) => {
      const key = String(row?.key || '');
      if (labels[key]) return labels[key];
      if (key.startsWith('execution.phase.')) return '交易阶段行情';
      if (key.startsWith('model.')) return '模型路由、授权或容量';
      return '运行证据';
    }))];
  const state = states[report.state] || '运行资格未知';
  return gaps.length ? `${state}；待核验：${gaps.join('、')}。` : `${state}。`;
}

const LEGACY_TRADING_DAYS = '2026-09-15,2026-09-16';

function localDateValue(date) {
  const pad = (value) => String(value).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
}

function nextWeekday(date) {
  const result = new Date(date);
  do {
    result.setDate(result.getDate() + 1);
  } while (result.getDay() === 0 || result.getDay() === 6);
  return result;
}

function localTimeValue(date) {
  const pad = (value) => String(value).padStart(2, '0');
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function freshScheduleDefaults() {
  const now = new Date();
  const minute = now.getHours() * 60 + now.getMinutes();
  let firstDay = new Date(now);
  let runTime = '10:00:00';
  if (minute < 9 * 60 + 30) {
    // A pre-open user can still run the first task at the ordinary open.
    runTime = '10:00:00';
  } else if (minute < 14 * 60 + 57) {
    const candidate = new Date(now.getTime() + 2 * 60 * 1000);
    const candidateMinute = candidate.getHours() * 60 + candidate.getMinutes();
    if (candidateMinute < 14 * 60 + 57) {
      runTime = localTimeValue(candidate);
    } else {
      firstDay = nextWeekday(now);
    }
  } else {
    // Do not prefill a schedule that is already outside the Paper session.
    firstDay = nextWeekday(now);
  }
  const secondDay = nextWeekday(firstDay);
  return {
    tradingDays: `${localDateValue(firstDay)},${localDateValue(secondDay)}`,
    runTime,
  };
}

function syncFreshScheduleDefaults(currentConfig) {
  if (currentConfig) return;
  const times = $('config-run-times');
  if (!times) return;
  // ``config-trading-days`` is deliberately left blank: an empty field is how
  // the user asks the backend to read the sourced exchange calendar.  Filling
  // it with browser weekdays made that path unreachable and could bind a
  // holiday as a trading day.
  if (!times.value.trim() || times.value.trim() === '10:00:00') {
    times.value = freshScheduleDefaults().runTime;
  }
}

function syncConfigurationFields(state = getWorkbench()) {
  const strategyChoice = $('config-strategy-choice');
  const strategyVersion = $('config-strategy-version');
  const modelChoice = $('config-model-choice');
  const modelName = $('config-model-name');
  const modelProvider = $('config-model-provider-id');
  const modelGrant = $('config-model-grant-id');
  const modelAccount = $('config-model-account-id');
  const localModelResourceDir = $('config-local-model-resource-dir');
  const localModelResourceField = localModelResourceDir?.closest?.('.field');
  if (!strategyChoice || !strategyVersion || !modelChoice) return;

  const strategyHint = strategyChoice.closest?.('.field')?.querySelector('.field-hint');
  if (strategyHint) {
    strategyHint.textContent = '此表单只保存当前账户配置中的策略引用，不会把研究建议或自由文本草稿转换为可执行版本。请在研究页“可执行预设”中创建版本并读取真实资格；满足条件后再审阅同账户切换快照和旧单处置并批准下一轮。预约回执不代表已经切换或撤单。';
  }
  const currentConfig = state?.account_configuration?.configuration;
  if (localModelResourceDir) {
    localModelResourceDir.value = currentConfig?.local_model_resource_dir || '';
  }
  syncFreshScheduleDefaults(currentConfig);
  strategyChoice.disabled = state?.account_configuration?.status === 'CONFIGURED';
  if (currentConfig?.strategy_version) {
    strategyVersion.value = currentConfig.strategy_version;
    if (![...strategyChoice.options].some((option) => option.value === currentConfig.strategy_version)) {
      const option = document.createElement('option');
      option.value = currentConfig.strategy_version;
      option.textContent = currentConfig.strategy_version;
      strategyChoice.append(option);
    }
    strategyChoice.value = currentConfig.strategy_version;
  }
  const applyStrategy = () => { strategyVersion.value = strategyChoice.value; };
  strategyChoice.onchange = applyStrategy;
  applyStrategy();

  const applyModel = () => {
    if (modelChoice.value === 'configured-llm') {
      const configured = state?.model_settings || {};
      // Paper execution is deliberately bound to the configured quick model.
      // The deep model is reserved for the research graph and the backend
      // rejects it as an account execution client.
      modelName.value = configured.quick_model || configured.deep_model || modelName.value;
      modelProvider.value = 'USER_CONFIGURED_OPENAI_COMPATIBLE';
      modelGrant.value = 'user-configured-llm';
      modelAccount.value = 'paper-local';
    } else {
      modelName.value = 'aqn-qwen3-4b-pinned-candidate';
      modelProvider.value = 'llama-cpp';
      modelGrant.value = 'local-qwen3-4b';
      modelAccount.value = 'paper-local';
    }
    if (localModelResourceField) {
      localModelResourceField.hidden = modelProvider.value !== 'llama-cpp';
    }
  };
  if (currentConfig?.model_provider_id === 'USER_CONFIGURED_OPENAI_COMPATIBLE') modelChoice.value = 'configured-llm';
  modelChoice.onchange = applyModel;
  applyModel();

}

// Derive the real 16-field configuration from the small selection and only
// then save it.  Derivation is read-only, so a failure must surface the
// backend's own error code instead of a fabricated success; the command key
// is shared with the follow-up save so a lost response still reconciles.
async function deriveThenConfigure(minimal, commandKey) {
  let receipt;
  try {
    receipt = await deriveAccountConfiguration(minimal);
  } catch (error) {
    throw new Error(`配置派生失败（${error.message}）`);
  }
  const configuration = receipt?.configuration;
  if (!configuration || typeof configuration !== 'object' || Array.isArray(configuration)) {
    throw new Error('配置派生失败（DERIVED_CONFIGURATION_MISSING）');
  }
  // Echo the digests the backend actually computed so the operator can see
  // that no placeholder was submitted on their behalf.
  const policyDigest = $('config-policy-digest');
  const calendarDigest = $('config-calendar-digest');
  if (policyDigest) policyDigest.value = configuration.policy_digest || '';
  if (calendarDigest) calendarDigest.value = configuration.calendar_digest || '';
  return configureAccount(configuration, commandKey);
}

async function run(k, button, fn) {
  if (!button || button.disabled || inFlight.has(button)) return;
  if (k.startsWith('control:') && controlInFlight) {
    return notice('运行控制中', '另一个运行控制正在处理，请等待实际状态刷新。');
  }
  let pending = pendingControls.get(k);
  if (!pending) {
    const identity = { action: k };
    pending = {
      identity,
      key: intentCommandKey('simulation-account-action', identity),
      fn,
      acknowledged: false,
    };
    pendingControls.set(k, pending);
  }
  button.disabled = true;
  inFlight.add(button);
  if (k.startsWith('control:')) controlInFlight = true;
  try {
    if (!pending.acknowledged) {
      await pending.fn(pending.key);
      pending.acknowledged = true;
      completeIntent('simulation-account-action', pending.identity);
    }
    notice('已提交', '命令已发送；请以刷新后的权威状态为准。');
    const refreshed = await window.aqnRefreshWorkbench();
    if (refreshed) pendingControls.delete(k);
  } catch (err) {
    notice('操作失败', err.message);
  } finally {
    inFlight.delete(button);
    if (k.startsWith('control:')) controlInFlight = false;
    button.disabled = false;
    render(getWorkbench());
  }
}

function setSessionPill(state, error) {
  const el = $('session-status');
  if (error || !state) {
    el.className = 'pill pill-danger';
    el.textContent = '状态不可用';
    return;
  }
  el.className = state.application ? 'pill pill-info' : 'pill pill-neutral';
  el.textContent = state.stage;
}

function renderAccount(state) {
  const setupPanel = $('account-setup-panel');
  const form = $('account-setup-form');
  const configForm = $('account-config-form');
  const assemblyForm = $('account-assembly-form');
  const setup = state.account_setup;
  const config = state.account_configuration;
  const assembly = state.account_assembly;

  if (state.stage !== 'ACCOUNT_SETUP_NOT_READY') {
    setupPanel.hidden = state.stage === 'ENGINEERING_VALIDATION' && !setup;
    if (state.stage === 'BOOTSTRAP_NOT_READY') {
      $('account-setup-summary').textContent = '只读启动阶段：账户初始化表单由后端能力决定是否展示。';
      form.hidden = true;
      configForm.hidden = true;
      assemblyForm.hidden = true;
    } else {
      $('account-setup-summary').textContent = '当前阶段不在账户初始化链路；运行状态见调度与账本。';
      form.hidden = true;
      configForm.hidden = true;
      assemblyForm.hidden = true;
    }
    return;
  }

  setupPanel.hidden = false;
  syncConfigurationFields(state);
  form.hidden = !canInitializeAccount(state);
  // Config form only after initialization (or when already configured).
  const showConfig = canConfigureAccount(state) || config?.status === 'CONFIGURED';
  configForm.hidden = !showConfig;
  const showAssembly = canAssembleAccount(state) || assembly?.status === 'ASSEMBLED';
  assemblyForm.hidden = !showAssembly;

  const initBtn = $('initialize-account');
  const configBtn = $('save-account-config');
  const assemblyBtn = $('assemble-account');
  initBtn.disabled = !canInitializeAccount(state) || inFlight.has(initBtn);
  configBtn.disabled = !canConfigureAccount(state) || inFlight.has(configBtn);
  assemblyBtn.disabled = !canAssembleAccount(state) || inFlight.has(assemblyBtn);
  $('initial-cash').disabled = setup.status === 'INITIALIZED';
  const configLocked = config?.status === 'CONFIGURED';
  configForm.querySelectorAll('input, select, textarea').forEach((el) => {
    if (configLocked) el.setAttribute('readonly', 'readonly');
    else el.removeAttribute('readonly');
  });

  if (setup.status === 'INITIALIZED') {
    $('account-setup-summary').textContent = `账户 ${setup.account.account_id} 已初始化；初始本金 ${setup.account.initial_cash}。运行资源仍未就绪，研究、调度和交易控制保持关闭。`;
  } else if (setup.can_initialize === true) {
    $('account-setup-summary').textContent = '仅创建空仓 Paper 账本。初始化不会启动研究、自动调度或交易。';
  } else {
    $('account-setup-summary').textContent = '账户初始化权限未知或未授予；不会假定可用。';
  }

  if (config?.status === 'CONFIGURED') {
    const body = config.configuration;
    $('account-config-summary').textContent = `已保存同账户配置（策略 ${body.policy_id} / 调度 ${body.schedule_id}@${body.schedule_version}；新股上市期限 ${minimumListingCalendarMonthsText(body)}）。配置不授予真实数据、时钟或模型就绪。`;
  } else if (config?.status === 'UNCONFIGURED') {
    $('account-config-summary').textContent = '填写标的与交易日后，由后端从真实策略/日历对象派生摘要，再保存到当前同一账户。不会重建账户或复制余额。';
  } else {
    $('account-config-summary').textContent = '配置状态未知；不会假定可用。';
  }

  if (assembly?.status === 'ASSEMBLED') {
    const gaps = Array.isArray(state.assembled_runtime?.gaps) ? state.assembled_runtime.gaps : [];
    $('account-assembly-summary').textContent = `同账户已装配 jobs/session/scheduler（命令 ${assembly.assembly.command_key}）。${gaps.length ? `仍缺：${gaps.join('、')}。` : ''}打开并恢复 Paper 宿主后，调度会自动执行研究→BUY/SELL/HOLD→风控接受→Paper 模拟报价成交。`;
  } else if (assembly?.status === 'NOT_ASSEMBLED') {
    $('account-assembly-summary').textContent = '在当前同一账户上创建 jobs 与 session 文件。不重建账本，不授予运行权限。';
  } else {
    $('account-assembly-summary').textContent = '装配状态未知；不会假定可用。';
  }
}

function renderScheduler(state) {
  const host = $('scheduler-state');
  const scheduler = state.scheduler;
  const application = state.application;
  if (!scheduler && !application) {
    host.className = 'empty';
    host.textContent =
      state.stage === 'ACCOUNT_SETUP_NOT_READY'
        ? '账户尚未装配调度；初始化与配置完成后可继续。'
        : state.stage === 'BOOTSTRAP_NOT_READY'
          ? '只读启动未接入自动调度。'
          : '自动调度未接入。';
    return;
  }
  host.className = 'stack-2';
  host.replaceChildren();
  const recovery = document.createElement('div');
  recovery.innerHTML = renderTeamRecovery(state) + renderStrategyControlSummary(state);
  if (recovery.childElementCount) host.append(recovery);
  const lines = [];
  if (scheduler) {
    const planLabels = { ACTIVE: '普通运行计划已启用', PAUSED: '普通暂停', STOPPED: '普通停止' };
    lines.push(`运行计划：${planLabels[scheduler.plan_state] || '状态未知'}；普通暂停或停止允许团队自主评估恢复。禁止自动恢复请在首页使用紧急停止。`);
    Object.entries(scheduler).forEach(([k, v]) => {
      if (['team_recovery', 'emergency_stop', 'plan_state'].includes(k)) return;
      lines.push(`${k}: ${typeof v === 'object' ? JSON.stringify(v) : String(v)}`);
    });
  }
  if (application) {
    lines.push(`application.status: ${application.status}`);
    lines.push(`application.mode: ${application.mode}`);
    const capability = application.paper_order_capability;
    if (capability) {
      lines.push(`paper.fill: ${capability.fill ? capability.fill_mode : `未就绪（${capability.fill_mode || 'PAPER_FILL_NOT_READY'}）`}`);
    }
    if (application.reasons?.length) lines.push(`reasons: ${application.reasons.join(', ')}`);
  }
  lines.forEach((text) => {
    const p = document.createElement('div');
    p.className = 'card card-muted';
    p.textContent = text;
    host.append(p);
  });
}

function renderPipeline(state) {
  if (isCreditAccount(visibleLedger(state))) {
    $('pipe-research').textContent = '信用研究链未接通';
    $('pipe-proposal').textContent = '信用订单未接通';
    $('pipe-risk').textContent = '信用风控未接通';
    $('pipe-fill').textContent = '信用成交未接通';
    return;
  }
  const results = state.results?.length || 0;
  $('pipe-research').textContent = results ? `${results} 条结果` : state.runtime ? '运行层就绪' : '等待';
  $('pipe-proposal').textContent = state.runtime ? '由后端生成' : '未接入';
  $('pipe-risk').textContent = state.runtime ? 'PreTrade 规则' : '未接入';
  const fill = state.application?.paper_order_capability;
  $('pipe-fill').textContent = fill?.fill === true
    ? 'Paper 模拟报价成交'
    : visibleLedger(state) ? '等待 Paper 模拟成交就绪' : '未接入';
}

function renderControls(state) {
  const ledger = visibleLedger(state);
  const emergency = state.scheduler?.emergency_stop != null;
  const recoveryRequired = ledger?.hard_lock === true || ledger?.execution_status === 'RECOVERY_REQUIRED'
    || (Array.isArray(ledger?.timing_pending) && ledger.timing_pending.length > 0);
  const enabled = canControlRuntime(state) && !controlInFlight;
  document.querySelectorAll('[data-control]').forEach((b) => {
    b.disabled = !enabled || inFlight.has(b) || emergency || recoveryRequired;
    b.title = emergency ? '紧急停止仅本人可在首页解除；普通恢复不能解除紧急锁。'
      : recoveryRequired ? '账本恢复或写入确认尚未完成。' : '';
  });
  const opened = state.stage === 'ENGINEERING_VALIDATION' && !!state.runtime && !!state.application;
  const canOpen = state.stage === 'ACCOUNT_SETUP_NOT_READY'
    && state.account_assembly?.status === 'ASSEMBLED'
    && !state.runtime;
  const openButton = $('open-paper');
  const credit = isCreditAccount(visibleLedger(state));
  openButton.disabled = credit || !canOpen || inFlight.has(openButton);
  const canBind = !credit && opened && !controlInFlight;
  $('bind-policy').disabled = !canBind || inFlight.has($('bind-policy'));
  // One-click start collapses open -> bind -> resume into a single command.
  // It is offered once the same account is assembled, and also when the host
  // is already open but new commitments are not resumed yet (for example
  // after a manual open). "Resumed" is the ledger's new_enabled flag, not the
  // scheduler plan_state, which is already ACTIVE right after assembly. It
  // reuses the same guarded steps, so a repeated click is an idempotent no-op
  // rather than a second binding.
  // "opened" is the real "host is open" signal: status() returns a non-null
  // application object in every stage (a NOT_READY placeholder before the host
  // is opened), so it must never stand in for an opened host.  Order matters:
  // resumed is defined before canStart, which references it.
  const resumed = opened && state.runtime?.ledger?.new_enabled === true;
  const canStart = !credit && !emergency && !recoveryRequired && !controlInFlight && (canOpen || opened) && !resumed;
  const startButton = $('start-paper');
  startButton.disabled = !canStart || inFlight.has(startButton);
  const summary = $('paper-runtime-action-summary');
  if (credit) {
    summary.textContent = '信用账户交易控制未接通；开仓、平仓和一键平仓均保持关闭。';
  } else if (emergency) {
    summary.textContent = '紧急停止已持久锁定，普通恢复和一键启动均不能解除。请在首页由本人解除；解除后仍保持普通停止。';
  } else if (recoveryRequired) {
    summary.textContent = '账本恢复或写入确认尚未完成，当前不能恢复新增或启动模拟盘。请查看账户恢复状态。';
  } else if (opened) {
    const qualification = runtimeQualificationSummary(state.application?.runtime_qualification);
    const bound = Object.keys(state.runtime?.ledger?.policy_bindings || {}).length > 0;
    summary.textContent = qualification || (bound
      ? '同账户 Paper 宿主已打开；PAPER_DEFAULT 政策已绑定。恢复新增后，调度会自动研究并自动处理 BUY/SELL/HOLD，成交使用观测行情的 Paper 模拟报价。'
      : '同账户 Paper 宿主已打开；请绑定 PAPER_DEFAULT 政策。绑定不授予模型、数据、时钟或用户验收就绪。');
  } else if (canOpen) {
    summary.textContent = '同账户已装配；可点「一键启动自动模拟盘」一次性打开宿主、绑定政策并恢复新增（也可按打开→绑定→恢复逐步操作）。';
  } else {
    summary.textContent = '完成同账户装配后，先打开 Paper 宿主，再绑定执行政策。';
  }
}

function renderLedger(state) {
  const ledger = visibleLedger(state);
  const summary = $('ledger-summary');
  const ordersHost = $('orders');
  const raw = $('ledger-state');
  if (isCreditAccount(ledger)) {
    summary.textContent = '信用账本读模型未接通；资金、负债和担保物不可用。';
    ordersHost.className = 'empty';
    ordersHost.textContent = '信用订单状态不可用，不能判断订单为空。';
    raw.textContent = 'CREDIT_READMODEL_NOT_CONNECTED';
    return;
  }
  if (!ledger) {
    summary.textContent = '当前没有接入可操作的账本。';
    ordersHost.className = 'empty';
    ordersHost.textContent = '当前没有可显示的订单。';
    raw.textContent = '当前没有接入可操作的账本。';
    return;
  }
  summary.textContent = `账户 ${ledger.account_id || '—'} · 现金 ${ledger.cash ?? '未知'} · 版本 ${ledger.version ?? '未知'} · 来源 ${ledger.origin || '未知'}`;
  const orders = ledger.orders && typeof ledger.orders === 'object' ? Object.entries(ledger.orders) : [];
  if (!orders.length) {
    ordersHost.className = 'empty';
    ordersHost.textContent = '账本当前无订单（已知空态）。';
  } else {
    ordersHost.className = 'stack-2';
    ordersHost.replaceChildren(
      ...orders.map(([id, order]) => {
        const card = document.createElement('article');
        card.className = 'card card-muted';
        const line = document.createElement('p');
        line.textContent = `${id} · ${order.state || 'UNKNOWN'} · ${order.terms?.side || ''} ${order.terms?.instrument_id || ''} qty=${order.terms?.quantity ?? '未知'} · 限价 ${order.terms?.limit_price ?? '未知'}`;
        card.append(line);
        const execution = orderExecutionSummary(order);
        const progress = document.createElement('p');
        progress.className = 'field-hint';
        progress.textContent = `已成交 ${execution.filled ?? '未知'} 股 · 待成交 ${execution.remaining ?? '未知'} 股 · 已撤余量 ${execution.cancelled ?? '未知'} 股 · 累计已付费用 ${execution.fees ?? '未知'}`;
        card.append(progress);
        // The total alone does not explain a fee: show the named components the
        // ledger recorded, so a floored commission is visible as a floored
        // commission rather than as one opaque number.  Older fills predate the
        // breakdown and simply have none.
        const lines = execution.feeLines;
        if (lines && typeof lines === 'object' && Object.keys(lines).length) {
          const detail = document.createElement('p');
          detail.className = 'field-hint';
          detail.textContent = `费用明细：${Object.entries(lines)
            .map(([name, amount]) => `${feeLineLabel(name)} ${amount}`)
            .join(' + ')} = ${execution.fees ?? '未知'}`;
          card.append(detail);
        }
        card.append(...orderControls(id, order, state));
        return card;
      })
    );
  }
  raw.textContent = JSON.stringify(ledger, null, 2);
}

// The ledger records each fee line under its economic id; a reader needs the
// Chinese name.  An unknown id is shown as-is rather than hidden, so a new fee
// line is visible before anyone remembers to label it.
const FEE_LINE_LABELS = {
  commission: '佣金',
  transfer_fee: '过户费',
  stamp_duty: '印花税',
};

function feeLineLabel(name) {
  return FEE_LINE_LABELS[name] || name;
}

// Terminal states never accept a further lifecycle command; the ledger rejects
// them anyway, but the UI must not offer an action that cannot succeed.
const TERMINAL_ORDER_STATES = new Set(['FILLED', 'NO_FILL', 'NO_EVENT', 'CANCELLED', 'REPLACED', 'EXPIRED_UNFILLED', 'EXPIRED_PARTIAL']);

function orderControls(id, order, state) {
  const applicationOpen = Boolean(state?.application);
  if (!applicationOpen || TERMINAL_ORDER_STATES.has(String(order.state || ''))) {
    const hint = document.createElement('p');
    hint.className = 'field-hint';
    hint.textContent = applicationOpen
      ? '该订单已处于终态，不能撤销或修改；历史不会被改写。'
      : '打开 Paper 宿主后才可撤销或修改未决订单。';
    return [hint];
  }
  const nodes = [];
  const cancel = document.createElement('button');
  cancel.type = 'button';
  cancel.className = 'btn btn-ghost';
  cancel.textContent = pendingManualConfirm ? '待确认结果处理中' : '撤销该订单';
  cancel.disabled = Boolean(pendingManualConfirm);
  cancel.addEventListener('click', async () => {
    if (cancel.disabled) return;
    cancel.disabled = true;
    try {
      const receipt = await previewAndConfirmManualOrder('CANCEL', { order_id: id }, 'simulation-cancel-preview');
      if (!receipt) return;
      notice('订单已撤销', `订单 ${receipt.order_id || id} 状态为 ${receipt.state || '未知'}；预留已释放，历史未改写。`);
      await window.aqnRefreshWorkbench?.({ announce: true });
    } catch (error) {
      notice('撤销未完成', error.message);
      if (pendingManualConfirm) await window.aqnRefreshWorkbench?.({ announce: true });
    } finally {
      cancel.disabled = Boolean(pendingManualConfirm);
    }
  });
  nodes.push(cancel);

  const quantity = document.createElement('input');
  quantity.type = 'text';
  quantity.inputMode = 'numeric';
  quantity.className = 'input';
  quantity.value = String(order.terms?.quantity ?? '');
  quantity.setAttribute('aria-label', '改单数量');
  const price = document.createElement('input');
  price.type = 'text';
  price.inputMode = 'decimal';
  price.className = 'input';
  price.value = String(order.terms?.limit_price ?? '');
  price.setAttribute('aria-label', '改单限价（选填）');
  price.placeholder = '留空沿用原价';
  quantity.disabled = Boolean(pendingManualConfirm);
  price.disabled = Boolean(pendingManualConfirm);
  const replace = document.createElement('button');
  replace.type = 'button';
  replace.className = 'btn';
  replace.textContent = pendingManualConfirm ? '正在确认上次操作' : '预览并确认改单';
  replace.disabled = Boolean(pendingManualConfirm);
  replace.addEventListener('click', async () => {
    if (replace.disabled) return;
    const nextQuantity = Number(quantity.value.trim());
    const nextPrice = price.value.trim();
    if (!Number.isSafeInteger(nextQuantity) || nextQuantity <= 0) {
      return notice('改单输入无效', '请填写正整数数量；限价留空则沿用原价。');
    }
    replace.disabled = true;
    try {
      const receipt = await previewAndConfirmManualOrder('REPLACE', {
        order_id: id,
        quantity: nextQuantity,
        ...(nextPrice ? { limit_price: nextPrice } : {}),
      }, 'simulation-replace-preview');
      if (!receipt) return;
      notice('改单已提交', `原订单标记为已替换，新订单 ${receipt.order_id || '未知'} 状态 ${receipt.state || '未知'}；这不是成交回报。`);
      await window.aqnRefreshWorkbench?.({ announce: true });
    } catch (error) {
      notice('改单未完成', error.message);
      if (pendingManualConfirm) await window.aqnRefreshWorkbench?.({ announce: true });
    } finally {
      replace.disabled = Boolean(pendingManualConfirm);
    }
  });
  const replaceRow = document.createElement('div');
  replaceRow.className = 'field-row';
  replaceRow.append(quantity, price, replace);
  nodes.push(replaceRow);
  return nodes;
}

function renderManualRecoveryPanel(form) {
  let panel = $('manual-confirmation-recovery');
  if (!panel) {
    panel = document.createElement('section');
    panel.id = 'manual-confirmation-recovery';
    panel.className = 'stack';
    form.before(panel);
  }
  panel.replaceChildren();
  panel.setAttribute('data-manual-order-account',manualAccountId || '');
  if (!manualAccountId) return;
  const scope = {accountId:manualAccountId,epoch:manualAccountEpoch};
  const directoryPanel = document.createElement('section');
  directoryPanel.innerHTML = manualConfirmationDirectoryMarkup(manualAccountId,manualConfirmationDirectory,manualDirectoryGeneration);
  for (const button of directoryPanel.querySelectorAll('[data-manual-recovery]')) {
    button.addEventListener('click',async() => {
      if (!manualOrderScopeCurrent(scope)) return;
      const generation = Number(button.getAttribute('data-directory-generation'));
      if (generation !== manualDirectoryGeneration) return;
      const action = button.getAttribute('data-manual-recovery');
      let work;
      if (action === 'directory-discover') work = discoverManualConfirmationDirectory();
      else if (action === 'directory-next') work = discoverManualConfirmationDirectory(true);
      else if (action === 'directory-query') work = queryDiscoveredManualConfirmation(Number(button.getAttribute('data-directory-sequence')),generation);
      else return;
      renderManual(getWorkbench());
      await work;
      if (manualOrderScopeCurrent(scope)) renderManual(getWorkbench());
    });
  }
  panel.append(directoryPanel);
  const pending = pendingManualConfirm;
  if (pending?.confirmRequest && !pending.recoveryInvalid) {
    const button = document.createElement('button');
    button.type = 'button'; button.className = 'btn';
    button.textContent = '保留待核对记录并继续'; button.disabled = pending.inFlight === true;
    button.addEventListener('click',() => {
      if (!manualOrderScopeCurrent(scope) || pendingManualConfirm !== pending) return;
      try { if (preserveUnknownAndContinue()) render(getWorkbench()); }
      catch (error) { if (manualOrderScopeCurrent(scope)) notice('原记录仍保留阻塞',error.message); }
    });
    panel.append(button);
  }
  const retained = readRetainedManualConfirmations(manualAccountId);
  const hint = document.createElement('p'); hint.className = 'field-hint';
  if (retained.status !== 'AVAILABLE') {
    hint.textContent = '保留的待核对引用无法读取，不能据此判断此前操作未执行。'; panel.append(hint); return;
  }
  if (!retained.records.length) return;
  hint.textContent = '已保留的确认结果仍为 UNKNOWN，可能已执行或仍在处理。新操作前请核对订单账本，避免重复下单。下列查询只读；关闭浏览器或重启应用后可能丢失此入口。';
  panel.append(hint);
  for (const row of retained.records) {
    const detail = document.createElement('details');
    const summary = document.createElement('summary');
    summary.textContent = `${row.operation} · ${row.confirm_request.command_key} · UNKNOWN`;
    const identity = document.createElement('p');
    identity.textContent = `原预览 ${row.confirm_request.preview_id} · 原账本版本 ${row.confirm_request.expected_ledger_version}`;
    const button = document.createElement('button'); button.type = 'button'; button.className = 'btn';
    button.textContent = '只读查询此原确认';
    button.addEventListener('click',async() => {
      if (!manualOrderScopeCurrent(scope)) return;
      button.disabled = true;
      try {
        const result = await queryRetainedManualConfirmation(row.confirm_request.command_key);
        if (!result || !manualOrderScopeCurrent(scope)) return;
        notice(result.status === 'RESOLVED' ? '原确认记录已找到' : '原确认结果仍未知', result.status === 'RESOLVED'
          ? `原回执状态 ${result.result.status}，不是当前成交状态；请查看当前账户账本。` : MANUAL_ORDER_UNKNOWN_MESSAGE);
      } catch (error) { if (manualOrderScopeCurrent(scope)) notice('原确认结果仍未知',error.message); }
      finally { if (manualOrderScopeCurrent(scope)) renderManual(getWorkbench()); }
    });
    detail.append(summary,identity,button); panel.append(detail);
  }
}

function renderManual(state) {
  syncManualOrderAccount(state);
  const form = $('manual-order-form');
  if (form) renderManualRecoveryPanel(form);
  let phaseField = form.querySelector('#manual-phase');
  if (!phaseField) {
    const field = document.createElement('div');
    field.className = 'field';
    const label = document.createElement('label');
    label.htmlFor = 'manual-phase';
    label.textContent = '提交阶段候选';
    phaseField = document.createElement('select');
    phaseField.id = 'manual-phase';
    phaseField.className = 'input';
    for (const [value, title] of [
      ['', '连续订单流程（原路径）'],
      ['OPEN_AUCTION', '开盘集合竞价'],
      ['CLOSE_AUCTION', '收盘集合竞价'],
      ['FIXED_PRICE_MATCH', '盘后固定价格'],
    ]) {
      const option = document.createElement('option');
      option.value = value;
      option.textContent = title;
      phaseField.append(option);
    }
    const hint = document.createElement('div');
    hint.className = 'field-hint';
    hint.textContent = '阶段只是提交候选；后台按原账户、完整规则、可信时钟、证券状态和来源资格重新验证。';
    field.append(label, phaseField, hint);
    const submit = form.querySelector('button[type="submit"]');
    if (submit) form.insertBefore(field, submit);
    else form.append(field);
  }
  const ready = !isCreditAccount(visibleLedger(state))
    && state?.application?.status === 'READY'
    && state.application?.broker_capability === false
    && state.application?.paper_order_capability?.submit === true;
  const submit = form.querySelector('button[type="submit"]');
  form.hidden = !ready && !pendingManualConfirm;
  for (const field of [
    $('manual-symbol'), $('manual-side'), $('manual-quantity'), $('manual-limit'), phaseField,
  ]) {
    if (field) field.disabled = manualOrderInFlight || Boolean(pendingManualConfirm);
  }
  if (submit) {
    submit.disabled = manualOrderInFlight || pendingManualConfirm?.recoveryInvalid === true || (!ready && !pendingManualConfirm);
    submit.textContent = manualOrderInFlight ? '正在读取或确认…' : pendingManualConfirm ? '查询原确认结果' : '预览并确认 Paper 订单';
  }
  if (!ready && !pendingManualConfirm) {
    $('simulation-help').textContent =
      state.stage === 'ACCOUNT_SETUP_NOT_READY'
        ? '请先查看账户初始化状态；辅助下单在运行资源就绪前保持关闭。'
        : isProductionPaper(state)
          ? `Paper 自动主流程由后端计划触发；辅助下单仍受就绪门控：${(state.application?.reasons || []).join('、') || '当前不可用'}。`
          : '当前阶段不提供辅助下单。自动主链与手单共用核心检查；未就绪时不会提交订单。';
    return;
  }
  $('simulation-help').textContent = pendingManualConfirm
    ? pendingManualConfirm.recoveryInvalid
      ? '原确认身份不完整，不能查询或重发；请查看当前账户订单历史。'
      : `${MANUAL_ORDER_UNKNOWN_MESSAGE} 订单条款已锁定；本人可明确保留待核对记录后继续，新操作不会代替核对原结果。${pendingManualConfirm.persistence === 'MEMORY_ONLY' ? '当前只能在本窗口核对，刷新后不能保证找回。' : '刷新页面后可继续核对；关闭浏览器或重启应用后可能丢失此入口，不能保证跨应用重启恢复。'}`
    : '请先核对订单条款、预计费用、资金与持仓影响，再明确确认。预览失效时需要重新查看并确认。成交使用 Paper 模拟报价，不代表交易所或 Broker 回报。真实 Broker/Live 保持关闭。';
}

function render(state, error) {
  syncManualOrderAccount(state);
  setSessionPill(state, error);
  if (!state) {
    const form = $('manual-order-form');
    if (form) form.hidden = true;
    const help = $('simulation-help');
    if (help) help.textContent = '当前账户身份未确认，订单操作已隐藏；原账户的未决确认仍保留。';
    return;
  }
  renderAccount(state);
  renderScheduler(state);
  renderPipeline(state);
  renderControls(state);
  renderLedger(state);
  renderManual(state);
}

function redirectLegacySimulationSetup(current = getWorkbench()) {
  if (!current || isCreditAccount(visibleLedger(current))) return false;
  if (!canInitializeAccount(current) && !canConfigureAccount(current)) return false;
  notice('统一账户设置', '新现货账户配置已转到全市场设置，正在打开设置页。');
  window.location.replace('/app#/setup');
  return true;
}

$('account-setup-form').addEventListener('submit', (e) => {
  e.preventDefault();
  if (redirectLegacySimulationSetup()) return;
  const cash = normalizeMoneyInput($('initial-cash').value.trim());
  $('initial-cash').value = cash;
  const button = $('initialize-account');
  if (!canInitializeAccount(getWorkbench())) return notice('不可用', '账户初始化当前不可用。');
  if (initialCashCents(cash) === null) return notice('本金格式错误', '请输入正数本金，例如 100000.00。');
  run(`initialize-account:${cash}`, button, (k) => initializeAccount(cash, k));
});

$('account-config-form').addEventListener('submit', (e) => {
  e.preventDefault();
  if (redirectLegacySimulationSetup()) return;
  syncConfigurationFields(getWorkbench());
  const button = $('save-account-config');
  if (!canConfigureAccount(getWorkbench())) return notice('不可用', '请先完成空仓账户初始化。');
  // The advanced area may opt back into the original full 16-field submit.
  if ($('config-mode')?.value === 'manual') {
    const configuration = readAccountConfigurationForm();
    if (!configuration.symbols.length) return notice('缺少标的', '请至少填写一个标的。');
    run(`configure-account:${JSON.stringify(configuration)}`, button, (k) => configureAccount(configuration, k));
    return;
  }
  const minimal = readMinimalAccountConfigurationForm();
  if (!minimal.symbols.length) return notice('缺少标的', '请至少填写一个标的。');
  // Trading days are optional on purpose: leaving the field blank asks the
  // backend to read the sourced exchange calendar.  Requiring it here (and
  // prefilling browser weekdays) meant the sourced path was never taken and
  // the bound schedule was a guess that could include holidays.
  if (!minimal.strategy_version || !minimal.model_name || !minimal.model_provider_id) {
    return notice('缺少派生字段', '策略版本、模型名与模型 Provider 必须填写。');
  }
  run(`derive-account:${JSON.stringify(minimal)}`, button, (k) => deriveThenConfigure(minimal, k));
});

$('account-assembly-form').addEventListener('submit', (e) => {
  e.preventDefault();
  const button = $('assemble-account');
  const current = getWorkbench();
  if (!canAssembleAccount(current)) return notice('不可用', '请先完成初始化并保存配置。');
  const reassembling = current?.account_assembly?.status === 'NEEDS_REASSEMBLY';
  run(reassembling ? 'reassemble-account' : 'assemble-account', button, (k) => (
    reassembling ? reassembleAccount(k) : assembleAccount(k)
  ));
});

document.querySelectorAll('[data-control]').forEach((b) => {
  b.addEventListener('click', () => {
    run(`control:${b.dataset.control}`, b, (k) => control(b.dataset.control, k));
  });
});

$('bind-policy').addEventListener('click', () => {
  const button = $('bind-policy');
  run('bind-policy', button, (k) => bindExecutionPolicy(k));
});

$('open-paper').addEventListener('click', () => {
  const button = $('open-paper');
  run('open-paper', button, (k) => openPaperApplication(k));
});

$('start-paper').addEventListener('click', async () => {
  const button = $('start-paper');
  if (button.disabled || inFlight.has(button)) return;
  button.disabled = true;
  const identity = { action: 'start-paper' };
  inFlight.add(button);
  try {
    const result = await startPaperApplication(intentCommandKey('start-paper', identity));
    completeIntent('start-paper', identity);
    if (result?.status === 'STARTED') {
      notice('已一键启动', 'Paper 宿主已打开、政策已绑定并恢复新增；调度将自动研究并按观测行情做 Paper 模拟成交。真实 Broker/Live 仍关闭。');
    } else {
      const qualification = runtimeQualificationSummary(result?.steps?.runtime_qualification);
      const reasons = Array.isArray(result?.reasons) && result.reasons.length
        ? result.reasons.join('、')
        : '尚未报告具体缺口';
      notice('尚未启动', qualification || `Paper 宿主未就绪，调度未恢复；仍缺：${reasons}。`);
    }
    await window.aqnRefreshWorkbench?.({ announce: true });
  } catch (error) {
    notice('一键启动失败', error.message);
  } finally {
    inFlight.delete(button);
    render(getWorkbench());
  }
});

$('manual-order-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  const actionScope = syncManualOrderAccount();
  if (manualOrderInFlight) return;
  manualOrderInFlight = true;
  const state = getWorkbench();
  const button = event.currentTarget.querySelector('button[type="submit"]');
  if (pendingManualConfirm) {
    if (button) button.disabled = true;
    try {
      const receipt = await retryPendingManualConfirm();
      if (!receipt || !manualOrderScopeCurrent(actionScope)) return;
      notice('原确认记录已找到', `订单 ${receipt.order_id || '未知'} 原状态 ${receipt.state || '未知'}；这不是当前成交状态，请以刷新后的账本为准。`);
      await window.aqnRefreshWorkbench?.({ announce: true });
    } catch (error) {
      if (!manualOrderScopeCurrent(actionScope)) return;
      notice(pendingManualConfirm ? '原确认结果仍未知' : '原确认记录已返回', error.message);
      if (pendingManualConfirm) await window.aqnRefreshWorkbench?.({ announce: true });
    } finally {
      if (manualOrderScopeCurrent(actionScope)) {
        manualOrderInFlight = false;
        renderManual(getWorkbench());
      }
    }
    return;
  }
  if (isCreditAccount(visibleLedger(state))) {
    manualOrderInFlight = false;
    return notice('信用订单未提交', '信用订单执行链尚未接通；不会通过现货辅助下单入口提交。');
  }
  if (state?.application?.status !== 'READY' || state.application?.paper_order_capability?.submit !== true) {
    manualOrderInFlight = false;
    return notice('暂不可下单', '后端尚未报告 Paper READY，订单不会提交。');
  }
  const symbol = $('manual-symbol').value.trim().toUpperCase();
  const side = $('manual-side').value;
  const quantity = Number($('manual-quantity').value);
  const limitPrice = $('manual-limit').value.trim();
  const phaseId = $('manual-phase')?.value || '';
  if (!symbol || !Number.isSafeInteger(quantity) || quantity <= 0) {
    manualOrderInFlight = false;
    return notice('订单输入无效', '请填写标的和正整数数量；限价可以留空。');
  }
  const terms = {
    instrument_id: symbol,
    side,
    quantity,
    ...(phaseId ? { phase_id: phaseId } : {}),
    ...(limitPrice ? { limit_price: limitPrice } : {}),
  };
  if (button) button.disabled = true;
  try {
    const receipt = await previewAndConfirmManualOrder('SUBMIT', terms, 'simulation-manual-order-preview');
    if (!receipt) return;
    notice('Paper 订单已提交', `订单 ${receipt.order_id || '未知'} 已写入权威账本；当前状态为 ${receipt.state || '未知'}，不是成交回报。`);
    await window.aqnRefreshWorkbench?.({ announce: true });
  } catch (error) {
    if (!manualOrderScopeCurrent(actionScope)) return;
      notice(pendingManualConfirm ? 'Paper 订单确认结果未确定' : 'Paper 订单未提交', error.message);
    if (pendingManualConfirm) await window.aqnRefreshWorkbench?.({ announce: true });
  } finally {
    if (manualOrderScopeCurrent(actionScope)) {
      manualOrderInFlight = false;
      renderManual(getWorkbench());
    }
  }
});

$('refresh-workbench')?.addEventListener('click', () => window.aqnRefreshWorkbench?.({ announce: true }));

$('initial-cash')?.addEventListener('blur', () => {
  $('initial-cash').value = normalizeMoneyInput($('initial-cash').value);
});

$('initial-cash')?.addEventListener('change', () => {
  $('initial-cash').value = normalizeMoneyInput($('initial-cash').value);
});

onWorkbenchRefresh((current, error) => {
  syncManualOrderAccount(current);
  if (!error && redirectLegacySimulationSetup(current)) return;
  render(current, error);
});
render(getWorkbench(), null);
