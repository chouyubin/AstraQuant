// View: 持仓 / 订单 / 历史 (ledger).
//
// The authoritative account view: holdings and current/historical orders.
// Trading actions are only enabled when the runtime actually exposes ledger
// capability; otherwise they are disabled with a stated reason rather than
// submitting an order the backend will refuse.

import { developerMode } from '../shell.js';
import { canControlRuntime, isCreditAccount, visibleLedger, ledgerRows } from '../workbench-state.js';
import {
  get, post, previewManualOrder, confirmManualOrderPreview,
  createManualOrderPreviewRequest, createManualOrderConfirmRequest,
  validateManualOrderPreview, validateManualOrderConfirm,
  requestManualOrderPreviewConfirmation, MANUAL_CONFIRM_LOOKUP_UNKNOWN_MESSAGE as MANUAL_ORDER_UNKNOWN_MESSAGE,
  createManualConfirmationDirectoryRequest, readManualConfirmationDirectory, validateManualConfirmationDirectory,
  readManualOrderConfirmation, validateManualOrderConfirmationLookup,
} from '../api.js';
import { esc, known, money, num, emptyState, notes, when } from '../terminal/format.js';
import { mutate, getState, refresh, subscribe } from '../terminal/store.js';
import { notice } from '../components.js';
import { dailyListingGuidance } from '../terminal/daily-listing-guidance.js';
import { retryCommandKey, completeCommandIntent, stableCommandKey, readPendingManualConfirmation, rememberPendingManualConfirmation, forgetPendingManualConfirmation, readRetainedManualConfirmations, retainPendingManualConfirmation } from '../terminal/command.js';
import { sessionAdvisor } from '../session-window.js';
import { closeBatchPanel } from '../terminal/close-batch.js';
import { bindScheduledBuy, scheduledBuyPanel } from '../terminal/scheduled-buy.js';
import { renderLocalSandboxControlBanner, renderLocalSandboxTradingPanel, signedSandboxMoney } from './local-sandbox.js';

let roundDiagnostic = null;
let roundDiagnosticRequest = 0;
let pendingManualConfirm = null;

const manualPendingByAccount = new Map();
const manualPreviewsInFlight = new Set();
let manualAccountId = null;
let manualAccountEpoch = 0;
let manualOpenDialog = null;
let manualConfirmationDirectory = null;
let manualDirectoryGeneration = 0;
const manualDirectoryQueries = new Set();

function syncManualOrderAccount(state = getState()) {
  const ledgerId = visibleLedger(state)?.account_id || '';
  const setupId = state?.account_setup?.account?.account_id || '';
  const accountId = ledgerId && (!setupId || setupId === ledgerId) ? ledgerId : '';
  if (accountId !== manualAccountId) {
    // Close only this entry's own dialog; its pending Promise resolves as cancel.
    manualOpenDialog?.close?.('cancel');
    manualOpenDialog = null;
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

function discoveredManualResultText(sequence, directory = manualConfirmationDirectory) {
  const result = directory?.results?.get(sequence);
  if (!result) return 'UNKNOWN · 尚未查询原回执';
  if (result.status === 'READING') return '正在只读核对原回执…';
  if (result.status === 'RESOLVED') return `已找到原确认回执：${result.result.result.status}。这是原记录，不是当前成交状态。`;
  return result.message || `UNKNOWN · ${result.result?.error_code || '结果尚未证实'}；不能据此判断未执行。`;
}

function manualOrderScopeCurrent(scope) {
  const current = syncManualOrderAccount();
  return Boolean(scope?.accountId) && current.accountId === scope.accountId && current.epoch === scope.epoch;
}


function roundDiagnosticPanel(state, ledger) {
  if (roundDiagnostic?.account_id !== ledger.account_id || roundDiagnostic?.ledger_version !== ledger.version) {
    roundDiagnostic = null;
  }
  const enabled = state?.runtime?.ledger_capability === true && !!ledger.account_id;
  const labels = { ADMISSION_RECORDED: '已有准入记录', ROUND_SOURCE_PROVEN: '历史研究轮来源已核对',
    ROUND_SOURCE_RECORDED: '来源已写入账本', ROUND_MAINTENANCE_PENDING: '归属已记账，会话收尾待完成', UNKNOWN_BLOCKED: '缺证，继续阻断' };
  const result = roundDiagnostic;
  return `<details class="card terminal-diagnostics" id="round-attribution"><summary>高级诊断 · 历史研究轮归属</summary>
    <div class="terminal-diagnostics-body"><div class="toolbar-inline">
    <button class="btn" type="button" data-act="round-attribution" ${enabled ? '' : 'disabled'}>核对来源</button></div>
    <p class="field-hint">核对原始研究、调度与订单回执；完整来源可登记归属，历史风险未追认，缺证订单继续阻断。${enabled ? '' : ' 请先打开模拟账户。'}</p>
    ${result ? `<p>${esc(result.quota_history_code || '准入记录已齐全')}${result.migration_code ? ` · ${esc(result.migration_code)}` : ''}</p>
      ${result.rows.length ? `<table><thead><tr><th>订单</th><th>核对结果</th><th>研究轮 / 诊断码</th><th>维护</th></tr></thead><tbody>${result.rows.map(row => `<tr><td>${esc(row.order_id)}</td><td>${esc(labels[row.status] || '未确认')}</td><td>${esc(row.round_key || row.code || '—')}</td><td>${result.repair_available && ['ROUND_SOURCE_PROVEN', 'ROUND_MAINTENANCE_PENDING'].includes(row.status) ? `<button type="button" class="btn btn-sm" data-act="record-round-attribution" data-order="${esc(row.order_id)}">${row.status === 'ROUND_MAINTENANCE_PENDING' ? '完成会话记录' : '登记来源归属'}</button>` : '—'}</td></tr>`).join('')}</tbody></table>` : '<p class="field-hint">当前账户没有订单。</p>'}` : ''}
  </div></details>`;
}

function sessionAdvisorForState(state) {
  const tradingDays = state?.account_configuration?.configuration?.schedule?.trading_days;
  return sessionAdvisor(state?.execution_timing, new Date(), tradingDays);
}

const ORDER_STATUS = {
  ACCEPTED: '已接受，待成交',
  AWAITING_EVIDENCE: '等待成交证据',
  UNRESOLVED: '证据不足，预留保留',
  EXPIRED_UNFILLED: '模拟单到期未成交',
  NO_FILL: '未满足成交条件',
  NO_EVENT: '已证实无参考事件',
  REPLACED: '已替换',
  PENDING: '待成交',
  SUBMITTED: '已提交',
  FILLED: '已成交',
  PARTIALLY_FILLED: '部分成交',
  EXPIRED_PARTIAL: '部分成交后到期',
  CANCELLED: '已撤销',
  REJECTED: '已拒绝',
  PARTIAL: '部分成交',
};

const DAILY_ORDER_STATUS = {
  ACCEPTED: '已受理 · 日线委托',
  AWAITING_EVIDENCE: '待目标交易日完整日线确认',
  FILLED: '已模拟成交',
  PARTIALLY_FILLED: '部分模拟成交',
};

export function canonicalPaperInstrumentId(value) {
  const normalized = String(value || '').trim().toUpperCase();
  const canonical = /^CN\.(SH|SZ|BJ)\.(\d{6})$/.exec(normalized);
  if (canonical) return `CN.${canonical[1]}.${canonical[2]}`;
  const exchangeSuffix = /^(\d{6})\.(SH|SZ|BJ)$/.exec(normalized);
  if (exchangeSuffix) return `CN.${exchangeSuffix[2]}.${exchangeSuffix[1]}`;
  return normalized;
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

function dailyListingNoticeForError(error) {
  const code = manualPreviewErrorCode(error);
  const message = String(error?.message || error);
  const guidance = dailyListingGuidance(code) || dailyListingGuidance(message);
  if (!guidance) return false;
  const raw = code && !message.includes(code) ? `${message}\n原始错误码：${code}` : message;
  notice('操作未完成', `${raw}\n${guidance}`);
  return true;
}

function releaseManualPreviewIntent(pending = pendingManualConfirm) {
  if (!pending) return;
  if (pending.intent && pending.previewBody) completeCommandIntent(pending.intent, pending.previewBody);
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
        releaseManualPreviewIntent(pending);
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
      releaseManualPreviewIntent(pending);
      throw new Error(response.error_code || `MANUAL_ORDER_PREVIEW_${response.status}`);
    }
    releaseManualPreviewIntent(pending);
    await refresh({afterMutation:true});
    if (!manualOrderScopeCurrent(scope)) return null;
    notice(sendOriginal ? `${description}已取得回执` : '原确认记录已找到', '这是原受理回执，不是当前成交状态；请以当前账户订单账本为准。');

    return response.operation_receipt;
  } catch (error) {
    if (!manualOrderScopeCurrent(scope)) return null;
    // Read back the current ledger after an ambiguous write without retrying
    // the command. This also exposes the account-scoped retry ticket in UI.
    await refresh({afterMutation:true});
    if (!manualOrderScopeCurrent(scope)) return null;
    throw error;
  } finally { pending.inFlight = false; }
}

async function previewAndConfirmManualOrder(operation, terms, description) {
  const scope = syncManualOrderAccount();
  if (!scope.accountId) throw new Error('当前账户身份未确认，未发起订单预览。');
  if (pendingManualConfirm) throw new Error('上一笔订单确认结果仍未确定，请先核对原确认。');
  if (manualPreviewsInFlight.has(scope.accountId)) return null;
  manualPreviewsInFlight.add(scope.accountId);
  try {
    const ledger = visibleLedger(getState());
    const previewBody = createManualOrderPreviewRequest(ledger, operation, terms);
    const intent = `ledger-manual-${operation.toLowerCase()}`;
    let commandKey = retryCommandKey(intent, previewBody);
    if (readRetainedManualConfirmations(scope.accountId).records.some(row => row.confirm_request.command_key === commandKey)) {
      // A preserved unknown confirmation is never the next user intent.
      completeCommandIntent(intent,previewBody);
      commandKey = retryCommandKey(intent,previewBody);
    }
    const previewRequest = {...previewBody,command_key:commandKey};
    let raw;
    try { raw = await previewManualOrder(previewRequest); }
    catch (error) {
      if (!manualOrderScopeCurrent(scope)) return null;
      if (DEFINITIVE_PREVIEW_REFUSALS.has(manualPreviewErrorCode(error))) completeCommandIntent(intent,previewBody);
      throw error;
    }
    if (!manualOrderScopeCurrent(scope)) return null;
    const preview = validateManualOrderPreview(raw, previewRequest);
    if (preview.status !== 'PREVIEW_READY') {
      if (preview.status !== 'UNKNOWN') completeCommandIntent(intent, previewBody);
      if (preview.status === 'UNKNOWN') throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
      throw new Error(preview.error_code || `MANUAL_ORDER_PREVIEW_${preview.status}`);
    }
    const matchingLedger = () => {
      const current = visibleLedger(getState());
      return manualOrderScopeCurrent(scope) && current?.account_id === preview.account_id && current?.version === preview.ledger_version;
    };
    if (!matchingLedger()) {
      completeCommandIntent(intent,previewBody);
      throw new Error('账户或账本版本已变化，请重新查看最新预览。');
    }
    const confirmation = requestManualOrderPreviewConfirmation(preview,commandKey);
    const dialog = typeof document === 'undefined' ? null : document.querySelector?.('dialog.manual-order-preview-dialog');
    manualOpenDialog = dialog;
    const approved = await confirmation;
    if (manualOpenDialog === dialog) manualOpenDialog = null;
    // Re-check after the asynchronous owner dialog, including A→B→A epochs.
    if (!manualOrderScopeCurrent(scope)) { completeCommandIntent(intent,previewBody); return null; }
    if (!approved) { completeCommandIntent(intent,previewBody); return null; }
    if (!matchingLedger()) {
      completeCommandIntent(intent,previewBody);
      throw new Error('账本版本已变化，原确认未发送；请重新查看最新预览。');
    }
    const confirmRequest = createManualOrderConfirmRequest(preview,commandKey);
    const saved = rememberPendingManualConfirmation(scope.accountId,operation,confirmRequest);
    pendingManualConfirm = {accountId:scope.accountId,intent,previewBody,operation,preview,
      confirmRequest,persistence:saved.persistence,inFlight:false};
    manualPendingByAccount.set(scope.accountId,pendingManualConfirm);
    return await retryPendingManualConfirm(description, {sendOriginal:true});
  } finally { manualPreviewsInFlight.delete(scope.accountId); }
}

function statusPill(status, daily) {
  const map = {
    FILLED: 'pill-positive',
    PARTIALLY_FILLED: 'pill-warning',
    EXPIRED_PARTIAL: 'pill-neutral',
    PENDING: 'pill-warning',
    SUBMITTED: 'pill-warning',
    PARTIAL: 'pill-warning',
    ACCEPTED: 'pill-warning',
    AWAITING_EVIDENCE: 'pill-warning',
    UNRESOLVED: 'pill-warning',
    CANCELLED: 'pill-neutral',
    REJECTED: 'pill-negative',
  };
  const cls = map[status] || 'pill-neutral';
  const label = (daily && DAILY_ORDER_STATUS[status]) || ORDER_STATUS[status] || status;
  return `<span class="pill ${cls}">${esc(label)}</span>`;
}

function holdingsTable(ledger, state) {
  const holdings = ledgerRows(ledger).holdings;
  if (!holdings.length) return emptyState('◇', '当前空仓', '没有已成交的持仓记录。');
  const portfolio = state?.portfolio;
  const available = portfolio?.schema === 'AQN-INDICATIVE-PORTFOLIO/1'
    && portfolio.ledger_version === ledger.version && portfolio.display_only === true
    && portfolio.execution_authority === false && portfolio.availability?.status === 'AVAILABLE';
  const projectedLots = available && Array.isArray(portfolio.positions)
    ? portfolio.positions.flatMap(position => Array.isArray(position?.lots) ? position.lots : []) : [];
  const quantity = value => Number.isSafeInteger(value) && value >= 0 ? num(value) : '未知';
  return `<div class="table-wrap"><table class="data-table">
    <caption class="sr-only">持仓与成本</caption>
    <thead><tr><th>标的</th><th>数量</th><th>成本</th><th>当前可卖</th><th>卖单预留</th><th>可卖日期</th></tr></thead>
    <tbody>${holdings.map((h) => {
      const lot = typeof h.order_id === 'string'
        ? projectedLots.find(item => item?.lot_id === h.order_id && item.quantity === h.quantity) : null;
      return `<tr>
      <td>${known(h.instrument_id || h.symbol)}</td>
      <td class="tabular-nums">${num(h.quantity ?? h.lots)}</td>
      <td class="tabular-nums">${money(h.cost ?? h.average_cost)}</td>
      <td class="tabular-nums">${quantity(lot?.available_quantity)}</td>
      <td class="tabular-nums">${quantity(lot?.reserved_quantity)}</td>
      <td>${known(h.sellable_date)}</td>
    </tr>`;
    }).join('')}</tbody></table></div><p class="field-hint">当前可卖数量来自同账本版本的可卖与预留记录；可卖日期不等于当前全部可卖。${available ? '' : '可卖数量暂无法核验，不按 0 或持仓总量推断。'}</p>`;
}

export function orderExecutionSummary(order) {
  const progress = order?.fill_progress;
  if (progress != null) {
    const quantities = [progress.filled_quantity, progress.remaining_quantity, progress.cancelled_quantity];
    if (quantities.every(value => Number.isSafeInteger(value) && value >= 0)
        && Number.isSafeInteger(order?.terms?.quantity)
        && quantities.reduce((total, value) => total + value, 0) === order.terms.quantity) {
      return { filled: progress.filled_quantity, remaining: progress.remaining_quantity,
        cancelled: progress.cancelled_quantity, fees: progress.cumulative_fees,
        feeLines: progress.cumulative_fee_lines };
    }
    return { filled: null, remaining: null, cancelled: null, fees: null, feeLines: null };
  }
  // Older full-fill orders have one receipt. A partial order's latest result
  // can be only a delta and must never substitute for its cumulative record.
  return { filled: order?.state === 'FILLED' ? order.terms?.quantity : null,
    remaining: order?.state === 'FILLED' ? 0 : null, cancelled: null,
    fees: order?.state === 'FILLED' ? order.result?.fees : null,
    feeLines: order?.state === 'FILLED' ? order.result?.fee_lines : null };
}

function strategySwitchApplication(state, task, binding, approved) {
  const receipt = task?.strategy_switch_application;
  if (receipt == null) return '<p class="field-hint">尚无该研究轮的策略应用回执；获批绑定不等于旧单已撤销。</p>';
  const record = value => value && typeof value === 'object' && !Array.isArray(value);
  const fields = ['status', 'task_key', 'strategy_version', 'strategy_digest',
    'activation_generation', 'ledger_version', 'old_order_disposition'];
  const ledger = visibleLedger(state);
  const valid = record(receipt) && approved
    && fields.every(field => Object.hasOwn(receipt, field))
    && Object.keys(receipt).every(field => fields.includes(field) || field === 'old_order_outcomes')
    && receipt.status === 'APPLIED' && typeof task.task_key === 'string' && task.task_key.length > 0
    && receipt.task_key === task.task_key && binding.task_key === task.task_key
    && receipt.strategy_version === approved.strategy_version
    && receipt.strategy_version === state?.runtime?.strategy_version
    && typeof receipt.strategy_digest === 'string' && receipt.strategy_digest.length > 0
    && receipt.strategy_digest === approved.strategy_digest
    && Number.isSafeInteger(receipt.activation_generation) && receipt.activation_generation > 0
    && receipt.activation_generation === binding.activation_generation
    && receipt.old_order_disposition === approved.old_order_disposition
    && ['KEEP_OLD_ORDERS', 'CANCEL_PENDING_OLD_ORDERS'].includes(receipt.old_order_disposition)
    && Number.isSafeInteger(receipt.ledger_version) && receipt.ledger_version >= 0
    && Number.isSafeInteger(ledger?.version) && receipt.ledger_version <= ledger.version;
  if (!valid) return '<p class="lock-hint" data-strategy-switch-result="UNKNOWN">策略应用回执与当前研究轮、获批版本或账本不匹配，逐单处置暂无法核验。</p>';
  const rows = receipt.old_order_outcomes;
  const statusLabels = { CANCELLED: '未成交余量已撤销', TERMINAL: '处理时已处于终态', RETAINED: '订单保留' };
  const reasons = { CANCELLATION_NOT_ACCEPTED_IN_AUCTION: '集合竞价阶段不接受撤单',
    CANCELLATION_WINDOW_CLOSED: '撤单窗口已关闭', KEEP_OLD_ORDERS_APPROVED: '按本人批准方案保留旧单' };
  const seen = new Set();
  const validRows = Array.isArray(rows) && rows.length <= 128 && rows.every(row => {
    if (!record(row) || Object.keys(row).sort().join('|') !== 'order_id|reason|status'
        || typeof row.order_id !== 'string' || !row.order_id || seen.has(row.order_id)
        || !Object.hasOwn(statusLabels, row.status)
        || (row.reason !== null && (typeof row.reason !== 'string' || !/^[A-Z][A-Z0-9_]{0,119}$/.test(row.reason)))) return false;
    seen.add(row.order_id);
    return true;
  });
  const summary = `<p class="field-hint" data-strategy-switch-result="APPLIED">该研究轮的策略应用已记录，应用时账本版本 ${num(receipt.ledger_version)}。当前运行版本与该回执一致。</p>`;
  if (!Object.hasOwn(receipt, 'old_order_outcomes') || (validRows && rows.length === 0)) {
    return summary + '<p class="field-hint">本回执未记录逐单处置明细；不能据此认定没有旧单或已全部撤销，请查看订单记录。</p>';
  }
  if (!validRows) return summary + '<p class="lock-hint">逐单处置明细格式未知，暂无法核验；请查看订单记录。</p>';
  return summary + `<div class="table-wrap"><table class="data-table"><caption>策略应用时的旧单处置</caption>
    <thead><tr><th>旧订单</th><th>处理结果</th><th>原因</th></tr></thead><tbody>${rows.map(row => `<tr>
      <td>${esc(row.order_id)}</td><td>${esc(statusLabels[row.status])}</td>
      <td>${row.reason === null ? '未提供' : esc(reasons[row.reason] || `未识别的原因码：${row.reason}`)}</td>
    </tr>`).join('')}</tbody></table></div><p class="field-hint">以上为策略应用时的持久记录；保留订单后续仍按适用规则处理。当前状态、已成交量和未成交余量见订单记录，历史成交保持不变。</p>`;
}

export function renderStrategyControlSummary(state) {
  const current = state?.runtime?.strategy_version;
  if (typeof current !== 'string' || !current) return '';
  const task = state?.scheduler?.last_task;
  const binding = task?.preset_activation_binding;
  const approved = binding?.schema_id === 'AQN-PAPER-PRESET-TASK-BINDING/2'
    && binding.task_key === task.task_key
    && binding.strategy_switch?.schema_id === 'AQN-PAPER-APPROVED-STRATEGY-SWITCH/1'
    ? binding.strategy_switch : null;
  const dispositions = { KEEP_OLD_ORDERS: '保留旧订单，继续按原规则处理',
    CANCEL_PENDING_OLD_ORDERS: '撤销可撤旧订单的未成交余量' };
  const detail = approved ? `<dl class="deflist"><dt>最近研究轮的获批目标</dt><dd>${known(approved.strategy_version)}</dd>
    <dt>批准的旧单处置</dt><dd>${known(dispositions[approved.old_order_disposition] || approved.old_order_disposition)}</dd>
    <dt>版本状态</dt><dd>${approved.strategy_version === current
      ? '目标与当前运行版本一致。' : '当前运行版本尚未变为该目标，请查看研究轮结果或阻塞原因。'}</dd></dl>
    ${strategySwitchApplication(state, task, binding, approved)}` : '';
  return `<section class="card" data-strategy-control-summary><div class="card-h"><div><span class="eyebrow">策略与现仓</span><h2>当前运行版本 ${esc(current)}</h2></div></div>
    <p class="field-hint">现有持仓保留，后续决策按当前运行版本及已批准风险规则执行；策略切换不自动清仓，也不改写历史成交。</p>${detail}</section>`;
}

function orderFees(summary) {
  const labels = { commission: '佣金', transfer_fee: '过户费', stamp_duty: '印花税' };
  const lines = summary.feeLines && typeof summary.feeLines === 'object' && !Array.isArray(summary.feeLines)
    ? Object.entries(summary.feeLines) : [];
  return `${money(summary.fees, '未知')}${lines.length ? `<details><summary>费用明细</summary>${lines.map(([key, value]) => `<div>${esc(labels[key] || key)}：${money(value, '未知')}</div>`).join('')}</details>` : ''}`;
}

function ordersTable(ledger, state) {
  const orders = ledgerRows(ledger).orders;
  if (!orders.length) return emptyState('◇', '没有订单记录');
  const canControl = canControlRuntime(state);
  return `<div class="table-wrap"><table class="data-table">
    <caption class="sr-only">订单与成交状态</caption>
    <thead><tr><th>时间依据</th><th>订单</th><th>方向</th><th>标的</th><th>委托量</th><th>已成交 / 待成交 / 已撤余量</th><th>限价</th><th>累计已付费用</th><th>状态 / 等待原因</th><th>操作</th></tr></thead>
    <tbody>${orders.map((order) => {
      // The ledger stores ``state`` and nests the order's own fields under
      // ``terms``; a few older readers also surfaced ``status`` flat.
      const terms = order.terms && typeof order.terms === 'object' ? order.terms : order;
      const id = order.order_id || order.id || '';
      const status = order.state || order.status || '';
      const daily = terms.timing_policy_id === 'NEXT_TRADING_DAY_DAILY_OPEN@1';
      const execution = orderExecutionSummary(order);
      const pending = ['ACCEPTED', 'AWAITING_EVIDENCE', 'UNRESOLVED', 'PENDING', 'SUBMITTED', 'PARTIAL', 'PARTIALLY_FILLED'].includes(status);
      const actions = canControl && pending
        ? `<button class="btn btn-sm" type="button" data-act="cancel-order" data-order="${esc(id)}" ${pendingManualConfirm ? 'disabled' : ''}>撤单</button>`
        : '—';
      return `<tr>
        <td>${orderTimeline(order, terms, daily)}</td>
        <td>${known(id)}</td>
        <td>${esc(terms.side === 'BUY' ? '买入' : terms.side === 'SELL' ? '卖出' : terms.side || '—')}</td>
        <td>${known(terms.instrument_id || order.instrument_id || order.symbol)}</td>
        <td class="tabular-nums">${num(terms.quantity ?? order.quantity)}</td>
        <td class="tabular-nums">${num(execution.filled, '未知')} / ${num(execution.remaining, '未知')} / ${num(execution.cancelled, '未知')}</td>
        <td class="tabular-nums">${money(terms.limit_price ?? order.limit_price)}</td>
        <td class="tabular-nums">${orderFees(execution)}</td>
        <td>${statusPill(status, daily)}${pending ? `<p class="field-hint">${esc(orderWaitReason(order, ledger, state))}</p>` : ''}</td>
        <td>${actions}</td>
      </tr>`;
    }).join('')}</tbody></table></div>`;
}

function orderInstant(value) {
  return typeof value === 'string' && /T.*(?:Z|[+-]\d{2}:\d{2})$/.test(value)
    && Number.isFinite(Date.parse(value)) ? value : null;
}

function orderTimeline(order, terms, daily) {
  const instant = value => esc(orderInstant(value) ? when(value) : '未知');
  const target = typeof terms.target_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(terms.target_date)
    && Number.isFinite(Date.parse(terms.target_date))
    && new Date(terms.target_date).toISOString().slice(0, 10) === terms.target_date ? terms.target_date : '未知';
  const fills = order.fill_progress != null
    ? (Array.isArray(order.fill_progress?.fills) ? order.fill_progress.fills : [])
    : ((order.state || order.status) === 'FILLED' && order.result ? [{
      confirmed_at: order.result.confirmed_at, occurred_at: order.result.evidence?.occurred_at,
    }] : []);
  const confirmed = fills.map(fill => orderInstant(fill?.confirmed_at)).filter(Boolean)
    .sort((a, b) => Date.parse(a) - Date.parse(b));
  return `<div>${terms.strategy_id === 'MANUAL_PAPER_ORDER@1' ? '订单决策时间' : '研究／决策时间'}：${instant(terms.decision_at)}</div>
    <div>${daily ? '目标 D+1 交易日' : '目标交易日'}：${esc(target)}</div>
    <div>受理时间：${instant(order.accepted_at)}</div>
    ${!orderInstant(order.accepted_at) && orderInstant(order.created_at) ? `<div>原记录创建时间：${instant(order.created_at)}</div>`
      : !orderInstant(order.accepted_at) && orderInstant(order.at) ? `<div>原记录时间：${instant(order.at)}</div>` : ''}
    <div>${daily ? '最近记账确认' : '最近成交确认'}：${confirmed.length ? instant(confirmed.at(-1)) : '未提供成交确认记录'}</div>
    ${fills.length ? `<details><summary>逐笔模拟成交时间（${fills.length} 条记录）</summary>${fills.map(fill => `<p>${daily ? '模拟开盘时点' : '事件时间'}：${instant(fill?.occurred_at)}；${daily ? '实际记账时间' : '确认时间'}：${instant(fill?.confirmed_at)}</p>`).join('')}</details>` : ''}
    ${daily ? '<p class="field-hint">D 收盘研究，最早按 D+1 开盘价模拟；取得完整 D+1 日线后才确认。持仓与 T+1 由原后台处理。</p>' : ''}
    ${terms.replay_clock_contract_id ? '<p class="field-hint">历史回放记录；市场时间与实际确认时间分别保留。</p>' : ''}`;
}

function orderWaitReason(order, ledger, state) {
  if (order.result?.reason === 'CONFLICT') return '原成交证据存在冲突（CONFLICT），尚未确认。';
  const owner = state?.application?.runtime?.ledger;
  const rows = owner?.account_id && owner.account_id === ledger.account_id
    && Number.isSafeInteger(ledger.version) && ledger.version >= 0 && owner.version === ledger.version
    && Array.isArray(state.application.evidence_polling)
    ? state.application.evidence_polling.filter(row => row?.order_id === (order.order_id || order.id)) : [];
  if (rows.length === 1 && rows[0].execution_authority === false) {
    const record = rows[0];
    const labels = {
      EVIDENCE_NOT_YET_OBSERVED: '尚未取得可确认的成交证据',
      SOURCE_UNAVAILABLE: '成交证据来源暂不可用',
      CONFIRMATION_PENDING: '成交确认仍在处理中',
      WAITING_FOR_KNOWLEDGE_TIME: '等待证据的实际可用时间',
    };
    const reason = labels[record.reason];
    if (reason && ['WAITING_FOR_EVIDENCE', 'EVIDENCE_BLOCKED', 'LEGACY_EVIDENCE_BLOCKED'].includes(record.status)) {
      const blocked = record.status !== 'WAITING_FOR_EVIDENCE';
      const retry = Number.isSafeInteger(record.next_retry_seconds) && record.next_retry_seconds >= 0
        ? `；距下次检查约 ${record.next_retry_seconds} 秒` : '';
      return `${reason}（${record.reason}）${blocked ? '；已达本轮取证重试上限，保留原预留' : retry}。`;
    }
  }
  if (order.result?.reason === 'MISSING') return '原成交证据缺失（MISSING），尚未确认。';
  return '尚未确认；当前等待原因未提供，不推断为已成交。';
}

function directoryConfirmationIdentity(row) {
  const request = row?.request;
  if (row?.record_status !== 'VALID' || !request) return null;
  return JSON.stringify([request.expected_account_id,request.command_key,request.preview_id,request.preview_digest,request.expected_ledger_version]);
}

function directoryRecordLabel(row, directory) {
  if (row.record_status === 'CORRUPT') return row.record_kind === 'SAVED_PREVIEW' ? '预览记录损坏 / 无法核对' : '确认记录损坏 / 无法核对';
  const preview = row.record_kind === 'SAVED_PREVIEW';
  const result = directory.results?.get(row.sequence);
  if (result?.status === 'RESOLVED') return `${preview ? '预览' : '确认计划'}已保存 · 已取得原确认回执`;
  if (result?.status === 'READING') return `${preview ? '预览' : '确认计划'}已保存 · 正在只读核对`;
  if (result?.status === 'UNKNOWN') return `${preview ? '预览' : '确认计划'}已保存 · 查询结果仍未知`;
  return preview ? '预览已保存，是否确认未知' : '确认计划已保存，结果尚未查询';
}

export function manualConfirmationDirectoryMarkup(accountId, directory, generation) {
  const page = directory?.page;
  const busy = directory?.status === 'LOADING';
  const action = (kind,label,extra = '',disabled = false) => `<button type="button" class="btn" data-act="submit-order" data-manual-recovery="directory-${kind}" data-directory-generation="${generation}" ${extra} ${disabled ? 'disabled' : ''}>${label}</button>`;
  return `<section class="stack" aria-label="已保存预览与确认计划只读发现">
    <h4>查找已保存的原预览与确认计划</h4>
    <p class="field-hint">用于应用重启后查找已保存的原预览与确认计划。预览已保存不代表用户已确认或已下单；服务端没有持久预览的请求仍无法从此发现。目录只在限定范围内查找原记录，不代表全部历史完整性已核验。目录不是成交回执，不覆盖未到达或尚未写入的未知请求。空目录、空页或没有下一页都不能证明其他请求未执行，也不会清除本地待核对记录。</p>
    ${action('discover',busy ? '正在只读发现…' : '手动重新发现原记录','',!accountId || busy)}
    ${directory?.error ? `<p class="lock-hint" role="status">${esc(directory.error)}</p>` : ''}
    ${page ? `<p class="field-hint">本页扫描 ${page.scanned_count} 条原记录（单页扫描上限 ${page.scan_limit}），显示 ${page.items.length} 条原记录；记录条数不是订单笔数，固定范围截至序号 ${page.through.sequence}。</p>
      ${page.items.length === 0 ? '<p>本页没有可展示的预览或确认记录；原确认结果仍待独立核对。</p>' : page.items.map(row => `<details><summary>${esc(directoryRecordLabel(row,directory))} · ${esc(row.operation || '操作未知')} · 原序号 ${row.sequence} · ${esc(row.command_key || '身份未知')}</summary>
        <p>${esc(row.error_code)} · 目录状态 UNKNOWN</p>
        ${row.record_status === 'VALID' ? `<p class="field-hint">原预览编号 ${esc(row.request.preview_id)} · 原账户 ${esc(row.request.expected_account_id)} · 原账本版本 ${esc(row.request.expected_ledger_version)} · 原摘要 ${esc(row.request.preview_digest)}</p>
          ${page.items.filter(item => directoryConfirmationIdentity(item) === directoryConfirmationIdentity(row)).length > 1 ? '<p class="field-hint">本页有同一原确认身份的不同来源记录，分别保留，不表示多笔已执行订单。</p>' : ''}` : ''}
        ${row.record_status === 'VALID' ? `<p>原标的 ${esc(row.summary.instrument_id ?? '未提供 / 多证券')} · 方向 ${esc(row.summary.side ?? '未提供')} · 数量 ${esc(row.summary.quantity ?? '未提供')} · 原订单 ${esc(row.summary.order_id ?? '未提供')}</p>
          <p>原目标日期 ${esc(row.target_date ?? '未提供')} · 原预览有效期 ${esc(row.preview_expires_at ?? '未提供')}（历史记录，不表示现在可确认）</p>
          <p role="status">${esc(discoveredManualResultText(row.sequence,directory))}</p>
          ${action('query','只读核对此原确认',`data-directory-sequence="${row.sequence}"`,directory.results?.get(row.sequence)?.status === 'READING')}`
          : '<p>原身份不完整或绑定损坏，不能据此查询、补全或重发。</p>'}</details>`).join('')}
      ${page.next_cursor ? `<p class="field-hint">还有未扫描的原记录；本页为空也可继续。下一页沿原固定范围读取。</p>${action('next','继续读取下一页','',busy)}`
        : '<p class="field-hint">本次固定范围没有下一页；这不证明不存在其他未知请求。</p>'}` : ''}
    <p class="field-hint">同一原确认身份可在不同页分别出现预览和确认计划；请按完整原身份核对，不能当作两笔订单。发现与核对均只读，不会打开账户、确认订单、补发或修改风险。需先通过原流程打开当前模拟账户。</p>
  </section>`;
}

function retainedManualPanel(accountId) {
  const retained = readRetainedManualConfirmations(accountId);
  if (retained.status !== 'AVAILABLE') return '<p class="lock-hint">保留的待核对引用无法读取，请勿据此判断此前操作未执行。</p>';
  if (!retained.records.length) return '';
  return `<section class="stack"><h4>已保留的待核对记录 · ${retained.records.length}</h4>
    <p class="field-hint">以下结果仍为 UNKNOWN，可能已执行或仍在处理。继续新操作前请核对当前订单账本，避免重复下单。保留引用不撤销订单；查询只读。关闭浏览器或重启应用可能丢失此入口。</p>
    ${retained.records.map(row => `<details><summary>${esc(row.operation)} · ${esc(row.confirm_request.command_key)} · UNKNOWN</summary>
      <p>预览 ${esc(row.confirm_request.preview_id)} · 原账本版本 ${esc(row.confirm_request.expected_ledger_version)}</p>
      <button type="button" class="btn" data-act="submit-order" data-manual-recovery="lookup" data-command="${esc(row.confirm_request.command_key)}">只读查询此原确认</button></details>`).join('')}</section>`;
}

export function orderTicket(state, instrument = '600000.SH') {
  syncManualOrderAccount(state);
  const directoryPanel = manualConfirmationDirectoryMarkup(manualAccountId,manualConfirmationDirectory,manualDirectoryGeneration);
  if (isCreditAccount(visibleLedger(state))) return `<aside class="card" data-manual-order-account="${esc(manualAccountId || '')}"><div class="card-h"><div><span class="eyebrow">Paper 信用快捷下单</span><h3>订单功能未接通</h3></div></div><div class="lock-hint">信用账本读模型与订单接口未完成验收；当前不可提交现货或融券订单。</div>${directoryPanel}</aside>`;
  const canControl = canControlRuntime(state);
  const retainedPanel = retainedManualPanel(manualAccountId);
  if (pendingManualConfirm?.restored) {
    const pending = pendingManualConfirm;
    const identity = pending.confirmRequest;
    return `<aside class="card" data-manual-order-account="${esc(manualAccountId || '')}">
      <div class="card-h"><h3>原订单确认待核对</h3></div>
      <p class="field-hint">${pending.recoveryInvalid ? '保留的原确认身份不完整，不能查询或重发；请查看当前账户订单历史。' : '已恢复当前账户的原确认身份。原订单条款没有保存在浏览器中，不根据当前输入重建或补发。'}</p>
      ${identity ? `<p class="field-hint">原操作：${esc(pending.operation)} · 预览账本版本 ${esc(identity.expected_ledger_version)}</p><details><summary>原查询身份</summary><p>命令 ${esc(identity.command_key)} · 预览 ${esc(identity.preview_id)}</p></details>` : ''}
      <button class="btn btn-primary" type="button" data-act="submit-order" ${pending.recoveryInvalid || pending.inFlight ? 'disabled' : ''}>查询原确认结果</button>
      <button class="btn" type="button" data-act="submit-order" data-manual-recovery="retain" data-command="${esc(identity?.command_key || '')}" ${pending.recoveryInvalid || pending.inFlight ? 'disabled' : ''}>保留待核对记录并继续</button>
      ${retainedPanel}
      ${directoryPanel}
      <p class="field-hint">查询只读，不会确认、重发或创建订单。需先通过原流程打开当前模拟账户。${pending.persistence === 'MEMORY_ONLY' ? '当前只能在本窗口核对，刷新后不能保证找回。' : '本浏览器会话内刷新页面可继续核对；关闭浏览器或重启应用后可能丢失此入口，不能保证跨应用重启恢复。'}</p>
    </aside>`;
  }
  const resolvingUnknown = Boolean(pendingManualConfirm);
  const pendingBody = pendingManualConfirm?.previewBody || {};
  const formInstrument = pendingManualConfirm?.operation === 'SUBMIT'
    ? pendingBody.instrument_id : instrument;
  const formSide = pendingManualConfirm?.operation === 'SUBMIT' ? pendingBody.side : 'BUY';
  const formPhase = pendingManualConfirm?.operation === 'SUBMIT' ? pendingBody.phase_id || '' : '';
  const formQuantity = pendingManualConfirm?.operation === 'SUBMIT' ? pendingBody.quantity : 100;
  const formLimit = pendingManualConfirm?.operation === 'SUBMIT' ? pendingBody.limit_price || '' : '';
  const pendingOperationLabel = { SUBMIT: '提交订单', CANCEL: '撤单', REPLACE: '改单' }[pendingManualConfirm?.operation] || '订单操作';
  // This local session hint is descriptive only.  The backend's bounded
  // trusted clock and original phase/source owners decide whether an order can
  // be accepted.
  const advisor = sessionAdvisorForState(state);
  // Only the advisor's verified daily contract flips the ticket into daily
  // mode; an unknown envelope keeps the original intraday ticket untouched.
  const dailyMode = advisor.mode === 'DAILY_OPEN';
  const windowClass = advisor.open === true
    ? 'session-open'
    : advisor.open === false
      ? 'session-closed'
      : 'session-unknown';
  return `<aside class="card" data-manual-order-account="${esc(manualAccountId || '')}">
    <div class="card-h"><div><span class="eyebrow">Paper 快捷下单</span><h3>买入 / 卖出</h3></div></div>
    <div class="session-hint ${windowClass}" role="status">
      <div class="session-hint-main">${esc(advisor.text)}</div>
      ${advisor.hint ? `<div class="session-hint-sub">${esc(advisor.hint)}</div>` : ''}
    </div>
    <div class="grid-2">
      <div class="field"><label for="t-order-instrument">标的</label>
        <input id="t-order-instrument" class="input" value="${esc(formInstrument)}" autocomplete="off" ${resolvingUnknown ? 'disabled' : ''}></div>
      <div class="field"><label for="t-order-side">方向</label>
        <select id="t-order-side" class="input" ${resolvingUnknown ? 'disabled' : ''}><option value="BUY" ${formSide === 'BUY' ? 'selected' : ''}>买入</option><option value="SELL" ${formSide === 'SELL' ? 'selected' : ''}>卖出</option></select></div>
      <div class="field"><label for="t-order-phase">提交阶段候选</label>
        <select id="t-order-phase" class="input" ${resolvingUnknown || dailyMode ? 'disabled' : ''}>
          ${dailyMode
            ? '<option value="" selected disabled>日线：次交易日开盘价模拟</option>'
            : `<option value="" ${formPhase === '' ? 'selected' : ''}>连续竞价（原路径）</option>
          <option value="OPEN_AUCTION" ${formPhase === 'OPEN_AUCTION' ? 'selected' : ''}>开盘集合竞价</option>
          <option value="CLOSE_AUCTION" ${formPhase === 'CLOSE_AUCTION' ? 'selected' : ''}>收盘集合竞价</option>
          <option value="FIXED_PRICE_MATCH" ${formPhase === 'FIXED_PRICE_MATCH' ? 'selected' : ''}>盘后固定价格</option>`}
        </select>
        <div class="field-hint">${dailyMode
          ? '日线模式不提交阶段值：请求保持原空值，由后台按已绑定日线合同复核；不以“连续竞价”描述本模式。'
          : '阶段只是请求；后台按账户、证券、规则、时钟及来源证据复核。'}</div></div>
      <div class="field"><label for="t-order-quantity">数量（股）</label>
        <input id="t-order-quantity" class="input" type="text" inputmode="numeric" pattern="[0-9]*" value="${esc(formQuantity)}" ${resolvingUnknown ? 'disabled' : ''}></div>
      <div class="field"><label for="t-order-limit">限价（选填）</label>
        <input id="t-order-limit" class="input" inputmode="decimal" value="${esc(formLimit)}" placeholder="${dailyMode ? '选填，提交前确认' : '留空自动取价'}" autocomplete="off" ${resolvingUnknown ? 'disabled' : ''}>
        <div class="field-hint">${dailyMode
          ? '限价在提交前确认；是否允许以目标交易日开盘价判定，不支持日内高低价触及。留空时由后台按已核验日线参考价生成保护限价，来源未就绪则不能确认；请核对预览。'
          : '连续竞价留空时按后台报价生成保护限价，买入上浮、卖出下浮 0.5%；集合竞价需填写限价。盘后固定价格按已核验的当日收盘价撮合，仍受证券资格、价格与风控检查。'}</div></div>
    </div>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-primary" type="button" data-act="submit-order" ${canControl || resolvingUnknown ? '' : 'disabled'}>${resolvingUnknown ? '查询原确认结果' : '预览并确认 Paper 订单'}</button>
    </div>
    ${resolvingUnknown ? `<div class="lock-hint" role="status">${esc(MANUAL_ORDER_UNKNOWN_MESSAGE)} 未决订单保持锁定；本人可明确保留待核对记录后继续，新操作不会代替核对原结果。${pendingManualConfirm.persistence === 'MEMORY_ONLY' ? '当前只能在本窗口核对，刷新后不能保证找回。' : '刷新页面后可继续核对；关闭浏览器或重启应用后可能丢失此入口，不能保证跨应用重启恢复。'}</div>` : '<div class="field-hint">请先核对订单条款、预计费用、资金与持仓影响；确认后提交。预览失效时需要重新查看并确认。</div>'}
    ${resolvingUnknown ? `<button class="btn" type="button" data-act="submit-order" data-manual-recovery="retain" data-command="${esc(pendingManualConfirm.confirmRequest?.command_key || '')}" ${pendingManualConfirm.inFlight ? 'disabled' : ''}>保留待核对记录并继续</button>` : ''}
    ${retainedPanel}
      ${directoryPanel}
    ${canControl || resolvingUnknown ? '' : '<div class="lock-hint">🔒 运行未就绪时不会提交任何订单。</div>'}
    ${notes('下单不会创造真实敞口', '所有成交都记入 Paper 账本；真实 Broker 与 Live 通道始终关闭。')}
  </aside>`;
}

const ledgerHistory = `<section class="card">
  <div class="card-h"><h2>运行记录与历史回放</h2></div>
  <div class="toolbar-inline">
    <a class="btn btn-sm" href="/history.html">成交与运行记录</a>
    <a class="btn btn-sm" href="/history.html#backtest-block">历史回放（独立记录）</a>
    <a class="btn btn-sm" href="/history.html#bt-archive-block">回测档案</a>
  </div>
</section>`;

function scheduledBuyAccount(state) {
  const ledger = visibleLedger(state);
  const setupId = state?.account_setup?.account?.account_id;
  return state?.application?.mode === 'PAPER' && state.validation === null
    && state.broker_enabled === false && state.live_enabled === false
    && !isCreditAccount(ledger) && ledger?.account_id && (!setupId || setupId === ledger.account_id)
    ? ledger.account_id : null;
}

if (typeof document !== 'undefined') {
  bindScheduledBuy(document, () => scheduledBuyAccount(getState()), canonicalPaperInstrumentId);
}

function renderSandboxLedgerStrategies(sandbox) {
  const cards = Object.values(sandbox.multi_agent?.symbol_strategies || {}).filter(card => card.status === 'ACTIVE');
  return `<section class="ops-ledger-strategies" data-ledger-sandbox-strategies>
    <header class="ops-heading"><h3>生效策略（${num(cards.length)}）</h3>
      <a class="btn btn-sm" href="/app/?mode=paper#/home">在工作台管理策略</a></header>
    ${cards.length ? `<div class="table-wrap"><table class="data-table">
      <thead><tr><th scope="col">证券</th><th scope="col">建仓区间</th><th scope="col">目标仓位</th><th scope="col">止损</th><th scope="col">止盈</th><th scope="col">最后更新</th></tr></thead>
      <tbody>${cards.map(card => `<tr>
        <th scope="row">${card.name ? `<strong>${esc(card.name)}</strong> <span class="field-hint">${esc(card.symbol)}</span>` : esc(card.symbol)}</th>
        <td>${card.entry_low != null && card.entry_high != null ? `¥${money(card.entry_low)}–¥${money(card.entry_high)}` : '—'}</td>
        <td>${card.target_position_pct != null ? `${num(card.target_position_pct)}%` : '—'}</td>
        <td>${card.stop_loss_price != null ? `¥${money(card.stop_loss_price)}` : card.stop_loss_pct != null ? `${num(card.stop_loss_pct)}%` : '—'}</td>
        <td>${card.take_profit_price != null ? `¥${money(card.take_profit_price)}` : card.take_profit_pct != null ? `${num(card.take_profit_pct)}%` : '—'}</td>
        <td>${card.updated_at ? esc(when(card.updated_at)) : '—'}${card.last_run_id ? `<br><a class="field-hint" href="/history.html#sandbox-run-${encodeURIComponent(card.last_run_id)}">查看研究记录</a>` : ''}</td>
      </tr>`).join('')}</tbody>
    </table></div>` : '<p class="field-hint">暂无生效策略。</p>'}
  </section>`;
}


const benchmarkNames = {'000300.SH': '沪深 300', '000905.SH': '中证 500', '399006.SZ': '创业板指'};
const navMetrics = [
  ['cumulative_return', '累计收益', true], ['max_drawdown', '最大回撤', true],
  ['sharpe', 'Sharpe', false], ['win_rate', '完整交易胜率', true],
  ['profit_factor', '盈利 / 亏损总额', false], ['fee_erosion', '费用侵蚀', true],
];

export function renderNavChart(report) {
  const rows = report.curve;
  if (!rows.length) return '<p class="field-hint">暂无净值记录。启用沙盒并保存账户后可查看。</p>';
  const values = rows.flatMap(row => [row.nav, row.benchmark_nav]).filter(v => v != null).map(Number);
  const low = Math.min(...values);
  const high = Math.max(...values);
  const x = i => 48 + 630 * i / Math.max(1, rows.length - 1);
  const y = v => high === low ? 66 : 112 - 94 * (Number(v) - low) / (high - low);
  const series = (field, color) => {
    let path = '', points = '', connected = false;
    rows.forEach((row, i) => {
      if (row[field] == null) { connected = false; return; }
      const px = x(i), py = y(row[field]);
      path += `${connected ? 'L' : 'M'}${px},${py} `;
      points += `<circle cx="${px}" cy="${py}" r="3" fill="${color}"><title>${esc(row.day)} · ${field === 'nav' ? '沙盒' : '基准'} ${Number(row[field]).toFixed(4)}</title></circle>`;
      connected = true;
    });
    return `<path d="${path}" fill="none" stroke="${color}" stroke-width="2"/>${points}`;
  };
  return `<figure><figcaption>单位净值 · 沙盒（青） / ${esc(benchmarkNames[report.benchmark])}（橙）</figcaption>
    <svg viewBox="0 0 700 144" role="img" aria-label="沙盒与基准单位净值">
      <g fill="currentColor" font-size="12"><text x="2" y="20">${high.toFixed(3)}</text><text x="2" y="112">${low.toFixed(3)}</text>
      <text x="48" y="138">${esc(rows[0].day)}</text><text x="678" y="138" text-anchor="end">${esc(rows.at(-1).day)}</text></g>
      ${series('benchmark_nav', '#bf7726')}${series('nav', '#119c8b')}</svg></figure>
    ${report.benchmark_unavailable ? '<p class="field-hint">同期基准数据不足，沙盒净值照常显示。</p>' : ''}
    <dl class="ops-metrics">${navMetrics.map(([key, label, pct]) => {
      const value = report.metrics[key];
      return `<div><dt>${label}</dt><dd>${value == null ? '样本不足' : (value * (pct ? 100 : 1)).toFixed(2) + (pct ? '%' : '')}</dd></div>`;
    }).join('')}</dl>`;
}

let navSelection = '000300.SH';
let navRequest = null;
if (globalThis.customElements && !customElements.get('sandbox-nav-report')) {
  customElements.define('sandbox-nav-report', class extends HTMLElement {
    connectedCallback() {
      this.innerHTML = `<h2>量化绩效与净值曲线</h2><div class="toolbar-inline"><label>比较基准 <select class="select">
        ${Object.entries(benchmarkNames).map(([id,name]) => `<option value="${id}" ${id===navSelection?'selected':''}>${name}</option>`).join('')}
        </select></label><button type="button" class="btn btn-sm" value="csv">导出 CSV</button>
        <button type="button" class="btn btn-sm" value="markdown">导出 Markdown 复盘</button></div><div role="status"></div>`;
      this.querySelector('select').onchange = e => { navSelection = e.target.value; this.load(); };
      this.onclick = async e => {
        const button = e.target.closest('button');
        if (!button) return;
        if (button.value === 'retry') { navRequest = null; this.load(); return; }
        button.disabled = true;
        try {
          const file = await post('/api/local-sandbox/export', {format: button.value, benchmark: navSelection});
          const url = URL.createObjectURL(new Blob([file.content], {type:file.mime_type}));
          const a = document.createElement('a'); a.href = url; a.download = file.filename; a.click();
          setTimeout(() => URL.revokeObjectURL(url), 1000);
        } catch (e) { notice('导出失败', e.message); }
        finally { button.disabled = false; }
      };
      this.load();
    }
    async load() {
      const output = this.querySelector('[role=status]');
      const key = JSON.stringify([this.dataset.account, this.dataset.version, navSelection]);
      if (navRequest?.key !== key) navRequest = {key, promise: post('/api/local-sandbox/analytics', {benchmark: navSelection})};
      const current = navRequest;
      output.textContent = '正在读取净值与基准…';
      try {
        const report = await current.promise;
        if (this.isConnected && current === navRequest) output.innerHTML = renderNavChart(report);
      } catch (error) {
        if (this.isConnected && current === navRequest) output.innerHTML = `读取失败 · ${esc(error.message)} <button type="button" class="btn btn-sm" value="retry">重试</button>`;
      }
    }
  });
}

function renderSandboxLedger(state) {
  const sandbox = state?.local_sandbox;
  if (sandbox?.status === 'RECOVERY_REQUIRED') return renderLocalSandboxControlBanner(state);
  return sandbox?.enabled === true
    ? `<link rel="stylesheet" href="/design-system/paper-home.css">
      <section class="card ops-panel" data-ledger-local-sandbox>
        <header class="ops-heading"><div><h2>本地沙盒模拟账本</h2><p class="field-hint">模拟交易日 ${esc(sandbox.sandbox_day || '—')} · 本地虚拟资金</p></div>
          <a class="btn btn-sm" href="/history.html#sandbox-history">复盘与操作回执</a></header>
        <dl class="ops-metrics">
          <div><dt>总权益</dt><dd>¥${money(sandbox.total_equity)}</dd></div>
          <div><dt>可用资金</dt><dd>¥${money(sandbox.available_cash)}</dd><dd class="field-hint">挂单冻结 ¥${money(sandbox.reserved_cash)}</dd></div>
          <div><dt>持仓市值</dt><dd>¥${money(sandbox.market_value)}</dd><dd class="field-hint">${num(sandbox.position_count)} 只持仓</dd></div>
          <div><dt>累计盈亏</dt><dd class="${Number(sandbox.cumulative_pnl) > 0 ? 'market-rise' : Number(sandbox.cumulative_pnl) < 0 ? 'market-fall' : ''}">${esc(signedSandboxMoney(sandbox.cumulative_pnl))}</dd><dd class="field-hint">累计费用 ¥${money(sandbox.total_fees)}</dd></div>
        </dl>
        ${renderLocalSandboxControlBanner(state)}
        ${renderSandboxLedgerStrategies(sandbox)}
        <sandbox-nav-report data-account="${esc(sandbox.account_id)}" data-version="${esc(sandbox.version)}"></sandbox-nav-report>
      </section>
      ${renderLocalSandboxTradingPanel(state, { compact: false }).replace(/(<p[^>]*data-sandbox-positions-empty[^>]*>)[^<]+/, '$1当前沙盒空仓。成交后将在此显示持仓与成本。')}`
    : '';
}

export function renderLedger(state) {
  syncManualOrderAccount(state);
  const ledger = visibleLedger(state);
  const sandboxSection = renderSandboxLedger(state);
  if (!developerMode() && (sandboxSection || !ledger)) {
    return sandboxSection || '<section class="card"><h2>本地沙盒账本</h2><p>开启研究工作台后，可在此查看持仓和委托。</p></section>';
  }
  const strictView = markup => `<div class="ops-ledger-page">${sandboxSection
    ? `${sandboxSection}<details class="card paper-home-disclosure"><summary>严格模式 Paper 账本</summary>${markup}</details>`
    : markup}</div>`;

  if (isCreditAccount(ledger)) {
    const view = state?.portfolio?.ledger_version === ledger.version
      && state.portfolio.display_only === true
      && state.portfolio.execution_authority === false
      && state.portfolio.credit?.scope === 'SHORT_KERNEL_ONLY'
      ? state.portfolio : null;
    const credit = view?.credit;
    if (!credit) {
      return strictView(`<section class="card"><div class="card-h"><div><span class="eyebrow">权威信用账本</span><h2>信用账本待核验</h2><div class="sub">不从现货字段推断信用账户资金或交易状态。</div></div></div><div class="lock-hint">${esc(view?.unavailable_reason || '信用只读视图尚未返回')}；信用交易功能保持关闭。</div></section>`);
    }
    const debtRows = credit.debts.map((debt) => `<tr><td>${known(debt.debt_id)}</td><td>${known(debt.instrument_id)}</td><td>${num(debt.quantity)}</td><td>${money(debt.open_price)}</td><td>${money(debt.mark?.price, '行情缺失')}</td><td>${money(debt.liability_estimate, '未知')}</td><td>${money(debt.unposted_interest_estimate)}</td><td>${known(debt.maturity_date)}</td></tr>`).join('');
    const orderRows = credit.orders.map((order) => `<tr><td>${known(order.order_id)}</td><td>${esc(order.business_type === 'SHORT_SELL' ? '开空' : order.business_type === 'BUY_TO_RETURN' ? '买券还券' : order.business_type)}</td><td>${known(order.instrument_id)}</td><td>${num(order.quantity)}</td><td>${money(order.limit_price)}</td><td>${esc(order.status || 'UNKNOWN')}</td></tr>`).join('');
    const inventoryRows = credit.inventory.map((item) => `<tr><td>${known(item.instrument_id)}</td><td>${num(item.total)}</td><td>${num(item.available)}</td><td>${num(item.reserved)}</td><td>${num(item.outstanding)}</td></tr>`).join('');
    return strictView(`${ledgerHistory}<section class="card"><div class="card-h"><div><span class="eyebrow">权威信用账本 · 只读</span><h2>资金、融券债务与订单</h2><div class="sub">账本版本 ${num(view.ledger_version)} · 范围：受控开空 / 全额买券还券</div></div></div><div class="tiles"><div class="tile"><div class="k">信用现金</div><div class="v">${money(credit.cash_balance)}</div><div class="d">回放校验后的 reducer 现金</div></div><div class="tile"><div class="k">可用现金</div><div class="v">${money(credit.free_cash)}</div><div class="d">已扣受限所得、担保及预留</div></div><div class="tile"><div class="k">参考净值</div><div class="v">${view.status === 'INDICATIVE' ? money(view.net_asset_estimate) : '未知'}</div><div class="d">仅展示估算；行情缺失时不计算</div></div><div class="tile"><div class="k">未入账利息</div><div class="v">${money(credit.unposted_interest_estimate)}</div><div class="d">按当前日期估算，尚未写账</div></div><div class="tile"><div class="k">已实现盈亏</div><div class="v">${money(credit.realized_pnl_estimate)}</div><div class="d">开空与全额还券成交记录</div></div></div><div class="fl-hint">${esc(credit.valuation_note)} ${view.status === 'INCOMPLETE' ? `总净值未知，缺少行情：${(view.missing_instruments || []).map(esc).join('、')}` : ''}</div></section><section class="card"><div class="card-h"><div><span class="eyebrow">融券负债</span><h2>未结债务</h2></div></div>${debtRows ? `<div class="table-wrap"><table class="data-table"><caption class="sr-only">信用融券未结债务</caption><thead><tr><th>债务</th><th>标的</th><th>数量</th><th>开仓价</th><th>展示价</th><th>负债估算</th><th>利息估算</th><th>到期日</th></tr></thead><tbody>${debtRows}</tbody></table></div>` : emptyState('◇', '当前没有未结融券债务')}</section><section class="card"><div class="card-h"><div><span class="eyebrow">融券库存</span><h2>已配置的模拟券源</h2></div></div>${inventoryRows ? `<div class="table-wrap"><table class="data-table"><caption class="sr-only">信用模拟券源</caption><thead><tr><th>标的</th><th>总量</th><th>可用</th><th>预留</th><th>在途</th></tr></thead><tbody>${inventoryRows}</tbody></table></div>` : emptyState('◇', '没有已绑定的模拟券源')}</section><section class="card"><div class="card-h"><div><span class="eyebrow">信用订单</span><h2>历史与状态</h2></div></div>${orderRows ? `<div class="table-wrap"><table class="data-table"><caption class="sr-only">信用订单历史</caption><thead><tr><th>订单</th><th>业务</th><th>标的</th><th>数量</th><th>限价</th><th>状态</th></tr></thead><tbody>${orderRows}</tbody></table></div>` : emptyState('◇', '当前没有信用订单')}</section>`);
  }

  if (!ledger) {
    return strictView(`${ledgerHistory}<section class="card">
      <div class="card-h"><div><span class="eyebrow">权威账本</span><h2>持仓 / 订单 / 历史</h2>
      <div class="sub">账户初始化后才有账本。</div></div></div>
      ${emptyState('◇', '尚无权威账本', '请先在设置中创建模拟账户。')}
      <div class="toolbar-inline"><button class="btn btn-sm" type="button" data-act="nav" data-view="quick">前往设置</button></div>
    </section>`);
  }

  const { holdings, orders } = ledgerRows(ledger);
  const strictLedgerMarkup = `
    ${renderStrategyControlSummary(state)}
    <section class="card">
      <div class="card-h"><div><span class="eyebrow">账户</span><h2>当前模拟账本 · 资金与版本</h2></div></div>
      <div class="tiles">
        <div class="tile"><div class="k">现金</div><div class="v">${money(ledger.cash)}</div><div class="d">权威账本</div></div>
        <div class="tile"><div class="k">版本</div><div class="v">${num(ledger.version)}</div><div class="d">每次写入递增</div></div>
        <div class="tile"><div class="k">持仓</div><div class="v">${num(holdings.length)}</div><div class="d">笔</div></div>
        <div class="tile"><div class="k">订单</div><div class="v">${num(orders.length)}</div><div class="d">笔</div></div>
      </div>
      ${ledger.new_enabled === undefined ? '' : `<div class="lock-hint">新增${ledger.new_enabled ? '已启用' : '已停止'}${ledger.paused ? '（暂停中）' : ''}</div>`}
    </section>

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">持仓</span><h2>数量与成本</h2></div></div>
      ${holdingsTable(ledger, state)}
      ${closeBatchPanel(state)}
    </section>

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">订单</span><h2>买卖与成交状态</h2></div>
      <div class="spacer"></div><span class="field-hint">成交价、费用与状态均以账本记录为准</span></div>
      ${ordersTable(ledger, state)}
      <p class="field-hint">如正在执行本次候选体验，可返回首页验收卡，明确选择并记录当前账本版本。</p>
      <button class="btn btn-sm" type="button" data-act="nav" data-view="home">返回首页核对本次查看</button>
    </section>

    ${orderTicket(state)}
    ${scheduledBuyPanel(scheduledBuyAccount(state))}
    ${ledgerHistory}
    ${roundDiagnosticPanel(state, ledger)}
  `;

  return strictView(strictLedgerMarkup);
}

export const ledgerActions = {
  async 'round-attribution'() {
    const initial = visibleLedger(getState());
    if (!initial?.account_id || getState()?.runtime?.ledger_capability !== true) throw new Error('请先打开模拟账户。');
    const request = ++roundDiagnosticRequest;
    roundDiagnostic = null;
    const result = await get('/api/round-attribution');
    const current = visibleLedger(getState());
    if (request !== roundDiagnosticRequest) return;
    if (result?.schema !== 'AQN-ROUND-ATTRIBUTION-DIAGNOSTIC/1' || result.read_only !== true
        || typeof result.repair_available !== 'boolean' || result.execution_authority !== false
        || result.new_orders_authorized !== false || result.historical_risk_approved !== false
        || !Array.isArray(result.rows) || result.account_id !== initial.account_id
        || result.ledger_version !== initial.version || current?.account_id !== initial.account_id
        || current?.version !== initial.version) throw new Error('账户或版本已变化，请重新核对来源。');
    roundDiagnostic = result;
    return result;
  },
  async 'record-round-attribution'(_root, trigger) {
    const ledger = visibleLedger(getState());
    const result = roundDiagnostic;
    const orderId = trigger?.getAttribute('data-order');
    const row = result?.rows.find(item => item.order_id === orderId);
    if (!result?.repair_available || result.account_id !== ledger?.account_id || result.ledger_version !== ledger?.version
        || getState()?.runtime?.ledger_capability !== true || !['ROUND_SOURCE_PROVEN', 'ROUND_MAINTENANCE_PENDING'].includes(row?.status)
        || !/^[a-f0-9]{64}$/.test(row?.proof?.proof_digest || '')) throw new Error('来源预览已失效，请重新核对。');
    const payload = row.maintenance_request || { order_id: orderId, proof_digest: row.proof.proof_digest,
      expected_ledger_version: result.ledger_version,
      command_key: stableCommandKey('round-attribution', `${orderId}:${row.proof.proof_digest}:${result.ledger_version}`) };
    roundDiagnostic = null;
    ++roundDiagnosticRequest;
    return mutate(async () => {
      const receipt = await post('/api/round-attribution', payload);
      if (receipt?.action !== 'RECORD_ROUND_ATTRIBUTION' || receipt.status !== 'RECORDED_SOURCE_ONLY'
          || receipt.order_id !== orderId || receipt.proof_digest !== row.proof.proof_digest
          || receipt.version !== payload.expected_ledger_version + 1 || receipt.historical_risk_approved !== false
          || receipt.new_orders_authorized !== false) throw new Error('归属回执未确认，请核对来源后重试。');
      return receipt;
    }, '登记研究轮归属');
  },
  async 'submit-order'(root,trigger) {
    const scope = syncManualOrderAccount();
    const recoveryAction = trigger?.getAttribute?.('data-manual-recovery');
    if (recoveryAction) {
      const repaint = () => {
        if (!manualOrderScopeCurrent(scope)) return;
        for (const ticket of root.querySelectorAll('[data-manual-order-account]')) ticket.outerHTML = orderTicket(getState());
      };
      if (recoveryAction.startsWith('directory-')) {
        const generation = Number(trigger.getAttribute('data-directory-generation'));
        if (generation !== manualDirectoryGeneration) return;
        let work;
        if (recoveryAction === 'directory-discover') work = discoverManualConfirmationDirectory();
        else if (recoveryAction === 'directory-next') work = discoverManualConfirmationDirectory(true);
        else if (recoveryAction === 'directory-query') work = queryDiscoveredManualConfirmation(Number(trigger.getAttribute('data-directory-sequence')),generation);
        else return;
        repaint();
        await work;
        repaint();
        return;
      }
      if (recoveryAction === 'retain') {
        if (trigger.getAttribute('data-command') !== pendingManualConfirm?.confirmRequest?.command_key) return;
        if (preserveUnknownAndContinue()) repaint();
        return;
      }
      if (recoveryAction !== 'lookup') throw new Error('待核对操作无法识别。');
      try {
        const result = await queryRetainedManualConfirmation(trigger.getAttribute('data-command'));
        if (!result || !manualOrderScopeCurrent(scope)) return;
        notice(result.status === 'RESOLVED' ? '原确认记录已找到' : '原确认结果仍未知', result.status === 'RESOLVED'
          ? `原回执状态 ${result.result.status}，不是当前成交状态；请查看当前账户账本。` : MANUAL_ORDER_UNKNOWN_MESSAGE);
      } catch (error) { if (manualOrderScopeCurrent(scope)) notice('原确认结果仍未知',error.message); }
      finally { repaint(); }
      return;
    }
    if (pendingManualConfirm) return retryPendingManualConfirm('订单确认');
    const instrument = (root.querySelector('#t-order-instrument')?.value || '').trim();
    const side = root.querySelector('#t-order-side')?.value || 'BUY';
    const phaseId = root.querySelector('#t-order-phase')?.value || '';
    const quantity = Number(root.querySelector('#t-order-quantity')?.value || 0);
    const limit = (root.querySelector('#t-order-limit')?.value || '').trim();

    if (!instrument) throw new Error('请填写标的。');
    const instrumentId = canonicalPaperInstrumentId(instrument);
    if (!Number.isInteger(quantity) || quantity <= 0) throw new Error('数量必须是正整数。');

    try {
      return await previewAndConfirmManualOrder('SUBMIT', {
        instrument_id: instrumentId,
        side,
        quantity,
        ...(phaseId ? { phase_id: phaseId } : {}),
        ...(limit ? { limit_price: limit } : {}),
      }, '提交订单');
    } catch (error) {
      if (dailyListingNoticeForError(error)) return;
      throw error;
    }
  },

  async 'cancel-order'(root, trigger) {
    syncManualOrderAccount();
    if (pendingManualConfirm) throw new Error('上一笔订单确认结果仍未确定，请先重试原确认。');
    const orderId = trigger?.getAttribute('data-order') || '';
    if (!orderId) throw new Error('缺少订单号。');
    return previewAndConfirmManualOrder('CANCEL', { order_id: orderId }, '撤单');
  },
};

subscribe(state => syncManualOrderAccount(state));
