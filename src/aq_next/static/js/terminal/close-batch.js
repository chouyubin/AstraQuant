import {
  createManualOrderPreviewRequest, createManualOrderConfirmRequest,
  previewManualOrder, confirmManualOrderPreview, validateManualOrderPreview,
  validateManualOrderConfirm, requestManualOrderPreviewConfirmation,
  manualOrderPreviewSummaryText, CLOSE_AVAILABLE_REASON_LABELS, HOME_REQUEST_TIMEOUT_MS,
  readCloseAvailableResult, validateCloseAvailableResult,
} from '../api.js';
import { notice } from '../components.js';
import { canControlRuntime, visibleLedger } from '../workbench-state.js';
import { esc, num } from './format.js';
import { getState, refresh } from './store.js';
import { currentCommandKey, completeCommandKey } from './command.js';

const pending = new Map();
const results = new Map();
const running = new Set();
const storageKey = account => `aqn:close-pending:${account}`;
const activeAccount = () => visibleLedger(getState())?.account_id;
const record = value => value !== null && typeof value === 'object' && !Array.isArray(value);

function contextIdentity(state) {
  const presets = state?.executable_presets ?? state?.strategy_workspace?.executable_presets ?? {};
  return JSON.stringify({ account: visibleLedger(state)?.account_id, version: visibleLedger(state)?.version,
    configuration: state?.account_configuration?.configuration?.digest ?? null,
    presets: presets.configuration_digest ?? null, activation: presets.activation ?? presets.active_reference ?? null });
}

function savedIntent(account) {
  if (!account) return null;
  if (pending.has(account)) return pending.get(account);
  let stored;
  try { stored = localStorage.getItem(storageKey(account)); }
  catch { return null; }
  if (!stored) return null;
  try {
    const value = JSON.parse(stored);
    const request = value?.request;
    if (value?.schema !== 'AQN-CLOSE-UI-RETRY/1' || !record(request)
        || request.schema !== 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1'
        || request.operation !== 'CLOSE_AVAILABLE' || request.account_id !== account
        || !Number.isSafeInteger(request.expected_ledger_version) || request.expected_ledger_version < 0
        || typeof request.command_key !== 'string' || !request.command_key
        || Object.keys(request).sort().join(',') !== 'account_id,command_key,expected_ledger_version,operation,schema'
        || !['PREVIEW', 'CONFIRM'].includes(value.phase)
        || (value.phase === 'CONFIRM' && (typeof value.confirmKey !== 'string' || !value.confirmKey
          || !/^[a-f0-9]{64}$/.test(value.previewIdentity)))) throw new Error('invalid');
    pending.set(account, value);
    return value;
  } catch {
    // A legacy direct-close key or malformed record cannot authorize a new batch.
    const key = typeof stored === 'string' && stored.length <= 256 && !/[\x00-\x1f]/.test(stored)
      && !stored.startsWith('{') ? stored : null;
    const blocked = { phase: 'LEGACY', legacyKey: key,
      message: key ? '发现旧平仓请求。请先只读核对原批次结果；未提交部分须重新预览。'
        : '上次平仓重试标识损坏，不能恢复其完整预览。请先核对原订单记录；本窗口不会另建平仓批次。' };
    pending.set(account, blocked);
    return blocked;
  }
}

function keepIntent(account, value) {
  if (value) {
    // Tokens stay in memory; reload recovers them from the original preview request.
    const { confirmRequest, preview, ...stored } = value;
    try { localStorage.setItem(storageKey(account), JSON.stringify(stored)); }
    catch { throw new Error('无法保存平仓重试标识，请检查浏览器存储后重试。'); }
    pending.set(account, value);
  } else {
    const old = pending.get(account);
    pending.delete(account);
    if (old?.request?.command_key) completeCommandKey(old.request.command_key);
    if (old?.confirmKey) completeCommandKey(old.confirmKey);
    try { localStorage.removeItem(storageKey(account)); }
    catch { /* A retained acknowledged record can only replay its original request. */ }
  }
}

async function previewIdentity(preview) {
  if (!globalThis.crypto?.subtle?.digest || typeof TextEncoder !== 'function') {
    throw new Error('当前窗口无法保存预览身份指纹，未发送确认。');
  }
  const bytes = new TextEncoder().encode(JSON.stringify([preview.preview_id, preview.preview_digest]));
  const digest = await globalThis.crypto.subtle.digest('SHA-256', bytes);
  return [...new Uint8Array(digest)].map(value => value.toString(16).padStart(2, '0')).join('');
}

function repaint() {
  for (const panel of globalThis.document?.querySelectorAll?.('.close-batch') || []) {
    panel.outerHTML = closeBatchPanel(getState());
  }
}

function message(account, title, text) {
  if (activeAccount() === account) notice(title, text);
}

async function ownerResponse(call, schema) {
  try { return await call(); }
  catch (error) {
    // Refusals and recovery receipts deliberately use non-2xx HTTP statuses.
    if (error?.body?.schema === schema) return error.body;
    throw error;
  }
}

export function closeBatchNeedsRetry(result, response = null) {
  return result?.status === 'RECOVERY_REQUIRED' || response?.retry_same_confirmation === true
    || result?.items?.some(item => item?.residual_reasons?.includes('MANUAL_ORDER_RESULT_UNKNOWN'));
}

export async function submitCloseBatch() {
  const state = getState();
  const ledger = visibleLedger(state);
  const account = ledger?.account_id;
  if (!account || !canControlRuntime(state)) throw new Error('无法确认当前可操作的现货账户。');
  if (running.has(account)) return;
  let intent = savedIntent(account);
  if (intent?.phase === 'LEGACY') {
    if (!intent.legacyKey) throw new Error(intent.message);
    running.add(account);
    try {
      const result = await ownerResponse(() => readCloseAvailableResult(intent.legacyKey), 'AQN-CLOSE-AVAILABLE-RESULT/1');
      if (result?.schema !== 'AQN-CLOSE-AVAILABLE-RESULT/1' || result.command_key !== intent.legacyKey
          || result.account_id !== account
          || result.read_only !== true || typeof result.requires_new_preview !== 'boolean') {
        throw new Error('旧清仓结果尚未确认，仍保留原请求；未发送新委托。');
      }
      if (result.status === 'UNKNOWN') {
        intent.message = '旧清仓结果未知，仍保留原请求。请继续核对原批次，不能另建平仓请求。';
        return result;
      }
      validateCloseAvailableResult(result, intent.legacyKey);
      results.set(account, { result, requiresNewPreview: result.requires_new_preview });
      if (closeBatchNeedsRetry(result)) {
        intent.message = '旧清仓批次仍有未知结果，已保留原请求供继续只读核对。';
      } else {
        keepIntent(account, null);
      }
      return result;
    } catch (error) {
      if (activeAccount() !== account) error.reported = true;
      throw error;
    } finally {
      running.delete(account);
      repaint();
    }
  }
  if (!intent && (state?.application?.status !== 'READY' || ledger.new_enabled !== true)) {
    throw new Error('请先启动模拟盘并启用新增操作。');
  }
  if (!intent) {
    intent = { schema: 'AQN-CLOSE-UI-RETRY/1', phase: 'PREVIEW', context: contextIdentity(state),
      request: { ...createManualOrderPreviewRequest(ledger, 'CLOSE_AVAILABLE'),
        command_key: currentCommandKey(`close-preview:${account}`) } };
    keepIntent(account, intent);
    results.delete(account);
  }
  running.add(account);
  try {
    if (!intent.confirmRequest) {
      const raw = await ownerResponse(() => previewManualOrder(intent.request, { timeoutMs: HOME_REQUEST_TIMEOUT_MS }),
        'AQN-PAPER-MANUAL-ORDER-PREVIEW/1');
      const preview = validateManualOrderPreview(raw, intent.request);
      if (preview.status !== 'PREVIEW_READY') {
        if (preview.status === 'UNKNOWN' || intent.phase === 'CONFIRM') {
          intent.message = '原冻结预览尚未恢复，请重试原请求；本次不会新建平仓批次。';
          keepIntent(account, intent);
        } else {
          results.set(account, { preview, message: preview.error_code || `清仓预览：${preview.status}` });
          keepIntent(account, null);
        }
        message(account, '平仓预览尚未确认', preview.error_code || preview.status);
        return preview;
      }
      intent.preview = preview;
      if (intent.phase === 'CONFIRM') {
        if (await previewIdentity(preview) !== intent.previewIdentity) throw new Error('原清仓预览身份已变化，不能恢复确认；请核对原订单记录。');
        intent.confirmRequest = createManualOrderConfirmRequest(preview, intent.confirmKey);
      } else {
        if (activeAccount() !== account) return preview;
        if (contextIdentity(getState()) !== intent.context || Date.parse(preview.expires_at) <= Date.now()
            || !Number.isFinite(Date.parse(preview.expires_at))) {
          keepIntent(account, null);
          throw new Error('账户、账本或预览已变化，请重新获取完整影响清单。');
        }
        const accepted = await requestManualOrderPreviewConfirmation(preview, intent.request.command_key);
        if (!accepted) { keepIntent(account, null); return preview; }
        if (activeAccount() !== account || contextIdentity(getState()) !== intent.context
            || Date.parse(preview.expires_at) <= Date.now()) {
          keepIntent(account, null);
          throw new Error('确认期间账户、账本或预览已变化，请重新预览。');
        }
        intent = { ...intent, phase: 'CONFIRM', confirmKey: intent.request.command_key,
          previewIdentity: await previewIdentity(preview) };
        intent.confirmRequest = createManualOrderConfirmRequest(preview, intent.confirmKey);
        keepIntent(account, intent);
      }
    }
    if (activeAccount() !== account) return;
    const raw = await ownerResponse(() => confirmManualOrderPreview(intent.confirmRequest, { timeoutMs: HOME_REQUEST_TIMEOUT_MS }),
      'AQN-PAPER-MANUAL-ORDER-CONFIRM/1');
    const response = validateManualOrderConfirm(raw, intent.confirmRequest, 'CLOSE_AVAILABLE');
    if (response.status === 'UNKNOWN') {
      intent.message = '平仓确认结果未知，请重试原确认；不会扩大原冻结清单。';
      keepIntent(account, intent);
      message(account, '平仓结果未知', intent.message);
      return response;
    }
    const receipt = response.operation_receipt;
    results.set(account, { result: receipt, requiresNewPreview: response.requires_new_preview === true,
      message: receipt ? null : response.error_code || response.status });
    if (receipt && closeBatchNeedsRetry(receipt, response)) {
      intent.message = '部分结果仍待恢复，请重试原确认；不会纳入新持仓。';
      keepIntent(account, intent);
    } else {
      keepIntent(account, null);
    }
    message(account, receipt ? '平仓请求已返回' : '平仓未提交', receipt
      ? '请查看逐证券结果；委托接受不等于成交。' : response.error_code || response.status);
    // Do not hold the action lock behind a slow follow-up read.
    if (activeAccount() === account) void refresh({ afterMutation: true });
    return response;
  } catch (error) {
    const kept = pending.get(account);
    if (kept) {
      kept.message = kept.phase === 'CONFIRM'
        ? '确认结果尚未确认。重试原确认会恢复同一冻结清单，不会新建批次。'
        : '预览结果尚未确认，请重试原预览；尚未发送订单确认。';
      pending.set(account, kept);
    }
    if (activeAccount() !== account) error.reported = true;
    throw error;
  } finally {
    running.delete(account);
    repaint();
  }
}

export function closeBatchResultMarkup(result, { requiresNewPreview = false } = {}) {
  if (!result || !Array.isArray(result.items)) return '';
  const unknown = closeBatchNeedsRetry(result);
  const resultLabel = unknown ? '部分操作结果未知，仍需恢复原确认'
    : result.status === 'NO_AVAILABLE' ? '本次未提交卖出委托'
      : result.completion_state === 'ORDERS_TERMINAL' ? '本批已提交委托已收尾'
        : result.status === 'PARTIAL' ? '已提交部分平仓委托' : '平仓委托已提交，等待成交';
  const rowNote = item => (item.residual_reasons || []).map(reason => CLOSE_AVAILABLE_REASON_LABELS[reason] || reason).join('、')
    || (item.pending_fill_quantity > 0 ? '等待成交，以订单账本为准'
      : item.terminal_without_fill_quantity > 0 ? '含未成交的终态委托'
        : item.filled_quantity > 0 ? '成交已记账' : '以订单账本为准');
  return `<div role="status"><strong>${esc(resultLabel)}</strong><p class="field-hint">以下为原冻结清单的最近回执；已接受不等于已成交，后续成交以订单账本为准。</p>
    ${requiresNewPreview ? '<p class="field-hint">未提交部分需重新预览当前持仓并本人确认。</p>' : ''}
    ${result.items.length ? `<div class="table-wrap"><table class="data-table"><thead><tr><th>标的</th><th>原持仓</th><th>原可卖</th><th>原冻结</th><th>计划</th><th>累计委托</th><th>待成交</th><th>已成交</th><th>终态未成交</th><th>未委托</th><th>说明</th></tr></thead><tbody>${result.items.map(item => `<tr><td>${esc(item.instrument_id)}</td><td>${num(item.initial_held_quantity)}</td><td>${num(item.initial_sellable_quantity)}</td><td>${num(item.initial_reserved_quantity)}</td><td>${num(item.planned_quantity)}</td><td>${num(item.submitted_quantity)}</td><td>${num(item.pending_fill_quantity)}</td><td>${num(item.filled_quantity)}</td><td>${num(item.terminal_without_fill_quantity)}</td><td>${num(item.residual_quantity)}</td><td>${esc(rowNote(item))}</td></tr>`).join('')}</tbody></table></div>` : '<p class="field-hint">本次快照没有可处理的现货持仓。</p>'}</div>`;
}

export function closeBatchPanel(state) {
  const ledger = visibleLedger(state);
  const account = ledger?.account_id;
  const intent = savedIntent(account);
  const enabled = canControlRuntime(state) && !running.has(account) && (intent?.phase !== 'LEGACY' || !!intent.legacyKey)
    && (!!intent || (state?.application?.status === 'READY' && ledger?.new_enabled === true));
  const shown = results.get(account);
  const label = intent?.phase === 'LEGACY' ? '核对旧清仓结果' : intent?.phase === 'CONFIRM' ? '重试原平仓确认'
    : intent ? '重试原平仓预览' : '预览清仓（可卖持仓）';
  return `<div class="close-batch"><div class="toolbar-inline"><button class="btn" type="button" data-act="close-available" ${enabled ? '' : 'disabled'}>${label}</button></div>
    <p class="field-hint">先核对当前账户的冻结清单、可卖/受限/已冻结数量、限价和费用，再由本人确认。提交的委托仍需等待成交，自动计划保持原状态。</p>
    ${intent?.message ? `<p role="status" class="field-hint">${esc(intent.message)}</p>` : ''}
    ${shown?.message ? `<p role="status" class="field-hint">${esc(shown.message)}</p>` : ''}
    ${shown?.preview?.impact ? `<pre class="field-hint" style="white-space:pre-wrap">${esc(manualOrderPreviewSummaryText(shown.preview))}</pre>` : ''}
    ${closeBatchResultMarkup(shown?.result, { requiresNewPreview: shown?.requiresNewPreview })}</div>`;
}
