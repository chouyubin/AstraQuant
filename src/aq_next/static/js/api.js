// Production workbench API. No mock fallbacks.
import { bindCommandKey, completeCommandKey } from './terminal/command.js';
import { isMinimumListingCalendarMonths } from './terminal/listing-age-control.js';

function getCsrfToken() {
  return window.__AQN_TOKEN || '';
}

function userMessage(status, body) {
  const code = body?.error_code || body?.error || body?.code;
  if (typeof code === 'string' && code) return code;
  const map = {
    400: '请求格式不正确，请检查输入。',
    403: '请求被拒绝，请刷新页面后重试。',
    404: '接口不存在。',
    408: '请求超时，请稍后重试。',
    410: '该接口在当前启动模式下不可用。',
    413: '请求内容过大。',
    415: '请求格式错误。',
    422: '输入或业务校验未通过。',
    503: '本地服务暂时不可用，请检查运行状态。',
  };
  return map[status] || `请求失败（HTTP ${status}）。`;
}

async function parseBody(res) {
  try {
    return await res.json();
  } catch (error) {
    if (error?.name === 'AbortError' || error?.name === 'TimeoutError') throw error;
    return null;
  }
}

export async function get(path, { signal, timeoutMs } = {}) {
  const request = timedRequestSignal(signal, timeoutMs);
  try {
    const res = await fetch(path, {
      headers: { Accept: 'application/json' },
      ...(request.signal ? { signal: request.signal } : {}),
    });
    const body = await parseBody(res);
    if (!res.ok) {
      const err = new Error(userMessage(res.status, body));
      err.status = res.status;
      err.body = body;
      err.code = body?.error_code || body?.error || body?.code || null;
      throw err;
    }
    return body;
  } catch (error) {
    if (request.expired()) {
      const timeoutError = new Error('REQUEST_TIMEOUT_UNKNOWN');
      timeoutError.name = 'TimeoutError';
      timeoutError.code = 'REQUEST_TIMEOUT_UNKNOWN';
      timeoutError.timeoutMs = timeoutMs;
      throw timeoutError;
    }
    throw error;
  } finally {
    request.dispose();
  }
}

function timedRequestSignal(signal, timeoutMs) {
  if (timeoutMs == null) return { signal, expired: () => false, dispose() {} };
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) throw new RangeError('REQUEST_TIMEOUT_INVALID');
  if (typeof AbortController !== 'function') throw new Error('REQUEST_ABORT_UNAVAILABLE');

  const controller = new AbortController();
  let expired = false;
  const relayAbort = () => controller.abort(signal?.reason);
  if (signal?.aborted) relayAbort();
  else signal?.addEventListener('abort', relayAbort, { once: true });
  const timer = globalThis.setTimeout(() => {
    expired = true;
    controller.abort();
  }, timeoutMs);

  return {
    signal: controller.signal,
    expired: () => expired,
    dispose() {
      globalThis.clearTimeout(timer);
      signal?.removeEventListener('abort', relayAbort);
    },
  };
}

export async function post(path, payload, { signal, timeoutMs, preserveCommandKey = false } = {}) {
  const requestPayload = payload?.command_key && !preserveCommandKey
    ? {
        ...payload,
        command_key: bindCommandKey(
          payload.command_key,
          Object.fromEntries(Object.entries(payload).filter(([key]) => key !== 'command_key')),
        ),
      }
    : payload;
  const request = timedRequestSignal(signal, timeoutMs);
  try {
    const res = await fetch(path, {
      method: 'POST',
      ...(request.signal ? { signal: request.signal } : {}),
      headers: {
        'Content-Type': 'application/json',
        'X-AQN-CSRF': getCsrfToken(),
      },
      body: JSON.stringify(requestPayload),
    });
    const body = await parseBody(res);
    if (!res.ok) {
      const err = new Error(userMessage(res.status, body));
      err.status = res.status;
      err.body = body;
      err.code = body?.error_code || body?.error || body?.code || null;
      throw err;
    }
    if (requestPayload?.command_key && !preserveCommandKey) completeCommandKey(requestPayload.command_key);
    return body;
  } catch (error) {
    if (request.expired()) {
      const timeoutError = new Error('REQUEST_TIMEOUT_UNKNOWN');
      timeoutError.name = 'TimeoutError';
      timeoutError.code = 'REQUEST_TIMEOUT_UNKNOWN';
      timeoutError.timeoutMs = timeoutMs;
      throw timeoutError;
    }
    throw error;
  } finally {
    request.dispose();
  }
}

export const HOME_REQUEST_TIMEOUT_MS = 30_000;
export const HOST_PREFERENCES_TIMEOUT_MS = 15_000;

export async function getHostPreferences() {
  return get('/api/host-preferences', { timeoutMs: HOST_PREFERENCES_TIMEOUT_MS });
}

export async function saveHostPreferences(preferences) {
  const fields = ['keep_awake', 'login_autostart', 'windows_notifications'];
  if (!preferences || typeof preferences !== 'object' || Array.isArray(preferences)
      || Object.keys(preferences).sort().join('|') !== fields.slice().sort().join('|')
      || fields.some((field) => typeof preferences[field] !== 'boolean')) {
    throw new TypeError('HOST_PREFERENCES_REQUEST_INVALID');
  }
  return post('/api/host-preferences', {
    keep_awake: preferences.keep_awake,
    login_autostart: preferences.login_autostart,
    windows_notifications: preferences.windows_notifications,
  }, { timeoutMs: HOST_PREFERENCES_TIMEOUT_MS });
}

export const PROFILE_BACKUP_LIST_TIMEOUT_MS = 10_000;
export const PROFILE_BACKUP_CHECK_TIMEOUT_MS = 30_000;
export const PROFILE_BACKUP_COMMAND_TIMEOUT_MS = 60_000;
const PROFILE_BACKUP_REF_RE = /^profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const PROFILE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const WINDOWS_RESERVED_PROFILE_NAMES = new Set([
  'CON', 'PRN', 'AUX', 'NUL',
  ...Array.from({ length: 9 }, (_, index) => `COM${index + 1}`),
  ...Array.from({ length: 9 }, (_, index) => `LPT${index + 1}`),
]);

function requireProfileBackupCommandKey(value) {
  if (typeof value !== 'string' || !value.trim() || value.length > 256) {
    throw new TypeError('PROFILE_BACKUP_COMMAND_KEY_INVALID');
  }
  return value;
}

function requireProfileBackupRef(value) {
  if (typeof value !== 'string' || !PROFILE_BACKUP_REF_RE.test(value)) {
    throw new TypeError('PROFILE_BACKUP_REFERENCE_INVALID');
  }
  return value;
}

function requireProfileRestoreTargetName(value) {
  const deviceName = typeof value === 'string' ? value.split('.', 1)[0].toUpperCase() : '';
  if (typeof value !== 'string' || !PROFILE_NAME_RE.test(value) || value.endsWith('.')
      || WINDOWS_RESERVED_PROFILE_NAMES.has(deviceName)) {
    throw new TypeError('PROFILE_RESTORE_TARGET_INVALID');
  }
  return value;
}

export async function listProfileBackupBundles() {
  return get('/api/profile-backup/bundles', { timeoutMs: PROFILE_BACKUP_LIST_TIMEOUT_MS });
}

export async function initializeProfileBackupAuthority(commandKey) {
  return post('/api/profile-backup/authority/initialize', {
    command_key: requireProfileBackupCommandKey(commandKey),
  }, { timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS });
}

export async function captureProfileBackup(commandKey) {
  return post('/api/profile-backup/capture', {
    command_key: requireProfileBackupCommandKey(commandKey),
  }, { timeoutMs: PROFILE_BACKUP_COMMAND_TIMEOUT_MS });
}

export async function inspectProfileBackup(bundleRef) {
  return post('/api/profile-backup/inspect', {
    bundle_ref: requireProfileBackupRef(bundleRef),
  }, { timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS });
}

export async function restoreProfileBackup(commandKey, bundleRef, targetName) {
  return post('/api/profile-backup/restore', {
    command_key: requireProfileBackupCommandKey(commandKey),
    bundle_ref: requireProfileBackupRef(bundleRef),
    target_name: requireProfileRestoreTargetName(targetName),
  }, { timeoutMs: PROFILE_BACKUP_COMMAND_TIMEOUT_MS });
}

export async function openProfileBackupTarget(commandKey, targetName) {
  return post('/api/profile-backup/open-target', {
    command_key: requireProfileBackupCommandKey(commandKey),
    target_name: requireProfileRestoreTargetName(targetName),
  }, { timeoutMs: PROFILE_BACKUP_COMMAND_TIMEOUT_MS });
}

export async function completeProfileBackupRestore(commandKey, bundleRef) {
  return post('/api/profile-backup/complete', {
    command_key: requireProfileBackupCommandKey(commandKey),
    bundle_ref: requireProfileBackupRef(bundleRef),
  }, { timeoutMs: PROFILE_BACKUP_COMMAND_TIMEOUT_MS });
}

export async function readProfileRestoreStatus() {
  return get('/api/workbench', { timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS });
}

export async function readProfileBackupTargetStatus(targetName) {
  const name = requireProfileRestoreTargetName(targetName);
  return get(`/api/profile-backup/target-status?target_name=${encodeURIComponent(name)}`, {
    timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS,
  });
}

export async function readProfileBackupFinanceArchive() {
  return post('/api/workbench/finance_archive_page', { limit: 1 }, {
    timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS,
  });
}

export async function adoptProfileBackup(commandKey, bundleRef) {
  return post('/api/profile-backup/adopt', {
    command_key: requireProfileBackupCommandKey(commandKey),
    bundle_ref: requireProfileBackupRef(bundleRef),
  }, { timeoutMs: PROFILE_BACKUP_CHECK_TIMEOUT_MS });
}

export function newCommandKey() {
  return crypto.randomUUID?.() || `aqn-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export async function fetchWorkbench() {
  return get('/api/workbench');
}

export async function importSnapshot(documentText, cutoff) {
  return post('/api/workbench/import', {
    document: documentText,
    cutoff,
  });
}

export async function captureFreeSnapshot(begin, end, commandKey) {
  return post('/api/workbench/capture_free_snapshot', {
    command_key: commandKey,
    begin,
    end,
  });
}

export async function research(payload, commandKey) {
  return post('/api/workbench/research', { command_key: commandKey, ...payload });
}

export async function initializeAccount(initialCash, commandKey) {
  return post('/api/workbench/initialize_account', {
    command_key: commandKey,
    initial_cash: initialCash,
  });
}

export async function configureAccount(configuration, commandKey) {
  return post('/api/workbench/configure_account', {
    command_key: commandKey,
    configuration,
  });
}

// The derivation action accepts exactly {"minimal": {...}} and nothing else:
// it is read-only and creates no command identity, so unlike every mutating
// action above it must not carry a command_key.  The returned configuration
// is not saved here; the caller still confirms through configureAccount.
export async function deriveAccountConfiguration(minimal) {
  return post('/api/workbench/derive_account_configuration', { minimal });
}

// The daily derivation action accepts exactly {"minimal": {...}} and nothing
// else: it is read-only and creates no command identity, so unlike every
// mutating action above it must not carry a command_key.  Its DERIVED receipt
// keeps the same configuration/provenance shape as the derivation above; it is
// not saved here, and the caller still confirms through configureAccount.
export async function deriveDailyAccountConfiguration(minimal) {
  return post('/api/workbench/derive_daily_account_configuration', { minimal });
}

export async function deriveConfig6AccountConfiguration(choices, commandKey) {
  const listingMonths = choices?.minimum_listing_calendar_months;
  if (!isMinimumListingCalendarMonths(listingMonths)) {
    const error = new Error('ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID');
    error.code = 'ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID';
    throw error;
  }
  return post('/api/workbench/derive_config6_account_configuration', {
    schema: 'AQN-PAPER-CONFIG6-DERIVATION-REQUEST/2',
    command_key: commandKey,
    choices,
  }, { preserveCommandKey: true });
}

export async function configureConfig6Account(derivationRef, commandKey) {
  return post('/api/workbench/configure_account', {
    schema: 'AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1',
    command_key: commandKey,
    derivation_ref: derivationRef,
  }, { preserveCommandKey: true });
}

export async function assembleAccount(commandKey) {
  return post('/api/workbench/assemble_account', { command_key: commandKey });
}

export async function reassembleAccount(commandKey) {
  return post('/api/workbench/reassemble_account', { command_key: commandKey });
}

export async function openPaperApplication(commandKey) {
  return post('/api/workbench/open_paper_application', { command_key: commandKey });
}

export async function preparePaperApplication(commandKey) {
  return post('/api/workbench/prepare_paper_application', { command_key: commandKey });
}

// Alphabetical field order is the Bootstrap canonical JSON identity order.
const PAPER_START_IDENTITY_FIELDS = [
  'account_id', 'assembly_digest', 'configuration_digest', 'profile_binding_sha256', 'schema',
];
const PAPER_START_REVIEW_KEY = /^terminal:start:reviewed:[0-9a-f]{64}:[0-9a-f]{32}$/;

export function paperStartReviewIdentity(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)
      || Object.keys(value).length !== PAPER_START_IDENTITY_FIELDS.length
      || !PAPER_START_IDENTITY_FIELDS.every((key) => Object.hasOwn(value, key))
      || value.schema !== 'AQN-PAPER-CURRENT-PROFILE-IDENTITY/1'
      || typeof value.account_id !== 'string' || !/^paper-account-[0-9a-f]{32}$/.test(value.account_id)
      || !PAPER_START_IDENTITY_FIELDS.slice(1, 4).every((key) =>
        typeof value[key] === 'string' && /^[0-9a-f]{64}$/.test(value[key]))) return null;
  return Object.freeze(Object.fromEntries(PAPER_START_IDENTITY_FIELDS.map((key) => [key, value[key]])));
}

export async function createReviewedPaperStartKey(reviewedIdentity) {
  const identity = paperStartReviewIdentity(reviewedIdentity);
  const crypto = globalThis.crypto;
  if (!identity || !crypto?.subtle?.digest || !crypto?.getRandomValues) {
    throw new Error('PAPER_START_REVIEW_KEY_UNAVAILABLE');
  }
  const hex = (bytes) => Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify(identity)));
  const nonce = crypto.getRandomValues(new Uint8Array(16));
  return `terminal:start:reviewed:${hex(new Uint8Array(digest))}:${hex(nonce)}`;
}

export async function startPaperApplication(commandKey, reviewedIdentity = undefined) {
  const route = '/api/workbench/start_paper_application';
  if (reviewedIdentity === undefined) return post(route, { command_key: commandKey });
  const identity = paperStartReviewIdentity(reviewedIdentity);
  if (!identity || typeof commandKey !== 'string' || !PAPER_START_REVIEW_KEY.test(commandKey)) {
    throw new Error('PAPER_START_REVIEW_REQUEST_INVALID');
  }
  // Retrying this deliberate click must send the exact key and reviewed body.
  return post(route, { command_key: commandKey, reviewed_identity: identity }, { preserveCommandKey: true });
}

export async function control(action, commandKey) {
  return post(`/api/workbench/${action}`, { command_key: commandKey });
}

const PAPER_USER_UAT_TASK_IDS = new Set([
  'START', 'EXPLAIN_ROUND', 'VIEW_ORDERS', 'PAUSE_OR_EMERGENCY', 'RESUME', 'REVIEW',
]);
const PAPER_USER_UAT_OUTCOMES = new Set(['COMPLETED', 'BLOCKED', 'NEEDS_GUIDANCE']);

function userUatTaskId(value) {
  if (!PAPER_USER_UAT_TASK_IDS.has(value)) {
    const error = new Error('PAPER_USER_UAT_TASK_INVALID');
    error.code = 'PAPER_USER_UAT_TASK_INVALID';
    throw error;
  }
  return value;
}

// These explicit POSTs use the existing Workbench Host/Origin/CSRF boundary.
// None of them accepts client supplied account, candidate, identity, digest,
// receipt reference, or attempt id. The server issues and resolves evidence
// selection tokens against the original account/session owners.
export async function inspectPaperUserUatCandidate() {
  return post('/api/workbench/user_uat_candidate_inspect', {
    schema: 'AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1',
  });
}

export async function paperUserUatEvidenceOptions(taskId) {
  return post('/api/workbench/user_uat_evidence_options', {
    schema: 'AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1',
    task_id: userUatTaskId(taskId),
  });
}

export async function confirmPaperUserUatTask({ taskId, outcome, userNote = '', evidenceToken } = {}) {
  userUatTaskId(taskId);
  if (!PAPER_USER_UAT_OUTCOMES.has(outcome)) {
    const error = new Error('PAPER_USER_UAT_OUTCOME_INVALID');
    error.code = 'PAPER_USER_UAT_OUTCOME_INVALID';
    throw error;
  }
  if (typeof userNote !== 'string' || Array.from(userNote).length > 500
      || /[\u0000-\u001f\u007f-\u009f]/u.test(userNote)) {
    const error = new Error('PAPER_USER_UAT_NOTE_INVALID');
    error.code = 'PAPER_USER_UAT_NOTE_INVALID';
    throw error;
  }
  if (outcome !== 'COMPLETED' && !userNote.trim()) {
    const error = new Error('PAPER_USER_UAT_NOTE_REQUIRED');
    error.code = 'PAPER_USER_UAT_NOTE_REQUIRED';
    throw error;
  }
  if (typeof evidenceToken !== 'string' || evidenceToken.length < 16 || evidenceToken.length > 2048
      || !/^[A-Za-z0-9_-]+$/u.test(evidenceToken)) {
    const error = new Error('PAPER_USER_UAT_EVIDENCE_TOKEN_INVALID');
    error.code = 'PAPER_USER_UAT_EVIDENCE_TOKEN_INVALID';
    throw error;
  }
  return post('/api/workbench/user_uat_confirm_task', {
    schema: 'AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1',
    task_id: taskId,
    outcome,
    user_note: userNote,
    evidence_token: evidenceToken,
  });
}

export async function readPaperUserUatRecords() {
  return post('/api/workbench/user_uat_read_records', {
    schema: 'AQN-PAPER-USER-UAT-READ-REQUEST/1',
  });
}

export async function requestPaperUserUatFinalAcceptance(acceptanceToken) {
  if (typeof acceptanceToken !== 'string' || acceptanceToken.length < 16
      || acceptanceToken.length > 2048 || !/^[A-Za-z0-9_-]+$/u.test(acceptanceToken)) {
    const error = new Error('PAPER_USER_UAT_FINAL_TOKEN_INVALID');
    error.code = 'PAPER_USER_UAT_FINAL_TOKEN_INVALID';
    throw error;
  }
  return post('/api/workbench/user_uat_final_acceptance', {
    schema: 'AQN-PAPER-USER-UAT-FINAL-REQUEST/1',
    decision: 'ACCEPT',
    acceptance_token: acceptanceToken,
  });
}

export async function bindExecutionPolicy(commandKey) {
  return post('/api/workbench/bind_execution_policy', { command_key: commandKey });
}

const MANUAL_PREVIEW_REQUEST_SCHEMA = 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1';
const MANUAL_PREVIEW_RESPONSE_SCHEMA = 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1';
const MANUAL_CONFIRM_REQUEST_SCHEMA = 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1';
const MANUAL_CONFIRM_RESPONSE_SCHEMA = 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1';

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export const PAPER_PRESET_STRATEGY_SWITCH_CHOICES = Object.freeze([
  'KEEP_OLD_ORDERS',
  'CANCEL_PENDING_OLD_ORDERS',
]);

const PAPER_PRESET_STRATEGY_SWITCH_SNAPSHOT_SCHEMA = 'AQN-PAPER-STRATEGY-SWITCH-SNAPSHOT/1';
const STRATEGY_SWITCH_DIGEST = /^[a-f0-9]{64}$/i;

// Strategy activation can request an old-order disposition only when the
// original Paper owner supplied the complete, account-bound review snapshot.
// Missing snapshot data stays unavailable; the UI must never invent empty
// positions or order rows to make a switch appear confirmable.
export function paperPresetStrategySwitchReview(preview) {
  if (!isRecord(preview)) {
    return { available: false, reason: 'PAPER_STRATEGY_SWITCH_PREVIEW_INVALID' };
  }
  const snapshot = preview.strategy_switch_snapshot;
  const choices = preview.old_order_disposition_options;
  if (snapshot == null && choices == null) {
    return { available: false, reason: 'PAPER_STRATEGY_SWITCH_PREVIEW_NOT_PROVIDED' };
  }
  const validSnapshot = isRecord(snapshot)
    && snapshot.schema_id === PAPER_PRESET_STRATEGY_SWITCH_SNAPSHOT_SCHEMA
    && typeof snapshot.account_id === 'string' && snapshot.account_id.trim().length > 0
    && typeof snapshot.current_strategy_version === 'string' && snapshot.current_strategy_version.trim().length > 0
    && Number.isSafeInteger(snapshot.ledger_version) && snapshot.ledger_version >= 0
    && typeof snapshot.old_order_snapshot_digest === 'string'
    && STRATEGY_SWITCH_DIGEST.test(snapshot.old_order_snapshot_digest)
    && typeof snapshot.positions_digest === 'string'
    && STRATEGY_SWITCH_DIGEST.test(snapshot.positions_digest)
    && Array.isArray(snapshot.old_orders)
    && snapshot.old_orders.every((item) => isRecord(item)
      && typeof item.order_id === 'string' && item.order_id.length > 0 && isRecord(item.order))
    && Array.isArray(snapshot.positions) && snapshot.positions.every(isRecord)
    && snapshot.broker_capability === false && snapshot.live_capability === false;
  const validChoices = Array.isArray(choices)
    && choices.length === PAPER_PRESET_STRATEGY_SWITCH_CHOICES.length
    && new Set(choices).size === choices.length
    && PAPER_PRESET_STRATEGY_SWITCH_CHOICES.every((choice) => choices.includes(choice));
  const presetAccountId = isRecord(preview.preset) ? preview.preset.account_id : null;
  const validPreviewBinding = preview.state === 'PREVIEW_AVAILABLE'
    && typeof preview.preview_ref === 'string' && preview.preview_ref.length >= 32
    && Number.isSafeInteger(preview.expires_in_seconds) && preview.expires_in_seconds > 0
    && (presetAccountId == null || (typeof presetAccountId === 'string'
      && presetAccountId === snapshot?.account_id));
  if (!validSnapshot || !validChoices || !validPreviewBinding) {
    return { available: false, reason: 'PAPER_STRATEGY_SWITCH_PREVIEW_INVALID' };
  }
  return { available: true, snapshot, choices: [...choices] };
}

export function createManualOrderPreviewRequest(ledger, operation, terms) {
  if (!['SUBMIT', 'CANCEL', 'REPLACE', 'CLOSE_AVAILABLE'].includes(operation)) throw new Error('订单操作类型无效。');
  const accountId = ledger?.account_id;
  const ledgerVersion = Number(ledger?.version);
  if (typeof accountId !== 'string' || !accountId || !Number.isSafeInteger(ledgerVersion) || ledgerVersion < 0) {
    throw new Error('当前账户或账本版本不可用，无法请求服务端预览。');
  }

  const request = {
    schema: MANUAL_PREVIEW_REQUEST_SCHEMA,
    operation,
    account_id: accountId,
    expected_ledger_version: ledgerVersion,
  };
  if (operation === 'SUBMIT') {
    if (!terms || typeof terms.instrument_id !== 'string' || !terms.instrument_id
        || !['BUY', 'SELL'].includes(terms.side) || !Number.isSafeInteger(terms.quantity) || terms.quantity <= 0) {
      throw new Error('手动订单条款无效。');
    }
    Object.assign(request, {
      instrument_id: terms.instrument_id,
      side: terms.side,
      quantity: terms.quantity,
    });
    if (terms.limit_price != null && String(terms.limit_price).trim()) request.limit_price = terms.limit_price;
    if (terms.phase_id) request.phase_id = terms.phase_id;
  } else if (operation === 'CANCEL') {
    if (typeof terms?.order_id !== 'string' || !terms.order_id) throw new Error('缺少订单号。');
    request.order_id = terms.order_id;
  } else if (operation === 'REPLACE') {
    if (typeof terms?.order_id !== 'string' || !terms.order_id
        || !Number.isSafeInteger(terms.quantity) || terms.quantity <= 0) {
      throw new Error('改单条款无效。');
    }
    request.order_id = terms.order_id;
    request.quantity = terms.quantity;
    if (terms.limit_price != null && String(terms.limit_price).trim()) request.limit_price = terms.limit_price;
  }
  return request;
}

function decimalIdentity(value) {
  if (typeof value !== 'string' || !/^\d+(?:\.\d+)?$/.test(value)) return null;
  const [integer, fraction = ''] = value.split('.');
  return `${integer.replace(/^0+(?=\d)/, '')}.${fraction.replace(/0+$/, '')}`;
}

function validQuantity(value) {
  return Number.isSafeInteger(value) && value >= 0;
}

function validFee(value) {
  return value === null || decimalIdentity(value) !== null;
}

function validFeeLines(value) {
  return Array.isArray(value) && value.every(line => isRecord(line)
    && typeof line.name === 'string' && line.name && Object.hasOwn(line, 'amount') && validFee(line.amount));
}

function validateOperationPreview(response, request) {
  const terms = response.proposed_terms;
  const impact = response.impact;
  if (request.operation === 'REPLACE') {
    const original = response.original_terms;
    const quantities = impact.order_quantities;
    const old = quantities?.original_order;
    const before = old?.before_confirm;
    if (!isRecord(original) || typeof original.instrument_id !== 'string' || !original.instrument_id
        || !['BUY', 'SELL'].includes(original.side) || original.instrument_id !== terms.instrument_id || original.side !== terms.side
        || old?.order_id !== request.order_id || !isRecord(before)
        || ['total_quantity', 'filled_quantity', 'remaining_quantity', 'cancelled_quantity'].some(key => !validQuantity(before[key]))
        || before.total_quantity !== before.filled_quantity + before.remaining_quantity + before.cancelled_quantity
        || old.remaining_quantity_cancelled_on_confirm !== before.remaining_quantity
        || quantities?.new_order_after_acceptance?.total_quantity !== request.quantity
        || terms.quantity !== request.quantity
        || (request.limit_price != null && (decimalIdentity(request.limit_price) === null
          || decimalIdentity(request.limit_price) !== decimalIdentity(terms.limit_price)))) {
      throw new Error('改单预览与原订单、新单数量或限价不一致；不得确认。');
    }
  }
  if (request.operation === 'CLOSE_AVAILABLE') {
    if (terms.action !== 'CLOSE_AVAILABLE' || !Array.isArray(terms.items) || !Array.isArray(impact.items)
        || !Object.hasOwn(impact, 'estimated_fee_total') || !validFee(impact.estimated_fee_total)
        || impact.items.some(item => !isRecord(item) || typeof item.instrument_id !== 'string' || !item.instrument_id
          || ['held_quantity', 'sellable_quantity', 'reserved_quantity', 'planned_quantity', 'unavailable_quantity'].some(key => !validQuantity(item[key]))
          || !Object.hasOwn(item, 'estimated_fee_total') || !validFee(item.estimated_fee_total)
          || !validFeeLines(item.estimated_fee_lines) || !Array.isArray(item.reasons) || item.reasons.some(reason => typeof reason !== 'string')
          || !Array.isArray(item.children) || item.children.some(child => !isRecord(child)
            || !validQuantity(child.quantity) || child.quantity <= 0 || decimalIdentity(child.limit_price) === null
            || decimalIdentity(child.limit_price) === '0.' || !isRecord(child.impact)
            || !Object.hasOwn(child.impact, 'estimated_fee_total') || !validFee(child.impact.estimated_fee_total)
            || !validFeeLines(child.impact.estimated_fee_lines))
          || item.children.reduce((total, child) => total + child.quantity, 0) !== item.planned_quantity)
        || new Set(impact.items.map(item => item.instrument_id)).size !== impact.items.length
        || new Set(terms.items.map(item => item?.instrument_id)).size !== terms.items.length
        || terms.items.length !== impact.items.length
        || terms.items.some(item => !isRecord(item) || !validQuantity(item.quantity)
          || (item.quantity > 0 ? decimalIdentity(item.limit_price) === null || decimalIdentity(item.limit_price) === '0.'
            : item.limit_price !== null && decimalIdentity(item.limit_price) === null)
          || !impact.items.some(affected => affected.instrument_id === item.instrument_id && affected.planned_quantity === item.quantity
            && affected.children.every(child => decimalIdentity(child.limit_price) === decimalIdentity(item.limit_price))))) {
      throw new Error('清仓预览缺少完整、对应的冻结清单或费用；不得确认。');
    }
  }
}

export function createManualOrderConfirmRequest(preview, commandKey) {
  if (!commandKey || !preview) throw new Error('服务端订单预览不可用。');
  return {
    schema: MANUAL_CONFIRM_REQUEST_SCHEMA,
    command_key: commandKey,
    preview_id: preview.preview_id,
    preview_digest: preview.preview_digest,
    expected_account_id: preview.account_id,
    expected_ledger_version: preview.ledger_version,
  };
}

export function validateManualOrderPreview(response, request) {
  if (!isRecord(response) || response.schema !== MANUAL_PREVIEW_RESPONSE_SCHEMA
      || !['PREVIEW_READY', 'NOT_READY', 'STALE', 'EXPIRED', 'INVALIDATED', 'REJECTED', 'UNKNOWN'].includes(response.status)) {
    throw new Error('服务端订单预览返回了无法识别的结果。');
  }
  if (response.status !== 'PREVIEW_READY') return response;
  const required = ['preview_id', 'preview_digest', 'account_id', 'ledger_version', 'operation',
    'original_terms', 'proposed_terms', 'impact', 'evidence', 'expires_at', 'confirmable'];
  if (required.some((field) => !Object.hasOwn(response, field))
      || typeof response.preview_id !== 'string' || !response.preview_id
      || typeof response.preview_digest !== 'string' || !response.preview_digest
      || response.account_id !== request.account_id
      || response.ledger_version !== request.expected_ledger_version
      || response.operation !== request.operation
      || !isRecord(response.proposed_terms) || !isRecord(response.impact) || !isRecord(response.evidence)
      || response.impact.impact_contract_id !== 'AQN-PAPER-MANUAL-ORDER-IMPACT/1'
      || response.evidence.schema !== 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1'
      || typeof response.expires_at !== 'string' || !response.expires_at
      || response.confirmable !== true) {
    throw new Error('服务端预览缺少可核对的原 owner 影响、证据或当前账户绑定；不得确认。');
  }
  validateOperationPreview(response, request);
  return response;
}

export function validateCloseAvailableResult(receipt, commandKey) {
  if (!isRecord(receipt) || receipt.schema !== 'AQN-CLOSE-AVAILABLE-RESULT/1'
      || receipt.command_key !== commandKey || !['SUBMITTED', 'PARTIAL', 'NO_AVAILABLE', 'RECOVERY_REQUIRED'].includes(receipt.status)
      || receipt.account_scope !== 'PAPER_CASH_SPOT_ONLY' || receipt.receipt_state_meaning !== 'ACCEPTED_IS_NOT_FILLED'
      || !['RECOVERY_REQUIRED', 'AWAITING_FILLS', 'ORDERS_TERMINAL', 'NO_ORDERS_SUBMITTED'].includes(receipt.completion_state)
      || !Array.isArray(receipt.items) || receipt.items.some(item => !isRecord(item)
        || typeof item.instrument_id !== 'string' || !item.instrument_id
        || ['initial_held_quantity', 'initial_sellable_quantity', 'initial_reserved_quantity', 'planned_quantity',
          'submitted_quantity', 'accepted_receipt_quantity', 'pending_fill_quantity', 'filled_quantity',
          'terminal_without_fill_quantity', 'residual_quantity', 'current_position_quantity'].some(key => !validQuantity(item[key]))
        || item.residual_scope !== 'INITIAL_BATCH_UNSUBMITTED'
        || !Array.isArray(item.residual_reasons) || item.residual_reasons.some(reason => typeof reason !== 'string')
        || !Array.isArray(item.receipts) || !Array.isArray(item.order_states))) {
    throw new Error('清仓回执与原确认请求不匹配，结果仍待核对。');
  }
  return receipt;
}

export function validateManualOrderConfirm(response, request, operation) {
  if (!isRecord(response) || response.schema !== MANUAL_CONFIRM_RESPONSE_SCHEMA
      || !['ACCEPTED', 'CANCELLED', 'REPLACED', 'SUBMITTED', 'PARTIAL', 'NO_AVAILABLE', 'RECOVERY_REQUIRED', 'REJECTED', 'STALE', 'EXPIRED', 'INVALIDATED', 'NOT_READY', 'UNKNOWN'].includes(response.status)) {
    throw new Error('服务端订单确认返回了无法识别的结果。');
  }
  if (response.preview_id !== request.preview_id || response.account_id !== request.expected_account_id
      || response.operation !== operation || !Number.isSafeInteger(response.ledger_version) || response.ledger_version < 0) {
    throw new Error('服务端确认回执与已显示的预览不匹配。');
  }
  const expectedSuccess = { SUBMIT: 'ACCEPTED', CANCEL: 'CANCELLED', REPLACE: 'REPLACED' }[operation];
  if (operation === 'CLOSE_AVAILABLE') {
    const receiptStates = ['SUBMITTED', 'PARTIAL', 'NO_AVAILABLE', 'RECOVERY_REQUIRED'];
    const receipt = response.operation_receipt;
    if (['retry_same_confirmation', 'requires_new_preview'].some(key => Object.hasOwn(response, key) && typeof response[key] !== 'boolean')) {
      throw new Error('清仓恢复状态无法核对。');
    }
    if (receiptStates.includes(response.status)) {
      validateCloseAvailableResult(receipt, request.command_key);
      if (receipt.status !== response.status || (Object.hasOwn(receipt, 'account_id') && receipt.account_id !== request.expected_account_id)) {
        throw new Error('清仓回执与原确认请求不匹配，结果仍待核对。');
      }
    } else if (!['REJECTED', 'STALE', 'EXPIRED', 'INVALIDATED', 'NOT_READY', 'UNKNOWN'].includes(response.status)
        || Object.hasOwn(response, 'operation_receipt')) {
      throw new Error('清仓确认返回了无法识别的结果。');
    }
    return response;
  }
  if (!expectedSuccess || (response.status !== expectedSuccess
      && !['REJECTED', 'STALE', 'EXPIRED', 'INVALIDATED', 'NOT_READY', 'UNKNOWN'].includes(response.status))) {
    throw new Error('服务端确认回执与订单操作类型不匹配。');
  }
  if (response.status === expectedSuccess
      && (!Object.hasOwn(response, 'operation_receipt') || response.operation_receipt == null)) {
    throw new Error('服务端确认缺少原订单所有者回执。');
  }
  if (response.status !== expectedSuccess && Object.hasOwn(response, 'operation_receipt')) {
    throw new Error('服务端拒绝结果不应包含订单操作回执。');
  }
  return response;
}

export const MANUAL_ORDER_UNKNOWN_MESSAGE = '正在确认上次操作，重试不会新建订单。';

function ownerDisplayText(value, suffix = '') {
  if (value == null || value === '') return '未提供';
  if (typeof value !== 'string' && typeof value !== 'number') return '未提供';
  return `${String(value)}${suffix}`;
}

const MANUAL_DAILY_SCOPE_SCHEMA = 'AQN-PAPER-MANUAL-DAILY-SCOPE-BINDING/1';
const MANUAL_ORDER_PREVIEW_EVIDENCE_SCHEMA = 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1';
const DAILY_NEXT_OPEN_TIMING_POLICY_ID = 'NEXT_TRADING_DAY_DAILY_OPEN@1';

function isTradingDay(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00.000Z`);
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value;
}

function isTargetOpenTimestamp(value, targetDate) {
  const match = typeof value === 'string'
    ? /^(\d{4}-\d{2}-\d{2})T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?(Z|[+-](?:0\d|1\d|2[0-3]):[0-5]\d)$/.exec(value)
    : null;
  return Boolean(match && match[1] === targetDate && isTradingDay(match[1])
    && Date.parse(value) === Date.parse(`${targetDate}T09:30:00+08:00`));
}

function manualDailyPreviewRows(preview, proposed) {
  if (!['SUBMIT', 'REPLACE', 'CLOSE_AVAILABLE'].includes(preview?.operation)
      || proposed.timing_policy_id !== DAILY_NEXT_OPEN_TIMING_POLICY_ID) return [];

  const targetDate = isTradingDay(proposed.target_date) ? proposed.target_date : null;
  const evidence = isRecord(preview?.evidence)
    && preview.evidence.schema === MANUAL_ORDER_PREVIEW_EVIDENCE_SCHEMA
    ? preview.evidence : null;
  const scope = evidence?.daily_scope;
  const boundScope = isRecord(scope)
    && scope.schema === MANUAL_DAILY_SCOPE_SCHEMA
    && typeof preview.account_id === 'string' && preview.account_id.length > 0
    && Number.isSafeInteger(preview.ledger_version) && preview.ledger_version >= 0
    && scope.account_id === preview.account_id
    && scope.ledger_version === preview.ledger_version
    && scope.closing === false
    && isTradingDay(scope.reference_trading_day)
    && isTradingDay(scope.observation_trading_day);
  const unavailableScope = '未提供可核对的本次日线范围';
  const rows = [
    ['日线行情参考交易日', boundScope ? scope.reference_trading_day : unavailableScope],
    ['本次预览范围交易日', boundScope ? scope.observation_trading_day : unavailableScope],
    ['冻结目标交易日', targetDate || '未提供可核对的冻结目标日期'],
  ];
  if (targetDate && isTargetOpenTimestamp(proposed.market_session_end, targetDate)) {
    rows.push(['目标开盘时间', proposed.market_session_end]);
  }
  rows.push([
    '日线模拟方式',
    '次交易日开盘价保守模拟：限价允许时按目标日开盘价近似；确认流程等待目标日完整日线数据。',
  ]);
  return rows;
}

function manualOrderPreviewRows(preview) {
  if (preview?.operation === 'CLOSE_AVAILABLE') return closeAvailablePreviewRows(preview);
  const operation = { SUBMIT: '提交订单', CANCEL: '撤销订单', REPLACE: '替换订单' }[preview?.operation]
    || '订单操作';
  const proposed = isRecord(preview?.proposed_terms) ? preview.proposed_terms : {};
  const original = isRecord(preview?.original_terms) ? preview.original_terms : {};
  const terms = preview?.operation === 'CANCEL' ? original : proposed;
  const rawImpact = isRecord(preview?.impact) ? preview.impact : {};
  const impact = rawImpact.impact_contract_id === 'AQN-PAPER-MANUAL-ORDER-IMPACT/1' ? rawImpact : null;
  const cash = isRecord(impact?.cash) ? impact.cash : {};
  const reservation = isRecord(impact?.reservation_delta) ? impact.reservation_delta : {};
  const sellable = isRecord(impact?.sellable_quantity) ? impact.sellable_quantity : {};
  const feeHistory = isRecord(impact?.already_incurred_fees) ? impact.already_incurred_fees : {};
  const orderQuantities = isRecord(impact?.order_quantities) ? impact.order_quantities : {};
  const originalQuantities = isRecord(orderQuantities.original_order) ? orderQuantities.original_order : {};
  const originalBefore = isRecord(originalQuantities.before_confirm) ? originalQuantities.before_confirm : {};
  const newOrderQuantities = isRecord(orderQuantities.new_order_after_acceptance)
    ? orderQuantities.new_order_after_acceptance : {};
  const positionBefore = impact?.position_quantity_before ?? sellable.held;
  const sellableDay = proposed.target_date ?? original.target_date;
  const side = { BUY: '买入', SELL: '卖出' }[terms.side] || terms.side;
  const security = terms.instrument_name || terms.name || terms.instrument_id;
  const price = terms.limit_price ?? terms.price ?? terms.price_per_share;
  const impactPending = impact ? '未提供' : '暂未提供可核对的预览值';
  const impactValue = (value, suffix = '') => impact ? ownerDisplayText(value, suffix) : impactPending;
  const quantity = preview?.operation === 'CANCEL'
    ? originalQuantities.remaining_quantity_cancelled_on_confirm
    : (newOrderQuantities.total_quantity ?? terms.quantity);
  const phase = terms.execution_phase || terms.phase_id;
  const phaseLabel = {
    CONTINUOUS: '连续竞价（原路径）',
    OPEN_AUCTION: '开盘集合竞价',
    CLOSE_AUCTION: '收盘集合竞价',
    FIXED_PRICE_MATCH: '盘后固定价格',
  }[phase] || phase;
  const dailyRows = manualDailyPreviewRows(preview, proposed);
  const rows = [
    ['操作', operation],
    ['目标账户', ownerDisplayText(preview?.account_id)],
    ['账本版本', ownerDisplayText(preview?.ledger_version)],
    ['证券', ownerDisplayText(security)],
    ['方向', ownerDisplayText(side)],
    [preview?.operation === 'CANCEL' ? '本次撤销未成交数量' : '委托数量',
      preview?.operation === 'CANCEL' ? impactValue(quantity, ' 股') : ownerDisplayText(quantity, ' 股')],
    ['预览价格', ownerDisplayText(price, ' 元/股')],
    [preview?.operation === 'CANCEL' ? '本次操作预计费用' : '预计费用（按完整委托数量）',
      impactValue(impact?.estimated_fee_total, ' 元')],
    ['可用资金（预览前）', impactValue(cash.available_before, ' 元')],
    ['可用资金（预览后）', impactValue(cash.available_after_reservation_change, ' 元')],
    [preview?.operation === 'REPLACE' ? '原订单释放资金预留' : '释放资金预留',
      preview?.operation === 'SUBMIT' ? '不适用' : impactValue(reservation.cash_released, ' 元')],
    [preview?.operation === 'CANCEL' ? '替换后订单资金占用' : '新订单资金占用',
      preview?.operation === 'CANCEL' ? '不适用' : impactValue(cash.owner_resource_requirement, ' 元')],
    ['资金冻结变动（正数增加、负数释放）', impactValue(reservation.cash, ' 元')],
    ['账本持仓总量', impactValue(positionBefore, ' 股')],
    ['原 owner 按 T+1 可卖日核验的可卖总量', impactValue(sellable.total_sellable_shares, ' 股')],
    ['其他订单已冻结数量', impactValue(sellable.reserved_shares_before, ' 股')],
    ['本次订单的可卖日核验基准', ownerDisplayText(sellableDay)],
    [preview?.operation === 'SUBMIT' ? '释放股数' : '原订单释放股数',
      preview?.operation === 'SUBMIT' ? '不适用' : impactValue(reservation.shares_released, ' 股')],
    ['股数预留变动（正数增加、负数释放）', impactValue(reservation.shares, ' 股')],
    ['可卖持仓总量（未扣订单预留）', impactValue(sellable.total_sellable_shares, ' 股')],
    ['当前可卖数量', impactValue(sellable.available_to_sell_before, ' 股')],
    ['操作后可卖数量', impactValue(sellable.available_to_sell_after_reservation_change, ' 股')],
    ['预览有效期至', ownerDisplayText(preview?.expires_at)],
  ];
  rows.splice(3, 0, ...dailyRows);
  if (preview?.operation !== 'SUBMIT') {
    rows.push(['原订单号', ownerDisplayText(originalQuantities.order_id)]);
    rows.splice(9, 0, ['原订单已发生费用', impactValue(feeHistory.total, ' 元')]);
    rows.splice(10, 0, ['原订单当前剩余数量', impactValue(originalBefore.remaining_quantity, ' 股')]);
    if (preview.operation === 'REPLACE') {
      rows.splice(11, 0, ['原订单待撤未成交数量', impactValue(originalQuantities.remaining_quantity_cancelled_on_confirm, ' 股')]);
      rows.push(['原订单数量 / 限价', `${ownerDisplayText(original.quantity, ' 股')} / ${ownerDisplayText(original.limit_price, ' 元/股')}`]);
      rows.push(['原订单已成交数量（保留）', impactValue(originalBefore.filled_quantity, ' 股')]);
      rows.push(['替换新单数量 / 限价', `${ownerDisplayText(terms.quantity, ' 股')} / ${ownerDisplayText(price, ' 元/股')}`]);
      rows.push(['改单方式', '撤销原订单未成交部分，再提交上述数量的新委托；历史已成交保留，新单数量不含历史已成交。']);
    }
  }
  if (phaseLabel && !dailyRows.length) rows.splice(5, 0, ['交易阶段', ownerDisplayText(phaseLabel)]);
  return rows;
}

export const CLOSE_AVAILABLE_REASON_LABELS = Object.freeze({
  T1_NOT_SELLABLE: 'T+1 尚不可卖', RESERVED_BY_PENDING_SELL: '已被卖出委托冻结',
  MISSING_QUOTE: '缺少有效报价', QUOTE_OUTSIDE_POLICY: '报价超出策略范围',
  POLICY_REJECTED: '策略限制', INITIAL_LOTS_UNAVAILABLE: '原持仓已变化',
  INTRADAY_SESSION_CLOSED: '当前不在交易时段', MANUAL_ORDER_RESULT_UNKNOWN: '提交结果未知，须重试原确认',
});

function closeAvailablePreviewRows(preview) {
  const impact = preview?.impact || {};
  const proposed = isRecord(preview?.proposed_terms) ? preview.proposed_terms : {};
  const planned = Array.isArray(proposed.items) ? proposed.items.filter(isRecord) : [];
  const items = Array.isArray(impact.items) ? impact.items.filter(isRecord) : [];
  const rows = [
    ['操作', '清仓：仅本次冻结清单中的可卖持仓'],
    ['目标账户', ownerDisplayText(preview?.account_id)],
    ['账本版本', ownerDisplayText(preview?.ledger_version)],
    ...manualDailyPreviewRows(preview, proposed),
    ['计划委托预计费用合计', ownerDisplayText(impact.estimated_fee_total, ' 元')],
    ['处理范围', '确认后按下列清单提交卖出委托；受限、已冻结或缺报价部分保留。重试只恢复本次清单，不包含后续新增持仓。'],
    ['成交状态', '委托接受不等于成交；部分提交、未提交和未知结果会分别显示。'],
  ];
  for (const item of items) {
    const security = ownerDisplayText(item.instrument_id);
    const terms = planned.find(entry => entry.instrument_id === item.instrument_id);
    rows.push([`${security} · 持仓 / 可卖 / 已冻结`, `${ownerDisplayText(item.held_quantity, ' 股')} / ${ownerDisplayText(item.sellable_quantity, ' 股')} / ${ownerDisplayText(item.reserved_quantity, ' 股')}`]);
    rows.push([`${security} · 计划卖出 / 未纳入`, `${ownerDisplayText(item.planned_quantity, ' 股')} / ${ownerDisplayText(item.unavailable_quantity, ' 股')}`]);
    rows.push([`${security} · 限价 / 预计费用`, `${terms ? ownerDisplayText(terms.limit_price, ' 元/股') : '无拟提交委托'} / ${ownerDisplayText(item.estimated_fee_total, ' 元')}`]);
    rows.push([`${security} · 限制原因`, Array.isArray(item.reasons) && item.reasons.length ? item.reasons.map(reason => CLOSE_AVAILABLE_REASON_LABELS[reason] || reason).join('、') : '无已报告限制']);
    for (const [index, child] of (Array.isArray(item.children) ? item.children.filter(isRecord) : []).entries()) {
      rows.push([`${security} · 子委托 ${index + 1}`, `${ownerDisplayText(child.quantity, ' 股')} · 限价 ${ownerDisplayText(child.limit_price, ' 元/股')} · 预计费用 ${ownerDisplayText(child.impact?.estimated_fee_total, ' 元')}`]);
      for (const fee of Array.isArray(child.impact?.estimated_fee_lines) ? child.impact.estimated_fee_lines.filter(isRecord) : []) {
        rows.push([`${security} · 子委托 ${index + 1} ${ownerDisplayText(fee.name)}`, ownerDisplayText(fee.amount, ' 元')]);
      }
    }
    for (const fee of Array.isArray(item.estimated_fee_lines) ? item.estimated_fee_lines.filter(isRecord) : []) {
      rows.push([`${security} · ${ownerDisplayText(fee.name)}`, ownerDisplayText(fee.amount, ' 元')]);
    }
  }
  if (!items.length) rows.push(['冻结清单', Array.isArray(impact.items) ? '本次没有可处理持仓。' : '未提供可核对清单。']);
  rows.push(['预览有效期至', ownerDisplayText(preview?.expires_at)]);
  return rows;
}

export function manualOrderPreviewSummaryText(preview) {
  const rows = manualOrderPreviewRows(preview);
  return [
    '本次 Paper 操作预览：',
    ...rows.map(([label, value]) => `${label}：${value}`),
  ].join('\n');
}

export function manualOrderPreviewConfirmationText(preview) {
  return `${manualOrderPreviewSummaryText(preview)}\n确认后才会提交；预览失效时需要重新查看并确认。`;
}

export function requestManualOrderPreviewConfirmation(preview, commandKey) {
  const fallback = () => {
    if (['REPLACE', 'CLOSE_AVAILABLE'].includes(preview?.operation)) {
      throw new Error('当前窗口无法显示完整影响预览，未发送确认；请重新打开工作台后重试。');
    }
    return window.confirm(manualOrderPreviewConfirmationText(preview));
  };
  if (typeof document === 'undefined' || typeof document.createElement !== 'function'
      || !document.body) return Promise.resolve(fallback());

  const dialog = document.createElement('dialog');
  if (typeof dialog.showModal !== 'function' || typeof dialog.close !== 'function') {
    return Promise.resolve(fallback());
  }
  dialog.className = 'modal manual-order-preview-dialog';
  dialog.setAttribute('aria-labelledby', 'manual-order-preview-title');
  dialog.style.cssText = 'width:min(720px,calc(100vw - 32px));max-width:720px;max-height:90vh;overflow:auto;padding:0;color:var(--color-ink);';

  const title = document.createElement('h2');
  title.id = 'manual-order-preview-title';
  title.className = 'modal-title';
  title.textContent = '确认 Paper 操作';
  const body = document.createElement('div');
  body.className = 'modal-body';
  const intro = document.createElement('p');
  intro.textContent = '请核对以下预览内容。确认后才会提交；预览失效时需要重新查看并确认。';
  body.appendChild(intro);

  const rows = document.createElement('dl');
  rows.style.cssText = 'display:grid;grid-template-columns:minmax(9rem,1fr) minmax(10rem,2fr);gap:8px 16px;margin:16px 0;';
  for (const [label, value] of manualOrderPreviewRows(preview)) {
    const term = document.createElement('dt');
    term.textContent = label;
    const description = document.createElement('dd');
    description.textContent = value;
    description.style.cssText = 'margin:0;overflow-wrap:anywhere;font-weight:600;';
    rows.append(term, description);
  }
  body.appendChild(rows);

  const details = document.createElement('details');
  const summary = document.createElement('summary');
  summary.textContent = '技术诊断（可选）';
  const diagnostic = document.createElement('pre');
  diagnostic.style.cssText = 'white-space:pre-wrap;overflow-wrap:anywhere;max-height:18rem;overflow:auto;';
  const diagnosticPayload = {
    command_key: commandKey ?? null,
    preview_id: preview?.preview_id ?? null,
    preview_digest: preview?.preview_digest ?? null,
    account_id: preview?.account_id ?? null,
    ledger_version: preview?.ledger_version ?? null,
    operation: preview?.operation ?? null,
    original_terms: preview?.original_terms ?? null,
    proposed_terms: preview?.proposed_terms ?? null,
    impact: preview?.impact ?? null,
    evidence: preview?.evidence ?? null,
    expires_at: preview?.expires_at ?? null,
  };
  try { diagnostic.textContent = JSON.stringify(diagnosticPayload, null, 2); }
  catch { diagnostic.textContent = '诊断信息暂不可用。'; }
  details.append(summary, diagnostic);
  body.appendChild(details);

  const actions = document.createElement('div');
  actions.className = 'modal-actions';
  const cancel = document.createElement('button');
  cancel.type = 'button';
  cancel.className = 'btn';
  cancel.textContent = '返回修改';
  const confirm = document.createElement('button');
  confirm.type = 'button';
  confirm.className = 'btn btn-primary';
  confirm.textContent = '确认此操作';
  actions.append(cancel, confirm);
  dialog.append(title, body, actions);

  return new Promise((resolve) => {
    let settled = false;
    const previousFocus = document.activeElement;
    const finish = (accepted) => {
      if (settled) return;
      settled = true;
      if (dialog.open) dialog.close(accepted ? 'confirm' : 'cancel');
      dialog.remove();
      if (previousFocus?.isConnected && typeof previousFocus.focus === 'function') previousFocus.focus();
      resolve(accepted);
    };
    cancel.addEventListener('click', () => finish(false));
    confirm.addEventListener('click', () => finish(true));
    dialog.addEventListener('cancel', (event) => {
      event.preventDefault();
      finish(false);
    });
    dialog.addEventListener('close', () => finish(dialog.returnValue === 'confirm'));
    document.body.appendChild(dialog);
    dialog.showModal();
    confirm.focus();
  });
}

export async function previewManualOrder(payload, { timeoutMs } = {}) {
  return post('/api/workbench/manual_order/preview', payload, { preserveCommandKey: true, timeoutMs });
}

export async function confirmManualOrderPreview(payload, { timeoutMs } = {}) {
  return post('/api/workbench/manual_order/confirm', payload, { preserveCommandKey: true, timeoutMs });
}

export const MANUAL_CONFIRM_LOOKUP_UNKNOWN_MESSAGE = '原确认结果仍未知；可手动查询原持久回执，查询不会重发订单。';

export function validateManualOrderConfirmationLookup(response, request, operation) {
  if (!isRecord(response) || response.schema !== 'AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1'
    || !['RESOLVED','UNKNOWN'].includes(response.status) || response.read_only !== true
    || response.account_id !== request.expected_account_id || response.command_key !== request.command_key
    || response.preview_id !== request.preview_id || response.preview_digest !== request.preview_digest
    || response.expected_ledger_version !== request.expected_ledger_version
    || !(response.error_code === null || (typeof response.error_code === 'string' && /^[A-Z0-9_]{1,128}$/.test(response.error_code)))) {
    throw new Error('MANUAL_CONFIRM_LOOKUP_IDENTITY_UNVERIFIED');
  }
  if (response.status === 'UNKNOWN') {
    if (response.result !== null) throw new Error('MANUAL_CONFIRM_LOOKUP_IDENTITY_UNVERIFIED');
    return response;
  }
  if (response.error_code !== null || !isRecord(response.result) || response.result.status === 'UNKNOWN') {
    throw new Error('MANUAL_CONFIRM_LOOKUP_IDENTITY_UNVERIFIED');
  }
  validateManualOrderConfirm(response.result,request,operation);
  return response;
}

export function createManualConfirmationDirectoryRequest(accountId, cursor = null) {
  if (typeof accountId !== 'string' || !accountId.trim()) throw new Error('当前账户身份未确认。');
  if (cursor !== null && (typeof cursor !== 'string' || !cursor)) throw new Error('原目录游标不可用，请手动重新发现。');
  return {expected_account_id:accountId,limit:20,include_saved_previews:true,...(cursor === null ? {} : {cursor})};
}

export function validateManualConfirmationDirectory(response, request, previousPage = null) {
  const fail = () => { throw new Error('MANUAL_CONFIRMATION_DIRECTORY_IDENTITY_UNVERIFIED'); };
  const text = value => typeof value === 'string' && value.length > 0 && value.length <= 256;
  const operations = ['SUBMIT','CANCEL','REPLACE','CLOSE_AVAILABLE'];
  const code = value => typeof value === 'string' && /^[A-Z0-9_]{1,128}$/.test(value);
  const cut = response?.through;
  const withPreviews = request.include_saved_previews === true;
  if (Object.hasOwn(request,'include_saved_previews') && typeof request.include_saved_previews !== 'boolean') fail();
  if (!isRecord(response) || response.schema !== 'AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1'
      || response.account_id !== request.expected_account_id || !text(response.session_id)
      || response.read_only !== true || response.order !== 'SEQUENCE_DESC'
      || response.evidence_scope !== (withPreviews ? 'PERSISTED_CONFIRMATION_AND_PREVIEW_PLANS_ONLY' : 'PERSISTED_CONFIRMATION_PLANS_ONLY')
      || (withPreviews ? response.include_saved_previews !== true || response.undiscoverable_scope !== 'REQUEST_WITHOUT_PERSISTED_PREVIEW'
          : Object.hasOwn(response,'include_saved_previews') && response.include_saved_previews !== false)
      || response.absence_meaning !== 'NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION'
      || response.integrity_scope !== 'BOUNDED_REVERSE_JOB_CHAIN_NOT_FULL_HISTORY_AUDIT'
      || response.record_status_meaning !== 'VALID_IS_LOCATOR_NOT_EXECUTION_PROOF'
      || !Array.isArray(response.coverage_operations) || response.coverage_operations.length !== 4
      || !operations.every(operation => response.coverage_operations.includes(operation))
      || !isRecord(cut) || !Number.isSafeInteger(cut.sequence) || cut.sequence < 0
      || !(cut.sequence === 0 ? cut.digest === 'GENESIS' : /^[a-f0-9]{64}$/.test(cut.digest || ''))
      || response.limit !== request.limit || response.scan_limit !== 256
      || !Number.isSafeInteger(response.scanned_count) || response.scanned_count < 0 || response.scanned_count > response.scan_limit
      || !Array.isArray(response.items) || response.items.length > response.limit || response.items.length > response.scanned_count
      || !(response.next_cursor === null || (typeof response.next_cursor === 'string' && response.next_cursor.length > 0))) fail();
  if (request.cursor && (!previousPage || (previousPage.include_saved_previews === true) !== withPreviews
      || response.session_id !== previousPage.session_id
      || cut.sequence !== previousPage.through.sequence || cut.digest !== previousPage.through.digest
      || response.next_cursor === request.cursor)) fail();
  let sequence = previousPage?.items?.at(-1)?.sequence ?? cut.sequence + 1;
  for (const row of response.items) {
    if (!isRecord(row) || !Number.isSafeInteger(row.sequence) || row.sequence <= 0 || row.sequence > cut.sequence || row.sequence >= sequence
        || !['VALID','CORRUPT'].includes(row.record_status) || row.status !== 'UNKNOWN' || row.read_only !== true
        || (withPreviews && !['SAVED_PREVIEW','CONFIRMATION_PLAN'].includes(row.record_kind))
        || !code(row.error_code) || !(row.operation === null || operations.includes(row.operation))
        || !(row.target_date === null || typeof row.target_date === 'string')
        || !(row.preview_expires_at === null || typeof row.preview_expires_at === 'string')
        || !isRecord(row.summary) || ['instrument_id','side','quantity','order_id'].some(key =>
          row.summary[key] !== null && typeof row.summary[key] !== 'string' && typeof row.summary[key] !== 'number')) fail();
    sequence = row.sequence;
    if (row.record_status === 'CORRUPT') {
      if (row.request !== null || row.command_key !== null) fail();
      continue;
    }
    const identity = row.request;
    const fields = ['schema','command_key','preview_id','preview_digest','expected_account_id','expected_ledger_version'];
    const expectedCode = withPreviews && row.record_kind === 'SAVED_PREVIEW'
      ? 'MANUAL_ORDER_PREVIEW_SAVED_CONFIRMATION_UNKNOWN' : 'MANUAL_ORDER_CONFIRMATION_NOT_QUERIED';
    if (row.error_code !== expectedCode || !operations.includes(row.operation)
        || !isRecord(identity) || Object.keys(identity).length !== fields.length || !fields.every(field => Object.hasOwn(identity,field))
        || identity.schema !== 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1'
        || !['command_key','preview_id','preview_digest','expected_account_id'].every(field => text(identity[field]))
        || identity.expected_account_id !== request.expected_account_id || identity.command_key !== row.command_key
        || !Number.isSafeInteger(identity.expected_ledger_version) || identity.expected_ledger_version < 0) fail();
  }
  return response;
}

export async function readManualConfirmationDirectory(payload, {timeoutMs = HOME_REQUEST_TIMEOUT_MS} = {}) {
  return post('/api/workbench/manual_order_confirmation_list',payload,{preserveCommandKey:true,timeoutMs});
}

export async function readManualOrderConfirmation(payload, {timeoutMs = HOME_REQUEST_TIMEOUT_MS} = {}) {
  return post('/api/workbench/manual_order_confirmation_read',payload,{preserveCommandKey:true,timeoutMs});
}

export async function readCloseAvailableResult(commandKey, { timeoutMs = HOME_REQUEST_TIMEOUT_MS } = {}) {
  return post('/api/workbench/close_available_result', { command_key: commandKey }, { preserveCommandKey: true, timeoutMs });
}

export async function cancelOrder(orderId, commandKey) {
  return post('/api/workbench/cancel_order', { command_key: commandKey, order_id: orderId });
}

export async function replaceOrder(orderId, quantity, limitPrice, commandKey) {
  const preservePrice = limitPrice == null
    || (typeof limitPrice === 'string' && !limitPrice.trim());
  return post('/api/workbench/replace_order', {
    command_key: commandKey,
    order_id: orderId,
    quantity,
    ...(preservePrice ? {} : { limit_price: limitPrice }),
  });
}

export async function strategyChat(channel, message, commandKey) {
  return post('/api/workbench/strategy_chat', {
    command_key: commandKey,
    channel,
    message,
  });
}

export async function paperRoleAsk(roleId, message, commandKey) {
  const roles = new Set([
    'market_analyst', 'fundamental_analyst', 'news_announcement_analyst',
    'counter_reviewer', 'synthesizer',
  ]);
  if (typeof roleId !== 'string' || !roles.has(roleId)
      || typeof message !== 'string' || !message.trim() || message.length > 4_000) {
    throw new TypeError('PAPER_ROLE_CHAT_REQUEST_INVALID');
  }
  return post('/api/workbench/paper_role_ask', {
    command_key: commandKey,
    role_id: roleId,
    message,
  });
}

export async function homeChat(message, commandKey, {
  timeoutMs = HOME_REQUEST_TIMEOUT_MS, mcpSourceIds, pluginSourceIds, signal, contextMode, historyLimit, threadId,
} = {}) {
  const payload = {
    command_key: commandKey,
    message,
    ...(contextMode === undefined ? {} : { context_mode: contextMode, history_limit: historyLimit }),
    ...(threadId ? { thread_id: threadId } : {}),
  };
  if (mcpSourceIds !== undefined) {
    if (!Array.isArray(mcpSourceIds) || mcpSourceIds.length > 4
        || mcpSourceIds.some((sourceId) => typeof sourceId !== 'string' || !/^mcp-src-[0-9a-f]{32}$/.test(sourceId))
        || new Set(mcpSourceIds).size !== mcpSourceIds.length) {
      throw new TypeError('HOME_CHAT_MCP_SOURCE_IDS_INVALID');
    }
    if (mcpSourceIds.length) payload.mcp_source_ids = mcpSourceIds.slice();
  }
  if (pluginSourceIds !== undefined) {
    if (!Array.isArray(pluginSourceIds) || pluginSourceIds.length > 4
        || pluginSourceIds.some((sourceId) => typeof sourceId !== 'string'
          || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(sourceId))
        || new Set(pluginSourceIds).size !== pluginSourceIds.length) {
      throw new TypeError('HOME_CHAT_PLUGIN_SOURCE_IDS_INVALID');
    }
    if (pluginSourceIds.length) payload.plugin_source_ids = pluginSourceIds.slice();
  }
  const mcpCount = Array.isArray(mcpSourceIds) ? mcpSourceIds.length : 0;
  const pluginCount = Array.isArray(pluginSourceIds) ? pluginSourceIds.length : 0;
  if (mcpCount + pluginCount > 4) throw new TypeError('HOME_CHAT_SOURCE_SELECTION_LIMIT');
  return post('/api/workbench/home_chat', payload, {
    preserveCommandKey: true,
    timeoutMs,
    ...(signal ? { signal } : {}),
  });
}

export async function readHomeChatResult(message, commandKey, {
  timeoutMs = HOME_REQUEST_TIMEOUT_MS, signal, threadId,
} = {}) {
  return post('/api/workbench/home_chat_result_read', {
    command_key: commandKey,
    message,
    ...(threadId ? { thread_id: threadId } : {}),
  }, {
    preserveCommandKey: true,
    timeoutMs,
    ...(signal ? { signal } : {}),
  });
}

export async function saveStrategy({ title, content, baseVersion }, commandKey) {
  return post('/api/workbench/save_strategy', {
    command_key: commandKey,
    title,
    content,
    base_version: baseVersion,
  });
}

export async function createPaperPreset({ title, parentPresetDigest, changes }, commandKey) {
  return post('/api/workbench/create_paper_preset', {
    command_key: commandKey,
    title,
    ...(parentPresetDigest ? { parent_preset_digest: parentPresetDigest } : {}),
    changes,
  }, { preserveCommandKey: true });
}

export async function previewPaperPresetActivation(presetDigest, context = {}) {
  return post('/api/workbench/preview_paper_preset_activation', {
    preset_digest: presetDigest,
    ...(Object.hasOwn(context, 'optimization_batch_id')
      ? { optimization_batch_id: context.optimization_batch_id } : {}),
  }, { preserveCommandKey: true });
}

export async function activatePaperPreset(commandKey, previewRef, oldOrderDisposition) {
  const request = {
    command_key: commandKey,
    preview_ref: previewRef,
  };
  if (oldOrderDisposition !== undefined) {
    if (!PAPER_PRESET_STRATEGY_SWITCH_CHOICES.includes(oldOrderDisposition)) {
      throw new Error('PAPER_STRATEGY_SWITCH_OLD_ORDER_DISPOSITION_INVALID');
    }
    request.old_order_disposition = oldOrderDisposition;
  }
  return post('/api/workbench/activate_paper_preset', request, { preserveCommandKey: true });
}

function normalizeArchiveQuery(value) {
  if (typeof value !== 'string') return '';
  const bounded = Array.from(value).slice(0, 128).join('');
  return bounded.trim() ? bounded : '';
}

export const fetchResearchArchives = (page = {}) => {
  const input = page && typeof page === 'object' && !Array.isArray(page) ? page : {};
  return post('/api/workbench/research_archives', {
    ...input, archive_query: normalizeArchiveQuery(input.archive_query),
  });
};
export const saveResearchArchive = (source, commandKey) => post('/api/workbench/save_research_archive', {
  command_key: commandKey, source_kind: source.source_kind, source_id: source.source_id, source_digest: source.source_digest,
});
export const listResearchArchiveWrites = (page = {}) => post('/api/workbench/research_archive_write_list', page);
export const readResearchArchiveWrite = (action, request) => post('/api/workbench/research_archive_write_read', {action,request});
export const loadResearchArchive = (archiveId) => post('/api/workbench/load_research_archive', { archive_id: archiveId });
export const setResearchArchiveVisibility = (archive, visible, commandKey) => post('/api/workbench/research_archive_visibility', {
  command_key: commandKey, archive_id: archive.archive_id, expected_version: archive.version, visible,
});

export async function saveModelSettings(config, commandKey) {
  return post('/api/workbench/save_model_settings', {
    command_key: commandKey,
    config,
  });
}

// First-launch onboarding grants access only through explicit cloud consent.
export async function testAndSaveFirstModelSetup(config, commandKey, allowSandboxContext) {
  return post('/api/workbench/test_and_save_first_model_setup', {
    command_key: commandKey,
    config,
    ...(allowSandboxContext === true ? { allow_sandbox_context: true } : {}),
  }, { preserveCommandKey: true });
}

// Read-only account research status & start (907cc36): independent of Paper start.
export async function fetchAccountResearchStatus(date = null) {
  const payload = typeof date === 'string' && date.trim() ? { date: date.trim() } : {};
  return post('/api/workbench/account_research_status', payload, { preserveCommandKey: true });
}

export async function startAccountResearch(date) {
  return post('/api/workbench/account_research_start', { date }, {
    preserveCommandKey: true,
    timeoutMs: 120_000,
  });
}

export async function fetchModelAccountBinding(commandKey) {
  return post('/api/workbench/model_account_binding', { command_key: commandKey });
}

export async function saveDataSource(payload, commandKey) {
  return post('/api/workbench/save_data_source', {
    command_key: commandKey,
    ...payload,
  });
}

export async function getDataSourcePriority() {
  return get('/api/data-sources/priority');
}

export async function saveDataSourcePriority(minuteSourceOrder, commandKey = '') {
  return post('/api/data-sources/priority', {
    minute_source_order: minuteSourceOrder,
    ...(commandKey ? { command_key: commandKey } : {}),
  });
}

export async function manageLocalSandboxIntradayAlerts(payload) {
  return post('/api/local-sandbox/intraday-alerts', payload);
}

export async function cancelLocalSandboxCooldown(cooldownId) {
  return post('/api/local-sandbox/scheduled-tasks/cooldowns/cancel', { cooldown_id: cooldownId });
}

export async function closeAvailable(commandKey) {
  return post('/api/workbench/close_available', { command_key: commandKey });
}

export async function fetchRuntimeActivity() {
  const res = await fetch('/api/runtime-activity', {
    headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(5000),
  });
  const body = await parseBody(res);
  if (!res.ok || body?.schema !== 'AQN-RUNTIME-ACTIVITY/1') throw new Error('无法读取后台活动状态');
  return body;
}

export async function testDataSource(payload, commandKey) {
  return post('/api/workbench/test_data_source', { command_key: commandKey, ...payload });
}

export const MODEL_CAPABILITIES_CHANGED_KEY = 'aqn:model-capabilities-updated';

export async function testModelSettings(model, commandKey, serviceId) {
  return post('/api/workbench/test_model_settings', {
    command_key: commandKey, model, ...(serviceId ? { service_id: serviceId } : {}),
  });
}

export async function inferenceTestModel(commandKey, model = '') {
  return post('/api/workbench/inference_test_model', { command_key: commandKey, model });
}

// ---------------------------------------------------------------------------
// B6/PLAN contract C1: backtest actions.  These four names are the registered
// whitelist (PLAN 契约①); no other backtest_* action may be added here.  The
// backend flattens its refusal into {"error": "<CODE>[ [subcode]]"} on HTTP
// 422, so the error objects below carry the parsed code/subcode alongside the
// usual status/body fields for the UI layer (F2) to branch on.
// ---------------------------------------------------------------------------

const TERMINAL_BACKTEST_STATES = ['COMPLETED', 'FAILED', 'STOPPED'];

function backtestError(error, code) {
  error.code = code ?? null;
  const text = error.body?.error;
  if (typeof text === 'string') {
    // Server shape: "CODE: message [SUBCODE]" — the code always leads and the
    // bracketed subcode, when present, always trails the message.
    const bracket = text.lastIndexOf('[');
    if (bracket >= 0 && text.endsWith(']')) {
      const subcode = text.slice(bracket + 1, -1).trim();
      error.subcode = subcode || null;
      const lead = text.slice(0, bracket).trim();
      if (!code) error.code = lead.includes(':') ? lead.slice(0, lead.indexOf(':')) : (lead || null);
    } else if (!code) {
      error.code = text.includes(':') ? text.slice(0, text.indexOf(':')) : (text || null);
    }
  }
  return error;
}

async function backtestAction(action, payload) {
  try {
    return await post('/api/workbench/' + action, payload);
  } catch (error) {
    throw backtestError(error, error.body?.code);
  }
}

// C1-A: payload is the caller's contract-shaped object; a deduplicated=true
// response means the server reused a RUNNING run with the same request_key —
// that is success (HTTP 200, same identity), never an error for the UI.
export async function backtestRun(payload) {
  return backtestAction('backtest_run', payload);
}

// C1-C: input {backtest_id}, output the status view (status enum
// RUNNING/PAUSED/STOPPED/COMPLETED/FAILED plus days_done/… counters).
export async function backtestStatus(backtestId) {
  return backtestAction('backtest_status', { backtest_id: backtestId });
}

// C1-D: input {backtest_id}; a non-terminal run refuses with
// BACKTEST_RUN_NOT_REPORTABLE, which surfaces as a normal error here.
export async function backtestReport(backtestId) {
  return backtestAction('backtest_report', { backtest_id: backtestId });
}

// C1 via intervention channel: command_key follows the same caller-supplied
// identity convention as every other mutating action above.
export async function backtestStop(backtestId, commandKey) {
  return backtestAction('backtest_stop', {
    command_key: commandKey,
    backtest_id: backtestId,
  });
}

// Poll backtest_status until the run reaches a terminal state (COMPLETED /
// FAILED / STOPPED — PAUSED is not terminal and keeps polling).  Resolves
// with the last status view; on timeout throws a plain Error whose .code is
// "BACKTEST_POLL_TIMEOUT" so the UI can branch without string matching.
export async function pollBacktestUntilTerminal(backtestId, { intervalMs = 1000, timeoutMs = 30 * 60 * 1000 } = {}) {
  if (!Number.isFinite(intervalMs) || intervalMs < 0) {
    throw new TypeError('intervalMs must be a non-negative finite number');
  }
  if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
    throw new TypeError('timeoutMs must be a non-negative finite number');
  }
  const startedAt = Date.now();
  for (;;) {
    const status = await backtestStatus(backtestId);
    if (TERMINAL_BACKTEST_STATES.includes(status.status)) return status;
    if (Date.now() - startedAt + intervalMs > timeoutMs) {
      const timeout = new Error('回测轮询超时：' + backtestId + ' 未在时限内到达终态');
      timeout.code = 'BACKTEST_POLL_TIMEOUT';
      timeout.backtest_id = backtestId;
      timeout.lastStatus = status;
      throw timeout;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
}

// Discovery, not configuration: it reads the ids the endpoint advertises using
// the form's current values, so a model id can be picked before anything is
// saved.  It persists nothing and never returns the key.
//
// It goes through the workbench command boundary like every other product
// action.  The legacy /api/provider/* endpoints are disabled in the delivered
// host (legacy_enabled is False), so an endpoint added there would be
// unreachable from the shipped UI.
export async function listProviderModels(payload = {}, options = {}) {
  return post('/api/workbench/list_model_directory', payload, options);
}

// Opt-in local sandbox simulated trading routes (no broker / no live capital).
export function dispatchSandboxChat(payload) {
  return post('/api/local-sandbox/chat/dispatch', payload, { timeoutMs: 300000 });
}
export function resolveSandboxSymbol(payload) {
  return post('/api/local-sandbox/symbols/resolve', payload);
}
export function updateSandboxWatchlist(payload) {
  return post('/api/local-sandbox/watchlist', payload);
}
export function updateSandboxStrategy(payload) {
  return post('/api/local-sandbox/strategies', payload);
}
export function undoSandboxAction(payload) {
  return post('/api/local-sandbox/actions/undo', payload);
}
export function runSandboxEodReview(payload = {}) {
  return post('/api/local-sandbox/eod-review', payload);
}

export async function enableLocalSandbox(payload = {}) {
  return post('/api/workbench/local_sandbox_enable', payload);
}
export async function queryLocalSandboxHistory(payload = {}) {
  return post('/api/workbench/local_sandbox_history', payload);
}
export async function pauseLocalSandbox() {
  return post('/api/workbench/local_sandbox_pause', {});
}
export async function resumeLocalSandbox() {
  return post('/api/workbench/local_sandbox_resume', {});
}
export async function disableLocalSandbox() {
  return post('/api/workbench/local_sandbox_disable', {});
}
export async function resetLocalSandbox(payload = {}) {
  return post('/api/workbench/local_sandbox_reset', payload);
}
export async function advanceLocalSandboxDay() {
  return post('/api/workbench/local_sandbox_advance_day', {});
}
export async function previewLocalSandboxOrder(payload) {
  return post('/api/workbench/local_sandbox_preview_order', payload);
}
export async function submitLocalSandboxOrder(payload) {
  return post('/api/workbench/local_sandbox_submit_order', payload, { preserveCommandKey: true });
}
export async function adjustLocalSandboxCash(payload) {
  return post('/api/local-sandbox/cash/adjust', payload, { preserveCommandKey: true });
}
export async function cancelLocalSandboxOrder(orderId) {
  return post('/api/workbench/local_sandbox_cancel_order', { order_id: orderId });
}
export async function closeLocalSandboxPosition(payload) {
  return post('/api/workbench/local_sandbox_close_position', payload, { preserveCommandKey: true });
}
export async function updateLocalSandboxPrice(payload) {
  return post('/api/workbench/local_sandbox_update_price', payload);
}
export async function runLocalSandboxResearch(payload = {}) {
  return post('/api/workbench/local_sandbox_research', payload, { timeoutMs: 120000 });
}
export async function fetchLocalSandboxTeamStatus() {
  return post('/api/workbench/local_sandbox_team_status', {});
}
export async function saveLocalSandboxTeamConfig(payload = {}) {
  return post('/api/workbench/local_sandbox_team_config', payload);
}
export async function runLocalSandboxTeam(payload = {}) {
  return post('/api/workbench/local_sandbox_team_run', payload, { timeoutMs: 180000 });
}
export async function observeLocalSandboxNow(payload = {}) {
  return post('/api/workbench/local_sandbox_observe_now', payload, { timeoutMs: 180000 });
}
export async function decideLocalSandboxProposal(payload = {}) {
  return post('/api/workbench/local_sandbox_proposal_decide', payload, { preserveCommandKey: true });
}
export async function sendLocalSandboxChat(payload = {}) {
  return post('/api/workbench/local_sandbox_chat', payload, { timeoutMs: 120000 });
}

// There is deliberately no fetchProviders/fetchLlmConfig here.  Those legacy
// routes are retired on the product host (410 Gone) and no shipped page uses
// them; the model and data-source configuration goes through the
// /api/workbench/<action> routes above, which is what the settings page calls.
// The read-only ui-guide reference still defines them, so leaving unused copies
// here would invite a future page to call a route that always fails.
