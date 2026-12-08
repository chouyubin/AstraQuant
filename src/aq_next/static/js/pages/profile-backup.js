import { describeBackupFailure, mountBackupSchedule } from '../backup-schedule.js';
import {
  get,
  post,
  captureProfileBackup,
  completeProfileBackupRestore,
  initializeProfileBackupAuthority,
  inspectProfileBackup,
  listProfileBackupBundles,
  newCommandKey,
  openProfileBackupTarget,
  readProfileBackupFinanceArchive,
  readProfileBackupTargetStatus,
  readProfileRestoreStatus,
  restoreProfileBackup,
} from '../api.js';

const $ = (id) => document.getElementById(id);
const PROFILE_BACKUP_REF_RE = /^profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const PROFILE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const CATALOG_PROFILE_NAME_RE = /^profile-[0-9a-f]{32}$/;
const CATALOG_PROFILE_NAME_PATTERN = 'profile-[0-9a-f]{32}';
const PROFILE_NAME_PATTERN = '[A-Za-z0-9][A-Za-z0-9._-]{0,63}';
const ACCOUNT_CATALOG_METADATA_STATES = new Set(['INCLUDED', 'NOT_INCLUDED']);
const ACCOUNT_CATALOG_STATUS_STATES = new Set(['REGISTERED', 'SOURCE_METADATA_NOT_INCLUDED']);
const WINDOWS_RESERVED_PROFILE_NAMES = new Set([
  'CON', 'PRN', 'AUX', 'NUL',
  ...Array.from({ length: 9 }, (_, index) => `COM${index + 1}`),
  ...Array.from({ length: 9 }, (_, index) => `LPT${index + 1}`),
]);

let backupSchedulePanel = null;
let bundles = [];
let selectedBundleRef = '';
let completionBundleRef = '';
let inspection = null;
let inspectionBundleRef = '';
let restoredTarget = null;
let completedTarget = null;
let targetStatus = null;
let targetStatusErrorTargetName = null;
let targetOpenRequested = false;
let openTargetButton = null;
let targetStatusRefreshButton = null;
let busy = false;
let financeChecking = false;
let unknownAction = null;
let completionRefreshAcknowledged = false;

function safeObject(value) {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
}

function validBundleRef(value) {
  return typeof value === 'string' && PROFILE_BACKUP_REF_RE.test(value);
}

function validTargetName(value) {
  const deviceName = typeof value === 'string' ? value.split('.', 1)[0].toUpperCase() : '';
  return typeof value === 'string'
    && PROFILE_NAME_RE.test(value)
    && value !== '.' && value !== '..'
    && !value.endsWith('.')
    && !WINDOWS_RESERVED_PROFILE_NAMES.has(deviceName);
}

function accountCatalogMetadataStatus(value = inspection) {
  const status = value?.account_catalog_metadata;
  return ACCOUNT_CATALOG_METADATA_STATES.has(status) ? status : 'UNKNOWN';
}

function restoreTargetNamePolicy() {
  const metadataStatus = accountCatalogMetadataStatus();
  return { metadataStatus, requireCatalogName: metadataStatus !== 'NOT_INCLUDED' };
}

function validRestoreTargetName(value) {
  const policy = restoreTargetNamePolicy();
  return validTargetName(value)
    && (!policy.requireCatalogName || CATALOG_PROFILE_NAME_RE.test(value));
}

function targetNamePolicyText(metadataStatus) {
  if (metadataStatus === 'INCLUDED') {
    return '该备份包含 AccountCatalog 元数据。恢复目标目录名必须严格为 profile- 加 32 位小写十六进制；完成后的账户目录登记仍以原所有者回执为准。';
  }
  if (metadataStatus === 'NOT_INCLUDED') {
    return '该旧备份不含 AccountCatalog 元数据（SOURCE_METADATA_NOT_INCLUDED）。可使用原目录名规则；系统不会据此推断账户名称或声称已登记到账户目录。';
  }
  return '备份检查未提供 AccountCatalog 元数据状态。为避免元数据包被拒绝，恢复目标名先要求 profile- 加 32 位小写十六进制；是否登记到账户目录仍以原所有者回执为准。';
}

function generateCatalogTargetName() {
  const cryptoApi = globalThis.crypto;
  if (!cryptoApi || typeof cryptoApi.getRandomValues !== 'function') return null;
  const bytes = new Uint8Array(16);
  try { cryptoApi.getRandomValues(bytes); }
  catch { return null; }
  const suffix = Array.from(bytes, (value) => value.toString(16).padStart(2, '0')).join('');
  return `profile-${suffix}`;
}

function applyTargetNamePolicy() {
  const input = $('profile-backup-target-name');
  if (!input) return;
  const { metadataStatus, requireCatalogName } = restoreTargetNamePolicy();
  input.maxLength = requireCatalogName ? 40 : 64;
  input.pattern = requireCatalogName ? CATALOG_PROFILE_NAME_PATTERN : PROFILE_NAME_PATTERN;
  input.placeholder = requireCatalogName ? 'profile-0123456789abcdef0123456789abcdef' : '例如 restored-account';
  const hint = $('profile-backup-target-name-help');
  if (hint) hint.textContent = `${targetNamePolicyText(metadataStatus)} 目标必须尚不存在，不能输入路径；只读查询不会提交恢复。`;
  const generate = $('profile-backup-generate-target-name');
  if (generate) {
    generate.hidden = !requireCatalogName;
    generate.disabled = busy || Boolean(unknownAction) || !inspection?.eligible || Boolean(restoredTarget);
  }
}

function makeRestoreTargetName() {
  const input = $('profile-backup-target-name');
  const name = generateCatalogTargetName();
  if (!input || !name) {
    setText('profile-backup-restore-status', '本机浏览器没有安全随机数接口；未生成目标名，请手动输入符合格式的目录名。');
    return;
  }
  input.value = name;
  targetStatus = null;
  targetStatusErrorTargetName = null;
  const panel = $('profile-backup-target-status');
  if (panel && !restoredTarget) panel.hidden = true;
  setText('profile-backup-restore-status', '已生成符合格式的恢复目标目录名；只有点击“恢复到新目标”才会提交恢复。');
  updateControls();
}

function validOwnerId(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

function validSha256(value) {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
}

function safeCode(value) {
  return typeof value === 'string' && /^[A-Z0-9_]{1,96}$/.test(value) ? value : null;
}

function errorCode(error) {
  return safeCode(error?.code)
    || safeCode(error?.body?.error_code)
    || safeCode(error?.body?.error)
    || safeCode(error?.body?.code);
}

function errorText(error, { uncertain = false } = {}) {
  if (uncertain || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
    return '请求结果未知。请先重新读取当前状态；不会自动重试。';
  }
  const code = errorCode(error);
  if (code === 'PROFILE_RESTORE_ACCOUNT_CATALOG_TARGET_NAME_INVALID') {
    return `该备份包含账户目录元数据；目标名必须为 profile- 加 32 位小写十六进制，恢复未提交。请修正名称后重试。（诊断码：${code}）`;
  }
  if (code === 'PROFILE_RESTORE_CATALOG_METADATA_UNVERIFIED') {
    return `本机所有者无法核验备份的 AccountCatalog 元数据；恢复未提交。请重新检查来源备份，元数据状态确认前不能使用通用目标名规则。（诊断码：${code}）`;
  }
  if (code === 'PROFILE_RESTORE_CATALOG_METADATA_INVALID') {
    return `来源备份中的 AccountCatalog 元数据无效；恢复未提交。请检查备份来源，系统不会推断账户名称或目录登记。（诊断码：${code}）`;
  }
  if (code) return describeBackupFailure(code);
  if (Number.isInteger(error?.status)) return `本机服务未完成操作（HTTP ${error.status}）。`;
  return '本机服务暂时不可用。请重新读取状态后再继续。';
}

function setText(id, value) {
  const element = $(id);
  if (element) element.textContent = value;
}

function buildOption(value, label, { disabled = false } = {}) {
  const option = document.createElement('option');
  option.value = value;
  option.textContent = label;
  option.disabled = disabled;
  return option;
}

function renderBundleList() {
  if (!bundles.includes(selectedBundleRef)) selectedBundleRef = '';
  if (!bundles.includes(completionBundleRef)) completionBundleRef = '';
  for (const [id, selected, placeholderText] of [
    ['profile-backup-bundle', selectedBundleRef, '选择本机备份编号'],
    ['profile-backup-completion-bundle', completionBundleRef, '选择恢复目标对应的备份'],
  ]) {
    const select = $(id);
    if (!select) continue;
    const placeholder = buildOption('', bundles.length ? placeholderText : '没有可用备份', { disabled: true });
    const options = bundles.map((reference) => buildOption(reference, reference));
    select.replaceChildren(placeholder, ...options);
    select.value = bundles.includes(selected) ? selected : '';
    select.disabled = busy || bundles.length === 0 || Boolean(unknownAction);
  }
}

function clearInspection() {
  inspection = null;
  inspectionBundleRef = '';
  const form = $('profile-backup-restore-form');
  if (form) form.hidden = true;
  setText('profile-backup-inspect-status', '检查通过后才可恢复；旧版本或跨版本迁移资格不会由此推定。');
}

function updateControls() {
  applyTargetNamePolicy();
  const locked = busy || Boolean(unknownAction);
  const refresh = $('profile-backup-refresh');
  const initialize = $('profile-backup-initialize');
  const capture = $('profile-backup-capture');
  const inspect = $('profile-backup-inspect');
  const target = $('profile-backup-target-name');
  const targetNameValue = target?.value ?? '';
  const queriedStatusBlocksRestore = targetStatus?.target_name === targetNameValue
    && targetStatus.status !== 'NOT_FOUND';
  const restore = $('profile-backup-restore');
  const queryTargetStatus = $('profile-backup-query-target-status');
  const completionBundle = $('profile-backup-completion-bundle');
  const complete = $('profile-backup-complete');
  const recheckCompletion = $('profile-backup-recheck-completion');
  const financialCheck = $('profile-backup-financial-check');
  const canInspect = validBundleRef(selectedBundleRef) && !restoredTarget;
  const canRestore = inspection?.eligible === true
    && inspectionBundleRef === selectedBundleRef
    && validRestoreTargetName(targetNameValue)
    && targetStatusErrorTargetName !== targetNameValue
    && !queriedStatusBlocksRestore
    && !restoredTarget;
  if (refresh) refresh.disabled = busy;
  if (initialize) initialize.disabled = locked || Boolean(restoredTarget);
  if (capture) capture.disabled = locked || Boolean(restoredTarget);
  if (inspect) inspect.disabled = locked || !canInspect;
  if (target) target.disabled = locked || !inspection?.eligible || Boolean(restoredTarget);
  if (restore) restore.disabled = locked || !canRestore;
  if (queryTargetStatus) queryTargetStatus.disabled = busy || !validTargetName(targetNameValue);
  if (targetStatusRefreshButton) {
    targetStatusRefreshButton.hidden = !restoredTarget;
    targetStatusRefreshButton.disabled = busy || !restoredTarget;
  }
  if (openTargetButton) {
    openTargetButton.disabled = locked || !restoredTarget || !targetStatusAllowsOpen(targetStatus)
      || targetOpenRequested;
  }
  if (completionBundle) completionBundle.disabled = locked || bundles.length === 0;
  if (complete) complete.disabled = locked || !validBundleRef(completionBundleRef);
  if (recheckCompletion) {
    recheckCompletion.hidden = unknownAction?.kind !== 'complete';
    recheckCompletion.disabled = busy || unknownAction?.kind !== 'complete' || !completionRefreshAcknowledged;
  }
  if (financialCheck) {
    financialCheck.hidden = !completedTarget;
    financialCheck.disabled = busy || financeChecking || !completedTarget;
  }
  renderTargetActions();
  renderBundleList();
  backupSchedulePanel?.updateControls();
}

function targetStatusAllowsOpen(value) {
  return value?.status === 'PENDING' || value?.status === 'COMPLETED';
}

function renderTargetActions() {
  const actions = $('profile-backup-completion-actions');
  if (!actions) return;
  const buttons = [];
  targetStatusRefreshButton = $('profile-backup-target-refresh');
  if (targetStatusRefreshButton) {
    targetStatusRefreshButton.hidden = !restoredTarget;
    targetStatusRefreshButton.disabled = busy || !restoredTarget;
    buttons.push(targetStatusRefreshButton);
  }
  openTargetButton = null;
  if (restoredTarget && targetStatusAllowsOpen(targetStatus)) {
    openTargetButton = document.createElement('button');
    openTargetButton.type = 'button';
    openTargetButton.className = 'btn btn-primary';
    openTargetButton.textContent = targetStatus.status === 'COMPLETED'
      ? '重新打开已完成目标' : '安全打开待完成目标';
    openTargetButton.addEventListener('click', () => { void openRestoredTarget(restoredTarget.targetName); });
    buttons.push(openTargetButton);
  }
  actions.replaceChildren(...buttons);
}

function renderPendingTarget(targetName, {
  uncertain = false, code = null, preserveStatus = false, accountCatalogMetadata = null,
} = {}) {
  const previousMetadata = restoredTarget?.targetName === targetName
    ? restoredTarget.account_catalog_metadata : null;
  const metadataStatus = ACCOUNT_CATALOG_METADATA_STATES.has(accountCatalogMetadata)
    ? accountCatalogMetadata
    : ACCOUNT_CATALOG_METADATA_STATES.has(previousMetadata)
      ? previousMetadata : accountCatalogMetadataStatus();
  restoredTarget = { targetName, bundleRef: selectedBundleRef, account_catalog_metadata: metadataStatus };
  if (!preserveStatus) {
    targetStatus = null;
    targetStatusErrorTargetName = null;
    targetOpenRequested = false;
  }
  const panel = $('profile-backup-target-status');
  if (panel) panel.hidden = false;
  renderTargetActions();
  const financial = $('profile-backup-financial-status');
  if (financial) financial.textContent = '账户身份、资金与历史记录须由恢复目标的原所有者完成核对后再显示；当前不声明可用。';
  const metadataNote = metadataStatus === 'INCLUDED'
    ? '来源备份包含 AccountCatalog 元数据；当前仍待目标所有者核验，尚未声称已登记。'
    : metadataStatus === 'NOT_INCLUDED'
      ? '来源备份返回 account_catalog_metadata=NOT_INCLUDED；完成时会标记 SOURCE_METADATA_NOT_INCLUDED，不会推断账户名称或目录登记。'
      : 'AccountCatalog 元数据状态未确认；当前不声明账户目录登记。';
  setText('profile-backup-pending-status', uncertain
    ? `目标“${targetName}”的恢复或打开请求结果未知${code ? `（${code}）` : ''}。刷新目标状态只读取，不会重发恢复。${metadataNote}`
    : `目标“${targetName}”已发布；恢复仍待目标所有者核验。请刷新目标状态后再打开；RESTORED_PENDING 不代表恢复完成。${metadataNote}`);
  const form = $('profile-backup-restore-form');
  if (form) form.hidden = true;
  updateControls();
}

async function openRestoredTarget(targetName) {
  if (busy || unknownAction || !restoredTarget || restoredTarget.targetName !== targetName
      || !targetStatusAllowsOpen(targetStatus) || targetOpenRequested) return;
  const commandKey = newCommandKey();
  busy = true;
  updateControls();
  setText('profile-backup-pending-status', `正在通过本机安全入口打开“${targetName}”；目标仍应保持 STOPPED…`);
  try {
    const result = safeObject(await openProfileBackupTarget(commandKey, targetName));
    if (result?.status === 'TARGET_OPEN_REQUESTED'
        && result.target_name === targetName
        && result.runtime_state === 'STOPPED'
        && result.activation_authorized === false
        && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
        && result.current_eligibility !== 'NOT_ESTABLISHED') {
      targetOpenRequested = true;
      renderPendingTarget(targetName, { preserveStatus: true });
      setText('profile-backup-pending-status', targetStatus.status === 'COMPLETED'
        ? `本机已接受重新打开“${targetName}”。目标所有者核验为 COMPLETED 且保持 STOPPED；请在目标窗口读取财务与历史。`
        : `本机已接受打开“${targetName}”。目标核验为 PENDING 且保持 STOPPED；恢复尚未完成。`);
    } else {
      unknownAction = { kind: 'open_target', commandKey, targetName };
      renderPendingTarget(targetName, { uncertain: true, preserveStatus: true });
      setText('profile-backup-pending-status', '安全打开回执未能确认当前目标状态。请刷新目标状态；不会自动重试打开。');
    }
  } catch (error) {
    if (!Number.isInteger(error?.status) || error.status >= 500 || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
      unknownAction = { kind: 'open_target', commandKey, targetName };
      renderPendingTarget(targetName, { uncertain: true, code: errorCode(error), preserveStatus: true });
    }
    setText('profile-backup-pending-status', errorText(error, { uncertain: Boolean(unknownAction) }));
  } finally {
    busy = false;
    updateControls();
  }
}

function validateTargetStatus(value, targetName) {
  const dto = safeObject(value);
  const keys = [
    'activation_authorized', 'completion_event_status', 'completion_verified', 'marker_status',
    'runtime_state', 'schema', 'status', 'target_exists', 'target_name',
  ].sort().join(',');
  if (!dto || Object.keys(dto).sort().join(',') !== keys
      || dto.schema !== 'AQN-PROFILE-RESTORE-TARGET-STATUS/1'
      || dto.target_name !== targetName
      || typeof dto.target_exists !== 'boolean'
      || ![null, 'NONE', 'DURABLE', 'NOT_APPLICABLE', 'UNVERIFIABLE'].includes(dto.completion_event_status)
      || ![null, true, false].includes(dto.completion_verified)) return null;
  if (dto.status === 'PENDING') {
    return dto.target_exists === true
      && dto.marker_status === 'PENDING'
      && ['NONE', 'DURABLE'].includes(dto.completion_event_status)
      && dto.completion_verified === (dto.completion_event_status === 'DURABLE')
      && dto.runtime_state === 'STOPPED'
      && dto.activation_authorized === false ? dto : null;
  }
  if (dto.status === 'COMPLETED') {
    return dto.target_exists === true
      && dto.marker_status === 'COMPLETED'
      && dto.completion_event_status === 'DURABLE'
      && dto.completion_verified === true
      && dto.runtime_state === 'STOPPED'
      && dto.activation_authorized === false ? dto : null;
  }
  if (dto.status === 'NOT_FOUND') {
    return dto.target_exists === false
      && dto.marker_status === 'UNKNOWN'
      && dto.completion_event_status === null
      && dto.completion_verified === null
      && dto.runtime_state === 'UNKNOWN'
      && dto.activation_authorized === null ? dto : null;
  }
  if (dto.status === 'EXISTS') {
    return dto.target_exists === true
      && dto.marker_status === 'ABSENT'
      && dto.completion_event_status === 'NOT_APPLICABLE'
      && dto.completion_verified === null
      && dto.runtime_state === 'UNKNOWN'
      && dto.activation_authorized === null ? dto : null;
  }
  if (dto.status === 'INVALID') {
    return ['UNKNOWN', 'INVALID'].includes(dto.marker_status)
      && dto.completion_event_status === (dto.marker_status === 'INVALID' ? 'NOT_APPLICABLE' : null)
      && dto.completion_verified === null
      && dto.runtime_state === 'UNKNOWN'
      && dto.activation_authorized === null ? dto : null;
  }
  if (dto.status === 'UNVERIFIABLE') {
    return dto.target_exists === true
      && ['UNKNOWN', 'PENDING', 'COMPLETED'].includes(dto.marker_status)
      && dto.completion_event_status === 'UNVERIFIABLE'
      && (dto.completion_verified === null || dto.completion_verified === false)
      && dto.runtime_state === 'UNKNOWN'
      && dto.activation_authorized === null ? dto : null;
  }
  return null;
}

function targetStatusMessage(dto) {
  if (dto.status === 'PENDING' && dto.completion_event_status === 'DURABLE') {
    return '目标所有者已核验持久恢复事件；目标标记仍为 PENDING，运行保持 STOPPED。可安全打开继续完成。';
  }
  if (dto.status === 'PENDING') {
    return '目标所有者确认目标为 PENDING，尚无完成事件；目标保持 STOPPED。可安全打开继续恢复。';
  }
  if (dto.status === 'COMPLETED') {
    return '目标所有者确认同账户恢复已完成，完成事件持久且已核验；目标仍为 STOPPED、未授权激活。可重新打开已完成目标。';
  }
  if (dto.status === 'NOT_FOUND') return '目标所有者确认此名称当前没有已发布的恢复目标；可将其作为新恢复目标名称，只有点击“恢复到新目标”才会提交恢复。';
  if (dto.status === 'EXISTS') return '此名称对应的目录没有有效恢复标记；不会打开或覆盖。请检查备份并改用新的目标名称。';
  if (dto.status === 'INVALID') return '目标状态无效；不会打开、完成或覆盖此目标。';
  return '目标所有者无法核验此目标；不会把未知状态当成成功，也不会打开。';
}

async function refreshTargetStatus() {
  const targetName = restoredTarget?.targetName ?? ($('profile-backup-target-name')?.value ?? '');
  if (busy || !validTargetName(targetName)) return;
  busy = true;
  targetStatus = null;
  targetStatusErrorTargetName = null;
  targetOpenRequested = false;
  updateControls();
  setText('profile-backup-pending-status', `正在只读读取“${targetName}”的恢复目标状态…`);
  try {
    const dto = validateTargetStatus(await readProfileBackupTargetStatus(targetName), targetName);
    if (!dto) {
      targetStatusErrorTargetName = targetName;
      if (restoredTarget) {
        unknownAction = { kind: 'target_status', targetName };
        renderPendingTarget(targetName, { preserveStatus: true });
      } else {
        const panel = $('profile-backup-target-status');
        if (panel) panel.hidden = false;
        renderTargetActions();
      }
      setText('profile-backup-pending-status', '目标状态回执不符合所有者协议；不声明完成、STOPPED 或可打开。可再次只读刷新，或改用其他新目标名称。');
      return;
    }
    targetStatus = dto;
    targetStatusErrorTargetName = null;
    if (['PENDING', 'COMPLETED'].includes(dto.status)) {
      if (['restore', 'open_target', 'target_status'].includes(unknownAction?.kind)) unknownAction = null;
      if (!restoredTarget) restoredTarget = { targetName, bundleRef: selectedBundleRef };
      renderPendingTarget(targetName, { preserveStatus: true });
      setText('profile-backup-pending-status', targetStatusMessage(dto));
      setText('profile-backup-financial-status', dto.status === 'COMPLETED'
        ? '目标已由原所有者核验完成；此窗口没有读取 Ledger 财务页。重新打开目标后再核对历史。'
        : '恢复仍未完成；当前不声明账户或财务历史可用。');
      return;
    }
    if (dto.status === 'NOT_FOUND' || dto.status === 'EXISTS') {
      if (['restore', 'open_target', 'target_status'].includes(unknownAction?.kind)) unknownAction = null;
      restoredTarget = null;
      targetOpenRequested = false;
      const form = $('profile-backup-restore-form');
      if (form && inspection?.eligible === true && inspectionBundleRef === selectedBundleRef) form.hidden = false;
      const panel = $('profile-backup-target-status');
      if (panel) panel.hidden = false;
      renderTargetActions();
      setText('profile-backup-pending-status', targetStatusMessage(dto));
      setText('profile-backup-financial-status', '目标状态查询没有读取账户身份、资金或历史记录。');
      return;
    }
    if (restoredTarget) {
      unknownAction = { kind: 'target_status', targetName };
      renderPendingTarget(targetName, { preserveStatus: true });
    } else {
      const panel = $('profile-backup-target-status');
      if (panel) panel.hidden = false;
      renderTargetActions();
    }
    setText('profile-backup-pending-status', targetStatusMessage(dto));
  } catch (error) {
    targetStatusErrorTargetName = targetName;
    if (restoredTarget) {
      unknownAction = { kind: 'target_status', targetName };
      renderPendingTarget(targetName);
    } else {
      const panel = $('profile-backup-target-status');
      if (panel) panel.hidden = false;
      renderTargetActions();
    }
    setText('profile-backup-pending-status', `只读状态请求未能确认当前目标${errorCode(error) ? `（${errorCode(error)}）` : ''}；不会打开或提交恢复。可再次刷新，或改用其他新目标名称。`);
  } finally {
    busy = false;
    updateControls();
  }
}

function validCompletionReceipt(value) {
  const result = safeObject(value);
  return Boolean(result
    && result.status === 'COMPLETED_STOPPED'
    && result.marker_status === 'COMPLETED'
    && result.runtime_state === 'STOPPED'
    && result.activation_authorized === false
    && validOwnerId(result.completion_id)
    && validOwnerId(result.migration_id)
    && validOwnerId(result.cut_id)
    && validOwnerId(result.grant_id)
    && validOwnerId(result.profile_id)
    && validOwnerId(result.account_id)
    && validSha256(result.source_manifest_sha256)
    && validSha256(result.owner_successor_sha256)
    && validSha256(result.completion_sha256)
    && ACCOUNT_CATALOG_STATUS_STATES.has(result.account_catalog_status)
    && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
    && result.current_eligibility !== 'NOT_ESTABLISHED');
}

function validCurrentRestoreStatus(value, completion) {
  const response = safeObject(value);
  const restore = safeObject(response?.profile_restore);
  return Boolean(restore
    && restore.marker_status === 'COMPLETED'
    && restore.runtime_state === 'STOPPED'
    && restore.activation_authorized === false
    && restore.execution_blocked === true
    && restore.profile_id === completion.profile_id
    && restore.account_id === completion.account_id);
}

function validFinanceArchivePage(value, accountId) {
  const response = safeObject(value);
  const keys = [
    'account_id', 'cursor', 'execution_authority', 'has_more', 'rows', 'schema',
    'source_owner', 'through_digest', 'through_seq',
  ].sort().join(',');
  if (!response || Object.keys(response).sort().join(',') !== keys
      || response.schema !== 'AQN-FINANCE-ARCHIVE-REFS/1'
      || response.execution_authority !== false
      || response.source_owner !== 'Ledger'
      || response.account_id !== accountId
      || !Number.isSafeInteger(response.through_seq) || response.through_seq < 0
      || (response.through_seq === 0
        ? response.through_digest !== null
        : typeof response.through_digest !== 'string' || !/^[0-9a-f]{64}$/.test(response.through_digest))
      || !Array.isArray(response.rows) || response.rows.length > 1
      || typeof response.has_more !== 'boolean') return false;
  const cursor = safeObject(response.cursor);
  if (!cursor || Object.keys(cursor).sort().join(',') !== 'digest,seq'
      || !Number.isSafeInteger(cursor.seq) || cursor.seq < 0
      || (cursor.seq === 0 ? cursor.digest !== null
        : typeof cursor.digest !== 'string' || !/^[0-9a-f]{64}$/.test(cursor.digest))) return false;
  if (response.rows.length === 0) {
    return response.through_seq === 0 && cursor.seq === 0
      && cursor.digest === null && response.has_more === false;
  }
  const row = safeObject(response.rows[0]);
  const reference = safeObject(row?.reference);
  return response.through_seq >= 1
    && cursor.seq === 1
    && cursor.digest === reference?.digest
    && response.has_more === (cursor.seq < response.through_seq)
    && Boolean(row && Object.keys(row).sort().join(',') === 'body,reference'
      && safeObject(row.body)
      && reference && Object.keys(reference).sort().join(',') === 'account_id,digest,owner,seq'
      && reference.owner === 'Ledger'
      && reference.account_id === accountId
      && reference.seq === 1
      && typeof reference.digest === 'string'
      && /^[0-9a-f]{64}$/.test(reference.digest));
}

function showCompletedTarget(result) {
  completedTarget = result;
  restoredTarget = null;
  targetOpenRequested = false;
  const panel = $('profile-backup-target-status');
  if (panel) panel.hidden = false;
  const actions = $('profile-backup-completion-actions');
  if (actions) actions.replaceChildren();
  const catalogStatusText = result.account_catalog_status === 'REGISTERED'
    ? 'AccountCatalog 元数据已由原所有者登记。'
    : '原备份不含 AccountCatalog 元数据（SOURCE_METADATA_NOT_INCLUDED）；恢复完成不代表账户目录登记，系统未推断账户名称。';
  setText('profile-backup-pending-status', `恢复所有者已确认同一账户身份。${catalogStatusText}恢复目标状态为 COMPLETED_STOPPED；仍保持 STOPPED，未授权启动或交易。`);
  setText('profile-backup-financial-status', '正在向 Ledger 读取一个只读财务档案页；收到同一 account_id 的有效页面前，不声明历史可用。');
  const link = $('profile-backup-history-link');
  if (link) link.hidden = false;
  updateControls();
}

async function checkCompletedFinanceHistory() {
  if (!completedTarget || financeChecking) return;
  financeChecking = true;
  updateControls();
  setText('profile-backup-financial-status', '正在向 Ledger 读取一个只读财务档案页…');
  try {
    const response = await readProfileBackupFinanceArchive();
    if (!validFinanceArchivePage(response, completedTarget.account_id)) {
      setText('profile-backup-financial-status', '财务档案回执无效或账户标识不匹配；历史可用性未确认。可重新读取或打开历史页面。');
      return;
    }
    setText('profile-backup-financial-status', response.rows.length
      ? '同一账户的 Ledger 财务历史只读页已验证可用；首个固定切点页面包含 1 条原始记录。'
      : '同一账户的 Ledger 财务档案只读页已验证可用；当前固定切点没有财务事实记录。');
  } catch (error) {
    setText('profile-backup-financial-status', `恢复已由所有者确认，但财务档案页本次未能验证可用${error?.code === 'REQUEST_TIMEOUT_UNKNOWN' ? '（读取结果未知）' : `：${errorCode(error) || '本机服务暂不可用'}`}。可手动重新读取；不会重试恢复操作。`);
  } finally {
    financeChecking = false;
    updateControls();
  }
}

async function completeRestore({ recheck = false } = {}) {
  if (busy || (unknownAction && !(recheck && unknownAction.kind === 'complete'
      && completionRefreshAcknowledged))) return;
  const bundleRef = recheck ? unknownAction.bundleRef : completionBundleRef;
  if (!validBundleRef(bundleRef)) {
    setText('profile-backup-completion-status', '请选择创建此恢复目标的来源备份。');
    return;
  }
  const commandKey = newCommandKey();
  completionRefreshAcknowledged = false;
  busy = true;
  updateControls();
  setText('profile-backup-completion-status', '目标所有者正在核验来源备份、同账户身份和 STOPPED 状态…');
  let verified = null;
  let completionAccepted = false;
  try {
    const result = safeObject(await completeProfileBackupRestore(commandKey, bundleRef));
    completionAccepted = validCompletionReceipt(result);
    if (completionAccepted) {
      setText('profile-backup-completion-status', '完成回执有效；正在读取目标当前的只读账户状态…');
      const currentStatus = safeObject(await readProfileRestoreStatus());
      if (validCurrentRestoreStatus(currentStatus, result)) {
        unknownAction = null;
        showCompletedTarget(result);
        setText('profile-backup-completion-status', result.account_catalog_status === 'REGISTERED'
          ? '完成回执、账户目录登记与目标当前状态均已由本机所有者确认。'
          : '恢复完成回执与目标当前状态已由所有者确认；旧包状态为 SOURCE_METADATA_NOT_INCLUDED，未自动登记账户目录或推断账户名称。');
        verified = result;
      } else {
        unknownAction = { kind: 'complete', bundleRef };
        setText('profile-backup-completion-status', '目标当前状态未能与完成回执核对；不声明恢复完成。请先读取备份清单，再明确点击“重新核验／继续”。');
      }
    } else {
      unknownAction = { kind: 'complete', bundleRef };
      setText('profile-backup-completion-status', '完成回执缺少协议要求的所有者标识、摘要或账户目录状态字段；当前不声明恢复完成。请先读取备份清单，再明确点击“重新核验／继续”。');
    }
  } catch (error) {
    if (completionAccepted || !Number.isInteger(error?.status) || error.status >= 500
        || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
      unknownAction = { kind: 'complete', bundleRef };
      setText('profile-backup-completion-status', completionAccepted
        ? '完成回执已收到，但目标当前状态读取失败；不声明恢复完成。请刷新备份清单后再明确核验。'
        : '请求结果未知。请先读取备份清单，然后明确点击“重新核验／继续”；不会自动重试。');
    } else {
      unknownAction = null;
      setText('profile-backup-completion-status', errorText(error));
    }
  } finally {
    busy = false;
    updateControls();
  }
  if (verified) await checkCompletedFinanceHistory();
}

function validatedBundleList(response) {
  const value = safeObject(response);
  if (!value || !Array.isArray(value.bundles) || value.bundles.some((item) => !validBundleRef(item))) {
    throw new Error('PROFILE_BACKUP_LIST_RESPONSE_INVALID');
  }
  return [...new Set(value.bundles)];
}

async function refreshBundles() {
  if (busy) return;
  busy = true;
  updateControls();
  setText('profile-backup-list-status', '正在读取本机备份清单…');
  try {
    const nextBundles = validatedBundleList(await listProfileBackupBundles());
    bundles = nextBundles;
    renderBundleList();
    setText('profile-backup-list-status', bundles.length
      ? `已读取 ${bundles.length} 个本机备份编号。编号不代表当前有效性，恢复前仍需检查。`
      : '本机备份清单为空。可以明确点击“创建当前账户备份”。');
    if (unknownAction) {
      if (unknownAction.kind === 'complete') {
        completionRefreshAcknowledged = true;
        setText('profile-backup-completion-status', '备份清单已重新读取。它不代表恢复完成；可明确点击“重新核验／继续”让目标所有者读取当前状态。');
      } else if (['restore', 'adopt', 'open_target'].includes(unknownAction.kind)) {
        setText('profile-backup-restore-status', '备份清单已刷新，但不能确认恢复目标或打开请求的状态；保持未知，不会自动重试。');
      } else {
        unknownAction = null;
        setText('profile-backup-restore-status', '清单已刷新。请重新选择并检查备份；列表本身不证明上次操作已完成。');
      }
    }
  } catch (error) {
    setText('profile-backup-list-status', errorText(error, { uncertain: error?.status >= 500 }));
    if (errorCode(error) === 'PROFILE_RESTORE_PENDING') {
      setText('profile-backup-pending-status', '当前目录仍处于恢复待完成状态；请使用恢复目标完成入口。');
      const panel = $('profile-backup-target-status');
      if (panel) panel.hidden = false;
    }
  } finally {
    busy = false;
    updateControls();
  }
}

async function initializeAuthority() {
  if (busy || unknownAction || restoredTarget) return;
  busy = true;
  updateControls();
  setText('profile-backup-authority-status', '正在初始化本机备份校验服务…');
  const commandKey = newCommandKey();
  try {
    const result = safeObject(await initializeProfileBackupAuthority(commandKey));
    const authorityId = result?.authority_id ?? result?.authority_ref;
    if (result?.status === 'INITIALIZED' && validOwnerId(authorityId)
        && (result.authority_state === undefined || result.authority_state === 'READY')
        && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
        && result.current_eligibility !== 'NOT_ESTABLISHED') {
      setText('profile-backup-authority-status', '已按你的点击初始化本机备份校验服务。');
      setText('profile-backup-list-status', '服务已初始化；可刷新清单或创建备份。');
    } else {
      unknownAction = { kind: 'initialize', commandKey };
      setText('profile-backup-authority-status', '收到历史或不完整回执；当前初始化状态未确认。请先刷新状态。');
    }
  } catch (error) {
    if (!Number.isInteger(error?.status) || error.status >= 500 || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
      unknownAction = { kind: 'initialize', commandKey };
    }
    setText('profile-backup-authority-status', errorText(error, { uncertain: Boolean(unknownAction) }));
  } finally {
    busy = false;
    updateControls();
  }
}

async function captureBackup() {
  if (busy || unknownAction || restoredTarget) return;
  busy = true;
  updateControls();
  setText('profile-backup-list-status', '正在创建一致的本机账户备份…');
  const commandKey = newCommandKey();
  try {
    let result;
    try {
      result = safeObject(await captureProfileBackup(commandKey));
    } catch (error) {
      const body = safeObject(error?.body);
      if (body?.status === 'INCOMPLETE') result = body;
      else throw error;
    }
    if (['CAPTURED', 'COMPLETE'].includes(result?.status)
        && validBundleRef(result.bundle_ref)
        && validOwnerId(result.cut_ref)
        && validSha256(result.manifest_sha256)
        && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
        && result.current_eligibility !== 'NOT_ESTABLISHED') {
      selectedBundleRef = result.bundle_ref;
      clearInspection();
      const nextBundles = validatedBundleList(await listProfileBackupBundles());
      bundles = nextBundles;
      if (!bundles.includes(selectedBundleRef)) selectedBundleRef = '';
      renderBundleList();
      setText('profile-backup-list-status', bundles.includes(result.bundle_ref)
        ? '备份已创建并出现在清单中；恢复前仍须明确检查该备份。'
        : '收到备份完成回执，但刷新清单未找到该编号；请重新读取后核对。');
    } else if (result?.status === 'INCOMPLETE') {
      const reasons = Array.isArray(result.reasons)
        ? result.reasons.map(safeCode).filter(Boolean).map(describeBackupFailure).join(' ') : '';
      setText('profile-backup-list-status', `备份未完整创建${reasons ? `：${reasons}` : '；请检查本机服务状态'}。`);
      if (validBundleRef(result.bundle_ref)) {
        const nextBundles = validatedBundleList(await listProfileBackupBundles());
        bundles = nextBundles;
        renderBundleList();
      }
    } else {
      unknownAction = { kind: 'capture', commandKey };
      setText('profile-backup-list-status', '备份回执未能确认当前结果。请刷新清单并重新检查；不会自动重试。');
    }
  } catch (error) {
    if (!Number.isInteger(error?.status) || error.status >= 500 || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
      unknownAction = { kind: 'capture', commandKey };
    }
    setText('profile-backup-list-status', errorText(error, { uncertain: Boolean(unknownAction) }));
  } finally {
    busy = false;
    updateControls();
  }
}

function renderInspection(result) {
  const metadataStatus = result?.account_catalog_metadata;
  const metadataStatusValid = metadataStatus == null
    || ACCOUNT_CATALOG_METADATA_STATES.has(metadataStatus);
  const eligible = result?.status === 'ELIGIBLE'
    && result.eligible === true
    && (result.authority_revalidated === undefined || result.authority_revalidated === true)
    && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
    && result.current_eligibility !== 'NOT_ESTABLISHED'
    && metadataStatusValid
    && result.bundle_ref === selectedBundleRef;
  inspection = eligible ? result : null;
  inspectionBundleRef = eligible ? selectedBundleRef : '';
  const form = $('profile-backup-restore-form');
  if (form) form.hidden = !eligible;
  if (eligible) {
    const metadataMessage = metadataStatus === 'INCLUDED'
      ? '该备份包含 AccountCatalog 元数据，目标名须使用指定 profile- 格式。'
      : metadataStatus === 'NOT_INCLUDED'
        ? '该旧备份不含 AccountCatalog 元数据；完成时会显示 SOURCE_METADATA_NOT_INCLUDED，不会自动推断名称。'
        : '检查回执未提供 AccountCatalog 元数据状态；目标名将按严格 profile- 格式校验。';
    setText('profile-backup-inspect-status', `当前本机备份检查通过，可选择一个全新目录继续。${metadataMessage}该检查不证明旧版本或跨版本迁移资格完整。`);
  } else {
    const reasons = Array.isArray(result?.reasons) ? result.reasons.map(safeCode).filter(Boolean) : [];
    if (!metadataStatusValid) reasons.push('PROFILE_RESTORE_CATALOG_METADATA_INVALID');
    setText('profile-backup-inspect-status', `所选备份未通过当前恢复检查。${reasons.map(describeBackupFailure).join(' ')} 不能继续恢复。`);
  }
  updateControls();
}

async function inspectSelectedBundle() {
  if (busy || unknownAction || !validBundleRef(selectedBundleRef) || restoredTarget) return;
  const bundleRef = selectedBundleRef;
  busy = true;
  updateControls();
  setText('profile-backup-inspect-status', '正在由本机原所有者检查所选备份…');
  try {
    let result;
    try {
      result = safeObject(await inspectProfileBackup(bundleRef));
    } catch (error) {
      const body = safeObject(error?.body);
      if (body?.status === 'REJECTED' && body.eligible === false) result = body;
      else throw error;
    }
    renderInspection(result);
  } catch (error) {
    if (!Number.isInteger(error?.status) || error.status >= 500 || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
      unknownAction = { kind: 'inspect', bundleRef };
    }
    setText('profile-backup-inspect-status', errorText(error, { uncertain: Boolean(unknownAction) }));
    const form = $('profile-backup-restore-form');
    if (form) form.hidden = true;
    inspection = null;
  } finally {
    busy = false;
    updateControls();
  }
}

function restoreErrorTarget(error, targetName) {
  const body = safeObject(error?.body);
  if (body?.status === 'RESTORED_PENDING_ADOPTION'
      && body.activation_authorized === false
      && body.target_name === targetName) {
    renderPendingTarget(targetName, { code: errorCode(error) });
    return true;
  }
  return false;
}

async function submitRestore(event) {
  event?.preventDefault?.();
  if (busy || unknownAction || restoredTarget || !inspection?.eligible
      || inspectionBundleRef !== selectedBundleRef) return;
  const targetName = $('profile-backup-target-name')?.value ?? '';
  if (!validTargetName(targetName)) {
    setText('profile-backup-restore-status', '请输入一个有效的新目录名；不能输入路径或使用 Windows 保留名称。');
    return;
  }
  if (!validRestoreTargetName(targetName)) {
    setText('profile-backup-restore-status', '当前备份可能包含 AccountCatalog 元数据；恢复未提交。目标目录名必须严格为 profile- 加 32 位小写十六进制。');
    return;
  }
  const bundleRef = selectedBundleRef;
  const commandKey = newCommandKey();
  busy = true;
  updateControls();
  setText('profile-backup-restore-status', '正在恢复到全新目录；当前账户和已有目标不会被覆盖…');
  try {
    const result = safeObject(await restoreProfileBackup(commandKey, bundleRef, targetName));
    if (result?.status === 'RESTORED_PENDING_ADOPTION'
        && result.target_name === targetName
        && result.runtime_state === 'STOPPED'
        && result.activation_authorized === false
        && ACCOUNT_CATALOG_METADATA_STATES.has(result.account_catalog_metadata)
        && result.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
        && result.current_eligibility !== 'NOT_ESTABLISHED') {
      renderPendingTarget(targetName, { accountCatalogMetadata: result.account_catalog_metadata });
      setText('profile-backup-restore-status', result.account_catalog_metadata === 'NOT_INCLUDED'
        ? '恢复目标已发布。原备份不含 AccountCatalog 元数据；完成时会显示 SOURCE_METADATA_NOT_INCLUDED，不会自动推断账户名称。'
        : '恢复目标已发布。来源包含 AccountCatalog 元数据；账户目录登记仍待目标原所有者完成核验。');
    } else {
      unknownAction = { kind: 'restore', commandKey, bundleRef, targetName };
      const metadata = ACCOUNT_CATALOG_METADATA_STATES.has(result?.account_catalog_metadata)
        ? result.account_catalog_metadata : null;
      renderPendingTarget(targetName, { uncertain: true, code: 'PROFILE_RESTORE_RECEIPT_INVALID', accountCatalogMetadata: metadata });
      setText('profile-backup-restore-status', '恢复回执未包含完整的目标状态或账户目录元数据字段。请读取恢复目标状态；不会自动重试或声称迁移登记成功。');
    }
  } catch (error) {
    if (restoreErrorTarget(error, targetName)) {
      setText('profile-backup-restore-status', '目标已发布但后续检查未完成；请进入恢复目标完成步骤。');
    } else {
      if (!Number.isInteger(error?.status) || error.status >= 500 || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
        unknownAction = { kind: 'restore', commandKey, bundleRef, targetName };
        renderPendingTarget(targetName, { uncertain: true, code: errorCode(error) });
      }
      setText('profile-backup-restore-status', errorText(error, { uncertain: Boolean(unknownAction) }));
    }
  } finally {
    busy = false;
    updateControls();
  }
}

function bind() {
  $('profile-backup-refresh')?.addEventListener('click', () => { void refreshBundles(); });
  $('profile-backup-initialize')?.addEventListener('click', () => { void initializeAuthority(); });
  $('profile-backup-capture')?.addEventListener('click', () => { void captureBackup(); });
  $('profile-backup-complete')?.addEventListener('click', () => { void completeRestore(); });
  $('profile-backup-recheck-completion')?.addEventListener('click', () => { void completeRestore({ recheck: true }); });
  $('profile-backup-target-refresh')?.addEventListener('click', () => { void refreshTargetStatus(); });
  $('profile-backup-query-target-status')?.addEventListener('click', () => { void refreshTargetStatus(); });
  $('profile-backup-financial-check')?.addEventListener('click', () => { void checkCompletedFinanceHistory(); });
  $('profile-backup-inspect')?.addEventListener('click', () => { void inspectSelectedBundle(); });
  $('profile-backup-generate-target-name')?.addEventListener('click', makeRestoreTargetName);
  $('profile-backup-restore-form')?.addEventListener('submit', (event) => { void submitRestore(event); });
  $('profile-backup-target-name')?.addEventListener('input', () => {
    const targetName = $('profile-backup-target-name')?.value ?? '';
    const staleStatus = (targetStatus && targetStatus.target_name !== targetName)
      || (targetStatusErrorTargetName && targetStatusErrorTargetName !== targetName);
    if (targetStatus && targetStatus.target_name !== targetName) targetStatus = null;
    if (targetStatusErrorTargetName && targetStatusErrorTargetName !== targetName) targetStatusErrorTargetName = null;
    if (restoredTarget && restoredTarget.targetName !== targetName) {
      restoredTarget = null;
      targetOpenRequested = false;
      targetStatus = null;
    }
    if (staleStatus && !restoredTarget) {
      const panel = $('profile-backup-target-status');
      if (panel) panel.hidden = true;
    }
    renderTargetActions();
    updateControls();
  });
  $('profile-backup-bundle')?.addEventListener('change', () => {
    selectedBundleRef = $('profile-backup-bundle')?.value ?? '';
    clearInspection();
    updateControls();
  });
  $('profile-backup-completion-bundle')?.addEventListener('change', () => {
    completionBundleRef = $('profile-backup-completion-bundle')?.value ?? '';
    updateControls();
  });
}

function transferDrainHost(value) {
  const host = safeObject(value?.host_drain?.host_exit) || safeObject(value?.host_exit);
  return host?.schema === 'AQN-PAPER-HOST-EXIT/1' && typeof host.close_id === 'string'
    && /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(host.close_id)
    ? host : null;
}

function describeTransferDrain(value) {
  const host = transferDrainHost(value);
  const services = safeObject(host?.host_services);
  const code = safeCode(services?.error) || safeCode(host?.reason_code)
    || safeCode(value?.host_drain?.reason_code) || safeCode(value?.reason_code);
  const sources = {
    strategy_optimization: '策略优化提醒', risk_policy: '风险审批提醒',
    team_recovery: '团队恢复提醒', research_followup: '研究跟进提醒', close_available: '清仓批次提醒',
  };
  const reasons = {
    HOST_NOTIFICATION_WORKER_ACTIVE: '交易通知读取仍在结束',
    HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE: 'Windows 通知投递仍在结束',
    HOST_SERVICES_OPERATION_ACTIVE: '另一项后台设置或通知操作仍在结束',
    ACCOUNT_REVIEW_SCHEDULE_LOOP_ACTIVE: '每日复盘调度仍在结束',
    ACCOUNT_REVIEW_RESEARCH_ACTIVE: '每日复盘研究仍在结束',
    PROFILE_BACKUP_SCHEDULE_WORKER_ACTIVE: '自动备份调度仍在结束',
    PROFILE_BACKUP_CAPTURE_ACTIVE: '一致备份仍在写入',
    STRATEGY_SUMMARY_SCHEDULE_WORKER_ACTIVE: '策略总结调度仍在结束',
    PAPER_PROFILE_HANDLERS_ACTIVE: '现有账户请求仍在结束',
    PAPER_BOOTSTRAP_WORKER_ACTIVE: '原账户关闭流程仍在结束',
    PROFILE_TRANSFER_READY_FOR_CAPTURE: '原后台已排空，可以继续生成移交文件',
  };
  const reason = code === 'HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE'
    ? `${Object.hasOwn(sources, services?.source) ? sources[services.source] : '通知来源'}的读取仍在结束`
    : (Object.hasOwn(reasons, code) ? reasons[code] : '后台关闭尚未确认完成');
  const action = host?.can_retry === true
    ? '可以手动点击“安全结束后台并生成移交文件”继续。'
    : '请稍后点击“读取当前迁移状态”，确认原操作结束后再手动继续。';
  return `${reason}。仍有活动工作的账户不会提前释放；尚未生成移交包。${action}不会自动重复提交。`;
}

function mountTransferPanel() {
  const parent = $('profile-backup-title')?.closest?.('section');
  if (!parent || $('profile-transfer-panel')) return;
  const panel = document.createElement('section');
  panel.id = 'profile-transfer-panel';
  panel.className = 'stack-3';
  panel.innerHTML = `<h3>迁移到另一台 Windows 电脑</h3>
    <p class="field-hint">先在目标电脑生成接收请求，再在源电脑核对其摘要并准备移交。准备移交会按原普通停止流程停止源账户，并等待旧订单和后台安全结束；随后可生成最终备份。准备后不能撤销或恢复新执行，请核对目标正确。已退休的源账户不能重新启用。</p>
    <p class="field-hint">已完成原恢复核验的迁移目标，可使用下一台电脑的新请求再次移交。每次独立核对新目标摘要，生成新的备份与移交包；前次恢复记录和移交回执保留。</p>
    <button class="btn" type="button" data-transfer="status">读取当前迁移状态</button>
    <p data-transfer-status role="status" aria-live="polite">尚未读取。</p>
    <details><summary>1. 目标电脑：生成接收请求</summary>
      <label>源档案 ID <input class="input" data-transfer-profile autocomplete="off"></label>
      <label>源账户 ID <input class="input" data-transfer-account autocomplete="off"></label>
      <label>新的目标目录名 <input class="input" data-transfer-target maxlength="40" autocomplete="off"></label>
      <button class="btn" type="button" data-transfer="request">生成目标请求</button>
    </details>
    <details><summary>2. 源电脑：核对目标并移交</summary>
      <label>粘贴目标请求 JSON <textarea class="input" rows="5" data-transfer-request></textarea></label>
      <label>从目标电脑独立核对并填写请求 SHA-256 <input class="input" data-transfer-target-sha maxlength="64" autocomplete="off"></label>
      <button class="btn" type="button" data-transfer="prepare">确认目标并准备移交</button>
      <button class="btn" type="button" data-transfer="export">安全结束后台并生成移交文件 / 取回已生成文件</button>
    </details>
    <details><summary>3. 目标电脑：核对来源并导入</summary>
      <p class="field-hint">将源端显示的备份包目录放入本机下方显示的备份目录，仅复制该备份包和移交 JSON。新电脑重新填写模型及数据凭据。</p>
      <label>备份编号 <input class="input" data-transfer-bundle autocomplete="off"></label>
      <label>原接收请求中的目标目录名 <input class="input" data-transfer-import-target maxlength="40" autocomplete="off"></label>
      <label>粘贴源移交 JSON <textarea class="input" rows="5" data-transfer-package></textarea></label>
      <label>从源电脑独立核对并填写移交 SHA-256 <input class="input" data-transfer-source-sha maxlength="64" autocomplete="off"></label>
      <button class="btn" type="button" data-transfer="import">确认来源并导入</button>
    </details>
    <details><summary>取回已保存的历史移交包</summary>
      <label>原迁移编号（来自状态或公开 JSON 的 transfer_id）<input class="input" data-transfer-receipt-id autocomplete="off"></label>
      <button class="btn" type="button" data-transfer="receipt">读取历史移交包</button>
      <p class="field-hint">只取回原包，不发起新迁移，也不会恢复旧源或目标的执行权限。</p>
    </details>
    <p data-transfer-result role="status" aria-live="polite"></p>
    <label>生成的公开移交材料 <textarea class="input" rows="6" data-transfer-output readonly></textarea></label>
    <button class="btn" type="button" data-transfer="download" disabled>保存公开 JSON</button>`;
  parent.append(panel);
  const field = name => panel.querySelector(`[data-transfer-${name}]`);
  field('target').value = generateCatalogTargetName() || '';
  let current = null;
  let output = null;
  let locked = false;
  let drainHost = null;
  const updateTransferControls = () => {
    panel.querySelector('[data-transfer="export"]').disabled = locked || Boolean(drainHost && drainHost.can_retry !== true);
  };
  const phrases = { NONE: '当前账户没有迁移记录', SOURCE_PREPARED: '源账户已准备移交，新执行已限制；尚未生成最终移交文件',
    SOURCE_RETIRED: '源账户已退休；仅保留查询、导出及安全退出', TARGET_PENDING: '目标账户仍待原恢复链核验',
    TARGET_READY: '目标移交已核验并保持停止；可使用新目标请求再次移交' };
  const parse = name => {
    const raw = field(name).value;
    if (raw.length > 8 * 1024 * 1024) throw new Error('移交 JSON 超过 8 MiB 上限。');
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('请粘贴完整的公开 JSON 对象。');
    return parsed;
  };
  const sha = name => {
    const value = field(name).value.trim().toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(value)) throw new Error('请独立核对并输入完整的 64 位 SHA-256；不会从 JSON 自动确认。');
    return value;
  };
  const showState = state => {
    if (state?.schema !== 'AQN-PROFILE-TRANSFER-STATE/1' || !Object.hasOwn(phrases, state.phase)) {
      throw new Error('迁移状态无效，请重新读取。');
    }
    if (state.transfer_id !== current?.transfer_id || state.phase !== 'SOURCE_PREPARED') drainHost = null;
    current = state;
    field('status').textContent = `${phrases[state.phase]}。当前迁移编号：${state.transfer_id || '未建立'}；源档案 ID：${state.profile_id || '未建立'}；账户 ID：${state.account_id || '未建立'}。${state.backup_directory ? `本机备份目录：${state.backup_directory}` : ''}`;
  };
  panel.addEventListener('click', async event => {
    const button = event.target.closest?.('[data-transfer]');
    if (!button || !panel.contains(button) || locked || button.disabled) return;
    const action = button.dataset.transfer;
    if (action === 'download') {
      if (!output) return;
      const url = URL.createObjectURL(new Blob([JSON.stringify(output, null, 2)], { type: 'application/json;charset=utf-8' }));
      const link = document.createElement('a');
      link.href = url; link.download = 'aqn-profile-transfer.json';
      document.body.append(link);
      try { link.click(); } finally { link.remove(); setTimeout(() => URL.revokeObjectURL(url), 30000); }
      return;
    }
    locked = true; button.disabled = true;
    if (['prepare', 'export', 'import', 'receipt'].includes(action)) {
      output = null;
      field('output').value = '';
      panel.querySelector('[data-transfer="download"]').disabled = true;
    }
    field('result').textContent = '正在处理；未知结果请先读取状态，不会自动重复提交。';
    try {
      if (action === 'status') {
        showState(await get('/api/profile-backup/transfer/status', { timeoutMs: 20000 }));
        if (drainHost && current?.phase === 'SOURCE_PREPARED') {
          const expectedCloseId = drainHost.close_id;
          const refreshed = await get('/api/host-exit/status', { timeoutMs: 20000 });
          const verified = transferDrainHost({ host_exit: refreshed });
          if (!verified || verified.close_id !== expectedCloseId || typeof verified.can_retry !== 'boolean') {
            throw new Error('后台关闭状态未能对应本次移交，请保留当前账户并重新读取状态。');
          }
          drainHost = verified;
          field('result').textContent = describeTransferDrain({ host_exit: verified });
        } else field('result').textContent = '当前状态已读取。';
      } else {
        let body = { command_key: newCommandKey() }, endpoint = action;
        if (action === 'request') {
          endpoint = 'target-request';
          body = { ...body, target_name: field('target').value.trim(), profile_id: field('profile').value.trim(), account_id: field('account').value.trim() };
        } else if (action === 'prepare') {
          const parsed = parse('request');
          body = { ...body, target_request: parsed.request || parsed, confirmed_target_request_sha256: sha('target-sha') };
        } else if (action === 'export') {
          showState(await get('/api/profile-backup/transfer/status', { timeoutMs: 20000 }));
          if (!current?.transfer_id || !['SOURCE_PREPARED', 'SOURCE_RETIRED'].includes(current.phase)) {
            throw new Error('请先独立核对新的目标请求并准备移交；前次目标恢复完成不代表本次源移交已准备。');
          }
          body.transfer_id = current.transfer_id;
        } else if (action === 'receipt') {
          endpoint = 'export';
          const id = field('receipt-id').value.trim();
          if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(id)) {
            throw new Error('请输入完整的原迁移编号。');
          }
          body = { ...body, transfer_id: id, receipt_only: true };
        } else if (action === 'import') {
          const parsed = parse('package');
          body = { ...body, bundle_ref: field('bundle').value.trim(), target_name: field('import-target').value.trim(),
            package: parsed.package || parsed, confirmed_source_package_sha256: sha('source-sha') };
        } else return;
        const result = await post(`/api/profile-backup/transfer/${endpoint}`, body, { timeoutMs: 60000 });
        if (action === 'request' && result?.status === 'TARGET_REQUEST_CREATED') {
          output = result.request;
          field('result').textContent = `将请求 JSON 交给源电脑，另行核对摘要：${result.request_sha256}。目标目录：${result.target_name}`;
        } else if (action === 'prepare') {
          showState(result);
          drainHost = result.host_drain?.status === 'READY' ? null : transferDrainHost(result);
          field('result').textContent = result.phase === 'SOURCE_RETIRED'
            ? '源账户已经退休，可取回原移交文件。'
            : result.host_drain?.status === 'READY'
              ? '目标绑定已记录，原后台已安全结束。点击生成最终移交文件；此时还没有完整移交包。'
              : `目标绑定已记录。${describeTransferDrain(result)}`;
        } else if (action === 'export' && result?.status === 'SOURCE_RETIRED') {
          showState({ ...result.state, backup_directory: result.backup_directory });
          output = result.package;
          field('result').textContent = `源账户已退休。保存 JSON，并另行核对摘要：${result.package_sha256}。从 ${result.backup_directory} 复制备份目录 ${result.package.bundle_ref} 到目标电脑。`;
        } else if (action === 'receipt' && result?.status === 'HISTORICAL_TRANSFER_PACKAGE') {
          showState({ ...result.state, backup_directory: result.backup_directory });
          output = result.package;
          field('result').textContent = `已取回原迁移 ${result.package_transfer_id} 的历史包，摘要：${result.package_sha256}。当前状态保持 ${result.state.phase}；没有发起新迁移或恢复旧账户执行。`;
        } else if (action === 'export' && result?.status === 'SOURCE_DRAINING') {
          drainHost = transferDrainHost(result);
          field('result').textContent = describeTransferDrain(result);
        } else if (action === 'import' && result?.status === 'IMPORTED_PENDING_RESTORE') {
          field('result').textContent = `${result.replayed ? '已取回同一次导入记录' : '来源已核验'}，尚未启用账户。先查询目标 ${result.target_name} 的恢复状态；尚未创建时才检查备份 ${result.bundle_ref} 并恢复，再打开目标完成原恢复核验。`;
        } else if (action === 'import' && result?.status === 'ALREADY_RESTORED') {
          field('result').textContent = `原导入 ${result.transfer_id} 已完成恢复，目标 ${result.target_name} 保持停止。没有再次恢复或启用账户；再次移交须在该目标使用新的接收请求。`;
        } else if (action === 'import' && result?.status === 'TRANSFER_IMPORT_RECEIPT_REPLAY') {
          field('result').textContent = `已取回原导入 ${result.transfer_id} 的回执。该账户当前迁移状态为 ${result.state.phase}，未回滚或重新恢复旧目标。`;
        } else throw new Error('回执未确认操作完成，请先重新读取状态。');
        if (output) {
          field('output').value = JSON.stringify(output, null, 2);
          panel.querySelector('[data-transfer="download"]').disabled = false;
        }
      }
    } catch (error) {
      field('result').textContent = error?.body?.status === 'SOURCE_CAPTURE_INCOMPLETE'
        ? `最终备份尚未完整创建，源账户保持迁移准备状态；未退休或生成移交文件。${(error.body.reasons || []).map(describeBackupFailure).join(' ')}`
        : `${errorText(error)} ${error?.message && !errorCode(error) ? error.message : ''}`;
    } finally { locked = false; button.disabled = false; updateTransferControls(); }
  });
}

mountTransferPanel();
backupSchedulePanel = mountBackupSchedule(document, {
  get, post,
  isLocked: () => busy || Boolean(unknownAction) || Boolean(restoredTarget),
  setBusy: value => { busy = value; updateControls(); },
});
bind();
updateControls();
void refreshBundles();
