import {
  renderOptimization, selectedOptimizationPreset, selectedOptimizationReviewIdentity,
  setStrategySwitchOutcomeUnknownCheck,
} from './optimization.js';
// View: 策略与草稿 (strategy).
//
// Two distinct backend concepts live behind option E's single "strategy" view,
// and keeping them apart is the whole point of this view (audit §G-1):
//
//   strategy_workspace.strategy  -> free-text draft + version metadata
//   account_configuration        -> the ~22 structured executable fields
//
// The structured, executable values are the ones the account is actually bound
// to; the workspace draft is descriptive text that drives nothing until an
// explicit runtime configuration binds it.  So this view shows both, side by
// side, and never presents the free-text draft as if it were the live
// parameters.  save_strategy accepts arbitrary text with no field validation,
// so it is offered only as a note/draft, not as a parameter editor.

import {
  activatePaperPreset, createPaperPreset, paperPresetStrategySwitchReview,
  previewPaperPresetActivation, saveStrategy,
} from '../api.js';
import { esc, known, money, num, notes, emptyState, reasonText, when } from '../terminal/format.js';
import { getState, mutate, refresh, subscribe } from '../terminal/store.js';
import { retryCommandKey, completeCommandIntent } from '../terminal/command.js';

const PRESET_CREATE_INTENT = 'create-paper-preset';
const PRESET_ACTIVATE_INTENT = 'activate-paper-preset';
const PRESET_ACTIVATION_PENDING_KEY = 'aqn:paper-preset-activation-pending';
const PRESET_CREATE_PENDING_KEY = 'aqn:paper-preset-create-pending';
const STALE_PRESET_PREVIEW_CODES = new Set([
  'PAPER_STRATEGY_SWITCH_PREVIEW_STALE',
  'PAPER_PRESET_PREVIEW_STALE',
  'PRESET_ACTIVATION_PREVIEW_STALE',
  'PAPER_PRESET_PREVIEW_REF_EXPIRED',
]);
const PRESET_DIFF_FIELDS = [
  ['risk_envelope.max_cash_fraction', '每笔订单现金上限'],
  ['risk_envelope.max_position_lots', '单标的持仓上限'],
  ['risk_envelope.minimum_listing_calendar_months', '上市满自然月门槛（BUY/ADD）'],
  ['exclude_symbols', '研究排除标的'],
  ['research_universe_max', '每轮研究标的上限'],
  ['research_interval_minutes', '研究间隔'],
  ['market_observation_interval_seconds', '行情观察间隔'],
];
// Explicit daily identity is read from the saved configuration body the
// backend serves: CONFIG/7 plus its daily /1 bundle bound to the daily /10
// policy manifest. A minute CONFIG/6, a missing or mixed bundle, or an unknown
// implementation is never promoted to daily here; the backend stays the final
// validator.
const DAILY_CONFIG_SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/7';
const DAILY_BUNDLE_SCHEMA = 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1';
const DAILY_POLICY_IMPLEMENTATION = 'paper-default-policy/10';
const DAILY_CADENCE_REFUSAL_CODE = 'PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED';
const DAILY_CADENCE_REFUSAL_MESSAGE = '该日线预设不支持修改分钟节奏，修改已拒绝，调度并未更改。';
const DAILY_CADENCE_FIELDS = new Set(['research_interval_minutes', 'market_observation_interval_seconds']);
const PRESET_OWNER_LABELS = {
  MODEL_GRANT: '模型授权', MODEL_ROUTE: '模型路由', TEAM_CAPACITY: '角色容量',
  DATA: '行情来源', MINUTE_SOURCE: '分钟行情来源', PHASE_SOURCE: '阶段行情来源',
  CALENDAR: '交易日历', PIT_RIGHTS: '历史行情授权', NEWS_RIGHTS: '新闻授权',
  POLICY_SOURCE: '执行规则', RISK: '风险校验', PROFILE_LEASE: '账户占用身份',
  SCHEDULER: '下一轮调度', LEDGER: '持仓与账本核验', PRESET_SERVICE: '预设归档服务',
};
const PRESET_BLOCKER_MESSAGES = {
  PAPER_PRESET_SERVICE_NOT_BOUND: '可执行预设服务尚未接入，因此暂不能创建、预览或激活。',
  PAPER_PRESET_WORKSPACE_PROJECTION_INVALID: '预设版本列表未通过原工作区校验，当前不能进行激活操作。',
};
let activationPreview = null;
let activationOutcomeUnknown = false;
let presetNotice = null;
let createOutcomeUnknown = false;
let createPendingBody = null;
let createPendingScopeIdentity = null;
let createRequestSequence = 0;
let presetScopeIdentity = null;
let presetScopeGeneration = 0;
let previewRequestSequence = 0;
let activationRequestSequence = 0;

function observePresetScope(state) {
  const identity = JSON.stringify({
    account_id: presetAccountId(state),
    configuration_digest: state?.account_configuration?.configuration?.digest ?? null,
    preset_configuration_digest: presetProjection(state)?.configuration_digest ?? null,
  });
  if (identity === presetScopeIdentity) return;
  presetScopeIdentity = identity;
  presetScopeGeneration++;
  previewRequestSequence++;
  presetNotice = null;
  // An unsent preview must be reviewed again after an account/configuration
  // roundtrip. A sent command keeps its exact frozen recovery identity.
  if (activationPreview && !activationOutcomeUnknown) clearActivationPreview();
}
subscribe(observePresetScope);

function restorePendingPresetCreate() {
  if (createOutcomeUnknown) return;
  let raw;
  try { raw = sessionStorage.getItem(PRESET_CREATE_PENDING_KEY); } catch { return; }
  if (!raw) return;
  createOutcomeUnknown = true;
  try {
    const stored = JSON.parse(raw), body = stored?.request_body;
    const scope = JSON.parse(stored?.scope_identity);
    if (stored?.schema !== 'AQN-PENDING-PAPER-PRESET-CREATE/1'
        || !isRecord(body) || !isRecord(body.changes) || typeof body.title !== 'string' || !body.title.trim()
        || Object.keys(body).some(key => !['title','changes','parent_preset_digest'].includes(key))
        || (Object.hasOwn(body, 'parent_preset_digest') && typeof body.parent_preset_digest !== 'string')
        || !isRecord(scope) || typeof scope.account_id !== 'string' || !scope.account_id
        || Object.keys(scope).sort().join('|') !== 'account_id|configuration_digest|preset_configuration_digest') throw new Error();
    createPendingBody = body;
    createPendingScopeIdentity = stored.scope_identity;
  } catch {
    setPresetNotice('error', '原保存请求信息不可核对', '保留的创建请求缺少原账户、配置或内容；当前不会另发保存请求。');
  }
}

function clearPendingPresetCreate() {
  createOutcomeUnknown = false;
  createPendingBody = null;
  createPendingScopeIdentity = null;
  try { sessionStorage.removeItem(PRESET_CREATE_PENDING_KEY); } catch {}
}

setStrategySwitchOutcomeUnknownCheck(() => activationOutcomeUnknown);

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function explicitSavedDailyConfiguration(configuration) {
  if (!isRecord(configuration) || configuration.schema !== DAILY_CONFIG_SCHEMA
      || !isRecord(configuration.daily_execution_bundle)) return false;
  const bundle = configuration.daily_execution_bundle;
  return bundle.schema === DAILY_BUNDLE_SCHEMA
    && isRecord(bundle.policy_manifest)
    && bundle.policy_manifest.implementation === DAILY_POLICY_IMPLEMENTATION;
}

// The saved schedule is echoed exactly as the backend stored it: no run time
// or timezone is derived from the browser clock, and an absent value stays
// unknown instead of becoming a guessed default.
function dailyScheduleText(configuration) {
  const schedule = isRecord(configuration?.schedule) ? configuration.schedule : null;
  const runTimes = Array.isArray(schedule?.run_times)
    ? schedule.run_times.filter((item) => typeof item === 'string' && item).join('、')
    : '';
  const timezone = typeof schedule?.timezone === 'string' ? schedule.timezone.trim() : '';
  return `运行时刻：${runTimes ? esc(runTimes) : '未知'}；时区：${timezone ? esc(timezone) : '未知'}`;
}

function downloadStrategyJson(record, filename) {
  let url = null;
  let link = null;
  try {
    url = URL.createObjectURL(new Blob([JSON.stringify(record, null, 2)], { type: 'application/json;charset=utf-8' }));
    link = document.createElement('a');
    link.href = url;
    link.download = filename;
    document.body?.append(link);
    link.click();
  } finally {
    link?.remove();
    if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
  }
}

function presetProjection(state) {
  const value = state?.executable_presets ?? state?.strategy_workspace?.executable_presets;
  return isRecord(value) ? value : null;
}

function presetVersions(state) {
  const projection = presetProjection(state);
  const accountId = presetAccountId(state);
  if (accountId && projection?.account_id !== accountId) return [];
  const versions = Array.isArray(projection?.versions) ? projection.versions
    : Array.isArray(projection?.presets) ? projection.presets : [];
  return versions.filter((preset) => isRecord(preset)
    && (!accountId || preset.account_id === accountId));
}

function presetVersionNumber(preset) {
  return preset?.preset_version ?? preset?.version ?? null;
}

function presetDigest(preset) {
  return typeof preset?.preset_digest === 'string' ? preset.preset_digest : '';
}

function presetPointer(projection, kind) {
  if (!projection) return { provided: false, value: null };
  for (const key of [`${kind}_reference`, kind, `${kind}_preset`]) {
    if (Object.prototype.hasOwnProperty.call(projection, key)) {
      return { provided: true, value: projection[key] };
    }
  }
  return { provided: false, value: null };
}

function pointerDigest(pointer) {
  if (typeof pointer === 'string') return pointer;
  return typeof pointer?.preset_digest === 'string' ? pointer.preset_digest : '';
}

function findPreset(state, digest) {
  return presetVersions(state).find((preset) => presetDigest(preset) === digest) || null;
}


function validListingMonths(value) {
  return Number.isSafeInteger(value) && value >= 1 && value <= 120;
}

function listingMonthsValue(value) {
  if (!isRecord(value)) return null;
  const candidate = isRecord(value.risk_envelope)
    ? value.risk_envelope.minimum_listing_calendar_months ?? value.minimum_listing_calendar_months
    : value.minimum_listing_calendar_months;
  return validListingMonths(candidate) ? candidate : null;
}

function currentListingMonths(state) {
  const projection = presetProjection(state);
  const accountId = presetAccountId(state);
  if (projection) {
    if (!accountId || projection.account_id !== accountId
        || !Object.prototype.hasOwnProperty.call(projection, 'minimum_listing_calendar_months')) return null;
    return validListingMonths(projection.minimum_listing_calendar_months)
      ? projection.minimum_listing_calendar_months : null;
  }
  const configuration = state?.account_configuration?.configuration;
  if (!isRecord(configuration)) return null;
  const value = listingMonthsValue(configuration);
  if (value !== null) return value;
  const hasExplicitValue = (isRecord(configuration.risk_envelope)
    && Object.prototype.hasOwnProperty.call(configuration.risk_envelope, 'minimum_listing_calendar_months'))
    || Object.prototype.hasOwnProperty.call(configuration, 'minimum_listing_calendar_months');
  return hasExplicitValue ? null : 12;
}

function presetParentDigest(preset) {
  if (!isRecord(preset)) return undefined;
  if (Object.prototype.hasOwnProperty.call(preset, 'parent')) {
    if (preset.parent === null) return null;
    if (isRecord(preset.parent) && typeof preset.parent.preset_digest === 'string'
        && preset.parent.preset_digest) return preset.parent.preset_digest;
    if (typeof preset.parent === 'string' && preset.parent) return preset.parent;
    return undefined;
  }
  if (typeof preset.parent_preset_digest === 'string' && preset.parent_preset_digest) {
    return preset.parent_preset_digest;
  }
  return undefined;
}

function baseListingMonths(state, preset) {
  const parentDigest = presetParentDigest(preset);
  if (parentDigest === undefined) return null;
  if (parentDigest === null) return currentListingMonths(state);
  const parent = findPreset(state, parentDigest);
  if (!parent || parent.account_id !== presetAccountId(state)) return null;
  const current = state?.account_configuration?.configuration;
  const projection = presetProjection(state);
  const currentDigest = projection?.configuration_digest ?? current?.digest;
  if (parent.configuration_digest && parent.configuration_digest === currentDigest) {
    return currentListingMonths(state);
  }
  return listingMonthsValue(parent.typed_configuration);
}

function presetAccountId(state) {
  const id = state?.account_setup?.account?.account_id;
  return typeof id === 'string' ? id : '';
}

function presetSelectionIdentity(state, digest, origin) {
  const projection = presetProjection(state);
  const preset = findPreset(state, digest);
  return JSON.stringify({
    account_id: presetAccountId(state),
    account_configuration_digest: projection?.configuration_digest
      ?? state?.account_configuration?.configuration?.digest ?? null,
    preset_digest: digest,
    preset_version: presetVersionNumber(preset),
    active_reference: presetPointer(projection, 'active').value ?? null,
    pending_reference: presetPointer(projection, 'pending').value ?? null,
    optimization_selection: origin === 'optimization'
      ? selectedOptimizationReviewIdentity(state) : null,
  });
}

function presetContextIdentity(state, digest, origin) {
  const projection = presetProjection(state);
  const preset = findPreset(state, digest);
  const active = presetPointer(projection, 'active');
  const pending = presetPointer(projection, 'pending');
  return JSON.stringify({
    account_id: presetAccountId(state),
    account_configuration_digest: projection?.configuration_digest
      ?? state.account_configuration?.configuration?.digest ?? null,
    preset_digest: digest,
    preset_status: preset?.qualification_status || preset?.lifecycle_status || preset?.state || null,
    preset_blockers: preset?.blockers || [],
    active_reference: active.value ?? null,
    pending_reference: pending.value ?? null,
    activation: projection?.activation ?? null,
    qualification: projection?.qualification ?? null,
    generation: projection?.generation ?? projection?.projection_generation ?? null,
    event_head: projection?.event_head ?? null,
    blockers: projection?.blockers || [],
    optimization_selection: origin === 'optimization'
      ? selectedOptimizationReviewIdentity(state) : null,
  });
}

function setPresetNotice(kind, title, text, blockers = [], receipt = null) {
  presetNotice = {
    kind, title, text, blockers: Array.isArray(blockers) ? blockers : [],
    receipt: isRecord(receipt) ? receipt : null,
  };
}

function persistUnknownActivationPreview(preview) {
  const review = preview?.strategySwitchReview;
  const strategySwitchRequired = review?.required !== false;
  if (!preview || (!review?.available && strategySwitchRequired) || !preview.requestBody) return;
  const stored = {
    schema: 'AQN-PENDING-PAPER-PRESET-ACTIVATION/2',
    account_id: preview.accountId,
    preview_ref: preview.previewRef,
    preset_digest: preview.presetDigest,
    diff: preview.diff,
    typed_configuration: preview.typedConfiguration || null,
    parent_preset_digest: preview.parentPresetDigest,
    strategy_switch_required: strategySwitchRequired,
    target_strategy_version: preview.targetStrategyVersion,
    strategy_switch_snapshot: review.available ? review.snapshot : null,
    old_order_disposition_options: review.available ? review.choices : [],
    old_order_disposition: preview.oldOrderDisposition,
    request_body: preview.requestBody,
    origin: preview.origin,
    expires_in_seconds: preview.expiresInSeconds,
  };
  try { sessionStorage.setItem(PRESET_ACTIVATION_PENDING_KEY, JSON.stringify(stored)); } catch {}
}

function blockUnknownActivationRecovery() {
  activationOutcomeUnknown = true;
  setPresetNotice('error', '策略切换结果恢复信息无效',
    '浏览器保留了未确认的预约请求，但其原始预览或处置选择无法核验。为避免重复预约，当前不能创建新预览或批准候选。');
}

function restoreUnknownActivationPreview(state) {
  if (activationPreview) return;
  let raw = null;
  try { raw = sessionStorage.getItem(PRESET_ACTIVATION_PENDING_KEY); } catch { return; }
  if (!raw) return;
  try {
    const stored = JSON.parse(raw);
    const isLegacy = stored?.schema === 'AQN-PENDING-PAPER-PRESET-ACTIVATION/1';
    const isCurrent = stored?.schema === 'AQN-PENDING-PAPER-PRESET-ACTIVATION/2';
    const switchRequired = isLegacy || stored?.strategy_switch_required !== false;
    const expectedRequestKeys = switchRequired
      ? 'old_order_disposition|preview_ref' : 'preview_ref';
    if (!isRecord(stored) || (!isLegacy && !isCurrent)
        || typeof stored.account_id !== 'string' || !stored.account_id
        || typeof stored.preview_ref !== 'string' || stored.preview_ref.length < 32
        || typeof stored.preset_digest !== 'string' || !stored.preset_digest
        || !['strategy','optimization'].includes(stored.origin)
        || !Number.isSafeInteger(stored.expires_in_seconds) || stored.expires_in_seconds < 1
        || !Array.isArray(stored.old_order_disposition_options)
        || !isRecord(stored.request_body)
        || Object.keys(stored.request_body).sort().join('|') !== expectedRequestKeys
        || stored.request_body.preview_ref !== stored.preview_ref
        || (switchRequired && (stored.request_body.old_order_disposition !== stored.old_order_disposition
          || !stored.old_order_disposition_options.includes(stored.old_order_disposition)
          || !isRecord(stored.strategy_switch_snapshot)))
        || (!switchRequired && (stored.old_order_disposition !== ''
          || stored.old_order_disposition_options.length !== 0
          || stored.strategy_switch_snapshot !== null
          || typeof stored.target_strategy_version !== 'string' || !stored.target_strategy_version))
        || (isCurrent && stored.typed_configuration !== null && !isRecord(stored.typed_configuration))) {
      blockUnknownActivationRecovery();
      return;
    }
    let strategySwitchReview;
    if (switchRequired) {
      strategySwitchReview = paperPresetStrategySwitchReview({
        state: 'PREVIEW_AVAILABLE',
        preview_ref: stored.preview_ref,
        expires_in_seconds: stored.expires_in_seconds,
        preset: {account_id: stored.account_id},
        strategy_switch_snapshot: stored.strategy_switch_snapshot,
        old_order_disposition_options: stored.old_order_disposition_options,
      });
    } else {
      strategySwitchReview = {available: false, required: false, snapshot: null, choices: []};
    }
    if (!strategySwitchReview.available || !renderPresetDiff(stored.diff).valid) {
      if (!strategySwitchReview.available && strategySwitchReview.required === false) {
        // A no-switch preview is valid without an order snapshot.
      } else {
        blockUnknownActivationRecovery();
        return;
      }
    }
    if (!renderPresetDiff(stored.diff).valid) {
      blockUnknownActivationRecovery();
      return;
    }
    activationPreview = {
      previewRef: stored.preview_ref,
      accountId: stored.account_id,
      presetDigest: stored.preset_digest,
      diff: stored.diff,
      typedConfiguration: isRecord(stored.typed_configuration) ? stored.typed_configuration : null,
      parentPresetDigest: Object.prototype.hasOwnProperty.call(stored, 'parent_preset_digest')
        ? stored.parent_preset_digest : undefined,
      strategySwitchReview,
      oldOrderDisposition: stored.old_order_disposition,
      confirmedDisposition: stored.old_order_disposition,
      requestBody: stored.request_body,
      origin: stored.origin,
      expiresInSeconds: stored.expires_in_seconds,
      expiresAt: null,
      contextIdentity: null,
      targetStrategyVersion: stored.target_strategy_version || findPreset(state, stored.preset_digest)?.strategy_version || null,
    };
    activationOutcomeUnknown = true;
    if (presetAccountId(state) !== stored.account_id) {
      setPresetNotice('warning', '原账户切换结果尚未确认',
        `此原请求绑定账户 ${stored.account_id}。请切回原账户后用原预览、处置选择和命令重试；当前账户不可重试。`);
    }
  } catch {
    blockUnknownActivationRecovery();
  }
}

function completePresetCommand(intent, body) {
  completeCommandIntent(intent, body);
}

function clearActivationPreview({ completeCommand = true } = {}) {
  if (completeCommand && activationPreview?.requestBody && !activationOutcomeUnknown) {
    completePresetCommand(PRESET_ACTIVATE_INTENT, activationPreview.requestBody);
  }
  try { sessionStorage.removeItem(PRESET_ACTIVATION_PENDING_KEY); } catch {}
  activationPreview = null;
  activationOutcomeUnknown = false;
}

function invalidateActivationPreviewForState(state) {
  if (!activationPreview) return;
  if (activationOutcomeUnknown) {
    if (presetAccountId(state) !== activationPreview.accountId) {
      setPresetNotice(
        'warning', '原账户切换结果尚未确认',
        `原请求绑定账户 ${activationPreview.accountId}。请切回该账户后，用原预览、原处置选择和原命令核对；当前账户不可重试。`,
      );
    }
    return;
  }
  if (!activationPreview.contextIdentity) return;
  const expected = activationPreview.contextIdentity;
  const current = presetContextIdentity(state, activationPreview.presetDigest, activationPreview.origin);
  if (current !== expected || (activationPreview.expiresAt && Date.now() >= activationPreview.expiresAt)) {
    clearActivationPreview();
    setPresetNotice('warning', '预览已失效', '预设、账户或原 owner 状态发生变化，必须重新查看差异后再确认。');
  }
}

function presetOwnerLabel(owner) {
  return PRESET_OWNER_LABELS[owner] || (typeof owner === 'string' && owner ? owner : '原资格 owner');
}

function presetBlockersMarkup(blockers) {
  if (!Array.isArray(blockers) || !blockers.length) return '';
  const rows = blockers.map((blocker) => {
    const item = isRecord(blocker) ? blocker : { code: String(blocker) };
    const code = typeof item.code === 'string' ? item.code
      : typeof item.reason_code === 'string' ? item.reason_code
        : typeof item.reason === 'string' ? item.reason : 'OWNER_BLOCKER_UNKNOWN';
    const owner = item.owner || (code.startsWith('PAPER_PRESET_') ? 'PRESET_SERVICE' : '');
    const human = typeof item.message === 'string' && item.message.trim()
      ? item.message.trim()
      : PRESET_BLOCKER_MESSAGES[code] || (reasonText(code) !== code
        ? reasonText(code) : `${presetOwnerLabel(owner)}尚未通过原 owner 核验`);
    return `<li><strong>${esc(presetOwnerLabel(owner))}：</strong>${esc(human)} <code>${esc(code)}</code></li>`;
  }).join('');
  return `<ul class="field-hint preset-blockers">${rows}</ul>`;
}

function presetNoticeMarkup() {
  if (!presetNotice) return '';
  const cls = presetNotice.kind === 'error' || presetNotice.kind === 'warning'
    ? 'pill-warning' : 'pill-neutral';
  return `<div class="field-hint preset-message" role="status"><span class="pill ${cls}">${esc(presetNotice.title)}</span>
    <p>${esc(presetNotice.text)}</p>${presetBlockersMarkup(presetNotice.blockers)}
    ${presetNotice.receipt ? `<details><summary>原 Scheduler 预约回执（原始字段）</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(presetNotice.receipt, null, 2))}</pre></details>` : ''}</div>`;
}

function presetLifecycleLabel(preset) {
  const status = preset?.qualification_status || preset?.qualification?.status
    || preset?.lifecycle_status || preset?.state || preset?.status;
  const labels = {
    DRAFT: '草稿版本；尚无 owner 资格',
    QUALIFIED: '原 owner 报告已核验；激活前仍需复核',
    NOT_READY: '资格阻断', REVOKED: '资格已撤销', EXPIRED: '资格已过期',
    ACTIVE: '已记录为当前配置引用', PENDING: '等待下一未认领轮次',
  };
  return labels[status] || '资格状态未知；需由原 owner 预览核验';
}

function presetValueText(value) {
  if (value === undefined) return '沿用基础版本（未显式覆盖）';
  if (value === null) return '未设置';
  if (Array.isArray(value)) return value.length ? value.join('、') : '无';
  if (isRecord(value)) return Object.entries(value).map(([key, item]) => `${key}：${presetValueText(item)}`).join('；');
  if (typeof value === 'boolean') return value ? '是' : '否';
  return String(value);
}

function getPresetPathValue(value, path) {
  const [root, field] = path.split('.');
  if (root === 'risk_envelope') {
    return isRecord(value?.risk_envelope) && Object.prototype.hasOwnProperty.call(value.risk_envelope, field)
      ? value.risk_envelope[field] : value?.[field];
  }
  return path.split('.').reduce((current, key) => isRecord(current) ? current[key] : undefined, value);
}

function canonicalPresetDiffPath(value) {
  const aliases = {
    max_cash_fraction: 'risk_envelope.max_cash_fraction',
    max_position_lots: 'risk_envelope.max_position_lots',
    minimum_listing_calendar_months: 'risk_envelope.minimum_listing_calendar_months',
    'risk.max_cash_fraction': 'risk_envelope.max_cash_fraction',
    'risk.max_position_lots': 'risk_envelope.max_position_lots',
    'risk.minimum_listing_calendar_months': 'risk_envelope.minimum_listing_calendar_months',
  };
  const path = typeof value === 'string' ? value : '';
  const canonical = aliases[path] || path;
  return PRESET_DIFF_FIELDS.some(([key]) => key === canonical) ? canonical : '';
}

function unwrapPresetDiffValue(value) {
  if (!isRecord(value) || !Object.prototype.hasOwnProperty.call(value, 'present')) {
    return { valid: true, value };
  }
  if (typeof value.present !== 'boolean') return { valid: false, value: undefined };
  if (!value.present) {
    return { valid: !Object.prototype.hasOwnProperty.call(value, 'value'), value: undefined };
  }
  if (!Object.prototype.hasOwnProperty.call(value, 'value')) return { valid: false, value: undefined };
  return { valid: true, value: value.value };
}

function effectivePresetDiffValue(path, value) {
  const normalized = unwrapPresetDiffValue(value);
  if (!normalized.valid) return normalized;
  if (path === 'risk_envelope.minimum_listing_calendar_months'
      && normalized.value === undefined) {
    // Legacy CONFIG bodies may omit this field; the risk owner defines the
    // effective runtime value as 12 without rewriting their stored digest.
    return { valid: true, value: 12 };
  }
  return normalized;
}

function collectPresetDiff(diff) {
  const rows = [];
  let recognized = false;
  let invalid = false;
  const push = (path, before, after) => {
    const canonical = canonicalPresetDiffPath(path);
    if (!canonical) { invalid = true; return; }
    const normalizedBefore = effectivePresetDiffValue(canonical, before);
    const normalizedAfter = effectivePresetDiffValue(canonical, after);
    if (!normalizedBefore.valid || !normalizedAfter.valid) { invalid = true; return; }
    if (JSON.stringify(normalizedBefore.value) === JSON.stringify(normalizedAfter.value)) return;
    if (!rows.some((row) => row.path === canonical)) {
      rows.push({ path: canonical, before: normalizedBefore.value, after: normalizedAfter.value });
    }
  };
  const pushRiskEnvelopePair = (before, after) => {
    if (!isRecord(before) || !isRecord(after)) { invalid = true; return; }
    recognized = true;
    for (const path of ['risk_envelope.max_cash_fraction', 'risk_envelope.max_position_lots', 'risk_envelope.minimum_listing_calendar_months']) {
      push(path, getPresetPathValue(before, path.slice('risk_envelope.'.length)),
        getPresetPathValue(after, path.slice('risk_envelope.'.length)));
    }
  };
  const unwrapConfiguration = (value) => {
    if (isRecord(value?.account_configuration?.body)) return value.account_configuration.body;
    if (isRecord(value?.configuration?.body)) return value.configuration.body;
    if (isRecord(value?.body)) return value.body;
    return value;
  };
  const addFullConfigurationPair = (before, after) => {
    if (!isRecord(before) || !isRecord(after)) { invalid = true; return; }
    before = unwrapConfiguration(before);
    after = unwrapConfiguration(after);
    recognized = true;
    for (const [path] of PRESET_DIFF_FIELDS) {
      push(path, getPresetPathValue(before, path), getPresetPathValue(after, path));
    }
  };
  const changes = Array.isArray(diff?.changes) ? diff.changes
    : Array.isArray(diff?.fields) ? diff.fields
      : Array.isArray(diff?.changed_fields) ? diff.changed_fields : null;
  if (changes) {
    recognized = true;
    for (const change of changes) {
      if (!isRecord(change)) { invalid = true; continue; }
      const path = change.path || change.field;
      const before = Object.prototype.hasOwnProperty.call(change, 'before') ? change.before : change.from;
      const after = Object.prototype.hasOwnProperty.call(change, 'after') ? change.after : change.to;
      if (path === 'risk_envelope') pushRiskEnvelopePair(before, after);
      else push(path, before, after);
    }
  } else if (isRecord(diff) && isRecord(diff.before) && isRecord(diff.after)) {
    addFullConfigurationPair(diff.before, diff.after);
  } else if (isRecord(diff)) {
    const entries = Object.entries(diff);
    if (!entries.length) recognized = true;
    for (const [path, pair] of entries) {
      if (path === 'risk_envelope' && isRecord(pair)
        && Object.prototype.hasOwnProperty.call(pair, 'before')
        && Object.prototype.hasOwnProperty.call(pair, 'after')) {
        pushRiskEnvelopePair(pair.before, pair.after);
        continue;
      }
      const canonical = canonicalPresetDiffPath(path);
      if (!canonical) { invalid = true; continue; }
      if (!isRecord(pair) || !Object.prototype.hasOwnProperty.call(pair, 'before')
        || !Object.prototype.hasOwnProperty.call(pair, 'after')) {
        invalid = true;
        continue;
      }
      recognized = true;
      push(canonical, pair.before, pair.after);
    }
  }
  return { rows, valid: recognized && !invalid };
}

function renderPresetDiff(diff) {
  const result = collectPresetDiff(diff);
  if (!result.valid) {
    return { valid: false, html: '<p class="lock-hint">服务器返回的差异包含无法识别的类型字段；确认已锁定，请重新读取状态。</p>' };
  }
  if (!result.rows.length) {
    return { valid: true, html: '<p class="field-hint">风险、研究范围和节奏与所选基础版本相同；本次仍须原 owner 复核并由你明确确认。</p>' };
  }
  const labels = new Map(PRESET_DIFF_FIELDS);
  const rows = result.rows.map(({ path, before, after }) => `<tr>
    <th scope="row">${esc(labels.get(path))}</th>
    <td>${esc(presetValueText(before))}</td><td>${esc(presetValueText(after))}</td>
  </tr>`).join('');
  return { valid: true, html: `<div class="table-wrap"><table class="data-table preset-diff">
    <caption>服务器核验的风险、范围与节奏差异</caption><thead><tr><th>参数</th><th>当前基础</th><th>预设变更后</th></tr></thead>
    <tbody>${rows}</tbody></table></div>` };
}


function listingMonthsPreviewReview(preview, state) {
  const selected = findPreset(state, preview?.presetDigest);
  const typedConfiguration = isRecord(preview?.typedConfiguration)
    ? preview.typedConfiguration : selected?.typed_configuration;
  const target = listingMonthsValue(typedConfiguration);
  const projectedTarget = listingMonthsValue(selected?.typed_configuration);
  const selectedParentDigest = presetParentDigest(selected);
  const previewParentDigest = preview?.parentPresetDigest;
  const parentDigest = previewParentDigest === undefined
    ? selectedParentDigest : previewParentDigest;
  if (!selected || selected.account_id !== preview?.accountId
      || !validListingMonths(target) || projectedTarget !== target
      || selectedParentDigest === undefined || parentDigest !== selectedParentDigest) {
    return {
      complete: false,
      html: '<div class="lock-hint" role="status"><strong>挂牌月数差异尚未通过服务端配置核对。</strong><br>当前账户预设、父版本引用或原 owner 返回的 typed_configuration 缺失或不一致；批准入口保持锁定。</div>',
    };
  }
  const before = baseListingMonths(state, selected);
  const diff = collectPresetDiff(preview.diff);
  if (before === null || !validListingMonths(before) || !diff.valid) {
    return {
      complete: false,
      html: '<div class="lock-hint" role="status"><strong>挂牌月数差异尚未通过服务端配置核对。</strong><br>无法从当前有效配置或同账户父版本 typed_configuration 确认基础值，或服务器 field_diff 格式不完整；批准入口保持锁定。</div>',
    };
  }
  const row = diff.rows.find((item) => item.path === 'risk_envelope.minimum_listing_calendar_months');
  if (before === target && !row) {
    return {
      complete: true,
      html: `<p class="field-hint">原 owner 返回的 typed_configuration 为 ${target} 个自然月，与当前基础版本的有效值相同；field_diff 未列出该字段变化。</p>`,
    };
  }
  if (row && before !== target && validListingMonths(row.before)
      && validListingMonths(row.after) && row.before === before && row.after === target) {
    return { complete: true, html: '' };
  }
  const fieldDiffText = row
    ? `${row.before} → ${row.after} 个自然月`
    : '未列出月龄字段';
  return {
    complete: false,
    html: `<div class="lock-hint" role="status"><strong>挂牌月数差异尚未通过服务端配置核对。</strong><br>同账户基础值为 ${before}，原 owner typed_configuration 为 ${target}，field_diff 为 ${esc(fieldDiffText)}。批准入口只在服务端前后值与基础版本、类型化配置一致时开放。</div>`,
  };
}

function renderStrategySwitchSnapshot(review) {
  if (review?.required === false) {
    return `<section class="strategy-switch-snapshot" aria-label="账户预设批准范围"><h3>同策略版本参数变更</h3><p>目标策略版本与当前绑定版本一致；本次不切换策略，也不处理旧委托。参数差异仍由以上原 owner 预览核验，批准后仅预约原 Scheduler 下一未认领轮次。</p></section>`;
  }
  if (!review?.available) {
    const reason = review?.reason || 'PAPER_STRATEGY_SWITCH_REVIEW_UNAVAILABLE';
    return `<div class="lock-hint" role="status"><strong>策略切换暂不可用。</strong>服务端未提供完整、同账户的策略切换快照和处置选项（${esc(reason)}）。保留当前预览供查看；不会调用旧的二字段确认路径代替切换审阅。</div>`;
  }
  const snapshot = review.snapshot;
  const orders = snapshot.old_orders;
  const positions = snapshot.positions;
  const orderDetails = orders.length
    ? orders.map((item) => `<details><summary>旧委托 ${esc(item.order_id)}</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(item.order, null, 2))}</pre></details>`).join('')
    : '<p>该快照记录的旧委托列表为空。</p>';
  return `<section class="strategy-switch-snapshot" aria-label="账户切换审阅快照">
    <h3>同账户策略切换审阅</h3>
    <p>以下内容来自服务端当前账户快照。确认前若账本、策略、旧委托或持仓变化，预览会失效。</p>
    <dl class="deflist">
      <dt>账户</dt><dd>${esc(snapshot.account_id)}</dd>
      <dt>当前策略版本</dt><dd>${esc(snapshot.current_strategy_version)}</dd>
      <dt>账本版本</dt><dd>${esc(snapshot.ledger_version)}</dd>
      <dt>旧委托快照摘要</dt><dd><code>${esc(snapshot.old_order_snapshot_digest)}</code></dd>
      <dt>持仓快照摘要</dt><dd><code>${esc(snapshot.positions_digest)}</code></dd>
      <dt>Broker / Live 能力</dt><dd>${snapshot.broker_capability === false && snapshot.live_capability === false ? '均为 false' : '未知'}</dd>
    </dl>
    <details><summary>已审阅的旧委托（${orders.length}）</summary>${orderDetails}</details>
    <details><summary>已审阅的持仓原始记录（${positions.length}）</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(positions, null, 2))}</pre></details>
  </section>`;
}

function classifyStrategySwitchPreview(preview, state, accountId) {
  const review = paperPresetStrategySwitchReview(preview);
  if (review.available) {
    return review.snapshot.account_id === accountId
      ? {...review, required: true}
      : {available: false, required: true, reason: 'PAPER_STRATEGY_SWITCH_ACCOUNT_MISMATCH'};
  }
  const hasSwitchPayload = preview?.strategy_switch_snapshot != null
    || preview?.old_order_disposition_options != null;
  const currentVersion = state?.account_configuration?.configuration?.strategy_version;
  const targetVersion = preview?.preset?.strategy_version;
  if (!hasSwitchPayload && typeof currentVersion === 'string' && currentVersion
      && typeof targetVersion === 'string' && targetVersion === currentVersion) {
    return {available: false, required: false, snapshot: null, choices: []};
  }
  return {...review, required: true};
}

function dispositionExplanation(value) {
  if (value === 'KEEP_OLD_ORDERS') {
    return '保留现有持仓；新策略下一研究轮接管。保留旧单按原规则继续处理';
  }
  if (value === 'CANCEL_PENDING_OLD_ORDERS') {
    return '在切换时请求撤销已审阅旧单中仍可撤的未成交余量；已成交部分和现有持仓保留；不可撤或失败项单独显示';
  }
  return '';
}

function marketPaperPresetSuffix(preset) {
  return preset?.strategy_version === 'market-paper@1' ? ' · 行情执行（模拟） · market-paper@1' : '';
}

function currentProjectionText(pointer, state, absentText) {
  if (!pointer.provided) return absentText;
  const digest = pointerDigest(pointer.value);
  if (!pointer.value) return '尚无此类预设引用；现有账户配置与账本保持原样。';
  const preset = findPreset(state, digest);
  const version = presetVersionNumber(preset) || pointer.value?.version || pointer.value?.preset_version;
  const title = preset?.title || pointer.value?.title || (version ? `v${version}` : '已记录的预设');
  const task = pointer.value?.effective_task_key || pointer.value?.task_key || '';
  return `${title}${marketPaperPresetSuffix(preset)}${task ? ` · 轮次 ${task}` : ''}`;
}

function renderPresetVersionTable(versions, accountId) {
  if (!versions.length) return emptyState('◇', '暂无类型化预设版本', '保存自由文本草稿不会创建可执行预设。');
  const rows = versions.slice().sort((a, b) => Number(presetVersionNumber(b) || 0) - Number(presetVersionNumber(a) || 0)).map((preset) => {
    const version = presetVersionNumber(preset) ?? '—';
    const parentDigest = typeof preset.parent_preset_digest === 'string' ? preset.parent_preset_digest
      : typeof preset.parent === 'string' ? preset.parent : preset.parent?.preset_digest;
    const parentVersion = presetVersionNumber(findPreset({ executable_presets: { versions } }, parentDigest));
    const parent = parentDigest ? (parentVersion ? `v${parentVersion}` : `父版本 ${parentDigest.slice(0, 12)}…`) : '当前账户配置';
    const digest = presetDigest(preset);
    return `<tr><td>v${known(version)}</td><td>${known(preset.title)}${marketPaperPresetSuffix(preset)}</td>
      <td>${esc(presetLifecycleLabel(preset))}${presetBlockersMarkup(preset.blockers)}</td><td>${esc(parent)}</td>
      <td><code>${esc(digest ? `${digest.slice(0, 12)}…` : '摘要未知')}</code></td>
      <td>${esc(when(preset.created_at))}</td><td><button type="button" class="btn btn-sm" data-act="load-strategy" data-export-preset-digest="${esc(digest)}" data-export-account-id="${esc(accountId)}" ${digest && accountId ? '' : 'disabled title="预设摘要或账户范围未知"'}>导出 JSON</button></td></tr>`;
  }).join('');
  return `<div class="table-wrap"><table class="data-table"><caption>同账户不可变类型化预设版本</caption>
    <thead><tr><th>版本</th><th>标题</th><th>资格</th><th>来源</th><th>预设摘要</th><th>创建时间</th><th>操作</th></tr></thead>
    <tbody>${rows}</tbody></table></div>`;
}

function scheduleTable(configuration) {
  const schedule = configuration?.schedule;
  if (!schedule) return '<p class="field-hint">配置中不含调度明细。</p>';
  const rows = [
    ['调度 ID', schedule.schedule_id],
    ['版本', schedule.version],
    ['日历', schedule.calendar_id],
    ['运行时刻', Array.isArray(schedule.run_times) ? schedule.run_times.join('、') : ''],
    ['窗口', schedule.window_start && schedule.window_end ? `${schedule.window_start} – ${schedule.window_end}` : ''],
    ['冻结时间', schedule.freeze_time],
    ['交易日', Array.isArray(schedule.trading_days) ? schedule.trading_days.join('、') : ''],
    ['时区', schedule.timezone],
    ['最大迟到（秒）', schedule.max_lateness_seconds],
  ];
  return `<dl class="deflist">${rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${known(v)}</dd>`).join('')}</dl>`;
}

function executableParams(configuration) {
  if (!configuration) {
    return emptyState('◇', '尚未配置执行参数', '请先在「资源与首次引导」完成配置。');
  }
  const symbols = Array.isArray(configuration.symbols) ? configuration.symbols : [];
  const listingMonths = currentListingMonths(getState() || {});
  const rows = [
    ['策略版本', configuration.strategy_version],
    ['政策 ID', configuration.policy_id],
    ['标的概览', symbols.length
      ? `${symbols.length} 个标的 · ${symbols.length > 8 ? '仅预览前 8 个：' : ''}${symbols.slice(0, 8).join('、')}`
      : ''],
    ['模型', configuration.model_name],
    ['模型 Provider', configuration.model_provider_id],
    ['数据绑定', configuration.data_binding_id],
    ['时钟绑定', configuration.clock_binding_id],
    ['上市满自然月门槛（仅 BUY/ADD）', listingMonths === null ? '未知' : `${listingMonths} 个自然月`],
  ];
  const digestRows = [
    ['策略摘要', configuration.policy_digest],
    ['日历摘要', configuration.calendar_digest],
    ['配置摘要', configuration.digest],
  ];
  return `<dl class="deflist">${rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${known(v)}</dd>`).join('')}</dl>
    ${symbols.length > 8 ? `<details class="advanced-config" data-symbol-list><summary>完整标的列表（${symbols.length}）</summary><p style="overflow-wrap:anywhere">${symbols.map(esc).join('、')}</p></details>` : ''}
    <details class="advanced-config" style="margin-top:12px"><summary>摘要值（用于审计比对）</summary>
      <dl class="deflist" style="margin-top:8px">${digestRows.map(([k, v]) => `<dt>${esc(k)}</dt><dd style="word-break:break-all;font-size:var(--text-xs)">${known(v)}</dd>`).join('')}</dl>
      <div class="field-hint" style="margin-top:8px">摘要由后端计算；界面只展示，不接受手工输入。</div>
    </details>`;
}

function versionsTable(workspace, accountId) {
  const strategy = workspace?.strategy || {};
  const versions = Array.isArray(strategy.versions) ? strategy.versions : [];
  if (!versions.length) return emptyState('◇', '还没有策略版本');
  const bound = strategy.bound_execution_version;
  const hasBoundVersion = bound != null && String(bound).trim() !== ''
    && Number.isInteger(Number(bound)) && Number(bound) >= 0;

  return `<div class="table-wrap"><table class="data-table">
    <caption class="sr-only">策略版本</caption>
    <thead><tr><th>版本</th><th>标题</th><th>状态</th><th>作者</th><th>创建时间</th><th>绑定</th><th>操作</th></tr></thead>
    <tbody>${versions.slice().reverse().map((v) => `<tr>
      <td class="tabular-nums">v${known(v.version)}</td>
      <td>${known(v.title)}</td>
      <td><span class="pill ${v.state === 'DRAFT' ? 'pill-warning' : 'pill-positive'}">${known(v.state)}</span></td>
      <td>${known(v.author)}</td>
      <td>${esc(when(v.created_at))}</td>
      <td>${hasBoundVersion && Number(v.version) === Number(bound) ? '<span class="pill pill-primary">执行中</span>' : '—'}</td>
      <td><button type="button" class="btn btn-sm" data-act="load-strategy" data-export-strategy-version="${esc(v.version)}" data-export-account-id="${esc(accountId)}" ${accountId && v.version != null ? '' : 'disabled title="版本或账户范围未知"'}>导出 JSON</button></td>
    </tr>`).join('')}</tbody></table></div>`;
}

function presetModeField({ label, modeId, inputId, hint, type = 'text', placeholder = '', defaultMode = 'INHERIT', value = '', min, max, step }, disabled) {
  const lock = disabled ? 'disabled' : '';
  const input = type === 'textarea'
    ? `<textarea id="${inputId}" class="input" rows="2" placeholder="${esc(placeholder)}" ${lock}></textarea>`
    : `<input id="${inputId}" class="input" type="${type}" placeholder="${esc(placeholder)}" value="${esc(value)}" ${min === undefined ? '' : `min="${min}"`} ${max === undefined ? '' : `max="${max}"`} ${step === undefined ? '' : `step="${step}"`} autocomplete="off" ${lock}>`;
  return `<div class="field"><label for="${modeId}">${esc(label)}</label>
    <select id="${modeId}" class="input" ${lock}>
      <option value="INHERIT" ${defaultMode === 'INHERIT' ? 'selected' : ''}>沿用基础版本</option><option value="OVERRIDE" ${defaultMode === 'OVERRIDE' ? 'selected' : ''}>明确覆盖此项</option>
    </select>${input}<div class="field-hint">${esc(hint)}</div></div>`;
}

function renderPresetDiffForm(state, projection, versions, preview) {
  if (!projection) {
    return `<section class="card"><div class="card-h"><div><span class="eyebrow">可执行预设</span><h2>版本登记与下一轮激活</h2></div></div>
      <p class="lock-hint">工作台尚未提供原 owner 的类型化预设投影。这里不会把自由文本草稿显示为可执行，也不会提供确认入口。</p></section>`;
  }
  const configuration = state.account_configuration?.configuration;
  const dailyConfiguration = explicitSavedDailyConfiguration(configuration);
  const serviceUnavailable = projection.status === 'UNAVAILABLE'
    || (Array.isArray(projection.blockers) && projection.blockers.some((blocker) => blocker === 'PAPER_PRESET_SERVICE_NOT_BOUND'
      || blocker?.code === 'PAPER_PRESET_SERVICE_NOT_BOUND'));
  const accountMatches = projection.account_id === presetAccountId(state);
  const canCreate = accountMatches && !serviceUnavailable
    && state.account_configuration?.status === 'CONFIGURED' && isRecord(configuration);
  const locked = !canCreate || Boolean(preview) || createOutcomeUnknown;
  const active = presetPointer(projection, 'active');
  const pending = presetPointer(projection, 'pending');
  const activeDigest = pointerDigest(active.value);
  const activeVersionExists = versions.some((preset) => presetDigest(preset) === activeDigest);
  const selectedDefault = activeVersionExists ? activeDigest : presetDigest(versions.at(-1));
  const usableVersions = versions.filter((preset) => presetDigest(preset));
  const versionOptions = usableVersions.map((preset) => `<option value="${esc(presetDigest(preset))}" ${presetDigest(preset) === selectedDefault ? 'selected' : ''}>
    v${known(presetVersionNumber(preset))} · ${known(preset.title)}${marketPaperPresetSuffix(preset)}
  </option>`).join('');
  const parentOptions = usableVersions.map((preset) => `<option value="${esc(presetDigest(preset))}" ${presetDigest(preset) === activeDigest ? 'selected' : ''}>
    复制 v${known(presetVersionNumber(preset))} · ${known(preset.title)}${marketPaperPresetSuffix(preset)}
  </option>`).join('');
  const blockers = Array.isArray(projection.blockers) ? projection.blockers : [];
  const selected = preview ? findPreset(state, preview.presetDigest) : null;
  const diff = preview ? renderPresetDiff(preview.diff) : null;
  const listingMonthsReview = preview ? listingMonthsPreviewReview(preview, state) : { complete: true, html: '' };
  const expiry = preview?.expiresInSeconds
    ? `本次预览由服务器限时签发，有效期 ${num(preview.expiresInSeconds)} 秒；到期必须重新预览。`
    : '本次预览由服务器限时签发；是否仍有效由服务器确认。';
  const previewAccountMatches = preview?.accountId === presetAccountId(state);
  const switchReview = preview?.strategySwitchReview;
  const noStrategySwitch = switchReview?.required === false;
  const switchChoices = switchReview?.available ? switchReview.choices : [];
  const selectedDisposition = preview?.oldOrderDisposition || '';
  const canReviewDisposition = switchReview?.available && previewAccountMatches && !activationOutcomeUnknown
    && listingMonthsReview.complete && switchChoices.includes(selectedDisposition);
  const canApproveSwitch = previewAccountMatches && diff?.valid && listingMonthsReview.complete
    && (noStrategySwitch || (switchReview?.available && switchChoices.includes(selectedDisposition)
      && preview.confirmedDisposition === selectedDisposition));
  const switchReviewMarkup = activationOutcomeUnknown && !previewAccountMatches
    ? `<div class="lock-hint" role="status">本次预约绑定账户 ${esc(preview?.accountId)}，当前账户为 ${esc(presetAccountId(state) || '未就绪')}。原结果未知；请切回原账户后用相同预览、选择和命令重试。</div>`
    : `${renderStrategySwitchSnapshot(switchReview)}${switchReview?.available ? `
        <div class="field"><label for="preset-switch-disposition">旧委托处置（必选）</label>
          <select id="preset-switch-disposition" class="input" data-preset-switch-disposition ${activationOutcomeUnknown || !previewAccountMatches ? 'disabled' : ''}>
            <option value="" ${selectedDisposition ? '' : 'selected'} disabled>请选择处置方式</option>
            ${switchChoices.map(choice => `<option value="${esc(choice)}" ${choice === selectedDisposition ? 'selected' : ''}>${choice === 'KEEP_OLD_ORDERS' ? '保留旧单' : '请求撤销可撤旧单余量'}</option>`).join('')}
          </select>
          ${selectedDisposition ? `<p class="field-hint">${esc(dispositionExplanation(selectedDisposition))}</p>` : '<p class="field-hint">选择改变会清除此前的处置确认。</p>'}
        </div>
        <p class="field-hint" role="status" data-switch-confirm-status>${activationOutcomeUnknown ? '预约请求结果尚未确认；只能重试原命令与处置选择。' : preview.confirmedDisposition === selectedDisposition && selectedDisposition ? `已复核：${esc(dispositionExplanation(selectedDisposition))}` : '选择处置后先复核，再单独批准。'}</p>` : ''}`;
  const previewCard = preview ? `<section class="card preset-activation-preview" data-preset-stage="preview">
      <div class="card-h"><div><span class="eyebrow">只读激活预览</span><h2>核对完整参数差异</h2>
        <div class="sub">${known(selected?.title)} · v${known(presetVersionNumber(selected))}${marketPaperPresetSuffix(selected)}</div></div>
      <div class="spacer"></div><span class="pill pill-warning">尚未确认</span></div>
      ${presetNoticeMarkup()}
      ${diff.html}
      ${listingMonthsReview.html}
      ${switchReviewMarkup}
      <dl class="deflist"><dt>生效安排</dt><dd>已批准后预约原 Scheduler 的下一未认领轮次；预约本身不表示已切换或已撤单。</dd></dl>
      <p class="field-hint">${esc(expiry)}</p>
      <div class="toolbar-inline">
        <button class="btn" type="button" data-act="save-strategy" data-preset-action="discard-preview" ${activationOutcomeUnknown ? 'disabled' : ''}>返回并重新审阅</button>
        ${switchReview?.available && previewAccountMatches ? `<button class="btn" type="button" data-act="save-strategy" data-preset-action="review-switch" ${canReviewDisposition ? '' : 'disabled'}>复核此处置选择</button>
        <button class="btn btn-primary" type="button" data-act="save-strategy" data-preset-action="activate" ${canApproveSwitch ? '' : 'disabled'}>${activationOutcomeUnknown ? '用同一命令重试批准' : '批准策略切换并预约下一轮'}</button>` : ''}
        ${noStrategySwitch && previewAccountMatches ? `<button class="btn btn-primary" type="button" data-act="save-strategy" data-preset-action="activate" ${canApproveSwitch ? '' : 'disabled'}>${activationOutcomeUnknown ? '用同一命令重试批准' : '本人批准参数并预约下一轮'}</button>` : ''}
      </div>
    </section>` : '';

  return `<section class="card executable-presets" data-preset-stage="versions">
    <div class="card-h"><div><span class="eyebrow">可执行预设</span><h2>同账户类型化版本</h2>
      <div class="sub">预设只保存白名单参数。原资格 owner 负责核验；保存版本本身不会启用或运行。</div></div></div>
    ${presetNoticeMarkup()}
    ${!accountMatches ? '<p class="lock-hint" role="status">预设投影与当前账户身份不匹配；当前版本、月龄值和批准操作均不可用。</p>' : ''}
    <dl class="deflist preset-activation-state">
      <dt>当前预设引用</dt><dd>${esc(currentProjectionText(active, state, '工作台未提供当前引用状态。'))}</dd>
      <dt>下一轮预设</dt><dd>${esc(currentProjectionText(pending, state, '工作台未提供待生效状态。'))}</dd>
    </dl>
    ${presetBlockersMarkup(blockers)}
    ${renderPresetVersionTable(versions, presetAccountId(state))}
  </section>

  <section class="card preset-create-form" data-preset-stage="create">
    <div class="card-h"><div><span class="eyebrow">新版本</span><h2>创建或复制编辑</h2>
      <div class="sub">每次保存追加一个不可变版本。未选择覆盖的字段沿用基础版本，不把默认值写回旧配置。</div></div></div>
    ${!canCreate ? '<p class="lock-hint">需要读取到已配置的同一 Paper 账户后，才可创建预设版本。</p>' : ''}
    ${createOutcomeUnknown ? `<div class="lock-hint" role="status">原保存结果尚未确认。只有原账户与配置一致时，才能明确重试以下冻结请求；不会使用当前表单另建版本。${createPendingBody ? `<pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(createPendingBody, null, 2))}</pre>` : '原请求内容不可核对。'}</div>` : ''}
    <div class="grid-2">
      <div class="field"><label for="preset-title">预设标题</label><input id="preset-title" class="input" autocomplete="off" ${locked ? 'disabled' : ''}></div>
      <div class="field"><label for="preset-parent-digest">基础版本</label><select id="preset-parent-digest" class="input" ${locked ? 'disabled' : ''}>
        <option value="">当前账户配置</option>${parentOptions}</select>
        <div class="field-hint">选择已有预设即复制编辑；不选择则以当前账户配置为基础。</div></div>
    </div>
    <div class="grid-2">
      ${presetModeField({label: '每笔订单现金上限', modeId: 'preset-mode-max-cash', inputId: 'preset-max-cash', type: 'number', placeholder: '例如 0.20', hint: '只在选择“明确覆盖”时提交；范围由原配置校验器复核。'}, locked)}
      ${presetModeField({label: '单标的持仓上限', modeId: 'preset-mode-max-lots', inputId: 'preset-max-lots', type: 'number', placeholder: '例如 2', hint: '只在选择“明确覆盖”时提交；必须符合原配置校验器。'}, locked)}
      ${presetModeField({label: '新股上市月数门槛', modeId: 'preset-mode-listing-months', inputId: 'preset-listing-months', type: 'number', value: '12', min: '1', max: '120', step: '1', defaultMode: 'OVERRIDE', hint: '新提案默认覆盖为 12 个自然月；上市日期加 N 个自然月，月末按当月最后一天夹取。12 是日历年，不是 252 个交易日。只阻止新的 BUY/ADD；既有受限持仓仍可按其他规则卖出。原 owner 若未在审批预览返回此字段的前后差异，批准入口会锁定。'}, locked)}
      ${presetModeField({label: '研究排除标的', modeId: 'preset-mode-exclude-symbols', inputId: 'preset-exclude-symbols', type: 'textarea', placeholder: '逗号或换行分隔；明确覆盖为空表示不排除标的', hint: '不覆盖即沿用；明确覆盖为空列表可清除排除项。'}, locked)}
      ${presetModeField({label: '每轮研究标的上限', modeId: 'preset-mode-universe-max', inputId: 'preset-universe-max', type: 'number', placeholder: '例如 8', hint: '只在选择“明确覆盖”时提交。'}, locked)}
      ${dailyConfiguration ? '' : presetModeField({label: '研究间隔（分钟）', modeId: 'preset-mode-research-interval', inputId: 'preset-research-interval', type: 'number', placeholder: '例如 15', hint: '只在选择“明确覆盖”时提交。'}, locked)}
      ${dailyConfiguration ? '' : presetModeField({label: '行情观察间隔（秒）', modeId: 'preset-mode-observation-interval', inputId: 'preset-observation-interval', type: 'number', placeholder: '例如 60', hint: '只在选择“明确覆盖”时提交。'}, locked)}
    </div>
    ${dailyConfiguration ? `<dl class="deflist preset-daily-schedule" data-preset-daily-schedule>
      <dt>已保存的调度</dt><dd>${dailyScheduleText(configuration)}</dd>
    </dl>
    <p class="field-hint" data-preset-daily-hint>日线研究按上方保存的时刻运行，不能在此修改分钟节奏。风险和研究范围仍可在本表单修改；保存新版本后，须经预览确认才能生效。</p>` : ''}
    <div class="field-hint">自由文本草稿仍保存在上方独立编辑器，不会被解析为这些字段，也不能创建或激活预设。</div>
    <div class="toolbar-inline"><button class="btn btn-primary" type="button" data-act="save-strategy" data-preset-action="create" ${!canCreate || preview || (createOutcomeUnknown && (!createPendingBody || createPendingScopeIdentity !== presetScopeIdentity)) ? 'disabled' : ''}>${createOutcomeUnknown ? '用同一命令重试保存' : '保存新的类型化版本'}</button></div>
  </section>

  <section class="card preset-preview-request" data-preset-stage="select">
    <div class="card-h"><div><span class="eyebrow">资格复核</span><h2>预览下一轮变更</h2>
      <div class="sub">预览只读；只有原 owner 返回可审阅的完整差异后，才会出现单独确认。</div></div></div>
    <div class="field"><label for="preset-version-digest">选择一个已保存版本</label><select id="preset-version-digest" class="input" ${preview || !usableVersions.length ? 'disabled' : ''}>
      ${versionOptions || '<option value="">暂无可选版本</option>'}</select></div>
    <p class="field-hint">资格不足时显示原 owner 的阻断原因；不会把草稿、名称或静态引用标成可运行。</p>
    <div class="toolbar-inline"><button class="btn btn-primary" type="button" data-act="save-strategy" data-preset-action="preview" ${preview || !usableVersions.length ? 'disabled' : ''}>读取只读差异预览</button></div>
  </section>${previewCard}`;
}

export function renderPaperPresetControl(state) {
  observePresetScope(state);
  restorePendingPresetCreate();
  restoreUnknownActivationPreview(state);
  invalidateActivationPreviewForState(state);
  return renderPresetDiffForm(state, presetProjection(state), presetVersions(state), activationPreview);
}

export function renderStrategyDraftEditor(state, { review = false } = {}) {
  const strategy = state.strategy_workspace?.strategy;
  const current = strategy?.current;
  if (!current || !Number.isInteger(current.version)) return '';
  const draftStatus = strategy.draft_only === true ? '仅草稿'
    : strategy.draft_only === false ? '执行资格待核验' : '草稿状态未知';
  return `    <section class="card">
      <div class="card-h"><div><span class="eyebrow">草稿与版本</span><h2>策略文本（描述性）</h2>
      <div class="sub">这一侧是自由文本：它不会驱动执行，也不会改变上面的参数。</div></div>
      <div class="spacer"></div>
      <span class="pill ${strategy.draft_only === true ? 'pill-warning' : 'pill-neutral'}">${esc(draftStatus)}</span></div>
      ${notes('两个概念不要混为一谈', '上面的执行参数有严格字段校验与摘要绑定；下面的文本没有字段级校验。把参数写进文本框不会改变账户行为。')}
      <details id="t-strategy-editor" class="strategy-editor-collapse"${presetAccountId(state) ? ` data-draft-scope="${esc(presetAccountId(state))}"` : ''} open>
        <summary>编写与修改区域</summary>
        <div class="strategy-editor-collapse-body">
          <div class="grid-2">
            <div class="field"><label for="t-strategy-title">草稿标题</label>
              <input id="t-strategy-title" class="input" value="${esc(current.title || '')}" autocomplete="off"></div>
            <div class="field"><label for="t-strategy-base">基于版本</label>
              <input id="t-strategy-base" class="input" value="${esc(current.version ?? 0)}" readonly data-draft-preserve></div>
          </div>
          <div class="field"><label for="t-strategy-content">草稿内容（自由文本）</label>
            <textarea id="t-strategy-content" class="input" rows="6" placeholder="描述你的策略意图；这里的内容不会改变执行参数。">${esc(current.content || '')}</textarea></div>
          <div class="toolbar-inline">
            <button class="btn btn-primary" type="button" data-act="save-strategy"${review ? ' data-strategy-review' : ''}>${review ? '核对并保存草稿' : '保存草稿'}</button>
            <label class="sr-only" for="t-strategy-version">已保存版本</label>
            <select id="t-strategy-version" class="input" aria-label="已保存版本">
              <option value="">选择已保存版本</option>
              ${(strategy.versions || []).map(v => `<option value="${esc(v.version)}">v${known(v.version)} · ${known(v.title)}</option>`).join('')}
            </select>
            <button class="btn" type="button" data-act="load-strategy">载入所选版本</button>
            <button class="btn" type="button" data-act="clear-strategy">清空编辑器</button>
          </div>
        </div>
      </details>
      <p id="t-strategy-status" class="field-hint" role="status">保存会创建新草稿；版本冲突时请先核对并载入最新版本。</p>
      <div class="lock-hint">🔒 保存草稿不会改变运行中的版本，也不会启动运行。</div>
    </section>`;
}

export function renderStrategy(state) {
  observePresetScope(state);
  restorePendingPresetCreate();
  restoreUnknownActivationPreview(state);
  invalidateActivationPreviewForState(state);
  const workspace = state.strategy_workspace || {};
  const configuration = state.account_configuration?.configuration || null;

  return `
    <section class="card">
      <div class="card-h"><div><span class="eyebrow">生效中的执行参数</span>
        <h2>账户实际绑定到什么</h2>
        <div class="sub">这是可执行的一侧：装配、绑定与撮合都读它。</div></div>
      <div class="spacer"></div>
      ${state.account_configuration?.status === 'CONFIGURED'
        ? '<span class="pill pill-positive">已配置</span>'
        : '<span class="pill pill-warning">未配置</span>'}</div>
      ${executableParams(configuration)}
    </section>

    ${renderOptimization(state, {mode:'PAPER_FEEDBACK'})}

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">调度</span><h2>运行时刻与窗口</h2>
      <div class="sub">交易日由后端日历决定；界面不猜节假日。</div></div></div>
      ${scheduleTable(configuration)}
    </section>

    ${renderStrategyDraftEditor(state)}

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">版本历史</span><h2>策略版本</h2></div></div>
      ${versionsTable(workspace, presetAccountId(state))}
    </section>
    <details id="legacy-optimization-tools" class="advanced-config">
      <summary>旧版多区间回测与优化（兼容入口）</summary>
      <p class="field-hint">当前改进从实际模拟记录与复盘出发，再提出候选并由本人批准，无需先做历史回测。此处保留旧工具与记录；旧回测结果不代表当前策略已批准或自动模拟运行已通过。</p>
      ${renderOptimization(state)}
    </details>
    ${renderPresetDiffForm(state, presetProjection(state), presetVersions(state), activationPreview)}
  `;
}

function fieldValue(root, id) {
  const value = root.querySelector(`#${id}`)?.value;
  return typeof value === 'string' ? value.trim() : '';
}

function overrideSelected(root, modeId) {
  const mode = fieldValue(root, modeId);
  if (mode !== 'INHERIT' && mode !== 'OVERRIDE') throw new Error('参数覆盖方式无效，请刷新后重试。');
  return mode === 'OVERRIDE';
}

function parseIntegerOverride(root, modeId, inputId, label, min, max, changes, key) {
  if (!overrideSelected(root, modeId)) return;
  const raw = fieldValue(root, inputId);
  if (!/^\d+$/.test(raw)) throw new Error(`${label}必须是整数。`);
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`${label}必须在 ${min} 至 ${max} 之间。`);
  }
  changes[key] = value;
}

function readPresetChangesFromForm(root, { dailyCadenceUnsupported = false } = {}) {
  const changes = {};
  const riskEnvelope = {};
  if (overrideSelected(root, 'preset-mode-max-cash')) {
    const raw = fieldValue(root, 'preset-max-cash');
    if (!/^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(raw)
      || !Number.isFinite(Number(raw)) || Number(raw) <= 0 || Number(raw) > 1) {
      throw new Error('每笔订单现金上限必须大于 0 且不超过 1。');
    }
    riskEnvelope.max_cash_fraction = raw;
  }
  if (overrideSelected(root, 'preset-mode-max-lots')) {
    const raw = fieldValue(root, 'preset-max-lots');
    if (!/^\d+$/.test(raw)) throw new Error('单标的持仓上限必须是整数。');
    const value = Number(raw);
    if (!Number.isSafeInteger(value) || value < 1 || value > 1_000_000) {
      throw new Error('单标的持仓上限必须在 1 至 1,000,000 之间。');
    }
    riskEnvelope.max_position_lots = value;
  }
  parseIntegerOverride(root, 'preset-mode-listing-months', 'preset-listing-months', '新股上市月数门槛', 1, 120, riskEnvelope, 'minimum_listing_calendar_months');
  if (Object.keys(riskEnvelope).length) changes.risk_envelope = riskEnvelope;
  if (overrideSelected(root, 'preset-mode-exclude-symbols')) {
    const raw = root.querySelector('#preset-exclude-symbols')?.value || '';
    changes.exclude_symbols = raw.split(/[\r\n,，]+/).map((item) => item.trim()).filter(Boolean);
  }
  parseIntegerOverride(root, 'preset-mode-universe-max', 'preset-universe-max', '每轮研究标的上限', 1, 16, changes, 'research_universe_max');
  // A saved daily configuration has no minute cadence to edit; the owner
  // refuses those fields, so retained stale form or draft values are never
  // serialized into a daily submission.
  if (!dailyCadenceUnsupported) {
    parseIntegerOverride(root, 'preset-mode-research-interval', 'preset-research-interval', '研究间隔', 5, 120, changes, 'research_interval_minutes');
    parseIntegerOverride(root, 'preset-mode-observation-interval', 'preset-observation-interval', '行情观察间隔', 30, 300, changes, 'market_observation_interval_seconds');
  }
  return changes;
}

function requestErrorCode(error) {
  return error?.error_code || error?.reason_code || error?.body?.error_code
    || error?.body?.error || error?.body?.code || error?.code || '';
}

// PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED means the unsupported minute
// cadence edit was rejected; it never means a schedule change succeeded. Any
// fields reported after the code are echoed exactly and nothing else is
// invented.
function dailyCadenceRefusalText(code) {
  if (typeof code !== 'string' || (code !== DAILY_CADENCE_REFUSAL_CODE
      && !code.startsWith(`${DAILY_CADENCE_REFUSAL_CODE}:`))) return '';
  const detail = code.slice(DAILY_CADENCE_REFUSAL_CODE.length).replace(/^:\s*/, '').trim();
  const fields = detail
    ? detail.split(',').map((field) => field.trim()).filter((field) => DAILY_CADENCE_FIELDS.has(field))
    : [];
  const rejected = fields.length ? `被拒绝的字段：${fields.join('、')}。` : '';
  const diagnostic = fields.length ? DAILY_CADENCE_REFUSAL_CODE : code;
  return `${DAILY_CADENCE_REFUSAL_MESSAGE}${rejected}（诊断码：${diagnostic}）`;
}

function errorDescription(error, fallback) {
  const code = requestErrorCode(error);
  if (!code) return fallback;
  const refusal = dailyCadenceRefusalText(code);
  if (refusal) return refusal;
  const explanation = reasonText(code);
  return explanation === code ? `${fallback}（诊断码：${code}）` : `${explanation}（${code}）`;
}

function explicitRequestRefusal(error) {
  return Number.isInteger(error?.status) && error.status >= 400 && error.status < 500;
}

function stalePresetPreviewCode(value) {
  const code = requestErrorCode(value);
  return STALE_PRESET_PREVIEW_CODES.has(code) ? code : '';
}

function switchReceiptMatches(result, preview) {
  const receipt = result?.strategy_switch;
  const snapshot = preview.strategySwitchReview?.snapshot;
  const preset = findPreset(getState() || {}, preview.presetDigest);
  const presetVersion = presetVersionNumber(preset);
  const switchRequired = preview.strategySwitchReview?.required !== false;
  const scopedDigest = (value) => typeof value === 'string' && /^sha256:[0-9a-f]{64}$/i.test(value);
  const asScopedDigest = (value) => {
    if (typeof value !== 'string') return '';
    if (/^sha256:[0-9a-f]{64}$/i.test(value)) return value;
    return /^[0-9a-f]{64}$/i.test(value) ? `sha256:${value}` : '';
  };
  return isRecord(result) && isRecord(preset) && (!switchRequired || isRecord(receipt))
    && result.schema_id === `AQN-PAPER-PRESET-ACTIVATION-RECEIPT/${switchRequired ? '2' : '1'}`
    && result.preset_digest === preview.presetDigest
    && isRecord(result.preset_ref)
    && Object.keys(result.preset_ref).sort().join('|') === 'preset_id|version'
    && result.preset_ref.preset_id === preset.preset_id
    && result.preset_ref.version === presetVersion
    && Number.isSafeInteger(result.manifest_version) && result.manifest_version >= 1
    && scopedDigest(result.manifest_digest)
    && scopedDigest(result.configuration_digest)
    && result.configuration_digest === asScopedDigest(preset.configuration_digest)
    && scopedDigest(result.qualification_report_digest)
    && scopedDigest(result.request_digest)
    && (switchRequired
      ? receipt.schema_id === 'AQN-PAPER-APPROVED-STRATEGY-SWITCH/1'
        && receipt.strategy_version === preset.strategy_version
        && scopedDigest(receipt.strategy_digest)
        && receipt.expected_ledger_version === snapshot?.ledger_version
        && receipt.old_order_snapshot_digest === `sha256:${snapshot?.old_order_snapshot_digest}`
        && receipt.old_order_disposition === preview.oldOrderDisposition
      : !Object.prototype.hasOwnProperty.call(result, 'strategy_switch'))
    && (!Object.prototype.hasOwnProperty.call(result, 'state')
      || ['PENDING', 'ACTIVE', 'EXPIRED'].includes(result.state))
    && (!Object.prototype.hasOwnProperty.call(result, 'consumed_task_key')
      || (typeof result.consumed_task_key === 'string' && result.consumed_task_key.length > 0))
    && typeof result.task_key === 'string' && result.task_key.length > 0
    && typeof result.schedule_id === 'string' && result.schedule_id.length > 0
    && typeof result.scheduled_for === 'string' && result.scheduled_for.length > 0
    && Number.isSafeInteger(result.activation_generation) && result.activation_generation >= 1;
}

function blockersFrom(value) {
  if (Array.isArray(value?.blockers)) return value.blockers;
  if (Array.isArray(value?.qualification?.blockers)) return value.qualification.blockers;
  return [];
}

function digestFromCreatedResult(result) {
  const record = result?.preset || result?.record || result?.version;
  return typeof record?.preset_digest === 'string' ? record.preset_digest
    : typeof result?.preset_digest === 'string' ? result.preset_digest : '';
}

function stateHasPresetDigest(state, digest) {
  return Boolean(digest) && presetVersions(state).some((preset) => presetDigest(preset) === digest);
}

function selectedPresetDigest(root) {
  return fieldValue(root, 'preset-version-digest');
}

function responseState(result) {
  return typeof result?.status === 'string' ? result.status
    : typeof result?.state === 'string' ? result.state : '';
}

function responseRefusal(result) {
  const state = responseState(result);
  return state === 'NOT_READY' || state === 'REJECTED';
}

async function createTypedPreset(root) {
  const state = getState() || {};
  observePresetScope(state);
  restorePendingPresetCreate();
  const projection = presetProjection(state);
  const account = state.account_setup?.account;
  if (!projection || !account?.account_id || projection.account_id !== account.account_id
      || state.account_configuration?.status !== 'CONFIGURED') {
    setPresetNotice('warning', '不能创建预设版本', '当前工作台未确认同一 Paper 账户和已保存配置。');
    await refresh();
    return null;
  }
  if (createOutcomeUnknown && (!createPendingBody || createPendingScopeIdentity !== presetScopeIdentity)) {
    setPresetNotice('warning', '原账户保存结果尚未确认', '当前账户或配置与原保存请求不一致。请回到原账户核对；不会把原请求重放到当前账户。');
    await refresh();
    return null;
  }
  const title = createOutcomeUnknown ? createPendingBody.title : fieldValue(root, 'preset-title');
  if (!title) throw new Error('请填写预设标题。');
  const changes = createOutcomeUnknown ? createPendingBody.changes
    : readPresetChangesFromForm(root, {
      dailyCadenceUnsupported: explicitSavedDailyConfiguration(state.account_configuration?.configuration),
    });
  const parentPresetDigest = createOutcomeUnknown ? createPendingBody.parent_preset_digest || null
    : fieldValue(root, 'preset-parent-digest') || null;
  if (!createOutcomeUnknown && parentPresetDigest && !findPreset(state, parentPresetDigest)) {
    setPresetNotice('warning', '基础版本已变化', '所选父版本已不在当前服务端列表中；请刷新并重新选择。');
    await refresh();
    return null;
  }
  const intentBody = {
    title,
    ...(parentPresetDigest ? { parent_preset_digest: parentPresetDigest } : {}),
    changes,
  };
  const requestIdentity = createOutcomeUnknown ? createPendingBody : intentBody;
  const commandKey = retryCommandKey(PRESET_CREATE_INTENT, requestIdentity);
  const generation = presetScopeGeneration, sequence = ++createRequestSequence;
  const current = () => {
    observePresetScope(getState() || {});
    return generation === presetScopeGeneration && sequence === createRequestSequence;
  };
  if (!createOutcomeUnknown) {
    createPendingBody = JSON.parse(JSON.stringify(intentBody));
    createPendingScopeIdentity = presetScopeIdentity;
  }
  createOutcomeUnknown = true;
  try { sessionStorage.setItem(PRESET_CREATE_PENDING_KEY, JSON.stringify({
    schema: 'AQN-PENDING-PAPER-PRESET-CREATE/1', scope_identity: createPendingScopeIdentity,
    request_body: createPendingBody,
  })); } catch {}
  presetNotice = null;
  try {
    const result = await createPaperPreset({ title, parentPresetDigest, changes }, commandKey);
    if (!current()) return null;
    const expectedDigest = digestFromCreatedResult(result);
    const latest = await refresh();
    if (!current()) return null;
    const visible = stateHasPresetDigest(latest, expectedDigest)
      ? findPreset(latest, expectedDigest) : null;
    if (responseRefusal(result)) {
      completePresetCommand(PRESET_CREATE_INTENT, requestIdentity);
      clearPendingPresetCreate();
      setPresetNotice('warning', '原 owner 未接受此类型化版本', '参数未进入预设版本链；请按返回的原因修正后重试。', blockersFrom(result));
    } else if (visible) {
      completePresetCommand(PRESET_CREATE_INTENT, requestIdentity);
      clearPendingPresetCreate();
      const selection = root.querySelector('#preset-version-digest');
      if (selection) selection.value = presetDigest(visible);
      setPresetNotice('info', '已保存新的不可变版本',
        `服务器版本 v${presetVersionNumber(visible) ?? '—'} 已出现在同账户预设列表。其 typed_configuration 与 field_diff 会在原 owner 预览中核对；它仍须单独预览和确认才能安排下一轮。`);
    } else {
      setPresetNotice('warning', '新增版本尚未确认', '服务器未在当前工作台投影中确认该版本；请刷新版本列表后再操作。');
    }
    await refresh();
    return result;
  } catch (error) {
    if (!current()) return null;
    if (explicitRequestRefusal(error)) {
      completePresetCommand(PRESET_CREATE_INTENT, requestIdentity);
      clearPendingPresetCreate();
    } else {
      createOutcomeUnknown = true;
    }
    setPresetNotice('error', '保存预设版本未完成', errorDescription(error, '服务端未确认版本保存；可用相同内容安全重试。'));
    await refresh();
    return null;
  }
}

async function requestPresetPreview(root, requestedDigest = null) {
  const state = getState() || {};
  observePresetScope(state);
  invalidateActivationPreviewForState(state);
  if (activationPreview || activationOutcomeUnknown) {
    setPresetNotice('warning', '请先处理已有预览', '已有预览需先确认或明确放弃；确认结果不明时请重试原命令，不可用新候选替换。');
    await refresh();
    return null;
  }
  const digest = requestedDigest ?? selectedPresetDigest(root);
  const preset = findPreset(state, digest);
  if (!digest || !preset) {
    setPresetNotice('warning', '无法预览', '请选择当前同账户预设列表中的一个不可变版本。');
    await refresh();
    return null;
  }
  const origin = requestedDigest ? 'optimization' : 'strategy';
  const requestAccountId = presetAccountId(state);
  const requestSelection = presetSelectionIdentity(state, digest, origin);
  const generation = presetScopeGeneration;
  const sequence = ++previewRequestSequence;
  const current = () => {
    const latest = getState() || {};
    observePresetScope(latest);
    return generation === presetScopeGeneration && sequence === previewRequestSequence
      && presetSelectionIdentity(latest, digest, origin) === requestSelection;
  };
  presetNotice = null;
  try {
    const optimization = origin === 'optimization' ? selectedOptimizationReviewIdentity(state) : null;
    if (origin === 'optimization' && (!optimization || optimization.preset_digest !== digest)) {
      throw new Error('原优化批次的本人选择或完整研究证据已变化，请重新读取。');
    }
    const result = optimization
      ? await previewPaperPresetActivation(digest, { optimization_batch_id: optimization.batch_id })
      : await previewPaperPresetActivation(digest);
    if (!current()) return null;
    const staleCode = stalePresetPreviewCode(result);
    if (staleCode) {
      clearActivationPreview();
      setPresetNotice('warning', '需要重新审阅', `服务器报告预览已失效（${staleCode}）。请手动重新读取；不会自动重新批准。`, blockersFrom(result));
      await refresh();
      return result;
    }
    const responseStatus = responseState(result);
    if (responseStatus === 'NOT_READY') {
      clearActivationPreview();
      setPresetNotice('warning', '原 owner 阻止预设激活', '以下依赖尚未通过资格核验；修复后必须重新读取预览。', blockersFrom(result));
    } else if (responseStatus === 'REJECTED') {
      clearActivationPreview();
      setPresetNotice('warning', '预览已拒绝', errorDescription({body: result}, '服务端拒绝生成该预设预览。'));
    } else if (responseStatus !== 'PREVIEW_AVAILABLE') {
      clearActivationPreview();
      setPresetNotice('error', '预览状态不可确认', '服务端没有返回可确认的预览状态；不会提交确认。', blockersFrom(result));
    } else {
      const previewRef = typeof result?.preview_ref === 'string' ? result.preview_ref : '';
      const previewPreset = result?.preset;
      const returnedDigest = typeof previewPreset?.preset_digest === 'string'
        ? previewPreset.preset_digest : '';
      const diff = previewPreset?.field_diff;
      const responseDiff = result?.diff;
      const rendered = renderPresetDiff(diff);
      const previewTypedConfiguration = previewPreset?.typed_configuration;
      const previewTypedMonths = listingMonthsValue(previewTypedConfiguration);
      const parentPresetDigest = presetParentDigest(preset);
      const previewParentDigest = presetParentDigest(previewPreset);
      const ttl = Number.isSafeInteger(result?.expires_in_seconds) && result.expires_in_seconds > 0
        ? result.expires_in_seconds : null;
      if (result?.schema !== 'AQN-PAPER-PRESET-ACTIVATION-PREVIEW/1'
          || previewRef.length < 32 || previewRef.length > 128 || !ttl
          || returnedDigest !== digest || previewPreset?.account_id !== requestAccountId
          || previewPreset?.preset_id !== preset.preset_id
          || previewPreset?.preset_version !== presetVersionNumber(preset)
          || previewPreset?.configuration_digest !== preset.configuration_digest
          || parentPresetDigest === undefined || previewParentDigest !== parentPresetDigest
          || !isRecord(diff) || !isRecord(responseDiff)
          || JSON.stringify(diff) !== JSON.stringify(responseDiff)
          || !isRecord(previewTypedConfiguration) || !validListingMonths(previewTypedMonths)
          || listingMonthsValue(preset.typed_configuration) !== previewTypedMonths
          || !rendered.valid) {
        clearActivationPreview();
        setPresetNotice('error', '预览不可确认', '服务端没有返回与当前账户和版本匹配的 parent、typed_configuration、field_diff 和顶层差异；不会提交确认。');
      } else {
        const strategySwitchReview = classifyStrategySwitchPreview(result, state, requestAccountId);
        const nextPreview = {
          previewRef,
          accountId: requestAccountId,
          presetDigest: digest,
          diff,
          typedConfiguration: previewTypedConfiguration,
          parentPresetDigest,
          strategySwitchReview,
          targetStrategyVersion: previewPreset.strategy_version,
          oldOrderDisposition: '',
          confirmedDisposition: null,
          requestBody: null,
          origin,
          expiresInSeconds: ttl,
          expiresAt: ttl ? Date.now() + ttl * 1000 : null,
          contextIdentity: null,
        };
        const latest = await refresh();
        if (!current()) return null;
        if (!latest || presetAccountId(latest) !== requestAccountId
            || presetSelectionIdentity(latest, digest, origin) !== requestSelection) {
          clearActivationPreview();
          setPresetNotice('warning', '预览上下文已变化', '读取预览期间账户、预设或优化候选发生变化；请重新读取并审阅，不会自动批准。');
          await refresh();
          return result;
        }
        nextPreview.contextIdentity = presetContextIdentity(latest, digest, origin);
        activationPreview = nextPreview;
        activationOutcomeUnknown = false;
        if (strategySwitchReview.required !== false && !strategySwitchReview.available) {
          setPresetNotice('warning', '策略切换暂不可用', '已保留服务端返回的参数预览供查看，但缺少可验证的账户切换快照或处置选项。不会使用旧的二字段确认路径绕过审阅。', [strategySwitchReview.reason]);
        }
        return result;
      }
    }
    await refresh();
    return result;
  } catch (error) {
    if (!current()) return null;
    clearActivationPreview();
    setPresetNotice('error', '读取预览未完成', errorDescription(error, '服务端未确认预览；刷新后重新查看资格和差异。'));
    await refresh();
    return null;
  }
}

async function reviewSwitchDisposition(root) {
  const preview = activationPreview;
  const state = getState() || {};
  if (!preview || !preview.strategySwitchReview?.available || activationOutcomeUnknown) {
    setPresetNotice('warning', '无法复核处置', '需要当前账户完整的策略切换快照；结果未知时只允许原请求重试。');
    await refresh();
    return null;
  }
  if (presetAccountId(state) !== preview.accountId
      || presetContextIdentity(state, preview.presetDigest, preview.origin) !== preview.contextIdentity
      || (preview.expiresAt && Date.now() >= preview.expiresAt)) {
    clearActivationPreview();
    setPresetNotice('warning', '预览已失效', '账户、策略、优化候选或预览有效期已变化；请手动重新审阅。');
    await refresh();
    return null;
  }
  if (!listingMonthsPreviewReview(preview, state).complete) {
    setPresetNotice('warning', '挂牌月数差异未通过原 owner 核验', '服务器预览没有返回该字段的完整前后值，不能复核并批准策略切换。');
    return null;
  }
  const choice = fieldValue(root, 'preset-switch-disposition');
  if (!preview.strategySwitchReview.choices.includes(choice)) {
    setPresetNotice('warning', '请选择旧委托处置', '请选择服务端提供的处置方式后再复核。');
    return null;
  }
  preview.oldOrderDisposition = choice;
  preview.confirmedDisposition = choice;
  const status = root.querySelector('[data-switch-confirm-status]');
  if (status) status.textContent = `已复核：${dispositionExplanation(choice)}。下一步将提交该处置和当前预览引用。`;
  const approve = root.querySelector('[data-preset-action="activate"]');
  if (approve) {
    approve.disabled = false;
    approve.textContent = '批准策略切换并预约下一轮';
  }
  return choice;
}

async function activatePreview(root) {
  const state = getState() || {};
  observePresetScope(state);
  const preview = activationPreview;
  const switchRequired = preview?.strategySwitchReview?.required !== false;
  if (!preview || (switchRequired && !preview.strategySwitchReview?.available)) {
    setPresetNotice('warning', '预设激活暂不可用', '需要服务端完整、同账户的策略切换快照，或由同策略版本明确确认无需切换；未提交不完整请求。');
    await refresh();
    return null;
  }
  if (presetAccountId(state) !== preview.accountId) {
    setPresetNotice('warning', '原账户切换结果尚未确认', `此预览绑定账户 ${preview.accountId}。请切回原账户后重试；不会在当前账户提交。`);
    await refresh();
    return null;
  }
  if (!activationOutcomeUnknown && !listingMonthsPreviewReview(preview, state).complete) {
    setPresetNotice('warning', '挂牌月数差异未通过原 owner 核验', '服务器预览没有返回该字段的完整前后值；为保持用户批准依据完整，本次不会提交策略切换。');
    await refresh();
    return null;
  }
  if (!activationOutcomeUnknown && (presetContextIdentity(state, preview.presetDigest, preview.origin) !== preview.contextIdentity
    || (preview.expiresAt && Date.now() >= preview.expiresAt))) {
    clearActivationPreview();
    setPresetNotice('warning', '必须重新审阅', '账户、预设、优化候选或预览有效期已变化；请重新读取完整差异。');
    await refresh();
    return null;
  }
  const choice = fieldValue(root, 'preset-switch-disposition');
  if (!switchRequired && choice) {
    setPresetNotice('warning', '预设批准状态已变化', '当前预览不包含策略切换处置项；请重新读取当前账户状态。');
    await refresh();
    return null;
  }
  if (activationOutcomeUnknown) {
    if (choice !== preview.oldOrderDisposition) {
      setPresetNotice('warning', '待核对请求已冻结', '请使用原处置选择重试；不能更改未知结果对应的命令。');
      await refresh();
      return null;
    }
  } else if (switchRequired && (!preview.strategySwitchReview.choices.includes(choice)
      || choice !== preview.oldOrderDisposition || preview.confirmedDisposition !== choice)) {
    setPresetNotice('warning', '请重新复核处置选择', '处置选择变化会清除确认；请复核当前选择后再批准。');
    const status = root.querySelector('[data-switch-confirm-status]');
    if (status) status.textContent = '处置选择尚未复核。';
    const button = root.querySelector('[data-preset-action="activate"]');
    if (button) button.disabled = true;
    return null;
  }
  const intentBody = preview.requestBody || {
    preview_ref: preview.previewRef,
    ...(switchRequired ? {old_order_disposition: preview.oldOrderDisposition} : {}),
  };
  if (intentBody.preview_ref !== preview.previewRef
      || (switchRequired && intentBody.old_order_disposition !== preview.oldOrderDisposition)
      || (!switchRequired && Object.prototype.hasOwnProperty.call(intentBody, 'old_order_disposition'))) {
    setPresetNotice('error', '切换请求身份不匹配', '预览引用和处置选择必须保持原值；请先核对原请求。');
    return null;
  }
  preview.requestBody = intentBody;
  const generation = presetScopeGeneration;
  const sequence = ++activationRequestSequence;
  const current = () => {
    observePresetScope(getState() || {});
    return generation === presetScopeGeneration && sequence === activationRequestSequence
      && activationPreview === preview;
  };
  const commandKey = retryCommandKey(PRESET_ACTIVATE_INTENT, intentBody);
  presetNotice = null;
  activationOutcomeUnknown = true;
  persistUnknownActivationPreview(preview);
  try {
    const result = await activatePaperPreset(commandKey, preview.previewRef,
      switchRequired ? preview.oldOrderDisposition : undefined);
    if (!current()) return null;
    const staleCode = stalePresetPreviewCode(result);
    if (staleCode) {
      completePresetCommand(PRESET_ACTIVATE_INTENT, intentBody);
      clearActivationPreview({ completeCommand: false });
      setPresetNotice('warning', '需要重新审阅', `服务器报告预览已失效（${staleCode}）。请手动重新读取；不会自动重新批准。`, blockersFrom(result));
      await refresh();
      return result;
    }
    if (responseRefusal(result)) {
      completePresetCommand(PRESET_ACTIVATE_INTENT, intentBody);
      clearActivationPreview({ completeCommand: false });
      setPresetNotice('warning', '本次切换预约未被接受', '原 owner 或 Scheduler 拒绝了该请求；请核对原因后手动重新审阅。', blockersFrom(result));
      await refresh();
      return result;
    }
    if (switchReceiptMatches(result, preview)) {
      completePresetCommand(PRESET_ACTIVATE_INTENT, intentBody);
      clearActivationPreview({ completeCommand: false });
      setPresetNotice('info', '已批准，待下一轮执行', switchRequired
        ? '原 Scheduler 已返回策略切换预约回执。当前尚未显示已撤单或已切换；后续处理以该回执和 Runtime/Coordinator 状态为准。'
        : '原 Scheduler 已返回参数预设预约回执。当前仍是旧配置；待原 Scheduler 下一未认领轮次接管后，读取当前有效配置确认参数生效。', [], result);
      await refresh();
      return result;
    }
    setPresetNotice('warning', '预设预约结果尚未确认', '没有收到完整且匹配本次账户、配置摘要和预约身份的 Scheduler 回执。请保留原预览和选择，用同一命令重试；不会创建第二条请求。');
    await refresh();
    return result;
  } catch (error) {
    if (!current()) return null;
    const staleCode = stalePresetPreviewCode(error);
    if (staleCode) {
      completePresetCommand(PRESET_ACTIVATE_INTENT, intentBody);
      clearActivationPreview({ completeCommand: false });
      setPresetNotice('warning', '需要重新审阅', `服务器报告预览已失效（${staleCode}）。请手动重新读取；不会自动重新批准。`);
    } else if (explicitRequestRefusal(error)) {
      completePresetCommand(PRESET_ACTIVATE_INTENT, intentBody);
      clearActivationPreview({ completeCommand: false });
      setPresetNotice('warning', '本次切换预约未被接受', errorDescription(error, '服务器明确拒绝了本次请求；请核对后手动重新审阅。'));
    } else {
      activationOutcomeUnknown = true;
      setPresetNotice('error', '切换预约结果尚未确认', errorDescription(error,
        '请保留原账户、预览引用与原请求内容，用同一命令重试；不要创建另一条激活请求。'));
    }
    await refresh();
    return null;
  }
}

async function handlePresetAction(root, action) {
  if (action === 'create') return createTypedPreset(root);
  if (action === 'preview') return requestPresetPreview(root);
  if (action === 'preview-optimized') {
    const digest=selectedOptimizationPreset(getState() || {});
    if (!digest) {
      setPresetNotice('warning', '尚无本人已选候选', '请先读取当前账户的优化批次并由本人选择候选，不能使用其他账户或未选择的版本。');
      await refresh();
      return null;
    }
    return requestPresetPreview(root,digest);
  }
  if (action === 'review-switch') return reviewSwitchDisposition(root);
  if (action === 'activate') return activatePreview(root);
  if (action === 'discard-preview') {
    if (activationOutcomeUnknown) {
      setPresetNotice('warning', '激活结果尚未确认', '为避免重复提交，先用同一命令重试确认或刷新原 Scheduler 状态。');
      await refresh();
      return null;
    }
    clearActivationPreview();
    setPresetNotice('info', '预览已清除', '任何参数变化都必须重新读取完整差异后再确认。');
    await refresh();
    return null;
  }
  return null;
}

globalThis.document?.addEventListener('change', (event) => {
  const target = event.target;
  if (!target?.matches?.('[data-preset-switch-disposition]') || !activationPreview) return;
  if (activationOutcomeUnknown) {
    target.value = activationPreview.oldOrderDisposition || '';
    return;
  }
  const value = target.value;
  const choices = activationPreview.strategySwitchReview?.choices || [];
  if (value && !choices.includes(value)) {
    target.value = activationPreview.oldOrderDisposition || '';
    return;
  }
  if (value !== activationPreview.oldOrderDisposition) {
    activationPreview.oldOrderDisposition = value;
    activationPreview.confirmedDisposition = null;
  }
  const card = target.closest('[data-preset-stage="preview"]');
  const review = card?.querySelector('[data-preset-action="review-switch"]');
  const approve = card?.querySelector('[data-preset-action="activate"]');
  const status = card?.querySelector('[data-switch-confirm-status]');
  if (review) review.disabled = !choices.includes(value);
  if (approve) approve.disabled = true;
  if (status) status.textContent = '处置选择已变化，之前的确认已清除；请重新复核。';
});

export const strategyActions = {
  async 'save-strategy'(root, trigger) {
    const presetAction = trigger?.getAttribute?.('data-preset-action')
      || trigger?.dataset?.presetAction || '';
    if (presetAction) return handlePresetAction(root, presetAction);
    const title = (root.querySelector('#t-strategy-title')?.value || '').trim();
    const content = root.querySelector('#t-strategy-content')?.value ?? '';
    const baseVersion = Number(root.querySelector('#t-strategy-base')?.value || 0);
    if (!title) throw new Error('请填写草稿标题。');
    // The backend accepts base_version as a non-negative int (never a bool),
    // and this payload must contain exactly these four keys.
    if (!Number.isInteger(baseVersion) || baseVersion < 0) {
      throw new Error('基于版本必须是 0 或正整数。');
    }
    if (trigger?.hasAttribute?.('data-strategy-review')) {
      const current = getState()?.strategy_workspace?.strategy?.current;
      if (current?.version !== baseVersion) throw new Error('草稿版本已变化，请载入最新版本后再核对。');
      const unchanged = current.title === title && current.content === content;
      if (unchanged) throw new Error('草稿没有变更。');
      const review = [`基于版本 v${baseVersion}`,
        `当前标题：${current.title || '空'}`, `新标题：${title}`,
        `当前内容：${current.content || '空'}`, `新内容：${content || '空'}`,
        '确认只保存描述性草稿。当前执行策略、风险与委托保持原状。'].join('\n\n');
      if (globalThis.window?.confirm?.(review) !== true) return;
    }
    const body = { title, content, baseVersion };
    const result = await mutate(
      () => saveStrategy(body, retryCommandKey('save-strategy', body)),
      '保存草稿',
    );
    completeCommandIntent('save-strategy', body);
    // Polling preserves the editor's CAS basis. Only this editor's own durable
    // save receipt may advance it; adopting a server head could hide a conflict.
    const base = root.querySelector('#t-strategy-base');
    const savedVersion = result.strategy?.version;
    if (base && Number(base.value) === baseVersion && Number.isInteger(savedVersion)) {
      base.value = String(savedVersion);
      const status = root.querySelector('#t-strategy-status');
      if (status) status.textContent = `已保存服务器草稿 v${savedVersion}；编辑器中的后续修改需再次保存。`;
    }
    return result;
  },
  'load-strategy'(root, trigger) {
    const exportAccountId = trigger?.getAttribute?.('data-export-account-id');
    const exportPresetDigest = trigger?.getAttribute?.('data-export-preset-digest');
    const exportStrategyVersion = trigger?.getAttribute?.('data-export-strategy-version');
    if (exportAccountId !== null && exportAccountId !== undefined) {
      const state = getState();
      if (!exportAccountId || exportAccountId !== presetAccountId(state)) {
        throw new Error('当前账户已变化，请重新读取策略版本后再导出。');
      }
      let record = null;
      let filename = '';
      if (exportPresetDigest !== null && exportPresetDigest !== undefined) {
        record = findPreset(state, exportPresetDigest);
        if (!record) throw new Error('该类型化预设已不在当前账户列表中，请重新读取。');
        const version = presetVersionNumber(record);
        const safeVersion = String(version ?? 'unknown').replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 48);
        const safeDigest = exportPresetDigest.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 48);
        filename = `executable-preset-v${safeVersion}-${safeDigest}.json`;
      } else if (exportStrategyVersion !== null && exportStrategyVersion !== undefined) {
        const strategy = state?.strategy_workspace?.strategy;
        record = strategy?.versions?.find(item => String(item.version) === exportStrategyVersion) || null;
        if (!record || !isRecord(record)) throw new Error('该策略版本已不在当前账户列表中，请重新读取。');
        const safeVersion = exportStrategyVersion.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 48);
        filename = `strategy-version-v${safeVersion}.json`;
      }
      if (!record || !filename) throw new Error('没有可导出的策略版本。');
      try {
        downloadStrategyJson(record, filename);
        root.querySelector('#t-strategy-status').textContent = '已请求浏览器下载完整策略版本 JSON；浏览器是否保存由浏览器决定。';
      } catch (error) {
        root.querySelector('#t-strategy-status').textContent = '未能请求策略版本下载；请稍后重试。';
        throw error;
      }
      return;
    }
    const selected = root.querySelector('#t-strategy-version')?.value;
    const strategy = getState()?.strategy_workspace?.strategy;
    const version = strategy?.versions?.find(item => String(item.version) === selected);
    if (!version) throw new Error('请选择当前列表中的已保存版本。');
    root.querySelector('#t-strategy-title').value = version.title;
    root.querySelector('#t-strategy-content').value = version.content;
    root.querySelector('#t-strategy-base').value = String(version.version);
    root.querySelector('#t-strategy-status').textContent = Number(version.version) === Number(strategy.current?.version)
      ? `已载入最新草稿 v${version.version}；修改后保存会创建新版本。`
      : `已载入历史草稿 v${version.version}；保存将被版本冲突保护拒绝。请先核对并载入最新版本再编辑。`;
  },
  'clear-strategy'(root) {
    if (!window.confirm('确认清空编辑器？服务器上的已保存版本和讨论记录不会删除。')) return;
    root.querySelector('#t-strategy-title').value = '未命名策略草稿';
    root.querySelector('#t-strategy-content').value = '';
    root.querySelector('#t-strategy-status').textContent = '已清空编辑器，尚未保存；关闭后将恢复服务器上的最新草稿。';
  },
};
