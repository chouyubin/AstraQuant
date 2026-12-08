// Shared workbench status validation and capability predicates.
// Mirrors production workbench.js safety checks for the multi-page UI.

export function initialCashCents(value) {
  if (typeof value !== 'string' || !/^(?:0|[1-9]\d{0,17})\.\d{2}$/.test(value)) return null;
  try {
    const cents = BigInt(value.slice(0, -3)) * 100n + BigInt(value.slice(-2));
    return cents > 0n ? cents : null;
  } catch {
    return null;
  }
}

const PROFILE_RESTORE_COMPLETION_FIELDS = [
  'marker_status', 'execution_blocked', 'activation_authorized', 'runtime_state',
  'completion_id', 'migration_id', 'profile_id', 'account_id',
];

export const STOPPED_PROFILE_HISTORY_PROJECTION = 'STOPPED_PROFILE_OWNER_VERIFIED';
export const RESTORED_PROFILE_HISTORY_PROJECTION = 'RESTORE_COMPLETED_OWNER_SET_VERIFIED';

function hasExactKeys(value, fields) {
  return !!value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).length === fields.length
    && Object.keys(value).every((key) => fields.includes(key));
}

function validProfileRestoreCompletion(value) {
  return hasExactKeys(value, PROFILE_RESTORE_COMPLETION_FIELDS)
    && value.marker_status === 'COMPLETED'
    && value.execution_blocked === true
    && value.activation_authorized === false
    && value.runtime_state === 'STOPPED'
    && ['completion_id', 'migration_id', 'profile_id', 'account_id'].every((field) =>
      typeof value[field] === 'string' && value[field].trim().length > 0 && value[field].length <= 256);
}

function sameProfileRestoreCompletion(left, right) {
  return validProfileRestoreCompletion(left) && validProfileRestoreCompletion(right)
    && PROFILE_RESTORE_COMPLETION_FIELDS.every((field) => left[field] === right[field]);
}

export function normalizeState(raw) {
  const invalid = (field) => {
    throw Error(`工作台状态无效：${field}`);
  };
  const readinessFields = ['model', 'data', 'clock', 'fill', 'policy'];
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) invalid('响应不是对象');
  if (!['ACCOUNT_SETUP_NOT_READY', 'BOOTSTRAP_NOT_READY', 'ENGINEERING_VALIDATION', 'PROFILE_RESTORE_COMPLETED_STOPPED'].includes(raw.stage)) invalid('stage');
  if (raw.user_paper_uat !== 'NOT_READY') invalid('user_paper_uat');
  if (raw.broker_enabled !== false || raw.live_enabled !== false) invalid('真实交易锁');
  for (const field of ['snapshots', 'results', 'resource_gaps', 'recovery_errors']) {
    if (!Array.isArray(raw[field])) invalid(field);
  }
  for (const field of ['runtime', 'application', 'scheduler', 'readiness', 'validation']) {
    const value = raw[field];
    if (value !== null && (!value || typeof value !== 'object' || Array.isArray(value))) invalid(field);
  }
  if (raw.readiness !== null) {
    const keys = Object.keys(raw.readiness);
    if (keys.length !== readinessFields.length
      || readinessFields.some((field) => typeof raw.readiness[field] !== 'boolean')
      || keys.some((field) => !readinessFields.includes(field))) invalid('readiness');
  }
  if (raw.resource_gaps.some((value) => typeof value !== 'string')) invalid('resource_gaps');
  if (raw.recovery_errors.some((value) => typeof value !== 'string')) invalid('recovery_errors');
  if (raw.stage === 'BOOTSTRAP_NOT_READY') {
    if (raw.runtime !== null || raw.scheduler !== null || raw.validation !== null) invalid('只读启动能力');
    if (raw.snapshots.length || raw.results.length) invalid('只读启动数据');
    if (raw.application?.status !== 'NOT_READY' || raw.application?.broker_capability !== false || raw.application?.live_capability !== false) invalid('只读启动应用');
    const checks = raw.readiness;
    if (!checks || readinessFields.some((field) => checks[field] !== false)) invalid('只读启动就绪状态');
  }
  if (raw.stage === 'ACCOUNT_SETUP_NOT_READY') {
    if (raw.runtime !== null || raw.scheduler !== null || raw.validation !== null) invalid('账户初始化运行能力');
    if (raw.snapshots.length || raw.results.length) invalid('账户初始化研究数据');
    if (raw.application !== null && (raw.application.status !== 'NOT_READY' || raw.application.mode !== 'PAPER' || raw.application.broker_capability !== false || raw.application.live_capability !== false)) invalid('账户初始化应用权限');
    const checks = raw.readiness;
    const setup = raw.account_setup;
    const config = raw.account_configuration;
    const assembly = raw.account_assembly;
    if (!checks || readinessFields.some((field) => checks[field] !== false)) invalid('账户初始化就绪状态');
    if (!setup || typeof setup !== 'object' || Array.isArray(setup) || !['NOT_INITIALIZED', 'INITIALIZED'].includes(setup.status) || typeof setup.can_initialize !== 'boolean') invalid('account_setup');
    if (setup.status === 'NOT_INITIALIZED' && setup.account !== null) invalid('账户初始化状态');
    if (setup.status === 'INITIALIZED') {
      if (setup.can_initialize !== false || !setup.account || typeof setup.account !== 'object' || Array.isArray(setup.account)) invalid('账户初始化状态');
      if (typeof setup.account.account_id !== 'string' || !setup.account.account_id.trim() || setup.account.account_id.length > 256 || initialCashCents(setup.account.initial_cash) === null) invalid('账户摘要');
      if (setup.account.account_type === 'PAPER_CREDIT') {
        const controls = raw.credit_controls;
        const controlFields = [
          'schema', 'account_id', 'ledger_version', 'status', 'new_risk_enabled', 'paused',
          'can_pause', 'can_stop', 'resume_available', 'trading_connected',
          'execution_authority', 'reason',
        ];
        const reasons = [
          'NONE', 'CREDIT_REDUCER_STATE_NOT_INITIALIZED', 'CREDIT_ACCOUNT_RECOVERY_REQUIRED',
          'CREDIT_CONTROL_HOST_OR_SESSION_PRESENT', 'CREDIT_RISK_ALREADY_DISABLED',
        ];
        if (!controls || typeof controls !== 'object' || Array.isArray(controls)
          || Object.keys(controls).length !== controlFields.length
          || Object.keys(controls).some((key) => !controlFields.includes(key))
          || controls.schema !== 'AQN-CREDIT-RISK-CONTROLS/1'
          || controls.account_id !== setup.account.account_id
          || !Number.isSafeInteger(controls.ledger_version) || controls.ledger_version < 0
          || controls.ledger_version !== setup.account.version
          || !['ACTIVE', 'PAUSED', 'DISABLED', 'NOT_INITIALIZED', 'RECOVERY_REQUIRED', 'HOST_PRESENT'].includes(controls.status)
          || ['new_risk_enabled', 'paused', 'can_pause', 'can_stop', 'resume_available', 'trading_connected', 'execution_authority']
            .some((key) => typeof controls[key] !== 'boolean')
          || controls.resume_available !== false || controls.trading_connected !== false
          || controls.execution_authority !== false || !reasons.includes(controls.reason)) invalid('信用风险控制能力');
        const active = controls.status === 'ACTIVE' && controls.new_risk_enabled === true && controls.paused === false;
        if (controls.can_pause !== active || controls.can_stop !== active
          || (controls.status === 'ACTIVE') !== active) invalid('信用风险控制权限');
      }
    }
    if (!config || typeof config !== 'object' || Array.isArray(config) || !['UNCONFIGURED', 'CONFIGURED', 'NOT_CONNECTED', 'LEGACY_SCHEMA_REQUIRES_UPGRADE', 'POLICY_BINDING_SUPERSEDED', 'STALE_DIGEST_REQUIRES_RECONFIGURE'].includes(config.status)) invalid('account_configuration');
    if (config.status === 'UNCONFIGURED' && config.configuration !== null) invalid('账户配置状态');
    if (config.status !== 'CONFIGURED' && config.status !== 'UNCONFIGURED' && (config.configuration !== null || typeof config.reason !== 'string')) invalid('账户配置能力');
    if (!assembly || typeof assembly !== 'object' || Array.isArray(assembly) || !['NOT_ASSEMBLED', 'ASSEMBLED', 'NOT_CONNECTED', 'BLOCKED_BY_LEGACY_CONFIG', 'NEEDS_REASSEMBLY'].includes(assembly.status)) invalid('account_assembly');
    if (assembly.status === 'NOT_ASSEMBLED' && assembly.assembly !== null) invalid('账户装配状态');
  if (['BLOCKED_BY_LEGACY_CONFIG', 'NEEDS_REASSEMBLY'].includes(assembly.status) && typeof assembly.reason !== 'string') invalid('账户装配恢复能力');
    if (assembly.status === 'NOT_CONNECTED' && typeof assembly.reason !== 'string') invalid('账户装配能力');
  }
  if (raw.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED') {
    const restoreOnlyFields = [
      'status', 'stage', 'user_paper_uat', 'reasons', 'runtime', 'application', 'scheduler',
      'readiness', 'resource_gaps', 'broker_enabled', 'live_enabled', 'runtime_state', 'profile_restore',
    ];
    const readOnlyReason = 'PROFILE_RESTORE_COMPLETED_READ_ONLY';
    const restoreStatus = raw.application;
    const setup = raw.account_setup;
    if (raw.status !== 'NOT_READY' || raw.runtime_state !== 'STOPPED'
      || raw.runtime !== null || raw.scheduler !== null || raw.validation !== null
      || raw.snapshots.length || raw.results.length) invalid('恢复后只读运行能力');
    if (!raw.readiness || readinessFields.some((field) => raw.readiness[field] !== false)) {
      invalid('恢复后只读就绪状态');
    }
    if (!raw.resource_gaps.includes(readOnlyReason)) invalid('恢复后只读阻塞原因');
    if (!validProfileRestoreCompletion(raw.profile_restore)) invalid('恢复完成身份');
    if (!hasExactKeys(restoreStatus, restoreOnlyFields)
      || restoreStatus.status !== 'NOT_READY'
      || restoreStatus.stage !== 'PROFILE_RESTORE_COMPLETED_STOPPED'
      || restoreStatus.user_paper_uat !== 'NOT_READY'
      || !Array.isArray(restoreStatus.reasons)
      || restoreStatus.reasons.length !== 1 || restoreStatus.reasons[0] !== readOnlyReason
      || restoreStatus.runtime !== null || restoreStatus.application !== null
      || restoreStatus.scheduler !== null || restoreStatus.readiness !== null
      || !Array.isArray(restoreStatus.resource_gaps)
      || restoreStatus.resource_gaps.length !== 1 || restoreStatus.resource_gaps[0] !== readOnlyReason
      || restoreStatus.broker_enabled !== false || restoreStatus.live_enabled !== false
      || restoreStatus.runtime_state !== 'STOPPED'
      || !sameProfileRestoreCompletion(raw.profile_restore, restoreStatus.profile_restore)) {
      invalid('恢复后只读应用状态');
    }
    if (!hasExactKeys(setup, ['status', 'can_initialize', 'account'])
      || setup.status !== 'INITIALIZED' || setup.can_initialize !== false
      || !setup.account || typeof setup.account !== 'object' || Array.isArray(setup.account)
      || typeof setup.account.account_id !== 'string'
      || setup.account.account_id !== raw.profile_restore.account_id
      || initialCashCents(setup.account.initial_cash) === null
      || setup.account.ledger_capability !== undefined
      || setup.account.new_enabled === true) {
      invalid('恢复后只读账户身份');
    }
  }
  return raw;
}

// History may query a completed restore's verified owner stream while all
// runtime, research, configuration, and assembly capabilities remain closed.
// This scope is intentionally separate from visibleLedger(), which must stay
// empty for every stopped restore and for every non-History page.
export function restoredHistoryAccountId(current) {
  if (current?.stage !== 'PROFILE_RESTORE_COMPLETED_STOPPED'
      || current.status !== 'NOT_READY'
      || current.runtime_state !== 'STOPPED'
      || current.runtime !== null || current.scheduler !== null || current.validation !== null
      || !validProfileRestoreCompletion(current.profile_restore)
      || !sameProfileRestoreCompletion(current.profile_restore, current.application?.profile_restore)) {
    return null;
  }
  const account = current.account_setup?.account;
  if (current.account_setup?.status !== 'INITIALIZED'
      || current.account_setup?.can_initialize !== false
      || !account || typeof account !== 'object' || Array.isArray(account)
      || account.account_id !== current.profile_restore.account_id
      || account.ledger_capability !== undefined || account.new_enabled === true
      || isCreditAccount(account)) return null;
  return current.profile_restore.account_id;
}

// This is only a candidate read scope. The first /api/events response must
// still prove STOPPED_PROFILE_OWNER_VERIFIED before History can expose an
// export; the server validates the scheduler and profile owners under lease.
export function stoppedProfileHistoryAccountId(current) {
  const account = current?.account_setup?.account;
  const configuration = current?.account_configuration?.configuration;
  const assembly = current?.account_assembly?.assembly;
  const assembledRuntime = current?.assembled_runtime;
  const restoreMarker = current?.application?.profile_restore;
  const accountId = account?.account_id;
  if (current?.stage !== 'ACCOUNT_SETUP_NOT_READY'
      || current.status !== 'NOT_READY'
      || current.user_paper_uat !== 'NOT_READY'
      || current.broker_enabled !== false || current.live_enabled !== false
      || current.runtime !== null || current.scheduler !== null || current.validation !== null
      || current.application?.status !== 'NOT_READY'
      || current.application?.mode !== 'PAPER'
      || current.application?.broker_capability !== false
      || current.application?.live_capability !== false
      || restoreMarker?.marker_status !== 'ABSENT'
      || restoreMarker?.execution_blocked !== false
      || restoreMarker?.activation_authorized !== false
      || !current.readiness || ['model', 'data', 'clock', 'fill', 'policy']
        .some((field) => current.readiness[field] !== false)
      || current.snapshots?.length !== 0 || current.results?.length !== 0
      || current.account_setup?.status !== 'INITIALIZED'
      || current.account_setup?.can_initialize !== false
      || typeof accountId !== 'string' || !accountId.trim() || accountId.length > 256
      || account.account_type === 'PAPER_CREDIT'
      || account.ledger_capability !== undefined || account.new_enabled === true
      || current.account_configuration?.status !== 'CONFIGURED'
      || configuration?.account_id !== accountId
      || current.account_assembly?.status !== 'ASSEMBLED'
      || assembly?.account_id !== accountId
      || assembledRuntime?.assembled !== true
      || assembledRuntime.account_id !== accountId
      || assembledRuntime.broker_enabled !== false || assembledRuntime.live_enabled !== false
      || assembledRuntime.user_paper_uat !== 'NOT_READY') {
    return null;
  }
  return accountId;
}

export function canInitializeAccount(current) {
  return current?.stage === 'ACCOUNT_SETUP_NOT_READY'
    && current.account_setup?.status === 'NOT_INITIALIZED'
    && current.account_setup?.can_initialize === true
    && !isCreditAccount(current.account_setup?.account);
}

export function canConfigureAccount(current) {
  return current?.stage === 'ACCOUNT_SETUP_NOT_READY'
    && current.account_setup?.status === 'INITIALIZED'
    && ['UNCONFIGURED', 'STALE_DIGEST_REQUIRES_RECONFIGURE'].includes(current.account_configuration?.status)
    && !isCreditAccount(current.account_setup?.account)
    && !isCreditAccount(visibleLedger(current));
}

export function canAssembleAccount(current) {
  return current?.stage === 'ACCOUNT_SETUP_NOT_READY'
    && current.account_setup?.status === 'INITIALIZED'
    && current.account_configuration?.status === 'CONFIGURED'
    && ['NOT_ASSEMBLED', 'NEEDS_REASSEMBLY'].includes(current.account_assembly?.status)
    && !isCreditAccount(current.account_setup?.account)
    && !isCreditAccount(visibleLedger(current));
}

export function canControlRuntime(current) {
  return current?.stage !== 'PROFILE_RESTORE_COMPLETED_STOPPED'
    && !!(current?.runtime?.ledger_capability) && !isCreditAccount(visibleLedger(current));
}

export function canSubmitResearch(current) {
  if (!current) return false;
  if (current.validation || current.stage === 'BOOTSTRAP_NOT_READY'
      || current.stage === 'ACCOUNT_SETUP_NOT_READY'
      || current.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED') return false;
  if (isCreditAccount(visibleLedger(current))) return false;
  if (isProductionPaper(current)) return false;
  return !!current.runtime;
}

// Credit balances, collateral, liabilities and short inventory live in the
// nested credit reducer state.  Spot views must not infer a credit account's
// value or permissions from the immutable outer genesis envelope.
export function isCreditAccount(ledger) {
  return ledger?.account_type === 'PAPER_CREDIT';
}

export function isProductionPaper(current) {
  return current?.application != null && current.stage === 'ENGINEERING_VALIDATION';
}

export function isSyntheticSession(current) {
  return !!current?.validation;
}

export function visibleLedger(current) {
  if (!current) return null;
  if (current.runtime?.ledger) return current.runtime.ledger;
  if (current.stage === 'ACCOUNT_SETUP_NOT_READY' && current.account_setup?.account) return current.account_setup.account;
  return null;
}

// The authoritative ledger serialises open positions as ``lots`` and orders as
// a *mapping keyed by order_id*, because that is how the store indexes them
// internally.  Views that want to render rows need arrays, and previously each
// one re-derived that shape by hand -- which is how the terminal's ledger view
// came to test ``Array.isArray(ledger.orders)`` against a plain object and
// silently render "no orders" for a non-empty book.
//
// One adapter, used by every reader, keeps that translation in a single place.
export function ledgerRows(ledger) {
  if (!ledger || typeof ledger !== 'object') {
    return { holdings: [], orders: [], events: [] };
  }
  return {
    // Closed lots remain in the audit ledger with quantity zero. They are
    // historical records, not current holdings.
    holdings: asRows(ledger.holdings ?? ledger.lots).filter((lot) => Number(lot.quantity ?? lot.lots) !== 0),
    // Sort by acceptance time so the newest order is last; orders without a
    // timestamp keep their insertion order rather than jumping around.
    orders: asRows(ledger.orders).sort((a, b) =>
      String(a.accepted_at || a.created_at || '').localeCompare(
        String(b.accepted_at || b.created_at || ''),
      ),
    ),
    events: asRows(ledger.events),
  };
}

function asRows(value) {
  if (Array.isArray(value)) return value.slice();
  if (value && typeof value === 'object') return Object.values(value);
  return [];
}

// Keys the derivation action accepts inside the optional ``schedule``
// override.  Anything else is rejected by the backend, so only fields the
// form actually owns are ever forwarded.
const MINIMAL_SCHEDULE_FIELDS = ['schedule_id', 'version', 'calendar_id', 'run_times', 'window_start', 'window_end', 'freeze_time'];

// Read the small selection the derivation action needs.  This is the primary
// path: the backend computes the real policy/calendar digests from these
// values, so the browser never supplies a placeholder digest.
export function readMinimalAccountConfigurationForm(root = document, { allMarket = false } = {}) {
  const val = (id) => root.querySelector(`#${id}`)?.value?.trim() ?? '';
  const raw = {
    schedule_id: val('config-schedule-id'),
    version: val('config-schedule-version'),
    calendar_id: val('config-calendar-id'),
    run_times: val('config-run-times').split(',').map((s) => s.trim()).filter(Boolean),
    window_start: val('config-window-start'),
    window_end: val('config-window-end'),
    freeze_time: val('config-freeze-time'),
  };
  const schedule = {};
  for (const key of MINIMAL_SCHEDULE_FIELDS) {
    const value = raw[key];
    // A blank advanced field means "use the backend paper default", so it is
    // omitted rather than sent as an empty value the backend would reject.
    if (value === '' || (Array.isArray(value) && value.length === 0)) continue;
    if (key === 'version') {
      const parsed = Number(value);
      if (!Number.isFinite(parsed)) continue;
      schedule.version = parsed;
      continue;
    }
    schedule[key] = value;
  }
  const minimal = {
    model_name: val('config-model-name'),
  };
  if (allMarket) {
    // The browser chooses a mode; only the server may sign catalog membership,
    // completeness, or digest.  Never send symbols or directory evidence here.
    minimal.universe_mode = 'ALL_MARKET';
    minimal.research_mode = 'LAYERED';
    minimal.clock_binding_id = val('config-clock-binding-id') || 'PAPER-DEFAULT-CLOCK';
  } else {
    minimal.strategy_version = val('config-strategy-version');
    minimal.model_provider_id = val('config-model-provider-id');
    minimal.symbols = val('config-symbols').split(',').map((s) => s.trim()).filter(Boolean);
  }
  const localModelResourceDir = val('config-local-model-resource-dir');
  if (minimal.model_provider_id === 'llama-cpp' && localModelResourceDir) {
    minimal.local_model_resource_dir = localModelResourceDir;
  }
  const cashFraction = val('config-risk-cash-fraction');
  if (cashFraction) minimal.max_cash_fraction = cashFraction;
  const positionLots = val('config-risk-position-lots');
  if (positionLots) {
    const parsed = Number(positionLots);
    if (Number.isSafeInteger(parsed)) minimal.max_position_lots = parsed;
  }
  const dataBinding = allMarket ? '' : val('config-data-binding-id');
  if (dataBinding) minimal.data_binding_id = dataBinding;
  const tradingDays = val('config-trading-days').split(',').map((s) => s.trim()).filter(Boolean);
  // A blank trading-day field means "read the exchange calendar for me".  The
  // backend sources it and reports whether the days were verified against a
  // source or declared by hand, so the user is not the calendar.
  if (!allMarket && tradingDays.length) minimal.trading_days = tradingDays;
  const closeoutPolicy = val('config-closeout-policy');
  if (closeoutPolicy) minimal.simulation_closeout_policy_id = closeoutPolicy;
  if (!allMarket && Object.keys(schedule).length) minimal.schedule = schedule;
  if (allMarket) {
    minimal.research_interval_minutes = Number(val('config-research-interval') || 15);
    minimal.market_observation_interval_seconds = Number(
      val('config-observation-interval') || 60,
    );
  }
  return minimal;
}

// CONFIG/6 first-account choices are intentionally narrower than the legacy
// minimal form. Source bindings, identities, calendars, and all digests remain
// server-owned and therefore never appear in this request object.
export function readConfig6ChoicesFromForm(root = document) {
  const val = (id) => root.querySelector(`#${id}`)?.value?.trim() ?? '';
  return {
    model_name: val('config-model-name'),
    max_cash_fraction: val('config-risk-cash-fraction'),
    max_position_lots: Number(val('config-risk-position-lots')),
    minimum_listing_calendar_months: Number(val('config-minimum-listing-calendar-months')),
    research_interval_minutes: Number(val('config-research-interval')),
    market_observation_interval_seconds: Number(val('config-observation-interval')),
    closeout_choice: val('config-closeout-choice'),
  };
}

// The daily (CONFIG/7) first form serialises only what a person actually
// chose: an explicit free daily source, the saved model name, the fixed
// all-market / layered scope, the existing risk envelope and the listing-age
// gate.  Source qualification, policy, bundle, calendar, grant and route
// identities stay server-owned, and the minute-mode cadence/closeout knobs are
// never part of a daily packet -- a blank source stays blank here so it can be
// refused as unconfigured instead of becoming PAPER-DEFAULT-DATA.
const DAILY_SCHEDULE_OVERRIDE_FIELDS = ['run_times', 'window_start', 'window_end', 'freeze_time'];
const PINNED_LOCAL_DAILY_MODEL_NAME = 'aqn-qwen3-4b-pinned-candidate';

export function readDailyAccountConfigurationForm(root = document) {
  const val = (id) => root.querySelector(`#${id}`)?.value?.trim() ?? '';
  const rawSchedule = {
    run_times: val('config-run-times').split(',').map((s) => s.trim()).filter(Boolean),
    window_start: val('config-window-start'),
    window_end: val('config-window-end'),
    freeze_time: val('config-freeze-time'),
  };
  const schedule = {};
  for (const key of DAILY_SCHEDULE_OVERRIDE_FIELDS) {
    const value = rawSchedule[key];
    // Only an explicitly filled override is forwarded; a blank advanced field
    // means "use the server's approved daily default" and is omitted.
    if (value === '' || (Array.isArray(value) && value.length === 0)) continue;
    schedule[key] = value;
  }
  const minimal = {
    model_name: val('config-model-name'),
    universe_mode: 'ALL_MARKET',
    research_mode: 'LAYERED',
    data_binding_id: val('config-data-binding-id'),
    max_cash_fraction: val('config-risk-cash-fraction'),
    max_position_lots: Number(val('config-risk-position-lots')),
    minimum_listing_calendar_months: Number(val('config-minimum-listing-calendar-months')),
  };
  const localModelResourceDir = val('config-local-model-resource-dir');
  if (minimal.model_name === PINNED_LOCAL_DAILY_MODEL_NAME && localModelResourceDir) {
    minimal.local_model_resource_dir = localModelResourceDir;
  }
  if (Object.keys(schedule).length) minimal.schedule = schedule;
  return minimal;
}

export function readAccountConfigurationForm(root = document) {
  const val = (id) => root.querySelector(`#${id}`)?.value?.trim() ?? '';
  const symbols = val('config-symbols').split(',').map((s) => s.trim()).filter(Boolean);
  const tradingDays = val('config-trading-days').split(',').map((s) => s.trim()).filter(Boolean);
  const runTimes = val('config-run-times').split(',').map((s) => s.trim()).filter(Boolean);
  const scheduleId = val('config-schedule-id');
  const scheduleVersion = Number(val('config-schedule-version'));
  const calendarId = val('config-calendar-id');
  const configuration = {
    strategy_version: val('config-strategy-version'),
    policy_id: val('config-policy-id'),
    policy_digest: val('config-policy-digest'),
    calendar_id: calendarId,
    calendar_digest: val('config-calendar-digest'),
    schedule_id: scheduleId,
    schedule_version: scheduleVersion,
    schedule: {
      schedule_id: scheduleId,
      version: scheduleVersion,
      calendar_id: calendarId,
      trading_days: tradingDays,
      run_times: runTimes,
      window_start: val('config-window-start'),
      window_end: val('config-window-end'),
      freeze_time: val('config-freeze-time'),
      max_lateness_seconds: 60,
      max_clock_uncertainty_seconds: 1,
      timezone: 'Asia/Shanghai',
      schema: 'AQN-PAPER-SCHEDULE/1',
    },
    symbols,
    model_grant_id: val('config-model-grant-id'),
    model_grant_version: Number(val('config-model-grant-version')),
    model_account_id: val('config-model-account-id'),
    model_name: val('config-model-name'),
    model_provider_id: val('config-model-provider-id'),
    data_binding_id: val('config-data-binding-id') || 'PAPER-DEFAULT-DATA',
    clock_binding_id: val('config-clock-binding-id'),
  };
  const localModelResourceDir = val('config-local-model-resource-dir');
  if (configuration.model_provider_id === 'llama-cpp' && localModelResourceDir) {
    configuration.local_model_resource_dir = localModelResourceDir;
  }
  return configuration;
}
