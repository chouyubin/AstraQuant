// Legacy derive -> configure chain for the existing recovery path. First-account
// CONFIG/6 uses the separate preview/confirm functions below.
//
// configure_account requires exactly the 16 fields the derivation produced, so
// the two steps cannot be separated: the browser must ask the backend to derive
// the real policy/calendar digests and then submit that mapping unchanged.  Any
// attempt to assemble the payload by hand risks a placeholder digest, which the
// backend rejects (ACCOUNT_CONFIG_REQUEST_INVALID) or, worse, binds.
//
// This mirrors the proven chain in js/pages/simulation.js rather than inventing
// a second one.

import {
  configureAccount,
  configureConfig6Account,
  deriveAccountConfiguration,
  deriveDailyAccountConfiguration as requestDailyDerivation,
  deriveConfig6AccountConfiguration,
} from '../api.js';
import { isMinimumListingCalendarMonths } from './listing-age-control.js';

const CONFIG6_DERIVATION_RESULT = 'AQN-PAPER-CONFIG6-DERIVATION-RESULT/2';
const CONFIG6_CONFIGURE_RESULT = 'AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1';
const CONFIG6_BLOCKER_OWNERS = new Set([
  'POLICY_SOURCE', 'PHASE_SOURCE', 'MINUTE_SOURCE', 'CALENDAR', 'TEAM_CAPACITY',
  'PIT_RIGHTS', 'NEWS_RIGHTS', 'MODEL_ROUTE', 'MODEL_GRANT',
]);

function exactObject(value, keys) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).length === keys.length
    && keys.every((key) => Object.hasOwn(value, key));
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

function validBlockers(value) {
  return Array.isArray(value) && value.length > 0 && value.every((blocker) =>
    exactObject(blocker, ['owner', 'code'])
      && CONFIG6_BLOCKER_OWNERS.has(blocker.owner)
      && nonEmptyString(blocker.code));
}

function invalidResult(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

function validPreviewSummary(summary, choices) {
  const fields = [
    'universe_label', 'strategy_label', 'model_name', 'max_cash_fraction',
    'max_position_lots', 'minimum_listing_calendar_months', 'research_interval_minutes',
    'market_observation_interval_seconds', 'closeout_choice',
    'trusted_clock_display_name', 'calendar', 'market_universe',
  ];
  if (!exactObject(summary, fields)
    || !['universe_label', 'strategy_label', 'model_name', 'trusted_clock_display_name']
      .every((field) => nonEmptyString(summary[field]))
    || typeof summary.max_cash_fraction !== 'string'
    || !/^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(summary.max_cash_fraction)
    || Number(summary.max_cash_fraction) <= 0 || Number(summary.max_cash_fraction) > 1
    || !Number.isSafeInteger(summary.max_position_lots)
    || summary.max_position_lots < 1 || summary.max_position_lots > 1_000_000
    || !isMinimumListingCalendarMonths(summary.minimum_listing_calendar_months)
    || !Number.isSafeInteger(summary.research_interval_minutes)
    || summary.research_interval_minutes < 5 || summary.research_interval_minutes > 120
    || !Number.isSafeInteger(summary.market_observation_interval_seconds)
    || summary.market_observation_interval_seconds < 30
    || summary.market_observation_interval_seconds > 300
    || !['AFTER_WINDOW_PLUS_2_MINUTES', 'WINDOW_EVIDENCE_ONLY'].includes(summary.closeout_choice)
    || !exactObject(summary.calendar, ['source_grade', 'coverage_start', 'coverage_end'])
    || !nonEmptyString(summary.calendar.source_grade)
    || !/^\d{4}-\d{2}-\d{2}$/.test(summary.calendar.coverage_start)
    || !/^\d{4}-\d{2}-\d{2}$/.test(summary.calendar.coverage_end)
    || !exactObject(summary.market_universe, ['display_label', 'eligible_symbol_count'])
    || !nonEmptyString(summary.market_universe.display_label)
    || !Number.isSafeInteger(summary.market_universe.eligible_symbol_count)
    || summary.market_universe.eligible_symbol_count < 1) return false;

  return summary.model_name === choices.model_name
    && Number(summary.max_cash_fraction) === Number(choices.max_cash_fraction)
    && summary.max_position_lots === choices.max_position_lots
    && summary.minimum_listing_calendar_months === choices.minimum_listing_calendar_months
    && summary.research_interval_minutes === choices.research_interval_minutes
    && summary.market_observation_interval_seconds === choices.market_observation_interval_seconds
    && summary.closeout_choice === choices.closeout_choice;
}

export function validateConfig6DerivationResult(value, commandKey, choices) {
  if (!value || value.schema !== CONFIG6_DERIVATION_RESULT
    || value.command_key !== commandKey) throw invalidResult('CONFIG6_DERIVATION_RESULT_INVALID');

  if (value.status === 'PREVIEW_AVAILABLE') {
    if (!exactObject(value, ['schema', 'status', 'command_key', 'derivation_ref', 'expires_in_seconds', 'summary'])
      || typeof value.derivation_ref !== 'string'
      || !/^[A-Za-z0-9_-]{43}$/.test(value.derivation_ref)
      || !Number.isSafeInteger(value.expires_in_seconds)
      || value.expires_in_seconds < 1 || value.expires_in_seconds > 300
      || !validPreviewSummary(value.summary, choices)) {
      throw invalidResult('CONFIG6_DERIVATION_RESULT_INVALID');
    }
    return value;
  }

  if (value.status === 'NOT_READY') {
    if (!exactObject(value, ['schema', 'status', 'command_key', 'blockers'])
      || !validBlockers(value.blockers)) throw invalidResult('CONFIG6_DERIVATION_RESULT_INVALID');
    return value;
  }

  if (value.status === 'REJECTED') {
    if (!exactObject(value, ['schema', 'status', 'command_key', 'code'])
      || !nonEmptyString(value.code)) throw invalidResult('CONFIG6_DERIVATION_RESULT_INVALID');
    return value;
  }

  throw invalidResult('CONFIG6_DERIVATION_RESULT_INVALID');
}

export function validateConfig6ConfigureResult(value, commandKey) {
  if (!value || value.schema !== CONFIG6_CONFIGURE_RESULT
    || value.command_key !== commandKey) throw invalidResult('CONFIG6_CONFIGURE_RESULT_INVALID');

  if (value.status === 'CONFIGURED') {
    if (!exactObject(value, [
      'schema', 'status', 'command_key', 'account_configuration_status',
      'account_configuration_schema',
    ]) || value.account_configuration_status !== 'CONFIGURED'
      || value.account_configuration_schema !== 'AQN-PAPER-ACCOUNT-CONFIG/6') {
      throw invalidResult('CONFIG6_CONFIGURE_RESULT_INVALID');
    }
    return value;
  }

  if (value.status === 'NOT_READY') {
    if (!exactObject(value, ['schema', 'status', 'command_key', 'blockers'])
      || !validBlockers(value.blockers)) throw invalidResult('CONFIG6_CONFIGURE_RESULT_INVALID');
    return value;
  }

  if (value.status === 'REJECTED') {
    if (!exactObject(value, ['schema', 'status', 'command_key', 'code'])
      || !nonEmptyString(value.code)) throw invalidResult('CONFIG6_CONFIGURE_RESULT_INVALID');
    return value;
  }

  throw invalidResult('CONFIG6_CONFIGURE_RESULT_INVALID');
}

export async function deriveConfig6Preview(choices, commandKey) {
  const response = await deriveConfig6AccountConfiguration(choices, commandKey);
  return validateConfig6DerivationResult(response, commandKey, choices);
}

export async function confirmConfig6Preview(derivationRef, commandKey) {
  const response = await configureConfig6Account(derivationRef, commandKey);
  return validateConfig6ConfigureResult(response, commandKey);
}

export async function configureViaDerivation(minimal, commandKey) {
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
  // The derived mapping is submitted verbatim: the digests in it are the
  // backend's own, and re-shaping it would break the byte-level comparison the
  // write-once check performs on replay.
  return configureAccount(configuration, commandKey);
}

// Daily (CONFIG/7) derive -> review -> save chain.  The derivation is the
// read-only sibling of derive_account_configuration: it takes exactly the
// human-choice packet, returns the same DERIVED receipt shape ({status,
// configuration, calendar_provenance}) and creates no command identity.  The
// save below is still the original user-confirmed configure_account write with
// its own command_key, so a lost response is reconciled by retrying the same
// intent until the backend invalidates it.
const DAILY_REQUIRED_FIELDS = [
  'research_team_role_spec_version', 'team_role_routes',
  'daily_bar_source_provider_contract_ids', 'daily_execution_bundle',
];
// A minute-mode or closeout body is the CONFIG/6 shape.  Accepting one here
// would let a mismatched response be written as the daily configuration, so the
// receipt is rejected instead of being forwarded to configure_account.
const DAILY_FORBIDDEN_FIELDS = [
  'minute_bar_source_provider_contract_ids', 'execution_bundle',
  'phase_execution_binding', 'simulation_closeout_policy_id',
  'reference_interval_seconds', 'research_interval_minutes',
];

function invalidDailyResult(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

export function validateDailyDerivedReceipt(receipt, minimal) {
  if (!isRecord(receipt) || receipt.status !== 'DERIVED'
      || !isRecord(receipt.configuration) || !isRecord(receipt.calendar_provenance)) {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
  }
  const configuration = receipt.configuration;
  if (DAILY_REQUIRED_FIELDS.some((field) => !Object.hasOwn(configuration, field))
      || DAILY_FORBIDDEN_FIELDS.some((field) => Object.hasOwn(configuration, field))) {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_SCHEMA_MISMATCH');
  }
  const requestedStrategy = minimal?.strategy_version ?? 'paper-default@1';
  const derivedStrategy = configuration.strategy_version ?? 'paper-default@1';
  if (configuration.model_name !== minimal?.model_name || derivedStrategy !== requestedStrategy) {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
  }
  if (Array.isArray(minimal?.symbols)) {
    const requested = new Set(minimal.symbols);
    if (requested.size !== minimal.symbols.length || !Array.isArray(configuration.symbols)
        || configuration.symbols.length !== requested.size
        || new Set(configuration.symbols).size !== requested.size
        || configuration.symbols.some(symbol => !requested.has(symbol))
        || configuration.universe_mode === 'ALL_MARKET') {
      throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
    }
  }
  const modelSource = minimal?.model_source;
  if (modelSource !== undefined
      && !['SAVED_QUICK', 'PINNED_LOCAL_QWEN'].includes(modelSource)) {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
  }
  const localModelSelected = modelSource === 'PINNED_LOCAL_QWEN'
    || (modelSource === undefined
      && minimal?.model_name === 'aqn-qwen3-4b-pinned-candidate');
  if (localModelSelected
      && minimal?.model_name !== 'aqn-qwen3-4b-pinned-candidate') {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
  }
  const requestHasLocalDirectory = Object.hasOwn(minimal || {}, 'local_model_resource_dir');
  const resultHasLocalDirectory = Object.hasOwn(
    configuration, 'local_model_resource_dir',
  );
  if ((requestHasLocalDirectory && !localModelSelected)
      || requestHasLocalDirectory !== resultHasLocalDirectory
      || (requestHasLocalDirectory
        && configuration.local_model_resource_dir !== minimal.local_model_resource_dir)
      || (localModelSelected && configuration.model_provider_id !== 'llama-cpp')) {
    throw invalidDailyResult('DAILY_DERIVATION_RESULT_INVALID');
  }
  return receipt;
}

export async function deriveDailyAccountConfiguration(minimal) {
  const receipt = await requestDailyDerivation(minimal);
  return validateDailyDerivedReceipt(receipt, minimal);
}

export async function saveDailyAccountConfiguration(receipt, commandKey, minimal) {
  // Re-check immediately before the write so a stale or mismatched receipt can
  // never reach configure_account as a CONFIG/6 body.
  validateDailyDerivedReceipt(receipt, minimal);
  return configureAccount(receipt.configuration, commandKey);
}
