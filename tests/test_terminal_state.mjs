import assert from 'node:assert/strict';
import {
  canAssembleAccount, canConfigureAccount, canControlRuntime, canInitializeAccount,
  canSubmitResearch, normalizeState, restoredHistoryAccountId, visibleLedger,
} from '../src/aq_next/static/js/workbench-state.js';

const bootstrap = {
  stage: 'BOOTSTRAP_NOT_READY',
  user_paper_uat: 'NOT_READY',
  broker_enabled: false,
  live_enabled: false,
  snapshots: [],
  results: [],
  resource_gaps: ['PAPER_FILL_NOT_READY'],
  recovery_errors: [],
  runtime: null,
  application: {
    status: 'NOT_READY',
    broker_capability: false,
    live_capability: false,
  },
  scheduler: null,
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  validation: null,
};

assert.equal(normalizeState(bootstrap), bootstrap);
assert.throws(
  () => normalizeState({ ...bootstrap, readiness: { model: false, data: false, clock: false, policy: false } }),
  /readiness/,
  'a missing fill gate must not be accepted as a complete readiness DTO',
);
assert.throws(
  () => normalizeState({ ...bootstrap, readiness: { ...bootstrap.readiness, fill: 'false' } }),
  /readiness/,
  'readiness values must be booleans, not truthy strings',
);
assert.throws(
  () => normalizeState({ ...bootstrap, readiness: { ...bootstrap.readiness, fill: true } }),
  /只读启动就绪状态/,
  'a read-only bootstrap cannot advertise simulated-fill authority',
);

const restoredProjection = {
  marker_status: 'COMPLETED', execution_blocked: true, activation_authorized: false,
  runtime_state: 'STOPPED', completion_id: 'completion-1', migration_id: 'migration-1',
  profile_id: 'profile-1', account_id: 'restored-cash-account',
};
const restored = {
  status: 'NOT_READY', stage: 'PROFILE_RESTORE_COMPLETED_STOPPED', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false, runtime_state: 'STOPPED', profile_restore: restoredProjection,
  snapshots: [], results: [], resource_gaps: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'], recovery_errors: [],
  runtime: null, scheduler: null, validation: null,
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  application: {
    status: 'NOT_READY', stage: 'PROFILE_RESTORE_COMPLETED_STOPPED', user_paper_uat: 'NOT_READY',
    reasons: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'], runtime: null, application: null,
    scheduler: null, readiness: null, resource_gaps: ['PROFILE_RESTORE_COMPLETED_READ_ONLY'],
    broker_enabled: false, live_enabled: false, runtime_state: 'STOPPED',
    profile_restore: { ...restoredProjection },
  },
  account_setup: {
    status: 'INITIALIZED', can_initialize: false,
    account: { account_id: 'restored-cash-account', account_type: 'PAPER_SPOT', initial_cash: '100000.00' },
  },
  account_configuration: { status: 'CONFIGURED', configuration: {} },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
};

assert.equal(normalizeState(restored), restored,
  'the exact owner-issued completed/stopped restore status is accepted');
assert.equal(restoredHistoryAccountId(restored), 'restored-cash-account',
  'History receives only the owner-bound account id');
assert.equal(visibleLedger(restored), null,
  'a stopped restore never becomes a runtime ledger for other pages');
assert.equal(canInitializeAccount(restored), false);
assert.equal(canConfigureAccount({ ...restored, account_configuration: { status: 'UNCONFIGURED' } }), false);
assert.equal(canAssembleAccount(restored), false);
assert.equal(canControlRuntime({ ...restored, runtime: { ledger_capability: true } }), false);
assert.equal(canSubmitResearch({ ...restored, runtime: { ledger_capability: true } }), false);

assert.throws(
  () => normalizeState({ ...restored, profile_restore: { ...restoredProjection, activation_authorized: true } }),
  /恢复完成身份|恢复后只读应用状态/,
  'restore completion cannot authorize activation',
);
assert.throws(
  () => normalizeState({ ...restored, profile_restore: { ...restoredProjection, account_id: 'different-account' } }),
  /恢复后只读应用状态|恢复后只读账户身份/,
  'the displayed account must match both owner projections',
);
assert.throws(
  () => normalizeState({ ...restored, runtime: { ledger_capability: true } }),
  /恢复后只读运行能力/,
  'completed restore cannot expose a runtime capability',
);
assert.equal(restoredHistoryAccountId({
  ...restored,
  account_setup: { ...restored.account_setup, account: { ...restored.account_setup.account, account_type: 'PAPER_CREDIT' } },
}), null, 'History does not open a cash event query for a credit account');

console.log('terminal readiness state validation passed');
