import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const statePath = path.join(root, 'src/aq_next/static/js/workbench-state.js');
const formatPath = path.join(root, 'src/aq_next/static/js/terminal/format.js');
const setupPath = path.join(root, 'src/aq_next/static/js/views/setup.js');
const stateSource = fs.readFileSync(statePath, 'utf8').replace(/^export\s+/gm, '');
const formatSource = fs.readFileSync(formatPath, 'utf8').replace(/^export\s+/gm, '');
const commandSource = fs.readFileSync(path.join(root, 'src/aq_next/static/js/terminal/command.js'), 'utf8').replace(/^export\s+/gm, '');
const listingAgeSource = fs.readFileSync(path.join(root, 'src/aq_next/static/js/terminal/listing-age-control.js'), 'utf8')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
  .replace(/^export\s+/gm, '');
const setupSource = fs.readFileSync(setupPath, 'utf8')
  .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
  .replace(/^export\s+/gm, '');

const expectedFingerprint = {
  schema: 'AQN-LEGACY-POLICY-FINGERPRINT/1',
  status: 'LEGACY_V1_FEE_FINGERPRINT_ONLY',
  classification: 'CONFIG_POLICY_DIGEST_FINGERPRINT_ONLY',
  stored_manifest: 'NOT_REVALIDATED',
  execution_authority: false,
  migration_authority: false,
};

function createContext() {
  const context = {
    assembleAccount: async () => ({}),
    deriveAccountConfiguration: async () => ({}),
    initializeAccount: async () => ({}),
    reassembleAccount: async () => ({}),
    saveModelSettings: async () => ({}),
    getState: () => ({}),
    mutate: async (fn) => fn(),
    currentCommandKey: () => 'controlled-fixture-command',
    configureViaDerivation: async () => ({}),
    __stateJson: '',
  };
  vm.createContext(context);
  vm.runInContext(stateSource, context);
  vm.runInContext(formatSource, context);
  // setup.js releases its in-memory CONFIG/6 derive key through the real
  // terminal command helper, and the unconfigured daily first form renders
  // through the listing-age control, so both exported modules are loaded.
  vm.runInContext(commandSource, context);
  vm.runInContext(listingAgeSource, context);
  vm.runInContext(setupSource, context);
  return context;
}

function validState() {
  return {
    stage: 'ACCOUNT_SETUP_NOT_READY',
    user_paper_uat: 'NOT_READY',
    broker_enabled: false,
    live_enabled: false,
    account_setup: {
      status: 'INITIALIZED',
      account: {account_id: 'controlled-account', account_type: 'PAPER_CASH', initial_cash: '100000.00'},
    },
    account_configuration: {
      status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
      reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
      policy_binding: 'UNREPRODUCED',
      calendar_binding: 'MATCH',
      body_digest: 'VALID',
      profile_mutation: 'NONE',
      configuration: null,
      legacy_policy_fingerprint: {...expectedFingerprint},
    },
    account_assembly: {status: 'NOT_ASSEMBLED', assembly: null},
    model_settings: {provider_type: 'openai-compatible', quick_model: '', deep_model: '', enabled: false},
    readiness: {model: false, data: false, clock: false, fill: false, policy: false},
    resource_gaps: ['MODEL_CAPABILITY_NOT_READY'],
    snapshots: [],
    results: [],
    recovery_errors: [],
    application: null,
    runtime: null,
    scheduler: null,
    validation: null,
  };
}

function freezeDeep(value) {
  if (!value || typeof value !== 'object' || Object.isFrozen(value)) return value;
  Object.freeze(value);
  for (const child of Object.values(value)) freezeDeep(child);
  return value;
}

function render(context, state) {
  context.__stateJson = JSON.stringify(state);
  const fixture = vm.runInContext('JSON.parse(__stateJson)', context);
  freezeDeep(fixture);
  const before = JSON.stringify(fixture);
  const html = context.renderSetup(fixture);
  assert.equal(JSON.stringify(fixture), before, 'rendering must not change server status or diagnostic fields');
  return {html, fixture};
}

function withoutFingerprint(state) {
  const fallback = structuredClone(state);
  delete fallback.account_configuration.legacy_policy_fingerprint;
  return fallback;
}

test('exact legacy fingerprint DTO gets read-only guidance while existing account gates remain authoritative', () => {
  const context = createContext();
  const state = validState();
  const {html, fixture} = render(context, state);

  assert.match(html, /data-legacy-policy-fingerprint="recognized"/);
  assert.match(html, /配置摘要与旧版费用规则一致；账本政策尚未重新验证，暂不能启动。/);
  assert.match(html, /服务端状态：STALE_DIGEST_REQUIRES_RECONFIGURE；原因代码：ACCOUNT_CONFIG_DIGEST_MISMATCH/);
  assert.match(html, /data-act="configure" >保存设置/);
  assert.match(html, /data-act="assemble" disabled>准备账户/);
  assert.doesNotMatch(html, /data-act="(?:upgrade|migrate|rebuild)"/);
  assert.equal(fixture.account_configuration.status, 'STALE_DIGEST_REQUIRES_RECONFIGURE');
  assert.equal(fixture.account_configuration.reason, 'ACCOUNT_CONFIG_DIGEST_MISMATCH');
  assert.equal(fixture.account_assembly.status, 'NOT_ASSEMBLED');
});

test('missing, malformed, partial, or contradictory fingerprint evidence keeps generic stale guidance', async (t) => {
  const cases = [
    ['missing DTO', (state) => { delete state.account_configuration.legacy_policy_fingerprint; }],
    ['null DTO', (state) => { state.account_configuration.legacy_policy_fingerprint = null; }],
    ['array DTO', (state) => { state.account_configuration.legacy_policy_fingerprint = []; }],
    ['primitive DTO', (state) => { state.account_configuration.legacy_policy_fingerprint = 'legacy'; }],
    ['missing DTO field', (state) => { delete state.account_configuration.legacy_policy_fingerprint.status; }],
    ['wrong schema', (state) => { state.account_configuration.legacy_policy_fingerprint.schema = 'AQN-LEGACY-POLICY-FINGERPRINT/2'; }],
    ['wrong fingerprint status', (state) => { state.account_configuration.legacy_policy_fingerprint.status = 'READY'; }],
    ['wrong classification', (state) => { state.account_configuration.legacy_policy_fingerprint.classification = 'POLICY_REVALIDATED'; }],
    ['wrong stored manifest status', (state) => { state.account_configuration.legacy_policy_fingerprint.stored_manifest = 'VALID'; }],
    ['execution authority granted', (state) => { state.account_configuration.legacy_policy_fingerprint.execution_authority = true; }],
    ['migration authority granted', (state) => { state.account_configuration.legacy_policy_fingerprint.migration_authority = true; }],
    ['unexpected DTO field', (state) => { state.account_configuration.legacy_policy_fingerprint.execution_status = 'READY'; }],
    ['mismatched reason', (state) => { state.account_configuration.reason = 'OTHER_REASON'; }],
    ['mismatched policy binding', (state) => { state.account_configuration.policy_binding = 'MATCH'; }],
    ['mismatched calendar binding', (state) => { state.account_configuration.calendar_binding = 'UNREPRODUCED'; }],
    ['mismatched body digest', (state) => { state.account_configuration.body_digest = 'INVALID'; }],
    ['mismatched profile mutation', (state) => { state.account_configuration.profile_mutation = 'CHANGED'; }],
    ['mismatched configuration status', (state) => { state.account_configuration.status = 'UNCONFIGURED'; }],
  ];

  for (const [name, mutate] of cases) {
    await t.test(name, () => {
      const context = createContext();
      const state = validState();
      mutate(state);
      const expectedFallback = render(context, withoutFingerprint(state)).html;
      const {html, fixture} = render(context, state);

      assert.equal(html, expectedFallback, 'invalid evidence must render exactly the existing fallback for this status');
      assert.doesNotMatch(html, /data-legacy-policy-fingerprint="recognized"/);
      assert.equal(fixture.account_configuration.status, state.account_configuration.status);
      assert.equal(fixture.account_configuration.reason, state.account_configuration.reason);
      if (state.account_configuration.status === 'UNCONFIGURED') {
        // The unconfigured first form is now the approved daily (CONFIG/7) one.
        // The CONFIG/6 derive button no longer exists on an unconfigured account.
        assert.match(html, /data-daily-action="derive"[^>]*>生成配置预览/);
        assert.doesNotMatch(html, /config-clock-binding-id|clock_binding_id/);
      } else {
        assert.match(html, /data-act="configure" >保存设置/);
      }
      assert.match(html, /data-act="assemble" disabled>准备账户/);
    });
  }
});
