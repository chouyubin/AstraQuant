import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import test from 'node:test';

const candidateRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const readCandidate = relative => fs.readFileSync(path.join(candidateRoot, relative), 'utf8');
const stripImports = source => source.replace(/^import[\s\S]*?from\s+['"][^'"]+['"];\s*$/gm, '');
const commandSource = readCandidate('src/aq_next/static/js/terminal/command.js').replace(/^export\s+/gm, '');

function bootSetup({ derivationError = null } = {}) {
  const formatContext = {};
  vm.createContext(formatContext);
  vm.runInContext(stripImports(readCandidate('src/aq_next/static/js/terminal/format.js'))
    .replace(/^export\s+/gm, ''), formatContext);

  let state = null;
  let mutateCalls = 0;
  const modelSaves = [];
  const accountConfigurations = [];
  const minimal = {
    universe_mode: 'ALL_MARKET', research_mode: 'LAYERED', model_name: 'gpt-4o-mini',
    max_cash_fraction: '0.2', max_position_lots: 1,
    research_interval_minutes: 15, market_observation_interval_seconds: 60,
  };
  const context = {
    canInitializeAccount: () => false,
    canConfigureAccount: () => true,
    canAssembleAccount: () => false,
    readMinimalAccountConfigurationForm: () => ({ ...minimal }),
    initialCashCents: () => 10000000,
    assembleAccount: async () => ({}),
    deriveAccountConfiguration: async () => ({}),
    initializeAccount: async () => ({}),
    reassembleAccount: async () => ({}),
    saveModelSettings: async (config, commandKey) => {
      modelSaves.push({ config, commandKey });
      return { status: 'SAVED' };
    },
    esc: value => String(value ?? ''),
    known: value => String(value ?? '—'),
    money: value => String(value ?? ''),
    num: value => String(value ?? ''),
    reasonText: code => formatContext.reasonText(code),
    emptyState: () => '',
    budgetUsageTextForState: () => '未核验',
    getState: () => state,
    mutate: async action => {
      mutateCalls += 1;
      return action();
    },
    currentCommandKey: action => `fixture-${action}`,
    configureViaDerivation: async (configuration, commandKey) => {
      accountConfigurations.push({ configuration, commandKey });
      if (derivationError) throw derivationError;
      return { status: 'CONFIGURED' };
    },
  };
  vm.createContext(context);
  // setup.js releases its in-memory CONFIG/6 derive key through the real
  // terminal command helper, so the fixture loads that exported module instead
  // of a hand-written stand-in.
  vm.runInContext(commandSource, context);
  // The legacy single-request action keeps its storage-free fixture key.
  context.currentCommandKey = action => `fixture-${action}`;
  const setup = stripImports(readCandidate('src/aq_next/static/js/views/setup.js'))
    .replace(/^export\s+\{\s*deriveAccountConfiguration\s*\};\s*$/gm, '')
    .replace(/^export\s+/gm, '');
  vm.runInContext(setup, context);
  const actions = vm.runInContext('setupActions', context);
  const render = vm.runInContext('renderSetup', context);
  return {
    configure(settings) {
      state = { model_settings: settings };
      return actions.configure({});
    },
    modelSaves,
    accountConfigurations,
    reasonText: code => formatContext.reasonText(code),
    render,
    get mutateCalls() { return mutateCalls; },
  };
}

test('default offline-demo setup normalizes legacy deployment and saves the account chain', async () => {
  const h = bootSetup();
  await h.configure({
    provider_type: 'offline-demo', deployment: 'LEGACY_UNVERIFIED',
    quick_model: 'gpt-4o-mini', deep_model: 'gpt-4o-mini', enabled: false, api_key_set: false,
  });

  assert.equal(h.mutateCalls, 1);
  assert.equal(h.modelSaves.length, 1);
  assert.equal(h.modelSaves[0].config.deployment, 'OFFLINE');
  assert.equal(h.modelSaves[0].config.enabled, false);
  assert.equal('api_key' in h.modelSaves[0].config, false);
  assert.equal(h.accountConfigurations.length, 1);
});

test('enabled offline-demo fails before any settings or account write', async () => {
  const h = bootSetup();

  await assert.rejects(
    h.configure({ provider_type: 'offline-demo', deployment: 'LEGACY_UNVERIFIED', enabled: true }),
    /离线演示只允许 OFFLINE 部署并保持关闭/,
  );

  assert.equal(h.mutateCalls, 0);
  assert.equal(h.modelSaves.length, 0);
  assert.equal(h.accountConfigurations.length, 0);
});

test('offline-demo with a retained key at the legacy identity gives the clear-key instruction', async () => {
  const h = bootSetup();

  await assert.rejects(
    h.configure({ provider_type: 'offline-demo', deployment: 'LEGACY_UNVERIFIED', enabled: false, api_key_set: true }),
    /离线演示不能保留 API 密钥/,
  );

  assert.equal(h.mutateCalls, 0);
  assert.equal(h.modelSaves.length, 0);
  assert.equal(h.accountConfigurations.length, 0);
});

test('configured real provider keeps its selected deployment and enabled state', async () => {
  const h = bootSetup();
  await h.configure({
    provider_type: 'openai-compatible', deployment: 'USER_CONFIGURED_REMOTE',
    base_url: 'https://models.example/v1', quick_model: 'model-q', deep_model: 'model-d',
    enabled: true, api_key_set: true,
  });

  assert.equal(h.modelSaves[0].config.deployment, 'USER_CONFIGURED_REMOTE');
  assert.equal(h.modelSaves[0].config.enabled, true);
  assert.equal(h.accountConfigurations.length, 1);
});

test('non-executable provider refusal points to model settings and preserves the backend code', async () => {
  const code = 'ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE';
  const h = bootSetup({ derivationError: new Error(`配置派生失败（${code}）`) });
  let rejection;

  await assert.rejects(
    h.configure({
      provider_type: 'offline-demo', deployment: 'OFFLINE',
      quick_model: 'gpt-4o-mini', deep_model: 'gpt-4o-mini', enabled: false, api_key_set: false,
    }),
    error => { rejection = error; return true; },
  );

  assert.equal(rejection.message, code, 'the server refusal remains the rejected code');
  assert.match(h.reasonText(code), /本页“模型服务设置”入口/);
  assert.match(h.reasonText(code), /账户配置仍未保存/);
  assert.equal(h.modelSaves.length, 1);
  assert.equal(h.accountConfigurations.length, 1, 'derivation was attempted and rejected');
});

test('stale digest notice reports server state without assuming a cause or migration', () => {
  const h = bootSetup();
  const html = h.render({
    account_setup: { status: 'INITIALIZED', account: { initial_cash: '100000.00' } },
    account_configuration: {
      status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
      reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
    },
    account_assembly: { status: 'NOT_ASSEMBLED' },
    model_settings: { enabled: false },
    readiness: {},
    resource_gaps: [],
  });

  assert.match(html, /状态：STALE_DIGEST_REQUIRES_RECONFIGURE；原因代码：ACCOUNT_CONFIG_DIGEST_MISMATCH/);
  assert.match(html, /保留现有配置/);
  assert.match(html, /不会自动迁移、覆盖配置或将状态标为就绪/);
  assert.match(html, /data-act="assemble" disabled/);
  assert.match(html, /href="\/settings\.html#model-config-title"/);
  assert.doesNotMatch(html, /交易日历已滚动|重新保存即可|旧文件会先归档/);
});
