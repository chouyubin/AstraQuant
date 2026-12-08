import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import test from 'node:test';

const root = process.env.AQN_PROJECT_ROOT || process.cwd();
const formatPath = path.join(root, 'src/aq_next/static/js/terminal/format.js');
const setupPath = path.join(root, 'src/aq_next/static/js/views/setup.js');
const settingsPath = path.join(root, 'src/aq_next/static/js/pages/settings.js');
const runtimeStatusPath = path.join(root, 'src/aq_next/static/js/terminal/runtime-status.js');
const formatSource = fs.readFileSync(formatPath, 'utf8').replace(/^export\s+/gm, '');
const commandSource = fs.readFileSync(path.join(root, 'src/aq_next/static/js/terminal/command.js'), 'utf8').replace(/^export\s+/gm, '');
const setupSource = fs.readFileSync(setupPath, 'utf8')
  .replaceAll('import.meta.url', "'http://aqn-test.local/js/views/setup.js'")
  .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
  .replace(/^export\s+/gm, '');
const settingsSource = fs.readFileSync(settingsPath, 'utf8');
const runtimeStatusSource = fs.readFileSync(runtimeStatusPath, 'utf8');

function contextWithFormat() {
  const context = {
    canInitializeAccount: () => false,
    canConfigureAccount: () => false,
    canAssembleAccount: () => false,
    readMinimalAccountConfigurationForm: () => ({}),
    initialCashCents: () => null,
    assembleAccount: async () => ({}),
    deriveAccountConfiguration: async () => ({}),
    initializeAccount: async () => ({}),
    reassembleAccount: async () => ({}),
    saveModelSettings: async () => ({}),
    getState: () => ({}),
    mutate: async (fn) => fn(),
    currentCommandKey: () => 'controlled-fixture-command',
    configureViaDerivation: async () => ({}),
  };
  vm.createContext(context);
  vm.runInContext(formatSource, context);
  // setup.js releases its in-memory CONFIG/6 derive key through the real
  // terminal command helper, so the fixture loads that exported module.
  vm.runInContext(commandSource, context);
  vm.runInContext(setupSource, context);
  return context;
}

test('usage display distinguishes current MODEL policy, missing DATA state, and TEST_CALL limits', () => {
  const context = contextWithFormat();
  const summary = context.budgetUsageText({
    model: {
      status: 'TRACKING', limit_policy: 'UNLIMITED', consumption_policy: 'UNLIMITED', active: true,
      used_calls: 6, unknown_cost_calls: 2, actual_cost_total: null, execution_authority: false,
    },
    data: null,
    test: {limit_origin: 'TEST_CALL', max_calls: 8, used_calls: 3, remaining_calls: 5, active: true},
  });

  assert.match(summary, /MODEL：累计政策 UNLIMITED；状态记录中；已记录 6 次；未知成本 2 次；费用未知（null）/);
  assert.match(summary, /DATA：未知（当前工作台未提供用量状态）/);
  assert.match(summary, /TEST：受控 LIMITED；状态活动状态已确认；已用 3 \/ 8 次，剩余 5 次/);
  assert.match(summary, /用量显示不会授予调用或 Paper 资格/);
  assert.doesNotMatch(summary, /费用未知（null）(?:元|人民币|CNY)/);
});

test('usage display never infers UNLIMITED from missing or conflicting fields and preserves revocation', () => {
  const context = contextWithFormat();
  const summary = context.budgetUsageText({
    model: {status:'REVOKED',active:false,limit_policy:'UNLIMITED',consumption_policy:'LIMITED',used_calls:4,actual_cost_total:null},
    data: {status:'TRACKING',active:true,used_calls:2},
    test: {limit_origin:'PROJECT',used_calls:0},
  });

  assert.match(summary, /MODEL：累计政策 未知；状态已撤销（REVOKED）；已记录 4 次；费用未知（null）/);
  assert.match(summary, /DATA：累计政策 未知；状态记录中；已记录 2 次/);
  assert.match(summary, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
  assert.doesNotMatch(summary, /累计政策 UNLIMITED/);
});

test('usage display keeps owner-required and unknown explicit instead of treating either as an active policy', () => {
  const context = contextWithFormat();
  const summary = context.budgetUsageText({
    model: {status:'UNKNOWN',active:null,used_calls:1},
    data: {status:'OWNER_REQUIRED',active:true,used_calls:2},
    test: {limit_origin:'TEST_CALL',used_calls:0},
  });

  assert.match(summary, /MODEL：累计政策 未知；状态未知（UNKNOWN）；已记录 1 次/);
  assert.match(summary, /DATA：累计政策 未知；状态当前 owner 授权缺失（OWNER_REQUIRED）；已记录 2 次/);
  assert.match(summary, /TEST：受控 额度参数未知；状态未知（活动状态未确认）；已用 0 \/ 未知 次，剩余 未知 次/);
  assert.doesNotMatch(summary, /累计政策 UNLIMITED/);
  assert.doesNotMatch(summary, /TEST：受控 LIMITED/);
});

test('setup surface exposes read-only usage without converting it into readiness', () => {
  const context = contextWithFormat();
  const rendered = context.renderSetup({
    account_setup: {status:'INITIALIZED',account:{account_id:'controlled-account',account_type:'PAPER_CASH',initial_cash:'100000.00'}},
    account_configuration: {status:'NOT_CONFIGURED',configuration:null},
    account_assembly: {status:'NOT_ASSEMBLED',assembly:null},
    model_settings: {provider_type:'openai-compatible',quick_model:'fixture-model',enabled:true},
    readiness: {model:false,data:false,clock:false,fill:false,policy:false},
    resource_gaps: ['MODEL_CAPABILITY_NOT_READY'],
    model_budget: {
      status:'TRACKING',limit_policy:'UNLIMITED',consumption_policy:'UNLIMITED',active:true,
      used_calls:6,unknown_cost_calls:2,actual_cost_total:null,execution_authority:false,
    },
    validation: {budget:{limit_origin:'TEST_CALL',max_calls:8,used_calls:3,remaining_calls:5,active:true}},
  });

  assert.match(rendered, /当前模型、数据与 TEST 用量/);
  assert.match(rendered, /MODEL：累计政策 UNLIMITED/);
  assert.match(rendered, /DATA：未知（当前工作台未提供用量状态）/);
  assert.match(rendered, /TEST：受控 LIMITED；状态活动状态已确认；已用 3 \/ 8 次，剩余 5 次/);
  assert.match(rendered, /模型能力[\s\S]*?未就绪/);
  assert.doesNotMatch(rendered, /模型用量已就绪|Paper 资格已通过/);
});

test('usage display shows reported cost and revoked TEST state without granting either policy', () => {
  const context = contextWithFormat();
  const summary = context.budgetUsageText({
    model: {status:'TRACKING',active:true,consumption_policy:'UNLIMITED',limit_policy:'UNLIMITED',used_calls:2,actual_cost_total:'12.50',unit:'CNY'},
    test: {limit_origin:'TEST_CALL',status:'REVOKED',active:false,max_calls:8,used_calls:3,remaining_calls:5},
  });

  assert.match(summary, /MODEL：累计政策 UNLIMITED；状态记录中；已记录 2 次；已报告费用 12\.50 CNY/);
  assert.match(summary, /TEST：受控 LIMITED；状态已撤销（REVOKED）；已用 3 \/ 8 次，剩余 5 次/);
});

test('state mapping prefers explicit TEST_CALL DTO, keeps unavailable unknown, and supports legacy fallback', () => {
  const context = contextWithFormat();
  const unavailable = context.budgetUsageTextForState({
    test_call_budget: {status:'UNAVAILABLE',limit_origin:'TEST_CALL',execution_authority:false},
    validation: {budget:{limit_origin:'TEST_CALL',max_calls:99,used_calls:7,remaining_calls:92,active:true}},
  });
  const current = context.budgetUsageTextForState({
    test_call_budget: {limit_origin:'TEST_CALL',max_calls:8,used_calls:3,remaining_calls:5,active:true},
  });
  const legacy = context.budgetUsageTextForState({
    validation: {budget:{limit_origin:'TEST_CALL',max_calls:4,used_calls:1,remaining_calls:3,active:true}},
  });
  const missing = context.budgetUsageTextForState({});
  const explicitNull = context.budgetUsageTextForState({
    test_call_budget: null,
    validation: {budget:{limit_origin:'TEST_CALL',max_calls:99,used_calls:7,remaining_calls:92,active:true}},
  });

  assert.match(unavailable, /TEST：受控 额度参数未知；状态未知（UNKNOWN）；已用 未知 \/ 未知 次，剩余 未知 次/);
  assert.doesNotMatch(unavailable, /已用 7 \/ 99 次|剩余 92 次/);
  assert.match(current, /TEST：受控 LIMITED；状态活动状态已确认；已用 3 \/ 8 次，剩余 5 次/);
  assert.match(legacy, /TEST：受控 LIMITED；状态活动状态已确认；已用 1 \/ 4 次，剩余 3 次/);
  assert.match(missing, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
  assert.match(explicitNull, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
  assert.doesNotMatch(explicitNull, /已用 7 \/ 99 次|剩余 92 次/);
  assert.match(settingsSource, /budgetUsageTextForState\(state\)/);
  assert.match(setupSource, /budgetUsageForState\(state\)/);
  assert.match(runtimeStatusSource, /budgetUsageTextForState\(state\)/);
});
