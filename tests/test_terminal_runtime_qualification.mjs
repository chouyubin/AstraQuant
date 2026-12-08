// SOURCE rendering assertions. No browser, financial execution or qualification.
import assert from 'node:assert/strict';
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.document = { getElementById: () => null, querySelectorAll: () => [], addEventListener() {} };
const { runtimeQualificationText, reasonText } = await import('../src/aq_next/static/js/terminal/format.js');
const { renderHome } = await import('../src/aq_next/static/js/views/home.js');
const report = {
  schema: 'AQN-PAPER-RUNTIME-QUALIFICATION/1', state: 'NOT_READY',
  dependencies: [{ key: 'market.pit', state: 'MISSING' },
    { key: 'model.inference', state: 'MISSING' },
    { key: 'execution.phase.OPEN_AUCTION', state: 'MISSING' },
    { key: 'execution.phase.FIXED_PRICE_MATCH', state: 'MISSING' },
    { key: 'profile_lease', state: 'VERIFIED' }],
};
assert.equal(runtimeQualificationText(null), '');
assert.equal(runtimeQualificationText({ ...report, schema: 'untrusted-version' }), '');
assert.equal(runtimeQualificationText(report), '运行资格尚未就绪；待核验：历史行情与数据时点、五角色真实推理、交易阶段行情。');
assert.equal(runtimeQualificationText({ ...report, state: 'READY_FOR_PUBLICATION', dependencies: [] }), '运行资格待启动时验证。');
assert.equal(runtimeQualificationText({ ...report, state: 'REVOKED', dependencies: [] }), '运行资格已撤销。');
assert.equal(reasonText('OFFLINE_DEMO_CONFIGURATION_NOT_ALLOWED'), '离线演示只允许 OFFLINE 部署并保持关闭；请在模型服务设置中修正部署与启用状态。');
const state = {
  stage: 'ENGINEERING_VALIDATION', validation: null, user_paper_uat: 'NOT_READY',
  runtime: { ledger_capability: true, ledger: { version: 0, cash: '100000.00',
    initial_cash: '100000.00', realized_pnl: '0.00', new_enabled: false, paused: true, lots: [], orders: {} } },
  application: { mode: 'PAPER', status: 'NOT_READY', broker_capability: false,
    live_capability: false, reasons: ['PAPER_RUNTIME_QUALIFICATION_REQUIRED'], runtime_qualification: report },
  account_setup: { status: 'INITIALIZED', account: { account_id: 'render-only' } },
  account_configuration: { status: 'NOT_CONFIGURED' }, model_settings: { enabled: false },
  research_team: { status: 'NO_TEAM_RUN_YET' }, scheduler: { plan_state: 'PAUSED' },
};
const html = await renderHome(state);
assert.match(html, /运行资格尚未就绪；待核验：历史行情与数据时点、五角色真实推理、交易阶段行情/);
assert.match(html, /data-act="resume" disabled/);
assert.doesNotMatch(html, /<strong>运行中<\/strong>/);
const malicious = await renderHome({ ...state, application: { ...state.application,
  runtime_qualification: { ...report, state: '<img src=x onerror=alert(1)>' } } });
assert.match(malicious, /运行资格未知/);
assert.doesNotMatch(malicious, /onerror/);
console.log('terminal runtime qualification diagnostics: assertions passed');
