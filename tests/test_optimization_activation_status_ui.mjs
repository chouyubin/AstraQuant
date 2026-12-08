import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

globalThis.crypto ??= { randomUUID };
const saved = new Map();
globalThis.sessionStorage = {
  getItem: key => saved.get(key) ?? null,
  setItem: (key, value) => saved.set(key, value),
  removeItem: key => saved.delete(key),
};
globalThis.window = { location: { hash: '#/strategy' }, addEventListener() {} };
const batchId = 'OPT-' + 'a'.repeat(24);
const digest = 'sha256:' + 'a'.repeat(64);
const field = { value: batchId };
globalThis.document = {
  getElementById: id => id === 'opt-batch' ? field : null,
  querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
};
const state = {
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false, readiness: null, scheduler: {}, validation: null,
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  runtime: { ledger_capability: true, ledger: { new_enabled: false } },
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  account_setup: { status: 'INITIALIZED', account: { account_id: 'controlled-a', initial_cash: '100000.00' } },
  account_configuration: { configuration: {} }, strategy_workspace: { versions: [] },
  executable_presets: {
    schema: 'AQN-PAPER-EXECUTABLE-PRESETS/1', account_id: 'controlled-a', versions: [],
    active_reference: { preset_digest: digest }, pending_reference: null,
  },
};
const batch = {
  schema: 'AQN-STRATEGY-OPTIMIZATION-BATCH/1', account_id: 'controlled-a', batch_id: batchId,
  title: 'Controlled selection', status: 'APPROVED_PENDING_ACTIVATION', selected_preset_digest: digest,
  target_met: true, optimizations_used: 0, max_optimizations: 3, intervals: [],
  candidates: [{ candidate_no: 0, preset_digest: digest, preset_version: 1, field_diff: {}, results: [] }],
};
let mutations = 0;
globalThis.fetch = async url => {
  const response = value => ({ ok: true, status: 200, json: async () => value });
  if (url === '/api/workbench') return response(state);
  if (url.endsWith('/strategy_optimization_status')) return response(batch);
  if (url.endsWith('/strategy_optimization_batches_page')) return response({
    schema: 'AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1', account_id: 'controlled-a',
    has_more: false, next_cursor: null, items: [{ ...batch, selected: true }], warnings: [],
  });
  mutations++;
  throw new Error('Unexpected mutation ' + url);
};
const { refresh, getError } = await import('../src/aq_next/static/js/terminal/store.js');
const { optimizationActions, renderOptimization } = await import('../src/aq_next/static/js/views/optimization.js');
assert.ok(await refresh(), getError()?.message);
await optimizationActions['optimization-status']({ querySelector: () => field });
await optimizationActions['optimization-history-list']();

let html = renderOptimization(state);
assert.equal((html.match(/已选候选当前已生效/g) || []).length, 3, 'detail and history use current owner state');
assert.doesNotMatch(html, /data-preset-action="preview-optimized"|尚未改变运行策略|本人已选，尚未生效/);
state.executable_presets.active_reference = null;
state.executable_presets.pending_reference = { preset_digest: digest };
html = renderOptimization(state);
assert.match(html, /已批准，等待下一轮生效/);
assert.doesNotMatch(html, /data-preset-action="preview-optimized"|当前已生效/);
state.executable_presets.account_id = 'foreign-account';
html = renderOptimization(state);
assert.match(html, /生效状态待核对/);
assert.doesNotMatch(html, /已批准，等待下一轮生效|当前已生效/);
assert.match(html, /data-preset-action="preview-optimized"/);
state.executable_presets.account_id = 'controlled-a';
state.executable_presets.pending_reference = null;
state.executable_presets.active_reference = { preset_digest: 'sha256:' + 'b'.repeat(64) };
html = renderOptimization(state);
assert.match(html, /生效状态待核对/);
assert.doesNotMatch(html, /当前已生效/);
assert.equal(mutations, 0);
console.log('Controlled optimization activation UI: active, pending, foreign account, other candidate, history PASS');
