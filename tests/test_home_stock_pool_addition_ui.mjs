import assert from 'node:assert/strict';
import test from 'node:test';

const PREVIEW = '/api/workbench/preview_stock_pool_addition';
const CONFIRM = '/api/workbench/confirm_stock_pool_addition';
const ORIGINAL = '600000.SH';
const CANDIDATE = '002023.SZ';
const WATCHLIST_ONLY = '600519.SH';
const DIGEST = '1'.repeat(64);
const NEW_DIGEST = '2'.repeat(64);
const REF = 'POOL-' + 'a'.repeat(32);

globalThis.window = {
  location: {hash:'#/home', search:'?mode=paper'},
  __AQN_PAPER_HOME: 'chart-team',
  __AQN_TOKEN: 'fixture',
};
globalThis.localStorage = {getItem: () => null, setItem() {}, removeItem() {}};
globalThis.sessionStorage = {getItem: () => null, setItem() {}, removeItem() {}};
globalThis.document = {
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [],
  addEventListener() {}, removeEventListener() {},
};

const {renderHome, homeConversationActions} = await import('../src/aq_next/static/js/views/home.js');
const {refresh, getState} = await import('../src/aq_next/static/js/terminal/store.js');

function deferred() {
  let resolve;
  const promise = new Promise(yes => { resolve = yes; });
  return {promise, resolve};
}

async function controlled(accountId) {
  const state = {
    stage:'ENGINEERING_VALIDATION', user_paper_uat:'NOT_READY', broker_enabled:false, live_enabled:false, validation:null,
    snapshots:[], results:[], data_sources:[], resource_gaps:[], recovery_errors:[], readiness:null,
    account_setup:{status:'INITIALIZED', account:{account_id:accountId}},
    account_configuration:{status:'CONFIGURED', configuration:{
      schema:'AQN-PAPER-ACCOUNT-CONFIG/7', account_id:accountId, digest:DIGEST, symbols:[ORIGINAL],
    }},
    account_assembly:{status:'ASSEMBLED'},
    runtime:{ledger_capability:true, ledger:{
      account_id:accountId, account_type:'PAPER_CASH', version:5, lots:[], orders:{}, new_enabled:false, paused:true,
    }},
    application:{status:'NOT_READY', mode:'PAPER', broker_capability:false, live_capability:false,
      reasons:['MODEL_CAPABILITY_NOT_READY'], research_team:{}},
    scheduler:{plan_state:'PAUSED', process_state:'STOPPED', activation_recorded:false},
    strategy_workspace:{messages:[]}, research_team:{status:'NO_TEAM_RUN_YET'},
  };
  const prefs = {chart_watchlist:[ORIGINAL, CANDIDATE, WATCHLIST_ONLY], candidate_symbols:[ORIGINAL, CANDIDATE]};
  window.__AQN_DISPLAY_PREFERENCES = prefs;
  const requests = [];
  const result = {
    state, requests, prefs, previewError:null, confirmResponse:null, readback:null,
    preview: ({command_key, symbol}) => ({
      status:'PREVIEW_AVAILABLE', command_key, account_id:accountId, configuration_digest:DIGEST,
      preview_ref:REF, expires_in_seconds:300, ledger_version:5, previous_symbols:[ORIGINAL],
      symbols:[ORIGINAL, symbol], added_symbol:symbol, strategy_version:'market-paper@1', execution_authority:false,
    }),
    applied: command_key => ({
      status:'APPLIED', command_key, account_id:accountId,
      previous_configuration_digest:DIGEST, configuration_digest:NEW_DIGEST, ledger_version:6,
      previous_symbols:[ORIGINAL], symbols:[ORIGINAL, CANDIDATE], strategy_version:'market-paper@1',
      plan_state_at_apply:'PAUSED', orders_created:0, execution_authority:false,
    }),
  };
  globalThis.fetch = async (path, request = {}) => {
    const method = request.method || 'GET';
    const body = request.body ? JSON.parse(request.body) : null;
    requests.push({path, method, body});
    if (path === '/api/workbench' && method === 'GET') {
      const readback = result.readback;
      if (readback) {
        readback.started.resolve();
        await readback.release.promise;
      }
      return Response.json(structuredClone(state));
    }
    if (path === '/api/display-preferences' && method === 'GET') return Response.json(prefs);
    if (path === PREVIEW && method === 'POST') {
      return result.previewError ? Response.json({error:result.previewError}, {status:409})
        : Response.json(result.preview(body));
    }
    if (path === CONFIRM && method === 'POST' && result.confirmResponse) return result.confirmResponse(body);
    throw new Error(`Unexpected request: ${method} ${path}`);
  };
  assert.equal((await refresh()).account_setup.account.account_id, accountId);
  return result;
}

const click = (action, attributes = {}) => homeConversationActions[action](null, {
  getAttribute: name => attributes[name] ?? null,
});
const previewClick = (symbol = CANDIDATE) => click('preview-stock-pool-addition', {'data-stock-pool-symbol':symbol});
const confirmClick = (ref = REF) => click('confirm-stock-pool-addition', {'data-stock-pool-preview-ref':ref});
const posts = fixture => fixture.requests.filter(request => request.method === 'POST');
const card = async () => (await renderHome(getState()))
  .match(/<section data-home-stock-pool-addition[\s\S]*?<\/section>/)?.[0] || '';

test('the candidate card previews one symbol without changing the saved simulation range', async () => {
  const fixture = await controlled('stock-pool-preview');
  const initial = await card();
  assert.match(initial, /预览加入模拟范围 · 002023\.SZ/);
  assert.doesNotMatch(initial, /data-stock-pool-symbol="(?:600000\.SH|600519\.SH)"|确认加入模拟范围/);
  await previewClick(WATCHLIST_ONLY);
  await confirmClick();
  assert.deepEqual(posts(fixture), []);

  await previewClick();
  const preview = await card();
  assert.match(preview, /当前模拟范围<\/dt><dd>600000\.SH<\/dd>/);
  assert.match(preview, /确认后<\/dt><dd>600000\.SH、002023\.SZ<\/dd>/);
  assert.match(preview, /生成后 300 秒/);
  assert.match(preview, /风险上限、行情来源和调度计划保持原设置/);
  assert.match(preview, /确认加入模拟范围/);
  await click('cancel-stock-pool-addition');
  await confirmClick();
  assert.doesNotMatch(await card(), /确认加入模拟范围/);
  assert.deepEqual(posts(fixture).map(request => request.path), [PREVIEW]);
  assert.deepEqual(getState().account_configuration.configuration.symbols, [ORIGINAL]);
  assert.deepEqual(fixture.state.account_configuration.configuration.symbols, [ORIGINAL]);
});

test('a confirmed preview sends one matching request, reads back the saved range and shows service refusals', async () => {
  const fixture = await controlled('stock-pool-confirm');
  for (const [code, copy] of [
    ['PAPER_STOCK_POOL_NOT_QUIESCENT', /尚未启动、没有委托或持仓记录/],
    ['PAPER_STOCK_POOL_PRIOR_TRANSITION_UNSUPPORTED', /已有行情迁移或股票池变更记录/],
  ]) {
    fixture.previewError = code;
    await previewClick();
    const refused = await card();
    assert.match(refused, copy);
    assert.ok(refused.includes(code));
    assert.doesNotMatch(refused, /确认加入模拟范围/);
  }
  fixture.previewError = null;
  await previewClick();
  const previewRequest = posts(fixture).at(-1).body;
  assert.deepEqual(Object.keys(previewRequest).sort(), ['command_key', 'symbol']);
  assert.equal(previewRequest.symbol, CANDIDATE);
  await confirmClick('POOL-' + 'b'.repeat(32));

  const applied = deferred();
  fixture.confirmResponse = () => applied.promise;
  const confirmation = confirmClick();
  await confirmClick();
  const confirmations = () => posts(fixture).filter(request => request.path === CONFIRM);
  assert.deepEqual(confirmations().map(request => request.body), [{
    command_key:previewRequest.command_key, preview_ref:REF,
  }]);
  assert.deepEqual(getState().account_configuration.configuration.symbols, [ORIGINAL]);

  fixture.readback = {started:deferred(), release:deferred()};
  fixture.state.account_configuration.configuration.digest = NEW_DIGEST;
  fixture.state.account_configuration.configuration.symbols = [ORIGINAL, CANDIDATE];
  applied.resolve(Response.json(fixture.applied(previewRequest.command_key)));
  await fixture.readback.started.promise;
  assert.deepEqual(getState().account_configuration.configuration.symbols, [ORIGINAL]);
  fixture.readback.release.resolve();
  await confirmation;
  assert.deepEqual(getState().account_configuration.configuration.symbols, [ORIGINAL, CANDIDATE]);
  assert.match(await card(), /已将 002023\.SZ 加入模拟范围/);
  assert.doesNotMatch(await card(), /data-stock-pool-symbol="002023\.SZ"/);
  await confirmClick();
  assert.equal(confirmations().length, 1);
  assert.deepEqual([...new Set(posts(fixture).map(request => request.path))], [PREVIEW, CONFIRM]);
  assert.equal(getState().scheduler.plan_state, 'PAUSED');
  assert.deepEqual(window.__AQN_DISPLAY_PREFERENCES, fixture.prefs);

  const changed = await controlled('stock-pool-changed-after-preview');
  changed.confirmResponse = () => Response.json({error:'PAPER_STOCK_POOL_PREVIEW_STALE'}, {status:409});
  await previewClick();
  await confirmClick();
  const stale = await card();
  assert.match(stale, /账户或资料已有变化，请重新预览/);
  assert.match(stale, /PAPER_STOCK_POOL_PREVIEW_STALE/);
  assert.doesNotMatch(stale, /已将|确认加入模拟范围/);
  assert.deepEqual(getState().account_configuration.configuration.symbols, [ORIGINAL]);
  assert.deepEqual(posts(changed).map(request => request.path), [PREVIEW, CONFIRM]);
});
