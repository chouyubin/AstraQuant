// Controlled status/report reads through the existing optimization UI actions.
// No batch creation, replay, optimization, approval, or activation is permitted.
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
const batchId = 'OPT-' + 'd'.repeat(24);
const backtestId = 'controlled-history-source-report';
const field = { value: batchId };
const root = { querySelector: selector => selector === '#opt-batch' ? field : null };
globalThis.document = {
  getElementById: id => id === 'opt-batch' ? field : null,
  querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
};
const state = {
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',
  broker_enabled:false,live_enabled:false,readiness:null,scheduler:{},validation:null,
  application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},
  runtime:{ledger_capability:true,ledger:{new_enabled:false}},
  snapshots:[],results:[],resource_gaps:[],recovery_errors:[],
  account_setup:{status:'INITIALIZED',account:{account_id:'controlled-history-account',initial_cash:'100000.00'}},
  account_configuration:{configuration:{}},strategy_workspace:{versions:[]},
};
const sourceChain = [{
  symbol:'600000.SH',adjustment:'qfq',
  source_chain:{
    primary_provider_id:'YAHOO',configured_fallback_provider_ids:['TUSHARE','BAOSTOCK'],
    attempts:[
      {provider_id:'YAHOO',outcome:'ERROR',error_code:'CONTROLLED_PRIMARY_TIMEOUT',row_count:0,merged_row_count:0,gap_dates:[]},
      {provider_id:'TUSHARE',outcome:'PARTIAL',error_code:null,row_count:97,merged_row_count:95,gap_dates:['2024-02-06','2024-02-07']},
      {provider_id:'BAOSTOCK',outcome:'ERROR',error_code:'CONTROLLED_SECOND_FALLBACK_UNAVAILABLE',row_count:0,merged_row_count:0,gap_dates:[]},
    ],
    blocked_sources:[{provider_id:'IFIND',code:'CONTROLLED_RIGHTS_UNAVAILABLE<script>'}],
    normalized_units:{TUSHARE:{volume:'share',amount:'CNY'}},
  },
  research_adjustment:{method:'TUSHARE_POINT_IN_TIME_RAW_FACTORS',provider_id:'TUSHARE',dates:['2024-02-08']},
  adjustment_error:'CONTROLLED_ADJUSTMENT_FACTOR_GAP',
}];
const batch = {
  schema:'AQN-STRATEGY-OPTIMIZATION-BATCH/1',batch_id:batchId,account_id:'controlled-history-account',
  title:'Controlled source-chain result',status:'BLOCKED',optimizations_used:0,max_optimizations:3,
  target_met:null,intervals:[],candidates:[{
    candidate_no:0,preset_version:1,preset_digest:'sha256:' + 'a'.repeat(64),field_diff:{},
    results:[{
      interval_id:'period-2',kind:'OUT_OF_SAMPLE',status:'BLOCKED',backtest_id:backtestId,
      provider_id:'YAHOO',evidence_label:'CONTROLLED/REPLAY',metrics:{},fees:null,
      data_gap:[{symbol:'600000.SH',date:'2024-02-09',reason:'CONTROLLED_HISTORY_GAP'}],
      history_source_chain:sourceChain,
    }],
  }],
};
const report = {
  backtest_id:backtestId,account_id:'controlled-history-account',status:'BLOCKED',
  evidence_label:'CONTROLLED/REPLAY',fills:[],fees:null,history_source_chain:sourceChain,
};
const posts = [];
let reads = 0;
globalThis.fetch = async (url, init = {}) => {
  const response = value => ({ok:true,status:200,json:async () => structuredClone(value)});
  if (url === '/api/workbench') {
    assert.ok(!init.method || init.method === 'GET');
    reads++;
    return response(state);
  }
  assert.equal(init.method, 'POST');
  const body = JSON.parse(init.body || '{}');
  posts.push({url,body});
  if (url === '/api/workbench/strategy_optimization_status') {
    assert.deepEqual(body, {batch_id:batchId});
    return response(batch);
  }
  if (url === '/api/workbench/backtest_report') {
    assert.deepEqual(body, {backtest_id:backtestId});
    return response(report);
  }
  throw new Error('Unexpected mutation or replay request: ' + url);
};

const { refresh, getError } = await import('../src/aq_next/static/js/terminal/store.js');
const { optimizationActions, renderOptimization } = await import('../src/aq_next/static/js/views/optimization.js');
assert.ok(await refresh(), getError()?.message);
await optimizationActions['optimization-status'](root);
let html = renderOptimization(state);
assert.match(html, /配置主来源[：:]\s*YAHOO/);
assert.match(html, /CONTROLLED_HISTORY_GAP/);
assert.match(html, /2024-02-09/);
assert.match(html, /data-act="optimization-report"/);
assert.doesNotMatch(html, /<summary>回测 controlled-history-source-report 的交易记录<\/summary>/);

await optimizationActions['optimization-report'](root, {
  getAttribute: key => key === 'data-backtest-id' ? backtestId : null,
});
html = renderOptimization(state);
const heading = `<summary>回测 ${backtestId} 的交易记录</summary>`;
const reportStart = html.indexOf(heading);
assert.ok(reportStart >= 0, 'the report action exposes the fetched report in the original results view');
const reportHtml = html.slice(reportStart);
assert.match(reportHtml, /YAHOO/);
assert.match(reportHtml, /TUSHARE/);
assert.match(reportHtml, /BAOSTOCK/);
// Distinct attempt facts establish receipt order, independently of the configured-source list.
const first = reportHtml.indexOf('CONTROLLED_PRIMARY_TIMEOUT');
const second = reportHtml.indexOf('2024-02-06');
const third = reportHtml.indexOf('CONTROLLED_SECOND_FALLBACK_UNAVAILABLE');
assert.ok(first >= 0 && first < second && second < third,
  'actual primary error, partial fallback, and next fallback error retain their recorded order');
assert.match(reportHtml, /97/);
assert.match(reportHtml, /95/);
assert.match(reportHtml, /2024-02-07/);
assert.match(reportHtml, /IFIND/);
assert.match(reportHtml, /CONTROLLED_RIGHTS_UNAVAILABLE&lt;script&gt;/);
assert.match(reportHtml, /TUSHARE_POINT_IN_TIME_RAW_FACTORS/);
assert.match(reportHtml, /CONTROLLED_ADJUSTMENT_FACTOR_GAP/);
assert.doesNotMatch(reportHtml, /<script>/);

// A render is a read of cached UI state, not another replay or report request.
renderOptimization(state);
assert.deepEqual(posts, [
  {url:'/api/workbench/strategy_optimization_status',body:{batch_id:batchId}},
  {url:'/api/workbench/backtest_report',body:{backtest_id:backtestId}},
]);
assert.ok(reads >= 1);
console.log('Controlled optimization history-source UI: status/report actions, attempt order, gaps, escaping, no replay mutations PASS');
