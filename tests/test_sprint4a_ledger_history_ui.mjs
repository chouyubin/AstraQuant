import {readFile} from 'node:fs/promises';
import {runInNewContext} from 'node:vm';
import assert from 'node:assert/strict';
import test from 'node:test';

globalThis.window = {location:{href:'http://localhost/app/'},addEventListener(){}};
globalThis.document = {getElementById:()=>null,querySelector:()=>null,querySelectorAll:()=>[],addEventListener(){}};
const { renderNavChart, renderLedger } = await import('../src/aq_next/static/js/views/ledger.js');
const source = await readFile(new URL('../src/aq_next/static/js/pages/history.js',import.meta.url),'utf8');
const filters = runInNewContext(source.slice(source.indexOf('const historyTypes'),source.indexOf('function currentSandboxHistoryFilters'))
  .replace('export function','function')+'\nsandboxHistoryRows');

test('curves distinguish missing benchmark, draw both series and expose point values',()=>{
  const report = {benchmark:'000300.SH',metrics:{win_rate:.5},curve:[],benchmark_unavailable:true};
  assert.match(renderNavChart(report),/暂无净值/);
  report.curve=[{day:'2026-01-05',nav:1,benchmark_nav:1},{day:'2026-01-06',nav:.9,benchmark_nav:null}];
  const chart=renderNavChart(report);
  assert.match(chart,/<svg/);
  assert.match(chart,/基准 1\.0000/);
  assert.match(chart,/沙盒 0\.9000/);
  assert.match(chart,/50\.00%/);
  assert.match(chart,/样本不足/);
  assert.match(chart,/同期基准数据不足/);
});

test('ledger binds analytics to the active sandbox and gives relevant empty state',()=>{
  const html=renderLedger({local_sandbox:{enabled:true,account_id:'sandbox-default',version:19,positions:[]}});
  assert.match(html,/<sandbox-nav-report data-account="sandbox-default" data-version="19">/);
  assert.doesNotMatch(html,/可在右侧「五角色联席」/);
});

test('history combines date, symbol, type and exports the same filtered records',()=>{
  const sandbox={enabled:true, multi_agent:{recent_runs:[{day:'2026-12-01',stocks:[{symbol:'600000.SH'}]}]},
    fills:[{sandbox_day:'2026-12-02',symbol:'600000.SH',quantity:100,side:'BUY'},{sandbox_day:'2026-12-03',symbol:'600519.SH'}]};
  const rows=filters(sandbox,{from:'2026-12-02',to:'2026-12-02',symbol:'600000',type:'fills'});
  assert.equal(rows.length,1); assert.equal(rows[0].summary,'BUY 100');
  assert.equal(filters(sandbox,{to:'2025-01-01'}).length,0);
  assert.match(source,/sandboxHistoryRows\(getWorkbench\(\)\?\.local_sandbox, currentSandboxHistoryFilters\(\)\)/);
  assert.equal((source.match(/function currentHistoryFilters\s*\(/g) || []).length, 1);
});
