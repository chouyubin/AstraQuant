import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {test} from 'node:test';
const source=fs.readFileSync(new URL('../src/aq_next/static/js/views/optimization.js',import.meta.url),'utf8')
  .replace(/^import .*$/gm,'').replace(/^export /gm,'');
const first='OPT-'+'a'.repeat(24),second='OPT-'+'b'.repeat(24),digest='sha256:'+'c'.repeat(64);
const state=(account='a',cfg='d'.repeat(64))=>({account_setup:{account:{account_id:account}},account_configuration:{configuration:{digest:cfg}}});
const page=(batchId=first,cursor='opaque-next')=>({schema:'AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1',account_id:'a',
  items:[{batch_id:batchId}],has_more:Boolean(cursor),next_cursor:cursor,warnings:[]});
const batch=(id=first)=>({schema:'AQN-STRATEGY-OPTIMIZATION-BATCH/1',account_id:'a',batch_id:id,
  status:'APPROVED_PENDING_ACTIVATION',selected_preset_digest:digest,intervals:[{interval_id:'period'}],
  candidates:[{candidate_no:0,preset_digest:digest,selection:{allowed:true},results:[{interval_id:'period',backtest_id:'BT-1',
    status:'COMPLETED',data_gap:[],coverage:{research_execution:{mode:'FIVE_ROLE_TEAM',completed_team_rounds:1,
      rounds:[{status:'SUCCEEDED',run_status:'COMPLETED',record_status:'RECORDED',five_role_execution_completed:true}]}}}]}]});
const report=()=>({schema_version:1,backtest_id:'BT-1',request_key:'controlled',evidence_label:'CONTROLLED/REPLAY',
  status:'COMPLETED',stopped:false,failure_code:null,period:{start_date:'2026-01-01',end_date:'2026-01-31'},
  initial_cash:'1000',final_equity:'1000',return_pct:'0',daily_equity:[],orders:[],fills:[],fees:null,decisions:[],
  provider_id:'IFIND',data_gap:[],coverage:{},discarded_after_stop:[],finished_at:'2026-01-31T15:00:00+08:00'});
const trigger=values=>({getAttribute:key=>values[key]??null});
function harness(){
  let current=state(),observer;const calls=[],downloads=[],notices=[];
  const sandbox={console,getState:()=>current,subscribe:fn=>observer=fn,esc:v=>String(v??''),
    sessionStorage:{getItem:()=>null,setItem(){},removeItem(){}},document:{getElementById:()=>null,addEventListener(){}},
    refresh:async()=>current,notice:(...args)=>notices.push(args),window:{confirm:()=>true},
    retryCommandKey:()=> 'original-key',completeCommandIntent(){},
    post:(...args)=>new Promise((resolve,reject)=>calls.push({args,resolve,reject})),captureDownload:(...args)=>downloads.push(args)};
  vm.createContext(sandbox);vm.runInContext(source+'\nglobalThis.actions=optimizationActions;downloadJson=captureDownload;',sandbox);observer(current);
  return {calls,downloads,notices,ctx:()=>sandbox.context(current),actions:sandbox.actions,
    switchTo:next=>{current=next;observer(next);},start:()=>sandbox.startHistoryRead(),next:()=>sandbox.nextHistoryPage(),prev:()=>sandbox.previousHistoryPage(),
    read:id=>sandbox.perform('strategy_optimization_status',{batch_id:id},'read'),
    selected:()=>sandbox.selectedOptimizationReviewIdentity(current),
    report:()=>sandbox.readOptimizationReport(trigger({'data-batch-id':first,'data-backtest-id':'BT-1'})),
    exportBatch:id=>sandbox.actions['optimization-export']({querySelector:()=>null},trigger({'data-batch-id':id,'data-account-id':'a'})),
    exportReport:()=>sandbox.actions['optimization-report-export']({querySelector:()=>null},trigger({'data-batch-id':first,'data-backtest-id':'BT-1'})),
  };
}
for(const scope of ['account','configuration'])for(const outcome of ['success','error'])test(`directory ${scope} A-B-A rejects late ${outcome}`,async()=>{
  const h=harness(),old=h.start();h.switchTo(scope==='account'?state('b'):state('a','e'.repeat(64)));h.switchTo(state());
  assert.throws(h.next,/重新读取/);
  const fresh=h.start();h.calls[1].resolve(page(second));await fresh;
  if(outcome==='success')h.calls[0].resolve(page());else h.calls[0].reject(new Error('old error'));
  await old;assert.equal(h.ctx().historyPage.items[0].batch_id,second);assert.equal(h.notices.length,0);
  assert.throws(()=>h.actions['optimization-history-select']({},trigger({'data-batch-id':first})),/不属于当前/);
  const selected=h.actions['optimization-history-select']({},trigger({'data-batch-id':second}));
  assert.equal(h.calls[2].args[0],'/api/workbench/strategy_optimization_status');h.calls[2].resolve(batch(second));await selected;
});
test('manual rediscovery supersedes an old next page and keeps only the new cursor chain',async()=>{
  const h=harness(),initial=h.start();h.calls[0].resolve(page(first,'old-cursor'));await initial;
  const old=h.next();assert.equal(h.calls[1].args[1].cursor,'old-cursor');assert.throws(h.next,/重新读取/);
  const fresh=h.start();h.calls[2].resolve(page(first,'fresh-cursor'));await fresh;
  h.calls[1].resolve(page(second,'discarded-cursor'));await old;
  const next=h.next();assert.equal(h.calls[3].args[1].cursor,'fresh-cursor');h.calls[3].resolve(page(second,null));await next;
  const previous=h.prev();assert.equal(h.calls[4].args[1].cursor,null);h.calls[4].resolve(page(first,'fresh-cursor'));await previous;
  assert.equal(h.ctx().historyIndex,0);
});
test('expired directory cursor does not auto restart and old rows stay blocked until manual read',async()=>{
  const h=harness(),initial=h.start();h.calls[0].resolve(page());await initial;
  const next=h.next();h.calls[1].reject(new Error('OPTIMIZATION_CURSOR_EXPIRED'));await assert.rejects(next,/CURSOR_EXPIRED/);
  assert.equal(h.calls.length,2);assert.throws(h.next,/重新读取/);
  assert.throws(()=>h.actions['optimization-history-select']({},trigger({'data-batch-id':first})),/不属于当前/);
  const fresh=h.start();h.calls[2].resolve(page());await fresh;assert.equal(h.ctx().historyIndex,0);
});
for(const scope of ['account','configuration'])test(`${scope} roundtrip requires rereading batch and report before review/export`,async()=>{
  const h=harness(),read=h.read(first);h.calls[0].resolve(batch());await read;
  const original=h.report();h.calls[1].resolve(report());await original;h.exportReport();assert.equal(h.downloads.length,1);
  h.switchTo(scope==='account'?state('b'):state('a','e'.repeat(64)));h.switchTo(state());
  assert.equal(h.selected(),null);assert.equal(h.ctx().reports.size,0);
  assert.throws(()=>h.actions['optimization-approve']({},trigger({'data-batch-id':first,'data-preset-digest':digest})),/先读取/);
  assert.throws(()=>h.exportBatch(first),/先读取/);assert.throws(h.exportReport,/未在当前账户/);
  await assert.rejects(h.report(),/不属于当前账户/);
  const fresh=h.read(first);h.calls[2].resolve(batch());await fresh;assert.equal(h.selected().batch_id,first);
  assert.throws(h.exportReport,/未在当前账户/);
  const freshReport=h.report();h.calls[3].resolve(report());await freshReport;h.exportReport();assert.equal(h.downloads.length,2);
});
test('a detached batch export button cannot export the subsequently selected batch',async()=>{
  const h=harness(),initial=h.read(first);h.calls[0].resolve(batch());await initial;
  const changed=h.read(second);h.calls[1].resolve(batch(second));await changed;
  assert.throws(()=>h.exportBatch(first),/先读取/);assert.equal(h.downloads.length,0);
  h.exportBatch(second);assert.equal(JSON.parse(h.downloads[0][0]).batch_id,second);
});
