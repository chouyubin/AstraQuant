// Controlled rendering of current App/Scheduler DTOs; no model, HTTP or account writes.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { hasFailedResearchOutcome, renderResearchFollowup, renderAllMarketResearchOutcome } from '../src/aq_next/static/js/views/research-outcome.js';
import { renderTeam } from '../src/aq_next/static/js/views/team.js';

globalThis.window = {dispatchEvent() {}};

const news = {
  status: 'NOT_READY', next_run_at: '2026-10-23T18:05:00+08:00',
  run_id: 'NEWS-controlled', analysis_status: 'LIMITED_ANALYSIS', model_invoked: true,
  trade_eligible: false, hold_eligible: false, orders_created: 0,
  limitations: ['NEWS_COVERAGE_INCOMPLETE', '<script>missing</script>'],
  research_scope: {selected_symbols:['CN.SH.600000','CN.BJ.920001'], total_symbols:10, not_scanned_this_batch:8},
  resolutions: {
    'CN.SH.600000': {status:'NO_EVENT', provider_contract_id:'controlled-source', limitations:[]},
    'CN.BJ.920001': {status:'SOURCE_UNAVAILABLE', error_code:'NEWS_TIMEOUT', limitations:['Coverage unknown']},
  },
  analysis: {findings:[{instrument_id:'CN.BJ.920001', summary:'Source missing <img onerror=bad>', evidence_refs:['news:controlled-ref'], limitations:['No full research']}]},
};
const state = {
  stage:'ENGINEERING_VALIDATION', validation:null, results:[], graph_records:[],
  account_setup:{account:{account_id:'controlled-account'}},
  account_configuration:{configuration:{universe_mode:'WATCHLIST',research_mode:'DIRECT'}},
  application:{status:'READY',mode:'PAPER',research_team:{news_followup:news}},
  runtime:{ledger_capability:true,ledger:{lots:[],orders:{}}}, strategy_workspace:{},
  research_team:{roles:[],roles_latest:[],status:'NO_TEAM_RUN_YET',latest_run:null},
  scheduler:{next_run_at:'2026-10-26T09:30:00+08:00', dynamic_research:{
    source:'TEAM',minimum_delay_seconds:300,maximum_delay_seconds:86400,
    source_task_key:'task-controlled',requested_delay_seconds:60,effective_delay_seconds:300,
    not_before:'2026-10-23T18:05:00+08:00',reason:'Await next session <script>',
  }, last_task:{task_key:'limited-task',status:'LIMITED_ANALYSIS',outcome:{
    status:'LIMITED_ANALYSIS',limited_run_id:'LIMITED-controlled',limitations:['NEWS_COVERAGE_INCOMPLETE'],
    acceptable_for_paper:false,orders_created:0, research_completed_at:'2026-10-23T18:00:00+08:00',
    // Inconsistent stale summaries must never override LIMITED_ANALYSIS.
    intent_summaries:[{instrument_id:'CN.SH.600000',action:'HOLD',rationale:'STALE_INTENT'}],
    automatic_acceptance:'COMPLETED',automatic_acceptances:[{instrument_id:'CN.SH.600000',status:'HOLD'}],
  }}},
};
let html = renderResearchFollowup(state);
assert.match(html,/实际下次研究时间/);
assert.match(html,/团队建议 60 秒 · 边界内采用 300 秒/);
assert.match(html,/task-controlled/);
assert.match(html,/本批 2 只 \/ 总计 10 只；本批未检查 8 只/);
assert.match(html,/本次覆盖内确认无事件/);
assert.match(html,/来源获取失败/);
assert.match(html,/NEWS_TIMEOUT/);
assert.match(html,/news:controlled-ref/);
assert.match(html,/新建订单：0 笔/);
assert.match(html,/不能作为完整五角色研究、交易决定或 HOLD 观望结论/);
assert.match(html,/&lt;script&gt;|&lt;img/);
assert.doesNotMatch(html,/<script>|<img|data-act=/);

const limited = renderAllMarketResearchOutcome(state);
assert.match(limited,/有限分析编号：LIMITED-controlled/);
assert.match(limited,/有限分析记录时间/);
assert.doesNotMatch(limited,/STALE_INTENT|HOLD 回执|自动接受处理完成|research-outcome-intent/);
html = renderTeam(state);
assert.match(html,/非交易时段新闻跟踪/);
assert.match(html,/有限研究记录/);
assert.doesNotMatch(html,/STALE_INTENT|HOLD 回执/);

const failed = structuredClone(state);
failed.application.research_team.news_followup = {status:'NOT_READY',reason_code:'NEWS_RUNTIME_FAILED'};
html = renderResearchFollowup(failed);
assert.match(html,/NEWS_RUNTIME_FAILED/);
assert.match(html,/本轮模型调用：未知/);
assert.match(html,/新建订单：未知/);
assert.match(html,/不能据此认定无新闻/);
assert.doesNotMatch(html,/新建订单：0 笔|本次覆盖内确认无事件/);
failed.application.research_team.news_followup.model_invocation_attempted = true;
failed.application.research_team.news_followup.model_invoked = false;
assert.match(renderResearchFollowup(failed),/已尝试，未确认成功响应/);
failed.scheduler.dynamic_research.source = 'SCHEDULE';
assert.match(renderResearchFollowup(failed),/既有研究计划/);
assert.doesNotMatch(renderResearchFollowup(failed),/团队建议 60 秒/);
assert.equal(renderResearchFollowup({}), '');

class Element {
  constructor() { this.children=[]; this.dataset={}; this.textContent=''; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children=children; }
}
const context = {document:{createElement:()=>new Element()}};
const source = fs.readFileSync(new URL('../src/aq_next/static/js/team-view.js',import.meta.url),'utf8');
vm.runInNewContext(source.replace(/^export /gm,'')+'\nglobalThis.render=renderResearchTeam;',context);
const host = new Element();
context.render({research_team:{roles:[],roles_latest:[],latest_run:{
  status:'LIMITED_ANALYSIS',completed_at:'2026-10-23T18:00:00+08:00',
  intent_actions:[{action:'HOLD',instrument_id:'STALE_SYMBOL'}],limitations:['SOURCE_UNAVAILABLE'],
}}},host);
const text = node => [node.textContent,...node.children.map(text)].join(' ');
assert.match(text(host),/有限分析/);
assert.match(text(host),/SOURCE_UNAVAILABLE/);
assert.doesNotMatch(text(host),/STALE_SYMBOL|动作 HOLD|完成 2026/);

// Exercise the original research-page renderResults body with a minimal DOM.
const page = fs.readFileSync(new URL('../src/aq_next/static/js/pages/research.js',import.meta.url),'utf8');
const renderBody = page.slice(page.indexOf('function renderResults(state)'),page.indexOf('\nfunction renderRationale()'));
const resultsHost = {children:[],replaceChildren(...nodes){this.children=nodes;},prepend(node){this.children.unshift(node);}};
const pageContext = {
  $:()=>resultsHost,renderResearchFollowup,renderAllMarketResearchOutcome,hasFailedResearchOutcome,
  document:{createElement:()=>({set innerHTML(value){this.firstElementChild={html:value};}})},
  renderOne:()=>resultsHost.replaceChildren({html:'validation-result'}),
  wrapGraphRecord:()=>null,wrapOne:()=>null,
};
vm.runInNewContext(renderBody+'\nglobalThis.render=renderResults;',pageContext);
pageContext.render(state);
assert.equal(resultsHost.children.length,2);
assert.match(resultsHost.children[0].html,/非交易时段新闻跟踪/);
assert.match(resultsHost.children[1].html,/LIMITED-controlled/);
pageContext.render({...state,validation:{result:{}}});
assert.match(resultsHost.children[0].html,/非交易时段新闻跟踪/);
assert.equal(resultsHost.children[1].html,'validation-result');
// Actual runner success has task.status=SUCCEEDED and no outcome.status.
// Multiple unavailable evidence kinds do not mean multiple excluded securities.
const partialScopeState = structuredClone(state);
partialScopeState.scheduler.last_task = {
  task_key: 'partial-scope-task', status: 'SUCCEEDED', outcome: {
    task_id: 'partial-scope-task', result_id: 'partial-result', snapshot_id: 'original-snapshot',
    data_origin: 'OBSERVED_FREE', provider_id: 'original-provider', model: 'original-model',
    research_completed_at: '2026-11-13T16:04:00+08:00',
    research_scope: {
      analysis_status: 'PARTIAL_SCOPE', completed_instruments: ['CN.SH.600000'],
      unavailable: [
        {instrument_id: 'CN.SZ.000001', kind: 'FINANCIAL'},
        {instrument_id: 'CN.SZ.000001', kind: 'NEWS_ANNOUNCEMENT'},
        {instrument_id: 'CN.BJ.920001', kind: 'MARKET'},
        {instrument_id: 'CN.BJ.920001', kind: 'REQUIRED_EVIDENCE'},
      ],
    },
    intent_summaries: [
      {instrument_id: 'CN.SH.600000', action: 'HOLD', rationale: 'Original explicit HOLD'},
      {instrument_id: 'CN.SZ.000001', action: 'HOLD', rationale: 'STALE_EXCLUDED_HOLD'},
    ],
    automatic_acceptance: 'COMPLETED', automatic_acceptances: [
      {instrument_id: 'CN.SH.600000', status: 'HOLD'},
      {instrument_id: 'CN.SZ.000001', status: 'HOLD'},
    ],
  },
};
const beforeScopeRender = JSON.stringify(partialScopeState);
const partialScopeHtml = renderAllMarketResearchOutcome(partialScopeState);
assert.match(partialScopeHtml, /研究状态：完整子集完成/);
assert.match(partialScopeHtml, /本次完成研究：1 只。标的：CN.SH.600000/);
assert.match(partialScopeHtml, /未进入完整研究：2 只/);
assert.match(partialScopeHtml, /CN.SZ.000001：财务证据缺失或不可用（FINANCIAL）/);
assert.match(partialScopeHtml, /CN.SZ.000001：新闻／公告证据缺失或不可用（NEWS_ANNOUNCEMENT）/);
assert.match(partialScopeHtml, /CN.BJ.920001：行情证据缺失或不可用（MARKET）/);
assert.match(partialScopeHtml, /所需证据缺失或不可用（REQUIRED_EVIDENCE）/);
assert.match(partialScopeHtml, /本条明确记录 HOLD 观望意图/);
assert.match(partialScopeHtml, /HOLD 回执：观望，没有创建委托/);
assert.equal((partialScopeHtml.match(/research-outcome-intent/g) || []).length, 1);
assert.doesNotMatch(partialScopeHtml, /STALE_EXCLUDED_HOLD|未进入完整研究：4 只/);
assert.match(partialScopeHtml, /完成研究不代表可交易、已接受委托或已成交/);
assert.match(partialScopeHtml, /original-snapshot.*OBSERVED_FREE.*original-provider.*original-model/);
assert.equal(JSON.stringify(partialScopeState), beforeScopeRender, 'rendering never changes the original DTO');

// Whole-run limited analysis wins even over inconsistent success/HOLD remnants.
const allLimitedState = structuredClone(partialScopeState);
Object.assign(allLimitedState.scheduler.last_task.outcome.research_scope, {
  analysis_status: 'LIMITED_ANALYSIS', completed_instruments: [],
});
allLimitedState.scheduler.last_task.outcome.limited_run_id = 'limited-scope-run';
allLimitedState.scheduler.last_task.outcome.orders_created = 0;
const allLimitedHtml = renderAllMarketResearchOutcome(allLimitedState);
assert.match(allLimitedHtml, /本轮全部仅为有限分析/);
assert.match(allLimitedHtml, /本次完成完整研究：0 只（原记录为空名单）/);
assert.match(allLimitedHtml, /未进入完整研究：2 只/);
assert.match(allLimitedHtml, /有限分析编号：limited-scope-run/);
assert.doesNotMatch(allLimitedHtml, /Original explicit HOLD|STALE_EXCLUDED_HOLD|HOLD 回执|research-outcome-intent|自动接受处理完成|研究状态：完整子集完成/);

// No cross-account cache: a later account with old/missing scope cannot inherit it.
const otherAccountState = structuredClone(partialScopeState);
otherAccountState.account_setup.account.account_id = 'other-controlled-account';
otherAccountState.scheduler.last_task = {task_key: 'other-task', status: 'SUCCEEDED', outcome: {}};
const otherAccountHtml = renderAllMarketResearchOutcome(otherAccountState);
assert.match(otherAccountHtml, /本次完成范围未提供/);
assert.doesNotMatch(otherAccountHtml, /CN.SH.600000|CN.SZ.000001|CN.BJ.920001|partial-result|original-snapshot/);
assert.equal(renderAllMarketResearchOutcome(partialScopeState), partialScopeHtml);

console.log('Controlled research follow-up UI: dynamic schedule, NEWS, limited result, both page routes, partial scope and account separation PASS');
