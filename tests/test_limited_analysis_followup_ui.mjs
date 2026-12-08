// Only the new five-role limited-analysis display; no prior UI suites rerun.
import assert from 'node:assert/strict';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

const limited = {
  status:'LIMITED_ANALYSIS',run_id:'LIMITED-controlled',
  next_run_at:'2026-10-23T18:10:00+08:00',
  next_research:{next_research_delay_seconds:600,reason:'Await authorized inputs <script>'},
  trade_eligible:false,hold_eligible:false,orders_created:0,
  limitations:['MARKET_AND_FINANCIAL_INPUT_NOT_PROVIDED','NOT_FULL_RESEARCH','NOT_EXECUTION_QUALIFIED'],
  qualification_reasons:['PIT_RIGHTS_NOT_READY','NEWS_COVERAGE_INCOMPLETE'],
  research_scope:{selected_symbols:['CN.SH.600000'],total_symbols:12,not_scanned_this_batch:11},
  state:'COMPLETED',unexecuted_roles:[],
  role_views:['market_analyst','fundamental_analyst','news_announcement_analyst','counter_reviewer','synthesizer'].map(role_id => ({
    role_id,status:'LIMITED_ANALYSIS',record_id:`ROLE-${role_id}`,error_code:null,
    analysis:{summary:`Limited summary ${role_id} <img>`,observations:['Account exposure only'],
      concerns:['No authorized market facts'],evidence_refs:['analysis-source:controlled'],
      limitations:['NOT_PROVIDED_FOR_ANALYSIS'],next_research:null},
  })),
};
let html = renderResearchFollowup({application:{research_team:{limited_analysis:limited}}});
assert.match(html,/五角色有限分析/);
assert.match(html,/LIMITED-controlled/);
assert.match(html,/600 秒/);
assert.match(html,/不能作为完整策略决策、交易依据或 HOLD 观望结论/);
assert.match(html,/新建订单：0 笔/);
assert.match(html,/PIT_RIGHTS_NOT_READY/);
assert.match(html,/本次未提供获准的行情与财务分析输入；不代表来源确认无数据/);
assert.match(html,/有限分析范围：本批 1 只 \/ 总计 12 只；本批未检查 11 只/);
assert.match(html,/Await authorized inputs &lt;script&gt;/);
assert.doesNotMatch(html,/<script>|data-act=|非交易时段新闻跟踪|仅新闻角色跟踪/);
assert.match(html,/已返回角色记录 5 \/ 5/);
assert.match(html,/本批角色流程结束，结果仍为有限分析/);
assert.match(html,/行情分析|基本面分析|新闻公告分析|反证审查|组合分析汇总/);
assert.match(html,/analysis-source:controlled/);
assert.match(html,/疑点与反证：No authorized market facts/);
assert.match(html,/&lt;img&gt;/);
assert.doesNotMatch(html,/<img>|完整研究已完成|已取得完整/);

const partial = structuredClone(limited);
partial.state = 'PARTIAL';
partial.error_code = 'MODEL_RESPONSE_UNAVAILABLE';
partial.role_views = [partial.role_views[0],{
  role_id:'fundamental_analyst',status:'FAILED',analysis:null,
  error_code:'MODEL_RESPONSE_UNAVAILABLE',record_id:'ROLE-failed',
}];
partial.unexecuted_roles = ['news_announcement_analyst','counter_reviewer','synthesizer'];
html = renderResearchFollowup({research_team:{limited_analysis:partial}});
assert.match(html,/本批角色流程未全部完成 · 已返回角色记录 2 \/ 5/);
assert.match(html,/基本面分析 · 角色失败/);
assert.match(html,/未执行角色：新闻公告分析、反证审查、组合分析汇总/);
assert.match(html,/本轮原因：MODEL_RESPONSE_UNAVAILABLE/);
assert.doesNotMatch(html,/角色记录 5 \/ 5|本批角色流程结束/);
partial.roles = partial.role_views;
delete partial.role_views;
assert.match(renderResearchFollowup({research_team:{limited_analysis:partial}}),/基本面分析 · 角色失败/);

html = renderResearchFollowup({research_team:{limited_analysis:{
  status:'NOT_READY',reason_code:'MODEL_CAPABILITY_NOT_READY',limitations:['NOT_PROVIDED_FOR_ANALYSIS'],
}}});
assert.match(html,/有限分析未就绪/);
assert.match(html,/MODEL_CAPABILITY_NOT_READY/);
assert.match(html,/本次未提供获准的分析输入；不代表来源确认无数据/);
assert.match(html,/新建订单：未知/);
assert.match(html,/完整研究资格缺口：记录未提供/);
assert.match(html,/已返回角色记录 未知 \/ 5/);
assert.match(html,/不能据此认为五个角色均已运行/);
assert.doesNotMatch(html,/新建订单：0 笔|已完成/);

html = renderResearchFollowup({
  research_team:{limited_analysis:{status:'NOT_CHECKED'}},
  application:{research_team:{limited_analysis:limited}},
});
assert.match(html,/尚未进行有限分析/);
assert.doesNotMatch(html,/LIMITED-controlled/);
console.log('Controlled five-role limited-analysis display: scope, missing inputs, scheduling, qualification boundaries PASS');
