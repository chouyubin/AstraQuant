// Only checkpoint recovery and interrupted follow-up presentation.
import assert from 'node:assert/strict';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

const restored = {
  restored_from_checkpoint:true, details_in_archive:true,
  next_run_at:'2026-10-23T18:30:00+08:00',run_id:'archive-controlled',
  trade_eligible:false,hold_eligible:false,orders_created:0,
};
const limited = {...restored,status:'LIMITED_ANALYSIS',state:'COMPLETED',
  role_views:[{role_id:'market_analyst',status:'LIMITED_ANALYSIS',record_id:'role-controlled'}],
};
const news = {...restored,status:'OBSERVED',analysis_status:'LIMITED_ANALYSIS',model_invoked:true,
  resolutions:{'CN.SH.600000':{status:'PRESENT',provider_contract_id:'controlled-provider'}},
};
let html = renderResearchFollowup({application:{research_team:{limited_analysis:limited,news_followup:news}}});
assert.equal((html.match(/已恢复最近跟踪记录与下次安排；完整分析见研究档案/g) || []).length,2);
assert.match(html,/该角色分析内容保存在研究档案/);
assert.match(html,/新闻分析内容保存在研究档案，此处仅恢复状态与安排/);
assert.match(html,/本轮模型调用：已调用/);
assert.match(html,/有新闻或公告记录/);
assert.doesNotMatch(html,/未返回可显示的分析内容|本条记录没有模型分析内容|本轮模型调用：未调用|来源获取失败/);

for (const field of ['limited_analysis','news_followup']) {
  html = renderResearchFollowup({research_team:{[field]:{
    status:'INTERRUPTED',reason_code:'FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT',
    restored_from_checkpoint:true,next_run_at:restored.next_run_at,
    trade_eligible:false,hold_eligible:false,orders_created:0,
  }}});
  assert.match(html,/上轮跟踪中断，未确认完成；下次安排仍可查看/);
  assert.match(html,/FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT/);
  assert.doesNotMatch(html,/本批角色流程结束|已完成|新闻跟踪中[< ·。]|本轮模型调用：未调用/);
}

// Archive hints require both flags, not just an absent payload.
html = renderResearchFollowup({research_team:{limited_analysis:{...limited,restored_from_checkpoint:false}}});
assert.doesNotMatch(html,/已恢复最近跟踪记录|该角色分析内容保存在研究档案/);
assert.match(html,/该角色未返回可显示的分析内容/);
console.log('Controlled follow-up checkpoint display: archive summary recovery and interrupted status PASS');
