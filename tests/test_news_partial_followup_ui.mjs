import assert from 'node:assert/strict';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

const html = renderResearchFollowup({research_team: {news_followup: {
  status: 'OBSERVED', analysis_status: 'PARTIAL', trade_eligible: false,
  hold_eligible: false, orders_created: 0, model_invoked: true,
  analysis_skipped: [{instrument_id: '<CN.BJ.920001>', reason: 'NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND'},
    {instrument_id: 'CN.SZ.000001', reason: 'NEWS_BATCH_INPUT_LIMIT'}],
  analysis: {findings: [{instrument_id: 'CN.SH.600000', summary: 'Small source analyzed',
    evidence_refs: ['original-ref'], limitations: ['LIMITED_ANALYSIS_ONLY']}]},
}}});
assert.match(html, /部分新闻完成有限分析/);
assert.match(html, /本轮未送模型分析/);
assert.match(html, /原文超出本轮输入上限，未截断正文/);
assert.match(html, /后续轮次继续分析/);
assert.match(html, /不能视为已完成新闻分析/);
assert.match(html, /&lt;CN.BJ.920001&gt;/);
assert.match(html, /Small source analyzed/);
console.log('Partial news follow-up presentation passed.');
