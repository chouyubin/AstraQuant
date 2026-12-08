import assert from 'node:assert/strict';
import test from 'node:test';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';
function input(status) {
  return { research_team: { limited_analysis: {
    status:'LIMITED_ANALYSIS',state:'PARTIAL',analysis_context_status:status,
    trade_eligible:false,hold_eligible:false,orders_created:0,run_id:'original-run',
    next_research:{next_research_delay_seconds:600,reason:'INVALID_OLD_SCHEDULE'},
    role_views:[{role_id:'market_analyst',record_id:'one',status:'LIMITED_ANALYSIS',error_code:null,
      analysis:{summary:'EARLIER_ROLE_BODY',observations:[],concerns:[],evidence_refs:[],limitations:[]}},
      {role_id:'fundamental_analyst',record_id:'two',status:'FAILED',error_code:'HTTP_ERROR',
      analysis:{summary:'FAILED_ROLE_BODY'}}],
  } } };
}
test('context invalidation and unknown legacy records hide all stale role prose',()=>{
  for(const status of ['VALIDATION_FAILED','UNVERIFIED',undefined,'<script>raw-context</script>']) {
    const html=renderResearchFollowup(input(status));
    assert.doesNotMatch(html,/EARLIER_ROLE_BODY|FAILED_ROLE_BODY|INVALID_OLD_SCHEDULE|raw-context/);
    assert.match(html,status==='VALIDATION_FAILED'?/上下文复核失败/:/上下文无法确认/);
    assert.match(html,/原始记录仅供历史审计/);
  }
});
test('ordinary failure labels earlier outputs as historical partial only',()=>{
  const html=renderResearchFollowup(input('HISTORICAL_PARTIAL'));
  assert.match(html,/历史部分记录/);assert.match(html,/EARLIER_ROLE_BODY/);
  assert.doesNotMatch(html,/FAILED_ROLE_BODY|INVALID_OLD_SCHEDULE/);
});
test('snapshot-bound completed response retains its original limited result and advice',()=>{
  const state=input('SNAPSHOT_BOUND');const limited=state.research_team.limited_analysis;
  limited.state='COMPLETED';limited.role_views.pop();
  const html=renderResearchFollowup(state);
  assert.match(html,/原快照绑定记录/);assert.match(html,/EARLIER_ROLE_BODY/);
  assert.match(html,/INVALID_OLD_SCHEDULE/);assert.match(html,/不能作为完整策略决策/);
});
