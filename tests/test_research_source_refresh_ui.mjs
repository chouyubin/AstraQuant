// Only the independent, non-executable source-refresh status projection.
import assert from 'node:assert/strict';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

let requests = 0;
globalThis.fetch = () => { requests++; throw new Error('Rendering must not acquire sources or request approval'); };
const boundary = {model_input_authorized:false,trade_eligible:false,hold_eligible:false,orders_created:0};
const render = source => renderResearchFollowup({application:{research_team:{source_refresh:{...boundary,...source}}}});
const statuses = {
  NOT_CHECKED:'尚未采集来源',NOT_READY:'来源采集未就绪',WAITING:'等待下次采集',
  RUNNING:'正在采集来源',SAVED:'已报告保存，来源类型未确认',BACKOFF:'采集失败，等待重试',
  INTERRUPTED:'上次采集中断，未确认完成',PAUSED:'来源采集已暂停',
};
for (const [status,label] of Object.entries(statuses)) {
  const html = render({status});
  assert.ok(html.includes(label), status + ' is visible without NEWS or limited-analysis records');
  assert.match(html,/本地来源刷新/);
  assert.match(html,/本地保存不代表已获准模型输入，也不代表完整研究、交易资格或 HOLD 观望结论/);
  assert.match(html,/新建订单：0 笔/);
  assert.match(html,/本批来源采集范围未知（记录未提供）/);
  assert.doesNotMatch(html,/快照标识：|快照内容摘要：|本批 0 只|五角色有限分析|本批角色流程结束|data-act=|<button/);
}

let html = render({
  status:'NOT_READY',reason_code:'DATA_AUTHORIZATION_UNAVAILABLE',
  limitations:['Required DATA use is unavailable'],
});
assert.match(html,/本次来源采集许可未确认/);
assert.match(html,/<summary>原因与限制的技术详情<\/summary>/);
assert.match(html,/reason_code：DATA_AUTHORIZATION_UNAVAILABLE/);
assert.match(html,/Required DATA use is unavailable/);
assert.doesNotMatch(html,/请批准|重新批准|点击授权|已保存本地快照|本轮已提供获准证据/);

html = render({
  status:'SAVED',snapshot_id:'snapshot-controlled <img>',snapshot_content_hash:'a'.repeat(64),
  checked_at:'2026-10-24T10:01:00+08:00',next_run_at:'2026-10-24T10:31:00+08:00',
  knowledge_cutoff:'2026-10-24T10:00:00+08:00',
  research_scope:{selected_symbols:['CN.SH.600000'],total_symbols:9,not_scanned_this_batch:8},
  limitations:['PARTIAL_SOURCE_SCOPE'],
});
assert.match(html,/快照标识：snapshot-controlled &lt;img&gt;/);
assert.match(html,new RegExp('快照内容摘要：' + 'a'.repeat(64)));
assert.match(html,/最近检查：2026-10-24 10:01；下次采集安排：2026-10-24 10:31/);
assert.match(html,/本轮知识截止时点：2026-10-24 10:00/);
assert.match(html,/来源采集范围：本批 1 只 \/ 总计 9 只；本批未检查 8 只/);
assert.match(html,/PARTIAL_SOURCE_SCOPE/);
assert.doesNotMatch(html,/<img>|完整覆盖|全部来源已就绪|模型输入已获准|完整研究已完成/);

html = render({
  status:'BACKOFF',reason_code:'OWNER_SOURCE_FAILED<script>',consecutive_failures:3,
  next_run_at:'2026-10-24T11:00:00+08:00',
});
assert.match(html,/连续失败：3 次/);
assert.match(html,/OWNER_SOURCE_FAILED&lt;script&gt;/);
assert.match(html,/下次采集安排：2026-10-24 11:00/);
assert.doesNotMatch(html,/<script>|已保存本地快照/);
html = render({status:'INTERRUPTED',restored_from_checkpoint:true});
assert.match(html,/已恢复上次采集记录与安排/);
assert.match(html,/上次采集中断，未确认完成/);
assert.doesNotMatch(html,/正在采集来源|已完成/);

html = renderResearchFollowup({
  research_team:{source_refresh:{...boundary,status:'WAITING',reason_code:'CURRENT_ACCOUNT_WAIT'}},
  application:{research_team:{source_refresh:{...boundary,status:'SAVED',snapshot_id:'APP_FALLBACK_OLD'}}},
});
assert.match(html,/CURRENT_ACCOUNT_WAIT/);
assert.doesNotMatch(html,/APP_FALLBACK_OLD|已保存本地快照/);
html = render({status:'FUTURE_STATE<script>',reason_code:'UNRECOGNIZED_OWNER_REASON'});
assert.match(html,/FUTURE_STATE&lt;script&gt;|UNRECOGNIZED_OWNER_REASON/);
assert.doesNotMatch(html,/<script>/);
assert.equal(renderResearchFollowup({}), '');
assert.equal(requests,0);
console.log('Controlled source-refresh UI: independent states, source scope, backoff/recovery, owner reasons and no permission uplift PASS');
