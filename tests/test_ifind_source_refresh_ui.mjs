import assert from 'node:assert/strict';
import { test } from 'node:test';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

let requests = 0;
globalThis.fetch = () => { requests++; throw new Error('Status rendering must not acquire sources'); };
const observation = (n=1) => ({instrument_id:`CN.SH.${String(600000+n)}`,observation_id:`mrd_${String(n).padStart(32,'0')}`,content_digest:String(n).padStart(64,'0')});
const render = overrides => renderResearchFollowup({application:{research_team:{source_refresh:{
  status:'SAVED',source_kind:'IFIND_MINUTE_OBSERVATION',observations:[observation()],missing:[],
  model_input_authorized:false,trade_eligible:false,hold_eligible:false,orders_created:0,...overrides,
}}}});

test('minute saved/checkpoint preserves original identities without daily snapshot or authority uplift',()=>{
  const html=render({restored_from_checkpoint:true,knowledge_cutoff:'2026-10-31T10:01:00+08:00',snapshot_id:'WRONG_DAILY',snapshot_content_hash:'OLD_DAILY_HASH'});
  assert.match(html,/同花顺分钟观察已保存/);
  for(const value of Object.values(observation())) assert.ok(html.includes(value));
  assert.match(html,/已恢复上次采集记录与安排/);
  assert.match(html,/本轮知识截止时点：2026-10-31 10:01/);
  assert.match(html,/保存不授予模型或成交资格/);
  assert.match(html,/新建订单：0 笔/);
  assert.match(html,/不代表完整市场覆盖/);
  assert.doesNotMatch(html,/已保存本地快照|记录中的本地快照|WRONG_DAILY|OLD_DAILY_HASH|<button|data-act=/);
  assert.equal(requests,0);
});

test('partial saved coverage keeps each security and original code with readable causes',()=>{
  const html=render({missing:[
    {instrument_id:'CN.BJ.920001',code:'IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED'},
    {instrument_id:'CN.SZ.000001',code:'IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED'},
    {instrument_id:'CN.SH.600003',code:'ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED'},
  ],limitations:['SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE']});
  for(const text of ['同花顺分钟观察已保存','CN.BJ.920001','CN.SZ.000001','CN.SH.600003','北交所证券缺少原检索问题绑定','同花顺自动采集用途尚未获准','可信时间尚未就绪','SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE']) assert.ok(html.includes(text),text);
  assert.doesNotMatch(html,/点击授权|已获准全部|<button/);
});

test('over-limit and invalid or duplicate saved identities remain unconfirmed and bounded',()=>{
  const many=Array.from({length:9},(_,i)=>observation(i+1));
  const html=render({observations:many});
  assert.match(html,/保存身份待核对/);
  assert.match(html,/最多显示前 8 条/);
  assert.ok(html.includes(many[7].observation_id));
  assert.ok(!html.includes(many[8].observation_id));
  assert.doesNotMatch(html,/同花顺分钟观察已保存/);
  for(const observations of [[],[observation(),observation()],[{...observation(),observation_id:'<script>bad</script>'}],null]) {
    const result=render({observations});
    assert.match(result,/保存身份待核对/);
    assert.doesNotMatch(result,/<script>|同花顺分钟观察已保存/);
  }
});

test('not-ready, backoff and unknown states cannot turn references into saved receipts',()=>{
  for(const status of ['NOT_READY','BACKOFF','FUTURE_STATE<script>']) {
    const html=render({status,missing:undefined});
    assert.match(html,/当前状态没有确认已保存/);
    assert.match(html,/未提供逐证券缺失列表，不能按无缺失处理/);
    assert.ok(!html.includes(observation().observation_id));
    assert.doesNotMatch(html,/同花顺分钟观察已保存|已保存本地快照|<script>/);
  }
});

test('unknown or malformed per-security causes remain explicit and escaped',()=>{
  const html=render({missing:[{instrument_id:'CN.BJ.920001',code:'IFIND_FUTURE_REASON'},{instrument_id:'<img>',code:'<script>'},null]});
  assert.match(html,/CN.BJ.920001：原原因尚未分类，请核对诊断码（IFIND_FUTURE_REASON）/);
  assert.match(html,/证券身份未知：原因未知/);
  assert.match(html,/缺失项格式无法确认/);
  assert.doesNotMatch(html,/<script>|<img>/);
  assert.equal(requests,0);
});

test('new blocking codes are readable without minute observations or source-kind inference',()=>{
  for(const [reason_code,label] of [
    ['IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED','同花顺自动采集用途尚未获准'],
    ['ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED','可信时间尚未就绪'],
    ['IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED','北交所证券缺少原检索问题绑定'],
  ]) {
    const html=render({status:'NOT_READY',source_kind:undefined,observations:undefined,reason_code});
    assert.ok(html.includes(label));
    assert.ok(html.includes(reason_code));
    assert.doesNotMatch(html,/同花顺分钟观察已保存|已保存本地快照/);
  }
  assert.match(render({source_kind:'UNKNOWN_FUTURE_SOURCE'}),/来源类型未确认/);
});
