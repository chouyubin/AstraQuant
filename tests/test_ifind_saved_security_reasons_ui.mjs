import assert from 'node:assert/strict';
import { test } from 'node:test';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

let requests=0;
globalThis.fetch=()=>{requests++;throw new Error('Read-only rendering');};
const observation={instrument_id:'CN.BJ.920001',observation_id:`mrd_${'1'.repeat(32)}`,content_digest:'a'.repeat(64)};
const render=overrides=>renderResearchFollowup({application:{research_team:{source_refresh:{
  status:'NOT_READY',source_kind:'IFIND_MINUTE_OBSERVATION',observations:[],missing:[],
  orders_created:0,model_input_authorized:false,trade_eligible:false,hold_eligible:false,...overrides,
}}}});

test('continues saved-query discovery without claiming a missing history',()=>{
  const cases=[
    ['IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS','正在继续检查北交所原查询','不代表历史记录不存在'],
    ['IFIND_SAVED_SECURITY_DISCOVERY_CHANGED','北交所原查询续查需要重新开始','原记录'],
    ['IFIND_SAVED_SECURITY_CURSOR_INVALID','北交所原查询续查需要重新开始','过期'],
    ['IFIND_SAVED_SECURITY_DISCOVERY_LIMIT','北交所原查询续查正在等待名额','不表示历史记录不存在'],
  ];
  for (const [code,title,detail] of cases) {
    const html=render({missing:[{instrument_id:'CN.BJ.920001',code}]});
    assert.ok(html.includes(title),code);
    assert.ok(html.includes(detail),code);
    assert.doesNotMatch(html,/<button|data-act=/);
  }
  assert.equal(requests,0);
});

test('each saved-query gap preserves its security and explains the exact boundary',()=>{
  const cases=[
    ['IFIND_SAVED_SECURITY_QUERY_NOT_FOUND','本次有界检查未找到可用的原证券查询','不能证明本地历史记录不存在'],
    ['IFIND_SAVED_SECURITY_OUTSIDE_WINDOW','原查询记录在本次发现时间窗口外','不表示查询名称已失效'],
    ['IFIND_SAVED_SECURITY_AFTER_CUTOFF','原查询记录晚于本轮截止时间','不能将未来记录补入当前研究'],
    ['IFIND_SAVED_SECURITY_REVISION_MISMATCH','原查询记录与当前来源修订不符','不能沿用旧候选'],
    ['IFIND_SOURCE_REVISION_CHANGED','原查询记录与当前来源修订不符','配置在处理期间发生变化'],
    ['IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED','自动采集无法可靠核对来源修订','外部环境变量变化不能被当作已追踪'],
    ['IFIND_SAVED_SECURITY_RECORD_UNAVAILABLE','部分原证券查询记录无法核对','其他健康记录仍按各自结果判断'],
    ['IFIND_SAVED_SECURITY_QUERY_INVALID','部分原证券查询记录无法核对','不能用手填名称或验证标记替代'],
  ];
  for(const [code,title,explanation] of cases){
    const html=render({missing:[{instrument_id:'CN.BJ.920001',code}]});
    assert.ok(html.includes(`CN.BJ.920001：${title}（${code}）`),code);
    assert.ok(html.includes(explanation),code);
    assert.match(html,/保存不授予模型或成交资格/);
    assert.doesNotMatch(html,/<button|data-act=|同花顺分钟观察已保存/);
  }
  assert.equal(requests,0);
});

test('bounded selected hint and truncation do not undo actual saved receipt or claim newest identity',()=>{
  for(const code of ['IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED','IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED']){
    const html=render({status:'SAVED',observations:[observation],limitations:[code,'IFIND_BJ_SELECTION_DISCOVERY_BOUNDED']});
    assert.match(html,/同花顺分钟观察已保存/);
    assert.ok(html.includes(observation.observation_id));
    assert.match(html,/可能因为已取得候选而提前结束/);
    assert.match(html,/不能据此认定结果最新、历史不存在或范围完整/);
    assert.match(html,/仍须本次服务器重新检索并精确核对证券/);
    assert.match(html,/历史候选和采集成功均不授予模型输入、成交或执行用途/);
    assert.equal((html.match(/<h4>原证券查询发现范围未全部检查<\/h4>/g)||[]).length,1);
  }
  assert.equal(requests,0);
});

test('truncated empty scan remains explicitly unknown even without minute source-kind',()=>{
  const html=render({source_kind:undefined,reason_code:'IFIND_SAVED_SECURITY_QUERY_NOT_FOUND',
    limitations:['IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED'],observations:undefined});
  assert.match(html,/空结果或扫描截断都不能证明本地历史记录不存在/);
  assert.match(html,/原证券查询发现范围未全部检查/);
  assert.doesNotMatch(html,/同花顺分钟观察已保存|已保存本地快照|没有历史记录|历史不存在。/);
});

test('new reasons keep malformed and extra security records bounded and escaped',()=>{
  const missing=Array.from({length:9},(_,index)=>({instrument_id:`CN.BJ.${String(920001+index)}`,code:'IFIND_SAVED_SECURITY_QUERY_NOT_FOUND'}));
  const html=render({missing,limitations:['IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED','<script>']});
  assert.ok(html.includes('CN.BJ.920008'));
  assert.ok(!html.includes('CN.BJ.920009'));
  assert.match(html,/仅显示前 8 条/);
  assert.match(html,/存在尚未识别的原因/);
  assert.doesNotMatch(html,/<script>|<button/);
  assert.equal(requests,0);
});
