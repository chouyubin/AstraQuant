import assert from 'node:assert/strict';
import {test} from 'node:test';
import {renderResearchFollowup} from '../src/aq_next/static/js/views/research-outcome.js';
const sample=(extra={})=>({kind:'MARKET',domain:'MINUTE_MARKET',period:'1m',instrument_id:'CN.SH.600000',provider_id:'IFIND',
  status:'NOT_QUALIFIED',model_input_authorized:false,limitations:['MINUTE_MODEL_INPUT_RIGHTS_UNVERIFIED'],evidence_ref:'controlled-minute-ref',
  observation_id:'mrd_'+'1'.repeat(32),content_digest:'a'.repeat(64),requested_start:'2026-10-30T09:30:00+08:00',requested_end:'2026-10-30T15:00:00+08:00',
  discovery_start:'2026-10-30T10:00:00+08:00',discovery_end:'2026-10-30T10:15:00+08:00',
  discovery_scope:'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY',discovery_truncated:true,observed_at:'2026-10-30T15:02:00+08:00',
  field_status:[{field:'open',status:'NOT_QUALIFIED',limitations:['USE_NOT_ALLOWED']},{field:'amount_raw',status:'NOT_PROVIDED',limitations:['FIELD_MISSING']}],...extra});
const render=entries=>renderResearchFollowup({application:{research_team:{limited_analysis:{status:'LIMITED_ANALYSIS',trade_eligible:false,hold_eligible:false,orders_created:0,
  source_summary:{knowledge_cutoff:'2026-10-30T10:15:00+08:00',entries}}}}});
const row=html=>(html.match(/<tr>[\s\S]*?<\/tr>/g)||[]).find(value=>value.includes('controlled-minute-ref'));

test('minute source summary shows original identity, independent windows and bounded discovery without elevating rights',()=>{
  const html=render([sample()]),shown=row(html);
  assert.match(shown,/分钟行情原始观察/);assert.match(shown,/MINUTE_MARKET；频率：1m/);assert.match(shown,/mrd_111/);assert.match(shown,new RegExp('a'.repeat(64)));
  assert.match(shown,/原采集请求窗口：2026-10-30T09:30:00\+08:00 至 2026-10-30T15:00:00\+08:00/);
  assert.match(shown,/本次发现窗口：2026-10-30T10:00:00\+08:00 至 2026-10-30T10:15:00\+08:00/);
  assert.match(shown,/本次发现已截断/);assert.match(shown,/有界候选，不是完整历史/);
  assert.match(shown,/原本机取得时间：2026-10-30T15:02:00\+08:00/);assert.match(shown,/不证明供应商可知时点/);
  assert.match(shown,/open：未通过本轮输入资格/);assert.match(shown,/amount_raw：本轮未提供输入/);assert.doesNotMatch(shown,/本轮已提供获准证据/);
  assert.match(html,/新建订单：0 笔/);assert.doesNotMatch(shown,/data-act=|<button|<script/);
});

test('no candidate or omitted truncation stays unknown and never becomes a daily snapshot',()=>{
  const value=sample({status:'NOT_PROVIDED',observation_id:undefined,content_digest:undefined,requested_start:undefined,requested_end:undefined,discovery_truncated:undefined,
    snapshot_id:'MUST_NOT_BECOME_DAILY',snapshot_content_hash:'MUST_NOT_BECOME_DAILY_HASH'});
  const shown=row(render([value]));assert.match(shown,/未提供可核对编号/);assert.match(shown,/原采集请求窗口：未提供 至 未提供/);
  assert.match(shown,/发现是否截断：未知/);assert.match(shown,/本次发现窗口：2026-10-30T10:00:00/);assert.doesNotMatch(shown,/未报告截断|MUST_NOT_BECOME_DAILY/);
  assert.match(shown,/没有观察编号也不代表本地不存在其他记录/);
});

test('explicit false differs from absent or malformed truncation and summary text stays escaped',()=>{
  assert.match(row(render([sample({discovery_truncated:false})])),/未报告截断；仍不证明完整历史或最新记录/);
  for(const value of [null,'false',0])assert.match(row(render([sample({discovery_truncated:value})])),/发现是否截断：未知/);
  const shown=row(render([sample({period:'<script>',discovery_scope:'<img>',requested_start:'<svg>',observed_at:'<script>'})]));
  assert.match(shown,/&lt;script&gt;/);assert.match(shown,/&lt;img&gt;/);assert.match(shown,/未确认/);assert.doesNotMatch(shown,/<script>|<img>|<svg>/);
});

test('daily and financial sources keep original semantics; minute identity alone cannot authorize fields',()=>{
  const minute=sample({status:'AVAILABLE',model_input_authorized:false});const daily={kind:'MARKET',instrument_id:'CN.SZ.000001',status:'AVAILABLE',model_input_authorized:true,
    provider_id:'CONTROLLED',evidence_ref:'daily-ref',snapshot_id:'original-daily-snapshot',snapshot_content_hash:'d'.repeat(64),limitations:[],observed_at:'2026-10-30T09:30:00+08:00'};
  const html=render([minute,daily]);assert.match(row(html),/可用状态与授权不一致，未确认获准/);assert.doesNotMatch(row(html),/本轮已提供获准证据/);
  const dailyRow=(html.match(/<tr>[\s\S]*?<\/tr>/g)||[]).find(value=>value.includes('daily-ref'));
  assert.match(dailyRow,/快照：original-daily-snapshot/);assert.match(dailyRow,/本轮已提供获准证据/);assert.doesNotMatch(dailyRow,/MINUTE_MARKET|本次发现窗口/);
});
