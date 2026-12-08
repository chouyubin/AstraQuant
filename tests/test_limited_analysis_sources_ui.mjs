// Only the new final-input source summary; this does not certify provider rights.
import assert from 'node:assert/strict';
import { renderResearchFollowup } from '../src/aq_next/static/js/views/research-outcome.js';

const entry = (kind,instrument_id,status,limitations,extra = {}) => ({
  kind,instrument_id,status,limitations,model_input_authorized:false,
  evidence_ref:`controlled-source:${kind}:${instrument_id}`,...extra,
});
const limited = {
  status:'LIMITED_ANALYSIS',trade_eligible:false,hold_eligible:false,orders_created:0,
  source_summary:{knowledge_cutoff:'2026-10-24T10:00:00+08:00',entries:[
    entry('MARKET','CN.SH.600000','AVAILABLE',[],{
      model_input_authorized:true,provider_id:'controlled-market',snapshot_id:'snapshot-verified',
      snapshot_content_hash:'a'.repeat(64),observed_at:'2026-10-24T09:55:00+08:00',
      available_at:'2026-10-24T09:56:00+08:00',
      field_status:[{field:'last_price',status:'AVAILABLE',limitations:[]},
        {field:'turnover',status:'NOT_QUALIFIED',limitations:['MARKET_FIELD_METADATA_MISSING']}],
    }),
    entry('FINANCIAL','CN.SH.600000','NOT_QUALIFIED',['FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED'],{
      provider_id:'controlled-financial',snapshot_id:'snapshot-without-rights',
    }),
    entry('MARKET','CN.SZ.000001','NOT_QUALIFIED',['FUTURE_DATA_EXCLUDED'],{
      provider_id:'controlled-future',available_at:'2026-10-25T10:00:00+08:00',
    }),
    entry('FINANCIAL','CN.SZ.000001','NOT_PROVIDED',['NOT_PROVIDED_FOR_ANALYSIS']),
    entry('MARKET','CN.BJ.920001','UNAVAILABLE',['SOURCE_READ_VALIDATION_FAILED']),
    entry('MARKET','CN.SH.600001','AVAILABLE',['MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED']),
    entry('FINANCIAL','CN.SH.600001','NOT_PROVIDED',['SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND'],{
      field_status:[{field:'revenue',status:'NOT_PROVIDED',limitations:['SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND']},
        {field:'net_profit',status:'NOT_QUALIFIED',limitations:['FIELD_AFTER_CUTOFF','USE_NOT_ALLOWED']}],
    }),
    entry('MARKET','CN.SZ.000002','NOT_QUALIFIED',['SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED']),
    entry('FINANCIAL','CN.BJ.920001','FUTURE_UNKNOWN_STATE',['UNKNOWN_REASON<script>'],{
      provider_id:'unsafe <img>',evidence_ref:'unsafe-ref<script>',
    }),
  ]},
};
const render = value => renderResearchFollowup({application:{research_team:{limited_analysis:value}}});
const sourceRow = (html,ref) => (html.match(/<tr>[\s\S]*?<\/tr>/g) || []).find(row => row.includes(ref));
let html = render(limited);
assert.match(html,/本轮实际分析输入来源/);
assert.match(html,/知识截止时点：2026-10-24 10:00/);
assert.match(html,/不能作为完整策略决策、交易依据或 HOLD 观望结论/);
assert.match(html,/不代表完整研究资格或交易权限/);
assert.match(html,/新建订单：0 笔/);

const available = sourceRow(html,'controlled-source:MARKET:CN.SH.600000');
assert.match(available,/本轮已提供获准证据/);
assert.match(available,/controlled-market/);
assert.match(available,/snapshot-verified/);
assert.match(available,new RegExp('a'.repeat(64)));
assert.match(available,/观察时间：2026-10-24 09:55；可知时间：2026-10-24 09:56/);
assert.match(available,/last_price：本轮已提供获准证据/);
assert.match(available,/turnover：未通过本轮输入资格；MARKET_FIELD_METADATA_MISSING/);

const denied = sourceRow(html,'controlled-source:FINANCIAL:CN.SH.600000');
assert.match(denied,/未通过本轮输入资格/);
assert.match(denied,/财务证据的 MODEL_INPUT 用途许可未核实（FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED）/);
assert.doesNotMatch(denied,/本轮已提供获准证据/);
assert.match(sourceRow(html,'controlled-source:MARKET:CN.SZ.000001'),/证据晚于本轮知识截止时点，已排除（FUTURE_DATA_EXCLUDED）/);
assert.match(sourceRow(html,'controlled-source:FINANCIAL:CN.SZ.000001'),/本轮未提供获准分析输入；不代表来源确认无数据/);
assert.match(sourceRow(html,'controlled-source:MARKET:CN.BJ.920001'),/本轮来源不可用/);
assert.match(sourceRow(html,'controlled-source:MARKET:CN.SH.600001'),/可用状态与授权不一致，未确认获准/);
assert.doesNotMatch(sourceRow(html,'controlled-source:MARKET:CN.SH.600001'),/本轮已提供获准证据/);
const bounded = sourceRow(html,'controlled-source:FINANCIAL:CN.SH.600001');
assert.match(bounded,/来源超出本轮输入上限，未送入模型/);
assert.match(bounded,/revenue：本轮未提供输入/);
assert.match(bounded,/字段证据晚于知识截止时点，未采用/);
assert.match(bounded,/此用途未获准，不能作为本轮模型输入/);
assert.doesNotMatch(bounded,/本轮已提供获准证据/);
assert.match(sourceRow(html,'controlled-source:MARKET:CN.SZ.000002'),/快照来源尚未完成模型输入许可登记/);
assert.match(html,/输入状态未知（FUTURE_UNKNOWN_STATE）/);
assert.match(html,/UNKNOWN_REASON&lt;script&gt;/);
assert.match(html,/unsafe &lt;img&gt;|unsafe-ref&lt;script&gt;/);
assert.doesNotMatch(html,/<script>|<img>|data-act=/);

// Rendering does not independently adjudicate timestamps or inspect source bodies.
const adapterOwned = structuredClone(limited);
adapterOwned.source_summary.entries = [entry('MARKET','CN.SH.600000','AVAILABLE',[],{
  model_input_authorized:true,available_at:'2099-01-01T00:00:00+08:00',
  value:{untrusted_body:'BODY_MUST_NOT_RENDER'},
})];
html = render(adapterOwned);
assert.match(html,/本轮已提供获准证据/);
assert.doesNotMatch(html,/FUTURE_DATA_EXCLUDED|BODY_MUST_NOT_RENDER/);
html = render({...limited,source_summary:{knowledge_cutoff:'2026-10-24T10:00:00+08:00',entries:[]}});
assert.match(html,/本轮未提供输入来源明细/);
assert.doesNotMatch(html,/本轮已提供获准证据/);
html = render({...limited,source_summary:undefined});
assert.match(html,/未提供逐证券输入来源摘要，不能据此确认行情或财务已送入模型/);
assert.doesNotMatch(html,/本轮已提供获准证据/);
console.log('Controlled limited-analysis source UI: per-instrument/field status, rights, future facts, escaping and non-execution boundary PASS');
