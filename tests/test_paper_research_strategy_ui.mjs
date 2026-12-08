import assert from 'node:assert/strict';
import test from 'node:test';
import { paperStrategyObservation, paperStrategyReceipt } from '../src/aq_next/static/js/views/paper-research-strategy.js';

const market = 'market-observation';
const formal = 'announcement-observation';
const roles = new Map([['market_analyst', '行情分析']]);
const request = (mode, state = 'PAUSED') => paperStrategyObservation(mode, 'account-a', 'digest-a', '002023.SZ', state, true);
const baseReport = {
  schema:'AQN-DAILY-RESEARCH-OBSERVATION/1',
  account_id:'account-a', configuration_digest:'digest-a', symbols:['CN.SZ.002023'],
  state:'NOT_READY', trade_eligible:false, orders_created:0, role_views:[],
};
const marketReport = {
  ...baseReport, strategy_version:'market-only@1', announcement_policy:'NOT_CONSUMED', announcement_influence:false,
};

test('observation sends account, config, and one instrument with exclusive market_only mode', () => {
  const {endpoint, body} = request(market);
  assert.equal(endpoint, '/api/workbench/research_observation_only');
  assert.deepEqual(body, {account_id:'account-a', configuration_digest:'digest-a', instrument_id:'002023.SZ', market_only:true});
  const formalBody = {account_id:'account-a', configuration_digest:'digest-a'};
  assert.deepEqual(request(formal).body, formalBody);
  assert.deepEqual(request(formal, 'STOPPED').body, formalBody);
  assert.equal(request(market, 'STOPPED').endpoint, undefined);
  assert.equal(request(formal, 'RUNNING').endpoint, undefined);
});

test('market gap shows the real refusal and keeps the archive date explicitly historical', () => {
  const result = paperStrategyReceipt(market, request(market).body, {
    ...marketReport, reason_code:'DAILY_OPEN_RAW_BAR_UNAVAILABLE',
    archived_market_snapshot:{knowledge_cutoff:'2026-11-30T15:00:00+08:00', required_market_input_day:'2026-12-02'},
  }, roles);
  assert.match(result.status, /NOT_READY/);
  assert.match(result.answer, /DAILY_OPEN_RAW_BAR_UNAVAILABLE/);
  assert.match(result.answer, /公告未参与决策/);
  assert.match(result.answer, /历史快照仅供参考 · 归档资料截止日期：2026-11-30/);
  assert.doesNotMatch(result.answer, /本轮行情日期/);
});

test('formal coverage, role summaries and decisions come from independent fields', () => {
  const result = paperStrategyReceipt(formal, request(formal).body, {
    ...baseReport, state:'PARTIAL',
    role_views:[{role_id:'market_analyst', status:'LIMITED_ANALYSIS', analysis:{summary:'波动增加'}}],
    source_summary:{entries:[{kind:'NEWS_ANNOUNCEMENT', status:'NOT_QUALIFIED', limitations:['NEWS_SOURCE_OR_CLOCK_NOT_READY']}]},
    decisions:[{direction:'ABSTAIN', rationale:'公告授权不足'}],
  }, roles);
  assert.match(result.answer, /正式公告覆盖：未获准作为模型输入 · NEWS_SOURCE_OR_CLOCK_NOT_READY/);
  assert.match(result.answer, /公告是否影响本次决策未核实/);
  assert.match(result.answer, /行情分析.*波动增加/);
  assert.match(result.answer, /研究决策 · ABSTAIN · 公告授权不足/);
  assert.match(paperStrategyReceipt(formal, request(formal).body, marketReport, roles).status, /REPORT_INVALID/);
  assert.match(paperStrategyReceipt(market, request(market).body, baseReport, roles).status, /REPORT_INVALID/);
  assert.match(paperStrategyReceipt(market, request(market).body, {...marketReport, orders_created:1}, roles).status, /REPORT_INVALID/);
  assert.match(paperStrategyReceipt(market, request(market).body, {...marketReport, symbols:['CN.SZ.000001']}, roles).status, /REPORT_INVALID/);
});
