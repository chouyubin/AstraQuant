import assert from 'node:assert/strict';
import test from 'node:test';
import { classifyRuntimeStatus, renderRuntimeStatus } from '../src/aq_next/static/js/terminal/runtime-status.js';

const now = Date.parse('2026-10-10T02:00:00.000Z');
const activity = {worker_running:true,updated_at:new Date(now).toISOString(),current:null};
const options = {now,refreshedAt:now,activity,activityRefreshedAt:now};
const base = {
  user_paper_uat:'NOT_READY',
  application:{status:'READY',scheduler_worker:{running:true}},
  runtime:{ledger:{new_enabled:true}},
  scheduler:{plan_state:'ACTIVE',process_state:'RUNNING'},
};

test('terminal usage panel displays explicit MODEL/DATA UNLIMITED counts and null cost with a separate TEST cap', () => {
  const state = {
    ...base,
    model_budget:{
      status:'TRACKING',limit_policy:'UNLIMITED',consumption_policy:'UNLIMITED',active:true,
      used_calls:17,unknown_cost_calls:4,actual_cost_total:null,fee_status:'UNKNOWN',execution_authority:false,
    },
    data_budget:{
      status:'TRACKING',limit_policy:'UNLIMITED',consumption_policy:'UNLIMITED',active:true,
      used_calls:31,unknown_cost_calls:8,actual_cost_total:null,fee_status:'UNKNOWN',execution_authority:false,
    },
    validation:{budget:{limit_origin:'TEST_CALL',max_calls:10,used_calls:3,remaining_calls:7,active:true}},
  };
  const rendered = renderRuntimeStatus(state, options);

  assert.match(rendered, /MODEL：累计政策 UNLIMITED；状态记录中；已记录 17 次；未知成本 4 次；费用未知（null）/);
  assert.match(rendered, /DATA：累计政策 UNLIMITED；状态记录中；已记录 31 次；未知成本 8 次；费用未知（null）/);
  assert.match(rendered, /TEST：受控 LIMITED；状态活动状态已确认；已用 3 \/ 10 次，剩余 7 次/);
  assert.match(rendered, /供应商额度、撤销和单请求容量仍独立生效/);
  assert.equal(classifyRuntimeStatus(state, options).code, 'WAITING');
});

test('terminal usage panel preserves UNKNOWN, OWNER_REQUIRED, and REVOKED without creating a policy', () => {
  const rendered = renderRuntimeStatus({
    ...base,
    model_budget:{status:'REVOKED',active:false,used_calls:2,actual_cost_total:null},
    data_budget:{status:'OWNER_REQUIRED',active:true,used_calls:5},
  }, options);

  assert.match(rendered, /MODEL：累计政策 未知；状态已撤销（REVOKED）；已记录 2 次；费用未知（null）/);
  assert.match(rendered, /DATA：累计政策 未知；状态当前 owner 授权缺失（OWNER_REQUIRED）；已记录 5 次/);
  assert.match(rendered, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
  assert.equal(classifyRuntimeStatus({ ...base, model_budget:{status:'REVOKED'} }, options).code, 'MODEL_SERVICE_UNAVAILABLE');
  assert.doesNotMatch(rendered, /累计政策 UNLIMITED/);
});

test('terminal usage panel leaves absent DATA and TEST state unknown', () => {
  const rendered = renderRuntimeStatus(base, options);
  assert.match(rendered, /MODEL：未知（当前工作台未提供用量状态）/);
  assert.match(rendered, /DATA：未知（当前工作台未提供用量状态）/);
  assert.match(rendered, /TEST：未知（当前工作台未提供 TEST_CALL 限额状态）/);
});

test('terminal usage panel keeps revoked TEST state explicit while retaining its historical cap', () => {
  const rendered = renderRuntimeStatus({
    ...base,
    validation:{budget:{limit_origin:'TEST_CALL',status:'REVOKED',active:false,max_calls:10,used_calls:3,remaining_calls:7}},
  }, options);
  assert.match(rendered, /TEST：受控 LIMITED；状态已撤销（REVOKED）；已用 3 \/ 10 次，剩余 7 次/);
});
