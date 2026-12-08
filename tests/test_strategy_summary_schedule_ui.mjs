import test from 'node:test';
import assert from 'node:assert/strict';
import { describeWeeklySummary, mountWeeklySummary } from '../src/aq_next/static/js/strategy-summary-schedule.js';

const dto = { enabled: true, state: 'FACTS_SAVED_NO_ADVICE', cadence: 'WEEKLY', timezone: 'Asia/Shanghai',
  account_id: 'A', current_period: {start_date:'2026-10-12',end_date:'2026-10-18'},
  attempt_count:1,max_attempts:4,last_result:{start_date:'2026-10-12',end_date:'2026-10-18',summary_id:'summary-1',advice_complete:false} };

test('weekly facts are not labeled as complete advice', () => {
  assert.match(describeWeeklySummary(dto), /不能当作完整模型建议/);
  assert.match(describeWeeklySummary(dto), /1 \/ 4/);
  assert.throws(() => describeWeeklySummary({enabled:true,state:'SUCCESS'}));
});

test('uncertain enablement requires status read and never changes the displayed saved value', async () => {
  const nodes = Object.fromEntries(['refresh','toggle','open','status'].map(name=>[name,{
    disabled:false,textContent:'',listeners:{},addEventListener(kind,fn){this.listeners[kind]=fn;},
  }]));
  const panel={setAttribute(){},querySelector(s){return nodes[s.match(/="(.*?)"/)[1]];}};
  const doc={getElementById(){return {appendChild(){}};},createElement(){return panel;}};
  let posts=0, opened=null;
  const ui=mountWeeklySummary(doc,{
    get:async()=>dto,
    post:async(path,payload)=>{posts++; assert.deepEqual(payload,{enabled:false});throw new Error('timeout');},
    openSummary:id=>{opened=id;},
  });
  assert.equal(nodes.toggle.disabled,true);
  assert.equal(posts,0);
  await ui.refresh();
  nodes.open.listeners.click(); assert.equal(opened,'summary-1');
  nodes.toggle.listeners.click();
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(posts,1);
  assert.equal(nodes.toggle.disabled,true);
  assert.equal(nodes.toggle.textContent,'停用自动周总结');
  assert.match(nodes.status.textContent,/设置结果未确认/);
  nodes.toggle.listeners.click(); assert.equal(posts,1);
  await ui.refresh(); assert.equal(nodes.toggle.disabled,false);assert.equal(posts,1);
});
