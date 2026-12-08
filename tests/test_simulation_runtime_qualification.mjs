import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/simulation.js', import.meta.url), 'utf8');
const start = source.indexOf('function runtimeQualificationSummary(');
const end = source.indexOf("const LEGACY_TRADING_DAYS", start);
assert.ok(start >= 0 && end > start);
const context = vm.createContext({});
vm.runInContext(source.slice(start,end)+'\nglobalThis.summarize=runtimeQualificationSummary;',context);
const report = {schema:'AQN-PAPER-RUNTIME-QUALIFICATION/1', state:'NOT_READY', dependencies:[
  {key:'model.inference',state:'NOT_READY'}, {key:'market.pit',state:'NOT_READY'},
  {key:'valuation',state:'NOT_READY'}, {key:'profile_lease',state:'VERIFIED'},
]};
assert.equal(context.summarize(report), '运行资格尚未就绪；待核验：五角色真实推理、历史行情与数据时点、持仓估值。');
assert.equal(context.summarize(null), '');
assert.equal(context.summarize({state:'QUALIFIED'}), '');
assert.equal(context.summarize({...report,state:'REVOKED',dependencies:[]}), '运行资格已撤销。');
assert.equal(context.summarize({...report,state:'UNKNOWN',dependencies:null}), '运行资格未知。');
assert.equal(context.summarize({...report,dependencies:[{key:'model.route1.client',state:'NOT_READY'},{key:'model.route2.client',state:'NOT_READY'}]}), '运行资格尚未就绪；待核验：模型路由、授权或容量。');
console.log('runtime qualification summary assertions passed');
