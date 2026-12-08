import assert from 'node:assert/strict';
import { renderTickflowDailyPanel, wireTickflowDailyPanel } from '../src/aq_next/static/js/views/tickflow-daily.js';

class Element {
  constructor() { this.innerHTML = ''; this.disabled = false; this.listeners = {}; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  async fire(type) { return this.listeners[type]?.(); }
}

const body = new Element();
const refresh = new Element();
const panel = new Element();
const root = {
  querySelector(selector) {
    if (selector === '[data-tickflow-daily-panel]') return panel;
    if (selector === '[data-tickflow-daily-body]') return body;
    if (selector === '[data-tickflow-daily-refresh]') return refresh;
    return null;
  },
};
globalThis.document = { getElementById: () => root };
globalThis.window = { __AQN_TOKEN: 'local-csrf-fixture' };

const initial = renderTickflowDailyPanel();
assert.match(initial, /三股免 Key 历史日线/);
assert.match(initial, /002023\.SZ/);
assert.match(initial, /601899\.SH/);
assert.match(initial, /603992\.SH/);
assert.match(initial, /海特高新/);
assert.match(initial, /紫金矿业/);
assert.match(initial, /松霖科技/);
assert.match(initial, /RAW 未复权原价/);
assert.match(initial, /单位.*未核实/);
assert.match(initial, /用途授权及账户绑定均未核实/);
assert.match(initial, /不授权模型输入、Paper 资格、订单或成交撮合/);
assert.match(initial, /href="\/settings\.html\?provider=TICKFLOW"/);
assert.doesNotMatch(initial, /target=/);

const makeQuote = (symbol, close) => ({
  symbol, status: 'QUOTE_AVAILABLE', close, source_date: '2026-11-27',
  quote_time: '2026-11-27T00:00:00.000Z', first_received: '2026-11-27T08:38:32.000Z',
});
let calls = 0;
const requests = [];
globalThis.fetch = async (path, options) => {
  calls += 1;
  requests.push({ path, options });
  if (calls > 1) throw new Error('controlled unavailable');
  return { ok: true, status: 200, async json() { return { status: 'DATA_AVAILABLE', quotes: [
    makeQuote('002023.SZ', 7.71), makeQuote('601899.SH', 24.85), makeQuote('603992.SH', 17.51),
  ] }; } };
};
await wireTickflowDailyPanel(root);
assert.match(body.innerHTML, /7\.71/);
assert.match(body.innerHTML, /24\.85/);
assert.match(body.innerHTML, /17\.51/);
assert.match(body.innerHTML, /来源日期 2026-11-27/);
assert.equal(calls, 1);
assert.equal(requests[0].path, '/api/workbench/tickflow_free_daily_quotes');
assert.equal(requests[0].options.method, 'POST');
assert.equal(requests[0].options.body, '{}');
assert.equal(requests[0].options.headers['X-AQN-CSRF'], 'local-csrf-fixture');
assert.equal(Object.hasOwn(requests[0].options.headers, 'x-api-key'), false);
assert.equal(Object.hasOwn(requests[0].options.headers, 'Authorization'), false);

await refresh.fire('click');
assert.match(body.innerHTML, /本次刷新失败；保留上次成功日线/);
assert.match(body.innerHTML, /上次成功数据；本次刷新未更新/);
assert.match(body.innerHTML, /7\.71/);
assert.equal(calls, 2);
console.log('test_tickflow_daily_home_ui: all assertions passed');
