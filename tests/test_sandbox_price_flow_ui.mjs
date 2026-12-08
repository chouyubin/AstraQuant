import assert from 'node:assert/strict';
import test from 'node:test';

globalThis.window = { location: { href: 'http://127.0.0.1/app/' }, addEventListener() {} };
globalThis.document = { getElementById: () => null, querySelector: () => null, addEventListener() {} };
const ui = await import('../src/aq_next/static/js/views/local-sandbox.js');
const { refresh } = await import('../src/aq_next/static/js/terminal/store.js');
const rule = { rule_id: 'PR-ABC123', symbol: '002023.SZ', condition: 'CROSS_DOWN', threshold: '8.00',
  action: 'BUY', quantity: 100, status: 'ACTIVE', trigger_count: 0, max_triggers: 1, valid_until: '2026-12-05' };
const state = { local_sandbox: { enabled: true, active: true, multi_agent: {
  price_rules: { rules: [rule] }, autopilot: { enabled: false, worker_running: false },
} } };

test('risk tab shows trigger, expiry, remaining uses and management controls', () => {
  const html = ui.renderLocalSandboxTradingPanel(state);
  for (const word of ['向下穿过', '买入 100 股', '2026-12-05', '巡检未运行', '暂停规则 PR-ABC123', '取消规则 PR-ABC123']) {
    assert.ok(html.includes(word), word);
  }
});

test('only the latest rule draft in a restored chat has a confirmation button', () => {
  const evidence = { kind: 'RULE_CONFIRM', summary: '测试草稿', confirmation: {
    session_id: 'thread-1', confirmation_text: '确认创建规则 A1234567' } };
  const messages = [{ sender_type: 'AGENT', request_id: 'd:assistant', created_at: '2026-12-05T09:00:00',
    evidence: { sandbox_chat_result: evidence } }];
  const render = () => ui.renderSandboxMultiAgentStream(state, { threadId: 'thread-1', threadMessages: messages });
  assert.match(render(), /data-rule-command="确认创建规则 A1234567"/);
  messages.push({ sender_type: 'AGENT', request_id: 'r:assistant', created_at: '2026-12-05T09:01:00',
    evidence: { sandbox_chat_result: { kind: 'RULE_RECEIPT', summary: '价格规则已登记' } } });
  assert.match(render(), /历史草稿/);
  assert.doesNotMatch(render(), /data-rule-command="确认创建规则/);
});

test('archived rule displays execution terms, market timestamp and original fill', () => {
  const html = ui.renderSandboxDispatchCard({kind: 'RULE_HISTORY', thread_id: 'thread-1', next_query: '更早',
    history: [{rule_id: 'PR-1', at: '2026-12-04T09:40:00+08:00', symbol: '002023.SZ', summary: '已成交',
      rule_terms: {condition: 'ABOVE', threshold: '8.00', action: 'BUY', quantity: 100, total_budget: '2000',
        filters: {moving_average_days: 10, volume_ratio_min: '2'}, execution_limit_price: '8.10'},
      quote_as_of: '2026-12-04T09:39:58+08:00', quote_source: 'LOCAL', order_receipt: {fill_id: 'F-1', order_id: 'O-1'}}]});
  for (const word of ['PR-1', '8.10', '2000', '10 日均线', '2 倍', '09:39:58', 'F-1', 'O-1', '更早的记录']) assert.ok(html.includes(word), word);
});

test('close presents both choices and submits just the selected handover once', async (t) => {
  const account = 'paper-flow';
  const sandbox = { ...state.local_sandbox, account_id: account, positions: [{
    symbol: '002023.SZ', quantity: 200, available_quantity: 100, t1_locked_quantity: 100, last_price: '8.00',
  }] };
  const html = ui.renderLocalSandboxTradingPanel({ local_sandbox: sandbox });
  assert.ok(html.includes('仅卖出，保留自动设置') && html.includes('卖出并关闭该票自动交易'));
  assert.ok(html.includes('T+1 锁定的股份将保留') && html.includes('已有挂单仍按原委托处理'));
  const posts = [];
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const previousFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = previousFetch; });
  globalThis.fetch = async (_url, options) => {
    if (!options?.body) return Response.json({
      stage: 'BOOTSTRAP_NOT_READY', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
      snapshots: [], results: [], resource_gaps: [], recovery_errors: [], runtime: null, scheduler: null, validation: null,
      application: { status: 'NOT_READY', broker_capability: false, live_capability: false },
      readiness: { model: false, data: false, clock: false, fill: false, policy: false }, local_sandbox: sandbox,
    });
    posts.push(JSON.parse(options.body));
    await gate;
    return Response.json({ status: 'FILLED', order: { order_id: 'SBX-O-1', quantity: 100 } });
  };
  await refresh();
  const dataset = { sandboxAccount: account, closeQuantity: '100', stopAuto: 'true' };
  const button = { dataset, disabled: false,
    getAttribute: key => ({ 'data-sandbox-price': '8.00', 'data-sandbox-symbol': '002023.SZ' })[key],
    closest: () => ({ querySelectorAll: () => [button] }) };
  const act = () => ui.localSandboxActions['sandbox-close-position'](null, button);
  const first = act();
  assert.equal(button.disabled, true);
  assert.equal(await act(), null);
  release();
  await first;
  assert.equal(posts.length, 1);
  assert.equal(posts[0].expected_available_quantity, 100);
  assert.equal(posts[0].pause_auto_reentry, true);
  assert.ok(posts[0].command_key);
});
