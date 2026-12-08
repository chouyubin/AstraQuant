import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import test from 'node:test';

globalThis.window = { location: { href: 'http://127.0.0.1/app/?mode=paper' }, addEventListener() {} };
globalThis.document = { getElementById: () => null, querySelector: () => null, addEventListener() {} };
globalThis.crypto ??= webcrypto;
const {
  localSandboxActions, renderLocalSandboxControlBanner, renderLocalSandboxKpiMetrics, renderLocalSandboxTradingPanel,
  resetLocalSandboxUiState,
} = await import('../src/aq_next/static/js/views/local-sandbox.js');

function cashForm(t, action, amount) {
  resetLocalSandboxUiState();
  const input = { value: amount };
  const status = { textContent: '' };
  const fields = new Map([
    ['#sandbox-cash-action', { value: action }],
    ['#sandbox-cash-amount', input],
    ['[data-sandbox-cash-result]', status],
  ]);
  const trigger = { disabled: false, closest: () => ({ querySelector: (selector) => fields.get(selector) }) };
  const confirmations = [];
  const originalFetch = globalThis.fetch;
  window.confirm = (summary) => { confirmations.push(summary); return true; };
  t.after(() => { globalThis.fetch = originalFetch; });
  return { submit: () => localSandboxActions['sandbox-adjust-cash'](null, trigger), trigger, input, confirmations };
}

const sandbox = { enabled: true, active: true, available_cash: 2500, cumulative_pnl: 0, contributed_capital: 3500 };
const json = (response, status = 200) => new Response(JSON.stringify(response), { status, headers: { 'Content-Type': 'application/json' } });

test('cash controls identify target versus additional cash and show contributed capital in the overview', () => {
  const html = renderLocalSandboxControlBanner({ local_sandbox: sandbox });
  assert.match(html, /追加资金/);
  assert.match(html, /修改可用资金/);
  assert.match(html, /资金调整不计入盈亏/);
  const overview = renderLocalSandboxKpiMetrics(sandbox);
  assert.match(overview, /累计盈亏[\s\S]*?0\.00/);
  assert.match(overview, /净投入本金 ¥3,500</);
});

test('confirmation is cancellable and concurrent clicks send one deposit followed by workbench refresh', async (t) => {
  const form = cashForm(t, 'deposit', '500.50');
  const requests = [];
  let release;
  globalThis.fetch = async (url, options) => {
    requests.push({ url, payload: options?.body && JSON.parse(options.body) });
    if (url.endsWith('/cash/adjust')) {
      await new Promise((resolve) => { release = resolve; });
      return json({ status: 'ADJUSTED', sandbox });
    }
    return json({ local_sandbox: sandbox });
  };
  const accept = window.confirm;
  window.confirm = () => false;
  assert.equal(await form.submit(), null);
  assert.equal(requests.length, 0);
  window.confirm = accept;
  const first = form.submit();
  assert.equal(form.trigger.disabled, true);
  assert.equal(await form.submit(), null);
  release();
  await first;
  assert.match(form.confirmations[0], /追加 ¥500\.50/);
  assert.equal(requests[0].url, '/api/local-sandbox/cash/adjust');
  assert.equal(requests[0].payload.action, 'deposit');
  assert.equal(requests[0].payload.amount, '500.50');
  assert.ok(requests[0].payload.command_key);
  assert.equal(requests.filter(({ url }) => url.endsWith('/cash/adjust')).length, 1);
  assert.ok(requests.some(({ url }) => url.startsWith('/api/workbench')));
  assert.equal(form.trigger.disabled, false);
  assert.equal(form.input.value, '');
  assert.match(renderLocalSandboxControlBanner({ local_sandbox: sandbox }), /资金已调整，当前可用资金 ¥2,500。/);
});

test('zero is a valid target and a retry reuses its command key', async (t) => {
  const form = cashForm(t, 'set_available', '0');
  const writes = [];
  globalThis.fetch = async (url, options) => {
    if (!url.endsWith('/cash/adjust')) return json({ local_sandbox: sandbox });
    writes.push(JSON.parse(options.body));
    if (writes.length === 1) return json({ error: 'TEST_UNKNOWN_OUTCOME' }, 500);
    return json({ status: 'ADJUSTED', sandbox: { ...sandbox, available_cash: 0 } });
  };
  await assert.rejects(form.submit(), /TEST_UNKNOWN_OUTCOME/);
  await form.submit();
  assert.match(form.confirmations[0], /调整至 ¥0？/);
  assert.equal(writes[1].action, 'set_available');
  assert.equal(writes[1].amount, '0');
  assert.deepEqual(writes[0], writes[1]);
});

test('the refreshed ledger lists the cash receipt and shows buy, add, reduce and close paths', () => {
  const html = renderLocalSandboxTradingPanel({ local_sandbox: {
    ...sandbox,
    positions: [
      { symbol: '002023.SZ', available_quantity: 100, t1_locked_quantity: 0 },
      { symbol: '601899.SH', available_quantity: 100, t1_locked_quantity: 100 },
    ],
    events: [{ kind: 'CASH_ADJUSTED', summary: '追加资金，资金变动 ¥500.50' }],
  } }, { compact: false });
  assert.match(html, /CASH_ADJUSTED.*追加资金，资金变动 ¥500\.50/);
  assert.match(html, /买入 \/ 加仓/);
  assert.match(html, /卖出 \/ 减仓/);
  const closeOptions = [...html.matchAll(/<details[^>]*data-sandbox-close-options>(.*?)<\/details>/gs)]
    .map(([, content]) => content);
  assert.equal(closeOptions.length, 2);
  assert.match(closeOptions[0], /<summary>平仓<\/summary>/);
  assert.match(closeOptions[1], /<summary>卖出可卖部分<\/summary>/);
  assert.match(closeOptions[1], /T\+1 锁定的股份将保留/);
  for (const [index, symbol] of ['002023.SZ', '601899.SH'].entries()) {
    const actions = [...closeOptions[index].matchAll(/<button[^>]*data-act="sandbox-close-position"[^>]*data-sandbox-symbol="([^"]+)"[^>]*data-close-quantity="([^"]+)"[^>]*data-stop-auto="([^"]+)"/g)]
      .map(([, instrument, quantity, stopAuto]) => [instrument, quantity, stopAuto]);
    assert.deepEqual(actions, [[symbol, '100', 'false'], [symbol, '100', 'true']]);
  }
});
