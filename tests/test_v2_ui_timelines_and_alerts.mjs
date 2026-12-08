import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import test from 'node:test';
import { sandboxUiState, withSandboxApi } from './sandbox_ui_test_harness.mjs';

globalThis.window ??= {
  __AQN_TOKEN: 'test-csrf',
  location: { href: 'http://127.0.0.1/app/?mode=paper', search: '?mode=paper', hash: '#/home' },
  addEventListener() {},
};
globalThis.document ??= {
  hidden: false,
  visibilityState: 'visible',
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener() {},
};
globalThis.crypto ??= webcrypto;

const { computeTimeshareSeries, renderTimeshareChart } = await import('../src/aq_next/static/js/market-chart.js');
const { isAshareAutoRefreshWindow } = await import('../src/aq_next/static/js/views/home.js');
const {
  localSandboxActions,
  renderScheduledTasks,
  renderIntradayAlerts,
  renderSandboxMultiAgentStream,
  executeSandboxUnifiedChat,
  resetLocalSandboxUiState,
} = await import('../src/aq_next/static/js/views/local-sandbox.js');

test('computeTimeshareSeries calculates cumulative VWAP and renderTimeshareChart emits interactive 分时 SVG', () => {
  const bars = [
    { time: '2026-12-07T15:00:00+08:00', open: '10.00', high: '10.00', low: '10.00', close: '10.00', volume: 1000 },
    { time: '2026-12-08T09:30:00+08:00', open: '10.00', high: '10.00', low: '10.00', close: '10.00', volume: 1000 },
    { time: '2026-12-08T09:31:00+08:00', open: '10.20', high: '10.20', low: '10.20', close: '10.20', volume: 3000 },
  ];
  const { points, refPrice, tradingDay } = computeTimeshareSeries(bars, '10.00');
  assert.equal(tradingDay, '2026-12-08');
  assert.equal(points.length, 2);
  assert.equal(refPrice, 10.0);
  // VWAP at 09:31 = (10.00 * 1000 + 10.20 * 3000) / 4000 = 10.15
  assert.ok(Math.abs(points[1].vwap - 10.15) < 1e-6);
  assert.ok(Math.abs(points[1].changePct - 2.0) < 1e-6);

  const svgHtml = renderTimeshareChart(bars, {}, { interactive: true, prevClose: '10.00' });
  assert.match(svgHtml, /data-timeshare-chart/);
  assert.match(svgHtml, /data-timeshare-price/);
  assert.match(svgHtml, /data-timeshare-vwap/);
  assert.match(svgHtml, /timeshare-ref-line/);
  assert.match(svgHtml, /data-paper-chart-candle/);
  assert.match(svgHtml, /均价 <b>10\.15<\/b>/);
});

test('isAshareAutoRefreshWindow matches Beijing trading sessions and pauses outside hours or weekends', () => {
  // Tuesday 2026-12-08 09:30 +08:00 -> open
  assert.equal(isAshareAutoRefreshWindow(new Date('2026-12-08T09:30:00+08:00')), true);
  // Tuesday 2026-12-08 12:00 +08:00 -> lunch break
  assert.equal(isAshareAutoRefreshWindow(new Date('2026-12-08T12:00:00+08:00')), false);
  // Tuesday 2026-12-08 14:15 +08:00 -> afternoon session
  assert.equal(isAshareAutoRefreshWindow(new Date('2026-12-08T14:15:00+08:00')), true);
  // Tuesday 2026-12-08 15:20 +08:00 -> closed
  assert.equal(isAshareAutoRefreshWindow(new Date('2026-12-08T15:20:00+08:00')), false);
  // Saturday 2026-12-12 10:00 +08:00 -> weekend
  assert.equal(isAshareAutoRefreshWindow(new Date('2026-12-12T10:00:00+08:00')), false);
});

test('renderScheduledTasks shows 4-tier badges, caps, 2-min cooldown hint, and live Tier-3 intercept button', async () => {
  const future = new Date(Date.now() + 95_000).toISOString();
  const state = sandboxUiState({
    multi_agent: {
      scheduled_tasks: [
        {
          task_id: 'TASK-TIER3',
          name: '早盘短线选股',
          goal: '找3支短线买入股票',
          schedule_kind: 'trading_days',
          run_time: '09:50',
          status: 'ACTIVE',
          execution_tier: 'notify_then_auto_cooldown',
          max_amount_per_stock: 10000,
          max_position_pct: 25,
          cooldown_seconds: 120,
          notify_desktop: true,
          notify_weixin: true,
        },
      ],
      scheduled_cooldowns: [
        {
          cooldown_id: 'CD-9988',
          task_id: 'TASK-TIER3',
          symbol: '002023.SZ',
          side: 'BUY',
          amount_cny: 10000,
          status: 'PENDING',
          expires_at: future,
        },
      ],
    },
  });
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/local-sandbox/scheduled-tasks/cooldowns/cancel') {
      return { ok: true, cooldown_id: body.cooldown_id, summary: '已拦截取消 CD-9988' };
    }
    return {};
  }, async (writes) => {
    const html = renderScheduledTasks(state.local_sandbox);
    assert.match(html, /3 档 · 冷静期后自动模拟/);
    assert.match(html, /单只上限 ¥10,000/);
    assert.match(html, /持仓上限 25%/);
    assert.match(html, /冷静期 120 秒/);
    assert.match(html, /data-sandbox-active-cooldowns/);
    assert.match(html, /立即拦截取消/);
    assert.match(html, /微信中直接回复「取消」/);

    await localSandboxActions['sandbox-scheduled-task-editor'](null, { dataset: { taskId: 'TASK-TIER3' } });
    const editorHtml = renderScheduledTasks(state.local_sandbox);
    assert.match(editorHtml, /name="execution_tier"/);
    assert.match(editorHtml, /name="max_amount_per_stock"/);
    assert.match(editorHtml, /name="max_position_pct"/);
    assert.match(editorHtml, /name="cooldown_seconds"/);
    assert.match(editorHtml, /冷静期默认 2 分钟（120 秒）/);
    assert.match(editorHtml, /把冷静期改成3分钟/);

    const cancelRes = await localSandboxActions['sandbox-cancel-cooldown'](null, { dataset: { cooldownId: 'CD-9988' } });
    assert.equal(cancelRes.cooldown_id, 'CD-9988');
    assert.equal(writes.at(-1).path, '/api/local-sandbox/scheduled-tasks/cooldowns/cancel');
    assert.deepEqual(writes.at(-1).body, { cooldown_id: 'CD-9988' });
    resetLocalSandboxUiState();
  });
});

test('renderIntradayAlerts renders rules and dispatches pause/delete actions to backend API', async () => {
  const state = sandboxUiState({
    multi_agent: {
      intraday_alerts: [
        {
          rule_id: 'ALERT-0001AAAA',
          symbol: '002023.SZ',
          kind: 'intraday_pct',
          pct: 3,
          cooldown_seconds: 900,
          status: 'ACTIVE',
          notify_desktop: true,
          notify_weixin: true,
        },
        {
          rule_id: 'ALERT-0002BBBB',
          symbol: null,
          kind: 'short_window_pct',
          window_minutes: 5,
          pct: 1.5,
          cooldown_seconds: 600,
          status: 'PAUSED',
          notify_desktop: true,
          notify_weixin: true,
        },
      ],
    },
  });
  await withSandboxApi(state, (_path, body) => ({ ok: true, action: body.action, summary: '已更新提醒' }), async (writes) => {
    const html = renderIntradayAlerts(state.local_sandbox);
    assert.match(html, /data-sandbox-intraday-alerts/);
    assert.match(html, /002023\.SZ · 日内涨跌超 3%/);
    assert.match(html, /全部自选与持仓 · 5 分钟波动超 1\.5%/);
    assert.match(html, /data-alert-action="pause"/);
    assert.match(html, /data-alert-action="resume"/);

    await localSandboxActions['sandbox-intraday-alert'](null, { dataset: { alertId: 'ALERT-0001AAAA', alertAction: 'pause' } });
    assert.equal(writes.at(-1).path, '/api/local-sandbox/intraday-alerts');
    assert.deepEqual(writes.at(-1).body, { action: 'pause', rule_id: 'ALERT-0001AAAA' });
    resetLocalSandboxUiState();
  });
});

test('failed unified chat shows plain-Chinese error with 1-click retry button', async () => {
  const state = sandboxUiState({});
  let attempts = 0;
  await withSandboxApi(state, (path, body) => {
    if (path === '/api/local-sandbox/chat/dispatch') {
      attempts += 1;
      return { kind: 'STATUS', summary: '重试后成功返回状态', thread_id: body.thread_id, command_key: body.command_key };
    }
    return {};
  }, async () => {
    await executeSandboxUnifiedChat({
      state,
      message: '查询当前持仓',
      threadId: 't-retry',
      transport: async () => {
        attempts += 1;
        throw Object.assign(new Error('REQUEST_TIMEOUT_UNKNOWN'), { code: 'REQUEST_TIMEOUT_UNKNOWN' });
      },
    });
    const errHtml = renderSandboxMultiAgentStream(state, { threadId: 't-retry', threaded: true });
    assert.match(errHtml, /data-act="sandbox-retry-last-chat"/);
    assert.match(errHtml, /一键重试/);

    const retryRes = await localSandboxActions['sandbox-retry-last-chat'](null, { disabled: false });
    assert.equal(retryRes.kind, 'STATUS');
    assert.equal(attempts, 2);
    resetLocalSandboxUiState();
  });
});
