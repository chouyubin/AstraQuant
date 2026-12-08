import assert from 'node:assert/strict';
import test from 'node:test';
import { getState, sandboxUiState, withSandboxApi } from './sandbox_ui_test_harness.mjs';
import { localSandboxActions, renderLocalSandboxTradingPanel, renderSandboxDispatchCard } from '../src/aq_next/static/js/views/local-sandbox.js';

globalThis.window ??= {};

test('scheduled task card displays server status and sends run, pause, resume and confirmed delete actions', async () => {
  const taskId = 'TASK-1234ABCD';
  const task = { task_id: taskId, name: '早盘 <研究>', schedule_kind: 'trading_days', run_time: '09:50',
    notify_weixin: true, status: 'ACTIVE' };
  const ma = { scheduled_tasks: [task], scheduled_task_runs: [] };
  const state = sandboxUiState({ multi_agent: ma });
  const trace = [{ step: 1, tool: 'pingan_quotes', elapsed_ms: 12, ok: true, summary: '<行情证据>' }];
  const run = { task_id: taskId, status: 'COMPLETED', summary: '已有报价', executed_at: '2026-12-07T09:50:14+08:00', tool_trace: trace };
  const panel = () => renderLocalSandboxTradingPanel(getState());
  const action = value => localSandboxActions['sandbox-scheduled-task'](null, { dataset: { taskId, taskAction: value } });
  const confirm = window.confirm;
  try {
    await withSandboxApi(state, (path, body) => {
      assert.equal(path, '/api/local-sandbox/scheduled-tasks');
      if (body.action === 'run_now') {
        task.last_status = run.status;
        task.last_summary = run.summary;
        ma.scheduled_task_runs.push(run);
      } else if (body.action === 'delete') ma.scheduled_tasks = [];
      else task.status = body.action === 'pause' ? 'PAUSED' : 'ACTIVE';
      return { kind: 'SCHEDULED_TASK', action: body.action, task, ...(body.action === 'run_now' ? { run, summary: run.summary } : {}) };
    }, async writes => {
      assert.match(panel(), /定时自动化任务[\s\S]*早盘 &lt;研究&gt;[\s\S]*A 股交易日\s+09:50[\s\S]*微信推送/);
      await action('run_now');
      assert.match(panel(), /上次运行 · 已完成 · 已有报价/);
      assert.match(panel(), /<details data-sandbox-tool-trace>[\s\S]*pingan_quotes · 成功 · 12 毫秒 · &lt;行情证据&gt;/);
      await action('pause');
      assert.match(panel(), /data-task-action="resume">恢复/);
      await action('resume');
      assert.match(panel(), /data-task-action="pause">暂停/);
      window.confirm = () => false;
      await action('delete');
      window.confirm = () => true;
      await action('delete');
      assert.match(panel(), /暂无任务/);
      assert.deepEqual(writes.map(row => row.body), ['run_now', 'pause', 'resume', 'delete'].map(action => ({ action, task_id: taskId })));
    });
  } finally {
    window.confirm = confirm;
  }
});

test('Agent card collapses its escaped trace and labels failed tool steps', () => {
  const html = renderSandboxDispatchCard({ kind: 'AGENT', summary: '研究结论', tool_trace: [
    { step: 1, tool: 'pingan_hot_stocks', ok: true, elapsed_ms: 5 },
    { step: 2, tool: 'pingan_news', ok: false, elapsed_ms: 11, summary: '<数据缺口>' },
  ] });
  assert.match(html, /研究结论[\s\S]*<details data-sandbox-tool-trace>[\s\S]*工具调用 · 2 步/);
  assert.match(html, /pingan_hot_stocks · 成功 · 5 毫秒/);
  assert.match(html, /pingan_news · 失败 · 11 毫秒 · &lt;数据缺口&gt;/);
});
