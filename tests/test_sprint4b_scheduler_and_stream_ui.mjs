import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import test from 'node:test';
import { sandboxUiState, withSandboxApi } from './sandbox_ui_test_harness.mjs';

globalThis.window ??= {
  __AQN_TOKEN: 'test-csrf',
  location: { href: 'http://127.0.0.1/app/?mode=paper', search: '?mode=paper', hash: '#/home' },
  addEventListener() {},
};
globalThis.document ??= { getElementById: () => null, querySelector: () => null,
  querySelectorAll: () => [], addEventListener() {} };
globalThis.crypto ??= webcrypto;

const { renderHomeConversationPanel, streamHomeSandboxChat } = await import('../src/aq_next/static/js/views/home.js');
const { localSandboxActions, renderScheduledTasks, resetLocalSandboxUiState } =
  await import('../src/aq_next/static/js/views/local-sandbox.js');

const record = {
  task_id: 'TASK-1234ABCD', name: '持仓复盘', goal: '<脚本>复盘', schedule_kind: 'weekly',
  weekday: 4, run_time: '15:10', status: 'MISSED', missed_day: '2026-12-04', missed_time: '15:10',
  notify_desktop: true, notify_weixin: true,
};

test('console exposes the editing fields, missed controls, history, and home shortcuts', async () => {
  const state = sandboxUiState({ multi_agent: { scheduled_tasks: [record] } });
  await withSandboxApi(state, () => ({}), async () => {
    const { local_sandbox: sandbox } = state;
    const html = renderScheduledTasks(sandbox);
    for (const label of ['+ 新建定时任务', '星期五', '编辑', '一键补跑', '忽略', '运行历史', '桌面通知', '微信推送']) {
      assert.ok(html.includes(label), label);
    }
    await localSandboxActions['sandbox-scheduled-task-editor'](null, { dataset: { taskId: record.task_id } });
    const editor = renderScheduledTasks(sandbox);
    assert.match(editor, /name="schedule_kind"/);
    assert.match(editor, /name="notify_desktop" checked/);
    assert.match(editor, /&lt;脚本&gt;复盘/);
    assert.match(editor, /data-task-action="update"/);
    const home = renderHomeConversationPanel(state);
    for (const label of ['体检沙盒持仓', '平安热股与主力资金', '研报与公告深读', '以损定仓测算', '创建早盘定时任务']) {
      assert.ok(home.includes(label), label);
    }
    resetLocalSandboxUiState();
  });
});

test('missed controls send the exact task identifier and action', async () => {
  const state = sandboxUiState({ multi_agent: { scheduled_tasks: [record] } });
  await withSandboxApi(state, (_path, body) => ({ kind: 'SCHEDULED_TASK', action: body.action }), async writes => {
    for (const action of ['catch_up', 'dismiss_missed']) {
      const result = await localSandboxActions['sandbox-scheduled-task'](null, {
        dataset: { taskId: record.task_id, taskAction: action },
      });
      assert.equal(result.action, action);
    }
    assert.deepEqual(writes.map(row => row.body), [
      { action: 'catch_up', task_id: record.task_id },
      { action: 'dismiss_missed', task_id: record.task_id },
    ]);
    resetLocalSandboxUiState();
  });
});

test('stream bridges split UTF-8 and SSE frames with CSRF and the original command identity', async () => {
  const before = globalThis.fetch;
  const payload = { thread_id: 'thread-one', command_key: 'same-command', message: '研判持仓' };
  const final = { kind: 'AGENT', summary: '已核验结论', thread_id: payload.thread_id, command_key: payload.command_key };
  const frames = [
    ':heartbeat\n\n',
    'event: tool_start\r\ndata: ' + JSON.stringify({ type: 'tool_start', tool: 'quotes', label: '持仓行情' }) + '\r\n\r\n',
    'event: final\ndata: ' + JSON.stringify({ type: 'final', result: final }) + '\n\n',
  ].join('');
  const bytes = new TextEncoder().encode(frames);
  globalThis.fetch = async (path, options) => {
    assert.equal(path, '/api/local-sandbox/chat/stream');
    assert.equal(options.headers['X-AQN-CSRF'], 'test-csrf');
    assert.deepEqual(JSON.parse(options.body), payload);
    return new Response(new ReadableStream({
      start(controller) {
        for (let index = 0; index < bytes.length; index++) controller.enqueue(bytes.subarray(index, index + 1));
        controller.close();
      },
    }), { headers: { 'Content-Type': 'text/event-stream; charset=utf-8' } });
  };
  try {
    const events = [];
    assert.deepEqual(await streamHomeSandboxChat(payload, { onEvent: event => events.push(event) }), final);
    assert.deepEqual(events.map(event => event.type), ['tool_start', 'final']);
    assert.equal(events[0].label, '持仓行情');
  } finally {
    globalThis.fetch = before;
  }
});

test('aborting a running stream closes the reader without returning a result', async () => {
  const before = globalThis.fetch;
  const run = new AbortController();
  let abandoned = false;
  globalThis.fetch = async (_path, { signal }) => new Response(new ReadableStream({
    start(controller) {
      signal.addEventListener('abort', () => {
        abandoned = true;
        controller.error(signal.reason);
      }, { once: true });
      controller.enqueue(new TextEncoder().encode('data: {"type":"synthesis_start"}\n\n'));
    },
  }), { headers: { 'Content-Type': 'text/event-stream' } });
  try {
    const result = await streamHomeSandboxChat({}, { signal: run.signal, onEvent: () => run.abort() });
    assert.equal(result, null);
    assert.equal(abandoned, true);
  } finally {
    globalThis.fetch = before;
  }
});
