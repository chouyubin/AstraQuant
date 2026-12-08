import assert from 'node:assert/strict';
import test from 'node:test';
import { mountHomeMemory } from '../src/aq_next/static/js/home-memory.js';

class Element {
  constructor() { this.nodes = new Map(); this.handlers = {}; this.elements = {}; }
  querySelector(key) {
    if (!this.nodes.has(key)) this.nodes.set(key, new Element());
    return this.nodes.get(key);
  }
  addEventListener(type, handler) { this.handlers[type] = handler; }
  fire(type) { return this.handlers[type]?.({ preventDefault() {} }); }
  replaceChildren() { this.nodes.clear(); }
}

function makeRoot() {
  const root = new Element();
  root.querySelector('details').open = true;
  root.querySelector('[data-memory-summary]').elements.summary = {};
  for (const key of ['display_mode', 'answer_style', 'focus_dimensions']) {
    const form = root.querySelector('[data-memory-preference="' + key + '"]');
    for (const name of ['value', 'market', 'fundamentals', 'news', 'strategy', 'risk_analysis']) form.elements[name] = {};
  }
  return root;
}

test('memory uses the latest verified anchor and revision, and only writes explicit allowed preferences', async () => {
  const threadId = 'HOME-THREAD-' + 'a'.repeat(32);
  const root = makeRoot();
  let summary = { thread_id: threadId, through_message_id: 'm-1', summary: '旧摘要', revision: 1 };
  let items = [{ message_id: 'm-2' }, { message_id: 'm-3' }];
  const calls = [];
  const call = async (action, payload) => {
    calls.push({ action, payload });
    if (action === 'home_thread_memory_read') return { summary, items, has_more: false };
    if (action === 'home_thread_summary_save') {
      summary = { thread_id: threadId, through_message_id: payload.through_message_id, summary: payload.summary, revision: 2 };
      return { summary };
    }
    if (action === 'home_thread_summary_delete') { summary = null; return { deleted: true }; }
    if (action === 'home_account_preferences_read') return { items: [{ key: 'display_mode', value: 'compact' }] };
    if (action === 'home_account_preference_save') return { preference: payload };
    if (action === 'home_account_preference_delete') return { deleted: true };
    throw new Error('UNEXPECTED_ACTION');
  };
  const dispose = mountHomeMemory(root, { threadId, call });
  try {
    assert.equal(calls.length, 0);
    await root.querySelector('details').fire('toggle');
    const form = root.querySelector('[data-memory-summary]');
    assert.equal(form.elements.summary.value, '旧摘要');
    assert.equal(form.elements.summary.disabled, false);
    form.elements.summary.value = ' 新摘要 ';
    await root.querySelector('[data-memory-refresh]').fire('click');
    assert.equal(form.elements.summary.value, ' 新摘要 ');
    assert.match(root.querySelector('[data-summary-status]').textContent, /未保存的草稿仍在表单中/);
    await form.fire('submit');
    assert.deepEqual(calls.at(-1), { action: 'home_thread_summary_save',
      payload: { thread_id: threadId, through_message_id: 'm-3', summary: '新摘要', expected_revision: 1 } });
    await root.querySelector('[data-summary-delete]').fire('click');
    assert.deepEqual(calls.at(-2), { action: 'home_thread_summary_delete', payload: { thread_id: threadId, expected_revision: 2 } });
    assert.match(root.querySelector('[data-summary-status]').textContent, /原会话消息未更改/);
    const display = root.querySelector('[data-memory-preference="display_mode"]');
    assert.match(display.querySelector('[data-memory-saved]').textContent, /紧凑/);
    await display.querySelector('[data-preference-delete]').fire('click');
    assert.deepEqual(calls.at(-1), { action: 'home_account_preference_delete', payload: { key: 'display_mode' } });
    const focus = root.querySelector('[data-memory-preference="focus_dimensions"]');
    focus.elements.market.checked = true;
    focus.elements.risk_analysis.checked = true;
    assert.notEqual(calls.at(-1).action, 'home_account_preference_save');
    await focus.fire('submit');
    assert.deepEqual(calls.at(-1), { action: 'home_account_preference_save', payload: {
      key: 'focus_dimensions', value: ['market', 'risk_analysis'],
    } });
    items = [{ session_id: 'foreign-thread', message_id: 'foreign-message' }];
    await root.querySelector('[data-memory-refresh]').fire('click');
    assert.equal(form.elements.summary.disabled, true);
    assert.match(root.querySelector('[data-summary-status]').textContent, /没有可核对的消息/);
    form.elements.summary.value = '不可保存';
    const count = calls.length;
    await form.fire('submit');
    assert.equal(calls.length, count);
  } finally { dispose(); }

  const legacy = makeRoot();
  const disposeLegacy = mountHomeMemory(legacy, { threadId: 'default', readOnly: true, call });
  try {
    const count = calls.length;
    await legacy.querySelector('details').fire('toggle');
    assert.deepEqual(calls.slice(count), [{ action: 'home_account_preferences_read', payload: {} }]);
    assert.equal(legacy.querySelector('[data-memory-summary]').elements.summary.disabled, true);
    assert.match(legacy.querySelector('[data-summary-status]').textContent, /旧会话只读/);
  } finally { disposeLegacy(); }
});
