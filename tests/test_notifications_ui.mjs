import assert from 'node:assert/strict';
import { test } from 'node:test';

class Element {
  constructor() {
    this.children = [];
    this.listeners = new Map();
    this.dataset = {};
    this.style = {};
    this.className = '';
    this.disabled = false;
    this.hidden = false;
    this.value = '';
    this.attributes = {};
    this._textContent = '';
  }

  set textContent(value) {
    this._textContent = String(value ?? '');
    this.children = [];
  }

  get textContent() {
    return this._textContent + this.children.map((child) => child.textContent || '').join('');
  }

  append(...children) {
    this.children.push(...children);
  }

  replaceChildren(...children) {
    this.children = [...children];
    this._textContent = '';
  }

  addEventListener(type, listener) {
    const listeners = this.listeners.get(type) || [];
    listeners.push(listener);
    this.listeners.set(type, listeners);
  }

  setAttribute(name, value) {
    this.attributes[name] = String(value);
  }
}

function findDescendant(root, predicate) {
  if (predicate(root)) return root;
  for (const child of root.children || []) {
    const match = findDescendant(child, predicate);
    if (match) return match;
  }
  return null;
}

const item = ({ id, sequence, title, read = false, eventType = 'ERROR_RECOVERABLE' }) => ({
  notification_id: id,
  sequence,
  kind: 'IMPORTANT',
  importance: 'HIGH',
  title,
  message: `${title} message`,
  created_at: '2026-10-19T09:00:00+00:00',
  read,
  source_events: [{ generation: 'g-1', event_id: sequence, type: eventType }],
  source_completeness: 'COMPLETE',
  windows_delivery: 'SUPPRESSED',
  windows_error: null,
});

let caseCounter = 0;

async function startUi({ hostStatus, hostStatusError = false }) {
  const ids = [
    'notification-center', 'notifications-status', 'notifications-count', 'notifications-refresh',
    'notifications-list', 'notifications-page', 'notifications-prev', 'notifications-next',
    'notifications-mark-page-read', 'notifications-new-items', 'notifications-new-items-text',
    'notifications-view-latest', 'notifications-config-form', 'notifications-summary-interval',
    'notifications-config-status', 'notifications-config-save', 'notifications-health-status',
    'notifications-history-summary', 'notifications-source-list',
  ];
  const elements = new Map(ids.map((id) => [id, new Element()]));
  const listeners = new Map();
  const calls = [];
  let listCall = 0;
  const olderItem = item({
    id: `risk-${'b'.repeat(40)}`,
    sequence: 1,
    title: 'Archived notification',
    eventType: 'TEAM_RECOVERY_ATTEMPT_FAILED',
  });
  const archivedApproval = item({
    id: `risk-${'c'.repeat(40)}`,
    sequence: 2,
    title: 'Archived approval',
    eventType: 'RISK_POLICY_APPROVAL_PENDING',
  });
  const currentItem = item({
    id: `risk-${'a'.repeat(40)}`,
    sequence: 3,
    title: 'Current notification',
  });

  globalThis.document = {
    hidden: false,
    visibilityState: 'visible',
    getElementById: (id) => elements.get(id) || null,
    createElement: () => new Element(),
    addEventListener(type, listener) {
      const entries = listeners.get(type) || [];
      entries.push(listener);
      listeners.set(type, entries);
    },
  };
  globalThis.window = {
    __AQN_TOKEN: 'test-token',
    addEventListener(type, listener) {
      const entries = listeners.get(`window:${type}`) || [];
      entries.push(listener);
      listeners.set(`window:${type}`, entries);
    },
  };
  globalThis.fetch = async (url, init = {}) => {
    calls.push({ url, method: init.method || 'GET', body: init.body ? JSON.parse(init.body) : null });
    if (url === '/api/host-preferences' && hostStatusError) {
      return { ok: false, status: 503, json: async () => ({ code: 'PAPER_HOST_PREFERENCES_UNAVAILABLE' }) };
    }
    if (url === '/api/host-preferences') {
      return { ok: true, status: 200, json: async () => hostStatus };
    }
    if (url === '/api/notifications/config') {
      return { ok: true, status: 200, json: async () => ({ account_id: 'account-test', digest_interval_minutes: 15 }) };
    }
    if (url === '/api/notifications/list') {
      const request = JSON.parse(init.body);
      listCall += 1;
      return {
        ok: true,
        status: 200,
        json: async () => request.cursor === null
          ? { account_id: 'account-test', items: [currentItem], next_cursor: '3' }
          : { account_id: 'account-test', items: [archivedApproval, olderItem], next_cursor: null },
      };
    }
    if (url === '/api/notifications/ack') {
      const request = JSON.parse(init.body);
      return {
        ok: true,
        status: 200,
        json: async () => ({
          account_id: 'account-test',
          acknowledged: request.notification_ids,
          acknowledged_count: request.notification_ids.length,
        }),
      };
    }
    throw new Error(`Unexpected request: ${url}`);
  };

  const moduleUrl = new URL('../src/aq_next/static/js/notifications.js', import.meta.url);
  moduleUrl.searchParams.set('case', String(++caseCounter));
  const notifications = await import(moduleUrl.href);
  notifications.setNotificationAccount('account-test');
  for (let index = 0; index < 4; index += 1) await new Promise((resolve) => setImmediate(resolve));

  return { elements, calls, listeners, notifications, olderItem, listCall: () => listCall };
}

test('notification home shows source availability and honest hot-window/archive history bounds', async () => {
  const original = {
    document: globalThis.document,
    window: globalThis.window,
    fetch: globalThis.fetch,
  };
  try {
    const ready = await startUi({
      hostStatus: {
        notification_center: {
          state: 'READY', item_count: 20, unread_count: 7,
          archived_item_count: 103, history_gap_count: 2,
        },
        notification_stream: { state: 'READY', error: null },
        notification_sources: {
          strategy_optimization: { state: 'READY', error: null, updated_at: '2026-10-19T09:00:00+00:00', new_notifications: 0 },
          risk_policy: { state: 'UNAVAILABLE', error: 'RISK_POLICY_STORE_NOT_ASSEMBLED', updated_at: '2026-10-19T09:00:00+00:00' },
          team_recovery: { state: 'ERROR', error: 'TEAM_RECOVERY_SCHEDULER_NOT_READY', updated_at: '2026-10-19T09:00:00+00:00' },
        },
      },
    });

    const health = ready.elements.get('notifications-history-summary').textContent;
    const sources = ready.elements.get('notifications-source-list').textContent;
    assert.match(health, /热窗条目 20/);
    assert.match(health, /热窗未读 7/);
    assert.match(health, /已归档 103/);
    assert.match(health, /历史缺口 2/);
    assert.match(sources, /风险与非阻断故障事件流可用/);
    assert.match(sources, /策略优化审批来源可用/);
    assert.match(sources, /风险策略审批来源不可用/);
    assert.match(sources, /团队恢复来源读取错误/);
    assert.match(ready.elements.get('notifications-list').textContent, /非阻断故障/);

    ready.notifications.refreshNotificationsOnWorkbenchRefresh();
    ready.notifications.refreshNotificationsOnWorkbenchRefresh();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(ready.listCall(), 1, 'the shared 15 second workbench refresh must not create another immediate list poll');
    assert.equal(ready.calls.filter((call) => call.url === '/api/host-preferences').length, 1);

    const listRequest = ready.calls.find((call) => call.url === '/api/notifications/list');
    assert.deepEqual(listRequest.body, { limit: 20, cursor: null });
    assert.equal(Object.hasOwn(listRequest.body, 'account_id'), false);

    await ready.elements.get('notifications-next').listeners.get('click')[0]();
    await new Promise((resolve) => setImmediate(resolve));
    const listRequests = ready.calls.filter((call) => call.url === '/api/notifications/list');
    assert.deepEqual(listRequests[1].body, { limit: 20, cursor: '3' });
    assert.match(ready.elements.get('notifications-list').textContent, /Archived notification/);
    assert.match(ready.elements.get('notifications-list').textContent, /待批准/);
    assert.match(ready.elements.get('notifications-list').textContent, /团队恢复/);

    const unreadButton = findDescendant(
      ready.elements.get('notifications-list'),
      (node) => node.textContent === '标为已读' && node.listeners.has('click'),
    );
    assert.ok(unreadButton, 'older cursor pages remain acknowledgeable');
    await unreadButton.listeners.get('click')[0]();
    await new Promise((resolve) => setImmediate(resolve));
    const ackRequest = ready.calls.find((call) => call.url === '/api/notifications/ack');
    assert.deepEqual(ackRequest.body, { notification_ids: [`risk-${'c'.repeat(40)}`] });
    assert.equal(Object.hasOwn(ackRequest.body, 'account_id'), false);
    assert.match(ready.elements.get('notifications-list').textContent, /已读/);

    const legacy = await startUi({
      hostStatus: {
        notification_center: { state: 'READY', item_count: 0, unread_count: 0, archived_item_count: 0 },
        notification_stream: { state: 'READY', error: null },
        notification_sources: {},
      },
    });
    const legacySummary = legacy.elements.get('notifications-history-summary').textContent;
    assert.match(legacySummary, /历史缺口 旧版本未提供（未知）/);
    assert.doesNotMatch(legacySummary, /历史缺口 0/);
    assert.match(legacySummary, /热窗未读 0/);

    const starting = await startUi({
      hostStatus: {
        notification_center: {
          state: 'STARTING', item_count: 0, unread_count: 0,
          archived_item_count: 0, history_gap_count: 0,
        },
        notification_sources: {},
      },
    });
    const startingSummary = starting.elements.get('notifications-history-summary').textContent;
    assert.match(startingSummary, /热窗未读 当前不可读取（未知）/);
    assert.doesNotMatch(startingSummary, /热窗未读 0|已归档 0|历史缺口 0/);

    const failed = await startUi({ hostStatus: null, hostStatusError: true });
    assert.match(failed.elements.get('notifications-health-status').textContent, /读取失败/);
    assert.match(failed.elements.get('notifications-history-summary').textContent, /未知/);
    assert.match(failed.elements.get('notifications-list').textContent, /Current notification/);
  } finally {
    if (original.document === undefined) delete globalThis.document;
    else globalThis.document = original.document;
    if (original.window === undefined) delete globalThis.window;
    else globalThis.window = original.window;
    if (original.fetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = original.fetch;
  }
});
