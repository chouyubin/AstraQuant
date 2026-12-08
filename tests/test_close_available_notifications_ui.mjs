import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import vm from 'node:vm';

class Element {
  constructor(tag) { this.tag = tag; this.children = []; this.dataset = {}; this.style = {}; this.text = ''; }
  set textContent(value) { this.text = String(value); this.children = []; }
  get textContent() { return this.text + this.children.map((child) => child.textContent).join(''); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.text = ''; this.children = children; }
  setAttribute() {}
  addEventListener() {}
  set innerHTML(_) { throw new Error('Untrusted content must use textContent'); }
}

function descendants(node, tag) {
  return [...(node.tag === tag ? [node] : []), ...node.children.flatMap((child) => descendants(child, tag))];
}

function harness() {
  const nodes = new Map();
  let requests = 0;
  const context = vm.createContext({
    URLSearchParams,
    document: { getElementById: (id) => nodes.get(id) ?? null, createElement: (tag) => new Element(tag), hidden: false },
    window: { location: { search: '?account_id=account-a&note=a%26b&close_available_command_key=stale' } },
    get: () => { requests += 1; throw new Error('Rendering must not fetch'); },
    post: () => { requests += 1; throw new Error('Rendering must not submit'); },
  });
  const source = readFileSync(new URL('../src/aq_next/static/js/notifications.js', import.meta.url), 'utf8')
    .replace(/^import .*;\r?\n/m, '').replace(/^export /gm, '');
  vm.runInContext(source + `\ncurrentAccountId = 'account-a';
    globalThis.subject = {normalizeNotificationList, eventPresentation, renderNotification, renderNotificationHealth};`, context);
  return { context, nodes, subject: context.subject, requests: () => requests };
}

function item(status = 'PARTIAL', key = 'batch-exact') {
  return {
    notification_id: 'n1', sequence: 1, kind: 'IMPORTANT', importance: 'HIGH',
    title: '<img src=x onerror=alert(1)>', message: '已接受不等于成交；未知费用不按零处理。',
    created_at: '2026-10-26T01:00:00Z', read: true, source_completeness: 'COMPLETE',
    source_events: [{ type: 'CLOSE_AVAILABLE_' + status }], windows_delivery: 'SUPPRESSED', windows_error: null,
    close_available_locator: { account_id: 'account-a', session_id: 'session-a', sequence: 7, command_key: key },
  };
}

test('attention statuses render Chinese warning badges and use safe text without requests', () => {
  const h = harness();
  for (const [status, label, style] of [
    ['PARTIAL', '清仓部分提交', 'pill-warning'],
    ['RECOVERY_REQUIRED', '清仓结果待核对', 'pill-danger'],
    ['UNKNOWN', '清仓结果未知', 'pill-warning'],
  ]) {
    const row = h.subject.renderNotification(item(status));
    assert.ok(descendants(row, 'span').some((node) => node.textContent === label && node.className.includes(style)));
    assert.ok(row.textContent.includes('<img src=x onerror=alert(1)>'));
    assert.equal(descendants(row, 'img').length, 0);
    assert.equal(descendants(row, 'button').length, 0);
  }
  assert.equal(h.requests(), 0);
});

test('exact supported batch key survives encoded history link with current account query', () => {
  const h = harness();
  const key = '<script>&?批次/+"';
  const row = h.subject.renderNotification(item('PARTIAL', key));
  const links = descendants(row, 'a');
  assert.equal(links.length, 1);
  const url = new URL(links[0].href, 'https://local.invalid');
  assert.equal(url.pathname, '/history.html');
  assert.equal(url.hash, '#close-available-history');
  assert.equal(url.searchParams.get('account_id'), 'account-a');
  assert.equal(url.searchParams.get('note'), 'a&b');
  assert.equal(url.searchParams.get('close_available_command_key'), key);
  assert.equal(h.requests(), 0);
});

test('unknown missing key and legacy unsupported keys remain discoverable without unsafe detail links', () => {
  const h = harness();
  for (const key of [null, 'x'.repeat(300), 'legacy\n\u0000key', '   ', 'legacy\u007fkey']) {
    const entry = item('UNKNOWN', key);
    const parsed = h.subject.normalizeNotificationList({ account_id: 'account-a', items: [entry], next_cursor: null }, 'account-a', null);
    assert.equal(parsed.items[0].close_available_locator.command_key, key);
    const row = h.subject.renderNotification(parsed.items[0]);
    const url = new URL(descendants(row, 'a')[0].href, 'https://local.invalid');
    assert.equal(url.searchParams.has('close_available_command_key'), false);
    assert.equal(url.searchParams.get('account_id'), 'account-a');
    if (key !== null) assert.ok(row.textContent.includes('旧批次标识不受当前详情接口支持'));
  }
  assert.equal(h.requests(), 0);
});

test('locator account mismatch rejects the list and cannot produce a history link', () => {
  const h = harness();
  const entry = item();
  entry.close_available_locator.account_id = 'account-b';
  assert.throws(() => h.subject.normalizeNotificationList({ account_id: 'account-a', items: [entry], next_cursor: null }, 'account-a', null), /归属或标识/);
  assert.equal(descendants(h.subject.renderNotification(entry), 'a').length, 0);
  assert.equal(h.requests(), 0);
});

test('close batch worker health exposes unavailable reason without claiming success', () => {
  const h = harness();
  for (const id of ['notifications-health-status', 'notifications-history-summary', 'notifications-source-list']) h.nodes.set(id, new Element('div'));
  vm.runInContext(`hostStatusLoaded = true;
    hostStatus = { notification_sources: { close_available: { state: 'UNAVAILABLE', error: 'CURRENT_RESULT_UNAVAILABLE', worker_alive: true } } };`, h.context);
  h.subject.renderNotificationHealth();
  const rows = h.nodes.get('notifications-source-list').children;
  const row = rows.find((node) => node.textContent.includes('清仓批次待处理结果'));
  assert.ok(row.textContent.includes('CURRENT_RESULT_UNAVAILABLE'));
  assert.ok(row.textContent.includes('后台工作线程运行中'));
  assert.equal(descendants(row, 'span')[0].className, 'pill pill-warning');
  assert.equal(h.requests(), 0);
});
