import assert from 'node:assert/strict';
import { test } from 'node:test';

// Minimal browser globals let the production view render without a backend.
globalThis.window = { confirm: () => true, addEventListener() {}, dispatchEvent() {} };
globalThis.document = {
  activeElement: null,
  getElementById: () => null,
  createElement: () => ({}),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener() {},
  removeEventListener() {},
};
const storage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.sessionStorage = storage;
globalThis.localStorage = storage;

const { renderStrategy } = await import('../src/aq_next/static/js/views/strategy.js');
const { captureDraft, restoreDraft } = await import('../src/aq_next/static/js/terminal/draft.js');

function element(id, { value = '', open, scope = null, readOnly = false, preserve = false } = {}) {
  const attrs = preserve ? new Set(['data-draft-preserve']) : new Set();
  return {
    id,
    value,
    checked: false,
    readOnly,
    disabled: false,
    type: 'text',
    selectionStart: 0,
    selectionEnd: 0,
    open,
    tagName: open === undefined ? 'INPUT' : 'DETAILS',
    focused: false,
    closest: () => (scope === null ? null : { getAttribute: () => scope }),
    hasAttribute: name => attrs.has(name),
    focus() { this.focused = true; },
    setSelectionRange(start, end) { this.selectionStart = start; this.selectionEnd = end; },
  };
}

function rootOf(elements) {
  const map = new Map(elements.map(item => [item.id, item]));
  return {
    querySelector(selector) { return map.get(selector.slice(1)) ?? null; },
    querySelectorAll(selector) {
      const wantDetails = selector.includes('details');
      return [...map.values()].filter(item => (item.tagName === 'DETAILS') === wantDetails);
    },
  };
}

test('strategy editor renders a native, account-scoped disclosure around the editable controls', () => {
  const html = renderStrategy({
    account_setup: { account: { account_id: 'ACC-A' } },
    strategy_workspace: { strategy: { current: { title: '标题', content: '内容', version: 7 }, versions: [] } },
  });
  const start = html.indexOf('<details id="t-strategy-editor"');
  const end = html.indexOf('</details>', start);
  assert.ok(start >= 0 && end > start, 'editor disclosure is present');
  const block = html.slice(start, end);
  assert.match(block, /class="strategy-editor-collapse"/);
  assert.match(block, /data-draft-scope="ACC-A"/);
  assert.match(block, /<summary>编写与修改区域<\/summary>/);
  assert.match(block, /id="t-strategy-title"/);
  assert.match(block, /id="t-strategy-content"/);
  assert.match(block, /id="t-strategy-base"[^>]*data-draft-preserve/);
  assert.match(block, /data-act="save-strategy"/);
  assert.match(block, /data-act="load-strategy"/);
  assert.ok(html.indexOf('id="t-strategy-status"') > end, 'status remains visible outside the collapsed body');
});

test('legacy optimization stays collapsed while current typed candidate controls remain outside', () => {
  const html = renderStrategy({
    account_setup: { account: { account_id: 'UX2-CONTROLLED' } },
    strategy_workspace: { strategy: { current: { title: '保留草稿', version: 1 }, versions: [] } },
    executable_presets: {
      schema: 'AQN-PAPER-EXECUTABLE-PRESETS/1', account_id: 'UX2-CONTROLLED', versions: [],
      qualification: { state: 'NOT_READY' }, active_reference: null, pending_reference: null,
    },
  });
  const start = html.indexOf('<details id="legacy-optimization-tools"');
  assert.ok(start >= 0);
  const opening = html.slice(start, html.indexOf('>', start) + 1);
  assert.doesNotMatch(opening, /\sopen\b/);
  let depth = 0, end = -1;
  for (const match of html.slice(start).matchAll(/<details\b[^>]*>|<\/details>/g)) {
    depth += match[0].startsWith('</') ? -1 : 1;
    if (depth === 0) { end = start + match.index + match[0].length; break; }
  }
  assert.ok(end > start);
  const compatibility = html.slice(start, end);
  assert.match(compatibility, /旧版多区间回测与优化（兼容入口）/);
  assert.match(compatibility, /无需先做历史回测/);
  assert.match(compatibility, /data-act="optimization-status"/);
  assert.match(compatibility, /data-act="optimization-resume"/);
  assert.doesNotMatch(compatibility, /data-preset-stage="select"/);
  assert.match(html.slice(end), /data-preset-stage="select"/);
  assert.match(html.slice(end), /读取只读差异预览/);
  assert.match(html.slice(0, start), /保留草稿/);
  assert.match(html.slice(end), /data-preset-action="preview" disabled/);
  const unavailable = renderStrategy({ strategy_workspace: {} });
  assert.match(unavailable, /工作台尚未提供原 owner 的类型化预设投影/);
  assert.doesNotMatch(unavailable, /data-preset-action="preview"/);
});

test('collapse state and preserved draft fields survive repaint without crossing accounts', () => {
  const title = element('t-strategy-title', { value: '未保存标题', scope: 'ACC-A' });
  const base = element('t-strategy-base', { value: '7', scope: 'ACC-A', readOnly: true, preserve: true });
  const details = element('t-strategy-editor', { open: false, scope: 'ACC-A' });
  const draft = captureDraft(rootOf([title, base, details]), { activeElement: title });
  assert.equal(draft.disclosures.get('t-strategy-editor').open, false);
  assert.equal(draft.values.get('t-strategy-base').value, '7', 'readonly CAS basis is captured');

  const otherTitle = element('t-strategy-title', { value: 'B 账户标题', scope: 'ACC-B' });
  const otherBase = element('t-strategy-base', { value: '1', scope: 'ACC-B', readOnly: true, preserve: true });
  const otherDetails = element('t-strategy-editor', { open: true, scope: 'ACC-B' });
  restoreDraft(rootOf([otherTitle, otherBase, otherDetails]), draft, id => id);
  assert.equal(otherTitle.value, 'B 账户标题', 'no cross-account title draft');
  assert.equal(otherBase.value, '1', 'no cross-account CAS basis');
  assert.equal(otherDetails.open, true, 'no cross-account collapse state');

  const sameTitle = element('t-strategy-title', { value: '', scope: 'ACC-A' });
  const sameBase = element('t-strategy-base', { value: '0', scope: 'ACC-A', readOnly: true, preserve: true });
  const sameDetails = element('t-strategy-editor', { open: true, scope: 'ACC-A' });
  restoreDraft(rootOf([sameTitle, sameBase, sameDetails]), draft, id => id);
  assert.equal(sameDetails.open, false, 'same-account collapse state is restored');
  assert.equal(sameTitle.value, '未保存标题', 'same-account title draft is restored');
  assert.equal(sameBase.value, '7', 'same-account readonly basis is restored');
  assert.equal(sameTitle.focused, true, 'editing focus is restored');
});
