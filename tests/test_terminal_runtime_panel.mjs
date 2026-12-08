// Actual terminal shell + actual stores/classifier; a bounded DOM adapter only.
// This verifies repeated panel updates, not a browser or natural Paper run.
import assert from 'node:assert/strict';

class Node {
  constructor(html = '', attrs = {}) { this.innerHTML = html; this.attrs = { ...attrs }; }
  getAttribute(name) { return this.attrs[name] ?? null; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
}
function detailsFrom(html) {
  const summary = /<summary aria-label="([^"]*)">([\s\S]*?)<\/summary>/.exec(html);
  assert.ok(summary, 'real renderer must supply its accessible name');
  const body = /<div class="runtime-status-body">([\s\S]*)<\/div>\s*<\/details>/.exec(html);
  const node = new Node();
  node.open = /class="runtime-status" open/.test(html);
  node.summary = new Node(summary[2], { 'aria-label': summary[1] });
  node.body = new Node(body?.[1] || '');
  node.querySelector = (selector) => selector === 'summary' ? node.summary : selector === '.runtime-status-body' ? node.body : null;
  return node;
}
const panel = { details: null, querySelector() { return this.details; } };
Object.defineProperty(panel, 'innerHTML', { set(html) { this.details = detailsFrom(html); } });
let viewMounted = false;
const viewRoot = new Node();
viewRoot.replacements = 0;
viewRoot.querySelectorAll = () => [];
viewRoot.querySelector = () => null;
viewRoot.addEventListener = () => {};
Object.defineProperty(viewRoot, 'innerHTML', {
  get() { return this.markup || ''; },
  set(html) {
    // Replacing a focused subtree detaches links in a browser as well.
    if (document.activeElement?.owner === this) document.activeElement = null;
    this.markup = html;
    this.replacements += 1;
    this.modelLink = /href="\/settings\.html"/.test(html) ? Object.assign(new Node(), { owner: this }) : null;
  },
});
const intervals = [];
globalThis.setInterval = (fn) => { intervals.push(fn); return intervals.length; };
globalThis.localStorage = { getItem() { return null; }, setItem() {} };
globalThis.CSS = { escape: (value) => value };
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.document = {
  documentElement: new Node(), activeElement: null,
  visibilityState: 'visible', hidden: false,
  getElementById(id) { return id === 'runtime-status-panel' ? panel : id === 'view-root' && viewMounted ? viewRoot : null; },
  querySelector() { return null; }, querySelectorAll() { return []; },
  addEventListener() {},
  createElement(tag) {
    assert.equal(tag, 'template');
    return { set innerHTML(html) { this.content = detailsFrom(html); } };
  },
};
let state = {
  stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY',
  broker_enabled: false, live_enabled: false,
  runtime: null, scheduler: null, validation: null, resource_gaps: [],
  readiness: { model: false, data: false, clock: false, fill: false, policy: false },
  application: { status: 'NOT_READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  account_setup: { status: 'NOT_INITIALIZED', can_initialize: true, account: null },
  account_configuration: { status: 'UNCONFIGURED', configuration: null },
  account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
  snapshots: [], results: [], recovery_errors: [],
};
let activityFails = false;
let workbenchFails = false;
globalThis.fetch = async (url) => {
  if (url === '/api/runtime-activity') {
    if (activityFails) return { ok: false, status: 503, json: async () => ({ error: 'ACTIVITY_UNAVAILABLE' }) };
    return { ok: true, json: async () => ({ schema: 'AQN-RUNTIME-ACTIVITY/1', worker_running: false, application_open: false }) };
  }
  assert.equal(url, '/api/workbench');
  if (workbenchFails) return { ok: false, status: 503, json: async () => ({ error: 'WORKBENCH_UNAVAILABLE' }) };
  return { ok: true, json: async () => state };
};
await import('../src/aq_next/static/js/terminal.js');
await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
const repaint = intervals.find((fn) => fn.name === 'renderRuntimePanel');
assert.ok(repaint, 'actual shell must register its existing repaint cadence');
const { refresh, getError, getState } = await import('../src/aq_next/static/js/terminal/store.js');
const { refreshActivity } = await import('../src/aq_next/static/js/terminal/activity-store.js');

// Begin with a real read failure, then restore the actual store from its DTO.
activityFails = true;
await refreshActivity();
const retainedDetails = panel.details;
const retainedSummary = retainedDetails.summary;
retainedDetails.open = true;
document.activeElement = retainedSummary;
assert.match(retainedSummary.getAttribute('aria-label'), /连接中断/);
activityFails = false;
await refresh();
assert.equal(getError(), null, 'the real workbench validator must accept the bootstrap DTO');
assert.equal(getState(), state);
await refreshActivity();
repaint();
assert.match(retainedSummary.innerHTML, /启动未就绪/);
assert.match(retainedSummary.getAttribute('aria-label'), /启动未就绪/, 'accessible name must follow current visible status after initial connection failure');
assert.equal(panel.details, retainedDetails, 'polling retains the disclosure node');
assert.equal(panel.details.summary, retainedSummary, 'polling retains the focus target');
assert.equal(retainedDetails.open, true);
assert.equal(document.activeElement, retainedSummary);

state = { ...state, account_setup: { status: 'INITIALIZED', can_initialize: false,
  account: { account_id: 'owned-qa-account', initial_cash: '100000.00', cash: '100000.00',
    available_cash: '100000.00', realized_pnl: '0.00', version: 0, orders: {}, lots: [], new_enabled: false } } };
await refresh();
repaint();
assert.match(retainedSummary.innerHTML, /已暂停/);
assert.match(retainedSummary.getAttribute('aria-label'), /已暂停/);
activityFails = true;
await refreshActivity();
assert.match(retainedSummary.innerHTML, /连接中断/);
assert.match(retainedSummary.getAttribute('aria-label'), /连接中断/);
assert.equal(panel.details.summary, retainedSummary);
assert.equal(retainedDetails.open, true);
assert.equal(document.activeElement, retainedSummary);

// The real shell and home renderer must not detach an unchanged navigation
// link on a status poll. A changed DTO and a read-error recovery still repaint.
viewMounted = true;
const settleView = () => new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
await refresh(); await settleView();
const link = viewRoot.modelLink;
assert.ok(link, 'the actual bootstrap home renderer supplies its model-settings link');
document.activeElement = link;
const replacements = viewRoot.replacements;
await refresh(); await settleView();
assert.equal(viewRoot.replacements, replacements, 'unchanged authoritative display does not replace its mounted subtree');
assert.equal(viewRoot.modelLink, link);
assert.equal(document.activeElement, link, 'keyboard focus on an unchanged navigation link survives polling');

state = { ...state, account_setup: { ...state.account_setup, account: {
  ...state.account_setup.account, cash: '99900.00', available_cash: '99900.00', version: 1,
} } };
await refresh(); await settleView();
assert.ok(viewRoot.replacements > replacements, 'new authoritative display still replaces stale values');
assert.match(viewRoot.innerHTML, /99,900\.00/);
workbenchFails = true;
await refresh(); await settleView();
assert.match(viewRoot.innerHTML, /工作台状态不可用/);
workbenchFails = false;
await refresh(); await settleView();
assert.match(viewRoot.innerHTML, /99,900\.00/, 'read recovery restores the view even when its DTO matches the last successful one');
assert.doesNotMatch(viewRoot.innerHTML, /工作台状态不可用/);
console.log('terminal repeated panel names, unchanged display focus and read recovery contracts passed');
