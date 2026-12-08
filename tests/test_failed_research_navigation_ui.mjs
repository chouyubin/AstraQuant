import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { failedResearchReference, hasFailedResearchOutcome, renderAllMarketResearchOutcome } from '../src/aq_next/static/js/views/research-outcome.js';
import { renderTeam } from '../src/aq_next/static/js/views/team.js';

globalThis.window = { dispatchEvent() {} };
const state = {
  account_setup: { account: { account_id: 'account-a' } }, strategy_workspace: {},
  account_configuration: { configuration: { universe_mode: 'WATCHLIST', research_mode: 'DIRECT' } },
  scheduler: { team_reference_validation: { status: 'UNVERIFIED' }, last_task: {
    task_key: 'task-original', status: 'FAILED', outcome: {
      status: 'FAILED', code: 'TEAM_RUNTIME_RESEARCH_FAILED', runner_reason: 'TEAM_ROLE_CAPACITY_UNAVAILABLE',
      task_id: 'task-original', team_run_id: 'TEAMRUN2-' + 'a'.repeat(24), team_binding_hash: 'b'.repeat(64),
      snapshot_id: 'snapshot-original:' + 'c'.repeat(64), snapshot_hash: 'c'.repeat(64), team_run_status: 'BLOCKED',
      result_id: 'STALE_RESULT', automatic_acceptance: 'COMPLETED',
      intent_summaries: [{ action: 'BUY', instrument_id: 'STALE_BUY', rationale: 'STALE_RATIONALE' }],
      automatic_acceptances: [{ instrument_id: 'STALE_BUY', status: 'ACCEPTED' }],
    },
  } },
};
let html = renderAllMarketResearchOutcome(state);
assert.equal(hasFailedResearchOutcome(state), true);
assert.match(html, /TEAM_ROLE_CAPACITY_UNAVAILABLE/);
assert.match(html, /原团队状态：已阻断（BLOCKED）/);
assert.match(html, /未核验（UNVERIFIED）/);
assert.match(html, /data-act="archive-locate-team-run"/);
assert.match(html, /data-team-snapshot-id="snapshot-original:/);
assert.doesNotMatch(html, /STALE_RESULT|STALE_BUY|STALE_RATIONALE|自动接受处理完成/);
assert.match(renderTeam(state), /最近研究失败记录/);
assert.doesNotMatch(renderTeam(state), /STALE_BUY|STALE_RESULT/);
for (const key of ['team_run_id', 'team_binding_hash', 'snapshot_id', 'snapshot_hash', 'runner_reason', 'task_id']) {
  const missing = structuredClone(state);
  delete missing.scheduler.last_task.outcome[key];
  assert.equal(failedResearchReference(missing), null, key);
  assert.doesNotMatch(renderAllMarketResearchOutcome(missing), /data-act="archive-locate-team-run"/, key);
}
const wrongTask = structuredClone(state);
wrongTask.scheduler.last_task.outcome.task_id = 'another-task';
assert.equal(failedResearchReference(wrongTask), null);
const staleSuccess = structuredClone(state);
staleSuccess.scheduler.last_task.outcome.status = 'COMPLETED';
assert.equal(hasFailedResearchOutcome(staleSuccess), true);
assert.doesNotMatch(renderAllMarketResearchOutcome(staleSuccess), /STALE_BUY|STALE_RESULT|data-act="archive-locate/);
const blocked = structuredClone(state);
blocked.scheduler.last_task.status = 'BLOCKED';
blocked.scheduler.last_task.outcome.status = 'BLOCKED';
assert.equal(hasFailedResearchOutcome(blocked), true);
assert.doesNotMatch(renderAllMarketResearchOutcome(blocked), /STALE_BUY/);
const escaped = structuredClone(state);
escaped.scheduler.last_task.outcome.snapshot_id = '<img src=x onerror=bad>';
assert.doesNotMatch(renderAllMarketResearchOutcome(escaped), /<img/);

// Actual two team renderers must not present stale intents from failed runs.
class Element { constructor() { this.children = []; this.dataset = {}; this.textContent = ''; }
  append(...nodes) { this.children.push(...nodes); } replaceChildren(...nodes) { this.children = nodes; } }
const teamContext = { document: { createElement: () => new Element() } };
const teamSource = fs.readFileSync(new URL('../src/aq_next/static/js/team-view.js', import.meta.url), 'utf8');
vm.runInNewContext(teamSource.replace(/^export /gm, '') + '\nglobalThis.render=renderResearchTeam;', teamContext);
const text = node => [node.textContent, ...node.children.map(text)].join(' ');
for (const status of ['FAILED', 'BLOCKED']) {
  const current = { account_setup: state.account_setup, research_team: { roles: [], roles_latest: [], latest_run: {
    status, completed_at: '2026-10-31T12:00:00+08:00', task_id: 'task-original',
    intent_actions: [{ action: 'BUY', instrument_id: 'STALE_BUY' }], limitations: ['SOURCE_UNKNOWN'],
  } } };
  const host = new Element();
  teamContext.render(current, host);
  assert.match(text(host), /失败或被阻断/);
  assert.match(text(host), /记录结束/);
  assert.doesNotMatch(text(host), /STALE_BUY|动作 BUY/);
  assert.doesNotMatch(renderTeam(current), /STALE_BUY/);
}

// Exercise original page delegated listener with controlled asynchronous archive action.
const page = fs.readFileSync(new URL('../src/aq_next/static/js/pages/research.js', import.meta.url), 'utf8');
const actionSource = page.slice(page.indexOf('let archiveLocateInFlight = false;'), page.indexOf("\n$('research-task').value"));
let current = state, change, click;
const notices = [], requests = [];
let scrolls = 0;
const resultsHost = { contains: () => true, addEventListener: (_event, handler) => { click = handler; } };
const context = { JSON, Object, getWorkbench: () => current, failedResearchReference,
  researchArchiveAccountId: value => value?.account_setup?.account?.account_id || '',
  store: { subscribe: handler => { change = handler; } }, $: () => resultsHost,
  notice: (...args) => notices.push(args), archiveHost: { scrollIntoView() { scrolls += 1; } },
  archiveActions: { 'archive-locate-team-run': () => new Promise((resolve, reject) => requests.push({ resolve, reject })) },
};
vm.runInNewContext(actionSource, context);
const attributes = { 'data-account-id': 'accountId', 'data-team-run-id': 'runId', 'data-team-task-id': 'taskId',
  'data-team-binding-hash': 'bindingHash', 'data-team-snapshot-id': 'snapshotId', 'data-team-snapshot-hash': 'snapshotHash',
  'data-team-run-status': 'status', 'data-team-error-code': 'errorCode' };
function button() { const ref = failedResearchReference(current); return { disabled: false, isConnected: true,
  getAttribute: name => ref?.[attributes[name]], }; }
const press = trigger => click({ target: { closest: () => trigger } });
function publish(next) { current = next; change({ workbench: current }); }
const first = button(), pending = press(first);
assert.equal(requests.length, 1);
await press(button()); assert.equal(requests.length, 1, 'single in-flight current request');
const other = structuredClone(state); other.account_setup.account.account_id = 'account-b';
publish(other); publish(state);
const second = button(), pending2 = press(second);
assert.equal(requests.length, 2, 'new account epoch may locate without waiting for old I/O');
requests[0].reject(new Error('STALE_FAILURE')); await pending;
assert.equal(notices.length, 0, 'A-B-A old failure does not notify');
await press(button()); assert.equal(requests.length, 2, 'old finally cannot unlock new request');
requests[1].resolve(); await pending2; assert.equal(scrolls, 1);
const third = button(), pending3 = press(third);
const changedTask = structuredClone(state); changedTask.scheduler.last_task.task_key = 'new-task';
publish(changedTask); requests[2].resolve(); await pending3;
assert.equal(scrolls, 1, 'changed task cannot scroll stale record into view');
publish(state);
const wrongButton = button(); const original = wrongButton.getAttribute;
wrongButton.getAttribute = name => name === 'data-team-snapshot-hash' ? 'd'.repeat(64) : original(name);
await press(wrongButton);
assert.equal(requests.length, 3, 'mismatched snapshot cannot start lookup');
assert.equal(notices.length, 1);
console.log('PASS: failed research original identities, stale-intent suppression, both team renderers, and page account/task epoch isolation');
