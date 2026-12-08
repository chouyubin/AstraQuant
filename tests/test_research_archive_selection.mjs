import assert from 'node:assert/strict';
import test from 'node:test';

globalThis.window = { __AQN_TOKEN: 'CONTROLLED_CSRF', dispatchEvent() {} };
const view = await import('../src/aq_next/static/js/research-archives.js');
const attrs = {
  'data-account-id': 'account-a', 'data-team-run-id': 'original-run',
  'data-team-task-id': 'original-task', 'data-team-binding-hash': 'a'.repeat(64),
  'data-team-snapshot-id': 'snapshot:content', 'data-team-snapshot-hash': 'b'.repeat(64),
};
const trigger = values => ({ getAttribute: key => ({ ...attrs, ...values })[key] ?? null });
const selected = (changes = {}) => ({
  trace_scope: 'SELECTED_TEAM_RUN', requested_team_run_id: 'original-run', selected_team_run_status: 'FOUND',
  verification_status: 'UNVERIFIED', execution_authority: false,
  selected_team_run: { run_id: 'original-run', task_id: 'original-task', team_binding_hash: 'a'.repeat(64),
    snapshot_ref: 'snapshot:content', snapshot_hash: 'b'.repeat(64), account_id: 'account-a',
    status: 'BLOCKED', error: 'TEAM_ROLE_CAPACITY_UNAVAILABLE' },
  trace: [{ role_id: 'market_analyst', status: 'FAILED', source_kind: 'TEAM', content: '<original-only>', evidence: { cost: null } }],
  ...changes,
});
let calls;
function reset(responder) {
  view.setResearchArchiveAccountId(''); view.setResearchArchiveAccountId('account-a');
  calls = [];
  globalThis.fetch = async (path, options) => {
    calls.push({ path, body: JSON.parse(options.body) });
    return { ok: true, json: async () => responder(calls.at(-1)) };
  };
}
const locate = values => view.archiveActions['archive-locate-team-run'](null, trigger(values));

test('exact lookup reads one original route, preserves failure/unknown and exports selected response', async () => {
  const body = selected(); reset(() => body);
  await locate();
  assert.deepEqual(calls, [{ path: '/api/workbench/research_archives', body: { team_run_id: 'original-run', archive_query: '' } }]);
  const html = view.renderArchiveView();
  assert.match(html, /指定团队运行/); assert.match(html, /BLOCKED/); assert.match(html, /UNVERIFIED/);
  assert.match(html, /&lt;original-only&gt;/); assert.doesNotMatch(html, /<original-only>/);
  assert.doesNotMatch(html, /data-act="archive-save"/);
  let blob, filename, clicked = false;
  const create = URL.createObjectURL, timeout = globalThis.setTimeout;
  URL.createObjectURL = value => { blob = value; return 'blob:controlled'; };
  globalThis.setTimeout = () => 0;
  globalThis.document = { createElement: () => ({ set download(value) { filename = value; }, click() { clicked = true; }, remove() {} }), body: { append() {} } };
  try { view.archiveActions['archive-page-export'](); }
  finally { URL.createObjectURL = create; globalThis.setTimeout = timeout; }
  assert.equal(clicked, true); assert.match(filename, /selected-team-run/);
  assert.deepEqual(JSON.parse(await blob.text()), body);
});

test('missing selected run never displays latest or offers saving a substitute', async () => {
  reset(() => ({ trace: [{ role_id: 'latest', content: 'unrelated-latest' }], latest_team_run: { status: 'COMPLETED' }, source_candidates: [], archives: [] }));
  await view.refreshArchiveView();
  globalThis.fetch = async () => ({ ok: true, json: async () => selected({ selected_team_run_status: 'MISSING', selected_team_run: null, trace: [] }) });
  await locate();
  const html = view.renderArchiveView();
  assert.match(html, /MISSING/); assert.doesNotMatch(html, /unrelated-latest|data-act="archive-save"/);
});

test('all original identity mismatches reject response rather than show supplied trace', async () => {
  for (const key of ['run_id', 'task_id', 'team_binding_hash', 'account_id', 'snapshot_ref', 'snapshot_hash']) {
    const body = selected(); body.selected_team_run[key] = 'different'; reset(() => body);
    await assert.rejects(locate(), /绑定不一致/);
    assert.doesNotMatch(view.renderArchiveView(), /original-only/);
  }
});

test('malformed or invented missing record trace is refused', async () => {
  for (const body of [selected({ requested_team_run_id: 'other' }), selected({ execution_authority: true }), selected({ verification_status: 'VERIFIED' }), selected({ selected_team_run_status: 'MISSING', selected_team_run: null })]) {
    reset(() => body); await assert.rejects(locate()); assert.doesNotMatch(view.renderArchiveView(), /original-only/);
  }
});

for (const failure of [false, true]) {
  test(`account A-B-A drops late ${failure ? 'failure' : 'response'} without stale notice`, async () => {
    let resolve, reject;
    reset(() => new Promise((a, b) => { resolve = a; reject = b; }));
    const request = locate(); await Promise.resolve(); await Promise.resolve();
    view.setResearchArchiveAccountId('account-b'); view.setResearchArchiveAccountId('account-a');
    if (failure) reject(new Error('late-error')); else resolve(selected());
    await request;
    assert.doesNotMatch(view.renderArchiveView(), /original-only|late-error|指定团队运行/);
  });
}

test('later selection and explicit catalogue refresh supersede pending selected lookup', async () => {
  let resolve;
  reset(() => new Promise(done => { resolve = done; }));
  const pending = locate(); await Promise.resolve(); await Promise.resolve();
  globalThis.fetch = async () => ({ ok: true, json: async () => ({ trace: [], source_candidates: [], archives: [] }) });
  await view.refreshArchiveView(); resolve(selected()); await pending;
  assert.doesNotMatch(view.renderArchiveView(), /original-only|指定团队运行/);
});

test('wrong-account and incomplete trigger do not read any source', async () => {
  reset(() => selected());
  await assert.rejects(locate({ 'data-account-id': 'other' }));
  await assert.rejects(locate({ 'data-team-snapshot-id': '' }));
  assert.equal(calls.length, 0);
});


test('a second run selection supersedes an earlier pending lookup and forbids stale save', async () => {
  let resolve;
  reset(() => new Promise(done => { resolve = done; }));
  const old = locate(); await Promise.resolve(); await Promise.resolve();
  const next = selected({ requested_team_run_id: 'second-run' });
  next.selected_team_run.run_id = 'second-run'; next.trace[0].content = 'second-only';
  globalThis.fetch = async () => ({ ok: true, json: async () => next });
  await locate({ 'data-team-run-id': 'second-run' });
  resolve(selected()); await old;
  assert.match(view.renderArchiveView(), /second-only/);
  assert.doesNotMatch(view.renderArchiveView(), /original-only/);
  await assert.rejects(view.archiveActions['archive-save']({ querySelector: () => ({ value: 'stale-digest' }) }), /明确选择/);
});
