import assert from 'node:assert/strict';
import test from 'node:test';
import { CloseAvailableArchiveQuery, closeAvailableArchiveReasonText } from '../src/aq_next/static/js/history-records.js';

const ACCOUNT = 'controlled-archive-account';
const REF = 'CAA-controlled-original-archive';
const SESSION = 'original-archived-session';
const DIGEST = 'a'.repeat(64);
const REASONS = ['ARCHIVE_SESSION_HEAD_UNANCHORED', 'ARCHIVE_JOBS_HISTORY_UNVERIFIED'];
const DIRECTORY = '/api/workbench/close_available_archives_page';
const PLANS = '/api/workbench/archived_close_available_results_page';
function archive(extra = {}) {
  return { archive_ref: REF, archive_name: 'session.reassembly-original.sqlite', account_id: ACCOUNT,
    session_id: SESSION, read_only: true, plan_readable: true, verification_status: 'UNVERIFIED',
    verification_reasons: [...REASONS], error_code: null, ...extra };
}
function directory(extra = {}) {
  return { schema: 'AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1', account_id: ACCOUNT, read_only: true,
    source: 'REASSEMBLY_SESSION_ARCHIVES', discovery_scope: 'IDENTITY_PINNED_DIRECTORY_SCAN',
    scan_phase: 'COMPLETE', readiness: 'READY', discovery_issues: [], items: [archive()], next_cursor: null,
    limit: 20, scanned_count: 1, scan_limit: 256, locator_ttl_seconds: 120, ...extra };
}
function item(extra = {}) {
  return { sequence: 499, command_key: 'original-command', record_status: 'VALID', status: 'UNKNOWN',
    completion_state: null, current_result_available: false, ledger_version: null, requires_new_preview: null,
    read_only: true, result_locator: null, source: 'ARCHIVED_SESSION', verification_status: 'UNVERIFIED',
    verification_reasons: [...REASONS], archive_locator: { archive_ref: REF, session_id: SESSION,
      sequence: 499, command_key: 'original-command' }, error_code: 'ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE',
    state_digest: DIGEST, attention_digest: DIGEST,
    summary: { instrument_count: 1, instruments: ['CN.SH.600000'], instruments_truncated: false,
      initial_held_quantity: 300, planned_quantity: 200, submitted_quantity: null, filled_quantity: null,
      pending_fill_quantity: null, terminal_without_fill_quantity: null, residual_quantity: null, estimated_fee_total: null }, ...extra };
}
function plans(extra = {}) {
  return { schema: 'AQN-CLOSE-AVAILABLE-RESULT-PAGE/1', account_id: ACCOUNT, session_id: SESSION,
    archive_ref: REF, source: 'ARCHIVED_SESSION', read_only: true, order: 'SEQUENCE_DESC',
    verification_status: 'UNVERIFIED', verification_reasons: [...REASONS],
    financial_state_scope: 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN',
    through: { sequence: 500, digest: DIGEST }, items: [item()], next_cursor: null,
    limit: 20, scanned_count: 1, scan_limit: 256, ...extra };
}
function transport(responses) {
  const calls = [];
  return { calls, request: async (path, payload, options) => {
    assert.ok([DIRECTORY, PLANS].includes(path), 'no current financial, notification, recovery or execution route');
    assert.deepEqual(Object.keys(payload).sort(), path === DIRECTORY
      ? ('cursor' in payload ? ['cursor', 'limit'] : ['limit'])
      : ('cursor' in payload ? ['archive_ref', 'cursor', 'limit'] : ['archive_ref', 'limit']));
    calls.push({ path, payload, options });
    assert.ok(responses.length, 'no automatic scanning, retry or refresh');
    const response = responses.shift();
    if (response instanceof Error) throw response;
    return response;
  } };
}
const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};
const problem = (code) => Object.assign(new Error(code), { code });
function queryFor(io) {
  const query = new CloseAvailableArchiveQuery(() => {}, io.request);
  query.setAccountId(ACCOUNT);
  return query;
}

test('account selection performs no read; user discovery and empty preflight continuation are bounded', async () => {
  const io = transport([directory({ items: [], scan_phase: 'SIDECAR_PREFLIGHT', readiness: 'SCANNING',
    next_cursor: 'CAS-after-preflight', scanned_count: 256 }), directory(), plans()]);
  const query = queryFor(io);
  assert.equal(io.calls.length, 0);
  await query.discover();
  assert.equal(query.directoryError, null);
  assert.equal(query.directory.readiness, 'SCANNING');
  assert.equal(io.calls.length, 1);
  await query.nextDirectoryPage();
  assert.deepEqual(io.calls[1].payload, { cursor: 'CAS-after-preflight', limit: 20 });
  await query.selectArchive(REF);
  assert.deepEqual(io.calls[2].payload, { archive_ref: REF, limit: 20 });
  assert.equal(query.plans.verification_status, 'UNVERIFIED');
  assert.equal(query.plans.items[0].summary.filled_quantity, null);
  assert.equal(query.selectedArchive.archive_name, archive().archive_name);
  assert.equal(io.calls[2].options.timeoutMs, 20_000);
});

test('earlier discovery pages and cached forward pages are replayed locally, never through old cursors', async () => {
  const first = directory({ scan_phase: 'ARCHIVES', next_cursor: 'CAS-second' });
  const second = directory({ scan_phase: 'ARCHIVES', next_cursor: 'CAS-third',
    items: [archive({ archive_ref: 'CAA-second' })] });
  const io = transport([first, second, directory({ items: [], scanned_count: 0 })]);
  const query = queryFor(io);
  await query.discover();
  await query.nextDirectoryPage();
  query.previousDirectoryPage();
  assert.equal(query.directoryPageIndex, 0);
  assert.equal(query.directoryHasPrevious, false);
  await query.nextDirectoryPage();
  assert.equal(query.directoryPageIndex, 1);
  assert.equal(io.calls.length, 2);
  await query.nextDirectoryPage();
  assert.equal(io.calls[2].payload.cursor, 'CAS-third');
  assert.equal(query.directoryPageIndex, 2);
});

test('both directory pages and plan cursor windows remain bounded as history grows', async () => {
  const directoryPages = Array.from({ length: 23 }, (_, index) => directory({
    scan_phase: 'ARCHIVES', next_cursor: `CAS-${index + 1}`,
  }));
  const planPages = Array.from({ length: 23 }, (_, index) => plans({ items: [], scanned_count: 256,
    next_cursor: `plan-${index + 1}` }));
  const io = transport([...directoryPages, ...planPages]);
  const query = queryFor(io);
  await query.discover();
  for (let index = 0; index < 22; index += 1) await query.nextDirectoryPage();
  assert.equal(query._directoryPages.length, 20);
  assert.equal(query.directoryWindowStartPageIndex, 3);
  assert.equal(query.directoryPageIndex, 22);
  await query.selectArchive(REF);
  for (let index = 0; index < 22; index += 1) await query.nextPlanPage();
  assert.equal(query._planStarts.length, 20);
  assert.equal(query.planWindowStartPageIndex, 3);
  assert.equal(query.planPageIndex, 22);
  assert.ok(query._firstPlanPage);
  assert.equal(io.calls.length, 46);
});

test('plan pagination fixes the original cut and returns to cached first page without a fresh query', async () => {
  const first = plans({ items: [], scanned_count: 256, next_cursor: 'plan-second' });
  const io = transport([directory(), first, plans(), plans({ through: { sequence: 501, digest: DIGEST } })]);
  const query = queryFor(io);
  await query.discover();
  await query.selectArchive(REF);
  await query.nextPlanPage();
  assert.equal(query.planPageIndex, 1);
  await query.previousPlanPage();
  assert.equal(query.planPageIndex, 0);
  assert.equal(io.calls.length, 3);
  assert.equal(query.plans.next_cursor, 'plan-second');
  await query.nextPlanPage();
  assert.equal(query.planError.code, 'CLOSE_HISTORY_ARCHIVE_PLANS_INVALID');
  assert.equal(query.plans, null);
  assert.equal(query.needsRediscovery, true);
});

test('only readable refs on the current page can be selected, never a basename or arbitrary path', async () => {
  const blocked = archive({ archive_ref: null, plan_readable: false, session_id: null,
    verification_reasons: ['PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED'], error_code: 'PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED' });
  const io = transport([directory({ items: [blocked] })]);
  const query = queryFor(io);
  await query.discover();
  for (const ref of [null, REF, blocked.archive_name, 'D:\\outside\\session.sqlite']) {
    await query.selectArchive(ref);
    assert.equal(query.planError.code, 'CLOSE_HISTORY_ARCHIVE_SELECTION_INVALID');
    assert.equal(query.selectedArchive, null);
  }
  assert.equal(io.calls.length, 1);
  assert.match(closeAvailableArchiveReasonText(blocked.error_code), /预算/);
  assert.match(closeAvailableArchiveReasonText(blocked.error_code), /不能据此认定损坏或没有记录/);
});

test('sidecar issues remain blocked even when the completed directory has no archive items', async () => {
  const issues = ['ARCHIVE_SIDECAR_UNRESOLVED'];
  const io = transport([directory({ items: [], scanned_count: 256, scan_phase: 'SIDECAR_PREFLIGHT',
    readiness: 'SCANNING', discovery_issues: issues, next_cursor: 'CAS-next' }),
  directory({ items: [], scanned_count: 0, readiness: 'UNVERIFIED_BLOCKED', discovery_issues: issues })]);
  const query = queryFor(io);
  await query.discover();
  await query.nextDirectoryPage();
  assert.equal(query.directoryError, null);
  assert.equal(query.directory.readiness, 'UNVERIFIED_BLOCKED');
  assert.deepEqual(query.directory.discovery_issues, issues);
  await query.nextDirectoryPage();
  assert.equal(io.calls.length, 2);
  assert.match(closeAvailableArchiveReasonText(issues[0]), /附属文件/);
});

test('account changes discard late directory and plan responses even if transport ignores abort', async () => {
  const delayed = deferred();
  const delayedPlan = deferred();
  const io = transport([delayed.promise, directory({ account_id: 'account-b',
    items: [archive({ account_id: 'account-b' })] }), delayedPlan.promise]);
  const query = queryFor(io);
  const old = query.discover();
  query.setAccountId('account-b');
  assert.equal(query.directory, null);
  assert.equal(io.calls.length, 1);
  await query.discover();
  delayed.resolve(directory());
  await old;
  assert.equal(query.directory.account_id, 'account-b');
  assert.equal(io.calls[0].options.signal.aborted, true);
  const oldPlan = query.selectArchive(REF);
  query.setAccountId('account-c');
  delayedPlan.resolve(plans({ account_id: 'account-b' }));
  await oldPlan;
  assert.equal(query.plans, null);
  assert.equal(query.selectedArchive, null);
  assert.equal(query.directory, null);
  assert.equal(io.calls[2].options.signal.aborted, true);
  assert.equal(io.calls.length, 3);
});

test('selecting another archive and rediscovering discard late plan reads', async () => {
  const delayed = deferred();
  const other = archive({ archive_ref: 'CAA-other', session_id: 'session-other' });
  const otherPlan = plans({ archive_ref: other.archive_ref, session_id: other.session_id, items: [] });
  const io = transport([directory({ items: [archive(), other], scanned_count: 2 }), delayed.promise,
    otherPlan, directory({ items: [], scanned_count: 0 })]);
  const query = queryFor(io);
  await query.discover();
  const old = query.selectArchive(REF);
  await query.selectArchive(other.archive_ref);
  delayed.resolve(plans());
  await old;
  assert.equal(query.plans.session_id, 'session-other');
  assert.equal(io.calls[1].options.signal.aborted, true);
  await query.discover();
  assert.equal(query.selectedArchive, null);
  assert.equal(query.plans, null);
  assert.equal(query.directory.items.length, 0);
});

test('manual rediscovery invalidates both pending discovery and pending plan reads', async () => {
  const delayedDirectory = deferred();
  const delayedPlan = deferred();
  const io = transport([delayedDirectory.promise, directory(), delayedPlan.promise,
    directory({ items: [], scanned_count: 0 })]);
  const query = queryFor(io);
  const oldDirectory = query.discover();
  await query.discover();
  delayedDirectory.resolve(directory({ items: [], readiness: 'UNVERIFIED_BLOCKED',
    discovery_issues: ['ARCHIVE_SIDECAR_UNRESOLVED'] }));
  await oldDirectory;
  assert.equal(query.directory.readiness, 'READY');
  const oldPlan = query.selectArchive(REF);
  await query.discover();
  delayedPlan.resolve(plans());
  await oldPlan;
  assert.equal(query.selectedArchive, null);
  assert.equal(query.plans, null);
  assert.equal(io.calls[0].options.signal.aborted, true);
  assert.equal(io.calls[2].options.signal.aborted, true);
});

test('expired ref or changed identity requires manual rediscovery and never retries automatically', async () => {
  for (const code of ['CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED', 'CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED']) {
    const io = transport([directory(), problem(code), directory(), plans()]);
    const query = queryFor(io);
    await query.discover();
    await query.selectArchive(REF);
    assert.equal(query.needsRediscovery, true);
    assert.equal(query.planError.code, code);
    assert.match(query.planError.message, /手动重新发现/);
    await query.selectArchive(REF);
    await query.nextPlanPage();
    await query.nextDirectoryPage();
    assert.equal(io.calls.length, 2);
    await query.discover();
    assert.equal(query.needsRediscovery, false);
    await query.selectArchive(REF);
    assert.ok(query.plans);
  }
  const io = transport([directory({ scan_phase: 'ARCHIVES', next_cursor: 'CAS-next' }),
    problem('CLOSE_AVAILABLE_ARCHIVE_CURSOR_EXPIRED')]);
  const query = queryFor(io);
  await query.discover();
  await query.nextDirectoryPage();
  assert.equal(query.needsRediscovery, true);
  assert.match(query.directoryError.message, /手动重新发现/);
});

test('readonly archive DTO rejects substituted scope, current financial facts and locator bindings', async () => {
  for (const bad of [directory({ account_id: 'wrong' }), directory({ read_only: false }),
    directory({ source: 'CURRENT_SESSION' }), directory({ readiness: 'READY', discovery_issues: ['ARCHIVE_SIDECAR_UNRESOLVED'] }),
    directory({ items: [archive({ archive_name: 'nested/archive.sqlite' })] }),
    directory({ items: [archive({ archive_name: 'nested\\archive.sqlite' })] }),
    directory({ items: [archive({ plan_readable: false, archive_ref: null, session_id: 5, error_code: 'UNREADABLE' })] }),
    directory({ items: [archive({ plan_readable: false, archive_ref: null, error_code: 5 })] }),
    directory({ items: [archive({ plan_readable: false, archive_ref: null, error_code: '' })] })]) {
    const query = queryFor(transport([bad]));
    await query.discover();
    assert.equal(query.directoryError.code, 'CLOSE_HISTORY_ARCHIVE_DIRECTORY_INVALID');
    assert.equal(query.directory, null);
  }
  for (const bad of [plans({ account_id: 'wrong' }), plans({ archive_ref: 'CAA-forged' }),
    plans({ session_id: 'wrong-session' }), plans({ verification_status: 'VERIFIED' }),
    plans({ financial_state_scope: 'CURRENT_READ_NOT_CUT_SNAPSHOT' }),
    plans({ items: [item({ result_locator: { command_key: 'original-command' } })] }),
    plans({ items: [item({ archive_locator: { ...item().archive_locator, sequence: 500 } })] }),
    plans({ items: [item({ archive_locator: { ...item().archive_locator, command_key: 'another-command' } })] }),
    plans({ items: [item({ summary: { ...item().summary, filled_quantity: 0 } })] }),
    plans({ items: [item({ error_code: null })] }),
    plans({ items: [item({ summary: { ...item().summary, estimated_fee_total: '0' } })] })]) {
    const query = queryFor(transport([directory(), bad]));
    await query.discover();
    await query.selectArchive(REF);
    assert.equal(query.planError.code, 'CLOSE_HISTORY_ARCHIVE_PLANS_INVALID');
    assert.equal(query.plans, null);
    assert.equal(query.needsRediscovery, true);
  }
});

test('legacy key and corrupt row remain discoverable archive plans with no financial-result locators', async () => {
  const oldKey = 'legacy:\u0000' + 'x'.repeat(300);
  const valid = item({ command_key: oldKey, archive_locator: { ...item().archive_locator, command_key: oldKey } });
  const corrupt = item({ sequence: 498, command_key: null, record_status: 'CORRUPT', summary: null,
    error_code: 'PAPER_SESSION_CLOSE_PLAN_INVALID', archive_locator: { ...item().archive_locator, sequence: 498, command_key: null } });
  const io = transport([directory(), plans({ items: [valid, corrupt], scanned_count: 2 })]);
  const query = queryFor(io);
  await query.discover();
  await query.selectArchive(REF);
  assert.equal(query.planError, null);
  assert.equal(query.plans.items[0].command_key, oldKey);
  assert.equal(query.plans.items[1].record_status, 'CORRUPT');
  assert.ok(query.plans.items.every((row) => row.result_locator === null && row.status === 'UNKNOWN'));
  assert.equal(io.calls.length, 2);
});
