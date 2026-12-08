import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import {
  CloseAvailableArchiveQuery, closeAvailableArchiveReasonText,
  closeAvailableQuantityText, closeAvailableFeeText,
} from '../src/aq_next/static/js/history-records.js';
import {
  visibleLedger, isCreditAccount, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
} from '../src/aq_next/static/js/workbench-state.js';

const ACCOUNT = 'archive-ui-account';
const REF = 'CAA-' + 'a'.repeat(32);
const REASONS = ['ARCHIVE_SESSION_HEAD_UNANCHORED', 'ARCHIVE_JOBS_HISTORY_UNVERIFIED'];
const source = fs.readFileSync(new URL('../src/aq_next/static/js/pages/history.js', import.meta.url), 'utf8');
const uiSource = source.slice(source.indexOf('function mountCloseAvailableArchives('), source.indexOf('function strategyMessagePageDto('));
const all = (node) => [node, ...node.children.flatMap(all)];
const text = (node) => all(node).map((item) => item.textContent).join('\n');
const settle = async () => { await new Promise((resolve) => setImmediate(resolve)); };

class Element {
  constructor(tag) { this.tagName = tag; this.children = []; this.textContent = ''; this.listeners = new Map(); this.attributes = {}; }
  append(...children) { this.children.push(...children); }
  insertBefore(node, before) { const index = this.children.indexOf(before); this.children.splice(index < 0 ? this.children.length : index, 0, node); }
  replaceChildren(...children) { this.children = children; this.textContent = ''; }
  setAttribute(key, value) { this.attributes[key] = value; }
  addEventListener(name, callback) { this.listeners.set(name, callback); }
  click() { if (!this.disabled) this.listeners.get('click')?.(); }
  remove() { this.removed = true; }
  set innerHTML(value) {
    this.staticHtml = value;
    for (const match of value.matchAll(/<(\w+)\b[^>]*\bid="([^"]+)"[^>]*>/g)) {
      const child = new Element(match[1]); child.id = match[2]; this.append(child);
    }
  }
  querySelector(selector) { return all(this).find((node) => node.id === selector.slice(1)) ?? null; }
}

function archive(overrides = {}) {
  return { archive_ref: REF, archive_name: 'paper-session.sqlite3.pre-reassembly-' + '1'.repeat(64),
    account_id: ACCOUNT, session_id: 'old-session-a', read_only: true, plan_readable: true,
    verification_status: 'UNVERIFIED', verification_reasons: REASONS, error_code: null, ...overrides };
}
function directory(overrides = {}) {
  return { schema: 'AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1', account_id: ACCOUNT, read_only: true,
    source: 'REASSEMBLY_SESSION_ARCHIVES', discovery_scope: 'IDENTITY_PINNED_DIRECTORY_SCAN',
    scan_phase: 'COMPLETE', readiness: 'READY', discovery_issues: [], items: [archive()],
    next_cursor: null, limit: 20, scanned_count: 2, scan_limit: 256, locator_ttl_seconds: 120, ...overrides };
}
function plans(ref = REF, session = 'old-session-a', overrides = {}) {
  const key = '<script>same-key</script>\n旧标识';
  return { schema: 'AQN-CLOSE-AVAILABLE-RESULT-PAGE/1', account_id: ACCOUNT, session_id: session,
    archive_ref: ref, source: 'ARCHIVED_SESSION', read_only: true, order: 'SEQUENCE_DESC',
    verification_status: 'UNVERIFIED', verification_reasons: REASONS,
    financial_state_scope: 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN',
    through: { sequence: 9, digest: 'a'.repeat(64) }, next_cursor: null, limit: 20, scanned_count: 1, scan_limit: 256,
    items: [{ sequence: 9, command_key: key, record_status: 'VALID', status: 'UNKNOWN', completion_state: null,
      current_result_available: false, ledger_version: null, requires_new_preview: null, read_only: true,
      result_locator: null, archive_locator: { archive_ref: ref, session_id: session, sequence: 9, command_key: key },
      source: 'ARCHIVED_SESSION', verification_status: 'UNVERIFIED', verification_reasons: REASONS,
      state_digest: 'b'.repeat(64), attention_digest: 'c'.repeat(64), error_code: 'ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE',
      summary: { instrument_count: 1, instruments: ['CN.SH.600000'], instruments_truncated: false,
        initial_held_quantity: 200, planned_quantity: 100, submitted_quantity: null, filled_quantity: null,
        pending_fill_quantity: null, terminal_without_fill_quantity: null, residual_quantity: null, estimated_fee_total: null } }],
    ...overrides };
}
function fixture(responses, exportServices = {}) {
  const calls = [];
  const request = async (path, payload, options) => {
    assert.ok(['/api/workbench/close_available_archives_page', '/api/workbench/archived_close_available_results_page'].includes(path));
    assert.ok(responses.length, 'no automatic scan, current detail, notification or execution request');
    calls.push({ path, payload, options });
    const value = responses.shift();
    if (value instanceof Error) throw value;
    return value;
  };
  const stack = new Element('div');
  const downloads = [];
  const document = { body: new Element('body'), createElement: (tag) => {
    const node = new Element(tag);
    if (tag === 'a') node.click = () => { downloads.push({ href: node.href, filename: node.download }); };
    return node;
  },
    querySelector: (selector) => selector === '.stack-4' ? stack : null,
    getElementById: (id) => all(stack).find((node) => node.id === id) ?? null };
  const context = vm.createContext({ document, post: request, CloseAvailableArchiveQuery, AbortController,
    closeAvailableArchiveReasonText, closeAvailableQuantityText, closeAvailableFeeText });
  vm.runInContext(uiSource, context);
  return { calls, context, document, stack, downloads,
    query: context.mountCloseAvailableArchives(document, request, exportServices) };
}

test('archive UI starts explicitly and empty sidecar scan pages keep the continue action', async () => {
  const f = fixture([
    directory({ items: [], scanned_count: 256, scan_phase: 'SIDECAR_PREFLIGHT', readiness: 'SCANNING', next_cursor: 'CAS-one' }),
    directory({ items: [], scanned_count: 256, scan_phase: 'ARCHIVES', next_cursor: 'CAS-two' }),
  ]);
  f.query.setAccountId(ACCOUNT);
  assert.equal(f.calls.length, 0);
  f.document.getElementById('close-archives-discover').click();
  await settle();
  assert.match(text(f.document.getElementById('close-archives-status')), /仍在检查归档附属数据/);
  assert.equal(f.document.getElementById('close-archives-next').disabled, false);
  assert.match(text(f.document.getElementById('close-archives-items')), /请继续发现/);
  assert.equal(f.calls.length, 1);
  f.document.getElementById('close-archives-next').click();
  await settle();
  assert.equal(f.calls[1].payload.cursor, 'CAS-one');
  assert.equal(f.document.getElementById('close-archives-next').disabled, false);
});

test('orphan sidecar empty COMPLETE page renders blocked instead of normal empty history', async () => {
  const f = fixture([directory({ items: [], readiness: 'UNVERIFIED_BLOCKED', discovery_issues: ['ARCHIVE_SIDECAR_UNRESOLVED'] })]);
  f.query.setAccountId(ACCOUNT);
  await f.query.discover();
  assert.match(text(f.document.getElementById('close-archives-status')), /归档读取受阻/);
  assert.match(text(f.document.getElementById('close-archives-items')), /历史是否完整仍未知/);
  assert.equal(f.document.getElementById('close-archives-next').disabled, true);
  assert.equal(all(f.document.getElementById('close-archives-items')).some((node) => node.tagName === 'button'), false);
});

test('archive plans show unknown finance, literal keys and separate sessions without current result actions', async () => {
  const otherRef = 'CAA-' + 'b'.repeat(32);
  const unreadable = archive({ archive_ref: null, session_id: null, plan_readable: false,
    archive_name: 'paper-session.sqlite3.pre-reassembly-' + '3'.repeat(64),
    verification_reasons: ['PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED'], error_code: 'PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED' });
  const f = fixture([directory({ items: [unreadable, archive(), archive({ archive_ref: otherRef, session_id: 'old-session-b',
    archive_name: 'paper-session.sqlite3.pre-reassembly-' + '2'.repeat(64) })], scanned_count: 3 }), plans(), plans(otherRef, 'old-session-b')]);
  f.query.setAccountId(ACCOUNT);
  await f.query.discover();
  const rows = f.document.getElementById('close-archives-items');
  const buttons = all(rows).filter((node) => node.tagName === 'button');
  assert.equal(buttons.length, 2);
  assert.match(text(rows), /计划不可读/);
  buttons[0].click();
  await settle();
  assert.deepEqual(f.calls[1].payload, { archive_ref: REF, limit: 20 });
  const body = f.document.getElementById('close-archive-plans-items');
  assert.match(text(body), /原持仓 200，原计划量 100/);
  assert.match(text(body), /已接受委托 未知/);
  assert.match(text(body), /已成交 未知/);
  assert.match(text(body), /费用 未知（未确认）/);
  assert.match(text(body), /<script>same-key<\/script>/);
  assert.ok(all(body).every((node) => !['button', 'a', 'script'].includes(node.tagName)));
  all(f.document.getElementById('close-archives-items')).filter((node) => node.tagName === 'button')[1].click();
  await settle();
  assert.equal(f.calls[2].payload.archive_ref, otherRef);
  assert.match(text(body), /old-session-b/);
  assert.doesNotMatch(text(body), /old-session-a/);
  assert.equal(f.calls.length, 3);
});

test('expired ref requires one manual rediscovery and never loops or hides the error as an empty plan', async () => {
  const f = fixture([directory(), Object.assign(new Error('expired'), { code: 'CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED' }), directory()]);
  f.query.setAccountId(ACCOUNT);
  await f.query.discover();
  await f.query.selectArchive(REF);
  assert.equal(f.calls.length, 2);
  assert.match(text(f.document.getElementById('close-archive-plans-status')), /重新发现归档/);
  assert.equal(f.document.getElementById('close-archive-plans-next').disabled, true);
  f.document.getElementById('close-archives-discover').click();
  await settle();
  assert.equal(f.calls.length, 3);
  assert.equal(f.query.needsRediscovery, false);
});

test('archive plan empty scan page still permits continuing through the archived sequence', async () => {
  const f = fixture([directory(), plans(REF, 'old-session-a', { items: [], next_cursor: 'archived-next', scanned_count: 256 })]);
  f.query.setAccountId(ACCOUNT);
  await f.query.discover();
  await f.query.selectArchive(REF);
  assert.equal(f.document.getElementById('close-archive-plans-next').disabled, false);
  assert.match(text(f.document.getElementById('close-archive-plans-items')), /仍有更早记录/);
  assert.equal(f.calls.length, 2);
});

test('page account binding stays idle until discovery and clears archive content on account loss', async () => {
  const f = fixture([directory()]);
  f.stack.children = [];
  let refresh;
  Object.assign(f.context, { visibleLedger, isCreditAccount, restoredHistoryAccountId, stoppedProfileHistoryAccountId,
    getWorkbench: () => ({ account_setup: { status: 'INITIALIZED', account: { account_id: ACCOUNT, account_type: 'PAPER_SPOT' } } }),
    onWorkbenchRefresh: (callback) => { refresh = callback; } });
  vm.runInContext(source.slice(source.indexOf('const accountReviewId ='), source.indexOf('const closeAvailableHistory =')), f.context);
  vm.runInContext(source.slice(source.indexOf('const closeAvailableArchives ='), source.indexOf('const accountReview =')), f.context);
  assert.equal(f.calls.length, 0);
  f.document.getElementById('close-archives-discover').click();
  await settle();
  assert.match(text(f.document.getElementById('close-archives-items')), /old-session-a/);
  refresh(null, new Error('state unavailable'));
  assert.equal(text(f.document.getElementById('close-archives-items')).trim(), '');
  assert.equal(f.document.getElementById('close-archives-discover').disabled, true);
  refresh({ account_setup: { status: 'INITIALIZED', account: { account_id: 'credit', account_type: 'PAPER_CREDIT' } } });
  assert.equal(f.document.getElementById('close-archives-discover').disabled, true);
  assert.equal(f.calls.length, 1);
});

const exportTicket = (format = 'json', changes = {}) => ({
  export_kind: 'close_available_plans', export_id: 'x'.repeat(43), account_id: ACCOUNT,
  archive_ref: REF, filters: { archive_ref: REF }, format, session_id: 'old-session-a',
  through: { sequence: 9, digest: 'a'.repeat(64) }, source: 'ARCHIVED_SESSION',
  financial_state_scope: 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN',
  verification_status: 'UNVERIFIED', verification_reasons: REASONS,
  complete: true, record_count: 21, byte_count: 1024, sha256: 'd'.repeat(64),
  download_url: '/api/history/export/' + 'x'.repeat(43) + '/download',
  expires_at: new Date(Date.now() + 900_000).toISOString(), ...changes,
});
const pendingExport = () => {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
};
async function chooseForExport(f) {
  f.query.setAccountId(ACCOUNT);
  await f.query.discover();
  await f.query.selectArchive(REF);
}

test('archive export prepares a full selected archive, reports progress and refreshes before download', async () => {
  const job = pendingExport();
  let options, prepared, refreshed = 0;
  const f = fixture([directory(), plans()], {
    prepare: async (...args) => { [,, , options] = args; prepared = args.slice(0, 3); return job.promise; },
    refresh: async (receipt) => { refreshed += 1; return receipt; },
  });
  assert.equal(f.document.getElementById('close-archive-export-json').disabled, true);
  await chooseForExport(f);
  f.document.getElementById('close-archive-export-csv').click();
  assert.deepEqual(prepared, [ACCOUNT, REF, 'csv']);
  options.onProgress({ phase: 'READING', records_written: 20, pages_read: 2 });
  assert.match(text(f.document.getElementById('close-archive-export-status')), /已写入 20 条计划 \/ 已读 2 页/);
  assert.equal(f.document.getElementById('close-archive-export-download').hidden, true);
  job.resolve(exportTicket('csv'));
  await settle();
  assert.match(text(f.document.getElementById('close-archive-export-status')), /21 条计划.*UNVERIFIED/);
  assert.match(text(f.document.getElementById('close-archive-export-status')), /损坏项仅保留标记，原内容不可恢复/);
  assert.equal(f.downloads.length, 0);
  f.document.getElementById('close-archive-export-download').click();
  await settle();
  assert.equal(refreshed, 1);
  assert.equal(f.downloads.length, 1);
  assert.equal(f.downloads[0].filename, 'aqn-close-available-plans-' + 'x'.repeat(43) + '.csv');
  assert.match(text(f.document.getElementById('close-archive-export-status')), /是否保存由浏览器决定/);
});

test('archive export cancellation waits for the original helper cleanup result and exposes no partial link', async () => {
  let signal;
  const f = fixture([directory(), plans()], {
    prepare: (_account, _ref, _format, options) => new Promise((_resolve, reject) => {
      signal = options.signal;
      signal.addEventListener('abort', () => {
        options.onProgress({ phase: 'CLEANUP_PENDING' });
        reject(Object.assign(new Error('已取消完整档案导出并确认临时文件已删除。'), { code: 'HISTORY_EXPORT_CANCELLED', cleanup_status: 'COMPLETE' }));
      });
    }),
  });
  await chooseForExport(f);
  f.document.getElementById('close-archive-export-json').click();
  f.document.getElementById('close-archive-export-cancel').click();
  assert.equal(signal.aborted, true);
  await settle();
  assert.match(text(f.document.getElementById('close-archive-export-status')), /确认临时文件已删除/);
  assert.equal(f.document.getElementById('close-archive-export-download').hidden, true);
  assert.equal(f.downloads.length, 0);
});

test('archive export is cancelled and late READY ignored on selection, rediscovery or account change', async () => {
  for (const change of ['selection', 'rediscovery', 'account']) {
    const job = pendingExport();
    let signal;
    const otherRef = 'CAA-' + 'b'.repeat(32);
    const items = [archive(), archive({ archive_ref: otherRef, session_id: 'old-session-b' })];
    const f = fixture([directory({ items }), plans(), ...(change === 'selection'
      ? [plans(otherRef, 'old-session-b')] : change === 'rediscovery' ? [directory()] : [])], {
      prepare: (_account, _ref, _format, options) => { signal = options.signal; return job.promise; },
    });
    await chooseForExport(f);
    f.document.getElementById('close-archive-export-json').click();
    if (change === 'selection') await f.query.selectArchive(otherRef);
    else if (change === 'rediscovery') await f.query.discover();
    else f.query.setAccountId('different-account');
    assert.equal(signal.aborted, true);
    job.resolve(exportTicket());
    await settle();
    assert.equal(f.document.getElementById('close-archive-export-download').hidden, true);
    assert.equal(f.downloads.length, 0);
    assert.doesNotMatch(text(f.document.getElementById('close-archive-export-status')), /完整文件已就绪/);
  }
});

test('archive export source expiry disables repeated export and requires explicit rediscovery', async () => {
  let attempts = 0;
  const f = fixture([directory(), plans(), directory(), plans()], {
    prepare: async () => { attempts += 1; throw Object.assign(new Error('expired'), { code: 'CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED', cleanup_status: 'COMPLETE' }); },
  });
  await chooseForExport(f);
  f.document.getElementById('close-archive-export-json').click();
  await settle();
  assert.match(text(f.document.getElementById('close-archive-export-status')), /请手动重新发现归档/);
  assert.equal(f.document.getElementById('close-archive-export-json').disabled, true);
  f.document.getElementById('close-archive-export-json').click();
  assert.equal(attempts, 1);
  assert.equal(f.calls.length, 2);
  await f.query.discover();
  await f.query.selectArchive(REF);
  assert.equal(f.document.getElementById('close-archive-export-json').disabled, false);
});

test('archive export rejects substituted READY scope or changed bytes before downloading', async () => {
  for (const change of ['session', 'digest']) {
    const f = fixture([directory(), plans()], {
      prepare: async () => exportTicket('json', change === 'session' ? { session_id: 'wrong-session' } : {}),
      refresh: async (receipt) => ({ ...receipt, sha256: 'f'.repeat(64) }),
    });
    await chooseForExport(f);
    f.document.getElementById('close-archive-export-json').click();
    await settle();
    if (change === 'digest') {
      f.document.getElementById('close-archive-export-download').click();
      await settle();
    }
    assert.equal(f.document.getElementById('close-archive-export-download').hidden, true);
    assert.equal(f.downloads.length, 0);
  }
});

test('archive export late download freshness response cannot download into another account', async () => {
  const fresh = pendingExport();
  const f = fixture([directory(), plans()], { prepare: async () => exportTicket(), refresh: () => fresh.promise });
  await chooseForExport(f);
  f.document.getElementById('close-archive-export-json').click();
  await settle();
  f.document.getElementById('close-archive-export-download').click();
  f.query.setAccountId('different-account');
  fresh.resolve(exportTicket());
  await settle();
  assert.equal(f.downloads.length, 0);
  assert.equal(f.document.getElementById('close-archive-export-download').hidden, true);
});
