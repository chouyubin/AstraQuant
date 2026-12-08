import assert from 'node:assert/strict';
import test from 'node:test';
import {
  prepareCloseAvailablePlansDownload, refreshCloseAvailablePlansDownload,
} from '../src/aq_next/static/js/history-records.js';

const ACCOUNT = 'controlled-plan-export-account';
const REF = 'CAA-controlled-original';
const ID = 'a'.repeat(43);
const PATH = `/api/history/export/${ID}`;
const EXPIRES = '2099-01-01T00:00:00Z';
const MAX_BYTES = 64 * 1024 * 1024;
const REASONS = ['ARCHIVE_SESSION_HEAD_UNANCHORED', 'ARCHIVE_JOBS_HISTORY_UNVERIFIED'];
const SCOPE = { archive_ref: REF, source: 'ARCHIVED_SESSION',
  financial_state_scope: 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN', verification_status: 'UNVERIFIED',
  session_id: 'original-session', through: { sequence: 900, digest: 'b'.repeat(64) }, verification_reasons: REASONS };
function dto(status = 'PREPARING', extra = {}, bound = status === 'READY') {
  const ready = status === 'READY';
  const terminal = ['FAILED', 'CANCELLED', 'EXPIRED'].includes(status);
  return {
    schema: 'AQN-HISTORY-EXPORT/1', export_kind: 'close_available_plans', export_id: ID,
    status, account_id: ACCOUNT, format: 'json', filters: { archive_ref: REF }, ...SCOPE,
    ...(bound ? {} : { session_id: null, through: null, verification_reasons: [] }),
    progress: { phase: ready ? 'READY' : terminal ? status : 'READING', pages_read: ready ? 3 : 0,
      records_written: ready ? 21 : 0, bytes_written: ready ? 4000 : 0, total_records: ready ? 21 : null,
      max_records: 100000, max_bytes: MAX_BYTES },
    status_url: PATH, cancel_url: `${PATH}/cancel`, download_url: ready ? `${PATH}/download` : null,
    expires_at: EXPIRES,
    ...(ready ? { complete: true, record_count: 21, byte_count: 4000, sha256: 'c'.repeat(64) } : {}),
    ...(terminal ? { cleanup_status: 'COMPLETE', ...(status === 'EXPIRED' ? {} : {
      error_code: status === 'CANCELLED' ? 'HISTORY_EXPORT_CANCELLED' : 'CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED',
    }) } : {}), ...extra,
  };
}
const response = (body, status = 200) => ({ ok: status < 400, status, json: async () => body });
function transport(steps) {
  const calls = [];
  return { calls, fetchImpl: async (url, options) => {
    assert.ok(['/api/history/export', PATH, `${PATH}/cancel`].includes(url), 'only original export lifecycle; no rediscovery or financial read');
    assert.ok(steps.length, 'no unexpected retry or partial-file download');
    calls.push({ url, options });
    const step = steps.shift();
    return typeof step === 'function' ? step(url, options) : step;
  } };
}
function receipt(extra = {}) {
  const { status, schema, status_url, cancel_url, progress, ...result } = dto('READY');
  return { ...result, ...extra };
}
const invalid = (error) => error.code === 'HISTORY_EXPORT_RESPONSE_INVALID';

test('full JSON and CSV use exact original export request and retain frozen archive scope in receipt', async () => {
  for (const format of ['json', 'csv']) {
    const progress = [];
    const jobs = [];
    const io = transport([response(dto('PREPARING', { format }), 202), response(dto('READY', { format }))]);
    const result = await prepareCloseAvailablePlansDownload(ACCOUNT, REF, format, {
      fetchImpl: io.fetchImpl, onProgress: (event) => progress.push(event), onJobCreated: (id) => jobs.push(id),
    });
    assert.deepEqual(JSON.parse(io.calls[0].options.body), {
      export_kind: 'close_available_plans', format, account_id: ACCOUNT, archive_ref: REF,
    });
    assert.equal(io.calls[0].url, '/api/history/export');
    assert.equal(io.calls[1].url, PATH);
    assert.equal(io.calls[1].options.method, 'GET');
    assert.deepEqual(jobs, [ID]);
    assert.equal(progress.at(-1).records_written, 21);
    assert.equal(result.complete, true);
    assert.equal(result.record_count, 21);
    assert.equal(result.byte_count, 4000);
    assert.equal(result.session_id, SCOPE.session_id);
    assert.deepEqual(result.through, SCOPE.through);
    assert.deepEqual(result.verification_reasons, REASONS);
    assert.equal(result.verification_status, 'UNVERIFIED');
    assert.equal(result.through_sequence, undefined);
    assert.equal(result.snapshot_id, undefined);
  }
});

test('invalid scope, unsupported jsonl and pre-start cancellation never create an export job', async () => {
  let calls = 0;
  const fetchImpl = async () => { calls += 1; throw new Error('must not request'); };
  for (const [account, ref, format] of [[null, REF, 'json'], [ACCOUNT, null, 'csv'],
    [ACCOUNT, 'x'.repeat(4097), 'json'], [ACCOUNT, REF, 'jsonl']]) {
    await assert.rejects(prepareCloseAvailablePlansDownload(account, ref, format, { fetchImpl }),
      (error) => ['HISTORY_EXPORT_SCOPE_INVALID', 'HISTORY_EXPORT_FORMAT_INVALID'].includes(error.code));
  }
  const controller = new AbortController(); controller.abort();
  await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', { fetchImpl, signal: controller.signal }),
    (error) => error.code === 'HISTORY_EXPORT_CANCELLED' && error.server_job_created === false && error.cleanup_status === 'COMPLETE');
  assert.equal(calls, 0);
});

test('first bound PREPARING scope is frozen and changed cuts are cancelled without a download receipt', async () => {
  const io = transport([response(dto('PREPARING', {}, true), 202),
    response(dto('READY', { through: { sequence: 901, digest: 'd'.repeat(64) } })),
    response(dto('CANCELLED', {}, true))]);
  await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', { fetchImpl: io.fetchImpl }),
    (error) => error.code === 'HISTORY_EXPORT_CANCELLED' && error.cleanup_status === 'COMPLETE');
  assert.equal(io.calls.at(-1).url, `${PATH}/cancel`);
  assert.deepEqual(JSON.parse(io.calls.at(-1).options.body), {});
});

test('cancellation uses original endpoint and waits for confirmed temporary-file cleanup', async () => {
  const controller = new AbortController();
  const progress = [];
  const io = transport([response(dto(), 202), response(dto('CANCELLED', { cleanup_status: 'PENDING' })),
    response(dto('CANCELLED'))]);
  await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', {
    fetchImpl: io.fetchImpl, signal: controller.signal, onJobCreated: () => controller.abort(),
    onProgress: (event) => progress.push(event),
  }), (error) => error.code === 'HISTORY_EXPORT_CANCELLED' && error.cleanup_status === 'COMPLETE');
  assert.deepEqual(io.calls.map((call) => call.url), ['/api/history/export', `${PATH}/cancel`, PATH]);
  assert.equal(io.calls[1].options.signal, undefined, 'cleanup must survive the caller abort');
  assert.ok(progress.some((event) => event.phase === 'CLEANUP_PENDING'));
});

test('cleanup failure and unconfirmed cleanup never become completed downloads', async () => {
  for (const [cancelled, followup, code] of [
    [dto('CANCELLED', { cleanup_status: 'FAILED', cleanup_error_code: 'HISTORY_EXPORT_CLEANUP_FAILED' }), null, 'HISTORY_EXPORT_CLEANUP_FAILED'],
    [dto('CANCELLED', { cleanup_status: 'PENDING' }), response({ error_code: 'SOURCE_UNAVAILABLE' }, 503), 'HISTORY_EXPORT_CANCEL_UNCONFIRMED'],
  ]) {
    const controller = new AbortController();
    const io = transport([response(dto(), 202), response(cancelled), ...(followup ? [followup] : [])]);
    await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', {
      fetchImpl: io.fetchImpl, signal: controller.signal, onJobCreated: () => controller.abort(),
    }), (error) => error.code === code && error.cleanup_status !== 'COMPLETE');
  }
});

test('already-complete cancellation race keeps the original helper semantics and validates the ready receipt', async () => {
  const controller = new AbortController();
  const io = transport([response(dto(), 202), response({ error_code: 'HISTORY_EXPORT_ALREADY_COMPLETE' }, 409), response(dto('READY'))]);
  const result = await prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', {
    fetchImpl: io.fetchImpl, signal: controller.signal, onJobCreated: () => controller.abort(),
  });
  assert.equal(controller.signal.aborted, true);
  assert.equal(result.complete, true);
  assert.equal(result.archive_ref, REF);
  assert.deepEqual(io.calls.map((call) => call.url), ['/api/history/export', `${PATH}/cancel`, PATH]);
  // The caller owns account/selection abort isolation and must discard this late receipt.
});

test('cancellation race cannot substitute a different completed task within the same archive scope', async () => {
  const controller = new AbortController();
  const otherId = 'z'.repeat(43);
  const otherPath = `/api/history/export/${otherId}`;
  const io = transport([response(dto(), 202), response({ error_code: 'HISTORY_EXPORT_ALREADY_COMPLETE' }, 409),
    response(dto('READY', { export_id: otherId, status_url: otherPath,
      cancel_url: `${otherPath}/cancel`, download_url: `${otherPath}/download` }))]);
  await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', {
    fetchImpl: io.fetchImpl, signal: controller.signal, onJobCreated: () => controller.abort(),
  }), (error) => error.code === 'HISTORY_EXPORT_CANCEL_UNCONFIRMED' && error.cleanup_status === 'PENDING');
  assert.equal(io.calls.length, 3);
});

test('fresh download check validates saved receipt before reading and returns only matching READY metadata', async () => {
  const io = transport([response(dto('READY', { through: { digest: SCOPE.through.digest, sequence: 900 } }))]);
  const fresh = await refreshCloseAvailablePlansDownload(receipt(), { fetchImpl: io.fetchImpl });
  assert.equal(fresh.sha256, receipt().sha256);
  assert.equal(io.calls.length, 1);
  assert.equal(io.calls[0].url, PATH);
  assert.equal(io.calls[0].options.method, 'GET');
  let calls = 0;
  for (const bad of [receipt({ complete: false }), receipt({ sha256: '' }), receipt({ session_id: null }),
    receipt({ filters: { archive_ref: 'CAA-another' } }), receipt({ download_url: 'https://untrusted.invalid' })]) {
    await assert.rejects(refreshCloseAvailablePlansDownload(bad, { fetchImpl: async () => { calls += 1; } }), invalid);
  }
  assert.equal(calls, 0);
});

test('fresh download check rejects scope substitutions, partial READY files and immutable file changes', async () => {
  const ready = dto('READY');
  const cases = [
    { account_id: 'another' }, { archive_ref: 'CAA-another' }, { filters: { archive_ref: 'CAA-another' } },
    { session_id: 'another-session' }, { through: { sequence: 899, digest: 'd'.repeat(64) } },
    { verification_status: 'VERIFIED' }, { source: 'CURRENT_SESSION' }, { verification_reasons: [] },
    { financial_state_scope: 'CURRENT_READ_NOT_CUT_SNAPSHOT' }, { session_id: null, through: null },
    { complete: false }, { sha256: 'e'.repeat(64) }, { expires_at: '2099-01-02T00:00:00Z' },
    { record_count: 22, progress: { ...ready.progress, records_written: 22, total_records: 22 } },
    { byte_count: 4001, progress: { ...ready.progress, bytes_written: 4001 } },
    { download_url: 'https://untrusted.invalid/download' }, { through_sequence: 900 },
    { progress: { ...ready.progress, max_bytes: MAX_BYTES + 1 } },
  ];
  for (const patch of cases) {
    const io = transport([response({ ...ready, ...patch })]);
    await assert.rejects(refreshCloseAvailablePlansDownload(receipt(), { fetchImpl: io.fetchImpl }), invalid);
    assert.equal(io.calls.length, 1);
  }
});

test('fresh expired, identity and budget failures retain explicit codes with no source rediscovery', async () => {
  for (const [state, code] of [['EXPIRED', 'HISTORY_EXPORT_EXPIRED'],
    ['FAILED', 'CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED'], ['FAILED', 'PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED']]) {
    const io = transport([response(dto(state, state === 'FAILED' ? { error_code: code } : {}, true))]);
    await assert.rejects(refreshCloseAvailablePlansDownload(receipt(), { fetchImpl: io.fetchImpl }),
      (error) => error.code === code && error.cleanup_status === 'COMPLETE');
    assert.equal(io.calls.length, 1);
  }
});

test('job failure before first page keeps unknown scope and exposes no complete-file receipt', async () => {
  for (const code of ['CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED', 'PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED']) {
    const io = transport([response(dto(), 202), response(dto('FAILED', { error_code: code }))]);
    await assert.rejects(prepareCloseAvailablePlansDownload(ACCOUNT, REF, 'json', { fetchImpl: io.fetchImpl }),
      (error) => error.code === code && error.cleanup_status === 'COMPLETE');
    assert.equal(io.calls.length, 2);
  }
});
