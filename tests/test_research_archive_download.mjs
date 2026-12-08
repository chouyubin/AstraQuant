import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  prepareResearchArchivesDownload, prepareStrategyMessagesDownload, refreshResearchArchivesDownload,
} from '../src/aq_next/static/js/history-records.js';

globalThis.window = { __AQN_TOKEN: 'controlled-token', dispatchEvent() {} };
const view = await import('../src/aq_next/static/js/research-archives.js');
const id = 'a'.repeat(43);
const path = `/api/history/export/${id}`;
const sourceMax = 64 * 1024 * 1024;
function dto(status = 'PREPARING', overrides = {}) {
  const ready = status === 'READY';
  const terminal = ['FAILED', 'CANCELLED', 'EXPIRED'].includes(status);
  return {
    schema: 'AQN-HISTORY-EXPORT/1', export_kind: 'research_archives', export_id: id,
    status, account_id: 'account-a', format: 'json', filters: { archive_query: 'needle' },
    progress: { phase: ready ? 'READY' : terminal ? status : 'SNAPSHOTTING',
      pages_read: ready ? 1 : 0, records_written: ready ? 2 : 0,
      bytes_written: ready ? 600 : 0, total_records: ready ? 2 : null,
      max_records: 100000, max_bytes: sourceMax + 100000 + 4096 },
    status_url: path, cancel_url: `${path}/cancel`, download_url: ready ? `${path}/download` : null,
    expires_at: new Date(Date.now() + 600000).toISOString(),
    ...(ready ? { complete: true, record_count: 2, byte_count: 600, sha256: 'b'.repeat(64),
      snapshot_id: 'snapshot-a', snapshot_digest: 'c'.repeat(64), snapshot_record_count: 2 } : {}),
    ...(terminal ? { cleanup_status: 'COMPLETE', ...(status !== 'EXPIRED'
      ? { error_code: status === 'CANCELLED' ? 'HISTORY_EXPORT_CANCELLED' : 'RESEARCH_ARCHIVE_CORRUPT' } : {}) } : {}),
    ...overrides,
  };
}
const response = (body, status = 200) => ({ ok: status < 400, status, json: async () => body });

test('archive export binds normalized query, account, snapshot and CSV/JSON bounds using original endpoint', async () => {
  for (const format of ['json', 'csv']) {
    const requests = [];
    const ready = dto('READY', { format });
    const receipt = await prepareResearchArchivesDownload('account-a', ' needle ', format, {
      fetchImpl: async (url, options) => {
        requests.push({ url, options });
        return options.method === 'POST' ? response(dto('PREPARING', { format }), 202) : response(ready);
      },
    });
    assert.deepEqual(JSON.parse(requests[0].options.body), {
      export_kind: 'research_archives', account_id: 'account-a', archive_query: 'needle', format,
    });
    assert.equal(requests[0].url, '/api/history/export');
    assert.equal(requests[0].options.headers['X-AQN-CSRF'], 'controlled-token');
    assert.equal(receipt.snapshot_digest, ready.snapshot_digest);
    assert.equal(receipt.complete, true);
    assert.equal(receipt.record_count, 2);
  }
});

test('cancellation waits for server cleanup without a partial download', async () => {
  const controller = new AbortController();
  const calls = [];
  await assert.rejects(prepareResearchArchivesDownload('account-a', 'needle', 'json', {
    signal: controller.signal,
    onJobCreated: () => controller.abort(),
    fetchImpl: async (url) => {
      calls.push(url);
      return url.endsWith('/cancel') ? response(dto('CANCELLED')) : response(dto(), 202);
    },
  }), error => error.code === 'HISTORY_EXPORT_CANCELLED' && error.cleanup_status === 'COMPLETE');
  assert.deepEqual(calls, ['/api/history/export', `${path}/cancel`]);
});

test('source corruption and capacity failures retain their error codes and publish no receipt', async () => {
  for (const code of ['RESEARCH_ARCHIVE_CORRUPT', 'HISTORY_EXPORT_RECORD_LIMIT', 'HISTORY_EXPORT_BYTE_LIMIT']) {
    await assert.rejects(prepareResearchArchivesDownload('account-a', 'needle', 'json', {
      fetchImpl: async (_url, options) => options.method === 'POST'
        ? response(dto(), 202) : response(dto('FAILED', { error_code: code })),
    }), error => error.code === code && error.cleanup_status === 'COMPLETE');
  }
});

test('foreign accounts, query changes, wrong snapshots and partial READY files cannot be downloaded', async () => {
  const valid = dto('READY');
  const receipt = { ...valid };
  for (const patch of [
    { account_id: 'account-b' }, { filters: { archive_query: '' } },
    { snapshot_digest: 'd'.repeat(64) }, { snapshot_record_count: 3 },
    { complete: false }, { download_url: 'https://example.com/untrusted' },
  ]) {
    await assert.rejects(refreshResearchArchivesDownload(receipt, {
      fetchImpl: async () => response({ ...valid, ...patch }),
    }), error => error.code === 'HISTORY_EXPORT_RESPONSE_INVALID');
  }
  await assert.rejects(refreshResearchArchivesDownload(receipt, {
    fetchImpl: async () => response(dto('EXPIRED', {
      snapshot_id: valid.snapshot_id, snapshot_digest: valid.snapshot_digest,
      snapshot_record_count: valid.snapshot_record_count,
    })),
  }), error => error.code === 'HISTORY_EXPORT_EXPIRED');
});

test('shared discussion export remains sequence-bound and uses its existing request shape', async () => {
  const convert = value => {
    const { snapshot_id, snapshot_digest, snapshot_record_count, ...rest } = value;
    return { ...rest, export_kind: 'strategy_messages', filters: { session_id: '*' }, through_sequence: 99,
      progress: { ...rest.progress, phase: rest.status === 'PREPARING' ? 'READING' : rest.progress.phase, max_bytes: sourceMax } };
  };
  const receipt = await prepareStrategyMessagesDownload('account-a', { session_id: '*' }, 'json', {
    fetchImpl: async (_url, options) => response(convert(dto(options.method === 'POST' ? 'PREPARING' : 'READY')),
      options.method === 'POST' ? 202 : 200),
  });
  assert.equal(receipt.through_sequence, 99);
  assert.equal(receipt.snapshot_id, undefined);
});

test('account switch discards old archive progress and requests cancellation', async () => {
  view.setResearchArchiveAccountId('account-a');
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  const calls = [];
  globalThis.fetch = async (url, options) => {
    calls.push(url);
    if (url.endsWith('/cancel')) return response(dto('CANCELLED', { filters: { archive_query: '' } }));
    await pending;
    return response(dto('PREPARING', { filters: { archive_query: '' } }), 202);
  };
  const running = view.archiveActions['archive-export']();
  view.setResearchArchiveAccountId('account-b');
  release();
  await running;
  assert.ok(calls.includes(`${path}/cancel`));
  assert.doesNotMatch(view.renderArchiveView(), /完整档案文件已就绪/);
  assert.match(view.renderArchiveView(), /data-act="archive-export-download" disabled/);
});
