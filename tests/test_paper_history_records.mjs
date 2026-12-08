import assert from 'node:assert/strict';
import test from 'node:test';
import { queryPaperHistory, historyCsv, PaperHistoryQuery } from '../src/aq_next/static/js/history-records.js';

const ACCOUNT = 'controlled-history-account';
function event(id, extra = {}) {
  return {
    event_id: id, type: 'FILL_RECORDED', account_id: ACCOUNT,
    trading_day: '2026-09-15', occurred_at: '2026-09-15T10:00:00+08:00',
    recorded_at: '2026-09-15T02:01:00Z', time_basis: 'TRUSTED_RECEIPT',
    source: 'ledger.audit/v1/CONFIRM', source_seq: id, digest: `source-digest-${id}`,
    symbol: 'CN.SH.600000', round_key: 'controlled-round', task_key: 'controlled-task',
    references: { order_id: 'controlled-order', fill_id: 'controlled-fill', ledger_version: 4 },
    payload: { quantity: 100, price: '11.33', fee: '5.00' }, ...extra,
  };
}
function page(events = [event(1)], extra = {}) {
  return { events, account_id: ACCOUNT, generation: 'controlled-generation',
    through_event_id: 1, latest_event_id: 1, has_more: false, next_since: null,
    projection: { code: null, has_more: false, source_sequences: { ledger: 4 } }, ...extra };
}
const ok = (body) => ({ ok: true, status: 200, json: async () => body });
function transport(pages) {
  const calls = [];
  return { calls, fetch: async (url, options) => {
    calls.push({ url, options });
    const next = pages.shift();
    assert.ok(next, 'unexpected extra history request');
    return next;
  } };
}
const rejectsCode = (code) => (error) => error.code === code;

test('filtered pages use one account, cache identity and fixed event boundary', async () => {
  const raw = event(2, { trading_day: null, occurred_at: null, time_basis: 'SOURCE_TIME_UNKNOWN' });
  const io = transport([
    ok(page([raw], { through_event_id: 7, latest_event_id: 7, has_more: true, next_since: 2 })),
    ok(page([event(4), event(7)], { through_event_id: 7, latest_event_id: 9,
      projection: { code: null, has_more: true } })),
  ]);
  const result = await queryPaperHistory(ACCOUNT, { from_day: '2026-09-15', to_day: '2026-09-16',
    instrument_id: ' CN.SH.600000 ', event_type: 'FILL_RECORDED', round_key: 'controlled-round' }, io.fetch);
  assert.deepEqual(result.events.map((row) => row.event_id), [2, 4, 7]);
  assert.equal(result.execution_authority, false);
  assert.equal(result.scope, 'SOURCE_EVENT_VIEW');
  assert.equal(result.events[0].trading_day, null);
  assert.equal(result.events[0].occurred_at, null);
  assert.equal(result.events[0].recorded_at, raw.recorded_at);
  assert.equal(result.events[0].payload.fee, '5.00');
  assert.deepEqual(result.events[0].references, raw.references);
  assert.equal(result.source_projection.has_more, false);
  assert.equal(result.record_count, 3);
  assert.equal(result.through_event_id, 7);
  const second = new URL(io.calls[1].url, 'http://127.0.0.1');
  assert.equal(second.pathname, '/api/events');
  assert.equal(second.searchParams.get('through'), '7');
  assert.equal(second.searchParams.get('generation'), 'controlled-generation');
  assert.equal(second.searchParams.get('since'), '2');
  for (const key of ['from_day', 'to_day', 'instrument_id', 'event_type', 'round_key']) {
    assert.equal(second.searchParams.get(key), result.filters[key]);
  }
  assert.ok(io.calls.every((call) => call.options.method === 'GET' && !call.options.body));
  raw.payload.fee = '999.00';
  assert.equal(result.events[0].payload.fee, '5.00', 'export snapshot does not follow later object changes');
});

for (const [name, replacement, code] of [
  ['different account', { account_id: 'another-account' }, 'HISTORY_SCOPE_CHANGED'],
  ['rebuilt cache', { generation: 'rebuilt-generation' }, 'HISTORY_SCOPE_CHANGED'],
  ['changed boundary', { through_event_id: 2 }, 'HISTORY_SCOPE_CHANGED'],
  ['invalid latest event', { latest_event_id: 0 }, 'HISTORY_SCOPE_CHANGED'],
  ['event from another account', { events: [event(2, { account_id: 'another-account' })] }, 'HISTORY_RESPONSE_INVALID'],
  ['duplicate event', { events: [event(1)] }, 'HISTORY_RESPONSE_INVALID'],
  ['event beyond boundary', { events: [event(4)] }, 'HISTORY_RESPONSE_INVALID'],
  ['empty nonterminal page', { events: [], has_more: true, next_since: 1 }, 'HISTORY_RESPONSE_INVALID'],
  ['nonadvancing cursor', { events: [event(2)], has_more: true, next_since: 1 }, 'HISTORY_RESPONSE_INVALID'],
  ['nonempty terminal cursor', { next_since: 2 }, 'HISTORY_RESPONSE_INVALID'],
]) {
  test(`history refuses ${name} without returning a partial export`, async () => {
    const io = transport([
      ok(page([event(1)], { through_event_id: 3, latest_event_id: 3, has_more: true, next_since: 1 })),
      ok(page([event(2)], { through_event_id: 3, latest_event_id: 3, ...replacement })),
    ]);
    await assert.rejects(queryPaperHistory(ACCOUNT, {}, io.fetch), rejectsCode(code));
  });
}

test('source catch-up, disconnected projection and HTTP errors block history exports', async () => {
  for (const [projection, code] of [
    [{ code: null, has_more: true }, 'HISTORY_SOURCE_CATCHUP_PENDING'],
    [null, 'HISTORY_SOURCE_NOT_CONNECTED'],
    [{ code: 'SOURCE_CHAIN_INVALID', has_more: false }, 'HISTORY_SOURCE_NOT_CONNECTED'],
  ]) {
    await assert.rejects(queryPaperHistory(ACCOUNT, {}, async () => ok(page([], { projection }))), rejectsCode(code));
  }
  const io = transport([ok(page([event(1)], { through_event_id: 2, latest_event_id: 2, has_more: true, next_since: 1 })),
    { ok: false, status: 503, json: async () => ({ code: 'EVENT_SOURCE_INVALID', error: 'source verification failed' }) }]);
  await assert.rejects(queryPaperHistory(ACCOUNT, {}, io.fetch), rejectsCode('EVENT_SOURCE_INVALID'));
});

test('history accepts an empty verified account and refuses missing fixed cursor metadata', async () => {
  const result = await queryPaperHistory(ACCOUNT, {}, async () => ok(page([], { through_event_id: 0, latest_event_id: 0 })));
  assert.equal(result.record_count, 0);
  for (const invalid of [{ through_event_id: null }, { generation: null }, { through_event_id: 0.5 }]) {
    await assert.rejects(queryPaperHistory(ACCOUNT, {}, async () => ok(page([], invalid))), rejectsCode('HISTORY_RESPONSE_INVALID'));
  }
});

test('over 5000 events require a narrower filter and produce no truncated history', async () => {
  let calls = 0;
  const fetch = async (url) => {
    calls += 1;
    const since = Number(new URL(url, 'http://127.0.0.1').searchParams.get('since'));
    const last = Math.min(since + 200, 5001);
    return ok(page(Array.from({ length: last - since }, (_, index) => event(since + index + 1)), {
      through_event_id: 5001, latest_event_id: 5001, has_more: last < 5001, next_since: last < 5001 ? last : null,
    }));
  };
  await assert.rejects(queryPaperHistory(ACCOUNT, {}, fetch), rejectsCode('HISTORY_RANGE_TOO_LARGE'));
  assert.equal(calls, 26);
});

test('invalid account or filter sends no request', async () => {
  const fetch = async () => assert.fail('invalid query must not fetch');
  await assert.rejects(queryPaperHistory(null, {}, fetch), rejectsCode('HISTORY_ACCOUNT_REQUIRED'));
  for (const filters of [{ unknown: 'yes' }, { from_day: 1 }, { round_key: 'x'.repeat(201) }]) {
    await assert.rejects(queryPaperHistory(ACCOUNT, filters, fetch), rejectsCode('HISTORY_FILTER_INVALID'));
  }
});

test('CSV quotes source text, preserves fee and escapes formulas without changing JSON', async () => {
  const dangerous = ['=2+2', '+cmd', '-1+2', '@SUM(A1)', '  =2+2', '\t2+2', '\rvalue', '\nvalue'];
  const records = dangerous.map((symbol, index) => event(index + 1, { symbol, source: 'owner,"quoted"\nline' }));
  const result = await queryPaperHistory(ACCOUNT, {}, async () => ok(page(records, {
    through_event_id: records.length, latest_event_id: records.length,
  })));
  const before = JSON.stringify(result);
  const csv = historyCsv(result);
  assert.ok(csv.startsWith('\uFEFF"account_id","event_id"'));
  assert.ok(csv.endsWith('\r\n'));
  for (const text of dangerous) assert.ok(csv.includes('"\'' + text + '"'));
  assert.ok(csv.includes('"owner,""quoted""\nline"'));
  assert.ok(csv.includes('"100","11.33","5.00"'));
  assert.equal(JSON.stringify(result), before);
});

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

test('account switch discards an earlier asynchronous query and its error', async () => {
  const pending = deferred();
  let changes = 0;
  const query = new PaperHistoryQuery(() => { changes += 1; }, () => pending.promise);
  query.setAccount(ACCOUNT);
  const running = query.query({});
  assert.equal(query.loading, true);
  query.setAccount('another-account');
  const afterSwitch = changes;
  pending.resolve(ok(page()));
  await running;
  assert.equal(changes, afterSwitch);
  assert.equal(query.result, null);
  assert.equal(query.error, null);
  assert.equal(query.loading, false);
});

test('newer query wins and a subsequent source failure removes the prior export', async () => {
  const pending = deferred();
  const io = transport([ok(page([event(1, { symbol: 'newer-filter' })])),
    { ok: false, status: 503, json: async () => ({ error: 'offline', code: 'EVENTS_UNAVAILABLE' }) }]);
  let calls = 0;
  const query = new PaperHistoryQuery(() => {}, (...args) => ++calls === 1 ? pending.promise : io.fetch(...args));
  query.setAccount(ACCOUNT);
  const first = query.query({ round_key: 'first' });
  await query.query({ round_key: 'second' });
  const chosen = query.result;
  pending.resolve(ok(page([event(1, { symbol: 'older-filter' })])));
  await first;
  assert.equal(query.result, chosen);
  assert.equal(query.result.events[0].symbol, 'newer-filter');
  const failed = query.query({});
  assert.equal(query.result, null);
  await failed;
  assert.equal(query.result, null);
  assert.equal(query.error.code, 'EVENTS_UNAVAILABLE');
  assert.equal(query.loading, false);
});
