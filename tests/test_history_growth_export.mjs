import assert from 'node:assert/strict';
import test from 'node:test';
import {
  exportPaperHistory, HISTORY_CURSOR_WINDOW_PAGES, HISTORY_PAGE_SIZE, PaperHistoryQuery, queryPaperHistoryPage,
} from '../src/aq_next/static/js/history-records.js';

const ACCOUNT = 'paper-account-growth-1';
const GENERATION = 'event-generation-growth-1';
const CUT = 5123;

function eventRecord(id, accountId = ACCOUNT) {
  return {
    event_id: id,
    type: 'LEDGER_TRANSACTION_COMMITTED',
    ts: '2026-10-16T00:00:00Z',
    occurred_at: '2026-10-16T00:00:00Z',
    recorded_at: '2026-10-16T00:00:01Z',
    time_basis: 'UTC',
    source: 'Ledger',
    source_seq: id,
    account_id: accountId,
    references: { order_id: `order-${id}`, fill_id: null, ledger_version: id },
    cache_integrity: 'VERIFIED',
    trading_day: '2026-10-16',
    round_key: `round-${Math.floor(id / 10)}`,
    task_key: `task-${id}`,
    symbol: id === 1 ? '=1+1' : 'CN.SH.600000',
    severity: 'INFO',
    payload: { quantity: 100, price: 10, fee: 0.1, id },
    digest: id.toString(16).padStart(64, '0'),
  };
}

function makeEventApi(total = CUT) {
  const events = Array.from({ length: total }, (_, index) => eventRecord(index + 1));
  const requests = [];
  let latest = total;
  let responseGeneration = GENERATION;
  const fetchImpl = async (path, init) => {
    const url = new URL(path, 'http://localhost');
    const query = url.searchParams;
    const since = Number(query.get('since') || 0);
    const requestedThrough = query.has('through') ? Number(query.get('through')) : latest;
    const through = Math.min(requestedThrough, latest);
    const limit = Number(query.get('limit'));
    const filters = Object.fromEntries([...query.entries()].filter(([key]) =>
      !['since', 'limit', 'through', 'generation'].includes(key)));
    requests.push({ since, through, generation: query.get('generation'), limit, filters, signal: init.signal });
    const selected = events.filter((event) => event.event_id > since && event.event_id <= through
      && (!filters.from_day || event.trading_day >= filters.from_day)
      && (!filters.to_day || event.trading_day <= filters.to_day));
    const page = selected.slice(0, limit);
    const hasMore = selected.length > page.length;
    return {
      ok: true,
      status: 200,
      async json() {
        return {
          events: page,
          next_since: hasMore ? page.at(-1).event_id : null,
          has_more: hasMore,
          latest_event_id: latest,
          through_event_id: through,
          generation: responseGeneration,
          account_id: ACCOUNT,
          projection: { code: null, has_more: false, pending: 0 },
        };
      },
    };
  };
  return {
    events,
    requests,
    fetchImpl,
    append(id = latest + 1) { events.push(eventRecord(id)); latest = id; },
    changeGeneration(value = 'event-generation-growth-2') { responseGeneration = value; },
  };
}

function fakeFilePicker() {
  const writable = {
    chunks: [],
    closed: false,
    aborted: false,
    async write(value) { this.chunks.push(String(value)); },
    async close() { this.closed = true; },
    async abort() { this.aborted = true; this.chunks = []; },
    text() { return this.chunks.join(''); },
  };
  return {
    writable,
    saveFilePicker: async () => ({ createWritable: async () => writable }),
  };
}

async function firstPage(api, filters = { from_day: '2026-10-16' }) {
  const query = new PaperHistoryQuery(() => {}, api.fetchImpl);
  query.setAccount(ACCOUNT);
  await query.query(filters);
  assert.equal(query.error, null);
  assert.ok(query.result);
  return query.result;
}

test('history navigation stays bounded and traverses every event above 5000 at one fixed cut', async () => {
  const api = makeEventApi();
  const query = new PaperHistoryQuery(() => {}, api.fetchImpl);
  query.setAccount(ACCOUNT);
  await query.query({ from_day: '2026-10-16' });
  assert.equal(query.result.events.length, HISTORY_PAGE_SIZE);
  assert.equal(query.result.record_count, HISTORY_PAGE_SIZE);
  assert.equal(query.result.through_event_id, CUT);

  const seen = new Set();
  for (;;) {
    assert.ok(query.result.events.length <= HISTORY_PAGE_SIZE);
    for (const event of query.result.events) assert.equal(seen.has(event.event_id), false, 'pages contain no duplicates');
    for (const event of query.result.events) seen.add(event.event_id);
    if (!query.result.page_has_more) break;
    await query.nextPage();
    assert.equal(query.error, null);
  }
  assert.equal(seen.size, CUT);
  assert.equal(Math.min(...seen), 1);
  assert.equal(Math.max(...seen), CUT);
  assert.equal(query.result.has_previous, true);
  assert.ok(api.requests.length > 100);
  assert.equal(api.requests[0].since, 0);
  assert.equal(api.requests[0].through, CUT);
  assert.equal(api.requests[0].generation, null);
  assert.ok(api.requests.slice(1).every((request) => request.limit === HISTORY_PAGE_SIZE
    && request.through === CUT && request.generation === GENERATION
    && request.filters.from_day === '2026-10-16'));
  await query.previousPage();
  assert.equal(query.result.page_index, Math.ceil(CUT / HISTORY_PAGE_SIZE) - 2);
  assert.ok(query.result.events.length <= HISTORY_PAGE_SIZE);
});

test('fixed-range JSON and CSV exports stream all matching records, including a later append exclusion', async () => {
  const api = makeEventApi();
  const snapshot = await firstPage(api);
  api.append(CUT + 1);
  const progress = [];
  const jsonFile = fakeFilePicker();
  const jsonReceipt = await exportPaperHistory(snapshot, 'json', {
    fetchImpl: api.fetchImpl,
    saveFilePicker: jsonFile.saveFilePicker,
    onProgress: (entry) => progress.push(entry),
  });
  const json = JSON.parse(jsonFile.writable.text());
  assert.equal(jsonFile.writable.closed, true);
  assert.equal(jsonFile.writable.aborted, false);
  assert.deepEqual(Object.keys(json), [
    'schema', 'account_id', 'execution_authority', 'scope', 'queried_at', 'filters',
    'through_event_id', 'generation', 'source_projection', 'record_count', 'events',
  ]);
  assert.equal(json.record_count, CUT);
  assert.equal(json.events.length, CUT);
  assert.equal(json.events[0].event_id, 1);
  assert.equal(json.events.at(-1).event_id, CUT);
  assert.ok(json.events.every((event, index) => event.event_id === index + 1 && event.account_id === ACCOUNT));
  assert.equal(json.events.some((event) => event.event_id === CUT + 1), false);
  assert.deepEqual(jsonReceipt, {
    format: 'json', account_id: ACCOUNT, through_event_id: CUT, record_count: CUT, complete: true,
  });
  assert.ok(progress.some((entry) => entry.phase === 'COUNTING'));
  assert.ok(progress.some((entry) => entry.phase === 'WRITING'));
  assert.equal(progress.at(-1).phase, 'FINALIZING');
  assert.ok(api.requests.every((request) => request.limit <= HISTORY_PAGE_SIZE));

  const csvFile = fakeFilePicker();
  const csvReceipt = await exportPaperHistory(snapshot, 'csv', {
    fetchImpl: api.fetchImpl,
    saveFilePicker: csvFile.saveFilePicker,
  });
  const csv = csvFile.writable.text();
  assert.equal(csvFile.writable.closed, true);
  assert.equal(csv.startsWith('\uFEFF'), true);
  assert.equal(csv.split('\r\n').filter(Boolean).length, CUT + 1, 'header plus every matching row is written');
  assert.ok(csv.includes('"\'=1+1"'), 'formula-like cells remain safely escaped');
  assert.equal(csvReceipt.record_count, CUT);
  assert.equal(csvReceipt.complete, true);
});

test('cancel or a generation change aborts the temporary export instead of committing partial data', async () => {
  const api = makeEventApi(120);
  const snapshot = await firstPage(api, {});
  const cancelFile = fakeFilePicker();
  const controller = new AbortController();
  await assert.rejects(exportPaperHistory(snapshot, 'json', {
    fetchImpl: api.fetchImpl,
    saveFilePicker: cancelFile.saveFilePicker,
    signal: controller.signal,
    onProgress: (entry) => {
      if (entry.phase === 'WRITING' && entry.pages === 1) controller.abort();
    },
  }), (error) => error.code === 'HISTORY_EXPORT_CANCELLED');
  assert.equal(cancelFile.writable.closed, false);
  assert.equal(cancelFile.writable.aborted, true);

  const staleApi = makeEventApi(120);
  const staleSnapshot = await firstPage(staleApi, {});
  staleApi.changeGeneration();
  const staleFile = fakeFilePicker();
  await assert.rejects(exportPaperHistory(staleSnapshot, 'csv', {
    fetchImpl: staleApi.fetchImpl,
    saveFilePicker: staleFile.saveFilePicker,
  }), (error) => error.code === 'HISTORY_SCOPE_CHANGED');
  assert.equal(staleFile.writable.closed, false);
  assert.equal(staleFile.writable.aborted, true);
});

test('a browser without streaming file writes fails closed and does not export only the visible page', async () => {
  const api = makeEventApi(100);
  const snapshot = await firstPage(api, {});
  await assert.rejects(exportPaperHistory(snapshot, 'json', {
    fetchImpl: api.fetchImpl,
    saveFilePicker: null,
  }), (error) => error.code === 'HISTORY_STREAM_EXPORT_UNAVAILABLE');
});

test('cursor window stays bounded and exposes a safe return to first page after older cursors roll out', async () => {
  const total = HISTORY_PAGE_SIZE * (HISTORY_CURSOR_WINDOW_PAGES + 2) + 7;
  const totalPages = Math.ceil(total / HISTORY_PAGE_SIZE);
  const api = makeEventApi(total);
  const query = new PaperHistoryQuery(() => {}, api.fetchImpl);
  query.setAccount(ACCOUNT);
  await query.query({ from_day: '2026-10-16' });

  for (let pageIndex = 1; pageIndex < totalPages; pageIndex += 1) {
    await query.nextPage();
    assert.equal(query.result.page_index, pageIndex);
    assert.ok(query.pageStarts.length <= HISTORY_CURSOR_WINDOW_PAGES);
  }
  assert.equal(query.pageIndex, totalPages - 1);
  assert.equal(query.pageStarts.length, HISTORY_CURSOR_WINDOW_PAGES);
  assert.equal(query.windowStartPageIndex, totalPages - HISTORY_CURSOR_WINDOW_PAGES);
  assert.equal(query.result.has_earlier_pages, true);

  while (query.result.has_previous) {
    const previousIndex = query.result.page_index - 1;
    await query.previousPage();
    assert.equal(query.result.page_index, previousIndex, 'back navigation uses the retained page cursor');
  }
  assert.equal(query.pageIndex, query.windowStartPageIndex);
  assert.equal(query.result.has_previous, false);
  assert.equal(query.result.has_earlier_pages, true);
  const requestsAtWindowEdge = api.requests.length;
  await query.previousPage();
  assert.equal(api.requests.length, requestsAtWindowEdge, 'no missing cursor is sent as an invalid prior page');
  assert.equal(query.result.page_index, query.windowStartPageIndex);

  await query.returnToFirstPage();
  assert.equal(query.result.page_index, 0);
  assert.equal(query.result.events[0].event_id, 1);
  assert.equal(query.result.has_earlier_pages, false);
  assert.deepEqual(query.pageStarts, [0]);
  assert.equal(query.windowStartPageIndex, 0);

  await query.nextPage();
  assert.equal(query.result.page_index, 1);
  await query.query({ from_day: '2026-10-16' });
  assert.equal(query.result.page_index, 0, 'a new query starts a fresh page window');
  assert.deepEqual(query.pageStarts, [0]);
  assert.equal(query.windowStartPageIndex, 0);
});

test('mounted account uninitialized event index envelope from e3fbdf0 reports index-not-ready without enabling pagination or export', async () => {
  // Exact envelope captured from qa-model-paper-e3fbdf0/receipts/history-mounted-envelope-e3fbdf0.json
  const MOUNTED_ACCOUNT = 'paper-account-40ffab01c1234239afbf0c64a7273ab9';
  const mountedEnvelope = () => ({
    events: [],
    next_since: null,
    has_more: false,
    latest_event_id: 0,
    generation: null,
    through_event_id: 0,
    projection: {
      schema: 'AQN-PAPER-EVENT-PROJECTION/1',
      code: null,
      has_more: false,
      sources: [],
      status: 'CACHE_ONLY',
      source_progress: 'UNKNOWN',
    },
    account_id: MOUNTED_ACCOUNT,
  });
  const okJson = (body) => ({ ok: true, status: 200, async json() { return body; } });

  let calls = 0;
  const query = new PaperHistoryQuery(() => {}, async () => {
    calls += 1;
    return okJson(mountedEnvelope());
  });
  query.setAccount(MOUNTED_ACCOUNT);
  await query.query({ from_day: '2026-12-03', to_day: '2026-12-03' });
  assert.equal(calls, 1);
  assert.equal(query.result, null, 'uninitialized index must not produce an exportable snapshot or claim confirmed empty history');
  assert.equal(query.cut, null, 'uninitialized index must not establish a pagination cut');
  assert.equal(query.error?.code, 'HISTORY_EVENT_INDEX_NOT_READY');
  assert.equal(query.error?.message, '暂无可读取的历史事件，事件索引尚未建立');
  await query.nextPage();
  await query.previousPage();
  await query.returnToFirstPage();
  assert.equal(calls, 1, 'pagination actions stay disabled with no cut');

  // 503 not-ready stays untouched
  await assert.rejects(
    queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, {
      fetchImpl: async () => ({
        ok: false,
        status: 503,
        async json() { return { code: 'RISK_GATE_NOT_READY', error: 'Paper 风控事件读取暂不可用。' }; },
      }),
    }),
    (error) => error.status === 503 && error.code === 'RISK_GATE_NOT_READY',
  );

  // Account mismatch stays rejected as invalid/mismatched, never uninitialized empty state
  await assert.rejects(
    queryPaperHistoryPage('paper-account-other', {}, { fetchImpl: async () => okJson(mountedEnvelope()) }),
    (error) => error.code === 'HISTORY_RESPONSE_INVALID',
  );

  // Invalid cursor rejected before fetch
  for (const invalidCursor of [{ since: -1 }, { since: 1.5 }, { through: -1 }, { generation: '' }]) {
    await assert.rejects(
      queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, {
        ...invalidCursor,
        fetchImpl: async () => assert.fail('invalid cursor must not fetch'),
      }),
      (error) => error.code === 'HISTORY_CURSOR_INVALID',
    );
  }

  // Non-initial cursor or scoped stopped/restored projection must NOT match uninitialized state
  await assert.rejects(
    queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, { since: 1, fetchImpl: async () => okJson(mountedEnvelope()) }),
    (error) => error.code === 'HISTORY_RESPONSE_INVALID',
  );
  await assert.rejects(
    queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, { through: 0, fetchImpl: async () => okJson(mountedEnvelope()) }),
    (error) => error.code === 'HISTORY_RESPONSE_INVALID',
  );
  await assert.rejects(
    queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, { generation: 'gen-1', fetchImpl: async () => okJson(mountedEnvelope()) }),
    (error) => error.code === 'HISTORY_SCOPE_CHANGED',
  );
  await assert.rejects(
    queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, {
      expectedProjectionStatus: 'STOPPED_PROFILE_OWNER_VERIFIED',
      fetchImpl: async () => okJson(mountedEnvelope()),
    }),
    (error) => error.code === 'HISTORY_SCOPE_CHANGED',
  );

  // Abnormal envelope mutations stay strictly rejected
  for (const [override, expectedCode] of [
    [{ events: [eventRecord(1, MOUNTED_ACCOUNT)] }, 'HISTORY_RESPONSE_INVALID'],
    [{ through_event_id: 1 }, 'HISTORY_RESPONSE_INVALID'],
    [{ latest_event_id: 1 }, 'HISTORY_RESPONSE_INVALID'],
    [{ has_more: true }, 'HISTORY_RESPONSE_INVALID'],
    [{ next_since: 0 }, 'HISTORY_RESPONSE_INVALID'],
    [{ projection: { ...mountedEnvelope().projection, status: 'VERIFIED' } }, 'HISTORY_RESPONSE_INVALID'],
    [{ projection: { ...mountedEnvelope().projection, source_progress: 'COMPLETE' } }, 'HISTORY_RESPONSE_INVALID'],
    [{ projection: { ...mountedEnvelope().projection, has_more: true } }, 'HISTORY_SOURCE_CATCHUP_PENDING'],
    [{ projection: { ...mountedEnvelope().projection, code: 'SOURCE_CHAIN_INVALID' } }, 'HISTORY_SOURCE_NOT_CONNECTED'],
  ]) {
    await assert.rejects(
      queryPaperHistoryPage(MOUNTED_ACCOUNT, {}, {
        fetchImpl: async () => okJson({ ...mountedEnvelope(), ...override }),
      }),
      (error) => error.code === expectedCode,
    );
  }
});


test('history queries the same Weixin run ID with account isolation and displays evidence read-only', async () => {
  const previous = { document: globalThis.document, window: globalThis.window, location: globalThis.location,
    setInterval: globalThis.setInterval, fetch: globalThis.fetch };
  const node = () => ({ setAttribute() {}, append() {}, replaceChildren() {}, addEventListener() {} });
  const populated = new Map(['history-role', 'history-result', 'history-severity', 'history-list', 'recovery-errors']
    .map(id => [id, node()]));
  globalThis.document = { body: { dataset: { page: 'history' } }, documentElement: node(),
    createElement: node, getElementById: id => populated.get(id) || null, querySelector: () => null,
    querySelectorAll: () => [], addEventListener: () => {} };
  globalThis.location = { search: '', hash: '' };
  globalThis.window = { location: globalThis.location, addEventListener() {}, dispatchEvent() {} };
  globalThis.setInterval = () => 0;
  globalThis.fetch = async (path) => {
    assert.equal(path, '/api/workbench');
    return Response.json({});
  };
  try {
    const { lookupWeixinHistory, renderWeixinReportLookup } = await import('../src/aq_next/static/js/pages/history.js');
    const run_id = 'DEADBEEFDEADBEEF';
    const response = { status: 'FOUND', account_id: ACCOUNT, run_id, execution_authority: false,
      report: { summary: '<fixture> 研究摘要', executed_at: '2026-12-08T15:30:00+08:00',
        observations: [{ symbol: '002023.SZ', field: '参考价', value: '10.01',
          observed_at: '2026-12-08T15:00:00+08:00', source: 'fixture' }],
        evidence: [{ tool: 'get_quote', ok: true }] } };
    const request = async (path, body) => {
      assert.equal(path, '/api/workbench/local_sandbox_research_report_read');
      assert.deepEqual(body, { account_id: ACCOUNT, run_id });
      return response;
    };
    const result = await lookupWeixinHistory(ACCOUNT, '#' + run_id.toLowerCase(), request);
    const markup = renderWeixinReportLookup(result);
    for (const text of [run_id, ACCOUNT, '不下单', '002023.SZ', 'get_quote', '&lt;fixture&gt;']) {
      assert.ok(markup.includes(text), markup);
    }
    assert.ok(!markup.includes('<fixture>'));
    assert.equal((await lookupWeixinHistory(ACCOUNT, 'invalid', request)).status, 'INVALID_RUN_ID');
    assert.equal((await lookupWeixinHistory(ACCOUNT, run_id, async () => ({ ...response, account_id: 'other' }))).status, 'ACCOUNT_MISMATCH');
    assert.match(renderWeixinReportLookup({ status: 'EXPIRED' }), /超过 30 天/);
  } finally {
    await globalThis.window?.aqnRefreshWorkbench?.();
    Object.assign(globalThis, previous);
  }
});
