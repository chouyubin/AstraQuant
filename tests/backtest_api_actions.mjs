import assert from 'node:assert/strict';
import {
  backtestRun,
  backtestStatus,
  backtestReport,
  backtestStop,
  pollBacktestUntilTerminal,
} from '../src/aq_next/static/js/api.js';

// Contract test for the B6/PLAN C1 backtest API family.  Every transport is a
// mock: zero real network.  Assertions observe the exact URL, payload, CSRF
// header and the parsed response fields, plus the poll state machine.
globalThis.window = { __AQN_TOKEN: 'csrf-token' };

const originalSetTimeout = globalThis.setTimeout;
const waits = [];
// Deterministic polling: the interval sleep resolves on the microtask queue,
// so the state machine advances without real time passing.
globalThis.setTimeout = (resolve, milliseconds) => {
  waits.push(milliseconds);
  queueMicrotask(resolve);
};

const calls = [];
let replies = [];
globalThis.fetch = async (path, options) => {
  calls.push({
    path,
    method: options.method,
    csrf: options.headers['X-AQN-CSRF'],
    contentType: options.headers['Content-Type'],
    body: JSON.parse(options.body),
  });
  const reply = replies.shift();
  assert.ok(reply, 'an unexpected extra request was sent');
  return { ok: reply.ok ?? true, status: reply.status ?? 200, json: async () => reply.body };
};

const replyWith = (body, overrides = {}) => ({ body, ...overrides });

const RUN_RESPONSE = {
  backtest_id: 'bt-20261001T143000Z-1a2b3c4d',
  status: 'RUNNING',
  request_key: 'btreq-' + 'a'.repeat(64),
  deduplicated: false,
  profile_path: 'data/backtest/bt-20261001T143000Z-1a2b3c4d',
  report_path: null,
  clock_speed: 600,
  evidence_label: 'CONTROLLED/REPLAY',
  data_gap: [],
};

const STATUS_RESPONSE = {
  backtest_id: 'bt-20261001T143000Z-1a2b3c4d',
  status: 'RUNNING',
  failure_code: null,
  replay_clock: '2026-09-15T09:30:00+08:00',
  days_total: 120,
  days_done: 7,
  research_calls: 7,
  orders_filled: 2,
  discarded_after_stop: 0,
  data_gap_count: 1,
  request_key: 'btreq-' + 'a'.repeat(64),
  profile_path: 'data/backtest/bt-20261001T143000Z-1a2b3c4d',
  report_path: null,
  evidence_label: 'CONTROLLED/REPLAY',
  data_gap: [{ symbol: '600000.SH', date: '2026-08-03', reason: 'NO_EVENT_CANDIDATE' }],
};

const REPORT_RESPONSE = {
  backtest_id: 'bt-20261001T143000Z-1a2b3c4d',
  request_key: 'btreq-' + 'a'.repeat(64),
  evidence_label: 'CONTROLLED/REPLAY',
  report_path: 'data/backtest/bt-20261001T143000Z-1a2b3c4d/reports/report-bt-20261001T143000Z-1a2b3c4d.json',
  period: { start_date: '2026-06-01', end_date: '2026-09-30' },
  initial_cash: 100000.0,
  final_equity: 103215.4,
  return_pct: 3.2154,
};

const STOP_RESPONSE = {
  backtest_id: 'bt-20261001T143000Z-1a2b3c4d',
  status: 'RUNNING',
  stop_accepted: true,
  stop_requested: true,
  evidence_label: 'CONTROLLED/REPLAY',
  command_key: 'stop-cmd-1',
};

const RUN_PAYLOAD = {
  symbols: ['600000.SH', '000001.SZ'],
  universe: 'EXPLICIT',
  start_date: '2026-06-01',
  end_date: '2026-09-30',
  initial_cash: 100000.0,
  clock_speed: 600,
  data_binding_id: 'EFINANCE',
  notes: 'contract probe',
};

try {
  // -- backtest_run: URL / payload passthrough / CSRF / response fields ----
  calls.length = 0;
  replies = [replyWith(RUN_RESPONSE)];
  const run = await backtestRun(RUN_PAYLOAD);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/workbench/backtest_run');
  assert.equal(calls[0].method, 'POST');
  assert.equal(calls[0].csrf, 'csrf-token');
  assert.equal(calls[0].contentType, 'application/json');
  assert.deepEqual(calls[0].body, RUN_PAYLOAD, 'run payload must reach the server verbatim');
  // Field-by-field response parsing (C1-B).
  assert.equal(run.backtest_id, 'bt-20261001T143000Z-1a2b3c4d');
  assert.equal(run.status, 'RUNNING');
  assert.equal(run.request_key, 'btreq-' + 'a'.repeat(64));
  assert.equal(run.deduplicated, false);
  assert.equal(run.profile_path, 'data/backtest/bt-20261001T143000Z-1a2b3c4d');
  assert.equal(run.report_path, null);
  assert.equal(run.clock_speed, 600);
  assert.equal(run.evidence_label, 'CONTROLLED/REPLAY');
  assert.deepEqual(run.data_gap, []);

  // -- idempotent reuse: deduplicated=true is silent success, no new run ----
  calls.length = 0;
  replies = [replyWith({ ...RUN_RESPONSE, deduplicated: true, status: 'RUNNING' })];
  const dedup = await backtestRun(RUN_PAYLOAD);
  assert.equal(calls.length, 1, 'a deduplicated hit still only sends one request');
  assert.equal(dedup.deduplicated, true);
  assert.equal(dedup.backtest_id, RUN_RESPONSE.backtest_id, 'the reused identity is the same run');
  assert.equal(dedup.status, 'RUNNING');
  // The caller must be able to consume it as a normal result: no throw above,
  // no synthetic rejection, and the response stays byte-faithful.
  assert.deepEqual(dedup, { ...RUN_RESPONSE, deduplicated: true });

  // -- backtest_status: exact input shape + status view parsing (C1-C) -----
  calls.length = 0;
  replies = [replyWith(STATUS_RESPONSE)];
  const status = await backtestStatus('bt-20261001T143000Z-1a2b3c4d');
  assert.equal(calls[0].path, '/api/workbench/backtest_status');
  assert.deepEqual(calls[0].body, { backtest_id: 'bt-20261001T143000Z-1a2b3c4d' },
    'status input carries exactly the backtest_id and nothing else');
  assert.equal(status.status, 'RUNNING');
  assert.equal(status.failure_code, null);
  assert.equal(status.replay_clock, '2026-09-15T09:30:00+08:00');
  assert.equal(status.days_total, 120);
  assert.equal(status.days_done, 7);
  assert.equal(status.research_calls, 7);
  assert.equal(status.orders_filled, 2);
  assert.equal(status.discarded_after_stop, 0);
  assert.equal(status.data_gap_count, 1);
  assert.deepEqual(status.data_gap, STATUS_RESPONSE.data_gap);

  // -- backtest_report: exact input shape + report projection (C1-D) -------
  calls.length = 0;
  replies = [replyWith(REPORT_RESPONSE)];
  const report = await backtestReport('bt-20261001T143000Z-1a2b3c4d');
  assert.equal(calls[0].path, '/api/workbench/backtest_report');
  assert.deepEqual(calls[0].body, { backtest_id: 'bt-20261001T143000Z-1a2b3c4d' });
  assert.equal(report.evidence_label, 'CONTROLLED/REPLAY');
  assert.equal(report.initial_cash, 100000.0);
  assert.equal(report.final_equity, 103215.4);
  assert.equal(report.return_pct, 3.2154);
  assert.deepEqual(report.period, { start_date: '2026-06-01', end_date: '2026-09-30' });

  // -- backtest_stop: command_key rides the intervention channel -----------
  calls.length = 0;
  replies = [replyWith(STOP_RESPONSE)];
  const stop = await backtestStop('bt-20261001T143000Z-1a2b3c4d', 'stop-cmd-1');
  assert.equal(calls[0].path, '/api/workbench/backtest_stop');
  assert.deepEqual(calls[0].body, {
    command_key: 'stop-cmd-1',
    backtest_id: 'bt-20261001T143000Z-1a2b3c4d',
  }, 'stop payload is the command identity plus the run id');
  assert.equal(stop.stop_accepted, true);
  assert.equal(stop.status, 'RUNNING');
  assert.equal(stop.evidence_label, 'CONTROLLED/REPLAY');

  // -- poll state machine: RUNNING -> RUNNING -> COMPLETED (three beats) ---
  calls.length = 0;
  waits.length = 0;
  replies = [
    replyWith({ ...STATUS_RESPONSE, status: 'RUNNING', days_done: 1 }),
    replyWith({ ...STATUS_RESPONSE, status: 'RUNNING', days_done: 2 }),
    replyWith({ ...STATUS_RESPONSE, status: 'COMPLETED', days_done: 120, report_path: REPORT_RESPONSE.report_path }),
  ];
  const terminal = await pollBacktestUntilTerminal('bt-20261001T143000Z-1a2b3c4d', { intervalMs: 10, timeoutMs: 60000 });
  assert.equal(calls.length, 3, 'exactly one status request per beat');
  for (const call of calls) assert.equal(call.path, '/api/workbench/backtest_status');
  assert.deepEqual(waits, [10, 10], 'the interval sleep happens exactly between beats');
  assert.equal(terminal.status, 'COMPLETED', 'the terminal beat is the resolved value');
  assert.equal(terminal.days_done, 120);
  assert.equal(terminal.report_path, REPORT_RESPONSE.report_path);

  // PAUSED is not terminal: polling continues until a real terminal state.
  calls.length = 0;
  waits.length = 0;
  replies = [
    replyWith({ ...STATUS_RESPONSE, status: 'PAUSED' }),
    replyWith({ ...STATUS_RESPONSE, status: 'FAILED', failure_code: 'BUDGET_EXHAUSTED' }),
  ];
  const failed = await pollBacktestUntilTerminal('bt-20261001T143000Z-1a2b3c4d', { intervalMs: 5, timeoutMs: 60000 });
  assert.equal(calls.length, 2, 'PAUSED keeps polling');
  assert.equal(failed.status, 'FAILED');
  assert.equal(failed.failure_code, 'BUDGET_EXHAUSTED');

  // -- timeout path: a recognisable error, never a silent hang -------------
  calls.length = 0;
  waits.length = 0;
  replies = [replyWith({ ...STATUS_RESPONSE, status: 'RUNNING' })];
  await assert.rejects(
    pollBacktestUntilTerminal('bt-20261001T143000Z-1a2b3c4d', { intervalMs: 5, timeoutMs: 0 }),
    (error) => {
      assert.equal(error.code, 'BACKTEST_POLL_TIMEOUT');
      assert.equal(error.backtest_id, 'bt-20261001T143000Z-1a2b3c4d');
      assert.equal(error.lastStatus.status, 'RUNNING', 'the last observed status is attached');
      return true;
    },
  );
  assert.equal(calls.length, 1, 'the timeout is judged after the pending beat, without extra requests');

  // -- error passthrough: code + subcode survive the web flattening --------
  calls.length = 0;
  replies = [{ ok: false, status: 422, body: { error: 'BACKTEST_REQUEST_INVALID: symbols must be a list [INVALID_SYMBOLS]' } }];
  await assert.rejects(backtestRun({ start_date: 'x' }), (error) => {
    assert.equal(error.status, 422);
    assert.equal(error.code, 'BACKTEST_REQUEST_INVALID');
    assert.equal(error.subcode, 'INVALID_SYMBOLS');
    assert.match(error.message, /BACKTEST_REQUEST_INVALID/);
    return true;
  });

  // A refusal code without a subcode still parses cleanly: subcode stays
  // absent rather than being fabricated as an empty string.
  replies = [{ ok: false, status: 422, body: { error: 'BACKTEST_RUN_NOT_FOUND: unknown backtest_id bt-x' } }];
  await assert.rejects(backtestStatus('bt-x'), (error) => {
    assert.equal(error.code, 'BACKTEST_RUN_NOT_FOUND');
    assert.equal(error.subcode, undefined);
    return true;
  });

  // The server's own code field (when present) wins over text parsing.
  replies = [{ ok: false, status: 422, body: { error: 'BACKTEST_DATA_GAP: no history rows', code: 'BACKTEST_DATA_GAP' } }];
  await assert.rejects(backtestRun({ symbols: ['600000.SH'] }), (error) => {
    assert.equal(error.code, 'BACKTEST_DATA_GAP');
    assert.equal(error.subcode, undefined);
    return true;
  });

  // Refusals propagate through the poll loop with their code intact.
  replies = [{ ok: false, status: 422, body: { error: 'BACKTEST_RUN_NOT_FOUND: unknown backtest_id bt-x' } }];
  await assert.rejects(pollBacktestUntilTerminal('bt-x', { intervalMs: 5, timeoutMs: 1000 }), (error) => {
    assert.equal(error.code, 'BACKTEST_RUN_NOT_FOUND');
    return true;
  });

  // Invalid poll options are rejected before any request is sent.
  calls.length = 0;
  await assert.rejects(pollBacktestUntilTerminal('bt-x', { intervalMs: -1 }), TypeError);
  await assert.rejects(pollBacktestUntilTerminal('bt-x', { timeoutMs: Number.NaN }), TypeError);
  assert.equal(calls.length, 0, 'option validation happens before any network call');
} finally {
  globalThis.setTimeout = originalSetTimeout;
}
console.log('backtest api actions: four-action contract, dedup silence, poll state machine, timeout and code/subcode passthrough passed');
