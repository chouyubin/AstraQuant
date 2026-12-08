import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/history.js', import.meta.url),
  'utf8',
);
const start = source.indexOf('const BT_SECTION_ID');
const end = source.indexOf('// ---- 运行视图', start);
assert.ok(start >= 0 && end > start, 'submission UI functions are present');
const submissionFunctions = source.slice(start, end);

function makeHarness({ runResponse, statusResponses = [] }) {
  const elements = Object.fromEntries([
    'bt-symbols', 'bt-start', 'bt-end', 'bt-cash', 'bt-clock', 'bt-notes',
    'bt-submit', 'bt-body', 'bt-error', 'bt-symbols-err', 'bt-start-err',
    'bt-end-err', 'bt-cash-err', 'bt-clock-err', 'bt-notes-err',
  ].map((id) => [id, { value: '', innerHTML: '', disabled: false, textContent: '', listeners: {},
    addEventListener(name, callback) { this.listeners[name] = callback; } }]));
  Object.assign(elements, {
    'bt-symbols': { value: '600519.SH' },
    'bt-start': { value: '2026-09-21' },
    'bt-end': { value: '2026-09-25' },
    'bt-cash': { value: '10000' },
    'bt-clock': { value: '600' },
    'bt-notes': { value: '' },
  });
  const runCalls = [];
  const queries = [];
  const started = [];
  let nextStatus = 0;
  const context = {
    console,
    Date,
    elements,
    started,
    // This fixture isolates submission handling. Account changes and late
    // responses use the real scope helpers in test_history_research_execution_ui.
    btCaptureReportScope: () => ({ accountId: 'submission-fixture-account', epoch: 1 }),
    btReportScopeIsCurrent: scope => scope?.accountId === 'submission-fixture-account' && scope.epoch === 1,
    $: (id) => elements[id] || null,
    escapeHtml: (value) => String(value ?? ''),
    backtestRun: async (payload) => {
      runCalls.push(payload);
      return runResponse;
    },
    post: async (path, payload) => {
      queries.push({ path, payload });
      assert.equal(path, '/api/workbench/backtest_submission_status');
      return statusResponses[nextStatus++];
    },
    setTimeout: (callback) => { queueMicrotask(callback); return 1; },
  };
  vm.createContext(context);
  vm.runInContext(`
    let btSubmissionId = null;
    const $ = globalThis.$;
    ${submissionFunctions}
    async function btStartPolling(id) { globalThis.started.push(id); }
    globalThis.submissionUi = { btSubmit, btPollSubmission };
  `, context);
  return { context, runCalls, queries, started, elements };
}

const candidateId = 'bt-20261004T010000Z-candidate';
const actualId = 'bt-20261004T010001Z-deduplicated';

{
  const harness = makeHarness({
    runResponse: {
      status: 'SUBMISSION_PENDING', submission_status: 'COMMITTING',
      submission_id: candidateId, candidate_backtest_id: candidateId,
      backtest_id: null, request_key: 'request-key-original',
      evidence_label: 'CONTROLLED/REPLAY',
    },
    statusResponses: [{
      submission_status: 'COMMITTED', status: 'SUBMISSION_COMMITTED',
      submission_id: candidateId, candidate_backtest_id: candidateId,
      backtest_id: actualId,
      receipt: { backtest_id: actualId, status: 'RUNNING', request_key: 'request-key-original' },
    }],
  });
  await harness.context.submissionUi.btSubmit();
  assert.equal(harness.runCalls.length, 1, 'a pending submission is never resubmitted');
  assert.equal(harness.queries.length, 1);
  assert.equal(harness.queries[0].payload.submission_id, candidateId);
  assert.deepEqual(harness.started, [actualId], 'only the receipt actual ID enters normal status polling');
}

{
  const harness = makeHarness({
    runResponse: {
      status: 'SUBMISSION_UNKNOWN', submission_status: 'UNKNOWN',
      submission_id: candidateId, backtest_id: null,
    },
  });
  await harness.context.submissionUi.btSubmit();
  assert.equal(harness.runCalls.length, 1);
  assert.equal(harness.queries.length, 0);
  assert.deepEqual(harness.started, [], 'UNKNOWN does not guess a backtest ID or auto-retry');
}

{
  const harness = makeHarness({
    runResponse: {
      status: 'SUBMISSION_PENDING', submission_status: 'COMMITTING',
      submission_id: candidateId, backtest_id: null,
    },
    statusResponses: [{
      submission_status: 'UNKNOWN', status: 'SUBMISSION_UNKNOWN',
      submission_id: candidateId, backtest_id: null,
    }],
  });
  await harness.context.submissionUi.btSubmit();
  assert.equal(harness.runCalls.length, 1);
  assert.equal(harness.queries.length, 1);
  assert.deepEqual(harness.started, [], 'UNKNOWN after polling still cannot enter run polling');
}
