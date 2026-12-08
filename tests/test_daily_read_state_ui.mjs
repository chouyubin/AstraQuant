// Controlled rendering checks for original daily account-read and committed-order states.
// The fixtures preserve backend DTO shapes and grant no data or execution rights.
import assert from 'node:assert/strict';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);
globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, removeEventListener() {}, scrollTo() {} };
globalThis.crypto ??= { randomUUID: () => 'daily-read-ui-test' };
globalThis.document = {
  hidden: false, visibilityState: 'visible', getElementById: () => null,
  querySelector: () => null, querySelectorAll: () => [], addEventListener() {}, removeEventListener() {},
};
globalThis.fetch = async () => ({ ok: true, status: 200, async json() {
  return { symbol: '600000.SH', instrument_id: 'CN.SH.600000', interval: '1d', bars: [], quote: null, data: {} };
} });

const { renderHome } = await import(new URL('views/home.js', staticRoot));
const { renderResearchFollowup, renderAllMarketResearchOutcome } = await import(new URL('views/research-outcome.js', staticRoot));
const { dailySourceGuidance } = await import(new URL('terminal/daily-source-guidance.js', staticRoot));

const DAILY_TIMING = 'NEXT_TRADING_DAY_DAILY_OPEN@1';
// Isolated synthetic account fixture; no product profile or real ledger is read.
const homeState = (orders) => ({
  stage: 'ENGINEERING_VALIDATION', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
  snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
  runtime: { ledger_capability: true, ledger: {
    account_id: 'daily-read-ui-account', version: 3, initial_cash: '100000.00',
    cash: '100000.00', available_cash: '100000.00', new_enabled: true, paused: false,
    lots: [], orders,
  } },
  application: { status: 'READY', mode: 'PAPER', broker_capability: false, live_capability: false },
  scheduler: null, validation: null,
  account_setup: { status: 'INITIALIZED', can_initialize: false,
    account: { account_id: 'daily-read-ui-account', initial_cash: '100000.00' } },
  account_configuration: { status: 'CONFIGURED', configuration: { symbols: ['600000.SH'] } },
  account_assembly: { status: 'ASSEMBLED', assembly: {} },
  model_settings: { enabled: false }, research_team: { status: 'NO_TEAM_RUN_YET' },
});

const dailyStatus = (kind, code) => ({
  kind, origin: 'OBSERVED_FREE', definition: 'LOCAL_DAILY_EVIDENCE_STATUS', code,
  instrument_id: 'CN.SH.600000', target_date: '2026-11-05', policy_id: 'NEXT_TRADING_DAY_DAILY_OPEN@1',
  timing_policy_id: DAILY_TIMING, available_at: '2026-11-05T15:35:00+08:00',
  execution_policy_digest: 'controlled-fixture-only',
});

const groups = new Set(process.argv.slice(2).length ? process.argv.slice(2) : ['home', 'research', 'unknown']);
assert.ok(groups.size && [...groups].every(group => ['home', 'research', 'unknown'].includes(group)));

if (groups.has('home')) {
  const html = await renderHome(homeState({
    pending: {
      order_id: 'pending', state: 'AWAITING_EVIDENCE', accepted_at: '2026-11-04T10:00:00+08:00',
      terms: { timing_policy_id: DAILY_TIMING, instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
      result: { reason: 'MISSING', evidence: dailyStatus('MISSING', 'DAILY_OPEN_SOURCE_EVIDENCE_MISSING') },
    },
    conflict: {
      order_id: 'conflict', state: 'UNRESOLVED', accepted_at: '2026-11-04T10:01:00+08:00',
      terms: { timing_policy_id: DAILY_TIMING, instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
      result: { reason: 'CONFLICT', evidence: dailyStatus('CONFLICT', 'DAILY_OPEN_SOURCE_EVIDENCE_INVALID<script>alert("x")</script>') },
    },
  }));
  assert.match(html, /三股免 Key 历史日线/);
  assert.match(html, /002023\.SZ/);
  assert.match(html, /601899\.SH/);
  assert.match(html, /603992\.SH/);
  assert.match(html, /href="\/settings\.html\?provider=TICKFLOW"/);
  assert.match(html, /不授权模型输入、Paper 资格、订单或成交撮合/);
  assert.match(html, /可用资金/);
  assert.match(html, /100,000(?:\.00)?/);
  assert.match(html, /日线开盘证据待核验/);
  assert.match(html, /原委托与预留仍按账本保留；当前没有成交确认/);
  assert.match(html, /15:35（Asia\/Shanghai）只是最早具备读取资格的时点，不保证数据届时到达/);
  assert.match(html, /DAILY_OPEN_SOURCE_EVIDENCE_MISSING/);
  assert.match(html, /日线开盘证据存在冲突，成交未确认/);
  assert.match(html, /原始原因码：DAILY_OPEN_SOURCE_EVIDENCE_INVALID&lt;script&gt;/);
  assert.match(html, /&quot;definition&quot;:\s*&quot;LOCAL_DAILY_EVIDENCE_STATUS&quot;/);
  assert.doesNotMatch(html, /<script>alert\("x"\)<\/script>/);
}

if (groups.has('research')) {
  assert.match(dailySourceGuidance('DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN'), /原交易日历/);
  assert.equal(dailySourceGuidance('DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN_EXTRA'), null,
    'guidance uses exact codes only');
  const followup = renderResearchFollowup({ research_team: { source_refresh: {
    status: 'WAITING', reason_code: 'DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN',
    model_input_authorized: false, trade_eligible: false, hold_eligible: false, orders_created: 0,
  } } });
  assert.match(followup, /账户日线状态：等待中/);
  assert.match(followup, /请核对账户已发布的日历版本及其来源/);
  assert.match(followup, /日线状态码：WAITING/);
  assert.match(followup, /日线原因码：DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN/);

  const outcome = renderAllMarketResearchOutcome({ scheduler: { last_task: {
    task_key: 'controlled-daily-scope-failure', status: 'FAILED', outcome: {
      status: 'FAILED', runner_reason: 'DAILY_SCOPE_ACCOUNT_UNIVERSE_UNKNOWN',
      research_scope: { scope_status: 'WAITING', reason_code: 'DAILY_RISK_OBSERVATION_CALENDAR_TAIL_UNKNOWN' },
    },
  } }, account_setup: { account: { account_id: 'daily-read-ui-account' } } });
  assert.match(outcome, /账户日线范围状态：等待中/);
  assert.match(outcome, /原交易日历未提供判定参考有效期所需的下一交易日/);
  assert.match(outcome, /账户日线状态：本轮失败/);
  assert.match(outcome, /不能用当前股票范围替代历史范围/);
  assert.match(outcome, /日线原因码：DAILY_SCOPE_ACCOUNT_UNIVERSE_UNKNOWN/);

  const scopeOutcome = (scope) => ({scheduler: {last_task: {
    task_key: 'daily-scope', status: 'SUCCEEDED', outcome: {
      research_scope: scope,
      intent_summaries: [{instrument_id: 'CN.SH.600000', action: 'HOLD', rationale: 'RECORDED_HOLD'}],
      automatic_acceptance: 'COMPLETED',
      automatic_acceptances: [{instrument_id: 'CN.SH.600000', status: 'HOLD'}],
    },
  }}});
  for (const oldScope of [undefined, {}, {
    authorized_count: 5000, candidate_count: 8, fresh_count: 8,
    screened_symbols: ['CN.SH.600000'],
  }]) {
    const oldHtml = renderAllMarketResearchOutcome(scopeOutcome(oldScope));
    assert.match(oldHtml, /本次完成范围未提供/);
    assert.match(oldHtml, /本次排除范围未提供/);
    assert.doesNotMatch(oldHtml, /本次完成研究：\d|未进入完整研究：\d|完整子集完成/);
    assert.match(oldHtml, /RECORDED_HOLD/, 'legacy explicit intents remain compatible, but cannot establish scope');
  }
  const completeHtml = renderAllMarketResearchOutcome(scopeOutcome({completed_instruments: ['CN.SH.600000']}));
  assert.match(completeHtml, /研究状态：已完成/, 'original full-success DTO has no outcome.status');
  assert.match(completeHtml, /本次完成研究：1 只/);
  assert.match(completeHtml, /本次排除范围未提供/);
  assert.doesNotMatch(completeHtml, /未进入完整研究：0 只|完整子集完成/);

  for (const taskStatus of ['RUNNING', 'PENDING', 'UNKNOWN', undefined]) {
    for (const outcomeStatus of [undefined, 'SUCCEEDED', 'COMPLETED']) {
      const unfinished = scopeOutcome({completed_instruments: ['CN.SH.600000']});
      unfinished.scheduler.last_task.status = taskStatus;
      unfinished.scheduler.last_task.outcome.status = outcomeStatus;
      const unfinishedHtml = renderAllMarketResearchOutcome(unfinished);
      assert.match(unfinishedHtml, /研究状态：未知/);
      assert.doesNotMatch(unfinishedHtml, /本次完成研究：1 只/,
        'an unfinished or unknown task cannot inherit a completed claim from residual outcome fields');
    }
  }

  const partialScope = {analysis_status: 'PARTIAL_SCOPE', completed_instruments: ['CN.SH.600000'],
    unavailable: [{instrument_id: 'CN.SZ.000001', kind: 'FINANCIAL'}]};
  for (const patch of [
    {completed_instruments: null}, {completed_instruments: 'CN.SH.600000'},
    {completed_instruments: [null]}, {completed_instruments: ['CN.SH.600000', 'CN.SH.600000']},
    {completed_instruments: []}, {unavailable: null}, {unavailable: {}},
    {unavailable: [null]}, {unavailable: [{instrument_id: 'CN.SZ.000001'}]},
    {unavailable: []}, {unavailable: [{instrument_id: 'CN.SH.600000', kind: 'FINANCIAL'}]},
  ]) {
    const invalidHtml = renderAllMarketResearchOutcome(scopeOutcome({...partialScope, ...patch}));
    assert.match(invalidHtml, /部分范围待确认/);
    assert.doesNotMatch(invalidHtml, /完整子集完成|RECORDED_HOLD|HOLD 回执|research-outcome-intent|自动接受处理完成/);
  }
  const injectedHtml = renderAllMarketResearchOutcome(scopeOutcome({
    ...partialScope,
    completed_instruments: ['<img src=x onerror="bad">'],
    unavailable: [{instrument_id: '<svg onload="bad">', kind: '<script>bad</script>'}],
  }));
  assert.match(injectedHtml, /&lt;img src=x onerror=&quot;bad&quot;&gt;/);
  assert.match(injectedHtml, /&lt;svg onload=&quot;bad&quot;&gt;/);
  assert.match(injectedHtml, /证据领域未知（&lt;script&gt;bad&lt;\/script&gt;）/);
  assert.doesNotMatch(injectedHtml, /<img|<svg|<script|data-act=/);

  const failedScopeState = scopeOutcome(partialScope);
  failedScopeState.account_setup = {account: {account_id: 'scope-failure-account'}};
  failedScopeState.scheduler.last_task.status = 'FAILED';
  Object.assign(failedScopeState.scheduler.last_task.outcome, {
    status: 'FAILED', task_id: 'daily-scope', team_run_id: 'TEAMRUN2-' + 'a'.repeat(24),
    team_binding_hash: 'b'.repeat(64), snapshot_id: 'scope-snapshot', snapshot_hash: 'c'.repeat(64),
    team_run_status: 'BLOCKED', runner_reason: 'TEAM_REQUIRED_EVIDENCE_UNAVAILABLE',
  });
  const failedScopeHtml = renderAllMarketResearchOutcome(failedScopeState);
  assert.match(failedScopeHtml, /本轮失败或被阻断，不能确认完整研究范围/);
  assert.match(failedScopeHtml, /CN.SZ.000001：财务证据缺失或不可用/);
  assert.match(failedScopeHtml, /data-account-id="scope-failure-account"/);
  assert.match(failedScopeHtml, /data-act="archive-locate-team-run"/);
  assert.match(failedScopeHtml, /data-team-snapshot-id="scope-snapshot"/);
  assert.doesNotMatch(failedScopeHtml, /完整子集完成|RECORDED_HOLD|HOLD 回执|research-outcome-intent|自动接受处理完成|本次完成研究：1/);
}

if (groups.has('unknown')) {
  const unknown = renderResearchFollowup({ research_team: { source_refresh: {
    status: 'FAILED', reason_code: { code: 'DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN<script>', detail: '<raw>' },
    model_input_authorized: false, trade_eligible: false, hold_eligible: false, orders_created: 0,
  } } });
  assert.match(unknown, /存在尚未识别的原因/);
  assert.match(unknown, /&quot;code&quot;:&quot;DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN&lt;script&gt;&quot;/);
  assert.match(unknown, /&quot;detail&quot;:&quot;&lt;raw&gt;&quot;/);
  assert.doesNotMatch(unknown, /请核对账户已发布的日历版本及其来源/);

  const malformedHome = await renderHome(homeState({
    unknown: {
      order_id: 'unknown', state: 'AWAITING_EVIDENCE', accepted_at: '2026-11-04T10:02:00+08:00',
      terms: { timing_policy_id: DAILY_TIMING, instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
      result: { reason: 'CONFLICT', evidence: dailyStatus('MISSING', 'DAILY_OPEN_SOURCE_EVIDENCE_MISSING') },
    },
    minute: {
      order_id: 'minute', state: 'ACCEPTED', accepted_at: '2026-11-04T10:03:00+08:00',
      terms: { instrument_id: 'CN.SH.600000', side: 'BUY', quantity: 100, limit_price: '10.00' },
    },
  }));
  assert.match(malformedHome, /日线委托处理状态未知/);
  assert.match(malformedHome, /DAILY_OPEN_SOURCE_EVIDENCE_MISSING/);
  assert.doesNotMatch(malformedHome, /15:35（Asia\/Shanghai）只是最早具备读取资格的时点/,
    'a mismatched evidence state does not inherit guidance for a valid MISSING state');
  assert.doesNotMatch(malformedHome, /<script>alert\("x"\)<\/script>/);
  assert.equal((malformedHome.match(/查看日线委托原始证据/g) || []).length, 1,
    'a minute/default order keeps its original rendering');
}

console.log(`Daily read-state UI groups: ${[...groups].join(', ')} PASS`);
