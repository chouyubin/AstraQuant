import assert from 'node:assert/strict';
import test from 'node:test';
import { mountAccountReview, renderAccountReview, renderAccountReviewSchedule } from '../src/aq_next/static/js/account-review.js';

const report = () => ({review_id:'AR-one', account_id:'account-a', date:'2026-10-18', generated_at:'2026-10-19T10:00:00+08:00', revision:1, status:'PARTIAL',
  sections:{orders_and_fills:{order_count:null, fill_count:null, fees:{value:null,status:'UNAVAILABLE'}}, judgment_and_deviations:{status:'NOT_CONFIGURED'}, positions:{time_basis:'GENERATION_TIME_SNAPSHOT'}},
  sources:[{owner:'PaperLedgerStore',status:'UNAVAILABLE'}], missing:[{source:'PaperLedgerStore',reason:'LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH'}]});

function dom() {
  const ids = ['block','date','status','generate','load','next','content','list'];
  const nodes = new Map(ids.map(id => [`account-review-${id}`, {value:'',textContent:'',innerHTML:'',disabled:false,handlers:{}, checkValidity:()=>true,
    addEventListener(name, fn) { this.handlers[name] = fn; }, querySelectorAll:()=>[]} ]));
  nodes.get('account-review-block').querySelectorAll = () => ['generate','load','next'].map(id => nodes.get(`account-review-${id}`));
  return {getElementById:id=>nodes.get(id), nodes};
}

test('review preserves unknown facts, advisory boundary and escapes source/model content', () => {
  const data = report();
  data.sections.judgment_and_deviations = {status:'GENERATED',text:'<img src=x onerror=alert(1)>'};
  data.missing[0].reason = '<script>bad</script>';
  const html = renderAccountReview(data);
  assert.match(html, /当日订单 未知/);
  assert.match(html, /未知（来源不完整）/);
  assert.match(html, /不能作为历史日终持仓/);
  assert.match(html, /本人批准/);
  assert.match(html, /&lt;img/);
  assert.doesNotMatch(html, /<img|<script>/);
  assert.match(renderAccountReview(report()), /模型解释尚未生成/);
});

test('mount is passive; explicit generate uses account-bound endpoint and avoids duplicate in-flight calls', async () => {
  const document = dom();
  const calls = [];
  let finish;
  mountAccountReview(document, (path, payload) => {
    calls.push({path,payload});
    return new Promise(resolve => { finish = resolve; });
  });
  assert.equal(calls.length, 0);
  const node = id => document.getElementById(`account-review-${id}`);
  node('date').value = '2026-10-18';
  const running = node('generate').handlers.click();
  await node('generate').handlers.click();
  assert.deepEqual(calls, [{path:'/api/workbench/account_review_generate',payload:{date:'2026-10-18'}}]);
  finish({report:report()});
  await running;
  assert.match(node('content').innerHTML, /account-a/);
  assert.equal(node('generate').disabled, false);
});

test('pagination uses server cursor; failure is shown without automatic retry', async () => {
  const document = dom();
  const calls = [];
  mountAccountReview(document, async (path,payload) => {
    calls.push({path,payload});
    if (calls.length === 1) return {reports:[],next_cursor:'opaque-account-cursor'};
    throw new Error('ACCOUNT_NOT_INITIALIZED');
  });
  const node = id => document.getElementById(`account-review-${id}`);
  await node('load').handlers.click();
  assert.equal(node('next').disabled, false);
  await node('next').handlers.click();
  assert.deepEqual(calls[1].payload, {limit:10,cursor:'opaque-account-cursor'});
  assert.equal(calls.length, 2);
  assert.match(node('status').textContent, /ACCOUNT_NOT_INITIALIZED/);
  assert.match(node('status').textContent, /不会自动重试/);
});


test('generation timeout leaves outcome unknown and offers saved reports without automatic resubmission', async () => {
  const document = dom();
  const calls = [];
  mountAccountReview(document, async (path,payload,options) => {
    calls.push({path,options});
    if (path.endsWith('_generate')) throw Object.assign(new Error('REQUEST_TIMEOUT_UNKNOWN'), {code:'REQUEST_TIMEOUT_UNKNOWN'});
    return {reports:[],next_cursor:null};
  });
  const node = id => document.getElementById(`account-review-${id}`);
  node('date').value = '2026-10-18';
  await node('generate').handlers.click();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].options.timeoutMs, 60_000);
  assert.match(node('status').textContent, /后台可能仍在生成/);
  assert.match(node('status').textContent, /先读取已保存复盘/);
  assert.equal(node('load').disabled, false);
  await node('load').handlers.click();
  assert.equal(calls.length, 2);
  assert.equal(calls[1].options.timeoutMs, 15_000);
});

test('review UAT evidence requires an explicit click and stays bound to the opened report', async () => {
  const document = dom();
  const content = document.getElementById('account-review-content');
  const outcome = {value:'BLOCKED'};
  const note = {value:'报告内容有缺项，无法完成复核。'};
  const uatStatus = {textContent:''};
  content.querySelector = selector => selector === '[data-review-uat-outcome]' ? outcome
    : selector === '[data-review-uat-note]' ? note
      : selector === '[data-review-uat-status]' ? uatStatus : null;
  const reportData = report();
  const originalWindow = globalThis.window;
  const originalFetch = globalThis.fetch;
  globalThis.window = { __AQN_TOKEN:'test-csrf' };
  const uatCalls = [];
  globalThis.fetch = async (url, init = {}) => {
    uatCalls.push({url, body:JSON.parse(init.body), csrf:init.headers['X-AQN-CSRF']});
    const body = String(url).endsWith('user_uat_evidence_options')
      ? {options:[{selection_token:'uat-selection-token-123456',source_ref:'account-review:AR-one',label:'已打开报告'}]}
      : {status:'USER_REPORTED'};
    return {ok:true,status:200,json:async()=>body};
  };
  try {
    mountAccountReview(document, async path => {
      assert.equal(path, '/api/workbench/account_review_generate');
      return {report:reportData};
    }, undefined, () => 'account-a');
    const node = id => document.getElementById(`account-review-${id}`);
    node('date').value = '2026-10-18';
    await node('generate').handlers.click();
    assert.match(content.innerHTML, /data-review-uat/);
    assert.equal(uatCalls.length, 0, 'displaying a report does not sign or fetch UAT evidence');
    const trigger = {closest:selector => selector === '[data-review-uat]' ? {} : null};
    await content.handlers.click({target:trigger,preventDefault(){}});
    assert.equal(uatCalls.length, 2);
    assert.equal(uatCalls[0].url, '/api/workbench/user_uat_evidence_options');
    assert.deepEqual(uatCalls[0].body, {
      schema:'AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1', task_id:'REVIEW',
    });
    assert.equal(uatCalls[0].csrf, 'test-csrf');
    assert.equal(uatCalls[1].url, '/api/workbench/user_uat_confirm_task');
    assert.deepEqual(uatCalls[1].body, {
      schema:'AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1', task_id:'REVIEW',
      outcome:'BLOCKED', user_note:'报告内容有缺项，无法完成复核。',
      evidence_token:'uat-selection-token-123456',
    });
    assert.match(uatStatus.textContent, /用户报告/);
  } finally {
    if (originalWindow === undefined) delete globalThis.window;
    else globalThis.window = originalWindow;
    if (originalFetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = originalFetch;
  }
});

test('unavailable explanation gives reason without interpreting it as generated advice', () => {
  const data = report();
  data.sections.judgment_and_deviations = {status:'BLOCKED',reason:'MODEL_RUNTIME_NOT_QUIESCENT'};
  assert.match(renderAccountReview(data), /研究团队正在执行任务/);
  data.sections.judgment_and_deviations.reason = '<img src=x>';
  const html = renderAccountReview(data);
  assert.match(html, /&lt;img src=x&gt;/);
  assert.doesNotMatch(html, /<img/);
});


test('schedule states distinguish partial saved facts from full success and absent host', () => {
  assert.match(renderAccountReviewSchedule(null), /不能确认/);
  const text = renderAccountReviewSchedule({enabled:true,state:'SUCCESS_PARTIAL',timezone:'Asia/Shanghai',daily_time:'16:00',next_due:'2026-10-20T16:00:00+08:00',last_success:{date:'2026-10-19',report_id:'AR-one'}});
  assert.match(text, /部分来源缺失/);
  assert.match(text, /AR-one/);
  assert.match(text, /2026-10-20/);
});

test('schedule refresh is passive and read-only, with failure shown as unknown', async () => {
  const document = dom();
  for (const id of ['schedule','schedule-refresh']) document.nodes.set(`account-review-${id}`, {textContent:'',disabled:false,handlers:{},addEventListener(name, fn) {this.handlers[name]=fn;}});
  let reads = 0;
  mountAccountReview(document, () => {throw new Error('must not generate');}, async () => {reads++; throw new Error('HOST_UNAVAILABLE');});
  assert.equal(reads, 0);
  await document.getElementById('account-review-schedule-refresh').handlers.click();
  assert.equal(reads, 1);
  const output = document.getElementById('account-review-schedule').textContent;
  assert.match(output, /HOST_UNAVAILABLE/);
  assert.match(output, /不能确认是否已运行/);
});

test('same-date reviews are grouped by revision across pages and older rows stay accessible', async () => {
  const document = dom();
  const older = report();
  const latest = { ...older, review_id:'AR-two', revision:2 };
  mountAccountReview(document, async (_url, {cursor}) => cursor === null
    ? { reports:[older], next_cursor:'next' } : { reports:[latest], next_cursor:null }, undefined, () => 'account-a');
  const node = id => document.getElementById(`account-review-${id}`);
  await node('load').handlers.click();
  await node('next').handlers.click();
  assert.match(node('list').innerHTML, /data-review-id="AR-two"[^>]*>[^<]*最新修订 2<\/button><details><summary>旧修订（1 版）<\/summary><button[^>]*data-review-id="AR-one"/);
  assert.equal(node('next').disabled, true);
});

function clockBlockedReview(reason) {
  const data = report();
  data.sections.close_research = {
    date:data.date, status:'PARTIAL', reason, execution_authority:false, symbols:[{
      symbol:'601899.SH', daily:{status:'UNAVAILABLE', reasons:[reason]},
      news:{status:'PARTIAL', items:[{kind:'OFFICIAL_ANNOUNCEMENT', title:'测试公告',
        publication_date:'2026-10-18', source_host:'example.invalid', source_url:'https://example.invalid/source'}]},
    }],
  };
  data.sections.judgment_and_deviations = {status:'BLOCKED', reason};
  data.missing.push({source:'CloseResearch', reason});
  return data;
}

for (const reason of ['CLOCK_NOT_TRUSTED', 'PAPER_TRUSTED_CLOCK_STALE']) {
  test(`${reason} explains skipped work and keeps the saved announcement visible`, () => {
    const html = renderAccountReview(clockBlockedReview(reason));
    assert.match(html, /本机校时尚未通过.*日线行情未读取.*模型解释未运行/);
    assert.match(html, /已取得的公告.*601899\.SH · 测试公告/);
    assert.match(html, /href="https:\/\/example\.invalid\/source"/);
    assert.ok(!html.includes(reason));
    assert.match(renderAccountReviewSchedule({enabled:true,state:'FAILED',last_error:reason}), /本机校时尚未通过/);
  });
}

test('stale clock is reported without marking available market data or model output missing', () => {
  const data = clockBlockedReview('PAPER_TRUSTED_CLOCK_STALE');
  data.sections.close_research.symbols[0].daily = {
    status:'PARTIAL', reasons:['PAPER_TRUSTED_CLOCK_STALE'], fields:{close:{trade_date:data.date, value:'10.00'}},
  };
  data.sections.judgment_and_deviations = {status:'GENERATED', text:'已生成的解释'};
  const html = renderAccountReview(data);
  assert.match(html, /本机校时尚未通过/);
  assert.match(html, /已生成的解释/);
  assert.match(html, /已取得的公告/);
  assert.doesNotMatch(html, /日线行情未读取|模型解释未运行|PAPER_TRUSTED_CLOCK_STALE/);
});

test('unverified local clock close research shows f295c77 fields, display-only daily tag, separated media, relevance, and refresh button triggers refresh_if_changed', async () => {
  const data = report();
  data.sections.close_research = {
    date: data.date, status: 'PARTIAL', execution_authority: false,
    reason: 'PROBE_TIMEOUT',
    clock_basis: 'LOCAL_SYSTEM_CLOCK_UNVERIFIED', observation_clock_basis: 'LOCAL_SYSTEM_CLOCK_UNVERIFIED',
    clock_trust: 'UNVERIFIED', clock_fallback_reason: 'PROBE_TIMEOUT',
    daily_finality: 'UNVERIFIED', point_in_time_qualified: false,
    omitted_symbol_count: 2, omitted_news_symbol_count: 2, omitted_news_reason: 'ACCOUNT_REVIEW_NEWS_SCOPE_LIMIT',
    symbols: [{
      symbol: '601899.SH',
      daily: {
        status: 'PARTIAL', model_input_authorized: false, source_received_at: '2026-10-18T16:01:00+08:00',
        fields: { open: { value: '16.10' }, high: { value: '16.50' }, low: { value: '16.00' }, close: { value: '16.42' } },
      },
      news: {
        status: 'PARTIAL',
        items: [
          { kind: 'OFFICIAL_ANNOUNCEMENT', title: '公告标题', relevance: 'ISSUER_CODE_MATCH', publication_date: '2026-10-18', source_host: 'cninfo.com.cn', source_url: 'https://cninfo.com.cn/doc' },
          { kind: 'MEDIA', title: '媒体报道标题', relevance: 'TITLE_MATCH', publication_date: null, source_host: 'eastmoney.com', source_url: 'https://eastmoney.com/a/1.html' },
        ],
      },
    }],
  };
  data.sections.judgment_and_deviations = { status: 'GENERATED', text: '基于日线的复盘解释' };
  data.missing = [
    { source: 'TrustedClock', reason: 'PROBE_TIMEOUT' },
    { source: 'CloseResearch', reason: 'ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE' },
  ];
  const html = renderAccountReview(data);
  assert.match(html, /本机未验证时间采集（日线终态未核验，非正式 PIT 截点），仅供观察复盘，不具模拟下单执行权/);
  assert.match(html, /盘后日线摘要.*601899\.SH · 收盘 16\.42.*仅展示留存日线（未送入模型）/);
  assert.match(html, /已取得的公告[\s\S]*601899\.SH · 公告标题[\s\S]*发行人代码匹配/);
  assert.match(html, /盘后媒体与公开报道[\s\S]*601899\.SH · 媒体报道标题[\s\S]*日期未知[\s\S]*标题匹配/);
  assert.match(html, /另有 2 只配置标的超出单轮覆盖上限/);
  assert.match(html, /可信时钟：本机校时尚未通过/);
  assert.match(html, /盘后研究：缺少当日采集留存的日线数据/);
  assert.match(html, /基于日线的复盘解释/);
  assert.ok(!html.includes('PROBE_TIMEOUT'));

  const document = dom();
  document.nodes.set('account-review-refresh', { value: '', textContent: '', innerHTML: '', disabled: false, handlers: {}, addEventListener(n, fn) { this.handlers[n] = fn; } });
  const calls = [];
  mountAccountReview(document, async (path, payload) => {
    calls.push({ path, payload });
    return { report: { ...data, revision: 2 } };
  }, undefined, () => 'account-a');
  document.getElementById('account-review-date').value = '2026-10-18';
  await document.getElementById('account-review-refresh').handlers.click();
  assert.deepEqual(calls, [{ path: '/api/workbench/account_review_generate', payload: { date: '2026-10-18', refresh_if_changed: true } }]);
  assert.match(document.getElementById('account-review-status').textContent, /手动检查与补报（修订 2）/);
});
