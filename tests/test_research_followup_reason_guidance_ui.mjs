// Read-only follow-up guidance through the original production renderer.
// Controlled DTOs do not certify source rights, model readiness, or trading.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

let fetches = 0;
globalThis.fetch = () => { fetches++; throw new Error('Guidance rendering must not perform requests'); };
const { renderResearchFollowup } = await import('../src/aq_next/static/js/views/research-outcome.js');
const boundary = {model_input_authorized:false,trade_eligible:false,hold_eligible:false,orders_created:0};
const source = patch => ({...boundary,status:'NOT_READY',...patch});
const limited = patch => ({...boundary,status:'NOT_READY',...patch});
const render = (field,value,location = 'top') => renderResearchFollowup(location === 'top'
  ? {research_team:{[field]:value}} : {application:{research_team:{[field]:value}}});
const routeSource = readFileSync(new URL('../src/aq_next/static/js/router.js', import.meta.url), 'utf8');
const routes = new Set([...routeSource.matchAll(/href:\s*['"]([^'"]+)['"]/g)].map(match => match[1]));
const terminalSource = readFileSync(new URL('../src/aq_next/static/js/terminal.js', import.meta.url), 'utf8');
const terminalOrder = terminalSource.match(/const ORDER = \[([^\]]+)\]/)?.[1] || '';
const terminalViews = new Set([...terminalOrder.matchAll(/['"]([^'"]+)['"]/g)].map(match => match[1]));
const seenLinks = new Set();

// Exclude collapsed details, including nested details, when checking that
// plain-language guidance is understandable without opening technical data.
function visibleHtml(html) {
  let cursor = 0, depth = 0, result = '';
  for (const tag of html.matchAll(/<\/?details\b[^>]*>/g)) {
    if (depth === 0) result += html.slice(cursor, tag.index);
    depth += tag[0].startsWith('</') ? -1 : 1;
    assert.ok(depth >= 0, 'details tags stay balanced');
    cursor = tag.index + tag[0].length;
  }
  assert.equal(depth, 0, 'all details elements close');
  return result + html.slice(cursor);
}

const guidanceCards = html => (html.match(/<article class="research-reason-guidance">[\s\S]*?<\/article>/g) || []).join('');

function assertReadOnly(html) {
  assert.doesNotMatch(html, /<button\b|<form\b|data-act\s*=|\bon[a-z]+\s*=|javascript:|<script\b|<iframe\b/i);
  for (const match of html.matchAll(/<a\b[^>]*\bhref=["']([^"']+)["'][^>]*>/g)) {
    const href = match[1];
    const [page,anchor] = href.split('#');
    assert.ok(!href.includes('?') && !href.includes('&') && !href.includes(':'), href);
    if (page === '/app') {
      // The real HTTP entry/explicit-mode contract is exercised separately
      // in test_terminal_mode_offline_http.py, not by a dispatcher spelling.
      assert.ok(terminalViews.has((anchor || '').replace(/^\//,'')), `Existing terminal view required: ${href}`);
      seenLinks.add(href);
      continue;
    }
    assert.ok(routes.has(page), `Guidance must use an existing shell route: ${href}`);
    const pageHtml = readFileSync(new URL('../src/aq_next/static' + page, import.meta.url), 'utf8');
    if (anchor) {
      const ids = new Set([...pageHtml.matchAll(/\bid=["']([^"']+)["']/g)].map(item => item[1]));
      assert.ok(ids.has(anchor), `Guidance anchor must exist in its actual page: ${href}`);
    }
    seenLinks.add(href);
  }
  assert.equal(fetches,0);
}

function assertGuidance(field,code,expectations,patch = {}) {
  const value = (field === 'source_refresh' ? source : limited)({reason_code:code,...patch});
  const before = JSON.stringify(value);
  for (const location of ['top','application']) {
    const html = render(field,value,location);
    assertReadOnly(html);
    const visible = visibleHtml(html);
    for (const expected of expectations) assert.match(visible,expected,`${field}: ${code}`);
    assert.ok(html.includes(code), 'technical details retain the precise original reason');
    assert.ok(!visible.includes(code), 'technical reason codes do not replace plain-language guidance');
    assert.match(visible,/影响/);
    assert.match(visible,/下一步/);
  }
  assert.equal(JSON.stringify(value),before,'rendering must not change backend state');
}

const knownCases = [
  ['source_refresh','ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED',
    [/采集许可校验尚未配置/,/本次来源请求不能开始/,/保存设置或等待重试不能补齐/]],
  ['source_refresh','DATA_AUTHORIZATION_UNAVAILABLE',
    [/本次来源采集许可未确认/,/来源权利方与维护者确认/,/连接成功不能替代采集许可/]],
  ['limited_analysis','SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED',
    [/模型输入用途校验尚未登记/,/即使已保存/,/逐字段模型输入用途许可/,/数据源设置不能授予/]],
  ['limited_analysis','MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED',
    [/部分材料未获模型输入用途许可/,/证券、领域或字段/,/采集成功和本地保存都不能替代用途许可/]],
  ['limited_analysis','PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY',
    [/模型配置或凭据绑定不可用/,/对应角色无法使用/,/五角色主备模型/]],
  ['limited_analysis','PAPER_RESEARCH_OBSERVATION_MODEL_NOT_READY',
    [/有限分析的模型运行条件未就绪/]],
  ['limited_analysis','HTTP_ERROR',
    [/模型调用或返回内容失败/,/不能据此认为五角色均已完成/,/核对服务状态/]],
  ['limited_analysis','TIMEOUT',
    [/请求结果尚未确认/,/可能已经发出/,/费用也不能按零计算/,/避免立即重复发送/]],
  ['source_refresh','CLOCK_NOT_TRUSTED',
    [/可信时间尚未就绪/,/知识截止时点/,/页面不能强制设为可信/]],
  ['source_refresh','GRANT_REVOKED',
    [/用量授权或政策未就绪/,/不等于余额不足/,/DATA 数据用量/,/不能续额或授予来源权利/]],
  ['limited_analysis','GRANT_REVOKED',
    [/用量授权或政策未就绪/,/MODEL 模型用量/,/不授予材料的模型输入权利/]],
  ['limited_analysis','PAPER_DATA_USAGE_POLICY_NOT_READY',
    [/用量授权或政策未就绪/,/DATA 数据用量/]],
  ['limited_analysis','CALL_LIMIT_EXHAUSTED',
    [/本次请求达到用量限制/,/调用次数或费用限制/,/页面没有充值或解除限制入口/]],
  ['source_refresh','REQUEST_TIMEOUT_BUDGET_EXHAUSTED',
    [/请求容量或时间额度不足/,/不表示账户余额不足/,/DATA 数据用量/]],
  ['limited_analysis','INPUT_BYTES_LIMIT',
    [/请求容量或时间额度不足/,/MODEL 模型用量/]],
  ['source_refresh','SOURCE_REFRESH_PLAN_NOT_ACTIVE',
    [/当前计划未运行/,/不能靠刷新页面解除暂停或停止/]],
  ['limited_analysis','PAPER_RESEARCH_PLAN_NOT_ACTIVE',
    [/当前计划未运行/,/查看账户原运行控制/]],
  ['source_refresh','PAPER_APPLICATION_CLOSED',
    [/账户运行已关闭/,/不再发送新的来源或模型请求/,/原账户入口重新打开/]],
  ['limited_analysis','PAPER_EMERGENCY_STOP_ACTIVE',
    [/紧急停止仍生效/,/自动重试不会解除/,/只能由用户本人/]],
  ['source_refresh','SOURCE_REFRESH_CONTEXT_CHANGED',
    [/本轮运行范围或配置已改变/,/不一定是用户暂停/]],
  ['source_refresh','FREE_DATA_OPERATION_TIMEOUT',
    [/本次来源请求未取得可用内容/,/已有快照仍需分别校验时间与用途许可/]],
  ['limited_analysis','MARKET:NOT_QUALIFIED',
    [/本轮缺少可用分析材料/,/不能据此判断上游是否有数据/]],
  ['limited_analysis','FINANCIAL:NOT_QUALIFIED',
    [/本轮缺少可用分析材料/,/不能据此判断上游是否有数据/]],
  ['limited_analysis','PAPER_RESEARCH_OBSERVATION_BINDING_INVALID',
    [/研究运行绑定未就绪/,/账户、模型或记录服务绑定/,/不能仅据此判断数据源故障/]],
  ['limited_analysis','REMOTE_AUTH_FAILED',[/模型配置或凭据绑定不可用/]],
  ['limited_analysis','REMOTE_HTTP_ERROR',[/模型调用或返回内容失败/]],
  ['limited_analysis','REMOTE_RATE_LIMITED',[/模型服务限流/,/不要连续提交相同请求/]],
];
for (const args of knownCases) assertGuidance(...args);

let html = render('source_refresh',source({
  status:'BACKOFF',reason_code:'ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED',
  limitations:['ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED'],
  consecutive_failures:4,next_run_at:'2026-10-24T12:30:00+08:00',
}));
assertReadOnly(html);
assert.match(visibleHtml(html),/采集许可校验尚未配置/);
assert.match(visibleHtml(html),/保存设置或等待重试不能补齐/);
assert.match(visibleHtml(html),/下次时间是重新检查的安排，不保证能够采集；许可、配置或预算缺口仍须先解决/);
assert.match(html,/下次采集安排：2026-10-24 12:30/);
assert.equal((html.match(/<h4>采集许可校验尚未配置<\/h4>/g) || []).length,1,'one cause across multiple fields is grouped once');
assert.doesNotMatch(html,/点击授权|重新批准|重新采集按钮|立即重试按钮/);

html = renderResearchFollowup({research_team:{
  source_refresh:source({status:'SAVED',snapshot_id:'controlled-local-snapshot',
    limitations:['SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED']}),
  limited_analysis:limited({status:'LIMITED_ANALYSIS',limitations:['MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED'],
    qualification_reasons:['NOT_FULL_RESEARCH'],role_views:[{role_id:'market_analyst',status:'FAILED',
      error_code:'PAPER_MODEL_CREDENTIAL_BINDING_REVOKED'}]}),
}});
assertReadOnly(html);
assert.match(visibleHtml(html),/已保存本地快照/);
assert.match(visibleHtml(html),/模型输入用途校验尚未登记/);
assert.match(visibleHtml(html),/部分材料未获模型输入用途许可/);
assert.match(visibleHtml(html),/模型配置或凭据绑定不可用/);
assert.match(visibleHtml(html),/完整研究或执行资格仍有缺口/);
assert.match(visibleHtml(html),/本地保存不代表已获准模型输入/);
assert.match(visibleHtml(html),/不能作为完整策略决策、交易依据或 HOLD 观望结论/);
assert.match(visibleHtml(html),/新建订单：0 笔/);
assert.doesNotMatch(visibleHtml(html),/全部来源已就绪|完整研究已完成|本轮已提供获准证据/);
for (const code of ['SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED','MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED',
  'NOT_FULL_RESEARCH','PAPER_MODEL_CREDENTIAL_BINDING_REVOKED']) {
  assert.ok(html.includes(code));
  assert.ok(!visibleHtml(html).includes(code),code + ' belongs to technical details');
}

// Error-only records use the same classification without requiring reason_code.
html = render('limited_analysis',limited({error_code:'RESULT_UNKNOWN'}));
assertReadOnly(html);
assert.match(visibleHtml(html),/请求结果尚未确认/);
assert.match(visibleHtml(html),/费用也不能按零计算/);
assert.ok(!visibleHtml(html).includes('RESULT_UNKNOWN'));

// Execution readiness can remain incomplete after a successful observation.
// It must not be projected as a reason that blocked the completed request.
const completed = limited({status:'LIMITED_ANALYSIS',state:'COMPLETED',
  qualification_reasons:['TRUSTED_CLOCK_NOT_READY']});
for (const location of ['top','application']) {
  html = render('limited_analysis',completed,location);
  assertReadOnly(html);
  assert.match(visibleHtml(html),/本批角色流程结束，结果仍为有限分析/);
  assert.match(guidanceCards(html),/完整研究或执行资格仍有缺口/);
  assert.match(guidanceCards(html),/不代表本轮采集或有限分析失败/);
  assert.doesNotMatch(guidanceCards(html),/可信时间尚未就绪|请求不能继续|存在尚未识别的原因|记录未提供失败原因/);
  assert.match(html,/qualification_reasons：TRUSTED_CLOCK_NOT_READY/);
  assert.ok(!visibleHtml(html).includes('TRUSTED_CLOCK_NOT_READY'));

  html = render('limited_analysis',{...completed,reason_code:'TRUSTED_CLOCK_NOT_READY'},location);
  assertReadOnly(html);
  assert.match(guidanceCards(html),/可信时间尚未就绪/);
  assert.match(guidanceCards(html),/受影响请求不能继续/);
  assert.match(guidanceCards(html),/完整研究或执行资格仍有缺口/);
}

const sourceRow = (index,extra = {}) => ({kind:'MARKET',instrument_id:'CN.SH.600000',
  status:'NOT_QUALIFIED',model_input_authorized:false,evidence_ref:`source-guidance:${index}`,
  limitations:[],field_status:[],...extra});
const registration = 'SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED';
html = render('limited_analysis',limited({status:'LIMITED_ANALYSIS',source_summary:{entries:[
  sourceRow(0,{field_status:[
    {field:'close',status:'NOT_QUALIFIED',limitations:[registration]},
    {field:'volume',status:'NOT_QUALIFIED',limitations:[registration]},
  ]}),
  sourceRow(1,{kind:'FINANCIAL',field_status:[{field:'revenue',status:'NOT_QUALIFIED',limitations:[registration]}]}),
]}}));
assertReadOnly(html);
assert.equal((guidanceCards(html).match(/<h4>模型输入用途校验尚未登记<\/h4>/g) || []).length,1,
  'field-only limitations from multiple sources produce one shared cause card');
assert.doesNotMatch(guidanceCards(html),/存在尚未识别的原因/);
const table = html.match(/<table\b[\s\S]*?<\/table>/)?.[0] || '';
assert.match(table,/close：未通过本轮输入资格/);
assert.match(table,/volume：未通过本轮输入资格/);
assert.match(table,/revenue：未通过本轮输入资格/);
assert.equal((table.match(new RegExp(registration,'g')) || []).length,3,'the existing field table retains each original reason');

// Prefix bounds apply only to cause extraction. The original per-field table
// still retains later details and must not silently reclassify their reasons.
const boundedEntries = Array.from({length:33},(_,index) => sourceRow(index));
boundedEntries[31].limitations = Array(32).fill(registration);
boundedEntries[0].limitations = [...Array(32).fill(registration),'CLOCK_NOT_TRUSTED'];
boundedEntries[1].field_status = Array.from({length:65},(_,index) => ({field:`field_${index}`,status:'NOT_QUALIFIED',limitations:[]}));
boundedEntries[1].field_status[63].limitations = Array(16).fill(registration);
boundedEntries[1].field_status[64].limitations = ['PAPER_EMERGENCY_STOP_ACTIVE'];
boundedEntries[2].field_status = [{field:'bounded_limits',status:'NOT_QUALIFIED',
  limitations:[...Array(16).fill(registration),'GRANT_REVOKED']}];
boundedEntries[32].limitations = ['PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY'];
html = render('limited_analysis',limited({status:'LIMITED_ANALYSIS',source_summary:{entries:boundedEntries}}));
assertReadOnly(html);
assert.equal((guidanceCards(html).match(/<h4>模型输入用途校验尚未登记<\/h4>/g) || []).length,1);
assert.doesNotMatch(guidanceCards(html),/可信时间尚未就绪|紧急停止仍生效|用量授权或政策未就绪|模型配置或凭据绑定不可用/);
for (const code of ['CLOCK_NOT_TRUSTED','PAPER_EMERGENCY_STOP_ACTIVE','GRANT_REVOKED','PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY']) {
  assert.ok(html.includes(code),'out-of-prefix table details remain available: ' + code);
}

html = render('limited_analysis',limited({status:'LIMITED_ANALYSIS',
  limitations:['MARKET:NOT_QUALIFIED','FINANCIAL:NOT_QUALIFIED']}));
assertReadOnly(html);
assert.equal((guidanceCards(html).match(/<h4>本轮缺少可用分析材料<\/h4>/g) || []).length,1);
assert.doesNotMatch(guidanceCards(html),/存在尚未识别的原因/);

html = render('limited_analysis',limited({reason_code:'PAPER_RESEARCH_OBSERVATION_BINDING_INVALID'}));
assertReadOnly(html);
assert.match(guidanceCards(html),/研究运行绑定未就绪/);
assert.doesNotMatch(guidanceCards(html),/来源运行绑定未就绪|href="\/settings.html#data-source-title"/);

html = render('limited_analysis',limited({status:'LIMITED_ANALYSIS',limitations:['PARTIAL_FIELD_COVERAGE']}));
assertReadOnly(html);
assert.match(guidanceCards(html),/尚未形成完整的证券、候选快照或字段覆盖/);
assert.match(guidanceCards(html),/缺失与未检查的具体范围以下方明细为准/);
assert.doesNotMatch(guidanceCards(html),/本批只检查了部分|未检查字段|部分字段尚未检查/);

for (const field of ['source_refresh','limited_analysis']) {
  const make = field === 'source_refresh' ? source : limited;
  const unknownCode = 'FUTURE_OWNER_REASON<script>alert("x")</script>';
  let html = render(field,make({reason_code:unknownCode,
    href:'javascript:NOT_A_NAVIGATION_TARGET',help_url:'https://unverified.invalid/next-step'}));
  assertReadOnly(html);
  assert.match(html,/FUTURE_OWNER_REASON&lt;script&gt;alert\(&quot;x&quot;\)&lt;\/script&gt;/);
  assert.ok(!visibleHtml(html).includes('FUTURE_OWNER_REASON'), 'unknown technical code stays in details');
  assert.doesNotMatch(html,/NOT_A_NAVIGATION_TARGET|unverified\.invalid/);
  assert.match(visibleHtml(html),/存在尚未识别的原因/);
  assert.match(visibleHtml(html),/不能保证等待重试即可解决/);
  assert.doesNotMatch(visibleHtml(html),/将在\s*\d+\s*秒|\d+\s*秒后自动重试|自动恢复成功/);

  html = render(field,make({}));
  assertReadOnly(html);
  assert.match(visibleHtml(html),/记录未提供失败原因/);
  assert.match(visibleHtml(html),/当前记录不足以确定具体影响/);
  assert.doesNotMatch(html,/将在\s*\d+\s*秒|\d+\s*秒后自动重试|自动恢复成功/);

  const raw = make({reason_code:{code:'OBJECT_REASON<script>',detail:['<b>raw</b>',{sequence:7}]},
    error_code:['ARRAY_ERROR<script>',9],limitations:[{source:'LIMIT_OBJECT<script>'}],
    qualification_reasons:[{reason:'QUALIFICATION_OBJECT<script>'}]});
  const rawBefore = JSON.stringify(raw);
  html = render(field,raw);
  assertReadOnly(html);
  for (const marker of ['OBJECT_REASON','ARRAY_ERROR','LIMIT_OBJECT','QUALIFICATION_OBJECT']) {
    assert.ok(html.includes(marker + '&lt;script&gt;'), marker + ' retains the unknown raw value');
    assert.ok(!visibleHtml(html).includes(marker));
  }
  assert.match(html,/&quot;sequence&quot;:7/);
  assert.match(html,/&lt;b&gt;raw&lt;\/b&gt;/);
  assert.doesNotMatch(html,/\[object Object\]/);
  assert.equal(JSON.stringify(raw),rawBefore);

  html = renderResearchFollowup({
    research_team:{[field]:make({reason_code:'TOP_CURRENT_REASON'})},
    application:{research_team:{[field]:make({reason_code:'APPLICATION_STALE_REASON'})}},
  });
  assertReadOnly(html);
  assert.match(html,/TOP_CURRENT_REASON/);
  assert.doesNotMatch(html,/APPLICATION_STALE_REASON/);
  html = renderResearchFollowup({
    research_team:{[field]:[]},
    application:{research_team:{[field]:make({reason_code:'APPLICATION_FALLBACK_REASON'})}},
  });
  assertReadOnly(html);
  assert.match(html,/APPLICATION_FALLBACK_REASON/);
}

assert.equal(renderResearchFollowup({}), '');
assert.equal(fetches,0);
assert.deepEqual(seenLinks,new Set([
  '/settings.html#data-source-title','/settings.html#model-config-title',
  '/settings.html#team-model-config-title','/settings.html#model-data-status',
  '/settings.html#settings-gap-list','/data.html#snapshots','/research.html#research-team-card',
]));
console.log('Controlled follow-up reason guidance: causes, impact/next steps, rights and budget separation, safe raw details and real read-only routes PASS');
