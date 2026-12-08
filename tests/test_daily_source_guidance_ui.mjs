// Read-only checks for exact daily-source guidance through the production renderer.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

let fetches = 0;
globalThis.fetch = () => { fetches++; throw new Error('Guidance rendering must not perform requests'); };
const { renderResearchFollowup } = await import('../src/aq_next/static/js/views/research-outcome.js');
const { dailySourceGuidance } = await import('../src/aq_next/static/js/terminal/daily-source-guidance.js');

const boundary = {model_input_authorized:false,trade_eligible:false,hold_eligible:false,orders_created:0};
const source = patch => ({...boundary,status:'NOT_READY',...patch});
const limited = patch => ({...boundary,status:'NOT_READY',...patch});
const render = (field,value,location = 'top') => renderResearchFollowup(location === 'top'
  ? {research_team:{[field]:value}} : {application:{research_team:{[field]:value}}});
const routeSource = readFileSync(new URL('../src/aq_next/static/js/router.js', import.meta.url), 'utf8');
const routes = new Set([...routeSource.matchAll(/href:\s*['"]([^'"]+)['"]/g)].map(match => match[1]));
const webSource = readFileSync(new URL('../src/aq_next/web.py', import.meta.url), 'utf8');
const seenLinks = new Set();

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
  assert.doesNotMatch(html, /<button\b|<form\b|<input\b|<textarea\b|<select\b|data-act\s*=|\bon[a-z]+\s*=|javascript:|<script\b|<iframe\b/i);
  assert.doesNotMatch(html, /\.click\s*\(|\.submit\s*\(|\.value\s*=|\.innerHTML\s*=|location\s*=|location\.href\s*=/);
  for (const match of html.matchAll(/<a\b[^>]*\bhref=["']([^"']+)["'][^>]*>/g)) {
    const href = match[1];
    const [page,anchor] = href.split('#');
    assert.ok(!href.includes('?') && !href.includes('&') && !href.includes(':'), href);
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

const groups = new Set(process.argv.slice(2).length ? process.argv.slice(2) : ['known','mixed','hostile']);
assert.ok(groups.size && [...groups].every(group => ['known','mixed','hostile'].includes(group)));

// Group 1: exact daily-source map, both payload shapes, and retained raw codes.
if (groups.has('known')) {
const knownCases = [
  ['PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING', /研究或模拟用途尚待核实.*来源或权限说明.*仅重新采集无法解决/],
  ['PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING', /研究用途尚待核实.*补充来源或权限说明.*仅重新采集无法解决/],
  ['DAILY_SCOPE_TRUSTED_CLOCK_NOT_READY', /可信时间尚未就绪.*时间服务状态.*等待同步恢复/],
  ['DAILY_SCOPE_COMPLETE_DAY_PENDING', /完整日线尚未就绪.*收盘后数据更新并通过完整性检查/],
  ['PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY', /执行服务尚未就绪.*查看系统状态.*尚未进入研究或下单/],
];
for (const [code, expectation] of knownCases) {
  assert.equal(typeof dailySourceGuidance(code), 'string', code);
  assert.match(dailySourceGuidance(code), expectation, code);
}
assert.equal(dailySourceGuidance('PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING_EXTRA'), null);
assert.equal(dailySourceGuidance('paper_daily_scope_trusted_clock_not_ready'), null);
assert.equal(dailySourceGuidance(null), null);

for (const [code, expectation] of knownCases) {
  const value = source({reason_code:code,status:'FAILED'});
  const before = JSON.stringify(value);
  for (const location of ['top','application']) {
    const html = render('source_refresh',value,location);
    assertReadOnly(html);
    const visible = visibleHtml(html);
    assert.match(guidanceCards(html), /<h4>日线来源状态待确认<\/h4>/);
    assert.match(visible, expectation, `${code} at ${location}`);
    assert.ok(html.includes(code), `${code} remains in technical details`);
    assert.ok(!visible.includes(code), `${code} does not replace plain guidance`);
    assert.doesNotMatch(visible, /存在尚未识别的原因|记录未提供失败原因/);
    assert.match(visible, /影响/);
    assert.match(visible, /下一步/);
    assert.doesNotMatch(visible, /\bREADY\b|激活|进度(?:百分比)?\s*[:：]?\s*\d+%|\bSOURCE\b/);
  }
  assert.equal(JSON.stringify(value),before,'rendering must not mutate the source DTO');
}

}

// Group 2: limited-analysis integration and existing listing/unknown behavior.
if (groups.has('mixed')) {
const limitedValue = limited({reason_code:'DAILY_SCOPE_COMPLETE_DAY_PENDING',status:'LIMITED_ANALYSIS'});
const limitedBefore = JSON.stringify(limitedValue);
for (const location of ['top','application']) {
  const html = render('limited_analysis',limitedValue,location);
  assertReadOnly(html);
  assert.match(visibleHtml(html), /完整日线尚未就绪/);
  assert.ok(html.includes('DAILY_SCOPE_COMPLETE_DAY_PENDING'));
  assert.doesNotMatch(visibleHtml(html), /存在尚未识别的原因/);
}
assert.equal(JSON.stringify(limitedValue),limitedBefore);

for (const field of ['source_refresh','limited_analysis']) {
  const make = field === 'source_refresh' ? source : limited;
  const mixed = make({reason_code:'FUTURE_DAILY_REASON',
    limitations:['PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY','DAILY_SCOPE_TRUSTED_CLOCK_NOT_READY']});
  const before = JSON.stringify(mixed);
  const html = render(field,mixed);
  assertReadOnly(html);
  const visible = visibleHtml(html);
  assert.match(guidanceCards(html), /<h4>上市日期资料待处理<\/h4>/);
  assert.match(visible, /上市日期来源尚未就绪，请检查数据来源设置和状态。/);
  assert.match(guidanceCards(html), /<h4>日线来源状态待确认<\/h4>/);
  assert.match(visible, /可信时间尚未就绪/);
  assert.match(visible, /<h4>存在尚未识别的原因<\/h4>/);
  for (const code of ['FUTURE_DAILY_REASON','PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY','DAILY_SCOPE_TRUSTED_CLOCK_NOT_READY']) {
    assert.ok(html.includes(code), `${field} retains ${code}`);
    assert.ok(!visible.includes(code), `${field} hides technical ${code} from plain flow`);
  }
  assert.equal(JSON.stringify(mixed),before);
}

}

// Group 3: hostile unknown reasons stay escaped, read-only, and diagnosable.
if (groups.has('hostile')) {
for (const field of ['source_refresh','limited_analysis']) {
  const make = field === 'source_refresh' ? source : limited;
  const raw = make({reason_code:{code:'OBJECT_REASON<script>alert("x")</script>',detail:['<b>raw</b>',{sequence:7}]},
    error_code:['ARRAY_ERROR<script>',9],limitations:[{source:'LIMIT_OBJECT<script>'}],
    qualification_reasons:[{reason:'QUALIFICATION_OBJECT<script>'}]});
  const before = JSON.stringify(raw);
  const html = render(field,raw);
  assertReadOnly(html);
  const visible = visibleHtml(html);
  for (const marker of ['OBJECT_REASON','ARRAY_ERROR','LIMIT_OBJECT','QUALIFICATION_OBJECT']) {
    assert.ok(html.includes(marker + '&lt;script&gt;'), `${marker} retains the escaped raw value`);
    assert.ok(!visible.includes(marker), `${marker} stays out of plain guidance`);
  }
  assert.match(html, /&quot;sequence&quot;:7/);
  assert.match(html, /&lt;b&gt;raw&lt;\/b&gt;/);
  assert.doesNotMatch(html, /\[object Object\]/);
  assert.match(visible, /存在尚未识别的原因/);
  assert.match(visible, /不能保证等待重试即可解决/);
  assert.doesNotMatch(visible, /日线来源状态待确认|将在\s*\d+\s*秒|\d+\s*秒后自动重试|自动恢复成功/);
  assert.equal(JSON.stringify(raw),before);
}

}

assert.equal(renderResearchFollowup({}), '');
assert.equal(fetches,0);
if (groups.has('known') || groups.has('mixed')) {
  assert.deepEqual(seenLinks,new Set([
  '/settings.html#data-source-title','/settings.html#settings-gap-list',
]));
}
console.log('Daily-source guidance groups: ' + [...groups].join(', ') + ' PASS');
