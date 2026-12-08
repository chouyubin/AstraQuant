import { mountWeeklySummary } from './strategy-summary-schedule.js';
const esc = value => String(value ?? '未知').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const rows = value => Array.isArray(value) ? value : [];
const detail = (label, value) => `<details><summary>${esc(label)}</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(value ?? null,null,2))}</pre></details>`;
const amount = metric => metric?.status === 'KNOWN' && metric.value != null ? esc(metric.value) : '未知／来源不完整';
const count = (metric, field) => metric?.status === 'KNOWN' ? esc(metric[field]) : `${esc(metric?.[field])}（来源不完整）`;

const NAV_UNAVAILABLE_REASONS = {
  DAILY_NAV_SERIES_UNAVAILABLE: '日终净值序列不可用',
  BASELINE_SNAPSHOT_UNAVAILABLE: '基线日终估值快照不可用',
  BASELINE_NAV_UNVERIFIABLE: '基线 NAV 未通过核验',
  NON_POSITIVE_BASELINE_NAV: '基线 NAV 非正数',
  NO_TRADING_DAYS_IN_RANGE: '区间内没有配置交易日',
  CASH_FLOW_BASIS_UNVERIFIABLE: '现金口径无法核验',
  INCOMPARABLE_INITIAL_CASH_BASIS: '初始资金口径不可比较',
  CALENDAR_RANGE_OUTSIDE_COVERAGE: '区间超出交易日历覆盖',
  NO_QUALIFIED_PERIOD_SNAPSHOTS: '区间内没有已核验的日终 NAV 样本',
  TRADING_DAY_NAV_COVERAGE_INCOMPLETE: '预期交易日的日终 NAV 样本不完整',
};

const owns = (value, key) => Boolean(value && typeof value === 'object'
  && Object.prototype.hasOwnProperty.call(value, key));

function metricPercent(metric) {
  const value = metric?.value;
  if ((typeof value !== 'string' && typeof value !== 'number')
      || (typeof value === 'string' && !value.trim()) || !Number.isFinite(Number(value))) return null;
  return `${esc(String(value).trim())}%`;
}

function metricReason(metric, unavailable = false) {
  if (typeof metric?.reason === 'string' && metric.reason.trim()) {
    const reason = metric.reason.trim();
    const label = NAV_UNAVAILABLE_REASONS[reason];
    return label ? `${esc(label)}（${esc(reason)}）` : esc(reason);
  }
  if (owns(metric, 'reason') && metric.reason === null && !unavailable
      && metric.sample_coverage === 'COMPLETE_DAILY_CLOSE_SAMPLE') return '无（完整日终样本）';
  return unavailable ? '具体原因未提供' : '缺口原因未知（记录未提供）';
}

function metricField(metric, key) {
  const value = metric?.[key];
  if (typeof value === 'string' && value.trim()) return esc(value);
  if (typeof value === 'number' && Number.isFinite(value)) return esc(value);
  return '未知（记录未提供）';
}

function metricDayCount(metric, key) {
  const value = metric?.[key];
  return Number.isSafeInteger(value) && value >= 0 ? `${value.toLocaleString('zh-CN')} 个交易日` : '未知（记录未提供）';
}

function sampleCoverage(metric) {
  const value = metric?.sample_coverage;
  if (value === 'COMPLETE_DAILY_CLOSE_SAMPLE') return `完整日终样本（${esc(value)}）`;
  if (value === 'PARTIAL_DAILY_CLOSE_SAMPLE') return `部分日终样本（${esc(value)}）`;
  return typeof value === 'string' && value
    ? `未识别的覆盖状态（${esc(value)}）` : '未知（记录未提供）';
}

function boolField(metric, key) {
  return typeof metric?.[key] === 'boolean'
    ? `${metric[key] ? '是' : '否'}（${metric[key]}）` : '未知（记录未提供）';
}

function attributionText(metric) {
  if (metric?.causal_attribution === 'ACCOUNT_LEVEL_NOT_STRATEGY_CAUSAL') {
    return '账户层面的整体 NAV 表现，不证明某个策略或角色导致该结果';
  }
  return metricField(metric, 'causal_attribution');
}

function navSampleDetails(metric) {
  const hasSampleFields = [
    'sample_coverage', 'sample_start_date', 'sample_end_date', 'trading_days_expected',
    'trading_days_observed', 'baseline_date', 'baseline_nav', 'worst_observed_date',
    'observed_peak_date', 'continuous_time_maximum',
  ].some(key => owns(metric, key));
  if (!hasSampleFields) {
    return '<p class="field-hint">样本覆盖、日期、日数及基线：未知（旧报告未提供新日终样本字段）。</p>';
  }
  const cashFlowBasis = metric?.cash_flow_basis === 'INITIAL_CASH_BASIS_MATCHED_NO_FLOW_ADJUSTMENT'
    ? '匹配的初始资金口径，未做现金流调整'
    : metricField(metric, 'cash_flow_basis');
  const feeTreatment = metric?.fee_treatment === 'FEES_ALREADY_REFLECTED_IN_NAV_NO_SECOND_DEDUCTION'
    ? '费用已计入 NAV，不重复扣除'
    : metricField(metric, 'fee_treatment');
  const sourceNature = metric?.source_nature === 'QUALIFIED_LEDGER_VALUATION'
    ? '已核验账本估值'
    : metricField(metric, 'source_nature');
  return `<ul class="field-hint">
    <li>样本覆盖：${sampleCoverage(metric)} · 缺口原因：${metricReason(metric)}</li>
    <li>样本日期：${metricField(metric, 'sample_start_date')} 至 ${metricField(metric, 'sample_end_date')}</li>
    <li>交易日样本：已观察 ${metricDayCount(metric, 'trading_days_observed')} / 预期 ${metricDayCount(metric, 'trading_days_expected')} · 日历区间覆盖 ${boolField(metric, 'calendar_range_covered')}</li>
    <li>基线：${metricField(metric, 'baseline_date')} · NAV ${metricField(metric, 'baseline_nav')}</li>
    <li>回撤观察点：峰值日 ${metricField(metric, 'observed_peak_date')} · 最差观察日 ${metricField(metric, 'worst_observed_date')}</li>
    <li>净值来源：${sourceNature} · 估值性质 ${metricField(metric, 'valuation_nature')}</li>
    <li>资金口径：${cashFlowBasis} · 费用：${feeTreatment}</li>
    <li>连续时间最大回撤：${boolField(metric, 'continuous_time_maximum')} · 归因：${attributionText(metric)}</li>
  </ul>`;
}

function returnMetricHtml(metric) {
  if (metric?.status === 'KNOWN') {
    const value = metricPercent(metric);
    return `<p>区间账户收益率：${value || '未知（KNOWN 状态没有有效数值）'}</p>
      <p class="field-hint">口径：${metricField(metric, 'basis')} · 区间末日 ${metricField(metric, 'end_date')} · 末日 NAV ${metricField(metric, 'end_nav')} · 归因：${attributionText(metric)}</p>`;
  }
  if (metric?.status === 'UNAVAILABLE') {
    return `<p>区间账户收益率：不可用（${metricReason(metric, true)}）</p>
      <p class="field-hint">样本覆盖：${sampleCoverage(metric)} · 基线 ${metricField(metric, 'baseline_date')} · NAV ${metricField(metric, 'baseline_nav')} · 归因：${attributionText(metric)}</p>`;
  }
  const status = typeof metric?.status === 'string' && metric.status
    ? `未识别状态 ${esc(metric.status)}` : '记录未提供状态';
  return `<p>区间账户收益率：未知（${status}）</p>`;
}

function drawdownMetricHtml(metric) {
  const hasDailySampleBasis = metric?.basis === 'QUALIFIED_DAILY_CLOSE_NAV_SAMPLE';
  const observedSample = metric?.status === 'OBSERVED_SAMPLE_ONLY'
    && hasDailySampleBasis && metric.continuous_time_maximum === false;
  if (observedSample) {
    const value = metricPercent(metric) || '未知（记录未提供有效样本回撤数值）';
    return `<p>日终观察样本回撤：${value}</p>${navSampleDetails(metric)}
      <p class="field-hint">这是基于前一配置交易日日终基线和可用日终 NAV 样本计算的账户观察值，不是盘中或连续时间最大回撤；账户表现不作策略因果归因。</p>`;
  }
  if (metric?.status === 'UNAVAILABLE') {
    const label = hasDailySampleBasis ? '日终观察样本回撤' : '回撤指标';
    const sampleDetails = hasDailySampleBasis ? navSampleDetails(metric) : '';
    return `<p>${label}：不可用（${metricReason(metric, true)}）</p>${sampleDetails}`;
  }
  if (metric?.status === 'KNOWN') {
    const value = metricPercent(metric) || '未知（KNOWN 状态没有有效数值）';
    return `<p>已记录回撤（旧报告口径）：${value}</p>
      <p class="field-hint">旧报告没有可识别的日终样本状态与覆盖元数据；该值不据此称为盘中最大回撤或策略因果结果。</p>`;
  }
  const status = typeof metric?.status === 'string' && metric.status
    ? `未识别状态 ${esc(metric.status)}` : '记录未提供状态';
  return `<p>回撤指标：未知（${status}）</p>`;
}

function sourceReferenceHtml(summary) {
  const value = summary?.order_source_references;
  if (!value || typeof value !== 'object') {
    return '<p class="field-hint">订单来源引用：旧报告未提供该字段。</p>';
  }
  const list = rows(value.rows);
  const coverage = value.coverage && typeof value.coverage === 'object' ? value.coverage : {};
  const items = value.status === 'UNAVAILABLE'
    ? '<li>来源不可用，无法判断此区间的订单引用。</li>'
    : list.length ? list.map(item => {
    if (item?.status === 'SOURCE_REFERENCE_QUALIFIED') {
      const run = item.run && typeof item.run === 'object' ? item.run : {};
      const resultId = run.result_id == null ? '未知' : esc(run.result_id);
      const task = run.task_id ?? item.round_key ?? '未知';
      return `<li>${esc(item.order_id)}：已引用轮次 ${esc(task)} · 结果 ${resultId} · 运行 ${esc(run.run_id)} · 证据 ${esc(item.evidence_type)}（仅来源引用，不表示盈利因果、历史风控批准或当前执行资格）</li>`;
    }
    return `<li>${esc(item?.order_id ?? '未知订单')}：未知（${esc(item?.reason ?? 'REASON_NOT_PROVIDED')}）</li>`;
  }).join('') : '<li>区间内没有可列出的订单。</li>';
  const coverageText = coverage.status === 'TRUNCATED'
    ? '覆盖：截断（引用明确不确定）'
    : coverage.status === 'UNKNOWN' ? '覆盖：未知'
    : `覆盖：${esc(coverage.status ?? '未知')}`;
  const qualified = coverage.qualified_references ?? '未知';
  const unknown = coverage.unknown_orders ?? '未知';
  return `<p class="field-hint">来源引用边界：${esc(value.boundary ?? '未知')}</p>
    <p class="field-hint">${coverageText} · 已引用 ${esc(qualified)} 条 · 未知 ${esc(unknown)} 条</p>
    <ul>${items}</ul>${detail('订单来源引用完整记录', value)}`;
}

export function renderStrategySummary(summary) {
  if (!summary || typeof summary.summary_id !== 'string' || !summary.period) throw new Error('策略总结格式不正确');
  const m = summary.metrics || {};
  const advice = summary.advice || {};
  const groups = rows(summary.strategy_groups);
  return `<h3>${esc(summary.period.start_date)} 至 ${esc(summary.period.end_date)}</h3>
    <p>账户 ${esc(summary.account_id)} · ${summary.status === 'COMPLETE' ? '记录完整' : '部分来源缺失'} · 生成于 ${esc(summary.generated_at)}</p>
    <p>已接受订单：${count(m.orders,'accepted_count')}；成交：${count(m.fills,'count')}；实际费用：${amount(m.actual_fees)}；已实现盈亏：${amount(m.realized_pnl)}。</p>
    <h4>日终净值指标</h4>
    ${returnMetricHtml(summary.return_pct)}
    ${drawdownMetricHtml(summary.max_drawdown_pct)}
    <h4>策略版本比较</h4>
    ${groups.length ? groups.map(group => `<section><h5>版本 ${esc(group.strategy_version)}</h5><p>订单：${count(group.metrics?.orders,'accepted_count')}；成交：${count(group.metrics?.fills,'count')}；费用：${amount(group.metrics?.actual_fees)}；已实现盈亏：${amount(group.metrics?.realized_pnl)}。</p>${detail('该版本事实和研究记录',group)}</section>`).join('') : '<p>没有可归属的策略版本记录。</p>'}
    <h4>团队总结与建议</h4>
    ${advice.status === 'AVAILABLE' ? rows(advice.suggestions).map(text=>`<p style="white-space:pre-wrap">${esc(text)}</p>`).join('') : '<p>模型解释未生成或不可用；可先查看事实及缺失信息。</p>'}
    <p>建议不会自动改变策略或风控；修改仍须本人批准。</p>
    ${detail('模型调用来源和用量',advice.usage)}
    ${detail('区间交易指标及统计口径',m)}${detail('持仓变动记录',summary.position_changes)}
    <p>研究与订单数量差异仅是观察，不代表已证明某次判断导致某笔交易。</p>
    ${detail('研究偏差观察',summary.research_deviation)}
    ${sourceReferenceHtml(summary)}
    <h4>缺失信息</h4>${rows(summary.missing).length ? `<ul>${summary.missing.map(item=>`<li>${esc(item.source)}：${esc(item.reason)}</li>`).join('')}</ul>` : '<p>当前报告未列出缺失项。</p>'}
    ${detail('来源记录',summary.sources)}<p class="field-hint">总结编号：${esc(summary.summary_id)}</p>`;
}

export function strategySummaryExport(summary) {
  if (!summary || typeof summary.summary_id !== 'string' || !summary.summary_id
      || typeof summary.account_id !== 'string' || !summary.account_id || !summary.period
      || !/^\d{4}-\d{2}-\d{2}$/.test(summary.period.start_date)
      || !/^\d{4}-\d{2}-\d{2}$/.test(summary.period.end_date)) {
    throw new Error('策略总结尚未完整读取，不能导出');
  }
  const identifier = summary.summary_id.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 100);
  return {
    filename: `strategy-summary-${summary.period.start_date}-${summary.period.end_date}-${identifier}.json`,
    text: JSON.stringify(summary, null, 2),
  };
}

export function mountStrategySummary(doc, post, get, getCurrentAccountId) {
  const host = doc.getElementById('strategy-summary-block');
  if (!host) return null;
  const $ = suffix => doc.getElementById(`strategy-summary-${suffix}`);
  let busy = false, nextCursor = null, selectedSummary = null;
  let listCursors = [null], listPageIndex = 0;
  let boundAccountId = typeof getCurrentAccountId === 'function' ? getCurrentAccountId() : '';
  let requestSequence = 0;
  let weeklySummary = null;
  const previousButton = doc.createElement('button');
  previousButton.id = 'strategy-summary-previous';
  previousButton.className = 'btn';
  previousButton.type = 'button';
  previousButton.textContent = '上一页';
  previousButton.disabled = true;
  const nextButton = $('next');
  if (typeof nextButton?.before === 'function') nextButton.before(previousButton);
  else nextButton?.parentNode?.insertBefore?.(previousButton, nextButton);
  const controls = () => {
    for (const button of host.querySelectorAll('button:not([data-weekly])')) button.disabled = busy;
    $('next').disabled = busy || nextCursor === null;
    previousButton.disabled = busy || listPageIndex === 0;
    $('export').disabled = busy || selectedSummary === null;
  };
  function setAccountId(value) {
    const next = typeof value === 'string' ? value : '';
    if (next === boundAccountId) return false;
    boundAccountId = next;
    requestSequence += 1;
    selectedSummary = null;
    nextCursor = null;
    listCursors = [null];
    listPageIndex = 0;
    $('list').textContent = '';
    $('content').textContent = '';
    $('status').textContent = next
      ? '账户已切换，旧账户总结已清除；请重新读取当前账户记录。'
      : '当前账户未就绪；总结记录已清除。';
    weeklySummary?.setAccountId(next);
    controls();
    return true;
  }
  async function run(action,payload,consume) {
    if (busy) return;
    if (typeof getCurrentAccountId === 'function') setAccountId(getCurrentAccountId());
    if (typeof getCurrentAccountId === 'function' && !boundAccountId) {
      $('status').textContent='当前账户未就绪，不能读取或生成策略总结。';
      return;
    }
    const accountId = boundAccountId;
    const sequence = ++requestSequence;
    if (action === 'get' || action === 'generate') {
      selectedSummary = null; $('content').textContent = '';
    }
    busy=true; controls(); $('status').textContent='正在读取当前账户策略记录…';
    try {
      const result=await post(`/api/workbench/strategy_summary_${action}`,payload,{timeoutMs:action==='generate'?60_000:15_000});
      if (sequence !== requestSequence || accountId !== boundAccountId
          || (typeof getCurrentAccountId === 'function' && accountId !== getCurrentAccountId())) return;
      consume(result); $('status').textContent='已读取。请结合统计口径及缺失信息理解结果。';
    } catch(error) {
      if (sequence !== requestSequence || accountId !== boundAccountId) return;
      $('status').textContent=error?.code==='REQUEST_TIMEOUT_UNKNOWN'
        ? '等待结果超时，后台可能仍在处理。请先查看已保存总结，避免重复生成；不会自动重试。'
        : `未完成：${error?.message || '本地服务不可用'}。请检查账户和服务状态；不会自动重试。`;
    } finally {busy=false;controls();}
  }
  function show(result) {
    if (typeof getCurrentAccountId === 'function'
        && result?.summary?.account_id !== boundAccountId) throw new Error('策略总结与当前账户不一致。');
    const rendered = renderStrategySummary(result?.summary);
    selectedSummary = JSON.parse(JSON.stringify(result.summary));
    $('content').innerHTML = rendered;
  }
  function list(cursor, targetPageIndex = 0) {
    return run('list',{limit:10,cursor},result=>{
      if (!Array.isArray(result?.summaries) || !(result.next_cursor===null || typeof result.next_cursor==='string')) throw new Error('策略总结列表格式不正确');
      if (typeof getCurrentAccountId === 'function'
          && result.summaries.some(summary => summary?.account_id !== boundAccountId)) {
        throw new Error('策略总结列表与当前账户不一致，已拒绝显示。');
      }
      if (targetPageIndex === 0) {
        listCursors = [null];
      } else {
        listCursors = listCursors.slice(0, targetPageIndex);
        listCursors[targetPageIndex] = cursor;
      }
      listPageIndex = targetPageIndex;
      nextCursor=result.next_cursor;
      $('list').innerHTML=`<p class="field-hint">已保存总结第 ${listPageIndex + 1} 页</p>${result.summaries.length ? result.summaries.map(s=>`<button class="btn" type="button" data-summary-id="${esc(s.summary_id)}">${esc(s.period?.start_date)} 至 ${esc(s.period?.end_date)}</button>`).join(' ') : '<p>本页没有已保存总结。</p>'}`;
      for (const button of $('list').querySelectorAll('[data-summary-id]')) button.addEventListener('click',()=>run('get',{summary_id:button.dataset.summaryId},show));
      controls();
    });
  }
  $('generate').addEventListener('click',()=>{
    if (busy) return;
    const start=$('start'),end=$('end');
    if (![start,end].every(input=>/^\d{4}-\d{2}-\d{2}$/.test(input.value)&&input.checkValidity()) || start.value>end.value) {
      $('status').textContent='请选择有效的起止日期，结束日期不能早于开始日期。';return;
    }
    $('content').textContent='';
    return run('generate',{start_date:start.value,end_date:end.value},show);
  });
  $('export').addEventListener('click', () => {
    if (busy || !selectedSummary) return;
    if (typeof getCurrentAccountId === 'function'
        && selectedSummary.account_id !== getCurrentAccountId()) {
      setAccountId(getCurrentAccountId());
      $('status').textContent = '账户已变化；旧总结已清除，请重新读取当前账户记录。';
      return;
    }
    let url = null, link = null;
    try {
      const value = strategySummaryExport(selectedSummary);
      url = URL.createObjectURL(new Blob([value.text], { type: 'application/json;charset=utf-8' }));
      link = doc.createElement('a'); link.href = url; link.download = value.filename;
      doc.body.appendChild(link); link.click();
      $('status').textContent = '已请求下载完整策略总结 JSON，保留服务端收益/回撤状态、样本覆盖、日期、基线和缺口原因；浏览器是否保存由下载管理器确认。';
    } catch {
      $('status').textContent = '当前环境未能发起总结导出。请保留已保存总结，稍后重试。';
    } finally {
      link?.remove();
      if (url) { const released = url; setTimeout(() => URL.revokeObjectURL(released), 30_000); }
    }
  });
  $('load').addEventListener('click',()=>list(null));
  $('next').addEventListener('click',()=>nextCursor===null?undefined:list(nextCursor, listPageIndex + 1));
  previousButton.addEventListener('click',()=>listPageIndex===0?undefined:list(listCursors[listPageIndex - 1], listPageIndex - 1));
  controls();
  if (typeof get === 'function') {
    weeklySummary = mountWeeklySummary(doc, {
      get, post, getAccountId: getCurrentAccountId,
      openSummary: summary_id => run('get', {summary_id}, show),
    });
  }
  return { setAccountId };
}
