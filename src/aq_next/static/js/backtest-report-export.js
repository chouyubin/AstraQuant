import { marketSourceSelectionText } from './market-source-status.js';
export function serializeBacktestReport(report) {
  return JSON.stringify(report, null, 2);
}

const isRecord = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const escape = value => String(value).replace(/[&<>"']/g, character => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
})[character]);
const text = value => typeof value === 'string' && value.length ? escape(value) : '未提供';
const count = value => Number.isSafeInteger(value) && value >= 0 ? String(value) : '未知';

function table(headers, rows) {
  return '<div class="table-wrap orders-table-wrap"><table class="data-table orders-table"><thead><tr>'
    + headers.map(header => `<th>${escape(header)}</th>`).join('')
    + '</tr></thead><tbody>' + rows.map(row => '<tr>'
      + row.map(cell => `<td>${cell}</td>`).join('') + '</tr>').join('') + '</tbody></table></div>';
}

function sequence(values) {
  if (!Array.isArray(values)) return '未提供';
  return values.length ? values.map(text).join(' → ') : '无';
}

function dates(values, label) {
  if (!Array.isArray(values)) return '未提供';
  if (!values.length) return '无记录';
  return `<details><summary>${escape(label)}（${values.length} 条）</summary><p>${values.map(text).join('、')}</p></details>`;
}

function outcome(value) {
  const label = {
    SUCCESS: '本次成功', PARTIAL: '本次部分缺失', CACHE_FALLBACK: '源错误后使用缓存',
    ERROR: '本次失败', SKIPPED: '跳过',
  };
  return typeof value === 'string' && Object.hasOwn(label, value)
    ? `${label[value]}（${text(value)}）` : text(value);
}

function attemptsHtml(attempts) {
  if (!Array.isArray(attempts)) return '<p class="field-hint">实际尝试记录未提供。</p>';
  if (!attempts.length) return '<p class="field-hint">尚无实际尝试记录。</p>';
  return table(['次序', '实际尝试来源', '结果', '诊断码', '来源行数', '备用补入行数', '本次尝试缺口日期'], attempts.map((value, index) => {
    const attempt = isRecord(value) ? value : {};
    return [String(index + 1), text(attempt.provider_id), outcome(attempt.outcome),
      attempt.error_code === null ? '无' : text(attempt.error_code), count(attempt.row_count),
      count(attempt.merged_row_count), dates(attempt.gap_dates, '查看日期')];
  }));
}

function blockedHtml(blocked) {
  if (!Array.isArray(blocked)) return '<p class="field-hint">未就绪备用记录未提供。</p>';
  if (!blocked.length) return '<p class="field-hint">未就绪备用：无记录。</p>';
  return '<h4 class="card-title">未就绪备用（未列为实际成功来源）</h4>'
    + table(['来源', '原因码'], blocked.map(value => {
      const source = isRecord(value) ? value : {};
      return [text(source.provider_id), text(source.code)];
    }));
}

function unitsHtml(units) {
  if (!isRecord(units) || !Object.keys(units).length) return '<p class="field-hint">标准化单位：未提供。</p>';
  return '<h4 class="card-title">来源标准化单位（报告记录）</h4>'
    + table(['来源', '价格', '成交量', '成交额'], Object.entries(units).map(([provider, value]) => {
      const unit = isRecord(value) ? value : {};
      return [text(provider), text(unit.price), text(unit.volume), text(unit.amount)];
    }));
}

function adjustmentHtml(resolution) {
  const adjustment = resolution.research_adjustment;
  let html = '';
  if (isRecord(adjustment)) {
    html += '<h4 class="card-title">研究复权</h4><p class="field-hint">来源：'
      + text(adjustment.provider_id) + '；方法：' + text(adjustment.method)
      + (adjustment.method === 'TUSHARE_POINT_IN_TIME_RAW_FACTORS' ? '；按回放时点可见的原始复权因子计算研究价格。' : '。')
      + '</p>' + dates(adjustment.dates, '研究复权日期');
  } else if (Object.hasOwn(resolution, 'research_adjustment')) {
    html += '<p class="field-hint">研究复权记录无法读取。</p>';
  }
  if (Object.hasOwn(resolution, 'adjustment_error')) {
    html += '<p class="field-hint">研究复权缺失：' + text(resolution.adjustment_error) + '</p>';
  }
  return html;
}

// Display only the supplied run/report provenance. Configuration and attempt
// outcomes do not establish final coverage, source rights or Paper authority.
export function renderHistorySourceChain(reportOrStatus) {
  const resolutions = reportOrStatus?.history_source_chain;
  const heading = '<section class="stack-3 history-source-chain"><h3 class="card-title">逐证券历史来源</h3>';
  if (!Array.isArray(resolutions)) {
    return heading + '<p class="field-hint">未提供逐证券历史来源记录，无法确认本次实际使用了哪些来源；配置主来源不能代表全部实际来源。</p></section>';
  }
  if (!resolutions.length) return heading + '<p class="field-hint">尚无逐证券历史来源记录。</p></section>';
  return heading + '<p class="field-hint">按报告记录显示来源尝试。配置备用不代表已经调用；各次尝试的缺口不等于最终缺口，最终缺口以报告数据缺口为准。此处不改变 Paper 资格。</p>'
    + resolutions.map(value => {
      if (!isRecord(value)) return '<p class="field-hint">一项逐证券历史来源记录无法读取。</p>';
      const chain = isRecord(value.source_chain) ? value.source_chain : {};
      const adjustment = value.adjustment === 'raw' ? 'raw（不复权）'
        : value.adjustment === 'qfq' ? 'qfq（前复权研究价格）' : text(value.adjustment);
      return '<details class="stack-3"><summary>' + text(value.symbol) + ' / ' + adjustment + '</summary>'
        + '<p class="field-hint">配置主来源：' + text(chain.primary_provider_id)
        + '；配置备用顺序：' + sequence(chain.configured_fallback_provider_ids) + '</p>'
        + (chain.source_selection?.purpose === 'HISTORICAL_REPLAY'
          ? '<p class="field-hint">' + text(marketSourceSelectionText(chain.source_selection, 'HISTORICAL_REPLAY')) + '</p>' : '')
        + attemptsHtml(chain.attempts) + blockedHtml(chain.blocked_sources)
        + unitsHtml(chain.normalized_units) + adjustmentHtml(value) + '</details>';
    }).join('') + '</section>';
}

const RESEARCH_MODEL_ROLES = {
  market_analyst: '行情分析', fundamental_analyst: '基本面分析',
  news_announcement_analyst: '新闻公告分析', counter_reviewer: '反证审查',
  synthesizer: '组合决策',
};

const RESEARCH_REASON_LABELS = {
  TEAM_RESEARCH_LIMITED_ANALYSIS: '本轮为有限分析，未形成可执行交易决策',
  TEAM_RUNTIME_RESEARCH_FAILED: '原团队研究失败，未形成成功研究结果',
  TEAM_ROLE_CAPACITY_UNAVAILABLE: '原团队角色所需模型容量不可用',
  PAPER_APPLICATION_NOT_READY: '本轮应用依赖未就绪',
  TEAM_REQUIRED_EVIDENCE_UNAVAILABLE: '团队所需证据不可用',
  BACKTEST_RESEARCH_RUN_NOT_RECORDED: '未记录团队运行',
  BACKTEST_RESEARCH_RUN_RECORD_MISSING: '团队运行记录缺失',
  BACKTEST_RESEARCH_RUN_BINDING_MISMATCH: '团队运行记录与本轮标识不一致',
  BACKTEST_RESEARCH_ROLE_RECORDS_MISSING: '团队角色记录缺失',
  BACKTEST_RESEARCH_RECORD_STORE_UNAVAILABLE: '团队记录存储不可用',
  BACKTEST_RESEARCH_RECORD_READ_FAILED: '团队记录读取失败',
  LIMITED_ANALYSIS_ONLY: '仅供有限分析',
  NO_TRADING_OR_HOLD_QUALIFICATION: '不具备交易或 HOLD 决策资格',
  NOT_FULL_FIVE_ROLE_RESEARCH: '非完整五角色研究',
  PAPER_TEAM_MINUTE_SOURCE_NOT_READY: '团队分钟行情来源未就绪',
  PAPER_TEAM_CAPACITY_NOT_QUALIFIED: '团队模型容量资格未确认',
};

function researchLabel(value, labels) {
  return typeof value === 'string' && Object.hasOwn(labels, value)
    ? `${labels[value]}（${text(value)}）` : text(value);
}

function researchMode(value) {
  return researchLabel(value, { FIVE_ROLE_TEAM: '五角色团队路径', LEGACY_SINGLE_CLIENT: '兼容单客户端路径' });
}

function researchStatus(value) {
  return researchLabel(value, {
    ...RESEARCH_REASON_LABELS,
    COMPLETED: '已完成', SUCCEEDED: '已成功返回', LIMITED_ANALYSIS: '有限分析',
    LIMITED_ANALYSIS_WAITING: '有限分析等待',
    NOT_READY: '未就绪', NOT_CONFIGURED: '未配置', NOT_RUN: '未形成执行记录',
    NOT_EXECUTED: '未执行', SKIPPED: '已跳过', BLOCKED: '已阻塞', FAILED: '失败',
    RECORDED: '已记录', RUNNING: '执行中', INPUT_RECORDED: '仅记录输入',
    INDETERMINATE: '结果不确定', OBSERVATION_COMPLETED: '观察已完成', READY: '已就绪',
  });
}

function researchLimitations(values) {
  if (!Array.isArray(values)) return '未记录';
  return values.length ? values.map(value => researchLabel(value, RESEARCH_REASON_LABELS)).join('；') : '无记录';
}

function researchOptionalText(value) {
  return value === null ? '无记录' : researchLabel(value, RESEARCH_REASON_LABELS);
}

function researchCost(usage) {
  const amount = usage.actual_cost_total;
  const valid = (typeof amount === 'number' && Number.isFinite(amount) && amount >= 0)
    || (typeof amount === 'string' && /^\+?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(amount));
  return usage.actual_cost_status === 'KNOWN' && valid
    ? escape(amount) + ' ' + (typeof usage.actual_cost_currency === 'string' && usage.actual_cost_currency
      ? text(usage.actual_cost_currency) : '币种未知') : '未知';
}

function researchRolesHtml(round) {
  if (!Array.isArray(round.roles)) return '<p class="field-hint">角色记录未提供，无法确认各角色是否执行。</p>';
  const rows = round.roles.map(value => {
    if (!isRecord(value)) return ['无法读取的角色记录', '未知', '未知', '未知', '未知', '未记录', '未记录'];
    const usage = isRecord(value.usage) ? value.usage : {};
    const labels = { ...RESEARCH_MODEL_ROLES, evidence_service: '证据服务（程序）' };
    const kind = researchLabel(value.role_kind, { MODEL: '模型角色', PROGRAM_SERVICE: '程序服务' });
    const calls = value.role_kind === 'PROGRAM_SERVICE' ? '不适用（程序服务）'
      : usage.calls === 0 ? '0（未调用模型）' : count(usage.calls);
    return [researchLabel(value.role_id, labels) + '<br>' + kind,
      researchStatus(value.status), calls, text(value.model_version), researchCost(usage),
      researchOptionalText(value.error), researchLimitations(value.limitations)];
  });
  // The selected mode does not establish which roles ran. Render only actual
  // records; absence is explained by the producer's round reasons/limitations.
  return rows.length ? table(['角色', '原记录状态', '模型调用数', '实际模型版本', '实际费用', '错误码', '缺失与限制'], rows)
    : '<p class="field-hint">本轮没有团队角色记录，无法据此确认各角色执行情况。</p>';
}

function researchRoundHtml(value, index) {
  if (!isRecord(value)) return '<p class="field-hint">第 ' + (index + 1) + ' 轮记录无法读取。</p>';
  const usage = isRecord(value.usage) ? value.usage : {};
  const complete = value.five_role_execution_completed === true ? '是（原报告记录）'
    : value.five_role_execution_completed === false ? '否（原报告记录）' : '未知（未记录）';
  return '<details class="stack-3"><summary>第 ' + (index + 1) + ' 轮 · 回放时点 ' + text(value.replay_at)
    + ' · ' + researchStatus(value.run_status ?? value.status) + '</summary>'
    + '<p class="field-hint">执行路径：' + researchMode(value.execution_mode)
    + '；轮次结果：' + researchStatus(value.status) + '；记录状态：' + researchStatus(value.record_status)
    + '；团队运行状态：' + researchStatus(value.run_status) + '。</p>'
    + '<p class="field-hint">完整五角色执行：' + complete + '；已记录模型角色数：'
    + count(value.model_roles_recorded) + '；已完成模型角色数：' + count(value.model_roles_completed)
    + '；请求数：' + count(value.request_count) + '；尝试数：' + count(value.attempt_count) + '。</p>'
    + '<p class="field-hint">缺失原因：' + researchOptionalText(value.reason_code)
    + '；错误码：' + researchOptionalText(value.error)
    + '；本轮缺失与限制：' + researchLimitations(value.limitations) + '。</p>'
    + researchRolesHtml(value)
    + '<details><summary>原记录标识与用量</summary>' + table(['项目', '报告记录'], [
      ['任务', text(value.task_id)], ['团队运行', text(value.team_run_id)],
      ['团队绑定', text(value.team_binding_hash)], ['结果', text(value.result_id)],
      ['快照', text(value.snapshot_id)], ['快照摘要', text(value.snapshot_hash)],
      ['原记录创建时间', text(value.created_at)], ['原记录完成时间', text(value.completed_at)],
      ['模型调用数', count(usage.calls)], ['输入 tokens', count(usage.input_tokens)],
      ['输出 tokens', count(usage.output_tokens)], ['实际费用', researchCost(usage)],
      ['原模型请求引用', sequence(usage.request_ids)],
    ]) + '</details></details>';
}

function researchHostBoundary(report) {
  return '<aside class="research-host-boundary" aria-label="回测流程与研究结果边界">'
    + '<p>回测流程状态：' + researchStatus(report?.status)
    + '；回测流程原失败码：' + researchOptionalText(report?.failure_code) + '。</p>'
    + '<p class="field-hint">回测流程结束不代表每轮研究成功；COMPLETED 仅表示回放流程结束，不代表五角色完成或策略已可执行。'
    + 'FAILED、BLOCKED 和有限分析以以下原研究记录为准。</p>'
    + '<p class="field-hint">这些编号属于本次回放的原始记录，当前页面支持查阅与完整导出，'
    + '不能据此定位当前账户的研究档案。</p></aside>';
}

function researchOutcomeSummary(rounds) {
  if (!Array.isArray(rounds)) return '';
  const failure = new Set(['FAILED', 'BLOCKED']);
  const limited = new Set(['LIMITED_ANALYSIS', 'TEAM_RESEARCH_LIMITED_ANALYSIS', 'LIMITED_ANALYSIS_WAITING', 'OBSERVATION_COMPLETED']);
  const failures = rounds.filter(row => isRecord(row) && (failure.has(row.status) || failure.has(row.run_status)));
  const limitedRounds = rounds.filter(row => isRecord(row) && !failure.has(row.status) && !failure.has(row.run_status)
    && (limited.has(row.status) || limited.has(row.run_status)));
  const reasons = [...new Set(failures.flatMap(row => [row.reason_code, row.error])
    .filter(value => typeof value === 'string' && value.length))];
  return '<p class="field-hint" role="status">逐轮原记录中明确标记失败/阻塞：' + failures.length
    + ' 轮；有限/观察结果：' + limitedRounds.length
    + ' 轮。其余记录不由这两个计数推断为成功。</p>'
    + (reasons.length ? '<p class="field-hint">失败/阻塞原原因：' + researchLimitations(reasons) + '。</p>' : '');
}

// Read the report's execution evidence only. A configured path, successful
// request, or aggregate count never establishes complete five-role research.
export function renderResearchExecution(report) {
  const heading = '<section class="stack-3 research-execution"><h3 class="card-title">实际研究执行</h3>' + researchHostBoundary(report);
  const execution = isRecord(report?.coverage) ? report.coverage.research_execution : undefined;
  if (!isRecord(execution)) {
    return heading + '<p class="field-hint">本报告未记录实际研究执行详情，无法确认单客户端或五角色团队路径、角色执行与缺失情况。</p></section>';
  }
  return heading + '<p class="field-hint">研究路径：' + researchMode(execution.mode)
    + '；就绪状态：' + researchStatus(execution.readiness) + '。</p>'
    + '<p class="field-hint">报告记录的完整五角色轮次：' + count(execution.completed_team_rounds)
    + '；实际完成模型角色记录总数：' + count(execution.model_roles_completed) + '。</p>'
    + '<p class="field-hint">路径选择和调用次数不代表五角色全部完成。有限分析保留其缺失范围，不能视为完整研究或交易资格。</p>'
    + '<p class="field-hint">整体缺失与限制：' + researchLimitations(execution.limitations) + '。</p>'
    + researchOutcomeSummary(execution.rounds)
    + (!Array.isArray(execution.rounds) ? '<p class="field-hint">逐轮执行记录未提供。</p>'
      : execution.rounds.length ? execution.rounds.map(researchRoundHtml).join('')
        : '<p class="field-hint">本报告没有逐轮团队执行记录，不能据此推断五角色已完成。</p>')
    + '</section>';
}
