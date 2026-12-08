// Daily reviews read the current account's original records; suggestions never activate a strategy.
import { paperUserUatEvidenceOptions, confirmPaperUserUatTask } from './api.js';

const esc = value => String(value ?? '未知').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const rows = value => Array.isArray(value) ? value : [];
const clockIssue = '本机校时尚未通过';
const UNAVAILABLE_CLOCK_CODES = new Set([
  'CLOCK_NOT_TRUSTED', 'CLOCK_UNCERTAINTY_EXCEEDED', 'PROBE_TIMEOUT',
  'PAPER_TRUSTED_CLOCK_NOT_READY', 'PAPER_TRUSTED_CLOCK_STALE',
  'PAPER_TRUSTED_CLOCK_REFRESHING', 'PAPER_TRUSTED_CLOCK_REALIGNING',
  'PAPER_TRUSTED_CLOCK_ROLLBACK',
]);
const isReviewClockIssue = code => typeof code === 'string' && UNAVAILABLE_CLOCK_CODES.has(code);
const explanationReason = value => isReviewClockIssue(value) ? clockIssue + '。' : ({
  MODEL_BUSY_RETRY: '研究团队正在使用模型，事实已保存，解释可稍后补齐。',
  MODEL_EXPLANATION_UNAVAILABLE: '本轮模型解释失败；事实报告仍可查看。',
  MODEL_RUNTIME_NOT_OPEN: '当前账户尚未打开模型运行环境；已有事实报告仍可查看。',
  MODEL_RUNTIME_CLOSED: '账户正在关闭或已关闭，请在重新打开后生成解释。',
  MODEL_RUNTIME_NOT_QUIESCENT: '研究团队正在执行任务，请在任务完成后重试。',
  MODEL_ROLE_PATH_PERSISTS_RESEARCH_RECORDS: '当前版本尚未接通复盘模型解释。',
  MODEL_CAPABILITY_NOT_READY: '模型服务尚未就绪，请检查当前账户的模型设置。',
}[value] || (value ? `服务返回：${value}` : '尚无可用模型解释。'));
const stateLabel = value => ({COMPLETE:'记录完整', PARTIAL:'部分来源缺失', SOURCE_UNAVAILABLE:'账户记录不可用', NO_ACTIVITY:'当日无活动'}[value] || value || '未知');
const facts = (title, value) => `<details><summary>${esc(title)}</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(value ?? null, null, 2))}</pre></details>`;
const positionReason = value => ({
  DAILY_NAV_OWNER_NOT_BOUND: '历史日终观察所有者尚未绑定。',
  DAILY_NAV_STORE_FILE_MISSING: '原始日终观察库文件不存在。',
  DAILY_NAV_TABLE_MISSING: '原始日终观察表不存在。',
  HISTORICAL_SNAPSHOT_ROW_MISSING: '该交易日没有已保存的日终观察行。',
  HISTORICAL_SNAPSHOT_DISPLAY_ONLY_OR_UNQUALIFIED: '该行仅为旧展示记录或未通过原所有者资格验证。',
  HISTORICAL_SNAPSHOT_ACCOUNT_MISMATCH: '该观察属于其他账户，已拒绝显示。',
  HISTORICAL_OBSERVATION_NOT_VERIFIED: '观察内容未通过原所有者验证，可能被篡改或不合格。',
  HISTORICAL_SNAPSHOT_READ_FAILED: '读取原始日终观察失败，状态保持不可用。',
  HISTORICAL_POSITION_PROJECTION_TRUNCATED: '持仓数量超过显示界限，仅展示一部分。',
  HISTORICAL_POSITION_PROJECTION_INVALID: '历史持仓明细缺失或格式不正确。',
  NO_HISTORICAL_POSITION_SNAPSHOT_OWNER: '旧报告未绑定历史日终持仓观察所有者。',
}[value] || (value ? `服务返回：${value}` : '未提供缺失原因。'));
const lotTable = (lots, emptyText) => lots.length
  ? `<div style="overflow:auto"><table><thead><tr><th>证券</th><th>数量</th><th>成本</th><th>可卖日期</th><th>原始批次</th></tr></thead><tbody>${lots.map(lot => `<tr><td>${esc(lot?.instrument_id)}</td><td>${esc(lot?.quantity)}</td><td>${esc(lot?.cost)}</td><td>${esc(lot?.sellable_date)}</td><td>${esc(lot?.order_id ?? lot?.lot_id)}</td></tr>`).join('')}</tbody></table></div>`
  : `<p>${esc(emptyText)}</p>`;


const MISSING_SOURCE_LABELS = {
  PaperLedgerStore: '模拟账户账本',
  DailyNavSnapshotStore: '历史日终快照',
  TeamRecordStore: '团队研究记录',
  StrategyWorkspaceStore: '策略工作区',
  RiskEventStream: '风控事件流',
  RiskLockStore: '风控锁定记录',
  RiskPolicyStore: '风控规则配置',
  AccountControlProfile: '账户控制配置',
  CloseResearch: '盘后研究',
  AccountReviewModel: '复盘模型解释',
  TrustedClock: '可信时钟',
};
const MISSING_REASON_LABELS = {
  LOCAL_SYSTEM_CLOCK_UNVERIFIED: '使用本机未验证时间（仅观察，无执行权）',
  OWNER_UNAVAILABLE_OR_INVALID: '记录库暂不可用或尚未初始化',
  HISTORICAL_SNAPSHOT_ROW_MISSING: '当日无已保存的历史日终观察',
  LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH: '账本不可用或与当前账户不匹配',
  ACCOUNT_REVIEW_CLOSE_NOT_REACHED: '尚未到达 16:00 收盘复盘时点',
  ACCOUNT_REVIEW_DAILY_SOURCE_UNAVAILABLE: '日线行情来源暂不可用',
  ACCOUNT_REVIEW_DAILY_FIELDS_UNAVAILABLE: '当日日线字段不完整',
  ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE: '缺少当日采集留存的日线数据',
  ACCOUNT_REVIEW_DAILY_CAPTURE_UNVERIFIED: '日线采集回执未通过核验',
  ACCOUNT_REVIEW_DAILY_DISPLAY_SCOPE_UNVERIFIED: '展示留存日线归属或口径未通过核验',
  ACCOUNT_REVIEW_MODEL_ROUTE_CHANGED: '模型路线已变更（未验证时钟下仅允许本机模型）',
  ACCOUNT_REVIEW_NEWS_WINDOW_CLOSED: '已超出公开新闻回溯时间窗',
  ACCOUNT_REVIEW_NEWS_SOURCE_UNAVAILABLE: '公开新闻来源暂不可用',
  ACCOUNT_REVIEW_NEWS_RESULT_INVALID: '公开新闻回执格式无效',
  ACCOUNT_REVIEW_NEWS_FAILED: '公开新闻读取失败',
  ACCOUNT_REVIEW_NEWS_SCOPE_LIMIT: '超出单轮新闻覆盖数量上限',
  ACCOUNT_REVIEW_RESEARCH_PARTIAL: '盘后研究部分来源缺失',
  ACCOUNT_REVIEW_TRADING_DAY_UNAVAILABLE: '所选日期不在账户交易日历内',
};
const CLOSE_NEWS_RELEVANCE = {
  ISSUER_CODE_MATCH: '发行人代码匹配',
  TITLE_MATCH: '标题匹配',
  SEARCH_QUERY_MATCH_ONLY: '仅搜索词命中（未核实归属）',
};
const reviewSourceLabel = source => Object.hasOwn(MISSING_SOURCE_LABELS, source) ? MISSING_SOURCE_LABELS[source] : source;
const reviewIssueText = code => isReviewClockIssue(code)
  ? clockIssue
  : (Object.hasOwn(MISSING_REASON_LABELS, code) ? MISSING_REASON_LABELS[code] : code);
const revisionNumber = report => Number.isSafeInteger(report?.revision) && report.revision > 0 ? report.revision : 0;

export function accountReviewRevisionLabel(report) {
  return revisionNumber(report) ? `修订 ${report.revision}` : '修订未知';
}

function announcementLink(value) {
  try {
    const url = new URL(value);
    return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password ? url.href : '';
  } catch {
    return '';
  }
}

function closeResearchNewsItem(symbol, item) {
  const href = announcementLink(item.source_url);
  const date = /^\d{4}-\d{2}-\d{2}$/.test(item.publication_date) ? item.publication_date : '日期未知';
  const relevance = typeof item.relevance === 'string' && item.relevance.trim()
    ? ` · 相关性：${esc(Object.hasOwn(CLOSE_NEWS_RELEVANCE, item.relevance) ? CLOSE_NEWS_RELEVANCE[item.relevance] : item.relevance)}`
    : '';
  return `<li>${esc(symbol)} · ${esc(item.title)}
    <div class="field-hint">${esc(item.source_host || item.reported_publisher || '来源未知')} · ${esc(date)}${relevance}${href
      ? ` · <a href="${esc(href)}" target="_blank" rel="noopener noreferrer">原文</a>` : ''}</div></li>`;
}

export function renderAccountReviewCloseResearch(report) {
  const sections = report?.sections;
  const close = sections?.close_research;
  if (!close || close.date !== report.date || close.execution_authority !== false) return '';
  const symbols = rows(close.symbols);
  const judgment = sections.judgment_and_deviations;
  const unverifiedClock = close.clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close.observation_clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close.clock_trust === 'UNVERIFIED'
    || close.daily_finality === 'UNVERIFIED'
    || close.point_in_time_qualified === false
    || rows(report?.missing).some(item => item?.reason === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED');
  const missedMarket = symbols.some(row => row?.daily?.status === 'UNAVAILABLE'
    && rows(row.daily.reasons).some(isReviewClockIssue));
  const missedModel = judgment?.status === 'BLOCKED' && isReviewClockIssue(judgment.reason);
  const clockBlocked = isReviewClockIssue(close.reason) || isReviewClockIssue(close.clock_fallback_reason) || missedMarket || missedModel;
  const omittedCount = Number.isSafeInteger(close.omitted_news_symbol_count)
    ? close.omitted_news_symbol_count : close.omitted_symbol_count;
  const status = [
    close.status === 'PARTIAL' ? '盘后研究部分完成' : close.status === 'COMPLETE' ? '盘后研究已完成' : '',
    clockBlocked ? clockIssue : '',
    missedMarket ? '受影响标的的日线行情未读取' : '',
    missedModel ? '本轮模型解释未运行' : '',
    Number.isSafeInteger(omittedCount) && omittedCount > 0
      ? `另有 ${omittedCount} 只配置标的超出单轮覆盖上限` : '',
  ].filter(Boolean);
  const clockNotice = unverifiedClock
    ? '<p class="lock-hint" role="note">本轮盘后研究与日线按本机未验证时间采集（日线终态未核验，非正式 PIT 截点），仅供观察复盘，不具模拟下单执行权。</p>'
    : '';
  const dailyRows = symbols
    .filter(row => row?.daily?.fields && typeof row.daily.fields === 'object' && row.daily.fields.close?.value != null)
    .map(row => {
      const daily = row.daily;
      const ohlc = daily.fields.open?.value != null
        ? `（开 ${esc(daily.fields.open.value)} / 高 ${esc(daily.fields.high?.value)} / 低 ${esc(daily.fields.low?.value)}）` : '';
      const displayOnly = daily.model_input_authorized === false ? ' · 仅展示留存日线（未送入模型）' : '';
      const received = typeof daily.source_received_at === 'string' && daily.source_received_at
        ? ` · 留存采集 ${esc(daily.source_received_at)}` : '';
      return `<li>${esc(row.symbol)} · 收盘 ${esc(daily.fields.close.value)}${ohlc}${displayOnly}${received}</li>`;
    });
  const announcements = symbols.flatMap(row => rows(row?.news?.items)
    .filter(item => item?.kind === 'OFFICIAL_ANNOUNCEMENT' && typeof item.title === 'string' && item.title.trim())
    .map(item => closeResearchNewsItem(row.symbol, item)));
  const media = symbols.flatMap(row => rows(row?.news?.items)
    .filter(item => item?.kind !== 'OFFICIAL_ANNOUNCEMENT' && typeof item?.title === 'string' && item.title.trim())
    .map(item => closeResearchNewsItem(row.symbol, item)));
  return `${clockNotice}${status.length ? `<p class="field-hint">${esc(status.join('。'))}。</p>` : ''}
    ${dailyRows.length ? `<h4>盘后日线摘要</h4><ul class="stack-2">${dailyRows.join('')}</ul>` : ''}
    ${announcements.length ? `<h4>已取得的公告</h4><ul class="stack-2">${announcements.join('')}</ul>` : ''}
    ${media.length ? `<h4>盘后媒体与公开报道</h4><ul class="stack-2">${media.join('')}</ul>` : ''}`;
}

function reviewHistoryMarkup(reports) {
  const grouped = new Map();
  for (const report of reports) {
    const date = /^\d{4}-\d{2}-\d{2}$/.test(report.date) ? report.date : null;
    const key = date ? 'date:' + date : 'report:' + report.review_id;
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(report);
  }
  const reviewButton = (report, latest = false) =>
    `<button type="button" class="btn" data-review-id="${esc(report.review_id)}">${esc(report.date)} · ${esc(stateLabel(report.status))} · ${latest ? '最新' : ''}${accountReviewRevisionLabel(report)}</button>`;
  return [...grouped.values()].map(revisions => {
    const [latest, ...earlier] = revisions.sort((a, b) => revisionNumber(b) - revisionNumber(a));
    return `<div class="review-history-group">${reviewButton(latest, earlier.length > 0 && revisionNumber(latest) > 0)}${earlier.length
      ? `<details><summary>旧修订（${earlier.length} 版）</summary>${earlier.map(report => reviewButton(report)).join(' ')}</details>`
      : ''}</div>`;
  }).join('') || '<p>没有已保存的复盘。</p>';
}

export function renderAccountReview(report) {
  if (!report || typeof report !== 'object' || Array.isArray(report)
      || typeof report.review_id !== 'string' || !report.review_id) throw new Error('复盘报告格式不正确。');
  const sections = report.sections || {};
  const trading = sections.orders_and_fills || {};
  const research = sections.strategy_and_research || {};
  const judgment = sections.judgment_and_deviations || {};
  const positions = sections.positions || {};
  const rawHistorical = positions.historical_end_of_day;
  const reportedHistorical = rawHistorical && typeof rawHistorical === 'object' && !Array.isArray(rawHistorical)
    ? rawHistorical
    : {status:'UNAVAILABLE', reason:'NO_HISTORICAL_POSITION_SNAPSHOT_OWNER'};
  const historical = ['KNOWN', 'PARTIAL'].includes(reportedHistorical.status) && !Array.isArray(reportedHistorical.lots)
    ? {...reportedHistorical, status:'UNKNOWN', reason:'HISTORICAL_POSITION_PROJECTION_INVALID'}
    : reportedHistorical;
  const currentLots = Array.isArray(positions.current) ? positions.current : null;
  const historicalLots = Array.isArray(historical.lots) ? historical.lots : null;
  const historicalVerified = (historical.status === 'KNOWN' || historical.status === 'PARTIAL')
    && Array.isArray(historical.lots);
  const dailyClose = historicalVerified && historical.daily_close && typeof historical.daily_close === 'object'
    && !Array.isArray(historical.daily_close) ? historical.daily_close : null;
  const receivedTimes = dailyClose?.source_received_at;
  const dailyReceipts = receivedTimes && typeof receivedTimes === 'object' && !Array.isArray(receivedTimes)
    ? Object.entries(receivedTimes).map(([instrument, received]) => `${instrument}: ${received}`).join('；')
    : '';
  const displayedHistoricalStatus = historicalVerified
    ? historical.status
    : (historical.status === 'UNAVAILABLE' ? 'UNAVAILABLE' : 'UNKNOWN');
  const historicalReason = historical.reason
    || (historicalVerified ? null : 'HISTORICAL_OBSERVATION_NOT_VERIFIED');
  const missing = rows(report.missing);
  const fills = rows(trading.fills);
  const fee = trading.fees?.status === 'KNOWN' ? `${trading.fees.value} 元` : '未知（来源不完整）';
  const closeResearch = renderAccountReviewCloseResearch(report);
  const explanation = judgment.status === 'GENERATED' && typeof judgment.text === 'string'
    ? `<p style="white-space:pre-wrap">${esc(judgment.text)}</p>`
    : closeResearch && judgment.status === 'BLOCKED' && isReviewClockIssue(judgment.reason) ? ''
      : `<p>模型解释尚未生成或暂不可用。${esc(explanationReason(judgment.reason))}以下仅为原始记录的事实整理。</p>`;
  return `<div class="toolbar-inline"><button class="btn" type="button" data-account-review-export>导出完整复盘 JSON</button></div>
    <h3>${esc(report.date)} · ${esc(stateLabel(report.status))}</h3>
    <p class="field-hint">账户 ${esc(report.account_id)} · 生成于 ${esc(report.generated_at)} · ${accountReviewRevisionLabel(report)}</p>
    <p>当日订单 ${esc(trading.order_count)} 笔，成交 ${esc(trading.fill_count)} 笔；已记录费用：${esc(fee)}。</p>
    <p>当日已实现盈亏：${esc(trading.daily_realized_pnl?.status === 'KNOWN' ? trading.daily_realized_pnl.value : '不可用，不由累计盈亏推算')}。</p>
    ${fills.length ? `<div style="overflow:auto"><table><thead><tr><th>成交时间</th><th>证券</th><th>方向</th><th>数量</th><th>价格</th><th>费用</th></tr></thead><tbody>${fills.map(fill => `<tr><td>${esc(fill.occurred_at)}</td><td>${esc(fill.instrument_id)}</td><td>${esc(fill.side)}</td><td>${esc(fill.quantity)}</td><td>${esc(fill.price)}</td><td>${esc(fill.fees)}</td></tr>`).join('')}</tbody></table></div>` : '<p>没有可展示的当日成交；记录是否完整以来源状态为准。</p>'}
    <h4>研究与判断</h4>${closeResearch}${explanation}
    <p>研究记录 ${rows(research.runs).length} 条，角色记录 ${rows(research.roles).length} 条。改进建议须由本人批准后才可改变策略或风险参数。</p>
    ${facts('订单及成交原记录', trading)}${facts('策略、研究依据和角色记录', research)}
    <h4>持仓与控制</h4>
    <p>当前快照（生成报告时）：${currentLots ? `${currentLots.length} 笔持仓` : '不可用'}；持仓时间口径：${positions.time_basis === 'GENERATION_TIME_SNAPSHOT' ? '生成报告时的快照，不能作为历史日终持仓' : esc(positions.time_basis)}。</p>
    ${currentLots ? lotTable(currentLots, '当前快照为空仓（0 笔）。') : ''}
    <p>历史日终持仓：${displayedHistoricalStatus === 'KNOWN'
      ? `已验证，${historicalLots.length} 笔。`
      : displayedHistoricalStatus === 'PARTIAL'
        ? `已验证但仅展示 ${historicalLots.length} / ${esc(historical.lot_count)} 笔（PARTIAL）；${esc(positionReason(historicalReason))}`
        : displayedHistoricalStatus === 'UNAVAILABLE'
          ? `不可用；${esc(positionReason(historicalReason))}`
          : `未知；${esc(positionReason(historicalReason))}`}</p>
    ${historicalVerified ? `<p class="field-hint">历史观察：交易日 ${esc(historical.trading_day)} · 截至 ${esc(historical.as_of)} · 来源 ${esc(historical.source)} · 账本版本 ${esc(historical.ledger_version)} · 观察 digest ${esc(historical.observation_digest)}</p>` : ''}
    ${dailyClose ? `<p class="field-hint">日线日终基准 · 实际数据接收 ${esc(dailyReceipts || '无行情接收记录')} · 最近成交确认 ${esc(dailyClose.latest_confirmation_at || '无已记录成交')}。</p>` : ''}
    ${historicalVerified ? lotTable(historicalLots, '已验证观察为空仓（0 笔）。') : ''}
    ${facts('持仓来源', positions)}${facts('风险与控制记录', sections.risk_and_control)}
    <h4>缺失信息</h4>${missing.length ? `<ul>${missing.map(item => `<li>${esc(reviewSourceLabel(item.source))}：${esc(reviewIssueText(item.reason))}${item.record_id ? `（${esc(item.record_id)}）` : ''}</li>`).join('')}</ul>` : '<p>本报告未列出缺失项；这不代表模拟账户或数据源已通过全部验收。</p>'}
    ${facts('查看来源引用与适用范围', report.sources)}<p class="field-hint">报告编号：${esc(report.review_id)}</p>`;
}

export function accountReviewExport(report) {
  if (!report || typeof report !== 'object' || Array.isArray(report)
      || typeof report.review_id !== 'string' || !report.review_id) {
    throw new Error('复盘报告尚未完整读取，不能导出。');
  }
  const safeDate = /^\d{4}-\d{2}-\d{2}$/.test(report.date) ? report.date : 'unknown-date';
  const identifier = report.review_id.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 96) || 'review';
  return {
    filename: `account-review-${safeDate}-${identifier}.json`,
    text: JSON.stringify(report, null, 2),
  };
}

export function renderAccountReviewSchedule(value) {
  if (!value || typeof value !== 'object' || typeof value.enabled !== 'boolean' || typeof value.state !== 'string') return '自动复盘状态不可用，不能确认是否已运行。';
  const labels = {STARTING:'正在启动', WAITING:'等待到期', RUNNING:'正在生成', RETRY_WAIT:'等待有限重试', FAILED:'本轮重试已结束', SUCCESS:'已保存', SUCCESS_PARTIAL:'已保存，部分来源缺失', NO_DATA:'已保存，未观察到交易活动', SOURCE_UNAVAILABLE:'来源不可用', ACCOUNT_NOT_INITIALIZED:'账户尚未初始化', CLOCK_ROLLBACK:'系统时间回拨，等待恢复', CLOSED:'宿主已关闭', ERROR:'调度异常', UNAVAILABLE:'调度不可用', DISABLED:'已停用'};
  const last = value.last_success;
  return `${value.enabled ? '已启用' : '未启用'} · ${labels[value.state] || value.state} · ${value.timezone || '时区未知'} ${value.daily_time || '时间未知'}。下次安排：${value.next_due || '未确定'}。最近保存：${last?.date || '暂无'}${last?.report_id ? `（${last.report_id}）` : ''}。${value.last_error ? `原因：${reviewIssueText(value.last_error)}。` : ''}`;
}

export function mountAccountReview(doc, post, getHostPreferences, getCurrentAccountId) {
  const host = doc.getElementById('account-review-block');
  if (!host) return;
  const $ = id => doc.getElementById(id);
  const date = $('account-review-date');
  if (!date.value) {
    const parts = new Intl.DateTimeFormat('en', {timeZone:'Asia/Shanghai', year:'numeric', month:'2-digit', day:'2-digit'}).formatToParts(new Date());
    const part = type => parts.find(item => item.type === type).value;
    date.value = `${part('year')}-${part('month')}-${part('day')}`;
  }
  const scheduleButton = $('account-review-schedule-refresh');
  let scheduleReading = false;
  let scheduleSequence = 0;
  if (scheduleButton && typeof getHostPreferences === 'function') {
    scheduleButton.addEventListener('click', async () => {
      if (scheduleReading) return;
      const requestAccountId = typeof getCurrentAccountId === 'function' ? getCurrentAccountId() : '';
      if (typeof getCurrentAccountId === 'function' && !requestAccountId) {
        $('account-review-schedule').textContent = '当前账户未就绪，不能读取自动复盘状态。';
        return;
      }
      const sequence = ++scheduleSequence;
      scheduleReading = true;
      scheduleButton.disabled = true;
      const status = $('account-review-schedule');
      status.textContent = '正在读取自动复盘状态…';
      try {
        const result = await getHostPreferences();
        if (sequence !== scheduleSequence
            || (typeof getCurrentAccountId === 'function' && requestAccountId !== getCurrentAccountId())) return;
        status.textContent = renderAccountReviewSchedule(result?.account_review_schedule);
      } catch (error) {
        if (sequence !== scheduleSequence
            || (typeof getCurrentAccountId === 'function' && requestAccountId !== getCurrentAccountId())) return;
        status.textContent = `自动复盘状态读取失败：${error?.message || '宿主不可用'}。不能确认是否已运行；可继续查看已保存报告。`;
      } finally {
        if (sequence === scheduleSequence) {
          scheduleReading = false;
          controls();
        }
      }
    });
  }
  let busy = false;
  let requestSequence = 0;
  let nextCursor = null;
  const loadedReports = new Map();
  let selectedReport = null;
  let boundAccountId = typeof getCurrentAccountId === 'function' ? getCurrentAccountId() : '';
  function setAccountId(value) {
    const next = typeof value === 'string' ? value : '';
    if (next === boundAccountId) return false;
    boundAccountId = next;
    requestSequence += 1;
    scheduleSequence += 1;
    scheduleReading = false;
    if (scheduleButton) scheduleButton.disabled = false;
    busy = false;
    selectedReport = null;
    nextCursor = null;
    loadedReports.clear();
    $('account-review-list').textContent = '';
    $('account-review-content').textContent = '';
    $('account-review-schedule').textContent = next
      ? '账户已变化；请重新读取自动复盘状态。'
      : '当前账户未就绪；无法确认自动复盘状态。';
    $('account-review-status').textContent = next
      ? '账户已切换，旧账户复盘已清除；请重新读取当前账户记录。'
      : '当前账户未就绪；复盘记录已清除。';
    controls();
    return true;
  }
  function controls() {
    for (const button of host.querySelectorAll('button')) button.disabled = busy;
    if (scheduleButton) scheduleButton.disabled = busy || scheduleReading;
    $('account-review-next').disabled = busy || nextCursor === null;
  }
  async function run(action, payload, consume) {
    if (busy) return;
    if (typeof getCurrentAccountId === 'function') setAccountId(getCurrentAccountId());
    if (typeof getCurrentAccountId === 'function' && !boundAccountId) {
      $('account-review-status').textContent = '当前账户未就绪，不能读取复盘记录。';
      return;
    }
    if (action === 'get' || action === 'generate') {
      selectedReport = null;
      $('account-review-content').textContent = '';
    }
    const accountId = boundAccountId;
    const sequence = ++requestSequence;
    busy = true;
    controls();
    $('account-review-status').textContent = '正在读取当前账户记录…';
    try {
      const result = await post(`/api/workbench/account_review_${action}`, payload, {timeoutMs:action === 'generate' ? 60_000 : 15_000});
      if (sequence !== requestSequence || accountId !== boundAccountId
          || (typeof getCurrentAccountId === 'function' && accountId !== getCurrentAccountId())) return;
      if (action === 'list' && rows(result?.reports).some(report => report?.account_id !== accountId)) {
        throw new Error('复盘列表与当前账户不一致，已拒绝显示。');
      }
      const doneText = consume(result);
      $('account-review-status').textContent = typeof doneText === 'string' && doneText
        ? doneText
        : '已读取。来源缺失和未生成的模型解释将在报告中明确显示。';
    } catch (error) {
      if (sequence !== requestSequence || accountId !== boundAccountId) return;
      $('account-review-status').textContent = error?.code === 'REQUEST_TIMEOUT_UNKNOWN'
        ? (action === 'generate'
          ? '等待复盘结果超时，后台可能仍在生成。请先读取已保存复盘确认结果，避免重复生成；不会自动重试。'
          : '读取复盘超时。请稍后手动重试；不会自动重试。')
        : `未完成：${error?.message || '本地服务不可用'}。请检查账户初始化及服务状态；不会自动重试。`;
    } finally {
      if (sequence === requestSequence) {
        busy = false;
        controls();
      }
    }
  }
  function show(result) {
    if (typeof getCurrentAccountId === 'function'
        && result?.report?.account_id !== boundAccountId) {
      throw new Error('复盘报告与当前账户不一致，已拒绝显示。');
    }
    const rendered = renderAccountReview(result?.report);
    selectedReport = result.report;
    $('account-review-content').innerHTML = `${rendered}<section class="account-review-user-uat"><h3>本次复盘体验</h3><p class="field-hint">只有你明确点击下方按钮，系统才会核对这份已打开报告并记录你的体验。</p><label class="field">体验结果<select data-review-uat-outcome><option value="COMPLETED">已完成</option><option value="BLOCKED">遇到阻碍</option><option value="NEEDS_GUIDANCE">需要指引</option></select></label><label class="field">补充说明（遇到阻碍或需要指引时必填）<textarea data-review-uat-note maxlength="500"></textarea></label><button type="button" class="btn" data-review-uat>记录我对这份报告的体验</button><p role="status" data-review-uat-status></p></section>`;
  }
  async function recordCurrentReviewExperience() {
    if (!selectedReport || busy) return;
    if (typeof getCurrentAccountId === 'function'
        && selectedReport.account_id !== getCurrentAccountId()) {
      setAccountId(getCurrentAccountId());
      $('account-review-status').textContent = '账户已变化；请重新读取当前账户报告。';
      return;
    }
    const report = selectedReport;
    const sequence = ++requestSequence;
    const outcome = $('account-review-content').querySelector('[data-review-uat-outcome]')?.value || 'COMPLETED';
    const userNote = $('account-review-content').querySelector('[data-review-uat-note]')?.value || '';
    busy = true;
    controls();
    const status = $('account-review-content').querySelector('[data-review-uat-status]');
    if (status) status.textContent = '正在核对原账户中这份已打开的报告…';
    try {
      const result = await paperUserUatEvidenceOptions('REVIEW');
      if (sequence !== requestSequence || report !== selectedReport
          || report.account_id !== boundAccountId) return;
      const expectedRef = `account-review:${report.review_id}`;
      const option = rows(result?.options).find(item => item?.source_ref === expectedRef);
      if (!option || typeof option.selection_token !== 'string') {
        if (status) status.textContent = '没有找到当前候选上下文中新打开的这份报告。请先核验安装版本，再重新打开报告。';
        return;
      }
      const saved = await confirmPaperUserUatTask({
        taskId: 'REVIEW', outcome, userNote,
        evidenceToken: option.selection_token,
      });
      if (sequence !== requestSequence || report !== selectedReport) return;
      if (status) status.textContent = `已记录为用户报告（${saved?.status || 'USER_REPORTED'}）；这不是验收通过结论。`;
    } catch (error) {
      if (sequence === requestSequence && report === selectedReport && status) {
        status.textContent = `未记录：${error?.body?.error || error?.code || error?.message || '请重新核对报告。'}`;
      }
    } finally {
      if (sequence === requestSequence) {
        busy = false;
        controls();
      }
    }
  }
  function list(cursor) {
    return run('list', {limit:10, cursor}, result => {
      if (!Array.isArray(result?.reports) || !(result.next_cursor === null || typeof result.next_cursor === 'string')) throw new Error('复盘列表格式不正确');
      nextCursor = result.next_cursor;
      if (cursor === null) loadedReports.clear();
      for (const report of result.reports) {
        if (typeof report?.review_id !== 'string' || !report.review_id) continue;
        const { review_id, date, status, revision } = report;
        loadedReports.set(review_id, { review_id, date, status, revision });
      }
      $('account-review-list').innerHTML = reviewHistoryMarkup(loadedReports.values());
      for (const button of $('account-review-list').querySelectorAll('[data-review-id]')) {
        button.addEventListener('click', () => {
          $('account-review-content').textContent = '';
          return run('get', {review_id:button.dataset.reviewId}, show);
        });
      }
    });
  }
  $('account-review-generate').addEventListener('click', () => {
    if (busy) return;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date.value) || !date.checkValidity()) {
      $('account-review-status').textContent = '请选择有效的上海日期。';
      return;
    }
    $('account-review-content').textContent = '';
    return run('generate', {date:date.value}, show);
  });
  $('account-review-refresh')?.addEventListener('click', () => {
    if (busy) return;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date.value) || !date.checkValidity()) {
      $('account-review-status').textContent = '请选择有效的上海日期。';
      return;
    }
    $('account-review-content').textContent = '';
    return run('generate', {date:date.value, refresh_if_changed:true}, result => {
      show(result);
      return `已完成手动检查与补报（${accountReviewRevisionLabel(result?.report)}）。旧修订仍可在下方列表追溯。`;
    });
  });
  $('account-review-load').addEventListener('click', () => list(null));
  $('account-review-next').addEventListener('click', () => nextCursor === null ? undefined : list(nextCursor));
  $('account-review-content').addEventListener('click', (event) => {
    const uatTrigger = event.target?.closest?.('[data-review-uat]');
    if (uatTrigger) {
      event.preventDefault?.();
      return recordCurrentReviewExperience();
    }
    const trigger = event.target?.closest?.('[data-account-review-export]');
    if (!trigger || !selectedReport || busy) return;
    if (typeof getCurrentAccountId === 'function'
        && selectedReport.account_id !== getCurrentAccountId()) {
      setAccountId(getCurrentAccountId());
      $('account-review-status').textContent = '账户已变化；旧复盘已清除，请重新读取当前账户记录。';
      return;
    }
    let url = null;
    let link = null;
    try {
      const value = accountReviewExport(selectedReport);
      url = URL.createObjectURL(new Blob([value.text], { type: 'application/json;charset=utf-8' }));
      link = doc.createElement('a');
      link.href = url;
      link.download = value.filename;
      doc.body?.appendChild(link);
      link.click();
      $('account-review-status').textContent = '已请求浏览器下载完整复盘 JSON；浏览器是否保存由浏览器决定。';
    } catch (error) {
      $('account-review-status').textContent = `未能请求复盘下载：${error?.message || '当前窗口不支持下载'}。`;
    } finally {
      link?.remove();
      if (url) {
        const released = url;
        const schedule = doc.defaultView?.setTimeout?.bind(doc.defaultView)
          || globalThis.setTimeout.bind(globalThis);
        schedule(() => URL.revokeObjectURL(released), 30_000);
      }
    }
  });
  controls();
  return { setAccountId };
}
