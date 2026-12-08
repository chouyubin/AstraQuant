import { getHostPreferences, post } from './api.js';
import { renderAccountReviewSchedule } from './account-review.js';
import { esc } from './terminal/format.js';

const observationsByRoot = new WeakMap();

export function homeObservationsMarkup({ accountId, symbols, symbol, open = '' }) {
  const list = Array.isArray(symbols) ? symbols : [];
  const options = list.map(value => `<option value="${esc(value)}"${value === symbol ? ' selected' : ''}>${esc(value)}</option>`);
  return `<details class="paper-home-disclosure" data-home-observations data-owner="${esc(accountId)}"${open}>
    <summary>自选新闻与每日复盘</summary>
    <h3>自选新闻</h3>
    ${accountId && options.length ? `<div class="toolbar-inline"><label for="home-observation-symbol">证券</label>
      <select id="home-observation-symbol" class="input" data-observation-symbol>${options.join('')}</select>
      <button type="button" class="btn btn-sm" data-observation-news>联网刷新新闻</button>
      ${options.length > 1 ? `<button type="button" class="btn btn-sm" data-observation-news-all>刷新全部自选（${options.length} 只）</button>` : ''}</div>` : ''}
    <p class="field-hint" role="status" data-observation-news-status>${!accountId ? '当前账户未就绪。' : options.length ? '尚未联网刷新。' : '在图表添加自选股后可查看新闻。'}</p>
    <div data-observation-news-list></div>
    <h3>每日复盘</h3>
    <p class="field-hint" role="status" data-observation-schedule>${accountId ? '展开后读取自动复盘状态。' : '当前账户未就绪。'}</p>
    <div aria-live="polite" data-observation-report></div>
    <div class="toolbar-inline">
      <a class="btn btn-sm" href="/history.html#account-review-block">查看复盘历史</a>
      ${accountId ? '<button type="button" class="btn btn-sm" data-observation-review>重新读取复盘状态</button>' : ''}
    </div>
  </details>`;
}

const NEWS_TYPES = {
  OFFICIAL_ANNOUNCEMENT: '公告',
  OFFICIAL_LINK: '官方链接 · 公告未核验',
  MEDIA: '媒体',
};
const NEWS_RELEVANCE = {
  ISSUER_CODE_MATCH: '发行人代码匹配',
  TITLE_MATCH: '标题匹配',
  SEARCH_QUERY_MATCH_ONLY: '仅搜索词命中（未核实归属）',
};
const SOURCE_NAMES = { CNINFO: '巨潮资讯', EASTMONEY_MEDIA: '东方财富', SEARXNG: '网络搜索' };
const SOURCE_STATES = {
  OBSERVED: '已返回记录', EMPTY: '本次未返回记录', EMPTY_OBSERVATION: '本次未返回记录',
  PARTIAL: '部分可读', PARTIAL_OBSERVATION: '部分可读', NOT_CONFIGURED: '未配置', UNAVAILABLE: '不可用',
};
const SOURCE_REASON_LABELS = {
  NEWS_SEARCH_TIME_LIMIT: '等待超时',
  NEWS_SEARCH_SOURCE_BUSY: '并发槽位忙',
  CNINFO_SCOPE_UNSUPPORTED: '暂不支持该板块',
  WEB_SEARCH_NOT_CONFIGURED: '未配置搜索端点',
  WEB_SEARCH_RESULTS_INCOMPLETE: '部分搜索引擎无响应',
  WEB_SEARCH_RESPONSE_INVALID: '返回格式无效',
};
const NEWS_STATES = { OBSERVED: '已取得本次搜索回执', PARTIAL: '部分来源不可用', UNAVAILABLE: '新闻来源暂不可用' };
const REPORT_STATES = { COMPLETE: '记录完整', PARTIAL: '部分来源缺失', SOURCE_UNAVAILABLE: '账户记录不可用', NO_ACTIVITY: '当日无活动' };
const PUBLIC_STOCK_NEWS_MAX_SYMBOLS = 16;
const COMPLETE_SOURCE_STATUSES = new Set(['OBSERVED', 'EMPTY', 'EMPTY_OBSERVATION']);
const PARTIAL_SOURCE_STATUSES = new Set(['OBSERVED', 'EMPTY', 'EMPTY_OBSERVATION', 'PARTIAL', 'PARTIAL_OBSERVATION']);
const label = (map, key, fallback) => Object.hasOwn(map, key) ? map[key] : fallback;

function sourceLink(value) {
  if (typeof value !== 'string' || !/^https?:\/\//i.test(value) || /[\s\\\x00-\x1f]/.test(value)) return null;
  try {
    const link = new URL(value);
    return ['https:', 'http:'].includes(link.protocol) && !link.username && !link.password ? link : null;
  } catch {
    return null;
  }
}

function dateLabel(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return '日期未知';
  const parsed = new Date(value);
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value ? value : '日期未知';
}

function formatSourceSummary(source) {
  const name = label(SOURCE_NAMES, source.search_provider, '未知来源');
  const state = label(SOURCE_STATES, source.status, '状态未知');
  const reason = typeof source.reason_code === 'string' && source.reason_code.trim()
    ? label(SOURCE_REASON_LABELS, source.reason_code, source.reason_code) : '';
  return reason ? `${name}：${state}（${reason}）` : `${name}：${state}`;
}

function newsRowMarkup(item) {
  const link = sourceLink(item.source_url);
  const title = typeof item.title === 'string' && item.title.trim() ? item.title : '标题未知';
  const publisher = typeof item.reported_publisher === 'string' && item.reported_publisher.trim();
  const source = [publisher, link?.hostname].filter(Boolean).join(' · ') || '来源未知';
  const date = dateLabel(item.publication_date);
  const dateSource = date !== '日期未知' && item.publication_date_status === 'INDEX_REPORTED' ? '（索引日期）' : '';
  const relevance = typeof item.relevance === 'string' && item.relevance.trim()
    ? ` · 相关性：${esc(label(NEWS_RELEVANCE, item.relevance, item.relevance))}` : '';
  return `<li><strong>${esc(label(NEWS_TYPES, item.kind, '类别未知'))} · ${esc(title)}</strong>
    <div class="field-hint">${esc(source)} · ${esc(date)}${dateSource}${relevance}${link
      ? ` · <a href="${esc(link.href)}" target="_blank" rel="noopener noreferrer">原文</a>` : ' · 原文链接不可用'}</div></li>`;
}

export function publicNewsDisplay(result, symbol) {
  const sources = result?.sources;
  if (result?.schema_id !== 'AQN-PUBLIC-STOCK-NEWS/1' || !Object.hasOwn(NEWS_STATES, result.status)
      || !Array.isArray(result.symbols) || result.symbols.length !== 1 || result.symbols[0] !== symbol
      || !Array.isArray(result.items) || result.items.some(item => item?.symbol !== symbol)
      || !Array.isArray(sources) || sources.some(source => source?.symbol !== symbol)
      || result.model_input_authorized !== false || result.execution_authorized !== false) {
    throw new Error('NEWS_RECEIPT_UNAVAILABLE');
  }
  const announcements = result.items.filter(item => item?.kind === 'OFFICIAL_ANNOUNCEMENT');
  const media = result.items.filter(item => item?.kind !== 'OFFICIAL_ANNOUNCEMENT');
  const uses = sources.map(formatSourceSummary);
  const incompleteSources = sources.filter(source => !['OBSERVED', 'EMPTY', 'EMPTY_OBSERVATION'].includes(source.status));
  const gapMarkup = incompleteSources.length
    ? `<p class="field-hint obs-news-gaps">来源缺项：${esc(incompleteSources.map(formatSourceSummary).join(' · '))}。</p>` : '';

  let markup;
  if (!result.items.length) {
    markup = `<p class="field-hint">本次没有可展示的新闻记录。</p>${gapMarkup}`;
  } else {
    const groups = [];
    groups.push(`<section class="obs-news-group" data-news-group="announcements"><h4>官方公告（${announcements.length} 条）</h4>${
      announcements.length ? `<ul class="stack-2">${announcements.map(newsRowMarkup).join('')}</ul>`
        : '<p class="field-hint">本次未返回官方公告。</p>'
    }</section>`);
    groups.push(`<section class="obs-news-group" data-news-group="media"><h4>媒体与公开报道（${media.length} 条）</h4>${
      media.length ? `<ul class="stack-2">${media.map(newsRowMarkup).join('')}</ul>`
        : '<p class="field-hint">本次未返回媒体报道。</p>'
    }</section>`);
    markup = `${groups.join('')}${gapMarkup}`;
  }
  return {
    status: `${NEWS_STATES[result.status]}。${uses.length ? uses.join(' · ') + '。' : ''}覆盖范围尚未核实。`,
    markup,
    receiptStatus: result.status,
  };
}

export function publicNewsBatchDisplay(result, symbols) {
  const expected = Array.isArray(symbols) ? symbols : [];
  const allowed = new Set(expected);
  const sources = result?.sources;
  if (!expected.length || result?.schema_id !== 'AQN-PUBLIC-STOCK-NEWS/1'
      || !Object.hasOwn(NEWS_STATES, result.status)
      || !Array.isArray(result.symbols) || result.symbols.length !== expected.length
      || result.symbols.some((value, index) => value !== expected[index])
      || !Array.isArray(result.items) || result.items.some(item => !allowed.has(item?.symbol))
      || !Array.isArray(sources) || sources.some(source => !allowed.has(source?.symbol))
      || result.model_input_authorized !== false || result.execution_authorized !== false) {
    throw new Error('NEWS_RECEIPT_UNAVAILABLE');
  }
  const displays = new Map();
  for (const sym of expected) {
    const symSources = sources.filter(source => source.symbol === sym);
    const symItems = result.items.filter(item => item.symbol === sym);
    const states = symSources.map(source => source.status);
    const symStatus = states.length && states.every(state => COMPLETE_SOURCE_STATUSES.has(state))
      ? 'OBSERVED'
      : states.some(state => PARTIAL_SOURCE_STATUSES.has(state))
        ? 'PARTIAL'
        : 'UNAVAILABLE';
    displays.set(sym, publicNewsDisplay({
      ...result,
      status: symStatus,
      symbols: [sym],
      items: symItems,
      sources: symSources,
    }, sym));
  }
  return displays;
}

export function latestAccountReviewMarkup(value, accountId) {
  if (!Array.isArray(value?.reports) || value.reports.some(row => row?.account_id !== accountId
      || typeof row.review_id !== 'string' || !row.review_id)) throw new Error('ACCOUNT_REVIEW_LIST_UNVERIFIED');
  const report = value.reports[0];
  if (!report) return '<p class="field-hint">当前账户尚无已保存的复盘报告。</p>';
  const missing = Array.isArray(report.missing) && report.missing.length > 0 ? ` · ${report.missing.length} 项资料缺失` : '';
  const close = report.sections?.close_research;
  const unverifiedClock = close?.clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close?.observation_clock_basis === 'LOCAL_SYSTEM_CLOCK_UNVERIFIED'
    || close?.clock_trust === 'UNVERIFIED'
    || close?.daily_finality === 'UNVERIFIED'
    ? ' · 本机未验证时间（仅供参考）' : '';
  const generated = typeof report.generated_at === 'string' && Number.isFinite(Date.parse(report.generated_at))
    ? report.generated_at : '生成时间未知';
  const trading = report.sections?.orders_and_fills;
  const count = value => Number.isSafeInteger(value) && value >= 0 ? value : '未知';
  return `<p><strong>最近报告 · ${esc(dateLabel(report.date))}</strong> · ${esc(label(REPORT_STATES, report.status, '完整性未知'))}${missing}${unverifiedClock}</p>
    <p class="field-hint">生成于 ${esc(generated)}。订单 ${count(trading?.order_count)} 笔 · 模拟成交 ${count(trading?.fill_count)} 笔。</p>`;
}

function newsError(error) {
  if (error?.code === 'STOCK_NEWS_QUERY_INVALID') return '新闻服务暂不支持当前证券。';
  if (error?.code === 'REQUEST_TIMEOUT_UNKNOWN') return '联网新闻读取超时。可稍后手动重试。';
  if (error?.code === 'PAPER_BOOTSTRAP_NOT_READY') return '联网新闻未配置或当前宿主尚未就绪。';
  if (error?.status === 404 || ['ACTION_NOT_FOUND', 'UNKNOWN_ACTION', 'WORKBENCH_ACTION_UNKNOWN'].includes(error?.code)) {
    return '联网新闻服务未配置。';
  }
  return '暂未取得可核对的新闻回执。可稍后手动重试。';
}

export function mountHomeObservations(root, scope, isCurrent) {
  const host = root.querySelector('[data-home-observations]');
  if (!host || !scope.accountId || host.dataset.owner !== scope.accountId || !isCurrent()) return;
  let model = observationsByRoot.get(root);
  if (model?.accountId !== scope.accountId || model.epoch !== scope.epoch) {
    model = { accountId: scope.accountId, epoch: scope.epoch, symbol: '', news: new Map(), batchProgress: '' };
    observationsByRoot.set(root, model);
  }
  if (model.host === host) return;
  model.host = host;
  const currentHost = () => isCurrent() && model.host?.isConnected ? model.host : null;
  const currentElement = selector => currentHost()?.querySelector(selector);
  const select = host.querySelector('[data-observation-symbol]');
  if (select && Array.from(select.options).some(option => option.value === model.symbol)) select.value = model.symbol;
  else model.symbol = select?.value || '';

  function paintNews() {
    const target = currentElement('[data-observation-news-status]');
    if (!target || !model.symbol) return;
    const item = model.news.get(model.symbol);
    target.textContent = model.busyNews
      ? (model.batchProgress || '正在联网查询当前证券…')
      : [model.batchProgress, item?.status || '尚未联网刷新。'].filter(Boolean).join(' ');
    const list = currentElement('[data-observation-news-list]');
    if (list) list.innerHTML = item?.markup || '';
    const picker = currentElement('[data-observation-symbol]');
    if (picker) picker.disabled = Boolean(model.busyNews);
    const refreshBtn = currentElement('[data-observation-news]');
    if (refreshBtn) refreshBtn.disabled = Boolean(model.busyNews);
    const refreshAllBtn = currentElement('[data-observation-news-all]');
    if (refreshAllBtn) refreshAllBtn.disabled = Boolean(model.busyNews);
  }
  async function loadNews() {
    const symbol = model.symbol;
    if (!symbol || model.busyNews || !currentHost()) return;
    model.busyNews = true;
    model.batchProgress = '';
    paintNews();
    try {
      const result = await post('/api/workbench/public_stock_news', { symbols: [symbol] }, { timeoutMs: 45_000 });
      if (currentHost()) model.news.set(symbol, publicNewsDisplay(result, symbol));
    } catch (error) {
      if (currentHost()) model.news.set(symbol, { status: newsError(error), receiptStatus: 'ERROR' });
    } finally {
      model.busyNews = false;
      paintNews();
    }
  }
  async function loadAllNews() {
    const picker = currentElement('[data-observation-symbol]');
    const symbols = picker ? Array.from(picker.options).map(option => option.value).filter(Boolean) : [];
    if (!symbols.length || model.busyNews || !currentHost()) return;
    model.busyNews = true;
    let observed = 0;
    let partial = 0;
    let failed = 0;
    const totalBatches = Math.ceil(symbols.length / PUBLIC_STOCK_NEWS_MAX_SYMBOLS);
    try {
      for (let batchIndex = 0; batchIndex < totalBatches; batchIndex += 1) {
        if (!currentHost()) return;
        const offset = batchIndex * PUBLIC_STOCK_NEWS_MAX_SYMBOLS;
        const batch = symbols.slice(offset, offset + PUBLIC_STOCK_NEWS_MAX_SYMBOLS);
        model.batchProgress = totalBatches > 1
          ? `正在联网刷新自选批次（${batchIndex + 1} / ${totalBatches}，共 ${symbols.length} 只）…`
          : `正在联网刷新全部自选（${symbols.length} 只，共享单次 30 秒预算）…`;
        paintNews();
        try {
          const result = await post('/api/workbench/public_stock_news', { symbols: batch }, { timeoutMs: 45_000 });
          if (!currentHost()) return;
          const displays = publicNewsBatchDisplay(result, batch);
          for (const [sym, display] of displays.entries()) {
            model.news.set(sym, display);
            if (display.receiptStatus === 'OBSERVED') observed += 1;
            else if (display.receiptStatus === 'PARTIAL') partial += 1;
            else failed += 1;
          }
        } catch (error) {
          if (!currentHost()) return;
          const message = newsError(error);
          for (const sym of batch) {
            model.news.set(sym, { status: message, receiptStatus: 'ERROR' });
            failed += 1;
          }
        }
      }
      if (currentHost()) {
        model.batchProgress = `全部自选（${symbols.length} 只）刷新完成：完整 ${observed}、部分 ${partial}、未取回 ${failed}。`;
      }
    } finally {
      model.busyNews = false;
      paintNews();
    }
  }

  function paintReview() {
    const schedule = currentElement('[data-observation-schedule]');
    if (!schedule || !model.review) return;
    schedule.textContent = model.review.schedule;
    const reportBox = currentElement('[data-observation-report]');
    if (reportBox) reportBox.innerHTML = model.review.markup || '';
    const reviewBtn = currentElement('[data-observation-review]');
    if (reviewBtn) reviewBtn.disabled = Boolean(model.busyReview);
  }
  async function loadReview() {
    if (model.busyReview || !currentHost()) return;
    model.busyReview = true;
    model.review = { schedule: '正在读取自动复盘状态…', markup: '<p class="field-hint">正在读取最近报告…</p>' };
    paintReview();
    const [schedule, reports] = await Promise.allSettled([
      getHostPreferences(),
      post('/api/workbench/account_review_list', { limit: 1 }, { timeoutMs: 15_000 }),
    ]);
    model.busyReview = false;
    if (!currentHost()) return;
    model.review.schedule = schedule.status === 'fulfilled'
      ? renderAccountReviewSchedule(schedule.value?.account_review_schedule)
      : `自动复盘状态读取失败：${schedule.reason?.message || '宿主暂不可用'}。不能确认是否已运行。`;
    try {
      if (reports.status !== 'fulfilled') throw reports.reason || new Error('ACCOUNT_REVIEW_LIST_FAILED');
      model.review.markup = latestAccountReviewMarkup(reports.value, model.accountId);
    } catch {
      model.review.markup = '<p class="field-hint">暂未取得可核对的复盘报告。可重新读取或前往复盘历史。</p>';
    }
    paintReview();
  }

  host.addEventListener('toggle', () => { if (host.open && !model.review) void loadReview(); });
  select?.addEventListener('change', () => { model.symbol = select.value; model.batchProgress = ''; paintNews(); });
  host.querySelector('[data-observation-news]')?.addEventListener('click', loadNews);
  host.querySelector('[data-observation-news-all]')?.addEventListener('click', loadAllNews);
  host.querySelector('[data-observation-review]')?.addEventListener('click', loadReview);
  paintNews();
  paintReview();
  if (host.open && !model.review) void loadReview();
}
