import { post } from '../api.js';
import { esc } from '../terminal/format.js';

export const TICKFLOW_DAILY_SYMBOLS = Object.freeze(['002023.SZ', '601899.SH', '603992.SH']);
const SYMBOL_NAMES = Object.freeze({
  '002023.SZ': '海特高新',
  '601899.SH': '紫金矿业',
  '603992.SH': '松霖科技',
});

const STATUS_TEXT = Object.freeze({
  QUOTE_AVAILABLE: '已读取历史日线',
  CONNECTION_FAILED: '连接失败',
  AUTH_REQUIRED: '匿名访问未获准',
  ACCESS_DENIED: '来源拒绝访问',
  RATE_LIMITED: '请求频率受限',
  REDIRECT_BLOCKED: '重定向已拦截',
  HTTP_ERROR: '来源返回错误',
  SOURCE_DATE_MISSING: '来源日期缺失',
  SOURCE_DATE_INVALID: '来源日期无效',
  CLOSE_MISSING: '收盘价缺失',
  CLOSE_INVALID: '收盘价无效',
  PROVIDER_RESPONSE_INVALID: '来源响应无法识别',
  RESPONSE_TOO_LARGE: '响应超过读取上限',
  NO_DATA: '暂无数据',
  VALIDATION_EXTERNAL_REQUEST_DISABLED: '验证会话未发送外部请求',
});

let dailyState = { status: 'NOT_REQUESTED', quotes: [], loading: false, refreshMessage: '' };
let inFlight = null;
const boundButtons = new WeakSet();

function rowForSymbol(quotes, symbol) {
  return Array.isArray(quotes) ? quotes.find((row) => row?.symbol === symbol) || null : null;
}

function safeRow(row, symbol) {
  if (!row || row.symbol !== symbol || typeof row.status !== 'string') {
    return { symbol, status: 'NO_DATA', close: null, source_date: null, first_received: null };
  }
  const validPrice = typeof row.close === 'number' && Number.isFinite(row.close) && row.close > 0;
  const validDate = typeof row.source_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(row.source_date);
  if (row.status !== 'QUOTE_AVAILABLE' || !validPrice || !validDate) {
    return { symbol, status: STATUS_TEXT[row.status] ? row.status : 'PROVIDER_RESPONSE_INVALID',
      http_status: Number.isInteger(row.http_status) ? row.http_status : null,
      close: null, source_date: null, first_received: null };
  }
  return {
    symbol,
    status: 'QUOTE_AVAILABLE',
    close: row.close,
    source_date: row.source_date,
    quote_time: typeof row.quote_time === 'string' ? row.quote_time : null,
    first_received: typeof row.first_received === 'string' ? row.first_received : null,
    price_unit: 'UNKNOWN',
    stale: false,
  };
}

function statusLabel(status) {
  return STATUS_TEXT[status] || '状态未知';
}

function rowMarkup(row) {
  const stale = row.stale === true;
  if (row.status !== 'QUOTE_AVAILABLE') {
    const http = Number.isInteger(row.http_status) ? ` · HTTP ${row.http_status}` : '';
    return `<li class="tickflow-daily-row" data-status="${esc(row.status)}"><strong>${esc(row.symbol)} · ${esc(SYMBOL_NAMES[row.symbol] || '名称未知')}</strong><span>${esc(statusLabel(row.status))}${http}</span></li>`;
  }
  return `<li class="tickflow-daily-row" data-status="QUOTE_AVAILABLE">
    <strong>${esc(row.symbol)} · ${esc(SYMBOL_NAMES[row.symbol] || '名称未知')}</strong><span class="tickflow-daily-close">${esc(String(row.close))}</span>
    <span>RAW 原价 · 单位未核实</span><span>来源日期 ${esc(row.source_date)}</span>
    <small>${stale ? '上次成功数据；本次刷新未更新' : '接收时间'}：${esc(row.first_received || '未知')} · 本机时钟未核验</small>
  </li>`;
}

function bodyMarkup(state) {
  const rows = TICKFLOW_DAILY_SYMBOLS.map((symbol) => {
    const row = rowForSymbol(state.quotes, symbol) || {
      symbol,
      status: state.loading ? 'NO_DATA' : 'NO_DATA',
      close: null, source_date: null, first_received: null,
    };
    return rowMarkup(row);
  }).join('');
  const banner = state.loading
    ? '正在读取免 Key 历史日线；不会查询或使用已保存的 Key。'
    : state.refreshMessage || (state.status === 'NOT_REQUESTED'
      ? '等待首页首次读取。'
      : state.status === 'DATA_AVAILABLE'
        ? '本次三股均有返回。'
        : state.status === 'PARTIAL_DATA'
          ? '部分标的有返回；其余状态按股保留。'
          : state.status === 'VALIDATION_EXTERNAL_REQUEST_DISABLED'
            ? statusLabel(state.status)
            : '尚无可展示的成功日线；逐股状态见下方。');
  return `<p class="field-hint" data-tickflow-daily-status>${esc(banner)}</p><ul class="tickflow-daily-list">${rows}</ul>`;
}

export function renderTickflowDailyPanel(state = dailyState) {
  return `<section class="card tickflow-daily-card" data-tickflow-daily-panel aria-labelledby="tickflow-daily-title">
    <div class="card-h"><h2 id="tickflow-daily-title">三股免 Key 历史日线</h2><span class="pill pill-neutral">TickFlow · RAW</span></div>
    <p>RAW 未复权原价 · 历史收盘价，不是盘中报价。来源日期以接口返回为准；价格、成交量和成交额单位、用途授权及账户绑定均未核实。</p>
    <div data-tickflow-daily-body>${bodyMarkup(state)}</div>
    <div class="tickflow-daily-actions"><a class="btn btn-secondary" href="/settings.html?provider=TICKFLOW">检查并保存 Key</a>
      <button class="btn btn-ghost" type="button" data-tickflow-daily-refresh${state.loading ? ' disabled' : ''}>刷新免 Key 日线</button></div>
    <p class="field-hint">此卡为未绑定账户的只读展示，不授权模型输入、Paper 资格、订单或成交撮合。</p>
  </section>`;
}

function paint(root) {
  const host = root?.querySelector?.('[data-tickflow-daily-body]');
  if (host) host.innerHTML = bodyMarkup(dailyState);
  const button = root?.querySelector?.('[data-tickflow-daily-refresh]');
  if (button) button.disabled = dailyState.loading;
}

function liveRoot(fallback) {
  return globalThis.document?.getElementById?.('view-root') || fallback;
}

async function loadDaily(root, request, { force = false } = {}) {
  if (inFlight) return inFlight;
  if (!force && dailyState.status !== 'NOT_REQUESTED') return dailyState;
  const previous = dailyState.quotes;
  dailyState = { ...dailyState, loading: true, refreshMessage: '' };
  paint(liveRoot(root));
  inFlight = (async () => {
    try {
      const result = await request();
      const nextQuotes = TICKFLOW_DAILY_SYMBOLS.map((symbol) => {
        const next = safeRow(rowForSymbol(result?.quotes, symbol), symbol);
        if (next.status === 'QUOTE_AVAILABLE') return next;
        const old = safeRow(rowForSymbol(previous, symbol), symbol);
        return old.status === 'QUOTE_AVAILABLE' ? { ...old, stale: true } : next;
      });
      const freshCount = nextQuotes.filter((row) => row.status === 'QUOTE_AVAILABLE' && !row.stale).length;
      dailyState = {
        status: result?.status === 'VALIDATION_EXTERNAL_REQUEST_DISABLED'
          ? result.status : freshCount === 3 ? 'DATA_AVAILABLE' : freshCount ? 'PARTIAL_DATA' : 'NO_DATA',
        quotes: nextQuotes,
        loading: false,
        refreshMessage: freshCount ? '' : (previous.some((row) => row?.status === 'QUOTE_AVAILABLE')
          ? '本次刷新没有新成功结果；保留上次成功日线。'
          : '本次未取得可展示日线；失败状态按股保留。'),
      };
    } catch {
      const retained = TICKFLOW_DAILY_SYMBOLS.map((symbol) => {
        const old = safeRow(rowForSymbol(previous, symbol), symbol);
        return old.status === 'QUOTE_AVAILABLE' ? { ...old, stale: true }
          : { symbol, status: 'CONNECTION_FAILED', close: null, source_date: null, first_received: null };
      });
      dailyState = {
        status: 'NO_DATA', quotes: retained, loading: false,
        refreshMessage: previous.some((row) => row?.status === 'QUOTE_AVAILABLE')
          ? '本次刷新失败；保留上次成功日线。'
          : '本次读取失败；没有推断账户或来源资格。',
      };
    } finally {
      inFlight = null;
      paint(liveRoot(root));
    }
    return dailyState;
  })();
  return inFlight;
}

export function wireTickflowDailyPanel(root, request = () => post(
  '/api/workbench/tickflow_free_daily_quotes', {}, { timeoutMs: 15_000 },
)) {
  if (!root?.querySelector?.('[data-tickflow-daily-panel]')) return null;
  paint(root);
  const button = root.querySelector('[data-tickflow-daily-refresh]');
  if (button && !boundButtons.has(button)) {
    boundButtons.add(button);
    button.addEventListener('click', () => loadDaily(root, request, { force: true }));
  }
  if (dailyState.status === 'NOT_REQUESTED') return loadDaily(root, request);
  return inFlight || Promise.resolve(dailyState);
}
