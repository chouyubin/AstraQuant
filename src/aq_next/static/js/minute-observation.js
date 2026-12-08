import { get, post } from './api.js';
import { esc } from './terminal/format.js';
import { marketBarNumber, renderMarketChart } from './market-chart.js';

const SYMBOL = /^\d{6}\.(SH|SZ|BJ)$/;
const FIELDS = [
  ['open', '开盘'], ['high', '最高'], ['low', '最低'], ['close', '收盘'],
  ['vol', '成交量'], ['amount', '成交额'],
];
const BOUNDARY = ['paper_data_eligible', 'model_input_authorized', 'execution_authority', 'matching_authority'];

function validDate(day) {
  return /^\d{4}-\d{2}-\d{2}$/.test(day) && Number.isFinite(Date.parse(day))
    && new Date(day).toISOString().slice(0, 10) === day;
}

function validSourceLabel(value, dayKey) {
  return typeof value === 'string' && value.slice(0, 8) === dayKey
    && /^\d{8}(?:[01]\d|2[0-3])[0-5]\d$/.test(value);
}

function formatMinute(label) {
  return label.slice(8, 10) + ':' + label.slice(10, 12);
}

function validPlotBar(bar) {
  const prices = ['open', 'high', 'low', 'close'].map(field => marketBarNumber(bar[field], true));
  const [open, high, low, close] = prices;
  return prices.every(value => value !== null) && high >= Math.max(open, low, close) && low <= Math.min(open, close);
}

export function readMinuteObservation(report, request) {
  const observation = report?.observation;
  const source = report?.source;
  const rows = report?.rows;
  const sourceDate = request.trade_date.replaceAll('-', '');
  const received = observation?.retrieved_at_beijing;
  const matchesRequest = value => value?.provider_id === request.provider_id
    && value.symbol === request.symbol && value.interval === '1m';
  if (report?.schema_id !== 'AQN-ZZSHARE-MINUTE-OBSERVATION/1' || !matchesRequest(report)
      || !matchesRequest(observation) || !matchesRequest(source) || source.status !== 'AVAILABLE'
      || source.source_id !== 'ZZSHARE_STK_MINS' || observation.trade_date !== request.trade_date
      || observation.observation_kind !== 'POST_CLOSE_OBSERVATION_ONLY'
      || report.cache_status !== 'STORED_RAW_OBSERVATION' || report.read_only !== true
      || !BOUNDARY.every(field => report[field] === false)
      || typeof received !== 'string' || !received.endsWith('+08:00') || !Number.isFinite(Date.parse(received))
      || Date.parse(received) !== Date.parse(observation.retrieved_at)
      || !Array.isArray(rows) || rows.length < 1 || rows.length > 1000
      || observation.bar_count !== rows.length
      || !rows.every(row => validSourceLabel(row?.trade_time, sourceDate)
        && FIELDS.every(([field]) => row[field] === null || Number.isFinite(row[field])))) {
    throw new Error('ZZSHARE_MINUTE_OBSERVATION_INVALID');
  }
  const ordered = [...rows].sort((a, b) => a.trade_time.localeCompare(b.trade_time));
  if (ordered[0].trade_time !== observation.first_source_label
      || ordered.at(-1).trade_time !== observation.last_source_label) {
    throw new Error('ZZSHARE_MINUTE_OBSERVATION_INVALID');
  }
  return {observation, source, rows:ordered};
}

function resultMarkup({observation, source, rows}) {
  const bars = rows.map(row => ({...row, time:row.trade_time, volume:row.vol}));
  const chart = renderMarketChart(bars, {}, {validBar:validPlotBar, axisLabel:bar => formatMinute(bar.time)});
  const volumeUnit = source.volume_unit === 'SHARE_DOCUMENTED' ? '股（提供方文档）' : '未核实';
  const amountUnit = source.amount_unit === 'CNY_DOCUMENTED' ? '元（提供方文档）' : '未核实';
  return `<dl class="deflist">
    <dt>实际来源</dt><dd>自在量化 · ${esc(source.source_id)}</dd>
    <dt>原始分钟标签</dt><dd>${esc(observation.first_source_label)} 至 ${esc(observation.last_source_label)}</dd>
    <dt>实际接收时间</dt><dd>${esc(observation.retrieved_at_beijing)}（北京时间）</dd>
    <dt>量额单位</dt><dd>成交量 ${volumeUnit} · 成交额 ${amountUnit}</dd>
  </dl>
  <p class="field-hint">分钟标签时区、K 线起止含义、复权状态、上游发布时间和来源使用授权均未核实。</p>
  ${chart}
  <details class="advanced-config"><summary>查看 ${rows.length} 条原始行情</summary>
    <div class="table-wrap" tabindex="0" role="region" aria-label="分钟行情明细"><table class="data-table">
      <caption class="sr-only">自在量化一分钟行情</caption>
      <thead><tr><th scope="col">原始分钟标签</th>${FIELDS.map(([, label]) => `<th scope="col">${label}</th>`).join('')}</tr></thead>
      <tbody>${rows.map(row => `<tr><th scope="row">${esc(row.trade_time)}</th>${FIELDS.map(([field]) => `<td>${row[field] ?? '—'}</td>`).join('')}</tr>`).join('')}</tbody>
    </table></div>
  </details>`;
}

export function mountMinuteObservation(doc) {
  const form = doc.getElementById('minute-observation-form');
  if (!form) return;
  const provider = doc.getElementById('minute-observation-provider');
  const symbol = doc.getElementById('minute-observation-symbol');
  const date = doc.getElementById('minute-observation-date');
  const status = doc.getElementById('minute-observation-status');
  const result = doc.getElementById('minute-observation-result');
  const watchlist = doc.getElementById('minute-observation-watchlist');
  const button = form.querySelector('button[type="submit"]');
  const collectButton = doc.getElementById('minute-observation-collect');
  let pending = null;
  let collecting = false;

  void get('/api/display-preferences', {timeoutMs:5000}).then(prefs => {
    const saved = Array.isArray(prefs?.chart_watchlist) ? prefs.chart_watchlist : [];
    for (const value of new Set(saved.filter(value => typeof value === 'string' && SYMBOL.test(value)))) {
      const option = doc.createElement('option');
      option.value = value;
      watchlist.append(option);
    }
  }).catch(() => {}); // The stock field also accepts manual entry.

  function invalidate() {
    if (collecting) return;
    pending?.abort();
    pending = null;
    result.replaceChildren();
    button.disabled = false;
    collectButton.disabled = false;
    status.textContent = '选择来源、股票和交易日期后读取。';
  }
  form.addEventListener('input', invalidate);
  form.addEventListener('change', invalidate);
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (pending) return;
    const collect = event.submitter === collectButton;
    const request = {provider_id:provider.value, symbol:symbol.value.trim().toUpperCase(), trade_date:date.value};
    if (request.provider_id !== 'ZZSHARE' || !SYMBOL.test(request.symbol) || !validDate(request.trade_date)) {
      status.textContent = '请选择自在量化，输入带交易所后缀的完整股票代码并选择有效日期。';
      return;
    }
    const weekday = new Date(request.trade_date).getUTCDay();
    if (collect && (weekday === 0 || weekday === 6 || Date.now() < Date.parse(request.trade_date + 'T15:00:00+08:00'))) {
      status.textContent = '请选择已收盘的交易日。当天需等北京时间 15:00 后，周末不可获取。';
      return;
    }

    const controller = new AbortController();
    pending = controller;
    collecting = collect;
    button.disabled = collectButton.disabled = true;
    for (const field of [provider, symbol, date]) field.disabled = collect;
    result.replaceChildren();
    status.textContent = collect ? '正在从自在量化获取并留存…' : '正在读取本机留存…';
    let retained = false;
    try {
      if (collect) {
        const receipt = await post('/api/workbench/configured_history_fetch', {
          ...request, operation:'minute_observation_collect',
        }, {signal:controller.signal, timeoutMs:45_000});
        if (receipt?.status !== 'MINUTE_OBSERVATION_RETAINED'
            || receipt.provider_id !== request.provider_id || receipt.symbol !== request.symbol
            || receipt.trade_date !== request.trade_date || receipt.matching_authority !== false) {
          throw new Error('ZZSHARE_MINUTE_COLLECTION_RECEIPT_INVALID');
        }
        retained = true;
        status.textContent = '已留存，正在读取本机记录并刷新图表…';
      }
      const report = await post('/api/workbench/minute_observation_read_only', request, {
        signal:controller.signal, timeoutMs:10_000,
      });
      if (pending !== controller) return;
      const evidence = readMinuteObservation(report, request);
      result.innerHTML = resultMarkup(evidence);
      status.textContent = (retained ? '已获取并留存 · ' : '')
        + `${request.symbol} · ${request.trade_date} · ${evidence.rows.length} 条分钟行情`;
    } catch (error) {
      if (pending !== controller) return;
      const code = error?.code || error?.message;
      const reason = /^[A-Z0-9_]{1,96}$/.test(code) ? `（${code}）` : '';
      if (retained) {
        status.textContent = '行情已留存，但图表刷新失败' + reason + '。可点击「读取留存行情」重试。';
      } else if (collect && code === 'ZZSHARE_MINUTE_OBSERVATION_SESSION_NOT_CLOSED') {
        status.textContent = '该日期尚未收盘或不是交易日，请选择已收盘的交易日。';
      } else if (collect && code === 'REQUEST_TIMEOUT_UNKNOWN') {
        status.textContent = '获取超时，留存结果尚未确认。请先点击「读取留存行情」核对。';
      } else if (collect && code === 'ZZSHARE_MINUTE_OBSERVATION_CONNECTION_FAILED') {
        status.textContent = '连接自在量化失败。可以读取已有留存，或稍后重试获取。';
      } else if (code === 'ZZSHARE_MINUTE_OBSERVATION_NOT_FOUND') {
        status.textContent = '该股票和日期暂无本机留存，请换一个日期或股票。';
      } else if (code === 'MINUTE_OBSERVATION_READ_REQUEST_INVALID') {
        status.textContent = '所选股票或日期不在当前留存读取范围内。';
      } else {
        status.textContent = (collect ? '无法获取并留存行情' : '无法读取本机留存')
          + reason + '。请核对查询条件后重试。';
      }
    } finally {
      if (pending === controller) {
        pending = null;
        collecting = false;
        button.disabled = collectButton.disabled = false;
        for (const field of [provider, symbol, date]) field.disabled = false;
      }
    }
  });
}
