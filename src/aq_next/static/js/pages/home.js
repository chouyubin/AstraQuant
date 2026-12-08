import { onWorkbenchRefresh } from '../app.js';
import { refreshNotificationsOnWorkbenchRefresh, setNotificationAccount } from '../notifications.js';
import {
  previewManualOrder, confirmManualOrderPreview,
  createManualOrderPreviewRequest, createManualOrderConfirmRequest,
  validateManualOrderPreview, validateManualOrderConfirm,
  requestManualOrderPreviewConfirmation, MANUAL_ORDER_UNKNOWN_MESSAGE,
} from '../api.js';
import { getWorkbench } from '../state.js';
import { isCreditAccount, visibleLedger } from '../workbench-state.js';
import { escapeHtml, formatDateTime } from '../format.js';
import { marketErrorText } from '../terminal/format.js';
import { emptyState } from '../components.js';
import { retryCommandKey, completeCommandIntent } from '../terminal/command.js';

const $ = (id) => document.getElementById(id);

function badgeFor(state) {
  const el = $('overview-badge');
  if (!state) {
    el.className = 'pill pill-danger';
    el.innerHTML = '<span class="pill-dot" aria-hidden="true"></span>状态不可用';
    return;
  }
  el.className = 'pill pill-warning';
  el.innerHTML = `<span class="pill-dot" aria-hidden="true"></span>${escapeHtml(state.stage)}`;
}

function renderOverview(state, error) {
  badgeFor(state);
  if (error || !state) {
    $('overview-uat').textContent = '未知';
    $('overview-model').textContent = '未知';
    $('overview-data').textContent = '未知';
    $('overview-detail').textContent = `无法读取工作台状态：${error?.message || '正在确认当前账户'}`;
    $('gate-count').textContent = '—';
    $('gate-list').innerHTML = '<li>状态接口失败，不会伪造就绪。</li>';
    return;
  }
  $('overview-uat').textContent = '尚未就绪';
  const synthetic = !!state.validation;
  $('overview-model').textContent = synthetic ? '合成验证 · 非真实 AI' : state.runtime ? '运行层已接入' : '未接入';
  $('overview-data').textContent = synthetic
    ? '合成数据 · 不可当作真实来源'
    : state.snapshots.length
      ? '已导入 · 来源未核验'
      : state.readiness?.data
        ? '后端报告 data ready'
        : '待核验';
  const gaps = state.resource_gaps || [];
  $('overview-detail').textContent =
    state.stage === 'ACCOUNT_SETUP_NOT_READY'
      ? '账户初始化与运行资源就绪分开：初始化只创建空仓账本，不会启动研究、调度或交易。'
      : state.stage === 'BOOTSTRAP_NOT_READY'
        ? '当前为只读启动；页面浏览、配置诊断可用，执行相关操作受后端能力限制。'
        : gaps.length
          ? `运行资源缺口：${gaps.join('、')}。`
          : '无已知缺口仍不代表用户验收通过。';
  $('gate-count').textContent = String(gaps.length);
  $('gate-list').replaceChildren(
    ...(gaps.length ? gaps : ['无已知缺口（仍不代表 USER_PAPER_UAT 通过）']).map((gap) => {
      const li = document.createElement('li');
      li.textContent = gap;
      return li;
    })
  );
}

function renderPortfolio(state) {
  const ledger = visibleLedger(state);
  const badge = $('portfolio-badge');
  if (isCreditAccount(ledger)) {
    badge.className = 'pill pill-warning';
    badge.textContent = '信用估值未接通';
    $('metric-cash').textContent = '不可用';
    $('metric-lots').textContent = '不可用';
    $('metric-pnl').textContent = '不可用';
    $('metric-origin').textContent = '信用读模型未接通';
    $('metric-account').textContent = '不读取现货账本字段';
    $('metric-version').textContent = '负债与担保物不可用';
    return;
  }
  if (!ledger) {
    badge.className = 'pill pill-neutral';
    badge.textContent = '未读取';
    $('metric-cash').textContent = '未读取';
    $('metric-lots').textContent = '未读取';
    $('metric-pnl').textContent = '未读取';
    $('metric-origin').textContent = '未读取';
    $('metric-account').textContent = '后端未提供账本';
    $('metric-version').textContent = '—';
    return;
  }
  badge.className = 'pill pill-positive';
  badge.textContent = 'Paper 账本';
  const cash = ledger.cash ?? ledger.available_cash;
  const lots = Array.isArray(ledger.lots) ? ledger.lots : null;
  $('metric-lots').textContent = lots ? String(lots.length) : '未知';
  const realized = ledger.realized_pnl == null ? null : decimalToCents(ledger.realized_pnl);
  const prices = marketByInstrument();
  let marketValue = 0n;
  let cost = 0n;
  let markUnknown = false;
  (lots || []).forEach((lot) => {
    const quantity = Number(lot.quantity);
    const lotCost = decimalToCents(lot.cost);
    const last = decimalToCents(prices.get(lot.instrument_id));
    if (!Number.isSafeInteger(quantity) || quantity < 0 || lotCost == null || last == null) {
      markUnknown = true;
      return;
    }
    marketValue += last * BigInt(quantity);
    cost += lotCost;
  });
  const cashCents = decimalToCents(cash);
  const total = !markUnknown && cashCents != null ? cashCents + marketValue : null;
  const unrealized = !markUnknown ? marketValue - cost : null;
  const totalPnl = realized == null || unrealized == null ? null : realized + unrealized;
  $('metric-cash').textContent = moneyText(total);
  $('metric-origin').textContent = ledger.origin || '未知';
  $('metric-account').textContent = cashCents == null ? '现金：未知' : `现金：${moneyText(cashCents)}`;
  $('metric-pnl').textContent = moneyText(totalPnl);
  $('metric-version').textContent = `已实现 ${moneyText(realized)} · 未实现 ${moneyText(unrealized)} · 版本 ${ledger.version ?? '未知'}`;
  $('metric-pnl').classList.remove('text-positive', 'text-negative');
  if (totalPnl != null) $('metric-pnl').classList.add(totalPnl >= 0 ? 'text-positive' : 'text-negative');
}

let marketPayload = null;
let marketInterval = '1d';
let marketRequestSequence = 0;
let marketRequestController = null;
let marketSide = 'BUY';
let marketOrderInFlight = false;
let pendingManualConfirm = null;
let renderedAccountId = null;

function currentAccountId(state) {
  const ledger = visibleLedger(state)?.account_id;
  const setup = state?.account_setup?.account?.account_id;
  if (ledger && setup && ledger !== setup) return null;
  return ledger || setup || null;
}

const DEFINITIVE_PREVIEW_REFUSALS = new Set([
  'MANUAL_PREVIEW_OWNER_NOT_READY',
  'MANUAL_ORDER_PREVIEW_NOT_READY',
  'MANUAL_ORDER_PREVIEW_REQUEST_INVALID',
  'MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID',
  'MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT',
  'MANUAL_ORDER_PREVIEW_STALE',
  'MANUAL_ORDER_PREVIEW_EXPIRED',
  'MANUAL_ORDER_PREVIEW_INVALIDATED',
]);

function manualPreviewErrorCode(error) {
  return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code;
}

function releasePendingManualConfirm() {
  if (!pendingManualConfirm) return;
  completeCommandIntent(pendingManualConfirm.intent, pendingManualConfirm.previewBody);
  pendingManualConfirm = null;
}

async function confirmPendingManualOrder() {
  const pending = pendingManualConfirm;
  if (!pending) return null;
  if (currentAccountId(getWorkbench()) !== pending.preview.account_id) {
    throw new Error('当前账户身份未确认或已变化。请返回原账户确认上次结果，不会向其他账户重发。');
  }
  let raw;
  try {
    raw = await confirmManualOrderPreview(pending.confirmRequest);
  } catch (error) {
    if (DEFINITIVE_PREVIEW_REFUSALS.has(manualPreviewErrorCode(error))) {
      releasePendingManualConfirm();
      throw error;
    }
    throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE, { cause: error });
  }
  let response;
  try {
    response = validateManualOrderConfirm(raw, pending.confirmRequest, 'SUBMIT');
  } catch (error) {
    throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE, { cause: error });
  }
  if (response.status === 'UNKNOWN') throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
  if (response.status !== 'ACCEPTED') {
    const code = response.error_code || `MANUAL_ORDER_PREVIEW_${response.status}`;
    releasePendingManualConfirm();
    throw new Error(code);
  }
  releasePendingManualConfirm();
  const receipt = response.operation_receipt;
  window.aqnNotice?.('Paper 订单已提交', `订单 ${receipt.order_id || '未知'} 已写入权威账本；当前状态为 ${receipt.state || '未知'}，不是成交回报。`);
  window.aqnRefreshWorkbench?.();
  return response;
}

const marketByInstrument = () => {
  if (!marketPayload?.instrument_id || !marketPayload.quote?.last) return new Map();
  return new Map([[marketPayload.instrument_id, marketPayload.quote.last]]);
};

function priceText(value) {
  if (value == null || value === '') return '—';
  const number = Number(value);
  return Number.isFinite(number) ? number.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 4 }) : String(value);
}

function decimalToCents(value) {
  if (value == null || value === '') return null;
  const match = String(value).trim().match(/^([+-]?)(\d+)(?:\.(\d+))?$/);
  if (!match) return null;
  let cents = BigInt(match[2]) * 100n;
  const fraction = match[3] || '';
  cents += BigInt((fraction + '00').slice(0, 2));
  if (fraction.length > 2 && fraction[2] >= '5') cents += 1n;
  return match[1] === '-' ? -cents : cents;
}

function moneyText(value) {
  if (typeof value === 'bigint') {
    const negative = value < 0n;
    const absolute = negative ? -value : value;
    const whole = absolute / 100n;
    const fraction = String(absolute % 100n).padStart(2, '0');
    return `${negative ? '-' : ''}¥${whole.toLocaleString('zh-CN')}.${fraction}`;
  }
  if (value == null || !Number.isFinite(value)) return '未知';
  return `¥${value.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

function signedText(value, suffix = '') {
  if (value == null || !Number.isFinite(value)) return '未知';
  return `${value >= 0 ? '+' : ''}${value.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}${suffix}`;
}

function setText(id, value, className = '') {
  const element = $(id);
  if (!element) return;
  element.textContent = value;
  element.classList.remove('text-positive', 'text-negative');
  if (className) element.classList.add(className);
}

function renderQuote(payload) {
  const quote = payload?.quote;
  if (!quote) return;
  const change = quote.change == null ? null : Number(quote.change);
  const changePct = quote.change_pct == null ? null : Number(quote.change_pct);
  setText('quote-last', priceText(quote.last));
  setText('quote-change', change == null || changePct == null ? '—' : `${signedText(change)} / ${signedText(changePct, '%')}`, change == null ? '' : change >= 0 ? 'text-positive' : 'text-negative');
  setText('quote-high', priceText(quote.high));
  setText('quote-low', priceText(quote.low));
  setText('quote-volume', quote.volume == null ? '—' : Number(quote.volume).toLocaleString('zh-CN'));
  setText('quote-as-of', quote.as_of ? formatDateTime(quote.as_of) : '—');
  $('market-source').textContent = `${payload.data?.provider || '未知来源'} · ${payload.data?.transport || '未知传输'} · ${payload.data?.display_only ? '仅展示' : '能力未知'}`;
  if (payload.data?.aggregation) {
    const aggregate = payload.data.aggregation;
    $('market-source').textContent += ` · RAW 日线聚合 · ${aggregate.first_observed} 至 ${aggregate.last_observed} · 周期完整性未核验 · 较上一根周期 K 线，非当日涨跌`;
  }
  $('market-chart-count').textContent = `${payload.bars?.length || 0} 根 K 线`;
}

function renderOrderTicket(state) {
  const button = $('market-order-submit');
  const help = $('market-order-help');
  if (!button || !help) return;
  const credit = isCreditAccount(visibleLedger(state));
  const ready = !credit && state?.application?.status === 'READY'
    && state.application.paper_order_capability?.submit === true;
  const pendingMatches = pendingManualConfirm && currentAccountId(state) === pendingManualConfirm.preview.account_id;
  button.disabled = marketOrderInFlight || (pendingManualConfirm ? !pendingMatches : !ready);
  button.textContent = pendingManualConfirm ? '重试上次确认' : '预览并确认 Paper 订单';
  for (const id of ['market-symbol', 'market-order-quantity', 'market-order-limit']) {
    const field = $(id);
    if (field) field.disabled = Boolean(pendingManualConfirm);
  }
  document.querySelectorAll('[data-market-side]').forEach((sideButton) => {
    sideButton.disabled = Boolean(pendingManualConfirm);
  });
  if (credit) {
    help.textContent = '信用订单入口未接通；该界面只提交现货 Paper 订单，信用读模型未完成验收。';
  } else if (pendingManualConfirm) {
    help.textContent = pendingMatches
      ? `${MANUAL_ORDER_UNKNOWN_MESSAGE} 订单条款已锁定，结果确定前不能发起新操作。`
      : '上次确认属于原账户，当前身份未确认或已变化。请返回原账户核对结果；不会跨账户重发。';
  } else if (ready) {
    help.textContent = '请先核对订单条款、预计费用、资金与持仓影响；确认后提交。预览失效时需要重新查看并确认。';
  } else if (state?.application?.reasons?.length) {
    help.textContent = `Paper 订单暂不可提交：${state.application.reasons.join('、')}。真实交易通道保持关闭。`;
  } else {
    help.textContent = '当前仅行情展示接口可用；Paper 运行未 READY 时不会提交任何订单。';
  }
}

function svgElement(name, attrs = {}) {
  const element = document.createElementNS('http://www.w3.org/2000/svg', name);
  Object.entries(attrs).forEach(([key, value]) => element.setAttribute(key, String(value)));
  return element;
}

function drawMarketChart(bars) {
  const svg = $('market-chart');
  const empty = $('market-chart-empty');
  const tooltip = $('market-chart-tooltip');
  if (!svg || !empty || !tooltip) return;
  svg.replaceChildren();
  if (!Array.isArray(bars) || !bars.length) {
    empty.hidden = false;
    tooltip.classList.remove('visible');
    return;
  }
  empty.hidden = true;
  const width = 1000;
  const height = 390;
  const left = 58;
  const right = 16;
  const top = 18;
  const bottom = 52;
  const volumeHeight = 54;
  const chartWidth = width - left - right;
  const chartHeight = height - top - bottom - volumeHeight;
  const values = bars.flatMap((bar) => [Number(bar.high), Number(bar.low)]).filter(Number.isFinite);
  const volumes = bars.map((bar) => Number(bar.volume)).filter(Number.isFinite);
  if (!values.length) {
    empty.hidden = false;
    empty.textContent = '行情字段无效，未绘制图表。';
    return;
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const padding = Math.max((max - min) * 0.08, Math.abs(max) * 0.002, 0.01);
  const low = min - padding;
  const high = max + padding;
  const maxVolume = Math.max(...volumes, 1);
  const xStep = chartWidth / bars.length;
  const candleWidth = Math.max(2, Math.min(14, xStep * 0.62));
  const y = (price) => top + ((high - price) / (high - low)) * chartHeight;
  const volumeY = (volume) => top + chartHeight + volumeHeight - (volume / maxVolume) * volumeHeight;
  const upColor = getComputedStyle(document.documentElement).getPropertyValue('--color-positive').trim() || '#178a63';
  const downColor = getComputedStyle(document.documentElement).getPropertyValue('--color-negative').trim() || '#c84b52';
  const lineColor = getComputedStyle(document.documentElement).getPropertyValue('--color-line').trim() || '#e4e9f0';
  const muted = getComputedStyle(document.documentElement).getPropertyValue('--color-muted').trim() || '#718096';

  for (let i = 0; i <= 4; i += 1) {
    const price = low + ((high - low) * i) / 4;
    const yPos = y(price);
    svg.append(svgElement('line', { x1: left, x2: width - right, y1: yPos, y2: yPos, stroke: lineColor, 'stroke-width': 1 }));
    const label = svgElement('text', { x: left - 8, y: yPos + 4, fill: muted, 'font-size': 11, 'text-anchor': 'end' });
    label.textContent = price.toFixed(2);
    svg.append(label);
  }
  svg.append(svgElement('line', { x1: left, x2: width - right, y1: top + chartHeight, y2: top + chartHeight, stroke: lineColor, 'stroke-width': 1 }));
  bars.forEach((bar, index) => {
    const open = Number(bar.open);
    const close = Number(bar.close);
    const barHigh = Number(bar.high);
    const barLow = Number(bar.low);
    const volume = Number(bar.volume);
    if (![open, close, barHigh, barLow].every(Number.isFinite)) return;
    const center = left + xStep * index + xStep / 2;
    const color = close >= open ? upColor : downColor;
    svg.append(svgElement('line', { x1: center, x2: center, y1: y(barHigh), y2: y(barLow), stroke: color, 'stroke-width': 1.2 }));
    const bodyTop = Math.min(y(open), y(close));
    const bodyHeight = Math.max(1.5, Math.abs(y(open) - y(close)));
    svg.append(svgElement('rect', { x: center - candleWidth / 2, y: bodyTop, width: candleWidth, height: bodyHeight, fill: color, opacity: close === open ? 0.45 : 0.9 }));
    const volumeTop = volumeY(Number.isFinite(volume) ? volume : 0);
    svg.append(svgElement('rect', { x: center - candleWidth / 2, y: volumeTop, width: candleWidth, height: top + chartHeight + volumeHeight - volumeTop, fill: color, opacity: 0.3 }));
    if (index === 0 || index === bars.length - 1 || index === Math.floor(bars.length / 2)) {
      const dateLabel = svgElement('text', { x: center, y: height - 16, fill: muted, 'font-size': 10, 'text-anchor': 'middle' });
      dateLabel.textContent = String(bar.time || '').replace('T', ' ').slice(0, marketInterval === '1d' ? 10 : 16);
      svg.append(dateLabel);
    }
  });

  const showTooltip = (event) => {
    const rect = svg.getBoundingClientRect();
    const localX = Math.max(0, Math.min(rect.width, event.clientX - rect.left));
    const index = Math.max(0, Math.min(bars.length - 1, Math.round((localX / rect.width) * bars.length - 0.5)));
    const bar = bars[index];
    tooltip.replaceChildren();
    const title = document.createElement('strong');
    title.textContent = String(bar.time || '未知时间');
    tooltip.append(title);
    const detail = document.createElement('span');
    detail.textContent = `开 ${priceText(bar.open)} · 高 ${priceText(bar.high)} · 低 ${priceText(bar.low)} · 收 ${priceText(bar.close)} · 量 ${Number(bar.volume || 0).toLocaleString('zh-CN')}`;
    tooltip.append(detail);
    tooltip.style.left = `${Math.min(event.clientX - rect.left, rect.width - 215)}px`;
    tooltip.style.top = `${Math.max(6, event.clientY - rect.top - 54)}px`;
    tooltip.classList.add('visible');
  };
  svg.onmousemove = showTooltip;
  svg.onmouseleave = () => tooltip.classList.remove('visible');
}

async function loadMarket() {
  const symbolInput = $('market-symbol');
  const status = $('market-data-status');
  if (!symbolInput) return;
  const symbol = symbolInput.value.trim().toUpperCase();
  const requestSequence = ++marketRequestSequence;
  marketRequestController?.abort();
  marketRequestController = null;
  if (!symbol) {
    marketPayload = null;
    status.dataset.state = 'empty';
    status.textContent = '请输入证券代码';
    $('market-source').textContent = '尚未请求行情';
    $('market-chart-empty').hidden = false;
    $('market-chart-empty').textContent = '请输入证券代码后读取行情。';
    drawMarketChart([]);
    return;
  }
  const interval = marketInterval;
  const controller = new AbortController();
  marketRequestController = controller;
  marketPayload = null;
  status.dataset.state = 'loading';
  status.textContent = '读取行情…';
  $('market-source').textContent = '当前请求的行情仅供展示，不构成订单价格确认';
  $('market-chart-empty').hidden = false;
  $('market-chart-empty').textContent = '读取当前标的行情…';
  try {
    const response = await fetch(`/api/market-data?symbol=${encodeURIComponent(symbol)}&interval=${encodeURIComponent(interval)}&limit=${['1d', '1w', '1mo'].includes(interval) ? 120 : 240}`, {
      signal: controller.signal,
      headers: { Accept: 'application/json' },
    });
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.error || '行情读取失败');
    if (requestSequence !== marketRequestSequence
        || symbolInput.value.trim().toUpperCase() !== symbol
        || marketInterval !== interval) return;
    marketPayload = payload;
    symbolInput.value = payload.symbol || symbol;
    renderQuote(payload);
    drawMarketChart(payload.bars);
    status.dataset.state = 'live';
    status.textContent = payload.data?.display_only ? '行情已更新 · 仅展示' : '行情已更新';
    renderPortfolio(getWorkbench());
    renderPositions(getWorkbench());
  } catch (error) {
    if (requestSequence !== marketRequestSequence || error?.name === 'AbortError') return;
    marketPayload = null;
    for (const id of ['quote-last', 'quote-change', 'quote-high', 'quote-low', 'quote-volume', 'quote-as-of']) setText(id, '—');
    drawMarketChart([]);
    renderPortfolio(getWorkbench());
    renderPositions(getWorkbench());
    status.dataset.state = 'error';
    status.textContent = `行情不可用 · ${marketErrorText(error)}`;
    $('market-source').textContent = '未取得后端行情；不会填充示例价格';
    $('market-chart-empty').hidden = false;
    $('market-chart-empty').textContent = marketErrorText(error);
  } finally {
    if (requestSequence === marketRequestSequence) marketRequestController = null;
  }
}

function renderPositions(state) {
  const host = $('positions-table');
  if (!host) return;
  const ledger = visibleLedger(state);
  if (isCreditAccount(ledger)) {
    host.innerHTML = '<tr><td colspan="7">信用持仓不可用：信用读模型未接通，无法判断持仓是否为空。</td></tr>';
    return;
  }
  const lots = Array.isArray(ledger?.lots) ? ledger.lots : null;
  if (!lots) {
    host.innerHTML = '<tr><td colspan="7">权威账本不可用，未生成持仓数据。</td></tr>';
    return;
  }
  if (!lots.length) {
    host.innerHTML = '<tr><td colspan="7">当前为空仓（后端已明确报告 lots=[]）。</td></tr>';
    return;
  }
  const prices = marketByInstrument();
  const grouped = new Map();
  lots.forEach((lot) => {
    const prior = grouped.get(lot.instrument_id) || { quantity: 0, cost: 0n, sellable: [] };
    const quantity = Number(lot.quantity || 0);
    if (!Number.isSafeInteger(quantity) || quantity < 0) prior.invalid = true;
    else prior.quantity += quantity;
    const lotCost = decimalToCents(lot.cost);
    if (lotCost == null) prior.invalid = true;
    else prior.cost += lotCost;
    if (lot.sellable_date) prior.sellable.push(lot.sellable_date);
    grouped.set(lot.instrument_id, prior);
  });
  host.replaceChildren(...[...grouped.entries()].map(([instrument, position]) => {
    const row = document.createElement('tr');
    const last = prices.get(instrument);
    const lastCents = decimalToCents(last);
    const marketValue = lastCents == null || position.invalid ? null : lastCents * BigInt(position.quantity);
    const pnl = marketValue == null ? null : marketValue - position.cost;
    const pnlPct = pnl == null || position.cost === 0n ? null : Number(pnl) / Number(position.cost) * 100;
    const cells = [
      instrument,
      position.quantity.toLocaleString('zh-CN'),
      position.quantity && !position.invalid ? moneyText(Number(position.cost) / 100 / position.quantity) : '未知',
      priceText(last),
      moneyText(marketValue),
      moneyText(pnl),
      pnlPct == null ? '未知' : signedText(pnlPct, '%'),
    ];
    cells.forEach((value, index) => {
      const cell = document.createElement('td');
      cell.textContent = value;
      if (index >= 5 && pnl != null) cell.className = pnl >= 0 ? 'text-positive' : 'text-negative';
      row.append(cell);
    });
    return row;
  }));
}

function renderOrders(state) {
  const host = $('orders-table');
  if (!host) return;
  const ledger = visibleLedger(state);
  if (isCreditAccount(ledger)) {
    host.innerHTML = '<tr><td colspan="8">信用订单不可用：信用读模型未接通，无法判断订单是否为空。</td></tr>';
    return;
  }
  const orders = ledger?.orders && typeof ledger.orders === 'object' && !Array.isArray(ledger.orders)
    ? Object.entries(ledger.orders).reverse()
    : null;
  if (!orders) {
    host.innerHTML = '<tr><td colspan="8">权威订单不可用，未生成买卖状态。</td></tr>';
    return;
  }
  if (!orders.length) {
    host.innerHTML = '<tr><td colspan="8">当前没有已提交的买入或卖出订单。</td></tr>';
    return;
  }
  const labels = { ACCEPTED: '已接受', FILLED: '已成交', NO_FILL: '未成交', NO_EVENT: '无事件', CANCELLED: '已撤销', REPLACED: '已替换', EXPIRED_UNFILLED: '模拟单到期未成交', TIMING_UNVERIFIED: '时间未验证', UNRESOLVED: '待处理' };
  host.replaceChildren(...orders.map(([id, order]) => {
    const terms = order?.terms || {};
    const result = order?.result || {};
    const row = document.createElement('tr');
    const cells = [
      formatDateTime(order?.accepted_at || order?.staged_at),
      id,
      terms.side === 'BUY' ? '买入' : terms.side === 'SELL' ? '卖出' : '未知',
      terms.instrument_id || '未知',
      Number.isSafeInteger(Number(terms.quantity)) ? Number(terms.quantity).toLocaleString('zh-CN') : '未知',
      priceText(terms.limit_price),
      labels[order?.state] || order?.state || '未知',
      order?.state === 'FILLED'
        ? `${priceText(result.price)} / ${moneyText(decimalToCents(result.fees))}`
        : '—',
    ];
    cells.forEach((value, index) => {
      const cell = document.createElement('td');
      cell.textContent = value;
      if (index === 2) cell.className = terms.side === 'BUY' ? 'text-positive' : terms.side === 'SELL' ? 'text-negative' : '';
      if (index === 6) cell.className = order?.state === 'FILLED' ? 'text-positive' : '';
      row.append(cell);
    });
    return row;
  }));
}

function renderLatest(state) {
  const host = $('latest-activity');
  const results = Array.isArray(state?.results) ? state.results : [];
  const ledger = visibleLedger(state);
  if (isCreditAccount(ledger)) {
    host.className = 'empty';
    host.textContent = '信用账户活动不可用：信用账本读模型未接通。';
    return;
  }
  const orders = ledger?.orders && typeof ledger.orders === 'object' ? Object.entries(ledger.orders) : [];
  if (!results.length && !orders.length) {
    host.className = 'empty';
    host.innerHTML = emptyState(
      state?.stage === 'ACCOUNT_SETUP_NOT_READY'
        ? '账户尚未产生研究或订单。先在模拟页完成空仓初始化。'
        : '尚无权威研究结果或订单。自动主流程产生后会出现在这里。'
    ).replace('<div class="empty"', '<div class="empty"');
    const a = document.createElement('a');
    a.href = state?.stage === 'ACCOUNT_SETUP_NOT_READY' ? '/simulation.html' : '/history.html';
    a.className = 'btn btn-primary';
    a.style.marginTop = 'var(--space-3)';
    a.textContent = state?.stage === 'ACCOUNT_SETUP_NOT_READY' ? '去初始化账户' : '打开历史';
    host.append(a);
    return;
  }
  host.className = 'stack-2';
  host.replaceChildren();
  results.slice(-3).reverse().forEach((item, idx) => {
    const row = document.createElement('div');
    row.className = 'card card-muted';
    const intents = (item.intents || []).map((i) => `${i.instrument_id}/${i.action}`).join(', ') || '无意图';
    row.textContent = `研究结果 ${item.result_id || idx + 1}：${intents}`;
    host.append(row);
  });
  orders.slice(0, 3).forEach(([id, order]) => {
    const row = document.createElement('div');
    row.className = 'card card-muted';
    row.textContent = `订单 ${id}：${order.state || 'UNKNOWN'} ${order.terms?.side || ''} ${order.terms?.instrument_id || ''}`;
    host.append(row);
  });
}

function render(state, error) {
  const accountId = currentAccountId(state);
  if (accountId !== renderedAccountId) {
    renderedAccountId = accountId;
    marketRequestSequence += 1;
    marketRequestController?.abort();
    marketRequestController = null;
    marketPayload = null;
    for (const id of ['quote-last', 'quote-change', 'quote-high', 'quote-low', 'quote-volume', 'quote-as-of']) setText(id, '—');
    drawMarketChart([]);
    setText('market-source', '账户上下文已变化，正在重新确认行情来源');
    if (accountId) void loadMarket();
  }
  setNotificationAccount(visibleLedger(state)?.account_id || null);
  refreshNotificationsOnWorkbenchRefresh();
  renderOverview(state, error);
  renderOrderTicket(state);
  renderPortfolio(state);
  renderPositions(state);
  renderOrders(state);
  if (!state) {
    $('latest-activity').textContent = '账户状态暂不可读取；重新连接后刷新，当前不显示旧研究或订单。';
    return;
  }
  renderLatest(state);
}

const banner = $('onboarding-banner');
try { if (banner && localStorage.getItem('aqn:onboardingDismissed') === '1') banner.hidden = true; } catch (_) {}
banner?.querySelector('[data-dismiss]')?.addEventListener('click', () => {
  banner.hidden = true;
  try { localStorage.setItem('aqn:onboardingDismissed', '1'); } catch (_) {}
});

$('refresh-workbench')?.addEventListener('click', () => {
  window.aqnRefreshWorkbench?.({ announce: true });
});

$('load-market')?.addEventListener('click', loadMarket);
$('market-symbol')?.addEventListener('change', loadMarket);
$('market-symbol')?.addEventListener('keydown', (event) => {
  if (event.key === 'Enter') loadMarket();
});
document.querySelectorAll('[data-market-interval]').forEach((button) => {
  button.addEventListener('click', () => {
    marketInterval = button.dataset.marketInterval;
    document.querySelectorAll('[data-market-interval]').forEach((item) => item.setAttribute('aria-pressed', String(item === button)));
    loadMarket();
  });
});
document.querySelectorAll('[data-market-side]').forEach((button) => {
  button.addEventListener('click', () => {
    marketSide = button.dataset.marketSide;
    document.querySelectorAll('[data-market-side]').forEach((item) => item.setAttribute('aria-pressed', String(item === button)));
    const help = $('market-order-help');
    if (help) help.textContent = `${button.dataset.marketSide === 'BUY' ? '买入' : '卖出'}方向已选择；提交仍受后端 Paper READY、数据证据和风控门控。`;
  });
});
async function submitMarketOrder() {
  if (marketOrderInFlight) return;
  const button = $('market-order-submit');
  if (pendingManualConfirm) {
    marketOrderInFlight = true;
    button.disabled = true;
    try {
      await confirmPendingManualOrder();
    } catch (error) {
      window.aqnNotice?.('Paper 订单确认未完成', error.message);
    } finally {
      marketOrderInFlight = false;
      renderOrderTicket(getWorkbench());
    }
    return;
  }
  const state = getWorkbench();
  const symbol = $('market-symbol')?.value.trim().toUpperCase();
  const quantity = Number($('market-order-quantity')?.value);
  const limitPrice = $('market-order-limit')?.value.trim() || '';
  if (isCreditAccount(visibleLedger(state))) {
    window.aqnNotice?.('信用订单未提交', '信用读模型和订单执行链尚未接通；不会通过现货入口提交。');
    return;
  }
  if (!state?.application?.paper_order_capability?.submit) {
    window.aqnNotice?.('Paper 订单未提交', '当前 Paper 运行未 READY，后端已拒绝提交。');
    return;
  }
  if (!marketPayload || marketPayload.symbol !== symbol) {
    window.aqnNotice?.('Paper 订单未提交', '请先刷新当前证券的行情，避免使用过期或错标的价格。');
    return;
  }
  if (!Number.isSafeInteger(quantity) || quantity <= 0) {
    window.aqnNotice?.('Paper 订单未提交', '请填写有效的数量；限价可以留空。');
    return;
  }
  const ledger = visibleLedger(state);
  const terms = {
    instrument_id: marketPayload.instrument_id,
    side: marketSide,
    quantity,
    ...(limitPrice ? { limit_price: limitPrice } : {}),
  };
  const previewBody = createManualOrderPreviewRequest(ledger, 'SUBMIT', terms);
  const intent = 'home-manual-order-preview';
  const commandKey = retryCommandKey(intent, previewBody);
  const previewRequest = { ...previewBody, command_key: commandKey };
  marketOrderInFlight = true;
  button.disabled = true;
  try {
    const raw = await previewManualOrder(previewRequest);
    const preview = validateManualOrderPreview(raw, previewRequest);
    if (preview.status !== 'PREVIEW_READY') {
      if (preview.status !== 'UNKNOWN') completeCommandIntent(intent, previewBody);
      if (preview.status === 'UNKNOWN') throw new Error(MANUAL_ORDER_UNKNOWN_MESSAGE);
      throw new Error(preview.error_code || `MANUAL_ORDER_PREVIEW_${preview.status}`);
    }
    const latestLedger = visibleLedger(getWorkbench());
    if (latestLedger?.account_id !== preview.account_id || latestLedger?.version !== preview.ledger_version) {
      completeCommandIntent(intent, previewBody);
    throw new Error('账户或账本版本已变化，请重新查看最新预览。');
    }
    if (!await requestManualOrderPreviewConfirmation(preview, commandKey)) {
      completeCommandIntent(intent, previewBody);
      return;
    }
    const confirmedLedger = visibleLedger(getWorkbench());
    if (confirmedLedger?.account_id !== preview.account_id || confirmedLedger?.version !== preview.ledger_version) {
      completeCommandIntent(intent, previewBody);
      throw new Error('确认期间账户或账本版本已变化，请重新读取预览。');
    }
    pendingManualConfirm = {
      intent,
      previewBody,
      preview,
      confirmRequest: createManualOrderConfirmRequest(preview, commandKey),
    };
    await confirmPendingManualOrder();
  } catch (error) {
    if (!pendingManualConfirm && DEFINITIVE_PREVIEW_REFUSALS.has(manualPreviewErrorCode(error))) {
      completeCommandIntent(intent, previewBody);
    }
    window.aqnNotice?.(pendingManualConfirm ? 'Paper 订单确认结果未知' : 'Paper 订单未提交', error.message);
    if (pendingManualConfirm) await window.aqnRefreshWorkbench?.();
  } finally {
    marketOrderInFlight = false;
    renderOrderTicket(getWorkbench());
  }
}

$('market-order-submit')?.addEventListener('click', submitMarketOrder);
setInterval(loadMarket, 15000);
loadMarket();

onWorkbenchRefresh(render);
render(getWorkbench(), null);
