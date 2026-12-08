import { esc, num, emptyState } from './terminal/format.js';

const pricePeriods = [5, 10, 20];
const volumePeriods = [5, 10];
const chartPreferences = { ma: true, volume: true };
const chartDrawings = new WeakMap();

export function marketBarNumber(value, positive = false) {
  if (value === null || value === undefined || value === ''
      || (typeof value !== 'number' && typeof value !== 'string')
      || (typeof value === 'string' && !value.trim())) return null;
  const number = Number(value);
  return Number.isFinite(number) && (positive ? number > 0 : number >= 0) ? number : null;
}

function movingAverage(values, period) {
  let sum = 0;
  let missing = 0;
  return values.map((value, index) => {
    sum += value ?? 0;
    if (value === null) missing += 1;
    if (index >= period) {
      const expired = values[index - period];
      sum -= expired ?? 0;
      if (expired === null) missing -= 1;
    }
    return index + 1 >= period && !missing ? sum / period : null;
  });
}

function renderSeries(values, prefix, x, y) {
  return values.map(({ period, points }) => {
    let connected = false;
    const segments = [];
    for (const [index, point] of points.entries()) {
      if (point === null) {
        connected = false;
        continue;
      }
      segments.push(`${connected ? 'L' : 'M'}${x(index).toFixed(2)} ${y(point).toFixed(2)}`);
      connected = true;
    }
    return segments.length ? `<path class="market-average market-average-${period}" data-market-series="${prefix}${period}" d="${segments.join(' ')}"/>` : '';
  }).join('');
}

function renderLatestAverages(series, label, format) {
  return series.map(({ period, points }) => {
    const last = points.at(-1);
    return `<span class="market-average-label market-average-${period}">${label}${period} <b>${last === null ? '—' : format(last)}</b></span>`;
  }).join('');
}

export function computeTimeshareSeries(bars, prevClose = null) {
  if (!Array.isArray(bars) || !bars.length) return { points: [], refPrice: null, tradingDay: '' };
  const lastDay = String(bars.at(-1)?.time || '').slice(0, 10);
  const sessionBars = lastDay
    ? bars.filter((bar) => String(bar?.time || '').slice(0, 10) === lastDay)
    : bars;
  const source = sessionBars.length ? sessionBars : bars;
  const parsedPrev = marketBarNumber(prevClose, true);
  const firstOpen = marketBarNumber(source[0]?.open, true) ?? marketBarNumber(source[0]?.close, true);
  const refPrice = parsedPrev ?? firstOpen;
  if (refPrice === null) return { points: [], refPrice: null, tradingDay: lastDay };

  let cumVolume = 0;
  let cumValue = 0;
  let cumPriceSum = 0;
  const points = [];
  for (let i = 0; i < source.length; i += 1) {
    const bar = source[i];
    const price = marketBarNumber(bar?.close, true);
    if (price === null) continue;
    const vol = marketBarNumber(bar?.volume) ?? 0;
    const typical = (() => {
      const h = marketBarNumber(bar?.high, true);
      const l = marketBarNumber(bar?.low, true);
      return (h !== null && l !== null) ? (h + l + price) / 3 : price;
    })();
    cumVolume += vol;
    cumValue += typical * vol;
    cumPriceSum += price;
    const vwap = cumVolume > 0 ? cumValue / cumVolume : cumPriceSum / (points.length + 1);
    const prevPointPrice = points.length ? points[points.length - 1].price : refPrice;
    const change = price - refPrice;
    const changePct = refPrice > 0 ? (change / refPrice) * 100 : 0;
    points.push({
      time: String(bar.time || ''),
      price,
      vwap,
      volume: marketBarNumber(bar?.volume),
      change,
      changePct,
      up: price >= prevPointPrice,
    });
  }
  return { points, refPrice, tradingDay: lastDay };
}

export function renderTimeshareChart(bars, overlays = {}, { validBar, axisLabel, interactive = false, prevClose = null } = {}) {
  if (!Array.isArray(bars) || !bars.length) return emptyState('\u23c1', '\u6682\u65e0\u5206\u65f6\u6570\u636e', '\u5206\u949f\u884c\u60c5\u53ef\u7528\u540e\u663e\u793a\u5206\u65f6\u8d70\u52bf\u3002');
  if (validBar && !bars.every(validBar)) return emptyState('!', '\u5206\u65f6\u6570\u636e\u5b58\u5728\u4ef7\u683c\u6216\u65f6\u95f4\u7f3a\u53e3', '\u8fd4\u56de\u884c\u672a\u63d0\u4f9b\u5b8c\u6574\u6709\u6548\u7684\u65f6\u95f4\u53ca\u4ef7\u683c\uff0c\u4e0d\u80fd\u7ed8\u5236\u3002');
  const { points, refPrice } = computeTimeshareSeries(bars, prevClose);
  if (!points.length || refPrice === null) return emptyState('\u23c1', '\u5206\u65f6\u5b57\u6bb5\u4e0d\u53ef\u7ed8\u5236');

  const width = 980, priceHeight = 314, volumeHeight = 94, left = 64, right = 60, top = 14, bottom = 26;
  const priceOnlyHeight = priceHeight + bottom, expandedHeight = priceHeight + volumeHeight + bottom;
  const allPrices = points.flatMap((pt) => [pt.price, pt.vwap]);
  const maxDev = Math.max(
    ...allPrices.map((p) => Math.abs(p - refPrice)),
    refPrice * 0.005,
  );
  const halfSpan = maxDev * 1.12;
  const high = refPrice + halfSpan;
  const low = Math.max(0.0001, refPrice - halfSpan);
  const chartWidth = width - left - right;
  const priceInner = priceHeight - top;
  const y = (value) => top + ((high - value) / (high - low)) * priceInner;
  const slotCount = Math.max(points.length, 2);
  const step = chartWidth / slotCount;
  const xAt = (index) => points.length === 1 ? left + chartWidth / 2 : left + (index / (points.length - 1)) * chartWidth;

  const volumes = points.map((pt) => pt.volume);
  const hasVolume = volumes.some((v) => v !== null && v > 0);
  const showVolume = hasVolume && (!interactive || chartPreferences.volume);
  const maxVolume = Math.max(0, ...volumes.filter((v) => v !== null)) || 1;
  const volumeBase = priceHeight + volumeHeight - 6;
  const volumeY = (value) => volumeBase - (value / maxVolume) * (volumeHeight - 31);
  const barWidth = Math.max(1.2, Math.min(6, step * 0.68));

  const gridRatios = [0, 0.25, 0.5, 0.75, 1];
  const grids = gridRatios.map((ratio) => {
    const price = high - (high - low) * ratio;
    const pct = refPrice > 0 ? ((price - refPrice) / refPrice) * 100 : 0;
    const yy = y(price);
    const isRef = ratio === 0.5;
    const pctCls = pct > 0.0001 ? 'pos' : pct < -0.0001 ? 'neg' : '';
    const pctLabel = `${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%`;
    return `<line x1="${left}" x2="${width - right}" y1="${yy.toFixed(2)}" y2="${yy.toFixed(2)}" class="${isRef ? 'timeshare-ref-line' : 'market-grid'}"/>`
      + `<text x="${left - 6}" y="${(yy + 4).toFixed(2)}" class="market-axis ${pctCls}" text-anchor="end">${price.toFixed(2)}</text>`
      + `<text x="${width - right + 6}" y="${(yy + 4).toFixed(2)}" class="market-axis timeshare-axis-pct ${pctCls}" text-anchor="start">${isRef ? '0.00%' : pctLabel}</text>`;
  }).join('');

  const priceCoords = points.map((pt, idx) => `${xAt(idx).toFixed(2)} ${y(pt.price).toFixed(2)}`);
  const pricePath = `M${priceCoords.join(' L')}`;
  const areaPath = `${pricePath} L${xAt(points.length - 1).toFixed(2)} ${priceHeight.toFixed(2)} L${xAt(0).toFixed(2)} ${priceHeight.toFixed(2)} Z`;
  const vwapCoords = points.map((pt, idx) => `${xAt(idx).toFixed(2)} ${y(pt.vwap).toFixed(2)}`);
  const vwapPath = `M${vwapCoords.join(' L')}`;

  const hitTargets = points.map((pt, index) => {
    const x = xAt(index);
    const cy = y(pt.price);
    const hhmm = pt.time.length >= 16 ? pt.time.slice(11, 16) : (axisLabel ? axisLabel(pt) : pt.time);
    const pctStr = `${pt.changePct >= 0 ? '+' : ''}${pt.changePct.toFixed(2)}%`;
    const readout = `${hhmm} · 现价 ${pt.price.toFixed(2)} (${pctStr}) · 均价 ${pt.vwap.toFixed(2)} · 量 ${pt.volume === null ? '未提供' : num(pt.volume)}`;
    return `<line x1="${x.toFixed(2)}" x2="${x.toFixed(2)}" y1="${top}" y2="${priceHeight}" class="timeshare-hit" data-idx="${index}" data-paper-chart-candle data-close-y="${cy.toFixed(2)}" data-paper-chart-readout="${esc(readout)}"/>`;
  }).join('');

  const volumeBars = points.map((pt, index) => (pt.volume && pt.volume > 0)
    ? `<rect x="${(xAt(index) - barWidth / 2).toFixed(2)}" y="${volumeY(pt.volume).toFixed(2)}" width="${barWidth.toFixed(2)}" height="${(volumeBase - volumeY(pt.volume)).toFixed(2)}" class="volume-bar ${pt.up ? 'v-up' : 'v-down'}"/>`
    : '').join('');

  const tickCount = Math.min(5, points.length);
  const timeIndexes = new Set(Array.from({ length: tickCount }, (_, tick) =>
    Math.round((tick * (points.length - 1)) / (tickCount - 1 || 1))));
  const timeTicks = [...timeIndexes].map((index) => {
    const anchor = index === 0 ? 'start' : index === points.length - 1 ? 'end' : 'middle';
    const rawTime = points[index].time;
    const label = rawTime.length >= 16 ? rawTime.slice(11, 16) : rawTime;
    return `<text x="${xAt(index).toFixed(2)}" class="market-axis" text-anchor="${anchor}">${esc(label)}</text>`;
  }).join('');

  const overlayMarks = [];
  const cost = overlays?.costLine;
  if (cost && Number.isFinite(Number(cost.price)) && Number(cost.price) > low && Number(cost.price) < high) {
    const yy = y(Number(cost.price));
    overlayMarks.push(`<line x1="${left}" x2="${width - right}" y1="${yy.toFixed(2)}" y2="${yy.toFixed(2)}" class="overlay-cost"/><text x="${width - right - 4}" y="${(yy - 4).toFixed(2)}" class="overlay-label" text-anchor="end">持仓成本 ${Number(cost.price).toFixed(2)}</text>`);
  }

  const lastPt = points.at(-1);
  const lastTone = lastPt.change > 0 ? 'pos' : lastPt.change < 0 ? 'neg' : '';
  const lastPct = `${lastPt.changePct >= 0 ? '+' : ''}${lastPt.changePct.toFixed(2)}%`;
  const lastTimeLabel = lastPt.time.length >= 16 ? lastPt.time.slice(11, 16) : lastPt.time;
  const crosshair = `<line class="chart-crosshair" data-role="ch-x" x1="0" x2="0" y1="${top}" y2="${priceHeight}" visibility="hidden"/>`
    + `<line class="chart-crosshair" data-role="ch-y" x1="${left}" x2="${width - right}" y1="0" y2="0" visibility="hidden"/>`;

  const latest = `<div class="market-chart-readings" aria-label="分时走势读数">
    <span class="market-chart-time">分时 ${esc(lastTimeLabel)}</span>
    <span>现价 <b class="${lastTone}">${lastPt.price.toFixed(2)}</b></span>
    <span class="timeshare-vwap-reading">均价 <b>${lastPt.vwap.toFixed(2)}</b></span>
    <span>昨收 <b>${refPrice.toFixed(2)}</b></span>
    <span>涨跌 <b class="${lastTone}">${lastPt.change >= 0 ? '+' : ''}${lastPt.change.toFixed(2)} (${lastPct})</b></span>
    ${hasVolume ? `<span>量 <b>${lastPt.volume === null ? '—' : num(lastPt.volume)}</b></span>` : ''}
  </div>`;

  const volumePanel = hasVolume ? `<g data-market-volume${showVolume ? '' : ' visibility="hidden"'}>
    <line x1="${left}" x2="${width - right}" y1="${priceHeight + 7}" y2="${priceHeight + 7}" class="market-grid"/>
    <text x="${left}" y="${priceHeight + 23}" class="market-axis market-volume-label">VOL</text>
    <text x="${left - 6}" y="${volumeY(maxVolume) + 4}" class="market-axis" text-anchor="end">${num(maxVolume)}</text>
    ${volumeBars}
  </g>` : '';

  const chart = latest + '<div class="market-chart-wrap chart-interactive" data-timeshare-chart>'
    + `<svg class="market-chart market-timeshare-chart" viewBox="0 0 ${width} ${showVolume ? expandedHeight : priceOnlyHeight}" preserveAspectRatio="none" role="img"`
    + (interactive ? ` tabindex="0" aria-label="分时走势图，使用左右方向键查看每分钟价格与均价" data-paper-home-chart data-plot-start="${left}" data-plot-end="${width - right}" data-plot-width="${width}"` : ' aria-label="分时走势图"')
    + ` data-chart-bars="${points.length}" data-market-price-height="${priceHeight}" data-market-price-view="${priceOnlyHeight}" data-market-full-view="${expandedHeight}">`
    + grids
    + `<path class="timeshare-price-area" d="${areaPath}"/>`
    + `<path class="timeshare-vwap-line" data-timeshare-vwap d="${vwapPath}"/>`
    + `<path class="timeshare-price-line" data-timeshare-price d="${pricePath}"/>`
    + volumePanel
    + `<g data-market-time-axis transform="translate(0 ${(showVolume ? expandedHeight : priceOnlyHeight) - 8})">${timeTicks}</g>`
    + overlayMarks.join('') + hitTargets + crosshair
    + '</svg>'
    + `<div class="chart-tooltip" data-role="chart-tooltip"${interactive ? ' role="status"' : ''} hidden></div></div>`;

  if (!interactive) return chart;
  return `<div class="market-workbench-chart" data-market-chart-tools><div data-market-chart-content>
    <div class="market-chart-controls" role="group" aria-label="分时图工具">
      <button class="btn btn-sm" type="button" data-market-chart-action="volume" aria-pressed="${showVolume}"${hasVolume ? '' : ' disabled'}>成交量</button>
      <button class="btn btn-sm" type="button" data-market-chart-action="zoom" aria-haspopup="dialog">放大图表</button>
    </div>
    ${chart}</div>
    <dialog class="market-chart-zoom" aria-label="放大分时图">
      <header><strong>分时走势图</strong><button class="btn btn-sm" type="button" data-market-chart-action="close">关闭</button></header>
      <div data-market-chart-expanded></div>
    </dialog>
  </div>`;
}

export function renderMarketChart(bars, overlays, {validBar, axisLabel, interactive = false, barStatusLabel}) {
  if (!Array.isArray(bars) || !bars.length) return emptyState('\u23c1', '\u6682\u65e0\u884c\u60c5', '\u884c\u60c5\u53ef\u7528\u540e\u663e\u793a\u56fe\u8868\u3002');
  if (!bars.every(validBar)) return emptyState('!', 'K 线存在价格或时间缺口', '返回行未提供完整有效的原始时间及 OHLC，不能绘制；不会将缺失价格当作零值。');
  const values = bars.flatMap((bar) => [Number(bar.high), Number(bar.low)]).filter(Number.isFinite);
  if (!values.length) return emptyState('\u23c1', '\u884c\u60c5\u5b57\u6bb5\u4e0d\u53ef\u7ed8\u5236');
  // The chart fills the middle column: width 100% via viewBox scaling, and a
  // volume sub-panel shares the block height below the price panel.
  const width = 980, priceHeight = 314, volumeHeight = 94, left = 64, right = 16, top = 14, bottom = 26;
  const priceOnlyHeight = priceHeight + bottom, expandedHeight = priceHeight + volumeHeight + bottom;
  const span = Math.max(...values) - Math.min(...values) || 1, low = Math.min(...values) - span * 0.06, high = Math.max(...values) + span * 0.06;
  const chartWidth = width - left - right, priceInner = priceHeight - top, y = (value) => top + ((high - value) / (high - low)) * priceInner;
  const volumes = bars.map(bar => marketBarNumber(bar.volume));
  const missingVolume = volumes.filter(value => value === null).length;
  const hasVolume = missingVolume < bars.length;
  const showVolume = hasVolume && (!interactive || chartPreferences.volume);
  const showAverages = !interactive || chartPreferences.ma;
  const maxVolume = Math.max(0, ...volumes.filter(value => value !== null)) || 1;
  const step = chartWidth / bars.length, candle = Math.max(1, Math.min(13, step * 0.62));
  const xAt = index => left + step * index + step / 2;
  const volumeBase = priceHeight + volumeHeight - 6;
  const volumeY = value => volumeBase - (value / maxVolume) * (volumeHeight - 31);
  const closes = bars.map((bar) => marketBarNumber(bar.close, true));
  const averages = pricePeriods.map(period => ({ period, points: movingAverage(closes, period) }));
  const volumeAverages = volumePeriods.map(period => ({ period, points: movingAverage(volumes, period) }));

  const grids = [0, 0.25, 0.5, 0.75, 1].map((ratio) => {
    const price = high - (high - low) * ratio, yy = y(price);
    return '<line x1="' + left + '" x2="' + (width - right) + '" y1="' + yy + '" y2="' + yy + '" class="market-grid"/><text x="' + (left - 6) + '" y="' + (yy + 4) + '" class="market-axis" text-anchor="end">' + price.toFixed(2) + '</text>';
  }).join('');

  const candles = bars.map((bar, index) => {
    const open = Number(bar.open), close = Number(bar.close), barHigh = Number(bar.high), barLow = Number(bar.low);
    if (![open, close, barHigh, barLow].every(Number.isFinite)) return '';
    const x = xAt(index), cls = close >= open ? 'market-up' : 'market-down', bodyY = Math.min(y(open), y(close)), bodyHeight = Math.max(1, Math.abs(y(open) - y(close)));
    const volume = volumes[index];
    const status = barStatusLabel?.(bar);
    const rawReadout = interactive ? ` data-paper-chart-candle data-close-y="${y(close)}" data-paper-chart-readout="${esc(
      `${bar.time} · 开 ${bar.open} · 高 ${bar.high} · 低 ${bar.low} · 收 ${bar.close} · 量 ${volume === null ? '未提供' : num(volume)}${status ? ' · ' + status : ''}`
    )}"` : '';
    return '<line x1="' + x + '" x2="' + x + '" y1="' + y(barHigh) + '" y2="' + y(barLow) + '" class="' + cls + ' brush-hit" data-idx="' + index + '"' + rawReadout + '/>'
      + '<rect x="' + (x - candle / 2) + '" y="' + bodyY + '" width="' + candle + '" height="' + bodyHeight + '" class="' + cls + ' brush-hit" data-idx="' + index + '"/>';
  }).join('');
  const volumeBars = volumes.map((volume, index) => volume > 0
    ? `<rect x="${xAt(index) - candle / 2}" y="${volumeY(volume)}" width="${candle}" height="${volumeBase - volumeY(volume)}" class="volume-bar v-${closes[index] >= Number(bars[index].open) ? 'up' : 'down'}"/>` : '').join('');

  // Space the ticks over the full viewport, including the two endpoints.
  const tickCount = Math.min(6, bars.length);
  const timeIndexes = new Set(Array.from({ length: tickCount }, (_, tick) =>
    Math.round((tick * (bars.length - 1)) / (tickCount - 1 || 1))));
  const timeTicks = [...timeIndexes].map((index, tick) => {
    const anchor = index === 0 ? 'start' : index === bars.length - 1 ? 'end' : 'middle';
    const dense = anchor === 'middle' && tick !== Math.floor((tickCount - 1) / 2);
    return `<text x="${xAt(index)}" class="market-axis${dense ? ' market-axis-dense' : ''}" text-anchor="${anchor}">${esc(axisLabel(bars[index]))}</text>`;
  }).join('');

  // Trading overlays share the RAW price basis of the unadjusted chart bars.
  const overlayMarks = [];
  const cost = overlays.costLine;
  if (cost && Number.isFinite(Number(cost.price)) && Number(cost.price) > low && Number(cost.price) < high) {
    const yy = y(Number(cost.price));
    overlayMarks.push('<line x1="' + left + '" x2="' + (width - right) + '" y1="' + yy + '" y2="' + yy + '" class="overlay-cost"/><text x="' + (width - right - 4) + '" y="' + (yy - 4) + '" class="overlay-label" text-anchor="end">' + '\u6301\u4ed3\u6210\u672c ' + Number(cost.price).toFixed(2) + '</text>');
  }
  for (const fill of (overlays.fills || [])) {
    const index = fill.index;
    if (index == null || index < 0) continue;
    const x = left + step * index + step / 2;
    const yy = y(Number(fill.price));
    if (!Number.isFinite(yy)) continue;
    const tip = fill.tooltip || '';
    overlayMarks.push('<polygon points="' + (x - 5) + ',' + (yy + (fill.side === 'BUY' ? -7 : 7)) + ' ' + (x + 5) + ',' + (yy + (fill.side === 'BUY' ? -7 : 7)) + ' ' + x + ',' + (yy + (fill.side === 'BUY' ? 2 : -2)) + '" class="overlay-fill-' + (fill.side === 'BUY' ? 'buy' : 'sell') + '"><title>' + esc(tip) + '</title></polygon>');
  }
  for (const pending of (overlays.pendingLines || [])) {
    const price = Number(pending.price);
    if (!Number.isFinite(price) || price <= low || price >= high) continue;
    const yy = y(price);
    overlayMarks.push('<line x1="' + left + '" x2="' + (width - right) + '" y1="' + yy + '" y2="' + yy + '" class="overlay-pending" stroke-dasharray="6 4"><title>' + esc(pending.tooltip || '') + '</title></line>');
  }

  const lastBar = bars[bars.length - 1];
  const lastY = y(Number(lastBar.close));
  const lastPriceLine = '<line x1="' + left + '" x2="' + (width - right) + '" y1="' + lastY + '" y2="' + lastY + '" class="overlay-last"/><text x="' + (left - 6) + '" y="' + (lastY + 4) + '" class="market-axis market-last-tag" text-anchor="end">' + Number(lastBar.close).toFixed(2) + '</text>';

  // Crosshair lines shared with the actual Home's delegated chart readouts.
  const crosshair = '<line class="chart-crosshair" data-role="ch-x" x1="0" x2="0" y1="' + top + '" y2="' + priceHeight + '" visibility="hidden"/>'
    + '<line class="chart-crosshair" data-role="ch-y" x1="' + left + '" x2="' + (width - right) + '" y1="0" y2="0" visibility="hidden"/>';

  const volumeGap = missingVolume ? `<p class="field-hint market-volume-gap"${hasVolume && !showVolume ? ' hidden' : ''}>成交量未提供或无效：${missingVolume} / ${bars.length} 根；缺失位置不绘成交量柱。</p>` : '';
  const lastVolume = volumes.at(-1);
  const latest = `<div class="market-chart-readings" aria-label="最新行情与指标">
    <span class="market-chart-time">${esc(axisLabel(lastBar))}</span>
    ${[['开', lastBar.open], ['高', lastBar.high], ['低', lastBar.low], ['收', lastBar.close]].map(([key, value]) => `<span>${key} <b>${esc(value)}</b></span>`).join('')}
    <div class="market-chart-average-readings" data-market-ma${showAverages ? '' : ' hidden'}>${renderLatestAverages(averages, 'MA', value => value.toFixed(2))}</div>
    ${hasVolume ? `<div class="market-chart-average-readings" data-market-volume${showVolume ? '' : ' hidden'}><span>VOL <b>${lastVolume === null ? '—' : num(lastVolume)}</b></span>${renderLatestAverages(volumeAverages, 'MA', num)}</div>` : ''}
  </div>`;
  const volumePanel = hasVolume ? `<g data-market-volume${showVolume ? '' : ' visibility="hidden"'}>
    <line x1="${left}" x2="${width - right}" y1="${priceHeight + 7}" y2="${priceHeight + 7}" class="market-grid"/>
    <text x="${left}" y="${priceHeight + 23}" class="market-axis market-volume-label">VOL</text>
    <text x="${left - 6}" y="${volumeY(maxVolume) + 4}" class="market-axis" text-anchor="end">${num(Math.max(...volumes.filter(value => value !== null)))}</text>
    ${volumeBars}${renderSeries(volumeAverages, 'VOLMA', xAt, volumeY)}
  </g>` : '';
  const chart = volumeGap + latest + '<div class="market-chart-wrap chart-interactive">'
    + '<svg class="market-chart" viewBox="0 0 ' + width + ' ' + (showVolume ? expandedHeight : priceOnlyHeight) + '" preserveAspectRatio="none" role="img"'
    + (interactive ? ' tabindex="0" aria-label="K 线图，使用左右方向键查看各根 K 线" data-paper-home-chart data-plot-start="' + left
      + '" data-plot-end="' + (width - right) + '" data-plot-width="' + width + '"' : ' aria-label="K \u7ebf\u56fe"')
    + ` data-chart-bars="${bars.length}" data-market-price-height="${priceHeight}" data-market-price-view="${priceOnlyHeight}" data-market-full-view="${expandedHeight}">`
    + grids + candles + `<g data-market-ma${showAverages ? '' : ' visibility="hidden"'}>${renderSeries(averages, 'MA', xAt, y)}</g>` + volumePanel
    + `<g data-market-time-axis transform="translate(0 ${(showVolume ? expandedHeight : priceOnlyHeight) - 8})">${timeTicks}</g>`
    + overlayMarks.join('') + lastPriceLine + crosshair
    + (interactive ? '<line class="market-chart-drawing" data-market-drawing visibility="hidden"/>' : '')
    + '</svg>'
    + '<div class="chart-tooltip" data-role="chart-tooltip"' + (interactive ? ' role="status"' : '') + ' hidden></div></div>';
  if (!interactive) return chart;
  return `<div class="market-workbench-chart" data-market-chart-tools><div data-market-chart-content>
    <div class="market-chart-controls" role="group" aria-label="K 线图工具">
      <button class="btn btn-sm" type="button" data-market-chart-action="ma" aria-pressed="${showAverages}">均线</button>
      <button class="btn btn-sm" type="button" data-market-chart-action="volume" aria-pressed="${showVolume}"${hasVolume ? '' : ' disabled'}>成交量</button>
      <button class="btn btn-sm" type="button" data-market-chart-action="draw" aria-pressed="false"${bars.length < 2 ? ' disabled' : ''}>收盘连线</button>
      <button class="btn btn-sm" type="button" data-market-chart-action="clear" hidden>清除连线</button>
      <button class="btn btn-sm" type="button" data-market-chart-action="zoom" aria-haspopup="dialog">放大图表</button>
      <span class="field-hint" data-market-draw-status role="status" hidden></span>
    </div>
    ${chart}</div>
    <dialog class="market-chart-zoom" aria-label="放大 K 线图">
      <header><strong>K 线图</strong><button class="btn btn-sm" type="button" data-market-chart-action="close">关闭</button></header>
      <div data-market-chart-expanded></div>
    </dialog>
  </div>`;
}

function syncIndicator(chart, key, visible) {
  for (const layer of chart.querySelectorAll(`[data-market-${key}]`)) {
    if (layer.localName === 'g') layer.setAttribute('visibility', visible ? 'visible' : 'hidden');
    else layer.hidden = !visible;
  }
  if (key === 'volume') {
    const svg = chart.querySelector('svg');
    const height = Number(visible ? svg.dataset.marketFullView : svg.dataset.marketPriceView);
    svg.setAttribute('viewBox', `0 0 ${svg.dataset.plotWidth} ${height}`);
    svg.querySelector('[data-market-time-axis]').setAttribute('transform', `translate(0 ${height - 8})`);
    const gap = chart.querySelector('.market-volume-gap');
    if (gap) gap.hidden = !visible;
  }
}

function setDrawingMode(chart, active, message = '') {
  const button = chart.querySelector('[data-market-chart-action="draw"]');
  const status = chart.querySelector('[data-market-draw-status]');
  button.setAttribute('aria-pressed', String(active));
  status.textContent = message;
  status.hidden = !message;
}

function drawAtBar(chart, svg, index) {
  const candle = svg.querySelector(`[data-paper-chart-candle][data-idx="${index}"]`);
  if (!candle) return;
  const position = { index, x: candle.getAttribute('x1'), y: candle.dataset.closeY };
  const state = chartDrawings.get(chart);
  const line = svg.querySelector('[data-market-drawing]');
  if (!state.anchor) {
    state.anchor = position;
    line.setAttribute('visibility', 'hidden');
    chart.querySelector('[data-market-chart-action="clear"]').hidden = true;
    setDrawingMode(chart, true, '选择第二根 K 线的收盘价完成连线。');
    return;
  }
  if (state.anchor.index === index) return;
  line.setAttribute('x1', state.anchor.x);
  line.setAttribute('y1', state.anchor.y);
  line.setAttribute('x2', position.x);
  line.setAttribute('y2', position.y);
  line.setAttribute('visibility', 'visible');
  chart.querySelector('[data-market-chart-action="clear"]').hidden = false;
  chartDrawings.delete(chart);
  setDrawingMode(chart, false, '已连接两个收盘价。');
}

function openChartZoom(chart) {
  const dialog = chart.querySelector('dialog');
  const body = chart.querySelector('[data-market-chart-content]');
  const target = chart.querySelector('[data-market-chart-expanded]');
  if (dialog.open || typeof dialog.showModal !== 'function') return;
  target.append(body);
  dialog.showModal();
  dialog.addEventListener('close', () => {
    const latest = target.firstElementChild;
    if (latest) chart.insertBefore(latest, dialog);
    chart.querySelector('[data-market-chart-action="zoom"]')?.focus?.();
    chart.dispatchEvent(new Event('aqn-interaction-idle', { bubbles: true }));
  }, { once: true });
}

export function refreshExpandedMarketChart(current, next) {
  const chart = current.querySelector('[data-market-chart-tools]');
  const dialog = chart?.querySelector('dialog[open]');
  if (!dialog) return false;
  const content = next.querySelector('[data-market-chart-content]');
  if (!content) {
    dialog.close();
    return false;
  }
  const target = dialog.querySelector('[data-market-chart-expanded]');
  const focused = globalThis.document?.activeElement;
  const action = focused?.dataset?.marketChartAction;
  const focusSelector = target.contains(focused)
    ? (action ? `[data-market-chart-action="${action}"]` : '[data-paper-home-chart]')
    : '';
  target.replaceChildren(content);
  chartDrawings.delete(chart);
  if (focusSelector) content.querySelector(focusSelector)?.focus({ preventScroll: true });
  return true;
}

function handleMarketChartClick(event) {
  const chart = event.target?.closest?.('[data-market-chart-tools]');
  if (!chart) return;
  const button = event.target.closest('[data-market-chart-action]');
  const action = button?.dataset.marketChartAction;
  if (action === 'ma' || action === 'volume') {
    const visible = button.getAttribute('aria-pressed') !== 'true';
    chartPreferences[action] = visible;
    button.setAttribute('aria-pressed', String(visible));
    syncIndicator(chart, action, visible);
  } else if (action === 'zoom') openChartZoom(chart);
  else if (action === 'close') chart.querySelector('dialog').close();
  else if (action === 'draw') {
    if (chartDrawings.has(chart)) {
      chartDrawings.delete(chart);
      setDrawingMode(chart, false);
    } else {
      chartDrawings.set(chart, { anchor: null });
      setDrawingMode(chart, true, '选择两根 K 线的收盘价，或用方向键和 Enter 选取。');
      chart.querySelector('svg').focus?.();
    }
  } else if (action === 'clear') {
    chart.querySelector('[data-market-drawing]').setAttribute('visibility', 'hidden');
    button.hidden = true;
    chartDrawings.delete(chart);
    setDrawingMode(chart, false);
  } else if (chartDrawings.has(chart)) {
    const svg = event.target.closest('[data-paper-home-chart]');
    if (!svg) return;
    const bounds = svg.getBoundingClientRect();
    if (!bounds.width || !bounds.height) return;
    const [,, width, height] = svg.getAttribute('viewBox').split(' ').map(Number);
    const start = Number(svg.dataset.plotStart), end = Number(svg.dataset.plotEnd);
    const x = ((event.clientX - bounds.left) / bounds.width) * width;
    const y = ((event.clientY - bounds.top) / bounds.height) * height;
    if (x < start || x >= end || y < 0 || y > Number(svg.dataset.marketPriceHeight)) return;
    drawAtBar(chart, svg, Math.floor(((x - start) / (end - start)) * Number(svg.dataset.chartBars)));
  }
}

function handleMarketChartKey(event) {
  if (event.key !== 'Enter') return;
  const svg = event.target?.closest?.('[data-paper-home-chart]');
  const chart = svg?.closest('[data-market-chart-tools]');
  if (!chart || !chartDrawings.has(chart)) return;
  const index = svg.getAttribute('data-paper-chart-index');
  if (index === null) return;
  event.preventDefault();
  drawAtBar(chart, svg, Number(index));
}

export function wireMarketChart(root = globalThis.document) {
  root?.addEventListener?.('click', handleMarketChartClick);
  root?.addEventListener?.('keydown', handleMarketChartKey);
}

wireMarketChart();
