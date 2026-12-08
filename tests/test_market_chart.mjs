import assert from 'node:assert/strict';
import test from 'node:test';
import { refreshExpandedMarketChart, renderMarketChart, wireMarketChart } from '../src/aq_next/static/js/market-chart.js';
import { shouldDeferBackgroundRender } from '../src/aq_next/static/js/terminal/draft.js';

const bars = Array.from({ length: 20 }, (_, index) => ({
  time: `2026-11-${String(index + 1).padStart(2, '0')}`,
  open: index + 1.25, high: index + 1.5, low: index + 0.5, close: index + 1,
  volume: (index + 1) * 100,
}));
const options = {
  validBar: (bar) => [bar.open, bar.high, bar.low, bar.close].every(Number.isFinite),
  axisLabel: (bar) => bar.time, interactive: true,
};

test('renders real latest OHLC, three closing averages and an independent volume panel', () => {
  const markup = renderMarketChart(bars, {}, options);
  assert.match(markup, /开 <b>20\.25<\/b>/);
  assert.match(markup, /高 <b>20\.5<\/b>/);
  assert.match(markup, /低 <b>19\.5<\/b>/);
  assert.match(markup, /收 <b>20<\/b>/);
  assert.match(markup, /MA5 <b>18\.00<\/b>/);
  assert.match(markup, /MA10 <b>15\.50<\/b>/);
  assert.match(markup, /MA20 <b>10\.50<\/b>/);
  assert.match(markup, /VOL <b>2,000<\/b>/);
  assert.match(markup, /MA5 <b>1,800<\/b>/);
  assert.match(markup, /MA10 <b>1,550<\/b>/);
  for (const series of ['MA5', 'MA10', 'MA20', 'VOLMA5', 'VOLMA10']) {
    assert.ok(markup.includes(`data-market-series="${series}"`));
  }
  assert.match(markup, /data-paper-chart-readout="2026-11-20 · 开 20\.25 · 高 20\.5 · 低 19\.5 · 收 20 · 量 2,000"/);
  assert.match(markup, /<dialog class="market-chart-zoom"/);
});

test('short or missing series never substitute zeros or partial averages', () => {
  const insufficient = renderMarketChart(bars.slice(0, 4), {}, options);
  assert.match(insufficient, /MA5 <b>—<\/b>/);
  assert.doesNotMatch(insufficient, /data-market-series=/);
  const incomplete = bars.map((bar, index) => index === 18 ? { ...bar, volume: null } : bar);
  const gap = renderMarketChart(incomplete, {}, options);
  assert.match(gap, /成交量未提供或无效：1 \/ 20 根/);
  assert.equal((gap.match(/class="volume-bar /g) || []).length, 19);
  assert.match(gap, /VOL <b>2,000<\/b>.*MA5 <b>—<\/b>.*MA10 <b>—<\/b>/s);
  const noVolume = renderMarketChart(bars.map(bar => ({ ...bar, volume: '' })), {}, options);
  assert.match(noVolume, /data-market-chart-action="volume" aria-pressed="false" disabled/);
  assert.doesNotMatch(noVolume, /<g data-market-volume|data-market-series="VOLMA/);
});

test('44 bars use six evenly spaced endpoint ticks and render just three primary labels on narrow screens', () => {
  const longer = Array.from({ length: 44 }, (_, index) => ({ ...bars[0], time: `bar-${index}` }));
  const markup = renderMarketChart(longer, {}, options);
  const group = markup.match(/<g data-market-time-axis[^>]*>(.*?)<\/g>/)?.[1] || '';
  const ticks = [...group.matchAll(/class="market-axis( market-axis-dense)?"[^>]*>(bar-\d+)</g)];
  assert.deepEqual(ticks.map(match => match[2]), ['bar-0', 'bar-9', 'bar-17', 'bar-26', 'bar-34', 'bar-43']);
  assert.deepEqual(ticks.filter(match => !match[1]).map(match => match[2]), ['bar-0', 'bar-17', 'bar-43']);
});

test('delegated controls resize the plot, expand the actual chart and connect two real closes', () => {
  const attributes = (attrs = {}, rest = {}) => ({
    ...rest, getAttribute: (name) => attrs[name] ?? null,
    setAttribute: (name, value) => { attrs[name] = value; },
  });
  const eventHandlers = {};
  wireMarketChart({ addEventListener: (name, handler) => { eventHandlers[name] = handler; } });
  const controls = Object.fromEntries(['ma', 'volume', 'zoom', 'draw', 'clear', 'close'].map((action) => [
    `[data-market-chart-action="${action}"]`, attributes({ 'aria-pressed': String(action === 'ma' || action === 'volume') },
      { dataset: { marketChartAction: action } }),
  ]));
  const candles = [
    attributes({ x1: '6' }, { dataset: { closeY: '11' } }),
    attributes({ x1: '14' }, { dataset: { closeY: '17' } }),
  ];
  let dialogClosed;
  const content = {};
  const replacement = {};
  let movedBody;
  const expanded = {
    get firstElementChild() { return movedBody; },
    append: (node) => { movedBody = node; },
    replaceChildren: (node) => { movedBody = node; },
    contains: () => false,
  };
  const dialog = {
    open: false, showModal() { this.open = true; },
    querySelector: () => expanded,
    addEventListener(type, listener) { if (type === 'close') dialogClosed = listener; },
    close() { this.open = false; dialogClosed?.(); },
  };
  const drawing = attributes({ visibility: 'hidden' });
  const axis = attributes();
  const volume = attributes({}, { localName: 'g' });
  const ma = attributes({}, { localName: 'g' });
  const status = {};
  const svg = attributes({ viewBox: '0 0 20 40' }, {
    dataset: { plotWidth: '20', marketPriceView: '28', marketFullView: '40', marketPriceHeight: '20',
      chartBars: '2', plotStart: '2', plotEnd: '18' },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 20, height: 40 }),
    querySelector: (selector) => ({
      '[data-market-time-axis]': axis, '[data-market-drawing]': drawing,
      '[data-paper-chart-candle][data-idx="0"]': candles[0], '[data-paper-chart-candle][data-idx="1"]': candles[1],
    })[selector],
  });
  const chart = {
    querySelector: (selector) => controls[selector] || ({
      svg, dialog, 'dialog[open]': dialog.open ? dialog : null, '[data-market-drawing]': drawing, '[data-market-draw-status]': status,
      '[data-market-chart-content]': content, '[data-market-chart-expanded]': expanded,
    })[selector],
    querySelectorAll: (selector) => [selector === '[data-market-volume]' ? volume : ma],
    dispatchEvent: (event) => { assert.equal(event.type, 'aqn-interaction-idle'); },
    insertBefore: (node, sibling) => { assert.equal(sibling, dialog); assert.equal(node, replacement); movedBody = null; },
  };
  const clickControl = (action) => eventHandlers.click({
    target: { closest: selector => selector === '[data-market-chart-tools]'
      ? chart : controls[`[data-market-chart-action="${action}"]`] },
  });
  clickControl('ma');
  assert.equal(ma.getAttribute('visibility'), 'hidden');
  assert.match(renderMarketChart(bars, {}, options), /data-market-chart-action="ma" aria-pressed="false"/);
  clickControl('ma');
  clickControl('volume');
  assert.equal(volume.getAttribute('visibility'), 'hidden');
  assert.equal(svg.getAttribute('viewBox'), '0 0 20 28');
  assert.match(renderMarketChart(bars, {}, options), /data-market-chart-action="volume" aria-pressed="false"/);
  assert.equal(axis.getAttribute('transform'), 'translate(0 20)');
  clickControl('volume');
  assert.equal(svg.getAttribute('viewBox'), '0 0 20 40');
  clickControl('zoom');
  assert.equal(movedBody, content);
  assert.equal(dialog.open, true);
  const view = { querySelector: (selector) => selector.includes('.market-chart-zoom[open]') && dialog.open ? dialog : null };
  assert.equal(shouldDeferBackgroundRender(view), true);
  assert.equal(refreshExpandedMarketChart({ querySelector: () => chart }, { querySelector: () => replacement }), true);
  assert.equal(dialog.open, true);
  assert.equal(movedBody, replacement);
  clickControl('close');
  assert.equal(movedBody, null);
  assert.equal(dialog.open, false);
  assert.equal(shouldDeferBackgroundRender(view), false);
  clickControl('draw');
  for (const clientX of [5, 14]) {
    eventHandlers.click({
      clientX, clientY: 5, target: { closest: (selector) => selector === '[data-market-chart-tools]'
        ? chart : selector === '[data-paper-home-chart]' ? svg : null },
    });
  }
  assert.deepEqual(['x1', 'y1', 'x2', 'y2', 'visibility'].map((name) => drawing.getAttribute(name)), ['6', '11', '14', '17', 'visible']);
  clickControl('clear');
  assert.equal(drawing.getAttribute('visibility'), 'hidden');
});
