import { newCommandKey, dispatchSandboxChat, submitLocalSandboxOrder } from '../api.js';
import { marketBarNumber, renderMarketChart, renderTimeshareChart } from '../market-chart.js';
import { pipelineSteps } from './view_automation.js';
import { retryCommandKey, completeCommandIntent } from '../terminal/command.js';
import {
  SB, WB, ROLES, read, write, query, esc, known, currency, percent, finite, tone,
  empty, errorText, action, formData, timestamp, validSymbol,
} from './app_shell.js';

const TABS = { chart: '专业行情图', cards: '执行卡 & 离线HTML', memory: '长期记忆与复盘', holdings: '持仓与自选' };
const COMMANDS = ['早报与持仓体检', '看下当前账户', '筛 3 只短线标的'];
const freshnessLabels = { FRESH: '实时有效', STALE: '行情偏旧', UNKNOWN: '时效未知', HISTORICAL: '历史行情', UNVERIFIED: '时效未核验' };
const threadRequest = (name, body) => write(WB + '/home_thread_' + name, { scope: 'sandbox', ...body });
function dispatch(thread, message, extra = {}) {
  return dispatchSandboxChat({
    ...extra, command_key: newCommandKey(), route_mode: extra.route_mode || 'auto',
    thread_id: thread, message,
  });
}

export function chartSvg(bars, interval) {
  const rows = (bars || []).slice(interval === '1m' ? -240 : -60)
    .filter(row => ['open', 'high', 'low', 'close'].every(key => finite(row[key])));
  if (!rows.length) return empty('当前无可绘制行情');
  const min = Math.min(...rows.map(row => Number(row.low)));
  const max = Math.max(...rows.map(row => Number(row.high)));
  const y = value => (144 - (Number(value) - min) / (max - min || 1) * 124).toFixed(2);
  const spacing = 324 / rows.length;
  const x = index => 9 + spacing * (index + 0.5);
  const grid = [20, 61, 103, 144].map(mark => `<path class="v3-chart-grid" d="M9 ${mark}H333"/>`).join('');
  const marks = interval === '1m'
    ? `<polyline class="v3-chart-line" fill="none" points="${rows.map((row, i) => `${x(i).toFixed(2)},${y(row.close)}`).join(' ')}"/>
      <circle class="v3-chart-last" cx="${x(rows.length - 1).toFixed(2)}" cy="${y(rows.at(-1).close)}" r="3"/>`
    : rows.map((row, i) => {
      const color = Number(row.close) >= Number(row.open) ? 'v3-up' : 'v3-down';
      const top = Math.min(y(row.open), y(row.close));
      const height = Math.max(1, Math.abs(y(row.open) - y(row.close))).toFixed(2);
      return `<g class="${color}"><line x1="${x(i)}" x2="${x(i)}" y1="${y(row.high)}" y2="${y(row.low)}"/>
        <rect x="${x(i) - spacing * 0.26}" y="${top}" width="${spacing * 0.52}" height="${height}"/></g>`;
    }).join('');
  return `<svg class="v3-chart" viewBox="0 0 388 171" role="img" aria-label="${interval === '1m' ? '分时收盘走势' : '日线 K 线'}">
    ${grid}${marks}<text x="340" y="24">${esc(max)}</text><text x="340" y="147">${esc(min)}</text>
    <text x="9" y="164">${esc(String(rows[0].time ?? '').replace('T', ' ').slice(0, 16))}</text>
    <text x="333" y="164" text-anchor="end">${esc(String(rows.at(-1).time ?? '').replace('T', ' ').slice(0, 16))}</text></svg>`;
}

const shanghaiDay = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Shanghai' });

function chartOverlays(sandbox, symbol, bars) {
  const position = sandbox?.positions?.find(row => row.symbol === symbol);
  const pendingLines = (sandbox?.orders || []).filter(row => row.symbol === symbol &&
    ['PENDING', 'PARTIAL_FILLED'].includes(row.display_state || row.state) && marketBarNumber(row.limit_price, true) !== null)
    .map(row => ({ price: row.limit_price, tooltip: '模拟挂单 ' + (row.side === 'BUY' ? '买入' : '卖出') + ' · ' + row.order_id }));
  const dayIndex = new Map(bars.map((row, index) => [String(row.time).slice(0, 10), index]));
  const fills = (sandbox?.fills || []).filter(row => row.symbol === symbol && marketBarNumber(row.fill_price, true) !== null)
    .flatMap(row => {
      const date = new Date(row.filled_at || '');
      const index = Number.isFinite(date.getTime()) ? dayIndex.get(shanghaiDay.format(date)) : undefined;
      return index === undefined ? [] : [{ index, price: row.fill_price, side: row.side,
        tooltip: '模拟成交 ' + (row.side === 'BUY' ? '买入' : '卖出') + ' ' + row.quantity + ' 股' }];
    });
  return { costLine: position ? { price: position.avg_cost } : null, pendingLines, fills };
}

function attachMarketChartInteractions(board) {
  // The engine wires its toolbar globally. The chart exposes candle coordinates for the readout.
  const find = event => event.target.closest?.('[data-paper-home-chart]');
  function show(svg, index) {
    const tooltip = svg.parentElement.querySelector('[data-role="chart-tooltip"]');
    const vertical = svg.querySelector('[data-role="ch-x"]');
    const horizontal = svg.querySelector('[data-role="ch-y"]');
    const candle = index === null ? null : svg.querySelector(`[data-paper-chart-candle][data-idx="${index}"]`);
    tooltip.hidden = !candle;
    vertical.setAttribute('visibility', candle ? 'visible' : 'hidden');
    horizontal.setAttribute('visibility', candle ? 'visible' : 'hidden');
    if (!candle) { svg.removeAttribute('data-paper-chart-index'); return; }
    const x = candle.getAttribute('x1');
    const y = candle.getAttribute('data-close-y');
    for (const name of ['x1', 'x2']) vertical.setAttribute(name, x);
    for (const name of ['y1', 'y2']) horizontal.setAttribute(name, y);
    tooltip.textContent = candle.getAttribute('data-paper-chart-readout');
    svg.setAttribute('data-paper-chart-index', String(index));
  }
  function point(event) {
    const svg = find(event);
    if (!svg) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width) return;
    const x = (event.clientX - rect.left) * Number(svg.dataset.plotWidth) / rect.width;
    const start = Number(svg.dataset.plotStart), end = Number(svg.dataset.plotEnd);
    const count = Number(svg.dataset.chartBars);
    show(svg, x >= start && x <= end ? Math.min(count - 1, Math.floor((x - start) * count / (end - start))) : null);
  }
  board.addEventListener('pointermove', point);
  board.addEventListener('pointerdown', point);
  for (const type of ['pointerout', 'focusout']) board.addEventListener(type, event => {
    const svg = find(event);
    if (svg && !svg.contains(event.relatedTarget)) show(svg, null);
  });
  board.addEventListener('keydown', event => {
    const svg = find(event);
    if (!svg) return;
    const last = Number(svg.dataset.chartBars) - 1;
    const current = svg.getAttribute('data-paper-chart-index');
    const key = event.key;
    if (key === 'ArrowLeft') show(svg, current === null ? last : Math.max(0, Number(current) - 1));
    else if (key === 'ArrowRight') show(svg, current === null ? 0 : Math.min(last, Number(current) + 1));
    else if (key === 'Home') show(svg, 0);
    else if (key === 'End') show(svg, last);
    else if (key === 'Escape') show(svg, null);
    else return;
    event.preventDefault();
  });
}

function zoneBounds(zone) {
  return Array.isArray(zone) ? zone : [zone?.low, zone?.high];
}

function priceLevels(card, price) {
  if (!card) return '';
  const [low, high] = zoneBounds(card.trigger_zone);
  function gap(target) {
    if (!(marketBarNumber(price, true) !== null && marketBarNumber(target, true) !== null)) return '';
    const delta = (target / price - 1) * 100;
    return ` <strong class="${tone(delta)}">距现价 ${esc(delta > 0 ? '+' : '')}${delta.toFixed(2)}%</strong>`;
  }
  const buyGap = finite(low) && finite(high) && finite(price) ? gap(Math.min(Math.max(price, low), high)) : '';
  const level = (label, target) => `<span class="v3-tag">${label} ${currency(target)}${gap(target)}</span>`;
  return `<section class="v3-subcard"><h3>策略关键水位</h3><div class="v3-chips">
    <span class="v3-tag">买区 ${finite(low) && finite(high) ? `${currency(low)} – ${currency(high)}${buyGap}` : known(card.trigger_zone, '未知')}</span>
    ${level('触发价', card.trigger_price)}${level('止损价', card.stop_loss_price)}
    <span class="v3-tag">移动止盈回撤 ${percent(card.trailing_take_profit_pct)}</span>
    </div></section>`;
}

const textList = (rows, render) => Array.isArray(rows)
  ? rows.length ? `<ul class="v3-list">${rows.map(row => `<li>${render(row)}</li>`).join('')}</ul>` : empty('暂无记录')
  : empty('未读取');

function renderMarkdown(value) {
  const lines = esc(value).split(/\r?\n/);
  const inline = text => text.replace(/(\x60[^\x60]+\x60|\*\*[^*]+\*\*)/g, token => token[0] === '\x60'
    ? '<code>' + token.slice(1, -1) + '</code>' : '<strong>' + token.slice(2, -2) + '</strong>');
  const cells = line => line.trim().replace(/^\||\|$/g, '').split('|').map(cell => inline(cell.trim()));
  const list = /^\s*(?:[-*+]|\d+\.)\s+(.+)$/;
  const output = [];
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const heading = /^(#{1,6})\s+(.+)$/.exec(line);
    if (heading) {
      const level = Math.min(6, heading[1].length + 2);
      output.push('<h' + level + '>' + inline(heading[2]) + '</h' + level + '>');
    } else if (line.includes('|') && /^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(lines[i + 1] || '')) {
      const header = cells(line).map(cell => '<th>' + cell + '</th>').join('');
      const rows = [];
      i++;
      while (lines[i + 1]?.includes('|')) rows.push('<tr>' + cells(lines[++i]).map(cell => '<td>' + cell + '</td>').join('') + '</tr>');
      output.push('<div class="v3-table-wrap"><table><thead><tr>' + header + '</tr></thead><tbody>' + rows.join('') + '</tbody></table></div>');
    } else if (list.test(line)) {
      const items = [list.exec(line)[1]];
      const ordered = /^\s*\d/.test(line);
      while (list.test(lines[i + 1] || '') && /^\s*\d/.test(lines[i + 1]) === ordered) items.push(list.exec(lines[++i])[1]);
      const tag = ordered ? 'ol' : 'ul';
      output.push('<' + tag + ' class="v3-list">' + items.map(item => '<li>' + inline(item) + '</li>').join('') + '</' + tag + '>');
    } else if (line.trim()) output.push('<p>' + inline(line) + '</p>');
  }
  return output.join('');
}

const symbolChips = rows => (rows || []).filter(row => validSymbol(row.symbol)).map(row =>
  '<button type="button" data-symbol="' + esc(row.symbol) + '">' + known(row.name || row.symbol) + '</button>').join('');

function renderMemory(data) {
  return `<h3>L1 工作记忆</h3><h4>最近活跃标的</h4>
    <div class="v3-chips">${symbolChips(data.working_memory?.active_symbols) || empty('暂无活跃标的')}</div>
    <h4>最近委托引用</h4>${textList(data.working_memory?.recent_order_refs, row =>
      `<code>${known(row.order_id)}</code> · ${known(row.name || row.symbol)}`)}
    <h3>账户偏好</h3>${textList(data.preferences, row => `${known(row.key)} · ${known(row.value)}`)}
    <h3>交易纪律</h3>${textList(data.discipline, row => known(row.value))}
    <h3>角色摘要</h3>${textList(data.roles, row => `<strong>${known(ROLES[row.role_key] || row.role_key)}</strong>
      <p>${known(row.summary?.summary, row.status === 'NOT_CREATED' ? '主会话尚未建立' : '暂无摘要')}</p>`)}
    <h3>显式笔记</h3>${textList(data.knowledge_notes, row => known(row.text))}
    <h3>工作区留痕</h3>${['memory', 'symbols', 'strategies', 'factors'].map(section =>
      `<details><summary>workspace/${section}</summary>${textList(data.workspace_files?.[section],
        row => `<code>${known(row.path)}</code> <small>${timestamp(row.modified_at)}</small>`)}</details>`).join('')}`;
}

function renderCards(data, symbol) {
  if (!Array.isArray(data.items)) return empty('执行卡列表未读取');
  const cards = data.items.filter(card => !symbol || card.symbol === symbol);
  return cards.length ? cards.map(card => {
    const zone = card.trigger_zone;
    const zoneText = Array.isArray(zone) ? zone.map(value => known(value)).join(' – ')
      : zone && typeof zone === 'object' ? `${known(zone.low)} – ${known(zone.high)}` : known(zone);
    return `<article class="v3-subcard"><div class="v3-row"><strong>${known(card.name)} ${known(card.symbol)}</strong>
      <span class="v3-tag">${known(card.direction)}</span></div>
      <p class="v3-copy">${known(card.rationale)}</p>
      <dl class="v3-facts"><dt>关注买区</dt><dd>${zoneText}</dd><dt>触发价</dt><dd>${currency(card.trigger_price)}</dd>
      <dt>止损</dt><dd>${currency(card.stop_loss_price)}</dd><dt>移动止盈回撤</dt><dd>${percent(card.trailing_take_profit_pct)}</dd>
      <dt>来源</dt><dd>${known(card.source)} · ${timestamp(card.observed_at)}</dd></dl>
      <h4>反证</h4>${textList(card.counter_evidence, known)}<h4>失效条件</h4>${textList(card.invalidation_conditions, known)}
      ${validSymbol(card.symbol) ? `<a class="v3-button" href="${SB}/execution-cards/${encodeURIComponent(card.symbol)}/html" target="_blank" rel="noopener noreferrer">新窗口预览 HTML ↗</a>` : ''}</article>`;
  }).join('') : empty(symbol ? '该标的暂无归档执行卡' : '暂无归档执行卡');
}

function renderTeam(result) {
  const runs = result?.runs || result?.run?.stocks || (result?.run ? [result.run] : [result]);
  return runs.filter(run => run && (result.runs || run.role_results || run.roles || run.stages || run.role_errors)).map(run => {
    const entries = Array.isArray(run.roles) ? run.roles : Array.isArray(run.stages) ? run.stages : [];
    const roles = run.role_results || Object.fromEntries(entries.filter(row => row.role_id && !row.error &&
      !['FAILED', 'SKIPPED', 'QUEUED', 'RUNNING', 'CANCELLED'].includes(row.status)).map(row => [row.role_id, row]));
    const errors = run.role_errors || Object.fromEntries(entries.filter(row => row.role_id && (row.error || row.status === 'FAILED'))
      .map(row => [row.role_id, row.error || row.status]));
    const reviewer = roles.counter_reviewer;
    const counters = run.counter_evidence || run.decision?.counter_evidence || reviewer?.counter_evidence || reviewer?.counter_items || reviewer?.content;
    const symbol = run.symbol || result.symbol;
    const report = `<h3>两阶段联席 · ${known(symbol, '组合研判')}</h3>
      <p>阶段一 · 证据与分析　　阶段二 · 反证与裁决</p>
      ${pipelineSteps(run.status || 'COMPLETED', run.stage, roles, errors)}
      <details><summary>反证要点</summary>${Array.isArray(counters) ? textList(counters, row =>
        known(typeof row === 'object' && row ? row.summary || row.reason || row.text : row))
        : counters ? renderMarkdown(counters) : empty('暂无反证记录')}</details>
      ${entries.filter(row => row.content).map(row =>
        `<details><summary>${known(row.label, '角色分析')}</summary>${renderMarkdown(row.content)}</details>`).join('')}`;
    const reportDocument = '<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>联席投研报告</title><meta http-equiv="Content-Security-Policy" content="default-src \'none\'"><body>' + report + '</body></html>';
    const reportUrl = 'data:text/html;charset=utf-8,' + encodeURIComponent(reportDocument.toWellFormed());
    return `<section class="v3-subcard">${report}
      <a href="${esc(reportUrl)}" download="联席投研报告.html">下载离线 HTML 报告</a></section>`;
  }).join('');
}

function resultSymbol(result) {
  const rows = result?.runs || result?.run?.stocks || result?.per_symbol_results || [result?.run || result];
  const symbols = [...new Set(rows.map(row => row?.symbol).filter(validSymbol))];
  return symbols.length === 1 ? symbols[0] : undefined;
}

function renderReply(result) {
  if (!result) return '';
  const items = result.per_symbol_results || result.watchlist_reference || result.screening_candidates ||
    result.items || (result.kind === 'TEAM' ? result.runs : null);
  return `${result.kind && result.kind !== 'SINGLE' && result.kind !== 'STATUS' ? `<span class="v3-tag">${known(result.kind)}</span>` : ''}
    ${items?.length && Array.isArray(items) ? `<ul class="v3-list">${items.map(item =>
      `<li>${validSymbol(item.symbol) ? `<button type="button" data-symbol="${esc(item.symbol)}">${esc(item.symbol)}</button> ` : ''}
      ${known(item.name || item.symbol_name, '')} ${known(item.summary || item.reason || item.status || item.action, '')}</li>`).join('')}</ul>` : ''}`;
}

export function mountWorkspace(host, context) {
  host.className = 'v3-view v3-workspace';
  host.innerHTML = `<style>
    .v3-workspace .overlay-cost { stroke: var(--v3-warn); }
    .v3-workspace .overlay-pending { stroke: var(--v3-accent); }
    .v3-workspace .overlay-last { stroke: var(--v3-muted); stroke-dasharray: 4 4; }
    .v3-workspace .overlay-label { fill: var(--v3-ink); }
    .v3-workspace .overlay-fill-buy { fill: var(--v3-red); }
    .v3-workspace .overlay-fill-sell { fill: var(--v3-green); }
    </style><div class="v3-page-head"><h1>工作台</h1><span data-workspace-day></span></div>
    <div class="v3-workspace-grid">
    <section class="v3-panel v3-thread-panel"><div class="v3-panel-head"><h2>会话</h2></div>
      <div class="v3-thread-body" data-threads></div>
      <form data-new-thread><label>新建会话<input name="title" required maxlength="80" placeholder="会话名称"></label>
      <button class="v3-primary" type="submit">＋ 新建</button></form><p role="status" data-thread-status></p><div class="v3-panel-body" data-loaded-context></div>
    </section>
    <section class="v3-panel v3-conversation"><div class="v3-panel-head"><h2 data-thread-title>投研对话</h2></div>
      <div class="v3-messages" data-messages aria-live="polite"></div>
      <div class="v3-composer"><div class="v3-chips" data-context-chip></div><div class="v3-chips">${COMMANDS.map(command =>
        `<button type="button" data-chip="${esc(command)}">${esc(command)}</button>`).join('')}</div>
        <form data-chat><label class="v3-sr-only" for="v3-chat-message">投研指令</label>
        <textarea id="v3-chat-message" name="message" required maxlength="2000" rows="2" placeholder="输入股票、账户或投研问题"></textarea>
        <div class="v3-row"><p role="status" data-chat-status></p><button class="v3-primary" type="submit">发送 ↑</button></div></form></div>
    </section>
    <section class="v3-panel v3-board"><div class="v3-panel-head"><h2>研究画板</h2><b data-board-symbol></b><button type="button" data-pin-board aria-pressed="false">固定画板</button></div>
      <div class="v3-subtabs" aria-label="画板标签" data-tabs>${Object.entries(TABS).map(([key, label]) =>
        `<button type="button" data-tab="${key}">${esc(label)}</button>`).join('')}</div>
      <form class="v3-symbol-search" data-search><input name="query" required maxlength="128" aria-label="搜索证券" placeholder="证券名称或代码">
      <button type="submit">搜索</button></form><div data-search-results></div><div role="status" data-search-status></div>
      <div class="v3-board-body" data-board></div>
    </section></div>`;
  const threadsHost = host.querySelector('[data-threads]');
  const threadStatus = host.querySelector('[data-thread-status]');
  const title = host.querySelector('[data-thread-title]');
  const messages = host.querySelector('[data-messages]');
  const chatStatus = host.querySelector('[data-chat-status]');
  const chatForm = host.querySelector('[data-chat]');
  const input = chatForm.querySelector('textarea');
  const board = host.querySelector('[data-board]');
  const professionalChart = typeof document !== 'undefined' && typeof document.createElementNS === 'function' &&
    typeof board.getBoundingClientRect === 'function';
  if (professionalChart) attachMarketChartInteractions(board);
  const searchResults = host.querySelector('[data-search-results]');
  const searchStatus = host.querySelector('[data-search-status]');
  let threads = [];
  let selected = null;
  let selectionVersion = 0;
  const unsent = new Map();
  let history = null;
  let tab = 'chart';
  let interval = '1d';
  const focus = context.consumeFocus?.();
  let symbol = validSymbol(focus?.symbol) ? focus.symbol : '';
  let pinned = false;
  let contextSymbol = symbol;
  let memory;
  let memoryVersion = 0;
  let initialized = Boolean(symbol);
  if (focus?.prompt) input.value = focus.prompt;
  let boardVersion = 0;
  let searchVersion = 0;
  let historyVersion = 0;
  let threadVersion = 0;
  let busy = false;
  let account;
  let accountId;

  function paintContext() {
    const working = memory?.working_memory;
    const count = rows => Array.isArray(rows) ? rows.length : '未知';
    host.querySelector('[data-context-chip]').innerHTML = contextSymbol
      ? `<button type="button" class="v3-ctx-chip" data-clear-context aria-label="移除当前上下文">当前上下文: ${esc(contextSymbol)} ×</button>` : '';
    host.querySelector('[data-loaded-context]').innerHTML = `<section class="v3-subcard"><h3>本轮已载入上下文</h3>
      <p>当前焦点标的 · ${known(contextSymbol, '尚未选定')}</p>
      <div class="v3-chips">${symbolChips(working?.active_symbols)}</div>
      <p>偏好 ${count(memory?.preferences)} · 纪律 ${count(memory?.discipline)} · 笔记 ${count(memory?.knowledge_notes)}</p>
      <span class="v3-tag">${working ? '上下文已装配' : '上下文未读取'}</span></section>`;
  }

  function selectSymbol(value, automatic = false) {
    if (!validSymbol(value) || (automatic && pinned)) return;
    if (!automatic) {
      selectionVersion++;
      searchVersion++;
      searchStatus.textContent = '';
    }
    initialized = true;
    symbol = contextSymbol = value;
    if (tab !== 'cards' || automatic) tab = 'chart';
    paintContext();
    void loadBoard();
  }

  async function searchSymbols(keyword) {
    const version = ++searchVersion;
    searchStatus.textContent = '搜索中…';
    try {
      const data = await write(SB + '/symbols/resolve', { keyword, limit: 8 });
      if (version !== searchVersion) return;
      if (!Array.isArray(data?.candidates)) throw new Error('证券搜索结果未读取');
      const items = data.candidates.filter(row => validSymbol(row.symbol));
      if (items.length === 1) selectSymbol(items[0].symbol);
      searchResults.innerHTML = items.map(row => `<button type="button" data-symbol="${esc(row.symbol)}">${known(row.name)} ${esc(row.symbol)}</button>`).join('');
      searchStatus.textContent = items.length ? '' : '未找到证券';
    } catch (error) {
      if (version === searchVersion) searchStatus.textContent = errorText(error);
    }
  }

  async function loadMemory(sandbox) {
    const version = ++memoryVersion;
    try {
      const data = await read(SB + '/memory/workspace');
      if (version !== memoryVersion) return;
      memory = data;
    } catch (error) {
      if (version !== memoryVersion) return;
      memory = null;
      threadStatus.textContent = errorText(error);
    }
    if (version !== memoryVersion) return;
    if (!initialized) {
      const candidate = [memory?.working_memory?.focused_symbol, sandbox?.positions?.[0]?.symbol,
        sandbox?.multi_agent?.watchlist_items?.[0]?.symbol].find(validSymbol);
      if (candidate) selectSymbol(candidate, true);
    }
    paintContext();
    if (tab === 'memory') void loadBoard();
  }

  function writable() {
    const row = threads.find(item => item.thread_id === selected);
    return Boolean(row && history?.thread?.thread_id === selected && !row.read_only && !history.thread.read_only);
  }
  function paintThreads() {
    const rowButton = (row, label) => `<button type="button" class="v3-thread" data-thread="${esc(row?.thread_id)}"
      aria-pressed="${Boolean(row && selected === row.thread_id)}"${row ? '' : ' disabled title="后端主会话尚未建立"'}>${esc(label)}</button>`;
    const users = threads.filter(row => !row.thread_id.startsWith('role:'));
    threadsHost.innerHTML = `<h3>常驻角色</h3>${Object.entries(ROLES).map(([role, label]) =>
      rowButton(threads.find(row => row.thread_id.startsWith('role:') && row.thread_id.endsWith(':' + role)), label)).join('')}
      <h3>用户会话</h3>${users.length ? users.map(row => rowButton(row, row.title || row.thread_id)).join('') : empty('暂无新建会话')}`;
    input.disabled = busy || !writable();
    chatForm.querySelector('button').disabled = input.disabled;
    title.textContent = threads.find(row => row.thread_id === selected)?.title || '投研对话';
  }

  function paintHistory() {
    if (!history) {
      messages.innerHTML = empty(selected ? '读取会话…' : '请选择常驻角色或新建会话');
      return;
    }
    const list = history.items || [];
    const drafts = (history.thread?.pending_confirmations || []).filter(row => row.status === 'draft' && !row.continuation_card);
    const latest = [...list].reverse().find(row => row.sender_type === 'AGENT')?.evidence?.sandbox_chat_result;
    const confirmation = latest?.confirmation;
    messages.innerHTML = (list.length ? list.map(row => `<article class="v3-message ${row.sender_type === 'USER' ? 'v3-user' : ''}">
      <div class="v3-row"><strong>${known(row.sender_name, row.sender_type === 'USER' ? '你' : '投研助手')}</strong>
      <small>${timestamp(row.created_at)}</small></div><div class="v3-md">${renderMarkdown(row.content)}</div>
      ${renderReply(row.evidence?.sandbox_chat_result)}${renderTeam(row.evidence?.sandbox_chat_result || row.evidence)}</article>`).join('') : empty('本会话暂无消息')) +
      drafts.map((row, index) => `<article class="v3-subcard"><strong>待确认模拟委托</strong>
        <p>${known(row.symbol)} · ${row.side === 'BUY' ? '买入' : row.side === 'SELL' ? '卖出' : '方向未知'}</p>
        <form data-order-draft="${index}"><div class="v3-grid v3-two">
        <label>股数<input name="quantity" type="number" min="1" step="1" required value="${esc(row.quantity)}"></label>
        <label>限价<input name="limit_price" type="number" min="0.001" step="any" required value="${esc(row.limit_price)}"></label></div>
        <button class="v3-primary" type="submit">确认模拟委托</button>
        <button type="button" data-dismiss-draft="${index}">取消草稿</button></form></article>`).join('') +
      (latest?.kind === 'CANDIDATE_CONFIRM' && confirmation?.message ? `<form class="v3-subcard" data-candidates>
         <strong>确认证券</strong>${(latest.candidates || []).filter(row => validSymbol(row.symbol)).map(row =>
           `<label class="v3-check"><input type="${latest.selection_mode === 'single' ? 'radio' : 'checkbox'}" name="candidate" value="${esc(row.symbol)}">
            ${known(row.query, '')} ${known(row.name)} · ${known(row.symbol)}</label>`).join('')}
         <button class="v3-primary" type="submit">确认所选证券</button></form>` : '') +
      (confirmation?.confirmation_text || (latest?.kind === 'ACTION_CONFIRM' &&
        ['scheduled_task_confirm', 'clear_watchlist', 'adjust_cash', 'corporate_action', 'sandbox_reset', 'cancel_orders'].includes(latest.action))
        ? '<button type="button" data-confirm-message>确认当前操作</button>' : '');
    messages.scrollTop = messages.scrollHeight;
  }

  async function openThread(id, followSymbol = false) {
    const version = ++historyVersion;
    const initialSelection = selectionVersion;
    if (selected && selected !== id) {
      unsent.set(selected, input.value);
      input.value = unsent.get(id) || '';
      contextSymbol = '';
      paintContext();
    }
    selected = id;
    history = null;
    paintThreads();
    paintHistory();
    if (!id) return;
    try {
      const data = await threadRequest('open', { thread_id: id, limit: 80 });
      if (version === historyVersion) {
        if (data?.thread?.thread_id !== id || !Array.isArray(data.items)) throw new Error('会话响应未确认');
        history = data;
        paintThreads();
        paintHistory();
        if (followSymbol && initialSelection === selectionVersion) selectSymbol([data.thread.instrument_id, ...[...data.items].reverse().map(row =>
          resultSymbol(row.evidence?.sandbox_chat_result || row.evidence))].find(validSymbol), true);
      }
    } catch (error) {
      if (version === historyVersion) messages.innerHTML = empty(errorText(error));
    }
  }

  async function listThreads() {
    const version = ++threadVersion;
    try {
      const data = await threadRequest('list', { include_roles: true });
      if (threadVersion !== version) return;
      if (!Array.isArray(data?.items)) throw new Error('会话列表未读取');
      threads = data.items;
      paintThreads();
      if (!selected || !threads.some(row => row.thread_id === selected)) {
        const assistant = threads.find(row => row.thread_id.startsWith('role:') && row.thread_id.endsWith(':assistant'));
        await openThread(assistant?.thread_id ?? threads[0]?.thread_id ?? null);
      }
    } catch (error) {
      if (threadVersion === version) threadStatus.textContent = errorText(error);
    }
  }

  async function chatAction(control, request) {
    if (busy || !writable()) return;
    const initialSelection = selectionVersion;
    const id = selected;
    return action(control, chatStatus, async () => {
      busy = true;
      paintThreads();
      try {
        const result = await request(id);
        if (!result || typeof result !== 'object') throw new Error('未收到后端回执');
        if (selected === id) {
          await openThread(id);
          if (selected === id && initialSelection === selectionVersion) selectSymbol(resultSymbol(result), true);
          if (selected === id && symbol && symbol === resultSymbol(result) && (pinned || initialSelection !== selectionVersion)) void loadBoard();
        }
        if (account) void loadMemory(context.state?.local_sandbox);
        void context.refreshAccount().catch(() => {});
        return result.status === 'REJECTED' || result.ok === false
          ? result.summary || result.error_code || result.status || '操作失败' : '';
      } finally {
        busy = false;
        paintThreads();
      }
    });
  }

  async function loadBoard() {
    const version = ++boardVersion;
    const chosen = symbol;
    const period = interval;
    host.querySelector('[data-board-symbol]').textContent = chosen;
    for (const button of host.querySelectorAll('[data-tab]')) button.setAttribute('aria-pressed', String(button.dataset.tab === tab));
    if (tab === 'holdings') {
      const sandbox = context.state?.local_sandbox;
      const link = row => validSymbol(row.symbol) ? `<button type="button" data-symbol="${esc(row.symbol)}">
        ${known(row.name, '')} ${known(row.symbol)}</button>` : known(row.symbol);
      board.innerHTML = `<h3>持仓</h3>${textList(sandbox?.positions, row =>
        `${link(row)} <span class="${tone(row.unrealized_pnl_pct)}">${percent(row.unrealized_pnl_pct)}</span>`)}
        <h3>自选</h3>${textList(sandbox?.multi_agent?.watchlist_items, link)}`;
      return;
    }
    if (tab === 'chart' && !chosen) {
      const sandbox = context.state?.local_sandbox;
      board.innerHTML = empty('请从持仓/自选点选或在下方搜索证券') +
        `<div class="v3-chips">${symbolChips([...(sandbox?.positions || []), ...(sandbox?.multi_agent?.watchlist_items || [])])}</div>`;
      return;
    }
    const intervals = tab === 'chart' ? `<div class="v3-chart-switch">${['1d', '1m'].map(value =>
      `<button type="button" data-interval="${value}" aria-pressed="${value === period}">${value === '1d' ? '日 K' : '分时'}</button>`).join('')}</div>` : '';
    board.innerHTML = intervals + empty('读取中…');
    try {
      let result;
      if (tab === 'chart') {
        const [data, archived] = await Promise.all([
          read(query('/api/market-data', { symbol: chosen, interval: period, limit: period === '1m' ? 240 : 60 })),
          read(SB + '/execution-cards').catch(error => ({ error: errorText(error) })),
        ]);
        const quote = data?.quote;
        if (data?.symbol !== chosen || data.interval !== period || !Array.isArray(data.bars)) throw new Error('行情响应与标的不一致');
        const source = data.data?.provider || data.bars.at(-1)?.source;
        const price = value => finite(value) ? currency(Number(value).toFixed(2)) : '—';
        const change = quote?.change_pct;
        const changeText = finite(change) ? `${Number(change) > 0 ? '+' : ''}${Number(change).toFixed(2)}%` : '—';
        const overlays = chartOverlays(context.state?.local_sandbox, chosen, data.bars);
        const options = {
          interactive: true, axisLabel: row => String(row.time || '').replace('T', ' ').slice(0, 16),
          validBar: row => Boolean(row.time) && ['open', 'high', 'low', 'close'].every(key => marketBarNumber(row[key], true) !== null),
        };
        const chart = !professionalChart ? chartSvg(data.bars, period)
          : period === '1m' ? renderTimeshareChart(data.bars, overlays, { ...options, prevClose: quote?.previous_close })
            : renderMarketChart(data.bars, overlays, options);
        const card = archived.items?.find(row => row.symbol === chosen &&
          (finite(row.trigger_price) || finite(row.stop_loss_price) || row.trigger_zone));
        result = `<div class="v3-quote"><strong>${price(quote?.last)}</strong><span class="${tone(change)}">${changeText}</span></div>
          ${chart}${archived.error ? empty(archived.error) : priceLevels(card, quote?.last)}<dl class="v3-facts"><dt>昨收</dt><dd>${price(quote?.previous_close)}</dd>
          <dt>最高 / 最低</dt><dd>${price(quote?.high)} / ${price(quote?.low)}</dd><dt>行情来源</dt><dd>${known(source)}</dd>
          <dt>行情时间</dt><dd>${timestamp(quote?.as_of)}</dd><dt>时效</dt><dd>${known(freshnessLabels[data.freshness?.freshness_status], '时效未知')}</dd></dl>`;
      } else if (tab === 'cards') {
        result = renderCards(await read(SB + '/execution-cards'), chosen);
      } else {
        result = memory ? renderMemory(memory) : empty('工作区记忆未读取');
      }
      if (version === boardVersion) board.innerHTML = intervals + result;
    } catch (error) {
      if (version === boardVersion) board.innerHTML = intervals + empty(errorText(error));
    }
  }

  host.addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    const data = button.dataset;
    if (data.thread && !busy) void openThread(data.thread, true);
    if (data.pinBoard !== undefined && symbol) {
      pinned = !pinned;
      button.setAttribute('aria-pressed', String(pinned));
      button.textContent = pinned ? '解除固定' : '固定画板';
    }
    if (data.clearContext !== undefined) { selectionVersion++; contextSymbol = ''; paintContext(); }
    if (data.tab) { tab = data.tab; void loadBoard(); }
    if (data.interval) { interval = data.interval; void loadBoard(); }
    if (validSymbol(data.symbol)) {
      searchResults.innerHTML = '';
      selectSymbol(data.symbol);
    }
    if (data.chip && writable() && !busy) { input.value = data.chip; input.focus(); }
    if (data.dismissDraft !== undefined) {
      const draft = history?.thread?.pending_confirmations?.filter(row => row.status === 'draft' && !row.continuation_card)[data.dismissDraft];
      if (draft) void chatAction(button, id => dispatch(id, '取消待确认委托', {
        source_card_key: draft.card_key || draft.id, card_decision: 'dismiss_order', implicit_confirmation: true,
      }));
    }
    if (data.confirmMessage !== undefined) {
      const latest = [...(history?.items || [])].reverse().find(row => row.sender_type === 'AGENT')?.evidence?.sandbox_chat_result;
      const confirmation = latest?.confirmation?.confirmation_text;
      if (confirmation) void chatAction(button, id => dispatch(id, confirmation));
      else if (latest?.command_key) {
        const message = { clear_watchlist: '确认清空自选', cancel_orders: '确认撤销所列挂单' }[latest.action] || '确认执行';
        void chatAction(button, id => dispatch(id, message, {
          implicit_confirmation: true, source_card_key: latest.command_key,
          ...(latest.action === 'clear_watchlist' ? {} : { card_decision: latest.action }),
        }));
      }
    }
  });

  host.addEventListener('submit', event => {
    const form = event.target;
    event.preventDefault();
    const fields = formData(form);
    const button = event.submitter;
    if (form === chatForm) {
      const message = String(fields.get('message')).trim();
      if (message) void chatAction(button, async id => {
        const result = await dispatch(id, message, contextSymbol ? { symbol: contextSymbol } : {});
        if (selected === id && input.value.trim() === message) input.value = '';
        return result;
      });
    } else if (form.matches('[data-new-thread]')) {
      void action(button, threadStatus, async () => {
        const result = await threadRequest('create', { title: String(fields.get('title')).trim() });
        if (!result?.thread?.thread_id) throw new Error('会话创建未确认');
        form.reset();
        await listThreads();
        await openThread(result.thread.thread_id);
      });
    } else if (form.matches('[data-search]')) {
      void searchSymbols(String(fields.get('query')).trim());
    } else if (form.matches('[data-order-draft]')) {
      const draft = history?.thread?.pending_confirmations?.filter(row => row.status === 'draft' && !row.continuation_card)[form.dataset.orderDraft];
      if (draft) void chatAction(button, async id => {
        const body = {
          symbol: draft.symbol, side: draft.side, quantity: Number(fields.get('quantity')),
          limit_price: fields.get('limit_price'), execution_mode: 'IMMEDIATE_OR_PENDING',
          thread_id: id, chat_command_key: draft.card_key || draft.id,
        };
        const intent = 'v3-thread-order';
        const receipt = await submitLocalSandboxOrder({ ...body, command_key: retryCommandKey(intent, body) });
        if (receipt?.thread_id !== id || receipt?.chat_command_key !== body.chat_command_key) throw new Error('委托回执未核对');
        completeCommandIntent(intent, body);
        return receipt;
      });
    } else if (form.matches('[data-candidates]')) {
      const latest = [...(history?.items || [])].reverse().find(row => row.sender_type === 'AGENT')?.evidence?.sandbox_chat_result;
      const selectedSymbols = fields.getAll('candidate').filter(validSymbol);
      if (!selectedSymbols.length) { chatStatus.textContent = '请先选择证券'; return; }
      if (latest?.confirmation?.message) {
        const { message, ...followup } = latest.confirmation;
        void chatAction(button, id => dispatch(id, message, { ...followup, selected_symbols: selectedSymbols }));
      }
    }
  });

  paintThreads();
  paintHistory();
  paintContext();
  void loadBoard();
  context.subscribeState(state => {
    const sandbox = state?.local_sandbox;
    if (!sandbox) return;
    host.querySelector('[data-workspace-day]').textContent = sandbox.sandbox_day || '';
    const accountChanged = Boolean(accountId && sandbox.account_id && accountId !== sandbox.account_id);
    if (sandbox.account_id) accountId = sandbox.account_id;
    if (accountChanged) {
      memory = null;
      searchVersion++;
      searchResults.innerHTML = '';
      searchStatus.textContent = '';
      symbol = contextSymbol = '';
      pinned = initialized = false;
      const pin = host.querySelector('[data-pin-board]');
      pin.setAttribute('aria-pressed', 'false');
      pin.textContent = '固定画板';
      paintContext();
      void loadBoard();
    }
    const nextAccount = sandbox.enabled ? sandbox.account_id : null;
    if (nextAccount !== account || accountChanged) {
      account = nextAccount;
      void loadMemory(sandbox);
      threads = [];
      threadStatus.textContent = account ? '' : '请先启用模拟沙盒';
      void openThread(null);
      unsent.clear();
      if (accountChanged || !account) input.value = '';
      if (account) void listThreads();
      else threadVersion++;
    }
    if (tab === 'holdings' || (tab === 'chart' && !symbol)) void loadBoard();
  });
  return () => { boardVersion++; searchVersion++; historyVersion++; threadVersion++; memoryVersion++; };
}
