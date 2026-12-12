import { dispatchSandboxChat, newCommandKey, submitLocalSandboxOrder } from '../api.js';
import { retryCommandKey, completeCommandIntent } from '../terminal/command.js';
import {
  SB, WB, read, empty, errorText, money, write, action, formData, table, esc, known, currency, tone, percent,
  timestamp, finite, validSymbol,
} from './app_shell.js';

const sideLabel = side => ({ BUY: '买入', SELL: '卖出', WATCH: '观察' }[side] || '—');
const orderState = { PENDING: '待成交', PARTIAL_FILLED: '部分成交', FILLED: '已成交', CANCELLED: '已撤单', PARTIAL_CANCELLED: '部分成交后撤单', EXPIRED: '已到期', REJECTED: '已拒绝' };
const stateText = row => known(orderState[row.display_state || row.state] || row.display_state || row.state);
const pending = row => ['PENDING', 'PARTIAL_FILLED'].includes(row.display_state || row.state);
const ratio = (value, base) => finite(value) && finite(base) && Number(base) > 0 ? (100 * value / base).toFixed(2) : null;
const security = (row, names) => `<strong>${known(row.name || names.get(row.symbol))}</strong> <code>${known(row.symbol)}</code>`;
const research = (row, label) => validSymbol(row.symbol)
  ? `<button type="button" data-research="${esc(row.symbol)}">${label}</button>` : label;

function curveRows(days) {
  const rows = Array.isArray(days) ? days : Object.entries(days || {}).map(([day, row]) => ({ ...row, day }));
  return rows.filter(row => row && /^\d{4}-\d{2}-\d{2}$/.test(row.day) && finite(row.nav))
    .slice().sort((a, b) => a.day.localeCompare(b.day));
}

function chart(rows, asset, message) {
  const points = rows.filter(row => !asset || finite(row.equity));
  const values = points.map(row => Number(asset ? row.equity : row.nav));
  const base = asset ? values[0] : 1;
  const min = Math.min(base ?? 0, ...values);
  const max = Math.max(base ?? 0, ...values);
  const pad = (max - min) * .12 || Math.abs(min) * .005 || .005;
  const y = value => (152 - 136 * (value - min + pad) / (max - min + 2 * pad)).toFixed(2);
  const step = 490 / Math.max(1, points.length - 1);
  const x = i => points.length === 1 ? 305 : 60 + step * i;
  const path = values.map((v, i) => `${i ? 'L' : 'M'}${x(i)} ${y(v)}`).join(' ');
  const hits = points.map((row, i) => {
    const left = i ? x(i) - step / 2 : 60;
    const right = i === points.length - 1 ? 550 : x(i) + step / 2;
    const detail = `${known(row.day)} · 单位净值 ${known(row.nav)} · 总资产 ${currency(row.equity)} · 区间收益 ${percent(ratio(row.nav - rows[0].nav, rows[0].nav))}`;
    return `<g class="v3-nav-hit" tabindex="0" role="button" data-day-point="${esc(row.day)}" data-detail="${detail}" aria-label="${detail}">
      <path d="M${x(i)} 12V152 M60 ${y(values[i])}H550"/><circle cx="${x(i)}" cy="${y(values[i])}" r="4"/>
      <rect x="${left}" y="10" width="${right-left}" height="146" fill="transparent"/></g>`;
  }).join('');
  const fmt = value => asset ? money(value.toFixed(0)) : value.toFixed(3);
  const grid = [max + pad, (max + min) / 2, min - pad].map(v =>
    `<path class="v3-chart-grid" d="M60 ${y(v)}H550"/><text x="54" y="${+y(v)+4}" text-anchor="end">${fmt(v)}</text>`).join('');
  return `<svg class="v3-nav-chart" viewBox="0 0 565 180" aria-label="${asset ? '总资产' : '单位净值'}按交易日走势">
    <defs><linearGradient id="v3-nav-fill" x2="0" y2="1" gradientUnits="objectBoundingBox"><stop stop-color="var(--v3-accent)" stop-opacity=".28"/><stop offset="1" stop-color="var(--v3-accent)" stop-opacity=".02"/></linearGradient></defs>
    ${points.length ? grid : ''}${asset ? '' : `<path class="v3-baseline" d="M60 ${y(1)}H550"/><text x="548" y="${+y(1)-4}" text-anchor="end">1.000 基准</text>`}
    ${points.length > 1 ? `<path d="${path} L550 152 H60 Z" fill="url(#v3-nav-fill)"/><path class="v3-chart-line" fill="none" d="${path}"/>` : ''}
    ${points.length ? `<circle class="v3-chart-last" cx="${x(points.length-1)}" cy="${y(values.at(-1))}" r="4"/><text x="60" y="174">${known(points[0].day)}</text>` : ''}
    ${points.length > 1 ? `<text x="550" y="174" text-anchor="end">${known(points.at(-1).day)}</text>` : ''}${hits}</svg>
    <p class="v3-chart-note" data-chart-note>${esc(message || (points.length === 1 ? '当前已有 1 个交易日记录，持续运行后自动绘制连续净值曲线' : points.length ? '悬停查看当日读数，点击日期筛选事件' : '暂无可绘制的交易日记录'))}</p>`;
}

export function mountPortfolio(host, context) {
  host.className = 'v3-view v3-portfolio';
  host.innerHTML = `<div class="v3-page-head"><h1>模拟盘总览</h1><div data-portfolio-controls class="v3-actions"></div></div>
    <div class="v3-kpis" data-kpis></div>
    <div class="v3-hero-grid"><section class="v3-panel"><div class="v3-panel-head"><h2>日净值曲线</h2>
      <div class="v3-subtabs" aria-label="曲线指标"><button data-metric="nav">单位净值</button><button data-metric="equity">总资产</button></div></div><div data-chart></div></section>
      <section class="v3-panel"><div class="v3-panel-head"><h2>实时 AI 决策与交易事件流</h2><button data-clear-day hidden></button></div>
      <div class="v3-feed" data-feed></div></section></div>
    <section class="v3-panel"><div class="v3-panel-head"><div class="v3-subtabs" aria-label="模拟账本">
      <button data-ledger="positions">持仓雷达明细</button><button data-ledger="orders">挂单与委托</button><button data-ledger="fills">近期成交记录</button>
      </div><button type="button" data-ticket-toggle aria-expanded="false" aria-controls="v3-ticket">快速模拟下单</button></div>
      <div class="v3-panel-body" data-book></div></section>
    <section id="v3-ticket" class="v3-panel" data-ticket hidden><div class="v3-panel-head"><h2>快速模拟下单</h2><button type="button" data-ticket-toggle aria-expanded="false" aria-controls="v3-ticket">收起</button></div>
        <div class="v3-panel-body"><form data-order>
          <label>证券<input name="query" required maxlength="128" placeholder="证券名称或代码"></label>
          <div class="v3-grid v3-two"><label>方向<select name="side"><option value="BUY">买入</option><option value="SELL">卖出</option></select></label>
          <label>股数<input name="quantity" type="number" min="1" step="1" required placeholder="100"></label></div>
          <label>限价（元）<input name="limit" type="number" min="0.001" step="any" placeholder="留空由后端静默取参考价"></label>
          <div data-order-matches></div><button type="submit" class="v3-primary">预检模拟委托</button>
        </form><div data-order-preview></div></div></section>
    <p class="v3-inline-status" role="status" data-status></p>`;
  const controls = host.querySelector('[data-portfolio-controls]');
  const status = host.querySelector('[data-status]');
  const form = host.querySelector('[data-order]');
  const preview = host.querySelector('[data-order-preview]');
  const matches = host.querySelector('[data-order-matches]');
  let ticket = null;
  let account;
  let submitting = false;

  function invalidate() {
    ticket = null;
    preview.innerHTML = '';
  }

  let tab = 'positions';
  let pendingOnly = false;
  let metric = 'nav';
  let day = '';
  let cards = null;
  let history = null;
  let totalFills = null;
  let navMessage = '';
  let generation = 0;
  let snapshot;
  const names = new Map();

  function kpis(sb, rows) {
    const fills = sb?.fills;
    const count = fills?.length;
    const today = sb?.sandbox_day ? fills?.filter(row => row.sandbox_day === sb.sandbox_day).length : null;
    const net = rows.at(-1)?.nav;
    const allFills = count === 100 ? totalFills : count;
    const todayText = today === 100 && allFills !== 100 ? '≥100' : known(today);
    const stats = [
      ['总资产', sb?.total_equity, `模拟盘 · ${known(sb?.sandbox_day)}`],
      ['累计盈亏', sb?.cumulative_pnl, `累计收益率 ${percent(finite(net) ? ((net - 1) * 100).toFixed(2) : null)}`, true],
      ['持仓市值', sb?.market_value, `仓位 ${percent(ratio(sb?.market_value, sb?.total_equity))}`],
      ['可用资金', sb?.available_cash, `挂单冻结 ${currency(sb?.reserved_cash)}`],
      ['已实现盈亏', sb?.realized_pnl, `今日 ${todayText} / 历史 ${allFills == null && count === 100 ? '≥100' : known(allFills)} 笔 · 待成交 ${known(sb?.pending_order_count)}`, true],
    ];
    host.querySelector('[data-kpis]').innerHTML = stats.map(([label, value, sub, signed]) =>
      `<article class="v3-kpi"><span>${label}</span><strong class="${signed ? tone(value) : ''}">${currency(value)}</strong><small>${sub}</small></article>`).join('');
  }

  function paintChart() {
    const sb = snapshot?.local_sandbox;
    const rows = curveRows(sb?.nav_history?.days ?? history);
    kpis(sb, rows);
    host.querySelector('[data-chart]').innerHTML = chart(rows, metric === 'equity', navMessage);
    for (const button of host.querySelectorAll('[data-metric]')) button.setAttribute('aria-pressed', String(button.dataset.metric === metric));
  }

  function paintFeed() {
    const sb = snapshot?.local_sandbox;
    const events = [];
    for (const [type, items] of [['成交', sb?.fills], ['委托', sb?.orders], ['AI 决策', cards]]) {
      for (const row of items || []) {
        const time = type === '成交' ? row.filled_at : row.created_at;
        const epoch = Date.parse(time);
        const eventDay = row.sandbox_day || (Number.isFinite(epoch) ? new Intl.DateTimeFormat('sv-SE', {timeZone:'Asia/Shanghai'}).format(epoch) : '');
        if (day && eventDay !== day) continue;
        events.push({ type, row, time, epoch: Number.isFinite(epoch) ? epoch : -Infinity });
      }
    }
    const clear = host.querySelector('[data-clear-day]');
    clear.hidden = !day;
    clear.textContent = day + ' ×';
    let markup = events.sort((a, b) => b.epoch - a.epoch).map(({type, row, time}) => {
      const detail = type === 'AI 决策' ? known(row.rationale || row.direction) :
        `${sideLabel(row.side)} · ${known(row.quantity)} 股 × ${currency(type === '成交' ? row.fill_price : row.limit_price)}${type === '委托' ? ' · ' + stateText(row) : ''}`;
      return `<article class="v3-feed-item"><div><span class="v3-tag">${type}</span> <time>${timestamp(time)}</time></div>
        ${research(row, security(row, names))}<p>${detail}</p><small>来源 · ${known(row.quote_source || row.source)}</small></article>`;
    }).join('');
    if (!markup) markup = empty(sb ? '当前范围暂无已读取事件' : '账本未读取');
    host.querySelector('[data-feed]').innerHTML = markup + (cards === null ? '<small>归档执行卡未读取</small>' : '');
  }

  function paintBook() {
    const sb = snapshot?.local_sandbox;
    const book = host.querySelector('[data-book]');
    for (const button of host.querySelectorAll('[data-ledger]')) button.setAttribute('aria-pressed', String(button.dataset.ledger === tab));
    if (tab === 'positions') {
      book.innerHTML = table(['证券', '股数', '可卖 / T+1 锁定', '成本 / 估值价', '未实现盈亏率', '快捷操作'], sb?.positions?.map(row => [
        security(row, names), known(row.quantity), `${known(row.available_quantity)} / ${known(row.t1_locked_quantity)}`,
        `${currency(row.avg_cost)} / ${currency(row.last_price)}${finite(row.avg_cost) && finite(row.last_price) &&
          Number(row.avg_cost) === Number(row.last_price) ? '<br><small>估值与成本相同，实时行情未确认</small>' : ''}`,
        `<span class="${tone(row.unrealized_pnl_pct)}">${percent(row.unrealized_pnl_pct)}</span>`,
        validSymbol(row.symbol) ? `${research(row, '研究')} <button data-prefill="${esc(row.symbol)}" data-side="BUY">加仓</button> <button data-prefill="${esc(row.symbol)}" data-side="SELL">卖出</button>` : '—',
      ]), sb?.positions ? '暂无持仓' : '持仓未读取');
    } else if (tab === 'orders') {
      book.innerHTML = `<div class="v3-subtabs"><button data-filter="all" aria-pressed="${!pendingOnly}">全部委托</button><button data-filter="pending" aria-pressed="${pendingOnly}">仅待成交</button></div>` +
        table(['委托编号', '证券', '方向', '剩余 / 股数', '限价', '状态', '操作'], sb?.orders?.filter(row => !pendingOnly || pending(row)).reverse().map(row => [
          known(row.order_id), security(row, names), sideLabel(row.side), `${known(row.remaining_quantity)} / ${known(row.quantity)}`,
          currency(row.limit_price), stateText(row), sb.enabled && pending(row) && row.order_id ? `<button data-cancel="${esc(row.order_id)}">撤单</button>` : '—',
        ]), sb?.orders ? '当前范围暂无委托' : '委托未读取');
    } else {
      book.innerHTML = table(['成交时间', '证券', '方向', '股数', '成交价', '成交额', '行情来源'], sb?.fills?.slice().reverse().map(row => [
        timestamp(row.filled_at), security(row, names), sideLabel(row.side), known(row.quantity), currency(row.fill_price), currency(row.notional), known(row.quote_source),
      ]), sb?.fills ? '暂无成交' : '成交未读取');
    }
    if (tab === 'orders' && sb?.orders?.length === 100) book.insertAdjacentHTML('afterbegin', '<small>当前快照显示最近 100 笔委托</small>');
    book.dataset.tab = tab;
  }

  function render(state) {
    const sb = state?.local_sandbox;
    if (sb?.account_id !== account || sb?.active !== true) invalidate();
    if (sb?.account_id !== account) {
      cards = history = totalFills = null;
      day = '';
      matches.innerHTML = '';
    }
    snapshot = state;
    account = sb?.account_id;
    names.clear();
    for (const row of [...(sb?.multi_agent?.watchlist_items || []), ...(sb?.positions || [])]) {
      if (row.name) names.set(row.symbol, row.name);
    }
    controls.innerHTML = sb?.status === 'DISABLED'
      ? `<button data-op="enable"${state?.scheduler?.emergency_stop != null ? ' disabled' : ''}>启用沙盒</button>` : '';
    form.querySelector('button[type="submit"]').disabled = sb?.active !== true || state?.scheduler?.emergency_stop != null || submitting;
    paintChart();
    paintFeed();
    paintBook();
  }

  function update(state) {
    const request = ++generation;
    navMessage = state?.local_sandbox?.nav_history?.days ? '' : '正在读取日净值记录';
    render(state);
    if (!account) {
      navMessage = '尚未读取模拟账户净值';
      paintChart();
      return;
    }
    if (state.local_sandbox.nav_history?.days == null) {
      void write(SB + '/analytics', { include_benchmark: false }).then(data => {
        if (request !== generation) return;
        if (!Array.isArray(data?.curve)) throw new Error('净值记录格式无效');
        history = data.curve;
        navMessage = '';
        paintChart();
      }).catch(error => {
        if (request !== generation) return;
        history = null;
        navMessage = '净值未读取 · ' + errorText(error);
        paintChart();
      });
    }
    if (state.local_sandbox.fills?.length === 100) {
      void write(WB + '/local_sandbox_history', { kind: 'fills', limit: 1 }).then(page => {
        if (request !== generation) return;
        totalFills = page?.account_id === account && Number.isInteger(page.total_count) && page.total_count >= 100 ? page.total_count : null;
        paintChart();
      }).catch(() => {
        if (request === generation) { totalFills = null; paintChart(); }
      });
    }
    void read(SB + '/execution-cards').then(data => {
      if (request !== generation) return;
      cards = Array.isArray(data?.items) ? data.items : null;
      paintFeed();
    }).catch(() => {
      if (request === generation) { cards = null; paintFeed(); }
    });
  }

  function toggleTicket(open) {
    host.querySelector('[data-ticket]').hidden = !open;
    for (const button of host.querySelectorAll('[data-ticket-toggle]')) button.setAttribute('aria-expanded', String(open));
    if (open) form.elements.namedItem('query').focus();
  }

  function filterDay(target) {
    day = target.dataset.dayPoint;
    paintFeed();
  }
  for (const type of ['pointerover', 'focusin']) host.addEventListener(type, event => {
    const point = event.target.closest('[data-day-point]');
    if (point) host.querySelector('[data-chart-note]').textContent = point.dataset.detail;
  });
  host.addEventListener('keydown', event => {
    const point = event.target.closest('[data-day-point]');
    if (point && ['Enter', ' '].includes(event.key)) { event.preventDefault(); filterDay(point); }
  });

  form.addEventListener('input', () => { invalidate(); matches.innerHTML = ''; });
  form.addEventListener('submit', event => {
    event.preventDefault();
    invalidate();
    matches.innerHTML = '';
    void action(event.submitter, status, async () => {
      const data = formData(form);
      const key = account;
      const signature = JSON.stringify([...data]);
      const stillCurrent = () => key === account && context.state?.local_sandbox?.active === true &&
        context.state?.scheduler?.emergency_stop == null && signature === JSON.stringify([...formData(form)]);
      const resolved = await write(SB + '/symbols/resolve', { query: String(data.get('query')).trim() });
      if (!stillCurrent()) return '委托输入或账户已变化，请重新预检';
      if (resolved?.status === 'AMBIGUOUS') {
        matches.innerHTML = (resolved.candidates || []).filter(row => validSymbol(row.symbol)).map(row =>
          `<button type="button" data-choice="${esc(row.symbol)}">${known(row.name)} ${known(row.symbol)}</button>`).join('');
        return '请选择匹配证券后重新预检';
      }
      const symbol = resolved?.match?.symbol;
      if (resolved?.status !== 'RESOLVED' || !validSymbol(symbol)) throw new Error('证券未识别');
      const side = data.get('side');
      const quantity = Number(data.get('quantity'));
      const limit = data.get('limit');
      let body = { symbol, side, quantity, limit_price: limit, execution_mode: 'IMMEDIATE_OR_PENDING' };
      if (!limit) {
        const draft = await dispatchSandboxChat({
          command_key: newCommandKey(), route_mode: 'auto',
          message: `${sideLabel(side)} ${symbol} ${quantity} 股`,
        });
        if (draft?.kind !== 'ACTION_CONFIRM' || draft.action !== 'order' ||
            draft.order?.symbol !== symbol || draft.order.side !== side || Number(draft.order.quantity) !== quantity) {
          throw new Error(draft?.summary || '后端未返回匹配的委托草稿');
        }
        if (!finite(draft.order.limit_price)) throw new Error(draft.summary || '未取得参考价，请填写限价');
        const { limit_price, reference_price, quote_source } = draft.order;
        body = { ...body, limit_price, reference_price, quote_source };
      }
      if (!stillCurrent()) return '委托输入或账户已变化，请重新预检';
      const checked = await write(WB + '/local_sandbox_preview_order', body);
      if (!stillCurrent()) return '委托输入或账户已变化，请重新预检';
      if (checked?.sandbox_only !== true || checked.symbol !== symbol || checked.side !== side ||
          checked.quantity !== quantity || Number(checked.limit_price) !== Number(body.limit_price)) {
        throw new Error('模拟预检回执未核对');
      }
      ticket = { account: key, body };
      preview.innerHTML = `<div class="v3-subcard"><strong>${known(resolved.match.name)} ${esc(symbol)}</strong>
        <p>${sideLabel(side)} ${known(quantity)} 股 · ${currency(checked.limit_price)}</p>
        <p>目标交易日 ${timestamp(checked.target_trade_date)} · ${known(checked.quote_source)}</p>
        <p>预估费用 ${currency(checked.fees?.total)} · ${checked.expected_state === 'FILLED' ? '预检预计可成交' : known(checked.pending_reason)}</p>
        <button type="button" class="v3-primary" data-confirm-order>确认提交模拟委托</button></div>`;
      return '预检已返回，等待确认';
    });
  });

  host.addEventListener('click', event => {
    const point = event.target.closest('[data-day-point]');
    if (point) { filterDay(point); return; }
    const button = event.target.closest('button');
    if (!button) return;
    const data = button.dataset;
    if (data.ledger) { tab = data.ledger; paintBook(); }
    if (data.filter) { pendingOnly = data.filter === 'pending'; paintBook(); }
    if (data.metric) { metric = data.metric; paintChart(); }
    if (data.clearDay !== undefined) { day = ''; paintFeed(); }
    if (data.research) context.openSymbol(data.research);
    if (data.ticketToggle !== undefined) toggleTicket(host.querySelector('[data-ticket]').hidden);
    if (data.prefill && !submitting) {
      form.reset();
      invalidate();
      matches.innerHTML = '';
      form.elements.namedItem('query').value = data.prefill;
      form.elements.namedItem('side').value = data.side;
      toggleTicket(true);
    }
    if (button.dataset.choice) {
      invalidate();
      form.elements.namedItem('query').value = button.dataset.choice;
      matches.innerHTML = '';
    }
    if (button.dataset.op) void action(button, status, () => context.controlSandbox(button.dataset.op));
    if (button.dataset.cancel) void action(button, status, async () => {
      const result = await write(WB + '/local_sandbox_cancel_order', { order_id: button.dataset.cancel });
      if (!['CANCELLED', 'PARTIAL_CANCELLED'].includes(result?.status) || result.order?.order_id !== button.dataset.cancel) throw new Error('撤单回执未确认');
      await context.refreshAccount();
      return `${result.order.order_id} · ${orderState[result.status]}`;
    });
    if (button.dataset.confirmOrder !== undefined && ticket && ticket.account === account && !submitting) {
      void action(button, status, async () => {
        const { body } = ticket;
        if (context.state?.local_sandbox?.active !== true || context.state?.scheduler?.emergency_stop != null) {
          throw new Error('沙盒当前不可下单');
        }
        submitting = true;
        form.inert = true;
        try {
          const identity = { account_id: account, ...body };
          const intent = 'v3-quick-order';
          const result = await submitLocalSandboxOrder({ ...body, command_key: retryCommandKey(intent, identity) });
          if (!result?.order?.order_id || !Object.hasOwn(orderState, result.status)) {
            throw new Error('委托回执未确认，请核对挂单或原样重试');
          }
          completeCommandIntent(intent, identity);
          invalidate();
          form.reset();
          const refreshed = await context.refreshAccount().then(() => '', () => ' · 状态刷新失败');
          return [result.order.order_id, orderState[result.status], result.tracking_error, refreshed].filter(Boolean).join(' · ');
        } finally {
          submitting = false;
          form.inert = false;
          render(context.state);
        }
      });
    }
  });

  context.subscribeState(update);
  return () => { generation++; };
}
