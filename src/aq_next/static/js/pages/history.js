import { developerMode } from '../shell.js';
import { mountStrategySummary } from '../strategy-summary.js';
import { mountMinuteObservation } from '../minute-observation.js';
import { onWorkbenchRefresh } from '../app.js';
import { mountAccountReview } from '../account-review.js';
import { getWorkbench } from '../state.js';
import {
  isCreditAccount,
  restoredHistoryAccountId,
  RESTORED_PROFILE_HISTORY_PROJECTION,
  STOPPED_PROFILE_HISTORY_PROJECTION,
  stoppedProfileHistoryAccountId,
  visibleLedger,
} from '../workbench-state.js';
import { escapeHtml } from '../format.js';
import { notice } from '../components.js';
import {
  CloseAvailableHistoryQuery,
  CloseAvailableArchiveQuery,
  closeAvailableArchiveReasonText,
  prepareCloseAvailablePlansDownload,
  refreshCloseAvailablePlansDownload,
  closeAvailableStatusText,
  closeAvailableCompletionText,
  closeAvailableReasonText,
  closeAvailableQuantityText,
  closeAvailableFeeText,
  closeAvailableDetailKeySupported,
  exportPaperHistory,
  HISTORY_PAGE_SIZE,
  PaperHistoryQuery,
  preparePaperHistoryDownload,
  prepareStrategyMessagesDownload,
} from '../history-records.js';
import { EVENT_TYPES, eventTypeMeta, ROLE_OPTIONS, RESULT_OPTIONS, SEVERITY_OPTIONS } from '../terminal/event_stream_store.js';
import { renderHistorySourceChain, renderResearchExecution, serializeBacktestReport } from '../backtest-report-export.js';

const $ = (id) => document.getElementById(id);

const historyTypes = {recent_runs: '研判', eod_reviews: '复盘', action_receipts: '回执', fills: '成交', events: '账本事件'};

export function sandboxHistoryRows(sandbox, filters = {}) {
  const team = sandbox?.multi_agent || {};
  return Object.entries(historyTypes).flatMap(([type, label]) => {
    const records = team[type] || sandbox?.[type] || [];
    return records.map(row => {
      const day = String(row.day || row.sandbox_day || row.created_at || row.filled_at || row.at || '').slice(0,10);
      const symbols = [row.symbol, ...(row.symbols || []), ...(row.stocks || []).map(s => s.symbol)].filter(Boolean);
      const summary = row.summary || row.decision?.narrative || row.title || [row.side, row.quantity, row.fill_price].filter(Boolean).join(' ');
      return {type, label, day, symbols, summary, row};
    });
  }).filter(item => (!filters.type || item.type === filters.type)
    && (!filters.from || item.day >= filters.from) && (!filters.to || item.day && item.day <= filters.to)
    && (!filters.symbol || [...item.symbols, item.summary].some(v => String(v).toUpperCase().includes(filters.symbol.trim().toUpperCase()))));
}

function currentSandboxHistoryFilters() {
  return Object.fromEntries(['from','to','symbol','type'].map(key => [key, $('sb-history-'+key)?.value || '']));
}

export function renderSandboxHistory(sandbox, items = null) {
  if (sandbox?.enabled !== true) return '';
  const team = items ? Object.fromEntries(Object.keys(historyTypes).map(type =>
    [type, items.filter(item=>item.type===type).map(item=>item.row)])) : sandbox.multi_agent || {};
  const events = (items || []).filter(i=>['fills','events'].includes(i.type));
  const date = (value) => escapeHtml(value ? value.replace('T', ' ') : '');
  const formatEvidence = (text) => {
    const lines = String(text || '').trim().split(/\r?\n/);
    const content = [];
    let code = null;
    let list = [];
    const inline = (value) => escapeHtml(value).replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
      .replace(/`([^`]+)`/g, '<code>$1</code>');
    const flushList = () => {
      if (list.length) content.push(`<ul>${list.map((item) => `<li>${inline(item)}</li>`).join('')}</ul>`);
      list = [];
    };
    for (const raw of lines) {
      const line = raw.trim();
      if (line.startsWith('```')) {
        flushList();
        if (code) {
          content.push(`<pre><code>${escapeHtml(code.join('\n'))}</code></pre>`);
          code = null;
        } else code = [];
      } else if (code) code.push(raw);
      else {
        const bullet = line.match(/^(?:[-*+] |\d+\. )(.*)$/);
        if (bullet) list.push(bullet[1]);
        else {
          flushList();
          if (line) content.push(`<p>${inline(line.replace(/^#{1,6}\s+/, ''))}</p>`);
        }
      }
    }
    flushList();
    if (code?.length) content.push(`<pre><code>${escapeHtml(code.join('\n'))}</code></pre>`);
    return content.join('');
  };
  const stock = (run) => {
    const decision = run.decision || {};
    const result = decision.synth_failed
      ? `首席汇总失败：${decision.synth_error || '未返回有效结论'}` : decision.narrative;
    const roles = (run.roles || []).filter(role => role.role_id !== 'synthesizer' && (role.content || role.error));
    return `${formatEvidence(result)}
      ${roles.length ? `<dl class="ops-evidence">${roles.map(role => `<div>
        <dt>${escapeHtml(role.label || role.role_id)}</dt><dd>${formatEvidence(role.content || role.error)}</dd></div>`).join('')}
      </dl>` : ''}`;
  };
  const runs = (team.recent_runs || []).slice().reverse();
  const portfolios = new Set(runs.filter((run) => run.run_kind === 'PORTFOLIO').map((run) => run.run_id));
  const meetings = runs.filter((run) => !portfolios.has(run.portfolio_run_id)).map(run => {
    const id = escapeHtml(run.run_id || '');
    const at = date(run.created_at);
    if (run.run_kind === 'PORTFOLIO') {
      const stocks = (run.stocks || []).map(item => `<section class="ops-stock-evidence"${item.run_id ? ` id="sandbox-run-${escapeHtml(item.run_id)}"` : ''}>
        <h5>${escapeHtml(item.strategy_card?.name || item.symbol)}${item.strategy_card?.name ? ` · ${escapeHtml(item.symbol)}` : ''}</h5>
        ${stock(item)}</section>`).join('');
      const allocations = (run.allocations || []).map(item =>
        `<li><span>${escapeHtml(item.symbol)}</span> <strong>${item.target_position_pct == null ? '—' : `${escapeHtml(item.target_position_pct)}%`}</strong></li>`).join('');
      return `<article class="ops-record" id="sandbox-run-${id}" data-sandbox-history-portfolio="${id}">
        <header><h4>组合联席</h4><time>${at}</time></header>
        ${formatEvidence(run.summary)}
        ${run.synth_failed ? `<p class="lock-hint">组合汇总失败：${escapeHtml(run.synth_error || '未返回有效结论')}</p>` : ''}
        ${allocations ? `<ul class="ops-allocation" aria-label="组合目标仓位">${allocations}</ul>` : ''}
        ${stocks ? `<details data-ops-history-disclosure="portfolio-${id}"><summary>逐票证据与角色意见</summary>${stocks}</details>` : ''}
      </article>`;
    }
    const decision = run.decision || {};
    return `<article class="ops-record" id="sandbox-run-${id}" data-sandbox-history-meeting="${id}">
      <header><h4>${escapeHtml(run.symbol || '标的未记录')}</h4><time>${at}</time></header>
      ${formatEvidence(decision.synth_failed ? `首席汇总失败：${decision.synth_error || '未返回有效结论'}` : decision.narrative)}
      ${run.roles?.length ? `<details data-ops-history-disclosure="stock-${id}"><summary>角色证据</summary>${stock({ ...run, decision: {} })}</details>` : ''}
    </article>`;
  }).join('');
  const reviews = (team.eod_reviews || []).slice().reverse().map(review => `<article class="ops-record" data-sandbox-history-eod="${escapeHtml(review.day)}">
    <header><h4>盘后复盘</h4><time>${escapeHtml(review.day)}</time></header>${formatEvidence(review.summary)}
  </article>`).join('');
  const receipts = (team.action_receipts || []).slice().reverse().map(receipt => `<li data-sandbox-history-receipt="${escapeHtml(receipt.receipt_id)}">
    <strong>${escapeHtml(receipt.title || receipt.kind)}</strong> <span class="field-hint">${date(receipt.created_at)}${receipt.undone_at ? ' · 已撤销' : ''}</span>
    <p>${escapeHtml(receipt.summary || '')}</p>
  </li>`).join('');
  return `<div class="ops-history-grid">
    <section aria-label="多 Agent 联席"><h3>多 Agent 联席</h3>${meetings || '<p class="field-hint">暂无联席记录。</p>'}</section>
    <div class="ops-history-side">
    <section aria-label="模拟成交与账本事件"><h3>模拟成交与账本事件</h3>${events.reverse().map(i=>`<p>${escapeHtml(i.day)} · ${escapeHtml(i.label)} · ${escapeHtml(i.symbols.join(' '))} ${escapeHtml(i.summary)}</p>`).join('') || '<p class="field-hint">暂无匹配记录。</p>'}</section>
    <section aria-label="盘后复盘"><h3>盘后复盘</h3>${reviews || '<p class="field-hint">暂无盘后复盘。</p>'}</section>
    <section aria-label="操作回执"><h3>操作回执</h3>${receipts ? `<ul class="ops-receipts">${receipts}</ul>` : '<p class="field-hint">暂无沙盒操作回执。</p>'}</section>
    </div>
  </div>`;
}

const WEIXIN_REPORT_STATUS = {
  INVALID_RUN_ID: '请输入 16 位微信运行号，可带 #。',
  ACCOUNT_MISMATCH: '当前账户已变更，请切回原沙盒账户。',
  EXPIRED: '该报告已超过 30 天保留期。',
  NOT_FOUND: '当前账户没有这份报告，可能已过期或属于其他账户。',
  UNAVAILABLE: '当前无法读取沙盒报告。',
};

export async function lookupWeixinHistory(accountId, input, request = post) {
  const run_id = String(input || '').trim().replace(/^#/, '').toUpperCase();
  if (!/^[A-F0-9]{16}$/.test(run_id)) return { status: 'INVALID_RUN_ID' };
  if (!accountId) return { status: 'UNAVAILABLE' };
  const response = await request('/api/workbench/local_sandbox_research_report_read',
    { account_id: accountId, run_id }, { timeoutMs: 5000 });
  if (response?.status === 'FOUND' &&
      (response.account_id !== accountId || response.run_id !== run_id || response.execution_authority !== false)) {
    return { status: 'ACCOUNT_MISMATCH' };
  }
  return response;
}

export function renderWeixinReportLookup(result) {
  if (result?.status !== 'FOUND') return `<p role="status">${WEIXIN_REPORT_STATUS[result?.status] || WEIXIN_REPORT_STATUS.UNAVAILABLE}</p>`;
  const report = result.report || {};
  const quoteRows = (report.observations || []).map(row => `<li>${escapeHtml(row.symbol)} · ${escapeHtml(row.field)}
    ${escapeHtml(row.value)} 元 · ${escapeHtml(row.observed_at)} · ${escapeHtml(row.source)}</li>`).join('');
  const tools = (report.evidence || []).map(row => `<li>${escapeHtml(row.tool)} · ${row.ok ? '已取得' : '未取得'}</li>`).join('');
  return `<article class="ops-record"><h3>只读研究 #${escapeHtml(result.run_id)}</h3>
    <p>账户 ${escapeHtml(result.account_id)} · 执行时点 ${escapeHtml(report.executed_at || '旧记录未保留')} · 不下单</p>
    ${quoteRows ? `<h4>可追溯观察</h4><ul>${quoteRows}</ul>` : '<p>未留存可追溯报价，不作为当前价格。</p>'}
    ${tools ? `<h4>工具证据</h4><ul>${tools}</ul>` : ''}
    ${String(report.summary || '').split(/\r?\n/).map(line => `<p>${escapeHtml(line)}</p>`).join('')}</article>`;
}

function mountWeixinReportLookup(section, accountId, hash) {
  let controls = section.querySelector('[data-weixin-report-lookup]');
  if (!accountId) {
    controls?.remove();
    return;
  }
  if (!controls) {
    section.insertAdjacentHTML('afterbegin', `<div class="stack-2" data-weixin-report-lookup>
      <form class="toolbar-inline"><label>微信运行号 <input class="input" name="run_id"
        maxlength="17" autocomplete="off" placeholder="# 运行号"></label>
        <button class="btn btn-sm" type="submit">查询研究报告</button></form>
      <div aria-live="polite" data-weixin-report-result></div></div>`);
    controls = section.querySelector('[data-weixin-report-lookup]');
    const form = controls.querySelector('form');
    const result = controls.querySelector('[data-weixin-report-result]');
    form.addEventListener('submit', async (event) => {
      event.preventDefault();
      const account = controls.dataset.account;
      const input = form.elements.namedItem('run_id').value;
      const token = String(Number(controls.dataset.query || 0) + 1);
      controls.dataset.query = token;
      result.textContent = '正在查询只读研究报告…';
      let response;
      try {
        response = await lookupWeixinHistory(account, input);
      } catch {
        response = { status: 'UNAVAILABLE' };
      }
      if (controls.isConnected && controls.dataset.account === account && controls.dataset.query === token) {
        result.innerHTML = renderWeixinReportLookup(response);
      }
    });
  }
  if (controls.dataset.account !== accountId) {
    controls.dataset.account = accountId;
    controls.dataset.query = String(Number(controls.dataset.query || 0) + 1);
    controls.querySelector('[data-weixin-report-result]').textContent = '';
    controls.querySelector('[name=run_id]').value = '';
    delete controls.dataset.link;
  }
  const run = /^#sandbox-report-([A-F0-9]{16})$/.exec(hash)?.[1];
  if (run && controls.dataset.link !== run) {
    controls.dataset.link = run;
    controls.querySelector('[name=run_id]').value = '#' + run;
    controls.querySelector('form').requestSubmit();
  }
}

let sandboxHistoryMarkup = '';
let sandboxHistoryFocusedHash = '';
function updateSandboxHistory(state, error) {
  const section = $('sandbox-history');
  if (!section) return;
  const hash = globalThis.location?.hash || '';
  const sandboxLink = hash === '#sandbox-history' || /^#sandbox-(?:run|report)-/.test(hash);
  const sandbox = state?.local_sandbox;
  mountWeixinReportLookup(section, !error && sandbox?.enabled ? sandbox.account_id : null, hash);
  const markup = error ? '<p role="status">暂时无法读取沙盒记录，请刷新状态。</p>' : renderSandboxHistory(state?.local_sandbox, sandboxHistoryRows(state?.local_sandbox, currentSandboxHistoryFilters()))
    || (state && (sandboxLink || !developerMode()) ? '<p class="field-hint">当前账户的本地沙盒未开启。<a href="/app/?mode=paper#/home">前往工作台查看沙盒</a></p>' : '');
  section.hidden = !markup;
  if (markup !== sandboxHistoryMarkup) {
    const content = $('sandbox-history-content');
    const expanded = new Set(Array.from(content.querySelectorAll?.('[data-ops-history-disclosure][open]') || [],
      element => element.dataset.opsHistoryDisclosure));
    content.innerHTML = markup;
    for (const element of content.querySelectorAll?.('[data-ops-history-disclosure]') || []) {
      if (expanded.has(element.dataset.opsHistoryDisclosure)) element.open = true;
    }
    sandboxHistoryMarkup = markup;
  }
  if (!markup || !hash.startsWith('#sandbox-run-') || hash === sandboxHistoryFocusedHash) return;
  try {
    const target = $(decodeURIComponent(hash.slice(1)));
    const evidence = target?.closest?.('[data-ops-history-disclosure]');
    if (evidence) evidence.open = true;
    if (target) {
      sandboxHistoryFocusedHash = hash;
      target.scrollIntoView?.({ block: 'center' });
    }
  } catch (error) {
    if (!(error instanceof URIError)) throw error;
  }
}

const HISTORY_FILTER_FIELDS = [
  ['from_day', 'history-from'], ['to_day', 'history-to'], ['instrument_id', 'history-instrument'],
  ['event_type', 'history-event-type'], ['round_key', 'history-round'], ['role', 'history-role'],
  ['result', 'history-result'], ['severity', 'history-severity'],
];
let historyExportBusy = false;
let historyExportFinalizing = false;
let historyExportController = null;
let historyExportMode = null;
let historyExportJobId = null;
let preparedHistoryDownload = null;
const HISTORY_INVALIDATING_QUERY_ERRORS = new Set([
  'HISTORY_SCOPE_CHANGED',
  'HISTORY_SOURCE_CATCHUP_PENDING',
]);

function currentHistoryFilters() {
  return Object.fromEntries(HISTORY_FILTER_FIELDS.map(([key, id]) => [key, $(id)?.value ?? '']));
}

function historyFiltersMatchSnapshot(snapshot) {
  if (!snapshot) return false;
  const selected = Object.fromEntries(Object.entries(currentHistoryFilters())
    .map(([key, value]) => [key, value.trim()]).filter(([, value]) => value));
  return JSON.stringify(selected) === JSON.stringify(snapshot.filters);
}

const STRATEGY_MESSAGES_PAGE_SIZE = 32;
const STRATEGY_MESSAGES_PAGE_TIMEOUT_MS = 20_000;
const STRATEGY_MESSAGES_CURSOR_MAX_LENGTH = 2048;

function strategyMessageFilters(section) {
  return {
    channel: section.querySelector('#strategy-messages-channel')?.value.trim() || '',
    session_id: section.querySelector('#strategy-messages-session')?.value.trim() || '*',
  };
}

function sameStrategyMessageFilters(left, right) {
  return (left?.session_id || '*') === (right?.session_id || '*')
    && (left?.channel || '') === (right?.channel || '');
}

function closeAvailableDetailElement(root, result) {
  const fragment = root.createElement('div');
  fragment.className = 'stack-2';
  const summary = root.createElement('p');
  summary.textContent = `账户 ${result.account_id} · 批次 ${result.command_key} · ${closeAvailableStatusText(result.status)}。`
    + ` ${closeAvailableCompletionText(result.completion_state)}。`;
  fragment.append(summary);
  const scope = root.createElement('p');
  scope.className = 'field-hint';
  scope.textContent = '以下为读取时的原金融结果，不是目录截点时的持仓快照。已接受委托不等于已成交；'
    + '“本批次未提交余量”只比较原批次持仓与已提交数量，不能替代当前持仓。';
  fragment.append(scope);
  if (result.error_code) {
    const error = root.createElement('p');
    error.setAttribute('role', 'alert');
    error.textContent = closeAvailableReasonText(result.error_code);
    fragment.append(error);
  }
  for (const item of result.items) {
    const card = root.createElement('section');
    card.className = 'card card-muted stack-2';
    const title = root.createElement('h4');
    title.textContent = item.instrument_id;
    card.append(title);
    const table = root.createElement('table');
    table.className = 'table';
    const body = root.createElement('tbody');
    const facts = [
      ['原批次持仓', closeAvailableQuantityText(item.initial_held_quantity)],
      ['原批次可卖数量', closeAvailableQuantityText(item.initial_sellable_quantity)],
      ['原已有卖单占用', closeAvailableQuantityText(item.initial_reserved_quantity)],
      ['原计划提交数量', closeAvailableQuantityText(item.planned_quantity)],
      ['已接受委托数量（非成交）', closeAvailableQuantityText(item.accepted_receipt_quantity)],
      ['已成交数量', closeAvailableQuantityText(item.filled_quantity)],
      ['待成交数量', closeAvailableQuantityText(item.pending_fill_quantity)],
      ['委托终结后未成交数量', closeAvailableQuantityText(item.terminal_without_fill_quantity)],
      ['本批次未提交余量', closeAvailableQuantityText(item.residual_quantity)],
      ['当前持仓数量', closeAvailableQuantityText(item.current_position_quantity)],
      ['预估费用', closeAvailableFeeText(item.estimated_fee_total)],
      ['已记录成交费用', closeAvailableFeeText(item.actual_fee_total)],
    ];
    for (const [label, value] of facts) {
      const row = root.createElement('tr');
      const heading = root.createElement('th');
      heading.textContent = label;
      const cell = root.createElement('td');
      cell.textContent = value;
      row.append(heading, cell);
      body.append(row);
    }
    table.append(body);
    card.append(table);
    const reasons = root.createElement('p');
    reasons.textContent = item.residual_reasons?.length
      ? `剩余受限或待核对原因：${item.residual_reasons.map(closeAvailableReasonText).join('；')}`
      : '原结果没有附加剩余原因；请结合未成交数量与当前持仓核对。';
    card.append(reasons);
    if (Array.isArray(item.order_states) && item.order_states.length) {
      const orders = root.createElement('p');
      orders.textContent = `原订单状态：${item.order_states.map((order) => `${order.order_id || '未知订单'}：${order.state || 'UNKNOWN'}`).join('；')}`;
      card.append(orders);
    }
    fragment.append(card);
  }
  if (!result.items.length) {
    const empty = root.createElement('p');
    empty.textContent = result.status === 'UNKNOWN'
      ? '没有可核验的逐证券结果，不能据此认定没有持仓或已经清仓。'
      : '原结果没有逐证券条目；这不构成全部成交或账户已清空的证明。';
    fragment.append(empty);
  }
  const raw = root.createElement('details');
  const rawTitle = root.createElement('summary');
  rawTitle.textContent = '查看原始只读结果';
  const text = root.createElement('pre');
  text.textContent = JSON.stringify(result, null, 2);
  raw.append(rawTitle, text);
  fragment.append(raw);
  return fragment;
}

function mountCloseAvailableHistory(root = document, request = post) {
  const stack = root.querySelector('.stack-4');
  if (!stack || root.getElementById('close-available-history')) return null;
  const section = root.createElement('section');
  section.className = 'card stack-2';
  section.id = 'close-available-history';
  section.innerHTML = '<div class="card-header"><div><h2 class="card-title">清仓批次历史</h2>'
    + '<p class="card-subtitle">读取当前账户永久保留的原清仓批次，每页最多 20 条。目录分页固定截点，金融数据以每页或详情读取时为准。</p></div></div>'
    + '<div class="toolbar-inline"><button id="close-history-refresh" type="button" class="btn btn-primary">刷新批次目录</button>'
    + '<button id="close-history-previous" type="button" class="btn" disabled>上一页</button>'
    + '<span id="close-history-page-status" class="field-hint" aria-live="polite"></span>'
    + '<button id="close-history-next" type="button" class="btn" disabled>下一页</button></div>'
    + '<p id="close-history-status" class="field-hint" role="status" aria-live="polite"></p>'
    + '<div id="close-history-items" class="stack-2"></div>'
    + '<div id="close-history-detail" class="stack-2" aria-live="polite"></div>';
  stack.insertBefore(section, root.getElementById('account-review-block') || null);
  const element = (id) => section.querySelector(`#${id}`);
  const items = element('close-history-items');
  const detail = element('close-history-detail');
  const status = element('close-history-status');
  const pageStatus = element('close-history-page-status');
  const refresh = element('close-history-refresh');
  const previous = element('close-history-previous');
  const next = element('close-history-next');
  const query = new CloseAvailableHistoryQuery((state) => {
    refresh.disabled = !state.accountId || state.loading;
    previous.disabled = state.loading || !state.hasPrevious;
    next.disabled = state.loading || !state.result?.next_cursor;
    status.setAttribute('role', state.error ? 'alert' : 'status');
    status.textContent = state.error
      ? `清仓目录读取失败：${state.error.message}。未将失败当作空目录或已恢复。`
      : state.loading ? '正在读取清仓批次目录…'
        : !state.accountId ? '当前没有可读取的现金账户。'
          : '仅提供历史查询；本页不会执行清仓、重新确认或自动重试委托。';
    pageStatus.textContent = state.result
      ? `账户 ${state.result.account_id} · 第 ${state.pageIndex + 1} 页 · 本页 ${state.result.items.length} 个批次`
        + ` · 目录截点 ${state.result.through.sequence} · 已扫描 ${state.result.scanned_count} 条原记录`
        + (state.windowStartPageIndex > 0 ? ' · 更早页面请刷新目录后重新翻页' : '')
      : '尚未取得有效目录页';
    items.replaceChildren();
    for (const batch of state.result?.items || []) {
      const row = root.createElement('div');
      row.className = 'card card-muted stack-2';
      const label = root.createElement('p');
      label.textContent = `原记录 ${batch.sequence} · 批次 ${batch.command_key ?? '无法恢复标识'}`
        + ` · ${closeAvailableStatusText(batch.status)}`;
      row.append(label);
      if (batch.summary) {
        const summary = root.createElement('p');
        const values = batch.summary;
        summary.textContent = `${values.instrument_count} 个证券：${values.instruments.join('、') || '无原计划证券'}`
          + (values.instruments_truncated ? '…（仅显示前 8 个）' : '')
          + `。原持仓 ${closeAvailableQuantityText(values.initial_held_quantity)}，计划 ${closeAvailableQuantityText(values.planned_quantity)}`
          + `，已接受委托 ${closeAvailableQuantityText(values.submitted_quantity)}（非成交）`
          + `，已成交 ${closeAvailableQuantityText(values.filled_quantity)}`
          + `，待成交 ${closeAvailableQuantityText(values.pending_fill_quantity)}`
          + `，委托终结后未成交 ${closeAvailableQuantityText(values.terminal_without_fill_quantity)}`
          + `，本批次未提交余量 ${closeAvailableQuantityText(values.residual_quantity)}`
          + `，预估费用 ${closeAvailableFeeText(values.estimated_fee_total)}。`;
        row.append(summary);
      }
      if (batch.record_status === 'CORRUPT' || !batch.current_result_available || batch.error_code) {
        const warning = root.createElement('p');
        warning.textContent = `${batch.record_status === 'CORRUPT' ? '原记录损坏；' : ''}`
          + `${!batch.current_result_available ? '当前金融结果不可用，不能确认提交或成交；' : ''}`
          + (batch.error_code ? closeAvailableReasonText(batch.error_code) : '请查看原结果核对。');
        row.append(warning);
      }
      if (closeAvailableDetailKeySupported(batch.result_locator?.command_key)) {
        const read = root.createElement('button');
        read.type = 'button';
        read.className = 'btn';
        read.textContent = state.detailLoading && state.selectedKey === batch.command_key ? '正在读取…' : '查看只读详情';
        read.disabled = state.detailLoading || state.loading;
        read.addEventListener('click', () => { void query.select(batch.result_locator.command_key); });
        row.append(read);
      } else if (batch.command_key !== null) {
        const unsupported = root.createElement('p');
        unsupported.textContent = '该旧批次标识不受原详情接口支持；保留原目录与计划摘要，不发送详情请求。';
        row.append(unsupported);
      }
      items.append(row);
    }
    if (state.result && !state.result.items.length) {
      const empty = root.createElement('p');
      empty.textContent = state.result.next_cursor
        ? '本次扫描区间没有清仓批次；仍有更早记录，可继续下一页。'
        : '本页扫描区间没有清仓批次，目录已读至末尾。';
      items.append(empty);
    }
    detail.replaceChildren();
    if (state.detailError || state.detailLoading) {
      const message = root.createElement('p');
      message.setAttribute('role', state.detailError ? 'alert' : 'status');
      message.textContent = state.detailError
        ? `批次详情读取失败：${state.detailError.message}。结果仍未知，不代表已完成。`
        : '正在读取原批次详情…';
      detail.append(message);
    } else if (state.detail) detail.append(closeAvailableDetailElement(root, state.detail));
  }, request);
  refresh.addEventListener('click', () => { void query.refresh(); });
  previous.addEventListener('click', () => { void query.previousPage(); });
  next.addEventListener('click', () => { void query.nextPage(); });
  query.notify();
  return query;
}

function mountCloseAvailableArchives(root = document, request = post, exportServices = {}) {
  const stack = root.querySelector('.stack-4');
  if (!stack || root.getElementById('close-available-archives')) return null;
  const section = root.createElement('section');
  section.id = 'close-available-archives';
  section.className = 'card stack-2';
  section.innerHTML = '<div class="card-header"><div><h2 class="card-title">重装配前的清仓归档</h2>'
    + '<p class="card-subtitle">查询旧会话保留的清仓计划。归档均为未验证历史，当前委托、成交和费用未知；局部记录自洽不代表原交易已获确认。</p></div></div>'
    + '<div class="toolbar-inline"><button id="close-archives-discover" type="button" class="btn btn-primary">发现归档</button>'
    + '<button id="close-archives-previous" type="button" class="btn" disabled>上一页归档</button>'
    + '<button id="close-archives-next" type="button" class="btn" disabled>继续发现</button></div>'
    + '<p id="close-archives-status" class="field-hint" role="status" aria-live="polite"></p>'
    + '<div id="close-archives-items" class="stack-2"></div>'
    + '<div class="toolbar-inline"><button id="close-archive-plans-previous" type="button" class="btn" disabled>上一页计划</button>'
    + '<button id="close-archive-plans-next" type="button" class="btn" disabled>下一页计划</button></div>'
    + '<p id="close-archive-plans-status" class="field-hint" role="status" aria-live="polite"></p>'
    + '<div class="toolbar-inline"><button id="close-archive-export-json" type="button" class="btn" disabled>完整导出 JSON</button>'
    + '<button id="close-archive-export-csv" type="button" class="btn" disabled>完整导出 CSV</button>'
    + '<button id="close-archive-export-cancel" type="button" class="btn" disabled>取消导出</button>'
    + '<button id="close-archive-export-download" type="button" class="btn" disabled hidden>下载完整文件</button></div>'
    + '<p id="close-archive-export-status" class="field-hint" role="status" aria-live="polite"></p>'
    + '<div id="close-archive-plans-items" class="stack-2"></div>';
  stack.insertBefore(section, root.getElementById('account-review-block') || null);
  const element = (id) => section.querySelector(`#${id}`);
  const discover = element('close-archives-discover');
  const previous = element('close-archives-previous');
  const next = element('close-archives-next');
  const status = element('close-archives-status');
  const archives = element('close-archives-items');
  const planPrevious = element('close-archive-plans-previous');
  const planNext = element('close-archive-plans-next');
  const planStatus = element('close-archive-plans-status');
  const plans = element('close-archive-plans-items');
  const exportJson = element('close-archive-export-json');
  const exportCsv = element('close-archive-export-csv');
  const exportCancel = element('close-archive-export-cancel');
  const exportDownload = element('close-archive-export-download');
  const exportStatus = element('close-archive-export-status');
  let archiveState = null;
  let exportScope = null;
  let exportSerial = 0;
  let exportController = null;
  let exportRunning = false;
  let downloadRunning = false;
  let exportReceipt = null;
  let exportFailed = false;
  let exportNeedsRediscovery = false;
  let exportMessage = '先选择一个归档并读取计划，再导出该归档的全部逐证券计划；损坏项保留标记，原内容不可恢复。';
  const scopeOf = (state) => state?.selectedArchive && !state.needsRediscovery && !state.planError
    ? JSON.stringify([state.accountId, state.selectedArchive.archive_ref, state.selectedArchive.session_id]) : null;
  const resetExport = (scope) => {
    const pending = exportRunning;
    exportSerial += 1;
    exportController?.abort();
    exportController = null;
    exportScope = scope;
    exportReceipt = null;
    exportRunning = false;
    downloadRunning = false;
    exportFailed = false;
    exportNeedsRediscovery = false;
    exportMessage = pending
      ? '所选归档已变化，已请求取消旧导出；旧结果不会用于下载，服务端清理结果尚待确认。'
      : '导出所选归档的全部逐证券原计划，保留 UNVERIFIED 和未知金融值；损坏项保留标记，原内容不可恢复。';
  };
  const renderExport = () => {
    const available = archiveState?.accountId && archiveState?.plans && exportScope
      && !archiveState.planLoading && !archiveState.directoryLoading && !archiveState.needsRediscovery
      && !exportNeedsRediscovery;
    exportJson.disabled = exportCsv.disabled = !available || exportRunning || downloadRunning;
    exportCancel.disabled = !exportRunning || !exportController || exportController.signal.aborted;
    exportDownload.hidden = !exportReceipt;
    exportDownload.disabled = !exportReceipt || exportRunning || downloadRunning || scopeOf(archiveState) !== exportScope;
    exportStatus.setAttribute('role', exportFailed ? 'alert' : 'status');
    exportStatus.textContent = exportMessage;
  };
  const receiptMatches = (receipt, selection) => receipt?.complete === true
    && receipt.export_kind === 'close_available_plans' && receipt.account_id === selection.accountId
    && receipt.archive_ref === selection.archiveRef && receipt.filters?.archive_ref === selection.archiveRef
    && receipt.session_id === selection.sessionId && receipt.through?.sequence === selection.through.sequence
    && receipt.through?.digest === selection.through.digest && receipt.format === selection.format;
  const startExport = async (format) => {
    if (exportRunning || downloadRunning || !archiveState?.plans || !exportScope
        || archiveState.planLoading || archiveState.directoryLoading || archiveState.needsRediscovery || exportNeedsRediscovery) return;
    const selection = { accountId: archiveState.accountId, archiveRef: archiveState.selectedArchive.archive_ref,
      sessionId: archiveState.selectedArchive.session_id, through: { ...archiveState.plans.through }, format };
    const scope = exportScope;
    const serial = ++exportSerial;
    const controller = new AbortController();
    exportController = controller;
    exportRunning = true;
    exportReceipt = null;
    exportFailed = false;
    exportMessage = '正在创建所选归档的完整导出任务；准备完成前不提供下载。';
    renderExport();
    const current = () => serial === exportSerial && scope === exportScope && scopeOf(archiveState) === scope;
    try {
      const prepare = exportServices.prepare || prepareCloseAvailablePlansDownload;
      const receipt = await prepare(selection.accountId, selection.archiveRef, format, {
        signal: controller.signal,
        onProgress(progress) {
          if (!current()) return;
          exportMessage = progress.phase === 'CLEANUP_PENDING'
            ? '导出已停止，正在确认服务端临时文件清理。'
            : `后台导出：${progress.phase} · 已写入 ${progress.records_written ?? 0} 条计划 / 已读 ${progress.pages_read ?? 0} 页；准备完成前不提供下载。`;
          renderExport();
        },
      });
      if (!current()) return;
      if (!receiptMatches(receipt, selection)) throw Object.assign(new Error('导出归档身份或原截点不一致'), { code: 'HISTORY_EXPORT_SCOPE_CHANGED' });
      exportReceipt = receipt;
      exportMessage = (controller.signal.aborted ? '取消请求到达时文件已完成，尚未下载。' : '')
        + `所选归档的完整文件已就绪：${receipt.record_count} 条计划记录 · ${receipt.byte_count} 字节 · UNVERIFIED。损坏项仅保留标记，原内容不可恢复。下载有效至 ${receipt.expires_at}。`;
    } catch (error) {
      if (!current()) return;
      exportReceipt = null;
      exportFailed = true;
      const code = error?.code || 'HISTORY_EXPORT_FAILED';
      exportMessage = code === 'HISTORY_EXPORT_CANCELLED' ? error.message
        : `导出未完成：${closeAvailableArchiveReasonText(code)}（${code}）。未提供部分文件下载。`
          + (error?.cleanup_status === 'PENDING' ? '服务端取消或临时文件清理尚未确认。'
            : error?.cleanup_status === 'FAILED' ? '服务端临时文件清理失败。' : '');
      if (/CLOSE_AVAILABLE_ARCHIVE_(?:REF|CURSOR)_(?:EXPIRED|INVALID)|(?:ARCHIVE.*(?:IDENTITY|DIRECTORY|FILE)_CHANGED)/.test(code)) {
        exportNeedsRediscovery = true;
        exportMessage += '请手动重新发现归档后再试。';
      }
    } finally {
      if (current()) { exportController = null; exportRunning = false; renderExport(); }
      else if (serial === exportSerial) {
        exportController = null;
        exportRunning = false;
        renderExport();
      }
    }
  };
  const downloadExport = async () => {
    const receipt = exportReceipt;
    const serial = exportSerial;
    const scope = exportScope;
    if (!receipt || downloadRunning || scopeOf(archiveState) !== scope) return;
    downloadRunning = true;
    renderExport();
    try {
      if (Date.parse(receipt.expires_at) <= Date.now()) throw Object.assign(new Error('导出文件已过期'), { code: 'HISTORY_EXPORT_EXPIRED' });
      const refresh = exportServices.refresh || refreshCloseAvailablePlansDownload;
      const latest = await refresh(receipt);
      if (serial !== exportSerial || scopeOf(archiveState) !== scope || receipt !== exportReceipt) return;
      if (!receiptMatches(latest, { accountId: receipt.account_id, archiveRef: receipt.archive_ref,
        sessionId: receipt.session_id, through: receipt.through, format: receipt.format })
          || latest.export_id !== receipt.export_id || latest.sha256 !== receipt.sha256
          || latest.record_count !== receipt.record_count || latest.byte_count !== receipt.byte_count) {
        throw Object.assign(new Error('下载文件身份发生变化'), { code: 'HISTORY_EXPORT_SCOPE_CHANGED' });
      }
      const link = root.createElement('a');
      link.href = latest.download_url;
      link.download = `aqn-close-available-plans-${latest.export_id}.${latest.format}`;
      root.body?.append(link);
      try { link.click(); } finally { link.remove(); }
      exportMessage = `已请求下载完整文件（${latest.record_count} 条计划，UNVERIFIED）；是否保存由浏览器决定。`;
    } catch (error) {
      if (serial !== exportSerial || scopeOf(archiveState) !== scope) return;
      exportReceipt = null;
      exportFailed = true;
      exportMessage = `下载未开始：${closeAvailableArchiveReasonText(error?.code || 'HISTORY_EXPORT_FAILED')}。请重新生成完整文件。`;
    } finally {
      if (serial === exportSerial) { downloadRunning = false; renderExport(); }
    }
  };
  const paragraph = (text, className = 'field-hint') => {
    const node = root.createElement('p');
    node.className = className;
    node.textContent = text;
    return node;
  };
  const reasonText = (error) => closeAvailableArchiveReasonText(error?.code || error?.message || 'UNKNOWN');
  const query = new CloseAvailableArchiveQuery((state) => {
    archiveState = state;
    const scope = scopeOf(state);
    if (scope !== exportScope) resetExport(scope);
    discover.disabled = !state.accountId || state.directoryLoading;
    discover.textContent = state.directory || state.directoryError || state.needsRediscovery ? '重新发现归档' : '发现归档';
    previous.disabled = state.directoryLoading || state.needsRediscovery || !state.directoryHasPrevious;
    next.disabled = state.directoryLoading || state.needsRediscovery || !state.directory?.next_cursor;
    planPrevious.disabled = state.planLoading || state.needsRediscovery || !state.planHasPrevious;
    planNext.disabled = state.planLoading || state.needsRediscovery || !state.plans?.next_cursor;
    const directory = state.directory;
    const issues = directory?.discovery_issues || [];
    status.setAttribute('role', state.directoryError || issues.length ? 'alert' : 'status');
    status.textContent = !state.accountId ? '当前没有可读取的现金账户。'
      : state.directoryError ? `归档发现失败：${reasonText(state.directoryError)}。请重新发现归档；读取失败不代表没有历史。`
        : state.directoryLoading ? '正在发现归档…'
          : !directory ? '点击“发现归档”开始查询。定位信息短期有效，到期后需重新发现。'
            : `账户 ${directory.account_id} · 第 ${state.directoryPageIndex + 1} 页 · 本次扫描 ${directory.scanned_count} 个目录项。`
              + (directory.readiness === 'UNVERIFIED_BLOCKED' ? '归档读取受阻，不能把空结果视为没有历史。'
                : directory.scan_phase === 'SIDECAR_PREFLIGHT' ? '仍在检查归档附属数据，尚未开放计划读取。'
                  : directory.scan_phase === 'COMPLETE' ? '本轮目录扫描已结束。' : '归档发现尚未完成。')
              + (directory.next_cursor ? '还有未读目录项，可点击“继续发现”。' : '')
              + (issues.length ? ` ${issues.map(closeAvailableArchiveReasonText).join('；')}` : '')
              + ` 定位有效期 ${directory.locator_ttl_seconds} 秒，到期请重新发现。`
              + (state.directoryWindowStartPageIndex > 0 ? '更早页面已移出本地回看范围，可重新发现。' : '');
    archives.replaceChildren();
    for (const archive of directory?.items || []) {
      const row = root.createElement('article');
      row.className = 'card card-muted stack-2';
      const title = root.createElement('h3');
      title.className = 'card-title';
      title.textContent = archive.archive_name;
      row.append(title,
        paragraph(`未验证（UNVERIFIED） · 账户 ${archive.account_id} · 会话 ${archive.session_id ?? '未知'}`),
        paragraph(archive.verification_reasons.map(closeAvailableArchiveReasonText).join('；')));
      if (archive.plan_readable && archive.archive_ref) {
        row.append(paragraph('可读取原计划；缺少独立的历史终态证明，不能据此确认原提交或成交。'));
        const select = root.createElement('button');
        select.type = 'button';
        select.className = 'btn';
        select.textContent = state.selectedArchive?.archive_ref === archive.archive_ref ? '重新查看归档计划' : '查看归档计划';
        select.disabled = state.directoryLoading || state.planLoading || state.needsRediscovery;
        select.addEventListener('click', () => { void query.selectArchive(archive.archive_ref); });
        row.append(select);
      } else {
        row.append(paragraph(`计划不可读：${closeAvailableArchiveReasonText(archive.error_code || 'CLOSE_AVAILABLE_ARCHIVE_UNREADABLE')}。`));
      }
      archives.append(row);
    }
    if (directory && !directory.items.length && !state.directoryError) {
      archives.append(paragraph(directory.readiness === 'UNVERIFIED_BLOCKED'
        ? '当前没有可打开的归档。附属数据问题尚未解决，历史是否完整仍未知。'
        : directory.next_cursor ? '本次扫描页尚无归档条目，请继续发现。'
          : '本页没有归档条目，目录扫描已结束。'));
    }
    planStatus.setAttribute('role', state.planError ? 'alert' : 'status');
    planStatus.textContent = state.planError
      ? `归档计划读取失败：${reasonText(state.planError)}。未将失败当作空计划或确认损坏。`
        + (state.needsRediscovery ? '请点击“重新发现归档”取得新的定位信息。' : '')
      : state.planLoading ? '正在读取归档计划…'
        : state.plans ? `未验证（UNVERIFIED） · ${state.selectedArchive.archive_name} · 会话 ${state.plans.session_id}`
          + ` · 第 ${state.planPageIndex + 1} 页 · 原目录截点 ${state.plans.through.sequence}。`
          + ` ${state.plans.verification_reasons.map(closeAvailableArchiveReasonText).join('；')}`
          + ' 这里只展示原计划，当前金融结果未知。'
          + (state.planWindowStartPageIndex > 0 ? '更早页面已移出回看范围，可重新选择该归档。' : '')
          : '选择可读归档以查看计划。归档记录不会进入当前批次详情或提醒来源。';
    plans.replaceChildren();
    for (const batch of state.plans?.items || []) {
      const row = root.createElement('article');
      row.className = 'card card-muted stack-2';
      row.append(paragraph(`会话 ${state.plans.session_id} · 原记录 ${batch.sequence} · 未验证历史`),
        paragraph(`原命令标识：${batch.command_key === null ? '无法读取' : JSON.stringify(batch.command_key)}`));
      if (batch.summary) {
        const summary = batch.summary;
        row.append(paragraph(`${summary.instrument_count} 个证券：${summary.instruments.join('、') || '无原计划证券'}`
          + (summary.instruments_truncated ? '…（仅显示前 8 个）' : '')
          + `。原持仓 ${closeAvailableQuantityText(summary.initial_held_quantity)}，原计划量 ${closeAvailableQuantityText(summary.planned_quantity)}。`));
        row.append(paragraph(`已接受委托 ${closeAvailableQuantityText(summary.submitted_quantity)}（接受不等于成交）`
          + `，已成交 ${closeAvailableQuantityText(summary.filled_quantity)}，待成交 ${closeAvailableQuantityText(summary.pending_fill_quantity)}`
          + `，终结后未成交 ${closeAvailableQuantityText(summary.terminal_without_fill_quantity)}，本批次未提交余量 ${closeAvailableQuantityText(summary.residual_quantity)}`
          + `，费用 ${closeAvailableFeeText(summary.estimated_fee_total)}。`));
      }
      row.append(paragraph(closeAvailableArchiveReasonText(batch.error_code || 'ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE')));
      const raw = root.createElement('details');
      const heading = root.createElement('summary');
      heading.textContent = '查看原归档返回数据（含逐证券原计划，损坏项除外）';
      const content = root.createElement('pre');
      content.textContent = JSON.stringify(batch, null, 2);
      raw.append(heading, content);
      row.append(raw);
      plans.append(row);
    }
    if (state.plans && !state.plans.items.length) {
      plans.append(paragraph(state.plans.next_cursor
        ? '本次扫描区间没有清仓计划；仍有更早记录，可继续下一页计划。'
        : '本页扫描区间没有清仓计划，已读至归档末尾；金融结果仍未知。'));
    }
    renderExport();
  }, request);
  discover.addEventListener('click', () => { void query.discover(); });
  previous.addEventListener('click', () => { void query.previousDirectoryPage(); });
  next.addEventListener('click', () => { void query.nextDirectoryPage(); });
  planPrevious.addEventListener('click', () => { void query.previousPlanPage(); });
  planNext.addEventListener('click', () => { void query.nextPlanPage(); });
  exportJson.addEventListener('click', () => { void startExport('json'); });
  exportCsv.addEventListener('click', () => { void startExport('csv'); });
  exportCancel.addEventListener('click', () => {
    if (!exportController) return;
    exportMessage = '已请求取消完整导出，等待服务端确认和临时文件清理。';
    exportController.abort();
    renderExport();
  });
  exportDownload.addEventListener('click', () => { void downloadExport(); });
  query.notify();
  return query;
}

function strategyMessagePageDto(value, expectedAccountId, requestCursor) {
  if (!value || typeof value !== 'object' || Array.isArray(value)
      || value.account_id !== expectedAccountId
      || !Array.isArray(value.items)
      || value.items.length > STRATEGY_MESSAGES_PAGE_SIZE
      || !Number.isSafeInteger(value.through_sequence) || value.through_sequence < 0
      || !(value.next_cursor === null
        || (typeof value.next_cursor === 'string' && value.next_cursor.length > 0
          && value.next_cursor.length <= STRATEGY_MESSAGES_CURSOR_MAX_LENGTH
          && value.next_cursor !== requestCursor))) {
    throw Object.assign(new Error('STRATEGY_MESSAGES_PAGE_DTO_INVALID'), { code: 'STRATEGY_MESSAGES_PAGE_DTO_INVALID' });
  }
  if (value.items.length === 0 && value.next_cursor !== null) {
    throw Object.assign(new Error('STRATEGY_MESSAGES_PAGE_CURSOR_WITHOUT_ITEMS'), {
      code: 'STRATEGY_MESSAGES_PAGE_CURSOR_WITHOUT_ITEMS',
    });
  }
  for (const item of value.items) {
    if (!item || typeof item !== 'object' || Array.isArray(item)
        || typeof item.content !== 'string'
        || !item.evidence || typeof item.evidence !== 'object' || Array.isArray(item.evidence)) {
      throw Object.assign(new Error('STRATEGY_MESSAGES_PAGE_ITEM_INVALID'), { code: 'STRATEGY_MESSAGES_PAGE_ITEM_INVALID' });
    }
  }
  return value;
}

function mountStrategyMessagesHistory() {
  const stack = document.querySelector('.stack-4');
  if (!stack || $('strategy-messages-history')) return null;
  const section = document.createElement('section');
  section.className = 'card';
  section.id = 'strategy-messages-history';
  section.innerHTML =
    '<div class="card-header"><div><h2 class="card-title">策略讨论原始记录</h2>' +
    '<p class="card-subtitle">按当前账户读取消息原文与来源 evidence。每页最多 32 条，跨页固定截至序号；筛选或账户变化会清除旧结果。</p></div></div>' +
    '<div class="grid-2"><div class="field"><label for="strategy-messages-channel">频道（选填）</label>' +
    '<input id="strategy-messages-channel" class="input" type="text" maxlength="64" autocomplete="off"></div>' +
    '<div class="field"><label for="strategy-messages-session">会话 ID（留空读取所有会话）</label>' +
    '<input id="strategy-messages-session" class="input" type="text" maxlength="128" autocomplete="off"></div></div>' +
    '<div class="toolbar-inline"><button id="strategy-messages-load" class="btn btn-primary" type="button">读取首屏</button>' +
    '<button id="strategy-messages-previous" class="btn" type="button" disabled>上一页</button>' +
    '<span id="strategy-messages-page-status" class="field-hint" aria-live="polite">等待账户状态</span>' +
    '<button id="strategy-messages-next" class="btn" type="button" disabled>下一页</button></div>' +
    '<p id="strategy-messages-status" class="field-hint" role="status" aria-live="polite"></p>' +
    '<div id="strategy-messages-items" class="stack-2" aria-live="polite"></div>' +
    '<div class="toolbar-inline"><label for="strategy-messages-export-format">完整档案格式</label>' +
    '<select id="strategy-messages-export-format" class="input"><option value="json">JSON</option><option value="csv">CSV</option></select>' +
    '<button id="strategy-messages-export" class="btn btn-primary" type="button">导出完整讨论档案</button>' +
    '<button id="strategy-messages-export-cancel" class="btn" type="button" hidden disabled>取消导出</button>' +
    '<a id="strategy-messages-export-download" class="btn" hidden>下载完整讨论档案</a></div>' +
    '<p id="strategy-messages-export-status" class="field-hint" role="status" aria-live="polite">导出由服务端逐页构建并核验；浏览器不会一次性读取全部消息。</p>' +
    '<p class="field-hint">服务端限制为 100,000 条或 64 MiB；超限时导出失败，不提供截断文件。JSON 保留消息正文与 evidence。</p>';
  const accountReviewBlock = $('account-review-block');
  stack.insertBefore(section, accountReviewBlock || stack.firstElementChild?.nextElementSibling || null);

  const state = {
    accountId: '', filters: { channel: '', session_id: '*' },
    loading: false, pendingIndex: null, result: null, error: null, notice: '',
    pageIndex: 0, pageCursors: [null], throughSequence: null,
    requestId: 0, controller: null,
  };
  const exportState = {
    busy: false, controller: null, exportId: null, prepared: null, captured: null,
    requestId: 0, scopeChanged: false,
  };
  const status = $('strategy-messages-status');
  const exportStatus = $('strategy-messages-export-status');
  const pageStatus = $('strategy-messages-page-status');
  const itemsHost = $('strategy-messages-items');
  const loadButton = $('strategy-messages-load');
  const previousButton = $('strategy-messages-previous');
  const nextButton = $('strategy-messages-next');
  const exportButton = $('strategy-messages-export');
  const exportCancelButton = $('strategy-messages-export-cancel');
  const exportLink = $('strategy-messages-export-download');

  function setExportStatus(message) {
    if (exportStatus) exportStatus.textContent = message;
  }

  function clearExportDownload(message = null) {
    exportState.prepared = null;
    exportState.captured = null;
    if (exportLink) {
      exportLink.hidden = true;
      exportLink.removeAttribute('href');
      exportLink.removeAttribute('download');
    }
    if (message) setExportStatus(message);
  }

  function syncExportControls() {
    const locked = exportState.busy;
    for (const id of ['strategy-messages-channel', 'strategy-messages-session', 'strategy-messages-export-format']) {
      const input = section.querySelector(`#${id}`);
      if (input) input.disabled = locked;
    }
    if (exportButton) exportButton.disabled = !state.accountId || locked;
    if (exportCancelButton) {
      exportCancelButton.hidden = !locked;
      exportCancelButton.disabled = !locked || exportState.controller?.signal.aborted;
    }
    if (exportLink) exportLink.hidden = !exportState.prepared;
  }

  function stopOutstandingRequest() {
    state.requestId += 1;
    state.controller?.abort();
    state.controller = null;
    state.loading = false;
    state.pendingIndex = null;
  }

  function clearPages() {
    state.result = null;
    state.error = null;
    state.pageIndex = 0;
    state.pageCursors = [null];
    state.throughSequence = null;
  }

  function render() {
    if (status) {
      status.textContent = state.error
        ? state.error
        : state.notice;
      status.setAttribute('role', state.error ? 'alert' : 'status');
    }
    if (pageStatus) {
      pageStatus.textContent = state.result
        ? `账户 ${state.result.account_id} · 第 ${state.pageIndex + 1} 页 · ${state.result.items.length} 条 · 固定截至序号 ${state.result.through_sequence}`
          + (state.loading ? ` · 正在读取第 ${(state.pendingIndex ?? state.pageIndex) + 1} 页` : '')
        : state.loading ? '正在读取首屏…' : '暂无已读取页面';
    }
    if (loadButton) loadButton.disabled = !state.accountId || state.loading;
    if (previousButton) previousButton.disabled = state.loading || !state.result || state.pageIndex <= 0;
    if (nextButton) nextButton.disabled = state.loading || !state.result || state.result.next_cursor === null;
    syncExportControls();
    if (!itemsHost) return;
    itemsHost.replaceChildren();
    if (!state.result) {
      const empty = document.createElement('p');
      empty.textContent = state.accountId
        ? (state.loading ? '正在向服务请求策略讨论首屏。' : '当前没有可显示的消息页。')
        : '当前账户未就绪，不能读取策略讨论记录。';
      itemsHost.append(empty);
      return;
    }
    for (const message of state.result.items) {
      const card = document.createElement('details');
      card.className = 'card card-muted';
      const summary = document.createElement('summary');
      const sender = message.sender_name || message.sender_id || message.sender_type || '发言者未知';
      summary.textContent = `${sender} · ${message.created_at || '时间未知'} · ${message.channel || '频道未知'} · ${message.status || '状态未知'}`;
      const metadata = document.createElement('p');
      metadata.textContent = `消息 ${message.message_id || 'ID 未提供'} · 会话 ${message.session_id || '未提供'} · 发言者 ${message.sender_type || '未提供'} / ${message.sender_id || '未提供'}`;
      const contentLabel = document.createElement('h3');
      contentLabel.textContent = '完整正文';
      const content = document.createElement('pre');
      content.style.whiteSpace = 'pre-wrap';
      content.style.overflowWrap = 'anywhere';
      content.textContent = message.content;
      const evidenceLabel = document.createElement('h3');
      evidenceLabel.textContent = '来源 evidence';
      const evidence = document.createElement('pre');
      evidence.style.whiteSpace = 'pre-wrap';
      evidence.style.overflowWrap = 'anywhere';
      evidence.textContent = JSON.stringify(message.evidence, null, 2);
      const rawDetails = document.createElement('details');
      const rawSummary = document.createElement('summary');
      rawSummary.textContent = '完整原始消息 DTO';
      const rawDto = document.createElement('pre');
      rawDto.style.whiteSpace = 'pre-wrap';
      rawDto.style.overflowWrap = 'anywhere';
      rawDto.textContent = JSON.stringify(message, null, 2);
      rawDetails.append(rawSummary, rawDto);
      card.append(summary, metadata, contentLabel, content, evidenceLabel, evidence, rawDetails);
      itemsHost.append(card);
    }
    if (!state.result.items.length) {
      const empty = document.createElement('p');
      empty.textContent = '此筛选下服务返回 0 条消息；没有用最近 160 条窗口补充。';
      itemsHost.append(empty);
    }
  }

  function unavailableText(error) {
    const code = error?.code || error?.body?.code || error?.body?.error || '';
    const reason = code || (Number.isInteger(error?.status) ? `HTTP ${error.status}` : '本地服务无响应');
    const missingInterface = error?.status === 404 || error?.status === 405
      || /(?:UNKNOWN.*ACTION|ACTION.*(?:NOT_FOUND|NOT_SUPPORTED|UNSUPPORTED|UNAVAILABLE)|NOT_IMPLEMENTED|STRATEGY_MESSAGES_PAGE_UNAVAILABLE)/i.test(String(code));
    return missingInterface
      ? `策略讨论历史不可用：当前服务没有提供 strategy_messages_page 读取接口（${reason}）。没有回退到最近 160 条窗口。`
      : `策略讨论历史读取失败，当前页不可用（${reason}）。没有回退到最近 160 条窗口。`;
  }

  async function readPage(index, cursor, { reset = false } = {}) {
    if (!state.accountId || state.loading) return;
    if (reset) {
      stopOutstandingRequest();
      clearPages();
    }
    const requestAccountId = state.accountId;
    const requestFilters = { ...state.filters };
    const requestId = ++state.requestId;
    const controller = new AbortController();
    state.controller = controller;
    state.loading = true;
    state.pendingIndex = index;
    state.error = null;
    state.notice = '';
    render();
    const payload = { limit: STRATEGY_MESSAGES_PAGE_SIZE, cursor };
    if (requestFilters.session_id) payload.session_id = requestFilters.session_id;
    if (requestFilters.channel) payload.channel = requestFilters.channel;
    try {
      const response = await post('/api/workbench/strategy_messages_page', payload, {
        signal: controller.signal,
        timeoutMs: STRATEGY_MESSAGES_PAGE_TIMEOUT_MS,
      });
      if (requestId !== state.requestId || requestAccountId !== state.accountId
          || JSON.stringify(requestFilters) !== JSON.stringify(state.filters)) return;
      const page = strategyMessagePageDto(response, requestAccountId, cursor);
      if (index > 0 && page.through_sequence !== state.throughSequence) {
        throw Object.assign(new Error('STRATEGY_MESSAGES_PAGE_SCOPE_CHANGED'), { code: 'STRATEGY_MESSAGES_PAGE_SCOPE_CHANGED' });
      }
      if (page.next_cursor !== null && state.pageCursors.slice(0, index + 1).includes(page.next_cursor)) {
        throw Object.assign(new Error('STRATEGY_MESSAGES_PAGE_CURSOR_REPEATED'), { code: 'STRATEGY_MESSAGES_PAGE_CURSOR_REPEATED' });
      }
      state.result = page;
      state.pageIndex = index;
      state.pageCursors[index] = cursor;
      state.throughSequence = page.through_sequence;
      state.error = null;
    } catch (error) {
      if (requestId !== state.requestId || requestAccountId !== state.accountId
          || controller.signal.aborted) return;
      state.error = unavailableText(error);
    } finally {
      if (requestId === state.requestId) {
        state.loading = false;
        state.pendingIndex = null;
        state.controller = null;
        render();
      }
    }
  }

  function updateFilters() {
    const nextFilters = strategyMessageFilters(section);
    if (nextFilters.channel === state.filters.channel && nextFilters.session_id === state.filters.session_id) return;
    if (exportState.busy) {
      exportState.scopeChanged = true;
      exportState.controller?.abort();
    }
    clearExportDownload('筛选条件已改变；已移除旧范围的导出下载入口。');
    stopOutstandingRequest();
    state.filters = nextFilters;
    clearPages();
    state.error = null;
    state.notice = state.accountId
      ? '筛选条件已改变；旧消息页和游标已清除，点击“读取首屏”加载新范围。'
      : '筛选条件已保存；当前账户就绪后才能读取消息。';
    render();
  }

  section.querySelector('#strategy-messages-load')?.addEventListener('click', () => readPage(0, null, { reset: true }));
  previousButton?.addEventListener('click', () => {
    const targetIndex = state.pageIndex - 1;
    if (targetIndex < 0 || typeof state.pageCursors[targetIndex] === 'undefined') return;
    readPage(targetIndex, state.pageCursors[targetIndex]);
  });
  nextButton?.addEventListener('click', () => {
    const cursor = state.result?.next_cursor;
    if (typeof cursor !== 'string' || !cursor) return;
    const targetIndex = state.pageIndex + 1;
    state.pageCursors[targetIndex] = cursor;
    readPage(targetIndex, cursor);
  });
  for (const id of ['strategy-messages-channel', 'strategy-messages-session']) {
    section.querySelector(`#${id}`)?.addEventListener('input', updateFilters);
    section.querySelector(`#${id}`)?.addEventListener('change', updateFilters);
  }
  section.querySelector('#strategy-messages-export-format')?.addEventListener('change', () => {
    if (exportState.prepared
        && section.querySelector('#strategy-messages-export-format')?.value !== exportState.prepared.format) {
      clearExportDownload('导出格式已改变；已移除先前格式的下载入口。');
    }
  });

  function exportProgressMessage(progress) {
    if (progress.phase === 'CLEANUP_PENDING') return '取消已受理；服务端正在删除部分临时导出文件…';
    const bytes = `${(progress.bytes_written / (1024 * 1024)).toFixed(2)}/${(progress.max_bytes / (1024 * 1024)).toFixed(0)} MiB`;
    if (progress.phase === 'READING') {
      return `服务端正在逐页读取并写入讨论档案：${progress.pages_read} 页、${progress.records_written} 条、${bytes}。`;
    }
    if (progress.phase === 'FINALIZING') {
      return `服务端正在校验完整文件：${progress.pages_read} 页、${progress.records_written} 条、${bytes}。`;
    }
    if (progress.phase === 'READY') return '服务端已完成完整文件校验，正在确认下载身份…';
    return `服务端导出状态 ${progress.status || progress.phase}：${progress.pages_read} 页、${progress.records_written} 条。`;
  }

  async function startStrategyMessagesExport() {
    if (exportState.busy || !state.accountId) return;
    const format = section.querySelector('#strategy-messages-export-format')?.value;
    const captured = {
      accountId: state.accountId,
      filters: { ...state.filters },
      format,
    };
    const requestId = ++exportState.requestId;
    const controller = new AbortController();
    exportState.busy = true;
    exportState.controller = controller;
    exportState.exportId = null;
    exportState.scopeChanged = false;
    clearExportDownload();
    setExportStatus('正在请求服务端逐页生成完整讨论档案…');
    syncExportControls();
    try {
      const receipt = await prepareStrategyMessagesDownload(
        captured.accountId,
        captured.filters,
        captured.format,
        {
          signal: controller.signal,
          onJobCreated(exportId) {
            if (requestId !== exportState.requestId) return;
            exportState.exportId = exportId;
            syncExportControls();
          },
          onProgress(progress) {
            if (requestId === exportState.requestId) setExportStatus(exportProgressMessage(progress));
          },
        },
      );
      if (requestId !== exportState.requestId) return;
      if (exportState.scopeChanged || state.accountId !== captured.accountId
          || !sameStrategyMessageFilters(strategyMessageFilters(section), captured.filters)) {
        throw Object.assign(new Error('HISTORY_EXPORT_SCOPE_CHANGED'), { code: 'HISTORY_EXPORT_SCOPE_CHANGED' });
      }
      if (!receipt || receipt.export_kind !== 'strategy_messages'
          || receipt.account_id !== captured.accountId || receipt.format !== captured.format
          || receipt.through_sequence === null || receipt.complete !== true
          || !receipt.filters || !sameStrategyMessageFilters(receipt.filters, captured.filters)) {
        throw Object.assign(new Error('HISTORY_EXPORT_RESPONSE_INVALID'), { code: 'HISTORY_EXPORT_RESPONSE_INVALID' });
      }
      exportState.prepared = receipt;
      exportState.captured = captured;
      exportLink.href = receipt.download_url;
      exportLink.download = `aqn-strategy-discussion-${receipt.through_sequence}.${receipt.format}`;
      exportLink.textContent = `下载完整档案（${receipt.record_count} 条）`;
      exportLink.hidden = false;
      setExportStatus(`完整讨论档案已准备：账户 ${receipt.account_id} · ${receipt.record_count} 条 · ${(receipt.byte_count / 1024).toFixed(1)} KiB · 固定截至序号 ${receipt.through_sequence}。点击下载后由浏览器接收；页面不声称文件已保存。`);
      notice('完整讨论档案已准备', '点击“下载完整档案”发起真实文件下载；浏览器是否保存由浏览器管理。');
    } catch (error) {
      if (requestId !== exportState.requestId) return;
      if (exportState.scopeChanged || state.accountId !== captured.accountId
          || !sameStrategyMessageFilters(strategyMessageFilters(section), captured.filters)) {
        clearExportDownload('导出期间账户或筛选范围已变化；未开放该任务的下载入口。');
      } else if (error?.code === 'HISTORY_EXPORT_CANCELLED') {
        setExportStatus(error.cleanup_status === 'COMPLETE'
          ? '已取消完整讨论导出并确认临时文件已清理；没有开放下载。'
          : '导出已取消；没有开放下载。');
      } else if (error?.code === 'HISTORY_EXPORT_CANCEL_UNCONFIRMED') {
        setExportStatus(error.server_job_created === false || !exportState.exportId
          ? '取消时未取得服务端任务编号，无法确认任务是否已创建或清理；没有开放下载，未完成任务会按服务端期限清理。'
          : '服务端未确认取消或临时文件清理完成；没有开放下载，未完成任务会按服务端期限清理。');
      } else if (error?.code === 'HISTORY_EXPORT_CLEANUP_FAILED') {
        setExportStatus(`服务端已撤销下载入口，但临时文件清理失败（${error.cleanup_error_code || 'HISTORY_EXPORT_CLEANUP_FAILED'}）；没有开放下载。`);
      } else if (['HISTORY_EXPORT_RECORD_LIMIT', 'HISTORY_EXPORT_BYTE_LIMIT'].includes(error?.code)) {
        setExportStatus(`完整讨论档案超过服务端上限（100,000 条或 64 MiB；${error.code}）；未生成或开放截断文件。`);
      } else {
        const code = error?.code || 'HISTORY_EXPORT_FAILED';
        const cleanup = error?.cleanup_status === 'PENDING' ? ' 服务端仍在清理临时文件。'
          : error?.cleanup_status === 'FAILED' ? ` 临时文件清理失败（${error.cleanup_error_code || 'HISTORY_EXPORT_CLEANUP_FAILED'}）。`
            : error?.cleanup_status === 'COMPLETE' ? ' 服务端已清理临时文件。' : '';
        setExportStatus(`完整讨论导出失败：${error?.message || code}（${code}）；未开放部分文件下载。${cleanup}`);
        notice('完整讨论导出失败', `${error?.message || code}（${code}）`);
      }
    } finally {
      if (requestId === exportState.requestId) {
        exportState.busy = false;
        exportState.controller = null;
        exportState.exportId = null;
        exportState.scopeChanged = false;
        syncExportControls();
      }
    }
  }

  exportButton?.addEventListener('click', () => { void startStrategyMessagesExport(); });
  exportCancelButton?.addEventListener('click', () => {
    if (!exportState.controller || exportState.controller.signal.aborted) return;
    exportState.controller.abort();
    exportCancelButton.disabled = true;
    setExportStatus(exportState.exportId
      ? '正在请求服务端取消讨论导出并确认临时文件清理…'
      : '正在取消导出请求；尚未取得任务编号，页面会等待服务端确认任务和清理状态…');
  });
  exportLink?.addEventListener('click', (event) => {
    const receipt = exportState.prepared;
    const captured = exportState.captured;
    if (!receipt || !captured) {
      event.preventDefault();
      return;
    }
    if (Date.parse(receipt.expires_at) <= Date.now()) {
      event.preventDefault();
      clearExportDownload('服务端完整讨论临时文件已过期，请重新生成档案。');
      return;
    }
    if (state.accountId !== captured.accountId
        || !sameStrategyMessageFilters(strategyMessageFilters(section), captured.filters)
        || section.querySelector('#strategy-messages-export-format')?.value !== captured.format
        || receipt.export_kind !== 'strategy_messages'
        || receipt.through_sequence === null) {
      event.preventDefault();
      clearExportDownload('账户、筛选或文件身份已变化；未启动下载。请重新生成完整讨论档案。');
      return;
    }
    setExportStatus(`已请求下载完整讨论档案：${receipt.record_count} 条，固定截至序号 ${receipt.through_sequence}。浏览器接收和保存状态由浏览器管理。`);
  });

  render();
  return {
    setAccountId(accountId) {
      const next = typeof accountId === 'string' ? accountId : '';
      if (next === state.accountId) return;
      if (exportState.busy) {
        exportState.scopeChanged = true;
        exportState.controller?.abort();
      }
      clearExportDownload('账户已切换；已撤销原账户讨论导出下载入口。');
      stopOutstandingRequest();
      state.accountId = next;
      state.filters = strategyMessageFilters(section);
      clearPages();
      state.notice = next ? '账户已切换；已清除原账户内容，正在读取新账户首屏。' : '当前账户未就绪；策略讨论历史不可用。';
      render();
      if (next) readPage(0, null, { reset: true });
    },
  };
}

function setHistoryExportStatus(message) {
  const status = $('history-export-status');
  if (status) status.textContent = message;
}

function clearPreparedHistoryDownload(message = null) {
  const hadPreparedDownload = !!preparedHistoryDownload;
  preparedHistoryDownload = null;
  const link = $('download-history-export');
  if (link) {
    link.hidden = true;
    link.removeAttribute('href');
    link.removeAttribute('download');
  }
  if (hadPreparedDownload && message) setHistoryExportStatus(message);
}

function exposePreparedHistoryDownload(receipt) {
  const link = $('download-history-export');
  const extension = receipt.format === 'json' ? 'json' : 'csv';
  const filename = `aqn-event-history-${receipt.through_event_id}.${extension}`;
  preparedHistoryDownload = { ...receipt, filename };
  if (!link) return;
  link.href = receipt.download_url;
  link.download = filename;
  link.textContent = `下载完整 ${extension.toUpperCase()} 文件（${receipt.record_count} 条）`;
  link.hidden = false;
}

function cancelHistoryExport() {
  if (!historyExportController) return;
  if (historyExportController.signal.aborted) return;
  if (historyExportMode === 'server' && !historyExportJobId) {
    historyExportController.abort();
    setHistoryExportStatus('正在取消服务端导出请求；尚未取得任务编号，页面无法确认临时任务已清理。');
    return;
  }
  if (historyExportMode !== 'server' && historyExportFinalizing) return;
  historyExportController.abort();
  const cancel = $('cancel-history-export');
  if (cancel) cancel.disabled = true;
  setHistoryExportStatus(historyExportMode === 'server'
    ? '正在请求服务端取消；下载入口会立即撤销，并核对部分临时文件清理状态…'
    : '正在取消导出并丢弃未提交文件…');
}

function renderHistoryPagination(snapshot, query) {
  const count = snapshot?.events?.length ?? 0;
  const pagination = $('history-pagination');
  if (pagination) pagination.hidden = !snapshot
    || (!snapshot.has_previous && !snapshot.page_has_more && !snapshot.has_earlier_pages);
  const first = count ? snapshot.events[0].event_id : 0;
  const last = count ? snapshot.events[count - 1].event_id : 0;
  const status = $('history-page-status');
  if (status) status.textContent = snapshot
    ? '第 ' + ((snapshot.page_index ?? 0) + 1) + ' 页 · 本页 ' + count + ' 条 · 事件 ' + first + '–' + last
      + ' · 固定截至事件 ' + snapshot.through_event_id + ' · 每页最多 ' + HISTORY_PAGE_SIZE + ' 条'
      + (snapshot.has_earlier_pages ? ' · 更早页游标已释放，请回到历史首页重新遍历' : '')
    : '0 条';
  const previous = $('history-previous-page');
  const next = $('history-next-page');
  const firstPage = $('history-first-page');
  if (previous) previous.disabled = query.loading || historyExportBusy || !historyFiltersMatchSnapshot(snapshot) || !snapshot?.has_previous;
  if (next) next.disabled = query.loading || historyExportBusy || !historyFiltersMatchSnapshot(snapshot) || !snapshot?.page_has_more;
  if (firstPage) {
    firstPage.hidden = !snapshot?.has_earlier_pages;
    firstPage.disabled = query.loading || historyExportBusy || !historyFiltersMatchSnapshot(snapshot) || !snapshot?.has_earlier_pages;
  }
  return snapshot?.events ?? [];
}

function renderQuery(query) {
  const host = $('history-events');
  if (!host) return;
  if (HISTORY_INVALIDATING_QUERY_ERRORS.has(query.error?.code)) {
    clearPreparedHistoryDownload('历史来源范围或完整性证明已失效；已移除临时导出下载入口。');
  }
  const visibleEvents = renderHistoryPagination(query.result && !query.error ? query.result : null, query);
  $('query-history').disabled = !query.accountId || query.loading || historyExportBusy;
  for (const id of ['export-query-json', 'export-query-csv']) {
    $(id).disabled = query.loading || historyExportBusy || !query.result || Boolean(query.error)
      || !historyFiltersMatchSnapshot(query.result);
  }
  const exportDelivery = $('history-export-delivery');
  if (exportDelivery) exportDelivery.disabled = query.loading || historyExportBusy;
  for (const [, id] of HISTORY_FILTER_FIELDS) {
    if ($(id)) $(id).disabled = historyExportBusy;
  }
  const cancelExport = $('cancel-history-export');
  if (cancelExport) {
    cancelExport.hidden = !historyExportBusy;
    cancelExport.disabled = !historyExportBusy || (historyExportMode === 'server'
      ? (!historyExportJobId || historyExportController?.signal.aborted)
      : historyExportFinalizing);
  }
  if (query.result && !historyFiltersMatchSnapshot(query.result) && !historyExportBusy) {
    setHistoryExportStatus('筛选条件已改变；重新查询后才能导出完整的新范围。');
  }
  if (!query.accountId) {
    host.textContent = '打开现金 Paper 账户后可查询跨源事件历史。';
  } else if (query.loading) {
    host.textContent = query.result
      ? '正在读取固定账户、事件代际与截至事件 ' + query.result.through_event_id + ' 的另一页…'
      : '正在核对来源并读取第一页…';
  } else if (query.error?.code === 'HISTORY_EVENT_INDEX_NOT_READY') {
    host.textContent = query.error.message;
  } else if (query.error) {
    host.textContent = `查询失败：${query.error.message}（${query.error.code || 'HISTORY_UNAVAILABLE'}）`;
  } else if (!query.result) {
    host.textContent = '选择筛选条件后查询。未设置日期时也保留日期未知的记录。';
  } else {
    const snapshot = query.result;
    host.replaceChildren();
    const summary = document.createElement('p');
    summary.textContent = `账户 ${snapshot.account_id} · 当前页 ${snapshot.record_count} 条 · 固定截至事件 ${snapshot.through_event_id}`;
    host.append(summary);
    for (const event of visibleEvents) {
      const item = document.createElement('details');
      item.className = 'card card-muted';
      const title = document.createElement('summary');
      title.textContent = `${eventTypeMeta(event.type).label} · ${event.symbol || '—'} · ${event.occurred_at || '发生时间未知'}${event.payload.fee == null ? '' : ` · 费用 ${event.payload.fee}`}`;
      const detail = document.createElement('pre');
      detail.style.whiteSpace = 'pre-wrap';
      detail.textContent = JSON.stringify({
        event_id: event.event_id, trading_day: event.trading_day, time_basis: event.time_basis,
        recorded_at: event.recorded_at, source: event.source, source_seq: event.source_seq,
        digest: event.digest, cache_integrity: event.cache_integrity,
        round_key: event.round_key, task_key: event.task_key,
        references: event.references, payload: event.payload,
      }, null, 2);
      item.append(title, detail);
      host.append(item);
    }
    if (!snapshot.events.length) {
      const empty = document.createElement('p');
      empty.textContent = '当前筛选没有匹配事件；日期筛选只包含有明确交易日的记录。';
      host.append(empty);
    }
  }
}

const historyQuery = new PaperHistoryQuery(renderQuery);
if ($('history-event-type')) {
  for (const type of EVENT_TYPES) {
    const option = document.createElement('option');
    option.value = type;
    option.textContent = eventTypeMeta(type).label;
    $('history-event-type').append(option);
  }
}
function populateFilterOptions(id, options) {
  for (const optionData of options) {
    const option = document.createElement('option');
    option.value = optionData.value;
    option.textContent = optionData.label;
    $(id).append(option);
  }
}
populateFilterOptions('history-role', ROLE_OPTIONS);
populateFilterOptions('history-result', RESULT_OPTIONS);
populateFilterOptions('history-severity', SEVERITY_OPTIONS);
$('query-history')?.addEventListener('click', () => {
  if (historyExportBusy) return;
  clearPreparedHistoryDownload('正在重新查询历史范围；已移除旧导出文件下载入口。');
  return historyQuery.query(currentHistoryFilters());
});
$('history-previous-page')?.addEventListener('click', () => {
  return historyQuery.previousPage();
});
$('history-first-page')?.addEventListener('click', () => {
  return historyQuery.returnToFirstPage();
});
$('history-next-page')?.addEventListener('click', () => {
  return historyQuery.nextPage();
});

for (const [, id] of HISTORY_FILTER_FIELDS) {
  for (const eventName of ['input', 'change']) {
    $(id)?.addEventListener(eventName, () => {
      clearPreparedHistoryDownload();
      renderQuery(historyQuery);
    });
  }
}

async function startHistoryExport(format) {
  if (historyExportBusy || historyQuery.loading || historyQuery.error || !historyQuery.result
      || !historyFiltersMatchSnapshot(historyQuery.result)) {
    setHistoryExportStatus('请先完成与当前筛选条件一致的历史查询。');
    return;
  }
  clearPreparedHistoryDownload();
  const snapshot = historyQuery.result;
  const controller = new AbortController();
  historyExportController = controller;
  const serverDownloadSelected = $('history-export-delivery')?.value === 'server-download';
  historyExportMode = serverDownloadSelected ? 'server' : 'picker';
  historyExportJobId = null;
  historyExportBusy = true;
  historyExportFinalizing = false;
  setHistoryExportStatus(serverDownloadSelected
    ? '正在按所选方式向服务端准备固定范围文件…'
    : '正在准备固定范围导出并选择保存位置…');
  renderQuery(historyQuery);
  try {
    const onProgress = (progress) => {
      historyExportFinalizing = progress.phase === 'FINALIZING' || progress.phase === 'READY';
      if (historyExportMode === 'server') {
        if (progress.phase === 'CLEANUP_PENDING') {
          setHistoryExportStatus('取消已受理，服务端已撤销下载入口，正在清理部分临时文件…');
          const cancel = $('cancel-history-export');
          if (cancel) cancel.disabled = true;
          return;
        }
        const size = (progress.bytes_written / (1024 * 1024)).toFixed(2);
        const maxSize = (progress.max_bytes / (1024 * 1024)).toFixed(0);
        if (progress.phase === 'READING') {
          setHistoryExportStatus(`服务端正在准备固定范围文件：已读取 ${progress.pages_read} 页、写入 ${progress.records_written} 条、${size}/${maxSize} MiB。`);
        } else if (progress.phase === 'FINALIZING') {
          setHistoryExportStatus(`服务端正在完成文件校验：已读取 ${progress.pages_read} 页、写入 ${progress.records_written} 条。`);
        } else if (progress.phase === 'READY') {
          setHistoryExportStatus('完整文件已在服务端准备完成，正在开放下载入口…');
        }
      } else if (progress.phase === 'COUNTING') {
        setHistoryExportStatus(`正在核对固定范围：已读取 ${progress.pages} 页、${progress.records} 条；未开始写入。`);
      } else if (progress.phase === 'WRITING' && Number.isSafeInteger(progress.total_records)) {
        setHistoryExportStatus(`正在写入 ${progress.records} / ${progress.total_records} 条；已核对 ${progress.pages} 页。`);
      } else if (progress.phase === 'WRITING') {
        setHistoryExportStatus(`正在逐页写入固定范围：已写入 ${progress.records} 条，读取 ${progress.pages} 页。`);
      } else if (progress.phase === 'FINALIZING') {
        setHistoryExportStatus('所有页面已核对并写入，正在提交完整文件…');
      }
      const cancel = $('cancel-history-export');
      if (cancel) cancel.disabled = historyExportMode === 'server'
        ? (!historyExportJobId || historyExportController?.signal.aborted)
        : historyExportFinalizing;
    };

    const prepareServerFallback = async ({ selectedByUser = false } = {}) => {
      historyExportMode = 'server';
      setHistoryExportStatus(selectedByUser
        ? '正在向服务端准备固定范围临时文件，完成后可通过浏览器下载…'
        : '浏览器未提供流式文件保存能力，正在向服务端准备固定范围临时文件…');
      renderQuery(historyQuery);
      return preparePaperHistoryDownload(snapshot, format, {
        signal: controller.signal,
        onJobCreated(exportId) {
          historyExportJobId = exportId;
          const cancel = $('cancel-history-export');
          if (cancel) cancel.disabled = controller.signal.aborted;
        },
        onProgress,
      });
    };

    let receipt;
    if (serverDownloadSelected) {
      receipt = await prepareServerFallback({ selectedByUser: true });
    } else if (typeof globalThis.window?.showSaveFilePicker !== 'function') {
      receipt = await prepareServerFallback();
    } else {
      try {
        receipt = await exportPaperHistory(snapshot, format, { signal: controller.signal, onProgress });
      } catch (error) {
        if (error?.code !== 'HISTORY_STREAM_EXPORT_UNAVAILABLE') throw error;
        receipt = await prepareServerFallback();
      }
    }

    if (historyExportMode === 'server') {
      const currentSnapshot = historyQuery.result;
      const capturedProofStatus = snapshot.source_projection?.status ?? null;
      const currentProofStatus = currentSnapshot?.source_projection?.status ?? null;
      if (historyQuery.accountId !== snapshot.account_id
          || historyQuery.error
          || currentSnapshot !== snapshot
          || currentProofStatus !== capturedProofStatus
          || !historyFiltersMatchSnapshot(snapshot)) {
        throw Object.assign(new Error('历史账户、筛选条件或来源所有者证明已变化。'), { code: 'HISTORY_EXPORT_SCOPE_CHANGED' });
      }
      exposePreparedHistoryDownload(receipt);
      setHistoryExportStatus(`完整文件已准备：${receipt.record_count} 条、${(receipt.byte_count / 1024).toFixed(1)} KiB，固定截至事件 ${receipt.through_event_id}。点击“下载完整文件”后将发起浏览器下载；保存状态由浏览器管理。`);
      notice('完整文件已准备', '点击“下载完整文件”开始接收文件；页面不会把下载启动当作保存完成。');
    } else {
      setHistoryExportStatus(`导出完成：${receipt.record_count} 条，账户 ${receipt.account_id}，固定截至事件 ${receipt.through_event_id}。`);
      notice('导出完成', `固定范围共 ${receipt.record_count} 条；数据已逐页核验并完整写入。`);
    }
  } catch (error) {
    if (error?.code === 'HISTORY_EXPORT_CANCEL_UNCONFIRMED') {
      setHistoryExportStatus(error.cleanup_status === 'PENDING'
        ? '服务端已撤销下载入口，但仍未确认临时文件清理完成；没有开放下载，服务端会继续清理。'
        : '未能确认服务端取消；没有下载入口，未完成的临时任务会按服务端期限清理。');
    } else if (error?.code === 'HISTORY_EXPORT_CLEANUP_FAILED') {
      setHistoryExportStatus('服务端已撤销下载入口，但清理部分临时文件失败；没有开放下载，请检查服务端清理状态。');
    } else if (error?.code === 'HISTORY_EXPORT_SCOPE_CHANGED') {
      setHistoryExportStatus('导出期间账户、筛选条件或来源所有者证明已变化；未开放该文件的下载入口。');
    } else if (error?.code === 'HISTORY_EXPORT_CANCELLED'
        || (historyExportMode === 'picker' && controller.signal.aborted)) {
      setHistoryExportStatus(historyExportMode === 'server'
        ? error?.server_job_created === false
          ? '已取消导出；尚未创建服务端任务或临时文件。'
          : '服务端已确认取消导出并删除部分临时文件；未开放下载。'
        : '已取消导出；未提交的文件已丢弃，不视为完整导出。');
    } else if (error?.name === 'AbortError') {
      setHistoryExportStatus('已取消保存位置选择；尚未创建导出文件。');
    } else {
      const code = error?.code || 'HISTORY_EXPORT_FAILED';
      const cleanupNote = error?.cleanup_status === 'PENDING'
        ? '临时文件清理仍在进行。'
        : error?.cleanup_status === 'FAILED'
          ? `临时文件清理失败（${error?.cleanup_error_code || 'HISTORY_EXPORT_CLEANUP_FAILED'}）。`
          : error?.cleanup_status === 'COMPLETE' ? '临时文件已清理。' : '';
      setHistoryExportStatus(historyExportMode === 'server'
        ? `服务端准备完整文件失败：${error?.message || code}（${code}）；没有开放部分文件下载。${cleanupNote}`
        : `导出失败：${error?.message || code}（${code}）；未报告部分文件为成功。`);
      notice(historyExportMode === 'server' ? '完整文件准备失败' : '导出失败', `${error?.message || code}（${code}）`);
    }
  } finally {
    historyExportBusy = false;
    historyExportFinalizing = false;
    historyExportController = null;
    historyExportMode = null;
    historyExportJobId = null;
    renderQuery(historyQuery);
  }
}

$('download-history-export')?.addEventListener('click', (event) => {
  if (!preparedHistoryDownload) {
    event.preventDefault();
    return;
  }
  if (Date.parse(preparedHistoryDownload.expires_at) <= Date.now()) {
    event.preventDefault();
    clearPreparedHistoryDownload();
    setHistoryExportStatus('服务端临时导出文件已过期，请重新生成完整文件。');
    return;
  }
  setHistoryExportStatus(`下载已开始：${preparedHistoryDownload.record_count} 条，固定截至事件 ${preparedHistoryDownload.through_event_id}。浏览器接收和保存状态由浏览器管理，页面不会将下载启动报告为已保存。`);
});

for (const format of ['json', 'csv']) {
  $('export-query-' + format)?.addEventListener('click', () => { void startHistoryExport(format); });
}
$('cancel-history-export')?.addEventListener('click', cancelHistoryExport);

function emptyCta(state) {
  const wrap = document.createElement('div');
  wrap.style.display = 'flex';
  wrap.style.gap = 'var(--space-2)';
  wrap.style.justifyContent = 'center';
  wrap.style.marginTop = 'var(--space-3)';
  const a = document.createElement('a');
  a.className = 'btn btn-primary';
  const needsSetup = state?.stage === 'ACCOUNT_SETUP_NOT_READY';
  a.href = needsSetup ? '/app/?mode=paper#/setup' : '/research.html';
  a.textContent = needsSetup
    ? state.account_setup?.status === 'INITIALIZED' ? '继续账户设置' : '创建模拟账户'
    : '去开始第一次研究';
  const b = document.createElement('a');
  b.className = 'btn';
  b.href = '/data.html';
  b.textContent = '导入数据';
  wrap.append(a, b);
  return wrap;
}

function render(state, error) {
  const scope = visibleLedger(state);
  const restoredAccountId = restoredHistoryAccountId(state);
  const stoppedAccountId = stoppedProfileHistoryAccountId(state);
  const expectedProjectionStatus = !error && restoredAccountId
    ? RESTORED_PROFILE_HISTORY_PROJECTION
    : !error && stoppedAccountId ? STOPPED_PROFILE_HISTORY_PROJECTION : null;
  const nextHistoryAccount = !error && restoredAccountId
    ? restoredAccountId
    : !error && stoppedAccountId ? stoppedAccountId
      : !error && !isCreditAccount(scope) && state?.stage !== 'ACCOUNT_SETUP_NOT_READY'
        ? scope?.account_id || null : null;
  if (nextHistoryAccount !== historyQuery.accountId
      || expectedProjectionStatus !== historyQuery.expectedProjectionStatus) {
    if (historyExportController) cancelHistoryExport();
    clearPreparedHistoryDownload('账户已切换；已移除原账户的临时导出下载入口。');
  }
  historyQuery.setAccount(nextHistoryAccount, expectedProjectionStatus);
  const host = $('history-list');
  const recovery = $('recovery-errors');
  if (error) {
    host.className = 'empty';
    host.textContent = `无法读取历史：${error.message}`;
    recovery.textContent = '状态接口失败；不会伪造历史。';
    return;
  }
  if (!state) {
    host.className = 'empty';
    host.textContent = '正在读取…';
    return;
  }
  const ledger = visibleLedger(state);
  const restoreAccount = state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED'
    ? state.account_setup?.account : null;
  const stoppedAccount = stoppedAccountId ? state.account_setup?.account : null;
  if (isCreditAccount(ledger) || isCreditAccount(restoreAccount) || isCreditAccount(stoppedAccount)) {
    host.className = 'empty';
    host.textContent = '信用账户订单与账本历史不可用：信用读模型未接通。研究结果仍可在研究页面查看。';
    recovery.textContent = '信用账本历史未接入；没有导出空订单来代替真实历史。';
    return;
  }
  const rows = [];
  (state.results || []).forEach((item, index) => {
    const intents = (item.intents || []).map((i) => `${i.instrument_id}/${i.action}`).join(', ') || '无意图';
    rows.push(`研究结果 #${index + 1}: ${intents}`);
  });
  if (ledger?.orders && Object.keys(ledger.orders).length) {
    Object.entries(ledger.orders).forEach(([id, order]) => {
      const side = order.terms?.side || '';
      const inst = order.terms?.instrument_id || '';
      const st = order.state || 'UNKNOWN';
      rows.push(`订单 ${id}: ${st} ${side} ${inst}`.trim());
    });
  }
  if (!restoredAccountId && !stoppedAccountId && state.assembled_runtime?.assembled) {
    rows.push(`装配回执账户 ${state.assembled_runtime.account_id}；缺口 ${(state.assembled_runtime.gaps || []).join(', ') || '无'}`);
  }
  if (!rows.length) {
    host.className = 'empty';
    const p = document.createElement('p');
    p.textContent = escapeHtml(
      state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED'
        ? '档案恢复已核验，Paper 保持停止；上方只开放此账户已验证事件流的只读查询。研究、调度和下单能力仍未开放。'
        : stoppedAccountId
          ? '账户装配已完成，Paper runtime 保持未启动；上方会通过原始事件端点核验停止账户的只读范围。研究、调度和下单能力仍未开放。'
        : state.stage === 'ACCOUNT_SETUP_NOT_READY'
          ? '尚无历史事件。完成账户设置并开始模拟运行后，研究与订单会出现在这里。'
          : '暂无历史研究或订单记录。'
    );
    if (restoredAccountId || stoppedAccountId) host.replaceChildren(p);
    else host.replaceChildren(p, emptyCta(state));
  } else {
    host.className = 'stack-2';
    host.replaceChildren(
      ...rows.map((text) => {
        const item = document.createElement('div');
        item.className = 'card card-muted';
        item.textContent = text;
        return item;
      })
    );
  }
  const errors = state.recovery_errors || [];
  recovery.textContent = errors.length ? `恢复错误：${errors.join(' | ')}` : '无导入恢复错误。';
}

$('export-history')?.addEventListener('click', () => {
  const state = getWorkbench();
  if (!state) {
    notice('导出失败', '尚未读取到权威状态。');
    return;
  }
  let url = null;
  let link = null;
  try {
    const ledger = visibleLedger(state);
    const restoreAccount = state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED'
      ? state.account_setup?.account : null;
    const account = ledger || restoreAccount;
    const payload = {
      exported_at: new Date().toISOString(),
      stage: state.stage,
      user_paper_uat: state.user_paper_uat,
      account_id: state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED'
        ? restoredHistoryAccountId(state) : state.account_setup?.account?.account_id ?? null,
      account_type: account?.account_type ?? 'PAPER_SPOT',
      results: state.results || [],
      orders: isCreditAccount(account) ? null : account?.orders || {},
      credit_ledger_read_model: isCreditAccount(account) ? 'NOT_CONNECTED' : null,
      resource_gaps: state.resource_gaps || [],
      recovery_errors: state.recovery_errors || [],
    };
    const blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
    url = URL.createObjectURL(blob);
    link = document.createElement('a');
    link.href = url;
    link.download = `aqn-history-${Date.now()}.json`;
    document.body?.append(link);
    link.click();
    notice('已请求下载', '内容来自当前权威状态；浏览器是否保存由浏览器决定。');
  } catch (err) {
    notice('导出失败', err.message);
  } finally {
    link?.remove();
    if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
  }
});

$('refresh-workbench')?.addEventListener('click', () => window.aqnRefreshWorkbench?.({ announce: true }));
onWorkbenchRefresh(render);
onWorkbenchRefresh(updateSandboxHistory);
$('sb-history-filters')?.addEventListener('input', () => updateSandboxHistory(getWorkbench(), null));
$('sb-history-export')?.addEventListener('click', () => {
  const rows = sandboxHistoryRows(getWorkbench()?.local_sandbox, currentSandboxHistoryFilters())
    .map(({label, day, symbols, summary}) => ({type:label, day, symbols, summary}));
  const url = URL.createObjectURL(new Blob([JSON.stringify(rows, null, 2)], {type:'application/json'}));
  const link = document.createElement('a'); link.href=url; link.download='sandbox-history.json'; link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});
render(getWorkbench(), null);
updateSandboxHistory(getWorkbench(), null);
renderQuery(historyQuery);
// ===========================================================================
// F2a 追加：历史区间回测区块（受控回放 CONTROLLED/REPLAY）。
// 独立挂载点 + 独立状态机；上方既有研究/订单渲染、信用读模型分支与导出零改动。
// 证据纪律：回测证据是受控回放，不是自然交易证据，界面全程标注。
// ===========================================================================

import {
  backtestRun,
  backtestStatus,
  backtestReport,
  backtestStop,
  post,
  get,
  getHostPreferences,
} from '../api.js';
import { currentCommandKey } from '../terminal/command.js';
import { minuteReplayPanelHtml, mountMinuteReplayPanel, minuteReplayReportHtml } from '../minute-replay-import.js';

const BT_SECTION_ID = 'backtest-block';
const BT_BODY_ID = 'backtest-body';
const BT_ARCHIVE_SECTION_ID = 'bt-archive-block';
const BT_ARCHIVE_REFRESH_ID = 'bt-archive-refresh';
const BT_ARCHIVE_LIST_ID = 'bt-archive-list';
const BT_ARCHIVE_REPORT_ID = 'bt-archive-report';
const BT_ARCHIVE_EXPORT_ID = 'bt-archive-export-report';
const BT_ARCHIVE_PAGE_SIZE = 20;
const BT_ARCHIVE_CURSOR_WINDOW_PAGES = 20;
const BT_ARCHIVE_CURSOR_MAX_LENGTH = 2048;
const BT_ARCHIVE_EXPORT_MAX_REPORTS = 100_000;
const BT_ARCHIVE_EXPORT_MAX_BYTES = 64 * 1024 * 1024;
const BT_ARCHIVE_EXPORT_DEADLINE_MS = 10 * 60 * 1000;
const BT_ARCHIVE_PAGER_ID = 'bt-archive-pagination';
const BT_ARCHIVE_EVIDENCE_LABEL = 'CONTROLLED/REPLAY';
const BT_ARCHIVE_ID_PATTERN = /^bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$/;

let btArchivePageStarts = [{ cursor: null, upper_bound_id: null }];
let btArchiveWindowStartPageIndex = 0;
let btArchivePageIndex = 0;
let btArchivePage = null;
let btArchiveThroughId;
let btArchiveLoading = false;
let btArchiveExportBusy = false;
let btArchiveExportController = null;
let btReportAccountId = null;
let btReportScopeEpoch = 0;
let btActiveRequest = 0;
let btArchivePageRequest = 0;
let btArchiveReportRequest = 0;

const FINANCE_ARCHIVE_SCHEMA = 'AQN-FINANCE-ARCHIVE-REFS/1';
const FINANCE_ARCHIVE_SOURCE_OWNER = 'Ledger';
const FINANCE_ARCHIVE_LIMIT = 50;
const FINANCE_ARCHIVE_ERROR_TEXT = {
  FINANCE_ARCHIVE_INPUT_INVALID: '档案读取参数无效。',
  FINANCE_ARCHIVE_OWNER_INVALID: 'Ledger 返回了无效档案页面。',
  FINANCE_ARCHIVE_ACCOUNT_MISMATCH: '财务档案账户身份发生变化，已停止显示。',
  FINANCE_ARCHIVE_SOURCE_CHANGED: 'Ledger 固定切点或引用发生变化，已停止显示。',
  FINANCE_ARCHIVE_INVALID_RESPONSE: '财务档案响应不符合只读合同，已停止显示。',
  FINANCE_ARCHIVE_UNAVAILABLE: '财务档案暂时不可读取。',
};
let financeArchiveCut = null;
let financeArchivePageData = null;
let financeArchivePageStarts = [];
let financeArchivePageIndex = 0;
let financeArchiveLoading = false;

const RESTORE_ATTEMPT_PAGE_SCHEMA = 'AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1';
const RESTORE_ATTEMPT_PAGE_SIZE = 50;
const RESTORE_ATTEMPT_EVENT_FIELDS = [
  'attempt_id', 'digest', 'event_type', 'outcome', 'prev_digest', 'profile_id',
  'reason_code', 'recorded_at_utc', 'seq', 'source_manifest_sha256',
].sort().join(',');
const RESTORE_ATTEMPT_REASON_CODES = {
  SUCCEEDED: new Set(['RESTORE_COMPLETED']),
  FAILED: new Set([
    'RESTORE_SOURCE_CHANGED', 'RESTORE_SOURCE_UNSAFE', 'RESTORE_STAGE_CREATE_FAILED',
    'RESTORE_STAGE_FAILED', 'RESTORE_PUBLISH_FAILED', 'RESTORE_UNEXPECTED_FAILURE',
  ]),
  REJECTED: new Set([
    'RESTORE_NOT_ELIGIBLE', 'RESTORE_DESTINATION_EXISTS', 'RESTORE_DESTINATION_INVALID',
    'RESTORE_DESTINATION_UNSAFE', 'RESTORE_SOURCE_INVALID', 'RESTORE_SOURCE_DESTINATION_OVERLAP',
  ]),
  TIMED_OUT: new Set(['RESTORE_TIMEOUT']),
};
const RESTORE_ATTEMPT_UI_ERRORS = {
  RESTORE_ATTEMPT_PAGE_INVALID: '恢复日志响应不符合页面合同，已停止显示。',
  RESTORE_ATTEMPT_SOURCE_CHANGED: '恢复日志固定切点或哈希链发生变化，已停止显示。',
  RESTORE_ATTEMPT_PROFILE_MISMATCH: '恢复日志配置身份发生变化，已停止显示。',
  RESTORE_ATTEMPT_HISTORY_UNAVAILABLE: '恢复日志暂时不可读取。',
};
let restoreAttemptHistoryCut = null;
let restoreAttemptHistoryPage = null;
let restoreAttemptHistoryFirstPage = null;
let restoreAttemptHistoryPageStarts = [];
let restoreAttemptHistoryPageIndex = 0;
let restoreAttemptHistoryLoading = false;
const BT_TERMINAL_STATES = new Set(['STOPPED', 'COMPLETED', 'FAILED']);
const BT_EVIDENCE_TEXT = '受控回放 · CONTROLLED/REPLAY · 非自然交易证据';
const BT_SUBMISSION_POLL_MS = 1000;
const BT_SUBMISSION_MAX_POLL_MS = 30 * 60 * 1000;

// 字段级人话文案：BACKTEST_REQUEST_INVALID 按服务端子码映射；其余按主码映射。
const BT_SUBCODE_TEXT = {
  UNSUPPORTED_HISTORY_SOURCE: '所选行情来源暂不能用于此回测，请选择支持的历史数据源。',
  INVALID_SYMBOLS: '标的代码非法：请输入 6 位数字代码（可带 .SH/.SZ/.BJ 后缀），最多 10 个，用逗号分隔。',
  INVALID_RANGE: '回放区间非法：结束日必须晚于开始日，且不能晚于系统今日。',
  RANGE_IN_FUTURE: '日期在未来：回测只能回放已经发生的历史区间。',
  INVALID_RANGE_LEN: '回放区间过长：区间内交易日数超过上限 750 个交易日，请缩短区间。',
  INVALID_CASH: '初始虚拟本金非法：必须是大于 0 的金额（最多两位小数）。',
};
const BT_CODE_TEXT = {
  BACKTEST_PAPER_PREPARATION_REQUIRED: '请先完成 Paper 账户配置，在 Paper 首页选择「准备模拟环境」，再回到此页提交回放。',
  BACKTEST_REQUEST_INVALID: '回测请求参数无效。',
  BACKTEST_ALREADY_RUNNING: '已有回测在运行：同一时间只允许一个回测运行，请等待其结束或先停止。',
  BACKTEST_LEDGER_PATH_FORBIDDEN: '服务端账本路径校验失败（安全边界拒绝），请查看后端日志。',
  BACKTEST_PROFILE_ISOLATION_VIOLATION: '回测 profile 隔离校验失败（安全边界拒绝），请查看后端日志。',
  BACKTEST_RUN_TERMINAL: '该回测已到达终态，不能重复操作。',
  BACKTEST_RUN_NOT_FOUND: '回测不存在：运行身份无效或已被清理。',
  BACKTEST_RUN_NOT_REPORTABLE: '回测尚未结束或归档报告不可读取，暂无可查看的报告。',
  BACKTEST_STOP_OWNER_UNAVAILABLE: '当前宿主没有这个回测的停止请求接收者，无法发送停止请求。原 RUNNING 记录不能证明执行进程仍在运行；请核对原任务的运行宿主，可继续只读查询状态。',
  BACKTEST_STOP_RESPONSE_INVALID: '停止回执不完整或与当前回测不一致，无法确认请求已送达。请继续查询原回测状态；界面不会自动重新发送停止或启动回测。',
  BACKTEST_DATA_GAP: '请求区间整段无历史数据且本地缓存为空，已拒绝启动（不空跑、不造数据）。',
  REPLAY_CLOCK_SPEED_INVALID: '时钟倍率非法：必须在 1–7200 之间。',
  BACKTEST_POLL_TIMEOUT: '等待回测记录进入终态超时（30 分钟）。可继续只读查询原任务；RUNNING 记录不能证明执行进程仍在运行。',
  TUSHARE_ADJUST_UNSUPPORTED: '本次取得的数据缺少回测所需的复权信息，尚未完成回测。可选择其他已配置来源；不复权日线抓取成功不代表回测成功。',
  IFIND_ADJUST_UNSUPPORTED: '当前 iFinD 接入尚未提供回测所需的复权数据，请选择其他已配置来源。',
  IFIND_VOLUME_AMOUNT_UNVERIFIED: 'iFinD 返回的成交量或成交额尚未确认，不能用于完整成交回测。OHLC 预览仍可查看；请改用具有完整数据的来源。',
  IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED: '当前 iFinD 接入尚未确认北交所证券代码映射，请为该证券选择其他支持的来源。',
  TUSHARE_PROVIDER_REJECTED: 'TuShare 拒绝了本次数据请求。请在设置中核对服务配置和数据权限，或选择其他来源。',
  TUSHARE_RATE_LIMITED: 'TuShare 请求频率已受限，请稍后手动重试或选择其他来源。',
  TUSHARE_DATA_EMPTY: 'TuShare 未返回所选证券和区间的数据。请核对证券、日期及服务权限。',
  TUSHARE_ADJUSTMENT_FACTOR_MISSING: '所选区间缺少复权因子，无法可靠计算研究价格。请核对 TuShare 复权因子数据权限及覆盖，或改用其他来源；已有原始日线不会冒充完整回测。',
  TUSHARE_ADJUSTMENT_FACTOR_UNAVAILABLE: '当前 TuShare 接入未提供复权因子。请核对数据服务配置与版本，或选择其他来源。',
  TUSHARE_ADJUSTMENT_FACTOR_INVALID: '取得的复权因子无效，本次回测已拒绝继续。请更换数据来源或排查来源数据，不要反复提交相同请求。',
  TUSHARE_ADJUSTMENT_FACTOR_DUPLICATE: '取得的复权因子存在重复日期，本次数据未作为完整回测输入。请排查来源数据或选择其他来源。',
  IFIND_DATA_EMPTY: 'iFinD 未返回所选证券和区间的数据。请核对证券、日期及服务权限。',
  IFIND_PERMISSION_DENIED: 'iFinD 未授权本次数据请求，请核对该数据服务的权限。',
  CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE: '所选来源的配置不可用，请到设置中配置该服务后再运行。',
};

function btErrorText(err) {
  if (err?.code === 'BACKTEST_REQUEST_INVALID' && err?.subcode && BT_SUBCODE_TEXT[err.subcode]) {
    return BT_SUBCODE_TEXT[err.subcode] + '（' + err.subcode + '）';
  }
  const base = (err?.code && BT_CODE_TEXT[err.code]) || err?.message || '回测请求失败。';
  const suffix = err?.code ? '（错误码 ' + err.code + (err?.subcode ? '/' + err.subcode : '') + '）' : '';
  return base + suffix;
}

function btEvidenceBadge() {
  return '<span class="pill pill-primary" title="证据类型标签">' + escapeHtml(BT_EVIDENCE_TEXT) + '</span>';
}

function btStatusPill(status) {
  const map = {
    RUNNING: ['pill-warning', '运行中'],
    PAUSED: ['pill-warning', '已暂停'],
    STOPPED: ['pill-neutral', '已停止'],
    COMPLETED: ['pill-positive', '已完成'],
    FAILED: ['pill-negative', '失败'],
  };
  const [cls, text] = map[status] || ['pill-neutral', status || '未知'];
  return '<span class="pill ' + cls + '">' + escapeHtml(text) + '</span>';
}

function btFieldError(id, message) {
  const el = $(id);
  if (el) el.textContent = message || '';
}

// ---- 表单视图 ---------------------------------------------------------------

function btFormHtml() {
  return `
    <p class="field-hint">对历史区间做受控回放并产出报告。回测证据是 ${escapeHtml(BT_EVIDENCE_TEXT)}，不能当作自然交易验收。同一时间只允许一个回测运行。</p>
    ${minuteReplayPanelHtml()}
    <div class="grid-2">
      <div class="field"><label for="bt-symbols">标的代码（逗号分隔，最多 10 个）</label>
        <input id="bt-symbols" class="input" type="text" placeholder="例如：600519.SH, 000001.SZ" autocomplete="off">
        <div class="field-hint" id="bt-symbols-err"></div></div>
      <div class="field"><label for="bt-cash">初始虚拟本金</label>
        <input id="bt-cash" class="input" inputmode="decimal" placeholder="例如：1000000" autocomplete="off">
        <div class="field-hint" id="bt-cash-err"></div></div>
      <div class="field"><label for="bt-start">开始日期（含）</label>
        <input id="bt-start" class="input" type="date" autocomplete="off">
        <div class="field-hint" id="bt-start-err"></div></div>
      <div class="field"><label for="bt-end">结束日期（含）</label>
        <input id="bt-end" class="input" type="date" autocomplete="off">
        <div class="field-hint" id="bt-end-err"></div></div>
      <div class="field"><label for="bt-clock">时钟倍率（虚拟秒/真实秒）</label>
        <div class="input-suffix"><input id="bt-clock" class="input" type="number" min="1" max="7200" step="1" placeholder="1–7200，默认 600" value="600" autocomplete="off"><span>倍</span></div>
        <div class="field-hint" id="bt-clock-err"></div></div>
      <div class="field"><label for="bt-data-provider">历史日线来源</label>
        <select id="bt-data-provider" class="select">
          <option value="EFINANCE">东方财富</option>
          <option value="AKSHARE">AKShare</option>
          <option value="TUSHARE">TuShare Pro（需配置及数据权限）</option>
          <option value="IFIND">同花顺 iFinD（需配置及数据权限）</option>
        </select>
        <p class="field-hint">使用所选来源作为配置主来源；失败或缺失时按设置中已保存的备用顺序尝试，不会自动添加未配置的来源。实际逐证券来源与最终缺口以报告为准。TuShare 需要日线及复权因子权限：成交使用原始价格，研究价格按回放时点计算。iFinD 当前仅有 OHLC 预览，尚缺完整回测所需的数据。分钟数据集仍由上方单独选择。</p>
        <div class="field-hint" id="bt-data-provider-err"></div></div>
      <div class="field"><label for="bt-notes">备注（可选，≤200 字）</label>
        <input id="bt-notes" class="input" type="text" maxlength="200" autocomplete="off">
        <div class="field-hint" id="bt-notes-err"></div></div>
    </div>
    <div class="toolbar-inline">
      <button id="bt-submit" class="btn btn-primary" type="button">启动回测</button>
    </div>
    <div class="field-hint" id="bt-error" role="alert"></div>`;
}

const BT_SYMBOL_RE = /^[0-9]{6}(\.(SH|SZ|BJ))?$/;
const BT_DATE_RE = /^[0-9]{4}-[0-9]{2}-[0-9]{2}$/;

function btParseForm() {
  ['bt-symbols-err', 'bt-start-err', 'bt-end-err', 'bt-cash-err', 'bt-clock-err', 'bt-notes-err', 'bt-data-provider-err']
    .forEach((id) => btFieldError(id, ''));
  btFieldError('bt-error', '');
  const errors = {};
  const symbolsRaw = ($('bt-symbols')?.value || '').split(/[,，;；\s]+/).map((s) => s.trim()).filter(Boolean);
  if (!symbolsRaw.length || symbolsRaw.length > 10 || symbolsRaw.some((s) => !BT_SYMBOL_RE.test(s))) {
    errors['bt-symbols-err'] = '需要 1–10 个 6 位数字代码（可带 .SH/.SZ/.BJ 后缀），逗号分隔。';
  }
  const start = $('bt-start')?.value || '';
  const end = $('bt-end')?.value || '';
  if (!BT_DATE_RE.test(start)) errors['bt-start-err'] = '请选择开始日期（YYYY-MM-DD）。';
  if (!BT_DATE_RE.test(end)) errors['bt-end-err'] = '请选择结束日期（YYYY-MM-DD）。';
  if (BT_DATE_RE.test(start) && BT_DATE_RE.test(end) && end <= start) {
    errors['bt-end-err'] = '结束日必须晚于开始日。';
  }
  const cash = Number($('bt-cash')?.value);
  if (!Number.isFinite(cash) || cash <= 0) {
    errors['bt-cash-err'] = '初始虚拟本金必须是大于 0 的数字。';
  }
  const clockRaw = ($('bt-clock')?.value || '').trim();
  const clock = clockRaw === '' ? 600 : Number(clockRaw);
  if (!Number.isFinite(clock) || clock < 1 || clock > 7200) {
    errors['bt-clock-err'] = '时钟倍率必须在 1–7200 之间（留空使用默认 600）。';
  }
  const provider = $('bt-data-provider')?.value || 'EFINANCE';
  if (!['EFINANCE', 'AKSHARE', 'TUSHARE', 'IFIND'].includes(provider)) {
    errors['bt-data-provider-err'] = '请选择支持的历史数据来源。';
  }
  const notes = ($('bt-notes')?.value || '').trim();
  if (notes.length > 200) errors['bt-notes-err'] = '备注不能超过 200 字。';
  if (Object.keys(errors).length) {
    Object.entries(errors).forEach(([id, msg]) => btFieldError(id, msg));
    return null;
  }
  const payload = {
    symbols: symbolsRaw,
    start_date: start,
    end_date: end,
    initial_cash: Math.round(cash * 100) / 100,
    clock_speed: clock,
    data_binding_id: provider,
  };
  if (notes) payload.notes = notes;
  const datasetId = $('bt-minute-dataset')?.value;
  if (datasetId) payload.minute_dataset_id = datasetId;
  return payload;
}

async function btSubmit() {
  const payload = btParseForm();
  if (!payload) return;
  const scope = btCaptureReportScope();
  if (!scope) return btFieldError('bt-error', '当前账户身份未就绪，请刷新后重试。');
  const request = ++btActiveRequest;
  const current = () => request === btActiveRequest && btReportScopeIsCurrent(scope);
  const btn = $('bt-submit');
  if (btn) { btn.disabled = true; btn.textContent = '提交中…'; }
  try {
    const res = await backtestRun(payload);
    if (!current()) return;
    if (res?.status === 'SUBMISSION_PENDING') {
      if (typeof res.submission_id !== 'string' || !res.submission_id) {
        btShowSubmissionUnknown(res);
        return;
      }
      btSubmissionId = res.submission_id;
      btShowSubmissionPending(res);
      await btPollSubmission(res.submission_id, res);
      return;
    }
    if (res?.status === 'SUBMISSION_UNKNOWN') {
      btSubmissionId = res.submission_id || null;
      btShowSubmissionUnknown(res);
      return;
    }
    if (res?.deduplicated === true) {
      // 幂等命中：同参数复用运行中的回测，这是成功（HTTP 200），不弹错误。
      notice('已存在相同回测', '相同参数的回测已在运行，已复用该运行（幂等命中），未重复创建。');
    }
    if (typeof res?.backtest_id !== 'string' || !res.backtest_id) {
      btFieldError('bt-error', '服务端没有返回可核验的回测身份；界面不会启动状态轮询。');
      return;
    }
    await btStartPolling(res.backtest_id);
  } catch (err) {
    if (current()) btFieldError('bt-error', btErrorText(err));
  } finally {
    if (btn) {
      btn.disabled = false;
      btn.textContent = btSubmissionId ? '继续查询提交状态' : '启动回测';
    }
  }
}

function btShowSubmissionPending(submission, detail = '', canContinue = false) {
  const host = $(BT_BODY_ID);
  if (!host) return;
  const submissionId = submission?.submission_id || btSubmissionId || '';
  host.innerHTML = `
    <p>${btEvidenceBadge()} <span class="field-hint">提交确认中</span></p>
    <div class="field-hint" role="status">提交仍在确认。页面只查询这个提交引用，不会再次提交回测。</div>
    ${detail ? `<div class="field-hint" role="alert">${escapeHtml(detail)}</div>` : ''}
    ${canContinue ? '<button id="bt-submission-recheck" class="btn" type="button">继续查询提交状态</button>' : ''}`;
  if (canContinue) {
    $('bt-submission-recheck')?.addEventListener('click', () => {
      btPollSubmission(submissionId, submission);
    });
  }
}

function btShowSubmissionUnknown(submission) {
  const host = $(BT_BODY_ID);
  if (!host) return;
  host.innerHTML = `
    <p>${btEvidenceBadge()} <span class="field-hint">提交结果无法确认</span></p>
    <div class="field-hint" role="alert">无法确认原提交是否已写入。界面不会自动重提；请先核对历史记录中的原任务，再决定后续操作。</div>`;
}
async function btPollSubmission(submissionId, initial = {}) {
  const scope = btCaptureReportScope();
  if (!scope) return;
  const request = ++btActiveRequest;
  const current = () => request === btActiveRequest && btReportScopeIsCurrent(scope);
  const startedAt = Date.now();
  let latest = { ...initial, submission_id: submissionId };
  btShowSubmissionPending(latest);
  while (current() && Date.now() - startedAt < BT_SUBMISSION_MAX_POLL_MS) {
    let state;
    try {
      state = await post('/api/workbench/backtest_submission_status', {
        submission_id: submissionId,
      });
    } catch (error) {
      if (!current()) return;
      btShowSubmissionPending(latest, `查询暂时失败：${error?.message || '本地服务暂不可用'}`);
      await new Promise((resolve) => setTimeout(resolve, BT_SUBMISSION_POLL_MS));
      continue;
    }
    if (!current()) return;
    if (state?.submission_status === 'COMMITTED'
        && typeof state?.receipt?.backtest_id === 'string'
        && state.receipt.backtest_id) {
      btSubmissionId = null;
      await btStartPolling(state.receipt.backtest_id);
      return;
    }
    if (state?.submission_status === 'UNKNOWN') {
      btSubmissionId = submissionId;
      btShowSubmissionUnknown(state);
      return;
    }
    if (!['PREPARED', 'COMMITTING'].includes(state?.submission_status)) {
      btSubmissionId = submissionId;
      btShowSubmissionUnknown({ ...state, submission_id: submissionId });
      return;
    }
    latest = { ...latest, ...state, submission_id: submissionId };
    btShowSubmissionPending(latest);
    await new Promise((resolve) => setTimeout(resolve, BT_SUBMISSION_POLL_MS));
  }
  if (!current()) return;
  btSubmissionId = submissionId;
  btShowSubmissionPending(latest, '等待超时；提交状态仍未确定。继续查询只读取原提交引用。', true);
}

// ---- 运行视图 ---------------------------------------------------------------

function btRunningHtml(st) {
  const rows = [
    ['记录状态', btStatusPill(st?.status)],
    ['回放时刻', escapeHtml(st?.replay_clock ?? '—')],
    ['进度（交易日）', escapeHtml(String(st?.days_done ?? 0)) + ' / ' + escapeHtml(String(st?.days_total ?? '—'))],
    ['已成交订单', escapeHtml(String(st?.orders_filled ?? 0))],
  ];
  if (st?.research_calls !== undefined) rows.push(['研究调用', escapeHtml(String(st.research_calls))]);
  if (st?.data_gap_count !== undefined) rows.push(['数据缺口日', escapeHtml(String(st.data_gap_count))]);
  if (st?.failure_code) {
    rows.push(['失败原因', '<span class="pill pill-negative">' + escapeHtml(st.failure_code) + '</span>']);
    if (BT_CODE_TEXT[st.failure_code]) rows.push(['处理建议', escapeHtml(BT_CODE_TEXT[st.failure_code])]);
  }
  return `
    <p>${btEvidenceBadge()} <span class="field-hint">回测身份 ${escapeHtml(st?.backtest_id || btRunId || '')}</span></p>
    <div class="grid-2">${rows.map(([k, v]) => `<div class="tile"><div class="k">${escapeHtml(k)}</div><div class="v">${v}</div></div>`).join('')}</div>
    ${renderHistorySourceChain(st)}
    <p class="field-hint">每 2 秒查询原运行记录；等待上限 30 分钟。RUNNING 记录不能证明当前执行进程仍在运行；停止请求送达后仍需等待状态查询确认实际终态。</p>
    <div class="toolbar-inline">
      <button id="bt-stop" class="btn" type="button">停止回测</button>
    </div>
    <div class="field-hint" id="bt-stop-status" role="status" aria-live="polite"></div>
    <div class="field-hint" id="bt-stop-error" role="alert"></div>`;
}

function btRenderStopFeedback() {
  const state = btStopFeedback;
  const current = state && state.request === btActiveRequest && state.runId === btRunId
    && btReportScopeIsCurrent(state.scope);
  const phase = current ? state.phase : null;
  const button = $('bt-stop');
  if (button) {
    button.disabled = phase === 'PENDING' || phase === 'REQUESTED';
    button.textContent = phase === 'PENDING' ? '正在发送停止请求…'
      : phase === 'REQUESTED' ? '已送达，等待终态' : '停止回测';
  }
  btFieldError('bt-stop-error', current ? state.error : '');
  btFieldError('bt-stop-status', phase === 'PENDING' ? '正在确认停止请求是否送达。'
    : phase === 'REQUESTED' ? '停止请求已送达，等待状态查询确认实际终态：STOPPED、FAILED 或 COMPLETED。' : '');
}

function btWireStop() {
  const scope = btCaptureReportScope();
  const request = btActiveRequest;
  const runId = btRunId;
  const current = () => request === btActiveRequest && runId === btRunId && btReportScopeIsCurrent(scope);
  btRenderStopFeedback();
  $('bt-stop')?.addEventListener('click', async () => {
    if (!current()) return;
    if (btStopFeedback?.request === request
        && ['PENDING', 'REQUESTED'].includes(btStopFeedback.phase)) return;
    const feedback = { scope, request, runId, phase: 'PENDING', error: '' };
    btStopFeedback = feedback;
    btRenderStopFeedback();
    try {
      // command_key 取法与 setup/terminal 各写动作一致（terminal/command.js currentCommandKey）。
      const response = await backtestStop(runId, currentCommandKey('backtest_stop'));
      if (!current()) return;
      if (!response || typeof response !== 'object' || Array.isArray(response)
          || response.backtest_id !== runId || response.stop_accepted !== true
          || response.stop_requested !== true) {
        const error = new Error('BACKTEST_STOP_RESPONSE_INVALID');
        error.code = 'BACKTEST_STOP_RESPONSE_INVALID';
        throw error;
      }
      feedback.phase = 'REQUESTED';
      btRenderStopFeedback();
      notice('已请求停止', '请求已送达原回测，等待状态查询确认实际终态；最终可能为 STOPPED、FAILED 或 COMPLETED。');
    } catch (err) {
      if (!current()) return;
      feedback.phase = 'FAILED';
      feedback.error = btErrorText(err);
      btRenderStopFeedback();
    }
  });
}

// ---- 报告视图 ---------------------------------------------------------------

function btKv(obj) {
  const parts = Object.entries(obj || {})
    .filter(([, v]) => v !== null && v !== undefined && typeof v !== 'object')
    .map(([k, v]) => k + ': ' + String(v));
  return parts.join(' · ') || '—';
}

function btTable(headers, rows) {
  if (!rows.length) return '<p class="field-hint">（无记录）</p>';
  return '<div class="orders-table-wrap"><table class="orders-table"><thead><tr>' +
    headers.map((h) => '<th>' + escapeHtml(h) + '</th>').join('') +
    '</tr></thead><tbody>' +
    rows.map((r) => '<tr>' + r.map((c) => '<td>' + c + '</td>').join('') + '</tr>').join('') +
    '</tbody></table></div>';
}

function btReportHtml(report, statusInfo, { archived = false } = {}) {
  const stopped = statusInfo?.status === 'STOPPED';
  const period = report?.period || {};
  const fees = typeof report?.fees === 'object' && report?.fees !== null ? btKv(report.fees) : String(report?.fees ?? '—');
  const head = [
    ['初始本金', String(report?.initial_cash ?? '—')],
    ['期末净值', String(report?.final_equity ?? '—')],
    ['区间收益', report?.return_pct !== undefined && report?.return_pct !== null ? report.return_pct + '%' : '—'],
    ['费用', fees],
    ['配置主来源', report?.provider_id ?? '—'],
    ['完成时间', report?.finished_at ?? '—'],
  ];
  const daily = (report?.daily_equity || []).map((d) => [
    escapeHtml(d.date ?? ''), escapeHtml(String(d.equity ?? '')), escapeHtml(String(d.cash ?? '')),
  ]);
  const orders = (report?.orders || []).map((o) => [
    escapeHtml(o.order_id || o.id || ''), escapeHtml(btKv(o)),
  ]);
  const fills = (report?.fills || []).map((f) => [escapeHtml(btKv(f))]);
  const decisions = (report?.decisions || []).map((d) => [
    escapeHtml(d.date ?? ''), escapeHtml(d.symbol ?? ''), escapeHtml(d.action ?? ''),
    escapeHtml(d.snapshot_id ?? ''), escapeHtml(d.knowledge_cutoff ?? ''), escapeHtml(d.provider_id ?? ''),
  ]);
  const gaps = (report?.data_gap || []).map((g) => [
    escapeHtml(g.symbol ?? ''), escapeHtml(g.date ?? ''),
    escapeHtml(typeof g.adjust === 'string' && g.adjust.trim() ? g.adjust : '未知'),
    escapeHtml(g.reason ?? ''),
  ]);
  const coverage = Array.isArray(report?.coverage)
    ? report.coverage.map((c) => [escapeHtml(btKv(c))])
    : (report?.coverage ? [[escapeHtml(btKv(report.coverage))]] : []);
  const discarded = report?.discarded_after_stop;
  const stopMark = stopped ? ' <span class="pill pill-neutral">已停止 · 报告保留已跑部分</span>' : '';
  const discardedNote = discarded !== undefined && discarded !== null
    ? ' · 停止后丢弃研究结果 ' + escapeHtml(String(discarded)) + ' 条' : '';
  const exportButton = archived
    ? '<button id="bt-archive-export-report" class="btn" type="button">导出本次回测报告 JSON</button>'
    : '<button id="bt-export-report" class="btn" type="button">导出本次回测报告 JSON</button>';
  const newButton = archived ? '' : '<button id="bt-new" class="btn" type="button">新建回测</button>';
  return `
    <p>${btEvidenceBadge()} 回测流程状态 ${btStatusPill(statusInfo?.status || report?.status || 'UNKNOWN')}${stopMark}
      <span class="field-hint">回测身份 ${escapeHtml(report?.backtest_id || btRunId || '')} · 区间 ${escapeHtml(period.start_date || period.start || '—')} ~ ${escapeHtml(period.end_date || period.end || '—')}${discardedNote} · 报告为只读投影</span></p>
    <div class="grid-2">${head.map(([k, v]) => `<div class="tile"><div class="k">${escapeHtml(k)}</div><div class="v">${escapeHtml(v)}</div></div>`).join('')}</div>
    ${renderHistorySourceChain(report)}
    ${renderResearchExecution(report)}
    ${minuteReplayReportHtml(report)}
    <div><h3 class="card-title" style="font-size:var(--text-sm)">逐日净值</h3>${btTable(['日期', '净值', '现金'], daily)}</div>
    <div><h3 class="card-title" style="font-size:var(--text-sm)">逐笔订单</h3>${btTable(['订单', '明细'], orders)}</div>
    <div><h3 class="card-title" style="font-size:var(--text-sm)">成交记录</h3>${btTable(['成交'], fills)}</div>
    <div><h3 class="card-title" style="font-size:var(--text-sm)">决策快照（snapshot_id / knowledge_cutoff / provider_id）</h3>
      ${btTable(['日期', '标的', '动作', '快照 id', '知识截止', '数据源'], decisions)}</div>
    <div><h3 class="card-title" style="font-size:var(--text-sm)">数据覆盖（coverage）</h3>${btTable(['覆盖'], coverage)}</div>
    <div><h3 class="card-title" style="font-size:var(--text-sm)">数据缺口（data_gap）</h3>${btTable(['标的', '日期', '复权口径', '原因'], gaps)}</div>
    <div class="toolbar-inline">
      ${exportButton}
      ${newButton}
    </div>`;
}

function btWireReportExport(report, id, buttonId, current) {
  $(buttonId)?.addEventListener('click', () => {
    if (!current()) return;
    let url = null;
    let link = null;
    try {
      const body = serializeBacktestReport(report);
      const blob = new Blob([body], { type: 'application/json' });
      url = URL.createObjectURL(blob);
      link = document.createElement('a');
      link.href = url;
      const reportId = String(report?.backtest_id || id).replace(/[^A-Za-z0-9._-]/g, '_');
      link.download = 'aqn-backtest-report-' + reportId + '.json';
      document.body?.append(link);
      link.click();
      notice('已请求下载回测报告', '文件内容与已读取的报告 JSON 一致；浏览器是否保存由浏览器决定。');
    } catch (error) {
      notice('报告导出失败', error.message);
    } finally {
      link?.remove();
      if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
    }
  });
}

// ---- 状态机（form ⇄ running ⇄ report，互斥切换） ----------------------------

let btRunId = null;
let btUiTimer = null;
let btUiWaitResolve = null;
let btSubmissionId = null;
let btStopFeedback = null;

function btStopUiTimer() {
  if (btUiTimer !== null) { clearTimeout(btUiTimer); btUiTimer = null; }
  const resolve = btUiWaitResolve;
  btUiWaitResolve = null;
  resolve?.();
}

function btShowForm() {
  ++btActiveRequest;
  btStopUiTimer();
  btRunId = null;
  btSubmissionId = null;
  btStopFeedback = null;
  const host = $(BT_BODY_ID);
  if (!host) return;
  host.innerHTML = btFormHtml();
  mountMinuteReplayPanel($('bt-minute-panel'), { post, onSelect(dataset) {
    $('bt-symbols').value = dataset.symbols.join(', ');
    $('bt-start').value = dataset.start_date;
    $('bt-end').value = dataset.end_date;
  } });
  $('bt-submit')?.addEventListener('click', btSubmit);
}

function btRenderRunning(st) {
  const host = $(BT_BODY_ID);
  host.innerHTML = btRunningHtml(st);
  btWireStop();
}

function btShowStoppedView(id, err) {
  const host = $(BT_BODY_ID);
  host.innerHTML = `
    <p>${btEvidenceBadge()} <span class="field-hint">回测身份 ${escapeHtml(id)}</span></p>
    <div class="field-hint" role="alert">${escapeHtml(btErrorText(err))}</div>
    <div class="toolbar-inline">
      <button id="bt-recheck" class="btn" type="button">继续等待并刷新</button>
      <button id="bt-back" class="btn" type="button">返回表单</button>
    </div>`;
  $('bt-recheck')?.addEventListener('click', () => btStartPolling(id));
  $('bt-back')?.addEventListener('click', btShowForm);
}

async function btLoadReport(id, statusInfo) {
  const scope = btCaptureReportScope();
  if (!scope || !$(BT_BODY_ID)) return;
  const request = ++btActiveRequest;
  const current = () => request === btActiveRequest && btReportScopeIsCurrent(scope);
  btStopUiTimer();
  $(BT_BODY_ID).textContent = '正在只读读取本次完整回测报告…';
  try {
    const report = await backtestReport(id);
    if (!current()) return;
    btValidateReportIdentity(report, id, statusInfo?.status);
    $(BT_BODY_ID).innerHTML = btReportHtml(report, report);
    btWireReportExport(report, id, 'bt-export-report', current);
    $('bt-new')?.addEventListener('click', btShowForm);
  } catch (err) {
    if (current()) btShowStoppedView(id, err);
  }
}

function btValidateReportIdentity(report, id, expectedStatus) {
  if (!report || typeof report !== 'object' || Array.isArray(report)
      || report.backtest_id !== id || report.evidence_label !== BT_ARCHIVE_EVIDENCE_LABEL
      || !BT_TERMINAL_STATES.has(report.status)
      || (expectedStatus !== undefined && report.status !== expectedStatus)) {
    throw new Error('报告身份、终态或 CONTROLLED/REPLAY 标签无效。');
  }
}

function btArchivedSummaryIsValid(item) {
  return !!item
    && typeof item === 'object'
    && BT_ARCHIVE_ID_PATTERN.test(item.backtest_id || '')
    && BT_TERMINAL_STATES.has(item.status)
    && item.evidence_label === BT_ARCHIVE_EVIDENCE_LABEL
    && !!item.period
    && typeof item.period === 'object'
    && typeof item.period.start_date === 'string'
    && typeof item.period.end_date === 'string'
    && (item.finished_at == null || typeof item.finished_at === 'string')
    && (item.return_pct == null || ['string', 'number'].includes(typeof item.return_pct));
}

function btArchivedSummaryHtml(item) {
  const id = item.backtest_id;
  const period = item.period;
  const returnPct = item.return_pct == null ? '—' : String(item.return_pct) + '%';
  return '<article class="tile">' +
    '<div class="k">' + escapeHtml(id) + ' · 回测流程状态 ' + btStatusPill(item.status) + '</div>' +
    '<div class="v">区间 ' + escapeHtml(period.start_date) + ' ~ ' + escapeHtml(period.end_date) +
      ' · 收益 ' + escapeHtml(returnPct) + ' · 完成时间 ' + escapeHtml(item.finished_at || '—') + '</div>' +
    '<div class="toolbar-inline"><button class="btn" type="button" data-archived-backtest-id="' +
      escapeHtml(id) + '" aria-controls="' + BT_ARCHIVE_REPORT_ID + '">只读查看报告</button></div>' +
    '</article>';
}

function btArchiveFail(code, message) {
  const error = new Error(message);
  error.code = code;
  throw error;
}

function btResetArchivedPageWindow() {
  btArchivePageStarts = [{ cursor: null, upper_bound_id: null }];
  btArchiveWindowStartPageIndex = 0;
  btArchivePageIndex = 0;
  btArchivePage = null;
  btArchiveThroughId = undefined;
}

function btEnsureArchivePager() {
  const list = $(BT_ARCHIVE_LIST_ID);
  if (!list?.parentElement) return null;
  let pager = $(BT_ARCHIVE_PAGER_ID);
  if (!pager) {
    pager = document.createElement('div');
    pager.id = BT_ARCHIVE_PAGER_ID;
    pager.className = 'toolbar-inline';
    pager.setAttribute('aria-label', '已归档回测分页');
    pager.hidden = true;
    pager.innerHTML =
      '<button id="bt-archive-first-page" class="btn" type="button" data-archive-page-action="first" hidden disabled>回到归档首页</button>' +
      '<button id="bt-archive-previous-page" class="btn" type="button" data-archive-page-action="previous" disabled>上一页</button>' +
      '<span id="bt-archive-page-status" class="field-hint" aria-live="polite"></span>' +
      '<button id="bt-archive-next-page" class="btn" type="button" data-archive-page-action="next" disabled>下一页</button>' +
      '<button id="bt-archive-export-all" class="btn" type="button" data-archive-export-action="all" disabled>导出完整回测归档 JSON</button>' +
      '<button id="bt-archive-export-cancel" class="btn" type="button" data-archive-export-action="cancel" hidden disabled>取消导出</button>' +
      '<span id="bt-archive-export-status" class="field-hint" role="status" aria-live="polite">读取归档页后可导出固定切点内的完整回测报告。</span>';
    list.parentElement.insertBefore(pager, list);
    pager.addEventListener('click', (event) => {
      const exportAction = event.target?.closest?.('button[data-archive-export-action]')?.getAttribute('data-archive-export-action');
      if (exportAction === 'all') return btExportAllArchivedReports();
      if (exportAction === 'cancel') {
        btArchiveExportController?.abort();
        return;
      }
      const action = event.target?.closest?.('button[data-archive-page-action]')?.getAttribute('data-archive-page-action');
      if (action === 'first') return btLoadArchivedReports();
      if (action === 'previous') return btLoadArchivedPreviousPage();
      if (action === 'next') return btLoadArchivedNextPage();
    });
  }
  return pager;
}

function btRenderArchivePager() {
  const refresh = $(BT_ARCHIVE_REFRESH_ID);
  if (refresh) refresh.disabled = !btReportAccountId || btArchiveLoading || btArchiveExportBusy;
  const pager = btEnsureArchivePager();
  if (!pager) return;
  const hasPage = !!btArchivePage;
  const hasPrevious = hasPage && btArchivePageIndex > btArchiveWindowStartPageIndex;
  const hasEarlierPages = btArchiveWindowStartPageIndex > 0;
  pager.hidden = !hasPage;
  const first = $('bt-archive-first-page');
  const previous = $('bt-archive-previous-page');
  const next = $('bt-archive-next-page');
  const exportAll = $('bt-archive-export-all');
  const exportCancel = $('bt-archive-export-cancel');
  const status = $('bt-archive-page-status');
  if (first) {
    first.hidden = !hasEarlierPages;
    first.disabled = btArchiveLoading || btArchiveExportBusy || !hasEarlierPages;
  }
  if (previous) previous.disabled = btArchiveLoading || btArchiveExportBusy || !hasPrevious;
  if (next) next.disabled = btArchiveLoading || btArchiveExportBusy || !hasPage || !btArchivePage.has_more;
  if (exportAll) exportAll.disabled = !hasPage || btArchiveLoading || btArchiveExportBusy;
  if (exportCancel) {
    exportCancel.hidden = !btArchiveExportBusy;
    exportCancel.disabled = !btArchiveExportBusy || btArchiveExportController?.signal.aborted;
  }
  if (status) status.textContent = hasPage
    ? '第 ' + (btArchivePageIndex + 1) + ' 页 · 本页 ' + btArchivePage.reports.length + ' 条 · 固定归档截至 ' +
      (btArchiveThroughId || '空') + ' · 每页最多 ' + BT_ARCHIVE_PAGE_SIZE + ' 条' +
      (hasEarlierPages ? ' · 更早页游标已释放，回到归档首页可重新遍历' : '')
    : btArchiveLoading ? '正在读取归档页…' : '';
}

function btRememberArchivePageStart(start, pageIndex) {
  if (pageIndex === 0) {
    btArchivePageStarts = [{ cursor: null, upper_bound_id: null }];
    btArchiveWindowStartPageIndex = 0;
    return;
  }
  const offset = pageIndex - btArchiveWindowStartPageIndex;
  if (offset >= 0 && offset < btArchivePageStarts.length) {
    const retained = btArchivePageStarts[offset];
    if (retained.cursor !== start.cursor || retained.upper_bound_id !== start.upper_bound_id) {
      btArchiveFail('BACKTEST_ARCHIVE_CURSOR_STALE', '归档页游标与固定目录切点不一致。');
    }
    btArchivePageStarts = btArchivePageStarts.slice(0, offset + 1);
    return;
  }
  if (offset !== btArchivePageStarts.length) {
    btArchiveFail('BACKTEST_ARCHIVE_CURSOR_INVALID', '归档页已超出保留游标窗口；请重新读取归档首页。');
  }
  btArchivePageStarts.push({ cursor: start.cursor, upper_bound_id: start.upper_bound_id });
  if (btArchivePageStarts.length > BT_ARCHIVE_CURSOR_WINDOW_PAGES) {
    btArchivePageStarts.shift();
    btArchiveWindowStartPageIndex += 1;
  }
}

function btValidateArchivedPage(response, start, expectedThroughId) {
  const fields = 'evidence_label,has_more,limit,next_cursor,reports,through_backtest_id';
  if (!response || typeof response !== 'object' || Array.isArray(response)
      || Object.keys(response).sort().join(',') !== fields
      || response.evidence_label !== BT_ARCHIVE_EVIDENCE_LABEL
      || response.limit !== BT_ARCHIVE_PAGE_SIZE
      || typeof response.has_more !== 'boolean'
      || !Array.isArray(response.reports)
      || response.reports.length > BT_ARCHIVE_PAGE_SIZE
      || !(response.through_backtest_id === null || BT_ARCHIVE_ID_PATTERN.test(response.through_backtest_id))) {
    btArchiveFail('BACKTEST_ARCHIVE_PAGE_INVALID', '归档分页响应不符合固定切点合同。');
  }
  if (expectedThroughId !== undefined && response.through_backtest_id !== expectedThroughId) {
    btArchiveFail('BACKTEST_ARCHIVE_CURSOR_STALE', '归档目录切点已变化，旧游标已失效。');
  }
  if ((response.has_more && (typeof response.next_cursor !== 'string' || !response.next_cursor))
      || (response.has_more && response.next_cursor.length > BT_ARCHIVE_CURSOR_MAX_LENGTH)
      || (response.has_more && response.next_cursor === start.cursor)
      || (!response.has_more && response.next_cursor !== null)
      || (response.has_more && !response.reports.length)) {
    btArchiveFail('BACKTEST_ARCHIVE_PAGE_INVALID', '归档分页游标或终页标记无效。');
  }
  const seen = new Set();
  let previousId = start.upper_bound_id;
  for (const item of response.reports) {
    if (!btArchivedSummaryIsValid(item) || seen.has(item.backtest_id)
        || (previousId && item.backtest_id >= previousId)
        || (response.through_backtest_id && item.backtest_id > response.through_backtest_id)) {
      btArchiveFail('BACKTEST_ARCHIVE_PAGE_INVALID', '归档页包含无效、重复、乱序或超出切点的报告。');
    }
    seen.add(item.backtest_id);
    previousId = item.backtest_id;
  }
  if (response.reports.length && !response.through_backtest_id) {
    btArchiveFail('BACKTEST_ARCHIVE_PAGE_INVALID', '非空归档页缺少固定目录切点。');
  }
  return response;
}

async function btLoadArchivedPage(start, pageIndex, { reset = false } = {}) {
  const scope = btCaptureReportScope();
  const button = $(BT_ARCHIVE_REFRESH_ID);
  const list = $(BT_ARCHIVE_LIST_ID);
  const reportHost = $(BT_ARCHIVE_REPORT_ID);
  if (!scope || !list || !reportHost || btArchiveLoading || btArchiveExportBusy) return;
  const request = ++btArchivePageRequest;
  const current = () => request === btArchivePageRequest && btReportScopeIsCurrent(scope);
  ++btArchiveReportRequest;
  reportHost.textContent = '';
  if (reset) {
    btResetArchivedPageWindow();
    list.textContent = '正在只读读取独立归档清单…';
    reportHost.textContent = '';
  }
  btArchiveLoading = true;
  if (button) button.disabled = true;
  btRenderArchivePager();
  try {
    const response = await post('/api/workbench/backtest_archived_list', {
      limit: BT_ARCHIVE_PAGE_SIZE,
      cursor: start.cursor,
    });
    if (!current()) return;
    const expectedThroughId = pageIndex === 0 ? undefined : btArchiveThroughId;
    const page = btValidateArchivedPage(response, start, expectedThroughId);
    btRememberArchivePageStart(start, pageIndex);
    if (pageIndex === 0) btArchiveThroughId = page.through_backtest_id;
    btArchivePageIndex = pageIndex;
    btArchivePage = page;
    list.innerHTML = page.reports.length
      ? page.reports.map(btArchivedSummaryHtml).join('')
      : '<p class="field-hint">没有可读取的已归档终态回测报告。</p>';
  } catch (error) {
    if (!current()) return;
    const code = error?.code || '';
    const cursorInvalid = [
      'BACKTEST_ARCHIVE_CURSOR_INVALID', 'BACKTEST_ARCHIVE_CURSOR_STALE', 'BACKTEST_ARCHIVE_PAGE_INVALID',
    ].includes(code);
    if (cursorInvalid) {
      btResetArchivedPageWindow();
      reportHost.textContent = '';
      list.textContent = '归档游标失效、响应无效或归档集合已变化；请点击“读取已归档回测”重新读取第一页。';
    } else {
      list.textContent = '读取已归档回测失败：' + btErrorText(error);
    }
  } finally {
    if (current()) {
      btArchiveLoading = false;
      if (button) button.disabled = false;
      btRenderArchivePager();
    }
  }
}

async function btLoadArchivedReports() {
  return btLoadArchivedPage({ cursor: null, upper_bound_id: null }, 0, { reset: true });
}

async function btLoadArchivedNextPage() {
  const currentLastId = btArchivePage?.reports?.at(-1)?.backtest_id;
  if (btArchiveLoading || !btArchivePage?.has_more || !currentLastId
      || typeof btArchivePage.next_cursor !== 'string') return;
  return btLoadArchivedPage({ cursor: btArchivePage.next_cursor, upper_bound_id: currentLastId }, btArchivePageIndex + 1);
}

async function btLoadArchivedPreviousPage() {
  if (btArchiveLoading || btArchivePageIndex <= btArchiveWindowStartPageIndex) return;
  const pageIndex = btArchivePageIndex - 1;
  const start = btArchivePageStarts[pageIndex - btArchiveWindowStartPageIndex];
  if (!start) return;
  return btLoadArchivedPage(start, pageIndex);
}

function btArchiveAccountScope(state = getWorkbench()) {
  return restoredHistoryAccountId(state)
    || stoppedProfileHistoryAccountId(state)
    || visibleLedger(state)?.account_id
    || state?.account_setup?.account?.account_id
    || null;
}

// The host selects the account. Every view request also keeps an epoch so
// A -> B -> A cannot revive a response from the first A selection.
function btRefreshReportAccount(state, error) {
  const candidate = error ? null : btArchiveAccountScope(state);
  const accountId = typeof candidate === 'string' && candidate ? candidate : null;
  if (accountId === btReportAccountId) return;
  btReportAccountId = accountId;
  ++btReportScopeEpoch;
  ++btActiveRequest;
  ++btArchivePageRequest;
  ++btArchiveReportRequest;
  btStopUiTimer();
  btArchiveExportController?.abort();
  btArchiveExportController = null;
  btArchiveExportBusy = false;
  btArchiveLoading = false;
  btResetArchivedPageWindow();
  const list = $(BT_ARCHIVE_LIST_ID);
  if (list) list.textContent = accountId ? '账户已切换，请读取当前账户的已归档回测。' : '当前账户身份未就绪。';
  const report = $(BT_ARCHIVE_REPORT_ID);
  if (report) report.textContent = '';
  btSetArchiveExportStatus('请读取当前账户的归档页后导出。');
  btShowForm();
  btRenderArchivePager();
}

function btCaptureReportScope() {
  btRefreshReportAccount(getWorkbench());
  return btReportAccountId ? { accountId: btReportAccountId, epoch: btReportScopeEpoch } : null;
}

function btReportScopeIsCurrent(scope) {
  return !!scope && scope.epoch === btReportScopeEpoch && scope.accountId === btReportAccountId
    && scope.accountId === btArchiveAccountScope();
}

function btSetArchiveExportStatus(message) {
  const status = $('bt-archive-export-status');
  if (status) status.textContent = message;
}

function btCheckArchiveExportScope(signal, capturedAccountId, deadline) {
  if (signal.aborted) btArchiveFail('BACKTEST_ARCHIVE_EXPORT_CANCELLED', '完整归档导出已取消。');
  if (Date.now() >= deadline) btArchiveFail('BACKTEST_ARCHIVE_EXPORT_DEADLINE', '完整归档导出超过时间上限。');
  if (btArchiveAccountScope() !== capturedAccountId) {
    btArchiveFail('BACKTEST_ARCHIVE_EXPORT_SCOPE_CHANGED', '导出期间当前账户发生变化。');
  }
}

async function btExportAllArchivedReports() {
  const scope = btCaptureReportScope();
  if (!scope) return;
  if (btArchiveExportBusy || btArchiveLoading || !btArchivePage) return;
  const capturedAccountId = btArchiveAccountScope();
  if (typeof capturedAccountId !== 'string' || !capturedAccountId) {
    btSetArchiveExportStatus('当前账户身份未就绪，不能导出回测归档。请重新读取当前账户的归档页。');
    return;
  }
  const controller = new AbortController();
  const deadline = Date.now() + BT_ARCHIVE_EXPORT_DEADLINE_MS;
  const reportBodies = [];
  const reportIds = new Set();
  const cursors = new Set();
  let encoder;
  let reportBytes = 0;
  let reportCount = 0;
  let pageCount = 0;
  let cursor = null;
  let upperBoundId = null;
  let throughBacktestId;
  let complete = false;

  btArchiveExportBusy = true;
  btArchiveExportController = controller;
  btSetArchiveExportStatus('正在从归档首页读取固定切点，并逐条核验完整回测报告…');
  btRenderArchivePager();
  try {
    encoder = new TextEncoder();
    for (;;) {
      btCheckArchiveExportScope(controller.signal, capturedAccountId, deadline);
      const start = { cursor, upper_bound_id: upperBoundId };
      const response = await post('/api/workbench/backtest_archived_list', {
        limit: BT_ARCHIVE_PAGE_SIZE,
        cursor,
      }, { signal: controller.signal, timeoutMs: 30_000 });
      btCheckArchiveExportScope(controller.signal, capturedAccountId, deadline);
      const page = btValidateArchivedPage(response, start, pageCount ? throughBacktestId : undefined);
      if (pageCount === 0) throughBacktestId = page.through_backtest_id;
      pageCount += 1;

      for (const summary of page.reports) {
        btCheckArchiveExportScope(controller.signal, capturedAccountId, deadline);
        if (reportIds.has(summary.backtest_id)) {
          btArchiveFail('BACKTEST_ARCHIVE_EXPORT_DUPLICATE', '完整归档分页返回了重复报告。');
        }
        if (reportCount >= BT_ARCHIVE_EXPORT_MAX_REPORTS) {
          btArchiveFail('BACKTEST_ARCHIVE_EXPORT_LIMIT', '归档报告数量超过导出上限；没有生成部分文件。');
        }
        reportIds.add(summary.backtest_id);
        const report = await post('/api/workbench/backtest_archived_report', {
          backtest_id: summary.backtest_id,
        }, { signal: controller.signal, timeoutMs: 30_000 });
        btCheckArchiveExportScope(controller.signal, capturedAccountId, deadline);
        if (!report || typeof report !== 'object' || Array.isArray(report)
            || report.backtest_id !== summary.backtest_id
            || report.evidence_label !== BT_ARCHIVE_EVIDENCE_LABEL
            || !BT_TERMINAL_STATES.has(report.status)
            || report.status !== summary.status) {
          btArchiveFail('BACKTEST_ARCHIVE_EXPORT_REPORT_INVALID', '报告身份、终态或回放证据与归档摘要不一致。');
        }
        const serialized = serializeBacktestReport(report);
        if (typeof serialized !== 'string') {
          btArchiveFail('BACKTEST_ARCHIVE_EXPORT_REPORT_INVALID', '完整回测报告无法序列化。');
        }
        reportBytes += encoder.encode(serialized).byteLength;
        if (reportBytes > BT_ARCHIVE_EXPORT_MAX_BYTES) {
          btArchiveFail('BACKTEST_ARCHIVE_EXPORT_LIMIT', '完整回测报告超过 64 MiB 导出上限；没有生成部分文件。');
        }
        reportBodies.push(serialized);
        reportCount += 1;
        btSetArchiveExportStatus(`正在核验固定切点 ${throughBacktestId || '空'}：第 ${pageCount} 页，已取得 ${reportCount} 份完整报告。`);
      }

      if (!page.has_more) {
        complete = true;
        break;
      }
      if (cursors.has(page.next_cursor)) {
        btArchiveFail('BACKTEST_ARCHIVE_EXPORT_CURSOR_REPEATED', '完整归档游标重复，未开放导出文件。');
      }
      cursors.add(page.next_cursor);
      upperBoundId = page.reports.at(-1)?.backtest_id || null;
      cursor = page.next_cursor;
    }

    btCheckArchiveExportScope(controller.signal, capturedAccountId, deadline);
    if (!complete || reportCount !== reportIds.size) {
      btArchiveFail('BACKTEST_ARCHIVE_EXPORT_INCOMPLETE', '未能核验固定切点内的全部归档报告。');
    }
    const header = JSON.stringify({
      schema: 'AQN-BACKTEST-ARCHIVE-EXPORT/1',
      execution_authority: false,
      evidence_label: BT_ARCHIVE_EVIDENCE_LABEL,
      account_id: capturedAccountId,
      complete: true,
      through_backtest_id: throughBacktestId ?? null,
      page_size: BT_ARCHIVE_PAGE_SIZE,
      page_count: pageCount,
      report_count: reportCount,
    });
    const contents = header.slice(0, -1) + ',"reports":[' + reportBodies.join(',') + ']}';
    const bytes = encoder.encode(contents).byteLength;
    if (bytes > BT_ARCHIVE_EXPORT_MAX_BYTES) {
      btArchiveFail('BACKTEST_ARCHIVE_EXPORT_LIMIT', '完整归档文件超过 64 MiB 导出上限；没有生成部分文件。');
    }
    let url = null;
    let link = null;
    try {
      url = URL.createObjectURL(new Blob([contents], { type: 'application/json;charset=utf-8' }));
      link = document.createElement('a');
      link.href = url;
      const safeCut = String(throughBacktestId || 'empty').replace(/[^A-Za-z0-9._-]/g, '_');
      link.download = `aqn-backtest-archive-through-${safeCut}.json`;
      document.body?.append(link);
      link.click();
      btSetArchiveExportStatus(`完整回测归档已核验：${reportCount} 份报告、${pageCount} 页，固定截至 ${throughBacktestId || '空'}。已请求浏览器下载；保存状态由浏览器管理。`);
      notice('完整回测归档已准备', `固定切点内 ${reportCount} 份 CONTROLLED/REPLAY 报告已完整核验；浏览器是否保存由浏览器管理。`);
    } finally {
      link?.remove();
      if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
    }
  } catch (error) {
    if (!btReportScopeIsCurrent(scope)) return;
    if (error?.code === 'BACKTEST_ARCHIVE_EXPORT_CANCELLED' || controller.signal.aborted) {
      btSetArchiveExportStatus('完整归档导出已取消；未生成或开放部分文件。');
    } else {
      const reason = error?.code || error?.message || 'BACKTEST_ARCHIVE_EXPORT_FAILED';
      btSetArchiveExportStatus(`完整归档导出失败（${reason}）；未生成或开放部分文件。`);
    }
  } finally {
    if (btArchiveExportController === controller) {
      btArchiveExportBusy = false;
      btArchiveExportController = null;
      btRenderArchivePager();
    }
  }
}

async function btLoadArchivedReport(id) {
  const scope = btCaptureReportScope();
  const host = $(BT_ARCHIVE_REPORT_ID);
  if (!scope || !host || btArchiveLoading || !BT_ARCHIVE_ID_PATTERN.test(id || '')) return;
  const request = ++btArchiveReportRequest;
  const current = () => request === btArchiveReportRequest && btReportScopeIsCurrent(scope);
  host.textContent = '正在只读读取已选归档报告…';
  try {
    const report = await post('/api/workbench/backtest_archived_report', { backtest_id: id });
    if (!current()) return;
    btValidateReportIdentity(report, id);
    host.innerHTML = btReportHtml(report, report, { archived: true });
    btWireReportExport(report, id, BT_ARCHIVE_EXPORT_ID, current);
  } catch (error) {
    if (current()) host.textContent = '读取已归档报告失败：' + btErrorText(error);
  }
}

function financeArchiveIsObject(value) {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

function financeArchiveDigestIsValid(value) {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
}

function financeArchiveCursorIsValid(value) {
  return financeArchiveIsObject(value)
    && Object.keys(value).sort().join(',') === 'digest,seq'
    && Number.isSafeInteger(value.seq)
    && value.seq >= 0
    && (value.seq === 0 ? value.digest === null : financeArchiveDigestIsValid(value.digest));
}

function financeArchiveCursorEquals(left, right) {
  return left?.seq === right?.seq && left?.digest === right?.digest;
}

function financeArchiveFail(code) {
  const error = new Error(code);
  error.code = code;
  throw error;
}

function validateFinanceArchivePage(response, requestedCursor, expectedCut = null) {
  const envelopeKeys = [
    'account_id', 'cursor', 'execution_authority', 'has_more', 'rows', 'schema',
    'source_owner', 'through_digest', 'through_seq',
  ].sort().join(',');
  if (!financeArchiveIsObject(response)
      || Object.keys(response).sort().join(',') !== envelopeKeys
      || response.schema !== FINANCE_ARCHIVE_SCHEMA
      || response.execution_authority !== false) {
    financeArchiveFail('FINANCE_ARCHIVE_INVALID_RESPONSE');
  }
  if (response.source_owner !== FINANCE_ARCHIVE_SOURCE_OWNER
      || typeof response.account_id !== 'string' || !response.account_id
      || !Number.isSafeInteger(response.through_seq) || response.through_seq < 0
      || (response.through_seq === 0
        ? response.through_digest !== null
        : !financeArchiveDigestIsValid(response.through_digest))) {
    financeArchiveFail('FINANCE_ARCHIVE_OWNER_INVALID');
  }
  if (expectedCut && response.account_id !== expectedCut.account_id) {
    financeArchiveFail('FINANCE_ARCHIVE_ACCOUNT_MISMATCH');
  }
  if (expectedCut && (response.through_seq !== expectedCut.through_seq
      || response.through_digest !== expectedCut.through_digest)) {
    financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
  }
  if (requestedCursor.seq > response.through_seq
      || (requestedCursor.seq === response.through_seq
        && requestedCursor.digest !== response.through_digest)) {
    financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
  }
  if (!Array.isArray(response.rows) || response.rows.length > FINANCE_ARCHIVE_LIMIT
      || typeof response.has_more !== 'boolean'
      || !financeArchiveCursorIsValid(response.cursor)) {
    financeArchiveFail('FINANCE_ARCHIVE_INVALID_RESPONSE');
  }

  let expectedSeq = requestedCursor.seq + 1;
  let lastCursor = requestedCursor;
  for (const row of response.rows) {
    if (!financeArchiveIsObject(row)
        || Object.keys(row).sort().join(',') !== 'body,reference'
        || !financeArchiveIsObject(row.reference)
        || Object.keys(row.reference).sort().join(',') !== 'account_id,digest,owner,seq'
        || row.reference.owner !== response.source_owner
        || row.reference.account_id !== response.account_id
        || !Number.isSafeInteger(row.reference.seq)
        || row.reference.seq !== expectedSeq
        || !financeArchiveDigestIsValid(row.reference.digest)
        || !financeArchiveIsObject(row.body)) {
      financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
    }
    lastCursor = { seq: row.reference.seq, digest: row.reference.digest };
    expectedSeq += 1;
  }
  if (!financeArchiveCursorEquals(response.cursor, lastCursor)
      || (requestedCursor.seq < response.through_seq && !response.rows.length)
      || response.has_more !== (response.cursor.seq < response.through_seq)) {
    financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
  }
  if (response.rows.length && response.cursor.seq > response.through_seq) {
    financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
  }
  return {
    cut: {
      account_id: response.account_id,
      through_seq: response.through_seq,
      through_digest: response.through_digest,
    },
    rows: response.rows,
    cursor: response.cursor,
    has_more: response.has_more,
  };
}

function financeArchiveErrorCode(error) {
  const code = error?.code || error?.body?.code;
  return Object.hasOwn(FINANCE_ARCHIVE_ERROR_TEXT, code)
    ? code : 'FINANCE_ARCHIVE_UNAVAILABLE';
}

function renderFinanceArchiveControls() {
  const load = $('finance-archive-load');
  const previous = $('finance-archive-previous');
  const next = $('finance-archive-next');
  if (load) load.disabled = financeArchiveLoading;
  if (previous) previous.disabled = financeArchiveLoading || !financeArchivePageData || financeArchivePageIndex <= 0;
  if (next) next.disabled = financeArchiveLoading || !financeArchivePageData || !financeArchivePageData.has_more;
}

function renderFinanceArchivePage(page) {
  const status = $('finance-archive-status');
  const pageStatus = $('finance-archive-page-status');
  const host = $('finance-archive-rows');
  if (!page || !financeArchiveCut) {
    if (pageStatus) pageStatus.textContent = '';
    if (host) host.replaceChildren();
    return;
  }
  const firstSeq = page.rows[0]?.reference.seq ?? null;
  const lastSeq = page.rows.at(-1)?.reference.seq ?? null;
  if (status) {
    status.textContent = `Ledger 账户 ${financeArchiveCut.account_id} · 固定切点 ${financeArchiveCut.through_seq}` +
      (financeArchiveCut.through_digest ? ` / ${financeArchiveCut.through_digest}` : ' / 空账本') +
      ` · 本页 ${page.rows.length} 条${page.has_more ? ' · 还有后续页面' : ' · 已到切点'}`;
  }
  if (pageStatus) {
    pageStatus.textContent = firstSeq === null ? '当前切点没有记录' : `序号 ${firstSeq}–${lastSeq}`;
  }
  if (!host) return;
  host.replaceChildren();
  for (const row of page.rows) {
    const item = document.createElement('details');
    item.className = 'card card-muted';
    const title = document.createElement('summary');
    title.textContent = `Ledger #${row.reference.seq} · ${row.reference.digest}`;
    const detail = document.createElement('pre');
    detail.style.whiteSpace = 'pre-wrap';
    // textContent treats the owner body as text; no owner-supplied markup is executed.
    detail.textContent = JSON.stringify({ reference: row.reference, body: row.body }, null, 2);
    item.append(title, detail);
    host.append(item);
  }
  if (!page.rows.length) {
    const empty = document.createElement('p');
    empty.className = 'field-hint';
    empty.textContent = '固定切点内没有财务事实记录。';
    host.append(empty);
  }
}

async function financeArchiveLoad({ direction = 'first', cursor = { seq: 0, digest: null } } = {}) {
  if (financeArchiveLoading) return;
  const first = direction === 'first';
  if (first) {
    financeArchiveCut = null;
    financeArchivePageData = null;
    financeArchivePageStarts = [];
    financeArchivePageIndex = 0;
    renderFinanceArchivePage(null);
  }
  financeArchiveLoading = true;
  const status = $('finance-archive-status');
  if (status) status.textContent = '正在从 Ledger 只读读取固定切点页面…';
  renderFinanceArchiveControls();
  try {
    const payload = first ? { limit: FINANCE_ARCHIVE_LIMIT } : {
      through_seq: financeArchiveCut.through_seq,
      through_digest: financeArchiveCut.through_digest,
      account_id: financeArchiveCut.account_id,
      cursor,
      limit: FINANCE_ARCHIVE_LIMIT,
    };
    const response = await post('/api/workbench/finance_archive_page', payload);
    const page = validateFinanceArchivePage(response, cursor, first ? null : financeArchiveCut);
    if (first) {
      financeArchiveCut = page.cut;
      financeArchivePageStarts = [{ seq: 0, digest: null }];
      financeArchivePageIndex = 0;
    } else if (direction === 'next') {
      const nextIndex = financeArchivePageIndex + 1;
      const existingStart = financeArchivePageStarts[nextIndex];
      if (existingStart && !financeArchiveCursorEquals(existingStart, cursor)) {
        financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
      }
      if (!existingStart) financeArchivePageStarts.push(cursor);
      financeArchivePageIndex = nextIndex;
    } else if (direction === 'previous') {
      if (financeArchivePageIndex <= 0
          || !financeArchiveCursorEquals(financeArchivePageStarts[financeArchivePageIndex - 1], cursor)) {
        financeArchiveFail('FINANCE_ARCHIVE_SOURCE_CHANGED');
      }
      financeArchivePageIndex -= 1;
    }
    financeArchivePageData = page;
    renderFinanceArchivePage(page);
  } catch (error) {
    financeArchiveCut = null;
    financeArchivePageData = null;
    financeArchivePageStarts = [];
    financeArchivePageIndex = 0;
    renderFinanceArchivePage(null);
    const code = financeArchiveErrorCode(error);
    if (status) status.textContent = `${FINANCE_ARCHIVE_ERROR_TEXT[code]} (${code})`;
  } finally {
    financeArchiveLoading = false;
    renderFinanceArchiveControls();
  }
}

function wireFinanceArchiveUi() {
  $('finance-archive-load')?.addEventListener('click', () => financeArchiveLoad({ direction: 'first' }));
  $('finance-archive-next')?.addEventListener('click', () => {
    if (!financeArchivePageData?.has_more || financeArchiveLoading) return;
    return financeArchiveLoad({ direction: 'next', cursor: financeArchivePageData.cursor });
  });
  $('finance-archive-previous')?.addEventListener('click', () => {
    if (financeArchivePageIndex <= 0 || financeArchiveLoading) return;
    return financeArchiveLoad({
      direction: 'previous',
      cursor: financeArchivePageStarts[financeArchivePageIndex - 1],
    });
  });
}

function restoreAttemptIsObject(value) {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

function restoreAttemptDigestIsValid(value) {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
}

function restoreAttemptCursorIsValid(value) {
  return value === null || (typeof value === 'string'
    && value.length > 0 && value.length <= 2048 && /^[\x21-\x7e]+$/.test(value));
}

function restoreAttemptFail(code) {
  const error = new Error(code);
  error.code = code;
  throw error;
}

function validateRestoreAttemptHistoryPage(response, start, expectedCut = null) {
  const expectedEnvelope = [
    'execution_authority', 'events', 'next_cursor', 'profile_id', 'schema_id',
    'through_digest', 'through_seq',
  ].sort().join(',');
  if (!restoreAttemptIsObject(response)
      || Object.keys(response).sort().join(',') !== expectedEnvelope
      || response.execution_authority !== false
      || response.schema_id !== RESTORE_ATTEMPT_PAGE_SCHEMA) {
    restoreAttemptFail('RESTORE_ATTEMPT_PAGE_INVALID');
  }
  if (typeof response.profile_id !== 'string'
      || !/^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$/.test(response.profile_id)
      || !Number.isSafeInteger(response.through_seq) || response.through_seq < 0
      || (response.through_seq === 0
        ? response.through_digest !== null
        : !restoreAttemptDigestIsValid(response.through_digest))) {
    restoreAttemptFail('RESTORE_ATTEMPT_PAGE_INVALID');
  }
  if (expectedCut && response.profile_id !== expectedCut.profile_id) {
    restoreAttemptFail('RESTORE_ATTEMPT_PROFILE_MISMATCH');
  }
  if (expectedCut && (response.through_seq !== expectedCut.through_seq
      || response.through_digest !== expectedCut.through_digest)) {
    restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
  }
  if (!Array.isArray(response.events) || response.events.length > RESTORE_ATTEMPT_PAGE_SIZE
      || !restoreAttemptCursorIsValid(response.next_cursor)
      || start.after_seq > response.through_seq) {
    restoreAttemptFail('RESTORE_ATTEMPT_PAGE_INVALID');
  }

  let expectedSeq = start.after_seq + 1;
  let previousDigest = start.after_digest;
  for (const event of response.events) {
    if (!restoreAttemptIsObject(event)
        || Object.keys(event).sort().join(',') !== RESTORE_ATTEMPT_EVENT_FIELDS
        || event.profile_id !== response.profile_id
        || !Number.isSafeInteger(event.seq) || event.seq !== expectedSeq
        || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(event.attempt_id || '')
        || !restoreAttemptDigestIsValid(event.digest)
        || event.prev_digest !== previousDigest
        || (event.prev_digest !== null && !restoreAttemptDigestIsValid(event.prev_digest))
        || (event.source_manifest_sha256 !== null
          && !restoreAttemptDigestIsValid(event.source_manifest_sha256))
        || typeof event.recorded_at_utc !== 'string'
        || !/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z$/.test(event.recorded_at_utc)) {
      restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
    }
    if (event.event_type === 'STARTED') {
      if (event.outcome !== 'STARTED' || event.reason_code !== null) {
        restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
      }
    } else if (event.event_type === 'TERMINAL') {
      if (!RESTORE_ATTEMPT_REASON_CODES[event.outcome]?.has(event.reason_code)) {
        restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
      }
    } else {
      restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
    }
    previousDigest = event.digest;
    expectedSeq += 1;
  }

  const lastSeq = response.events.at(-1)?.seq ?? start.after_seq;
  const hasMore = lastSeq < response.through_seq;
  if ((response.events.length === 0 && lastSeq < response.through_seq)
      || (response.next_cursor !== null) !== hasMore
      || (response.next_cursor !== null && response.events.length !== RESTORE_ATTEMPT_PAGE_SIZE)
      || (response.next_cursor !== null && response.next_cursor === start.cursor)
      || (!hasMore && (lastSeq !== response.through_seq || previousDigest !== response.through_digest))) {
    restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
  }
  return {
    cut: {
      profile_id: response.profile_id,
      through_seq: response.through_seq,
      through_digest: response.through_digest,
    },
    events: response.events,
    next_cursor: response.next_cursor,
  };
}

function restoreAttemptErrorMessage(error) {
  if (RESTORE_ATTEMPT_UI_ERRORS[error?.code]) return RESTORE_ATTEMPT_UI_ERRORS[error.code];
  const ownerCode = error?.body?.code;
  if (typeof ownerCode === 'string' && /^PROFILE_RESTORE_ATTEMPT_[A-Z0-9_]{1,80}$/.test(ownerCode)) {
    return `恢复日志暂时不可读取（${ownerCode}）。`;
  }
  return RESTORE_ATTEMPT_UI_ERRORS.RESTORE_ATTEMPT_HISTORY_UNAVAILABLE;
}

function renderRestoreAttemptHistoryControls() {
  const load = $('restore-attempt-history-load');
  const previous = $('restore-attempt-history-previous');
  const next = $('restore-attempt-history-next');
  if (load) load.disabled = restoreAttemptHistoryLoading;
  if (previous) previous.disabled = restoreAttemptHistoryLoading
    || !restoreAttemptHistoryPage || restoreAttemptHistoryPageIndex <= 0;
  if (next) next.disabled = restoreAttemptHistoryLoading
    || !restoreAttemptHistoryPage || restoreAttemptHistoryPage.next_cursor === null;
}

function renderRestoreAttemptHistoryPage(page) {
  const status = $('restore-attempt-history-status');
  const pageStatus = $('restore-attempt-history-page-status');
  const host = $('restore-attempt-history-events');
  if (!page || !restoreAttemptHistoryCut) {
    if (pageStatus) pageStatus.textContent = '';
    if (host) host.replaceChildren();
    return;
  }
  const firstSeq = page.events[0]?.seq ?? null;
  const lastSeq = page.events.at(-1)?.seq ?? null;
  if (status) {
    status.textContent = `配置 ${restoreAttemptHistoryCut.profile_id} · 固定切点 ${restoreAttemptHistoryCut.through_seq}` +
      (restoreAttemptHistoryCut.through_digest ? ` / ${restoreAttemptHistoryCut.through_digest}` : ' / 空日志') +
      ` · 本页 ${page.events.length} 条`;
  }
  if (pageStatus) {
    pageStatus.textContent = firstSeq === null ? '当前切点没有记录' : `序号 ${firstSeq}–${lastSeq}`;
  }
  if (!host) return;
  host.replaceChildren();
  for (const event of page.events) {
    const item = document.createElement('article');
    item.className = 'tile';
    const heading = document.createElement('h3');
    heading.className = 'k';
    heading.textContent = `序号 ${event.seq} · ${event.event_type}`;
    const detail = document.createElement('pre');
    detail.style.whiteSpace = 'pre-wrap';
    detail.textContent = JSON.stringify({
      seq: event.seq,
      digest: event.digest,
      event_type: event.event_type,
      outcome: event.outcome,
      reason_code: event.reason_code,
      recorded_at_utc: event.recorded_at_utc,
      source_manifest_sha256: event.source_manifest_sha256,
    }, null, 2);
    item.append(heading, detail);
    host.append(item);
  }
  if (!page.events.length) {
    const empty = document.createElement('p');
    empty.className = 'field-hint';
    empty.textContent = '固定切点内没有恢复尝试记录。';
    host.append(empty);
  }
}

function restoreAttemptPageStartEquals(left, right) {
  return left?.cursor === right?.cursor
    && left?.after_seq === right?.after_seq
    && left?.after_digest === right?.after_digest;
}

async function loadRestoreAttemptHistory({ direction = 'first', start = { cursor: null, after_seq: 0, after_digest: null } } = {}) {
  if (restoreAttemptHistoryLoading) return;
  const first = direction === 'first';
  if (first) {
    restoreAttemptHistoryCut = null;
    restoreAttemptHistoryPage = null;
    restoreAttemptHistoryFirstPage = null;
    restoreAttemptHistoryPageStarts = [];
    restoreAttemptHistoryPageIndex = 0;
    renderRestoreAttemptHistoryPage(null);
  }
  restoreAttemptHistoryLoading = true;
  const status = $('restore-attempt-history-status');
  if (status) status.textContent = '正在只读读取恢复日志固定切点…';
  renderRestoreAttemptHistoryControls();
  try {
    const payload = start.cursor === null
      ? { limit: RESTORE_ATTEMPT_PAGE_SIZE }
      : { cursor: start.cursor, limit: RESTORE_ATTEMPT_PAGE_SIZE };
    const response = await post('/api/workbench/restore_attempt_history_page', payload);
    const page = validateRestoreAttemptHistoryPage(response, start, first ? null : restoreAttemptHistoryCut);
    if (first) {
      restoreAttemptHistoryCut = page.cut;
      restoreAttemptHistoryPageStarts = [{ cursor: null, after_seq: 0, after_digest: null }];
      restoreAttemptHistoryPageIndex = 0;
      restoreAttemptHistoryFirstPage = page;
    } else if (direction === 'next') {
      const nextIndex = restoreAttemptHistoryPageIndex + 1;
      const oldStart = restoreAttemptHistoryPageStarts[nextIndex];
      if (oldStart && !restoreAttemptPageStartEquals(oldStart, start)) {
        restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
      }
      if (!oldStart) restoreAttemptHistoryPageStarts.push(start);
      restoreAttemptHistoryPageIndex = nextIndex;
    } else if (direction === 'previous') {
      if (restoreAttemptHistoryPageIndex <= 0
          || !restoreAttemptPageStartEquals(restoreAttemptHistoryPageStarts[restoreAttemptHistoryPageIndex - 1], start)) {
        restoreAttemptFail('RESTORE_ATTEMPT_SOURCE_CHANGED');
      }
      restoreAttemptHistoryPageIndex -= 1;
    }
    restoreAttemptHistoryPage = page;
    if (restoreAttemptHistoryPageIndex === 0) restoreAttemptHistoryFirstPage = page;
    renderRestoreAttemptHistoryPage(page);
  } catch (error) {
    restoreAttemptHistoryCut = null;
    restoreAttemptHistoryPage = null;
    restoreAttemptHistoryFirstPage = null;
    restoreAttemptHistoryPageStarts = [];
    restoreAttemptHistoryPageIndex = 0;
    renderRestoreAttemptHistoryPage(null);
    if (status) status.textContent = `${restoreAttemptErrorMessage(error)} (${error?.code || error?.body?.code || 'RESTORE_ATTEMPT_HISTORY_UNAVAILABLE'})`;
  } finally {
    restoreAttemptHistoryLoading = false;
    renderRestoreAttemptHistoryControls();
  }
}

function wireRestoreAttemptHistoryUi() {
  $('restore-attempt-history-load')?.addEventListener('click', () => loadRestoreAttemptHistory({ direction: 'first' }));
  $('restore-attempt-history-next')?.addEventListener('click', () => {
    if (!restoreAttemptHistoryPage || restoreAttemptHistoryPage.next_cursor === null || restoreAttemptHistoryLoading) return;
    const last = restoreAttemptHistoryPage.events.at(-1);
    if (!last) return;
    return loadRestoreAttemptHistory({ direction: 'next', start: {
      cursor: restoreAttemptHistoryPage.next_cursor,
      after_seq: last.seq,
      after_digest: last.digest,
    } });
  });
  $('restore-attempt-history-previous')?.addEventListener('click', () => {
    if (restoreAttemptHistoryPageIndex <= 0 || restoreAttemptHistoryLoading) return;
    if (restoreAttemptHistoryPageIndex === 1 && restoreAttemptHistoryFirstPage) {
      restoreAttemptHistoryPageIndex = 0;
      restoreAttemptHistoryPage = restoreAttemptHistoryFirstPage;
      renderRestoreAttemptHistoryPage(restoreAttemptHistoryPage);
      renderRestoreAttemptHistoryControls();
      return;
    }
    return loadRestoreAttemptHistory({
      direction: 'previous',
      start: restoreAttemptHistoryPageStarts[restoreAttemptHistoryPageIndex - 1],
    });
  });
}

function wireArchivedBacktestUi() {
  const refresh = $(BT_ARCHIVE_REFRESH_ID);
  const list = $(BT_ARCHIVE_LIST_ID);
  btEnsureArchivePager();
  if (refresh) {
    refresh.disabled = false;
    refresh.addEventListener('click', btLoadArchivedReports);
  }
  list?.addEventListener('click', (event) => {
    const button = event.target?.closest?.('button[data-archived-backtest-id]');
    const id = button?.getAttribute?.('data-archived-backtest-id');
    if (id && BT_ARCHIVE_ID_PATTERN.test(id)) return btLoadArchivedReport(id);
  });
}

async function btStartPolling(id) {
  const scope = btCaptureReportScope();
  if (!scope) return;
  btStopUiTimer();
  const request = ++btActiveRequest;
  const current = () => request === btActiveRequest && btReportScopeIsCurrent(scope);
  btRunId = id;
  btStopFeedback = null;
  const startedAt = Date.now();
  // One scoped status read at a time; an earlier timer response cannot replace
  // the terminal report, and a changed account cannot continue this old run.
  try {
    while (current()) {
      const status = await backtestStatus(id);
      if (!current()) return;
      if (status?.backtest_id !== id) throw new Error('回测状态身份与当前运行不一致。');
      btRenderRunning(status);
      if (BT_TERMINAL_STATES.has(status.status)) {
        await btLoadReport(id, status);
        return;
      }
      if (Date.now() - startedAt + 2000 > 30 * 60 * 1000) {
        const error = new Error('等待回测超过 30 分钟；可继续查询原运行。');
        error.code = 'BACKTEST_POLL_TIMEOUT';
        throw error;
      }
      await new Promise((resolve) => {
        btUiWaitResolve = resolve;
        btUiTimer = setTimeout(() => {
          btUiTimer = null;
          btUiWaitResolve = null;
          resolve();
        }, 2000);
      });
    }
  } catch (err) {
    if (current()) {
      btStopUiTimer();
      btShowStoppedView(id, err);
    }
  }
}

// ---- 挂载 -------------------------------------------------------------------

function mountBacktestSection() {
  if ($(BT_SECTION_ID)) return null;
  const stack = document.querySelector('.stack-4');
  if (!stack) return null;
  const section = document.createElement('section');
  section.className = 'card';
  section.id = BT_SECTION_ID;
  const header = document.createElement('div');
  header.className = 'card-header';
  header.innerHTML =
    '<div><span class="eyebrow">CONTROLLED / REPLAY</span><h2 class="card-title">历史区间回测</h2>' +
    '<p class="card-subtitle">' + escapeHtml(BT_EVIDENCE_TEXT) + '。</p></div>';
  const body = document.createElement('div');
  body.className = 'stack-2';
  body.id = BT_BODY_ID;
  section.append(header, body);
  const compatibility = document.createElement('details');
  compatibility.id = 'legacy-backtest-tools';
  compatibility.className = 'advanced-config';
  const summary = document.createElement('summary');
  summary.textContent = '旧版回测与归档（兼容入口）';
  const explanation = document.createElement('p');
  explanation.className = 'field-hint';
  explanation.textContent = '当前流程是实际模拟记录 → 复盘 → 候选改进与本人批准，无需先做历史回测。旧工具和报告保留，原资格未知仍为未知；CONTROLLED/REPLAY 不作为当前自动模拟运行或真实成交的证明。';
  const archiveSection = $(BT_ARCHIVE_SECTION_ID);
  compatibility.append(summary, explanation, section);
  if (archiveSection) compatibility.append(archiveSection);
  stack.append(compatibility);
  return body;
}

function revealLegacyBacktestLink() {
  let id;
  try { id = decodeURIComponent(location.hash.slice(1)); } catch { return; }
  const compatibility = $('legacy-backtest-tools');
  const target = id ? $(id) : null;
  if (!compatibility || !target || !compatibility.contains(target)) return;
  compatibility.open = true;
  requestAnimationFrame(() => target.scrollIntoView({ behavior: 'smooth' }));
}

wireArchivedBacktestUi();
const accountReviewId = (state) => state?.account_setup?.status === 'INITIALIZED'
  && typeof state.account_setup.account?.account_id === 'string'
  ? state.account_setup.account.account_id : '';
function closeAvailableHistoryAccount(state, error, { archives = false } = {}) {
  if (error || !state || isCreditAccount(visibleLedger(state))
      || isCreditAccount(state.account_setup?.account)) return null;
  return restoredHistoryAccountId(state) || stoppedProfileHistoryAccountId(state)
    || state.runtime?.ledger?.account_id
    || ((archives || state.account_configuration?.status === 'CONFIGURED') ? accountReviewId(state) : null)
    || null;
}
const closeAvailableHistory = mountCloseAvailableHistory();
const closeAvailableLinkedKey = new URLSearchParams(location.search).get('close_available_command_key');
const refreshCloseAvailableAccount = (state, error) => closeAvailableHistory?.setAccountId(
  closeAvailableHistoryAccount(state, error), { commandKey: closeAvailableLinkedKey },
);
void refreshCloseAvailableAccount(getWorkbench());
onWorkbenchRefresh(refreshCloseAvailableAccount);
if (location.hash === '#close-available-history') {
  requestAnimationFrame(() => $('close-available-history')?.scrollIntoView({ behavior: 'smooth' }));
}
const strategyMessagesHistory = mountStrategyMessagesHistory();
strategyMessagesHistory?.setAccountId(accountReviewId(getWorkbench()));
onWorkbenchRefresh((state) => strategyMessagesHistory?.setAccountId(accountReviewId(state)));
const closeAvailableArchives = mountCloseAvailableArchives();
const refreshCloseAvailableArchivesAccount = (state, error) => closeAvailableArchives?.setAccountId(
  closeAvailableHistoryAccount(state, error, { archives: true }),
);
refreshCloseAvailableArchivesAccount(getWorkbench());
onWorkbenchRefresh(refreshCloseAvailableArchivesAccount);
const accountReview = mountAccountReview(
  document,
  post,
  getHostPreferences,
  () => accountReviewId(getWorkbench()),
);
onWorkbenchRefresh((state) => accountReview?.setAccountId(accountReviewId(state)));
const strategySummary = mountStrategySummary(document, post, get, () => accountReviewId(getWorkbench()));
onWorkbenchRefresh((state) => strategySummary?.setAccountId(accountReviewId(state)));
wireFinanceArchiveUi();
wireRestoreAttemptHistoryUi();
mountMinuteObservation(document);

const btHost = mountBacktestSection();
if (btHost) {
  btShowForm();
  revealLegacyBacktestLink();
  window.addEventListener('hashchange', revealLegacyBacktestLink);
}
btRefreshReportAccount(getWorkbench());
onWorkbenchRefresh(btRefreshReportAccount);
