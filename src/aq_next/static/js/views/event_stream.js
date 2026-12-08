// View: 事件流面板 (event stream) — T09.
//
// Renders the research/execution event feed (GET /api/events) grouped by round
// (round_key), one human-readable row per event with the 26-type Chinese
// mapping, severity badge, and a whitelist-based payload summary.  Like the
// other views, renderEventStream(state) is pure: it returns an HTML string and
// touches no DOM.  Interaction lives in wireEventStream(): risk-blocked rows
// expand their detail (规则名/指标 vs 阈值/未提交原因/研究是否继续/既有承诺收尾),
// the filter bar drives store-side filtering, 「加载更多」 pages with since=
// next_since, and 「有新事件」 appears only when latest_event_id outruns the
// rendered maximum while the user is not at the bottom — 点击增量拉取, no auto
// scroll interruption.  Clicking an event dispatches 'aqn-event-select' for
// the T10 mount (图表/持仓联动).
//
// Every value comes from the payload; absence renders as "—" never as 0
// (format.js known()).  Unknown type/severity/code strings show verbatim, so a
// new backend vocabulary entry is visible instead of hidden.

import {
  EVENT_TYPES, EVENT_TYPE_META, eventTypeMeta, SEVERITY_OPTIONS, severityMeta,
  RESULT_OPTIONS, ROLE_OPTIONS, OUTCOME_TEXT, DECISION_TEXT, SIDE_TEXT,
  scheduleReasonText, releaseReasonText, sourceKindText, riskCodeText, ruleText,
  DECISION_TYPES, BLOCKED_TYPES, LIMIT_DEFAULT,
} from '../terminal/event_stream_store.js';
import { groupByRound } from '../terminal/event_stream_store.js';
import { esc, known, money, num, when, emptyState } from '../terminal/format.js';

// ---- payload 摘要（白名单字段 → 人话; 未列字段不显示, 不自由展开 payload） ----

function partText(text) {
  return `<span class="es-part">${esc(text)}</span>`;
}

function partsSummary(parts) {
  const filtered = parts.filter(Boolean);
  return filtered.length ? filtered.map(partText).join('') : '';
}

function codesText(codes) {
  const list = Array.isArray(codes) ? codes : (codes ? [codes] : []);
  return list.map((code) => riskCodeText(String(code))).filter(Boolean).join('；');
}

function eventSummary(ev) {
  const p = ev.payload || {};
  const s = ev.symbol;
  switch (ev.type) {
    case 'SCHEDULE_TICK_SKIPPED':
      return partsSummary([`原因：${scheduleReasonText(p.reason)}`]);
    case 'SCHEDULE_TASK_STARTED':
      return partsSummary([`策略版本 ${known(p.strategy_version)}`]);
    case 'SCHEDULE_TASK_FINISHED':
      return partsSummary([
        `状态 ${known(p.status)}`,
        p.hold === true ? `观望：${esc(p.hold_reason || '原因未提供')}` : '',
      ]);
    case 'RESEARCH_SNAPSHOT_CAPTURED':
      return partsSummary([`快照 ${known(p.snapshot_id)} · ${num(p.symbols_count)} 个标的`]);
    case 'RESEARCH_ROLE_VIEW':
      return partsSummary([`${roleLabel(p.role)}：${esc(known(p.summary))}`]);
    case 'RESEARCH_TEAM_CONCLUSION':
      return partsSummary([
        `策略版本 ${known(p.strategy_version)}`,
        `结论：${esc(known(p.conclusion))}`,
      ]);
    case 'DECISION_PRODUCED':
      return partsSummary([
        `决策 ${DECISION_TEXT[p.decision] || known(p.decision)}`,
        p.symbol ? `标的 ${esc(p.symbol)}` : '',
        `结论：${esc(known(p.conclusion))}`,
      ]);
    case 'DECISION_SUMMARY':
      return partsSummary([
        `数量 ${num(p.quantity)} 股`,
        `多空分歧：${esc(known(p.dissent_summary))}`,
        `影响：${esc(known(p.impact_note))}`,
        `复盘：${esc(known(p.review_note))}`,
      ]);
    case 'RISK_PROMPT_INJECTION_BLOCKED':
      return partsSummary([
        `来源 ${sourceKindText(p.source_kind)}`,
        `动作 ${known(p.action_taken)}`,
        p.queue_ref ? `已转安全审查队列 ${esc(p.queue_ref)}` : '',
      ]);
    case 'RISK_EVALUATED':
      return partsSummary([
        `结果 ${OUTCOME_TEXT[p.outcome] || known(p.outcome)}`,
        codesText(p.codes) ? `原因 ${esc(codesText(p.codes))}` : '',
        `风控版本 ${known(p.risk_policy_version)}`,
      ]);
    case 'RISK_LOCK_TRIGGERED':
      return partsSummary([
        `规则 ${esc(ruleText(p.rule))}`,
        `恢复 ${esc(known(p.recovery))}`,
      ]);
    case 'RISK_LOCK_RELEASED':
      return partsSummary([
        `规则 ${esc(ruleText(p.rule))}`,
        `重查 ${typeof p.recheck_evidence === 'object' && p.recheck_evidence ? `${known(p.recheck_evidence.released_by)} · 风控版本 ${known(p.recheck_evidence.risk_policy_version)}` : known(p.recheck_evidence)}`,
      ]);
    case 'RISK_POLICY_UPDATED':
      return partsSummary([
        `版本 ${known(p.policy_version)}（基于 ${known(p.base_version)}）`,
        `操作者 ${known(p.actor)}`,
      ]);
    case 'QUOTA_RESERVATION_ACCEPTED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.qty)} 股`,
        `金额 ${money(p.amount)} 元`,
      ]);
    case 'QUOTA_RESERVATION_REJECTED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.qty)} 股`,
        codesText(p.codes) ? `原因 ${esc(codesText(p.codes))}` : '',
      ]);
    case 'QUOTA_RESERVATION_RELEASED':
      return partsSummary([`释放原因 ${releaseReasonText(p.reason)}`]);
    case 'ORDER_SUBMITTED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.quantity)} 股 @ ${money(p.limit_price)}`,
      ]);
    case 'ORDER_REJECTED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.quantity)} 股`,
        codesText(p.codes) ? `原因 ${esc(codesText(p.codes))}` : '',
      ]);
    case 'ORDER_ACCEPTED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.quantity)} 股已受理`,
      ]);
    case 'ORDER_REPLACED':
      return partsSummary([
        `${SIDE_TEXT[p.side] || known(p.side)} ${num(p.quantity)} 股`,
        `改自 ${esc(known(p.replaced_order_key))}`,
      ]);
    case 'ORDER_CANCELED':
      return partsSummary([`委托 ${esc(known(p.order_key))} 已撤销`]);
    case 'FILL_RECORDED':
      return partsSummary([
        `成交 ${num(p.quantity)} 股 @ ${money(p.price)} · 费用 ${money(p.fee)} 元`,
      ]);
    case 'LEDGER_TRANSACTION_COMMITTED':
      return partsSummary([`记账 ${esc(known(p.ledger_transaction_id))}`]);
    case 'SETTLEMENT_COMPLETED':
      return partsSummary([`复盘：${esc(known(p.review_note))}`]);
    case 'ERROR_RECOVERABLE':
      return partsSummary([
        `组件 ${known(p.component)} · ${esc(known(p.recoverable_code))}`,
        `说明 ${esc(known(p.note))}`,
      ]);
    default:
      return '';
  }
}

function roleLabel(role) {
  if (typeof role !== 'string' || !role) return '角色';
  const found = ROLE_OPTIONS.find((o) => o.value === role);
  return found ? found.label : role;
}

function roleNamesFromPayload(p) {
  const roles = p && Array.isArray(p.roles) ? p.roles : [];
  return roles.map((r) => (typeof r === 'string' ? r : r?.role)).filter(Boolean).map(roleLabel).join('、');
}

// ---- 风控阻断展开（任务书字段：规则名/当时指标 vs 阈值/未提交原因/
// 研究是否继续/既有承诺是否收尾） ----

function metricPairs(metrics, thresholds) {
  const out = [];
  const keys = new Set([
    ...(metrics && typeof metrics === 'object' ? Object.keys(metrics) : []),
    ...(thresholds && typeof thresholds === 'object' ? Object.keys(thresholds) : []),
  ]);
  for (const key of keys) {
    out.push({
      field: key,
      name: ruleText(key),
      metric: metrics?.[key],
      threshold: thresholds?.[key],
    });
  }
  return out;
}

function blockDetailHtml(ev) {
  const p = ev.payload || {};
  const pairs = metricPairs(p.metrics, p.thresholds);
  return `<div class="es-block-detail" data-es-block-detail="${esc(ev.event_id)}">
    <dl class="deflist es-block-dl">
      <dt>规则</dt><dd>${Array.isArray(p.rules) && p.rules.length
        ? p.rules.map((r) => esc(ruleText(r))).join('、')
        : known(p.rules)}</dd>
      ${pairs.map(({ name, metric, threshold }) =>
        `<dt>${esc(name)}</dt><dd>当时 ${money(metric)} vs 阈值 ${money(threshold)}</dd>`).join('')}
      <dt>未提交原因</dt><dd>${esc(codesText(p.codes) || '风控判定未通过，委托未提交')}</dd>
      <dt>研究是否继续</dt><dd>${p.research_continues === true ? '继续（只研究，不新增买卖）' : p.research_continues === false ? '已停止' : '—'}</dd>
      <dt>既有承诺</dt><dd>${esc(known(p.existing_orders_note) || '按合同收尾，不受本阻断影响')}</dd>
      ${p.lock_id ? `<dt>关联风控锁</dt><dd>${esc(p.lock_id)}</dd>` : ''}
    </dl>
  </div>`;
}

// ---- 行 / 组 / 主渲染 ----

const SHA256_PATTERN = /^[0-9a-f]{64}$/;

// The display link uses the immutable terminal source fact and originating
// command sequence/digest. The DTO page-head binding remains backend
// validation and is not substituted for terminal_as_of.
function sequenceReference(value) {
  if (typeof value !== 'string' || !/^[1-9]\d*$/.test(value)) return null;
  const sequence = Number(value);
  return Number.isSafeInteger(sequence) ? sequence : null;
}

function isVerifiedLifecycleTerminal(event) {
  if (!event || !['ORDER_CANCELED', 'ORDER_REPLACED'].includes(event.type)
      || !new RegExp(`^ledger\\.lifecycle/v1/${event.type}/\\d+$`).test(event.source || '')
      || event.time_basis !== 'TRUSTED_RECEIPT' || event.cache_integrity !== 'VERIFIED') return false;
  const payload = event.payload || {};
  const refs = event.references || {};
  const expectedState = event.type === 'ORDER_CANCELED' ? 'CANCELLED' : 'REPLACED';
  return typeof event.account_id === 'string' && !!event.account_id
    && refs.account_id === event.account_id
    && typeof refs.order_id === 'string' && !!refs.order_id
    && typeof refs.correlation_id === 'string' && !!refs.correlation_id
    && payload.order_key === refs.order_id
    && payload.terminal_order_state === expectedState
    && Number.isSafeInteger(event.source_seq) && event.source_seq > 0
    && payload.terminal_as_of_seq === event.source_seq
    && SHA256_PATTERN.test(event.digest || '')
    && payload.terminal_as_of_digest === event.digest
    && SHA256_PATTERN.test(refs.command_origin_digest || '')
    && sequenceReference(refs.ledger_transaction_id) !== null
    && sequenceReference(refs.ledger_transaction_id) <= event.source_seq;
}

function sameCommandTerminalEvidence(block, terminal) {
  if (!block || block.type !== 'ERROR_RECOVERABLE' || block.severity !== 'BLOCK'
      || !/^ledger\.(?:audit|lifecycle)\/v1\/ERROR_RECOVERABLE\/\d+$/.test(block.source || '')
      || block.cache_integrity !== 'VERIFIED') return false;
  const payload = block.payload || {};
  const blockRefs = block.references || {};
  const terminalRefs = terminal?.references || {};
  const blockSequence = sequenceReference(blockRefs.ledger_transaction_id);
  return payload.component === 'LEDGER_DURABILITY'
    && ['PENDING_DURABILITY_CHECK', 'UNVERIFIED'].includes(payload.recoverable_code)
    && typeof block.account_id === 'string' && !!block.account_id
    && blockRefs.account_id === block.account_id
    && blockRefs.account_id === terminalRefs.account_id
    && terminal.account_id === block.account_id
    && typeof blockRefs.order_id === 'string' && !!blockRefs.order_id
    && blockRefs.order_id === terminalRefs.order_id
    && typeof blockRefs.correlation_id === 'string' && !!blockRefs.correlation_id
    && blockRefs.correlation_id === terminalRefs.correlation_id
    && blockSequence !== null && blockSequence === block.source_seq
    && blockSequence === sequenceReference(terminalRefs.ledger_transaction_id)
    && SHA256_PATTERN.test(block.digest || '')
    && block.digest === terminalRefs.command_origin_digest
    && isVerifiedLifecycleTerminal(terminal);
}

function terminalEvidenceByWarning(events) {
  const terminals = (events || []).filter(isVerifiedLifecycleTerminal);
  const evidence = new Map();
  for (const block of events || []) {
    const matches = terminals.filter((candidate) => sameCommandTerminalEvidence(block, candidate));
    if (matches.length === 1) evidence.set(block.event_id, matches[0]);
  }
  return evidence;
}

function eventRow(ev, terminalEvidence) {
  const meta = eventTypeMeta(ev.type);
  const sev = severityMeta(ev.severity);
  const blocked = BLOCKED_TYPES.indexOf(ev.type) !== -1 || ev.severity === 'BLOCK';
  const expandable = ev.type === 'RISK_BLOCKED' || Boolean(ev.source);
  const roles = roleNamesFromPayload(ev.payload);
  const summary = eventSummary(ev)
    || (roles ? partsSummary([`${roles}`]) : '');
  const terminal = terminalEvidence || null;
  const resolutionAction = terminal?.type === 'ORDER_CANCELED' ? '撤单' : '改单';
  const resolutionNote = terminal
    ? `<div class="es-resolution-note" data-es-resolution-for="${esc(ev.event_id)}" role="note">同一命令的已验证 Ledger 终态事实：${resolutionAction}，命令序号 ${esc(terminal.references.ledger_transaction_id)}，终态事实 ${esc(terminal.source_seq)}。历史 BLOCK 记录仍保留。</div>`
    : '';
  return `<li class="es-item${blocked ? ' es-item-block' : ''}"
    data-es-event="${esc(ev.event_id)}" data-es-type="${esc(ev.type)}"
    data-es-instrument-id="${esc(ev.symbol ?? '')}" data-es-round-key="${esc(ev.round_key ?? '')}"
    data-es-order-key="${esc(ev.payload?.order_key ?? '')}" tabindex="0"
    role="button" aria-expanded="${expandable ? 'false' : ''}">
    <div class="es-row-main">
      <span class="es-time">${ev.occurred_at ? when(ev.occurred_at) : '发生时间未记录'}</span>
      <span class="es-icon" aria-hidden="true">${esc(meta.icon)}</span>
      <span class="es-type">${esc(meta.label)}</span>
      <span class="pill ${sev.cls} es-sev" data-es-severity="${esc(ev.severity)}"><span class="pill-dot" aria-hidden="true"></span>${esc(sev.label)}</span>
      ${ev.symbol ? `<span class="es-symbol">${esc(ev.symbol)}</span>` : ''}
      <div class="es-summary" data-es-summary>${summary || '—'}</div>
      ${resolutionNote}
    </div>
    ${expandable ? `<div class="es-expand" data-es-expand hidden>${ev.type === 'RISK_BLOCKED' ? blockDetailHtml(ev) : ''}${provenanceHtml(ev)}</div>` : ''}
  </li>`;
}

function provenanceHtml(ev) {
  const basis = { TRUSTED_RECEIPT: '可信财务回执', TRUSTED_OBSERVATION: '可信观测', RESEARCH_RECORD: '研究记录时间',
    PROCESS_RECORD: '主机记录时间', SOURCE_TIME_UNKNOWN: '发生时间未记录', LEGACY_TIME_UNCLASSIFIED: '历史时间依据未记录' };
  const labels = { account_id: '账户', research_snapshot_id: '研究快照', research_snapshot_ref: '快照引用', strategy_version: '策略版本',
    risk_policy_version: '风控版本', decision_id: '研究结果', order_id: '委托', fill_id: '成交确认命令',
    ledger_transaction_id: '账本交易序号', ledger_version: '账本版本', correlation_id: '命令关联',
    command_origin_digest: '原命令摘要', risk_input_digest: '风控输入摘要' };
  const terminalFact = isVerifiedLifecycleTerminal(ev) ? ev.payload : null;
  return `<dl class="deflist es-provenance"><dt>时间依据</dt><dd>${esc(basis[ev.time_basis] ?? '时间依据未记录')}</dd>
    <dt>发生时间</dt><dd>${ev.occurred_at ? when(ev.occurred_at) : '未记录'}</dd>
    <dt>缓存记录时间</dt><dd>${when(ev.recorded_at)}</dd>
    <dt>事实来源</dt><dd>${esc(ev.source ?? '未记录')} · ${esc(ev.source_seq ?? '—')}</dd>
    <dt>来源摘要</dt><dd>${esc(ev.digest ?? '未记录')}</dd>
    ${terminalFact ? `<dt>不可变终态事实</dt><dd>${esc(terminalFact.terminal_order_state)} · #${esc(terminalFact.terminal_as_of_seq)} · sha256 ${esc(terminalFact.terminal_as_of_digest)}</dd>` : ''}
    ${ev.payload?.evaluation_phase ? `<dt>风控阶段</dt><dd>${esc(ev.payload.evaluation_phase === 'FINAL_COMMIT' ? '提交前最终复查' : '初次准入')}</dd>` : ''}
    ${Object.entries(labels).filter(([key]) => ev.references?.[key] != null).map(([key, label]) => `<dt>${esc(label)}</dt><dd>${esc(ev.references[key])}</dd>`).join('')}
  </dl>`;
}

function roundGroup(group, terminalEvidence) {
  const s = group.summary;
  const head = group.round_key
    ? `<span class="es-round-key">轮次 ${esc(group.round_key)}</span>
       <span class="es-round-day">${esc(known(group.trading_day))}</span>`
    : '<span class="es-round-key">未关联轮次</span>';
  return `<section class="es-round" data-es-round="${esc(group.round_key ?? '')}">
    <div class="es-round-h">
      ${head}
      <span class="es-round-sum">${num(s.decisions)} 决策 / ${num(s.fills)} 单成交 / ${num(s.blocked)} 阻断 · 共 ${num(s.total)} 事件</span>
    </div>
    <ul class="es-list">${group.events.map((event) => eventRow(event, terminalEvidence.get(event.event_id))).join('')}</ul>
  </section>`;
}

export function renderEventStream(state = {}) {
  const events = Array.isArray(state.events) ? state.events : [];
  const hasMore = state.has_more === true;
  const nextSince = state.next_since;
  const newest = state.has_new_events === true;
  const loading = state.loading === true;
  const error = state.error || '';
  const groups = events.length ? groupByRound(events) : [];
  const terminalEvidence = terminalEvidenceByWarning(events);
  const groupsHtml = groups.length
    ? groups.map((group) => roundGroup(group, terminalEvidence)).join('')
    : emptyState('◇', '暂无研究决策事件', '调度器创建轮次并产生研究/执行事件后，此处按轮显示决策、成交与阻断。');
  return `<section class="card es-card" data-es-panel>
    <div class="card-h"><div><span class="eyebrow">事件流</span><h2>研究决策事件流</h2>
    <div class="sub">按轮显示已保存的决策、成交与阻断事件，数据已脱敏。来源最新进度未核实。点击事件联动图表与持仓。</div></div></div>
    <div class="es-filters" data-es-filters>
      <label class="es-field"><span>标的</span>
        <input class="input" type="text" data-es-filter="instrument_id" placeholder="如 600519" value="${esc(state.filters?.instrument_id || '')}"></label>
      <label class="es-field"><span>类型</span>
        <select class="input" data-es-filter="event_type">
          <option value="">全部类型</option>
          ${EVENT_TYPES.map((t) => `<option value="${t}" ${state.filters?.event_type === t ? 'selected' : ''}>${esc(EVENT_TYPE_META[t].label)}（${t}）</option>`).join('')}
        </select></label>
      <label class="es-field"><span>角色</span>
        <select class="input" data-es-filter="role">
          <option value="">全部角色</option>
          ${ROLE_OPTIONS.map((o) => `<option value="${o.value}" ${state.filters?.role === o.value ? 'selected' : ''}>${esc(o.label)}</option>`).join('')}
        </select></label>
      <label class="es-field"><span>结果</span>
        <select class="input" data-es-filter="result">
          <option value="">全部结果</option>
          ${RESULT_OPTIONS.map((o) => `<option value="${o.value}" ${state.filters?.result === o.value ? 'selected' : ''}>${esc(o.label)}</option>`).join('')}
        </select></label>
      <label class="es-field"><span>严重度</span>
        <select class="input" data-es-filter="severity">
          <option value="">全部严重度</option>
          ${SEVERITY_OPTIONS.map((o) => `<option value="${o.value}" ${state.filters?.severity === o.value ? 'selected' : ''}>${esc(o.label)}</option>`).join('')}
        </select></label>
      <label class="es-field"><span>轮次</span>
        <input class="input" type="text" data-es-filter="round_key" placeholder="round_key" value="${esc(state.filters?.round_key || '')}"></label>
      <button class="btn" type="button" data-es-apply>应用筛选</button>
    </div>
    ${error ? `<div class="es-error" data-es-error>${esc(error)}</div>` : ''}
    ${state.projection_pending === true ? '<div class="es-loading" data-es-projection-pending>事件可能尚未补齐；此处只显示已保存记录。</div>' : ''}
    ${newest ? `<div class="es-new-wrap"><button class="btn es-new" type="button" data-es-new>有新事件，点击加载</button></div>` : ''}
    <div class="es-stream" data-es-stream>${groupsHtml}</div>
    ${hasMore ? `<div class="es-more"><button class="btn" type="button" data-es-more data-next-since="${esc(nextSince ?? '')}">加载更多</button></div>` : ''}
    ${loading ? `<div class="es-loading" data-es-loading>加载中…</div>` : ''}
  </section>`;
}

// ---- 交互（挂载方在 innerHTML 注入后调用一次; 事件委托, 重渲染不重绑） ----

function currentMaxEventId(streamEl) {
  let max = 0;
  streamEl.querySelectorAll('[data-es-event]').forEach((el) => {
    max = Math.max(max, Number(el.getAttribute('data-es-event')) || 0);
  });
  return max;
}

export function wireEventStream(root, controller) {
  if (!root || !controller || root.__esWired) return;
  root.__esWired = true;
  const streamEl = root.querySelector('[data-es-stream]');

  root.addEventListener('click', async (event) => {
    const apply = event.target.closest('[data-es-apply]');
    if (apply) {
      const filters = {};
      root.querySelectorAll('[data-es-filter]').forEach((el) => { filters[el.getAttribute('data-es-filter')] = el.value; });
      controller.onFilter?.(filters);
      return;
    }
    const more = event.target.closest('[data-es-more]');
    if (more) {
      const since = more.getAttribute('data-next-since');
      if (since !== '') controller.onLoadMore?.(since);
      return;
    }
    const fresh = event.target.closest('[data-es-new]');
    if (fresh) { controller.onNewEvents?.(); return; }
    const item = event.target.closest('[data-es-event]');
    if (item) {
      // RISK_BLOCKED 行首击 = 展开/收起; 其余事件 = 联动选择
      if (item.querySelector('[data-es-expand]')) {
        const panel = item.querySelector('[data-es-expand]');
        const open = panel.hasAttribute('hidden');
        if (open) panel.removeAttribute('hidden'); else panel.setAttribute('hidden', '');
        item.setAttribute('aria-expanded', open ? 'true' : 'false');
        if (item.getAttribute('data-es-type') !== 'RISK_BLOCKED') item.dispatchEvent(selectEvent(item));
        return;
      }
      item.dispatchEvent(selectEvent(item));
    }
  });

  root.addEventListener('keydown', (event) => {
    if (event.key !== 'Enter' && event.key !== ' ') return;
    const item = event.target.closest?.('[data-es-event]');
    if (!item) return;
    event.preventDefault();
    item.dispatchEvent(selectEvent(item));
  });

  function selectEvent(item) {
    return new CustomEvent('aqn-event-select', {
      detail: {
        instrument_id: item.getAttribute('data-es-instrument-id') || null,
        round_key: item.getAttribute('data-es-round-key') || null,
        order_id: item.getAttribute('data-es-order-key') || null,
      },
    });
  }

  return {
    maxEventId: () => currentMaxEventId(streamEl),
    streamEl,
  };
}
