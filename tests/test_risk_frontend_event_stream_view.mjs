// Contract tests for the event-stream panel frontend (T09), following the
// import / assertion style of tests/test_risk_frontend_risk_view.mjs: real
// modules are imported and rendered under node with a minimal browser shim,
// and the produced HTML is asserted on.  The fetch shim records every call so
// the query contract of terminal/event_stream_store.js (since / limit /
// filters, 1..200 clamp) is verified against actual requests, not source text.
// DOM interactions (阻断行展开 / 筛选 / aqn-event-select) run through a tiny
// element shim with real class-based delegation, so the wiring is exercised,
// not string-matched.

import assert from 'node:assert/strict';

const root = new URL('../src/aq_next/static/js/', import.meta.url);

globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.document = { getElementById: () => null, querySelectorAll: () => [], addEventListener() {} };
globalThis.CustomEvent = class CustomEvent {
  constructor(type, init = {}) { this.type = type; this.detail = init.detail ?? null; }
};

const calls = [];
const queuedResponses = [];
globalThis.fetch = async (url, init = {}) => {
  calls.push({ url: String(url), method: init.method || 'GET', headers: init.headers || {} });
  const next = queuedResponses.shift();
  return next || {
    ok: true, status: 200,
    async json() { return { events: [], next_since: null, has_more: false, latest_event_id: 0 }; },
  };
};

const store = await import(new URL('terminal/event_stream_store.js', root));
const view = await import(new URL('views/event_stream.js', root));
const { renderEventStream, wireEventStream } = view;

// ---- store: 26-type vocabulary, verbatim against the PLAN contract ----

const PLAN_TYPES = [
  'SCHEDULE_TICK_SKIPPED', 'SCHEDULE_TASK_STARTED', 'SCHEDULE_TASK_FINISHED',
  'RESEARCH_SNAPSHOT_CAPTURED', 'RESEARCH_ROLE_VIEW', 'RESEARCH_TEAM_CONCLUSION',
  'DECISION_PRODUCED', 'DECISION_SUMMARY', 'RISK_PROMPT_INJECTION_BLOCKED',
  'RISK_EVALUATED', 'RISK_BLOCKED', 'RISK_LOCK_TRIGGERED', 'RISK_LOCK_RELEASED',
  'RISK_POLICY_UPDATED', 'QUOTA_RESERVATION_ACCEPTED', 'QUOTA_RESERVATION_REJECTED',
  'QUOTA_RESERVATION_RELEASED', 'ORDER_SUBMITTED', 'ORDER_REJECTED', 'ORDER_ACCEPTED',
  'ORDER_REPLACED', 'ORDER_CANCELED', 'FILL_RECORDED', 'LEDGER_TRANSACTION_COMMITTED',
  'SETTLEMENT_COMPLETED', 'ERROR_RECOVERABLE',
];
assert.equal(store.EVENT_TYPES.length, 26, 'vocabulary must cover exactly 26 types');
assert.deepEqual([...store.EVENT_TYPES].sort(), [...PLAN_TYPES].sort(), 'vocabulary must match PLAN verbatim');
for (const type of PLAN_TYPES) {
  const meta = store.eventTypeMeta(type);
  assert.ok(meta.label && !/^[A-Z_]+$/.test(meta.label), `type ${type} needs a Chinese label, got ${meta.label}`);
  assert.ok(meta.icon && meta.icon.length >= 1, `type ${type} needs an icon`);
}
assert.equal(store.eventTypeMeta('NOT_IN_VOCAB').label, 'NOT_IN_VOCAB', 'unknown type shows verbatim');

// ---- store: limit clamp + query building ----

assert.equal(store.clampLimit(undefined), 50);
assert.equal(store.clampLimit(0), 1);
assert.equal(store.clampLimit(-5), 1);
assert.equal(store.clampLimit(1000), 200);
assert.equal(store.clampLimit(201), 200);
assert.equal(store.clampLimit('37'), 37);

calls.length = 0;
queuedResponses.push({
  ok: true, status: 200,
  async json() {
    return {
      events: [{ event_id: 11, type: 'RISK_EVALUATED', ts: '2026-09-30T10:00:00+08:00', trading_day: '2026-09-30', round_key: 'r1', symbol: '600519', severity: 'INFO', payload: { outcome: 'PASS' } }],
      next_since: 11, has_more: true, latest_event_id: 20,
    };
  },
});
const page = await store.fetchEvents({ since: 5, limit: 50, event_type: 'RISK_EVALUATED', instrument_id: '600519', round_key: 'r1', role: 'synthesizer', result: 'PASS', severity: 'INFO' });
assert.equal(calls.length, 1);
assert.equal(calls[0].url, '/api/events?since=5&limit=50&event_type=RISK_EVALUATED&instrument_id=600519&round_key=r1&role=synthesizer&result=PASS&severity=INFO');
assert.equal(calls[0].method, 'GET');
assert.equal(calls[0].headers['X-AQN-CSRF'], undefined, 'GET must not carry CSRF');
assert.equal(page.events[0].event_id, 11);
assert.equal(page.has_more, true);
assert.equal(page.latest_event_id, 20);

assert.deepEqual(store.ROLE_OPTIONS.map(option => option.value), [
  'evidence_service', 'market_analyst', 'fundamental_analyst',
  'news_announcement_analyst', 'counter_reviewer', 'synthesizer',
], 'the formal news role joins the retained original roles');
assert.equal(store.roleText('news_announcement_analyst'), '新闻公告分析师');
await store.fetchEvents({ role: 'news_announcement_analyst' });
assert.match(calls.at(-1).url, /[?&]role=news_announcement_analyst(?:&|$)/,
  'the original role ID is sent to the backend without remapping');

queuedResponses.push({ ok: true, status: 200, async json() { return {
  events: [{ event_id: 1, type: 'SCHEDULE_TASK_FINISHED', ts: '2026-10-03T05:00:00Z',
    occurred_at: null, recorded_at: '2026-10-03T05:00:00Z', time_basis: 'SOURCE_TIME_UNKNOWN',
    source: 'scheduler.audit/v1/SCHEDULE_TASK_FINISHED/0', source_seq: 7, account_id: 'actual-source-account',
    digest: 'source-original-hash', references: { account_id: 'actual-source-account', risk_policy_version: 2 },
    payload: { status: 'SUCCEEDED' } }], next_since: null, has_more: false, latest_event_id: 1,
  generation: 'new-cache-generation', projection: { code: null, has_more: true },
}; } });
const projectedPage = await store.fetchEvents({});
assert.equal(projectedPage.generation, 'new-cache-generation');
assert.equal(projectedPage.events[0].source_seq, 7);
assert.equal(projectedPage.events[0].occurred_at, null);
const sourceHtml = renderEventStream({ events: projectedPage.events, projection_pending: true });
assert.match(sourceHtml, /发生时间未记录/);
assert.match(sourceHtml, /缓存记录时间/);
assert.match(sourceHtml, /source-original-hash/);
assert.match(sourceHtml, /actual-source-account/);
assert.match(sourceHtml, /data-es-projection-pending/);
assert.match(sourceHtml, /时间依据/);

// Real legacy-cache API shape: a cache timestamp cannot fill a missing occurrence.
const legacyHtml = renderEventStream({ events: [{ ...projectedPage.events[0],
  time_basis: 'LEGACY_TIME_UNCLASSIFIED', occurred_at: null,
  ts: '2031-01-02T03:04:00Z', recorded_at: '2031-01-02T03:05:00Z' }] });
assert.equal(legacyHtml.match(/class="es-time">([^<]*)<\/span>/)?.[1], '发生时间未记录');
assert.match(legacyHtml, /历史时间依据未记录/);
assert.match(legacyHtml, /发生时间<\/dt><dd>未记录/);
assert.match(legacyHtml, /缓存记录时间/);
const legacySourceHtml = renderEventStream({ events: [{ ...projectedPage.events[0],
  time_basis: 'LEGACY_TIME_UNCLASSIFIED', occurred_at: '2026-09-30T01:15:00Z',
  ts: '2031-01-02T03:04:00Z' }] });
assert.notEqual(legacySourceHtml.match(/class="es-time">([^<]*)<\/span>/)?.[1], '发生时间未记录');
assert.match(legacySourceHtml, /历史时间依据未记录/);

// malformed response shape is rejected, not silently coerced
queuedResponses.push({ ok: true, status: 200, async json() { return { events: 'nope' }; } });
await assert.rejects(store.fetchEvents({}), (error) => error.code === 'EVENTS_RESPONSE_INVALID');
// error body normalization
queuedResponses.push({ ok: false, status: 400, async json() { return { error: '参数不合法', code: 'VALUE_INVALID' }; } });
await assert.rejects(store.fetchEvents({}), (error) => error.status === 400 && error.code === 'VALUE_INVALID' && /参数不合法/.test(error.message));

// ---- store: appendPage dedup + order ----

const base = [{ event_id: 3 }, { event_id: 1 }];
const merged = store.appendPage(base, [{ event_id: 2 }, { event_id: 1, note: 'replay' }]);
assert.deepEqual(merged.map((e) => e.event_id), [1, 2, 3]);
assert.equal(merged.find((e) => e.event_id === 1).note, undefined, 'replay must not overwrite the first copy');

// ---- store: groupByRound summary 口径 ----

const grouped = store.groupByRound([
  { event_id: 1, round_key: 'round-a', trading_day: '2026-09-30', type: 'DECISION_PRODUCED' },
  { event_id: 2, round_key: 'round-a', trading_day: '2026-09-30', type: 'FILL_RECORDED' },
  { event_id: 3, round_key: 'round-a', type: 'RISK_BLOCKED' },
  { event_id: 4, round_key: null, type: 'RISK_POLICY_UPDATED' },
]);
assert.equal(grouped.length, 2);
assert.equal(grouped[0].round_key, 'round-a');
assert.deepEqual(grouped[0].summary, { decisions: 1, fills: 1, blocked: 1, total: 3 });
assert.equal(grouped[0].trading_day, '2026-09-30');
assert.equal(grouped[1].round_key, null, 'unrounded events group together');

const durabilityBlock = {
  event_id: 31, type: 'ERROR_RECOVERABLE', source: 'ledger.audit/v1/ERROR_RECOVERABLE/0',
  source_seq: 42, digest: 'a'.repeat(64), account_id: 'acct-1', cache_integrity: 'VERIFIED',
  severity: 'BLOCK', payload: { component: 'LEDGER_DURABILITY', recoverable_code: 'UNVERIFIED' },
  references: { account_id: 'acct-1', order_id: 'order-1', correlation_id: 'cmd-1', ledger_transaction_id: '42' },
};
const terminalFact = {
  event_id: 32, type: 'ORDER_CANCELED', source: 'ledger.lifecycle/v1/ORDER_CANCELED/1',
  source_seq: 99, digest: 'b'.repeat(64), account_id: 'acct-1', cache_integrity: 'VERIFIED',
  time_basis: 'TRUSTED_RECEIPT', severity: 'INFO',
  payload: { order_key: 'order-1', terminal_order_state: 'CANCELLED',
    terminal_as_of_seq: 99, terminal_as_of_digest: 'b'.repeat(64) },
  references: { account_id: 'acct-1', order_id: 'order-1', correlation_id: 'cmd-1',
    ledger_transaction_id: '42', command_origin_digest: 'a'.repeat(64) },
};
const linkedDurabilityHtml = renderEventStream({ events: [durabilityBlock, terminalFact] });
assert.match(linkedDurabilityHtml, /data-es-type="ERROR_RECOVERABLE"/);
assert.match(linkedDurabilityHtml, /data-es-severity="BLOCK"/);
assert.match(linkedDurabilityHtml, /data-es-resolution-for="31"/,
  'a BLOCK is annotated only when the immutable command sequence and digest match a verified lifecycle terminal fact');
assert.match(linkedDurabilityHtml, /历史 BLOCK 记录仍保留/);
assert.match(linkedDurabilityHtml, /0 决策 \/ 0 单成交 \/ 1 阻断/,
  'a historical BLOCK remains included in the visible blocked count');

const sameOrderDifferentCommandHtml = renderEventStream({ events: [durabilityBlock, {
  ...terminalFact,
  references: { ...terminalFact.references, correlation_id: 'other-command', command_origin_digest: 'c'.repeat(64) },
} ] });
assert.doesNotMatch(sameOrderDifferentCommandHtml, /data-es-resolution-for="31"/,
  'same order id alone cannot annotate a historical BLOCK');
assert.match(sameOrderDifferentCommandHtml, /data-es-severity="BLOCK"/,
  'the unmatched warning remains visible');

const staleTerminalFactHtml = renderEventStream({ events: [durabilityBlock, {
  ...terminalFact,
  payload: { ...terminalFact.payload, terminal_as_of_seq: 98 },
} ] });
assert.doesNotMatch(staleTerminalFactHtml, /data-es-resolution-for="31"/,
  'a terminal DTO whose immutable source sequence does not match its event source is not used');

// ---- store: hasNewerEvents（用户不在底部才提示） ----

const ids = [{ event_id: 7 }];
assert.equal(store.hasNewerEvents(ids, 9, { atBottom: false }), true);
assert.equal(store.hasNewerEvents(ids, 7, { atBottom: false }), false);
assert.equal(store.hasNewerEvents(ids, 9, { atBottom: true }), false, 'at bottom: never interrupt');
assert.equal(store.hasNewerEvents(ids, 9, {}), false, 'default (bottom) stays quiet');

// ---- view: fixtures across all contract-critical shapes ----

const EVENTS = [
  {
    event_id: 10, type: 'SCHEDULE_TASK_STARTED', ts: '2026-09-30T09:30:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-42', task_key: 'paper-round-42',
    symbol: null, severity: 'INFO',
    payload: { task_key: 'paper-round-42', trading_day: '2026-09-30', strategy_version: 'v7' },
  },
  {
    event_id: 11, type: 'RESEARCH_ROLE_VIEW', ts: '2026-09-30T09:31:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: '600519', severity: 'INFO',
    payload: { snapshot_id: 'snap-1', role: 'counter_reviewer', stance: 'BEAR', summary: '量价背离，反证两条' },
  },
  {
    event_id: 12, type: 'DECISION_PRODUCED', ts: '2026-09-30T09:32:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: '600519', severity: 'INFO',
    payload: {
      decision_id: 'd-1', decision: 'BUY', symbol: '600519', conclusion: '回调买入',
      roles: [{ role: 'market_analyst' }, { role: 'counter_reviewer' }],
    },
  },
  {
    event_id: 13, type: 'RISK_BLOCKED', ts: '2026-09-30T09:33:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: '600519', severity: 'BLOCK',
    payload: {
      rules: ['round_max_buy_qty'],
      metrics: { round_max_buy_qty: 300 },
      thresholds: { round_max_buy_qty: 200 },
      codes: ['QUOTA_EXCEEDED_ROUND_BUY'],
      research_continues: true,
      existing_orders_note: '既有委托按合同收尾',
      lock_id: 'risk-lock-abc',
    },
  },
  {
    event_id: 14, type: 'FILL_RECORDED', ts: '2026-09-30T09:34:00+08:00',
    occurred_at: '2026-09-30T09:34:00+08:00', time_basis: 'TRUSTED_RECEIPT',
    trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: '600519', severity: 'INFO',
    payload: { fill_key: 'f-1', order_key: 'o-9', quantity: 100, price: '11.33', fee: '5.00' },
  },
  {
    event_id: 15, type: 'SETTLEMENT_COMPLETED', ts: '2026-09-30T09:35:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-42', symbol: null, severity: 'INFO',
    payload: { round_key: 'paper-round-42', review_note: '本轮复盘摘要' },
  },
  {
    event_id: 16, type: 'SCHEDULE_TASK_FINISHED', ts: '2026-09-30T11:00:00+08:00',
    trading_day: '2026-09-30', round_key: 'paper-round-43', symbol: null, severity: 'WARN',
    payload: { task_key: 'paper-round-43', status: 'HOLD', hold: true, hold_reason: '缺财务证据' },
  },
];

const state = {
  events: EVENTS,
  next_since: 16,
  has_more: true,
  latest_event_id: 30,
  has_new_events: true,
  loading: false,
  error: '',
  filters: { instrument_id: '600519', round_key: 'paper-round-42' },
};
const html = renderEventStream(state);

// ---- view: 分组头（轮次 id + trading_day + 汇总 N 决策/M 单成交/K 阻断） ----

assert.match(html, /data-es-round="paper-round-42"/);
assert.match(html, /轮次 paper-round-42/);
assert.match(html, /2026-09-30/);
assert.match(html, /1 决策 \/ 1 单成交 \/ 1 阻断/, 'round summary must show decisions/fills/blocked');
const round43 = store.groupByRound(EVENTS.filter((e) => e.round_key === 'paper-round-43'));
assert.ok(round43[0].summary.decisions === 0, 'HOLD round has no decision event of DECISION_PRODUCED type');

// ---- view: 每事件行（时间/类型中文/标的/severity 徽标/摘要人话化） ----

assert.match(html, /data-es-event="10"/);
assert.match(html, /研究轮开始/, 'type Chinese label');
assert.match(html, /策略版本 v7/);
assert.match(html, /反证评审：量价背离，反证两条/, 'role Chinese name in role view summary');
assert.match(html, /决策 买入/, 'DECISION_PRODUCED decision translated');
assert.match(html, /回调买入/, 'decision conclusion rendered');
assert.match(html, /成交 100 股 @ 11\.33 · 费用 5\.00 元/, 'fill summary humanized');
assert.match(html, /本轮复盘摘要/, 'settlement review note rendered');
assert.match(html, /观望：缺财务证据/, 'HOLD round shows 观望+原因');
assert.match(html, /data-es-severity="BLOCK"/);
assert.match(html, /pill-negative/, 'BLOCK severity uses negative pill');
assert.match(html, /data-es-severity="WARN"/);
assert.match(html, /2026-09-30 09:34/, 'local time form');
assert.ok(!/<script/i.test(html), 'no inline script (CSP script-src self)');

// payload 白名单外的自由字段不得渲染
const leakProbe = renderEventStream({
  events: [{
    event_id: 99, type: 'FILL_RECORDED', ts: '2026-09-30T09:00:00+08:00', trading_day: '2026-09-30',
    round_key: 'r', symbol: 'x', severity: 'INFO',
    payload: { quantity: 1, price: '1', fee: '0', api_key: 'sk-should-never-render', secret_note: 'classified' },
  }],
});
assert.ok(!leakProbe.includes('sk-should-never-render'), 'whitelist外的键不得渲染');
assert.ok(!leakProbe.includes('classified'));

// ---- view: 风控阻断行展开字段 ----

assert.match(html, /data-es-type="RISK_BLOCKED"/);
assert.match(html, /data-es-expand hidden/, 'blocked detail starts collapsed');
assert.match(html, /每轮最大买入数量/, 'rule Chinese name');
assert.match(html, /当时 300 vs 阈值 200/, 'metric vs threshold');
assert.match(html, /每轮买入数量超限/, 'risk code Chinese reason');
assert.match(html, /继续（只研究，不新增买卖）/, 'research_continues=true wording');
assert.match(html, /既有委托按合同收尾/, 'existing_orders_note verbatim');
assert.match(html, /risk-lock-abc/, 'lock_id');

// ---- view: 筛选栏（标的/类型/角色/结果/严重度/轮次） ----

assert.match(html, /data-es-filter="instrument_id"/);
assert.match(html, /data-es-filter="event_type"/);
assert.match(html, /data-es-filter="role"/);
assert.match(html, /data-es-filter="result"/);
assert.match(html, /data-es-filter="severity"/);
assert.match(html, /data-es-filter="round_key"/);
assert.match(html, /data-es-filter="round_key"[^>]*value="paper-round-42"/, 'round filter is a text input carrying the current value');
assert.match(html, /全部类型/);
assert.match(html, /全部角色/);
assert.match(html, /全部结果/);
for (const option of store.ROLE_OPTIONS) assert.ok(html.includes(option.label), `role option ${option.label}`);
for (const option of store.RESULT_OPTIONS) assert.match(html, new RegExp(`value="${option.value}"`), `result option ${option.value}`);

// ---- view: 加载更多 / 新事件提示 / 空态 / 错误 ----

assert.match(html, /data-es-more data-next-since="16"/);
const withNew = renderEventStream({ ...state, has_new_events: true });
assert.match(withNew, /data-es-new/);
assert.match(withNew, /有新事件/);
const plain = renderEventStream({ events: [] });
assert.match(plain, /暂无研究决策事件/);
assert.doesNotMatch(plain, /data-es-more/);
const withErr = renderEventStream({ ...state, error: '事件查询失败（HTTP 500）。' });
assert.match(withErr, /data-es-error/);

// ---- view + store: 'aqn-event-select' 派发与阻断行展开（真实 DOM shim 交互） ----

function attrMap(el) {
  return el.attrs;
}
class ShimNode {
  constructor(tag, attrs = {}, children = []) {
    this.tag = tag; this.attrs = { ...attrs }; this.children = children; this.parent = null;
    this.listeners = {};
    this.value = attrs.value ?? '';
    this.hidden = 'hidden' in attrs;
    for (const child of children) child.parent = this;
  }
  getAttribute(name) { return Object.prototype.hasOwnProperty.call(this.attrs, name) ? this.attrs[name] : null; }
  setAttribute(name, value) { this.attrs[name] = String(value); if (name === 'hidden') this.hidden = true; }
  removeAttribute(name) { delete this.attrs[name]; if (name === 'hidden') this.hidden = false; }
  hasAttribute(name) { return Object.prototype.hasOwnProperty.call(this.attrs, name); }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  dispatchEvent(evt) {
    let node = this;
    while (node) {
      for (const fn of node.listeners[evt.type] || []) fn(evt);
      node = node.parent;
    }
    return true;
  }
  closest(selector) {
    let node = this;
    while (node) { if (node.matchesSimple(selector)) return node; node = node.parent; }
    return null;
  }
  querySelectorAll(selector) {
    const found = [];
    const walk = (node) => {
      for (const child of node.children) {
        if (child instanceof ShimNode) {
          if (child.matchesSimple(selector)) found.push(child);
          walk(child);
        }
      }
    };
    walk(this);
    return found;
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  matchesSimple(selector) {
    if (selector.startsWith('[') && selector.endsWith(']')) {
      const inner = selector.slice(1, -1);
      const eq = inner.indexOf('=');
      if (eq === -1) return Object.prototype.hasOwnProperty.call(this.attrs, inner);
      const name = inner.slice(0, eq);
      const value = inner.slice(eq + 1).replace(/^"/, '').replace(/"$/, '');
      return this.attrs[name] === value;
    }
    return this.tag === selector;
  }
}

function parseFragment(htmlText) {
  // The panel HTML is machine-generated by renderEventStream above; a
  // regex-based builder is sufficient for the delegation contract under test.
  const container = new ShimNode('section', { 'data-es-panel': '' });
  const stack = [container];
  const tagRe = /<\/?([a-zA-Z][a-zA-Z0-9]*)((?:[\s\S](?!--))*?)(\/)?>/g;
  const attrRe = /([a-zA-Z-]+)(?:="([^"]*)")?/g;
  let m;
  const selfClosing = new Set(['input', 'br', 'img', 'option']);
  while ((m = tagRe.exec(htmlText)) !== null) {
    const [full, tag, attrTextRaw, slash] = m;
    const attrText = full.startsWith('</') ? '' : attrTextRaw;
    if (full.startsWith('</')) {
      // pop until matching open tag
      for (let i = stack.length - 1; i > 0; i -= 1) {
        if (stack[i].tag === tag) { stack.length = i; break; }
      }
      continue;
    }
    const attrs = {};
    let am;
    attrRe.lastIndex = 0;
    while ((am = attrRe.exec(attrText)) !== null) attrs[am[1]] = am[2] ?? '';
    const node = new ShimNode(tag, attrs, []);
    node.parent = stack[stack.length - 1];
    stack[stack.length - 1].children.push(node);
    if (!slash && !selfClosing.has(tag)) stack.push(node);
  }
  return container;
}

const panel = parseFragment(html);
const dispatched = [];
panel.addEventListener('aqn-event-select', (evt) => dispatched.push(evt));
const wired = wireEventStream(panel, {
  onFilter: (f) => { panel.lastFilters = f; },
  onLoadMore: (since) => { panel.lastSince = since; },
  onNewEvents: () => { panel.newClicked = true; },
});
assert.ok(wired, 'wiring returns a handle');
// second call is a no-op（重渲染不重绑）
assert.equal(wireEventStream(panel, { onFilter() {} }), undefined);

// 1) click a normal event -> aqn-event-select with instrument_id/round_key/order_id
const fillRow = panel.querySelector('[data-es-event="14"]');
fillRow.dispatchEvent({ type: 'click', target: fillRow });
assert.equal(dispatched.length, 1);
assert.deepEqual(dispatched[0].detail, { instrument_id: '600519', round_key: 'paper-round-42', order_id: 'o-9' });

// 2) click the blocked row -> expands detail (no select event)
const blockRow = panel.querySelector('[data-es-event="13"]');
assert.equal(blockRow.querySelector('[data-es-expand]').hidden, true, 'starts collapsed');
blockRow.dispatchEvent({ type: 'click', target: blockRow });
assert.equal(blockRow.querySelector('[data-es-expand]').hidden, false, 'first click expands');
blockRow.dispatchEvent({ type: 'click', target: blockRow });
assert.equal(blockRow.querySelector('[data-es-expand]').hidden, true, 'second click collapses');
assert.equal(dispatched.length, 1, 'expansion must not dispatch select');

// 3) filters: apply collects all six fields verbatim
panel.querySelector('[data-es-filter="event_type"]').value = 'RISK_BLOCKED';
panel.querySelector('[data-es-filter="result"]').value = 'REJECT';
panel.querySelector('[data-es-filter="role"]').value = 'synthesizer';
panel.querySelector('[data-es-apply]').dispatchEvent({ type: 'click', target: panel.querySelector('[data-es-apply]') });
assert.deepEqual(panel.lastFilters, {
  instrument_id: '600519', event_type: 'RISK_BLOCKED', role: 'synthesizer',
  result: 'REJECT', severity: '', round_key: 'paper-round-42',
});

// 4) load-more passes since=next_since through
panel.querySelector('[data-es-more]').dispatchEvent({ type: 'click', target: panel.querySelector('[data-es-more]') });
assert.equal(panel.lastSince, '16');

// 5) new-events button routes through the controller
panel.querySelector('[data-es-new]').dispatchEvent({ type: 'click', target: panel.querySelector('[data-es-new]') });
assert.equal(panel.newClicked, true);

// 6) maxEventId tracks rendered rows（hasNewerEvents 判定输入）
assert.equal(wired.maxEventId(), 16);

console.log('test_risk_frontend_event_stream_view: all assertions passed');
