// View: 风控工作区 (risk) — T08.
//
// Renders the user-configurable hard risk policy (rules A–O = R1–R15 in the
// contract), the active locks, the round quota, and every block reason.  Like
// the other views, this function is pure: it returns an HTML string and reads
// no DOM.  Every value comes from the backend payload (GET /api/risk-policy);
// absence renders as "—" never as 0.
//
// 口径（对齐合同与 SPEC-R2）：
// - 后端一律整数股参与评估与核算；手数仅为 UI 输入对照（1 手 = 100 股，H7）。
// - 金额一律字符串 Decimal、单位元；数量一律整数股。
// - 数值上限 0 一律非法（0 既不是「无限制」也不是「关闭」），前端直接拦截，
//   不发请求（RISK_POLICY_VALUE_INVALID 的前端同语义预检）。
// - mode 与 ACTIVE 锁并存取最严格；UI 三层状态如实分开显示（沉默裁定 9）。

import {
  esc, known, money, num, when, emptyState,
  minimumListingCalendarMonthsText,
} from '../terminal/format.js';

export const LOT_SHARES = 100;

function riskControlId(kind, key) {
  return `risk-${kind}-${String(key).replace(/[^A-Za-z0-9_-]/g, '-')}`;
}

function riskDraftControlId(draftScope, kind, key) {
  return draftScope ? ` id="${riskControlId(kind, key)}"` : '';
}

export const MODE_OPTIONS = [
  { value: 'NORMAL', label: '正常交易', hint: '按本页全部已启用规则放行买卖。' },
  { value: 'RESEARCH_ONLY', label: '严格只研究', hint: '研究继续运行；新买、新卖与变相交易（改价/加量/撤单重报放大敞口）全部拒绝；既有委托按合同收尾。不是「仍可卖出」。' },
  { value: 'REDUCE_ONLY', label: '仅减仓', hint: '只允许数量不超过既有持仓可卖部分的卖出；卖出仍受每轮卖出/合计额度约束。须显式启用，不会自动进入。' },
];

// One row per rule: contract key path in `rules`, 中文指标名, 单位说明,
// 触发后动作（=触发动作/锁语义）, 恢复方式.  This table is the single source
// for both rendering and tests.
export const RULE_DEFINITIONS = [
  { key: 'net_worth_floor', rule: 'R1', name: 'A 净值保护下限', unit: '元', kind: 'amount', optional: true, sub: 'threshold',
    action: '触发后进入「只研究不新增买卖」锁（新买新卖均禁）', recovery: '用户显式解锁；解锁时重查净值>阈值且估值数据新鲜', describe: '权威净值=现金+持仓市值，预留不重复计；禁止用现金替代。' },
  { key: 'profit_target', rule: 'R2', name: 'B 盈利达标停止', unit: '元', kind: 'amount', optional: true, sub: 'target',
    action: '触发后进入「只研究不新增买卖」锁', recovery: '默认「下一交易日重新评估」；用户也可显式解锁，恢复时重查', describe: '口径三选一：累计净盈亏（默认）/当日净盈亏/当日已实现净盈亏；费用计入与否与基准时间在 UI 明示。' },
  { key: 'round_max_buy_qty', rule: 'R3', name: 'C 每轮最大买入数量', unit: '手（=100 股）', kind: 'lots', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_ROUND_BUY）', recovery: '下一轮自动复位', describe: '买入与卖出独立累计，不净额抵消。' },
  { key: 'round_max_sell_qty', rule: 'R4', name: 'D 每轮最大卖出数量', unit: '手（=100 股）', kind: 'lots', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_ROUND_SELL）', recovery: '下一轮自动复位', describe: '另受后端权威可卖数量约束。' },
  { key: 'round_max_total_qty', rule: 'R5', name: 'E 每轮买卖合计上限', unit: '手（=100 股）', kind: 'lots', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_ROUND_TOTAL），单项未超也拒', recovery: '下一轮自动复位', describe: '买 300 股又卖 300 股 ≠ 本轮交易量 0。' },
  { key: 'per_order_max_qty', rule: 'R6', name: 'F 单笔最大数量', unit: '手（=100 股）', kind: 'lots', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_PER_ORDER）', recovery: '—', describe: '对每笔委托单独生效。' },
  { key: 'max_order_amount', rule: 'R7', name: 'G 单笔最大金额', unit: '元', kind: 'amount', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_AMOUNT）', recovery: '—', describe: '委托金额=数量×限价，不含费用（H2）。' },
  { key: 'round_max_amount', rule: 'R7', name: 'G 每轮最大金额', unit: '元', kind: 'amount', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_AMOUNT）', recovery: '下一轮自动复位', describe: '与单笔上限同时生效。' },
  { key: 'round_max_orders', rule: 'R8', name: 'H 每轮最大订单数', unit: '笔', kind: 'int', optional: false,
    action: '超限拒单（403 QUOTA_EXCEEDED_ORDER_COUNT）', recovery: '下一轮自动复位', describe: '已接受（含待成交/部分成交）计数；被拒不计；replace 按撤旧+报新计 1 笔新订单。' },
  { key: 'max_position_pct', rule: 'R9', name: 'I 单只仓位上限', unit: '净值占比 0–1', kind: 'pct', optional: false,
    action: '超限拒新买（403 POSITION_LIMIT_EXCEEDED）', recovery: '减仓后自然恢复', describe: '持仓市值/账户净值；后端一律按整数股判定，手数仅为 UI 对照（H7）。' },
  { key: 'max_total_position_pct', rule: 'R10', name: 'J 总仓位上限', unit: '净值占比 0–1', kind: 'pct', optional: false,
    action: '超限拒新买（403 POSITION_LIMIT_EXCEEDED）', recovery: '减仓后自然恢复', describe: '全部持仓市值合计/账户净值。' },
  { key: 'min_cash', rule: 'R10', name: 'J 最低可用现金', unit: '元', kind: 'amount', optional: false,
    action: '买后可用现金低于下限拒买（403 CASH_FLOOR_LIMIT）', recovery: '减仓后自然恢复', describe: '与净值保护下限（R1）是两条独立规则，不混用。' },
  { key: 'max_daily_loss', rule: 'R11', name: 'K 当日最大亏损', unit: '元', kind: 'amount', optional: true, sub: 'max_daily_loss',
    action: '触发后进入「只研究」锁', recovery: '下一交易日重新评估（交易日历锚）', describe: '口径=R2 所选基准的负向（同一套基准与费用口径）；当日基准缺失按「暂不可计算」处理，不判定。' },
  { key: 'max_drawdown_pct', rule: 'R12', name: 'L 最大回撤', unit: '净值占比 0–1', kind: 'pct', optional: true, sub: 'max_drawdown_pct',
    action: '触发后进入「只研究」锁', recovery: '用户显式解锁+重查；重启后按原 high_water_mark 续算', describe: '净值相对持久化历史最高净值（含初始净值）。' },
  { key: 'trading_window_start', rule: 'R13', name: 'M 交易窗口开始', unit: 'HH:MM 本地', kind: 'time', optional: false,
    action: '窗口外提交拒单（429 TRADING_WINDOW_CLOSED）', recovery: '到时自然恢复', describe: '本地时间 Asia/Shanghai，用可信时钟，不取系统墙钟。' },
  { key: 'trading_window_end', rule: 'R13', name: 'M 交易窗口结束', unit: 'HH:MM 本地', kind: 'time', optional: false,
    action: '窗口外提交拒单（429 TRADING_WINDOW_CLOSED）', recovery: '到时自然恢复', describe: '闭市与午休同样不交易。' },
  { key: 'research_interval_minutes', rule: 'R13', name: 'M 研究间隔', unit: '分钟', kind: 'int', optional: false,
    action: '间隔未到即抢跑拒单（409 ROUND_COOLDOWN_ACTIVE）', recovery: '到时自然恢复', describe: '重复点击「立即研究」复用进行中轮次或排队，不新建轮次防绕额度。' },
  { key: 'order_cooldown_seconds', rule: 'R13', name: 'M 订单冷却', unit: '秒', kind: 'int', optional: false,
    action: '同标的冷却未过拒单（429 ORDER_COOLDOWN_ACTIVE）', recovery: '到时自然恢复', describe: '按标的计冷却。' },
  { key: 'max_quote_age_s', rule: 'R14', name: 'N 行情最大时效', unit: '秒', kind: 'int', optional: false,
    action: '超龄拒单（409 STALE_QUOTE），R1/R2 判定 fail-closed', recovery: '刷新快照后自然恢复', describe: '分别对行情价、账户快照、研究结论的生成时刻计龄。' },
  { key: 'max_snapshot_age_s', rule: 'R14', name: 'N 账户快照最大时效', unit: '秒', kind: 'int', optional: false,
    action: '超龄拒单（409 STALE_SNAPSHOT）', recovery: '刷新快照后自然恢复', describe: '对应估值在首页标注「过期」。' },
  { key: 'max_conclusion_age_s', rule: 'R14', name: 'N 研究结论最大时效', unit: '秒', kind: 'int', optional: false,
    action: '超龄拒单（409 STALE_CONCLUSION）', recovery: '刷新快照后自然恢复', describe: '结论超龄不判定 R1/R2 安全。' },
  { key: 'max_holdings', rule: 'R15', name: 'O 持有证券种类上限', unit: '种证券', kind: 'int', optional: true, sub: 'limit',
    action: '新增证券种类超限拒绝买入（403 POSITION_LIMIT_EXCEEDED）', recovery: '退出全部持仓并撤销未完成买单后释放名额', describe: '按证券代码去重；正持仓与可继续成交的已接受买单取并集；同代码加仓不新增种类。' },
];

export function lotsToShares(lots) {
  return lots * LOT_SHARES;
}

// Value guards, exported for tests.  校验顺序：空值合法（=未改动）、0/负数
// 非法（沉默裁定 2）、数量需非负整数（股数对照换算后）、百分比 0–1。
export function validateRuleValue(def, raw) {
  const text = String(raw ?? '').trim();
  if (!text) return { ok: true, value: undefined };
  if (def.kind === 'time') return { ok: true, value: text };
  const parsed = Number(text);
  if (!Number.isFinite(parsed) || /0x/i.test(text)) return { ok: false, reason: '请输入合法数值。' };
  if (parsed === 0) return { ok: false, reason: '数值不能为 0：0 既不是「无限制」也不是「关闭」；关闭可选规则请用启用开关。' };
  if (parsed < 0) return { ok: false, reason: '数值不能为负数。' };
  if (def.kind === 'lots') {
    if (!Number.isInteger(parsed)) return { ok: false, reason: '手数需为整数。' };
    const shares = lotsToShares(parsed);
    return { ok: true, value: shares, shares, lotNote: `换算：${num(parsed)} 手 = ${num(shares)} 股` };
  }
  if (def.kind === 'int') {
    if (!Number.isInteger(parsed)) return { ok: false, reason: '请输入整数。' };
    return { ok: true, value: parsed };
  }
  return { ok: true, value: String(text) };
}

// ---- quota ----

const QUOTA_ROWS = [
  { side: 'buy', label: '本轮买入', used: 'bought_qty' },
  { side: 'sell', label: '本轮卖出', used: 'sold_qty' },
  { side: 'total', label: '本轮合计', used: 'total_qty' },
];

export function quotaRows(quota) {
  if (!quota) return [];
  const caps = quota.caps || {};
  const remaining = quota.remaining_quantities || (typeof quota.remaining === 'object' && quota.remaining) || {};
  const rows = QUOTA_ROWS.map(({ side, label, used }) => ({
    side,
    label,
    used: quota[used],
    cap: caps[`round_max_${side === 'total' ? 'total' : side}_qty`],
    remaining: remaining[side],
  }));
  const ordersUsed = quota.orders_used;
  const ordersCap = caps.round_max_orders;
  if (ordersUsed != null || ordersCap != null) {
    rows.push({ side: 'orders', label: '本轮订单数', used: ordersUsed, cap: ordersCap, remaining: null });
  }
  return rows;
}

function quotaSection(quota) {
  return `<section class="card risk-card" data-risk-section="quota">
    <div class="card-h"><div><span class="eyebrow">额度</span><h2>本轮额度已用与上限</h2>
    <div class="sub">${quota?.round_key ? `round_key ${esc(quota.round_key)} · ${esc(quota.trading_day || '')}` : '当前无活动轮次'}</div></div></div>
    ${quota ? `<dl class="deflist">
      ${quotaRows(quota).map(({ label, used, cap, remaining }) => `<dt>${esc(label)}</dt><dd>${known(used)} / 上限 ${known(cap)}${remaining != null ? `（剩余 ${num(remaining)}）` : ''}</dd>`).join('')}
      <dt>买入金额已用</dt><dd>${money(quota.buy_amount_used)} 元</dd>
      <dt>金额上限（单笔/每轮）</dt><dd>${money(quota.caps?.max_order_amount)} / ${money(quota.caps?.round_max_amount)} 元</dd>
      <dt>金额剩余</dt><dd>${money(quota.remaining_amount)} 元</dd>
    </dl>` : emptyState('◇', '暂无活动轮次', '调度器创建轮次后显示本轮已用与剩余额度。')}
  </section>`;
}

// ---- locks ----

function lockRow(lock) {
  const policyVersion = lock.risk_policy_version;
  return `<div class="risk-lock" data-lock-id="${esc(lock.lock_id || '')}">
    <div class="risk-lock-title"><span class="pill pill-warning">${esc(lock.status || 'ACTIVE')}</span>
      <strong>${esc(known(lock.rule))}</strong>
      <span class="risk-lock-time">${esc(when(lock.triggered_at || lock.created_at))}</span></div>
    <dl class="deflist">
      <dt>指标 vs 阈值</dt><dd>${money(lock.metric_value)} vs ${money(lock.threshold)}</dd>
      <dt>恢复条件</dt><dd>${esc(known(lock.recovery))}</dd>
      <dt>风控版本</dt><dd>${known(policyVersion)}</dd>
      <dt>快照引用</dt><dd>${esc(known(lock.snapshot_ref))}</dd>
    </dl>
    <div class="toolbar-inline">
      <button class="btn" type="button" data-risk-act="ack-lock" data-lock-id="${esc(lock.lock_id || '')}">确认知晓</button>
      <button class="btn" type="button" data-risk-act="release-lock" data-lock-id="${esc(lock.lock_id || '')}"
        data-base-version="${esc(policyVersion ?? '')}">申请释放</button>
      <span class="field-hint">确认知晓不解除任何限制；释放会重查全部规则与数据新鲜度，任一不过则拒绝（409）。</span>
    </div>
  </div>`;
}

function locksSection(activeLocks) {
  const locks = Array.isArray(activeLocks) ? activeLocks : [];
  return `<section class="card risk-card" data-risk-section="locks">
    <div class="card-h"><div><span class="eyebrow">风控锁</span><h2>生效中的锁（${locks.length ? num(locks.length) + ' 把' : '无'})</h2>
    <div class="sub">锁持久化：刷新、重启、切换策略或新轮次都不会自动解除。</div></div></div>
    ${locks.length ? locks.map(lockRow).join('') : emptyState('◇', '当前无生效锁', '规则触发后在此显示触发规则、时间、指标 vs 阈值与恢复条件。')}
  </section>`;
}

// ---- block reasons ----

function blockReasonsSection(state) {
  const reasons = Array.isArray(state.block_reasons) ? state.block_reasons : [];
  return `<section class="card risk-card" data-risk-section="blocks">
    <div class="card-h"><div><span class="eyebrow">阻断</span><h2>当前阻断原因（全部列出）</h2>
    <div class="sub">多规则同时触发取最严格动作，且一次列出全部原因。</div></div></div>
    ${reasons.length ? `<ul class="risk-block-list">${reasons.map((reason) => `<li>${esc(typeof reason === 'string' ? reason : reason?.text || JSON.stringify(reason))}</li>`).join('')}</ul>`
      : emptyState('◇', '当前无阻断原因', '规则全部通过或未启用时不阻断交易。')}
  </section>`;
}

// ---- main ----

function modeSection(policy, draftScope) {
  const current = policy.mode || 'NORMAL';
  return `<section class="card risk-card" data-risk-section="mode">
    <div class="card-h"><div><span class="eyebrow">模式</span><h2>交易模式</h2>
    <div class="sub">mode 与 ACTIVE 锁并存时取最严格；两种受限模式独立持久化。</div></div></div>
    <div class="risk-mode-list" role="radiogroup" aria-label="交易模式">
      ${MODE_OPTIONS.map((option) => `<label class="risk-mode-item">
        <input type="radio"${riskDraftControlId(draftScope, 'mode', option.value)} name="risk-mode" value="${option.value}" ${option.value === current ? 'checked' : ''}>
        <span><strong>${esc(option.label)}</strong> <span class="field-hint">${esc(option.hint)}</span></span>
      </label>`).join('')}
    </div>
  </section>`;
}

function ruleRow(def, rules, draftScope) {
  let node = rules;
  if (def.key === 'trading_window_start') node = rules?.trading_window;
  else if (def.key === 'trading_window_end') node = rules?.trading_window;
  else for (const part of def.key.split('.')) node = node?.[part];
  const value = def.key === 'trading_window_start' ? node?.start
    : def.key === 'trading_window_end' ? node?.end
      : def.sub ? node?.[def.sub] : node;
  const enabled = def.optional ? node?.enabled === true : true;
  const shown = value == null ? '' : String(value);
  const shownLots = def.kind === 'lots' && value != null ? String(Number(value) / LOT_SHARES) : shown;
  const lotNote = def.kind === 'lots' && value != null
    ? `<div class="risk-lot-note">${esc(shownLots)} 手 = ${num(value)} 股</div>` : '';
  const switchCell = def.optional
    ? `<label class="risk-switch"><input type="checkbox"${riskDraftControlId(draftScope, 'switch', def.key)} data-risk-switch="${def.key}" ${enabled ? 'checked' : ''}><span>启用</span></label>`
    : `<label class="risk-switch"><input type="checkbox"${riskDraftControlId(draftScope, 'switch', def.key)} data-risk-switch="${def.key}" checked disabled><span>常开</span></label>`;
  let additional = '';
  if (def.key === 'profit_target') {
    const basis = node?.basis || 'CUMULATIVE_NET';
    additional = `<label class="field-hint">盈利口径
      <select class="input"${riskDraftControlId(draftScope, 'field', 'profit_target.basis')} data-risk-field="profit_target.basis">
        <option value="CUMULATIVE_NET" ${basis === 'CUMULATIVE_NET' ? 'selected' : ''}>累计净盈亏</option>
        <option value="DAILY_NET" ${basis === 'DAILY_NET' ? 'selected' : ''}>当日净盈亏</option>
        <option value="DAILY_REALIZED" ${basis === 'DAILY_REALIZED' ? 'selected' : ''}>当日已实现净盈亏</option>
      </select></label>`;
  }
  if (def.key === 'max_position_pct') {
    const basis = rules?.max_position_basis || 'PCT';
    const lots = rules?.max_position_lots;
    additional = `<div class="toolbar-inline"><label class="field-hint">单只仓位口径
      <select class="input"${riskDraftControlId(draftScope, 'field', 'max_position_basis')} data-risk-field="max_position_basis">
        <option value="PCT" ${basis === 'PCT' ? 'selected' : ''}>净值占比</option>
        <option value="LOTS" ${basis === 'LOTS' ? 'selected' : ''}>手数</option>
      </select></label>
      <label class="field-hint">手数上限
        <input class="input"${riskDraftControlId(draftScope, 'field', 'max_position_lots')} data-risk-field="max_position_lots" data-kind="int"
          value="${esc(lots == null ? '' : String(lots))}" autocomplete="off" inputmode="numeric"></label></div>`;
  }
  if (def.key === 'max_holdings') {
    const state = !Object.prototype.hasOwnProperty.call(rules || {}, 'max_holdings')
      ? '未设置：当前不限制新增证券种类。'
      : enabled ? `已启用：最多 ${known(node?.limit)} 种证券。`
        : '已关闭：当前不限制新增证券种类。';
    additional = `<div class="field-hint" data-risk-value-state="max_holdings">${esc(state)}</div>`;
  }
  return `<tr data-risk-rule="${def.key}" data-risk-kind="${def.kind}">
    <th scope="row"><strong>${esc(def.name)}</strong><span class="field-hint">${esc(def.rule)}</span></th>
    <td class="risk-input-cell"><input class="input"${riskDraftControlId(draftScope, 'field', def.key)} data-risk-field="${def.key}" data-kind="${def.kind}" value="${esc(def.kind === 'lots' ? shownLots : shown)}" autocomplete="off">${lotNote}${additional}</td>
    <td class="risk-unit">${esc(def.unit)}</td>
    <td>${switchCell}</td>
    <td class="risk-recovery"><span class="field-hint">${esc(def.describe)} ${esc(def.action)}；恢复：${esc(def.recovery)}</span></td>
  </tr>`;
}

function rulesSection(policy, { draftScope, pendingFingerprint, pendingChanged } = {}) {
  const rules = policy.rules || {};
  const draftBaseline = draftScope
    ? `<input type="hidden" id="risk-pending-baseline" data-risk-pending-baseline value="${esc(pendingFingerprint || 'pending:none')}">`
    : '';
  const pendingWarning = draftScope && pendingChanged
    ? `<div class="field-hint" role="alert" data-risk-draft-warning>服务端待生效状态已变化，旧预览已作废。当前未提交输入仍保留；请核对下方最新版本状态与完整差异，再由本人单独确认。</div>`
    : '';
  return `<section class="card risk-card" data-risk-section="rules">
    <div class="card-h"><div><span class="eyebrow">规则 A–O</span><h2>硬风控规则（R1–R15）</h2>
    <div class="sub">活动风控版本 ${known(policy.risk_policy_version)} · 更新于 ${esc(when(policy.updated_at))}。数量字段按手输入并即时换算股数；金额单位元；数值 0 前端直接拦截。</div></div></div>
    <div class="table-wrap"><table class="risk-rule-table">
      <thead><tr><th scope="col">规则</th><th scope="col">阈值</th><th scope="col">单位</th><th scope="col">启用</th><th scope="col">口径 / 触发动作 / 恢复方式</th></tr></thead>
      <tbody>
        ${RULE_DEFINITIONS.map((def) => ruleRow(def, rules, draftScope)).join('\n')}
      </tbody>
    </table></div>
    ${draftBaseline}${pendingWarning}
    <div class="wrapnote"><strong>生效语义</strong>先预览完整差异与影响，再由本人单独确认；确认只生成持久待生效版本，当前研究轮保持活动版本，下一合法新轮开始时应用。放宽同样需要本人确认；已触发风控锁和紧急停止不会被批准或应用清除。每项规则说明与当前支持范围见下。</div>
    <div class="toolbar-inline"><button class="btn btn-primary" type="button" data-risk-act="preview-policy">预览变更</button>
      <span class="field-hint">预览和确认都不会创建、恢复或启动研究轮。</span></div>
    <div data-risk-preview aria-live="polite"></div>
    <div class="wrapnote"><strong>未接入的新规则</strong>目前不支持按单只或合计持股股数直接设置上限；单只仓位支持净值占比或现有手数口径。自定义表达式与用户代码未开放。</div>
  </section>`;
}

function activationSection(state) {
  const activation = state.activation || {};
  const pending = activation.pending;
  const latest = activation.latest_application;
  const round = state.research_round || {};
  const roundText = round.status !== 'AVAILABLE' ? '研究轮状态当前无法核验。'
    : round.emergency_stop_active ? '紧急停止仍生效；待生效版本保留，解除停止仍走原用户流程，不会自动创建研究轮。'
      : round.plan_state === 'PAUSED' || round.plan_state === 'STOPPED'
        ? `调度当前为普通${round.plan_state === 'PAUSED' ? '暂停' : '停止'}；待生效版本保留。团队可独立判断普通恢复，恢复后的下一合法研究轮才会应用新版本。`
        : round.task_status === 'RUNNING'
          ? `当前轮 ${esc(round.task_key || '—')} 继续使用活动版本 ${known(state.risk_policy_version)}；新版本等下一合法轮次。`
          : '待生效版本只在下一合法研究轮开始时应用。';
  const pendingText = pending
    ? `<dl class="deflist"><dt>待生效版本</dt><dd>v${known(pending.candidate_risk_policy_version)}（基于活动 v${known(pending.base_risk_policy_version)}）</dd>
        <dt>状态</dt><dd>${esc(pending.status === 'VERSION_CONFLICT' ? '旧版本冲突，须重新编辑并确认' : '等待下一合法研究轮')}</dd>
        <dt>本人确认时间</dt><dd>${esc(when(pending.confirmed_at))}</dd></dl>`
    : emptyState('◇', '没有待生效版本', '编辑后先查看差异，再单独本人确认。');
  const appliedText = latest
    ? `<div class="field-hint">最近生效：v${known(latest.risk_policy_version)} · 研究轮 ${esc(latest.round_key)} · ${esc(when(latest.applied_at))}</div>`
    : '<div class="field-hint">尚无下一轮应用收据。</div>';
  return `<section class="card risk-card" data-risk-section="activation">
    <div class="card-h"><div><span class="eyebrow">版本状态</span><h2>活动版本与待生效版本</h2>
      <div class="sub">活动版本 v${known(state.risk_policy_version)}。${roundText}</div></div></div>
    ${pendingText}${appliedText}
  </section>`;
}

function displayChange(value) {
  if (value === undefined) return '未设置';
  if (value === null) return '空';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

export function renderRiskApprovalPreview(preview, existingPending = null, recommendationId = null) {
  const changes = Array.isArray(preview?.changes) ? preview.changes : [];
  if (!changes.length) return emptyState('◇', '没有可确认的变化', '修改至少一项现有支持规则后再预览。');
  const labels = new Map(RULE_DEFINITIONS.map((item) => [`rules.${item.key}`, item]));
  const positionRule = RULE_DEFINITIONS.find((item) => item.key === 'max_position_pct');
  labels.set('rules.max_position_basis', { ...positionRule, name: 'I 单只仓位口径' });
  labels.set('rules.max_position_lots', { ...positionRule, name: 'I 单只仓位手数上限' });
  const rows = changes.map((change) => {
    const def = labels.get(change.path.startsWith('rules.')
      ? `rules.${change.path.slice(6).split('.')[0]}`
      : change.path);
    const impact = def?.action || (change.path === 'mode' ? '交易模式变化；与仍有效的风控锁共同执行。' : '按现有风控契约执行。');
    return `<tr><th>${esc(def?.name || change.path)}</th><td>${esc(displayChange(change.before))}</td>
      <td>${esc(displayChange(change.after))}</td><td>${esc(impact)}</td></tr>`;
  }).join('');
  const replacement = existingPending
    ? '<p class="field-hint">确认后会将当前待生效确认标记为已替代；旧活动版本仍在使用。</p>'
    : '';
  return `<section class="card risk-card" data-risk-confirmation-preview>
    <div class="card-h"><div><span class="eyebrow">确认前差异</span><h3>活动 v${known(preview.base_risk_policy_version)} → 待生效 v${known(preview.candidate_risk_policy_version)}</h3>
      <div class="sub">确认不会立即改变当前轮；下一合法新轮才会尝试应用。</div></div></div>
    <div class="table-wrap"><table class="risk-rule-table"><thead><tr><th>规则</th><th>旧值</th><th>新值</th><th>影响</th></tr></thead><tbody>${rows}</tbody></table></div>
    ${replacement}
    <p class="field-hint">所有变化（包括放宽）都需要本人确认。现有风控锁和紧急停止保持原状态。</p>
    <div class="chat-decision-actions">${[['confirm-policy','确认这一次'],['cancel-policy','取消']].map(([action,label]) =>
      `<button class="btn${action === 'confirm-policy' ? ' btn-primary' : ''}" type="button" ${recommendationId
        ? `data-home-act="risk-card-decision" data-decision="${action}" data-preview-digest="${esc(preview.candidate_digest || '')}" data-recommendation="${esc(recommendationId)}"`
        : `data-risk-act="${action}"`}>${label}</button>`).join('')}</div>
  </section>`;
}

// ---- 日线持续观察（D015） ----
//
// 只有后端保存的明确日线配置才渲染证据范围说明：schema 与日线执行清单的
// policy implementation 必须同时匹配；未知、缺失或混合形状一律不渲染，更不
// 把同一份日线参考下的持续状态说成新的盘中行情。判定只读保存的配置本体，
// 不读浏览器草稿、不看本地时钟，也不推断当前参考日、来源资格或样本数。
const DAILY_ACCOUNT_CONFIG_SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/7';
const DAILY_POLICY_IMPLEMENTATION = 'paper-default-policy/10';

function isConfirmedDailyAccountConfiguration(configuration) {
  if (!configuration || typeof configuration !== 'object' || Array.isArray(configuration)) return false;
  if (configuration.schema !== DAILY_ACCOUNT_CONFIG_SCHEMA || configuration.status !== 'CONFIGURED') return false;
  if (['minute_bar_source_provider_contract_ids', 'execution_bundle', 'phase_execution_binding']
    .some((field) => Object.hasOwn(configuration, field))) return false;
  const bundle = configuration.daily_execution_bundle;
  if (!bundle || typeof bundle !== 'object' || Array.isArray(bundle)) return false;
  const manifest = bundle.policy_manifest;
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) return false;
  return manifest.implementation === DAILY_POLICY_IMPLEMENTATION;
}

function dailyObservationSection(configuration) {
  if (!isConfirmedDailyAccountConfiguration(configuration)) return '';
  return `<section class="card risk-card" data-risk-section="daily-observation">
    <div class="card-h"><div><span class="eyebrow">SAFE15 · 日线持续观察</span><h2>持续风险参考的证据范围</h2>
    <div class="sub">当前账户保存的日线配置下，安全累计只依据以下证据；本节只说明证据范围，不表示恢复资格已获得。</div></div></div>
    <p class="field-hint">参考口径：以原交易日历最近一个完整交易日（D）的合格 RAW 收盘价，结合当前原账本，作为持续风险参考；输入的交易日与实际观察、接收时刻分别记录。再次读取同一份日线不产生新的行情观察。</p>
    <p class="field-hint">日线时间：当日完整日线最早从 15:35（Asia/Shanghai）起才具备资格，仍须实际数据齐全；新建日线配置默认每交易日 16:00 研究一轮，实际时段以账户保存的配置为准。下单的交易时间窗按目标交易日 09:30 检查，研究结论时效、冷却及实际采集仍按真实决策时钟计算。</p>
    <p class="field-hint">中断条件：缺少数据或来源资格不足，或日历、账本、风控锁校验失效，安全累计立即中断；重新满足全部条件后重新累计。</p>
    <p class="field-hint">计时与恢复：沿用原风险阈值与真实时钟的连续 15 分钟安全恢复计时，口径不变。同一日线参考下状态持续，不代表这 15 分钟内出现了新的市场行情；是否取得恢复资格由后端逐次重新核验，SAFE15 不直接解除用户 PAUSE 或 STOP；普通暂停、停止仍按团队判断及理由通知流程恢复，紧急停止仅本人解除。</p>
  </section>`;
}

export function renderRiskWorkspace(state = {}) {
  const policy = state.policy || {};
  const listingMonths = minimumListingCalendarMonthsText(state.accountConfiguration);
  const draftScope = typeof state.draftScope === 'string' ? state.draftScope : '';
  const dailyObservation = dailyObservationSection(state.accountConfiguration);
  const head = `<section class="card risk-card" data-risk-section="head">
    <div class="card-h"><div><span class="eyebrow">风控工作区</span><h2>硬风控（仅用户可修改）</h2>
    <div class="sub">配置账户级单份风控；模型与服务身份无写入口（FORBIDDEN_RISK_WRITE）。当前配置版本 ${known(policy.risk_policy_version)}，更新于 ${esc(when(policy.updated_at))}。</div>
    <p class="field-hint">新股买入/加仓期限：${esc(listingMonths)}。按上市日加 N 个自然月计算，月末无对应日期时取月末，到期日可买；12 个月为一个自然年。仅限制 BUY/ADD，SELL/REDUCE 仍按原规则处理。</p></div></div>
  </section>`;
  const editorScope = draftScope ? ` data-draft-scope="${esc(draftScope)}"` : '';
  const editor = `<div class="risk-policy-editor" data-risk-policy-editor${editorScope}>`
    + modeSection(policy, draftScope)
    + rulesSection(policy, {
      draftScope,
      pendingFingerprint: state.pendingFingerprint,
      pendingChanged: state.pendingChanged === true,
    })
    + '</div>';
  return [head, dailyObservation, activationSection(state), editor, locksSection(policy.active_locks), quotaSection(policy.quota), blockReasonsSection(policy)]
    .join('\n');
}
