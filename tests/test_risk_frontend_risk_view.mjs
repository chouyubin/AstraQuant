// Contract tests for the risk workspace frontend (T08), following the import /
// assertion style of tests/test_terminal_views.mjs: real modules are imported
// and rendered under node with a minimal browser shim, and the produced HTML
// is asserted on.  The fetch shim records every call so the CSRF contract of
// terminal/risk_store.js is verified against actual requests, not source text.

import assert from 'node:assert/strict';

const root = new URL('../src/aq_next/static/js/', import.meta.url);

globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {}, __AQN_TOKEN: 'test-csrf-token' };
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.document = {
  getElementById: () => null,
  querySelectorAll: () => [],
  addEventListener() {},
};

const calls = [];
globalThis.fetch = async (url, init = {}) => {
  calls.push({ url: String(url), method: init.method || 'GET', headers: init.headers || {}, body: init.body ? String(init.body) : null });
  return {
    ok: true,
    status: 200,
    async json() {
      return {
        risk_policy_version: 7,
        mode: 'NORMAL',
        rules: {},
        active_locks: [],
        quota: null,
        updated_at: '2026-09-30T07:00:00+08:00',
      };
    },
  };
};

const { renderRiskWorkspace, renderRiskApprovalPreview, RULE_DEFINITIONS, MODE_OPTIONS, lotsToShares, validateRuleValue } =
  await import(new URL('views/risk.js', root));
const { loadRiskPolicy, previewRiskPolicy, confirmRiskPolicy, acknowledgeLock, releaseLock } =
  await import(new URL('terminal/risk_store.js', root));

// ---- A–O rule coverage: every contract key renders, with name/unit/enabled/recovery ----

const policy = {
  risk_policy_version: 3,
  mode: 'RESEARCH_ONLY',
  updated_at: '2026-09-30T07:31:00+08:00',
  rules: {
    net_worth_floor: { enabled: true, threshold: '80000.00' },
    profit_target: { enabled: true, target: '5000.00', basis: 'CUMULATIVE_NET' },
    round_max_buy_qty: 300,
    round_max_sell_qty: 200,
    round_max_total_qty: 400,
    per_order_max_qty: 200,
    max_order_amount: '20000',
    round_max_amount: '50000',
    round_max_orders: 4,
    max_position_basis: 'PCT',
    max_position_pct: '0.20',
    max_total_position_pct: '0.80',
    min_cash: '5000.00',
    max_daily_loss: { enabled: true, max_daily_loss: '2000.00' },
    max_drawdown_pct: { enabled: false, max_drawdown_pct: '0.15' },
    trading_window: { start: '09:30', end: '14:55' },
    research_interval_minutes: 15,
    order_cooldown_seconds: 60,
    max_quote_age_s: 60,
    max_snapshot_age_s: 300,
    max_conclusion_age_s: 1800,
  },
  active_locks: [{
    lock_id: 'risk-lock-abc123',
    status: 'ACTIVE',
    rule: 'R1',
    triggered_at: '2026-09-30T10:00:00+08:00',
    metric_value: '79999.90',
    threshold: '80000.00',
    recovery: 'USER_RELEASE_RECHECK',
    risk_policy_version: 3,
    snapshot_ref: 'snap-1',
  }],
  quota: {
    round_key: 'paper-task-42',
    trading_day: '2026-09-30',
    bought_qty: 200,
    sold_qty: 0,
    total_qty: 200,
    orders_used: 2,
    buy_amount_used: '21000.00',
    remaining_amount: '29000.00',
    caps: { round_max_buy_qty: 300, round_max_sell_qty: 200, round_max_total_qty: 400, round_max_orders: 4, max_order_amount: '20000', round_max_amount: '50000' },
    remaining: { buy: 100, sell: 200, total: 200 },
  },
  block_reasons: [
    { text: 'R1 净值保护下限：权威净值 79,999.90 元 ≤ 阈值 80,000.00 元' },
    'STRICT_RESEARCH_ONLY_ACTIVE',
  ],
};

const html = renderRiskWorkspace({ policy });

// Rule keys render with name + unit + 启用开关 + 恢复方式说明
for (const def of RULE_DEFINITIONS) {
  assert.match(html, new RegExp(`data-risk-rule="${def.key}"`), `rule row ${def.key} must render`);
  assert.ok(html.includes(esc(def.name)), `rule name must appear: ${def.name}`);
  assert.ok(html.includes(esc(def.unit)), `unit must appear: ${def.unit}`);
  assert.ok(html.includes(esc(def.recovery)), `recovery note must appear: ${def.key}`);
  assert.ok(html.includes(esc(def.action)), `action note must appear: ${def.key}`);
}
// A–O anchor letters all present (contract: 用户§三 A–O)
for (const letter of 'ABCDEFGHIJKLMNO'.split('')) {
  assert.match(html, new RegExp(`[>\\s]${letter} `, 'u'), `rule letter ${letter} must appear`);
}
// R1–R15 rule ids all present
for (let i = 1; i <= 15; i += 1) {
  assert.ok(html.includes(`R${i}`), `rule id R${i} must appear`);
}
// optional rules get an enable switch; enabled reflects backend value
assert.match(html, /data-risk-switch="net_worth_floor" checked/);
assert.match(html, /data-risk-switch="max_drawdown_pct"(?!\s*checked)/);
assert.match(html, /data-risk-value-state="max_holdings">未设置：当前不限制新增证券种类。/);

// ---- lots conversion: value in shares -> 手数 input with 股数对照 ----

assert.equal(lotsToShares(3), 300);
const buyRow = html.match(/<tr data-risk-rule="round_max_buy_qty"[\s\S]*?<\/tr>/)[0];
assert.match(buyRow, /value="3"/, '300 shares must render as 3 lots in the input');
assert.match(buyRow, /3 手 = 300 股/, 'lot-to-share conversion note must render');
// typed lots are converted immediately by the validator
const lotsCheck = validateRuleValue(RULE_DEFINITIONS.find((d) => d.key === 'round_max_buy_qty'), '3');
assert.equal(lotsCheck.ok, true);
assert.equal(lotsCheck.shares, 300);
assert.equal(lotsCheck.value, 300, 'backend receives integer shares, never lots');

// ---- zero is intercepted client-side, never sent ----

for (const probe of ['round_max_buy_qty', 'max_order_amount', 'min_cash']) {
  const def = RULE_DEFINITIONS.find((d) => d.key === probe);
  const zero = validateRuleValue(def, '0');
  assert.equal(zero.ok, false, `${probe}: 0 must be rejected`);
  assert.match(zero.reason, /不能为 0/);
  const negative = validateRuleValue(def, '-1');
  assert.equal(negative.ok, false, `${probe}: negative must be rejected`);
}
const blank = validateRuleValue(RULE_DEFINITIONS[2], '');
assert.equal(blank.ok, true, 'blank input means unchanged and must pass validation');
const holdingsDef = RULE_DEFINITIONS.find((d) => d.key === 'max_holdings');
assert.equal(validateRuleValue(holdingsDef, '2').value, 2, 'holdings cap is sent as a positive integer');
assert.equal(validateRuleValue(holdingsDef, '1.5').ok, false, 'fractional security counts are rejected');
assert.equal(validateRuleValue(holdingsDef, '0').ok, false, 'zero is not an unlimited holdings cap');
const configuredHtml = renderRiskWorkspace({ policy: {
  ...policy, mode: 'NORMAL', rules: { max_holdings: { enabled: true, limit: 2 } },
} });
assert.match(configuredHtml, /data-risk-switch="max_holdings" checked/);
assert.match(configuredHtml, /data-risk-field="max_holdings"[^>]*value="2"/);
assert.match(configuredHtml, /data-risk-value-state="max_holdings">已启用：最多 2 种证券。/);

// ---- three-state mode ----

for (const option of MODE_OPTIONS) {
  assert.match(html, new RegExp(`value="${option.value}"`), `mode option ${option.value} must render`);
  assert.ok(html.includes(option.label));
}
assert.match(html, /value="RESEARCH_ONLY" checked/);
assert.match(html, /data-risk-act="preview-policy"/);
assert.match(html, /data-risk-section="activation"/);
assert.match(html, /下一合法新轮/);
assert.match(html, /data-risk-field="profit_target\.basis"/);
assert.match(html, /data-risk-field="max_position_basis"/);
assert.match(html, /data-risk-field="max_position_lots"/);
assert.match(html, /不支持按单只或合计持股股数直接设置上限/);
assert.doesNotMatch(html, /data-risk-act="confirm-policy"/, 'confirmation button appears only after a server preview');

// ---- locks section: rule / trigger time / metric vs threshold / recovery / release button ----

assert.match(html, /data-risk-section="locks"/);
assert.match(html, /data-lock-id="risk-lock-abc123"/);
assert.ok(html.includes('79,999.90'), 'metric value must render');
assert.ok(html.includes('80,000.00'), 'threshold must render');
assert.match(html, /指标 vs 阈值/);
const lockRowHtml = html.match(/<div class="risk-lock"[\s\S]*?<\/div>\s*<\/div>/);
assert.ok(lockRowHtml && lockRowHtml[0].includes('79,999.90'), 'lock row itself must render grouped metric value');
assert.match(html, /data-risk-act="ack-lock"[^>]*data-lock-id="risk-lock-abc123"/);
assert.match(html, /data-risk-act="release-lock"[^>]*data-base-version="3"/);
assert.match(html, /2026-09-30 10:00/, 'trigger time must render in local form');

// ---- quota section: used/cap/remaining/orders ----

assert.match(html, /data-risk-section="quota"/);
assert.match(html, /round_key paper-task-42/);
assert.match(html, /200 \/ 上限 300/, 'bought used/cap must render');
assert.match(html, /剩余 100/, 'buy remaining must render');
assert.match(html, /本轮订单数/, 'round order count must render');
assert.match(html, /21,000\.00/, 'buy amount used must render');

// Product Ledger keeps the legacy scalar while exposing directional quantities.
const ledgerQuotaHtml = renderRiskWorkspace({ policy: {
  ...policy,
  quota: { ...policy.quota, remaining: 100, remaining_quantities: { buy: 100, sell: 200, total: 200 } },
} });
assert.match(ledgerQuotaHtml, /剩余 100/, 'Ledger buy allowance must render');
assert.match(ledgerQuotaHtml, /剩余 200/, 'Ledger sell and total allowances must render');
assert.match(html, /29,000\.00/, 'amount remaining must render');
// null quota renders an explicit empty state, never fabricated zeros
const emptyQuotaHtml = renderRiskWorkspace({ policy: { ...policy, quota: null } });
assert.match(emptyQuotaHtml, /暂无活动轮次/);

const stoppedPendingHtml = renderRiskWorkspace({
  policy,
  risk_policy_version: 3,
  activation: {
    pending: {
      approval_id: 'pending-1', status: 'PENDING',
      base_risk_policy_version: 3, candidate_risk_policy_version: 4,
      confirmed_at: '2026-09-30T07:31:00+00:00',
    },
    latest_application: null,
  },
  research_round: {
    status: 'AVAILABLE', plan_state: 'STOPPED',
    emergency_stop_active: true, task_status: null,
  },
});
assert.match(stoppedPendingHtml, /待生效版本/);
assert.match(stoppedPendingHtml, /紧急停止仍生效/);
assert.match(stoppedPendingHtml, /不会自动创建研究轮/);

// ---- block reasons: every reason listed ----

assert.match(html, /data-risk-section="blocks"/);
assert.ok(html.includes('R1 净值保护下限'), 'structured block reason text must render');
assert.ok(html.includes('STRICT_RESEARCH_ONLY_ACTIVE'), 'code block reason must render');

// ---- risk_store.js: CSRF header + endpoint + error normalization ----

calls.length = 0;
await loadRiskPolicy();
assert.equal(calls.length, 1);
assert.equal(calls[0].url, '/api/risk-policy');
assert.equal(calls[0].method, 'GET');
assert.equal(calls[0].headers['X-AQN-CSRF'], undefined, 'GET stays side-effect free without CSRF header');

calls.length = 0;
const patch = { rules: { round_max_buy_qty: 300 } };
await previewRiskPolicy(6, patch);
assert.equal(calls[0].method, 'POST');
assert.equal(calls[0].url, '/api/risk-policy/preview');
assert.equal(calls[0].headers['X-AQN-CSRF'], 'test-csrf-token', 'preview must carry the CSRF header');
assert.equal(calls[0].headers['Content-Type'], 'application/json');
const saveBody = JSON.parse(calls[0].body);
assert.equal(saveBody.base_risk_policy_version, 6);
assert.equal(saveBody.confirmation, undefined, 'read-only preview does not approve a policy');
assert.deepEqual(saveBody.patch, patch);

calls.length = 0;
await confirmRiskPolicy(6, patch, 'approval-1', 'a'.repeat(64));
assert.equal(calls[0].method, 'POST');
assert.equal(calls[0].url, '/api/risk-policy/confirm');
assert.equal(calls[0].headers['X-AQN-CSRF'], 'test-csrf-token');
const confirmBody = JSON.parse(calls[0].body);
assert.equal(confirmBody.base_risk_policy_version, 6);
assert.equal(confirmBody.approval_id, 'approval-1');
assert.equal(confirmBody.candidate_digest, 'a'.repeat(64));
assert.equal(confirmBody.confirmation, 'USER_INTENT');
assert.deepEqual(confirmBody.patch, patch);

const previewHtml = renderRiskApprovalPreview({
  base_risk_policy_version: 6,
  candidate_risk_policy_version: 7,
  changes: [{ path: 'rules.round_max_buy_qty', before: 200, after: 300 }],
}, null);
assert.match(previewHtml, /确认前差异/);
assert.match(previewHtml, /活动 v6 → 待生效 v7/);
assert.match(previewHtml, /200/);
assert.match(previewHtml, /300/);
assert.match(previewHtml, /data-risk-act="confirm-policy"/);
assert.match(previewHtml, /data-risk-act="cancel-policy"/);
const conversationCard = renderRiskApprovalPreview({base_risk_policy_version:6, candidate_risk_policy_version:7,
  candidate_digest:'bounded-digest',changes:[{path:'rules.round_max_buy_qty',before:200,after:300}]}, null, 'rec-id');
assert.match(conversationCard, /data-home-act="risk-card-decision" data-decision="confirm-policy" data-preview-digest="bounded-digest" data-recommendation="rec-id"/);
assert.match(conversationCard, /data-decision="cancel-policy"/);
assert.doesNotMatch(conversationCard, /始终允许/);

calls.length = 0;
await acknowledgeLock('risk-lock-abc123');
assert.equal(calls[0].url, '/api/risk-policy/lock/acknowledge');
assert.equal(calls[0].method, 'POST');
assert.equal(calls[0].headers['X-AQN-CSRF'], 'test-csrf-token');
assert.deepEqual(JSON.parse(calls[0].body), { lock_id: 'risk-lock-abc123' });

calls.length = 0;
await releaseLock('risk-lock-abc123', 3);
assert.equal(calls[0].url, '/api/risk-policy/lock/release');
assert.deepEqual(JSON.parse(calls[0].body), { lock_id: 'risk-lock-abc123', base_risk_policy_version: 3 });

calls.length = 0;
globalThis.fetch = async () => ({
  ok: false,
  status: 409,
  async json() { return { error: '风控配置已被另一页面保存。', code: 'RISK_POLICY_VERSION_CONFLICT' }; },
});
await assert.rejects(
  previewRiskPolicy(6, { mode: 'NORMAL' }),
  (error) => error.status === 409 && error.code === 'RISK_POLICY_VERSION_CONFLICT' && /另一页面/.test(error.message),
  'version conflict must surface status 409 + code + backend message',
);

console.log('test_risk_frontend_risk_view: all assertions passed');

// local helper mirroring format.js esc for assertion strings only
function esc(value) {
  if (value === null || value === undefined) return '';
  return String(value)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}
