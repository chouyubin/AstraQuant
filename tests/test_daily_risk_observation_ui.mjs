// D015 日线持续观察：风控工作区条件说明的受控渲染检查。
//
// renderRiskWorkspace 是纯渲染函数，这里直接断言它产出的 HTML：
//   1. 后端保存的明确日线配置 -> 显示证据范围，且不编造参考日、来源权限、
//      样本数、倒计时或就绪状态；
//   2. 旧的分钟 CONFIG/6 不被误标成日线，新股期限提示保持原样；
//   3. 缺失、错型、混合形状一律不声称已确认日线；
//   4. 明确日线下原硬风控编辑、锁、拒绝原因与本人确认流程原样保留，
//      新增说明只是编辑器之外的只读提示；
//   5. 完全没有账户配置时保持原渲染，不出现任何日线主张。
//
// 模式只从保存的配置本体判断，不读浏览器草稿、不看本地时钟、不用模型提示。

import assert from 'node:assert/strict';

globalThis.window = {
  location: { hash: '#/home' },
  addEventListener() {},
  scrollTo() {},
  __AQN_TOKEN: 'test-csrf-token',
};
globalThis.crypto ??= { randomUUID: () => 'test-key' };
globalThis.document = {
  getElementById: () => null,
  querySelectorAll: () => [],
  addEventListener() {},
};

const root = new URL('../src/aq_next/static/js/', import.meta.url);
const { renderRiskWorkspace, RULE_DEFINITIONS } = await import(new URL('views/risk.js', root));

const DAILY_SECTION = /<section class="card risk-card" data-risk-section="daily-observation"[\s\S]*?<\/section>/;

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
    caps: {
      round_max_buy_qty: 300, round_max_sell_qty: 200, round_max_total_qty: 400,
      round_max_orders: 4, max_order_amount: '20000', round_max_amount: '50000',
    },
    remaining: { buy: 100, sell: 200, total: 200 },
  },
  block_reasons: [
    { text: 'R1 净值保护下限：权威净值 79,999.90 元 ≤ 阈值 80,000.00 元' },
    'STRICT_RESEARCH_ONLY_ACTIVE',
  ],
};

// 保存的 CONFIG/7 + 日线 policy implementation：与 paper_account_config.py 的
// 保存体同形，字段逐个照抄，不从浏览器草稿或本地时钟推断。
const confirmedDaily = {
  schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
  status: 'CONFIGURED',
  minimum_listing_calendar_months: 6,
  daily_bar_source_provider_contract_ids: ['daily-provider-contract@1'],
  daily_execution_bundle: {
    schema: 'AQN-PAPER-EXECUTION-BUNDLE/2',
    policy_manifest: {
      implementation: 'paper-default-policy/10',
      policy_id: 'NEXT_TRADING_DAY_DAILY_OPEN@1',
    },
  },
};

// 保存的 CONFIG/6 分钟配置：同样带新股期限字段，用于确认旧提示未被改动。
const minuteConfig = {
  schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
  status: 'CONFIGURED',
  minimum_listing_calendar_months: 6,
  minute_bar_source_provider_contract_ids: ['minute-provider-contract@1'],
  execution_bundle: {
    schema: 'AQN-PAPER-EXECUTION-BUNDLE/2',
    policy_manifest: {
      implementation: 'paper-default-policy/8',
      policy_id: 'INTRADAY_QUALIFIED_MARKET_EVENT@1',
    },
  },
};

let exitCode = 0;
try {
  // -------------------------------------------------------------------------
  // 1. 明确的后端日线配置：证据范围完整出现，并且不编造任何运行期事实。
  // -------------------------------------------------------------------------
  const html = renderRiskWorkspace({ policy, accountConfiguration: confirmedDaily });
  const found = DAILY_SECTION.exec(html);
  assert.ok(found, '明确 /7 日线配置渲染独立说明小节');
  const note = found[0];
  assert.match(note, /SAFE15 · 日线持续观察/);
  assert.match(note, /持续风险参考的证据范围/);
  assert.match(note, /不表示恢复资格已获得/, '不把说明说成已获得恢复资格');
  assert.match(note, /最近一个完整交易日（D）的合格 RAW 收盘价/, '参考来自最近完整交易日的合格 RAW 收盘价');
  assert.match(note, /结合当前原账本/, '参考同时结合当前原账本');
  assert.match(note, /输入的交易日与实际观察、接收时刻分别记录/, '交易日与观察/接收时刻分别记录');
  assert.match(note, /缺少数据或来源资格不足/, '缺数据或来源资格会中断');
  assert.match(note, /日历、账本、风控锁校验失效/, '日历/账本/锁校验失效会中断');
  assert.match(note, /安全累计立即中断/, '中断的是安全累计');
  assert.match(note, /重新满足全部条件后重新累计/, '失效后必须重新累计连续安全时长');
  assert.match(note, /真实时钟的连续 15 分钟安全恢复计时，口径不变/, '原阈值与真实时钟 15 分钟计时不变');
  assert.match(note, /同一日线参考下状态持续，不代表这 15 分钟内出现了新的市场行情/,
    '同一日线参考的状态持续不等于新盘中行情');
  assert.match(note, /由后端逐次重新核验/, '恢复资格由后端重核');
  assert.match(note, /SAFE15 不直接解除用户 PAUSE 或 STOP/, 'SAFE15 不能直接解除普通用户控制');
  assert.match(note, /普通暂停、停止仍按团队判断及理由通知流程恢复/, '不把普通停止误说成永久禁止团队恢复');
  assert.match(note, /紧急停止仅本人解除/, '紧急停止仍只能本人解除');
  // 不编造：参考日、倒计时、样本数、来源权限、就绪/接通、内部实现参数。
  assert.doesNotMatch(note, /20\d{2}-\d{2}-\d{2}/, '不假造当前参考日');
  assert.doesNotMatch(note, /倒计时|剩余/, '不显示倒计时');
  assert.doesNotMatch(note, /样本|共\s*\d+\s*条/, '不假造样本数');
  assert.doesNotMatch(note, /已授权|权限/, '不假造来源权限');
  assert.doesNotMatch(note, /READY|就绪|接通/, '不说已经就绪或接通');
  assert.doesNotMatch(note, /AQN-PAPER|paper-default-policy|daily_execution_bundle|policy_manifest/,
    '说明不堆内部 schema 名与实现参数');
  assert.doesNotMatch(html, /READY|就绪|接通/, '整个工作区都不声称就绪');
  assert.match(html, /新股买入\/加仓期限：6 个自然月（后端配置）/, '新股期限提示仍消费同一配置字段');

  // -------------------------------------------------------------------------
  // 2. 旧的分钟 CONFIG/6：不误标日线，原新股期限提示原样。
  // -------------------------------------------------------------------------
  const minuteHtml = renderRiskWorkspace({ policy, accountConfiguration: minuteConfig });
  assert.doesNotMatch(minuteHtml, DAILY_SECTION, '旧 /6 不渲染日线说明');
  assert.doesNotMatch(minuteHtml, /日线|SAFE15/, '旧 /6 不出现任何日线主张');
  assert.match(minuteHtml, /新股买入\/加仓期限：6 个自然月（后端配置）/, '/6 的期限提示保持原样');

  // -------------------------------------------------------------------------
  // 3. 缺失、错型、混合形状：一律不声称已确认日线，也不落回假就绪。
  // -------------------------------------------------------------------------
  const shapes = [
    ['配置未保存', { ...confirmedDaily, status: undefined }],
    ['混入分钟来源', { ...confirmedDaily, minute_bar_source_provider_contract_ids: [] }],
    ['混入分钟执行清单', { ...confirmedDaily, execution_bundle: {} }],
    ['混入分钟时段绑定', { ...confirmedDaily, phase_execution_binding: {} }],
    ['配置字段缺失', undefined],
    ['空对象', {}],
    ['只有 schema /7', { schema: 'AQN-PAPER-ACCOUNT-CONFIG/7' }],
    ['缺 policy_manifest', { schema: 'AQN-PAPER-ACCOUNT-CONFIG/7', daily_execution_bundle: {} }],
    ['/7 配分钟 policy', {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
      daily_execution_bundle: { policy_manifest: { implementation: 'paper-default-policy/8' } },
    }],
    ['/6 配日线 policy', {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/6',
      daily_execution_bundle: { policy_manifest: { implementation: 'paper-default-policy/10' } },
    }],
    ['bundle 类型错误', {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
      daily_execution_bundle: 'paper-default-policy/10',
    }],
    ['manifest 类型错误', {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
      daily_execution_bundle: { policy_manifest: 'paper-default-policy/10' },
    }],
    ['schema 错值', {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/8',
      daily_execution_bundle: { policy_manifest: { implementation: 'paper-default-policy/10' } },
    }],
    ['数组形状', [confirmedDaily]],
    ['字符串形状', 'AQN-PAPER-ACCOUNT-CONFIG/7'],
    ['null 形状', null],
  ];
  for (const [label, configuration] of shapes) {
    const shapeHtml = renderRiskWorkspace({ policy, accountConfiguration: configuration });
    assert.doesNotMatch(shapeHtml, DAILY_SECTION, label + ' 不渲染日线说明');
    assert.doesNotMatch(shapeHtml, /日线|SAFE15/, label + ' 不声称日线模式');
    assert.doesNotMatch(shapeHtml, /READY|就绪|接通/, label + ' 不落回假就绪');
    assert.match(shapeHtml, /data-risk-section="rules"/, label + ' 原规则区仍渲染');
  }

  // -------------------------------------------------------------------------
  // 4. 明确日线下：原硬风控编辑、锁、拒绝原因与本人确认流程原样保留；
  //    新说明是编辑器之外的只读提示，不新增任何业务规则控件。
  // -------------------------------------------------------------------------
  const dailyHtml = renderRiskWorkspace({
    policy,
    accountConfiguration: confirmedDaily,
    draftScope: 'acct-1',
    pendingFingerprint: 'pending:controlled',
  });
  assert.ok(DAILY_SECTION.test(dailyHtml), '日线说明与原编辑器同时存在');
  assert.match(dailyHtml, /data-risk-policy-editor data-draft-scope="acct-1"/, '编辑器与草稿作用域不变');
  for (const def of RULE_DEFINITIONS) {
    assert.match(dailyHtml, new RegExp(`data-risk-rule="${def.key}"`), '规则行保留：' + def.key);
  }
  assert.match(dailyHtml, /value="RESEARCH_ONLY" checked/, '原模式单选状态保留');
  assert.match(dailyHtml, /data-risk-act="preview-policy"/, '预览变更入口保留');
  assert.match(dailyHtml, /先预览完整差异与影响，再由本人单独确认/, '本人确认语义保留');
  assert.match(dailyHtml, /data-lock-id="risk-lock-abc123"/, '生效锁保留');
  assert.match(dailyHtml, /data-risk-act="release-lock"/, '锁释放入口保留');
  assert.match(dailyHtml, /data-risk-section="blocks"/, '拒绝/阻断原因区保留');
  assert.ok(dailyHtml.includes('R1 净值保护下限'), '结构化阻断原因文本保留');
  assert.ok(dailyHtml.includes('STRICT_RESEARCH_ONLY_ACTIVE'), '代码型阻断原因保留');
  const dailyNote = DAILY_SECTION.exec(dailyHtml)[0];
  assert.doesNotMatch(dailyNote, /<input|<button|<select|data-risk-field|data-risk-switch/,
    '说明不含可编辑控件');
  assert.ok(
    dailyHtml.indexOf('data-risk-section="daily-observation"') < dailyHtml.indexOf('data-risk-policy-editor'),
    '说明位于硬风控编辑器之外',
  );

  // -------------------------------------------------------------------------
  // 5. 完全没有账户配置：保持原渲染，不出现任何日线主张。
  // -------------------------------------------------------------------------
  const bareHtml = renderRiskWorkspace({ policy });
  assert.doesNotMatch(bareHtml, DAILY_SECTION, '无配置不渲染日线说明');
  assert.doesNotMatch(bareHtml, /日线|SAFE15/, '无配置不声称日线模式');
  assert.match(bareHtml, /新股买入\/加仓期限：未知（未读取账户配置）/, '无配置时期限提示仍如实显示未知');
  assert.match(bareHtml, /data-risk-section="activation"/, '版本状态区保留');
  assert.match(bareHtml, /data-risk-section="rules"/, '规则区保留');
  assert.match(bareHtml, /data-risk-section="locks"/, '锁区保留');
  assert.match(bareHtml, /data-risk-section="quota"/, '额度区保留');
  assert.match(bareHtml, /data-risk-section="blocks"/, '阻断区保留');
} catch (error) {
  console.error(error);
  exitCode = 1;
}

if (exitCode === 0) {
  console.log('daily risk observation ui: confirmed /7 note, /6 not mislabeled, unknown shapes silent, hard-risk editing/locks/blocks retained passed');
}
process.exit(exitCode);