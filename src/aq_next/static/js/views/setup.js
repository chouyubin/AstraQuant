import { marketSourceDetails } from '../market-source-status.js';
// View: 资源与首次引导 (setup).
//
// This is where the account chain lives.  The chain is strictly ordered and
// the back end enforces that order, so this view mirrors it rather than
// offering a form that would be rejected:
//
//   initialize_account  -> only while NOT_INITIALIZED
//   first daily account -> derive -> human preview -> explicit configure
//   stale legacy digest -> retain its existing recovery guidance and path
//   assemble_account -> only while NOT_ASSEMBLED
//   reassemble_account -> only while NEEDS_REASSEMBLY after the configuration
//     is current again
//
// These transitions follow the existing gates in workbench-state.js
// (canInitializeAccount / canConfigureAccount / canAssembleAccount), so the
// view stays aligned with the backend's configuration and assembly recovery
// states. See architecture audit §12.5.1.

import {
  canInitializeAccount,
  canConfigureAccount,
  canAssembleAccount,
  readMinimalAccountConfigurationForm,
  readConfig6ChoicesFromForm,
  readDailyAccountConfigurationForm,
  initialCashCents,
} from '../workbench-state.js';
import {
  assembleAccount,
  deriveAccountConfiguration,
  initializeAccount,
  post,
  reassembleAccount,
  preparePaperApplication,
  saveDataSource,
  saveModelSettings,
} from '../api.js';
import {
  esc, known, money, num, reasonText, emptyState, budgetUsageTextForState,
  minimumListingCalendarMonthsText,
} from '../terminal/format.js';
import {
  MINIMUM_LISTING_CALENDAR_MONTHS_DEFAULT,
  isMinimumListingCalendarMonths,
  renderMinimumListingCalendarMonthsControl,
} from '../terminal/listing-age-control.js';
import { pill } from '../components.js';
import { getState, mutate, refresh } from '../terminal/store.js';
import { accountRunReadinessText } from '../terminal/runtime-status.js';
import {
  currentCommandKey,
  currentInMemoryCommandKey,
  completeInMemoryCommandKey,
} from '../terminal/command.js';
import {
  configureViaDerivation,
  confirmConfig6Preview,
  deriveConfig6Preview,
  deriveDailyAccountConfiguration,
  saveDailyAccountConfiguration,
} from '../terminal/account-chain.js';

const CONFIG6_DERIVE_INTENT = 'config6-derive';
const CONFIG6_CONFIGURE_INTENT = 'config6-configure';
let config6Preview = null;
let config6DraftChoices = null;
let config6Message = null;
let config6DeriveChoicesIdentity = null;
let config6Context = null;
let config6Generation = 0;
let config6Selected = false;

function minuteSetupForState(state) {
  const configuration = state?.account_configuration;
  const capability = configuration?.minute_setup;
  const accountId = state?.account_setup?.account?.account_id;
  return canConfigureAccount(state) && configuration?.status === 'UNCONFIGURED'
    && configuration.configuration === null && accountId && capability?.account_id === accountId
    && capability.runtime_admitted === false ? capability : null;
}

function minuteSetupScope(capability) {
  const scope = capability?.scope;
  return capability?.selectable === true && capability.reason_code === null
    && scope?.universe_mode === 'ALL_MARKET' && scope.symbol_selection === 'SERVER_DERIVED'
    && Array.isArray(scope.exchanges)
    && scope.exchanges.includes('SSE') && scope.exchanges.includes('SZSE');
}

function minuteSetupChoice(state) {
  const capability = minuteSetupForState(state);
  if (minuteSetupScope(capability)) {
    return '<button type="button" class="btn btn-sm" id="select-minute-setup" data-act="configure" data-config6-action="select">盘中分钟模拟</button>';
  }
  return capability?.selectable === false && typeof capability.reason_code === 'string'
    ? '<p class="field-hint">分钟模拟配置暂不可选。可以继续配置日线模拟。</p>' : '';
}

function config6ContextFor(state) {
  const account = state?.account_setup?.account;
  const settings = state?.model_settings || {};
  return {
    account: JSON.stringify([account?.account_id ?? null, account?.initial_cash ?? null]),
    minuteAvailable: minuteSetupScope(minuteSetupForState(state)),
    model: JSON.stringify([
      settings.provider_type, settings.base_url, settings.protocol, settings.deployment,
      settings.compatibility_profile, settings.quick_model, settings.deep_model,
      settings.api_key_ref, settings.api_key_set, settings.enabled,
      settings.reasoning_effort, settings.max_input_bytes, settings.max_output_tokens,
      settings.capacity_context_tokens, settings.team_model_config,
    ]),
  };
}

function syncConfig6Context(state) {
  const next = config6ContextFor(state);
  if (!config6Context || next.account !== config6Context.account || next.model !== config6Context.model
    || next.minuteAvailable !== config6Context.minuteAvailable) {
    const keepSelection = config6Context?.account === next.account && next.minuteAvailable;
    const hadPreview = Boolean(config6Preview);
    if (!keepSelection) config6Selected = false;
    clearConfig6Preview({preserveChoices: keepSelection});
    config6Message = keepSelection && hadPreview
      ? {kind: 'info', title: '预览已失效', text: '已保存的模型服务设置发生变化，请核对当前模型并重新生成预览。'}
      : null;
    config6Context = next;
    config6Generation += 1;
  }
  return config6Generation;
}

function config6RequestIsCurrent(generation) {
  const state = getState();
  syncConfig6Context(state);
  return generation === config6Generation && config6Selected && minuteSetupScope(minuteSetupForState(state));
}

function gateRow(label, ok, detail) {
  const cls = ok === true ? 'pill-positive' : ok === false ? 'pill-warning' : 'pill-neutral';
  const text = ok === true ? '已就绪' : ok === false ? '未就绪' : '待核对';
  return `<div class="tile"><div class="k">${esc(label)}</div>
    <div class="v"><span class="pill ${cls}">${text}</span></div>
    <div class="d">${esc(detail)}</div></div>`;
}

function budgetUsageForState(state) {
  return budgetUsageTextForState(state);
}

function budgetFailureNotice(state) {
  const testBudget = Object.hasOwn(state, 'test_call_budget')
    ? state.test_call_budget : state.validation?.budget;
  const failures = [
    ['模型服务', state.model_budget, 'error', ['MODEL_BUDGET_READ_FAILED']],
    ['数据服务', state.data_budget, 'reason', ['DATA_BUDGET_READ_FAILED', 'DATA_BUDGET_STATUS_INVALID']],
    ['受控测试', testBudget, null, []],
  ].flatMap(([label, budget, failureField, failureCodes]) => {
    // Match the original owner's exact field/code, never stringify an exception.
    // TEST has no per-budget read-failure DTO; an unbound session stays unknown.
    const code = budget?.[failureField];
    const readFailure = budget?.status === 'UNKNOWN' && failureCodes.includes(code)
      ? `用量读取失败（诊断码：${code}）` : '';
    const reason = budget?.status === 'REVOKED' || budget?.active === false ? '授权已撤销'
      : budget?.status === 'EXHAUSTED' ? '额度已用尽'
        : budget?.status === 'OWNER_REQUIRED' ? '使用授权缺失' : readFailure;
    return reason ? [`${label}：${reason}`] : [];
  });
  return failures.length ? messagePanel({
    kind: 'error', title: '调用条件未满足',
    text: `${failures.join('；')}。具体用量与资格见下方诊断，当前不可据此视为可调用或可运行。`,
  }) : '';
}

const CONFIG6_OWNER_LABELS = {
  POLICY_SOURCE: '执行规则来源',
  PHASE_SOURCE: '交易阶段来源',
  MINUTE_SOURCE: '分钟行情来源',
  CALENDAR: '交易日历',
  TEAM_CAPACITY: '模型容量',
  PIT_RIGHTS: '历史行情授权',
  NEWS_RIGHTS: '新闻授权',
  MODEL_ROUTE: '模型路由',
  MODEL_GRANT: '模型使用授权',
};

const CONFIG6_CODE_MESSAGES = {
  ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID: '预览请求无效，请检查设置后重新生成。',
  ACCOUNT_CONFIG_ALREADY_BOUND: '此账户已有配置绑定；请刷新状态查看现有配置，不会自动覆盖。',
  ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT: '预览请求与先前操作不一致，请重新生成预览。',
  ACCOUNT_CONFIG_DERIVATION_CAPACITY: '当前未完成的预览过多，请稍后重试。',
  ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID: '确认请求无效；请重新生成预览后再确认。',
  ACCOUNT_CONFIG_CONFIGURE_COMMAND_KEY_CONFLICT: '确认请求与先前操作不一致；请重新生成预览。',
  ACCOUNT_CONFIG_DERIVATION_REF_INVALID: '预览已失效；请重新生成预览。',
  ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED: '预览已过期；请重新生成预览。',
  ACCOUNT_CONFIG_DERIVATION_REF_USED: '此预览已使用；请刷新账户状态。',
  ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION: '来源状态已变化；请重新生成预览。',
  ACCOUNT_CONFIGURATION_NOT_ISSUED: '服务器预览已失效；请重新生成预览后再确认。',
  ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE: '当前保存的模型服务尚不能用于此配置，请先检查模型服务设置。',
  CONFIG6_DERIVATION_RESULT_INVALID: '服务器返回的预览格式不完整；未显示或提交该预览，请重新读取状态后重试。',
  CONFIG6_CONFIGURE_RESULT_INVALID: '服务器返回的确认结果格式不完整；请刷新状态确认账户配置。',
  CONFIG6_PREVIEW_CHOICES_MISMATCH: '服务器预览与当前设置不一致；未提交配置，请重新生成预览。',
};

const CONFIG6_CALENDAR_SOURCE_LABELS = {
  SOURCE_VERIFIED: '已核验的交易日历来源',
  USER_DECLARED: '用户声明的交易日历',
  SYNTHETIC_TEST: '受控测试日历',
};

function releaseConfig6DeriveKey() {
  completeInMemoryCommandKey(CONFIG6_DERIVE_INTENT);
  config6DeriveChoicesIdentity = null;
}

function clearConfig6Preview({preserveChoices = false} = {}) {
  if (preserveChoices && config6Preview) config6DraftChoices = {...config6Preview.choices};
  config6Preview = null;
  releaseConfig6DeriveKey();
  completeInMemoryCommandKey(CONFIG6_CONFIGURE_INTENT);
  if (!preserveChoices) config6DraftChoices = null;
}

function config6PreviewForState(state) {
  syncConfig6Context(state);
  if (!config6Selected || !config6Preview) return null;
  const account = state.account_setup?.account;
  const modelName = state.model_settings?.quick_model || state.model_settings?.deep_model || '';
  const sameAccount = account?.account_id === config6Preview.accountId
    && account?.initial_cash === config6Preview.initialCash;
  const modelChanged = modelName !== config6Preview.choices.model_name;
  if (state.stage !== 'ACCOUNT_SETUP_NOT_READY'
    || state.account_setup?.status !== 'INITIALIZED'
    || state.account_configuration?.status !== 'UNCONFIGURED'
    || !sameAccount || modelChanged) {
    clearConfig6Preview();
    config6Message = state.account_configuration?.status === 'UNCONFIGURED' && sameAccount
      ? {
          kind: 'info', title: '预览已失效',
          text: modelChanged
            ? '已保存的模型服务设置发生变化，请核对当前模型并重新生成预览。'
            : '账户信息发生变化，请刷新状态并重新生成预览。',
        }
      : null;
    return null;
  }
  return config6Preview;
}

function config6MessageText(code, fallback) {
  if (CONFIG6_CODE_MESSAGES[code]) return CONFIG6_CODE_MESSAGES[code];
  if (typeof code !== 'string' || !code) return fallback;
  const explanation = reasonText(code);
  return explanation === code ? `${fallback}（诊断码：${code}）` : `${explanation}（诊断码：${code}）`;
}

function config6BlockerList(blockers) {
  if (!Array.isArray(blockers) || !blockers.length) return '';
  return `<ul class="field-hint config6-blockers">${blockers.map((blocker) => {
    const owner = CONFIG6_OWNER_LABELS[blocker.owner] || blocker.owner;
    const explanation = reasonText(blocker.code);
    const detail = explanation === blocker.code ? blocker.code : `${explanation}（${blocker.code}）`;
    return `<li>${esc(owner)}：${esc(detail)}</li>`;
  }).join('')}</ul>`;
}

function messagePanel(message) {
  if (!message) return '';
  const cls = message.kind === 'error' ? 'pill-warning' : 'pill-neutral';
  return `<div class="field-hint config6-message" role="status"><span class="pill ${cls}">${esc(message.title || '配置状态')}</span>
    <p>${esc(message.text)}</p>${config6BlockerList(message.blockers)}</div>`;
}

function config6MessagePanel() {
  return messagePanel(config6Message);
}

function config6ChoicesForm(state, canConfig) {
  const settings = state.model_settings || {};
  const modelName = settings.quick_model || settings.deep_model || '';
  const draft = config6DraftChoices || {};
  const cashFraction = draft.max_cash_fraction ?? '0.20';
  const positionLots = draft.max_position_lots ?? 1;
  const listingMonths = draft.minimum_listing_calendar_months
    ?? MINIMUM_LISTING_CALENDAR_MONTHS_DEFAULT;
  const researchInterval = draft.research_interval_minutes ?? 15;
  const observationInterval = draft.market_observation_interval_seconds ?? 60;
  const closeoutChoice = draft.closeout_choice || 'AFTER_WINDOW_PLUS_2_MINUTES';
  const disabled = canConfig ? '' : 'disabled';

  return `<section class="card config6-choices" data-config6-stage="choices" data-draft-scope="${esc(config6Context?.account || '')}">
    <div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2 id="minute-setup-heading" tabindex="-1">盘中分钟模拟</h2>
      <div class="sub">先核对模型和风险，再生成服务端预览。预览会核对实际标的范围和运行条件。</div></div></div>
    ${config6MessagePanel()}
    <div class="terminal-setup-grid">
      <div class="field"><label>股票池</label><div class="input read-only-field">待预览核对</div>
        <p class="field-hint">来源覆盖沪深市场。可用标的以服务端派生并确认的股票池为准。</p></div>
      <div class="field"><label for="config-model-name">已保存的研究模型</label>
        <input id="config-model-name" class="input" value="${esc(modelName)}" readonly autocomplete="off">
        <div class="field-hint">模型名称来自已保存的模型服务设置；<a href="/settings.html#model-config-title">前往模型服务设置</a>修改。</div></div>
      <div class="field"><label for="config-risk-cash-fraction">每笔订单现金上限</label>
        <div class="input-suffix"><input id="config-risk-cash-fraction" class="input" type="number" min="0.01" max="1" step="0.01" value="${esc(cashFraction)}" autocomplete="off"><span>初始资金的倍数</span></div>
        <div class="field-hint">例如 0.20 表示不超过初始资金的 20%。</div></div>
      <div class="field"><label for="config-risk-position-lots">单标的持仓上限</label>
        <div class="input-suffix"><input id="config-risk-position-lots" class="input" type="number" min="1" max="1000000" step="1" value="${esc(positionLots)}" autocomplete="off"><span>手</span></div></div>
      ${renderMinimumListingCalendarMonthsControl({
        id: 'config-minimum-listing-calendar-months', value: listingMonths,
      })}
      <div class="field"><label for="config-research-interval">研究间隔</label>
        <div class="input-suffix"><input id="config-research-interval" class="input" type="number" min="5" max="120" step="1" value="${esc(researchInterval)}" autocomplete="off"><span>分钟</span></div></div>
      <div class="field"><label for="config-observation-interval">行情观察间隔</label>
        <div class="input-suffix"><input id="config-observation-interval" class="input" type="number" min="60" max="60" step="1" value="${esc(observationInterval)}" readonly><span>秒</span></div></div>
      <div class="field"><label for="config-closeout-choice">模拟委托收尾</label>
        <select id="config-closeout-choice" class="input">
          <option value="AFTER_WINDOW_PLUS_2_MINUTES" ${closeoutChoice === 'AFTER_WINDOW_PLUS_2_MINUTES' ? 'selected' : ''}>交易窗口结束后 2 分钟收尾</option>
          <option value="WINDOW_EVIDENCE_ONLY" ${closeoutChoice === 'WINDOW_EVIDENCE_ONLY' ? 'selected' : ''}>仅依据原交易窗口内的成交证据</option>
        </select></div>
    </div>
    <div class="field-hint">预览会列出服务器实际采用的风险值、交易日历、标的目录和可信时钟。生成预览不会保存账户配置。</div>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-sm" type="button" data-act="configure" data-config6-action="back">返回日线模拟</button>
      <button class="btn btn-primary" type="button" data-act="configure" data-config6-action="derive" ${disabled}>生成配置预览</button>
    </div>
    ${canConfig ? '' : '<div class="lock-hint">🔒 当前状态不允许配置账户。</div>'}
  </section>`;
}

function config6PreviewCard(state, preview, canConfig) {
  const summary = preview.summary;
  const closeout = summary.closeout_choice === 'AFTER_WINDOW_PLUS_2_MINUTES'
    ? '交易窗口结束后 2 分钟收尾' : '仅依据原交易窗口内的成交证据';
  const calendarSource = CONFIG6_CALENDAR_SOURCE_LABELS[summary.calendar.source_grade]
    || `日历来源状态：${summary.calendar.source_grade}`;
  const disabled = canConfig ? '' : 'disabled';
  const expiry = `服务器返回的预览有效期：${num(preview.expiresInSeconds)} 秒；是否仍有效由服务器确认。`;
  return `<section class="card config6-preview" data-config6-stage="preview">
    <div class="card-h"><div><span class="eyebrow">步骤 2 / 4 · 配置预览</span><h2>确认盘中分钟模拟配置</h2>
      <div class="sub">请核对服务端派生的股票池、模型和风险。预览尚未保存。</div></div></div>
    ${config6MessagePanel()}
    <dl class="deflist config6-preview-values">
      <dt>账户范围</dt><dd>${esc(summary.universe_label)}</dd>
      <dt>默认策略</dt><dd>${esc(summary.strategy_label)}</dd>
      <dt>执行模型</dt><dd>${esc(summary.model_name)}</dd>
      <dt>每笔订单现金上限</dt><dd>${esc(summary.max_cash_fraction)} × 初始资金</dd>
      <dt>单标的持仓上限</dt><dd>${num(summary.max_position_lots)} 手</dd>
      <dt>新股最短上市期限</dt><dd>${num(summary.minimum_listing_calendar_months)} 个自然月</dd>
      <dt>研究间隔</dt><dd>${num(summary.research_interval_minutes)} 分钟</dd>
      <dt>行情观察间隔</dt><dd>${num(summary.market_observation_interval_seconds)} 秒</dd>
      <dt>模拟委托收尾</dt><dd>${closeout}</dd>
      <dt>可信时间来源</dt><dd>${esc(summary.trusted_clock_display_name)} <span class="pill pill-neutral">服务器选择 · 只读</span></dd>
      <dt>交易日历来源</dt><dd>${esc(calendarSource)}</dd>
      <dt>日历覆盖</dt><dd>${esc(summary.calendar.coverage_start)} 至 ${esc(summary.calendar.coverage_end)}</dd>
      <dt>标的目录</dt><dd>${esc(summary.market_universe.display_label)}</dd>
      <dt>可用标的数量</dt><dd>${num(summary.market_universe.eligible_symbol_count)}</dd>
    </dl>
    <p class="field-hint">上市日加所选自然月期限到期时即可买入；月末按月末夹取。12 个月为一个自然年，不按 252 个交易日或固定 365 天折算。此限制只作用于 BUY/ADD，SELL/REDUCE 仍按原规则处理。</p>
    <p class="field-hint">${esc(expiry)}</p>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-sm" type="button" data-act="configure" data-config6-action="back">返回日线模拟</button>
      <button class="btn" type="button" data-act="configure" data-config6-action="edit" ${disabled}>修改设置并清除预览</button>
      <button class="btn btn-primary" type="button" data-act="configure" data-config6-action="confirm" ${disabled}>确认并保存</button>
    </div>
    ${canConfig ? '' : '<div class="lock-hint">🔒 当前状态不允许确认配置。</div>'}
  </section>`;
}

function readinessTiles(state) {
  const r = state.readiness || {};
  return `<div class="tiles">
    ${gateRow('模型能力', r.model, '模型服务状态')}
    ${gateRow('可信数据', r.data, '平台默认行情接入')}
    ${gateRow('可信时钟', r.clock, '交易时钟')}
    ${gateRow('模拟成交', r.fill, '盘中报价与成交能力')}
    ${gateRow('执行策略', r.policy, '当前执行策略')}
  </div>`;
}

function resourceGaps(state) {
  const gaps = Array.isArray(state.resource_gaps) ? state.resource_gaps : [];
  if (!gaps.length) return '<p class="field-hint">未报告资源缺口。</p>';
  return `<ul>${gaps.map((gap) => `<li>${esc(reasonText(gap))}</li>`).join('')}</ul>`;
}

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

// Validate an actual calendar date without consulting the browser clock.
function calendarDayText(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return null;
  const [year, month, day] = value.split('-').map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  if (date.getUTCFullYear() !== year
      || date.getUTCMonth() !== month - 1
      || date.getUTCDate() !== day) return null;
  return value;
}

function calendarRangeText(start, end) {
  const first = calendarDayText(start);
  const last = calendarDayText(end);
  return first && last && first <= last ? `${first} 至 ${last}` : null;
}

// The executable calendar is the body's own non-empty, strictly ordered,
// unique ISO-date list; anything else stays unknown.
function tradingDaysRangeText(value) {
  if (!Array.isArray(value) || value.length === 0) return null;
  let previous = '';
  for (const item of value) {
    const day = calendarDayText(item);
    if (!day || (previous && day <= previous)) return null;
    previous = day;
  }
  return `${value[0]} 至 ${value.at(-1)} · ${value.length} 天`;
}

function runTimesText(value) {
  if (!Array.isArray(value) || value.length === 0
      || value.some((item) => typeof item !== 'string' || item === '')) return '未知';
  return value.join('、');
}

function publishedCoverageText(provenance) {
  if (!isRecord(provenance)) return '未知';
  return calendarRangeText(provenance.coverage_start, provenance.coverage_end) || '未知';
}

function dailySavedCalendarShape(configuration) {
  return isRecord(configuration)
    && configuration.schema === DAILY_ACCOUNT_CONFIG_SCHEMA;
}

function supportedSavedDailyConfiguration(configuration) {
  if (!isRecord(configuration) || configuration.schema !== DAILY_ACCOUNT_CONFIG_SCHEMA
      || 'execution_bundle' in configuration || 'phase_execution_binding' in configuration) {
    return false;
  }
  const bundle = configuration.daily_execution_bundle;
  return isRecord(bundle)
    && bundle.schema === 'AQN-PAPER-DAILY-EXECUTION-BUNDLE/1'
    && isRecord(bundle.policy_manifest)
    && bundle.policy_manifest.implementation === 'paper-default-policy/10';
}

function savedDailyCoverageText(state, configuration) {
  if (!dailySavedCalendarShape(configuration)) return null;
  // The saved CONFIG response contains only status/body. The read-only
  // Workbench calendar cache is the actual backend coverage projection.
  const calendar = state?.trading_calendar;
  if (!isRecord(calendar) || calendar.status !== 'CACHED'
      || typeof configuration.calendar_id !== 'string' || !configuration.calendar_id
      || calendar.calendar_id !== configuration.calendar_id) return '未知';
  return publishedCoverageText(calendar);
}

function savedDailyExecutionText(configuration) {
  if (!dailySavedCalendarShape(configuration)) return null;
  if (!supportedSavedDailyConfiguration(configuration)) return '未知';
  return tradingDaysRangeText(configuration?.schedule?.trading_days) || '未知';
}

function accountSummary(state) {
  const setup = state.account_setup || {};
  const config = state.account_configuration || {};
  const assembly = state.account_assembly || {};
  const account = setup.account;
  const configuration = config.configuration;
  const settings = state.model_settings || {};

  if (!account) {
    return emptyState('◇', '账户尚未初始化', '本金一次写入且不可逆；请先确认金额。');
  }

  const symbols = Array.isArray(configuration?.symbols) ? configuration.symbols : [];
  const schedule = configuration?.schedule || {};
  const dataBindingLabels = {
    'PAPER-DEFAULT-DATA': '按资源能力绑定（默认 AKShare）',
    EFINANCE: '东方财富（Efinance）',
    AKSHARE: 'AKShare（腾讯日线 + 新浪分钟）',
    LOCAL_REPLAY: '本地回放（受控测试）',
  };
  const clockBindingLabels = {
    'PAPER-DEFAULT-CLOCK': 'Microsoft（默认）',
    'system-clock': 'Microsoft（旧兼容绑定）',
    'PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1': 'Cloudflare',
    'PAPER-CLOCK-WINDOWS-NTP-ALIYUN-V1': '阿里云 NTP',
  };
  const clockBindingId = configuration?.clock_binding_id;
  const clockBinding = clockBindingId
    ? `${clockBindingLabels[clockBindingId] || clockBindingId}（${clockBindingId}）`
    : '—';
  const dailyConfiguration = dailySavedCalendarShape(configuration);
  const positionLimitLabel = dailyConfiguration ? '单标的上限（交易单位）' : '单标的上限';
  const positionLimitText = dailyConfiguration
    ? `${known(configuration?.max_position_lots)} 个板块交易单位（具体股数按该板块规则换算）`
    : `${known(configuration?.max_position_lots)} 手`;
  const riskPositionLimitLabel = dailyConfiguration ? '风险交易单位上限' : '风险手数上限';
  const riskPositionLimitText = dailyConfiguration
    ? `${known(configuration?.max_position_lots)} 个板块交易单位，具体股数按该板块规则换算 · 由账户配置锁定`
    : `${known(configuration?.max_position_lots)} 手 · 由账户配置锁定`;

  return `<dl class="deflist">
    <dt>虚拟本金</dt><dd>${money(account.initial_cash)}</dd>
    <dt>当前范围</dt><dd>${symbols.length ? `${num(symbols.length)} 个已绑定标的` : '—'}</dd>
    <dt>执行模型</dt><dd>${known(configuration?.model_name || settings.quick_model || settings.deep_model)}</dd>
    <dt>单笔现金上限</dt><dd>${known(configuration?.max_cash_fraction)} × 初始资金</dd>
    <dt>${positionLimitLabel}</dt><dd>${positionLimitText}</dd>
    <dt>新股最短上市期限</dt><dd>${esc(minimumListingCalendarMonthsText(configuration))}</dd>
  </dl><details class="workbench-details"><summary>账户与计划详情</summary><dl class="deflist">
    <dt>账户编号</dt><dd>${known(account.account_id)}</dd>
    <dt>初始化状态</dt><dd>${known(setup.status)}</dd>
    <dt>配置状态</dt><dd>${known(config.status)}</dd>
    <dt>装配状态</dt><dd>${known(assembly.status)}</dd>
    <dt>策略版本</dt><dd>${known(configuration?.strategy_version)}</dd>
    <dt>策略身份</dt><dd>${known(configuration?.policy_id)}</dd>
    <dt>策略摘要</dt><dd>${known(configuration?.policy_digest)}</dd>
    <dt>交易日历</dt><dd>${known(configuration?.calendar_id)}</dd>
    <dt>行情绑定</dt><dd>${esc(dataBindingLabels[configuration?.data_binding_id] || configuration?.data_binding_id || '由后端默认派生')}</dd>
    <dt>可信时间来源</dt><dd>${esc(clockBinding)}</dd>
    <dt>${riskPositionLimitLabel}</dt><dd>${riskPositionLimitText}</dd>
    <dt>每笔资金上限</dt><dd>${known(configuration?.max_cash_fraction)} × 初始资金 · 由账户配置锁定</dd>
    <dt>绑定摘要</dt><dd>${known(configuration?.digest)}</dd>
    <dt>运行时段</dt><dd>${schedule.window_start ? `${esc(schedule.window_start)} – ${esc(schedule.window_end)}` : '—'}</dd>
    <dt>每日研究时刻</dt><dd>${dailySavedCalendarShape(configuration)
      ? esc(runTimesText(schedule.run_times))
      : Array.isArray(schedule.run_times) && schedule.run_times.length ? esc(schedule.run_times.join('、')) : '—'}</dd>
    ${dailySavedCalendarShape(configuration) ? `
    <dt>来源日历覆盖（缓存）</dt><dd>${esc(savedDailyCoverageText(state, configuration))}</dd>
    <dt>已保存执行日历</dt><dd>${esc(savedDailyExecutionText(configuration))}</dd>` : `
    <dt>计划截止</dt><dd>${Array.isArray(schedule.trading_days) && schedule.trading_days.length ? esc(schedule.trading_days.at(-1)) : '—'}</dd>
    <dt>全部交易日</dt><dd>${Array.isArray(schedule.trading_days) && schedule.trading_days.length ? esc(schedule.trading_days.join('、')) : '—'}</dd>`}
  </dl>${dailySavedCalendarShape(configuration) ? '<p class="field-hint">来源日历覆盖只说明来源数据范围，不会自动延长已保存的执行日历。</p>' : ''}</details>`;
}

function initializeCard(state) {
  const canInit = canInitializeAccount(state);
  const setup = state.account_setup || {};
  if (setup.status === 'INITIALIZED') {
    return `<section class="card">
      <div class="card-h"><div><span class="eyebrow">步骤 1 / 4</span><h2>创建模拟账户</h2>
      <div class="sub">已完成。本金写入后不可修改，因此这里不再提供输入。</div></div>
      <div class="spacer"></div><span class="pill pill-positive">已完成</span></div>
      <div class="lock-hint">🔒 本金一次写入且不可逆；如需其他金额，请使用新的账户目录。</div>
    </section>`;
  }
  return `<section class="card">
    <div class="card-h"><div><span class="eyebrow">步骤 1 / 4</span><h2>创建模拟账户</h2>
    <div class="sub">先设定只用于模拟的本金，不会扣款或连接真实资金。本金写入后不可修改。</div></div></div>
    <div class="field"><label for="t-initial-cash">初始本金（元）</label>
      <input id="t-initial-cash" class="input" inputmode="decimal" value="100000.00" autocomplete="off"></div>
    <div class="field-hint">格式须为两位小数，例如 100000.00。</div>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-primary" type="button" data-act="initialize" ${canInit ? '' : 'disabled'}>创建模拟账户</button>
    </div>
    ${canInit ? '' : '<div class="lock-hint">🔒 当前状态不允许初始化。</div>'}
  </section>`;
}

function recognizedLegacyPolicyFingerprint(config) {
  if (!config || typeof config !== 'object' || Array.isArray(config)
    || config.status !== 'STALE_DIGEST_REQUIRES_RECONFIGURE'
    || config.reason !== 'ACCOUNT_CONFIG_DIGEST_MISMATCH'
    || config.policy_binding !== 'UNREPRODUCED'
    || config.calendar_binding !== 'MATCH'
    || config.body_digest !== 'VALID'
    || config.profile_mutation !== 'NONE') return null;

  try {
    const fingerprint = config.legacy_policy_fingerprint;
    if (!fingerprint || typeof fingerprint !== 'object' || Array.isArray(fingerprint)
      || Object.getPrototypeOf(fingerprint) !== Object.prototype) return null;

    const expected = {
      schema: 'AQN-LEGACY-POLICY-FINGERPRINT/1',
      status: 'LEGACY_V1_FEE_FINGERPRINT_ONLY',
      classification: 'CONFIG_POLICY_DIGEST_FINGERPRINT_ONLY',
      stored_manifest: 'NOT_REVALIDATED',
      execution_authority: false,
      migration_authority: false,
    };
    const keys = Reflect.ownKeys(fingerprint);
    const expectedKeys = Object.keys(expected);
    if (keys.length !== expectedKeys.length
      || keys.some((key) => typeof key !== 'string' || !expectedKeys.includes(key))) return null;
    if (expectedKeys.some((key) => fingerprint[key] !== expected[key])) return null;
    return fingerprint;
  } catch {
    return null;
  }
}

function staleDigestNoticeFor(config) {
  if (config.status !== 'STALE_DIGEST_REQUIRES_RECONFIGURE') return '';

  const fingerprint = recognizedLegacyPolicyFingerprint(config);
  if (!fingerprint) {
    return `<div class="card" style="border-color:#b8860b"><div class="card-h"><div><span class="eyebrow">状态核验</span><h2>配置摘要需要核验</h2>
      <div class="sub">服务端状态：STALE_DIGEST_REQUIRES_RECONFIGURE；原因代码：${esc(config.reason || '未提供')}。此状态不能确认摘要差异来源或应采用的恢复方式。请保留现有配置，携带状态和原因代码联系维护人员核验后再操作。此页面不会自动迁移、覆盖配置或将状态标为就绪。</div></div></div></div>`;
  }

  return `<div class="card" style="border-color:#b8860b" data-legacy-policy-fingerprint="recognized"><div class="card-h"><div><span class="eyebrow">状态核验</span><h2>旧版费用指纹已识别</h2>
    <div class="sub">配置摘要与旧版费用规则一致；账本政策尚未重新验证，暂不能启动。服务端状态：${esc(config.status)}；原因代码：${esc(config.reason)}。</div>
    <div class="sub">请保留现有配置，联系维护人员完成核验后再操作；本页面不会迁移、覆盖配置或将状态标为就绪。</div></div></div></div>`;
}

function configureCard(state) {
  syncDailyContext(state);
  const config = state.account_configuration || {};
  const setup = state.account_setup || {};
  const canConfig = canConfigureAccount(state);

  if (config.status !== 'UNCONFIGURED' && (config6Preview || config6DraftChoices)) {
    clearConfig6Preview();
    config6Message = null;
  }
  if (!usesDailyDerivation(config) && (dailyPreview || dailyDraftChoices)) {
    clearDailyPreview();
    dailyMessage = null;
  }

  if (config.status === 'CONFIGURED') {
    const saved = config.configuration || {};
    return `<section class="card">
      <div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2>配置并保存执行参数</h2>
      <div class="sub">已保存。当前账户沿用以下交易配置。</div></div>
      <div class="spacer"></div><span class="pill pill-positive">已配置</span></div>
      <div class="terminal-setup-grid">
        <div class="field"><label for="saved-account-source">行情源</label>
          <select class="input" id="saved-account-source" disabled><option selected>${esc(dailySourceLabel(state, saved.data_binding_id))}</option></select></div>
        <div class="field"><label for="saved-account-model">账户执行模型</label>
          <select class="input" id="saved-account-model" disabled><option selected>${esc(saved.model_provider_id === 'llama-cpp' && saved.model_name === DAILY_PINNED_LOCAL_QWEN_MODEL_NAME
            ? '本地 Qwen3-4B（llama.cpp）' : saved.model_name || '未提供模型名称')}</option></select></div>
        <div class="field"><span class="field-label">账户根策略</span>
          <div class="input read-only-field">${esc(accountRootStrategyLabel(saved.strategy_version))}</div>
          <p class="field-hint">根策略随账户配置保存。同根策略版本可在研究页管理。</p></div>
      </div>
      <p class="field-hint">以上为当前账户已确认的绑定。修改研究服务预设不会替换此账户的执行模型。</p>
      ${dailySourceQualification(state, saved.data_binding_id, 'setup-source-status')}
      ${accountSummary(state)}
    </section>`;
  }

  if (config.status === 'NOT_CONNECTED') {
    return `<section class="card"><div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2>信用账户配置未接入</h2><div class="sub">当前可核验账户与短仓只读账本；信用交易配置尚未开放。</div></div></div><div class="lock-hint">融资、信用还款、研究开空/还券与自动计划尚未接入产品运行时。此处不显示无法生效的配置项，也不会允许装配或启动。</div></section>`;
  }

  if (setup.status !== 'INITIALIZED') {
    return `<section class="card">
      <div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2>配置并保存执行参数</h2>
      <div class="sub">需要先完成账户初始化。</div></div></div>
      ${emptyState('◇', '等待上一步', '请先完成步骤 1。')}
    </section>`;
  }

  if (config6Selected && minuteSetupScope(minuteSetupForState(state))) {
    const preview = config6PreviewForState(state);
    return preview ? config6PreviewCard(state, preview, canConfig) : config6ChoicesForm(state, canConfig);
  }
  if (usesDailyDerivation(config)) {
    return dailyConfigureCard(state, canConfig);
  }

  const modelSettings = state.model_settings || {};
  const defaultModel = modelSettings.quick_model || modelSettings.deep_model || '';

  const staleDigestNotice = staleDigestNoticeFor(config);

  return `<section class="card">
    <div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2>研究与风险</h2>
      <div class="sub">设置执行模型和风险边界；账户身份、政策、日历与默认数据绑定由后端派生。</div></div></div>
    ${staleDigestNotice}
    <div class="terminal-setup-grid">
      <div class="field"><label>账户范围</label>
        <div class="input read-only-field">沪深 A 股 · 分层研究</div>
        <div class="field-hint">服务端绑定完整名单；每轮只筛选并研究有有效行情的少量标的。</div></div>
      <div class="field"><label for="config-model-name">执行模型</label>
        <input id="config-model-name" class="input" value="${esc(defaultModel)}" placeholder="请先在模型服务设置中保存默认模型" autocomplete="off">
        <div class="field-hint">${modelSettings.enabled === true ? '已读取当前保存模型。' : '请先配置模型服务、默认模型与凭据。'} <a href="/settings.html#model-config-title">模型服务设置</a></div></div>
      <div class="field"><label for="config-risk-cash-fraction">每笔订单现金上限</label>
        <div class="input-suffix"><input id="config-risk-cash-fraction" class="input" type="number" min="0.01" max="1" step="0.01" value="0.20" autocomplete="off"><span>初始资金的倍数</span></div>
        <div class="field-hint">限制单笔支出，占账户初始本金比例；不是总持仓净值目标。</div></div>
      <div class="field"><label for="config-risk-position-lots">单标的持仓上限</label>
        <div class="input-suffix"><input id="config-risk-position-lots" class="input" type="number" min="1" max="1000000" step="1" value="1" autocomplete="off"><span>手</span></div>
        <div class="field-hint">手数按该标的现有交易规则换算；程序仍会执行资金、可卖量与风险检查。</div></div>
    </div>
    <details class="advanced-config"><summary>高级设置：运行节奏与账户边界</summary>
      <p class="field-hint">账户身份、执行规则、交易日历和数据来源由服务端自动绑定；模型服务保护由服务器统一执行。</p>
      <div class="grid-2" style="margin-top:12px">
        <div class="field"><label for="config-research-interval">研究间隔</label>
          <div class="input-suffix"><input id="config-research-interval" class="input" type="number" min="5" max="120" step="1" value="15" autocomplete="off"><span>分钟</span></div>
          <div class="field-hint">默认每个交易时段内每 15 分钟研究一次；午休和闭市不运行。</div></div>
        <div class="field"><label for="config-observation-interval">行情观察间隔</label>
          <div class="input-suffix"><input id="config-observation-interval" class="input" type="number" min="30" max="300" step="1" value="60" autocomplete="off"><span>秒</span></div>
          <div class="field-hint">只刷新行情与候选，不调用模型。</div></div>
        <div class="field"><label for="config-closeout-policy">模拟委托收尾</label>
          <select id="config-closeout-policy" class="input">
            <option value="PAPER_SIMULATED_COMMIT_DEADLINE@2">窗口结束后 2 分钟按有限证据收尾</option>
            <option value="">等待原窗口成交证据</option>
          </select>
          <div class="field-hint">分钟条量仅用于 Paper 模拟预算，不代表盘口成交量。</div></div>
        <div class="field"><label for="config-clock-binding-id">可信时间来源</label>
          <select id="config-clock-binding-id" class="input">
            <option value="PAPER-DEFAULT-CLOCK" selected>Microsoft（默认）</option>
            <option value="PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1">Cloudflare</option>
            <option value="PAPER-CLOCK-WINDOWS-NTP-ALIYUN-V1">阿里云 NTP（中国大陆可达）</option>
          </select>
          <div class="field-hint">来源可用性只在正常启动时由产品采样确认；不可用会保持未就绪，不会自动切换。本页面不探测时间源。</div></div>
      </div>
      <div class="field" style="margin-top:12px">
        <label>历史区间回测</label>
        <div class="field-hint">对历史区间做受控回放（CONTROLLED/REPLAY · 非自然交易证据）。<a href="/history.html#backtest-block">前往历史页 · 历史区间回测 →</a></div>
      </div>
    </details>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-primary" type="button" data-act="configure" ${canConfig ? '' : 'disabled'}>保存设置</button>
    </div>
    <div class="wrapnote"><strong>账户配置保存后不能更改</strong>本金、风险与运行节奏会写入这次账户配置。准备账户不会启动模型研究。</div>
  </section>`;
}

function assembleCard(state) {
  const assembly = state.account_assembly || {};
  const canAssemble = canAssembleAccount(state);

  if (assembly.status === 'ASSEMBLED') {
    return `<section class="card">
      <div class="card-h"><div><span class="eyebrow">步骤 3 / 4</span><h2>准备账户</h2>
      <div class="sub">已完成。运行配置已准备完成。</div></div>
      <div class="spacer"></div><span class="pill pill-positive">已准备</span></div>
    </section>`;
  }

  if (assembly.status === 'NOT_CONNECTED') {
    return `<section class="card"><div class="card-h"><div><span class="eyebrow">步骤 3 / 4</span><h2>信用运行组件未接入</h2><div class="sub">交易能力未进入产品运行时，不能启动信用自动计划。</div></div></div><div class="lock-hint">${esc(assembly.reason || 'CREDIT_ASSEMBLY_NOT_CONNECTED')}</div></section>`;
  }

  return `<section class="card">
    <div class="card-h"><div><span class="eyebrow">步骤 3 / 4</span><h2>准备账户</h2>
    <div class="sub">使用已保存的设置准备账户。准备不会启动计划、调用团队或下单。</div></div></div>
    <div class="toolbar-inline">
      <button class="btn btn-primary" type="button" data-act="assemble" ${canAssemble ? '' : 'disabled'}>准备账户</button>
    </div>
    ${canAssemble ? '' : '<div class="lock-hint">🔒 需要先完成初始化与配置。</div>'}
  </section>`;
}

const RUN_BLOCKERS = [
  { id: 'data', checks: ['data', 'fill'], label: '行情与模拟成交',
    reasons: ['REAL_DATA_NOT_READY', 'PAPER_DAILY_SOURCE_RIGHTS_NOT_READY', 'PAPER_FILL_NOT_READY'],
    href: '/settings.html#data-source-title', action: '检查行情来源' },
  { id: 'clock', checks: ['clock'], label: '可信时钟',
    reasons: ['TRUSTED_CLOCK_NOT_READY', 'PAPER_HOST_RECOVERY_CLOCK_NOT_READY'] },
  { id: 'policy', checks: ['policy'], label: '执行策略与风控',
    reasons: ['PAPER_POLICY_NOT_READY', 'RISK_GATE_NOT_READY'],
    href: '#/strategy', action: '检查账户策略' },
  { id: 'model', checks: ['model'], label: '团队模型',
    reasons: ['MODEL_CAPABILITY_NOT_READY'],
    href: '/settings.html#model-config-title', action: '检查研究模型服务' },
];

function runBlockerList(state) {
  const reported = Array.isArray(state.application?.reasons) ? state.application.reasons : [];
  const items = RUN_BLOCKERS.flatMap(({ id, checks, label, reasons, href, action }) => {
    const codes = reasons.filter(code => reported.includes(code));
    if (!codes.length && !checks.some(check => state.readiness?.[check] === false)) return [];
    return [`<li data-setup-blocker="${id}"><strong>${label}</strong>${codes.length
      ? ` · <span class="field-hint">${codes.map(code => esc(reasonText(code))).join('、')}</span>` : ''}
      ${href ? ` · <a href="${href}">${action}</a>` : ' · 核对本机授时及下方诊断'}</li>`];
  });
  return items.length ? `<ul>${items.join('')}</ul>` : '';
}

function completeCard(state) {
  const app = state.application || {};
  const scheduler = state.scheduler || {};
  const ready = app.status === 'READY';
  const running = Boolean(state.runtime) && scheduler.plan_state === 'ACTIVE'
    && scheduler.process_state === 'RUNNING' && app.scheduler_worker?.running === true
    && scheduler.emergency_stop == null;
  const status = scheduler.emergency_stop != null ? '紧急停止'
    : scheduler.plan_state === 'STOPPED' ? '计划已停止'
      : scheduler.plan_state === 'PAUSED' ? '计划已暂停'
        : running ? '研究计划运行中'
          : scheduler.plan_state === 'ACTIVE' ? '后台运行待确认'
            : ready ? '启动检查已通过'
              : state.runtime ? '启动条件未就绪' : '账户已准备 · 尚未启动';

  const blockers = ready ? '' : runBlockerList(state);
  const blocked = !running && !ready && (app.status === 'NOT_READY' || Boolean(blockers));
  const sourceId = state.account_configuration?.configuration?.data_binding_id;
  const selectedSource = state.data_sources?.find(source => source.provider_id === sourceId);

  return `<section class="card">
    <div class="card-h"><div><span class="eyebrow">步骤 4 / 4</span><h2>启动与运行</h2>
    <div class="sub">账户设置已保存，运行组件已准备。</div></div>
    <div class="spacer"></div><span class="pill pill-neutral" role="status">${status}</span></div>
    <p class="field-hint">连接验证：模型与行情测试回执分别在对应设置页查看。<br>${accountRunReadinessText(state)}。</p>
    ${blocked || blockers ? `<div class="wrapnote"><strong>${blocked ? '暂不能启动模拟盘' : '尚未通过的运行条件'}</strong>
      ${blockers || '<p>服务端暂未给出可定位的缺项。</p>'}
      ${dailySourceUseHint(selectedSource)}
      <p>其余原因见「诊断、资源与来源」。</p></div>` :
    `<div class="wrapnote"><strong>在工作台核对运行状态</strong>
      ${running ? '可在工作台查看研究计划及其最新回执。'
        : new URLSearchParams(globalThis.window?.location?.search || '').get('mode') === 'paper'
          ? '首次运行请在工作台打开「核对并启动模拟盘」，核对配置并勾选确认，再点击「启动模拟盘」。'
          : '首次运行仅在你点击「一键启动模拟盘」并通过检查后开始。'}</div>`}
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn btn-primary" type="button" data-act="nav" data-view="home">返回工作台</button>
    </div>
  </section>`;
}

function setupModelSettingsPayload(state, modelName) {
  const current = state.model_settings || {};
  const providerType = current.provider_type || 'openai-compatible';
  // The setup surface edits the selected quick model; api_key is omitted so the
  // protected credential stays in its existing store.
  return {
    provider_type: providerType,
    display_name: current.display_name || '',
    deep_model: current.deep_model || modelName,
    quick_model: modelName,
    base_url: current.base_url || '',
    protocol: current.protocol || 'openai-chat-completions',
    // The offline-demo provider has one valid deployment identity. Older and
    // unconfigured profiles inherit LEGACY_UNVERIFIED from the shared model
    // defaults, which the save boundary correctly refuses for offline-demo.
    deployment: providerType === 'offline-demo' ? 'OFFLINE' : (current.deployment || 'LEGACY_UNVERIFIED'),
    api_key_ref: current.api_key_ref || 'AQN_MODEL_API_KEY',
    reasoning_effort: current.reasoning_effort || null,
    timeout: Number(current.timeout ?? 30),
    max_retries: Number(current.max_retries ?? 0),
    max_output_tokens: Number(current.max_output_tokens ?? 512),
    max_input_bytes: Number(current.max_input_bytes ?? 64000),
    enabled: current.enabled === true,
  };
}

export function renderSetup(state, {quick = false, quoteContext = {}} = {}) {
  bindDailyDraftInputs(globalThis.document);
  syncConfig6Context(state);
  const setup = state.account_setup || {};
  const config = state.account_configuration || {};
  const assembly = state.account_assembly || {};

  // The stepper reflects the real chain position, not a guess.
  const step = setup.status !== 'INITIALIZED' || !setup.account
    ? 1
    : config.status !== 'CONFIGURED'
      ? 2
      : assembly.status !== 'ASSEMBLED'
        ? 3
        : 4;

  if (quick) {
    const saved = dailySavedChoicesFor(state);
    const providerId = saved.data_binding_id || config.configuration?.data_binding_id;
    const source = state.data_sources?.find?.(item => item?.provider_id === providerId);
    const account = source ? accountSourceQualification(state, source) : null;
    const boundModel = saved.model_name || config.configuration?.model_name;
    const serviceModel = state.model_settings?.quick_model;
    const personal = state.local_sandbox?.enabled === true;
    const sandboxModel = state.local_sandbox?.multi_agent?.default_chat_model?.model;
    const personalSources = personal && Array.isArray(state.data_sources)
      ? state.data_sources.filter(item => item?.provider_id === 'PINGAN_SKILL'
        ? item.credential_configured?.api_key === true
        : item?.enabled === true && ['TRACKED', 'LEGACY_UNTRACKED', 'EXTERNAL_ENV_UNTRACKED'].includes(item.source_revision_status))
      : [];
    const modelSummary = personal
      ? sandboxModel || (state.model_settings?.enabled === true ? serviceModel : null)
      : boundModel;
    const sourceSummary = personal
      ? personalSources.map(item => item.provider_id === 'PINGAN_SKILL'
        ? (item.verified === true ? '平安证券 AI Skill（已配置凭据 · 已验证优先）' : '平安证券 AI Skill（已配置凭据）')
        : dailySourceLabel(state, item.provider_id)).join(' · ')
      : providerId ? dailySourceLabel(state, providerId) : '';
    return `<section class="card">
        <div class="card-h"><div><h2>微信联动</h2>
          <div class="sub">连接个人微信，查询投研结果和接收通知</div></div>
          <a class="btn btn-sm" href="/settings.html#personal-weixin">配置个人微信</a></div>
      </section>
      <section class="card" data-quick-section="market">
        <div class="card-h"><div><h2>行情来源</h2>
          <div class="sub">${sourceSummary ? esc(sourceSummary) : personal ? '尚未配置个人行情来源' : '当前账户尚未绑定日线来源'}</div></div>
          <a class="btn btn-sm" href="/settings.html#data-source-title">编辑行情来源</a></div>
        <p class="field-hint">${personal ? '在行情来源设置中查看连接验证与数据用途。' : `来源配置：${source ? esc(sourceRevisionStatus(source).label) : '待核对'} · 连接验证：见行情来源设置 · ${account ? esc(account.label) : '当前账户撮合资格未确认'}。`}</p>
        ${marketSourceDetails(quoteContext.symbol, quoteContext.interval, quoteContext.provider,
          (quoteContext.controls || '') + '<p class="field-hint">研究、回放和分钟模拟成交以各自的账户或运行回执为准。</p>'
          + '<button type="button" class="btn btn-sm" data-act="nav" data-view="home">打开工作台图表</button>')}
      </section>
      <section class="card" data-quick-section="model">
        <div class="card-h"><div><h2>模型</h2>
          <div class="sub">${modelSummary ? esc(modelSummary) : personal ? '尚未选择沙盒默认模型' : '当前账户尚未绑定模型'}</div></div>
          <a class="btn btn-sm" href="/settings.html#model-config-title">编辑模型服务</a>
          <a class="btn btn-sm" href="/settings.html#aqn-developer-mode">开发者设置</a>
          <a class="btn btn-sm" href="/app/?mode=paper#/sandbox-roles">配置本地沙盒五角色模型</a></div>
        <p class="field-hint">${serviceModel
          ? `服务预设：${esc(serviceModel)} · ${state.model_settings.enabled === true ? '已启用' : state.model_settings.enabled === false ? '未启用' : '启用状态未知'}。`
          : '尚未读取到模型服务预设。'} 连接验证：见模型服务设置。</p>
      </section>
      <section class="card" data-quick-section="paper" data-strict-paper>
        <div class="card-h"><div><h2>模拟运行</h2>
          <div class="sub">${step === 1 ? '尚未创建模拟账户' : assembly.status === 'ASSEMBLED' ? '账户已准备' : '账户尚未准备'}。配置保存后需要单独开始。</div></div>
          <div class="toolbar-inline">
            <a href="/accounts.html">账户管理与切换</a>
            <a class="btn btn-sm" href="/app/?mode=paper#/home" data-quick-sandbox-workbench>沙盒工作台</a>
          </div></div>
        <p class="field-hint">${accountRunReadinessText(state)}。</p>
        ${step >= 3 && state.application?.status !== 'READY' ? runBlockerList(state) : ''}
        ${step === 1 ? initializeCard(state) : `<details class="advanced-config" id="quick-paper-binding">
          <summary>编辑账户绑定及范围</summary>${configureCard(state)}
        </details><div class="toolbar-inline">
          <button class="btn btn-sm" type="button" data-act="nav" data-view="setup">账户准备</button>
          <button class="btn btn-sm" type="button" data-act="nav" data-view="home">返回工作台</button>
        </div>`}
      </section>`;
  }

  const labels = ['创建账户', '核对并保存设置', '准备账户', '启动与运行'];
  const next = [
    '先创建模拟账户，确认仅用于模拟的本金。',
    config6Selected && minuteSetupScope(minuteSetupForState(state))
      ? '核对研究模型和风险，再查看服务端预览。'
      : '确认行情来源和研究模型。可以先保存并进入首页，稍后管理自选和研究范围。',
    '配置已保存。现在可以用同一套设置准备账户，这不会启动计划。',
    '账户已准备。回到工作台查看启动条件和当前运行状态。',
  ];
  const progress = initialPreparation?.key && config.configuration?.command_key === initialPreparation.key
    ? initialPreparation : null;
  if (progress && !progress.failed && step >= 3) next[step - 1] = progress.message;
  const preparationCard = progress && !progress.failed
    ? `<p role="status">${esc(progress.message)}</p>` : assembleCard(state);
  const cards = [initializeCard(state), configureCard(state), preparationCard,
    step === 4 ? completeCard(state) : ''];
  const otherCards = cards.filter((card, index) => card && index !== step - 1);

  return `
    <section class="card" data-setup-step="${step}">
      ${progress?.failed ? `<p role="alert">${esc(progress.message)} <small>${esc(reasonText(progress.code))}</small></p>` : ''}
    <div class="card-h"><div><span class="eyebrow">真实数据模拟盘 · 设置向导</span><h2>账户与资源</h2>
      <div class="sub">${next[step - 1]}</div></div></div>
      <div class="stepper">${labels.map((label, index) => {
        const i = index + 1;
        const cls = i < step ? 'completed' : i === step ? 'active' : '';
        return `<div class="stepper-step ${cls}"${i === step ? ' aria-current="step"' : ''}><div class="stepper-label">${esc(label)}</div></div>`;
      }).join('')}</div>
      ${budgetFailureNotice(state)}
    </section>

    ${cards[step - 1]}
    ${otherCards.length ? `<details class="card setup-diagnostics" id="setup-other-steps"><summary>查看其他设置步骤</summary>
      <div class="setup-diagnostics-body">${otherCards.join('')}</div></details>` : ''}

    <details class="card setup-diagnostics">
      <summary>诊断、资源与来源</summary>
      <div class="setup-diagnostics-body">
        <p class="field-hint">当前模型、数据与受控测试用量：${esc(budgetUsageForState(state))}</p>
        <div class="card-h"><div><span class="eyebrow">就绪清单</span><h2>运行资源</h2>
        <div class="sub">这些都就绪之前，一键启动会报告缺口，不会恢复新增。</div></div></div>
        ${readinessTiles(state)}
        <div class="card-h setup-gap-heading"><div><span class="eyebrow">资源缺口</span><h2>仍缺什么</h2></div></div>
        ${resourceGaps(state)}
      </div>
    </details>
  `;
}

// ---------------------------------------------------------------------------
// Write actions remain delegated through wiring.js. The setup view listens
// only to local draft field edits, which have no backend authority.
// ---------------------------------------------------------------------------

// The risk envelope is shared by the CONFIG/6 and daily choice readers: the
// same numeric bounds apply, while CONFIG/7 names its per-board trade units.
function riskChoicesError(choices, {boardTradeUnits = false} = {}) {
  if (typeof choices.max_cash_fraction !== 'string'
    || !/^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(choices.max_cash_fraction)
    || !Number.isFinite(Number(choices.max_cash_fraction))
    || Number(choices.max_cash_fraction) <= 0 || Number(choices.max_cash_fraction) > 1) {
    return '每笔订单现金上限必须大于 0 且不超过初始本金。';
  }
  if (!Number.isSafeInteger(choices.max_position_lots)
    || choices.max_position_lots < 1 || choices.max_position_lots > 1_000_000) {
    return boardTradeUnits
      ? '单标的持仓上限必须是 1 至 1,000,000 个板块交易单位的整数；具体股数按该板块规则换算。'
      : '单标的持仓上限必须是 1 至 1,000,000 手的整数。';
  }
  if (!isMinimumListingCalendarMonths(choices.minimum_listing_calendar_months)) {
    return '新股最短上市期限必须是 1 至 120 个自然月的整数。';
  }
  return null;
}

function validateConfig6Choices(choices, state) {
  if (!config6Selected || !minuteSetupScope(minuteSetupForState(state))) {
    return '当前账户状态不允许生成分钟配置预览。';
  }
  const settings = state.model_settings || {};
  const savedModel = settings.quick_model || settings.deep_model || '';
  if (!savedModel) return '请先在模型服务设置保存默认模型，再生成账户配置预览。';
  if (choices.model_name !== savedModel) return '模型选择已变化；请先保存模型服务设置，再重新读取账户设置。';
  const riskError = riskChoicesError(choices);
  if (riskError) return riskError;
  if (!Number.isSafeInteger(choices.research_interval_minutes)
    || choices.research_interval_minutes < 5 || choices.research_interval_minutes > 120) {
    return '研究间隔必须是 5 至 120 分钟的整数。';
  }
  if (choices.market_observation_interval_seconds !== 60) {
    return '当前分钟方案的行情观察间隔为 60 秒。';
  }
  if (!['AFTER_WINDOW_PLUS_2_MINUTES', 'WINDOW_EVIDENCE_ONLY'].includes(choices.closeout_choice)) {
    return '请选择有效的模拟委托收尾方式。';
  }
  return null;
}

function config6ResponseCode(error) {
  return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code || null;
}

function setConfig6ResultMessage(result, action) {
  if (result.status === 'NOT_READY') {
    config6Message = {
      kind: 'error',
      title: action === 'derive' ? '当前资源尚未就绪' : '配置尚未保存',
      text: action === 'derive'
        ? '以下来源或能力暂时不能提供有效预览；修复后可重新获取预览。'
        : '账户配置未保存。可在预览有效期内重新确认；系统会按同一候选重试。',
      blockers: result.blockers,
    };
    return;
  }
  config6Message = {
    kind: 'error',
    title: action === 'derive' ? '无法生成预览' : '无法确认配置',
    text: config6MessageText(result.code, '请求未完成，请查看诊断信息后重试。'),
  };
}

async function deriveConfig6FromForm(root) {
  const state = getState() || {};
  const generation = syncConfig6Context(state);
  const choices = readConfig6ChoicesFromForm(root);
  const invalid = validateConfig6Choices(choices, state);
  if (invalid) {
    config6DraftChoices = {...choices};
    config6Message = {kind: 'error', title: '请检查设置', text: invalid};
    await refresh();
    return null;
  }

  const choicesIdentity = JSON.stringify(choices);
  if (config6DeriveChoicesIdentity && config6DeriveChoicesIdentity !== choicesIdentity) {
    releaseConfig6DeriveKey();
  }
  config6DeriveChoicesIdentity = choicesIdentity;
  config6DraftChoices = {...choices};
  const commandKey = currentInMemoryCommandKey(CONFIG6_DERIVE_INTENT);
  const account = state.account_setup.account;

  try {
    const result = await deriveConfig6Preview(choices, commandKey);
    if (!config6RequestIsCurrent(generation)) return null;
    if (result.status === 'PREVIEW_AVAILABLE') {
      config6Preview = {
        derivationRef: result.derivation_ref,
        expiresInSeconds: result.expires_in_seconds,
        summary: result.summary,
        choices: {...choices},
        commandKey,
        accountId: account.account_id,
        initialCash: account.initial_cash,
      };
      config6Message = null;
    } else {
      releaseConfig6DeriveKey();
      setConfig6ResultMessage(result, 'derive');
    }
  } catch (error) {
    if (!config6RequestIsCurrent(generation)) return null;
    const code = config6ResponseCode(error);
    if ([
      'CONFIG6_DERIVATION_RESULT_INVALID', 'CONFIG6_PREVIEW_CHOICES_MISMATCH',
      'ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID', 'ACCOUNT_CONFIG_ALREADY_BOUND',
      'ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT', 'ACCOUNT_CONFIG_DERIVATION_CAPACITY',
    ].includes(code)) {
      releaseConfig6DeriveKey();
    }
    config6Message = {
      kind: 'error',
      title: '预览请求未完成',
      text: code
        ? config6MessageText(code, '预览请求未完成。')
        : '服务器未确认预览结果；可在不更改设置的情况下重试。',
    };
  }
  await refresh();
  return config6Preview;
}

async function editConfig6Choices() {
  clearConfig6Preview({preserveChoices: true});
  config6Message = {kind: 'info', title: '预览已清除', text: '调整设置后请重新生成预览，再单独确认保存。'};
  await refresh();
}

const CONFIG6_INVALIDATE_CODES = new Set([
  'ACCOUNT_CONFIG_ALREADY_BOUND',
  'ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID',
  'ACCOUNT_CONFIG_CONFIGURE_COMMAND_KEY_CONFLICT',
  'ACCOUNT_CONFIG_DERIVATION_REF_INVALID',
  'ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED',
  'ACCOUNT_CONFIG_DERIVATION_REF_USED',
  'ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION',
  'CONFIG6_CONFIGURE_RESULT_INVALID',
]);

async function confirmConfig6FromPreview() {
  const state = getState() || {};
  const preview = config6PreviewForState(state);
  if (!preview || !minuteSetupScope(minuteSetupForState(state))) {
    config6Message = {
      kind: 'error', title: '预览不可确认',
      text: '账户状态或预览已变化；请刷新账户状态并重新生成预览。',
    };
    await refresh();
    return null;
  }

  const commandKey = currentInMemoryCommandKey(CONFIG6_CONFIGURE_INTENT);
  const generation = config6Generation;
  preview.configureCommandKey = commandKey;
  try {
    const result = await confirmConfig6Preview(preview.derivationRef, commandKey);
    if (generation !== syncConfig6Context(getState())) return null;
    if (result.status === 'CONFIGURED') {
      clearConfig6Preview();
      config6Message = null;
      return mutate(() => Promise.resolve(result), '账户配置保存');
    }
    if (result.status === 'NOT_READY') {
      completeInMemoryCommandKey(CONFIG6_CONFIGURE_INTENT, commandKey);
      preview.configureCommandKey = null;
      setConfig6ResultMessage(result, 'configure');
      await refresh();
      return result;
    }
    const code = result.code;
    clearConfig6Preview({preserveChoices: true});
    setConfig6ResultMessage(result, 'configure');
    await refresh();
    return {status: 'REJECTED', code};
  } catch (error) {
    if (generation !== syncConfig6Context(getState())) return null;
    const code = config6ResponseCode(error);
    if (CONFIG6_INVALIDATE_CODES.has(code)) clearConfig6Preview({preserveChoices: true});
    config6Message = {
      kind: 'error',
      title: '配置确认未完成',
      text: code
        ? config6MessageText(code, '配置确认未完成。')
        : '服务器未确认保存结果；请使用同一预览重试，或先刷新账户状态。',
    };
    await refresh();
    return null;
  }
}

// ---------------------------------------------------------------------------
// Daily (CONFIG/7) configuration flow.  A person picks the free daily source,
// the saved model and the existing risk bounds; the server derives the full
// configuration for the approved daily workflow (complete-D research -> next
// trade-day opening-price approximation, original fees/holdings/reserves/T+1/
// risk/persistence retained, one run per trading day at 16:00 for a new
// config).  The browser never computes price, cash or risk and never claims
// READY from a click: derivation only produces a reviewable receipt, and the
// explicit confirmation below is what writes it through configure_account.
// ---------------------------------------------------------------------------
const DAILY_ACCOUNT_CONFIG_SCHEMA = 'AQN-PAPER-ACCOUNT-CONFIG/7';
const DAILY_MODEL_SOURCE_SAVED_QUICK = 'SAVED_QUICK';
const DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN = 'PINNED_LOCAL_QWEN';
const DAILY_PINNED_LOCAL_QWEN_MODEL_NAME = 'aqn-qwen3-4b-pinned-candidate';

// The free daily sources a person may pick, paired with the connection shape
// the Paper runtime pins for each explicit binding.
const DAILY_DATA_BINDING_MODES = {EFINANCE: 'http', AKSHARE: 'sdk'};
const DAILY_MARKET_ROOT_STRATEGY = 'market-paper@1';
const DAILY_DEFAULT_ROOT_STRATEGY = 'paper-default@1';

function accountRootStrategyLabel(version) {
  if (version === DAILY_MARKET_ROOT_STRATEGY) return '行情策略';
  if (version === DAILY_DEFAULT_ROOT_STRATEGY) return '公告策略';
  return version || '尚未核验';
}

function pendingInitialSetupStrategy(state, preferences) {
  const draft = preferences?.pending_initial_setup;
  const accountId = state?.account_setup?.account?.account_id;
  if (preferences?.initial_scope_skipped !== true || !accountId || draft?.account_id !== accountId
      || state.account_setup.status !== 'INITIALIZED' || state.account_configuration?.status !== 'UNCONFIGURED') return;
  if (draft.strategy_version === DAILY_MARKET_ROOT_STRATEGY || draft.strategy_version === DAILY_DEFAULT_ROOT_STRATEGY) {
    return draft.strategy_version;
  }
}

const DAILY_DRAFT_CONTROLS = Object.freeze({
  'config-data-binding-id': 'data_binding_id',
  'config-model-source': 'model_source',
  'config-risk-cash-fraction': 'max_cash_fraction',
  'config-risk-position-lots': 'max_position_lots',
  'config-minimum-listing-calendar-months': 'minimum_listing_calendar_months',
});

// Keep the saved quick model identity server-owned. Only an existing CONFIG/7
// pinned-model binding can use its legacy resource path for recovery.
export function readDailySetupChoices(root = globalThis.document, state = getState() || {}) {
  const choices = readDailyAccountConfigurationForm(root);
  if (state.account_configuration?.status === 'UNCONFIGURED'
      && root.querySelector('#config-root-strategy')?.value === DAILY_MARKET_ROOT_STRATEGY) {
    choices.strategy_version = DAILY_MARKET_ROOT_STRATEGY;
  }
  const selectedPool = (root.querySelector('#config-symbol-scope')?.value ?? '').trim().toUpperCase();
  if (selectedPool !== 'ALL_MARKET') {
    delete choices.universe_mode;
    delete choices.research_mode;
    choices.symbols = selectedPool.toUpperCase().split(/[,，\s]+/).filter(Boolean);
  }
  const modelSource = readDailyModelSource(root);
  if (modelSource === DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN) {
    choices.model_name = DAILY_PINNED_LOCAL_QWEN_MODEL_NAME;
    const legacy = dailySavedChoicesFor(state);
    if (!dailyUsesSavedPinnedModel(legacy)) throw new Error('ACCOUNT_CONFIG_DAILY_MODEL_SOURCE_INVALID');
    const resourceDir = legacy.local_model_resource_dir;
    if (typeof resourceDir === 'string' && resourceDir.trim()) choices.local_model_resource_dir = resourceDir;
    else delete choices.local_model_resource_dir;
    return choices;
  }
  if (modelSource !== DAILY_MODEL_SOURCE_SAVED_QUICK) {
    throw new Error('ACCOUNT_CONFIG_DAILY_MODEL_SOURCE_INVALID');
  }
  choices.model_name = state.model_settings?.quick_model || '';
  delete choices.local_model_resource_dir;
  return choices;
}

function readDailyModelSource(root) {
  const modelSource = root?.querySelector('#config-model-source')?.value?.trim()
    || DAILY_MODEL_SOURCE_SAVED_QUICK;
  if (![DAILY_MODEL_SOURCE_SAVED_QUICK, DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN].includes(modelSource)) {
    throw new Error('ACCOUNT_CONFIG_DAILY_MODEL_SOURCE_INVALID');
  }
  return modelSource;
}

function syncDailyModelSourceFields(section, state) {
  const modelSource = readDailyModelSource(section);
  const localSelected = modelSource === DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN;
  const modelName = section.querySelector('#config-model-name');
  if (modelName) {
    modelName.value = localSelected
      ? DAILY_PINNED_LOCAL_QWEN_MODEL_NAME
      : (state?.model_settings?.quick_model || '');
  }
}

const DAILY_RISK_DEFAULTS = Object.freeze({
  max_cash_fraction: '0.20',
  max_position_lots: 1,
  get minimum_listing_calendar_months() { return MINIMUM_LISTING_CALENDAR_MONTHS_DEFAULT; },
});
const dailyDraftDocuments = new WeakSet();

const DAILY_CONFIGURE_INTENT = 'daily-configure-prepare';
let initialPreparation = null;

export function isInitialPreparationPending(state) {
  const config = state?.account_configuration?.configuration;
  return initialPreparation?.pending === true && Boolean(config)
    && config.command_key === initialPreparation.key && config.digest === initialPreparation.digest
    && !state.runtime && !state.scheduler;
}

// The saved command identifies the confirmed onboarding flow across processes.
// Existing accounts and explicit activation receipts retain their original controls.
export async function continueInitialPreparation(state) {
  const config = state?.account_configuration?.configuration;
  const key = config?.command_key;
  if (config?.schema !== 'AQN-PAPER-ACCOUNT-CONFIG/7'
      || !key?.startsWith('terminal:' + DAILY_CONFIGURE_INTENT + ':')
      || state.account_configuration.status !== 'CONFIGURED'
      || state.account_setup?.account?.account_id !== config.account_id
      || state.validation || state.stage === 'PROFILE_RESTORE_COMPLETED_STOPPED'
      || state.scheduler?.activation_recorded || initialPreparation?.key === key
      || !['ASSEMBLED', 'NOT_ASSEMBLED'].includes(state.account_assembly?.status)
      || state.runtime || state.scheduler) return;
  const progress = initialPreparation = {key, digest: config.digest, pending: true, message:'配置已保存，正在准备账户并检查运行条件…'};
  try {
    if (state.account_assembly.status === 'NOT_ASSEMBLED') {
      if (!canAssembleAccount(state)) throw new Error('ACCOUNT_ASSEMBLY_NOT_READY');
      await assembleAccount(key + ':assemble');
      const current = await refresh({afterMutation:true});
      if (current?.account_configuration?.configuration?.digest !== config.digest
          || current.account_assembly?.status !== 'ASSEMBLED' || current.runtime || current.scheduler) return;
    }
    const result = await preparePaperApplication(key + ':prepare');
    progress.message = result.status === 'PREPARED' ? '准备完成。'
      : '配置已保存，部分运行条件仍未满足。请核对下方启动条件。';
  } catch (error) {
    progress.message = '配置已保存。自动准备未完成，请核对账户准备状态后重试。';
    progress.failed = true;
    progress.code = error.body?.error || error.message;
  } finally {
    progress.pending = false;
  }
  const current = await refresh({afterMutation:true});
  if (!progress.failed && current?.account_configuration?.configuration?.digest === config.digest
      && current.application?.status === 'READY'
      && window.location.hash === '#/setup') window.location.hash = '#/home';
}
let dailyPreview = null;
let dailyDraftChoices = null;
let dailyDraftRevision = 0;
let dailyDeriveSequence = 0;
let dailyDerivePending = false;
let dailyDeriveFeedback = '';
let dailyMessage = null;
let dailyContext = null;
let dailyGeneration = 0;
let dailyDataSourceSettingsPanel = null;
let dailyDataSourceSettingsSequence = 0;

// New accounts default to daily derivation. The explicit minute choice uses
// the separate CONFIG/6 handlers before the daily form is rendered.
function usesDailyDerivation(config) {
  return config?.status === 'UNCONFIGURED'
    || (config?.status === 'STALE_DIGEST_REQUIRES_RECONFIGURE'
      && (config?.configuration?.schema === DAILY_ACCOUNT_CONFIG_SCHEMA
        || config?.saved_model_selection?.schema === DAILY_ACCOUNT_CONFIG_SCHEMA));
}

function dailyUsesSavedPinnedModel(configuration) {
  return configuration?.model_provider_id === 'llama-cpp'
    && configuration.model_name === DAILY_PINNED_LOCAL_QWEN_MODEL_NAME;
}

function dailySavedChoicesFor(state) {
  const accountConfiguration = state?.account_configuration || {};
  if (accountConfiguration.configuration?.schema === DAILY_ACCOUNT_CONFIG_SCHEMA) {
    return accountConfiguration.configuration;
  }
  if (accountConfiguration.saved_model_selection?.schema === DAILY_ACCOUNT_CONFIG_SCHEMA) {
    return accountConfiguration.saved_model_selection;
  }
  return {};
}

// Free daily sources with the connection shape the Paper runtime pins for each
// explicit binding.  Only what the profile really saved is offered; source and
// model qualification stay with the server.
const DAILY_EFINANCE_EXCLUDED = 'EFinance 的个人本地研究模式不支持用于正式日线配置。仍可在行情设置中使用 EFinance 看盘，请手动选择 AKShare 后重新生成预览。';

function dailySourceExcluded(source) {
  return source?.provider_id === 'EFINANCE' && source.research_policy_mode === 'PERSONAL_LOCAL_RESEARCH';
}

function dailySourceOptions(state) {
  const sources = Array.isArray(state?.data_sources) ? state.data_sources : [];
  return sources.filter((source) => source
    && typeof source.provider_id === 'string'
    && Object.hasOwn(DAILY_DATA_BINDING_MODES, source.provider_id)
    && (source.source_revision_status === 'TRACKED' || source.source_revision_status === 'UNSAVED'
      && source.adapter_status === 'RESEARCH_ADAPTER_READY'
      && source.capabilities?.includes('daily_ohlcv_raw'))
    && !source.configuration_error
    && source.connection_mode === DAILY_DATA_BINDING_MODES[source.provider_id]
    && source.auth_mode === 'none');
}

function dailyUsesAutomaticAkshare(state, source) {
  return state?.account_configuration?.status === 'UNCONFIGURED'
    && source?.provider_id === 'AKSHARE' && source.source_revision_status === 'UNSAVED';
}

let wizardSourceSavePending = false;
let wizardSourceFeedback = null;
function syncWizardDailySourceButton(section, state) {
  const button = section.querySelector('[data-save-wizard-daily-source]');
  if (!button) return;
  const selected = section.querySelector('#config-data-binding-id')?.value;
  const label = section.querySelector('[data-daily-source-label]');
  if (label) label.textContent = selected ? dailySourceLabel(state, selected) : '选择来源';
  const source = dailySourceOptions(state).find(row => row.provider_id === selected);
  button.hidden = source?.source_revision_status !== 'UNSAVED' || dailySourceExcluded(source)
    || dailyUsesAutomaticAkshare(state, source);
  button.disabled = wizardSourceSavePending || !canConfigureAccount(state);
}

async function saveWizardDailySource(button) {
  const section = button.closest('[data-daily-stage="choices"]');
  if (wizardSourceSavePending || dailyDerivePending || emptyScopeSavePending || !currentDailyDraftForm(section, getState())) return;
  const provider = section.querySelector('#config-data-binding-id')?.value;
  if (!dailySourceOptions(getState()).some(source => source.provider_id === provider
    && source.source_revision_status === 'UNSAVED' && !dailySourceExcluded(source))) return;
  const accountId = getState()?.account_setup?.account?.account_id;
  if (!accountId) return;
  rememberDailyDraft(section);
  wizardSourceSavePending = true;
  button.disabled = true;
  const intent = 'daily-setup-source-' + provider;
  try {
    const current = await refresh({afterMutation:true});
    if (!canConfigureAccount(current) || !usesDailyDerivation(current.account_configuration)
        || current.account_setup?.account?.account_id !== accountId) return;
    const source = dailySourceOptions(current).find(row => row.provider_id === provider);
    if (!source) throw new Error('DATA_SOURCE_NOT_FOUND');
    if (dailySourceExcluded(source)) throw new Error('CONFIGURED_DAILY_PAPER_UPSTREAM_EXCLUDED');
    if (source.source_revision_status === 'UNSAVED') {
      await saveDataSource({provider_id:provider}, currentInMemoryCommandKey(intent));
      const checked = await refresh({afterMutation:true});
      if (!dailySourceOptions(checked).some(row => row.provider_id === provider
          && row.source_revision_status === 'TRACKED')) throw new Error('DATA_SOURCE_SAVE_NOT_CONFIRMED');
    }
    completeInMemoryCommandKey(intent);
    if (getState()?.account_setup?.account?.account_id !== accountId) return;
    wizardSourceFeedback = {accountId, provider};
  } catch (error) {
    const code = error?.code || error?.message || 'DATA_SOURCE_SAVE_FAILED';
    if (getState()?.account_setup?.account?.account_id === accountId) {
      dailyMessage = {kind:'error', title:'行情来源未确认保存', text:reasonText(code)};
    }
  } finally {
    wizardSourceSavePending = false;
    await refresh().catch(() => {});
    if (section.isConnected) syncWizardDailySourceButton(section, getState());
    const doc = section.ownerDocument;
    if (wizardSourceFeedback?.accountId === accountId && wizardSourceFeedback.provider === provider
        && (!doc?.activeElement || doc.activeElement === doc.body || doc.activeElement === button)) {
      doc?.querySelector('[data-wizard-source-saved]')?.focus();
    }
  }
}

function accountSourceQualification(state, source) {
  const accountId = state?.account_setup?.account?.account_id;
  const accountConfiguration = state?.account_configuration || {};
  const configuration = accountConfiguration.configuration;
  const report = state?.application?.runtime_qualification;
  const exactBinding = accountConfiguration.status === 'CONFIGURED'
    && configuration?.schema === DAILY_ACCOUNT_CONFIG_SCHEMA
    && configuration?.data_binding_id === source?.provider_id
    && typeof accountConfiguration.digest === 'string'
    && accountConfiguration.digest.length > 0
    && typeof accountId === 'string'
    && report?.schema === 'AQN-PAPER-RUNTIME-QUALIFICATION/1'
    && report.account_id === accountId
    && report.configuration_digest === accountConfiguration.digest;
  if (!exactBinding || !['QUALIFIED', 'READY_FOR_PUBLICATION', 'NOT_READY', 'REVOKED'].includes(report?.state)) {
    return { label: '当前账户资格：未知', variant: 'warning' };
  }
  if (report.state === 'QUALIFIED'
      && source?.paper_data_eligible !== false
      && source?.paper_eligibility !== 'NOT_QUALIFIED') {
    return { label: '当前账户已获资格', variant: 'positive' };
  }
  if (report.state === 'QUALIFIED') {
    return { label: '当前账户资格资料不一致，状态未知', variant: 'warning' };
  }
  return { label: `当前账户尚未获资格（${report.state}）`, variant: 'warning' };
}

function sourceRevisionStatus(source) {
  switch (source?.source_revision_status) {
    case 'TRACKED': return { label: '已保存', variant: 'neutral' };
    case 'UNSAVED': return { label: '未配置', variant: 'warning' };
    case 'STORAGE_INVALID': return { label: '设置存储无效', variant: 'warning' };
    case 'LEGACY_UNTRACKED':
    case 'EXTERNAL_ENV_UNTRACKED': return { label: '已保存但未追踪', variant: 'warning' };
    default: return { label: '保存状态未知', variant: 'warning' };
  }
}

function dailySourceUseHint(source) {
  if (source?.authority !== 'RESEARCH_INPUT_ONLY' ||
      !(source.paper_eligibility === 'NOT_QUALIFIED' || source.paper_data_eligible === false)) return '';
  return `<p>${esc(source.provider_id)} 仅供研究观察。模拟撮合需要单独的来源资格，保存配置或测试连通都不会取得这项资格。</p>`;
}

function dailySourceQualification(state, selectedProviderId = '', returnTarget = 'config-data-binding-id') {
  const sources = (Array.isArray(state?.data_sources) ? state.data_sources : [])
    .filter((source) => source && Object.hasOwn(DAILY_DATA_BINDING_MODES, source.provider_id));
  const settingsLink = `<a href="/settings.html#data-source-title" data-daily-settings-link
    data-draft-focus-target="${esc(returnTarget)}" data-draft-focus-unscoped="true">打开数据来源设置</a>`;
  if (!sources.length) {
    return `<div id="setup-source-status" tabindex="-1" class="field-hint setup-source-status" data-source-qualification role="status">
      <strong>数据来源状态</strong><p>当前工作台没有提供可核对的来源目录；配置、连通和 Paper 资格均未知。</p>
      <p>${settingsLink}</p>
    </div>`;
  }
  const rows = sources.map((source) => {
    const revision = sourceRevisionStatus(source);
    const paper = source.paper_data_eligible === true
      ? { label: '来源目录允许 Paper 核验', variant: 'neutral' }
      : source.paper_data_eligible === false || source.paper_eligibility === 'NOT_QUALIFIED'
        ? { label: '来源无 Paper 资格', variant: 'warning' }
        : { label: '来源 Paper 资格未知', variant: 'warning' };
    const account = accountSourceQualification(state, source);
    const selected = selectedProviderId === source.provider_id;
    return `<div class="setup-source-status-row" data-source-id="${esc(source.provider_id)}">
      <strong>${esc(dailySourceLabel(state, source.provider_id))}${selected ? ' · 当前选择' : ''}</strong>
      ${pill(revision.label, revision.variant)}
      <span>连接状态：未知（当前工作台没有持久连接测试回执）</span>
      ${pill(paper.label, paper.variant)}
      ${pill(account.label, account.variant)}
      ${selected ? dailySourceUseHint(source) : ''}
    </div>`;
  }).join('');
  return `<div id="setup-source-status" tabindex="-1" class="field-hint setup-source-status" data-source-qualification role="status" aria-label="数据来源状态">
    <strong>数据来源状态</strong>
    <p>保存、连接和 Paper 资格是独立状态。这里只显示当前工作台请求返回的目录与账户资格；连接测试结果未持久化，不会推断为已连通。</p>
    ${rows}
    <p>${settingsLink}<span>（同窗打开；返回后草稿保留）</span></p>
  </div>`;
}

function dailySourceLabel(state, providerId) {
  const source = (Array.isArray(state?.data_sources) ? state.data_sources : [])
    .find((item) => item?.provider_id === providerId);
  return source?.display_name ? `${providerId} · ${source.display_name}` : String(providerId || '—');
}

// Draft and preview are tab-memory only. No credential, issued configuration
// or other server evidence is included in the editable draft.
function dailyContextFor(state) {
  const shared = config6ContextFor(state);
  const config = state?.account_configuration;
  return {
    account: shared.account,
    model: shared.model,
    authority: JSON.stringify([
      state?.stage, state?.account_setup?.status, config?.status,
      config?.configuration?.schema, config?.configuration?.digest, config?.reason,
      config?.saved_model_selection,
      state?.account_assembly?.status,
    ]),
    sources: JSON.stringify(dailySourceOptions(state).map((source) => [
      source.provider_id, source.connection_mode, source.auth_mode,
      source.configuration_error || '', source.source_revision_status, source.source_revision, source.research_policy_mode,
    ])),
  };
}

function clearDailyPreview({preserveChoices = false} = {}) {
  dailyPreview = null;
  completeInMemoryCommandKey(DAILY_CONFIGURE_INTENT);
  if (!preserveChoices && dailyDraftChoices) {
    dailyDraftChoices = null;
    dailyDraftRevision += 1;
  }
}

function syncDailyContext(state) {
  const next = dailyContextFor(state);
  if (!dailyContext || dailyContext.account !== next.account
      || dailyContext.authority !== next.authority || dailyContext.model !== next.model
      || dailyContext.sources !== next.sources) {
    const sameDraftAuthority = dailyContext?.account === next.account
      && dailyContext.authority === next.authority;
    const hadPreview = Boolean(dailyPreview);
    clearDailyPreview({preserveChoices: sameDraftAuthority});
    dailyMessage = sameDraftAuthority && hadPreview
      ? {kind: 'info', title: '预览已失效', text: '已保存的模型或数据来源设置发生变化，请核对当前设置并重新生成预览。'}
      : null;
    dailyContext = next;
    dailyGeneration += 1;
  }
  return dailyGeneration;
}

function dailyDraftScope() {
  return `daily-setup-${dailyGeneration}`;
}

function rememberDailyDraft(root) {
  const next = {};
  for (const [id, key] of Object.entries(DAILY_DRAFT_CONTROLS)) {
    const value = root.querySelector(`#${id}`)?.value;
    if (typeof value !== 'string') return;
    next[key] = value;
  }
  next.symbol_scope = root.querySelector('#config-symbol-scope')?.value;
  next.strategy_version = root.querySelector('#config-root-strategy')?.value ?? '';
  const skip = root.querySelector('[data-daily-action="save-empty-scope"]');
  if (skip) {
    const empty = !next.symbol_scope?.trim();
    skip.classList.toggle('btn-primary', empty);
    root.querySelector('[data-daily-action="derive"]')?.classList.toggle('btn-primary', !empty);
  }
  if (JSON.stringify(next) === JSON.stringify(dailyDraftChoices)) return;
  dailyDraftChoices = next;
  dailyDraftRevision += 1;
}

function currentDailyDraftForm(section, state) {
  syncDailyContext(state);
  return Boolean(section) && canConfigureAccount(state) && usesDailyDerivation(state?.account_configuration)
    && section.getAttribute('data-draft-scope') === dailyDraftScope();
}

function bindDailyDraftInputs(doc) {
  if (!doc?.addEventListener || dailyDraftDocuments.has(doc)) return;
  dailyDraftDocuments.add(doc);
  function capture(event) {
    const field = event.target;
    if (field?.id !== 'config-symbol-scope' && field?.id !== 'config-root-strategy'
        && !Object.hasOwn(DAILY_DRAFT_CONTROLS, field?.id)) return;
    const section = field.closest?.('[data-daily-stage="choices"]');
    if (field.id === 'config-model-source' && section) {
      syncDailyModelSourceFields(section, getState() || {});
    }
    if (currentDailyDraftForm(section, getState())) {
      rememberDailyDraft(section);
      if (field.id === 'config-data-binding-id') syncWizardDailySourceButton(section, getState());
    }
  }
  doc.addEventListener('input', capture);
  doc.addEventListener('change', capture);
  doc.addEventListener('click', (event) => {
    const sourceSave = event.target?.closest?.('[data-save-wizard-daily-source]');
    if (sourceSave) {
      void saveWizardDailySource(sourceSave);
      return;
    }
    const usePool = event.target?.closest?.('[data-use-pending-candidate-pool]');
    if (!usePool) {
      void openDailyDataSourceSettings(event, doc);
      return;
    }
    const section = usePool.closest('[data-daily-stage="choices"]');
    const field = section?.querySelector('#config-symbol-scope');
    if (!field || !currentDailyDraftForm(section, getState())) return;
    field.value = usePool.dataset.usePendingCandidatePool;
    rememberDailyDraft(section);
    field.focus();
  });
  doc.defaultView?.addEventListener('popstate', (event) => {
    const panel = dailyDataSourceSettingsPanel;
    if (!panel || panel.document !== doc || !panel.historyToken) return;
    const nextToken = event.state?.aqnSetupDataSourceToken;
    if (nextToken === panel.historyToken) {
      if (!panel.dialog.open) panel.dialog.showModal();
      panel.open = true;
      return;
    }
    if (panel.open) closeDailyDataSourceSettings(panel, doc);
  });
}

function createDailyDataSourceSettingsPanel(doc) {
  const dialog = doc.createElement('dialog');
  dialog.className = 'setup-data-source-dialog';
  dialog.setAttribute('aria-labelledby', 'setup-data-source-dialog-title');
  const header = doc.createElement('div');
  header.className = 'setup-data-source-dialog-header';
  const title = doc.createElement('h2');
  title.id = 'setup-data-source-dialog-title';
  title.textContent = '数据来源设置';
  const returnButton = doc.createElement('button');
  returnButton.type = 'button';
  returnButton.className = 'btn';
  returnButton.textContent = '返回设置向导';
  const status = doc.createElement('p');
  status.className = 'field-hint setup-data-source-dialog-status';
  status.setAttribute('role', 'status');
  status.setAttribute('aria-live', 'polite');
  status.textContent = '尚未读取数据来源设置。';
  const content = doc.createElement('div');
  content.className = 'setup-data-source-dialog-content';
  header.append(title, returnButton);
  dialog.append(header, status, content);
  doc.body.append(dialog);
  const panel = {
    document: doc, dialog, returnButton, status, content,
    module: null, loaded: false, loading: false, open: false, historyToken: null,
  };
  returnButton.addEventListener('click', () => {
    const history = doc.defaultView?.history;
    if (panel.historyToken
        && history?.state?.aqnSetupDataSourceToken === panel.historyToken) {
      history.back();
    } else {
      closeDailyDataSourceSettings(panel, doc);
    }
  });
  dialog.addEventListener('cancel', (event) => {
    event.preventDefault();
    returnButton.click();
  });
  return panel;
}

function closeDailyDataSourceSettings(panel, doc) {
  if (!panel?.open) return;
  panel.open = false;
  if (panel.dialog.open) panel.dialog.close();
  panel.module?.cleanupEmbeddedDataSourceSettings?.();
  void refresh();
}

async function openDailyDataSourceSettings(event, doc) {
  const link = event.target?.closest?.('[data-daily-settings-link]');
  if (!link || !doc.contains(link)) return;
  let destination;
  try {
    destination = new URL(link.href, doc.location.href);
  } catch {
    return;
  }
  if (destination.origin !== doc.location.origin
      || destination.pathname !== '/settings.html'
      || destination.hash !== '#data-source-title') return;
  event.preventDefault();
  const panel = dailyDataSourceSettingsPanel?.document === doc
    ? dailyDataSourceSettingsPanel
    : (dailyDataSourceSettingsPanel = createDailyDataSourceSettingsPanel(doc));
  const token = `setup-data-sources-${++dailyDataSourceSettingsSequence}`;
  panel.historyToken = token;
  panel.open = true;
  doc.defaultView.history.pushState(
    { aqnSetupDataSourceToken: token }, '', destination.href,
  );
  if (!panel.dialog.open) panel.dialog.showModal();
  panel.returnButton.setAttribute('data-draft-focus-target',
    link.getAttribute('data-draft-focus-target') || 'config-data-binding-id');
  panel.returnButton.setAttribute('data-draft-focus-unscoped', 'true');
  panel.status.textContent = '正在读取同源数据来源设置…';
  panel.returnButton.focus();
  if (panel.loaded) {
    panel.status.textContent = '数据来源设置已读取。连接检查仅在你明确点击时执行。';
    void doc.defaultView.aqnRefreshWorkbench?.();
    return;
  }
  if (panel.loading) return;
  panel.loading = true;
  try {
    const response = await doc.defaultView.fetch(destination.href, {
      method: 'GET', credentials: 'same-origin',
    });
    if (!response.ok) throw new Error('DATA_SOURCE_SETTINGS_UNAVAILABLE');
    const html = await response.text();
    // Reopening shares this same-surface load, even if its history token changed.
    const parsed = new DOMParser().parseFromString(html, 'text/html');
    const sourceSection = parsed.querySelector('#data-source-title')?.closest('.data-source-settings');
    if (!sourceSection) throw new Error('DATA_SOURCE_SETTINGS_VIEW_MISSING');
    sourceSection.querySelector('#configured-history-panel')?.remove();
    const editor = sourceSection.querySelector('#data-source-editor');
    if (editor) editor.open = true;
    panel.content.replaceChildren(doc.importNode(sourceSection, true));
    doc.body.dataset.aqnSettingsSurface = 'data-sources';
    const moduleUrl = new URL('../pages/settings.js?surface=setup-data-sources', import.meta.url);
    panel.module = await import(moduleUrl.href);
    panel.loaded = true;
    if (!panel.open) {
      panel.module.cleanupEmbeddedDataSourceSettings?.();
      return;
    }
    panel.status.textContent = '已读取工作台来源目录；连接状态与 Paper 资格分别显示。';
    void doc.defaultView.aqnRefreshWorkbench?.();
  } catch {
    if (panel.open) {
      panel.status.textContent = '数据来源设置未能读取；返回向导后可重新打开，草稿仍保留。';
    }
  } finally {
    panel.loading = false;
  }
}

function stageDailyRiskDefaults(root, trigger) {
  const section = trigger?.closest?.('[data-daily-stage="choices"]');
  if (!section || !root.contains(section) || !currentDailyDraftForm(section, getState())) return null;
  for (const [id, key] of Object.entries(DAILY_DRAFT_CONTROLS)) {
    if (!Object.hasOwn(DAILY_RISK_DEFAULTS, key)) continue;
    const field = section.querySelector(`#${id}`);
    if (field) field.value = String(DAILY_RISK_DEFAULTS[key]);
  }
  rememberDailyDraft(section);
  const status = section.querySelector('[data-daily-draft-status]');
  if (status) status.textContent = '已填入当前草稿，未保存。可继续修改，再单独生成配置预览。';
  return null;
}

function dailyPreviewForState(state) {
  syncDailyContext(state);
  if (!dailyPreview) return null;
  const account = state.account_setup?.account;
  const modelName = state.model_settings?.quick_model || state.model_settings?.deep_model || '';
  const sameAccount = account?.account_id === dailyPreview.accountId
    && account?.initial_cash === dailyPreview.initialCash;
  const modelChanged = dailyPreview.modelSource !== DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN
    && modelName !== dailyPreview.choices.model_name;
  const eligible = usesDailyDerivation(state.account_configuration || {});
  const edited = dailyPreview.revision !== dailyDraftRevision;
  if (edited || state.stage !== 'ACCOUNT_SETUP_NOT_READY'
      || state.account_setup?.status !== 'INITIALIZED'
      || !eligible || !sameAccount || modelChanged) {
    clearDailyPreview({preserveChoices: edited && sameAccount && eligible});
    dailyMessage = eligible && sameAccount
      ? {
          kind: 'info', title: '预览已失效',
          text: edited ? '草稿已变化，请核对当前设置并重新生成预览。' : modelChanged
            ? '已保存的模型服务设置发生变化，请核对当前模型并重新生成预览。'
            : '账户信息发生变化，请刷新账户状态并重新生成预览。',
        }
      : null;
    return null;
  }
  return dailyPreview;
}

const DAILY_SIMULATION_TIMING_TEXT = '交易日 D 收盘后用完整 D 日线研究；最早按下一交易日（D+1）开盘价保守模拟，取得完整 D+1 日线后才确认成交结果。费用、持仓、预留、T+1、风控与持久化仍由原后台处理。';

function dailySetupHelper(disabled) {
  return `<details id="setup-config-helper" class="setup-diagnostics">
    <summary>问配置助手 · 本地说明</summary>
    <div class="setup-diagnostics-body">
      <p class="field-hint">固定解答，不调用研究模型，不检查连接，也不会替你保存设置。</p>
      <details><summary>还没设置模型，能先做什么？</summary><p>可以先选已有的日线来源、填风险草稿。生成正式预览前，需要在模型服务保存默认研究模型；是否真正可用以服务端检查为准。</p></details>
      <details><summary>这三个风险设置是什么意思？</summary><p>现有默认值是每笔不超过初始本金的 20%、每个标的最多持有 1 个板块交易单位、新股上市满 ${MINIMUM_LISTING_CALENDAR_MONTHS_DEFAULT} 个自然月才允许买入或加仓。交易单位按板块换算，这些只是模拟账户的可编辑上限，不是交易建议。</p></details>
      <details><summary>保存设置后会开始研究吗？</summary><p>不会。先生成预览并核对，确认后才写入设置。准备账户与首次启动仍是分开的操作。</p></details>
      <button class="btn btn-sm" type="button" data-act="configure" data-daily-action="preset" ${disabled}>填入默认风险草稿</button>
    </div>
  </details>`;
}

let emptyScopeSavePending = false;
async function saveInitialSetupWithoutScope(root, trigger) {
  const section = root.querySelector('[data-daily-stage="choices"]');
  const state = getState();
  if (emptyScopeSavePending || dailyDerivePending || wizardSourceSavePending || !currentDailyDraftForm(section, state)
      || state.account_configuration?.status !== 'UNCONFIGURED') return;
  const scope = section.querySelector('#config-symbol-scope')?.value?.trim();
  const provider = section.querySelector('#config-data-binding-id')?.value;
  const source = dailySourceOptions(state).find(row => row.provider_id === provider);
  if (provider && (!source || dailySourceExcluded(source))) {
    showDailyDeriveFeedback(root, '所选行情来源已不可用，请展开行情来源并重新选择。', {focus:true});
    return;
  }
  if (scope) {
    dailyMessage = {kind:'info', title:'当前有选股草稿', text:'如需暂不选股，请先清空范围再保存。'};
    await refresh();
    return;
  }
  if (source?.source_revision_status === 'UNSAVED' && !dailyUsesAutomaticAkshare(state, source)) {
    const disclosure = section.querySelector('#daily-setup-market');
    if (disclosure) disclosure.open = true;
    showDailyDeriveFeedback(root, '请先保存所选行情来源，或选择内置 AKShare。', {focus:true});
    return;
  }
  const accountId = state.account_setup.account?.account_id;
  if (!accountId) return;
  const selectedStrategy = section.querySelector('#config-root-strategy')?.value;
  const strategyVersion = selectedStrategy === DAILY_MARKET_ROOT_STRATEGY
    ? DAILY_MARKET_ROOT_STRATEGY : DAILY_DEFAULT_ROOT_STRATEGY;
  const previousStrategy = pendingInitialSetupStrategy(state, window.__AQN_DISPLAY_PREFERENCES);
  const payload = {initial_scope_skipped:true};
  if (strategyVersion === DAILY_MARKET_ROOT_STRATEGY || previousStrategy === DAILY_MARKET_ROOT_STRATEGY) {
    payload.pending_initial_setup = {account_id:accountId, strategy_version:strategyVersion};
  }
  const matchesAccount = (current) => current?.account_setup?.account?.account_id === accountId
    && current.account_configuration?.status === 'UNCONFIGURED';
  const formChanged = (shown) => shown.querySelector('#config-symbol-scope')?.value?.trim()
    || shown.querySelector('#config-data-binding-id')?.value !== provider
    || shown.querySelector('#config-root-strategy')?.value !== selectedStrategy;
  rememberDailyDraft(root);
  emptyScopeSavePending = true;
  if (trigger) trigger.disabled = true;
  showDailyDeriveFeedback(root, '正在保存首次设置…');
  try {
    if (source?.source_revision_status === 'UNSAVED') {
      const current = await refresh({afterMutation:true});
      if (!canConfigureAccount(current) || !matchesAccount(current)) return;
      const binding = dailySourceOptions(current).find(row => row.provider_id === provider);
      if (!binding || dailySourceExcluded(binding)) throw new Error('DATA_SOURCE_NOT_FOUND');
      if (binding.source_revision_status === 'UNSAVED') {
        const intent = 'daily-setup-builtin-akshare';
        await saveDataSource({provider_id:'AKSHARE', research_policy_mode:'PERSONAL_LOCAL_RESEARCH', if_unsaved:true},
          currentInMemoryCommandKey(intent));
        completeInMemoryCommandKey(intent);
      }
      const checked = await refresh({afterMutation:true});
      if (!matchesAccount(checked)) return;
      if (!dailySourceOptions(checked).some(row => row.provider_id === provider
          && row.source_revision_status === 'TRACKED')) throw new Error('DATA_SOURCE_SAVE_NOT_CONFIRMED');
    }
    const shown = root.querySelector('[data-daily-stage="choices"]');
    const beforeSave = getState();
    if (!matchesAccount(beforeSave) || !currentDailyDraftForm(shown, beforeSave)) return;
    if (formChanged(shown)) {
      showDailyDeriveFeedback(root, '草稿已更改。请核对设置后再保存。', {focus:true});
      return;
    }
    const receipt = await post('/api/display-preferences', payload);
    const current = getState();
    if (!matchesAccount(current)) return;
    const confirmedStrategy = pendingInitialSetupStrategy(current, receipt);
    if (receipt?.initial_scope_skipped !== true
        || (payload.pending_initial_setup && confirmedStrategy !== strategyVersion)) {
      throw new Error('DISPLAY_SETUP_SAVE_NOT_CONFIRMED');
    }
    const preferences = {...window.__AQN_DISPLAY_PREFERENCES, ...receipt};
    if (!confirmedStrategy) delete preferences.pending_initial_setup;
    window.__AQN_DISPLAY_PREFERENCES = preferences;
    const currentForm = root.querySelector('[data-daily-stage="choices"]');
    if (currentDailyDraftForm(currentForm, current) && !formChanged(currentForm)) window.location.hash = '#/home';
  } catch (error) {
    if (!matchesAccount(getState())) return;
    dailyMessage = {kind:'error', title:'初始设置未保存', text:reasonText(error?.code || error?.message)};
    await refresh();
  } finally {
    emptyScopeSavePending = false;
    const currentButton = root.querySelector('[data-daily-action="save-empty-scope"]');
    if (currentButton) currentButton.disabled = false;
    if (dailyDeriveFeedback === '正在保存首次设置…') showDailyDeriveFeedback(root, '');
  }
}

function dailyChoicesForm(state, canConfig, notice = '') {
  const settings = state.model_settings || {};
  const savedModel = settings.quick_model || '';
  const saved = dailySavedChoicesFor(state);
  const draft = dailyDraftChoices || {};
  const savedPool = saved.universe_mode === 'ALL_MARKET' ? 'ALL_MARKET' : saved.symbols?.join(',');
  const symbolScope = draft.symbol_scope ?? savedPool ?? '';
  const newConfiguration = state.account_configuration?.status === 'UNCONFIGURED';
  const preferences = globalThis.window?.__AQN_DISPLAY_PREFERENCES;
  const pendingStrategy = pendingInitialSetupStrategy(state, preferences);
  const marketRootSelected = (draft.strategy_version ?? pendingStrategy) === DAILY_MARKET_ROOT_STRATEGY;
  const pendingPool = preferences?.candidate_symbols;
  const pendingScope = Array.isArray(pendingPool) && pendingPool.length
    && pendingPool.every(symbol => typeof symbol === 'string' && /^\d{6}\.(SH|SZ)$/.test(symbol))
    ? pendingPool.join(',') : '';
  const savedPinnedLocal = dailyUsesSavedPinnedModel(saved);
  const modelSource = savedPinnedLocal
    ? (draft.model_source ?? DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN) : DAILY_MODEL_SOURCE_SAVED_QUICK;
  const localModelSelected = modelSource === DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN;
  const selectedModelName = localModelSelected
    ? DAILY_PINNED_LOCAL_QWEN_MODEL_NAME : savedModel;
  const sourceIds = dailySourceOptions(state).map((source) => source.provider_id);
  const eligibleOptions = dailySourceOptions(state).filter(source => !dailySourceExcluded(source));
  const savedSources = eligibleOptions.filter(source => source.source_revision_status === 'TRACKED');
  const defaultSource = savedSources.find(source => source.provider_id === 'AKSHARE')?.provider_id
    || savedSources[0]?.provider_id || eligibleOptions.find(source => source.provider_id === 'AKSHARE')?.provider_id
    || eligibleOptions[0]?.provider_id || '';
  const chosen = draft.data_binding_id ?? saved.data_binding_id ?? defaultSource;
  // An existing binding absent from the catalog stays visible as unselected,
  // never silently replaced by the server's PAPER-DEFAULT-DATA default.
  const dataBinding = sourceIds.includes(chosen) ? chosen : '';
  const cashFraction = draft.max_cash_fraction ?? saved.max_cash_fraction ?? DAILY_RISK_DEFAULTS.max_cash_fraction;
  const positionLots = draft.max_position_lots ?? saved.max_position_lots ?? DAILY_RISK_DEFAULTS.max_position_lots;
  const listingMonths = draft.minimum_listing_calendar_months
    ?? saved.minimum_listing_calendar_months
    ?? DAILY_RISK_DEFAULTS.minimum_listing_calendar_months;
  const disabled = canConfig ? '' : 'disabled';
  const initiallySelectedSource = dailySourceOptions(state).find(source => source.provider_id === dataBinding);
  const needsSourceSave = initiallySelectedSource?.source_revision_status === 'UNSAVED'
    && !dailySourceExcluded(initiallySelectedSource) && !dailyUsesAutomaticAkshare(state, initiallySelectedSource);
  const options = dailySourceOptions(state).map((source) => {
    const label = source.display_name || source.provider_id;
    return `<option value="${esc(source.provider_id)}" ${dataBinding === source.provider_id ? 'selected' : ''} ${dailySourceExcluded(source) ? 'disabled' : ''}>${esc(label + (source.provider_id === 'AKSHARE' ? '（推荐）' : '')
        + (dailySourceExcluded(source) ? ' · 当前模式不可用于正式配置'
          : source.source_revision_status === 'TRACKED' ? ' · 已保存'
            : dailyUsesAutomaticAkshare(state, source) ? ' · 内置免 Key' : ' · 内置免 Key，尚未保存'))}</option>`;
  }).join('');

  return `<section class="card config6-choices" data-daily-stage="choices" data-draft-scope="${dailyDraftScope()}">
    <div class="card-h"><div><span class="eyebrow">步骤 2 / 4</span><h2>研究与风险</h2>
      <div class="sub">每日一次研究：${DAILY_SIMULATION_TIMING_TEXT}</div></div></div>
    ${notice}
    ${messagePanel(dailyMessage)}
    ${minuteSetupChoice(state)}
    <div class="terminal-setup-grid">
      <details class="advanced-config" id="daily-setup-market"><summary>行情来源 · <span data-daily-source-label>${esc(dataBinding ? dailySourceLabel(state, dataBinding) : '选择来源')}</span></summary><div class="field"><label for="config-data-binding-id">行情源</label>
        <select id="config-data-binding-id" class="input">
          <option value="" ${dataBinding ? '' : 'selected'}>请选择免费日线来源</option>${options}
        </select>
        <button type="button" class="btn btn-sm" data-save-wizard-daily-source ${wizardSourceSavePending ? 'disabled' : disabled} ${needsSourceSave ? '' : 'hidden'}>保存所选行情来源</button>
        ${dailySourceOptions(state).some(dailySourceExcluded)
          ? `<p class="field-hint" data-wizard-source-excluded>${esc(DAILY_EFINANCE_EXCLUDED)}</p>` : ''}
        <p class="field-hint">免费历史无需 Key。内置 AKShare 腾讯日线可随此步骤保存。连通性和模拟成交资格以实际核验为准。</p></div>
      ${dailySourceQualification(state, dataBinding)}</details>
      <details class="advanced-config" id="daily-setup-model"><summary>研究模型 · ${esc(selectedModelName || '尚未配置')}</summary>
      <div class="field"><label for="config-model-source">模型来源</label>
        <select id="config-model-source" class="input">
          <option value="${DAILY_MODEL_SOURCE_SAVED_QUICK}" ${modelSource === DAILY_MODEL_SOURCE_SAVED_QUICK ? 'selected' : ''}>使用已保存模型${savedModel ? `：${esc(savedModel)}` : '（尚未设置默认模型）'}</option>
          ${savedPinnedLocal ? `<option value="${DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN}" ${localModelSelected ? 'selected' : ''}>恢复原账户的本地模型绑定</option>` : ''}
        </select>
        <p class="field-hint">首次保存时，账户会绑定此研究模型。若要使用个人本地角色或团队问答，请先选择本机研究服务。普通云端聊天可使用单独的连接。只看盘可暂不配置。</p></div>
      <div class="field"><label for="config-model-name">执行模型</label>
        <input id="config-model-name" class="input" value="${esc(selectedModelName)}" placeholder="尚未保存默认模型" readonly autocomplete="off">
        <div class="field-hint">${localModelSelected
          ? '恢复时使用原账户已保存的资源，仍须通过现有运行时校验。'
          : '模型名称来自已保存的模型服务设置。'} <a href="/settings.html#model-config-title">配置默认研究服务</a> · <a href="/settings.html#named-model-services">配置个人聊天连接</a></div></div></details>
      <div class="field daily-setup-scope"><label for="config-symbol-scope">研究与模拟范围（可稍后设置）</label><input class="input" id="config-symbol-scope" value="${esc(symbolScope)}" placeholder="股票代码，以逗号分隔" ${disabled}>
        <div class="field-hint">留空可先进入首页管理自选。需要启用研究与模拟时，再明确设置证券代码或 ALL_MARKET。</div>
        ${pendingScope ? `<button type="button" class="btn btn-sm" data-use-pending-candidate-pool="${esc(pendingScope)}" ${disabled}>载入待采用股票池</button>
        <p class="field-hint">载入只填写表单。请继续生成预览并确认，账户收到保存回执后才可采用。</p>` : ''}</div>
      <details class="advanced-config" id="daily-setup-risk"><summary>高级设置 · 策略与风险</summary>
      ${newConfiguration ? `<div class="field"><label for="config-root-strategy">账户根策略</label>
        <select id="config-root-strategy" class="input" ${disabled}>
          <option value="" ${marketRootSelected ? '' : 'selected'}>公告策略（默认）</option>
          <option value="${DAILY_MARKET_ROOT_STRATEGY}" ${marketRootSelected ? 'selected' : ''}>行情策略</option>
        </select>
        <p class="field-hint">正式确认时绑定。只看盘可先暂不选股。</p></div>` : ''}
      <div class="field"><label for="config-risk-cash-fraction">每笔订单现金上限</label>
        <div class="input-suffix"><input id="config-risk-cash-fraction" class="input" type="number" min="0.01" max="1" step="0.01" value="${esc(cashFraction)}" autocomplete="off"><span>初始资金的倍数</span></div>
        <div class="field-hint">例如 0.20 表示不超过初始资金的 20%。</div></div>
      <div class="field"><label for="config-risk-position-lots">单标的持仓上限（交易单位）</label>
        <div class="input-suffix"><input id="config-risk-position-lots" class="input" type="number" min="1" max="1000000" step="1" value="${esc(positionLots)}" autocomplete="off"><span>个板块交易单位</span></div>
        <div class="field-hint">每个标的最多持有的板块交易单位数；具体股数按该板块规则换算。</div></div>
      ${renderMinimumListingCalendarMonthsControl({
        id: 'config-minimum-listing-calendar-months', value: listingMonths,
      })}
      </details>
    </div>
    <p class="field-hint">新建日线配置默认每个交易日 16:00 研究一次；已明确保存的旧配置保持原计划。本页不计算价格、资金或风控，也不发放模型或数据授权。</p>
    ${dailySetupHelper(disabled)}
    <p class="field-hint" data-daily-draft-status role="status">${marketRootSelected && pendingStrategy === DAILY_MARKET_ROOT_STRATEGY
      ? '已恢复首次设置中的行情策略。选择研究范围后可生成配置预览。'
      : '未保存的输入只保留在当前页面。'}</p>
    <div class="field-hint">生成预览不会保存账户配置。</div>
    ${wizardSourceFeedback?.accountId === state.account_setup?.account?.account_id
      && wizardSourceFeedback?.provider === dataBinding
      ? `<div class="field-hint" data-wizard-source-saved role="status" tabindex="-1">
        <strong>行情来源已保存</strong>
        <p>已保存 ${esc(dailySourceLabel(state, dataBinding))} 的来源设置。连接与模拟成交资格仍需核验。</p>
        <p>可继续生成配置预览；尚未选股时，也可保存暂不选股并进入首页。</p>
      </div>` : ''}

    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn${symbolScope.trim() || !canConfig || state.account_configuration?.status !== 'UNCONFIGURED' ? ' btn-primary' : ''}" type="button" data-act="configure" data-daily-action="derive" ${dailyDerivePending ? 'disabled aria-busy="true"' : disabled}>生成配置预览</button>
      ${canConfig && state.account_configuration?.status === 'UNCONFIGURED'
        ? `<button class="btn${symbolScope.trim() ? '' : ' btn-primary'}" type="button" data-act="configure" data-daily-action="save-empty-scope" ${emptyScopeSavePending ? 'disabled' : ''}>保存暂不选股，进入首页</button>` : ''}

    </div>
    <p class="field-hint" data-daily-derive-feedback role="status" aria-live="polite" tabindex="-1">${esc(dailyDeriveFeedback)}</p>
    ${canConfig && state.account_configuration?.status === 'UNCONFIGURED'
      ? '<p class="field-hint">暂不选股会保留所选策略、已保存的模型设置和所选行情来源。风险设置需在正式预览时重新核对。</p>' : ''}
    ${canConfig ? '' : '<div class="lock-hint">🔒 当前状态不允许配置账户。</div>'}
  </section>`;
}

function dailyPreviewCard(state, preview, canConfig, notice = '') {
  const configuration = preview.receipt.configuration;
  const provenance = preview.receipt.calendar_provenance || {};
  const schedule = configuration.schedule || {};
  const disabled = canConfig ? '' : 'disabled';
  const runTimes = runTimesText(schedule.run_times);
  const calendarSource = CONFIG6_CALENDAR_SOURCE_LABELS[provenance.source_grade]
    || (provenance.source_grade ? `日历来源状态：${provenance.source_grade}` : '—');
  const publishedCoverage = publishedCoverageText(provenance);
  const executionRange = tradingDaysRangeText(schedule.trading_days) || '未知';
  const cash = typeof configuration.max_cash_fraction === 'string'
    ? `${esc(configuration.max_cash_fraction)} × 初始资金`
    : '—';
  const lots = Number.isSafeInteger(configuration.max_position_lots)
    ? `${num(configuration.max_position_lots)} 个板块交易单位（具体股数按该板块规则换算）`
    : '—';
  const months = Number.isSafeInteger(configuration.minimum_listing_calendar_months)
    ? `${num(configuration.minimum_listing_calendar_months)} 个自然月`
    : '—';
  return `<section class="card config6-preview" data-daily-stage="preview" data-daily-review="${preview.sequence}" data-draft-scope="${dailyDraftScope()}">
    <div class="card-h"><div><span class="eyebrow">步骤 2 / 4 · 配置预览</span><h2>确认账户配置</h2>
      <div class="sub">以下是服务器派生的日线配置摘要。预览尚未保存，继续前请核对。</div></div></div>
    ${notice}
    ${messagePanel(dailyMessage)}
    <dl class="deflist config6-preview-values">
      <dt>账户范围</dt><dd>${configuration.universe_mode === 'ALL_MARKET'
        ? '沪深北 A 股四板 · 分层研究' : esc((configuration.symbols || []).join('、'))} · 每日一次</dd>
      <dt>账户根策略</dt><dd>${esc(accountRootStrategyLabel(configuration.strategy_version))}</dd>
      <dt>日线行情来源</dt><dd>${esc(dailySourceLabel(state, configuration.data_binding_id))}</dd>
      <dt>执行模型</dt><dd>${configuration.model_provider_id === 'llama-cpp'
        && configuration.model_name === DAILY_PINNED_LOCAL_QWEN_MODEL_NAME
        ? '项目固定本地 Qwen3-4B（llama.cpp）'
        : esc(configuration.model_name || '—')}</dd>
      <dt>每笔订单现金上限</dt><dd>${cash}</dd>
      <dt>单标的持仓上限（交易单位）</dt><dd>${lots}</dd>
      <dt>新股最短上市期限</dt><dd>${months}</dd>
      <dt>运行时刻</dt><dd>${esc(runTimes)}</dd>
      <dt>交易日历来源</dt><dd>${esc(calendarSource)}</dd>
      <dt>来源日历覆盖</dt><dd>${esc(publishedCoverage)}</dd>
      <dt>本次执行日历</dt><dd>${esc(executionRange)}</dd>
    </dl>
    <p class="field-hint">来源日历覆盖只说明来源数据范围，不会自动延长已保存的执行日历。</p>
    <p class="field-hint">${DAILY_SIMULATION_TIMING_TEXT}保存不会启动宿主，也不会发出真实委托。</p>
    <div class="toolbar-inline" style="margin-top:12px">
      <button class="btn" type="button" data-act="configure" data-daily-action="edit" data-draft-focus-target="config-symbol-scope" ${disabled}>修改设置并清除预览</button>
      <button class="btn btn-primary" type="button" data-act="configure" data-daily-action="confirm" ${disabled}>确认并保存</button>
    </div>
    ${canConfig ? '' : '<div class="lock-hint">🔒 当前状态不允许确认配置。</div>'}
  </section>`;
}

function dailyConfigureCard(state, canConfig) {
  const notice = staleDigestNoticeFor(state.account_configuration || {});
  const preview = dailyPreviewForState(state);
  return preview
    ? dailyPreviewCard(state, preview, canConfig, notice)
    : dailyChoicesForm(state, canConfig, notice);
}

function validateDailyAccountChoices(choices, state, modelSource) {
  const config = state.account_configuration || {};
  if (!canConfigureAccount(state) || !usesDailyDerivation(config)) {
    return '当前账户状态不允许生成新配置预览。';
  }
  if (choices.universe_mode !== 'ALL_MARKET' && (!choices.symbols?.length
      || choices.symbols.some(symbol => !/^\d{6}\.(SH|SZ|BJ)$/.test(symbol)))) {
    return '请明确填写研究与模拟范围，例如 600519.SH。';
  }
  const source = dailySourceOptions(state).find(source => source.provider_id === choices.data_binding_id);
  if (!source) return '请选择可用的免费日线来源（AKShare 或 EFinance）。';
  if (dailySourceExcluded(source)) return DAILY_EFINANCE_EXCLUDED;
  if (source.source_revision_status !== 'TRACKED' && !dailyUsesAutomaticAkshare(state, source)) return '请先点击「保存所选行情来源」。';
  const settings = state.model_settings || {};
  const savedModel = settings.quick_model || '';
  if (modelSource === DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN) {
    if (choices.model_name !== DAILY_PINNED_LOCAL_QWEN_MODEL_NAME
        || typeof choices.local_model_resource_dir !== 'string'
        || !choices.local_model_resource_dir.trim()) {
      return '原账户本地模型资源无法恢复，请重新选择并保存可用的模型服务。';
    }
  } else {
    if (!savedModel) return '请先在模型服务设置保存默认模型，再生成账户配置预览。';
    if (savedModel === DAILY_PINNED_LOCAL_QWEN_MODEL_NAME) {
      return '已保存模型名称与项目固定本地候选别名冲突；请先在模型服务设置更换该远端模型名称。';
    }
    if (choices.model_name !== savedModel) return '模型选择已变化；请先保存模型服务设置，再重新读取账户设置。';
  }
  return riskChoicesError(choices, {boardTradeUnits: true});
}

function dailyDeriveIsCurrent(root, {generation, revision, sequence, inputs}) {
  const state = getState();
  if (generation !== syncDailyContext(state) || sequence !== dailyDeriveSequence
      || !canConfigureAccount(state) || !usesDailyDerivation(state?.account_configuration)) return false;
  if (revision === dailyDraftRevision
      && inputs === JSON.stringify({
        modelSource: readDailyModelSource(root),
        choices: readDailySetupChoices(root, state || {}),
      })) return true;
  // Reading again catches field changes even if a browser event did not fire.
  // Never publish this receipt over newer inputs or a view the user left.
  rememberDailyDraft(root);
  dailyMessage = {kind: 'info', title: '草稿已变化', text: '请按当前草稿重新生成预览。'};
  const status = root.querySelector('[data-daily-draft-status]');
  if (status) status.textContent = dailyMessage.text;
  return false;
}

function showDailyDeriveFeedback(root, message, {focus = false} = {}) {
  dailyDeriveFeedback = message;
  const feedback = root.querySelector('[data-daily-derive-feedback]');
  if (!feedback) return;
  feedback.textContent = message;
  if (focus) feedback.focus?.();
}

async function deriveDailyFromForm(root, trigger) {
  if (dailyDerivePending || emptyScopeSavePending || wizardSourceSavePending) return null;
  const state = getState() || {};
  syncDailyContext(state);
  const painted = root.querySelector('[data-daily-stage="choices"]');
  // Store refresh can change the account before the terminal replaces its DOM.
  if (painted && !currentDailyDraftForm(painted, state)) return null;
  const modelSource = readDailyModelSource(root);
  const choices = readDailySetupChoices(root, state);
  clearDailyPreview({preserveChoices: true});
  rememberDailyDraft(root);
  const invalid = validateDailyAccountChoices(choices, state, modelSource);
  if (invalid) {
    const selector = invalid.includes('模型') ? '#daily-setup-model'
      : /来源|日线/.test(invalid) ? '#daily-setup-market' : null;
    const disclosure = selector && root.querySelector(selector);
    if (disclosure) disclosure.open = true;
    showDailyDeriveFeedback(root, invalid, {focus:true});
    return null;
  }
  const account = state.account_setup?.account;
  dailyDerivePending = true;
  if (trigger) {
    trigger.disabled = true;
    trigger.setAttribute?.('aria-busy', 'true');
  }
  showDailyDeriveFeedback(root, '正在生成配置预览…');
  let request;
  try {
    const selected = dailySourceOptions(state).find(source => source.provider_id === choices.data_binding_id);
    if (dailyUsesAutomaticAkshare(state, selected)) {
      const current = await refresh({afterMutation:true});
      if (current?.account_setup?.account?.account_id !== account?.account_id
          || current.account_configuration?.status !== 'UNCONFIGURED') return null;
      const binding = dailySourceOptions(current).find(source => source.provider_id === 'AKSHARE');
      if (dailyUsesAutomaticAkshare(current, binding)) {
        const intent = 'daily-setup-builtin-akshare';
        await saveDataSource({provider_id:'AKSHARE', research_policy_mode:'PERSONAL_LOCAL_RESEARCH', if_unsaved:true},
          currentInMemoryCommandKey(intent));
        completeInMemoryCommandKey(intent);
      }
      const checked = await refresh({afterMutation:true});
      if (checked?.account_setup?.account?.account_id !== account?.account_id
          || checked.account_configuration?.status !== 'UNCONFIGURED'
          || JSON.stringify(readDailySetupChoices(root, checked)) !== JSON.stringify(choices)) return null;
      if (!dailySourceOptions(checked).some(row => row.provider_id === 'AKSHARE'
          && row.source_revision_status === 'TRACKED')) throw new Error('DATA_SOURCE_SAVE_NOT_CONFIRMED');
    }
    request = {
      generation:syncDailyContext(getState()), revision:dailyDraftRevision, sequence:++dailyDeriveSequence,
      inputs:JSON.stringify({modelSource, choices}),
    };
    const receipt = await deriveDailyAccountConfiguration(choices);
    if (!dailyDeriveIsCurrent(root, request)) {
      if (dailyDeriveFeedback === '正在生成配置预览…') showDailyDeriveFeedback(root, '');
      return null;
    }
    dailyPreview = {
      receipt,
      choices: {...choices},
      modelSource,
      revision: request.revision,
      sequence: request.sequence,
      accountId: account?.account_id ?? null,
      initialCash: account?.initial_cash ?? null,
    };
    dailyMessage = null;
  } catch (error) {
    if (request && !dailyDeriveIsCurrent(root, request)) {
      if (dailyDeriveFeedback === '正在生成配置预览…') showDailyDeriveFeedback(root, '');
      return null;
    }
    const code = config6ResponseCode(error);
    showDailyDeriveFeedback(root, code
      ? config6MessageText(code, '日线配置预览未完成。')
      : '服务器未确认预览结果；可在不更改设置的情况下重试。', {focus:true});
    return null;
  } finally {
    dailyDerivePending = false;
    if (dailyDeriveFeedback === '正在生成配置预览…') showDailyDeriveFeedback(root, '');
    const currentButton = root.querySelector('[data-daily-action="derive"]');
    if (currentButton) {
      currentButton.disabled = !canConfigureAccount(getState());
      currentButton.removeAttribute?.('aria-busy');
    }
  }
  showDailyDeriveFeedback(root, '');
  await refresh();
  return dailyPreviewForState(getState() || {});
}

function paintedDailyReviewMatches(root, preview) {
  const painted = root.querySelector('[data-daily-stage="preview"]');
  return !painted || painted.getAttribute('data-daily-review') === String(preview.sequence);
}

async function editDailyChoices(root) {
  const preview = dailyPreviewForState(getState() || {});
  if (!preview || !paintedDailyReviewMatches(root, preview)) return null;
  clearDailyPreview({preserveChoices: true});
  dailyMessage = {kind: 'info', title: '预览已清除', text: '调整设置后请重新生成预览，再单独确认保存。'};
  await refresh();
}

const DAILY_INVALIDATE_CODES = new Set([
  'ACCOUNT_CONFIG_ALREADY_BOUND',
  'ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID',
  'ACCOUNT_CONFIG_CONFIGURE_COMMAND_KEY_CONFLICT',
  'ACCOUNT_CONFIG_REQUEST_INVALID',
  'ACCOUNT_CONFIGURATION_NOT_ISSUED',
  'ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID',
  'ACCOUNT_CONFIG_DAILY_SOURCE_INVALID',
  'ACCOUNT_CONFIG_DAILY_SCHEDULE_INVALID',
  'DAILY_DERIVATION_RESULT_INVALID',
  'DAILY_DERIVATION_RESULT_SCHEMA_MISMATCH',
]);

async function confirmDailyFromPreview(root) {
  const state = getState() || {};
  const preview = dailyPreviewForState(state);
  if (!preview || !canConfigureAccount(state)) {
    dailyMessage = {
      kind: 'error', title: '预览不可确认',
      text: '账户状态或预览已变化；请刷新账户状态并重新生成预览。',
    };
    await refresh();
    return null;
  }
  if (!paintedDailyReviewMatches(root, preview)) return null;

  const commandKey = currentInMemoryCommandKey(DAILY_CONFIGURE_INTENT);
  const generation = dailyGeneration;
  try {
    const result = await saveDailyAccountConfiguration(preview.receipt, commandKey, preview.choices);
    if (generation !== syncDailyContext(getState())) return null;
    clearDailyPreview();
    dailyMessage = null;
    return mutate(() => Promise.resolve(result), '账户配置保存');
  } catch (error) {
    if (generation !== syncDailyContext(getState())) return null;
    const code = config6ResponseCode(error);
    if (DAILY_INVALIDATE_CODES.has(code)) clearDailyPreview({preserveChoices: true});
    dailyMessage = {
      kind: 'error',
      title: '配置保存未完成',
      text: code
        ? config6MessageText(code, '配置保存未完成。')
        : '服务器未确认保存结果；请使用同一预览重试，或先刷新账户状态。',
    };
    await refresh();
    return null;
  }
}
async function switchFirstSetupMode(root, minute) {
  const state = getState();
  syncConfig6Context(state);
  if (!minuteSetupScope(minuteSetupForState(state)) || minute === config6Selected) return null;
  if (minute) {
    if (dailyDerivePending || wizardSourceSavePending || emptyScopeSavePending) return null;
    rememberDailyDraft(root);
    clearDailyPreview({preserveChoices: true});
    dailyMessage = null;
  }
  clearConfig6Preview();
  config6Message = null;
  config6Selected = minute;
  config6Generation += 1;
  await refresh();
  root.querySelector(minute ? '#minute-setup-heading' : '#select-minute-setup')?.focus?.();
}

export const setupActions = {
  async initialize(root) {
    const input = root.querySelector('#t-initial-cash');
    const cash = (input?.value || '').trim();
    if (initialCashCents(cash) === null) {
      throw new Error('本金格式错误：请输入正数金额，例如 100000.00。');
    }
    if (input) input.value = cash;
    return mutate(
      () => initializeAccount(cash, currentCommandKey('initialize')),
      '账户初始化',
    );
  },

  async configure(root, trigger) {
    const state = getState();
    syncConfig6Context(state);
    const dailyAction = trigger?.getAttribute?.('data-daily-action')
      || trigger?.dataset?.dailyAction || '';
    if (dailyAction && config6Selected) return null;
    if (dailyAction === 'save-empty-scope') return saveInitialSetupWithoutScope(root, trigger);
    if (dailyAction === 'derive') return deriveDailyFromForm(root, trigger);
    if (dailyAction === 'confirm') return confirmDailyFromPreview(root);
    if (dailyAction === 'edit') return editDailyChoices(root);
    if (dailyAction === 'preset') return stageDailyRiskDefaults(root, trigger);
    if (dailyAction) return null;

    const config6Action = trigger?.getAttribute?.('data-config6-action')
      || trigger?.dataset?.config6Action || '';
    if (config6Action === 'select') return switchFirstSetupMode(root, true);
    if (config6Action === 'back') return switchFirstSetupMode(root, false);
    if (config6Action) {
      if (!config6Selected || !minuteSetupScope(minuteSetupForState(state))) return null;
      if (config6Action === 'derive') return deriveConfig6FromForm(root);
      if (config6Action === 'confirm') return confirmConfig6FromPreview();
      if (config6Action === 'edit') return editConfig6Choices();
      return null;
    }

    const minimal = readMinimalAccountConfigurationForm(root, { allMarket: true });
    if (minimal.universe_mode !== 'ALL_MARKET' || minimal.research_mode !== 'LAYERED') {
      throw new Error('账户范围设置无效。');
    }
    if (!minimal.model_name) throw new Error('请先选择已保存的研究模型。');
    const currentSettings = getState()?.model_settings || {};
    if (currentSettings.provider_type === 'offline-demo') {
      if (currentSettings.enabled === true) {
        throw new Error(reasonText('OFFLINE_DEMO_CONFIGURATION_NOT_ALLOWED'));
      }
      if (currentSettings.api_key_set === true) {
        throw new Error(reasonText('OFFLINE_DEMO_CREDENTIAL_MUST_BE_CLEARED'));
      }
    }
    if (!currentSettings.provider_type
      || (['openai-compatible', 'openai-responses'].includes(currentSettings.provider_type)
        && !currentSettings.base_url)) {
      throw new Error('请先到模型服务设置保存连接、默认模型与凭据状态。');
    }
    if (typeof minimal.max_cash_fraction !== 'string'
      || !Number.isFinite(Number(minimal.max_cash_fraction))
      || Number(minimal.max_cash_fraction) <= 0
      || Number(minimal.max_cash_fraction) > 1) {
      throw new Error('每笔订单现金上限必须大于 0 且不超过初始本金。');
    }
    if (!Number.isSafeInteger(minimal.max_position_lots)
      || minimal.max_position_lots < 1
      || minimal.max_position_lots > 1_000_000) {
      throw new Error('单标的持仓上限必须是 1 至 1,000,000 手的整数。');
    }
    if (!Number.isSafeInteger(minimal.research_interval_minutes)
      || minimal.research_interval_minutes < 5
      || minimal.research_interval_minutes > 120) {
      throw new Error('研究间隔必须是 5 至 120 分钟的整数。');
    }
    if (!Number.isSafeInteger(minimal.market_observation_interval_seconds)
      || minimal.market_observation_interval_seconds < 30
      || minimal.market_observation_interval_seconds > 300) {
      throw new Error('行情观察间隔必须是 30 至 300 秒的整数。');
    }
    const settings = setupModelSettingsPayload(getState(), minimal.model_name);
    return mutate(
      async () => {
        await saveModelSettings(settings, currentCommandKey('model-settings'));
        try {
          // Derive then configure: the derived identities/digests are the
          // backend's own, so the browser never invents a binding.
          return await configureViaDerivation(minimal, currentCommandKey('configure'));
        } catch (error) {
          const providerErrorCode = 'ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE';
          const failedCode = error?.body?.error || error?.code;
          if (failedCode === providerErrorCode
            || String(error?.message || '').includes(providerErrorCode)) {
            // configureViaDerivation wraps the backend message and drops its
            // body; restore this known refusal code for reasonText's guidance.
            // The shared notifier prefers body.error over message, so normalize
            // both surfaces or the wrapped raw text will still be displayed.
            error.body = {
              ...(error?.body && typeof error.body === 'object' && !Array.isArray(error.body)
                ? error.body : {}),
              error: providerErrorCode,
            };
            error.code = providerErrorCode;
            error.message = providerErrorCode;
          } else {
            error.message = `账户配置未完成（${error.message}）`;
          }
          throw error;
        }
      },
      '模型与账户配置',
    );
  },

  async assemble() {
    const reassembling = getState()?.account_assembly?.status === 'NEEDS_REASSEMBLY';
    return mutate(
      () => (reassembling
        ? reassembleAccount(currentCommandKey('reassemble'))
        : assembleAccount(currentCommandKey('assemble'))),
      reassembling ? '账户重新装配' : '账户装配',
    );
  },
};

export { deriveAccountConfiguration };
