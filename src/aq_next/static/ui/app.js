// Production multi-page shell for /ui/* — authoritative workbench status and account actions.
import { normalizeState, initialCashCents, canInitializeAccount, canConfigureAccount, canAssembleAccount, readAccountConfigurationForm, readMinimalAccountConfigurationForm, visibleLedger } from '/js/workbench-state.js';
import { get, post, newCommandKey, fetchWorkbench } from '/js/api.js';
import { initTheme } from '/js/state.js';
import { mountProductShell } from '/js/shell.js';

const page = document.body.dataset.page || 'home';
initTheme();
mountProductShell(page);
let state = null;
let busy = false;

function text(id, value) {
  const node = document.getElementById(id);
  if (node) node.textContent = value;
}

function notice(message) {
  text('notice', message || '');
}

function redirectLegacySimulationSetup(current) {
  if (page !== 'simulation' || (!canInitializeAccount(current) && !canConfigureAccount(current))) return false;
  notice('新现货账户配置已统一到全市场设置，正在打开设置页。');
  window.location.replace('/app#/setup');
  return true;
}

function list(id, items, empty) {
  const node = document.getElementById(id);
  if (!node) return;
  if (!items.length) {
    node.textContent = empty;
    return;
  }
  node.replaceChildren(...items.map((item) => {
    const li = document.createElement('li');
    li.textContent = item;
    return li;
  }));
}

function renderForms(current) {
  const initForm = document.getElementById('init-form');
  const configForm = document.getElementById('config-form');
  const assembleForm = document.getElementById('assemble-form');
  if (!initForm) return;
  const canInit = canInitializeAccount(current);
  const canCfg = canConfigureAccount(current);
  const canAsm = canAssembleAccount(current);
  initForm.hidden = !canInit && current.account_setup?.status !== 'NOT_INITIALIZED';
  configForm.hidden = !canCfg;
  assembleForm.hidden = !canAsm && current.account_assembly?.status !== 'ASSEMBLED';
  const initButton = document.getElementById('init-submit');
  const configButton = document.getElementById('config-submit');
  const assembleButton = document.getElementById('assemble-submit');
  if (initButton) initButton.disabled = !canInit || busy;
  if (configButton) configButton.disabled = !canCfg || busy;
  if (assembleButton) assembleButton.disabled = !canAsm || busy;
  const cash = document.getElementById('initial-cash');
  if (cash) cash.disabled = !canInit || busy;
}

function render(current) {
  state = current;
  text('stage', `阶段 ${current.stage} · 用户验收 ${current.user_paper_uat}`);
  const gaps = current.resource_gaps || [];
  if (document.getElementById('gaps')) {
    if (document.getElementById('gaps').tagName === 'UL') {
      list('gaps', gaps.length ? gaps : ['无已知缺口（仍不代表用户验收通过）'], '—');
    } else {
      text('gaps', gaps.length ? `仍缺：${gaps.join(' · ')}` : '当前未列出资源缺口。');
    }
  }
  const setup = current.account_setup;
  if (page === 'home' || page === 'simulation') {
    if (setup?.status === 'INITIALIZED') {
      text('account', `账户 ${setup.account.account_id} · 本金 ${setup.account.initial_cash}`);
      const ledger = visibleLedger(current);
      if (ledger) {
        text('ledger', `现金 ${ledger.cash} · 可用 ${ledger.available_cash ?? ledger.cash} · 持仓 ${(ledger.lots || []).length}`);
      } else {
        text('ledger', '账本摘要不可用。');
      }
      text('pipeline', `初始化 ✓ · 配置 ${current.account_configuration?.status || 'UNKNOWN'} · 装配 ${current.account_assembly?.status || 'UNKNOWN'}`);
    } else {
      text('account', '尚未初始化空仓账户。');
      text('pipeline', '请先完成空仓初始化与同账户配置。');
      text('ledger', '账本尚未创建。');
    }
  }
  if (page === 'data') {
    const snapshots = current.snapshots || [];
    text('import-status', snapshots.length
      ? `已导入 ${snapshots.length} 个快照；均不自动授予真实资格。`
      : '当前阶段未开放导入，或尚无快照。');
  }
  if (page === 'research') {
    const results = current.results || [];
    const host = document.getElementById('results');
    if (host) {
      if (!results.length) host.textContent = '尚无权威研究结果。';
      else host.replaceChildren(...results.map((item, index) => {
        const div = document.createElement('div');
        const intents = (item.intents || []).map((i) => `${i.instrument_id}/${i.action}`).join(', ');
        div.textContent = `研究 #${index + 1}: ${intents || '无意图'}`;
        return div;
      }));
    }
  }
  if (page === 'history') {
    const rows = [];
    (current.results || []).forEach((item, index) => {
      rows.push(`研究 #${index + 1}: ${(item.intents || []).map((i) => `${i.instrument_id}/${i.action}`).join(', ') || '无意图'}`);
    });
    const host = document.getElementById('history');
    if (host) {
      if (!rows.length) host.textContent = '尚无权威历史事件。';
      else host.replaceChildren(...rows.map((row) => {
        const div = document.createElement('div');
        div.textContent = row;
        return div;
      }));
    }
  }
  if (page === 'settings') {
    const config = current.account_configuration;
    if (config?.status === 'CONFIGURED') {
      const body = config.configuration;
      text('bindings', `策略 ${body.policy_id} · 数据 ${body.data_binding_id} · 时钟 ${body.clock_binding_id} · 模型 ${body.model_name}`);
    } else {
      text('bindings', '尚未保存同账户运行配置。');
    }
  }
  renderForms(current);
}

async function refresh() {
  try {
    const current = normalizeState(await fetchWorkbench());
    if (redirectLegacySimulationSetup(current)) return;
    render(current);
  } catch (error) {
    text('stage', `无法读取状态（${error.code || error.message}）。请检查当前账户窗口，然后点「刷新状态」。`);
    if (page === 'simulation') notice('无法确认账户配置状态；旧固定范围表单保持关闭。请重试读取权威状态。');
  }
}

async function runAction(action, payload, button) {
  if (busy) return;
  busy = true;
  if (button) button.disabled = true;
  notice('处理中…');
  try {
    await post(`/api/workbench/${action}`, { command_key: newCommandKey(), ...payload });
    notice('已提交，正在刷新权威状态。');
    await refresh();
  } catch (error) {
    notice(error.message);
    await refresh();
  } finally {
    busy = false;
    if (button) button.disabled = false;
  }
}

// Derive the real 16-field configuration from the small selection, then save
// it.  Derivation is read-only: a failure must show the backend error code
// rather than a fabricated success.
async function deriveAndSaveConfiguration(minimal, button) {
  if (busy) return;
  busy = true;
  if (button) button.disabled = true;
  notice('正在派生配置…');
  try {
    let receipt;
    try {
      receipt = await post('/api/workbench/derive_account_configuration', { minimal });
    } catch (error) {
      notice(`配置派生失败（${error.message}）`);
      return;
    }
    const configuration = receipt?.configuration;
    if (!configuration || typeof configuration !== 'object' || Array.isArray(configuration)) {
      notice('配置派生失败（DERIVED_CONFIGURATION_MISSING）');
      return;
    }
    // Echo the digests the backend actually computed.
    const policyDigest = document.getElementById('config-policy-digest');
    const calendarDigest = document.getElementById('config-calendar-digest');
    if (policyDigest) policyDigest.value = configuration.policy_digest || '';
    if (calendarDigest) calendarDigest.value = configuration.calendar_digest || '';
    await post('/api/workbench/configure_account', { command_key: newCommandKey(), configuration });
    notice('已保存派生配置，正在刷新权威状态。');
    await refresh();
  } catch (error) {
    notice(error.message);
    await refresh();
  } finally {
    busy = false;
    if (button) button.disabled = false;
  }
}

function wireForms() {
  document.getElementById('init-form')?.addEventListener('submit', (event) => {
    event.preventDefault();
    if (redirectLegacySimulationSetup(state)) return;
    const cash = document.getElementById('initial-cash')?.value?.trim();
    if (initialCashCents(cash) === null) {
      notice('请输入正数本金，格式如 100000.00。');
      return;
    }
    if (!canInitializeAccount(state)) {
      notice('账户初始化当前不可用。');
      return;
    }
    runAction('initialize_account', { initial_cash: cash }, document.getElementById('init-submit'));
  });
  document.getElementById('config-form')?.addEventListener('submit', (event) => {
    event.preventDefault();
    if (redirectLegacySimulationSetup(state)) return;
    if (!canConfigureAccount(state)) {
      notice('同账户配置当前不可用。');
      return;
    }
    const button = document.getElementById('config-submit');
    try {
      // The advanced area may opt back into the original full 16-field submit.
      if (document.getElementById('config-mode')?.value === 'manual') {
        const configuration = readAccountConfigurationForm(document);
        if (!configuration.symbols.length) {
          notice('请至少填写一个标的。');
          return;
        }
        runAction('configure_account', { configuration }, button);
        return;
      }
      const minimal = readMinimalAccountConfigurationForm(document);
      if (!minimal.symbols.length) {
        notice('请至少填写一个标的。');
        return;
      }
      // Trading days are optional: leaving the field blank asks the backend to
      // read the sourced exchange calendar instead of the user supplying it.
      if (!minimal.strategy_version || !minimal.model_name || !minimal.model_provider_id) {
        notice('策略版本、模型名与模型提供方必须填写。');
        return;
      }
      deriveAndSaveConfiguration(minimal, button);
    } catch (error) {
      notice(error.message);
    }
  });
  document.getElementById('assemble-form')?.addEventListener('submit', (event) => {
    event.preventDefault();
    if (!canAssembleAccount(state)) {
      notice('同账户装配当前不可用。');
      return;
    }
    const action = state?.account_assembly?.status === 'NEEDS_REASSEMBLY'
      ? 'reassemble_account'
      : 'assemble_account';
    runAction(action, {}, document.getElementById('assemble-submit'));
  });
}

document.getElementById('refresh')?.addEventListener('click', () => { refresh(); });
wireForms();
refresh();
