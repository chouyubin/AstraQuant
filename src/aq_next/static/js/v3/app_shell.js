import { get, post } from '../api.js';
import { esc, known, money } from '../terminal/format.js';
import { mountWorkspace } from './view_workspace.js';
import { mountPortfolio } from './view_portfolio.js';
import { mountStrategies } from './view_strategies.js';
import { mountAutomation } from './view_automation.js';
import { mountSettings } from './view_settings.js';

export { esc, known, money };
export const SB = '/api/local-sandbox';
export const WB = '/api/workbench';
export const ROLES = {
  assistant: '投研总助', watcher: '盘中盯盘员', researcher: '深度研究员', reviewer: '盘后复盘员',
};
export const read = (path, options) => get(path, { timeoutMs: 20000, ...options });
export const write = (path, body, options) => post(path, body, { timeoutMs: 20000, ...options });
export const query = (path, params) => `${path}?${new URLSearchParams(params)}`;
export const errorText = error => error?.body?.message || error?.message || '请求未确认';
export const empty = text => `<p class="v3-empty">${esc(text)}</p>`;
export const finite = value => value !== null && value !== undefined && value !== '' && Number.isFinite(Number(value));
export const tone = value => finite(value) && Number(value) !== 0 ? (value > 0 ? 'v3-up' : 'v3-down') : '';
export const currency = value => finite(value) ? `¥${money(value)}` : '—';
export const percent = value => finite(value) ? `${known(value)}%` : '—';
export const validSymbol = value => typeof value === 'string' && /^\d{6}\.(SH|SZ|BJ)$/.test(value);
export const formData = form => new FormData(form);

export function timestamp(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isFinite(date.getTime()) && (typeof value === 'number' || /T.*(?:Z|[+-]\d{2}:\d{2})$/.test(value))
    ? esc(new Intl.DateTimeFormat('zh-CN', {
      timeZone: 'Asia/Shanghai', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
    }).format(date))
    : esc(value);
}

export function table(headers, rows, placeholder = '暂无记录') {
  if (!rows?.length) return empty(placeholder);
  return `<div class="v3-table-wrap"><table><thead><tr>${headers.map(h => `<th scope="col">${esc(h)}</th>`).join('')}</tr></thead>
    <tbody>${rows.map(row => `<tr>${row.map(value => `<td>${value}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
}

const pendingControls = new WeakSet();

export async function action(control, status, run) {
  if (control?.disabled || (control && pendingControls.has(control))) return;
  if (control) {
    pendingControls.add(control);
    control.setAttribute('aria-busy', 'true');
  }
  status.textContent = '处理中…';
  try {
    const message = await run();
    if (message !== null) status.textContent = message ?? '';
  } catch (error) {
    status.textContent = errorText(error);
  } finally {
    if (control) {
      pendingControls.delete(control);
      control.removeAttribute('aria-busy');
    }
  }
}

export function modelIdentity(model) {
  return model ? JSON.stringify([model.service_id || 'default', model.connection_id, model.model]) : '';
}

export function modelOptions(models, selected, placeholder = '未设置') {
  const key = modelIdentity(selected);
  return `<option value="">${esc(placeholder)}</option>${(models || []).map((row, index) =>
    `<option value="${index}"${modelIdentity(row) === key ? ' selected' : ''}${row.enabled === false ? ' disabled' : ''}>
      ${esc(row.model)} · ${esc(row.service_id)}</option>`).join('')}${key && !models?.some(row => modelIdentity(row) === key)
      ? `<option value="" selected disabled>${known(selected?.model)} · 已不可选</option>` : ''}`;
}

export function modelRef(row) {
  return { model: row.model, service_id: row.service_id || 'default', connection_id: row.connection_id };
}

export function routingMatches(routing, patch) {
  return Object.entries(patch).every(([field, value]) => {
    const actual = routing?.[field];
    if (field === 'primary_model') return modelIdentity(actual) === modelIdentity(value);
    if (field === 'role_model_bindings') {
      return actual && Object.keys(actual).length === Object.keys(value).length &&
        Object.entries(value).every(([role, model]) => modelIdentity(actual[role]) === modelIdentity(model));
    }
    if (field === 'fallback_models') {
      return actual?.length === value.length && value.every((model, i) => modelIdentity(actual[i]) === modelIdentity(model));
    }
    return actual === value;
  });
}

const ROUTES = {
  portfolio: ['模拟盘总览', '◫', mountPortfolio],
  workspace: ['投研工作台', '▤', mountWorkspace],
  strategies: ['策略与因子库', '◇', mountStrategies],
  automation: ['自动化与派发中心', '◴', mountAutomation],
  settings: ['设置与连接', '⚙', mountSettings],
};
const THEME = '/api/display-preferences';
const ROUTING = SB + '/model-routing';
const POOL = SB + '/data-sources/pool';
const sandboxStatus = { ACTIVE: '运行中', PAUSED: '已暂停', DISABLED: '未启用' };

export function mountV3App(root = document.getElementById('v3-app'), { pollMs = 15000 } = {}) {
  if (!root) return;
  const browser = window;
  const html = document.documentElement;
  if (!html.dataset.theme) html.setAttribute('data-theme', 'dark');
  let themeChanged = false;
  let focus = null;
  root.innerHTML = `<header class="v3-top">
    <div class="v3-identity"><a class="v3-brand" href="#/portfolio"><span aria-hidden="true">Q</span>QuantVista</a>
      <div class="v3-safe"><b>模拟盘</b> 模拟沙盒 · 实盘锁定</div></div>
    <div class="v3-routing" data-routing></div>
    <div class="v3-top-tools"><div class="v3-totals" data-totals></div>
      <div class="v3-controls" data-controls></div>
      <button type="button" data-theme-toggle aria-label="切换浅色或深色">◐</button>
      <button type="button" data-refresh aria-label="刷新工作台">↻</button>
    </div></header>
    <div class="v3-layout"><aside class="v3-sidebar">
      <nav aria-label="主导航">${Object.entries(ROUTES).map(([id, [label, icon]]) =>
        `<a href="#/${id}" data-route="${id}"><span aria-hidden="true">${icon}</span>${label}</a>`).join('')}</nav>
      <footer data-health>读取本地状态…</footer>
    </aside><main class="v3-main" id="v3-main"></main></div>
    <div class="v3-feedback" role="status" data-feedback></div>`;
  const main = root.querySelector('main');
  const feedback = root.querySelector('[data-feedback]');
  const routingHost = root.querySelector('[data-routing]');
  const totals = root.querySelector('[data-totals]');
  const controls = root.querySelector('[data-controls]');
  const health = root.querySelector('[data-health]');
  let state = null;
  let routing = null;
  let pool = null;
  let activeView;
  let cleanup;
  let onState;
  const routingListeners = new Set();
  let headerRead;
  let accountRead;
  let routingWrite = false;
  let controlWrite = false;

  function publishRouting() {
    for (const listener of routingListeners) listener(routing);
  }

  function paintRouting() {
    const order = pool?.source_order;
    routingHost.innerHTML = `<label class="v3-model"><span>主力模型</span>
      <select data-primary aria-label="主力模型"${routing?.models?.some(row => row.enabled === true) && !routingWrite ? '' : ' disabled'}>
      ${modelOptions(routing?.models, routing?.primary_model, routing ? '选择主力模型' : '路由未知')}</select></label>
      <button type="button" data-mode${['single', 'per_role'].includes(routing?.model_routing_mode) && !routingWrite ? '' : ' disabled'}>
      ${routing?.model_routing_mode === 'single' ? '单模型全包' : routing?.model_routing_mode === 'per_role' ? '分角色定制' : '模式未知'}</button>
      <a class="v3-source-chip" href="#/settings/data-sources" title="${esc(order?.join(' → ') || '行情优先级未知')}">
        <span class="v3-dot" aria-hidden="true"></span>行情池 <b>${known(order?.[0])}</b>
        <small>${order?.length > 1 ? esc(order.slice(1).join(' → ')) : '容灾链 —'}</small></a>`;
  }

  function paintAccount() {
    const sb = state?.local_sandbox;
    const stopped = state?.scheduler?.emergency_stop != null;
    totals.innerHTML = `<span>总资产<strong>${currency(sb?.total_equity)}</strong></span>
      <span>累计盈亏<strong class="${tone(sb?.cumulative_pnl)}">${currency(sb?.cumulative_pnl)}</strong></span>`;
    const paused = sb?.status === 'PAUSED';
    controls.innerHTML = `<button type="button" data-sandbox-control="${paused ? 'resume' : 'pause'}"
      title="${paused ? '恢复沙盒运行，受账户急停锁约束' : '暂停新开仓与自动化，保留挂单'}"
      ${!sb?.enabled || controlWrite || (paused && stopped) ? 'disabled' : ''}>${paused ? '恢复' : '暂停'}</button>
      <button type="button" class="v3-danger" data-sandbox-control="emergency" title="紧急暂停本地沙盒；账户急停锁独立生效"
        ${sb?.status !== 'ACTIVE' || controlWrite ? ' disabled' : ''}>沙盒急停</button>`;
    health.textContent = state ? `沙盒 · ${sandboxStatus[sb?.status] || '状态未知'}${stopped ? ' · 模拟盘急停已锁定' : ''}` : '本地状态未读取';
  }

  async function refreshAccount() {
    if (accountRead) return accountRead;
    accountRead = (async () => {
      try {
        const next = await read(WB);
        if (!next || typeof next !== 'object') throw new Error('工作台响应无效');
        state = next;
      } catch (error) {
        state = null;
        paintAccount();
        health.textContent = '读取失败 · ' + errorText(error);
        onState?.(state);
        throw error;
      }
      paintAccount();
      onState?.(state);
      return state;
    })().finally(() => { accountRead = null; });
    return accountRead;
  }

  async function refreshHeader() {
    if (headerRead) return headerRead;
    headerRead = Promise.allSettled([read(ROUTING), read(POOL)]).then(([models, sources]) => {
      if (!routingWrite && models.status === 'fulfilled') {
        routing = models.value;
        publishRouting();
      }
      pool = sources.status === 'fulfilled' ? sources.value : null;
      paintRouting();
      const errors = [models, sources].filter(row => row.status === 'rejected');
      if (errors.length) throw new Error(errors.map(row => errorText(row.reason)).join('；'));
    }).finally(() => { headerRead = null; });
    return headerRead;
  }

  async function saveRouting(patch) {
    if (routingWrite) throw new Error('模型路由保存进行中');
    routingWrite = true;
    paintRouting();
    let routingReadback = false;
    try {
      if (headerRead) await headerRead.catch(() => {});
      await write(ROUTING, patch);
      routing = await read(ROUTING);
      routingReadback = true;
      if (!routingMatches(routing, patch)) throw new Error('模型路由写入后读回不一致');
      return routing;
    } catch (error) {
      if (!routingReadback) {
        routing = await read(ROUTING).catch(() => null);
      }
      throw error;
    } finally {
      routingWrite = false;
      paintRouting();
      publishRouting();
    }
  }

  async function controlSandbox(operation) {
    if (controlWrite) throw new Error('沙盒状态操作进行中');
    const emergency = operation === 'emergency';
    if (emergency && !browser.confirm('立即暂停本地沙盒运行？持仓与挂单保留。此操作仅紧急暂停沙盒，账户急停锁独立生效。')) return '已取消';
    if (operation === 'pause' && !browser.confirm('暂停沙盒新开仓与自动化？已有持仓和挂单保留。')) return '已取消';
    if (operation === 'resume' && !browser.confirm('恢复本地沙盒运行？账户急停锁生效时无法恢复。')) return '已取消';
    const command = emergency ? 'pause' : operation;
    controlWrite = true;
    paintAccount();
    try {
      if (['resume', 'enable'].includes(operation) && state?.scheduler?.emergency_stop != null) throw new Error('模拟盘急停已锁定');
      const result = await write(WB + '/local_sandbox_' + command, {});
      const expected = command === 'pause' ? 'PAUSED' : 'ACTIVE';
      if (result?.status !== expected) throw new Error('沙盒操作回执未确认');
      if (accountRead) await accountRead.catch(() => {});
      const latest = await refreshAccount();
      if (latest?.local_sandbox?.status !== expected) throw new Error('沙盒状态已变化，请核对');
      return emergency ? '沙盒已紧急暂停' : `沙盒 · ${sandboxStatus[expected]}`;
    } finally {
      controlWrite = false;
      paintAccount();
    }
  }

  const context = {
    get state() { return state; },
    get routing() { return routing; },
    refreshAccount, refreshHeader, saveRouting, controlSandbox,
    openSymbol(symbol, { route = 'workspace', prompt = '' } = {}) {
      if (!validSymbol(symbol) || !Object.hasOwn(ROUTES, route)) return;
      focus = { symbol, prompt, route };
      window.location.hash = '#/' + route;
      if (activeView === route) showRoute(true);
    },
    consumeFocus() {
      const target = focus;
      focus = null;
      return target;
    },
    subscribeState(listener) { onState = listener; listener(state); },
    subscribeRouting(listener) {
      routingListeners.add(listener);
      if (routing) listener(routing);
      return () => routingListeners.delete(listener);
    },
  };

  function showRoute(force = false) {
    const requested = window.location.hash.replace(/^#\/?/, '').split('/')[0];
    const id = Object.hasOwn(ROUTES, requested) ? requested : 'portfolio';
    if (!force && activeView === id) {
      if (id === 'settings' && window.location.hash.endsWith('/data-sources')) {
        main.querySelector('#v3-data-sources')?.scrollIntoView();
      }
      return;
    }
    cleanup?.();
    onState = null;
    activeView = id;
    for (const link of root.querySelectorAll('[data-route]')) {
      if (link.dataset.route === id) link.setAttribute('aria-current', 'page');
      else link.removeAttribute('aria-current');
    }
    const view = document.createElement('div');
    main.replaceChildren(view);
    main.scrollTop = 0;
    if (focus && focus.route !== id) focus = null;
    cleanup = ROUTES[id][2](view, context);
    if (id === 'workspace' && focus) {
      // The workspace already handles symbol buttons through delegated clicks.
      const target = context.consumeFocus();
      if (view.querySelector('[data-board-symbol]').textContent !== target.symbol) {
        const choice = document.createElement('button');
        choice.type = 'button';
        choice.dataset.symbol = target.symbol;
        view.querySelector('[data-search-results]').append(choice);
        choice.click();
      }
      if (target.prompt) view.querySelector('#v3-chat-message').value = target.prompt;
    }
  }

  const onHash = () => showRoute();
  window.addEventListener('hashchange', onHash);
  controls.addEventListener('click', event => {
    const button = event.target.closest('[data-sandbox-control]');
    if (button) void action(button, feedback, () => controlSandbox(button.dataset.sandboxControl));
  });
  routingHost.addEventListener('change', event => {
    const select = event.target.closest('[data-primary]');
    if (!select || select.value === '') return;
    const row = routing?.models?.[Number(select.value)];
    if (row?.enabled) void action(select, feedback, async () => {
      await saveRouting({ primary_model: modelRef(row) });
      return '主力模型已读回';
    });
  });
  routingHost.addEventListener('click', event => {
    const button = event.target.closest('[data-mode]');
    const mode = routing?.model_routing_mode;
    if (button && mode) void action(button, feedback, async () => {
      await saveRouting({ model_routing_mode: mode === 'single' ? 'per_role' : 'single' });
      return '路由模式已读回';
    });
  });
  root.querySelector('[data-theme-toggle]').addEventListener('click', event => {
    void action(event.currentTarget, feedback, async () => {
      themeChanged = true;
      const previous = html.dataset.theme;
      const theme = previous === 'dark' ? 'light' : 'dark';
      html.dataset.theme = theme;
      try {
        const saved = await write(THEME, { theme });
        if (saved?.theme !== theme || saved?.persisted !== true) throw new Error('保存回执未确认');
      } catch (error) {
        html.dataset.theme = previous;
        throw new Error('主题保存失败，已恢复原主题。' + errorText(error));
      }
    });
  });
  root.querySelector('[data-refresh]').addEventListener('click', event => {
    void action(event.currentTarget, feedback, async () => {
      const results = await Promise.allSettled([refreshAccount(), refreshHeader()]);
      if (activeView !== 'portfolio' && activeView !== 'workspace' && !(activeView === 'settings' && routingWrite)) showRoute(true);
      const failed = results.find(row => row.status === 'rejected');
      if (failed) throw failed.reason;
      return '状态已更新';
    });
  });

  paintAccount();
  paintRouting();
  showRoute();
  void refreshAccount().catch(() => {});
  void refreshHeader().catch(error => { feedback.textContent = errorText(error); });
  void read(THEME).then(preferences => {
    if (!themeChanged && preferences?.persisted && ['dark', 'light'].includes(preferences.theme)) {
      document.documentElement.setAttribute('data-theme', preferences.theme);
    }
  }).catch(() => {});
  const timer = pollMs > 0 ? setInterval(() => {
    if (document.visibilityState !== 'hidden') void refreshAccount().catch(() => {});
  }, pollMs) : null;
  return () => {
    clearInterval(timer);
    browser.removeEventListener('hashchange', onHash);
    cleanup?.();
  };
}
