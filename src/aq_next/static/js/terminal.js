// Single-page terminal entry (option E).
//
// Three primary destinations and their supporting views:
//   home     今天的自动运行
//   strategy 策略与草稿
//   team     研究团队
//   ledger   持仓 / 订单 / 历史
//   setup    资源与首次引导
//
// The view id lives in the URL hash so a refresh keeps the operator where they
// were, and the six ui/*.html pages remain the compatibility shell.

import { getState, getError, getRefreshedAt, isWorkbenchDisconnected, refresh, subscribe } from './terminal/store.js';
import { esc } from './terminal/format.js';
import { renderRuntimeStatus } from './terminal/runtime-status.js';
import { getActivity, refreshActivity, subscribeActivity } from './terminal/activity-store.js';
import { notice } from './components.js';
import { bindActions } from './terminal/wiring.js';
import { captureDraft, restoreDraft, shouldDeferBackgroundRender } from './terminal/draft.js';
import { primarySection, renderProductNavigation } from './shell.js';

import { renderHome, selectHomeSymbol, selectHomeInterval, homeMarketStatusContext, selectHomeSandboxWatchlistButton } from './views/home.js';
import { renderStrategy } from './views/strategy.js';
import { renderTeam } from './views/team.js';
import { renderLedger } from './views/ledger.js';
import { renderSetup, continueInitialPreparation } from './views/setup.js';

const v3Root = document.getElementById('v3-app');
if (v3Root) {
  bootWorkbench(v3Root).catch(() => {
    v3Root.textContent = '工作台加载失败，请刷新页面。';
  });
}

async function bootWorkbench(root) {
  const link = document.createElement('link');
  let unmountV4;
  let switching = false;
  async function switchToClassic() {
    if (switching) return;
    switching = true;
    try {
      unmountV4?.();
      link.remove?.();
      root.classList?.remove('v4-shell');
      const { mountV3App } = await import('./v3/app_shell.js');
      mountV3App(root);
    } catch {
      root.textContent = '经典界面未能打开，请刷新页面重试。';
    }
  }
  if (typeof window.__AQN_TOKEN !== 'string' || !window.__AQN_TOKEN.trim()) {
    root.textContent = '页面校验已失效，请刷新后重试。';
    const button = document.createElement('button');
    button.type = 'button';
    button.textContent = '切换到经典界面 (V3)';
    button.addEventListener('click', switchToClassic);
    root.append(button);
    return;
  }
  try {
    root.textContent = '正在打开工作台…';
    link.rel = 'stylesheet';
    link.href = '/assets/v4/v4-app.css';
    const stylesheet = new Promise((resolve, reject) => {
      link.onload = resolve;
      link.onerror = reject;
      document.head.append(link);
    });
    const [app] = await Promise.all([import('/assets/v4/v4-app.js'), stylesheet]);
    unmountV4 = app.mountV4App(root, window.__AQN_TOKEN, switchToClassic);
  } catch {
    await switchToClassic();
  }
}

const VIEWS = {
  home: renderHome,
  strategy: renderStrategy,
  team: renderTeam,
  ledger: renderLedger,
  setup: renderSetup,
  quick: state => renderSetup(state, {quick: true, quoteContext:homeMarketStatusContext(state)}),
};

const ORDER = ['home', 'strategy', 'team', 'ledger', 'setup', 'quick'];

function currentView() {
  const id = (window.location.hash || '').replace(/^#\/?/, '');
  return ORDER.includes(id) ? id : 'home';
}

let activeView = currentView();
let chooseInitialView = !window.location.hash;

// Views may return a promise when they need extra data (market bars).  The
// shell awaits it so a slow view cannot interleave with a fast one.
let renderToken = 0;
let renderedRoot = null;
let renderedView = null;
let renderedMarkup = null;
let renderedAccountKey = null;
let recoveryDraft = null;
let imeComposing = false;
let deferredBackgroundRender = false;
let deferredFlushTimer = null;
const offlineControls = 'button:not([data-act="refresh"]):not([data-act="nav"]):not([data-home-float]), [data-risk-act], a[data-act]:not([data-act="nav"])';
const offlineDisabled = new Set();

function setViewDisconnected(root, error) {
  let status = root.querySelector('[data-workbench-disconnected]');
  if (error) {
    root.setAttribute('data-workbench-offline', '');
    if (!status) {
      status = document.createElement('p');
      status.className = 'lock-hint';
      status.setAttribute('data-workbench-disconnected', '');
      status.setAttribute('role', 'status');
      root.prepend(status);
    }
    status.textContent = `工作台失联，正在显示上次读取的内容。重新连接前暂停操作。${error.message}`;
    for (const control of root.querySelectorAll(offlineControls)) {
      if (!control.hasAttribute('aria-disabled')) {
        control.setAttribute('aria-disabled', 'true');
        offlineDisabled.add(control);
      }
    }
  } else if (status) {
    root.removeAttribute('data-workbench-offline');
    status?.remove();
    for (const control of offlineDisabled) control.removeAttribute('aria-disabled');
    offlineDisabled.clear();
  }
}

function scheduleDeferredFlush(root) {
  if (!deferredBackgroundRender) return;
  if (deferredFlushTimer) clearTimeout(deferredFlushTimer);
  deferredFlushTimer = setTimeout(() => {
    deferredFlushTimer = null;
    if (!deferredBackgroundRender) return;
    if (shouldDeferBackgroundRender(root, { imeComposing })) return;
    deferredBackgroundRender = false;
    void render({ background: true });
  }, 300);
}

function preserveDisconnectedDraft(root) {
  if (renderedMarkup !== null && renderedRoot === root) {
    recoveryDraft = {account: renderedAccountKey, view: renderedView, draft: captureDraft(root)};
  }
  renderedMarkup = null;
}

function renderRuntimePanel() {
  const panel = document.getElementById('runtime-status-panel');
  if (!panel) return;
  const expanded = panel.querySelector('details')?.open === true;
  const html = renderRuntimeStatus(getState(), {
    error: getError(),
    refreshedAt: getRefreshedAt(),
    expanded,
    ...getActivity(),
  });
  const existing = panel.querySelector('details');
  if (!existing) {
    panel.innerHTML = html;
    return;
  }
  // Keep the disclosure/focus target mounted while polling updates its text.
  const template = document.createElement('template');
  template.innerHTML = html;
  for (const selector of ['summary', '.runtime-status-body']) {
    const current = existing.querySelector(selector);
    const next = template.content.querySelector(selector);
    if (current && next && current.innerHTML !== next.innerHTML) current.innerHTML = next.innerHTML;
    if (current && next && selector === 'summary') {
      current.setAttribute('aria-label', next.getAttribute('aria-label'));
    }
  }
}

async function render({ background = false } = {}) {
  const token = ++renderToken;
  const root = document.getElementById('view-root');
  if (!root) return;

  const state = getState();
  const error = getError();
  renderRuntimePanel();

  // Navigation state is independent of data, so it updates even when the
  // workbench is unreadable.
  for (const button of document.querySelectorAll('#nav button[data-nav]')) {
    const isActive = button.getAttribute('data-nav') === primarySection(activeView);
    button.setAttribute('aria-current', isActive ? 'page' : 'false');
  }

  if (error && !state) {
    if (isWorkbenchDisconnected(error) && renderedRoot === root && renderedView === activeView && renderedMarkup !== null) {
      setViewDisconnected(root, error);
      root.setAttribute('aria-busy', 'false');
      return;
    }
    setViewDisconnected(root, null);
    preserveDisconnectedDraft(root);
    root.setAttribute('aria-busy', 'false');
    root.innerHTML = `<section class="card">
      <div class="card-h"><div><span class="eyebrow">无法读取</span><h2>工作台状态不可用</h2>
      <div class="sub">${esc(error.message)}</div></div></div>
      <p class="field-hint">界面不会在无法读取权威状态时显示零值或猜测值。请确认本地服务与账户目录可用后重试。</p>
      <div class="toolbar-inline"><button class="btn btn-primary" type="button" data-act="refresh">重试读取</button></div>
    </section>`;
    return;
  }

  if (!state) {
    preserveDisconnectedDraft(root);
    root.setAttribute('aria-busy', 'true');
    root.innerHTML = `<section class="card"><div class="empty" role="status">
      <div class="empty-icon" aria-hidden="true">◍</div><p>正在读取本地工作台状态…</p>
    </div></section>`;
    return;
  }

  if (chooseInitialView) {
    chooseInitialView = false;
    const firstModelSetup = state.first_model_setup;
    const staysOnHomeForModelFlow = firstModelSetup?.required === true
      || firstModelSetup?.status === 'CONFIGURED';
    if (!window.location.hash && state.application?.mode === 'PAPER'
        && !staysOnHomeForModelFlow
        && window.__AQN_DISPLAY_PREFERENCES?.initial_scope_skipped !== true
        && state.stage === 'ACCOUNT_SETUP_NOT_READY'
        && state.account_configuration?.status !== 'CONFIGURED') {
      activeView = 'setup';
      window.history.replaceState(null, '', '#/setup');
      const nav = document.getElementById('nav');
      if (nav) nav.innerHTML = renderProductNavigation(activeView, { terminal: true });
    }
  }

  const view = VIEWS[activeView] || renderHome;
  const accountKey = JSON.stringify([
    state.account_setup?.account?.account_id || state.runtime?.ledger?.account_id || state.profile_restore?.account_id || null,
    state.account_setup?.account?.initial_cash || null,
    state.local_sandbox?.account_id || null,
  ]);
  const sameContextBefore = renderedRoot === root && renderedView === activeView && renderedAccountKey === accountKey;
  const recovering = sameContextBefore && root.hasAttribute?.('data-workbench-offline');
  if (sameContextBefore) setViewDisconnected(root, null);
  if ((background || recovering) && sameContextBefore && shouldDeferBackgroundRender(root, { imeComposing })) {
    deferredBackgroundRender = true;
    root.setAttribute('aria-busy', 'false');
    return;
  }
  let html;
  try {
    html = await view(state);
  } catch (err) {
    console.error(`view ${activeView} failed:`, err);
    html = `<section class="card"><div class="empty" role="status">
      <div class="empty-icon" aria-hidden="true">!</div>
      <p>该视图无法显示</p><p class="field-hint">${esc(err.message)}</p>
      <button class="btn btn-primary" type="button" data-act="refresh">重试读取</button>
    </div></section>`;
  }

  // A newer render started while this one was awaiting; drop this result so
  // the DOM always matches the latest state.
  if (token !== renderToken) return;

  // A status read still refreshes the shell, but unchanged view content keeps
  // its mounted links, focus and disclosure nodes. Changed state/error recovery
  // uses the existing draft-preserving replacement path.
  const sameContext = renderedRoot === root && renderedView === activeView && renderedAccountKey === accountKey;
  if ((background || recovering) && sameContext && shouldDeferBackgroundRender(root, { imeComposing })) {
    deferredBackgroundRender = true;
    root.setAttribute('aria-busy', 'false');
    return;
  }
  deferredBackgroundRender = false;
  setViewDisconnected(root, null);
  if (renderedRoot !== root || renderedView !== activeView || renderedMarkup !== html || renderedAccountKey !== accountKey) {
    const prevChatScroll = sameContext ? root.querySelector('[data-home-chat-scroll]')?.scrollTop : null;
    const draft = recoveryDraft?.account === accountKey && recoveryDraft.view === activeView
      ? recoveryDraft.draft : sameContext && renderedMarkup !== null ? captureDraft(root) : null;
    root.innerHTML = html;
    if (draft) restoreDraft(root, draft);
    if (typeof prevChatScroll === 'number') {
      const nextChatScroll = root.querySelector('[data-home-chat-scroll]');
      if (nextChatScroll) nextChatScroll.scrollTop = prevChatScroll;
    }
    recoveryDraft = null;
    renderedRoot = root;
    renderedView = activeView;
    renderedMarkup = html;
    renderedAccountKey = accountKey;
  }
  root.setAttribute('aria-busy', 'false');
}

function go(viewId) {
  if (!ORDER.includes(viewId)) return;
  activeView = viewId;
  if (window.location.hash !== `#/${viewId}`) {
    window.location.hash = `#/${viewId}`;
    return; // the hashchange handler re-renders
  }
  render();
  window.scrollTo(0, 0);
}

function bindShell() {
  const nav = document.getElementById('nav');
  if (nav) nav.innerHTML = renderProductNavigation(activeView, { terminal: true });
  document.getElementById('nav')?.addEventListener('click', (event) => {
    const button = event.target.closest('button[data-nav]');
    if (button) go(button.getAttribute('data-nav'));
  });

  document.getElementById('refresh-workbench')?.addEventListener('click', async (event) => {
    const button = event.currentTarget;
    if (button.disabled) return;
    button.disabled = true;
    try {
      await refresh({ announce: true });
    } finally {
      button.disabled = false;
    }
  });

  document.getElementById('theme-toggle')?.addEventListener('click', async () => {
    const current = document.documentElement.getAttribute('data-theme') || 'light';
    const { setTheme } = await import('./state.js');
    setTheme(current === 'light' ? 'dark' : 'light');
  });

  // Delegated navigation: views emit data-act="nav" buttons, so a view never
  // needs a direct reference to the router.  Business writes (initialize /
  // configure / order / ...) are handled by wiring.js, which owns the single
  // action -> handler table; both listeners share this one capture root.
  const viewRoot = document.getElementById('view-root');
  const blockOfflineAction = (event) => {
    if (!viewRoot.hasAttribute('data-workbench-offline')) return;
    if (event.type === 'click' && !event.target.closest?.(offlineControls)) return;
    if (event.type === 'keydown' && (event.key !== 'Enter' || event.shiftKey || event.isComposing
        || !event.target.matches?.('[data-home-chat-input="message"]'))) return;
    event.preventDefault();
    event.stopImmediatePropagation();
  };
  for (const type of ['click', 'submit', 'keydown']) viewRoot?.addEventListener(type, blockOfflineAction, true);
  viewRoot?.addEventListener('click', (event) => {
    const trigger = event.target.closest('[data-act="refresh"]');
    if (trigger) {
      refresh({ announce: true });
      return;
    }
    const nav = event.target.closest('[data-act="nav"]');
    if (nav) go(nav.getAttribute('data-view'));
    const market = event.target.closest('[data-market-symbol]');
    if (market) {
      if (selectHomeSandboxWatchlistButton(market)) return;
      selectHomeSymbol(market.getAttribute('data-market-symbol'));
      render();
    }
    const interval = event.target.closest('[data-market-interval]');
    if (interval) {
      selectHomeInterval(interval.getAttribute('data-market-interval'));
      render();
    }
  });
  if (viewRoot) {
    bindActions(viewRoot);
    viewRoot.addEventListener('compositionstart', () => { imeComposing = true; });
    viewRoot.addEventListener('compositionend', () => {
      imeComposing = false;
      scheduleDeferredFlush(viewRoot);
    });
    viewRoot.addEventListener('focusout', () => scheduleDeferredFlush(viewRoot));
    viewRoot.addEventListener('toggle', () => scheduleDeferredFlush(viewRoot), true);
    viewRoot.addEventListener('aqn-interaction-idle', () => scheduleDeferredFlush(viewRoot));
  }

  window.addEventListener('hashchange', () => {
    activeView = currentView();
    render();
    window.scrollTo(0, 0);
  });
  window.addEventListener('aqn-research-view', () => { if (activeView === 'team') render(); });
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      renderRuntimePanel();
      refreshActivity();
      refresh({ background: true });
    }
  });
}

async function start() {
  if (v3Root) return;
  const { initTheme } = await import('./state.js');
  initTheme();
  bindShell();
  subscribe((state, _error, meta) => {
    if (state?.application?.mode === 'PAPER') void continueInitialPreparation(state);
    render({ background: meta?.background === true });
  });
  subscribeActivity(renderRuntimePanel);
  // Start before the full read: financial state may be locked by inference.
  refreshActivity();
  setInterval(refreshActivity, 5000);
  window.aqnTerminal = {
    go,
    refresh: () => refresh({ announce: true }),
    backgroundRefresh: () => refresh({ background: true }),
    getState,
  };
  await refresh();
  render();
  // A slow poll keeps the terminal honest without competing with user writes;
  // writes already refresh immediately.
  setInterval(() => refresh({ background: true }), 15000);
  // This only repaints the already-fetched status as it ages; it does not
  // create a second request loop alongside the shared 15-second poll above.
  setInterval(renderRuntimePanel, 5000);
}

start();
