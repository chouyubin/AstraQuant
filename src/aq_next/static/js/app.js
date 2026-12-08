// Production shell bootstrap for every page.

import { initTheme, setWorkbench } from './state.js';
import { initSidebar } from './router.js';
import { mountProductShell } from './shell.js';
import { fetchWorkbench } from './api.js';
import { notice } from './components.js';
import { normalizeState } from './workbench-state.js';

initTheme();

const pageId = document.body.dataset.page || 'index';
initSidebar();
mountProductShell(pageId);

const connectionStatus = document.createElement('p');
connectionStatus.className = 'page-connection-status field-hint';
connectionStatus.setAttribute('role', 'status');
connectionStatus.textContent = '正在读取本地账户状态…';
document.querySelector('.topbar')?.after(connectionStatus);

const refreshListeners = new Set();
let workbenchRequest = null;

export function onWorkbenchRefresh(fn) {
  refreshListeners.add(fn);
  return () => refreshListeners.delete(fn);
}

export async function refreshWorkbench({ announce = false, afterMutation = false } = {}) {
  if (afterMutation && workbenchRequest) await workbenchRequest;
  if (workbenchRequest) return workbenchRequest;
  workbenchRequest = readWorkbench(announce).finally(() => { workbenchRequest = null; });
  return workbenchRequest;
}

function publishWorkbench(state, error = null) {
  setWorkbench(state, error);
  for (const listener of refreshListeners) {
    try { listener(state, error); }
    catch (err) { console.warn('Workbench view failed to refresh:', err.message); }
  }
}

async function readWorkbench(announce) {
  try {
    const raw = await fetchWorkbench();
    const state = normalizeState(raw);
    connectionStatus.hidden = true;
    publishWorkbench(state);
    if (announce) notice('状态已更新', '已从本地服务端读取最新工作台状态。');
    return state;
  } catch (err) {
    const message = '无法读取本地账户状态（' + (err.code || err.message) + '）。请检查当前账户窗口，然后点「刷新状态」。';
    if (connectionStatus.textContent !== message) connectionStatus.textContent = message;
    connectionStatus.hidden = false;
    publishWorkbench(null, err);
    console.warn('Workbench status unavailable:', err.message);
    return null;
  }
}

window.aqnNotice = (title, message) => notice(title, message);
window.aqnRefreshWorkbench = refreshWorkbench;
window.aqnOnWorkbenchRefresh = onWorkbenchRefresh;

refreshWorkbench();
setInterval(() => refreshWorkbench(), 15000);
