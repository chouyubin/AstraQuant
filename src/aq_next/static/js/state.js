// Production client state. Profile-bound preferences survive desktop origins.

import { post } from './api.js';
import { notice } from './components.js';

const displayPreferences = globalThis.window?.__AQN_DISPLAY_PREFERENCES;
const DEFAULT_THEME = 'dark';

function initialTheme() {
  if (displayPreferences?.persisted === true && ['light', 'dark'].includes(displayPreferences.theme)) {
    return displayPreferences.theme;
  }
  try {
    const theme = localStorage.getItem('aqn-theme');
    if (['light', 'dark'].includes(theme)) return theme;
  } catch { /* Browser storage is optional. */ }
  return DEFAULT_THEME;
}

class Store {
  constructor(initial = {}) {
    this._state = { ...initial };
    this._listeners = new Set();
  }

  get(key) {
    return key === undefined ? this._state : this._state[key];
  }

  set(partial) {
    const prev = { ...this._state };
    this._state = { ...this._state, ...partial };
    this._listeners.forEach((fn) => fn(this._state, prev));
  }

  subscribe(fn) {
    this._listeners.add(fn);
    return () => this._listeners.delete(fn);
  }
}

export const store = new Store({
  theme: initialTheme(),
  themePersisted: displayPreferences?.persisted === true,
  workbench: null,
  workbenchError: null,
  loading: false,
  notice: null,
});

let themeSaves = Promise.resolve();
let themeSequence = 0;

export function setTheme(theme) {
  if (!['light', 'dark'].includes(theme)) throw new RangeError('Invalid display theme');
  const sequence = ++themeSequence;
  document.documentElement.setAttribute('data-theme', theme);
  try { localStorage.setItem('aqn-theme', theme); } catch { /* Profile persistence remains available. */ }
  store.set({ theme, themePersisted: false });
  const request = themeSaves.then(() => post('/api/display-preferences', { theme }));
  themeSaves = request.catch(() => {});
  return request.then((result) => {
    if (result?.theme !== theme || result.persisted !== true) throw new Error('Display save was not confirmed');
    if (sequence === themeSequence) store.set({ themePersisted: true });
    return result;
  }).catch(() => {
    if (sequence === themeSequence) notice('主题保存未确认', '当前界面已切换，但无法确认主题已保存；请稍后重试。');
    return { theme, persisted: false };
  });
}

export function initTheme() {
  const theme = store.get('theme');
  document.documentElement.setAttribute('data-theme', theme);
  if (displayPreferences?.code) notice('主题偏好不可读取', '当前主题尚未与账户偏好核对，可重新选择并保存。');
}

export function setWorkbench(state, error = null) {
  store.set({ workbench: state, workbenchError: error, loading: false });
  window.dispatchEvent(new CustomEvent('aqn:workbench', { detail: { state, error } }));
}

export function getWorkbench() {
  return store.get('workbench');
}
