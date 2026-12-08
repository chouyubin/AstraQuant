// Terminal state: one GET, many views.
//
// The bootstrap host exposes exactly one read route (/api/workbench) plus
// /api/market-data, and writes go through POST /api/workbench/<action>.  So
// every view reads from this one store, and a refresh after each write is what
// keeps five views consistent (see architecture audit §12.5.4).

import { fetchWorkbench } from '../api.js';
import { normalizeState } from '../workbench-state.js';
import { notice } from '../components.js';
import { reasonText } from './format.js';

const listeners = new Set();

let state = null;
let error = null;
let inflight = null;
let refreshedAt = null;

export function getState() {
  return state;
}

export function getError() {
  return error;
}

export function isWorkbenchDisconnected(failure = error) {
  return Boolean(failure && (!failure.status || failure.status >= 500));
}

// Browser receipt time, not a server heartbeat.  The status panel labels it
// explicitly so a cached page can never turn it into execution evidence.
export function getRefreshedAt() {
  return refreshedAt;
}

export function isReady() {
  return state !== null;
}

export function subscribe(fn) {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

function emit(meta = {}) {
  for (const fn of listeners) {
    try {
      fn(state, error, meta);
    } catch (err) {
      // A broken view must not stop the others from rendering.
      console.error('terminal view failed to render:', err);
    }
  }
}

// Refresh the shared state.  Concurrent callers share one request so a burst
// of writes cannot fan out into a burst of reads.
export async function refresh({ announce = false, afterMutation = false, background = false } = {}) {
  // A poll already in flight may have read the state before the write. Finish
  // it first, then issue a read that began after the mutation completed.
  if (afterMutation && inflight) await inflight;
  if (inflight) return inflight;
  inflight = (async () => {
    try {
      const raw = await fetchWorkbench();
      state = normalizeState(raw);
      error = null;
      refreshedAt = Date.now();
      if (announce) notice('状态已更新', '已从本地服务端读取最新工作台状态。');
    } catch (err) {
      // A read failure must clear the state rather than keep serving stale
      // values: the UI must never present an unreadable store as healthy.
      state = null;
      error = err;
      if (announce) notice('状态读取失败', err.message);
    } finally {
      inflight = null;
    }
    emit({ announce, afterMutation, background });
    return state;
  })();
  return inflight;
}

// Run a write, then refresh.  Writes are never optimistic: the account chain
// and its digests are authoritative on the server, so the UI re-reads instead
// of guessing what the write produced.
export async function mutate(action, description = '操作') {
  let result;
  try {
    result = await action();
  } catch (err) {
    // Surface the backend's own code when it has one: these codes are precise
    // (ACCOUNT_ALREADY_CONFIGURED, PAPER_APPLICATION_NOT_READY, ...) and the
    // user needs them to understand which gate refused the write.
    const code = err?.body?.error || err?.message || '未知错误';
    const label = reasonText(String(code));
    notice(`${description}未完成`, label === String(code) ? label : `${label}（诊断码：${code}）`);
    await refresh({ afterMutation: true });
    // Mark it: the dispatcher must not raise a second toast for a failure the
    // user has already been told about.  Sniffing the message text cannot work
    // here -- the message is the backend's code, which never matches a local
    // suffix convention.
    err.reported = true;
    throw err;
  }
  const latest = await refresh({ afterMutation: true });
  if (latest) {
    notice(`${description}成功`, '已按服务端返回的最新状态刷新。');
  } else {
    notice(`${description}已执行，状态未确认`, '操作已被服务端接受，但状态读取失败。请刷新确认后再操作。');
  }
  return result;
}
