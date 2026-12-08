import assert from 'node:assert/strict';
import { getState, refresh } from '../src/aq_next/static/js/terminal/store.js';

export { getState };

export function sandboxUiState(sandbox = {}) {
  return {
    stage: 'ACCOUNT_SETUP_NOT_READY', user_paper_uat: 'NOT_READY', broker_enabled: false, live_enabled: false,
    snapshots: [], results: [], resource_gaps: [], recovery_errors: [],
    runtime: null, scheduler: null, validation: null,
    readiness: { model: false, data: false, clock: false, fill: false, policy: false },
    application: { mode: 'PAPER', status: 'NOT_READY', broker_capability: false, live_capability: false },
    account_setup: { status: 'NOT_INITIALIZED', account: null, can_initialize: true },
    account_configuration: { status: 'UNCONFIGURED', configuration: null },
    account_assembly: { status: 'NOT_ASSEMBLED', assembly: null },
    local_sandbox: {
      schema: 'AQN-LOCAL-SANDBOX-PAPER/1', account_id: 'acct-1', enabled: true, active: true, status: 'ACTIVE',
      sandbox_only: true, broker_enabled: false, live_enabled: false, positions: [], orders: [], fills: [],
      multi_agent: {}, ...sandbox,
    },
  };
}

export async function withSandboxApi(state, responseFor, run) {
  const previousFetch = globalThis.fetch;
  const writes = [];
  globalThis.fetch = async (path, options) => {
    if (path === '/api/workbench') return Response.json(state);
    const body = JSON.parse(options.body);
    writes.push({ path, body });
    return { ok: true, json: () => responseFor(path, body) };
  };
  try {
    assert.ok(await refresh());
    await run(writes);
  } finally {
    globalThis.fetch = previousFetch;
  }
}
