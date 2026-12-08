// Existing close-panel safeguards after migration to the original preview/confirm API.
// Recovery, exact bindings and legacy read-only lookup live in test_close_batch_preview_ui.mjs.
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { webcrypto } from 'node:crypto';
const base = new URL('../src/aq_next/static/js/', import.meta.url);
const memory = new Map();
globalThis.crypto ??= webcrypto;
globalThis.localStorage = { getItem: key => memory.get(key), setItem: (key, value) => memory.set(key, value), removeItem: key => memory.delete(key) };
globalThis.sessionStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.document = { getElementById: () => null, querySelectorAll: () => [] };
globalThis.__closeState = { application: { status: 'READY' }, runtime: { ledger_capability: true,
  ledger: { account_id: 'account-one', version: 1, new_enabled: true } } };
globalThis.__closeCalls = [];
registerHooks({ load(url, context, next) {
  if (url === new URL('api.js', base).href) return { format: 'module', shortCircuit: true, source: `
    export const HOME_REQUEST_TIMEOUT_MS = 30000;
    export const CLOSE_AVAILABLE_REASON_LABELS = { T1_NOT_SELLABLE: 'T+1 尚不可卖' };
    export const createManualOrderPreviewRequest = ledger => ({ schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1',
      operation: 'CLOSE_AVAILABLE', account_id: ledger.account_id, expected_ledger_version: ledger.version });
    export const createManualOrderConfirmRequest = (preview, key) => ({ schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',
      command_key: key, preview_id: preview.preview_id, preview_digest: preview.preview_digest,
      expected_account_id: preview.account_id, expected_ledger_version: preview.ledger_version });
    export async function previewManualOrder(request) {
      globalThis.__closeCalls.push(['preview', request]);
      return { status: 'PREVIEW_READY', preview_id: 'P-one', preview_digest: 'digest-one',
        account_id: request.account_id, ledger_version: request.expected_ledger_version,
        expires_at: '2099-01-01T00:00:00Z' };
    }
    export async function confirmManualOrderPreview(request) {
      globalThis.__closeCalls.push(['confirm', request]);
      return { status: 'PARTIAL', requires_new_preview: false, operation_receipt: {
        status: 'PARTIAL', completion_state: 'ORDERS_TERMINAL',
        items: [{ instrument_id: 'CN.SH.600000', initial_held_quantity: 200, initial_sellable_quantity: 100,
          initial_reserved_quantity: 0, planned_quantity: 100, submitted_quantity: 100, pending_fill_quantity: 0,
          filled_quantity: 100, terminal_without_fill_quantity: 0, residual_quantity: 100,
          residual_reasons: ['T1_NOT_SELLABLE'] }] } };
    }
    export const validateManualOrderPreview = response => response;
    export const validateManualOrderConfirm = response => response;
    export const validateCloseAvailableResult = response => response;
    export const requestManualOrderPreviewConfirmation = async () => true;
    export const manualOrderPreviewSummaryText = () => '';
    export const readCloseAvailableResult = () => { throw new Error('unexpected legacy read'); };
  ` };
  if (url === new URL('terminal/store.js', base).href) return { format: 'module', shortCircuit: true,
    source: 'export const getState=()=>globalThis.__closeState; export const refresh=async()=>globalThis.__closeState;' };
  return next(url, context);
} });
const panel = await import(new URL('terminal/close-batch.js', base));
await panel.submitCloseBatch();
const html = panel.closeBatchPanel(globalThis.__closeState);
assert.match(html, /本批已提交委托已收尾/);
assert.doesNotMatch(html, /已全部成交|平仓已完成|平仓委托已提交，等待成交/);
assert.match(html, /T\+1 尚不可卖/, 'finished children do not imply the entire position was sold');
assert.match(html, /待成交<\/th><th>已成交/);
assert.equal(memory.size, 0);
await panel.submitCloseBatch();
assert.notEqual(globalThis.__closeCalls[0][1].command_key, globalThis.__closeCalls[2][1].command_key,
  'a new acknowledged intent receives its own frozen preview scope');
const beforeDisabled = globalThis.__closeCalls.length;
globalThis.__closeState.runtime.ledger.new_enabled = false;
await assert.rejects(panel.submitCloseBatch(), /启用新增/);
assert.equal(globalThis.__closeCalls.length, beforeDisabled);
globalThis.__closeState.runtime.ledger.new_enabled = true;
globalThis.localStorage.setItem = () => { throw new Error('quota'); };
await assert.rejects(panel.submitCloseBatch(), /浏览器存储/);
assert.equal(globalThis.__closeCalls.length, beforeDisabled, 'unsaved retry identity sends no request');
console.log('close panel safeguards: terminal does not mean fully sold; new intents require enabled operations and durable retry storage');
