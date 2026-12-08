// Per-intent command key generation for the terminal.
//
// Every write carries a command_key that makes it idempotent: replaying the
// same key with the same body is a no-op, and a different body under the same
// key is a conflict the backend reports rather than silently overwriting (this
// is what makes configure_account write-once, see audit §12.5.1).
//
// A key must therefore be stable for one user intent and unique across intents.
// Generating a fresh key per click is what the six-page shell does; the
// difference here is that the intent name is recorded in the key so a failure
// is traceable back to the action that produced it.

const PREFIX = 'terminal';
const PENDING_STORAGE_PREFIX = 'aqn:pending-command:';

function fingerprint(identity) {
  let left = 0x811c9dc5;
  let right = 0x9e3779b9;
  for (let index = 0; index < identity.length; index += 1) {
    const code = identity.charCodeAt(index);
    left = Math.imul(left ^ code, 0x01000193);
    right = Math.imul(right ^ code, 0x85ebca6b);
  }
  return `${(left >>> 0).toString(16).padStart(8, '0')}${(right >>> 0).toString(16).padStart(8, '0')}`;
}

function storageKey(intent) {
  return `${PENDING_STORAGE_PREFIX}${encodeURIComponent(intent)}`;
}

function readStoredIntent(intent) {
  try {
    const value = JSON.parse(globalThis.sessionStorage?.getItem(storageKey(intent)) || 'null');
    return value && typeof value.key === 'string'
      ? value : null;
  } catch {
    return null;
  }
}

function writeStoredIntent(intent, value) {
  try { globalThis.sessionStorage?.setItem(storageKey(intent), JSON.stringify(value)); }
  catch { /* In-memory retry identity remains available when storage is blocked. */ }
}

function removeStoredIntent(intent, expected) {
  try {
    const key = storageKey(intent);
    const stored = JSON.parse(globalThis.sessionStorage?.getItem(key) || 'null');
    if (stored?.key === expected.key && stored?.fingerprint === expected.fingerprint
        && stored?.mode === expected.mode) {
      globalThis.sessionStorage?.removeItem(key);
    }
  } catch { /* Storage is an optional recovery aid, not command authority. */ }
}

export function currentCommandKey(intent) {
  const pending = pendingIntents.get(intent);
  if (pending?.mode === 'current') return pending.key;
  const stored = readStoredIntent(`current:${intent}`);
  if (stored?.mode === 'current') {
    const recovered = { key: stored.key, fingerprint: stored.fingerprint ?? null, mode: 'current' };
    pendingIntents.set(intent, recovered);
    keyOwners.set(recovered.key, intent);
    return recovered.key;
  }
  const id = crypto.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  const key = `${PREFIX}:${intent}:${id}`;
  const next = { key, fingerprint: null, mode: 'current' };
  pendingIntents.set(intent, next);
  keyOwners.set(key, intent);
  writeStoredIntent(`current:${intent}`, next);
  return key;
}

function newKey(intent) {
  const id = crypto.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  return `${PREFIX}:${intent}:${id}`;
}

// A key that is deliberately reused for the same logical target, so that
// "save the same thing twice" is idempotent instead of a conflict.  Used where
// the backend compares bodies byte for byte.
export function stableCommandKey(intent, discriminator) {
  return `${PREFIX}:${intent}:${discriminator}`;
}

// Retain one exact request identity until the response is received. A lost
// response may be retried, including after a page reload; editing the body
// starts a separate intent.
const pendingIntents = new Map();
const keyOwners = new Map();
const inMemoryIntents = new Map();

// CONFIG/6 derive/configure references are process-local and must never be
// recoverable from sessionStorage or another browser persistence layer. Keep
// their command keys in this separate memory-only map.
export function currentInMemoryCommandKey(intent) {
  const existing = inMemoryIntents.get(intent);
  if (existing) return existing;
  const key = newKey(intent);
  inMemoryIntents.set(intent, key);
  return key;
}

export function completeInMemoryCommandKey(intent, expectedKey = null) {
  const existing = inMemoryIntents.get(intent);
  if (existing && (expectedKey === null || existing === expectedKey)) {
    inMemoryIntents.delete(intent);
  }
}

export function readRetryCommandKey(intent, body) {
  const identity = JSON.stringify(body);
  const bodyFingerprint = fingerprint(identity);
  const pending = pendingIntents.get(intent);
  if (pending?.mode === 'retry' && pending.identity === identity) return pending.key;
  const stored = readStoredIntent(intent);
  if (stored?.mode === 'retry' && stored.fingerprint === bodyFingerprint) {
    pendingIntents.set(intent, { identity, fingerprint: bodyFingerprint, key: stored.key, mode: 'retry' });
    keyOwners.set(stored.key, intent);
    return stored.key;
  }
  return null;
}

export function retryCommandKey(intent, body) {
  const known = readRetryCommandKey(intent, body);
  if (known) return known;
  const identity = JSON.stringify(body);
  const bodyFingerprint = fingerprint(identity);
  const key = newKey(intent);
  const next = { identity, fingerprint: bodyFingerprint, key, mode: 'retry' };
  pendingIntents.set(intent, next);
  keyOwners.set(key, intent);
  writeStoredIntent(intent, { fingerprint: bodyFingerprint, key, mode: 'retry' });
  return key;
}
export function completeCommandIntent(intent, body) {
  const pending = pendingIntents.get(intent);
  if (pending?.identity !== JSON.stringify(body)) return;
  pendingIntents.delete(intent);
  keyOwners.delete(pending.key);
  removeStoredIntent(intent, pending);
}

// Bind currentCommandKey() calls to the exact first request body. If a retry
// follows an edit, rotate the key so the backend never receives a changed
// body under an idempotency identity that may already have been consumed.
export function bindCommandKey(commandKey, body) {
  const intent = keyOwners.get(commandKey);
  if (!intent) return commandKey;
  const pending = pendingIntents.get(intent);
  if (pending?.key !== commandKey || pending.mode !== 'current') return commandKey;
  const bodyFingerprint = fingerprint(JSON.stringify(body));
  if (pending.fingerprint && pending.fingerprint !== bodyFingerprint) {
    pendingIntents.delete(intent);
    keyOwners.delete(commandKey);
    removeStoredIntent(`current:${intent}`, pending);
    return currentCommandKey(intent);
  }
  pending.fingerprint = bodyFingerprint;
  writeStoredIntent(`current:${intent}`, pending);
  return commandKey;
}

// The API transport completes currentCommandKey() intents only after a
// successful HTTP response. retryCommandKey() chat/save flows have their own
// outcome rules and are completed explicitly by their callers.
export function completeCommandKey(commandKey) {
  const intent = keyOwners.get(commandKey);
  if (!intent) return;
  const pending = pendingIntents.get(intent);
  if (pending?.key !== commandKey || pending.mode !== 'current') return;
  pendingIntents.delete(intent);
  keyOwners.delete(commandKey);
  removeStoredIntent(`current:${intent}`, pending);
}

// RUNNING is an unknown model outcome. Retrying must read that same turn,
// rather than create another model call under a fresh command key.
export function settleChatIntent(intent, body, response) {
  const outcome = response.outcome_status || response.status;
  const settled = ['COMPLETED', 'FAILED', 'NOT_READY'].includes(outcome)
    || (outcome === 'LEGACY_RECORDED' && Boolean(response.assistant_message));
  if (settled) completeCommandIntent(intent, body);
  return settled;
}


// Recovery stores only the exact original confirmation identity, never order
// terms, credentials or a second financial record. It grants lookup only.
const MANUAL_RECOVERY_PREFIX = `${PENDING_STORAGE_PREFIX}manual-confirmation:`;
const MANUAL_RECOVERY_SCHEMA = 'AQN-MANUAL-CONFIRM-RECOVERY/1';
const manualRecoveryMemory = new Map();
const manualConfirmationFields = ['schema','command_key','preview_id','preview_digest','expected_account_id','expected_ledger_version'];

function validManualRecovery(value, accountId) {
  const request = value?.confirm_request;
  const text = value => typeof value === 'string' && value.trim().length > 0 && value.length <= 256;
  return value?.schema === MANUAL_RECOVERY_SCHEMA && value.account_id === accountId
    && ['SUBMIT','CANCEL','REPLACE','CLOSE_AVAILABLE'].includes(value.operation)
    && request && typeof request === 'object' && !Array.isArray(request)
    && Object.keys(request).length === manualConfirmationFields.length
    && manualConfirmationFields.every(field => Object.hasOwn(request,field))
    && request.schema === 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1'
    && ['command_key','preview_id','preview_digest','expected_account_id'].every(field => text(request[field]))
    && request.expected_account_id === accountId
    && Number.isSafeInteger(request.expected_ledger_version) && request.expected_ledger_version >= 0;
}

export function readPendingManualConfirmation(accountId) {
  if (typeof accountId !== 'string' || !accountId || accountId.length > 256) return null;
  const memory = manualRecoveryMemory.get(accountId);
  if (memory) return structuredClone(memory);
  let raw;
  try { raw = globalThis.sessionStorage?.getItem(MANUAL_RECOVERY_PREFIX + encodeURIComponent(accountId)); }
  catch { return null; }
  if (raw == null) return null;
  try {
    if (raw.length > 4096) return {status:'INVALID_IDENTITY',account_id:accountId};
    const value = JSON.parse(raw);
    if (!validManualRecovery(value,accountId)) return {status:'INVALID_IDENTITY',account_id:accountId};
    const result = {...value,status:'RECOVERED',persistence:'BROWSER_SESSION'};
    manualRecoveryMemory.set(accountId,result);
    return structuredClone(result);
  } catch { return {status:'INVALID_IDENTITY',account_id:accountId}; }
}

export function rememberPendingManualConfirmation(accountId, operation, request) {
  const value = {schema:MANUAL_RECOVERY_SCHEMA,account_id:accountId,operation,confirm_request:{...request}};
  if (!validManualRecovery(value,accountId)) throw new Error('MANUAL_CONFIRM_RECOVERY_IDENTITY_INVALID');
  const retained = readRetainedManualConfirmations(accountId);
  if (retained.status !== 'AVAILABLE' && retained.status !== 'STORAGE_UNAVAILABLE') throw new Error('保留的待核对记录损坏，不能覆盖原身份。');
  const existing = readPendingManualConfirmation(accountId);
  if (existing && (existing.status !== 'RECOVERED' || existing.operation !== operation
    || JSON.stringify(existing.confirm_request) !== JSON.stringify(request))) {
    throw new Error('MANUAL_CONFIRM_RECOVERY_IDENTITY_CONFLICT');
  }
  let persistence = 'MEMORY_ONLY';
  try {
    const storage = globalThis.sessionStorage;
    if (storage) {
      const key = MANUAL_RECOVERY_PREFIX + encodeURIComponent(accountId);
      storage.setItem(key,JSON.stringify(value));
      if (storage.getItem(key) === JSON.stringify(value)) persistence = 'BROWSER_SESSION';
    }
  } catch { /* Preserve the exact identity in this page even if storage fails. */ }
  const result = {status:'RECOVERED',persistence,...value};
  manualRecoveryMemory.set(accountId,result);
  return structuredClone(result);
}

function removeActiveManualConfirmation(accountId, request) {
  const matches = value => validManualRecovery(value,accountId)
    && JSON.stringify(value.confirm_request) === JSON.stringify(request);
  if (matches(manualRecoveryMemory.get(accountId))) manualRecoveryMemory.delete(accountId);
  try {
    const key = MANUAL_RECOVERY_PREFIX + encodeURIComponent(accountId);
    const value = JSON.parse(globalThis.sessionStorage?.getItem(key) || 'null');
    if (matches(value)) globalThis.sessionStorage.removeItem(key);
  } catch { /* Do not remove an unreadable or different original identity. */ }
}

// A bounded list of unresolved query identities, not an order ledger. Moving an
// identity here requires explicit owner acknowledgement in the calling view.
const RETAINED_MANUAL_PREFIX = `${PENDING_STORAGE_PREFIX}manual-retained:`;
const RETAINED_MANUAL_LIMIT = 32;
const sameConfirmation = (left,right) => manualConfirmationFields.every(field => left?.[field] === right?.[field]);

export function readRetainedManualConfirmations(accountId) {
  if (typeof accountId !== 'string' || !accountId || accountId.length > 256) return {status:'INVALID_IDENTITY',records:[]};
  try {
    const raw = globalThis.sessionStorage?.getItem(RETAINED_MANUAL_PREFIX + encodeURIComponent(accountId));
    if (raw == null) return {status:'AVAILABLE',records:[]};
    if (raw.length > 131072) return {status:'INVALID_IDENTITY',records:[]};
    const rows = JSON.parse(raw);
    if (!Array.isArray(rows) || rows.length > RETAINED_MANUAL_LIMIT
      || rows.some(row => !validManualRecovery(row,accountId))
      || new Set(rows.map(row => row.confirm_request.command_key)).size !== rows.length) {
      return {status:'INVALID_IDENTITY',records:[]};
    }
    return {status:'AVAILABLE',records:rows.map(row => ({schema:MANUAL_RECOVERY_SCHEMA,account_id:accountId,operation:row.operation,confirm_request:{...row.confirm_request}}))};
  } catch { return {status:'STORAGE_UNAVAILABLE',records:[]}; }
}

export function retainPendingManualConfirmation(accountId, operation, request) {
  const active = readPendingManualConfirmation(accountId);
  if (active?.status !== 'RECOVERED' || active.operation !== operation || !sameConfirmation(active.confirm_request,request)) {
    throw new Error('原待核对身份已变化，未解除本页阻塞。');
  }
  const retained = readRetainedManualConfirmations(accountId);
  if (retained.status !== 'AVAILABLE') throw new Error('保留记录无法可靠读取，未解除本页阻塞。');
  const rows = retained.records;
  const existing = rows.find(row => row.confirm_request.command_key === request.command_key);
  if (existing && (existing.operation !== operation || !sameConfirmation(existing.confirm_request,request))) {
    throw new Error('保留记录身份冲突，未解除本页阻塞。');
  }
  if (!existing) {
    if (rows.length >= RETAINED_MANUAL_LIMIT) throw new Error('已保留 32 条待核对引用，请先核对原结果；未解除本页阻塞。');
    rows.push({schema:MANUAL_RECOVERY_SCHEMA,account_id:accountId,operation,confirm_request:{...request}});
  }
  const key = RETAINED_MANUAL_PREFIX + encodeURIComponent(accountId);
  const serialized = JSON.stringify(rows);
  try {
    const storage = globalThis.sessionStorage;
    if (!storage) throw new Error();
    storage.setItem(key,serialized);
    if (storage.getItem(key) !== serialized) throw new Error();
    // Keep the active entry on any failure. A duplicate retained identity is
    // safe; losing the only original reference is not.
    storage.removeItem(MANUAL_RECOVERY_PREFIX + encodeURIComponent(accountId));
    if (storage.getItem(MANUAL_RECOVERY_PREFIX + encodeURIComponent(accountId)) != null) throw new Error();
  } catch { throw new Error('无法确认原身份已安全保留，未解除本页阻塞。'); }
  manualRecoveryMemory.delete(accountId);
  return {status:'RETAINED_UNKNOWN',account_id:accountId,command_key:request.command_key};
}

export function forgetPendingManualConfirmation(accountId, request) {
  removeActiveManualConfirmation(accountId,request);
  const retained = readRetainedManualConfirmations(accountId);
  if (retained.status !== 'AVAILABLE') return;
  const rows = retained.records.filter(row => !sameConfirmation(row.confirm_request,request));
  if (rows.length === retained.records.length) return;
  try {
    const key = RETAINED_MANUAL_PREFIX + encodeURIComponent(accountId);
    if (rows.length) globalThis.sessionStorage?.setItem(key,JSON.stringify(rows));
    else globalThis.sessionStorage?.removeItem(key);
  } catch { /* Keep a resolved reference queryable if local removal failed. */ }
}
