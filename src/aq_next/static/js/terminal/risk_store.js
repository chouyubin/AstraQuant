// Risk-policy store client (T08 前端风控工作区).
//
// Data source and write channel are GET/PUT /api/risk-policy and the two lock
// endpoints (contract: team run _contract-extract.md 「接口契约」).  This module
// only does transport and error normalization: no caching, no accounting, no
// second policy copy.  The authoritative version is whatever the server
// returns; optimistic locking travels as base_risk_policy_version.
//
// CSRF injection follows the existing "window.__AQN_TOKEN module prefix"
// mechanism (web.py @ L33-43, the only channel under script-src 'self'); the
// token is never written to cookie/localStorage.  Mutating requests carry it;
// GET stays side-effect free without it, matching api.js.

const RISK_POLICY_PATH = '/api/risk-policy';
const RISK_POLICY_PREVIEW_PATH = '/api/risk-policy/preview';
const RISK_POLICY_CONFIRM_PATH = '/api/risk-policy/confirm';
const LOCK_ACK_PATH = '/api/risk-policy/lock/acknowledge';
const LOCK_RELEASE_PATH = '/api/risk-policy/lock/release';

// 409 with this code means another page saved first (乐观锁冲突); callers show
// the backend message and must reload before retrying.
export const RISK_POLICY_CONFLICT_STATUS = 409;
export const RISK_POLICY_CONFLICT_CODE = 'RISK_POLICY_VERSION_CONFLICT';

function stableJson(value) {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  if (value && typeof value === 'object') {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${stableJson(value[key])}`).join(',')}}`;
  }
  const encoded = JSON.stringify(value);
  return encoded === undefined ? 'null' : encoded;
}

// A DOM draft can only be restored into the exact account and active policy
// version that produced it. Missing identity deliberately disables reuse.
export function riskPolicyDraftScope(accountId, activeVersion) {
  const account = typeof accountId === 'string' ? accountId.trim() : '';
  const version = Number(activeVersion);
  if (!account || !Number.isSafeInteger(version) || version < 1) return '';
  return `risk-policy:${encodeURIComponent(account)}:v${version}`;
}

// The pending approval is outside the active version, so keep its server
// snapshot separate from the account/version draft scope. Key ordering from
// JSON responses must not make an unchanged pending approval look different.
export function riskPendingFingerprint(pending) {
  if (pending == null) return 'pending:none';
  if (typeof pending !== 'object' || Array.isArray(pending)) return 'pending:invalid';
  try {
    return `pending:${encodeURIComponent(stableJson(pending))}`;
  } catch {
    return 'pending:invalid';
  }
}


function csrfToken() {
  return (typeof window !== 'undefined' && window.__AQN_TOKEN) || '';
}

async function request(path, { method = 'GET', payload } = {}) {
  const headers = { Accept: 'application/json' };
  if (method !== 'GET') {
    headers['Content-Type'] = 'application/json';
    headers['X-AQN-CSRF'] = csrfToken();
  }
  const res = await fetch(path, {
    method,
    headers,
    ...(payload === undefined ? {} : { body: JSON.stringify(payload) }),
  });
  let body = null;
  try {
    body = await res.json();
  } catch {
    body = null;
  }
  if (!res.ok) {
    const err = new Error(body?.error || `请求失败（HTTP ${res.status}）。`);
    err.status = res.status;
    err.body = body;
    if (body?.code) err.code = body.code;
    throw err;
  }
  return body;
}

export function loadRiskPolicy() {
  return request(RISK_POLICY_PATH, { method: 'GET' });
}

// Preview is read-only and returns the server-normalized before/after diff.
export function previewRiskPolicy(baseVersion, patch = {}) {
  return request(RISK_POLICY_PREVIEW_PATH, {
    method: 'POST',
    payload: { base_risk_policy_version: baseVersion, patch },
  });
}

// Only the separate review action carries human confirmation. approvalId is
// retained by the UI across a lost response so the store can replay exactly.
export function confirmRiskPolicy(baseVersion, patch, approvalId, candidateDigest) {
  return request(RISK_POLICY_CONFIRM_PATH, {
    method: 'POST',
    payload: {
      base_risk_policy_version: baseVersion,
      patch,
      approval_id: approvalId,
      candidate_digest: candidateDigest,
      confirmation: 'USER_INTENT',
    },
  });
}

// 确认知晓：只记录「用户已知悉」，不解除任何限制；幂等由服务端保证。
export function acknowledgeLock(lockId, note) {
  return request(LOCK_ACK_PATH, {
    method: 'POST',
    payload: { lock_id: lockId, ...(note ? { note } : {}) },
  });
}

// 显式解锁。合同要求携带 base_risk_policy_version（处理时重查全部规则与数据
// 新鲜度，任一不过 -> 409 RISK_UNLOCK_CONDITIONS_UNMET），因此第二参数必填。
export function releaseLock(lockId, baseRiskPolicyVersion) {
  return request(LOCK_RELEASE_PATH, {
    method: 'POST',
    payload: {
      lock_id: lockId,
      base_risk_policy_version: baseRiskPolicyVersion,
    },
  });
}
