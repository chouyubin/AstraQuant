/* The host chooses this identity. A query string or selected row cannot rebind it. */
(function () {
  'use strict';
  function accountLabel(result) {
    if (result && result.status === 'MANAGED' && result.account
        && typeof result.account.name === 'string' && result.account.name.trim()
        && typeof result.account.account_id === 'string'
        && /^paper-account-[0-9a-f]{32}$/.test(result.account.account_id)) {
      return result.account.name + ' · ' + result.account.account_id.slice(-8);
    }
    if (result && result.status === 'PROFILE_ONLY'
        && result.catalog_status === 'NOT_VERIFIED'
        && result.account
        && typeof result.account.account_id === 'string'
        && /^paper-account-[0-9a-f]{32}$/.test(result.account.account_id)
        && result.identity_validation
        && result.identity_validation.profile_lease === 'VERIFIED'
        && result.identity_validation.account_setup === 'VERIFIED'
        && result.identity_validation.configuration === 'VERIFIED'
        && result.identity_validation.assembly === 'VERIFIED') {
      return '当前账户（目录状态未核验） · ' + result.account.account_id.slice(-8);
    }
    if (result && result.status === 'LEGACY' && result.account === null) return '当前档案（未纳入目录）';
    if (result && result.status === 'UNBOUND' && result.account === null) return '未绑定账户';
    return '账户身份暂无法确认';
  }
  if (typeof module !== 'undefined' && module.exports) module.exports = {accountLabel};
  if (typeof document === 'undefined') return;
  const label = document.getElementById('current-account-label');
  if (!label) return;
  let inflight = null;
  let confirmed = false;
  let generation = 0;
  let controller = null;
  let workbenchIdentity;
  function unconfirm() {
    generation += 1;
    controller?.abort();
    controller = null;
    inflight = null;
    confirmed = false;
    label.textContent = '账户身份暂无法确认；重新连接后会重试';
    document.title = 'QuantVista · 账户身份待确认';
  }
  async function refreshAccount() {
    if (inflight) return inflight;
    const requestGeneration = generation;
    const requestController = new AbortController();
    controller = requestController;
    const timeout = setTimeout(() => requestController.abort(), 10000);
    inflight = (async () => {
      try {
        const response = await fetch('/api/accounts/current', {cache: 'no-store', signal: requestController.signal});
        if (!response.ok) throw new Error('unavailable');
        const result = await response.json();
        if (requestGeneration !== generation) return;
        // Workbench identity only invalidates/cross-checks this label; it can
        // never select an account or replace the host's current-account reply.
        if ((result?.status === 'MANAGED' || result?.status === 'PROFILE_ONLY') && workbenchIdentity
            && result.account?.account_id !== workbenchIdentity) throw new Error('identity mismatch');
        const text = accountLabel(result);
        confirmed = text !== '账户身份暂无法确认';
        label.textContent = text;
        document.title = 'QuantVista · ' + text;
      } catch (_) {
        if (requestGeneration !== generation) return;
        confirmed = false;
        label.textContent = '账户身份暂无法确认；重新连接后会重试';
        document.title = 'QuantVista · 账户身份待确认';
      } finally {
        clearTimeout(timeout);
        if (requestGeneration === generation) { inflight = null; controller = null; }
      }
    })();
    return inflight;
  }
  window.addEventListener('focus', () => { void refreshAccount(); });
  window.addEventListener('offline', unconfirm);
  window.addEventListener('online', () => { unconfirm(); void refreshAccount(); });
  window.addEventListener('aqn:workbench', (event) => {
    const {state, error} = event.detail || {};
    if (error || !state) { unconfirm(); return; }
    const identity = state.account_setup?.account?.account_id ?? state.runtime?.ledger?.account_id
      ?? state.profile_restore?.account_id ?? null;
    const next = typeof identity === 'string' && identity.trim() && identity.length <= 256 ? identity : null;
    if (next !== workbenchIdentity) { workbenchIdentity = next; unconfirm(); }
    if (!confirmed) void refreshAccount();
  });
  void refreshAccount();
})();
