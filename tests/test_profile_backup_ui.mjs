import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import test from 'node:test';
import { describeBackupFailure, describeBackupSchedule, mountBackupSchedule } from '../src/aq_next/static/js/backup-schedule.js';
import {
  adoptProfileBackup,
  captureProfileBackup,
  completeProfileBackupRestore,
  initializeProfileBackupAuthority,
  inspectProfileBackup,
  listProfileBackupBundles,
  openProfileBackupTarget,
  PROFILE_BACKUP_CHECK_TIMEOUT_MS,
  PROFILE_BACKUP_COMMAND_TIMEOUT_MS,
  PROFILE_BACKUP_LIST_TIMEOUT_MS,
  readProfileBackupFinanceArchive,
  readProfileBackupTargetStatus,
  readProfileRestoreStatus,
  restoreProfileBackup,
} from '../src/aq_next/static/js/api.js';

const settingsHtml = await readFile(new URL('../src/aq_next/static/settings.html', import.meta.url), 'utf8');
const profileBackupSource = (await readFile(
  new URL('../src/aq_next/static/js/pages/profile-backup.js', import.meta.url), 'utf8',
)).replace(/^import\s*\{[\s\S]*?\}\s*from\s+'[^']+';\s*$/gm, '');

const bundleRef = 'profile-backup-12345678-1234-4123-8123-123456789abc';

test('upgrade preparation rejects historical or failed capture receipts', () => {
  const complete = {
    schema: 'AQN-PROFILE-BACKUP-SCHEDULE/1', status: 'succeeded', closed: false,
    capture_succeeded: true, can_continue: true, bundle_ref: bundleRef,
  };
  assert.equal(describeBackupSchedule(complete, { preparation: true }).ready, true);
  for (const patch of [
    { receipt_scope: 'HISTORICAL_COMMAND_REPLAY' },
    { current_eligibility: 'NOT_ESTABLISHED' },
    { error_code: 'PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE' },
  ]) {
    const rendered = describeBackupSchedule({ ...complete, ...patch }, { preparation: true });
    assert.equal(rendered.ready, false);
    assert.match(rendered.text, /请勿开始升级/);
  }
});

test('backup failures explain recovery actions without exposing untrusted codes', () => {
  assert.match(describeBackupFailure('PROFILE_BACKUP_OBJECT_HASH_MISMATCH'), /改选另一份/);
  assert.match(describeBackupFailure('PROFILE_SNAPSHOT_BUSY'), /等待当前操作/);
  assert.match(describeBackupFailure('PROFILE_BACKUP_SCHEDULE_STATE_INVALID'), /仍可尝试手动/);
  assert.equal(describeBackupFailure('<untrusted>'), '');
});

test('Settings exposes bounded, explicit backup and new-target recovery controls', () => {
  for (const id of [
    'profile-backup-initialize', 'profile-backup-refresh', 'profile-backup-capture',
    'profile-backup-bundle', 'profile-backup-inspect', 'profile-backup-target-name',
    'profile-backup-restore', 'profile-backup-query-target-status',
    'profile-backup-target-status', 'profile-backup-target-refresh',
    'profile-backup-completion-bundle',
    'profile-backup-complete', 'profile-backup-recheck-completion', 'profile-backup-financial-check',
    'profile-backup-history-link',
  ]) assert.match(settingsHtml, new RegExp(`id="${id}"`));
  assert.match(settingsHtml, /src="\/js\/pages\/profile-backup\.js"/);
  assert.match(settingsHtml, /pattern="\[A-Za-z0-9\]\[A-Za-z0-9\._-\]\{0,63\}"/);
  assert.match(settingsHtml, /不能输入路径/);
  assert.match(settingsHtml, /不覆盖当前账户或已有目标/);
});

test('backup API wrappers use exact routes, bounded waits, CSRF, and reject paths', async () => {
  const previousWindow = globalThis.window;
  const previousFetch = globalThis.fetch;
  const calls = [];
  globalThis.window = { __AQN_TOKEN: 'd5-test-csrf' };
  globalThis.fetch = async (path, init = {}) => {
    calls.push({ path: String(path), init });
    return {
      ok: true,
      status: 200,
      async json() { return { bundles: [bundleRef] }; },
    };
  };
  try {
    assert.equal(PROFILE_BACKUP_LIST_TIMEOUT_MS, 10_000);
    assert.equal(PROFILE_BACKUP_CHECK_TIMEOUT_MS, 30_000);
    assert.equal(PROFILE_BACKUP_COMMAND_TIMEOUT_MS, 60_000);
    assert.deepEqual((await listProfileBackupBundles()).bundles, [bundleRef]);
    await initializeProfileBackupAuthority('initialize-key');
    await captureProfileBackup('capture-key');
    await inspectProfileBackup(bundleRef);
    await restoreProfileBackup('restore-key', bundleRef, 'restored-account');
    await openProfileBackupTarget('open-key', 'restored-account');
    await completeProfileBackupRestore('complete-key', bundleRef);
    await readProfileRestoreStatus();
    await readProfileBackupTargetStatus('restored-account');
    await readProfileBackupFinanceArchive();
    await adoptProfileBackup('adopt-key', bundleRef);
    assert.deepEqual(calls.map((call) => call.path), [
      '/api/profile-backup/bundles',
      '/api/profile-backup/authority/initialize',
      '/api/profile-backup/capture',
      '/api/profile-backup/inspect',
      '/api/profile-backup/restore',
      '/api/profile-backup/open-target',
      '/api/profile-backup/complete',
      '/api/workbench',
      '/api/profile-backup/target-status?target_name=restored-account',
      '/api/workbench/finance_archive_page',
      '/api/profile-backup/adopt',
    ]);
    assert.ok(calls.every((call) => call.init.signal instanceof AbortSignal));
    assert.equal(calls[1].init.headers['X-AQN-CSRF'], 'd5-test-csrf');
    assert.equal(JSON.parse(calls[1].init.body).command_key.length > 0, true);
    assert.deepEqual(JSON.parse(calls[3].init.body), { bundle_ref: bundleRef });
    assert.deepEqual(JSON.parse(calls[4].init.body), {
      command_key: JSON.parse(calls[4].init.body).command_key,
      bundle_ref: bundleRef,
      target_name: 'restored-account',
    });
    assert.deepEqual(JSON.parse(calls[5].init.body), {
      command_key: JSON.parse(calls[5].init.body).command_key,
      target_name: 'restored-account',
    });
    assert.deepEqual(JSON.parse(calls[6].init.body), {
      command_key: JSON.parse(calls[6].init.body).command_key,
      bundle_ref: bundleRef,
    });
    assert.equal(calls[7].init.method, undefined, 'restore status uses a read-only GET');
    assert.equal(calls[8].init.method, undefined, 'target status uses a read-only GET');
    assert.deepEqual(JSON.parse(calls[9].init.body), { limit: 1 });
    const beforeInvalid = calls.length;
    await assert.rejects(restoreProfileBackup('bad-target', bundleRef, 'D:\\Profiles\\user'), /PROFILE_RESTORE_TARGET_INVALID/);
    await assert.rejects(openProfileBackupTarget('bad-open', 'C:\\Users\\user'), /PROFILE_RESTORE_TARGET_INVALID/);
    await assert.rejects(readProfileBackupTargetStatus('D:\\Profiles\\user'), /PROFILE_RESTORE_TARGET_INVALID/);
    await assert.rejects(restoreProfileBackup('reserved-target', bundleRef, 'CON'), /PROFILE_RESTORE_TARGET_INVALID/);
    await assert.rejects(inspectProfileBackup('..\\secrets'), /PROFILE_BACKUP_REFERENCE_INVALID/);
    await assert.rejects(completeProfileBackupRestore('bad-complete', '..\\secrets'), /PROFILE_BACKUP_REFERENCE_INVALID/);
    assert.equal(calls.length, beforeInvalid, 'unsafe references and paths never reach the service');
  } finally {
    if (previousWindow === undefined) delete globalThis.window;
    else globalThis.window = previousWindow;
    if (previousFetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = previousFetch;
  }
});

class TestElement {
  constructor(id = '') {
    this.id = id;
    this.value = '';
    this.textContent = '';
    this.hidden = false;
    this.disabled = false;
    this.required = false;
    this.children = [];
    this.events = new Map();
  }
  addEventListener(type, listener) {
    const listeners = this.events.get(type) || [];
    listeners.push(listener);
    this.events.set(type, listeners);
  }
  replaceChildren(...children) { this.children = [...children]; }
  append(...children) { this.children.push(...children); }
  async fire(type) {
    for (const listener of this.events.get(type) || []) {
      await listener({ type, target: this, preventDefault() {} });
    }
  }
}

function settingsHarness(api = {}) {
  const nodes = new Map();
  for (const [, id] of settingsHtml.matchAll(/id="([^"]+)"/g)) nodes.set(id, new TestElement(id));
  const form = nodes.get('profile-backup-restore-form');
  if (form) form.hidden = true;
  const targetPanel = nodes.get('profile-backup-target-status');
  if (targetPanel) targetPanel.hidden = true;
  for (const id of [
    'profile-backup-recheck-completion', 'profile-backup-financial-check', 'profile-backup-history-link',
  ]) {
    const node = nodes.get(id);
    if (node) node.hidden = true;
  }
  let nextKey = 0;
  const context = {
    document: {
      getElementById: (id) => nodes.get(id) || null,
      createElement: (tag) => new TestElement(tag),
      querySelector: () => null,
    },
    describeBackupFailure,
    mountBackupSchedule,
    get: async () => { throw new Error('UNEXPECTED_SCHEDULE_REQUEST'); },
    post: async () => { throw new Error('UNEXPECTED_SCHEDULE_REQUEST'); },
    captureProfileBackup: api.capture || (async () => ({
      status: 'CAPTURED', bundle_ref: bundleRef, cut_ref: 'cut-1', manifest_sha256: 'b'.repeat(64),
    })),
    initializeProfileBackupAuthority: api.initialize || (async () => ({ status: 'INITIALIZED', authority_id: 'authority-1' })),
    inspectProfileBackup: api.inspect || (async (ref) => ({
      status: 'ELIGIBLE', eligible: true, bundle_ref: ref,
      account_catalog_metadata: 'NOT_INCLUDED',
      authenticity: 'HASH_MATCH_ONLY', authority_revalidated: true, reasons: [],
    })),
    listProfileBackupBundles: api.list || (async () => ({ bundles: [bundleRef] })),
    newCommandKey: () => `d5-command-${++nextKey}`,
    openProfileBackupTarget: api.open || (async (_key, targetName) => ({
      status: 'TARGET_OPEN_REQUESTED', target_name: targetName,
      runtime_state: 'STOPPED', activation_authorized: false,
    })),
    completeProfileBackupRestore: api.complete || (async () => ({
      status: 'COMPLETED_STOPPED', marker_status: 'COMPLETED', runtime_state: 'STOPPED',
      activation_authorized: false, completion_id: 'completion-1', migration_id: 'migration-1',
      cut_id: 'cut-1', grant_id: 'grant-1', profile_id: 'profile-1', account_id: 'account-1',
      source_manifest_sha256: 'b'.repeat(64), owner_successor_sha256: 'c'.repeat(64),
      completion_sha256: 'd'.repeat(64),
      account_catalog_status: 'SOURCE_METADATA_NOT_INCLUDED',
    })),
    readProfileBackupFinanceArchive: api.finance || (async () => ({
      schema: 'AQN-FINANCE-ARCHIVE-REFS/1', execution_authority: false, source_owner: 'Ledger',
      account_id: 'account-1', through_seq: 1, through_digest: 'a'.repeat(64),
      rows: [{ reference: { owner: 'Ledger', account_id: 'account-1', seq: 1, digest: 'a'.repeat(64) }, body: { event: 'cash' } }],
      cursor: { seq: 1, digest: 'a'.repeat(64) }, has_more: false,
    })),
    readProfileRestoreStatus: api.status || (async () => ({
      status: 'NOT_READY', runtime_state: 'STOPPED',
      profile_restore: {
        marker_status: 'COMPLETED', runtime_state: 'STOPPED', activation_authorized: false,
        execution_blocked: true, profile_id: 'profile-1', account_id: 'account-1',
      },
    })),
    readProfileBackupTargetStatus: api.targetStatus || (async (targetName) => ({
      schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', status: 'PENDING', target_exists: true,
      marker_status: 'PENDING', completion_event_status: 'NONE', completion_verified: false,
      runtime_state: 'STOPPED', activation_authorized: false, target_name: targetName,
    })),
    restoreProfileBackup: api.restore || (async (_key, _ref, targetName) => ({
      status: 'RESTORED_PENDING_ADOPTION', target_name: targetName,
      account_catalog_metadata: 'NOT_INCLUDED',
      runtime_state: 'STOPPED', activation_authorized: false,
    })),
  };
  vm.createContext(context);
  vm.runInContext(profileBackupSource, context, { filename: 'profile-backup.js' });
  return { node: (id) => nodes.get(id) };
}

const tick = async () => {
  await Promise.resolve();
  await new Promise((resolve) => setTimeout(resolve, 0));
  await Promise.resolve();
};

async function publishNewTarget(h, targetName = 'restored-account') {
  await tick();
  const select = h.node('profile-backup-bundle');
  select.value = bundleRef;
  await select.fire('change');
  await h.node('profile-backup-inspect').fire('click');
  await tick();
  const target = h.node('profile-backup-target-name');
  target.value = targetName;
  await target.fire('input');
  await h.node('profile-backup-restore-form').fire('submit');
  await tick();
}

test('user can inspect and restore only to a new name, while pending remains visibly incomplete', async () => {
  const restoreCalls = [];
  const openCalls = [];
  const targetStatusCalls = [];
  const h = settingsHarness({
    restore: async (...args) => {
      restoreCalls.push(args);
      return {
        status: 'RESTORED_PENDING_ADOPTION', target_name: args[2],
        account_catalog_metadata: 'NOT_INCLUDED',
        runtime_state: 'STOPPED', activation_authorized: false,
      };
    },
    open: async (...args) => {
      openCalls.push(args);
      return {
        status: 'TARGET_OPEN_REQUESTED', target_name: args[1],
        runtime_state: 'STOPPED', activation_authorized: false,
      };
    },
    targetStatus: async (targetName) => {
      targetStatusCalls.push(targetName);
      return {
        schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', status: 'PENDING', target_exists: true,
        marker_status: 'PENDING', completion_event_status: 'NONE', completion_verified: false,
        runtime_state: 'STOPPED', activation_authorized: false, target_name: targetName,
      };
    },
  });
  await tick();
  const select = h.node('profile-backup-bundle');
  select.value = bundleRef;
  await select.fire('change');
  assert.equal(h.node('profile-backup-inspect').disabled, false);
  await h.node('profile-backup-inspect').fire('click');
  await tick();
  assert.equal(h.node('profile-backup-restore-form').hidden, false);
  const target = h.node('profile-backup-target-name');
  target.value = 'restored-account';
  await target.fire('input');
  assert.equal(h.node('profile-backup-restore').disabled, false);
  await h.node('profile-backup-restore-form').fire('submit');
  await tick();
  assert.equal(restoreCalls.length, 1);
  assert.deepEqual(restoreCalls[0].slice(1), [bundleRef, 'restored-account']);
  assert.equal(h.node('profile-backup-target-status').hidden, false);
  assert.match(h.node('profile-backup-pending-status').textContent, /已发布/);
  assert.doesNotMatch(h.node('profile-backup-pending-status').textContent, /保持 STOPPED/);
  assert.match(h.node('profile-backup-pending-status').textContent, /不代表恢复完成/);
  assert.match(h.node('profile-backup-financial-status').textContent, /当前不声明可用/);
  const actions = h.node('profile-backup-completion-actions');
  assert.equal(actions.children.length, 1, 'restore receipt alone does not offer target open');
  const statusRefresh = h.node('profile-backup-target-refresh');
  assert.equal(statusRefresh.hidden, false);
  await statusRefresh.fire('click');
  await tick();
  assert.deepEqual(targetStatusCalls, ['restored-account']);
  assert.match(h.node('profile-backup-pending-status').textContent, /尚无完成事件/);
  assert.equal(actions.children.length, 2);
  const openButton = actions.children[1];
  assert.equal(openButton.textContent, '安全打开待完成目标');
  await openButton.fire('click');
  await tick();
  assert.equal(openCalls.length, 1);
  assert.deepEqual(openCalls[0].slice(1), ['restored-account']);
  assert.match(h.node('profile-backup-pending-status').textContent, /PENDING 且保持 STOPPED/);
  assert.doesNotMatch(h.node('profile-backup-completion-actions').textContent, /核验并完成恢复/);
});

test('read-only target refresh resolves an unknown restore without resending it', async () => {
  let restoreCalls = 0;
  const statusCalls = [];
  const h = settingsHarness({
    restore: async () => {
      restoreCalls += 1;
      const error = new Error('restore response timed out');
      error.code = 'REQUEST_TIMEOUT_UNKNOWN';
      throw error;
    },
    targetStatus: async (targetName) => {
      statusCalls.push(targetName);
      return {
        schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', status: 'PENDING', target_exists: true,
        marker_status: 'PENDING', completion_event_status: 'NONE', completion_verified: false,
        runtime_state: 'STOPPED', activation_authorized: false, target_name: targetName,
      };
    },
  });
  await publishNewTarget(h);
  assert.equal(restoreCalls, 1);
  assert.equal(h.node('profile-backup-target-refresh').disabled, false);
  await h.node('profile-backup-target-refresh').fire('click');
  await tick();
  assert.deepEqual(statusCalls, ['restored-account']);
  assert.equal(restoreCalls, 1, 'GET status refresh never repeats the restore POST');
  assert.equal(h.node('profile-backup-completion-actions').children[1].textContent, '安全打开待完成目标');
  assert.match(h.node('profile-backup-pending-status').textContent, /尚无完成事件/);
  assert.doesNotMatch(h.node('profile-backup-pending-status').textContent, /恢复已完成/);
});

test('only a fully verified COMPLETED target can be reopened, and it stays STOPPED', async () => {
  const openCalls = [];
  const h = settingsHarness({
    targetStatus: async (targetName) => ({
      schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', status: 'COMPLETED', target_exists: true,
      marker_status: 'COMPLETED', completion_event_status: 'DURABLE', completion_verified: true,
      runtime_state: 'STOPPED', activation_authorized: false, target_name: targetName,
    }),
    open: async (...args) => {
      openCalls.push(args);
      return {
        status: 'TARGET_OPEN_REQUESTED', target_name: args[1],
        runtime_state: 'STOPPED', activation_authorized: false,
      };
    },
  });
  await publishNewTarget(h);
  await h.node('profile-backup-target-refresh').fire('click');
  await tick();
  assert.match(h.node('profile-backup-pending-status').textContent, /持久且已核验/);
  const reopen = h.node('profile-backup-completion-actions').children[1];
  assert.equal(reopen.textContent, '重新打开已完成目标');
  await reopen.fire('click');
  await tick();
  assert.equal(openCalls.length, 1);
  assert.equal(openCalls[0][1], 'restored-account');
  assert.match(h.node('profile-backup-pending-status').textContent, /COMPLETED 且保持 STOPPED/);
  assert.match(h.node('profile-backup-financial-status').textContent, /当前不声明可用/);
});

test('completed status with any unverified or mismatched identity field is never success', async () => {
  const invalidCases = [
    ['schema', (dto) => { dto.schema = 'AQN-PROFILE-RESTORE-TARGET-STATUS/0'; }],
    ['target_name', (dto) => { dto.target_name = 'different-target'; }],
    ['completion_event_status', (dto) => { dto.completion_event_status = 'UNVERIFIABLE'; }],
    ['completion_verified', (dto) => { dto.completion_verified = false; }],
    ['runtime_state', (dto) => { dto.runtime_state = 'RUNNING'; }],
    ['activation_authorized', (dto) => { dto.activation_authorized = true; }],
  ];
  for (const [field, mutate] of invalidCases) {
    const dto = {
      schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', status: 'COMPLETED', target_exists: true,
      marker_status: 'COMPLETED', completion_event_status: 'DURABLE', completion_verified: true,
      runtime_state: 'STOPPED', activation_authorized: false, target_name: 'restored-account',
    };
    mutate(dto);
    const h = settingsHarness({ targetStatus: async () => dto });
    await publishNewTarget(h);
    await h.node('profile-backup-target-refresh').fire('click');
    await tick();
    assert.equal(h.node('profile-backup-completion-actions').children.length, 1, `${field} mismatch hides open`);
    assert.match(h.node('profile-backup-pending-status').textContent, /不符合所有者协议/);
    assert.doesNotMatch(h.node('profile-backup-pending-status').textContent, /恢复已完成/);
  }
});

test('cold Settings page can query existing targets without first submitting restore', async () => {
  const cases = [
    {
      status: 'COMPLETED', target_exists: true, marker_status: 'COMPLETED',
      completion_event_status: 'DURABLE', completion_verified: true,
      runtime_state: 'STOPPED', activation_authorized: false,
      openLabel: '重新打开已完成目标', message: /持久且已核验/,
    },
    {
      status: 'PENDING', target_exists: true, marker_status: 'PENDING',
      completion_event_status: 'NONE', completion_verified: false,
      runtime_state: 'STOPPED', activation_authorized: false,
      openLabel: '安全打开待完成目标', message: /尚无完成事件/,
    },
    {
      status: 'NOT_FOUND', target_exists: false, marker_status: 'UNKNOWN',
      completion_event_status: null, completion_verified: null,
      runtime_state: 'UNKNOWN', activation_authorized: null,
      openLabel: null, message: /可将其作为新恢复目标名称/,
    },
  ];
  for (const statusDto of cases) {
    const restoreCalls = [];
    const targetStatusCalls = [];
    const openCalls = [];
    const h = settingsHarness({
      restore: async (...args) => { restoreCalls.push(args); return {}; },
      targetStatus: async (targetName) => {
        targetStatusCalls.push(targetName);
        const { openLabel, message, ...dto } = statusDto;
        return { schema: 'AQN-PROFILE-RESTORE-TARGET-STATUS/1', target_name: targetName, ...dto };
      },
      open: async (...args) => {
        openCalls.push(args);
        return {
          status: 'TARGET_OPEN_REQUESTED', target_name: args[1],
          runtime_state: 'STOPPED', activation_authorized: false,
        };
      },
    });
    await tick();
    const bundle = h.node('profile-backup-bundle');
    bundle.value = bundleRef;
    await bundle.fire('change');
    await h.node('profile-backup-inspect').fire('click');
    await tick();
    const target = h.node('profile-backup-target-name');
    target.value = 'cold-target';
    await target.fire('input');
    assert.equal(h.node('profile-backup-query-target-status').disabled, false);
    await h.node('profile-backup-query-target-status').fire('click');
    await tick();
    assert.deepEqual(targetStatusCalls, ['cold-target']);
    assert.equal(restoreCalls.length, 0, `${statusDto.status} lookup does not submit restore`);
    assert.match(h.node('profile-backup-pending-status').textContent, statusDto.message);
    if (statusDto.openLabel) {
      const actions = h.node('profile-backup-completion-actions').children;
      assert.equal(actions[1].textContent, statusDto.openLabel);
      await actions[1].fire('click');
      await tick();
      assert.equal(openCalls.length, 1);
      assert.equal(openCalls[0][1], 'cold-target');
      assert.match(h.node('profile-backup-pending-status').textContent, /保持 STOPPED/);
    } else {
      assert.equal(h.node('profile-backup-restore-form').hidden, false);
      assert.equal(h.node('profile-backup-restore').disabled, false);
      assert.equal(openCalls.length, 0);
    }
  }
});

test('capture double-click is coalesced and an unknown outcome requires a manual refresh', async () => {
  let rejectCapture;
  let captureCalls = 0;
  let listCalls = 0;
  const h = settingsHarness({
    list: async () => { listCalls += 1; return { bundles: [bundleRef] }; },
    capture: async () => {
      captureCalls += 1;
      return new Promise((_resolve, reject) => { rejectCapture = reject; });
    },
  });
  await tick();
  await h.node('profile-backup-capture').fire('click');
  await h.node('profile-backup-capture').fire('click');
  assert.equal(captureCalls, 1, 'busy state prevents a duplicate submission');
  const timeout = new Error('unknown');
  timeout.code = 'REQUEST_TIMEOUT_UNKNOWN';
  rejectCapture(timeout);
  await tick();
  assert.equal(h.node('profile-backup-capture').disabled, true);
  assert.equal(h.node('profile-backup-refresh').disabled, false);
  assert.match(h.node('profile-backup-list-status').textContent, /结果未知/);
  await h.node('profile-backup-refresh').fire('click');
  await tick();
  assert.equal(listCalls, 2, 'the explicit refresh rereads current bundles');
  assert.equal(captureCalls, 1, 'refresh never retries the capture');
  assert.equal(h.node('profile-backup-capture').disabled, false);
});

test('target completion requires the owner DTO and a matching Ledger page before claiming history', async () => {
  const completionCalls = [];
  const h = settingsHarness({
    complete: async (...args) => {
      completionCalls.push(args);
      return {
        status: 'COMPLETED_STOPPED', marker_status: 'COMPLETED', runtime_state: 'STOPPED',
        activation_authorized: false, completion_id: 'completion-1', migration_id: 'migration-1',
        cut_id: 'cut-1', grant_id: 'grant-1', profile_id: 'profile-1', account_id: 'account-1',
        source_manifest_sha256: 'b'.repeat(64), owner_successor_sha256: 'c'.repeat(64),
        completion_sha256: 'd'.repeat(64),
        account_catalog_status: 'SOURCE_METADATA_NOT_INCLUDED',
      };
    },
  });
  await tick();
  const bundle = h.node('profile-backup-completion-bundle');
  bundle.value = bundleRef;
  await bundle.fire('change');
  assert.equal(h.node('profile-backup-complete').disabled, false);
  await h.node('profile-backup-complete').fire('click');
  await tick();
  assert.equal(completionCalls.length, 1);
  assert.equal(completionCalls[0][1], bundleRef);
  assert.match(h.node('profile-backup-pending-status').textContent, /COMPLETED_STOPPED/);
  assert.match(h.node('profile-backup-pending-status').textContent, /未授权启动或交易/);
  assert.match(h.node('profile-backup-financial-status').textContent, /已验证可用/);
  assert.equal(h.node('profile-backup-history-link').hidden, false);
});

test('completion does not expose STOPPED or history when the current target DTO disagrees', async () => {
  let financeCalls = 0;
  const h = settingsHarness({
    status: async () => ({
      status: 'NOT_READY', runtime_state: 'STOPPED',
      profile_restore: {
        marker_status: 'PENDING', runtime_state: 'STOPPED', activation_authorized: false,
        execution_blocked: true, profile_id: 'profile-1', account_id: 'account-1',
      },
    }),
    finance: async () => { financeCalls += 1; return {}; },
  });
  await tick();
  const bundle = h.node('profile-backup-completion-bundle');
  bundle.value = bundleRef;
  await bundle.fire('change');
  await h.node('profile-backup-complete').fire('click');
  await tick();
  assert.equal(h.node('profile-backup-target-status').hidden, true);
  assert.equal(h.node('profile-backup-history-link').hidden, true);
  assert.equal(financeCalls, 0);
  assert.match(h.node('profile-backup-completion-status').textContent, /不声明恢复完成/);
});

test('unknown completion requires list refresh and an explicit owner recheck, without automatic retry', async () => {
  const completionCalls = [];
  let financeCalls = 0;
  let rejectFirst;
  const h = settingsHarness({
    complete: async (...args) => {
      completionCalls.push(args);
      if (completionCalls.length === 1) return new Promise((_resolve, reject) => { rejectFirst = reject; });
      return {
        status: 'COMPLETED_STOPPED', marker_status: 'COMPLETED', runtime_state: 'STOPPED',
        activation_authorized: false, completion_id: 'completion-1', migration_id: 'migration-1',
        cut_id: 'cut-1', grant_id: 'grant-1', profile_id: 'profile-1', account_id: 'account-1',
        source_manifest_sha256: 'b'.repeat(64), owner_successor_sha256: 'c'.repeat(64),
        completion_sha256: 'd'.repeat(64),
        account_catalog_status: 'SOURCE_METADATA_NOT_INCLUDED',
      };
    },
    finance: async () => {
      financeCalls += 1;
      return {
        schema: 'AQN-FINANCE-ARCHIVE-REFS/1', execution_authority: false, source_owner: 'Ledger',
        account_id: 'account-1', through_seq: 0, through_digest: null, rows: [],
        cursor: { seq: 0, digest: null }, has_more: false,
      };
    },
  });
  await tick();
  const bundle = h.node('profile-backup-completion-bundle');
  bundle.value = bundleRef;
  await bundle.fire('change');
  await h.node('profile-backup-complete').fire('click');
  await tick();
  const timeout = new Error('unknown');
  timeout.code = 'REQUEST_TIMEOUT_UNKNOWN';
  rejectFirst(timeout);
  await tick();
  assert.equal(completionCalls.length, 1);
  assert.equal(h.node('profile-backup-recheck-completion').hidden, false);
  assert.equal(h.node('profile-backup-recheck-completion').disabled, true);
  assert.match(h.node('profile-backup-completion-status').textContent, /不会自动重试/);
  await h.node('profile-backup-refresh').fire('click');
  await tick();
  assert.equal(h.node('profile-backup-recheck-completion').disabled, false);
  assert.equal(completionCalls.length, 1, 'refresh reads the list but never retries completion');
  await h.node('profile-backup-recheck-completion').fire('click');
  await tick();
  assert.equal(completionCalls.length, 2, 'the owner recheck runs only after an explicit click');
  assert.equal(financeCalls, 1);
  assert.match(h.node('profile-backup-financial-status').textContent, /没有财务事实记录/);
});

console.log('profile backup UI: explicit bundle operations, bounded routes, strict target names, and pending restore guards passed');
