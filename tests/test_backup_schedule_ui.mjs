import test from 'node:test';
import assert from 'node:assert/strict';
import { describeBackupSchedule, mountBackupSchedule } from '../src/aq_next/static/js/backup-schedule.js';

const success = {
  schema: 'AQN-PROFILE-BACKUP-SCHEDULE/1', status: 'succeeded', closed: false,
  capture_succeeded: true, can_continue: true,
  bundle_ref: 'profile-backup-12345678-1234-4234-8234-123456789abc',
};

test('a historical or closed success never renders current upgrade permission', () => {
  assert.equal(describeBackupSchedule(success).ready, false);
  assert.equal(describeBackupSchedule(success, { preparation: true }).ready, true);
  for (const patch of [{ closed: true }, { can_continue: false }, { status: 'busy' }, { bundle_ref: '' }]) {
    assert.equal(describeBackupSchedule({ ...success, ...patch }, { preparation: true }).ready, false);
  }
});

test('unknown preparation requires a read before another explicit request and shares the page lock', async () => {
  const controls = Object.fromEntries(['refresh', 'prepare', 'status'].map(name => [name, {
    disabled: false, textContent: '', listeners: {},
    addEventListener(type, callback) { this.listeners[type] = callback; },
  }]));
  const panel = {
    setAttribute() {},
    querySelector(selector) { return controls[selector.match(/="(.*?)"/)[1]]; },
  };
  const doc = {
    querySelector() { return { appendChild() {} }; },
    createElement() { return panel; },
  };
  let locked = false, posts = 0, reads = 0, resolvePost;
  const ui = mountBackupSchedule(doc, {
    isLocked: () => locked,
    setBusy(value) { locked = value; },
    get: async () => { reads++; return success; },
    post: async () => { posts++; return new Promise((resolve, reject) => {
      resolvePost = () => reject(Object.assign(new Error('timeout'), { code: 'REQUEST_TIMEOUT_UNKNOWN' }));
    }); },
  });
  controls.prepare.listeners.click();
  assert.equal(locked, true);
  assert.equal(controls.refresh.disabled, true);
  controls.prepare.listeners.click();
  assert.equal(posts, 1);
  resolvePost();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(locked, false);
  assert.equal(controls.prepare.disabled, true);
  assert.match(controls.status.textContent, /请勿开始升级/);
  await ui.refresh();
  assert.equal(reads, 1);
  assert.equal(posts, 1);
  assert.equal(controls.prepare.disabled, false);
  assert.match(controls.status.textContent, /历史备份成功不代表/);
});
