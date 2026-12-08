import assert from 'node:assert/strict';
import * as api from '../src/aq_next/static/js/api.js';

globalThis.window = { __AQN_TOKEN: 'test-token' };
const calls = [];
let replies = [];
globalThis.fetch = async (path, options) => {
  calls.push({ path, body: options.body, headers: options.headers });
  const reply = replies.shift();
  if (reply instanceof Error) throw reply;
  assert.ok(reply, 'an unexpected extra request was sent');
  return { ...reply, json: async () => reply.body };
};

const previewPayload = {
  schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1',
  operation: 'SUBMIT',
  account_id: 'paper-account-test',
  ledger_version: 4,
  command_key: 'preview-intent',
};
const previewResponse = {
  ok: true,
  status: 200,
  body: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1', preview_id: 'P-test' },
};
const confirmPayload = {
  schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',
  preview_id: 'P-test',
  command_key: 'confirm-intent',
};
const confirmResponse = {
  ok: true,
  status: 200,
  body: { schema: 'AQN-PAPER-MANUAL-ORDER-CONFIRM/1', order_id: 'O-test' },
};
const accepted = { ok: true, status: 200, body: { order_id: 'O-replace', state: 'ACCEPTED' } };

try {
  assert.equal(api.submitManualOrder, undefined, 'the direct-submit helper is not exported');

  replies = [previewResponse];
  assert.deepEqual(await api.previewManualOrder(previewPayload), previewResponse.body);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/workbench/manual_order/preview');
  assert.deepEqual(JSON.parse(calls[0].body), previewPayload);

  calls.length = 0;
  replies = [confirmResponse];
  assert.deepEqual(await api.confirmManualOrderPreview(confirmPayload), confirmResponse.body);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/workbench/manual_order/confirm');
  assert.deepEqual(JSON.parse(calls[0].body), confirmPayload);
  assert.equal(calls.some((call) => call.path === '/api/workbench/manual_order'), false);

  for (const limit of [undefined, null, '', '   ']) {
    calls.length = 0;
    replies = [accepted];
    await api.replaceOrder('original', 100, limit, 'replace-intent');
    assert.equal(calls.length, 1);
    assert.equal(calls[0].path, '/api/workbench/replace_order');
    assert.equal(Object.hasOwn(JSON.parse(calls[0].body), 'limit_price'), false);
  }
  for (const limit of ['10.50', '0', 0, false, 'NaN']) {
    calls.length = 0;
    replies = [accepted];
    await api.replaceOrder('original', 100, limit, 'replace-explicit');
    assert.equal(JSON.parse(calls[0].body).limit_price, limit);
  }
} finally {
  delete globalThis.fetch;
  delete globalThis.window;
}
console.log('manual order API: direct submit removed, preview/confirm routes retained, replace price handling passed');
