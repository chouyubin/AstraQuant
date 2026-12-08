const assert = require('node:assert/strict');
const {accountLabel} = require('../../src/aq_next/static/js/pages/account-context.js');
assert.equal(accountLabel({status:'MANAGED', account:{name:'A', account_id:'paper-account-'+'a'.repeat(32)}}), 'A · aaaaaaaa');
assert.equal(accountLabel({status:'MANAGED', account:{name:'B', account_id:'paper-account-'+'b'.repeat(32)}}), 'B · bbbbbbbb');
assert.equal(accountLabel({status:'PROFILE_ONLY', catalog_status:'NOT_VERIFIED',
  account:{account_id:'paper-account-'+'c'.repeat(32)},
  identity_validation:{profile_lease:'VERIFIED', account_setup:'VERIFIED',
    configuration:'VERIFIED', assembly:'VERIFIED'}}), '当前账户（目录状态未核验） · cccccccc');
assert.equal(accountLabel({status:'LEGACY', account:null}), '当前档案（未纳入目录）');
assert.equal(accountLabel({status:'UNBOUND', account:null}), '未绑定账户');
assert.equal(accountLabel({status:'MANAGED', account:{name:'A', account_id:'wrong'}}), '账户身份暂无法确认');
console.log('PASS host-bound account label and unknown fallback');

function deferred() {
  let resolve;
  let settled = false;
  const promise = new Promise((yes) => { resolve = (value) => { settled = true; yes(value); }; });
  return {promise, resolve(value) { if (!settled) resolve(value); }, get settled() { return settled; }};
}

function profileOnly(accountId) {
  return {
    status: 'PROFILE_ONLY', catalog_status: 'NOT_VERIFIED',
    account: {account_id: accountId},
    identity_validation: {
      profile_lease: 'VERIFIED', account_setup: 'VERIFIED',
      configuration: 'VERIFIED', assembly: 'VERIFIED',
    },
  };
}

function loadLiveContext() {
  const listeners = {};
  const pending = [];
  const label = {textContent: ''};
  const document = {title: '', getElementById: () => label};
  const window = {addEventListener: (name, callback) => { listeners[name] = callback; }};
  const previous = {
    document: globalThis.document, window: globalThis.window, fetch: globalThis.fetch,
  };
  globalThis.document = document;
  globalThis.window = window;
  globalThis.fetch = () => {
    const request = deferred();
    pending.push(request);
    return request.promise;
  };
  const modulePath = require.resolve('../../src/aq_next/static/js/pages/account-context.js');
  delete require.cache[modulePath];
  require(modulePath);
  return {
    document, label, listeners, pending, modulePath, previous,
    publishWorkbench(accountId) {
      listeners['aqn:workbench']({detail: {
        state: {account_setup: {account: {account_id: accountId}}},
      }});
    },
    restore() {
      delete require.cache[modulePath];
      for (const key of ['document', 'window', 'fetch']) {
        if (previous[key] === undefined) delete globalThis[key];
        else globalThis[key] = previous[key];
      }
    },
  };
}

async function flushResponses() {
  for (let index = 0; index < 5; index += 1) await Promise.resolve();
  await new Promise((resolve) => setImmediate(resolve));
}

async function testProfileOnlyIdentityContinuity() {
  const a = 'paper-account-' + 'a'.repeat(32);
  const b = 'paper-account-' + 'b'.repeat(32);

  const mismatch = loadLiveContext();
  try {
    mismatch.publishWorkbench(a);
    mismatch.pending[1].resolve({ok: true, json: async () => profileOnly(b)});
    await flushResponses();
    assert.equal(mismatch.label.textContent, '账户身份暂无法确认；重新连接后会重试');
    mismatch.pending[0].resolve({ok: true, json: async () => profileOnly(a)});
    await flushResponses();
  } finally {
    for (const request of mismatch.pending) {
      request.resolve({ok: true, json: async () => profileOnly(a)});
    }
    await flushResponses();
    mismatch.restore();
  }

  const delayed = loadLiveContext();
  try {
    delayed.publishWorkbench(a);
    delayed.pending[1].resolve({ok: true, json: async () => profileOnly(a)});
    await flushResponses();
    assert.equal(delayed.label.textContent, '当前账户（目录状态未核验） · aaaaaaaa');

    delayed.publishWorkbench(b);
    delayed.pending[2].resolve({ok: true, json: async () => profileOnly(b)});
    await flushResponses();
    assert.equal(delayed.label.textContent, '当前账户（目录状态未核验） · bbbbbbbb');

    delayed.pending[0].resolve({ok: true, json: async () => profileOnly(a)});
    await flushResponses();
    assert.equal(delayed.label.textContent, '当前账户（目录状态未核验） · bbbbbbbb');
  } finally {
    for (const request of delayed.pending) {
      request.resolve({ok: true, json: async () => profileOnly(b)});
    }
    await flushResponses();
    delayed.restore();
  }
}

testProfileOnlyIdentityContinuity().then(() => {
  console.log('PASS PROFILE_ONLY identity mismatch and delayed-response continuity');
}).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
