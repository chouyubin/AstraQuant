import assert from 'node:assert/strict';
import { test } from 'node:test';

class Element {
  constructor(ownerDocument = null) {
    this.ownerDocument = ownerDocument;
    this.children = [];
    this.listeners = new Map();
    this.attributes = {};
    this.dataset = {};
    this.className = '';
    this.text = '';
    this.value = '';
    this.disabled = false;
    this.hidden = false;
    this.parentElement = null;
    this._id = '';
  }

  set id(value) {
    this._id = String(value);
    if (this.ownerDocument) this.ownerDocument.elements.set(this._id, this);
  }

  get id() { return this._id; }

  set textContent(value) {
    this.text = String(value ?? '');
    for (const child of this.children) child.parentElement = null;
    this.children = [];
  }

  get textContent() {
    return this.text + this.children.map((child) => child.textContent || '').join('');
  }

  append(...children) {
    for (const child of children) {
      if (!child || typeof child !== 'object') continue;
      if (child.parentElement) {
        const index = child.parentElement.children.indexOf(child);
        if (index >= 0) child.parentElement.children.splice(index, 1);
      }
      child.parentElement = this;
      this.children.push(child);
    }
  }

  replaceChildren(...children) {
    for (const child of this.children) child.parentElement = null;
    this.children = [];
    this.text = '';
    this.append(...children);
  }

  addEventListener(type, listener) {
    const handlers = this.listeners.get(type) || [];
    handlers.push(listener);
    this.listeners.set(type, handlers);
  }

  click() { this.clickCount = (this.clickCount || 0) + 1; }

  remove() {
    if (!this.parentElement) return;
    const index = this.parentElement.children.indexOf(this);
    if (index >= 0) this.parentElement.children.splice(index, 1);
    this.parentElement = null;
  }
}

function sourceSummary(sourceId, pluginId = 'prices-plugin') {
  return {
    source_id: sourceId,
    plugin_id: pluginId,
    active_version: '1.2.0',
    created_at: '2026-10-20T01:00:00Z',
    result_digest: 'sha256-summary',
  };
}

function sourceDetail(sourceId, pluginId = 'prices-plugin') {
  return {
    source: {
      source_id: sourceId,
      plugin_id: pluginId,
      active_version: '1.2.0',
      created_at: '2026-10-20T01:00:00Z',
      result_digest: 'sha256-full-result',
      result: { rows: [{ symbol: '600000.SH', close: 10.25 }], note: '完整结果' },
      source_state: 'UNVERIFIED_LOCAL_PLUGIN',
      paper_data_eligible: false,
      execution_authority: false,
      package_digest: 'sha256-package',
    },
  };
}

function findElement(root, predicate) {
  if (!root) return null;
  if (predicate(root)) return root;
  for (const child of root.children || []) {
    const found = findElement(child, predicate);
    if (found) return found;
  }
  return null;
}

async function settle() {
  for (let index = 0; index < 5; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function click(element) {
  return element?.listeners.get('click')?.[0]?.({ currentTarget: element });
}

test('Settings plugin source history pages, reads, exports, and invalidates safely', async () => {
  const original = {
    document: globalThis.document,
    window: globalThis.window,
    fetch: globalThis.fetch,
    createObjectURL: Object.getOwnPropertyDescriptor(URL, 'createObjectURL'),
    revokeObjectURL: Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL'),
  };
  const elements = new Map();
  const calls = [];
  const blobs = [];
  const createdUrls = [];
  const revokedUrls = [];
  const firstSource = sourceSummary('source/first:unsafe');
  const secondSource = sourceSummary('source-second', 'weather-plugin');
  let failSecondDetail = true;
  let deferFirstDetail = false;
  let resolveFirstDetail = null;
  const runResponses = [
    {
      source_saved: false,
      source_save_error: 'PLUGIN_SOURCE_PERSIST_FAILED',
      result: { rows: [{ symbol: '600000.SH' }] },
    },
    {
      source_saved: true,
      source_id: 'source-saved-after-read',
      result: { rows: [{ symbol: '600000.SH' }] },
    },
  ];

  const body = new Element();
  body.append = function appendAndRemember(...children) {
    for (const child of children) {
      if (child?.download) this.lastDownloadAnchor = child;
    }
    Element.prototype.append.call(this, ...children);
  };
  const document = {
    elements,
    body,
    createElement() { return new Element(document); },
    getElementById(id) { return elements.get(id) || null; },
  };
  globalThis.document = document;
  globalThis.window = { __AQN_TOKEN: 'test-token' };
  const ids = [
    'data-plugin-package', 'data-plugin-preview', 'data-plugin-confirm',
    'data-plugin-preview-status', 'data-plugin-preview-details', 'data-plugin-status',
    'data-plugin-installed-list', 'data-plugin-read-id', 'data-plugin-read-parameters',
    'data-plugin-read-result', 'data-plugin-refresh', 'data-plugin-run',
    'data-plugin-source-status', 'data-plugin-source-page-status', 'data-plugin-source-list',
    'data-plugin-source-detail-status', 'data-plugin-source-detail',
    'data-plugin-source-export', 'data-plugin-source-refresh',
    'data-plugin-source-previous', 'data-plugin-source-next',
  ];
  for (const id of ids) {
    const element = new Element(document);
    element.id = id;
    elements.set(id, element);
  }
  elements.get('data-plugin-read-parameters').value = '{}';
  elements.get('data-plugin-source-export').textContent = '下载完整 JSON';

  const ok = (body) => ({ ok: true, status: 200, json: async () => body });
  const fail = (code) => ({ ok: false, status: 503, json: async () => ({ code }) });
  globalThis.fetch = async (url, init = {}) => {
    const body = init.body ? JSON.parse(init.body) : null;
    calls.push({ url, body });
    if (url === '/api/workbench/data_plugin_list_sources') {
      return ok(body.cursor === 'cursor-page-2'
        ? { sources: [secondSource], next_cursor: null }
        : { sources: [firstSource], next_cursor: 'cursor-page-2' });
    }
    if (url === '/api/workbench/data_plugin_get_source') {
      if (body.source_id === secondSource.source_id && failSecondDetail) {
        failSecondDetail = false;
        return fail('PLUGIN_SOURCE_DETAIL_UNAVAILABLE');
      }
      if (body.source_id === firstSource.source_id && deferFirstDetail) {
        deferFirstDetail = false;
        return new Promise((resolve) => {
          resolveFirstDetail = () => resolve(ok(sourceDetail(body.source_id)));
        });
      }
      return ok(sourceDetail(body.source_id));
    }
    if (url === '/api/workbench/data_plugin_run_readonly') {
      return ok(runResponses.shift());
    }
    throw new Error('Unexpected request: ' + url);
  };
  Object.defineProperty(URL, 'createObjectURL', {
    configurable: true,
    writable: true,
    value(blob) {
      blobs.push(blob);
      const url = 'blob:plugin-source-' + createdUrls.length;
      createdUrls.push(url);
      return url;
    },
  });
  Object.defineProperty(URL, 'revokeObjectURL', {
    configurable: true,
    writable: true,
    value(url) { revokedUrls.push(url); },
  });

  try {
    const { bindDataPlugins, updateDataPluginContext } =
      await import('../src/aq_next/static/js/data-plugins.js');
    bindDataPlugins();
    updateDataPluginContext({
      stage: 'ACCOUNT_SETUP_NOT_READY',
      account_setup: { account: { account_id: 'account-a' } },
    });
    assert.equal(calls.length, 0, 'binding and workbench context updates do not read or run plugins');

    await click(elements.get('data-plugin-source-refresh'));
    await settle();
    const listCalls = () => calls.filter((call) => call.url === '/api/workbench/data_plugin_list_sources');
    assert.deepEqual(listCalls()[0].body, { limit: 32 });
    assert.match(elements.get('data-plugin-source-list').textContent, /source\/first:unsafe/);
    assert.match(elements.get('data-plugin-source-page-status').textContent, /第 1 页/);
    assert.equal(calls.some((call) => call.url.includes('run_readonly')), false);

    const openFirst = findElement(
      elements.get('data-plugin-source-list'),
      (element) => element.textContent === '读取完整详情',
    );
    await click(openFirst);
    await settle();
    const detailCalls = () => calls.filter((call) => call.url === '/api/workbench/data_plugin_get_source');
    assert.deepEqual(detailCalls()[0].body, { source_id: firstSource.source_id });
    assert.match(elements.get('data-plugin-source-detail').textContent, /"source_state": "UNVERIFIED_LOCAL_PLUGIN"/);
    assert.match(elements.get('data-plugin-source-detail').textContent, /"paper_data_eligible": false/);
    assert.equal(elements.get('data-plugin-source-export').hidden, false);

    await click(elements.get('data-plugin-source-export'));
    await settle();
    const exportButton = elements.get('data-plugin-source-export');
    const downloadAnchor = document.body.lastDownloadAnchor;
    assert.equal(createdUrls.length, 1);
    assert.equal(exportButton.disabled, false);
    assert.match(elements.get('data-plugin-source-status').textContent, /已请求浏览器下载/);
    assert.doesNotMatch(elements.get('data-plugin-source-status').textContent, /已保存/);
    const exportedDto = JSON.parse(await blobs[0].text());
    assert.deepEqual(exportedDto, sourceDetail(firstSource.source_id));
    assert.match(exportButton.textContent, /JSON/);
    assert.equal(
      downloadAnchor.download,
      'plugin-source-prices-plugin-1.2.0-source_first_unsafe.json',
    );
    assert.equal(downloadAnchor.parentElement, null, 'temporary download anchor is removed after click');

    await click(elements.get('data-plugin-source-next'));
    await settle();
    assert.deepEqual(listCalls()[1].body, { limit: 32, cursor: 'cursor-page-2' });
    assert.match(elements.get('data-plugin-source-list').textContent, /source-second/);
    assert.match(elements.get('data-plugin-source-page-status').textContent, /第 2 页/);
    assert.equal(exportButton.hidden, true, 'changing source pages invalidates the old detail export');
    assert.deepEqual(revokedUrls, ['blob:plugin-source-0']);

    await click(elements.get('data-plugin-source-previous'));
    await settle();
    assert.deepEqual(listCalls()[2].body, { limit: 32 });
    assert.match(elements.get('data-plugin-source-page-status').textContent, /第 1 页/);
    await click(elements.get('data-plugin-source-next'));
    await settle();
    const openSecond = findElement(
      elements.get('data-plugin-source-list'),
      (element) => element.textContent === '读取完整详情',
    );
    await click(openSecond);
    await settle();
    assert.deepEqual(detailCalls()[1].body, { source_id: secondSource.source_id });
    assert.equal(exportButton.hidden, true, 'a failed new detail read cannot leave an old export available');
    assert.match(elements.get('data-plugin-source-detail-status').textContent, /PLUGIN_SOURCE_DETAIL_UNAVAILABLE/);

    updateDataPluginContext({
      stage: 'ACCOUNT_SETUP_NOT_READY',
      account_setup: { account: { account_id: 'account-b' } },
    });
    assert.equal(elements.get('data-plugin-source-detail').textContent, '');
    assert.equal(elements.get('data-plugin-source-page-status').textContent, '来源历史尚未读取。');
    assert.match(elements.get('data-plugin-source-status').textContent, /上下文已变化/);

    await click(elements.get('data-plugin-source-refresh'));
    await settle();
    deferFirstDetail = true;
    const openAfterContextChange = findElement(
      elements.get('data-plugin-source-list'),
      (element) => element.textContent === '读取完整详情',
    );
    const pendingDetail = click(openAfterContextChange);
    for (let index = 0; index < 4 && !resolveFirstDetail; index += 1) await new Promise((resolve) => setImmediate(resolve));
    assert.equal(typeof resolveFirstDetail, 'function');
    updateDataPluginContext({
      stage: 'ACCOUNT_SETUP_NOT_READY',
      account_setup: { account: { account_id: 'account-c' } },
    });
    resolveFirstDetail();
    await pendingDetail;
    await settle();
    assert.equal(elements.get('data-plugin-source-detail').textContent, '');
    assert.equal(exportButton.hidden, true, 'late detail responses cannot repopulate a changed account context');

    const readSelect = elements.get('data-plugin-read-id');
    readSelect.value = 'prices-plugin';
    await click(elements.get('data-plugin-run'));
    await settle();
    const runResult = elements.get('data-plugin-read-result').textContent;
    assert.match(runResult, /未归档/);
    assert.match(runResult, /PLUGIN_SOURCE_PERSIST_FAILED/);
    assert.equal(listCalls().length, 5, 'running a plugin does not silently refresh source history');

    await click(elements.get('data-plugin-run'));
    await settle();
    assert.match(elements.get('data-plugin-read-result').textContent, /source-saved-after-read/);
    assert.equal(listCalls().length, 5);
    assert.equal(
      calls.filter((call) => call.url === '/api/workbench/data_plugin_run_readonly').length,
      2,
    );
  } finally {
    if (original.document === undefined) delete globalThis.document;
    else globalThis.document = original.document;
    if (original.window === undefined) delete globalThis.window;
    else globalThis.window = original.window;
    if (original.fetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = original.fetch;
    if (original.createObjectURL) Object.defineProperty(URL, 'createObjectURL', original.createObjectURL);
    else delete URL.createObjectURL;
    if (original.revokeObjectURL) Object.defineProperty(URL, 'revokeObjectURL', original.revokeObjectURL);
    else delete URL.revokeObjectURL;
  }
});
