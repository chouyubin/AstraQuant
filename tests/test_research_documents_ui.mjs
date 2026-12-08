import assert from 'node:assert/strict';
import test from 'node:test';
import { mountResearchDocuments, researchDocumentsApi } from '../src/aq_next/static/js/research-documents.js';

class Element {
  constructor() { this.children = []; this.listeners = {}; this.textContent = ''; }
  addEventListener(type, handler) { this.listeners[type] = handler; }
  fire(type) { return this.listeners[type]?.({ preventDefault() {} }); }
  querySelector() { return this.submit ??= new Element(); }
  append(...children) { this.children.push(...children); }
  replaceChildren() { this.children = []; }
  focus() {}
  reset() {}
}

test('资料 panel imports real bytes, displays hit provenance as text, and confirms index-only removal', async () => {
  const selectors = new Map();
  const root = new Element();
  root.ownerDocument = { createElement: () => new Element() };
  root.querySelector = selector => {
    if (!selectors.has(selector)) selectors.set(selector, new Element());
    return selectors.get(selector);
  };
  const file = new File(['这是本地资料'], '季度资料.md');
  root.querySelector('[data-doc-import]').elements = { file: { files: [file] } };
  root.querySelector('[data-doc-search]').elements = { query: { value: '  季度  ', focus() {} } };
  const row = { document_id: 'doc-1', title: '季度资料.md', page: 2, first_line: 3, last_line: 4, snippet: '<b>本地命中</b>' };
  const calls = [];
  const originalFetch = globalThis.fetch;
  globalThis.window = { __AQN_TOKEN: 'fixture-only' };
  globalThis.fetch = async (url, request) => {
    calls.push({ url, request });
    if (url.endsWith('_import')) return { ok: true, json: async () => ({ document: { id: row.document_id, title: row.title } }) };
    if (url.endsWith('_search')) return { ok: true, json: async () => ({ references: [row, row] }) };
    if (url.endsWith('_delete')) return { ok: true, json: async () => ({ deleted: true }) };
    throw new Error('UNEXPECTED_REQUEST');
  };
  const dispose = mountResearchDocuments(root, { api: researchDocumentsApi });
  try {
    assert.match(root.innerHTML, /不把资料发给模型。移除只删除索引，不删除原文件/);
    root.querySelector('[data-doc-import]').elements.file.files = [new File([new Uint8Array(8 * 1024 * 1024 + 1)], '太大.txt')];
    await root.querySelector('[data-doc-import]').fire('submit');
    assert.equal(calls.length, 0);
    root.querySelector('[data-doc-import]').elements.file.files = [file];
    await root.querySelector('[data-doc-import]').fire('submit');
    assert.equal(calls[0].url, '/api/workbench/research_documents_import');
    assert.equal(calls[0].request.body, file);
    assert.equal(calls[0].request.headers['Content-Type'], 'application/octet-stream');
    assert.equal(calls[0].request.headers['X-AQN-Document-Filename'], encodeURIComponent(file.name));
    assert.equal(calls[0].request.headers['X-AQN-CSRF'], 'fixture-only');
    await root.querySelector('[data-doc-search]').fire('submit');
    assert.equal(calls[1].url, '/api/workbench/research_documents_search');
    assert.deepEqual(JSON.parse(calls[1].request.body), { query: '季度' });
    const list = root.querySelector('[data-doc-results]');
    const [title, location, snippet, remove] = list.children[0].children;
    assert.equal(title.textContent, row.title);
    assert.equal(location.textContent, '第 2 页 · 第 3–4 行');
    assert.equal(snippet.textContent, row.snippet);
    assert.equal(snippet.innerHTML, undefined);
    remove.fire('click');
    assert.match(root.querySelector('[data-doc-remove-text]').textContent, /原文件不会删除/);
    assert.equal(calls.length, 2);
    await root.querySelector('[data-doc-remove]').fire('submit');
    assert.equal(calls[2].url, '/api/workbench/research_documents_delete');
    assert.deepEqual(JSON.parse(calls[2].request.body), { document_id: 'doc-1' });
    assert.equal(list.children.length, 0);
    assert.match(root.querySelector('[data-doc-status]').textContent, /索引已移除，原文件未更改/);
  } finally {
    dispose();
    globalThis.fetch = originalFetch;
    delete globalThis.window;
  }
});
