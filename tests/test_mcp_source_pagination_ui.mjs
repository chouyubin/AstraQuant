import assert from 'node:assert/strict';
import { test } from 'node:test';

class Element {
  constructor(ownerDocument = null) {
    this.ownerDocument = ownerDocument;
    this.children = [];
    this.listeners = new Map();
    this.dataset = {};
    this.style = {};
    this.attributes = {};
    this.className = '';
    this.text = '';
    this.value = '';
    this.disabled = false;
    this.hidden = false;
    this.checked = false;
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

  insertBefore(child, reference) {
    const index = this.children.indexOf(reference);
    if (index < 0) this.append(child);
    else {
      if (child.parentElement) {
        const oldIndex = child.parentElement.children.indexOf(child);
        if (oldIndex >= 0) child.parentElement.children.splice(oldIndex, 1);
      }
      child.parentElement = this;
      this.children.splice(index, 0, child);
    }
  }

  addEventListener(type, listener) {
    const handlers = this.listeners.get(type) || [];
    handlers.push(listener);
    this.listeners.set(type, handlers);
  }

  setAttribute(name, value) { this.attributes[name] = String(value); }

  click() { this.clickCount = (this.clickCount || 0) + 1; }

  remove() {
    if (!this.parentElement) return;
    const index = this.parentElement.children.indexOf(this);
    if (index >= 0) this.parentElement.children.splice(index, 1);
    this.parentElement = null;
  }
}

function source(id, serverId) {
  return {
    schema: 'AQN-MCP-RESEARCH-SOURCE/1',
    source_id: id,
    server_id: serverId,
    tool_name: 'read_report',
    arguments: { report: 'latest' },
    result: `Result for ${id}`,
    result_digest: `digest-${id.slice(-4)}`,
    result_bytes: 123,
    truncated: false,
    created_at: '2026-10-19T09:00:00+00:00',
    unverified: true,
    paper_data_eligible: false,
    execution_authority: false,
  };
}

function findElement(root, predicate) {
  if (predicate(root)) return root;
  for (const child of root.children || []) {
    const result = findElement(child, predicate);
    if (result) return result;
  }
  return null;
}

async function settle() {
  for (let index = 0; index < 5; index += 1) await new Promise((resolve) => setImmediate(resolve));
}

function click(element) {
  return element.listeners.get('click')?.[0]?.({ currentTarget: element });
}

test('MCP source directory uses bounded cursors, preserves pages on failure, and resets by server context', async () => {
  const original = {
    document: globalThis.document,
    window: globalThis.window,
    fetch: globalThis.fetch,
  };
  const elements = new Map();
  const calls = [];
  const serverA = {
    server_id: 'research-a', display_name: 'Research A', transport: 'http', enabled: true,
    base_url: 'https://research-a.example', network: 'REMOTE', http_auth_mode: 'NONE',
    allowed_tools: [], env_keys: [],
  };
  const serverB = {
    server_id: 'research-b', display_name: 'Research B', transport: 'http', enabled: true,
    base_url: 'https://research-b.example', network: 'REMOTE', http_auth_mode: 'NONE',
    allowed_tools: [], env_keys: [],
  };
  const newest = source(`mcp-src-${'a'.repeat(32)}`, 'research-a');
  const middle = source(`mcp-src-${'b'.repeat(32)}`, 'research-a');
  const oldest = source(`mcp-src-${'c'.repeat(32)}`, 'research-b');
  const sourceById = new Map([newest, middle, oldest].map((item) => [item.source_id, item]));
  let failNextList = false;
  let deferNextList = false;
  let resolveDeferredList = null;

  const document = {
    elements,
    createElement() { return new Element(document); },
    getElementById(id) { return elements.get(id) || null; },
  };
  globalThis.document = document;
  globalThis.window = { __AQN_TOKEN: 'test-token' };

  const ids = [
    'mcp-refresh', 'mcp-selected-server', 'mcp-status', 'mcp-server-list',
    'mcp-source-refresh', 'mcp-source-list', 'mcp-source-detail',
  ];
  for (const id of ids) {
    const element = new Element(document);
    element.id = id;
    elements.set(id, element);
  }
  elements.get('mcp-refresh').dataset.mcpBound = 'false';
  elements.get('mcp-selected-server').value = 'research-a';
  const sourceSection = new Element(document);
  const sourceList = elements.get('mcp-source-list');
  const sourceDetail = elements.get('mcp-source-detail');
  sourceList.append(Object.assign(new Element(document), { text: '来源目录需点击读取。' }));
  sourceSection.append(sourceList, sourceDetail);

  const ok = (body) => ({ ok: true, status: 200, json: async () => body });
  const fail = (code) => ({ ok: false, status: 503, json: async () => ({ code }) });
  const sourcePage = (cursor) => {
    if (cursor === 'cursor-older') return { sources: [middle], next_cursor: 'cursor-oldest', paper_data_eligible: false };
    if (cursor === 'cursor-oldest') return { sources: [oldest], next_cursor: null, paper_data_eligible: false };
    return { sources: [newest], next_cursor: 'cursor-older', paper_data_eligible: false };
  };

  globalThis.fetch = async (url, init = {}) => {
    const body = init.body ? JSON.parse(init.body) : null;
    calls.push({ url, method: init.method || 'GET', body });
    if (url === '/api/workbench/mcp_list') return ok({ servers: [serverA, serverB] });
    if (url === '/api/workbench/mcp_list_sources') {
      if (deferNextList) {
        deferNextList = false;
        return new Promise((resolve) => {
          resolveDeferredList = () => resolve(ok(sourcePage(body.cursor ?? null)));
        });
      }
      if (failNextList) {
        failNextList = false;
        return fail('MCP_SOURCE_DIRECTORY_UNAVAILABLE');
      }
      return ok(sourcePage(body.cursor ?? null));
    }
    if (url === '/api/workbench/mcp_get_source') {
      return ok({ source: sourceById.get(body.source_id), paper_data_eligible: false });
    }
    throw new Error(`Unexpected request: ${url}`);
  };

  try {
    const { bindMcpData } = await import('../src/aq_next/static/js/mcp-data.js');
    bindMcpData();
    assert.equal(calls.length, 0, 'binding the UI must not read sources or connect to an MCP server');

    await click(elements.get('mcp-refresh'));
    await settle();
    assert.deepEqual(calls.map((call) => call.url), ['/api/workbench/mcp_list']);

    await click(elements.get('mcp-source-refresh'));
    await settle();
    let listCalls = calls.filter((call) => call.url === '/api/workbench/mcp_list_sources');
    assert.equal(listCalls.length, 1, 'only the explicitly requested first cursor page is read');
    assert.deepEqual(listCalls[0].body, { limit: 64 });
    assert.match(sourceList.textContent, new RegExp(newest.source_id));
    assert.match(sourceList.textContent, /unverified=true/);
    assert.match(sourceList.textContent, /paper_data_eligible=false/);
    assert.match(elements.get('mcp-source-page-status').textContent, /第 1 页/);
    assert.match(elements.get('mcp-source-page-status').textContent, /还有更早来源/);

    const openNewest = findElement(sourceList, (element) => element.textContent === `打开 ${newest.source_id}`);
    await click(openNewest);
    await settle();
    assert.match(sourceDetail.textContent, new RegExp(newest.source_id));
    assert.match(sourceDetail.textContent, /"unverified": true/);
    assert.match(sourceDetail.textContent, /"paper_data_eligible": false/);

    failNextList = true;
    await click(elements.get('mcp-source-next'));
    await settle();
    listCalls = calls.filter((call) => call.url === '/api/workbench/mcp_list_sources');
    assert.deepEqual(listCalls[1].body, { limit: 64, cursor: 'cursor-older' });
    assert.match(sourceList.textContent, new RegExp(newest.source_id), 'a failed next-page request must retain the visible page');
    assert.match(elements.get('mcp-source-page-status').textContent, /第 1 页/);

    await click(elements.get('mcp-source-next'));
    await settle();
    assert.match(sourceList.textContent, new RegExp(middle.source_id));
    assert.match(elements.get('mcp-source-page-status').textContent, /第 2 页/);
    const openMiddle = findElement(sourceList, (element) => element.textContent === `打开 ${middle.source_id}`);
    await click(openMiddle);
    await settle();
    assert.match(sourceDetail.textContent, new RegExp(middle.source_id));

    await click(elements.get('mcp-source-next'));
    await settle();
    assert.match(sourceList.textContent, new RegExp(oldest.source_id), 'the last cursor page exposes the earliest source');
    assert.match(elements.get('mcp-source-page-status').textContent, /已到最早来源/);
    assert.match(sourceDetail.textContent, new RegExp(middle.source_id), 'previously opened source details remain available while paging');
    await click(elements.get('mcp-source-previous'));
    await settle();
    assert.match(sourceList.textContent, new RegExp(middle.source_id));

    const serverSelect = elements.get('mcp-selected-server');
    serverSelect.value = 'research-b';
    serverSelect.listeners.get('change')[0]();
    assert.doesNotMatch(sourceList.textContent, new RegExp(middle.source_id), 'server context changes clear old cursor-page contents');
    assert.equal(sourceDetail.textContent, '', 'details from the previous server context are not shown under the new context');
    assert.match(sourceList.textContent, /上下文已变化/);
    assert.match(elements.get('mcp-source-page-status').textContent, /尚未读取/);

    deferNextList = true;
    await click(elements.get('mcp-source-refresh'));
    for (let index = 0; index < 3 && !resolveDeferredList; index += 1) await new Promise((resolve) => setImmediate(resolve));
    assert.equal(typeof resolveDeferredList, 'function');
    serverSelect.value = 'research-a';
    serverSelect.listeners.get('change')[0]();
    resolveDeferredList();
    await settle();
    assert.match(sourceList.textContent, /上下文已变化/);
    assert.doesNotMatch(sourceList.textContent, new RegExp(newest.source_id), 'a stale response cannot repopulate the prior server context');
    assert.equal(calls.some((call) => call.url === '/api/workbench/mcp_run'), false);
    assert.equal(calls.some((call) => call.url === '/api/workbench/mcp_discover'), false);
  } finally {
    if (original.document === undefined) delete globalThis.document;
    else globalThis.document = original.document;
    if (original.window === undefined) delete globalThis.window;
    else globalThis.window = original.window;
    if (original.fetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = original.fetch;
  }
});

test('complete source JSON export preserves the full DTO and invalidates on read or context changes', async () => {
  const original = {
    document: globalThis.document,
    window: globalThis.window,
    fetch: globalThis.fetch,
    createObjectURL: Object.getOwnPropertyDescriptor(URL, 'createObjectURL'),
    revokeObjectURL: Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL'),
  };
  const elements = new Map();
  const requests = [];
  const blobs = [];
  const createdUrls = [];
  const revokedUrls = [];
  const scheduled = [];
  const anchors = [];
  const serverA = {
    server_id: 'export-server-a', display_name: 'Export A', transport: 'http', enabled: true,
    base_url: 'https://export-a.example', network: 'REMOTE', http_auth_mode: 'NONE',
    allowed_tools: [], env_keys: [],
  };
  const serverB = {
    server_id: 'export-server-b', display_name: 'Export B', transport: 'http', enabled: true,
    base_url: 'https://export-b.example', network: 'REMOTE', http_auth_mode: 'NONE',
    allowed_tools: [], env_keys: [],
  };
  const fullDto = {
    ...source(`mcp-src-${'d'.repeat(32)}`, serverA.server_id),
    opaque_metadata: { preserved: true, tags: ['raw', 'complete'] },
    nested_extension: { version: 2, values: [null, 7, 'keep'] },
  };
  const summary = {
    source_id: fullDto.source_id,
    server_id: fullDto.server_id,
    tool_name: fullDto.tool_name,
    result_digest: fullDto.result_digest,
    result_bytes: fullDto.result_bytes,
    created_at: fullDto.created_at,
    unverified: fullDto.unverified,
    paper_data_eligible: false,
  };
  let failNextGet = false;
  let deferNextGet = false;
  let resolveDeferredGet = null;
  const document = {
    elements,
    body: new Element(null),
    createElement(tag) {
      const element = new Element(document);
      if (tag === 'a') anchors.push(element);
      return element;
    },
    getElementById(id) { return elements.get(id) || null; },
  };
  document.body.ownerDocument = document;
  globalThis.document = document;
  globalThis.window = {
    __AQN_TOKEN: 'test-token',
    setTimeout(callback, delay) { scheduled.push({ callback, delay }); return scheduled.length; },
  };
  URL.createObjectURL = (blob) => {
    blobs.push(blob);
    const url = `blob:source-export-${blobs.length}`;
    createdUrls.push(url);
    return url;
  };
  URL.revokeObjectURL = (url) => { revokedUrls.push(url); };

  for (const id of [
    'mcp-refresh', 'mcp-selected-server', 'mcp-status', 'mcp-server-list',
    'mcp-source-refresh', 'mcp-source-list', 'mcp-source-detail',
  ]) {
    const element = new Element(document);
    element.id = id;
    elements.set(id, element);
  }
  elements.get('mcp-refresh').dataset.mcpBound = 'false';
  elements.get('mcp-selected-server').value = serverA.server_id;
  const sourceSection = new Element(document);
  const sourceList = elements.get('mcp-source-list');
  const sourceDetail = elements.get('mcp-source-detail');
  sourceSection.append(sourceList, sourceDetail);

  const ok = (body) => ({ ok: true, status: 200, json: async () => body });
  const fail = (code) => ({ ok: false, status: 503, json: async () => ({ code }) });
  globalThis.fetch = async (url, init = {}) => {
    const body = init.body ? JSON.parse(init.body) : null;
    requests.push({ url, body });
    if (url === '/api/workbench/mcp_list') return ok({ servers: [serverA, serverB] });
    if (url === '/api/workbench/mcp_list_sources') {
      return ok({ sources: [summary], next_cursor: null, paper_data_eligible: false });
    }
    if (url === '/api/workbench/mcp_get_source') {
      if (deferNextGet) {
        deferNextGet = false;
        return new Promise((resolve) => {
          resolveDeferredGet = () => resolve(ok({ source: fullDto, paper_data_eligible: false }));
        });
      }
      if (failNextGet) {
        failNextGet = false;
        return fail('MCP_SOURCE_NOT_FOUND');
      }
      return ok({ source: fullDto, paper_data_eligible: false });
    }
    throw new Error(`Unexpected request: ${url}`);
  };

  try {
    const { bindMcpData } = await import('../src/aq_next/static/js/mcp-data.js');
    bindMcpData();
    await click(elements.get('mcp-refresh'));
    await settle();
    await click(elements.get('mcp-source-refresh'));
    await settle();
    const open = findElement(sourceList, (element) => element.textContent === `打开 ${fullDto.source_id}`);
    const exportButton = elements.get('mcp-source-export');
    assert.ok(open);
    assert.ok(exportButton);
    assert.equal(exportButton.hidden, true);
    assert.equal(exportButton.disabled, true);

    await click(open);
    await settle();
    assert.equal(exportButton.hidden, false);
    assert.equal(exportButton.disabled, false);
    assert.equal(JSON.parse(sourceDetail.textContent).opaque_metadata.preserved, true);

    await click(exportButton);
    assert.equal(blobs.length, 1);
    assert.deepEqual(JSON.parse(await blobs[0].text()), fullDto, 'the downloaded JSON is the complete source DTO, including unprojected fields');
    const anchor = anchors[0];
    assert.ok(anchor);
    assert.match(anchor.download, /^mcp-source-[A-Za-z0-9._-]+\.json$/);
    assert.equal(anchor.clickCount, 1);
    assert.equal(document.body.children.length, 0, 'the temporary download link is removed');
    assert.match(elements.get('mcp-status').textContent, /已请求浏览器下载/);
    assert.doesNotMatch(elements.get('mcp-status').textContent, /已保存|保存成功/);
    assert.equal(scheduled.length, 1);
    assert.ok(scheduled[0].delay >= 1000, 'the object URL is revoked after a delay');
    assert.deepEqual(revokedUrls, [], 'the object URL is not revoked immediately after the click');
    scheduled[0].callback();
    assert.deepEqual(revokedUrls, [createdUrls[0]]);

    failNextGet = true;
    await click(open);
    await settle();
    assert.equal(exportButton.hidden, true, 'a failed detail read hides export of the previously read source');
    assert.equal(exportButton.disabled, true);
    assert.match(sourceDetail.textContent, /MCP_SOURCE_NOT_FOUND/);
    assert.equal(blobs.length, 1);

    await click(open);
    await settle();
    assert.equal(exportButton.hidden, false);
    deferNextGet = true;
    const pendingRead = click(open);
    for (let index = 0; index < 3 && !resolveDeferredGet; index += 1) await new Promise((resolve) => setImmediate(resolve));
    assert.equal(typeof resolveDeferredGet, 'function');
    assert.equal(exportButton.hidden, true, 'starting another detail read immediately invalidates the previous export');
    const serverSelect = elements.get('mcp-selected-server');
    serverSelect.value = serverB.server_id;
    serverSelect.listeners.get('change')[0]();
    assert.equal(sourceDetail.textContent, '', 'changing server context clears the displayed DTO');
    assert.equal(exportButton.hidden, true);
    resolveDeferredGet();
    await pendingRead;
    await settle();
    assert.equal(sourceDetail.textContent, '', 'a late detail response cannot restore data from the old server context');
    assert.equal(exportButton.hidden, true);
    assert.equal(exportButton.disabled, true);
    assert.equal(blobs.length, 1, 'stale or failed source details cannot request another download');
    assert.equal(requests.filter((request) => request.url === '/api/workbench/mcp_run').length, 0);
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
