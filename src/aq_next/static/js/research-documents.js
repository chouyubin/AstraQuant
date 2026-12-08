import { post } from './api.js';

export const RESEARCH_DOCUMENTS_CSS = '/design-system/research-documents.css';
const ROOT = '/api/workbench/research_documents_';
const MAX_BYTES = 8 * 1024 * 1024;

function checkFile(file) {
  if (!(file instanceof File) || !/\.(txt|md|pdf)$/i.test(file.name) || !file.size || file.size > MAX_BYTES) {
    throw new Error('请选择不超过 8 MiB 的非空 TXT、MD 或 PDF 文件。');
  }
}

export const researchDocumentsApi = {
  async importFile(file, { signal } = {}) {
    checkFile(file);
    const response = await fetch(ROOT + 'import', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/octet-stream',
        'X-AQN-CSRF': globalThis.window?.__AQN_TOKEN || '',
        'X-AQN-Document-Filename': encodeURIComponent(file.name),
      },
      body: file,
      signal,
    });
    const result = await response.json();
    if (!response.ok) throw Object.assign(new Error('DOCUMENT_IMPORT_FAILED'), { code: result?.code || result?.error });
    return result;
  },
  search(query, { signal } = {}) {
    return post(ROOT + 'search', { query }, { signal });
  },
  remove(documentId, { signal } = {}) {
    return post(ROOT + 'delete', { document_id: documentId }, { signal });
  },
};

/** Mount in a dedicated side-panel element; load RESEARCH_DOCUMENTS_CSS alongside the host styles. */
export function mountResearchDocuments(container, {
  api = researchDocumentsApi, readOnly = false, onSelectDocument, onRemoveDocument,
} = {}) {
  const importForm = readOnly ? '' : '<form data-doc-import><label>本地文件 <input name="file" type="file" accept=".txt,.md,.pdf" required></label>'
    + '<small>TXT、MD 或 PDF，最多 8 MiB</small><button type="submit" class="btn btn-sm">导入索引</button></form>';
  const removeForm = readOnly ? '' : '<form data-doc-remove hidden><p data-doc-remove-text></p>'
    + '<button type="submit" class="btn btn-sm">确认移除索引</button><button type="button" class="btn btn-sm" data-doc-cancel>取消</button></form>';
  container.innerHTML = '<details class="aqn-research-documents"><summary>资料</summary>'
    + (readOnly ? '<p>恢复档资料仅供本机只读搜索。无需启动模拟或连接模型。</p>'
      : '<p>在本机建立可搜索索引，不把资料发给模型。移除只删除索引，不删除原文件。</p>')
    + importForm
    + '<form data-doc-search><label>搜索本地资料 <input name="query" type="search" required></label>'
    + '<button type="submit" class="btn btn-sm">搜索</button></form>'
    + removeForm + '<p data-doc-status role="status"></p><ul data-doc-results></ul></details>';
  const node = selector => container.querySelector(selector);
  const doc = container.ownerDocument;
  const upload = node('[data-doc-import]');
  const search = node('[data-doc-search]');
  const remove = node('[data-doc-remove]');
  const status = node('[data-doc-status]');
  const results = node('[data-doc-results]');
  const controller = new AbortController();
  const options = { signal: controller.signal };
  let references = [];
  let searchQuery = '';
  let selected = null;
  let busy = false;

  function draw() {
    results.replaceChildren();
    for (const ref of references) {
      const li = doc.createElement('li');
      const title = doc.createElement('strong');
      title.textContent = ref.title;
      li.append(title);
      if (ref.page != null || ref.first_line != null) {
        const location = doc.createElement('small');
        const lines = ref.first_line == null ? '' : '第 ' + ref.first_line
          + (ref.last_line != null && ref.last_line !== ref.first_line ? '–' + ref.last_line : '') + ' 行';
        location.textContent = [ref.page == null ? '' : '第 ' + ref.page + ' 页', lines].filter(Boolean).join(' · ');
        li.append(location);
      }
      if (ref.snippet) {
        const snippet = doc.createElement('p');
        snippet.textContent = ref.snippet;
        li.append(snippet);
      }
      if (!readOnly && ref.document_id) {
        if (onSelectDocument) {
          const cite = doc.createElement('button');
          cite.type = 'button';
          cite.className = 'btn btn-sm';
          cite.textContent = '引用此资料';
          cite.setAttribute('aria-label', '引用此资料 ' + ref.title);
          cite.addEventListener('click', () => {
            if (!busy) status.textContent = onSelectDocument(ref, searchQuery);
          }, options);
          li.append(cite);
        }
        const button = doc.createElement('button');
        button.type = 'button';
        button.className = 'btn btn-sm';
        button.textContent = '移除索引';
        button.addEventListener('click', () => {
          if (busy) return;
          selected = ref;
          node('[data-doc-remove-text]').textContent = '移除「' + ref.title + '」的索引？原文件不会删除。';
          remove.hidden = false;
          remove.querySelector('[type="submit"]').focus();
        }, options);
        li.append(button);
      }
      results.append(li);
    }
  }

  function dismissRemove() {
    selected = null;
    if (remove) remove.hidden = true;
  }

  async function run(task, failure) {
    if (busy) return;
    busy = true;
    const buttons = [upload, search, remove].filter(Boolean).map(form => form.querySelector('[type="submit"]'));
    buttons.forEach(button => { button.disabled = true; });
    status.textContent = '正在处理…';
    try {
      await task();
    } catch (error) {
      if (!options.signal.aborted) {
        const ownerUnavailable = /^(PAPER_BOOTSTRAP_NOT_READY|DOCUMENT_LIBRARY_OWNER_UNAVAILABLE)\b/.test(error?.code || '');
        status.textContent = ownerUnavailable ? '当前桌面宿主尚未接通资料索引。' : failure;
      }
    } finally {
      busy = false;
      buttons.forEach(button => { button.disabled = false; });
    }
  }

  upload?.addEventListener('submit', event => {
    event.preventDefault();
    const file = upload.elements.file.files[0];
    try { checkFile(file); } catch (error) { status.textContent = error.message; return; }
    return run(async () => {
      dismissRemove();
      const result = await api.importFile(file, options);
      if (options.signal.aborted) return;
      const imported = result?.document;
      if (typeof imported?.id !== 'string' || !imported.id || typeof imported.title !== 'string') {
        throw new Error('DOCUMENT_IMPORT_NOT_CONFIRMED');
      }
      searchQuery = '';
      references = [{ title: imported.title, document_id: imported.id }];
      draw();
      upload.reset();
      status.textContent = '资料已导入，可搜索命中段落。';
    }, '导入未确认，请检查文件或先搜索索引。');
  }, options);

  search.addEventListener('submit', event => {
    event.preventDefault();
    const query = search.elements.query.value.trim();
    if (!query) return;
    return run(async () => {
      dismissRemove();
      references = [];
      draw();
      const result = await api.search(query, options);
      if (options.signal.aborted) return;
      references = result.references;
      searchQuery = query;
      draw();
      status.textContent = references.length ? '找到 ' + references.length + ' 段资料。' : '没有找到匹配的资料。';
    }, '搜索失败，请重试。');
  }, options);

  remove?.addEventListener('submit', event => {
    event.preventDefault();
    if (!selected) return;
    const id = selected.document_id;
    return run(async () => {
      const result = await api.remove(id, options);
      if (options.signal.aborted) return;
      if (result?.deleted !== true) throw new Error('DOCUMENT_DELETE_NOT_CONFIRMED');
      references = references.filter(ref => ref.document_id !== id);
      onRemoveDocument?.(id);
      dismissRemove();
      draw();
      status.textContent = '索引已移除，原文件未更改。';
      search.elements.query.focus();
    }, '未确认移除索引，请重试。');
  }, options);
  node('[data-doc-cancel]')?.addEventListener('click', () => {
    dismissRemove();
    search.elements.query.focus();
  }, options);

  return () => {
    controller.abort();
    container.replaceChildren();
  };
}
