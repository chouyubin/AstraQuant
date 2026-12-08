import { post } from './api.js';
import { HOME_MEMORY_CSS, mountHomeMemory } from './home-memory.js';
import { RESEARCH_DOCUMENTS_CSS, mountResearchDocuments } from './research-documents.js';
import { esc } from './terminal/format.js';

const ROLES = Object.freeze({
  market_analyst: '行情分析',
  news_announcement_analyst: '新闻与公告',
  counter_reviewer: '反证评审',
  synthesizer: '综合分析',
});
const MAX_REFERENCES = 5;

export const homeResearchSidebarMarkup =
  '<link rel="stylesheet" href="' + RESEARCH_DOCUMENTS_CSS + '">'
  + '<link rel="stylesheet" href="' + HOME_MEMORY_CSS + '"><div data-home-research-sidebar></div>';

export function renderLocalResearchEvidence(receipt) {
  if (!Object.hasOwn(ROLES, receipt?.research_role)) return '';
  const list = Array.isArray(receipt.references) ? receipt.references : [];
  const references = list.map(ref => {
    const page = Number.isInteger(ref?.page) ? '第 ' + ref.page + ' 页' : '';
    const lines = Number.isInteger(ref?.first_line) ? '第 ' + ref.first_line
      + (Number.isInteger(ref.last_line) && ref.last_line !== ref.first_line ? '–' + ref.last_line : '') + ' 行' : '';
    return '<li>' + esc([ref?.title, page, lines].filter(Boolean).join(' · ')) + '</li>';
  }).join('');
  return '<div class="field-hint home-local-research-evidence"><strong>本地研究 · '
    + ROLES[receipt.research_role] + '</strong>'
    + (references ? '<details><summary>本次引用资料</summary><ul>' + references + '</ul></details>'
      : '<p>本次未命中可引用的段落。</p>')
    + '<p>实时行情及运行限制：未知。本次研究回执未提供可核对的账本状态。</p></div>';
}

export function mountHomeResearchSidebar(host, { threadId, readOnly, onModeChange }) {
  const writable = Boolean(threadId) && !readOnly;
  host.innerHTML = '<details class="aqn-research-documents home-local-mode"><summary>本地角色研究</summary>'
    + (writable ? '<label class="home-local-mode-toggle"><span><input type="checkbox" data-local-research-mode> 用同一输入框发送本地研究</span></label>'
      + '<div data-local-research-fields hidden><p>只使用你选定的已保存本机模型。会话摘要、近期消息与本次选中的资料用于本机研究。</p>'
      + '<label>本机研究模型<select class="select" data-local-research-model><option value="">选择本机模型</option></select></label>'
      + '<label>研究角色<select class="select" data-local-research-role><option value="">选择研究角色</option>'
      + Object.entries(ROLES).map(([id, label]) => '<option value="' + id + '">' + label + '</option>').join('')
      + '</select></label><label>资料检索词<input class="input" type="search" data-local-research-query maxlength="160"></label>'
      + '<small>请在下方「资料」中选择引用，同一问题最多引用 5 份资料。</small>'
      + '<ul data-local-research-docs aria-label="已选研究资料"></ul><p role="status" data-local-research-status></p></div>'
      : '<p>在可写会话中使用本地角色研究。请先选择或新建会话。</p>')
    + '</details><div data-home-documents-mount></div><div data-home-memory-mount></div>';

  const find = selector => host.querySelector(selector);
  const controller = new AbortController();
  const { signal } = controller;
  const documents = new Map();
  const toggle = find('[data-local-research-mode]');
  const fields = find('[data-local-research-fields]');
  const status = find('[data-local-research-status]');
  const picker = find('[data-local-research-model]');
  const role = find('[data-local-research-role]');
  const query = find('[data-local-research-query]');
  const choices = find('[data-local-research-docs]');
  let models = [];
  let busy = false;

  function drawDocuments() {
    if (!choices) return;
    choices.replaceChildren();
    for (const [id, title] of documents) {
      const li = host.ownerDocument.createElement('li');
      const button = host.ownerDocument.createElement('button');
      button.type = 'button';
      button.className = 'btn btn-sm';
      button.textContent = '取消引用';
      button.setAttribute('aria-label', '取消引用 ' + title);
      button.disabled = busy;
      button.addEventListener('click', () => {
        documents.delete(id);
        drawDocuments();
      });
      li.append(title + ' ', button);
      choices.append(li);
    }
  }

  async function readModels() {
    picker.disabled = true;
    status.textContent = '正在读取已保存的本机模型…';
    try {
      const result = await post('/api/workbench/home_personal_chat_options', {}, { signal });
      if (signal.aborted) return;
      if (!Array.isArray(result?.models)) throw new Error('HOME_PERSONAL_CHAT_OPTIONS_INVALID');
      models = result.models.filter(model => model.remote === false && typeof model.model === 'string' && model.model);
      picker.replaceChildren(picker.options[0]);
      for (const [index, item] of models.entries()) {
        const option = host.ownerDocument.createElement('option');
        option.value = String(index);
        option.textContent = item.model + (item.service_label ? ' · ' + item.service_label : '');
        picker.append(option);
      }
      status.textContent = models.length ? '' : '没有可选的本机模型。请先在设置中保存本机连接，再重新启用研究模式。';
    } catch {
      if (!signal.aborted) status.textContent = '暂时无法读取本机模型。请重新启用研究模式重试。';
    } finally {
      if (!signal.aborted) picker.disabled = busy;
    }
  }

  toggle?.addEventListener('change', () => {
    fields.hidden = !toggle.checked;
    onModeChange();
    if (toggle.checked && !models.length) void readModels();
  }, { signal });

  const disposeDocs = mountResearchDocuments(find('[data-home-documents-mount]'), {
    ...(writable ? {
      onSelectDocument(ref, searchQuery) {
        if (busy) return '请等本次研究结束后再修改资料。';
        if (!/^[a-f0-9]{32}$/.test(ref.document_id)) return '这份资料没有可核对的索引标识。';
        if (!documents.has(ref.document_id) && documents.size >= MAX_REFERENCES) return '每次最多可选 5 份资料。';
        documents.set(ref.document_id, ref.title);
        if (!query.value && searchQuery) query.value = searchQuery.slice(0, 160);
        drawDocuments();
        return '已加入本会话的本地研究资料。';
      },
      onRemoveDocument(id) {
        if (documents.delete(id)) drawDocuments();
      },
    } : {}),
  });
  const disposeMemory = mountHomeMemory(find('[data-home-memory-mount]'), { threadId, readOnly });

  return {
    host,
    get enabled() { return toggle?.checked === true; },
    request(message) {
      const model = picker.value === '' ? null : models[Number(picker.value)];
      if (!model || !Object.hasOwn(ROLES, role.value)) throw new Error('请选择本机研究模型和研究角色。');
      if (!documents.size) throw new Error('请先从资料中选择至少一份引用。');
      const term = query.value.trim();
      if (!term || term.length > 160) throw new Error('请输入 1 至 160 字的资料检索词。');
      return {
        thread_id: threadId, research_role: role.value, message,
        service_id: model.service_id || 'default', model: model.model, reasoning_effort: null,
        context_scope: 'recent-personal', document_ids: [...documents.keys()], document_query: term,
        ...(model.connection_id ? { connection_id: model.connection_id } : {}),
      };
    },
    update({ busy: sending = false, status: text } = {}) {
      if (!toggle) return;
      busy = sending;
      toggle.disabled = role.disabled = query.disabled = busy;
      if (models.length) picker.disabled = busy;
      for (const button of choices.querySelectorAll('button')) button.disabled = busy;
      if (text !== undefined) status.textContent = text;
    },
    dispose() {
      controller.abort();
      disposeDocs();
      disposeMemory();
      host.replaceChildren();
    },
  };
}
