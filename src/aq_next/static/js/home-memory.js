import { post } from './api.js';

export const HOME_MEMORY_CSS = '/design-system/home-memory.css';

// Mirrors the presentation/research-only allowlist in aq_next/home_memory.py.
const PREFS = {
  answer_style: { label: '回答风格', options: { concise: '简洁', balanced: '均衡', detailed: '详细' } },
  focus_dimensions: { label: '研究关注点', multiple: true, options: {
    market: '行情', fundamentals: '基本面', news: '新闻', strategy: '策略', risk_analysis: '风险分析',
  } },
  display_mode: { label: '显示密度', options: { compact: '紧凑', comfortable: '舒展' } },
};
const defaultCall = (action, payload, options) => post('/api/workbench/' + action, payload, options);
const validThread = id => /^HOME-THREAD-[0-9a-f]{32}$/.test(id);
const validMessage = id => typeof id === 'string' && Boolean(id.trim()) && id.length <= 128;

function preferenceFields() {
  return Object.entries(PREFS).map(([key, { label, options, multiple }]) => {
    const items = Object.entries(options);
    const choices = multiple
      ? '<div class="aqn-memory-options">' + items.map(([value, text]) =>
        '<label><input type="checkbox" name="' + value + '"> ' + text + '</label>').join('') + '</div>'
      : '<select name="value" aria-label="' + label + '"><option value="">未设置</option>' + items.map(([value, text]) =>
        '<option value="' + value + '">' + text + '</option>').join('') + '</select>';
    return '<form data-memory-preference="' + key + '"><fieldset disabled><legend>' + label + '</legend>' + choices
      + '<small data-memory-saved>读取后显示已保存值</small><div class="aqn-memory-actions">'
      + '<button type="submit" class="btn btn-sm">保存</button><button type="button" class="btn btn-sm" data-preference-delete>删除已保存偏好</button></div>'
      + '</fieldset></form>';
  }).join('');
}

/** Mount once per active thread. Dispose before changing account/thread or replacing its container. */
export function mountHomeMemory(container, { threadId, readOnly = false, sandbox = false, call = defaultCall } = {}) {
  container.innerHTML = '<details class="aqn-home-memory"><summary>' + (sandbox ? '会话记忆与账户知识' : '会话记忆') + '</summary>'
    + (sandbox ? '<p>沙盒对话会将当前会话已保存的摘要与最近最多 9 条消息一同放入上下文。研究偏好由本沙盒账户的各个会话共享。</p><p>在对话中发送「记住：…」保存研究笔记，发送「查看知识库」或「查找知识：关键词」读取。</p>'
      : '<p>记忆保存在本机。本地角色研究可以使用摘要和研究偏好。普通与云端聊天沿用各自的上下文设置。</p>')
    + '<button class="btn btn-sm" type="button" data-memory-refresh>重新读取记忆</button>'
    + '<form data-memory-summary><h3>本会话摘要</h3><label>摘要（最多 4,000 字）'
    + '<textarea name="summary" rows="4" maxlength="4000" disabled></textarea></label>'
    + '<p role="status" data-summary-status>展开后读取。</p><div class="aqn-memory-actions">'
    + '<button type="submit" class="btn btn-sm" disabled>保存摘要</button>'
    + '<button type="button" class="btn btn-sm" data-summary-delete disabled>删除摘要</button></div></form>'
    + '<section aria-label="账户偏好"><h3>账户偏好</h3><p>只保存回答风格、研究关注点和显示偏好。</p>'
    + preferenceFields() + '<p role="status" data-preferences-status></p></section></details>';
  const node = selector => container.querySelector(selector);
  const details = node('details');
  const form = node('[data-memory-summary]');
  const input = form.elements.summary;
  const save = form.querySelector('[type="submit"]');
  const remove = node('[data-summary-delete]');
  const summaryStatus = node('[data-summary-status]');
  const prefStatus = node('[data-preferences-status]');
  const controller = new AbortController();
  const options = { signal: controller.signal };
  const canReadThread = !readOnly && threadId !== 'default' && validThread(threadId || '');
  let summary = null;
  let revision = null;
  let anchor = null;
  let prefs = null;
  let busy = false;
  let loaded = false;
  const invoke = (action, payload) => call(action, payload, options);
  const active = () => !options.signal.aborted;

  function writeControls() {
    const edit = canReadThread && anchor && revision !== null && !busy;
    input.disabled = !edit;
    save.disabled = !edit;
    remove.disabled = !edit || revision === 0;
    for (const key of Object.keys(PREFS)) {
      const prefForm = node('[data-memory-preference="' + key + '"]');
      prefForm.querySelector('fieldset').disabled = !prefs || busy;
      prefForm.querySelector('[data-preference-delete]').disabled = !prefs?.has(key);
    }
  }

  function acceptSummary(record) {
    if (record !== null && (record?.thread_id !== threadId || !validMessage(record.through_message_id)
      || !Number.isInteger(record.revision) || record.revision < 1 || typeof record.summary !== 'string')) {
      throw new Error('HOME_MEMORY_SUMMARY_UNVERIFIED');
    }
    summary = record;
    revision = record?.revision ?? 0;
    input.value = record?.summary ?? '';
  }

  function drawPreference(key) {
    const { multiple, options } = PREFS[key];
    const prefForm = node('[data-memory-preference="' + key + '"]');
    const value = prefs.get(key);
    if (multiple) {
      for (const item of Object.keys(options)) prefForm.elements[item].checked = Array.isArray(value) && value.includes(item);
    } else {
      prefForm.elements.value.value = Object.hasOwn(options, value) ? value : '';
    }
    prefForm.querySelector('[data-memory-saved]').textContent = !prefs.has(key) ? '未保存'
      : multiple ? '已保存：' + (value.map(item => options[item]).join('、') || '未指定关注点')
        : '已保存：' + options[value];
  }

  async function run(task) {
    if (busy || !active()) return;
    busy = true;
    writeControls();
    try { await task(); } finally {
      busy = false;
      if (active()) writeControls();
    }
  }

  async function readSummary({ keepDraft = true } = {}) {
    const lastSaved = summary?.summary ?? '';
    const draft = keepDraft && input.value !== undefined && input.value !== lastSaved ? input.value : null;
    anchor = revision = null;
    if (!canReadThread) {
      summaryStatus.textContent = readOnly || threadId === 'default'
        ? '旧会话只读，不能编辑或删除摘要。' : '没有可核对的会话，不能编辑或删除摘要。';
      return;
    }
    try {
      const result = await invoke('home_thread_memory_read', { thread_id: threadId });
      if (!active()) return;
      if (!Array.isArray(result?.items)) throw new Error('HOME_MEMORY_UNVERIFIED');
      acceptSummary(result.summary);
      if (draft !== null) input.value = draft;
      const latest = result.items.at(-1);
      // This HTTP view omits per-row ownership fields; it resolves the thread
      // on the server and the request is aborted when the mounted thread changes.
      anchor = latest ? (validMessage(latest.message_id)
        && (latest.session_id === undefined || latest.session_id === threadId) ? latest.message_id : null)
        : summary?.through_message_id ?? null;
      const rangeStatus = !anchor ? '没有可核对的消息，不能编辑或删除摘要。'
        : result.has_more ? '还有较早消息未在本次读取返回。保存前请在会话里核对摘要范围。'
          : '摘要只覆盖到本次读取中可核对的最新消息。';
      summaryStatus.textContent = rangeStatus + (draft === null ? ''
        : lastSaved === (summary?.summary ?? '') ? ' 未保存的草稿仍在表单中。'
          : ' 已保存的摘要有变化。当前表单保留你的草稿，请核对后再保存。');
    } catch {
      if (active()) summaryStatus.textContent = '摘要未能读取，重新读取后才能编辑。';
    }
  }

  async function readPreferences() {
    prefs = null;
    try {
      const result = await invoke('home_account_preferences_read', {});
      if (!active()) return;
      if (!Array.isArray(result?.items)) throw new Error('HOME_PREFERENCES_UNVERIFIED');
      prefs = new Map(result.items.filter(item => Object.hasOwn(PREFS, item.key)).map(item => [item.key, item.value]));
      for (const key of Object.keys(PREFS)) drawPreference(key);
      prefStatus.textContent = '';
    } catch {
      prefs = null;
      if (active()) prefStatus.textContent = '账户偏好未能读取，重新读取后才能编辑。';
    }
  }

  const load = () => run(async () => {
    loaded = true;
    await Promise.all([readSummary(), readPreferences()]);
  });
  details.addEventListener('toggle', () => { if (details.open && !loaded) return load(); }, options);
  node('[data-memory-refresh]').addEventListener('click', load, options);
  form.addEventListener('submit', event => {
    event.preventDefault();
    const draft = input.value.trim();
    if (!canReadThread || !anchor || revision === null || !draft) return;
    return run(async () => {
      try {
        const result = await invoke('home_thread_summary_save', {
          thread_id: threadId, through_message_id: anchor, expected_revision: revision, summary: draft,
        });
        if (!active()) return;
        if (!result?.summary) throw new Error('HOME_MEMORY_UNVERIFIED');
        acceptSummary(result.summary);
        anchor = summary.through_message_id;
        summaryStatus.textContent = '摘要已保存。';
      } catch {
        if (!active()) return;
        anchor = revision = null;
        summaryStatus.textContent = '未确认保存摘要。请重新读取当前版本，再核对表单中保留的草稿。';
      }
    });
  }, options);
  remove.addEventListener('click', () => {
    if (!canReadThread || !anchor || !revision) return;
    return run(async () => {
      try {
        const result = await invoke('home_thread_summary_delete', { thread_id: threadId, expected_revision: revision });
        if (!active()) return;
        if (result?.deleted !== true) throw new Error('HOME_MEMORY_DELETE_UNVERIFIED');
        await readSummary({ keepDraft: false });
        if (active() && revision === 0) summaryStatus.textContent = '摘要已删除，原会话消息未更改。';
      } catch {
        if (!active()) return;
        anchor = revision = null;
        summaryStatus.textContent = '未确认删除摘要，请重新读取当前版本。';
      }
    });
  }, options);

  for (const [key, spec] of Object.entries(PREFS)) {
    const prefForm = node('[data-memory-preference="' + key + '"]');
    prefForm.addEventListener('submit', event => {
      event.preventDefault();
      if (!prefs) return;
      const value = spec.multiple ? Object.keys(spec.options).filter(v => prefForm.elements[v].checked)
        : prefForm.elements.value.value;
      if (!spec.multiple && !Object.hasOwn(spec.options, value)) {
        prefStatus.textContent = '选择一个选项后再保存。';
        return;
      }
      return run(async () => {
        try {
          const result = await invoke('home_account_preference_save', { key, value });
          if (!active()) return;
          if (result?.preference?.key !== key) throw new Error('HOME_PREFERENCE_UNVERIFIED');
          prefs.set(key, result.preference.value);
          drawPreference(key);
          prefStatus.textContent = '已保存「' + spec.label + '」。';
        } catch {
          if (active()) prefStatus.textContent = '未确认保存偏好，请重新读取。';
        }
      });
    }, options);
    prefForm.querySelector('[data-preference-delete]').addEventListener('click', () => {
      if (!prefs?.has(key)) return;
      return run(async () => {
        try {
          const result = await invoke('home_account_preference_delete', { key });
          if (!active()) return;
          if (result?.deleted !== true) throw new Error('HOME_PREFERENCE_DELETE_UNVERIFIED');
          prefs.delete(key);
          drawPreference(key);
          prefStatus.textContent = '已删除「' + spec.label + '」偏好。';
        } catch {
          if (active()) prefStatus.textContent = '未确认删除偏好，请重新读取。';
        }
      });
    }, options);
  }

  return () => {
    controller.abort();
    container.replaceChildren();
  };
}
