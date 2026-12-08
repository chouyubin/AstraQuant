import { esc } from './format.js';

const RECENT_LIMIT = 5;

function sessionTitle(session) {
  return session?.title?.trim() || '未命名会话';
}

function sessionDetails(session) {
  return [session.symbol, session.model].filter(Boolean).join(' · ');
}

function sessionItem(session, currentId) {
  const selected = session.id === currentId;
  const details = sessionDetails(session);
  return `<li><button type="button" class="btn conversation-session-item"
    data-session-id="${esc(session.id)}"${selected ? ' aria-current="true"' : ''}>
    <span>${esc(sessionTitle(session))}</span>
    ${details ? `<small>${esc(details)}</small>` : ''}
  </button></li>`;
}

/**
 * Mount above the existing transcript and composer. The adapter is scoped to one
 * account. list({ signal }) returns summaries in most-recent-first order.
 * create({ signal }) and open(id, { signal }) return { session, turns }, where
 * a summary is { id, title, symbol, model }. create returns an empty turns array.
 * onSessionChange applies the returned transcript to the existing composer view.
 * openLegacy, when provided, opens the existing history view without changing
 * the current session. Call destroy before replacing the host or changing accounts.
 */
export function mountConversationSessions(host, {
  list, create, open, onSessionChange, openLegacy, currentSession = null,
  nameNewSession = false, initialExpanded = false, onDisclosureChange, canSelect = () => true, onSelectingChange, openWeixin,
}) {
  const lifetime = new AbortController();
  const { signal } = lifetime;
  let current = currentSession;
  let summaries = [];
  let listState = 'idle';
  let listVersion = 0;
  let selecting = false;

  host.classList.add('conversation-sessions');
  host.innerHTML = `
    <div class="conversation-sessions-bar">
      <div class="conversation-sessions-current">
        <strong data-session-title></strong>
        <div class="conversation-sessions-context" data-session-context hidden>
          <span class="pill" data-session-symbol></span>
          <span class="pill" data-session-model></span>
        </div>
      </div>
      ${nameNewSession ? '<input type="text" class="input" maxlength="120" data-session-new-title aria-label="新会话名称" placeholder="新会话名称（可选）">' : ''}
      <button type="button" class="btn btn-sm" data-session-create>新会话</button>
      ${openWeixin ? '<button type="button" class="btn btn-sm" data-session-weixin>个人微信会话</button>' : ''}
    </div>
    <p class="field-hint conversation-sessions-status" role="status" data-session-status></p>
    <details class="conversation-sessions-history">
      <summary>最近会话</summary>
      <div class="conversation-sessions-list">
        <p class="field-hint conversation-sessions-status" role="status" data-session-list-status></p>
        <button type="button" class="btn btn-sm" data-session-retry hidden>重新读取</button>
        <ul data-session-recent aria-label="最近会话"></ul>
        <details class="conversation-sessions-older" hidden>
          <summary>较早会话</summary>
          <ul data-session-older aria-label="较早会话"></ul>
        </details>
        ${openLegacy ? '<button type="button" class="btn btn-sm" data-session-legacy>旧版会话记录</button>' : ''}
      </div>
    </details>
  `;

  const find = (selector) => host.querySelector(selector);
  const history = find('.conversation-sessions-history');
  const older = find('.conversation-sessions-older');
  const newButton = find('[data-session-create]');
  const titleInput = find('[data-session-new-title]');
  const status = find('[data-session-status]');
  const listStatus = find('[data-session-list-status]');

  function renderCurrent() {
    find('[data-session-title]').textContent = current ? sessionTitle(current) : '尚未选择会话';
    find('[data-session-context]').hidden = !current;
    find('[data-session-symbol]').textContent = current?.symbol || '未关联标的';
    find('[data-session-model]').textContent = current?.model || '未指定模型';
  }

  function renderList() {
    const recentRows = summaries.slice(0, RECENT_LIMIT);
    const olderRows = summaries.slice(RECENT_LIMIT);
    find('[data-session-recent]').innerHTML = recentRows.map((row) => sessionItem(row, current?.id)).join('');
    find('[data-session-older]').innerHTML = olderRows.map((row) => sessionItem(row, current?.id)).join('');
    older.hidden = olderRows.length === 0;
    find('[data-session-retry]').hidden = listState !== 'error';
    if (listState === 'loading') listStatus.textContent = '正在读取会话…';
    else if (listState === 'error') listStatus.textContent = '暂时无法读取会话。';
    else listStatus.textContent = listState === 'ready' && summaries.length === 0 ? '暂无会话，可新建一条。' : '';
  }

  async function refresh() {
    if (signal.aborted) return;
    const version = ++listVersion;
    listState = 'loading';
    renderList();
    try {
      const rows = await list({ signal });
      if (signal.aborted || version !== listVersion) return;
      if (!Array.isArray(rows)) throw new Error('Invalid conversation list');
      summaries = rows;
      listState = 'ready';
    } catch {
      if (signal.aborted || version !== listVersion) return;
      listState = 'error';
    }
    renderList();
  }

  async function select(id) {
    const openingWeixin = id === undefined;
    if (selecting || (!openingWeixin && id === current?.id) || (openingWeixin && current?.weixin)) return;
    if (!canSelect()) {
      status.textContent = '请先完成或核对当前操作，再切换会话。';
      return;
    }
    const creating = id === null;
    selecting = true;
    onSelectingChange?.(true);
    host.dataset.sessionSelecting = 'true';
    newButton.setAttribute('aria-disabled', 'true');
    status.textContent = creating ? '正在新建会话…' : '正在打开会话…';
    try {
      const result = creating ? await create({ signal, title: titleInput?.value.trim() })
        : openingWeixin ? await openWeixin({ signal }) : await open(id, { signal });
      if (signal.aborted) return;
      if (openingWeixin && !result) {
        status.textContent = '连接个人微信并在微信里发送消息后，即可在这里查看记录。';
        return;
      }
      if (!result?.session?.id || !Array.isArray(result.turns)
          || (creating ? result.turns.length !== 0 : !openingWeixin && result.session.id !== id)) {
        throw new Error('Invalid conversation response');
      }
      onSessionChange(result, { creating });
      if (signal.aborted) return;
      current = result.session;
      if (creating) {
        if (titleInput) titleInput.value = '';
        listVersion += 1;
        // Reload on the next expansion so the adapter remains the source of list order.
        listState = 'idle';
        summaries = [current, ...summaries.filter((row) => row.id !== current.id)];
      } else {
        summaries = summaries.map((row) => row.id === current.id ? current : row);
      }
      if (history.open) {
        history.open = false;
        if (!creating) history.querySelector('summary').focus();
      }
      status.textContent = creating ? '已新建会话，可以发送第一条消息。' : '已切换会话。';
      renderCurrent();
      renderList();
    } catch {
      if (!signal.aborted) status.textContent = creating ? '未能新建会话，请重试。' : '未能打开会话，请重试。';
    } finally {
      selecting = false;
      onSelectingChange?.(false);
      delete host.dataset.sessionSelecting;
      newButton.removeAttribute('aria-disabled');
    }
  }

  history.open = initialExpanded;
  history.addEventListener('toggle', () => {
    onDisclosureChange?.(history.open);
    if (history.open && listState === 'idle') void refresh();
  }, { signal });

  host.addEventListener('click', (event) => {
    const button = event.target.closest('button');
    if (!button || !host.contains(button)) return;
    if (button.matches('[data-session-create]')) void select(null);
    else if (button.matches('[data-session-weixin]')) void select(undefined);
    else if (button.hasAttribute('data-session-id')) void select(button.dataset.sessionId);
    else if (button.matches('[data-session-retry]')) void refresh();
    else if (button.matches('[data-session-legacy]')) openLegacy();
  }, { signal });

  renderCurrent();
  return {
    refresh,
    setCurrent(session) {
      if (signal.aborted) return;
      if (current?.id === session?.id && current?.title === session?.title
          && current?.model === session?.model && current?.symbol === session?.symbol) return;
      current = session;
      if (session) summaries = summaries.map((row) => row.id === session.id ? session : row);
      renderCurrent();
      renderList();
    },
    destroy() {
      lifetime.abort();
    },
  };
}
