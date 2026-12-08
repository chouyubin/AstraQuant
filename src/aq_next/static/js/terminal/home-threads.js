import { post } from '../api.js';

const THREAD_ID = /^HOME-THREAD-[0-9a-f]{32}$/;
const STORE_PREFIX = 'aqn:home-thread:';

function validId(id) {
  return id === 'default' || (typeof id === 'string' && THREAD_ID.test(id));
}

export function readSelectedHomeThread(accountId) {
  try {
    const id = window.localStorage.getItem(STORE_PREFIX + accountId);
    return validId(id) ? id : null;
  } catch {
    return null;
  }
}

export function saveSelectedHomeThread(accountId, id) {
  try {
    if (validId(id)) window.localStorage.setItem(STORE_PREFIX + accountId, id);
    else window.localStorage.removeItem(STORE_PREFIX + accountId);
  } catch {
    // The server still retains transcripts when local browser storage is unavailable.
  }
}

function summary(row, accountId) {
  if (row?.account_id !== accountId || !validId(row.thread_id) || typeof row.title !== 'string') {
    throw new Error('HOME_THREAD_RESPONSE_INVALID');
  }
  return { id: row.thread_id, title: row.title, symbol: row.instrument_id,
    ...(Array.isArray(row.pending_confirmations) ? { pendingConfirmations: row.pending_confirmations } : {}),
    readOnly: row.thread_id === 'default' || row.read_only === true,
    ...(row.source === 'personal_weixin' ? { weixin: true } : {}) };
}

export function homeThreadModel(row) {
  if (row?.sender_type !== 'AGENT') return '';
  return row.evidence?.personal_chat_result?.model || row.evidence?.model
    || row.evidence?.home_conversation?.provider?.model || '';
}

export function homeThreadAdapter(accountId, { sandbox = false } = {}) {
  const scope = sandbox ? { scope: 'sandbox' } : {};
  async function directory(signal) {
    const result = await post('/api/workbench/home_thread_list', scope, { signal });
    if (result?.status !== 'READY' || !Array.isArray(result.items)) throw new Error('HOME_THREAD_RESPONSE_INVALID');
    return result;
  }
  return {
    async list({ signal }) {
      const result = await directory(signal);
      return result.items.map(row => ({
        ...summary(row, accountId),
        ...(sandbox && row.thread_id === result.wechat_thread_id ? { weixin: true } : {}),
      }));
    },
    async openWeixin({ signal } = {}) {
      if (!sandbox) return null;
      const result = await directory(signal);
      const id = result.wechat_thread_id;
      if (!id) return null;
      if (!validId(id) || id === 'default') throw new Error('HOME_THREAD_RESPONSE_INVALID');
      const conversation = await this.open(id, { signal });
      return { ...conversation, session: { ...conversation.session, weixin: true } };
    },
    async create(symbol, { signal, title } = {}) {
      const result = await post('/api/workbench/home_thread_create',
        { ...scope, ...(symbol ? { instrument_id: symbol } : {}), ...(title ? { title } : {}) }, { signal });
      if (result?.status !== 'CREATED') throw new Error('HOME_THREAD_RESPONSE_INVALID');
      return { session: summary(result.thread, accountId), turns: [], nextCursor: null };
    },
    async open(id, { signal, cursor } = {}) {
      const result = await post('/api/workbench/home_thread_open',
        { ...scope, thread_id: id, ...(cursor ? { cursor } : {}) }, { signal });
      if (result?.status !== 'READY' || result.thread?.thread_id !== id || !Array.isArray(result.items)
          || (result.next_cursor != null && typeof result.next_cursor !== 'string')
          || result.items.some(row => row?.session_id !== id
            || row.evidence?.home_conversation?.account_id !== accountId)) {
        throw new Error('HOME_THREAD_RESPONSE_INVALID');
      }
      return {
        session: summary(result.thread, accountId),
        turns: result.items,
        nextCursor: result.next_cursor ?? null,
      };
    },
  };
}

export async function readWeixinThreadUpdates(api, current, signal) {
  let latest = await api.open(current.session.id, { signal });
  const session = { ...current.session, ...latest.session };
  if (!current.turns.length) return latest.turns.length ? {
    ...latest, session,
  } : null;
  const lastId = current.turns.at(-1).message_id;
  let newest = latest.turns;
  // Catch up from a burst larger than one page using one consistent server-side cursor.
  while (!newest.some(row => row.message_id === lastId) && latest.nextCursor) {
    latest = await api.open(current.session.id, { signal, cursor: latest.nextCursor });
    newest = [...latest.turns, ...newest];
  }
  const boundary = newest.findIndex(row => row.message_id === lastId);
  const received = new Map(newest.map(row => [row.message_id, row]));
  const seen = new Set();
  let amended = false;
  const turns = current.turns.map(row => {
    seen.add(row.message_id);
    const updated = received.get(row.message_id);
    if (updated && (row.content !== updated.content
      || row.evidence?.weixin_reply !== updated.evidence?.weixin_reply
      || row.evidence?.weixin_internal !== updated.evidence?.weixin_internal)) {
      amended = true;
      return updated;
    }
    return row;
  });
  const additions = newest.slice(boundary + 1).filter(row => !seen.has(row.message_id));
  return amended || additions.length || JSON.stringify(session.pendingConfirmations) !== JSON.stringify(current.session.pendingConfirmations)
    ? { ...current, session, turns: [...turns, ...additions] } : null;
}
