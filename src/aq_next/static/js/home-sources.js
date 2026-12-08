const SOURCE_ID_RE = /^mcp-src-[0-9a-f]{32}$/;
const PLUGIN_SOURCE_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export const HOME_MCP_SOURCE_PAGE_SIZE = 32;
export const HOME_PLUGIN_SOURCE_PAGE_SIZE = 32;
export const HOME_MCP_SOURCE_SELECTION_LIMIT = 4;

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function displayText(value, limit = 256) {
  if (typeof value !== 'string') return '';
  return Array.from(value.trim()).slice(0, limit).join('');
}

function html(value) {
  return String(value ?? '').replace(/[&<>"']/g, (character) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  })[character]);
}

function sourcePageError(error, kind = 'mcp') {
  const code = error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code;
  const prefix = kind === 'plugin' ? 'HOME_PLUGIN' : 'HOME_MCP';
  return typeof code === 'string' && code ? displayText(code, 160) : prefix + '_SOURCE_LIST_FAILED';
}

function normalizeSource(value) {
  if (!isRecord(value) || typeof value.source_id !== 'string' || !SOURCE_ID_RE.test(value.source_id)
      || value.paper_data_eligible !== false) {
    throw new Error('HOME_MCP_SOURCE_PAGE_INVALID');
  }
  const source = {
    kind: 'mcp',
    source_id: value.source_id,
    server_id: displayText(value.server_id, 128),
    tool_name: displayText(value.tool_name, 128),
    created_at: displayText(value.created_at, 128),
    unverified: typeof value.unverified === 'boolean' ? value.unverified : null,
    paper_data_eligible: false,
  };
  source.summary_incomplete = !source.server_id || !source.tool_name || !source.created_at || source.unverified !== true;
  return source;
}

function normalizePluginSource(value) {
  if (!isRecord(value) || typeof value.source_id !== 'string' || !PLUGIN_SOURCE_ID_RE.test(value.source_id)
      || typeof value.plugin_id !== 'string' || !value.plugin_id.trim()
      || typeof value.active_version !== 'string' || !value.active_version.trim()
      || typeof value.created_at !== 'string' || !value.created_at.trim()
      || typeof value.result_digest !== 'string' || !/^[0-9a-f]{64}$/.test(value.result_digest)
      || value.source_state !== 'UNVERIFIED_LOCAL_PLUGIN'
      || value.paper_data_eligible !== false || value.execution_authority !== false
      || (value.package_digest !== undefined
        && (typeof value.package_digest !== 'string' || !/^[0-9a-f]{64}$/.test(value.package_digest)))) {
    throw new Error('HOME_PLUGIN_SOURCE_PAGE_INVALID');
  }
  return {
    kind: 'plugin',
    source_id: value.source_id,
    plugin_id: displayText(value.plugin_id, 128),
    active_version: displayText(value.active_version, 128),
    created_at: displayText(value.created_at, 128),
    result_digest: value.result_digest,
    source_state: value.source_state,
    paper_data_eligible: false,
    execution_authority: false,
  };
}

function normalizeSourcePage(value, requestCursor) {
  if (!isRecord(value) || !Array.isArray(value.sources)
      || value.sources.length > HOME_MCP_SOURCE_PAGE_SIZE || value.paper_data_eligible !== false) {
    throw new Error('HOME_MCP_SOURCE_PAGE_INVALID');
  }
  const nextCursor = value.next_cursor === undefined ? null : value.next_cursor;
  if (!(nextCursor === null || (typeof nextCursor === 'string' && nextCursor.length > 0 && nextCursor.length <= 1024))
      || (nextCursor !== null && nextCursor === requestCursor)) {
    throw new Error('HOME_MCP_SOURCE_PAGE_INVALID');
  }
  const sources = value.sources.map(normalizeSource);
  if (new Set(sources.map((source) => source.source_id)).size !== sources.length) {
    throw new Error('HOME_MCP_SOURCE_PAGE_INVALID');
  }
  return { sources, nextCursor };
}

function normalizePluginSourcePage(value, requestCursor) {
  if (!isRecord(value) || !Array.isArray(value.sources)
      || value.sources.length > HOME_PLUGIN_SOURCE_PAGE_SIZE) {
    throw new Error('HOME_PLUGIN_SOURCE_PAGE_INVALID');
  }
  const nextCursor = value.next_cursor === undefined ? null : value.next_cursor;
  if (!(nextCursor === null || (typeof nextCursor === 'string' && nextCursor.length > 0 && nextCursor.length <= 2048))
      || (nextCursor !== null && nextCursor === requestCursor)) {
    throw new Error('HOME_PLUGIN_SOURCE_PAGE_INVALID');
  }
  const sources = value.sources.map(normalizePluginSource);
  if (new Set(sources.map((source) => source.source_id)).size !== sources.length) {
    throw new Error('HOME_PLUGIN_SOURCE_PAGE_INVALID');
  }
  return { sources, nextCursor };
}

function emptyDirectory() {
  return {
    pages: [], pageIndex: 0, loading: false, error: '', failedPage: null,
    requestSequence: 0, controller: null,
  };
}

export function createHomeSourceSelector({ listSources, listPluginSources } = {}) {
  if (typeof listSources !== 'function') throw new TypeError('HOME_MCP_SOURCE_LIST_REQUIRED');
  if (listPluginSources !== undefined && typeof listPluginSources !== 'function') {
    throw new TypeError('HOME_PLUGIN_SOURCE_LIST_INVALID');
  }

  let accountId = '';
  let expanded = false;
  let mcp = emptyDirectory();
  let plugin = emptyDirectory();
  let selected = [];
  let selectionError = '';
  let generation = 0;

  function setAccount(nextAccountId) {
    const next = typeof nextAccountId === 'string' ? nextAccountId.trim() : '';
    if (next === accountId) return false;
    accountId = next;
    generation += 1;
    mcp.controller?.abort();
    plugin.controller?.abort();
    expanded = false;
    mcp = emptyDirectory();
    plugin = emptyDirectory();
    selected = [];
    selectionError = '';
    return true;
  }

  function snapshot() {
    const mcpPage = mcp.pages[mcp.pageIndex] || { sources: [], nextCursor: null };
    const pluginPage = plugin.pages[plugin.pageIndex] || { sources: [], nextCursor: null };
    return {
      accountId,
      expanded,
      loading: mcp.loading,
      error: mcp.error,
      selectionError,
      pageIndex: mcp.pageIndex,
      sources: mcpPage.sources.map((source) => ({ ...source })),
      selected: selected.map((source) => ({ ...source })),
      hasPrevious: mcp.pageIndex > 0,
      hasNext: Boolean(mcp.pages[mcp.pageIndex + 1] || mcpPage.nextCursor),
      plugin: {
        loaded: plugin.pages.length > 0,
        loading: plugin.loading,
        error: plugin.error,
        pageIndex: plugin.pageIndex,
        sources: pluginPage.sources.map((source) => ({ ...source })),
        hasPrevious: plugin.pageIndex > 0,
        hasNext: Boolean(plugin.pages[plugin.pageIndex + 1] || pluginPage.nextCursor),
      },
      generation,
    };
  }

  async function loadDirectory(kind, cursor, targetIndex, { reset = false } = {}) {
    const directory = kind === 'plugin' ? plugin : mcp;
    const list = kind === 'plugin' ? listPluginSources : listSources;
    if (!accountId || directory.loading) return false;
    if (typeof list !== 'function') {
      directory.error = 'HOME_PLUGIN_SOURCE_LIST_UNAVAILABLE';
      return false;
    }
    const requestId = ++directory.requestSequence;
    const requestGeneration = generation;
    const requestAccountId = accountId;
    const requestController = new AbortController();
    directory.controller = requestController;
    directory.loading = true;
    directory.error = '';
    selectionError = '';
    directory.failedPage = null;
    try {
      const pageSize = kind === 'plugin' ? HOME_PLUGIN_SOURCE_PAGE_SIZE : HOME_MCP_SOURCE_PAGE_SIZE;
      const payload = { limit: pageSize, ...(cursor === null ? {} : { cursor }) };
      const result = await list(payload, { signal: requestController.signal, timeoutMs: 10_000 });
      if (requestId !== directory.requestSequence || requestGeneration !== generation || requestAccountId !== accountId) return false;
      const page = kind === 'plugin'
        ? normalizePluginSourcePage(result, cursor)
        : normalizeSourcePage(result, cursor);
      if (reset) directory.pages = [];
      directory.pages[targetIndex] = { ...page, cursor };
      directory.pageIndex = targetIndex;
      return true;
    } catch (caught) {
      if (requestId !== directory.requestSequence || requestGeneration !== generation || requestAccountId !== accountId) return false;
      directory.error = sourcePageError(caught, kind);
      directory.failedPage = { cursor, targetIndex };
      return false;
    } finally {
      if (requestId === directory.requestSequence && requestGeneration === generation) {
        directory.loading = false;
        directory.controller = null;
      }
    }
  }

  function loadPage(cursor, targetIndex) {
    return loadDirectory('mcp', cursor, targetIndex);
  }

  async function toggle(account) {
    setAccount(account);
    if (expanded) {
      expanded = false;
      return true;
    }
    expanded = true;
    if (!accountId) {
      mcp.error = 'HOME_MCP_SOURCE_ACCOUNT_REQUIRED';
      return false;
    }
    if (mcp.pages.length) return true;
    return loadPage(null, 0);
  }

  async function retry() {
    if (!expanded || mcp.loading) return false;
    const target = mcp.failedPage || (mcp.pages.length
      ? { cursor: mcp.pages[mcp.pageIndex].cursor, targetIndex: mcp.pageIndex }
      : { cursor: null, targetIndex: 0 });
    return loadPage(target.cursor, target.targetIndex);
  }

  async function next() {
    if (mcp.loading) return false;
    if (mcp.pages[mcp.pageIndex + 1]) {
      mcp.pageIndex += 1;
      mcp.error = '';
      selectionError = '';
      return true;
    }
    const page = mcp.pages[mcp.pageIndex];
    if (!page?.nextCursor) return false;
    return loadPage(page.nextCursor, mcp.pageIndex + 1);
  }

  function previous() {
    if (mcp.loading || mcp.pageIndex <= 0) return false;
    mcp.pageIndex -= 1;
    mcp.error = '';
    selectionError = '';
    return true;
  }

  async function loadPluginSources() {
    if (!expanded || !accountId) return false;
    return loadDirectory('plugin', null, 0, { reset: true });
  }

  async function retryPlugin() {
    if (!expanded || plugin.loading) return false;
    const target = plugin.failedPage || (plugin.pages.length
      ? { cursor: plugin.pages[plugin.pageIndex].cursor, targetIndex: plugin.pageIndex }
      : { cursor: null, targetIndex: 0 });
    return loadDirectory('plugin', target.cursor, target.targetIndex);
  }

  async function nextPlugin() {
    if (plugin.loading) return false;
    if (plugin.pages[plugin.pageIndex + 1]) {
      plugin.pageIndex += 1;
      plugin.error = '';
      selectionError = '';
      return true;
    }
    const page = plugin.pages[plugin.pageIndex];
    if (!page?.nextCursor) return false;
    return loadDirectory('plugin', page.nextCursor, plugin.pageIndex + 1);
  }

  function previousPlugin() {
    if (plugin.loading || plugin.pageIndex <= 0) return false;
    plugin.pageIndex -= 1;
    plugin.error = '';
    selectionError = '';
    return true;
  }

  function toggleSelection(sourceId, kind = 'mcp') {
    selectionError = '';
    if (!['mcp', 'plugin'].includes(kind)) {
      selectionError = 'HOME_SOURCE_KIND_INVALID';
      return { ok: false, code: selectionError };
    }
    const existing = selected.findIndex((source) => source.source_id === sourceId
      && (source.kind || 'mcp') === kind);
    if (existing >= 0) {
      selected.splice(existing, 1);
      return { ok: true, selected: false };
    }
    const directory = kind === 'plugin' ? plugin : mcp;
    const source = directory.pages.flatMap((page) => page.sources)
      .find((item) => item.source_id === sourceId);
    if (!source) {
      selectionError = kind === 'plugin'
        ? 'HOME_PLUGIN_SOURCE_NOT_IN_LOADED_PAGES'
        : 'HOME_MCP_SOURCE_NOT_IN_LOADED_PAGES';
      return { ok: false, code: selectionError };
    }
    if (selected.length >= HOME_MCP_SOURCE_SELECTION_LIMIT) {
      selectionError = 'HOME_MCP_SOURCE_SELECTION_LIMIT';
      return { ok: false, code: selectionError };
    }
    selected.push({ ...source });
    return { ok: true, selected: true };
  }

  function selectedIds(forAccountId = accountId) {
    if (forAccountId !== accountId) return [];
    return selected.filter((source) => (source.kind || 'mcp') === 'mcp')
      .map((source) => source.source_id);
  }

  function selectedPluginIds(forAccountId = accountId) {
    if (forAccountId !== accountId) return [];
    return selected.filter((source) => source.kind === 'plugin')
      .map((source) => source.source_id);
  }

  return {
    setAccount,
    snapshot,
    toggle,
    retry,
    next,
    previous,
    loadPluginSources,
    retryPlugin,
    nextPlugin,
    previousPlugin,
    toggleSelection,
    selectedIds,
    selectedPluginIds,
  };
}

export function createHomeChatSourceSnapshot(accountId, message, sourceIds = [], pluginSourceIds = [], contextOptions = null) {
  if (typeof message !== 'string' || !message.trim()) throw new TypeError('HOME_CHAT_MESSAGE_REQUIRED');
  if (!Array.isArray(sourceIds) || sourceIds.length > HOME_MCP_SOURCE_SELECTION_LIMIT
      || sourceIds.some((sourceId) => typeof sourceId !== 'string' || !SOURCE_ID_RE.test(sourceId))
      || new Set(sourceIds).size !== sourceIds.length) {
    throw new TypeError('HOME_MCP_SOURCE_IDS_INVALID');
  }
  if (!Array.isArray(pluginSourceIds)
      || pluginSourceIds.some((sourceId) => typeof sourceId !== 'string' || !PLUGIN_SOURCE_ID_RE.test(sourceId))
      || new Set(pluginSourceIds).size !== pluginSourceIds.length) {
    throw new TypeError('HOME_PLUGIN_SOURCE_IDS_INVALID');
  }
  if (sourceIds.length + pluginSourceIds.length > HOME_MCP_SOURCE_SELECTION_LIMIT) {
    throw new TypeError('HOME_CHAT_SOURCE_SELECTION_LIMIT');
  }
  const ids = Object.freeze(sourceIds.slice());
  const pluginIds = Object.freeze(pluginSourceIds.slice());
  const body = Object.freeze({
    message,
    ...(contextOptions || {}),
    ...(ids.length ? { mcp_source_ids: ids } : {}),
    ...(pluginIds.length ? { plugin_source_ids: pluginIds } : {}),
  });
  return Object.freeze({
    accountId: typeof accountId === 'string' ? accountId : '',
    message,
    sourceIds: ids,
    pluginSourceIds: pluginIds,
    body,
  });
}

export function homeChatSourceOptions(snapshot) {
  return {
    ...(snapshot?.body?.context_mode ? { contextMode: snapshot.body.context_mode, historyLimit: snapshot.body.history_limit } : {}),
    ...(snapshot?.sourceIds?.length ? { mcpSourceIds: [...snapshot.sourceIds] } : {}),
    ...(snapshot?.pluginSourceIds?.length ? { pluginSourceIds: [...snapshot.pluginSourceIds] } : {}),
  };
}

function sourceVerificationLabel(source) {
  if (source.unverified === true) return '未验证';
  if (source.unverified === false) return '未标记为未验证';
  return '验证状态缺失';
}

function renderHomePluginSourceSection(plugin, selected, selectionAtLimit, disabled) {
  const sources = Array.isArray(plugin?.sources) ? plugin.sources : [];
  const selectedIds = selected.filter((item) => item.kind === 'plugin').map((item) => item.source_id);
  const rows = sources.map((source) => {
    const isSelected = selectedIds.includes(source.source_id);
    const metadata = [
      '插件 ' + (source.plugin_id || '标识缺失'),
      '版本 ' + (source.active_version || '版本缺失'),
      source.created_at || '时间缺失',
      '来源状态 ' + (source.source_state || '状态缺失'),
      'Paper 数据资格：无',
    ];
    return '<li class="home-plugin-source" data-home-plugin-source-row>'
      + '<div class="home-plugin-source-summary"><code>' + html(source.source_id) + '</code><span>'
      + html(metadata.join(' · ')) + '</span></div>'
      + '<button type="button" class="btn btn-sm" data-home-act="toggle-home-source-selection" '
      + 'data-home-source-kind="plugin" data-home-source-id="' + html(source.source_id)
      + '" aria-pressed="' + (isSelected ? 'true' : 'false') + '" '
      + (disabled || plugin?.loading || (!isSelected && selectionAtLimit) ? 'disabled' : '') + '>'
      + (isSelected ? '移除引用' : '选择引用') + '</button></li>';
  }).join('');
  const error = plugin?.error
    ? '<div class="field-hint is-error" role="status">插件资料读取失败（' + html(plugin.error) + ')'
      + '<button type="button" class="btn btn-sm" data-home-act="retry-home-plugin-source-page" '
      + (disabled || plugin?.loading ? 'disabled' : '') + '>重试读取</button></div>'
    : '';
  const pager = plugin?.loaded && !error && (sources.length || plugin?.hasPrevious || plugin?.hasNext)
    ? '<div class="toolbar-inline"><button type="button" class="btn btn-sm" '
      + 'data-home-act="previous-home-plugin-source-page" '
      + (disabled || plugin?.loading || !plugin?.hasPrevious ? 'disabled' : '') + '>上一页</button>'
      + '<span class="field-hint">第 ' + (Number(plugin.pageIndex) + 1) + ' 页 · 本页 '
      + sources.length + ' 条</span><button type="button" class="btn btn-sm" '
      + 'data-home-act="next-home-plugin-source-page" '
      + (disabled || plugin?.loading || !plugin?.hasNext ? 'disabled' : '') + '>下一页</button></div>'
    : '';
  const rowsMarkup = sources.length
    ? '<ul class="home-plugin-source-list">' + rows + '</ul>'
    : plugin?.loaded && !plugin?.loading && !plugin?.error
      ? '<p class="field-hint">当前插件资料页为空。</p>'
      : '';
  const initialHint = !plugin?.loaded && !plugin?.loading && !plugin?.error
    ? '<p class="field-hint">点击按钮读取当前账户已保存的插件研究资料。</p>'
    : '';
  return '<section class="home-plugin-source-panel" aria-label="已保存的本机插件研究资料">'
    + '<div class="toolbar-inline"><strong>本机插件资料</strong>'
    + '<button type="button" class="btn btn-sm" data-home-act="load-home-plugin-sources" '
    + (disabled || plugin?.loading ? 'disabled' : '') + '>'
    + (plugin?.loaded ? '重新读取插件资料' : '读取已保存插件资料') + '</button></div>'
    + '<p class="field-hint">只读取本机已保存摘要；不会运行或安装插件。资料为 UNVERIFIED_LOCAL_PLUGIN，不具备 Paper 数据资格、交易权限或批准权限。</p>'
    + (plugin?.loading ? '<p class="field-hint" role="status">正在读取插件资料摘要…</p>' : '')
    + initialHint + error
    + (plugin?.error && sources.length ? '<ul class="home-plugin-source-list">' + rows + '</ul>' : rowsMarkup)
    + pager + '</section>';
}

export function renderHomeSourceSelector(state, { disabled = false } = {}) {
  const selected = Array.isArray(state?.selected) ? state.selected : [];
  const sources = Array.isArray(state?.sources) ? state.sources : [];
  const plugin = isRecord(state?.plugin) ? state.plugin : {};
  const expanded = state?.expanded === true;
  const selectionAtLimit = selected.length >= HOME_MCP_SOURCE_SELECTION_LIMIT;
  const selectedSummary = selected.length
    ? '<p class="field-hint" data-home-source-selection-summary>已选 ' + selected.length + '/'
      + HOME_MCP_SOURCE_SELECTION_LIMIT + ' 条：' + selected.map((source) =>
        html((source.kind === 'plugin' ? '插件 ' : 'MCP ') + source.source_id)).join('、') + '</p>'
    : '';
  const rows = sources.map((source) => {
    const isSelected = selected.some((item) =>
      (item.kind || 'mcp') === 'mcp' && item.source_id === source.source_id);
    const incomplete = source.summary_incomplete === true;
    const metadata = [
      source.server_id || '服务信息缺失',
      source.tool_name || '工具信息缺失',
      source.created_at || '时间信息缺失',
      sourceVerificationLabel(source),
      'Paper 数据资格：无',
    ];
    return '<li class="home-mcp-source" data-home-source-row>'
      + '<div class="home-mcp-source-summary"><code>' + html(source.source_id) + '</code><span>'
      + html(metadata.join(' · ')) + '</span>'
      + (incomplete ? '<span class="pill pill-warning">来源摘要不完整</span>' : '') + '</div>'
      + '<button type="button" class="btn btn-sm" data-home-act="toggle-home-source-selection" '
      + 'data-home-source-kind="mcp" data-home-source-id="' + html(source.source_id)
      + '" aria-pressed="' + (isSelected ? 'true' : 'false') + '" '
      + (disabled || state?.loading || (!isSelected && selectionAtLimit) ? 'disabled' : '') + '>'
      + (isSelected ? '移除引用' : '选择引用') + '</button></li>';
  }).join('');
  const error = state?.error
    ? '<div class="field-hint is-error" role="status">来源目录读取失败（' + html(state.error) + ')'
      + '<button type="button" class="btn btn-sm" data-home-act="retry-home-source-page" '
      + (disabled || state?.loading ? 'disabled' : '') + '>重试读取</button></div>'
    : '';
  const pageLabel = state?.sources
    ? '第 ' + ((Number(state.pageIndex) || 0) + 1) + ' 页 · 本页 ' + sources.length + ' 条'
    : '来源尚未读取';
  const pager = expanded && !error && (sources.length || state?.hasPrevious || state?.hasNext)
    ? '<div class="toolbar-inline"><button type="button" class="btn btn-sm" '
      + 'data-home-act="previous-home-source-page" '
      + (disabled || state?.loading || !state?.hasPrevious ? 'disabled' : '') + '>上一页</button>'
      + '<span class="field-hint">' + html(pageLabel) + '</span><button type="button" class="btn btn-sm" '
      + 'data-home-act="next-home-source-page" '
      + (disabled || state?.loading || !state?.hasNext ? 'disabled' : '') + '>下一页</button></div>'
    : '';
  const mcpRows = sources.length
    ? '<ul class="home-mcp-source-list">' + rows + '</ul>'
    : !state?.loading && !state?.error ? '<p class="field-hint">当前页没有可选 MCP 来源。</p>' : '';
  const mcpBody = expanded
    ? '<section class="home-mcp-source-panel" aria-label="已保存的 MCP 研究资料">'
      + '<strong>MCP 资料</strong><p class="field-hint">只读取当前 Paper 账户已保存来源的分页摘要；不会读取来源正文或调用 MCP 工具。资料是未验证研究参考，不具备 Paper 数据资格、交易权限或批准权限。</p>'
      + (state?.loading ? '<p class="field-hint" role="status">正在读取 MCP 来源摘要…</p>' : '')
      + error
      + (state?.selectionError
        ? '<p class="field-hint is-error" role="status">'
          + html(state.selectionError === 'HOME_MCP_SOURCE_SELECTION_LIMIT'
            ? 'MCP 与插件资料合计最多选择 4 条。' : state.selectionError) + '</p>'
        : '')
      + mcpRows + pager + '</section>'
    : '';
  const pluginBody = expanded
    ? renderHomePluginSourceSection(plugin, selected, selectionAtLimit, disabled)
    : '';
  return '<div class="home-mcp-sources" data-home-source-selector>'
    + '<button type="button" class="btn btn-sm" data-home-act="toggle-home-source-selector" '
    + 'aria-expanded="' + (expanded ? 'true' : 'false') + '" ' + (disabled ? 'disabled' : '') + '>'
    + (expanded ? '收起已保存资料' : '选择已保存的 MCP 资料（' + selected.length + '/'
      + HOME_MCP_SOURCE_SELECTION_LIMIT + '）') + '</button>'
    + selectedSummary + mcpBody + pluginBody + '</div>';
}
export function renderHomeAttachedPluginSources(sources, { requestedPluginSourceIds = [] } = {}) {
  const requested = Array.isArray(requestedPluginSourceIds)
    ? requestedPluginSourceIds.filter((sourceId) =>
      typeof sourceId === 'string' && PLUGIN_SOURCE_ID_RE.test(sourceId))
    : [];
  if (!Array.isArray(sources)) {
    return requested.length
      ? '<div class="home-attached-plugin-sources is-incomplete" role="status">'
        + '<strong>插件资料引用状态未确认</strong><p>本轮选择了插件资料，但服务端未返回实际引用摘要。</p></div>'
      : '';
  }
  const valid = sources.filter((source) => isRecord(source)
    && typeof source.source_id === 'string' && PLUGIN_SOURCE_ID_RE.test(source.source_id));
  if (!valid.length) {
    return requested.length
      ? '<div class="home-attached-plugin-sources is-incomplete" role="status">'
        + '<strong>插件资料引用状态未确认</strong><p>服务端未返回可核对的实际插件资料引用。</p></div>'
      : '';
  }
  const attachedIds = new Set(valid.map((source) => source.source_id));
  const missing = requested.filter((sourceId) => !attachedIds.has(sourceId));
  const rows = valid.map((source) => {
    const digest = typeof source.result_digest === 'string' && /^[0-9a-f]{64}$/.test(source.result_digest)
      ? '摘要 SHA-256：' + source.result_digest : '摘要校验值未提供';
    const truncated = source.context_truncated === true
      ? '引用上下文已截断'
      : source.context_truncated === false ? '引用上下文未标记截断' : '引用上下文完整性未提供';
    const state = source.source_state === 'UNVERIFIED_LOCAL_PLUGIN'
      ? source.source_state : '来源状态未确认';
    const paper = source.paper_data_eligible === false ? 'Paper 数据资格：无' : 'Paper 数据资格：未提供';
    const authority = source.execution_authority === false ? '交易/批准权限：无' : '交易/批准权限：未提供';
    const metadata = [
      '插件 ' + displayText(source.plugin_id, 128),
      '版本 ' + displayText(source.active_version, 128),
      displayText(source.created_at, 128) || '时间信息缺失',
      digest,
      state,
      truncated,
      paper,
      authority,
    ];
    return '<li><code>' + html(source.source_id) + '</code><span>'
      + html(metadata.join(' · ')) + '</span></li>';
  }).join('');
  return '<section class="home-attached-plugin-sources' + (missing.length ? ' is-incomplete' : '')
    + '" aria-label="服务端返回的本机插件资料引用"><strong>本轮实际引用的插件资料（服务端返回）</strong>'
    + '<ul>' + rows + '</ul>'
    + (missing.length ? '<p role="status">' + missing.map((sourceId) =>
      '<code>' + html(sourceId) + '</code>').join('、')
      + ' 未出现在服务端插件资料引用摘要中，引用状态未确认。</p>' : '')
    + '</section>';
}

function attachedVerificationLabel(source) {
  if (source.unverified === true) return '未验证';
  if (source.unverified === false) return '来源未标记为未验证';
  return '验证状态未提供';
}

function attachedCompletenessLabel(source) {
  if (source.truncated === true || source.context_truncated === true
      || source.incomplete === true || source.content_complete === false
      || source.content_status === 'TRUNCATED' || source.content_status === 'INCOMPLETE') {
    return '来源或引用上下文不完整/已截断';
  }
  if ((source.truncated === false && source.context_truncated === false)
      || source.incomplete === false || source.content_complete === true
      || source.content_status === 'COMPLETE') {
    return '来源与引用上下文未标记截断';
  }
  return '内容完整性未提供';
}

export function renderHomeAttachedSources(sources, { requestedSourceIds = [] } = {}) {
  const requested = Array.isArray(requestedSourceIds)
    ? requestedSourceIds.filter((sourceId) => typeof sourceId === 'string' && SOURCE_ID_RE.test(sourceId))
    : [];
  if (!Array.isArray(sources)) {
    return requested.length
      ? '<div class="home-attached-sources is-incomplete" role="status"><strong>引用状态未确认</strong><p>本轮选择了已保存资料，但服务端未返回实际引用摘要。</p></div>'
      : '';
  }
  const valid = sources.filter((source) => isRecord(source) && typeof source.source_id === 'string' && SOURCE_ID_RE.test(source.source_id));
  if (!valid.length) {
    return requested.length
      ? '<div class="home-attached-sources is-incomplete" role="status"><strong>引用状态未确认</strong><p>服务端未返回可核对的实际引用来源。</p></div>'
      : '';
  }
  const attachedIds = new Set(valid.map((source) => source.source_id));
  const missing = requested.filter((sourceId) => !attachedIds.has(sourceId));
  const rows = valid.map((source) => {
    const server = displayText(source.server_id, 128) || '服务信息缺失';
    const tool = displayText(source.tool_name, 128) || '工具信息缺失';
    const time = displayText(source.created_at, 128) || '时间信息缺失';
    const digest = typeof source.result_digest === 'string' && /^[0-9a-f]{64}$/.test(source.result_digest)
      ? `摘要 SHA-256：${source.result_digest}` : '摘要校验值未提供';
    const paperEligibility = source.paper_data_eligible === false ? 'Paper 数据资格：无' : 'Paper 数据资格：未提供';
    const executionAuthority = source.execution_authority === false ? '交易/批准权限：无' : '交易/批准权限：未提供';
    return `<li><code>${html(source.source_id)}</code><span>${html([server, tool, time, digest, attachedVerificationLabel(source), attachedCompletenessLabel(source), paperEligibility, executionAuthority].join(' · '))}</span></li>`;
  }).join('');
  return `<section class="home-attached-sources${missing.length ? ' is-incomplete' : ''}" aria-label="服务端返回的 MCP 引用摘要">
    <strong>本轮实际引用来源（服务端返回）</strong>
    <ul>${rows}</ul>
    ${missing.length ? `<p role="status">${missing.map((sourceId) => `<code>${html(sourceId)}</code>`).join('、')} 未出现在服务端引用摘要中，引用状态未确认。</p>` : ''}
  </section>`;
}
