import { post } from './api.js';

const $ = (id) => document.getElementById(id);
const SOURCE_PAGE_SIZE = 64;
const LABELS = {
  MCP_SERVER_NOT_FOUND: '找不到该服务，请重新读取配置。',
  MCP_SERVER_DISABLED: '服务已停用，请先在配置中启用。',
  MCP_TOOL_NOT_ALLOWED: '该工具尚未列入明确允许列表。',
  MCP_TOOL_FORBIDDEN: '工具名称触及写入或敏感语义，已拒绝。',
  MCP_DISCOVERY_REQUIRED: '请先由你点击发现工具，再选择允许项。',
  MCP_DISCOVERY_EXPIRED: '工具发现已过期，请重新手动发现。',
  MCP_STDIO_APPROVAL_REQUIRED: 'stdio 尚未得到本次会话明确批准。请先预览并确认程序范围。',
  MCP_APPCONTAINER_UNAVAILABLE: 'Windows AppContainer 隔离不可用；stdio 不会改用普通进程运行。',
  MCP_CONNECTION_FAILED: '连接或协议检查失败。请核对地址、网络范围与服务状态。',
  MCP_SOURCE_LIMIT_REACHED: '已达到本账户的 256 条 MCP 研究来源上限。',
  MCP_SENSITIVE_ARGUMENT_REFUSED: '参数包含账户、账本、订单、仓位或凭据字段，已拒绝。',
  MCP_CALL_LIMIT_REACHED: '已达到本会话为该服务配置的调用上限。',
  MCP_EXECUTABLE_UNAVAILABLE: '找不到可读取的 stdio 程序文件，请核对路径。',
  MCP_HTTP_CREDENTIAL_REQUIRED: '该 HTTP 服务需要凭据。请填写 Bearer Token 或自定义认证头值；空白仅在已有 DPAPI 凭据时表示保留。',
  MCP_HTTP_CREDENTIAL_INVALID: 'HTTP 凭据格式不适用于所选认证方式，请检查值后重试。',
  MCP_HTTP_AUTH_HEADER_INVALID: '自定义认证头名称无效或属于禁止覆盖的控制头。',
  MCP_ENDPOINT_NOT_ALLOWED: '服务重定向已拒绝；请直接填写你批准的最终地址。',
  MCP_SECRET_JSON_INVALID: '密钥须为有效 JSON 对象；本次密钥输入已清空，请重新输入。',
  MCP_ARGUMENTS_INVALID: '启动参数须为 JSON 数组；本次密钥输入已清空。',
  MCP_SECRET_CLEAR_ROTATE_CONFLICT: '不能同时清除并轮换凭据；本次密钥输入已清空。',
};

function node(tag, className = '', text = '') {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text !== undefined && text !== null) element.textContent = String(text);
  return element;
}

function errorCode(error) {
  return error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code || 'MCP_REQUEST_FAILED';
}

function describeError(code) {
  return `${LABELS[code] || 'MCP 动作未完成，请检查配置和服务状态。'}（${code}）`;
}

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isFullSourceDto(response, expectedSourceId) {
  const source = response?.source;
  return response?.paper_data_eligible === false
    && isRecord(source)
    && source.source_id === expectedSourceId
    && typeof source.schema === 'string'
    && typeof source.server_id === 'string'
    && typeof source.tool_name === 'string'
    && isRecord(source.arguments)
    && typeof source.result === 'string'
    && typeof source.result_digest === 'string'
    && source.result_digest.length > 0
    && Number.isSafeInteger(source.result_bytes)
    && source.result_bytes >= 0
    && typeof source.created_at === 'string'
    && typeof source.truncated === 'boolean'
    && typeof source.unverified === 'boolean'
    && source.paper_data_eligible === false;
}

async function send(action, payload, options) {
  return post(`/api/workbench/mcp_${action}`, payload, options);
}

function parseJson(text, code) {
  try { return JSON.parse(text); }
  catch { throw Object.assign(new Error(code), { code }); }
}

function bindMcpData() {
  const refresh = $('mcp-refresh');
  if (!refresh || refresh.dataset?.mcpBound === 'true') return;
  if (refresh.dataset) refresh.dataset.mcpBound = 'true';

  let servers = [];
  let descriptors = [];
  let sourceSaveToken = '';
  let sourceSettingsRevision = 0;
  let sourceSettingsSignature = '[]';
  let sourceContextKey = '';
  let sourceItems = [];
  let sourceCursors = [null];
  let sourcePageIndex = 0;
  let sourceNextCursor = null;
  let sourcePageLoaded = false;
  let sourceListBusy = false;
  let sourceListSequence = 0;
  let sourceListController = null;
  let sourceDetailSequence = 0;
  let sourcePager = null;
  let sourceExportButton = null;
  let currentSourceDetail = null;
  let currentSourceDetailSourceId = '';
  let currentSourceDetailContext = '';
  const sessionApproved = new Set();

  function status(text, error = false) {
    const target = $('mcp-status');
    if (target) {
      target.textContent = text;
      target.className = `field-hint${error ? ' is-error' : ''}`;
    }
  }

  function selectedServer() {
    return servers.find((item) => item.server_id === $('mcp-selected-server')?.value) || null;
  }

  function serverSettingsView(config) {
    return {
      server_id: config?.server_id || '',
      display_name: config?.display_name || '',
      transport: config?.transport || '',
      enabled: !!config?.enabled,
      base_url: config?.base_url || '',
      network: config?.network || '',
      http_auth_mode: config?.http_auth_mode || '',
      http_auth_header: config?.http_auth_header || '',
      command: config?.command || '',
      cwd: config?.cwd || '',
      scope_root: config?.scope_root || '',
      env_keys: Array.isArray(config?.env_keys) ? config.env_keys : [],
      allowed_tools: Array.isArray(config?.allowed_tools) ? config.allowed_tools : [],
      timeout_seconds: config?.timeout_seconds ?? null,
      max_output_bytes: config?.max_output_bytes ?? null,
      tool_result_max_bytes: config?.tool_result_max_bytes ?? null,
      max_calls_per_run: config?.max_calls_per_run ?? null,
    };
  }

  function settingsSignature(values) {
    return JSON.stringify((Array.isArray(values) ? values : [])
      .map(serverSettingsView)
      .sort((left, right) => left.server_id.localeCompare(right.server_id)));
  }

  function currentSourceContextKey() {
    return `${sourceSettingsRevision}:${selectedServer()?.server_id || ''}:${sourceSettingsSignature}`;
  }

  function updateSourcePager() {
    if (!sourcePager) return;
    const first = $('mcp-source-first');
    const previous = $('mcp-source-previous');
    const next = $('mcp-source-next');
    const page = $('mcp-source-page-status');
    if (first) first.disabled = sourceListBusy || !sourcePageLoaded || sourcePageIndex === 0;
    if (previous) previous.disabled = sourceListBusy || !sourcePageLoaded || sourcePageIndex === 0;
    if (next) next.disabled = sourceListBusy || !sourcePageLoaded || !sourceNextCursor;
    if (page) {
      page.textContent = sourcePageLoaded
        ? `第 ${sourcePageIndex + 1} 页 · 本页 ${sourceItems.length} 条 · ${sourceNextCursor ? '还有更早来源' : '已到最早来源'}`
        : '来源游标页尚未读取';
    }
    const refresh = $('mcp-source-refresh');
    if (refresh) refresh.disabled = sourceListBusy;
  }

  function ensureSourcePager() {
    if (sourcePager) return sourcePager;
    const list = $('mcp-source-list');
    const detail = $('mcp-source-detail');
    const parent = list?.parentElement;
    if (!list || !parent) return null;
    sourcePager = node('nav', 'button-row');
    sourcePager.id = 'mcp-source-pagination';
    sourcePager.setAttribute('aria-label', 'MCP 来源游标分页');
    const first = node('button', 'btn', '首页');
    first.id = 'mcp-source-first';
    first.type = 'button';
    const previous = node('button', 'btn', '上一页');
    previous.id = 'mcp-source-previous';
    previous.type = 'button';
    const page = node('span', 'field-hint', '来源游标页尚未读取');
    page.id = 'mcp-source-page-status';
    const next = node('button', 'btn', '下一页');
    next.id = 'mcp-source-next';
    next.type = 'button';
    sourcePager.append(first, previous, page, next);
    if (detail?.parentElement === parent && typeof parent.insertBefore === 'function') {
      parent.insertBefore(sourcePager, detail);
    } else {
      parent.append(sourcePager);
    }
    first.addEventListener('click', () => { void loadSourcePage(null, 0); });
    previous.addEventListener('click', () => {
      if (sourcePageIndex > 0) void loadSourcePage(sourceCursors[sourcePageIndex - 1], sourcePageIndex - 1);
    });
    next.addEventListener('click', () => {
      if (sourceNextCursor) void loadSourcePage(sourceNextCursor, sourcePageIndex + 1);
    });
    return sourcePager;
  }

  function setSourceExportReady(ready) {
    if (!sourceExportButton) return;
    sourceExportButton.hidden = !ready;
    sourceExportButton.disabled = !ready;
  }

  function clearCurrentSourceDetail(message = '') {
    currentSourceDetail = null;
    currentSourceDetailSourceId = '';
    currentSourceDetailContext = '';
    setSourceExportReady(false);
    const detail = $('mcp-source-detail');
    if (detail) detail.textContent = message;
  }

  function ensureSourceExportControl() {
    if (sourceExportButton) return sourceExportButton;
    const detail = $('mcp-source-detail');
    const parent = detail?.parentElement;
    if (!detail || !parent) return null;
    const actions = node('div', 'button-row');
    actions.id = 'mcp-source-detail-actions';
    sourceExportButton = node('button', 'btn', '导出完整 JSON');
    sourceExportButton.id = 'mcp-source-export';
    sourceExportButton.type = 'button';
    sourceExportButton.hidden = true;
    sourceExportButton.disabled = true;
    actions.append(sourceExportButton);
    parent.append(actions);
    sourceExportButton.addEventListener('click', () => {
      if (!currentSourceDetail) {
        setSourceExportReady(false);
        return;
      }
      if (currentSourceDetailContext !== sourceContextKey
          || currentSourceDetailSourceId !== currentSourceDetail.source_id
          || currentSourceDetailContext !== currentSourceContextKey()) {
        syncSourceContext();
        clearCurrentSourceDetail();
        status('来源设置上下文已变化；请重新读取来源详情后再导出。', true);
        return;
      }
      let objectUrl = '';
      let anchor = null;
      try {
        const safeSourceId = currentSourceDetailSourceId
          .replace(/[^A-Za-z0-9._-]/g, '_')
          .slice(0, 96) || 'source';
        const blob = new Blob([JSON.stringify(currentSourceDetail, null, 2)], {
          type: 'application/json;charset=utf-8',
        });
        objectUrl = URL.createObjectURL(blob);
        anchor = node('a');
        anchor.href = objectUrl;
        anchor.download = `mcp-source-${safeSourceId}.json`;
        anchor.hidden = true;
        document.body?.append(anchor);
        anchor.click();
        status('已请求浏览器下载完整来源 JSON；浏览器是否保存由浏览器决定。');
      } catch {
        status('无法请求浏览器下载来源 JSON。', true);
      } finally {
        anchor?.remove();
        if (objectUrl) {
          const schedule = window?.setTimeout?.bind(window) || globalThis.setTimeout.bind(globalThis);
          schedule(() => URL.revokeObjectURL(objectUrl), 1000);
        }
      }
    });
    return sourceExportButton;
  }

  function renderSourcePage() {
    const container = $('mcp-source-list');
    if (!container) return;
    container.replaceChildren();
    if (!sourcePageLoaded) {
      container.append(node('p', 'empty-state', '服务设置上下文已变化；点击“读取来源目录”后重新读取第一页。'));
      updateSourcePager();
      return;
    }
    if (!sourceItems.length) {
      container.append(node('p', 'empty-state', '此游标页没有研究来源。'));
      updateSourcePager();
      return;
    }
    for (const source of sourceItems) {
      const row = node('div', 'button-row');
      const sourceId = typeof source.source_id === 'string' ? source.source_id : '来源标识未提供';
      const open = node('button', 'btn', `打开 ${sourceId}`);
      open.type = 'button';
      open.disabled = typeof source.source_id !== 'string' || !source.source_id;
      open.addEventListener('click', async () => {
        if (syncSourceContext()) return;
        const context = sourceContextKey;
        if (context !== currentSourceContextKey()) {
          syncSourceContext();
          return;
        }
        const sequence = ++sourceDetailSequence;
        clearCurrentSourceDetail('正在读取所选研究来源详情…');
        status('正在读取所选研究来源详情。');
        try {
          const detail = await send('get_source', { source_id: source.source_id });
          if (context !== sourceContextKey || sequence !== sourceDetailSequence
              || context !== currentSourceContextKey()) {
            syncSourceContext();
            return;
          }
          if (!isFullSourceDto(detail, source.source_id)) throw new Error('MCP_SOURCE_DETAIL_INVALID');
          currentSourceDetail = detail.source;
          currentSourceDetailSourceId = source.source_id;
          currentSourceDetailContext = context;
          $('mcp-source-detail').textContent = JSON.stringify(detail.source, null, 2);
          setSourceExportReady(true);
          status('已读取所选完整来源详情；该来源不具备 Paper 数据资格。');
        } catch (error) {
          if (context === sourceContextKey && sequence === sourceDetailSequence) {
            clearCurrentSourceDetail(describeError(errorCode(error)));
            status(describeError(errorCode(error)), true);
          }
        }
      });
      const unverified = Object.hasOwn(source, 'unverified') ? String(source.unverified) : '未提供';
      const eligibility = Object.hasOwn(source, 'paper_data_eligible')
        ? String(source.paper_data_eligible) : '未提供';
      const summary = `${sourceId}；服务 ${source.server_id ?? '未提供'}；工具 ${source.tool_name ?? '未提供'}；${source.result_bytes ?? '未提供'} 字节；摘要 ${source.result_digest ?? '未提供'}；unverified=${unverified}；paper_data_eligible=${eligibility}`;
      row.append(open, node('span', 'field-hint', summary));
      container.append(row);
    }
    updateSourcePager();
  }

  function syncSourceContext() {
    const next = currentSourceContextKey();
    if (next === sourceContextKey) return false;
    sourceContextKey = next;
    sourceListSequence += 1;
    sourceListController?.abort();
    sourceListController = null;
    sourceListBusy = false;
    sourceCursors = [null];
    sourcePageIndex = 0;
    sourceNextCursor = null;
    sourceItems = [];
    sourcePageLoaded = false;
    sourceDetailSequence += 1;
    clearCurrentSourceDetail();
    renderSourcePage();
    return true;
  }

  sourceSettingsSignature = settingsSignature(servers);
  sourceContextKey = currentSourceContextKey();

  function normalizeSourcePage(body, requestCursor) {
    if (!body || typeof body !== 'object' || Array.isArray(body)
        || !Array.isArray(body.sources) || body.sources.length > SOURCE_PAGE_SIZE
        || body.paper_data_eligible !== false) {
      throw new Error('MCP_SOURCE_PAGE_INVALID');
    }
    const nextCursor = body.next_cursor === undefined ? null : body.next_cursor;
    if (!(nextCursor === null || (typeof nextCursor === 'string' && nextCursor.length > 0 && nextCursor.length <= 1024))
        || (nextCursor !== null && nextCursor === requestCursor)
        || body.sources.some((source) => !source || typeof source !== 'object' || Array.isArray(source))) {
      throw new Error('MCP_SOURCE_PAGE_INVALID');
    }
    return { sources: body.sources, nextCursor };
  }

  async function loadSourcePage(cursor, targetPageIndex) {
    const container = $('mcp-source-list');
    if (!container || sourceListBusy || !sourceContextKey) return false;
    const context = currentSourceContextKey();
    if (context !== sourceContextKey) {
      syncSourceContext();
      if (cursor !== null || targetPageIndex !== 0) return false;
    }
    const sequence = ++sourceListSequence;
    const controller = new AbortController();
    sourceListController = controller;
    sourceListBusy = true;
    updateSourcePager();
    status(`正在读取第 ${targetPageIndex + 1} 页来源；当前页面在读取成功前保留。`);
    try {
      const request = { limit: SOURCE_PAGE_SIZE, ...(cursor === null ? {} : { cursor }) };
      const body = await send('list_sources', request, { signal: controller.signal, timeoutMs: 10_000 });
      if (sequence !== sourceListSequence || context !== sourceContextKey || currentSourceContextKey() !== context) return false;
      const page = normalizeSourcePage(body, cursor);
      sourceItems = page.sources;
      sourceNextCursor = page.nextCursor;
      sourcePageIndex = targetPageIndex;
      if (targetPageIndex === 0) sourceCursors = [null];
      else sourceCursors[targetPageIndex] = cursor;
      sourcePageLoaded = true;
      renderSourcePage();
      status(`已读取第 ${sourcePageIndex + 1} 页 ${sourceItems.length} 条研究来源；${sourceNextCursor ? '可继续查询更早来源' : '已到当前最早来源'}。所有来源均不具备 Paper 数据资格。`);
      return true;
    } catch (error) {
      if (sequence !== sourceListSequence || context !== sourceContextKey) return false;
      status(describeError(errorCode(error)), true);
      return false;
    } finally {
      if (sequence === sourceListSequence) {
        sourceListBusy = false;
        sourceListController = null;
        updateSourcePager();
      }
    }
  }

  function refreshTransportFields() {
    const stdio = $('mcp-transport')?.value === 'stdio';
    if ($('mcp-http-fields')) $('mcp-http-fields').hidden = stdio;
    if ($('mcp-stdio-fields')) $('mcp-stdio-fields').hidden = !stdio;
    refreshHttpAuthFields();
  }

  function refreshHttpAuthFields() {
    const mode = $('mcp-http-auth-mode')?.value || 'NONE';
    const http = $('mcp-transport')?.value === 'http';
    if ($('mcp-http-auth-header-field')) $('mcp-http-auth-header-field').hidden = !http || mode !== 'CUSTOM_HEADER';
    if ($('mcp-http-auth-secret-field')) $('mcp-http-auth-secret-field').hidden = !http || mode === 'NONE';
    if ($('mcp-http-clear-secret-field')) $('mcp-http-clear-secret-field').hidden = !http;
  }

  function renderServerSelectors(prefer = '') {
    const select = $('mcp-selected-server');
    if (!select) return;
    const current = prefer || select.value;
    select.replaceChildren(node('option', '', '请选择已保存的 MCP 服务'));
    select.children[0].value = '';
    for (const item of servers) {
      const choice = node('option', '', `${item.display_name}（${item.transport}；${item.enabled ? '启用' : '停用'}）`);
      choice.value = item.server_id;
      select.append(choice);
    }
    if (servers.some((item) => item.server_id === current)) select.value = current;
    renderSelectedServerState();
  }

  function renderSelectedServerState() {
    const config = selectedServer();
    const panel = $('mcp-discovery-panel');
    if (panel) panel.hidden = !servers.length;
    const approval = $('mcp-stdio-approval');
    if (approval) approval.hidden = !config || config.transport !== 'stdio';
    if ($('mcp-stdio-preview-text') && (!config || config.transport !== 'stdio')) {
      $('mcp-stdio-preview-text').textContent = 'stdio 服务需要先预览并批准本次会话。';
    }
    descriptors = [];
    sourceSaveToken = '';
    if ($('mcp-tool-list')) $('mcp-tool-list').replaceChildren();
    if ($('mcp-tool-select')) {
      $('mcp-tool-select').replaceChildren(node('option', '', '先发现并保存允许工具'));
      $('mcp-tool-select').disabled = true;
    }
    if ($('mcp-save-allowed')) $('mcp-save-allowed').disabled = true;
    if ($('mcp-result')) $('mcp-result').textContent = '';
    if ($('mcp-save-source')) {
      $('mcp-save-source').hidden = true;
      $('mcp-save-source').disabled = true;
    }
    const confirm = $('mcp-stdio-approve');
    if (confirm) { confirm.hidden = true; confirm.disabled = true; }
  }

  function renderServers() {
    const container = $('mcp-server-list');
    if (!container) return;
    container.replaceChildren();
    if (!servers.length) {
      container.append(node('p', 'empty-state', '本账户尚未保存 MCP 服务。添加配置不会连接服务。'));
      return;
    }
    for (const config of servers) {
      const card = node('article', 'card stack-2');
      card.append(node('strong', '', config.display_name));
      card.append(node('p', 'field-hint', `服务 ID：${config.server_id}；传输：${config.transport}；状态：${config.enabled ? '已启用' : '已停用'}；允许工具：${(config.allowed_tools || []).length} 个。`));
      if (config.transport === 'http') {
        const authLabel = config.http_auth_mode === 'BEARER' ? 'Bearer'
          : config.http_auth_mode === 'CUSTOM_HEADER' ? `自定义头 ${config.http_auth_header}` : '无认证';
        card.append(node('p', 'field-hint', `HTTP 认证：${authLabel}；DPAPI 凭据引用：${config.http_credential_ref ? '存在（值不回显）' : '未配置'}。`));
      }
      card.append(node('p', 'field-hint', `READ_ONLY；配置保存不代表已连接、工具可信或 Paper 有资格。`));
      const actions = node('div', 'button-row');
      const edit = node('button', 'btn', '编辑');
      edit.type = 'button';
      edit.addEventListener('click', () => openEditor(config));
      actions.append(edit);
      if (config.enabled) {
        const disable = node('button', 'btn', '停用');
        disable.type = 'button';
        disable.addEventListener('click', async () => {
          try {
            await send('disable', { server_id: config.server_id });
            sessionApproved.delete(config.server_id);
            sourceSettingsRevision += 1;
            syncSourceContext();
            await loadServers(config.server_id);
            status('服务已停用。未执行连接或工具调用。');
          } catch (error) { status(describeError(errorCode(error)), true); }
        });
        actions.append(disable);
      }
      card.append(actions);
      container.append(card);
    }
  }

  async function loadServers(prefer = '') {
    const body = await send('list', {});
    const nextServers = Array.isArray(body.servers) ? body.servers : [];
    const nextSignature = settingsSignature(nextServers);
    if (nextSignature !== sourceSettingsSignature) sourceSettingsRevision += 1;
    sourceSettingsSignature = nextSignature;
    servers = nextServers;
    renderServers();
    renderServerSelectors(prefer);
    syncSourceContext();
    status(servers.length ? `已读取 ${servers.length} 个本账户服务配置；未连接、发现或调用服务。` : '本账户没有 MCP 服务配置；未连接任何服务。');
  }

  function openEditor(config = null) {
    const form = $('mcp-config-form');
    if (!form) return;
    form.hidden = false;
    if ($('mcp-config-heading')) $('mcp-config-heading').textContent = config ? '编辑只读服务' : '添加只读服务';
    const values = {
      'mcp-server-id': config?.server_id || '',
      'mcp-display-name': config?.display_name || '',
      'mcp-transport': config?.transport || 'http',
      'mcp-enabled': config ? !!config.enabled : true,
      'mcp-base-url': config?.base_url || '',
      'mcp-network': config?.network === 'PRIVATE' ? 'PRIVATE' : 'REMOTE',
      'mcp-http-auth-mode': config?.http_auth_mode || 'NONE',
      'mcp-http-auth-header': config?.http_auth_header || '',
      'mcp-http-auth-secret': '',
      'mcp-http-clear-secret': false,
      'mcp-command': config?.command || '',
      'mcp-args': JSON.stringify(config?.args || []),
      'mcp-cwd': config?.cwd || '',
      'mcp-scope-root': config?.scope_root || '',
      'mcp-env-keys': (config?.env_keys || []).join(', '),
      'mcp-secret-values': '',
    };
    for (const [id, value] of Object.entries(values)) {
      const target = $(id);
      if (!target) continue;
      if (id === 'mcp-enabled' || id === 'mcp-http-clear-secret') target.checked = value;
      else target.value = value;
    }
    if ($('mcp-server-id')) $('mcp-server-id').disabled = !!config;
    clearConfigSecrets();
    refreshTransportFields();
  }

  function showConfigSecrets(visible = false) {
    const field = $('mcp-secret-values');
    if (field) field.type = visible ? 'text' : 'password';
    const toggle = $('mcp-toggle-secret-values');
    if (toggle) {
      toggle.textContent = visible ? '隐藏本次输入' : '显示本次输入';
      toggle.setAttribute('aria-pressed', String(visible));
    }
  }

  function clearConfigSecrets() {
    for (const id of ['mcp-secret-values', 'mcp-http-auth-secret']) if ($(id)) $(id).value = '';
    if ($('mcp-http-clear-secret')) $('mcp-http-clear-secret').checked = false;
    showConfigSecrets(false);
  }

  function renderDiscoveredTools(config) {
    const container = $('mcp-tool-list');
    if (!container) return;
    container.replaceChildren();
    const allowed = new Set(config?.allowed_tools || []);
    if (!descriptors.length) {
      container.append(node('p', 'empty-state', '未发现工具。只有点击“现在发现工具”后才会连接该服务。'));
      return;
    }
    for (const descriptor of descriptors) {
      const row = node('article', 'card stack-2');
      const label = node('label', 'check');
      const checkbox = node('input');
      checkbox.type = 'checkbox';
      checkbox.value = descriptor.name;
      checkbox.checked = !!descriptor.allowed_by_name_policy && allowed.has(descriptor.name);
      checkbox.disabled = !descriptor.allowed_by_name_policy;
      label.append(checkbox, node('span', '', `${descriptor.name}${descriptor.allowed_by_name_policy ? '' : '（写入或敏感语义，禁止允许）'}`));
      row.append(label);
      row.append(node('p', 'field-hint', descriptor.description || '服务未提供说明。'));
      row.append(node('pre', 'field-hint', JSON.stringify(descriptor.input_schema || {}, null, 2)));
      container.append(row);
    }
    const save = $('mcp-save-allowed');
    if (save) save.disabled = false;
  }

  function renderAllowedTools(config) {
    const select = $('mcp-tool-select');
    if (!select) return;
    const allowed = new Set(config?.allowed_tools || []);
    const options = descriptors.filter((item) => allowed.has(item.name));
    select.replaceChildren(node('option', '', options.length ? '请选择工具' : '没有已允许工具'));
    select.children[0].value = '';
    for (const item of options) {
      const choice = node('option', '', `${item.name} — ${item.description || '无说明'}`);
      choice.value = item.name;
      select.append(choice);
    }
    select.disabled = options.length === 0;
  }

  refresh.addEventListener('click', async () => {
    try { await loadServers(); }
    catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-add-server')?.addEventListener('click', () => openEditor());
  $('mcp-cancel-config')?.addEventListener('click', () => {
    clearConfigSecrets();
    $('mcp-config-form').hidden = true;
  });
  $('mcp-toggle-secret-values')?.addEventListener('click', () => {
    showConfigSecrets($('mcp-secret-values')?.type === 'password');
  });
  $('mcp-transport')?.addEventListener('change', () => { clearConfigSecrets(); refreshTransportFields(); });
  $('mcp-http-auth-mode')?.addEventListener('change', refreshHttpAuthFields);
  $('mcp-config-form')?.addEventListener('submit', async (event) => {
    event.preventDefault();
    const transport = $('mcp-transport').value;
    try {
      const envKeys = transport === 'stdio'
        ? $('mcp-env-keys').value.split(',').map((item) => item.trim()).filter(Boolean)
        : [];
      let secretValues = {};
      const clearSecret = transport === 'http' && !!$('mcp-http-clear-secret').checked;
      if (transport === 'stdio') {
        const secretText = $('mcp-secret-values').value.trim();
        secretValues = secretText ? parseJson(secretText, 'MCP_SECRET_JSON_INVALID') : {};
        if (!secretValues || Array.isArray(secretValues) || typeof secretValues !== 'object') throw Object.assign(new Error('MCP_SECRET_JSON_INVALID'), { code: 'MCP_SECRET_JSON_INVALID' });
      } else {
        const httpSecret = $('mcp-http-auth-secret').value;
        const serverId = $('mcp-server-id').value.trim();
        if (httpSecret) secretValues[`mcp-http-auth-${serverId}`] = httpSecret;
        if (clearSecret && httpSecret) throw Object.assign(new Error('MCP_SECRET_CLEAR_ROTATE_CONFLICT'), { code: 'MCP_SECRET_CLEAR_ROTATE_CONFLICT' });
      }
      const args = transport === 'stdio' ? parseJson($('mcp-args').value, 'MCP_ARGUMENTS_INVALID') : [];
      if (!Array.isArray(args)) throw Object.assign(new Error('MCP_ARGUMENTS_INVALID'), { code: 'MCP_ARGUMENTS_INVALID' });
      const config = {
        server_id: $('mcp-server-id').value.trim(),
        display_name: $('mcp-display-name').value.trim(),
        transport,
        enabled: !!$('mcp-enabled').checked,
        classification: 'READ_ONLY',
        allowed_tools: [],
        command: transport === 'stdio' ? $('mcp-command').value.trim() : '',
        args,
        cwd: transport === 'stdio' ? $('mcp-cwd').value.trim() : '',
        scope_root: transport === 'stdio' ? $('mcp-scope-root').value.trim() : '',
        env_keys: envKeys,
        base_url: transport === 'http' ? $('mcp-base-url').value.trim() : '',
        network: transport === 'http' ? $('mcp-network').value : 'NONE',
        http_auth_mode: transport === 'http' ? $('mcp-http-auth-mode').value : 'NONE',
        http_auth_header: transport === 'http'
          ? ($('mcp-http-auth-mode').value === 'BEARER' ? 'Authorization'
            : $('mcp-http-auth-mode').value === 'CUSTOM_HEADER' ? $('mcp-http-auth-header').value.trim() : '')
          : '',
        timeout_seconds: 10,
        max_output_bytes: 65536,
        tool_result_max_bytes: 8192,
        max_calls_per_run: 6,
      };
      // Keep values only in this explicit request, not in the visible draft
      // while the response is pending. A failed save requires fresh input.
      clearConfigSecrets();
      await send('save', { config, secret_values: secretValues, clear_secret: clearSecret });
      sessionApproved.delete(config.server_id);
      sourceSettingsRevision += 1;
      syncSourceContext();
      clearConfigSecrets();
      $('mcp-config-form').hidden = true;
      await loadServers(config.server_id);
      status('只读服务配置已保存。保存不会连接服务；HTTP 凭据留空会保留已有值，轮换或认证方式变更后需重新手动发现。stdio 发现前仍需本次会话批准。');
    } catch (error) {
      clearConfigSecrets();
      // Never reflect a server/transport exception that could contain input.
      const code = errorCode(error);
      status(describeError(Object.hasOwn(LABELS, code) ? code : 'MCP_REQUEST_FAILED') + ' 本次密钥输入已清空。', true);
    }
  });
  $('mcp-selected-server')?.addEventListener('change', () => {
    renderSelectedServerState();
    syncSourceContext();
  });
  $('mcp-discover')?.addEventListener('click', async () => {
    const config = selectedServer();
    if (!config) { status('请先选择一个已保存服务。', true); return; }
    if (config.transport === 'stdio' && !sessionApproved.has(config.server_id)) {
      status('stdio 需要先预览实际程序信息并明确批准；当前未启动程序。', true);
      return;
    }
    status('正在执行你明确请求的工具发现；不会调用发现到的工具。');
    try {
      const body = await send('discover', { server_id: config.server_id });
      if (body.state !== 'discovered_unverified') {
        status(describeError(body.reason_code || 'MCP_CONNECTION_FAILED'), true);
        return;
      }
      descriptors = Array.isArray(body.tools) ? body.tools : [];
      renderDiscoveredTools(config);
      renderAllowedTools(config);
      status(`已发现 ${descriptors.length} 个工具及其说明和参数结构；服务与返回数据仍未验证。`);
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-stdio-preview')?.addEventListener('click', async () => {
    const config = selectedServer();
    if (!config || config.transport !== 'stdio') return;
    try {
      const preview = await send('stdio_approval_preview', { server_id: config.server_id });
      $('mcp-stdio-preview-text').textContent = `请核对：启动命令 ${preview.command}；解析后的程序文件 ${preview.resolved_executable_path}；参数 ${JSON.stringify(preview.args)}；工作目录 ${preview.cwd}；文件范围 ${preview.scope_root}；程序 SHA-256 ${preview.executable_sha256}（${preview.executable_bytes} 字节）；环境变量名 ${preview.environment_keys.join(', ') || '无'}。批准仅限本次应用会话。`;
      const confirm = $('mcp-stdio-approve');
      confirm.dataset.approvalToken = preview.approval_token;
      confirm.hidden = false;
      confirm.disabled = false;
      status('stdio 程序信息已预览；尚未批准，也尚未启动。');
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-stdio-approve')?.addEventListener('click', async (event) => {
    const config = selectedServer();
    const approvalToken = event.currentTarget?.dataset?.approvalToken || $('mcp-stdio-approve').dataset?.approvalToken;
    if (!config || !approvalToken) return;
    try {
      await send('stdio_approve', { server_id: config.server_id, approval_token: approvalToken, confirm: true });
      sessionApproved.add(config.server_id);
      $('mcp-stdio-approve').disabled = true;
      status('已明确批准该 stdio 程序在本次会话中按现有 AppContainer 运行。');
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-save-allowed')?.addEventListener('click', async () => {
    const config = selectedServer();
    if (!config) return;
    const names = [];
    for (const row of $('mcp-tool-list')?.children || []) {
      const checkbox = row.children?.[0]?.children?.[0];
      if (checkbox?.checked && !checkbox.disabled) names.push(checkbox.value);
    }
    try {
      const body = await send('save_allowed_tools', { server_id: config.server_id, tools: names });
      sourceSettingsRevision += 1;
      servers = servers.map((item) => item.server_id === config.server_id ? body.server : item);
      const nextSignature = settingsSignature(servers);
      sourceSettingsSignature = nextSignature;
      renderServers();
      renderDiscoveredTools(body.server);
      renderAllowedTools(body.server);
      syncSourceContext();
      status(`已保存 ${names.length} 个明确允许工具；其他工具仍不可调用。`);
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-run')?.addEventListener('click', async () => {
    const config = selectedServer();
    const toolName = $('mcp-tool-select')?.value;
    if (!config || !toolName) { status('请选择服务和允许工具。', true); return; }
    try {
      const argumentsValue = parseJson($('mcp-tool-arguments').value, 'MCP_ARGUMENTS_INVALID');
      const body = await send('run', { server_id: config.server_id, tool_name: toolName, arguments: argumentsValue });
      if (body.state === 'unavailable') {
        status(describeError(body.reason_code), true);
        $('mcp-result').textContent = `不可用原因：${body.reason_code}`;
        return;
      }
      $('mcp-result').textContent = `${body.state === 'success_unverified' ? '调用成功，结果未验证' : '工具返回错误'}\n${body.result}\n\n来源摘要：${body.result_digest}；${body.result_bytes} 字节；${body.truncated ? '已截断' : '未截断'}；paper_data_eligible=false`;
      sourceSaveToken = body.source_save_token || '';
      const saveButton = $('mcp-save-source');
      saveButton.hidden = !sourceSaveToken;
      saveButton.disabled = !sourceSaveToken;
      status(body.state === 'success_unverified' ? '手动调用已完成，数据仅为未验证研究结果。' : '工具报告错误；没有研究来源保存凭据。', body.state !== 'success_unverified');
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  $('mcp-save-source')?.addEventListener('click', async () => {
    if (!sourceSaveToken) return;
    try {
      const body = await send('save_source', { source_save_token: sourceSaveToken });
      sourceSaveToken = '';
      $('mcp-save-source').disabled = true;
      $('mcp-save-source').hidden = true;
      status(`已保存未验证研究来源：${body.source_id}。仅可作为研究材料引用，不具备 Paper 数据资格。`);
    } catch (error) { status(describeError(errorCode(error)), true); }
  });
  ensureSourcePager();
  ensureSourceExportControl();
  $('mcp-source-refresh')?.addEventListener('click', () => {
    syncSourceContext();
    const page = sourcePageLoaded ? sourcePageIndex : 0;
    const cursor = sourcePageLoaded ? sourceCursors[page] : null;
    void loadSourcePage(cursor, page);
  });

  // Mounting binds controls only. All service and source actions require clicks.
}

export { bindMcpData };
