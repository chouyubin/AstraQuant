import { post } from './api.js';

const MAX_PLUGIN_UPLOAD_BYTES = 512_000;
const $ = (id) => document.getElementById(id);
let dataPluginContextKey = 'unavailable';
let dataPluginContextChanged = null;

function node(tag, className, text) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text != null) element.textContent = String(text);
  return element;
}

function option(value, label) {
  const element = node('option', '', label);
  element.value = value;
  return element;
}

function requestError(body, status) {
  const code = body?.code || body?.error_code || body?.error;
  return new Error(typeof code === 'string' && code ? code : `HTTP_${status}`);
}

async function postArchive(action, file, approvalToken = '') {
  if (!file || !Number.isSafeInteger(file.size) || file.size <= 0
      || file.size > MAX_PLUGIN_UPLOAD_BYTES) {
    throw new Error('DATA_PLUGIN_PACKAGE_SIZE_INVALID');
  }
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size || bytes.byteLength > MAX_PLUGIN_UPLOAD_BYTES) {
    throw new Error('DATA_PLUGIN_PACKAGE_SIZE_INVALID');
  }
  const headers = {
    'Content-Type': 'application/octet-stream',
    'X-AQN-CSRF': window.__AQN_TOKEN || '',
  };
  if (approvalToken) headers['X-AQN-PLUGIN-APPROVAL'] = approvalToken;
  const response = await fetch(`/api/workbench/data_plugin_${action}`, {
    method: 'POST',
    headers,
    body: bytes,
  });
  let body = null;
  try { body = await response.json(); } catch { /* use the status code below */ }
  if (!response.ok) throw requestError(body, response.status);
  return body;
}

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function pluginContextKey(state) {
  if (!isRecord(state)) return 'unavailable';
  const accountId = state.runtime?.ledger?.account_id
    || state.account_setup?.account?.account_id
    || state.profile_restore?.account_id
    || '';
  const profileId = state.profile_restore?.profile_id || state.profile_id || '';
  return [profileId, accountId, state.stage || ''].map(String).join('|');
}

export function updateDataPluginContext(state) {
  const next = pluginContextKey(state);
  if (next === dataPluginContextKey) return false;
  const previous = dataPluginContextKey;
  dataPluginContextKey = next;
  dataPluginContextChanged?.(next, previous);
  return true;
}

function validPluginSourcePage(value) {
  return isRecord(value)
    && Array.isArray(value.sources)
    && value.sources.length <= 32
    && value.sources.every((item) => isRecord(item)
      && typeof item.source_id === 'string'
      && item.source_id.length > 0)
    && Object.prototype.hasOwnProperty.call(value, 'next_cursor')
    && (value.next_cursor === null
      || (typeof value.next_cursor === 'string' && value.next_cursor.length > 0));
}

function validPluginSourceDetail(value, expectedSourceId) {
  const source = value?.source;
  return isRecord(source)
    && source.source_id === expectedSourceId
    && typeof source.plugin_id === 'string'
    && source.plugin_id.length > 0
    && typeof source.active_version === 'string'
    && source.active_version.length > 0
    && typeof source.created_at === 'string'
    && source.created_at.length > 0
    && typeof source.result_digest === 'string'
    && source.result_digest.length > 0
    && Object.prototype.hasOwnProperty.call(source, 'result')
    && source.source_state === 'UNVERIFIED_LOCAL_PLUGIN'
    && source.paper_data_eligible === false
    && source.execution_authority === false
    && (source.package_digest === undefined || typeof source.package_digest === 'string');
}

function validInstalledPlugin(value) {
  return isRecord(value)
    && typeof value.plugin_id === 'string' && value.plugin_id.length > 0
    && typeof value.active_version === 'string' && value.active_version.length > 0
    && typeof value.enabled === 'boolean'
    && Array.isArray(value.installed_versions)
    && value.installed_versions.every((item) => isRecord(item)
      && typeof item.version === 'string' && item.version.length > 0)
    && Array.isArray(value.declared_capabilities)
    && value.declared_capabilities.every((item) => typeof item === 'string')
    && typeof value.runtime_isolation === 'string';
}

function validInstalledPluginList(value) {
  return isRecord(value)
    && value.source_state === 'UNVERIFIED_LOCAL_PLUGIN'
    && value.paper_data_eligible === false
    && value.execution_authority === false
    && Array.isArray(value.plugins)
    && value.plugins.every(validInstalledPlugin)
    && new Set(value.plugins.map((plugin) => plugin.plugin_id)).size === value.plugins.length;
}

function validPluginLifecycleReceipt(value, pluginId, operation, enabled) {
  return isRecord(value)
    && value.operation === operation
    && value.source_state === 'UNVERIFIED_LOCAL_PLUGIN'
    && value.paper_data_eligible === false
    && value.execution_authority === false
    && validInstalledPlugin(value.plugin)
    && value.plugin.plugin_id === pluginId
    && value.plugin.enabled === enabled;
}

function pluginActionOutcomeUnknown(error) {
  return error?.code === 'REQUEST_TIMEOUT_UNKNOWN'
    || !Number.isInteger(error?.status)
    || error.status === 408
    || error.status >= 500;
}

function safeFilenamePart(value, fallback) {
  const safe = String(value ?? '')
    .replace(/[^A-Za-z0-9._-]+/g, '_')
    .replace(/^\.+/, '')
    .slice(0, 64);
  return safe || fallback;
}

function renderPreview(container, preview) {
  if (!container) return;
  if (!preview) {
    container.replaceChildren();
    return;
  }
  const summary = node('div', 'stack-2');
  const fields = [
    ['插件', `${preview.plugin_id} ${preview.version}`],
    ['许可证', preview.license],
    ['能力声明', (preview.capabilities || []).join('、') || '无'],
    ['入口', preview.entrypoint],
    ['压缩包 SHA-256', preview.archive_sha256],
    ['包大小', `${preview.archive_bytes} 字节；展开 ${preview.expanded_bytes} 字节`],
    ['文件', `${preview.files_total} 个；下方最多显示 ${preview.files.length} 个`],
    ['预览结论', preview.lifecycle_action === 'install' ? '可安装' :
      preview.lifecycle_action === 'upgrade' ? '可升级' : '该版本已安装，可使用回滚管理'],
    ['来源状态', '本机插件，未验证；不能提升 Paper 数据资格。'],
  ];
  for (const [label, value] of fields) {
    summary.append(node('p', 'field-hint', `${label}：${value ?? '未提供'}`));
  }
  const list = node('ul', 'field-hint');
  for (const file of preview.files || []) {
    list.append(node('li', '', `${file.path} · ${file.sha256}`));
  }
  summary.append(list);
  container.replaceChildren(summary);
}

function renderInstalled(
  list, plugins, readSelect, refreshInstalled, onPluginChanged = () => {},
  contextKey = dataPluginContextKey, isLifecycleBusy = () => false, onPluginToggle = () => {},
) {
  if (readSelect) {
    const enabledCount = plugins.filter((plugin) => plugin.enabled).length;
    const options = [option('', enabledCount ? '选择已启用插件' : '没有已启用插件')];
    for (const plugin of plugins) {
      const item = option(plugin.plugin_id, plugin.plugin_id + (plugin.enabled ? '' : '（已停用）'));
      item.disabled = !plugin.enabled;
      options.push(item);
    }
    readSelect.replaceChildren(...options);
    readSelect.disabled = enabledCount === 0;
  }
  if (!list) return;
  if (!plugins.length) {
    list.replaceChildren(node('p', 'empty-state', '当前账户没有已安装插件。'));
    return;
  }
  const cards = [];
  for (const plugin of plugins) {
    const card = node('article', 'plugin-installed-card stack-2');
    card.append(node('h4', 'card-title', `${plugin.plugin_id} · 当前 ${plugin.active_version}`));
    card.append(node('p', 'field-hint',
      `能力：${plugin.declared_capabilities.join('、') || '无'}；运行边界：${plugin.runtime_isolation}；状态：${plugin.enabled ? '已启用' : '已停用'}（持久保存）。`));
    card.append(node('p', 'field-hint',
      '来源：UNVERIFIED_LOCAL_PLUGIN；paper_data_eligible=false；execution_authority=false。启用或停用都不会提升权限。'));
    const versionField = node('div', 'field');
    versionField.append(node('label', '', `回滚到 ${plugin.plugin_id} 的已安装版本`));
    const versions = node('select', 'select');
    versions.append(option('', '选择目标版本'));
    for (const item of plugin.installed_versions || []) {
      const versionOption = option(item.version, item.version + (item.version === plugin.active_version ? '（当前）' : ''));
      versions.append(versionOption);
    }
    versionField.append(versions);
    card.append(versionField);
    const actions = node('div', 'button-row');
    const toggle = node('button', 'btn', plugin.enabled ? '停用插件' : '启用插件');
    toggle.type = 'button';
    toggle.dataset.pluginLifecycle = 'true';
    toggle.disabled = isLifecycleBusy();
    const desiredEnabled = !plugin.enabled;
    const operation = desiredEnabled ? 'enable' : 'disable';
    const operationLabel = desiredEnabled ? '启用' : '停用';
    let toggleArmed = false;
    toggle.addEventListener('click', async () => {
      if (contextKey !== dataPluginContextKey || isLifecycleBusy()) return;
      if (!toggleArmed) {
        toggleArmed = true;
        toggle.textContent = `再次点击确认${operationLabel} ${plugin.plugin_id}`;
        return;
      }
      await onPluginToggle(plugin.plugin_id, operation, contextKey);
    });
    actions.append(toggle);
    const rollback = node('button', 'btn', '确认回滚到所选版本');
    rollback.type = 'button';
    rollback.dataset.pluginLifecycle = 'true';
    rollback.disabled = !versions.value || versions.value === plugin.active_version;
    versions.addEventListener('change', () => {
      rollback.disabled = !versions.value || versions.value === plugin.active_version;
    });
    rollback.addEventListener('click', async () => {
      if (isLifecycleBusy()) return;
      rollback.disabled = true;
      try {
        await post('/api/workbench/data_plugin_rollback', {
          plugin_id: plugin.plugin_id,
          version: versions.value,
          confirm: true,
        });
        onPluginChanged();
        if ($('data-plugin-status')) $('data-plugin-status').textContent = `已将 ${plugin.plugin_id} 切换到 ${versions.value}；来源仍未验证。`;
        await refreshInstalled();
      } catch (error) {
        rollback.disabled = false;
        if ($('data-plugin-status')) $('data-plugin-status').textContent = error.message;
      }
    });
    const uninstall = node('button', 'btn', '卸载插件');
    uninstall.type = 'button';
    uninstall.dataset.pluginLifecycle = 'true';
    let uninstallArmed = false;
    uninstall.addEventListener('click', async () => {
      if (isLifecycleBusy()) return;
      if (!uninstallArmed) {
        uninstallArmed = true;
        uninstall.textContent = `再次点击确认卸载 ${plugin.plugin_id} 的全部版本`;
        return;
      }
      uninstall.disabled = true;
      try {
        await post('/api/workbench/data_plugin_uninstall', {
          plugin_id: plugin.plugin_id,
          confirm: true,
        });
        onPluginChanged();
        if ($('data-plugin-status')) $('data-plugin-status').textContent = `已卸载 ${plugin.plugin_id}。`;
        await refreshInstalled();
      } catch (error) {
        uninstall.disabled = false;
        uninstallArmed = false;
        uninstall.textContent = '卸载插件';
        if ($('data-plugin-status')) $('data-plugin-status').textContent = error.message;
      }
    });
    actions.append(rollback, uninstall);
    card.append(actions);
    cards.push(card);
  }
  list.replaceChildren(...cards);
}

export function bindDataPlugins() {
  const upload = $('data-plugin-package');
  const previewButton = $('data-plugin-preview');
  const confirmButton = $('data-plugin-confirm');
  const previewStatus = $('data-plugin-preview-status');
  const previewDetails = $('data-plugin-preview-details');
  const status = $('data-plugin-status');
  const installedList = $('data-plugin-installed-list');
  const readSelect = $('data-plugin-read-id');
  const sourceStatus = $('data-plugin-source-status');
  const sourcePageStatus = $('data-plugin-source-page-status');
  const sourceList = $('data-plugin-source-list');
  const sourceDetailStatus = $('data-plugin-source-detail-status');
  const sourceDetailNode = $('data-plugin-source-detail');
  const sourceExportButton = $('data-plugin-source-export');
  const sourceRefreshButton = $('data-plugin-source-refresh');
  const sourcePreviousButton = $('data-plugin-source-previous');
  const sourceNextButton = $('data-plugin-source-next');
  let approval = null;
  let busy = false;
  let installedRequestId = 0;
  let installedPlugins = [];
  let pluginReadBusy = false;
  let pluginLifecycleBusy = false;
  let sourceContext = dataPluginContextKey;
  let sourceItems = [];
  let sourcePageCursors = [null];
  let sourcePageIndex = 0;
  let sourceNextCursor = null;
  let sourcePageLoaded = false;
  let sourcePageBusy = false;
  let sourcePageRequest = 0;
  let sourceDetailRequest = 0;
  let currentSourceDetailDto = null;
  let currentSourceDetailId = '';
  let currentSourceDetailContext = '';
  let sourceExportObjectUrl = '';

  function updateReadControls() {
    const runButton = $('data-plugin-run');
    const selected = installedPlugins.find((plugin) => plugin.plugin_id === (readSelect?.value || ''));
    if (runButton) runButton.disabled = pluginReadBusy || pluginLifecycleBusy || selected?.enabled !== true;
  }

  function renderInstalledCatalog() {
    renderInstalled(installedList, installedPlugins, readSelect, refreshInstalled, () => {
      resetSourceDirectory('插件版本或安装状态已变化；旧来源详情和导出已清除，请重新读取来源历史。');
    }, dataPluginContextKey, () => pluginLifecycleBusy, changePluginEnabled);
  }

  function setPluginLifecycleBusy(value) {
    pluginLifecycleBusy = Boolean(value);
    if (pluginLifecycleBusy) {
      for (const button of installedList?.querySelectorAll('button[data-plugin-lifecycle]') || []) {
        button.disabled = true;
      }
    } else if (installedPlugins.length) renderInstalledCatalog();
    updateReadControls();
  }

  function setSourceExportReady(ready) {
    if (!sourceExportButton) return;
    sourceExportButton.hidden = !ready;
    sourceExportButton.disabled = !ready;
  }

  function revokeSourceExportUrl() {
    if (!sourceExportObjectUrl) return;
    try { URL.revokeObjectURL(sourceExportObjectUrl); } catch { /* URL cleanup is best effort. */ }
    sourceExportObjectUrl = '';
  }

  function clearSourceDetail(message = '') {
    currentSourceDetailDto = null;
    currentSourceDetailId = '';
    currentSourceDetailContext = '';
    revokeSourceExportUrl();
    setSourceExportReady(false);
    if (sourceDetailStatus) sourceDetailStatus.textContent = message;
    if (sourceDetailNode) sourceDetailNode.textContent = '';
  }

  function updateSourcePager() {
    if (sourcePageStatus) {
      sourcePageStatus.textContent = sourcePageLoaded
        ? '第 ' + (sourcePageIndex + 1) + ' 页 · 本页 ' + sourceItems.length + ' 条 · '
          + (sourceNextCursor ? '还有来源' : '已到末页')
        : '来源历史尚未读取。';
    }
    if (sourceRefreshButton) sourceRefreshButton.disabled = sourcePageBusy;
    if (sourcePreviousButton) sourcePreviousButton.disabled =
      sourcePageBusy || !sourcePageLoaded || sourcePageIndex <= 0;
    if (sourceNextButton) sourceNextButton.disabled =
      sourcePageBusy || !sourcePageLoaded || !sourceNextCursor;
  }

  function renderSourcePage() {
    if (!sourceList) return;
    sourceList.replaceChildren();
    if (!sourcePageLoaded) {
      sourceList.append(node('p', 'empty-state', '点击“读取来源历史”后查看当前账户已保存的只读输出。'));
      updateSourcePager();
      return;
    }
    if (!sourceItems.length) {
      sourceList.append(node('p', 'empty-state', '当前页没有已保存的插件来源。'));
      updateSourcePager();
      return;
    }
    for (const item of sourceItems) {
      const card = node('article', 'plugin-source-card stack-2');
      const sourceId = String(item.source_id || '');
      const pluginId = String(item.plugin_id || '插件标识未提供');
      const version = String(item.active_version || '版本未提供');
      card.append(node('h5', 'card-title', pluginId + ' · ' + version));
      card.append(node('p', 'field-hint', '来源 ID：' + sourceId));
      card.append(node('p', 'field-hint', '创建时间：' + String(item.created_at || '未提供')));
      card.append(node('p', 'field-hint', '结果摘要：' + String(item.result_digest || '未提供')));
      const open = node('button', 'btn', '读取完整详情');
      open.type = 'button';
      open.disabled = !sourceId;
      open.addEventListener('click', () => { void loadSourceDetail(sourceId); });
      card.append(open);
      sourceList.append(card);
    }
    updateSourcePager();
  }

  function resetSourceDirectory(message) {
    sourcePageRequest += 1;
    sourceDetailRequest += 1;
    sourcePageBusy = false;
    sourceItems = [];
    sourcePageCursors = [null];
    sourcePageIndex = 0;
    sourceNextCursor = null;
    sourcePageLoaded = false;
    clearSourceDetail('');
    renderSourcePage();
    if (sourceStatus) sourceStatus.textContent = message;
    updateSourcePager();
  }

  async function loadSourcePage(cursor, pageIndex, reset = false) {
    if (sourcePageBusy) return;
    const requestId = ++sourcePageRequest;
    const requestContext = sourceContext;
    sourcePageBusy = true;
    clearSourceDetail('来源页面变化后，请重新读取所选来源的完整详情。');
    if (sourceStatus) sourceStatus.textContent = '正在读取本机保存的插件来源目录；不会运行插件。';
    updateSourcePager();
    const payload = { limit: 32 };
    if (cursor !== null && cursor !== undefined) payload.cursor = cursor;
    try {
      const response = await post('/api/workbench/data_plugin_list_sources', payload);
      if (requestId !== sourcePageRequest || requestContext !== sourceContext) return;
      if (!validPluginSourcePage(response)) throw new Error('DATA_PLUGIN_SOURCE_LIST_RESPONSE_INVALID');
      if (reset) sourcePageCursors = [null];
      if (pageIndex > 0) sourcePageCursors[pageIndex] = cursor;
      sourcePageIndex = pageIndex;
      sourceItems = response.sources;
      sourceNextCursor = response.next_cursor;
      sourcePageLoaded = true;
      renderSourcePage();
      if (sourceStatus) {
        sourceStatus.textContent = '已读取 ' + sourceItems.length
          + ' 条来源摘要；这里只读取本机档案，不会运行插件或请求外部数据。';
      }
    } catch (error) {
      if (requestId !== sourcePageRequest || requestContext !== sourceContext) return;
      if (sourceStatus) sourceStatus.textContent = error.message || 'DATA_PLUGIN_SOURCE_LIST_FAILED';
    } finally {
      if (requestId === sourcePageRequest && requestContext === sourceContext) {
        sourcePageBusy = false;
        updateSourcePager();
      }
    }
  }

  async function loadSourceDetail(sourceId) {
    if (!sourceId || !sourcePageLoaded
        || !sourceItems.some((item) => item.source_id === sourceId)) {
      clearSourceDetail('请先从当前账户的来源列表中选择一条记录。');
      return;
    }
    const requestId = ++sourceDetailRequest;
    const requestContext = sourceContext;
    clearSourceDetail('正在读取所选来源的完整详情…');
    if (sourceStatus) sourceStatus.textContent = '正在读取来源详情；不会运行插件或请求外部数据。';
    try {
      const response = await post('/api/workbench/data_plugin_get_source', { source_id: sourceId });
      if (requestId !== sourceDetailRequest || requestContext !== sourceContext) return;
      if (!validPluginSourceDetail(response, sourceId)) {
        throw new Error('DATA_PLUGIN_SOURCE_DETAIL_RESPONSE_INVALID');
      }
      currentSourceDetailDto = response;
      currentSourceDetailId = sourceId;
      currentSourceDetailContext = requestContext;
      if (sourceDetailStatus) {
        sourceDetailStatus.textContent = '完整来源详情已读取；状态为 UNVERIFIED_LOCAL_PLUGIN，paper_data_eligible=false，execution_authority=false。';
      }
      if (sourceStatus) sourceStatus.textContent = '已读取所选来源的完整详情。';
      if (sourceDetailNode) sourceDetailNode.textContent = JSON.stringify(response, null, 2);
      setSourceExportReady(true);
    } catch (error) {
      if (requestId !== sourceDetailRequest || requestContext !== sourceContext) return;
      clearSourceDetail(error.message || 'DATA_PLUGIN_SOURCE_DETAIL_FAILED');
      if (sourceStatus) sourceStatus.textContent = '来源详情读取失败；旧详情已清除，不能导出旧内容。';
    }
  }

  dataPluginContextChanged = (next) => {
    sourceContext = next;
    resetSourceDirectory('账户或工作台上下文已变化；旧来源列表、详情和导出已清除。请重新读取来源历史。');
    installedRequestId += 1;
    installedPlugins = [];
    installedList?.replaceChildren(node('p', 'empty-state', '账户或工作台上下文已变化；请重新读取已安装插件。'));
    readSelect?.replaceChildren(option('', '请先读取已安装插件'));
    if (readSelect) readSelect.disabled = true;
    updateReadControls();
  };
  if (sourceExportButton) {
    sourceExportButton.hidden = true;
    sourceExportButton.disabled = true;
    sourceExportButton.addEventListener('click', () => {
      const source = currentSourceDetailDto?.source;
      if (!currentSourceDetailDto || !source
          || currentSourceDetailContext !== sourceContext
          || source.source_id !== currentSourceDetailId
          || sourceContext !== dataPluginContextKey) {
        clearSourceDetail('来源详情上下文已变化；请重新读取详情后再导出。');
        if (sourceStatus) sourceStatus.textContent = '来源详情上下文已变化；当前没有可导出的详情。';
        return;
      }
      let anchor = null;
      try {
        revokeSourceExportUrl();
        sourceExportObjectUrl = URL.createObjectURL(new Blob(
          [JSON.stringify(currentSourceDetailDto, null, 2)],
          { type: 'application/json;charset=utf-8' },
        ));
        anchor = node('a');
        anchor.href = sourceExportObjectUrl;
        anchor.download = 'plugin-source-'
          + safeFilenamePart(source.plugin_id, 'plugin') + '-'
          + safeFilenamePart(source.active_version, 'version') + '-'
          + safeFilenamePart(source.source_id, 'source') + '.json';
        anchor.hidden = true;
        document.body?.append(anchor);
        anchor.click();
        if (sourceStatus) sourceStatus.textContent =
          '已请求浏览器下载完整来源 JSON；浏览器是否保存由浏览器决定。';
        const url = sourceExportObjectUrl;
        globalThis.setTimeout(() => {
          if (sourceExportObjectUrl === url) revokeSourceExportUrl();
        }, 1000);
      } catch {
        revokeSourceExportUrl();
        if (sourceStatus) sourceStatus.textContent = '无法请求浏览器下载来源 JSON。';
      } finally {
        anchor?.remove();
      }
    });
  }
  sourceRefreshButton?.addEventListener('click', () => {
    void loadSourcePage(null, 0, true);
  });
  sourcePreviousButton?.addEventListener('click', () => {
    if (sourcePageIndex <= 0) return;
    void loadSourcePage(sourcePageCursors[sourcePageIndex - 1], sourcePageIndex - 1);
  });
  sourceNextButton?.addEventListener('click', () => {
    if (!sourceNextCursor) return;
    void loadSourcePage(sourceNextCursor, sourcePageIndex + 1);
  });
  renderSourcePage();
  updateSourcePager();

  function setApproval(value) {
    approval = value;
    const allowed = value?.lifecycle_action === 'install' || value?.lifecycle_action === 'upgrade';
    if (confirmButton) {
      confirmButton.hidden = !allowed;
      confirmButton.disabled = busy || !allowed;
      confirmButton.textContent = value?.lifecycle_action === 'upgrade'
        ? '确认升级此插件' : '确认安装此插件';
    }
    renderPreview(previewDetails, value);
  }

  async function refreshInstalled({ quiet = false } = {}) {
    const requestId = ++installedRequestId;
    const requestContext = dataPluginContextKey;
    if (!quiet && status) status.textContent = '正在读取当前账户的已安装插件…';
    try {
      const response = await post('/api/workbench/data_plugin_list', {});
      if (requestId !== installedRequestId || requestContext !== dataPluginContextKey) return null;
      if (!validInstalledPluginList(response)) throw new Error('DATA_PLUGIN_LIST_RESPONSE_INVALID');
      const plugins = response.plugins;
      installedPlugins = plugins;
      renderInstalled(installedList, plugins, readSelect, refreshInstalled, () => {
        resetSourceDirectory('插件版本或安装状态已变化；旧来源详情和导出已清除，请重新读取来源历史。');
      }, requestContext, () => pluginLifecycleBusy, changePluginEnabled);
      updateReadControls();
      if (!quiet && status) status.textContent = plugins.length
        ? `已读取 ${plugins.length} 个插件；来源仍是 UNVERIFIED_LOCAL_PLUGIN，paper_data_eligible=false，execution_authority=false。`
        : '当前账户没有已安装插件。';
      return plugins;
    } catch (error) {
      if (requestId !== installedRequestId || requestContext !== dataPluginContextKey) return null;
      installedPlugins = [];
      readSelect?.replaceChildren(option('', '读取失败；请刷新后重试'));
      if (readSelect) readSelect.disabled = true;
      updateReadControls();
      if (status) status.textContent = error.message || 'DATA_PLUGIN_LIST_FAILED';
      if (installedList) installedList.replaceChildren(node('p', 'empty-state', '读取失败；请查看上方错误码后重试。'));
      return null;
    }
  }

  async function changePluginEnabled(pluginId, operation, requestContext) {
    if (pluginLifecycleBusy || requestContext !== dataPluginContextKey
        || !['enable', 'disable'].includes(operation)) return;
    const desiredEnabled = operation === 'enable';
    const label = desiredEnabled ? '启用' : '停用';
    setPluginLifecycleBusy(true);
    if (status) status.textContent = desiredEnabled
      ? `正在启用 ${pluginId}；权限保持未验证，来源档案不会删除。`
      : `正在停用 ${pluginId}；不会卸载插件或删除来源档案。`;

    let receiptValid = false;
    let failure = null;
    let outcomeUnknown = false;
    let currentPlugins = null;
    try {
      const response = await post(`/api/workbench/data_plugin_${operation}`, {
        plugin_id: pluginId,
        confirm: true,
      });
      receiptValid = validPluginLifecycleReceipt(
        response, pluginId, desiredEnabled ? 'enabled' : 'disabled', desiredEnabled,
      );
      outcomeUnknown = !receiptValid;
    } catch (error) {
      failure = error;
      outcomeUnknown = pluginActionOutcomeUnknown(error);
    }

    try {
      if (requestContext === dataPluginContextKey) {
        currentPlugins = await refreshInstalled({ quiet: true });
      }
    } finally {
      setPluginLifecycleBusy(false);
    }

    if (requestContext !== dataPluginContextKey) return;
    const current = currentPlugins?.find((plugin) => plugin.plugin_id === pluginId);
    const currentLabel = current
      ? `刷新清单显示当前状态：${current.enabled ? '已启用' : '已停用'}。`
      : '当前状态无法从已安装插件清单确认；请手动刷新后再继续。';
    const archiveNote = '启用或停用不会卸载插件或删除来源档案；权限仍为 UNVERIFIED_LOCAL_PLUGIN、paper_data_eligible=false、execution_authority=false。';

    if (receiptValid && current?.enabled === desiredEnabled) {
      if (status) status.textContent = `已收到并核验所有者回执，${pluginId}已${label}；${currentLabel}${archiveNote}`;
      return;
    }
    if (receiptValid && current) {
      if (status) status.textContent = `所有者回执显示${pluginId}已${label}，但刷新清单状态不一致；当前以清单为准。${currentLabel}${archiveNote}`;
      return;
    }
    if (receiptValid) {
      const listNote = currentPlugins === null
        ? '安装清单未能确认最新状态；请手动刷新。'
        : '刷新清单没有返回该插件；请核对当前账户。';
      if (status) status.textContent = `已核验所有者的${label}回执，但${listNote}当前状态尚未完整确认。${archiveNote}`;
      return;
    }
    if (failure && !outcomeUnknown) {
      const errorCode = failure.code || failure.body?.error_code || failure.body?.error || failure.message;
      if (status) status.textContent = `本机服务拒绝了${label}请求（${errorCode || 'DATA_PLUGIN_LIFECYCLE_FAILED'}）。${currentLabel}${archiveNote}`;
      return;
    }
    if (current?.enabled === desiredEnabled) {
      if (status) status.textContent = `请求结果未由有效回执确认；刷新清单只确认 ${pluginId} 当前${desiredEnabled ? '已启用' : '已停用'}，不据此推断操作响应。${archiveNote}`;
      return;
    }
    if (status) status.textContent = `${failure ? '请求结果未知' : '操作回执无效或不完整'}；${currentLabel}${archiveNote}请先读取当前状态，不要据此重复提交。`;
  }

  upload?.addEventListener('change', () => {
    setApproval(null);
    if (previewStatus) previewStatus.textContent = '包文件已更改；请重新预览，旧确认已失效。';
  });
  previewButton?.addEventListener('click', async () => {
    const file = upload?.files?.[0];
    if (!file || busy) return;
    busy = true;
    setApproval(null);
    if (previewStatus) previewStatus.textContent = '正在校验所选压缩包…';
    previewButton.disabled = true;
    try {
      const result = await postArchive('preview', file);
      setApproval(result);
      if (previewStatus) previewStatus.textContent = result.lifecycle_action === 'already_installed'
        ? '预览完成：该版本已安装，不会再次安装或执行。'
        : `预览完成：${result.lifecycle_action === 'upgrade' ? '升级' : '安装'}需要你单独确认。`;
    } catch (error) {
      setApproval(null);
      if (previewStatus) previewStatus.textContent = error.message;
    } finally {
      busy = false;
      previewButton.disabled = false;
      if (confirmButton) confirmButton.disabled = !approval;
    }
  });
  confirmButton?.addEventListener('click', async () => {
    const file = upload?.files?.[0];
    if (!file || !approval || busy) return;
    const selected = approval;
    busy = true;
    confirmButton.disabled = true;
    if (previewStatus) previewStatus.textContent = '正在重新提交原始包体并核对预览摘要…';
    try {
      const result = await postArchive(selected.lifecycle_action, file, selected.preview_token);
      resetSourceDirectory('插件安装状态已变化；请重新读取来源历史。');
      if (previewStatus) previewStatus.textContent =
        `${result.operation === 'upgrade' ? '升级' : '安装'}完成；插件输出仍未验证。`;
      setApproval(null);
      upload.value = '';
      await refreshInstalled();
    } catch (error) {
      if (previewStatus) previewStatus.textContent = error.message;
      setApproval(null);
    } finally {
      busy = false;
      if (confirmButton) confirmButton.disabled = true;
      if (previewButton) previewButton.disabled = false;
    }
  });
  $('data-plugin-refresh')?.addEventListener('click', () => { void refreshInstalled(); });
  readSelect?.addEventListener('change', updateReadControls);
  $('data-plugin-run')?.addEventListener('click', async () => {
    const pluginId = readSelect?.value || '';
    const parametersText = $('data-plugin-read-parameters')?.value || '{}';
    const resultNode = $('data-plugin-read-result');
    if (!pluginId) {
      if (resultNode) resultNode.textContent = '请选择已安装插件。';
      return;
    }
    const selectedPlugin = installedPlugins.find((plugin) => plugin.plugin_id === pluginId);
    if (!selectedPlugin || selectedPlugin.enabled !== true) {
      if (resultNode) resultNode.textContent = '该插件未启用，或当前安装状态未核验；未发送只读请求。请刷新列表并先明确启用插件。';
      updateReadControls();
      return;
    }
    if (pluginReadBusy || pluginLifecycleBusy) return;
    let parameters;
    try {
      parameters = JSON.parse(parametersText);
      if (!parameters || Array.isArray(parameters) || typeof parameters !== 'object') throw new Error();
    } catch {
      if (resultNode) resultNode.textContent = '参数必须是 JSON 对象。';
      return;
    }
    const requestContext = dataPluginContextKey;
    pluginReadBusy = true;
    updateReadControls();
    resetSourceDirectory('只读请求可能新增来源记录；执行结束后请点击“读取来源历史”查看。');
    if (resultNode) resultNode.textContent = '正在通过当前操作系统隔离边界执行一次只读请求…';
    try {
      const result = await post('/api/workbench/data_plugin_run_readonly', {
        plugin_id: pluginId,
        parameters,
      });
      if (requestContext !== dataPluginContextKey) return;
      let archiveStatus = '本次响应未确认已保存来源；请勿将只读请求成功视为已归档。';
      if (result?.source_saved === true && typeof result.source_id === 'string' && result.source_id) {
        archiveStatus = '来源已保存为本机档案：' + result.source_id
          + '（UNVERIFIED_LOCAL_PLUGIN；paper_data_eligible=false；execution_authority=false）。';
      } else if (result?.source_saved === false) {
        const saveError = typeof result.source_save_error === 'string' && result.source_save_error
          ? '；原因：' + result.source_save_error : '';
        archiveStatus = '本次只读结果未归档（source_saved=false' + saveError + '）。';
      }
      if (resultNode) resultNode.textContent =
        archiveStatus + '\n' + JSON.stringify(result, null, 2);
    } catch (error) {
      if (requestContext !== dataPluginContextKey) return;
      if (resultNode) resultNode.textContent = error.message;
    } finally {
      pluginReadBusy = false;
      updateReadControls();
    }
  });
  updateReadControls();
}
