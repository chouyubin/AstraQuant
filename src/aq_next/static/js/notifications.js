import { get, post } from './api.js';

export const NOTIFICATION_ENDPOINTS = Object.freeze({
  list: '/api/notifications/list',
  acknowledge: '/api/notifications/ack',
  config: '/api/notifications/config',
});

const PAGE_SIZE = 20;
const REQUEST_TIMEOUT_MS = 8000;
const HOST_STATUS_ENDPOINT = '/api/host-preferences';
const DIGEST_INTERVAL_MINUTES = Object.freeze({ min: 1, max: 1440 });
const MIN_REFRESH_INTERVAL_MS = 15_000;
const MAX_REFRESH_BACKOFF_MS = 5 * 60_000;
const WINDOWS_DELIVERY_STATES = new Set([
  'PENDING', 'DISPATCHING', 'SENT', 'SUPPRESSED', 'UNSUPPORTED', 'ERROR', 'UNKNOWN',
]);
const RESEARCH_EVENT_PRESENTATIONS = Object.freeze({
  RESEARCH_SOURCE_BLOCKED: { label: '来源更新受阻', pillClass: 'pill-warning' },
  RESEARCH_SOURCE_RECOVERED: { label: '来源更新已恢复', pillClass: 'pill-positive' },
  RESEARCH_ANALYSIS_BLOCKED: { label: '有限分析受阻', pillClass: 'pill-warning' },
  RESEARCH_ANALYSIS_RECOVERED: { label: '有限分析已恢复', pillClass: 'pill-positive' },
});
const CLOSE_AVAILABLE_EVENT_PRESENTATIONS = Object.freeze({
  CLOSE_AVAILABLE_PARTIAL: { label: '清仓部分提交', pillClass: 'pill-warning' },
  CLOSE_AVAILABLE_RECOVERY_REQUIRED: { label: '清仓结果待核对', pillClass: 'pill-danger' },
  CLOSE_AVAILABLE_UNKNOWN: { label: '清仓结果未知', pillClass: 'pill-warning' },
});

let mounted = false;
let pageIsLeaving = false;
let currentAccountId = null;
let accountGeneration = 0;
let notifications = [];
let pageCursors = [null];
let pageIndex = 0;
let nextCursor = null;
let latestPageIds = null;
let newNotificationIds = new Set();
let listLoaded = false;
let listBusy = false;
let listError = null;
let listSequence = 0;
let listController = null;
let listLoadedAt = null;
let nextAutoRefreshAt = 0;
let consecutiveListFailures = 0;
let configBusy = false;
let configLoaded = false;
let configSequence = 0;
let configController = null;
let configRetryWhenVisible = false;
let hostStatus = null;
let hostStatusLoaded = false;
let hostStatusError = null;
let hostStatusBusy = false;
let hostStatusSequence = 0;
let hostStatusController = null;
let nextHostStatusRefreshAt = 0;
let consecutiveHostStatusFailures = 0;
let acknowledgementBusy = false;
let acknowledgementSequence = 0;
let acknowledgementController = null;

const byId = (id) => document.getElementById(id);
const isRecord = (value) => Boolean(value) && typeof value === 'object' && !Array.isArray(value);

function isPageVisible() {
  return typeof document !== 'undefined'
    && !pageIsLeaving
    && document.visibilityState !== 'hidden'
    && document.hidden !== true;
}

function failureText(error, area) {
  if (error?.name === 'TimeoutError' || error?.code === 'REQUEST_TIMEOUT_UNKNOWN') {
    return `${area}请求超时；后端状态未知，请手动重试。`;
  }
  if (Number(error?.status) === 404) return `${area}接口尚未就绪（HTTP 404）。`;
  if (Number(error?.status) === 410 || Number(error?.status) === 503) return `${area}服务当前不可用（HTTP ${error.status}）。`;
  if (typeof error?.code === 'string' && error.code) return `${area}失败：${error.code}`;
  if (Number.isInteger(error?.status)) return `${area}失败（HTTP ${error.status}）。`;
  if (error instanceof Error && error.message) return `${area}失败：${error.message}`;
  return `${area}连接失败；后端状态未知。`;
}

function normalizeNotificationList(body, expectedAccountId, requestCursor) {
  if (!isRecord(body)) throw new Error('通知列表响应不是对象。');
  if (body.account_id !== expectedAccountId) throw new Error('通知列表账户归属与当前账户不一致。');
  if (!Array.isArray(body.items) || body.items.length > PAGE_SIZE) throw new Error('通知列表 items 格式无效。');
  if (!(body.next_cursor === null || typeof body.next_cursor === 'string')) {
    throw new Error('通知列表 next_cursor 格式无效。');
  }
  if (body.next_cursor !== null && body.next_cursor === requestCursor) {
    throw new Error('通知列表游标没有前进。');
  }

  const seenIds = new Set();
  const items = body.items.map((item) => {
    if (!isRecord(item)) throw new Error('通知条目格式无效。');
    if (typeof item.notification_id !== 'string' || !item.notification_id.trim() || seenIds.has(item.notification_id)) {
      throw new Error('通知条目 notification_id 缺失或重复。');
    }
    seenIds.add(item.notification_id);
    if (!Number.isInteger(item.sequence) || item.sequence < 1) throw new Error('通知条目 sequence 格式无效。');
    if (!['IMPORTANT', 'TRADE_DIGEST'].includes(item.kind) || !['HIGH', 'NORMAL'].includes(item.importance)) {
      throw new Error('通知条目 kind 或 importance 格式无效。');
    }
    if (typeof item.title !== 'string' || typeof item.message !== 'string' || typeof item.created_at !== 'string') {
      throw new Error('通知条目缺少标题、正文或创建时间。');
    }
    if (typeof item.read !== 'boolean' || !Array.isArray(item.source_events)
        || typeof item.source_completeness !== 'string') {
      throw new Error('通知条目已读或来源字段格式无效。');
    }
    if (!item.source_events.every((event) => isRecord(event) && typeof event.type === 'string')) {
      throw new Error('通知条目 source_events 格式无效。');
    }
    if (item.close_available_locator !== undefined) {
      const locator = item.close_available_locator;
      if (!isRecord(locator) || locator.account_id !== expectedAccountId
          || typeof locator.session_id !== 'string' || !locator.session_id || locator.session_id.length > 256
          || !Number.isSafeInteger(locator.sequence) || locator.sequence < 1
          || !(locator.command_key === null || (typeof locator.command_key === 'string'
            && locator.command_key.length > 0))
          || !item.source_events.some((event) => Object.hasOwn(CLOSE_AVAILABLE_EVENT_PRESENTATIONS, event.type))) {
        throw new Error('清仓通知的批次归属或标识无效。');
      }
    }
    if (!WINDOWS_DELIVERY_STATES.has(item.windows_delivery)
        || !(item.windows_error === null || typeof item.windows_error === 'string')) {
      throw new Error('通知条目 Windows 状态格式无效。');
    }
    return item;
  });
  return { items, nextCursor: body.next_cursor };
}

function normalizeNotificationConfig(body, expectedAccountId) {
  if (!isRecord(body)) throw new Error('汇总配置响应不是对象。');
  if (body.account_id !== expectedAccountId) throw new Error('汇总配置账户归属与当前账户不一致。');
  const interval = body.digest_interval_minutes;
  if (!Number.isInteger(interval) || interval < DIGEST_INTERVAL_MINUTES.min || interval > DIGEST_INTERVAL_MINUTES.max) {
    throw new Error('后端未返回有效的汇总周期；不会套用本地默认值。');
  }
  return interval;
}

function researchEventPresentation(item) {
  const event = item.source_events.find((source) => Object.hasOwn(RESEARCH_EVENT_PRESENTATIONS, source.type));
  return event ? RESEARCH_EVENT_PRESENTATIONS[event.type] : null;
}

function eventPresentation(item) {
  const closeEvent = item.source_events.find((source) => Object.hasOwn(CLOSE_AVAILABLE_EVENT_PRESENTATIONS, source.type));
  if (closeEvent) return CLOSE_AVAILABLE_EVENT_PRESENTATIONS[closeEvent.type];
  const research = researchEventPresentation(item);
  if (research) return research;
  if (item.kind === 'IMPORTANT' || item.importance === 'HIGH') {
    const eventTypes = item.source_events.map((event) => event.type.toUpperCase());
    const approval = eventTypes.some((type) => type.endsWith('_PENDING'));
    const teamRecovery = eventTypes.some((type) => type.startsWith('TEAM_RECOVERY_'));
    const recoverableFault = eventTypes.includes('ERROR_RECOVERABLE');
    const risk = eventTypes.some((type) => type.startsWith('RISK_'));
    if (approval) return { label: '待批准', pillClass: 'pill-warning' };
    if (teamRecovery) return { label: '团队恢复', pillClass: 'pill-warning' };
    if (recoverableFault) return { label: '非阻断故障', pillClass: 'pill-warning' };
    return {
      label: risk ? '重要风险' : '重要提醒',
      pillClass: risk ? 'pill-danger' : 'pill-warning',
    };
  }
  if (item.kind === 'TRADE_DIGEST') return { label: '交易摘要', pillClass: 'pill-neutral' };
  return { label: '通知', pillClass: 'pill-neutral' };
}

function displayTime(value) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '时间未知' : date.toLocaleString('zh-CN');
}

function windowsDeliveryLabel(item) {
  const labels = {
    PENDING: '待处理',
    DISPATCHING: '正在发送',
    SENT: '后端报告已发送（不代表系统实际显示）',
    SUPPRESSED: '已抑制',
    UNSUPPORTED: '当前环境不支持',
    ERROR: '发送失败',
    UNKNOWN: '结果未知',
  };
  return `Windows 通知状态：${labels[item.windows_delivery] || item.windows_delivery}`;
}

function setListStatus(message, tone = 'neutral') {
  const status = byId('notifications-status');
  if (!status) return;
  status.className = tone === 'danger'
    ? 'pill pill-danger'
    : tone === 'warning' ? 'pill pill-warning' : 'pill pill-neutral';
  status.textContent = message;
}

function setConfigStatus(message, tone = 'neutral') {
  const status = byId('notifications-config-status');
  if (!status) return;
  status.textContent = message;
  status.dataset.state = tone;
}

function optionalStatusCount(value, countsAvailable) {
  if (countsAvailable && Number.isSafeInteger(value) && value >= 0) return String(value);
  return countsAvailable ? '旧版本未提供（未知）' : '当前不可读取（未知）';
}

function sourceAvailabilityLabel(source, loaded) {
  if (!loaded) return '未读取';
  if (!isRecord(source) || typeof source.state !== 'string') return '未提供（未知）';
  const labels = {
    READY: '可用',
    UNAVAILABLE: '不可用',
    ERROR: '读取错误',
    STARTING: '启动中',
    CLOSING: '正在安全关闭',
    CLOSED: '已关闭',
  };
  return labels[source.state] || `未知状态：${source.state}`;
}

function renderNotificationHealth() {
  const status = byId('notifications-health-status');
  const summary = byId('notifications-history-summary');
  const sourceList = byId('notifications-source-list');
  if (!status || !summary || !sourceList) return;

  if (!hostStatusLoaded) {
    status.className = hostStatusError ? 'pill pill-warning' : 'pill pill-neutral';
    status.textContent = hostStatusError ? '宿主来源状态读取失败' : hostStatusBusy ? '正在读取宿主状态' : '宿主状态未读取';
    summary.textContent = hostStatusError
      ? '热窗、归档数量和历史缺口未知；读取失败不会影响通知列表。'
      : '热窗、归档数量和历史缺口尚未读取；未知值不会显示为 0。';
  } else {
    status.className = hostStatusError ? 'pill pill-warning' : 'pill pill-neutral';
    status.textContent = hostStatusError
      ? '刷新失败，显示上次成功读取的宿主状态'
      : hostStatusBusy ? '正在刷新宿主状态' : '宿主状态已读取';
    const center = isRecord(hostStatus?.notification_center) ? hostStatus.notification_center : {};
    const countsAvailable = center.state === 'READY';
    summary.textContent = [
      `通知中心 ${typeof center.state === 'string' ? center.state : '状态未知'}`,
      `热窗条目 ${optionalStatusCount(center.item_count, countsAvailable)}`,
      `热窗未读 ${optionalStatusCount(center.unread_count, countsAvailable)}`,
      `已归档 ${optionalStatusCount(center.archived_item_count, countsAvailable)}`,
      `历史缺口 ${optionalStatusCount(center.history_gap_count, countsAvailable)}`,
    ].join(' · ');
  }
  sourceList.replaceChildren();

  const sources = isRecord(hostStatus?.notification_sources) ? hostStatus.notification_sources : {};
  const definitions = [
    ['notification_stream', '风险与非阻断故障事件流', hostStatus?.notification_stream],
    ['notification_delivery', 'Windows 提醒与定时汇总', hostStatus?.notification_delivery],
    ['strategy_optimization', '策略优化审批来源', sources.strategy_optimization],
    ['risk_policy', '风险策略审批来源', sources.risk_policy],
    ['team_recovery', '团队恢复来源', sources.team_recovery],
    ['research_followup', '来源更新与有限分析', sources.research_followup],
    ['close_available', '清仓批次待处理结果', sources.close_available],
  ];
  for (const [, label, source] of definitions) {
    const row = document.createElement('article');
    row.className = 'card card-muted';
    row.style.padding = 'var(--space-3)';
    const heading = document.createElement('div');
    heading.className = 'card-header';
    heading.style.padding = '0';
    heading.style.margin = '0';
    const name = document.createElement('strong');
    name.textContent = label;
    const availability = document.createElement('span');
    availability.className = source?.state === 'READY'
      ? 'pill pill-positive'
      : source?.state === 'UNAVAILABLE' || source?.state === 'ERROR'
        ? 'pill pill-warning' : 'pill pill-neutral';
    availability.textContent = sourceAvailabilityLabel(source, hostStatusLoaded);
    heading.append(name, availability);
    row.append(heading);

    const details = [];
    if (!hostStatusLoaded) details.push('状态未读取');
    else if (isRecord(source)) {
      if (typeof source.error === 'string' && source.error) details.push(`原因：${source.error.slice(0, 120)}`);
      if (typeof source.worker_alive === 'boolean') {
        details.push(source.worker_alive ? '后台工作线程运行中' : '后台工作线程已停止');
      }
      if (source.state === 'READY' && Number.isSafeInteger(source.new_notifications) && source.new_notifications >= 0) {
        details.push(`最近读取新增 ${source.new_notifications} 条`);
      }
      if (typeof source.updated_at === 'string') details.push(`更新时间：${displayTime(source.updated_at)}`);
      if (details.length === 0) details.push('宿主未提供更多来源明细');
    } else {
      details.push('宿主未提供来源状态；不能据此判断为可用');
    }
    const detail = document.createElement('p');
    detail.className = 'field-hint';
    detail.textContent = details.join(' · ');
    row.append(detail);
    sourceList.append(row);
  }
}

function updateNewNotificationPrompt() {
  const prompt = byId('notifications-new-items');
  const text = byId('notifications-new-items-text');
  const viewLatest = byId('notifications-view-latest');
  if (prompt) prompt.hidden = newNotificationIds.size === 0;
  if (text && newNotificationIds.size > 0) {
    text.textContent = `发现至少 ${newNotificationIds.size} 条新通知。查看最新列表后会更新当前页。`;
  }
  if (viewLatest) viewLatest.disabled = listBusy || !currentAccountId;
}

function updateControls() {
  const refresh = byId('notifications-refresh');
  const previous = byId('notifications-prev');
  const next = byId('notifications-next');
  const page = byId('notifications-page');
  const markPageRead = byId('notifications-mark-page-read');
  const interval = byId('notifications-summary-interval');
  const save = byId('notifications-config-save');
  const unreadCount = notifications.filter((item) => !item.read).length;
  if (refresh) {
    refresh.disabled = !currentAccountId || listBusy || !isPageVisible();
    refresh.textContent = pageIndex === 0 ? '刷新通知' : '检查新通知';
  }
  if (previous) previous.disabled = !currentAccountId || listBusy || pageIndex <= 0 || !isPageVisible();
  if (next) next.disabled = !currentAccountId || listBusy || !nextCursor || !isPageVisible();
  if (page) page.textContent = listLoaded ? `第 ${pageIndex + 1} 页 · ${notifications.length} 条` : '—';
  if (markPageRead) {
    markPageRead.disabled = !currentAccountId || listBusy || acknowledgementBusy || unreadCount === 0 || !isPageVisible();
  }
  if (interval) interval.disabled = !currentAccountId || !configLoaded || configBusy || !isPageVisible();
  if (save) save.disabled = !currentAccountId || !configLoaded || configBusy || !isPageVisible();
  updateNewNotificationPrompt();
}

async function acknowledgeNotifications(notificationIds) {
  if (!currentAccountId || acknowledgementBusy || !isPageVisible()) return;
  const ids = [...new Set(notificationIds)].filter((id) =>
    notifications.some((item) => item.notification_id === id && !item.read));
  if (ids.length === 0 || ids.length > 100) return;

  const accountId = currentAccountId;
  const generation = accountGeneration;
  const sequence = ++acknowledgementSequence;
  const controller = new AbortController();
  acknowledgementController = controller;
  acknowledgementBusy = true;
  renderList();
  setListStatus(`正在请求后端确认 ${ids.length} 条通知已读…`);
  try {
    const response = await post(NOTIFICATION_ENDPOINTS.acknowledge, { notification_ids: ids }, {
      signal: controller.signal,
      timeoutMs: REQUEST_TIMEOUT_MS,
    });
    if (generation !== accountGeneration || sequence !== acknowledgementSequence || accountId !== currentAccountId) return;
    if (!isRecord(response) || response.account_id !== accountId || !Array.isArray(response.acknowledged)
        || !Number.isInteger(response.acknowledged_count) || response.acknowledged_count !== response.acknowledged.length
        || new Set(response.acknowledged).size !== response.acknowledged.length
        || response.acknowledged.some((id) => typeof id !== 'string' || !ids.includes(id))) {
      throw new Error('后端已读回执与当前账户或请求 ID 不匹配；本地状态未更新。');
    }
    const acknowledged = new Set(response.acknowledged);
    notifications = notifications.map((item) => acknowledged.has(item.notification_id) ? { ...item, read: true } : item);
    renderList();
    const partial = acknowledged.size !== ids.length;
    setListStatus(
      partial ? `后端确认 ${acknowledged.size}/${ids.length} 条已读；未确认项保持未读。` : `后端已确认 ${acknowledged.size} 条通知已读。`,
      partial ? 'warning' : 'neutral',
    );
  } catch (error) {
    if (generation !== accountGeneration || sequence !== acknowledgementSequence) return;
    if (error?.name === 'AbortError') {
      if (!isPageVisible()) {
        nextAutoRefreshAt = 0;
        setListStatus('页面隐藏时已取消已读请求；后端结果未知，返回页面后请刷新确认。', 'warning');
      }
      return;
    }
    setListStatus(failureText(error, '标记已读'), 'warning');
  } finally {
    if (generation === accountGeneration && sequence === acknowledgementSequence) {
      acknowledgementBusy = false;
      acknowledgementController = null;
      renderList();
    }
  }
}

function renderNotification(item) {
  const presentation = eventPresentation(item);
  const article = document.createElement('article');
  article.className = 'card card-muted';
  article.dataset.priority = item.importance;

  const heading = document.createElement('div');
  heading.className = 'card-header';
  heading.style.padding = '0';
  const headingText = document.createElement('div');
  const badge = document.createElement('span');
  badge.className = `pill ${presentation.pillClass}`;
  badge.textContent = presentation.label;
  const title = document.createElement('h3');
  title.className = 'card-title';
  title.textContent = item.title.slice(0, 200);
  headingText.append(badge, title);
  const readState = document.createElement('span');
  readState.className = 'field-hint';
  readState.textContent = item.read ? '已读' : '未读';
  heading.append(headingText, readState);

  const message = document.createElement('p');
  message.className = 'card-subtitle';
  message.textContent = item.message.slice(0, 4000);

  const sourceTypes = [...new Set(item.source_events.map((event) => event.type))];
  const metadata = document.createElement('p');
  metadata.className = 'field-hint';
  metadata.textContent = `账户：${currentAccountId} · ${displayTime(item.created_at)} · ${windowsDeliveryLabel(item)}`;

  const source = document.createElement('p');
  source.className = 'field-hint';
  source.textContent = `来源完整性：${item.source_completeness}${sourceTypes.length ? ` · 事件：${sourceTypes.join('、')}` : ''}`;

  const footer = document.createElement('div');
  footer.className = 'card-header';
  footer.style.padding = '0';
  if (researchEventPresentation(item)) {
    const researchLink = document.createElement('a');
    researchLink.className = 'btn btn-sm';
    researchLink.href = `/research.html${window.location.search}`;
    researchLink.textContent = '查看研究记录';
    footer.append(researchLink);
  }
  if (item.close_available_locator?.account_id === currentAccountId) {
    const query = new URLSearchParams(window.location.search);
    query.delete('close_available_command_key');
    const key = item.close_available_locator.command_key;
    if (typeof key === 'string' && key.trim() && key.length <= 256 && !/[\u0000-\u001f\u007f]/.test(key)) {
      query.set('close_available_command_key', key);
    }
    const historyLink = document.createElement('a');
    historyLink.className = 'btn btn-sm';
    historyLink.href = `/history.html${query.toString() ? `?${query}` : ''}#close-available-history`;
    historyLink.textContent = '查看清仓批次';
    footer.append(historyLink);
    if (key !== null && !query.has('close_available_command_key')) {
      const limitation = document.createElement('span');
      limitation.className = 'field-hint';
      limitation.textContent = '旧批次标识不受当前详情接口支持，可在历史列表查看计划。';
      footer.append(limitation);
    }
  }
  if (item.windows_error) {
    const deliveryError = document.createElement('span');
    deliveryError.className = 'field-hint';
    deliveryError.textContent = `Windows 通知错误：${item.windows_error.slice(0, 300)}`;
    footer.append(deliveryError);
  }
  if (!item.read) {
    const acknowledge = document.createElement('button');
    acknowledge.className = 'btn btn-sm';
    acknowledge.type = 'button';
    acknowledge.textContent = acknowledgementBusy ? '正在确认…' : '标为已读';
    acknowledge.disabled = acknowledgementBusy || !isPageVisible();
    acknowledge.setAttribute('aria-label', `将通知标为已读：${item.title.slice(0, 80)}`);
    acknowledge.addEventListener('click', () => { void acknowledgeNotifications([item.notification_id]); });
    footer.append(acknowledge);
  }

  article.append(heading, message, metadata, source, footer);
  return article;
}

function renderList() {
  const host = byId('notifications-list');
  const count = byId('notifications-count');
  if (!host) return;
  host.replaceChildren();
  if (!currentAccountId) {
    const empty = document.createElement('p');
    empty.className = 'empty';
    empty.textContent = '当前没有可识别的账户；通知读取已暂停。';
    host.append(empty);
    if (count) count.textContent = '尚未读取通知';
    updateControls();
    return;
  }
  if (!listLoaded) {
    const empty = document.createElement('p');
    empty.className = 'empty';
    empty.textContent = listBusy ? '正在读取该账户的通知…' : '尚未从后端确认通知列表。';
    host.append(empty);
    if (count) count.textContent = `账户：${currentAccountId}`;
    updateControls();
    return;
  }
  const unreadCount = notifications.filter((item) => !item.read).length;
  if (count) {
    const lastRead = listLoadedAt ? ` · 最近读取 ${displayTime(listLoadedAt.toISOString())}` : '';
    const stale = listError ? ' · 刷新失败，显示上次读取' : '';
    count.textContent = `账户：${currentAccountId} · 本页未读 ${unreadCount} 条${lastRead}${stale}`;
  }
  if (notifications.length === 0) {
    const empty = document.createElement('p');
    empty.className = 'empty';
    empty.textContent = '此页没有通知。';
    host.append(empty);
  } else {
    for (const item of notifications) host.append(renderNotification(item));
  }
  updateControls();
}

function recordListSuccess() {
  consecutiveListFailures = 0;
  nextAutoRefreshAt = Date.now() + MIN_REFRESH_INTERVAL_MS;
}

function recordListFailure() {
  consecutiveListFailures += 1;
  const delay = Math.min(
    MIN_REFRESH_INTERVAL_MS * (2 ** (consecutiveListFailures - 1)),
    MAX_REFRESH_BACKOFF_MS,
  );
  nextAutoRefreshAt = Date.now() + delay;
}

function recordHostStatusFailure() {
  consecutiveHostStatusFailures += 1;
  const delay = Math.min(
    MIN_REFRESH_INTERVAL_MS * (2 ** (consecutiveHostStatusFailures - 1)),
    MAX_REFRESH_BACKOFF_MS,
  );
  nextHostStatusRefreshAt = Date.now() + delay;
}

async function loadHostStatus() {
  if (!currentAccountId || hostStatusBusy || !isPageVisible()) return false;
  const accountId = currentAccountId;
  const generation = accountGeneration;
  const sequence = ++hostStatusSequence;
  const controller = new AbortController();
  hostStatusController = controller;
  hostStatusBusy = true;
  nextHostStatusRefreshAt = Date.now() + MIN_REFRESH_INTERVAL_MS;
  renderNotificationHealth();
  try {
    const body = await get(HOST_STATUS_ENDPOINT, { signal: controller.signal, timeoutMs: REQUEST_TIMEOUT_MS });
    if (generation !== accountGeneration || sequence !== hostStatusSequence || accountId !== currentAccountId) return false;
    if (!isRecord(body)) throw new Error('宿主状态响应不是对象。');
    hostStatus = body;
    hostStatusLoaded = true;
    hostStatusError = null;
    consecutiveHostStatusFailures = 0;
    nextHostStatusRefreshAt = Date.now() + MIN_REFRESH_INTERVAL_MS;
    renderNotificationHealth();
    return true;
  } catch (error) {
    if (generation !== accountGeneration || sequence !== hostStatusSequence) return false;
    if (error?.name === 'AbortError') return false;
    hostStatusError = failureText(error, '通知来源状态');
    recordHostStatusFailure();
    renderNotificationHealth();
    return false;
  } finally {
    if (sequence === hostStatusSequence) {
      hostStatusBusy = false;
      hostStatusController = null;
      renderNotificationHealth();
    }
  }
}

async function loadPage(cursor, targetPageIndex, { checkOnly = false } = {}) {
  if (!currentAccountId || listBusy || !isPageVisible()) return false;
  const accountId = currentAccountId;
  const generation = accountGeneration;
  const sequence = ++listSequence;
  const controller = new AbortController();
  listController = controller;
  listBusy = true;
  nextAutoRefreshAt = Date.now() + MIN_REFRESH_INTERVAL_MS;
  setListStatus(checkOnly ? '正在检查最新通知；当前页会保留。' : '正在读取通知…');
  updateControls();
  try {
    const body = await post(NOTIFICATION_ENDPOINTS.list, { limit: PAGE_SIZE, cursor }, {
      signal: controller.signal,
      timeoutMs: REQUEST_TIMEOUT_MS,
    });
    if (generation !== accountGeneration || sequence !== listSequence || accountId !== currentAccountId) return false;
    const result = normalizeNotificationList(body, accountId, cursor);
    recordListSuccess();

    if (checkOnly) {
      if (latestPageIds) {
        for (const item of result.items) {
          if (!latestPageIds.has(item.notification_id)) newNotificationIds.add(item.notification_id);
        }
      }
      setListStatus(newNotificationIds.size ? '发现新通知；当前页与游标保持不变。' : '已检查最新通知；当前页保持不变。');
      updateControls();
      return true;
    }

    notifications = result.items;
    pageIndex = targetPageIndex;
    nextCursor = result.nextCursor;
    if (targetPageIndex === 0) {
      pageCursors = [null];
      latestPageIds = new Set(result.items.map((item) => item.notification_id));
      newNotificationIds = new Set();
    } else {
      pageCursors[targetPageIndex] = cursor;
    }
    listLoaded = true;
    listError = null;
    listLoadedAt = new Date();
    setListStatus('通知已从后端读取');
    renderList();
    return true;
  } catch (error) {
    if (generation !== accountGeneration || sequence !== listSequence) return false;
    if (error?.name === 'AbortError') return false;
    listError = failureText(error, '通知列表');
    recordListFailure();
    setListStatus(listError, 'warning');
    renderList();
    return false;
  } finally {
    if (sequence === listSequence) {
      listBusy = false;
      listController = null;
      updateControls();
    }
  }
}

async function loadConfig() {
  if (!currentAccountId || configBusy || !isPageVisible()) return false;
  const accountId = currentAccountId;
  const generation = accountGeneration;
  const sequence = ++configSequence;
  const controller = new AbortController();
  configController = controller;
  configBusy = true;
  setConfigStatus('正在读取后端汇总配置；不会使用本地默认值。');
  updateControls();
  try {
    const body = await get(NOTIFICATION_ENDPOINTS.config, { signal: controller.signal, timeoutMs: REQUEST_TIMEOUT_MS });
    if (generation !== accountGeneration || sequence !== configSequence || accountId !== currentAccountId) return false;
    const interval = normalizeNotificationConfig(body, accountId);
    byId('notifications-summary-interval').value = String(interval);
    configLoaded = true;
    configRetryWhenVisible = false;
    setConfigStatus(`当前后端配置：每 ${interval} 分钟汇总普通交易摘要。`);
    return true;
  } catch (error) {
    if (generation !== accountGeneration || sequence !== configSequence) return false;
    if (error?.name === 'AbortError') {
      configRetryWhenVisible = true;
      return false;
    }
    setConfigStatus(failureText(error, '汇总配置'), 'warning');
    return false;
  } finally {
    if (sequence === configSequence) {
      configBusy = false;
      configController = null;
      updateControls();
      if (configRetryWhenVisible && isPageVisible() && generation === accountGeneration) {
        configRetryWhenVisible = false;
        void loadConfig();
      }
    }
  }
}

async function saveConfig(event) {
  event.preventDefault();
  if (!currentAccountId || !configLoaded || configBusy || !isPageVisible()) return;
  const interval = Number(byId('notifications-summary-interval').value);
  if (!Number.isInteger(interval) || interval < DIGEST_INTERVAL_MINUTES.min || interval > DIGEST_INTERVAL_MINUTES.max) {
    setConfigStatus('汇总周期必须是 1–1440 分钟的整数；尚未发送请求。', 'warning');
    return;
  }
  const accountId = currentAccountId;
  const generation = accountGeneration;
  const sequence = ++configSequence;
  const controller = new AbortController();
  configController = controller;
  configBusy = true;
  updateControls();
  setConfigStatus('正在请求后端保存；收到匹配账户和周期的回执前不显示成功。');
  try {
    const response = await post(NOTIFICATION_ENDPOINTS.config, { digest_interval_minutes: interval }, {
      signal: controller.signal,
      timeoutMs: REQUEST_TIMEOUT_MS,
    });
    if (generation !== accountGeneration || sequence !== configSequence || accountId !== currentAccountId) return;
    const savedInterval = normalizeNotificationConfig(response, accountId);
    if (savedInterval !== interval) throw new Error('后端返回的汇总周期与提交值不一致。');
    byId('notifications-summary-interval').value = String(savedInterval);
    setConfigStatus(`后端已确认：每 ${savedInterval} 分钟汇总普通交易摘要。`);
  } catch (error) {
    if (generation !== accountGeneration || sequence !== configSequence) return;
    if (error?.name === 'AbortError') {
      configLoaded = false;
      configRetryWhenVisible = true;
      if (!isPageVisible()) {
        setConfigStatus('页面隐藏时已取消保存请求；后端结果未知，返回页面后会重新读取配置。', 'warning');
      }
      return;
    }
    setConfigStatus(failureText(error, '保存汇总配置'), 'warning');
  } finally {
    if (generation === accountGeneration && sequence === configSequence) {
      configBusy = false;
      configController = null;
      updateControls();
      if (configRetryWhenVisible && isPageVisible()) {
        configRetryWhenVisible = false;
        void loadConfig();
      }
    }
  }
}

export function setNotificationAccount(accountId) {
  if (!mounted) return;
  const normalized = typeof accountId === 'string' && accountId.trim() ? accountId.trim() : null;
  if (normalized === currentAccountId) return;

  accountGeneration += 1;
  listSequence += 1;
  configSequence += 1;
  hostStatusSequence += 1;
  acknowledgementSequence += 1;
  listController?.abort();
  configController?.abort();
  hostStatusController?.abort();
  acknowledgementController?.abort();
  listController = null;
  configController = null;
  hostStatusController = null;
  acknowledgementController = null;
  listBusy = false;
  configBusy = false;
  hostStatusBusy = false;
  acknowledgementBusy = false;
  configLoaded = false;
  configRetryWhenVisible = false;
  hostStatus = null;
  hostStatusLoaded = false;
  hostStatusError = null;
  nextHostStatusRefreshAt = 0;
  consecutiveHostStatusFailures = 0;
  currentAccountId = normalized;
  notifications = [];
  pageCursors = [null];
  pageIndex = 0;
  nextCursor = null;
  latestPageIds = null;
  newNotificationIds = new Set();
  listLoaded = false;
  listError = null;
  listLoadedAt = null;
  nextAutoRefreshAt = 0;
  consecutiveListFailures = 0;
  const interval = byId('notifications-summary-interval');
  if (interval) interval.value = '';
  renderList();
  renderNotificationHealth();
  if (!currentAccountId) {
    setListStatus('等待账户');
    setConfigStatus('选择账户后读取后端汇总配置；不会使用本地默认值。');
    updateControls();
    return;
  }
  if (!isPageVisible()) {
    setListStatus('页面隐藏；恢复可见后读取通知。');
    setConfigStatus('页面隐藏；恢复可见后读取后端汇总配置。');
    updateControls();
    return;
  }
  void loadPage(null, 0);
  void loadConfig();
  void loadHostStatus();
}

export function refreshNotificationsOnWorkbenchRefresh() {
  if (!mounted || !currentAccountId || !isPageVisible()) return;
  const now = Date.now();
  if (!hostStatusBusy && now >= nextHostStatusRefreshAt) void loadHostStatus();
  if (listBusy || now < nextAutoRefreshAt) return;
  if (listLoaded && pageIndex > 0) {
    void loadPage(null, pageIndex, { checkOnly: true });
    return;
  }
  void loadPage(null, 0);
}

function handleVisibilityChange() {
  if (!isPageVisible()) {
    listController?.abort();
    configController?.abort();
    hostStatusController?.abort();
    acknowledgementController?.abort();
    return;
  }
  if (currentAccountId && configRetryWhenVisible && !configBusy) {
    configRetryWhenVisible = false;
    void loadConfig();
  }
  refreshNotificationsOnWorkbenchRefresh();
}

export function mountNotificationCenter() {
  if (mounted || !byId('notification-center')) return;
  mounted = true;
  byId('notifications-refresh')?.addEventListener('click', () => {
    if (!currentAccountId || !isPageVisible()) return;
    if (pageIndex > 0) void loadPage(null, pageIndex, { checkOnly: true });
    else void loadPage(null, 0);
  });
  byId('notifications-prev')?.addEventListener('click', () => {
    if (pageIndex <= 0) return;
    void loadPage(pageCursors[pageIndex - 1], pageIndex - 1);
  });
  byId('notifications-next')?.addEventListener('click', () => {
    if (!nextCursor) return;
    const targetIndex = pageIndex + 1;
    pageCursors = pageCursors.slice(0, targetIndex);
    pageCursors[targetIndex] = nextCursor;
    void loadPage(nextCursor, targetIndex);
  });
  byId('notifications-mark-page-read')?.addEventListener('click', () => {
    void acknowledgeNotifications(notifications.filter((item) => !item.read).map((item) => item.notification_id));
  });
  byId('notifications-view-latest')?.addEventListener('click', () => {
    if (currentAccountId) void loadPage(null, 0);
  });
  byId('notifications-config-form')?.addEventListener('submit', saveConfig);
  document.addEventListener('visibilitychange', handleVisibilityChange);
  window.addEventListener('pagehide', () => {
    pageIsLeaving = true;
    listController?.abort();
    configController?.abort();
    hostStatusController?.abort();
    acknowledgementController?.abort();
  });
  window.addEventListener('pageshow', () => {
    pageIsLeaving = false;
    handleVisibilityChange();
  });
  renderList();
  renderNotificationHealth();
  setListStatus('等待账户');
  setConfigStatus('选择账户后读取后端汇总配置；不会使用本地默认值。');
  updateControls();
}

if (typeof document !== 'undefined') mountNotificationCenter();
