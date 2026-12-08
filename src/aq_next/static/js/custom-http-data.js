import { newCommandKey, post } from './api.js';

const ROUTES = Object.freeze({
  status: '/api/workbench/custom_http_status',
  save: '/api/workbench/custom_http_save',
  read: '/api/workbench/custom_http_read',
  importReplay: '/api/workbench/custom_http_import_replay',
});
const TARGET_FIELDS = Object.freeze([
  ['symbol', '标的代码', true],
  ['timestamp', '时间', true],
  ['open', '开盘价', true],
  ['high', '最高价', true],
  ['low', '最低价', true],
  ['close', '收盘价', true],
  ['volume', '成交量', true],
]);
const INPUT_IDS = Object.freeze([
  'custom-http-url', 'custom-http-path', 'custom-http-method', 'custom-http-auth-type',
  'custom-http-auth-header', 'custom-http-credential-value', 'custom-http-clear-credential',
  'custom-http-record-path', 'custom-http-timeout-seconds', 'custom-http-max-response-bytes',
  'custom-http-max-records', 'custom-http-time-unit', 'custom-http-timezone',
  'custom-http-price-unit', 'custom-http-volume-unit',
  ...TARGET_FIELDS.map(([field]) => `custom-http-map-${field}`),
]);
const READ_INPUT_IDS = Object.freeze(['custom-http-read-request']);
const SAVE_OK = new Set(['CONFIGURED', 'SAVED', 'CUSTOM_HTTP_SAVED']);
const NO_CONFIG = new Set(['NOT_CONFIGURED', 'UNCONFIGURED', 'CUSTOM_HTTP_NOT_CONFIGURED']);
const FAILED_READ = new Set(['FAILED', 'ERROR', 'NO_DATA', 'NOT_CONFIGURED', 'UNAVAILABLE']);
const DEFAULT_CONFIG = Object.freeze({
  method: 'GET',
  auth_type: 'NONE',
  auth_header: 'X-api-key',
  timeout_seconds: 10,
  record_path: 'data.items',
  field_mapping: {},
  time_unit: 'ISO8601',
  timezone: 'Asia/Shanghai',
  price_unit: 'UNSPECIFIED',
  volume_unit: 'UNSPECIFIED',
  max_response_bytes: 262144,
  max_records: 500,
});
let mountedForm = null;

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function normalizeText(value) {
  return typeof value === 'string' ? value : '';
}

function safeCode(...values) {
  const value = values.find((item) => typeof item === 'string' && item.trim());
  if (!value) return '';
  const result = value.trim().replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 96);
  return result || '';
}

function errorCode(error) {
  return safeCode(error?.body?.error_code, error?.body?.error, error?.body?.code,
    error?.error_code, error?.code, error?.message) || 'CUSTOM_HTTP_REQUEST_FAILED';
}

function normalizeMapping(value) {
  const mapping = {};
  if (!isRecord(value)) return mapping;
  for (const [target] of TARGET_FIELDS) {
    const source = value[target];
    if (typeof source === 'string') mapping[target] = source;
  }
  return mapping;
}

function normalizeConfig(raw, credentialsConfigured = false) {
  if (!isRecord(raw)) return null;
  const backendAuth = normalizeText(raw.auth_mode || raw.auth_type).toLowerCase();
  const uiAuth = ({ none: 'NONE', api_key_header: 'API_KEY_HEADER', bearer: 'BEARER' })[backendAuth] || 'NONE';
  const timestampUnit = normalizeText(raw.timestamp_unit || raw.time_unit).toUpperCase();
  const priceUnit = normalizeText(raw.price_unit).toUpperCase();
  const volumeUnit = normalizeText(raw.volume_unit).toUpperCase();
  return {
    base_url: normalizeText(raw.base_url),
    path: normalizeText(raw.path),
    method: normalizeText(raw.method).toUpperCase() === 'POST' ? 'POST' : 'GET',
    auth_type: uiAuth,
    auth_header: normalizeText(raw.auth_header) || DEFAULT_CONFIG.auth_header,
    credential_configured: credentialsConfigured || raw.credentials_configured === true
      || raw.credential_configured === true || raw.has_credential === true,
    timeout_seconds: Number.isInteger(raw.timeout_seconds) ? raw.timeout_seconds : DEFAULT_CONFIG.timeout_seconds,
    record_path: normalizeText(raw.records_path || raw.record_path) || DEFAULT_CONFIG.record_path,
    field_mapping: normalizeMapping(raw.field_mapping),
    time_unit: new Set(['ISO8601', 'EPOCH_SECONDS', 'EPOCH_MILLISECONDS']).has(timestampUnit)
      ? timestampUnit : DEFAULT_CONFIG.time_unit,
    timezone: normalizeText(raw.timezone) || DEFAULT_CONFIG.timezone,
    price_unit: new Set(['CNY_PER_SHARE', 'USD_PER_SHARE', 'OTHER_PER_SHARE', 'UNSPECIFIED']).has(priceUnit)
      ? priceUnit : DEFAULT_CONFIG.price_unit,
    volume_unit: new Set(['SHARES', 'LOTS', 'CONTRACTS', 'UNSPECIFIED']).has(volumeUnit)
      ? volumeUnit : DEFAULT_CONFIG.volume_unit,
    max_response_bytes: Number.isInteger(raw.max_response_bytes)
      ? raw.max_response_bytes : DEFAULT_CONFIG.max_response_bytes,
    max_records: Number.isInteger(raw.max_records) ? raw.max_records : DEFAULT_CONFIG.max_records,
  };
}

function emptyConfig() {
  return normalizeConfig({
    ...DEFAULT_CONFIG,
    base_url: '',
    path: '/v1/bars',
    auth_mode: 'none',
    records_path: DEFAULT_CONFIG.record_path,
    timestamp_unit: DEFAULT_CONFIG.time_unit,
    timezone: DEFAULT_CONFIG.timezone,
    credentials_configured: false,
  });
}

function statusConfig(body) {
  if (!isRecord(body)) throw new Error('CUSTOM_HTTP_STATUS_RESPONSE_INVALID');
  const state = safeCode(body.state || body.status).toUpperCase();
  const code = safeCode(body.error_code, body.error, body.code).toUpperCase();
  if (NO_CONFIG.has(state) || NO_CONFIG.has(code) || body.configured === false) {
    return { configured: false, config: emptyConfig() };
  }
  if (code) throw new Error(code);
  if (['FAILED', 'ERROR', 'UNAVAILABLE', 'NOT_READY', 'HTTP_ERROR'].includes(state)) {
    throw new Error(state || 'CUSTOM_HTTP_STATUS_UNAVAILABLE');
  }
  const candidate = body.configuration || body.config || body.settings
    || (typeof body.base_url === 'string' ? body : null);
  const configured = body.configured === true || state === 'CONFIGURED' || Boolean(candidate);
  if (!configured) return { configured: false, config: emptyConfig() };
  const config = normalizeConfig(candidate, body.credentials_configured === true);
  if (!config) throw new Error('CUSTOM_HTTP_STATUS_RESPONSE_INVALID');
  return { configured: true, config };
}

function responseError(error, fallback = 'CUSTOM_HTTP_REQUEST_FAILED') {
  const code = errorCode(error);
  return code === 'CUSTOM_HTTP_REQUEST_FAILED' ? fallback : code;
}

function safeSourceHost(value) {
  if (typeof value !== 'string' || !value.trim()) return '';
  try {
    const parsed = new URL(value);
    if (!['http:', 'https:'].includes(parsed.protocol)) return '';
    return parsed.hostname;
  } catch { return ''; }
}

function sourceLabel(body) {
  const source = isRecord(body?.source) ? body.source : {};
  const identity = [source.source_id, source.provider_id, source.id, body?.source_id, body?.provider_id]
    .find((value) => typeof value === 'string' && value.trim());
  const host = safeSourceHost(source.url_without_secrets || source.url || source.origin
    || body?.source_url || body?.url);
  if (identity) return `${String(identity).trim().slice(0, 96)}${host ? ` · ${host}` : ''}`;
  return host || '来源标识未返回';
}

function fieldPathValue(record, fieldPath) {
  if (!isRecord(record) || typeof fieldPath !== 'string' || !fieldPath.trim()) return undefined;
  const segments = fieldPath.split('.').filter(Boolean);
  let value = record;
  for (const segment of segments) {
    if (['__proto__', 'prototype', 'constructor'].includes(segment)) return undefined;
    if (value === null || value === undefined || (typeof value !== 'object' && !Array.isArray(value))) return undefined;
    value = value[segment];
  }
  return value;
}

function mappedRecord(record, mapping) {
  const result = {};
  if (!isRecord(record)) return result;
  for (const [target] of TARGET_FIELDS) {
    const value = Object.hasOwn(record, target) ? record[target] : fieldPathValue(record, mapping[target]);
    if (value !== undefined && value !== null) result[target] = value;
  }
  return result;
}

function backendMissingFields(body, records = []) {
  const missing = new Set();
  const add = (value) => {
    const code = safeCode(value);
    if (code) missing.add(code);
  };
  const collect = (item) => {
    if (typeof item === 'string') add(item);
    else if (isRecord(item)) {
      if (Array.isArray(item.fields)) item.fields.forEach(add);
      else add(item.field || item.field_name);
    }
  };
  const values = body?.missing ?? body?.missing_fields ?? body?.validation?.missing_fields ?? [];
  if (Array.isArray(values)) values.forEach(collect);
  for (const record of records) {
    if (Array.isArray(record?.missing_fields)) record.missing_fields.forEach(add);
  }
  return [...missing];
}

function localMissingFields(records) {
  const missing = new Set();
  for (const [target, _label, required] of TARGET_FIELDS) {
    if (required && records.some((record) => mappedRecord(record, {})[target] === undefined)) missing.add(target);
  }
  return [...missing];
}

export function bindCustomHttpData({ request = post, makeCommandKey = newCommandKey } = {}) {
  const doc = globalThis.document;
  const $ = (id) => doc?.getElementById(id) || null;
  const form = $('custom-http-form');
  if (!form || mountedForm === form) return null;
  mountedForm = form;

  const fields = $('custom-http-fieldset');
  const credentialStatus = $('custom-http-credential-status');
  let savedConfig = null;
  let configured = false;
  let statusLoaded = false;
  let busy = false;
  let dirty = false;
  let pendingSaveKey = '';
  let pendingSaveFingerprint = '';
  let currentReplayCandidate = null;
  let replaySaveState = 'idle';
  let replaySaveMessage = '';

  function setStatus(message, error = false) {
    const target = $('custom-http-status');
    if (target) {
      target.textContent = message;
      target.className = `field-hint${error ? ' is-error' : ''}`;
    }
  }

  function setBadge(text, className = 'pill pill-neutral') {
    const badge = $('custom-http-badge');
    if (badge) { badge.textContent = text; badge.className = className; }
  }

  function updateAuthFields() {
    const authType = $('custom-http-auth-type')?.value || 'NONE';
    const headerField = $('custom-http-auth-header-field');
    const secretField = $('custom-http-credential-field');
    if (headerField) headerField.hidden = authType !== 'API_KEY_HEADER';
    if (secretField) secretField.hidden = authType === 'NONE';
  }

  function readFormConfig() {
    const fieldMapping = {};
    for (const [target] of TARGET_FIELDS) fieldMapping[target] = $('custom-http-map-' + target)?.value.trim() || '';
    const authType = $('custom-http-auth-type')?.value || 'NONE';
    return {
      base_url: $('custom-http-url')?.value.trim() || '',
      path: $('custom-http-path')?.value.trim() || '',
      method: $('custom-http-method')?.value || 'GET',
      auth_type: authType,
      auth_header: authType === 'API_KEY_HEADER'
        ? ($('custom-http-auth-header')?.value.trim() || '')
        : (savedConfig?.auth_header || DEFAULT_CONFIG.auth_header),
      timeout_seconds: Number($('custom-http-timeout-seconds')?.value),
      record_path: $('custom-http-record-path')?.value.trim() || '',
      field_mapping: fieldMapping,
      time_unit: $('custom-http-time-unit')?.value || DEFAULT_CONFIG.time_unit,
      timezone: $('custom-http-timezone')?.value.trim() || '',
      price_unit: $('custom-http-price-unit')?.value || DEFAULT_CONFIG.price_unit,
      volume_unit: $('custom-http-volume-unit')?.value || DEFAULT_CONFIG.volume_unit,
      max_response_bytes: Number($('custom-http-max-response-bytes')?.value),
      max_records: Number($('custom-http-max-records')?.value),
    };
  }

  function fingerprintConfig(config, action = 'KEEP', credentialValue = '') {
    return JSON.stringify({
      ...config,
      credential_action: action,
      ...(action === 'SET' ? { credential_value: credentialValue } : {}),
    });
  }

  function credentialAction() {
    if ($('custom-http-clear-credential')?.checked) return 'CLEAR';
    const value = $('custom-http-credential-value')?.value || '';
    return value.length ? 'SET' : 'KEEP';
  }

  function currentFingerprint() {
    return fingerprintConfig(readFormConfig(), credentialAction(),
      $('custom-http-credential-value')?.value || '');
  }

  function savedFingerprint() {
    if (!savedConfig) return '';
    return fingerprintConfig(readableConfig(savedConfig));
  }

  function readableConfig(config) {
    return {
      base_url: config.base_url,
      path: config.path,
      method: config.method,
      auth_type: config.auth_type,
      auth_header: config.auth_header,
      timeout_seconds: config.timeout_seconds,
      record_path: config.record_path,
      field_mapping: Object.fromEntries(TARGET_FIELDS.map(([field]) => [field, config.field_mapping[field] || ''])),
      time_unit: config.time_unit,
      timezone: config.timezone,
      price_unit: config.price_unit,
      volume_unit: config.volume_unit,
      max_response_bytes: config.max_response_bytes,
      max_records: config.max_records,
    };
  }

  function updateCredentialStatus() {
    const configuredSecret = Boolean(savedConfig?.credential_configured);
    if (credentialStatus) credentialStatus.textContent = configuredSecret
      ? '已有认证值已安全保存；页面不会回显。认证值留空表示保留；勾选“明确清除”才会删除。更改服务地址或认证绑定时，请输入新值或明确清除。'
      : '尚无已保存认证值；需要认证时请填写。页面不会在读取配置时回填认证值。';
    const clear = $('custom-http-clear-credential');
    if (clear) clear.disabled = !configuredSecret || busy || !statusLoaded;
  }

  function readCredentialReady() {
    return savedConfig?.auth_type === 'NONE' || Boolean(savedConfig?.credential_configured);
  }

  function replayUnitProblem() {
    if (savedConfig?.price_unit !== 'CNY_PER_SHARE') {
      return '价格单位必须是 CNY_PER_SHARE 才能保存为现有分钟回测数据集。';
    }
    if (!['SHARES', 'LOTS'].includes(savedConfig?.volume_unit)) {
      return '成交量单位必须是 SHARES 或 LOTS 才能保存为现有分钟回测数据集。';
    }
    return '';
  }

  function replayLabelAndBasisReady() {
    const label = $('custom-http-replay-label')?.value.trim() || '';
    const basis = $('custom-http-replay-timestamp-basis')?.value || '';
    return label.length >= 1 && label.length <= 80 && ['START', 'END'].includes(basis);
  }

  function renderReplayControls() {
    const label = $('custom-http-replay-label');
    const basis = $('custom-http-replay-timestamp-basis');
    const button = $('custom-http-replay-save');
    if (label) label.disabled = busy || !statusLoaded || replaySaveState !== 'idle';
    if (basis) basis.disabled = busy || !statusLoaded || replaySaveState !== 'idle';

    const unitProblem = replayUnitProblem();
    const candidate = currentReplayCandidate;
    const hasToken = Boolean(candidate?.token);
    const eligible = Boolean(candidate?.complete && hasToken && !unitProblem);
    if (button) button.disabled = busy || !statusLoaded || !eligible
      || !replayLabelAndBasisReady() || replaySaveState !== 'idle';

    const status = $('custom-http-replay-save-status');
    if (!status) return;
    if (replaySaveMessage) {
      status.textContent = replaySaveMessage;
      status.className = 'field-hint' + (replaySaveState === 'failed' || replaySaveState === 'unknown' ? ' is-error' : '');
    } else if (!candidate) {
      status.textContent = '先完成一次试取数；配置变更或新试取数会使先前结果失效。';
      status.className = 'field-hint';
    } else if (!candidate.complete) {
      status.textContent = '当前试取数有缺失字段或没有记录，不能保存为回测数据集。';
      status.className = 'field-hint is-error';
    } else if (!hasToken) {
      status.textContent = '当前服务结果未提供 replay_save_token，暂不能保存为回测数据集。';
      status.className = 'field-hint is-error';
    } else if (unitProblem) {
      status.textContent = unitProblem;
      status.className = 'field-hint is-error';
    } else if (!replayLabelAndBasisReady()) {
      status.textContent = '当前结果完整。请填写 1–80 字的数据集名称，并选择 START 或 END 时间标记。';
      status.className = 'field-hint';
    } else {
      status.textContent = '当前完整试取数结果可保存。保存只创建历史回放数据集，不会启动回测或交易。';
      status.className = 'field-hint';
    }
  }

  function renderReplayDataset(dataset) {
    const host = $('custom-http-replay-dataset');
    if (!host) return;
    const summary = doc.createElement('p');
    summary.className = 'field-hint';
    summary.textContent = '已保存数据集 ' + dataset.dataset_id + ' · ' + dataset.label
      + ' · ' + dataset.symbols.join('、') + ' · ' + dataset.start_date + ' 至 '
      + dataset.end_date + ' · ' + dataset.bar_count + ' 条分钟记录。';
    const guide = doc.createElement('p');
    guide.className = 'field-hint';
    guide.textContent = '历史回测入口：打开模拟页面，在回测数据选择器中选中此数据集，再点击“启动回测”。来源授权、发布时间与真实委托排队能力未验证；这只用于历史回放。';
    const link = doc.createElement('a');
    link.href = '/simulation.html';
    link.className = 'btn';
    link.textContent = '打开历史回测入口';
    host.replaceChildren(summary, guide, link);
  }

  function normalizeReplayDataset(body) {
    const value = body?.dataset;
    if (!isRecord(body) || body.paper_data_eligible !== false || body.execution_authority !== false
        || !isRecord(value) || value.paper_data_eligible !== false
        || typeof value.dataset_id !== 'string' || !/^[A-Za-z0-9_-]{1,160}$/.test(value.dataset_id)
        || typeof value.label !== 'string' || !value.label || value.label.length > 80
        || !Array.isArray(value.symbols) || !value.symbols.length
        || !value.symbols.every((symbol) => typeof symbol === 'string' && symbol.length <= 128)
        || typeof value.start_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value.start_date)
        || typeof value.end_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value.end_date)
        || value.start_date > value.end_date || !Number.isSafeInteger(value.bar_count) || value.bar_count < 1
        || typeof value.evidence_class !== 'string' || !value.evidence_class) return null;
    return value;
  }

  function renderControls() {
    const blocked = busy || !statusLoaded;
    if (fields) fields.disabled = blocked;
    for (const id of INPUT_IDS) {
      const control = $(id);
      if (control) control.disabled = blocked;
    }
    const save = $('custom-http-save');
    if (save) save.disabled = blocked || !dirty;
    const read = $('custom-http-read');
    if (read) read.disabled = blocked || dirty || !configured || !readCredentialReady();
    for (const id of READ_INPUT_IDS) {
      const control = $(id);
      if (control) control.disabled = blocked || dirty || !configured || !readCredentialReady();
    }
    const refresh = $('custom-http-refresh');
    if (refresh) refresh.disabled = busy || dirty;
    const restore = $('custom-http-restore');
    if (restore) restore.disabled = busy || !statusLoaded || !dirty;
    updateCredentialStatus();
    renderReplayControls();
  }

  function setForm(config) {
    const safe = normalizeConfig(config, config?.credential_configured) || emptyConfig();
    const assign = (id, value) => { const el = $(id); if (el) el.value = value; };
    assign('custom-http-url', safe.base_url);
    assign('custom-http-path', safe.path);
    assign('custom-http-method', safe.method);
    assign('custom-http-auth-type', safe.auth_type);
    assign('custom-http-auth-header', safe.auth_header);
    assign('custom-http-record-path', safe.record_path);
    assign('custom-http-timeout-seconds', String(safe.timeout_seconds));
    assign('custom-http-max-response-bytes', String(safe.max_response_bytes));
    assign('custom-http-max-records', String(safe.max_records));
    assign('custom-http-time-unit', safe.time_unit);
    assign('custom-http-timezone', safe.timezone);
    assign('custom-http-price-unit', safe.price_unit);
    assign('custom-http-volume-unit', safe.volume_unit);
    for (const [target] of TARGET_FIELDS) assign(`custom-http-map-${target}`, safe.field_mapping[target] || '');
    if ($('custom-http-credential-value')) $('custom-http-credential-value').value = '';
    if ($('custom-http-clear-credential')) $('custom-http-clear-credential').checked = false;
    updateAuthFields();
  }

  function clearPreview() {
    const preview = $('custom-http-preview');
    if (preview) preview.replaceChildren();
    const status = $('custom-http-read-status');
    if (status) status.textContent = '';
    currentReplayCandidate = null;
    replaySaveState = 'idle';
    replaySaveMessage = '';
    renderReplayControls();
  }

  function updateDirty() {
    if (!statusLoaded || !savedConfig) { dirty = false; renderControls(); return; }
    dirty = currentFingerprint() !== savedFingerprint();
    if (dirty && currentReplayCandidate) {
      clearPreview();
      const readStatus = $('custom-http-read-status');
      if (readStatus) readStatus.textContent = '配置已更改，之前的试取数结果已失效；保存后请重新试取数。';
    }
    if (pendingSaveKey && currentFingerprint() !== pendingSaveFingerprint) {
      pendingSaveKey = '';
      pendingSaveFingerprint = '';
    }
    renderControls();
    if (dirty) setStatus('有未保存更改。试取数只读取已保存配置；保存本身不会调用数据服务。');
    else setStatus(configured
      ? '已读取保存配置；尚未进行本次试取数。当前状态不代表连接成功或获得 Paper 资格。'
      : '尚未保存自定义 HTTP 配置。填写后显式保存；页面打开不会调用外部数据服务。');
  }

  function validateDraft() {
    const config = readFormConfig();
    let parsedUrl;
    try { parsedUrl = new URL(config.base_url); }
    catch { throw new Error('CUSTOM_HTTP_URL_INVALID'); }
    if (!['http:', 'https:'].includes(parsedUrl.protocol) || parsedUrl.username || parsedUrl.password
        || parsedUrl.search || parsedUrl.hash || !['', '/'].includes(parsedUrl.pathname)) {
      throw new Error('CUSTOM_HTTP_URL_INVALID');
    }
    if (parsedUrl.protocol === 'http:' && !['localhost', '127.0.0.1', '[::1]', '::1'].includes(parsedUrl.hostname.toLowerCase())) {
      throw new Error('CUSTOM_HTTP_LOOPBACK_HTTP_ONLY');
    }
    config.base_url = parsedUrl.origin;
    if (!config.path.startsWith('/') || config.path.length > 1024 || /[?#\\\x00-\x1f]/.test(config.path)
        || config.path.split('/').some((part) => part === '.' || part === '..')) {
      throw new Error('CUSTOM_HTTP_PATH_INVALID');
    }
    if (!config.record_path || config.record_path.length > 512 || /[\x00-\x1f]/.test(config.record_path)
        || config.record_path.split('.').some((part) => !part)) {
      throw new Error('CUSTOM_HTTP_RECORDS_PATH_INVALID');
    }
    for (const [target, _label, required] of TARGET_FIELDS) {
      const source = config.field_mapping[target];
      if (required && !source) throw new Error('CUSTOM_HTTP_FIELD_MAPPING_REQUIRED');
      if (source.length > 256 || /[\x00-\x1f]/.test(source) || source.split('.').some((part) => !part)) {
        throw new Error('CUSTOM_HTTP_FIELD_MAPPING_INVALID');
      }
    }
    if (!Number.isInteger(config.timeout_seconds) || config.timeout_seconds < 1 || config.timeout_seconds > 60
        || !Number.isInteger(config.max_response_bytes) || config.max_response_bytes < 1024 || config.max_response_bytes > 2097152
        || !Number.isInteger(config.max_records) || config.max_records < 1 || config.max_records > 5000) {
      throw new Error('CUSTOM_HTTP_BOUND_INVALID');
    }
    if (!config.timezone || config.timezone.length > 64) throw new Error('CUSTOM_HTTP_TIMEZONE_INVALID');
    const authMode = ({ NONE: 'none', BEARER: 'bearer', API_KEY_HEADER: 'api_key_header' })[config.auth_type];
    if (!authMode) throw new Error('CUSTOM_HTTP_AUTH_INVALID');
    if (config.auth_type === 'API_KEY_HEADER'
        && (!/^[A-Za-z0-9-]{1,128}$/.test(config.auth_header)
          || ['host', 'cookie', 'content-length', 'transfer-encoding', 'authorization', 'proxy-authorization'].includes(config.auth_header.toLowerCase()))) {
      throw new Error('CUSTOM_HTTP_AUTH_HEADER_INVALID');
    }
    const action = credentialAction();
    const credentialValue = $('custom-http-credential-value')?.value || '';
    if (action === 'SET' && (authMode === 'none' || !credentialValue.trim() || credentialValue.length > 4096)) {
      throw new Error('CUSTOM_HTTP_CREDENTIAL_INVALID');
    }
    const bindingChanged = Boolean(savedConfig && (config.base_url !== savedConfig.base_url
      || authMode !== ({ NONE: 'none', BEARER: 'bearer', API_KEY_HEADER: 'api_key_header' })[savedConfig.auth_type]
      || config.auth_header.toLowerCase() !== savedConfig.auth_header.toLowerCase()));
    if (action === 'KEEP' && bindingChanged && savedConfig?.credential_configured) {
      throw new Error('CUSTOM_HTTP_CREDENTIAL_REENTRY_REQUIRED');
    }
    if (authMode !== 'none' && action === 'KEEP' && !savedConfig?.credential_configured) {
      throw new Error('CUSTOM_HTTP_CREDENTIAL_REQUIRED');
    }
    const credentials = {};
    if (action === 'SET') credentials[authMode === 'bearer' ? 'token' : 'api_key'] = credentialValue;
    return {
      configuration: {
        base_url: config.base_url,
        path: config.path,
        method: config.method,
        auth_mode: authMode,
        auth_header: config.auth_header,
        timeout_seconds: config.timeout_seconds,
        records_path: config.record_path,
        field_mapping: Object.fromEntries(Object.entries(config.field_mapping).filter(([, source]) => source)),
        timestamp_unit: config.time_unit,
        timezone: config.timezone,
        price_unit: config.price_unit,
        volume_unit: config.volume_unit,
        max_response_bytes: config.max_response_bytes,
        max_records: config.max_records,
      },
      credentials,
      clear_credentials: action === 'CLEAR',
    };
  }

  function applyStatus(result) {
    configured = result.configured;
    savedConfig = result.config;
    setForm(savedConfig);
    statusLoaded = true;
    dirty = false;
    pendingSaveKey = '';
    pendingSaveFingerprint = '';
    clearPreview();
    if (configured) {
      setBadge('已保存 · 未验证');
      setStatus('已读取保存配置；不会连接服务或判断 Paper 资格。需要时点击“试取数”读取一份实际样本。');
    } else {
      setBadge('未配置');
      setStatus('尚未保存自定义 HTTP 配置。填写后显式保存；页面打开不会调用外部数据服务。');
    }
    renderControls();
  }

  async function refreshStatus() {
    if (busy) return null;
    if (dirty) {
      setStatus('当前有未保存更改；请先保存或恢复草稿，再重新读取配置。', true);
      return null;
    }
    busy = true;
    setBadge('读取中');
    setStatus('正在读取本账户已保存的自定义 HTTP 配置；此操作不会请求数据提供方。');
    renderControls();
    try {
      const body = await request(ROUTES.status, {});
      applyStatus(statusConfig(body));
      return body;
    } catch (error) {
      statusLoaded = false;
      configured = false;
      savedConfig = null;
      setBadge('配置状态未知', 'pill pill-neutral');
      setStatus(`未能读取配置状态（${responseError(error, 'CUSTOM_HTTP_STATUS_UNAVAILABLE')}）。不会假定已保存或可用。`, true);
      renderControls();
      return null;
    } finally {
      busy = false;
      renderControls();
    }
  }

  function showReadFailure(code, source = '', missing = []) {
    const message = `${source ? `来源 ${source}：` : ''}试取数未完成（${safeCode(code) || 'CUSTOM_HTTP_READ_FAILED'}）。`;
    const status = $('custom-http-read-status');
    if (status) {
      status.textContent = message + (missing.length ? `缺少字段：${missing.join('、')}。` : '');
      status.className = 'field-hint is-error';
    }
    const preview = $('custom-http-preview');
    if (preview) preview.replaceChildren();
  }

  function renderRead(body) {
    if (!isRecord(body)) { showReadFailure('CUSTOM_HTTP_READ_RESPONSE_INVALID'); return; }
    const source = sourceLabel(body);
    const code = safeCode(body.error_code, body.error, body.code).toUpperCase();
    const state = safeCode(body.state || body.status).toUpperCase();
    const records = body.records;
    const missing = backendMissingFields(body, Array.isArray(records) ? records : []);
    if (code || FAILED_READ.has(state)) {
      showReadFailure(code || state || 'CUSTOM_HTTP_READ_FAILED', source, missing);
      return;
    }
    if (!Array.isArray(records)) { showReadFailure('CUSTOM_HTTP_READ_RESPONSE_INVALID', source); return; }
    if (!records.length) {
      showReadFailure(state === 'NO_DATA' ? 'CUSTOM_HTTP_NO_DATA' : 'CUSTOM_HTTP_NO_RECORDS', source, missing);
      return;
    }
    const allMissing = [...new Set([...missing, ...localMissingFields(records)])];
    const preview = $('custom-http-preview');
    if (!preview) return;
    const note = doc.createElement('p');
    note.className = 'field-hint';
    note.textContent = `实际返回 ${records.length} 条记录；来源：${source}。以下最多展示 ${Math.min(records.length, 5)} 条后端已映射样本。`;
    const cards = records.slice(0, 5).map((record, index) => {
      const card = doc.createElement('article');
      card.className = 'card';
      const title = doc.createElement('h5');
      title.className = 'card-title';
      title.textContent = `样本 ${index + 1}`;
      const data = doc.createElement('pre');
      data.className = 'field-hint';
      let serialized = '{}';
      try { serialized = JSON.stringify(mappedRecord(record, savedConfig?.field_mapping || {}), null, 2) || '{}'; }
      catch { serialized = '样本无法安全序列化。'; }
      data.textContent = serialized.slice(0, 6000);
      card.append(title, data);
      return card;
    });
    const missingNode = doc.createElement('p');
    missingNode.className = allMissing.length ? 'field-hint is-error' : 'field-hint';
    missingNode.textContent = allMissing.length
      ? `缺少字段：${allMissing.join('、')}。该样本不代表完整行情覆盖。`
      : '已显示服务按保存映射返回的样本；这不是行情覆盖证明或 Paper 资格。';
    preview.replaceChildren(note, ...cards, missingNode);
    const readStatus = $('custom-http-read-status');
    if (readStatus) {
      readStatus.className = allMissing.length ? 'field-hint is-error' : 'field-hint';
      readStatus.textContent = `本次试取数实际返回 ${records.length} 条记录${allMissing.length ? `，缺少 ${allMissing.join('、')}` : ''}。结果仅供配置检查，不授予 Paper 资格。`;
    }
    rememberReplayCandidate(body, records, allMissing);
  }

  function rememberReplayCandidate(body, records, allMissing) {
    const returnedToken = typeof body.replay_save_token === 'string' ? body.replay_save_token.trim() : '';
    currentReplayCandidate = {
      token: returnedToken.length <= 8192 ? returnedToken : '',
      complete: records.length > 0 && allMissing.length === 0,
      count: records.length,
    };
    replaySaveState = 'idle';
    replaySaveMessage = '';
    renderReplayControls();
  }

  function readRequestPayload() {
    const raw = $('custom-http-read-request')?.value.trim() || '{}';
    if (raw.length > 8192) throw new Error('CUSTOM_HTTP_REQUEST_TOO_LARGE');
    let value;
    try { value = JSON.parse(raw); }
    catch { throw new Error('CUSTOM_HTTP_READ_REQUEST_JSON_INVALID'); }
    if (!isRecord(value)) throw new Error('CUSTOM_HTTP_READ_REQUEST_OBJECT_REQUIRED');
    return savedConfig?.method === 'POST' ? { request: { body: value } } : { request: value };
  }

  async function readSavedConfig() {
    if (busy || !statusLoaded || !configured || dirty || !readCredentialReady()) {
      setStatus(!readCredentialReady()
        ? '已保存配置缺少认证值；请填写新值并显式保存后再试取数。'
        : '请先读取并保存有效配置；试取数只会读取已保存配置。');
      return null;
    }
    let payload;
    try { payload = readRequestPayload(); }
    catch (error) {
      showReadFailure(responseError(error, 'CUSTOM_HTTP_READ_REQUEST_INVALID'));
      return null;
    }
    busy = true;
    clearPreview();
    const readStatus = $('custom-http-read-status');
    if (readStatus) readStatus.textContent = '正在按你的点击读取已保存配置；不会启动研究、交易或改变 Paper 资格。';
    renderControls();
    try {
      const body = await request(ROUTES.read, payload);
      renderRead(body);
      return body;
    } catch (error) {
      const body = isRecord(error?.body) ? error.body : null;
      showReadFailure(responseError(error, 'CUSTOM_HTTP_READ_FAILED'),
        body ? sourceLabel(body) : '', body ? backendMissingFields(body) : []);
      return null;
    } finally {
      busy = false;
      renderControls();
    }
  }

  async function saveReplayDataset() {
    if (busy || !statusLoaded || replaySaveState !== 'idle') return null;
    const candidate = currentReplayCandidate;
    const label = $('custom-http-replay-label')?.value.trim() || '';
    const timestampBasis = $('custom-http-replay-timestamp-basis')?.value || '';
    const unitProblem = replayUnitProblem();
    if (!candidate?.complete || !candidate.token || unitProblem
        || label.length < 1 || label.length > 80 || !['START', 'END'].includes(timestampBasis)) {
      renderReplayControls();
      return null;
    }

    replaySaveState = 'saving';
    replaySaveMessage = '正在保存分钟回测数据集；不会启动回测或交易。';
    busy = true;
    renderControls();
    try {
      const body = await request(ROUTES.importReplay, {
        replay_save_token: candidate.token,
        label,
        timestamp_basis: timestampBasis,
      });
      const dataset = normalizeReplayDataset(body);
      if (!dataset) {
        replaySaveState = 'unknown';
        replaySaveMessage = '服务响应未包含可确认的数据集摘要；保存结果未知。为避免重复写入，请重新试取数后再保存。';
        return null;
      }
      replaySaveState = 'success';
      replaySaveMessage = '数据集已保存：' + dataset.dataset_id + '。Paper 资格与实时交易能力均未改变。';
      renderReplayDataset(dataset);
      return body;
    } catch (error) {
      const code = responseError(error, 'CUSTOM_HTTP_REPLAY_IMPORT_FAILED');
      const definitive = Number.isFinite(error?.status) || isRecord(error?.body);
      replaySaveState = definitive ? 'failed' : 'unknown';
      replaySaveMessage = definitive
        ? '数据集未保存（' + code + '）。此 token 不会重用；重新试取数后可再尝试。'
        : '保存结果未知（' + code + '）。不会自动重试；为避免重复写入，请重新试取数后再保存。';
      return null;
    } finally {
      busy = false;
      renderControls();
    }
  }

  async function saveDraft(event) {
    event?.preventDefault?.();
    if (busy || !statusLoaded) return null;
    let draft;
    try { draft = validateDraft(); }
    catch (error) {
      setStatus(`配置未保存（${errorCode(error)}）。请检查地址、路径、必需字段映射和认证值。`, true);
      return null;
    }
    const draftFingerprint = currentFingerprint();
    if (!pendingSaveKey || pendingSaveFingerprint !== draftFingerprint) {
      pendingSaveKey = makeCommandKey();
      pendingSaveFingerprint = draftFingerprint;
    }
    const payload = { ...draft, command_key: pendingSaveKey };
    busy = true;
    setStatus('正在保存配置；不会连接服务或启动取数。');
    renderControls();
    try {
      const body = await request(ROUTES.save, payload, { preserveCommandKey: true });
      const result = statusConfig(body);
      const state = safeCode(body?.state || body?.status).toUpperCase();
      if (!result.configured || !SAVE_OK.has(state)) {
        throw new Error(safeCode(body?.error_code, body?.error, body?.code) || 'CUSTOM_HTTP_SAVE_RESPONSE_INVALID');
      }
      applyStatus(result);
      setBadge('已保存 · 未验证');
      setStatus('配置已保存。保存不会请求数据提供方、启动研究或改变 Paper 资格；如需验证，请单独点击“试取数”。');
      return body;
    } catch (error) {
      const definitive = Number.isFinite(error?.status) || isRecord(error?.body);
      if (definitive) { pendingSaveKey = ''; pendingSaveFingerprint = ''; }
      setStatus(`配置未确认保存（${responseError(error, 'CUSTOM_HTTP_SAVE_FAILED')}）。若结果未知且未修改表单，可用同一内容重试。`, true);
      return null;
    } finally {
      busy = false;
      renderControls();
    }
  }

  function restoreDraft() {
    if (busy || !statusLoaded) return;
    setForm(savedConfig || emptyConfig());
    dirty = false;
    pendingSaveKey = '';
    pendingSaveFingerprint = '';
    clearPreview();
    updateDirty();
  }

  for (const id of INPUT_IDS) {
    const control = $(id);
    control?.addEventListener('input', updateDirty);
    control?.addEventListener('change', () => {
      if (id === 'custom-http-auth-type') updateAuthFields();
      updateDirty();
    });
  }
  form.addEventListener('submit', saveDraft);
  $('custom-http-read')?.addEventListener('click', readSavedConfig);
  $('custom-http-replay-save')?.addEventListener('click', saveReplayDataset);
  for (const id of ['custom-http-replay-label', 'custom-http-replay-timestamp-basis']) {
    $(id)?.addEventListener('input', renderReplayControls);
    $(id)?.addEventListener('change', renderReplayControls);
  }
  $('custom-http-refresh')?.addEventListener('click', refreshStatus);
  $('custom-http-restore')?.addEventListener('click', restoreDraft);
  updateAuthFields();
  setBadge('读取中');
  setStatus('正在读取本账户已保存配置；不会请求外部数据。');
  renderControls();
  const initialLoad = refreshStatus();
  return { refreshStatus, readSavedConfig, saveDraft, restoreDraft, initialLoad };
}