import { onWorkbenchRefresh } from '../app.js';
import { bindDataPlugins, updateDataPluginContext } from '../data-plugins.js';
import { bindMcpData } from '../mcp-data.js';
import { bindCustomHttpData } from '../custom-http-data.js';
import { bindConfiguredHistory } from '../configured-history.js';
import { getWorkbench, setTheme } from '../state.js';
import {
  inferenceTestModel, listProviderModels, post, saveDataSource, saveDataSourcePriority, saveModelSettings, testModelSettings, newCommandKey,
  fetchModelAccountBinding,
  getHostPreferences, saveHostPreferences, fetchRuntimeActivity,
  MODEL_CAPABILITIES_CHANGED_KEY,
} from '../api.js';
import { budgetUsageTextForState, minimumListingCalendarMonthsText } from '../terminal/format.js';
import { accountRunReadinessText, renderRuntimeStatus, renderBackgroundLifecycleGuidance } from '../terminal/runtime-status.js';

const $ = (id) => document.getElementById(id);
const setupDataSourceSurface = new URL(import.meta.url).searchParams.get('surface') === 'setup-data-sources';
const isTickflowSettingsLink = (() => {
  try {
    return new URL(globalThis.window?.location?.href || 'http://localhost/settings.html')
      .searchParams.get('provider') === 'TICKFLOW';
  } catch {
    return false;
  }
})();
let tickflowDeepLinkPending = isTickflowSettingsLink;
let modelDraftDirty = false;
let modelDraftRevision = 0;
let directoryTimer = null;
let directoryRequest = 0;
let directoryController = null;
let savedModelConfig = null;
const modelReasoningDrafts = new Map();
let modelSaveInFlight = false;
let modelAccountContext = null;
let modelAccountGeneration = 0;
let modelSaveRequest = 0;
let modelConnectionRequest = 0;
let modelInferenceRequest = 0;
let filledModelFingerprint = '';
let modelInputBytes = 64000;
let lastDraftIdentity = '';
let addressEditing = false;
let addressWasEdited = false;
let modelDeploymentTouched = false;
let modelDetails = [];
let modelCapacitySource = 'UNKNOWN';
let modelCapacitySourceRef = null;
let modelCapacityObservedAt = null;
let modelCapacityModelId = null;
const DATA_SOURCE_PRIORITY = new Map([
  ['BAOSTOCK', 0], ['YAHOO_FINANCE', 1], ['HITHINK_FINANCE_API', 2],
]);
const DATA_SOURCE_AUTH_LABELS = {
  none: '无需凭据',
  sdk_env: '本机 SDK 环境',
  api_key_header: 'API Key Header',
  bearer: 'Bearer Token',
  token: 'Token',
  access_token: 'Access Token',
  refresh_token: 'Refresh Token',
};
const DATA_SOURCE_CREDENTIAL_FIELDS = {
  none: [], sdk_env: [], api_key_header: ['api_key'], bearer: ['token'],
  token: ['token'], access_token: ['access_token'], refresh_token: ['refresh_token'],
};
const DATA_SOURCE_RESEARCH_POLICY_LABELS = {
  STRICT: '严格模式（沿用原资格核验）',
  PERSONAL_LOCAL_RESEARCH: '个人本机研究模式（本地 Qwen + 模拟盘）',
};
const DATA_SOURCE_STATUS_CODES = new Set([
  'DATA_AVAILABLE', 'NO_DATA', 'HTTP_REACHABLE', 'CREDENTIAL_REQUIRED',
  'FILE_AVAILABLE', 'FILE_NOT_CONFIGURED', 'SDK_AVAILABLE', 'SDK_NOT_INSTALLED',
  'AUTH_FAILED', 'HTTP_ERROR', 'PROVIDER_ERROR', 'CONNECTION_FAILED', 'REQUEST_FAILED',
  'NOT_READY', 'ACCOUNT_NOT_INITIALIZED', 'SOURCE_REVISION_REQUIRED',
  'AUTH_INVALID', 'ACCESS_DENIED', 'RATE_LIMITED', 'REDIRECT_BLOCKED',
  'ENDPOINT_NOT_FOUND', 'REQUEST_REJECTED', 'RESPONSE_TOO_LARGE',
  'PROVIDER_RESPONSE_INVALID', 'DAILY_QUOTA_EXCEEDED',
  'SERVICE_UNAVAILABLE', 'NETWORK_UNAVAILABLE',
]);
const CNINFO_BASE_URL = 'https://www.cninfo.com.cn';
const IFIND_DEFAULT_HISTORY_PROTOCOL = 'cmd_history_quotation';
const IFIND_HISTORY_PROTOCOL_LABELS = {
  cmd_history_quotation: 'QuantAPI 历史行情（旧协议）',
  history_data: 'QuantAPI history_data（reqBody协议）',
};
// Mirrors data/source_settings.py:HISTORY_FALLBACKS; the server validates it.
const HISTORY_FALLBACKS = {
  EFINANCE: ['AKSHARE', 'TUSHARE'],
  AKSHARE: ['EFINANCE', 'TUSHARE'],
  TUSHARE: ['EFINANCE', 'AKSHARE'],
  IFIND: ['EFINANCE', 'AKSHARE', 'TUSHARE'],
};
let dataSourceContext = null;
let dataSourceContextGeneration = 0;
let dataSourceSaveRequest = 0;
let dataSourceReadback = null;
let historyFallbackControls = [];
let historyFallbackButtons = [];
let dataSourceRecords = [];
let dataSourceCatalogReady = false;
let dataSourceCatalogMessage = '正在读取来源目录。';
let dataSourceSelectedId = '';
let savedAccountSourceId = '';
let dataSourceDraftSource = null;
let dataSourceDraftDirty = false;
let dataSourceSaveInFlight = false;
let dataSourceTestController = null;
let dataSourceTestRequest = 0;
let configuredHistoryPanel = null;
let dataSourceCredentialControls = [];
let dataSourceEditableControls = [];
let tickflowReturnFocusId = '';
const dataSourceProbeResults = new Map();
// Built-in destinations.  A preset only names an endpoint, a protocol, how the
// address is deployed and the vendor's usual model ids; it never carries a key.
// Selecting one still requires the user's own credential, and the model id
// stays empty until the user (or the directory probe) chooses one.
const LOCAL_MODEL_SERVICE_PRESETS = {
  'lm-studio': {
    label: 'LM Studio', url: 'http://127.0.0.1:1234/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL', models: [],
  },
  ollama: {
    label: 'Ollama', url: 'http://127.0.0.1:11434/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL', models: [],
  },
  'llama-cpp': {
    label: 'llama.cpp', url: 'http://127.0.0.1:8080/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_LOCAL', models: [],
  },
};
const MODEL_PRESETS = {
  ...LOCAL_MODEL_SERVICE_PRESETS,
  'mimo-token-plan': {
    label: '小米 MiMo（Token Plan 中国区）', url: 'https://token-plan-cn.xiaomimimo.com/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['mimo-v2.6-flash'],
  },
  deepseek: {
    label: 'DeepSeek', url: 'https://api.deepseek.com/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['deepseek-chat', 'deepseek-reasoner'],
  },
  qwen: {
    label: '通义千问（中国内地）', url: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['qwen-plus', 'qwen-max', 'qwen-turbo'],
  },
  openai: {
    label: 'OpenAI', url: 'https://api.openai.com/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['gpt-4o', 'gpt-4o-mini'],
  },
  zhipu: {
    label: '智谱 GLM', url: 'https://open.bigmodel.cn/api/paas/v4',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['glm-4-plus', 'glm-4-flash'],
  },
  kimi: {
    label: 'Kimi', url: 'https://api.moonshot.cn/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['moonshot-v1-8k', 'moonshot-v1-32k', 'moonshot-v1-128k'],
  },
  mimo: {
    label: '小米 MiMo（按量）', url: 'https://api.xiaomimimo.com/v1',
    protocol: 'openai-chat-completions', deployment: 'USER_CONFIGURED_REMOTE',
    models: ['mimo-v2.6-flash'],
  },
  minimax: { label: 'MiniMax', url: 'https://api.minimax.io/v1' },
  anthropic: { label: 'Anthropic Claude', url: 'https://api.anthropic.com/v1' },
  'google-gemini': { label: 'Google Gemini', url: 'https://generativelanguage.googleapis.com/v1beta' },
};
const MODEL_PROTOCOL_LABELS = {
  'openai-chat-completions': 'OpenAI Chat Completions',
  'openai-responses': 'OpenAI Responses',
  'anthropic-messages': 'Anthropic Messages',
  'google-gemini-generate-content': 'Gemini GenerateContent',
};
let namedModelServices = [];
let namedModelLoaded = false;
let namedModelRequest = 0;
let namedModelProbeRequest = 0;

function announceModelCapabilitiesChanged() {
  window.dispatchEvent?.(new Event('model-capabilities-changed'));
  try {
    window.localStorage?.setItem(MODEL_CAPABILITIES_CHANGED_KEY, String(Date.now()));
  } catch {
    // The home view can still read the server snapshot on its next load.
  }
}

async function readSettingModelCapability(serviceId, model, tested) {
  if (tested.reasoning_effort_status) return tested;
  const result = await post('/api/workbench/home_personal_chat_options', { service_id: serviceId });
  return result?.models?.find(row => row.service_id === serviceId && row.model === model) || null;
}

function renderNamedModelService(serviceId) {
  const row = namedModelServices.find(service => service.service_id === serviceId);
  namedModelProbeRequest += 1;
  $('named-model-service').value = row?.service_id || '';
  $('named-model-name').value = row?.display_name || '';
  $('named-model-url').value = row?.base_url || '';
  $('named-model-protocol').value = row?.protocol || 'openai-chat-completions';
  $('named-model-id').value = row?.quick_model || '';
  $('named-model-deep').value = row && row.deep_model !== row.quick_model ? row.deep_model : '';
  $('named-model-key').value = '';
  $('named-model-clear-key').checked = false;
  $('named-model-key-status').textContent = row?.api_key_set
    ? '已保存 Key。同一连接留空则保留，更换地址或协议后须重新录入。' : '未保存 Key。';
  $('named-model-enabled').checked = row ? row.enabled : true;
  const probe = $('test-named-model');
  if (probe) probe.disabled = !row;
  const capability = $('named-model-reasoning-status');
  if (capability) capability.textContent = row ? '' : '保存连接后可测试思考档位。';
  $('named-model-preset').value = row ? ({
    anthropic: 'anthropic', 'google-gemini': 'google-gemini',
  })[serviceForConfig(row)] || Object.keys(MODEL_PRESETS).find(key => MODEL_PRESETS[key].url === row.base_url) || '' : '';
}

async function loadNamedModelServices(selectId = '') {
  const request = ++namedModelRequest;
  namedModelLoaded = false;
  $('save-named-model').disabled = true;
  $('named-model-form').inert = true;
  $('named-model-status').textContent = '正在读取个人对话连接。';
  try {
    const result = await post('/api/workbench/named_model_services', {});
    if (request !== namedModelRequest) return;
    if (!Array.isArray(result?.services)) throw new Error('NAMED_MODEL_SETTINGS_INVALID');
    namedModelServices = result.services;
    $('named-model-service').replaceChildren(option('', '新建连接'),
      ...namedModelServices.map(row => option(row.service_id, row.display_name)));
    renderNamedModelService(selectId);
    namedModelLoaded = true;
    $('named-model-status').textContent = '';
  } catch {
    if (request === namedModelRequest) $('named-model-status').textContent = '无法读取个人对话连接，请重新打开此项。';
  } finally {
    if (request === namedModelRequest) $('save-named-model').disabled = !namedModelLoaded;
    if (request === namedModelRequest) $('named-model-form').inert = !namedModelLoaded;
  }
}

function bindNamedModelServices() {
  const card = $('named-model-services');
  if (!card) return;
  $('named-model-preset').append(...Object.entries(MODEL_PRESETS).map(([id, preset]) => option(id, preset.label)));
  $('named-model-protocol').replaceChildren(
    ...Object.entries(MODEL_PROTOCOL_LABELS).map(([id, label]) => option(id, label)));
  card.addEventListener('toggle', () => {
    if (card.open && !namedModelLoaded) void loadNamedModelServices();
    if (!card.open) $('named-model-key').value = '';
  });
  $('named-model-service').addEventListener('change', event => renderNamedModelService(event.target.value));
  $('test-named-model')?.addEventListener('click', async () => {
    const serviceId = $('named-model-service').value;
    const saved = namedModelServices.find(row => row.service_id === serviceId);
    const model = $('named-model-id').value.trim();
    const feedback = $('named-model-reasoning-status');
    const probe = $('test-named-model');
    if (!saved || saved.quick_model !== model || saved.base_url !== $('named-model-url').value.trim()
        || saved.protocol !== $('named-model-protocol').value || $('named-model-key').value
        || $('named-model-clear-key').checked) {
      feedback.textContent = '请先保存当前连接，再测试已保存的模型。';
      return;
    }
    const request = ++namedModelProbeRequest;
    probe.disabled = true;
    feedback.textContent = '正在测试连接…';
    try {
      const result = await testModelSettings(model, newCommandKey(), serviceId);
      announceModelCapabilitiesChanged();
      const capability = await readSettingModelCapability(serviceId, model, result);
      if (request !== namedModelProbeRequest) return;
      feedback.textContent = `${MODEL_CONNECTION_LABELS[result.status] || '连接状态未知'}。${renderSettingReasoningStatus(capability)}`;
    } catch {
      if (request === namedModelProbeRequest) feedback.textContent = '个人对话连接测试未完成。';
    } finally {
      if (request === namedModelProbeRequest) probe.disabled = false;
    }
  });
  $('named-model-preset').addEventListener('change', event => {
    const preset = MODEL_PRESETS[event.target.value];
    if (!preset) return;
    $('named-model-url').value = preset.url;
    $('named-model-protocol').value = preset.protocol
      || (event.target.value === 'anthropic' ? 'anthropic-messages'
        : event.target.value === 'google-gemini' ? 'google-gemini-generate-content' : 'openai-chat-completions');
    $('named-model-key').value = '';
  });
  $('named-model-form').addEventListener('submit', async event => {
    event.preventDefault();
    if (!namedModelLoaded || $('save-named-model').disabled) return;
    const request = namedModelRequest;
    const protocol = $('named-model-protocol').value;
    const baseURL = $('named-model-url').value.trim();
    const model = $('named-model-id').value.trim();
    const config = {
      display_name: $('named-model-name').value.trim(), base_url: baseURL, protocol,
      provider_type: protocol === 'anthropic-messages' ? 'anthropic'
        : protocol === 'google-gemini-generate-content' ? 'google-gemini' : 'openai-compatible',
      deployment: baseURL.toLowerCase().startsWith('https://') ? 'USER_CONFIGURED_REMOTE' : 'USER_CONFIGURED_LOCAL',
      quick_model: model, deep_model: $('named-model-deep').value.trim() || model,
      api_key: $('named-model-key').value,
      clear_api_key: $('named-model-clear-key').checked, enabled: $('named-model-enabled').checked,
    };
    $('save-named-model').disabled = true;
    $('named-model-form').inert = true;
    try {
      const result = await post('/api/workbench/save_named_model_service', {
        command_key: newCommandKey(), service_id: $('named-model-service').value || null, config,
      });
      if (request !== namedModelRequest) return;
      if (result?.status !== 'SAVED' || !result.service?.service_id) throw new Error('NAMED_MODEL_SAVE_UNCONFIRMED');
      announceModelCapabilitiesChanged();
      await loadNamedModelServices(result.service.service_id);
      if (namedModelLoaded) $('named-model-status').textContent = '个人对话连接已保存。';
    } catch {
      if (request === namedModelRequest) $('named-model-status').textContent = '保存未确认，请检查连接名称、地址、协议及模型 ID。';
    } finally {
      if (request === namedModelRequest) $('save-named-model').disabled = !namedModelLoaded;
      if (request === namedModelRequest) $('named-model-form').inert = !namedModelLoaded;
    }
  });
}

const MODEL_DEPLOYMENT_LABELS = {
  USER_CONFIGURED_LOCAL: '本地／局域网', USER_CONFIGURED_REMOTE: '云端 HTTPS',
  MANAGED_LOCAL: '托管本地服务', TEST_REMOTE: '测试云服务', OFFLINE: '离线演示',
  LEGACY_UNVERIFIED: '旧配置（未验证）',
};
const TEAM_MODEL_CONFIG_SCHEMA = 'AQN-TEAM-MODEL-CONFIG/1';
const TEAM_MODEL_ROLES = [
  ['market_analyst', '行情分析'],
  ['fundamental_analyst', '基本面分析'],
  ['news_announcement_analyst', '新闻与公告分析'],
  ['counter_reviewer', '反证复核'],
  ['synthesizer', '组合决策'],
];
const TEAM_ROUTE_FIELDS = [
  ['provider_type', '供应商类型'], ['base_url', '服务端点'], ['protocol', '协议'],
  ['deployment', '部署方式'], ['credential_ref', '凭据引用'], ['model_id', '模型 ID'],
  ['capacity_context_tokens', '手动上下文 Token 上限（可留空）'],
  ['manual_price_per_million_usd', '手填单价（美元／百万 Token，估算）'],
];
const TEAM_PROTOCOLS = [
  ['openai-chat-completions', 'OpenAI Chat Completions'],
  ['openai-responses', 'OpenAI Responses'],
  ['anthropic-messages', 'Anthropic Messages'],
  ['google-gemini-generate-content', 'Gemini GenerateContent'],
];
const TEAM_PROVIDER_TYPES = [
  ['openai-compatible', 'OpenAI 兼容'],
  ['anthropic', 'Anthropic'],
  ['google-gemini', 'Google Gemini'],
];
const HOST_PREFERENCE_FIELDS = [
  ['keep_awake', '保持唤醒'],
  ['login_autostart', '登录自启'],
  ['windows_notifications', 'Windows 通知（含本地沙盒）'],
];
let teamModelConfigDraft = null;
let teamModelDraftDirty = false;
let teamFallbackPolicyDirty = false;
let teamModelConfigError = '';
let backgroundWorkbenchState = getWorkbench();
let backgroundWorkbenchError = null;
let backgroundWorkbenchRefreshedAt = backgroundWorkbenchState ? Date.now() : null;
let backgroundActivity = null;
let backgroundActivityError = null;
let backgroundActivityRefreshedAt = null;
let backgroundActivityRequest = 0;
let hostPreferencesSnapshot = null;
let hostPreferencesSaved = null;
let hostPreferencesReady = false;
let hostPreferencesNeedsRefresh = false;
let hostPreferencesBusy = false;

function defaultTeamModelConfig() {
  return {
    schema: TEAM_MODEL_CONFIG_SCHEMA,
    roles: TEAM_MODEL_ROLES.map(([role_id]) => ({ role_id, override: null, fallbacks: [] })),
  };
}

function clonePlainObject(value, fallback) {
  try { return JSON.parse(JSON.stringify(value)); }
  catch { return fallback(); }
}

function globalDefaultTeamRoute() {
  const connection = connectionDraft();
  return {
    provider_type: connection.provider_type,
    base_url: connection.base_url,
    protocol: connection.protocol,
    deployment: connection.deployment,
    credential_ref: $('model-api-key-ref')?.value.trim() || '',
    model_id: $('model-quick-model')?.value.trim() || '',
    capacity_context_tokens: modelCapacitySource === 'UNKNOWN'
      ? null : Number($('model-context-tokens')?.value),
    capacity_context_source: modelCapacitySource,
    capacity_context_source_ref: modelCapacitySource === 'UNKNOWN' ? null : modelCapacitySourceRef,
    capacity_context_observed_at: modelCapacitySource === 'UNKNOWN' ? null : modelCapacityObservedAt,
    capacity_context_model_id: modelCapacitySource === 'UNKNOWN' ? null : modelCapacityModelId,
  };
}
function option(value, text) {
  const el = document.createElement('option'); el.value = value; el.textContent = text; return el;
}

function normalizedEndpoint(value) {
  // The backend binds keys using urllib.parse and preserves path spelling.
  // Compare the submitted endpoint conservatively so the UI never treats two
  // backend-distinct endpoints as the same credential target.
  return String(value || '').trim();
}

function modelConfigFingerprint(config) {
  if (!config || typeof config !== 'object') return '';
  try { return JSON.stringify(Object.keys(config).sort().map((key) => [key, config[key]])); }
  catch { return ''; }
}

function connectionDraft() {
  const service = $('model-service')?.value || 'custom-openai';
  const providerType = ['offline-demo', 'unconfigured'].includes(service) ? 'offline-demo'
    : service === 'anthropic' ? 'anthropic'
      : service === 'google-gemini' ? 'google-gemini' : 'openai-compatible';
  const baseUrl = $('model-base-url')?.value.trim() || '';
  const sameSavedAddress = savedModelConfig
    && normalizedEndpoint(baseUrl) === normalizedEndpoint(savedModelConfig.base_url)
    && providerType === (savedModelConfig.provider_type || 'openai-compatible');
  const inferredDeployment = providerType === 'offline-demo' ? 'OFFLINE'
    : modelDeploymentTouched ? ($('model-deployment')?.value || 'USER_CONFIGURED_LOCAL')
      : sameSavedAddress ? (savedModelConfig.deployment || $('model-deployment')?.value || 'USER_CONFIGURED_LOCAL')
        : baseUrl.toLowerCase().startsWith('https://') ? 'USER_CONFIGURED_REMOTE'
          : baseUrl.toLowerCase().startsWith('http://') ? 'USER_CONFIGURED_LOCAL'
            : ($('model-deployment')?.value || 'USER_CONFIGURED_LOCAL');
  return {
    provider_type: providerType, base_url: baseUrl,
    protocol: $('model-protocol')?.value || 'openai-chat-completions',
    deployment: inferredDeployment,
    compatibility_profile: providerType === 'anthropic' ? 'anthropic-messages-native'
      : providerType === 'google-gemini' ? 'google-gemini-native'
        : savedModelConfig?.compatibility_profile || 'openai-compatible',
  };
}

function connectionIdentity(config = connectionDraft()) {
  return [config.provider_type, normalizedEndpoint(config.base_url), config.protocol,
    config.deployment, config.compatibility_profile || savedModelConfig?.compatibility_profile || 'openai-compatible'].join('\u0000');
}

function redactedErrorMessage(error, secret = '') {
  let message = String(error?.message || '请求未成功');
  if (secret) message = message.split(secret).join('[已隐藏]');
  return message;
}

function setSelectPreserving(id, value, labels) {
  const select = $(id);
  if (!select || value == null) return;
  const wanted = String(value);
  const options = select.options || select.children || [];
  if (![...options].some((item) => item.value === wanted)) select.append(option(wanted, labels[wanted] || `${wanted}（已保存）`));
  select.value = wanted;
}

function isLocalModelServicePreset(service) {
  return service === 'local-openai' || Object.hasOwn(LOCAL_MODEL_SERVICE_PRESETS, service);
}

function serviceForConfig(config) {
  if (config.provider_type === 'offline-demo') return config.quick_model ? 'offline-demo' : 'unconfigured';
  if (config.provider_type === 'anthropic') return 'anthropic';
  if (config.provider_type === 'google-gemini') return 'google-gemini';
  const endpoint = normalizedEndpoint(config.base_url);
  if (config.provider_type === 'openai-compatible' && config.deployment === 'USER_CONFIGURED_LOCAL') {
    if (isLocalModelServicePreset(config.service_preset)) return config.service_preset;
    return Object.keys(LOCAL_MODEL_SERVICE_PRESETS).find(service => LOCAL_MODEL_SERVICE_PRESETS[service].url === endpoint)
      || 'local-openai';
  }
  return Object.entries(MODEL_PRESETS)
    .find(([service, preset]) => !Object.hasOwn(LOCAL_MODEL_SERVICE_PRESETS, service)
      && normalizedEndpoint(preset.url) === endpoint)?.[0] || 'custom-openai';
}

function renderModelAddress() {
  const service = $('model-service')?.value || 'custom-openai';
  const input = $('model-base-url');
  const summary = $('model-address-summary');
  const edit = $('model-edit-address');
  if (!input || !summary || !edit) return;
  const keyField = $('model-key-field');
  if (keyField) {
    const optional = service === 'local-openai' || Object.hasOwn(LOCAL_MODEL_SERVICE_PRESETS, service)
      || (service === 'custom-openai' && currentServiceDeployment() === 'USER_CONFIGURED_LOCAL');
    keyField.hidden = ['offline-demo', 'unconfigured'].includes(service);
    const disclosure = $('model-key-disclosure');
    if (disclosure && disclosure.hidden === optional) {
      disclosure.hidden = !optional;
      keyField.open = !optional;
    }
  }
  const preset = MODEL_PRESETS[service];
  const isCustom = ['custom-openai', 'local-openai'].includes(service) || Object.hasOwn(LOCAL_MODEL_SERVICE_PRESETS, service);
  const offline = ['offline-demo', 'unconfigured'].includes(service);
  input.hidden = offline || (!isCustom && !addressEditing);
  input.required = !offline;
  edit.hidden = isCustom || offline;
  edit.textContent = addressWasEdited ? '恢复预设地址' : '修改地址';
  summary.hidden = isCustom || addressEditing || offline;
  const label = preset?.label || '离线演示';
  summary.textContent = `${label} · ${input.value || preset?.url || '无需接口地址'}`;
}

function currentServiceDeployment() {
  return connectionDraft().deployment;
}

function updateDeepModelVisibility() {
  const separate = $('model-separate-deep')?.checked === true;
  const field = $('model-deep-field');
  const summary = $('model-advanced-summary');
  if (field) field.hidden = !separate;
  if (summary) summary.textContent = separate ? ' · 已保留单独深度模型' : '';
  if (!separate && $('model-deep-model') && $('model-quick-model')) $('model-deep-model').value = $('model-quick-model').value;
}

function renderBindings(state, error) {
  const modelBinding = $('model-paper-binding');
  if (modelBinding) {
    const config = !error && state?.account_configuration?.status === 'CONFIGURED'
      ? state.account_configuration.configuration : null;
    const model = config?.model_name;
    const provider = config?.model_provider_id;
    const current = model && provider
      ? `严格 Paper 账户已绑定执行模型 ${model}（${provider}）。`
      : state?.account_configuration?.status === 'UNCONFIGURED' && !error
        ? '严格 Paper 账户尚未保存执行模型绑定。'
        : '严格 Paper 账户的执行模型绑定待核对。';
    modelBinding.textContent = current
      + '保存会更新研究连接。若新服务或模型与账户绑定路线不一致，下次启动前需重新装配账户。';
  }
  const el = $('settings-bindings');
  if (!el) return;
  if (error || !state) {
    el.textContent = error ? '无法读取本机配置状态；请刷新后重试。' : '等待状态。';
    return;
  }
  const config = state.account_configuration;
  if (config?.status === 'CONFIGURED') {
    const body = config.configuration;
    el.textContent = `策略 ${body.policy_id} · 数据 ${body.data_binding_id} · 时钟 ${body.clock_binding_id} · 模型 ${body.model_name}@${body.model_provider_id} · 标的 ${body.symbols.join(', ')} · 新股上市期限 ${minimumListingCalendarMonthsText(body)}`;
  } else if (config?.status === 'UNCONFIGURED') {
    el.textContent = '尚未保存同账户运行配置；模型/数据/时钟绑定为空。可在模拟页完成配置。';
  } else if (state.runtime) {
    el.textContent = '运行层已接入；完整配置绑定见应用状态与缺口列表。';
  } else {
    el.textContent = '配置状态未知或未绑定；不会假定已配置。';
  }
}

function appendTeamRouteField(container, roleId, kind, index, field, labelText, value) {
  const fieldNode = document.createElement('div');
  fieldNode.className = 'field';
  const controlId = `team-route-${roleId}-${kind}-${index}-${field}`;
  const label = document.createElement('label');
  label.htmlFor = controlId;
  label.textContent = labelText;
  let control;
  if (field === 'provider_type' || field === 'protocol' || field === 'deployment') {
    control = document.createElement('select');
    control.className = 'select';
    const values = field === 'provider_type'
      ? TEAM_PROVIDER_TYPES
      : field === 'protocol' ? TEAM_PROTOCOLS
        : [['USER_CONFIGURED_LOCAL', '本地／局域网'], ['USER_CONFIGURED_REMOTE', '云端 HTTPS']];
    for (const [optionValue, text] of values) control.append(option(optionValue, text));
    if (value && !values.some(([optionValue]) => optionValue === String(value))) {
      control.append(option(String(value), `${value}（当前不支持）`));
    }
  } else {
    control = document.createElement('input');
    control.className = 'input';
    control.type = field === 'base_url' ? 'url'
      : ['capacity_context_tokens', 'manual_price_per_million_usd'].includes(field) ? 'number' : 'text';
    if (field === 'capacity_context_tokens') {
      control.min = '1';
      control.max = '10000000000';
      control.step = '1';
      control.placeholder = '手填估算值；未知时留空';
    } else if (field === 'manual_price_per_million_usd') {
      control.min = '0';
      control.max = '1000000';
      control.step = '0.000001';
      control.placeholder = '留空表示价格未知';
    } else if (field === 'base_url') {
      control.maxLength = 2048;
      control.placeholder = '请填写服务实际提供的 HTTP(S) 地址';
    } else if (field === 'credential_ref') {
      control.maxLength = 512;
      control.autocomplete = 'off';
      control.spellcheck = false;
      control.placeholder = '例如 AQN_MODEL_API_KEY；只填引用，不填 Key';
    } else {
      control.maxLength = 512;
      control.placeholder = field === 'model_id' ? '服务端确切模型 ID' : '';
    }
  }
  control.id = controlId;
  control.value = value == null ? '' : String(value);
  control.dataset.teamModelField = field;
  control.dataset.teamModelRole = roleId;
  control.dataset.teamModelRouteKind = kind;
  control.dataset.teamModelRouteIndex = String(index);
  fieldNode.append(label, control);
  container.append(fieldNode);
  return control;
}

function appendTeamFallback(roleContainer, roleId, index, route, total) {
  const card = document.createElement('div');
  card.className = 'card team-model-fallback';
  card.dataset.teamModelFallback = roleId;
  const header = document.createElement('div');
  header.className = 'card-header';
  const title = document.createElement('strong');
  title.textContent = `备用 ${index + 1}（按此顺序尝试）`;
  const actions = document.createElement('div');
  actions.className = 'button-row';
  for (const [action, text, disabled] of [
    ['up', '上移', index === 0], ['down', '下移', index + 1 >= total], ['remove', '删除', false],
  ]) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'btn btn-ghost';
    button.textContent = text;
    button.disabled = disabled;
    button.dataset.teamModelAction = action;
    button.dataset.teamModelRole = roleId;
    button.dataset.teamModelRouteIndex = String(index);
    actions.append(button);
  }
  header.append(title, actions);
  const fields = document.createElement('div');
  fields.className = 'grid-2';
  const capacityMatchesModel = route?.capacity_context_source === 'UNKNOWN'
    || !route?.capacity_context_model_id
    || route.capacity_context_model_id === route?.model_id;
  TEAM_ROUTE_FIELDS.forEach(([field, label]) => {
    appendTeamRouteField(fields, roleId, 'fallback', index, field, label,
      field === 'capacity_context_tokens' && !capacityMatchesModel
        ? '' : route?.[field] ?? (field === 'provider_type' ? 'openai-compatible' : ''));
  });
  card.append(header, fields);
  roleContainer.append(card);
}

function teamModelRoleStatusText(config, roleId, role) {
  const routeSource = role?.override == null ? '继承本账户默认设置' : '使用本角色单独设置';
  if (modelDraftDirty || teamModelDraftDirty) {
    return `配置来源：${routeSource}；当前更改尚未保存，实际调用能力未核验。保存不会启动研究。`;
  }
  if (config?.team_model_config_error) {
    return '配置状态未知；实际调用能力未核验。请刷新设置后再确认。';
  }
  const statuses = config?.team_model_status;
  if (!Array.isArray(statuses)) {
    return '配置状态未知；实际调用能力未核验。刷新设置前请按不可用处理。';
  }
  const matches = statuses.filter((item) => item && typeof item === 'object'
    && !Array.isArray(item) && item.role_id === roleId);
  if (matches.length !== 1) {
    return '配置状态未知；实际调用能力未核验。刷新设置前请按不可用处理。';
  }
  const item = matches[0];
  const configuration = item.configuration === 'CONFIGURED' ? '已配置'
    : item.configuration === 'NOT_READY' ? '需要检查' : '未知';
  const readiness = item.readiness === 'NOT_READY' ? '尚未核验'
    : '状态未知（按不可用处理）';
  const reason = item.reason === 'MODEL_PROVIDER_NOT_ENABLED'
    ? '请检查并启用本账户默认模型服务。'
    : item.reason === 'CALL_CAPABILITY_NOT_QUALIFIED'
      ? '角色调用能力尚未核验；保存路由不会启动研究。'
      : item.reason === 'TEAM_MODEL_ROUTE_NOT_READY'
        ? '请补全本角色的模型设置后再保存。'
        : '状态原因未确认；请刷新设置后再确认。';
  return `配置来源：${routeSource}；路由字段：${configuration}；实际调用能力：${readiness}。下一步：${reason}`;
}

function teamCapacityDiagnosticText(config, roleId, role) {
  if (modelDraftDirty || teamModelDraftDirty) {
    return '容量资料对应已保存配置；当前草稿尚未保存，请保存后查看。完整研究资格尚未核验。';
  }
  const report = config?.capacity_diagnostics;
  if (config?.team_model_config_error || report?.schema !== 'AQN-TEAM-CAPACITY-DIAGNOSTICS/1'
      || report.scope !== 'CONFIGURATION_ONLY' || report.runtime_qualification !== 'NOT_CHECKED'
      || !Array.isArray(report.rows)) {
    return '容量资料尚未核验；请刷新设置后查看。本页连接检查或手填上限不能授予完整研究资格。';
  }
  const rows = report.rows.filter((row) => row && row.role_id === roleId);
  const expectedCount = 1 + (Array.isArray(role?.fallbacks) ? role.fallbacks.length : 0);
  if (rows.length !== expectedCount || rows.some((row, index) => row.route_index !== index
      || row.route_kind !== (index === 0 ? 'PRIMARY' : 'FALLBACK')
      || row.full_team_readiness !== 'NOT_ESTABLISHED'
      || !Array.isArray(row.missing_evidence) || !Array.isArray(row.next_actions))) {
    return '容量资料与本角色路由不一致；请刷新设置后查看，完整研究资格尚未核验。';
  }
  const metadataLabels = {
    UNKNOWN: '来源未知', MANUAL_DECLARED: '本人声明（未核验）',
    PROVIDER_REPORTED: '服务返回的上限（未核验计数器）',
    OFFICIAL_LIMITS_RECORDED: '已记录官方上限（未核验计数器）',
    INVALID_CONFIGURATION: '配置无法读取',
  };
  const missingLabels = {
    VALID_SAVED_ROLE_CONFIGURATION: '有效的已保存角色配置',
    MODEL_CONTEXT_LIMIT_SOURCE: '对应模型的上下文上限来源',
    AUDITED_TOKENIZER_TEMPLATE: '经审核的分词器与消息模板材料',
    EXACT_WIRE_TOKEN_COUNTER: '实际请求的可靠 Token 计数依据',
    CURRENT_ACCOUNT_ROUTE_OWNER_ISSUANCE: '当前账户及路由的运行资格',
  };
  const actionLabels = {
    REVIEW_ROLE_CONFIGURATION: '在本角色配置区检查模型设置并保存',
    REVIEW_ROLE_CAPACITY_SOURCE: '在本角色配置区核对模型及容量来源',
    CAPACITY_EVIDENCE_REVIEW_REQUIRED: '需要补齐并审核计数依据，手填上限不能替代',
    OWNER_QUALIFICATION_REQUIRED: '材料审核与运行接入完成后，再核验当前账户资格',
  };
  return rows.map((row) => {
    const name = row.route_index === 0 ? '主路由' : `备用 ${row.route_index}`;
    const source = metadataLabels[row.metadata_status] || '来源未知';
    const limit = Number.isSafeInteger(row.context_tokens) && row.context_tokens > 0
      ? String(row.context_tokens) : '未知';
    const counter = row.counter_status === 'NOT_QUALIFIED' ? '缺少已核验计数器' : '计数器尚未核验';
    const missing = row.missing_evidence.map((code) => missingLabels[code] || '未识别的证据缺口').join('、');
    const actions = row.next_actions.map((code) => actionLabels[code] || '刷新设置确认缺口').join('；');
    return `${name}：${source}，上下文上限 ${limit}；${counter}。缺少：${missing || '尚未确认'}。下一步：${actions || '刷新设置确认'}。`;
  }).join('\n') + '\n以上仅为配置资料，完整研究资格尚未核验；有限分析也须满足原数据与模型权限。';
}

function updateTeamModelDraftReadiness() {
  if (!modelDraftDirty && !teamModelDraftDirty) return;
  const list = $('team-model-role-list');
  for (const [roleId] of TEAM_MODEL_ROLES) {
    const readiness = list?.querySelector(`[data-team-model-readiness="${roleId}"]`);
    if (readiness) {
      readiness.textContent = '当前更改尚未保存；实际调用能力未核验。保存不会启动研究。';
    }
    const capacity = list?.querySelector(`[data-team-capacity-diagnostics="${roleId}"]`);
    if (capacity) capacity.textContent = '容量资料对应已保存配置；当前草稿尚未保存，请保存后查看。完整研究资格尚未核验。';
  }
  const status = $('team-model-config-status');
  if (status) status.textContent = '角色配置有未保存更改；保存不会检查实际调用能力或启动研究。';
}

function renderTeamModelConfig(config, { force = false } = {}) {
  if (teamModelDraftDirty && !force) return;
  const list = $('team-model-role-list');
  if (!list) return;
  const rawConfig = config?.team_model_config;
  const usable = rawConfig && rawConfig.schema === TEAM_MODEL_CONFIG_SCHEMA
    && Array.isArray(rawConfig.roles) && rawConfig.roles.length === TEAM_MODEL_ROLES.length;
  teamModelConfigDraft = clonePlainObject(usable ? rawConfig : defaultTeamModelConfig(), defaultTeamModelConfig);
  const fallbackPolicy = teamModelConfigDraft?.fallback_policy || {
    mode: 'AUTO', allowed_models: [], max_price_per_million_usd: null,
  };
  if ($('model-fallback-mode')) $('model-fallback-mode').value = fallbackPolicy.mode || 'AUTO';
  if ($('model-fallback-price-cap')) $('model-fallback-price-cap').value =
    fallbackPolicy.max_price_per_million_usd == null ? '' : String(fallbackPolicy.max_price_per_million_usd);
  if ($('model-fallback-allowlist')) $('model-fallback-allowlist').value =
    Array.isArray(fallbackPolicy.allowed_models) ? fallbackPolicy.allowed_models.join('\n') : '';
  teamModelConfigError = config?.team_model_config_error ? 'CONFIG_READ_FAILED' : '';
  list.replaceChildren();
  const defaults = globalDefaultTeamRoute();
  for (const [roleId, roleLabel] of TEAM_MODEL_ROLES) {
    const role = teamModelConfigDraft.roles.find((item) => item?.role_id === roleId)
      || { role_id: roleId, override: null, fallbacks: [] };
    const details = document.createElement('details');
    details.className = 'advanced-config team-model-role';
    details.dataset.teamModelRoleCard = roleId;
    const summary = document.createElement('summary');
    summary.textContent = roleLabel;
    const body = document.createElement('div');
    body.className = 'stack-3';
    body.style.marginTop = 'var(--space-3)';
    const readiness = document.createElement('p');
    readiness.className = 'field-hint';
    readiness.dataset.teamModelReadiness = roleId;
    readiness.textContent = teamModelRoleStatusText(config, roleId, role);
    const capacity = document.createElement('p');
    capacity.className = 'field-hint';
    capacity.style.whiteSpace = 'pre-line';
    capacity.dataset.teamCapacityDiagnostics = roleId;
    capacity.textContent = teamCapacityDiagnosticText(config, roleId, role);
    const overrideLabel = document.createElement('label');
    overrideLabel.className = 'check';
    const overrideCheck = document.createElement('input');
    overrideCheck.type = 'checkbox';
    overrideCheck.checked = role.override != null;
    overrideCheck.dataset.teamModelOverride = roleId;
    overrideLabel.append(overrideCheck, document.createTextNode('覆盖本账户默认模型配置'));
    const primaryFields = document.createElement('fieldset');
    primaryFields.className = 'grid-2';
    primaryFields.disabled = role.override == null;
    primaryFields.style.border = '0';
    primaryFields.style.padding = '0';
    const effectivePrimary = { ...defaults, ...(role.override || {}) };
    if (effectivePrimary.capacity_context_source !== 'UNKNOWN'
        && effectivePrimary.capacity_context_model_id
        && effectivePrimary.capacity_context_model_id !== effectivePrimary.model_id) {
      effectivePrimary.capacity_context_tokens = null;
    }
    TEAM_ROUTE_FIELDS.forEach(([field, label]) => {
      appendTeamRouteField(primaryFields, roleId, 'primary', 0, field, label, effectivePrimary[field]);
    });
    const fallbackHeader = document.createElement('div');
    fallbackHeader.className = 'card-header';
    const fallbackTitle = document.createElement('strong');
    fallbackTitle.textContent = '批准的同角色备用顺序';
    const addFallback = document.createElement('button');
    addFallback.type = 'button';
    addFallback.className = 'btn btn-ghost';
    addFallback.textContent = '添加备用';
    addFallback.dataset.teamModelAction = 'add';
    addFallback.dataset.teamModelRole = roleId;
    fallbackHeader.append(fallbackTitle, addFallback);
    const fallbackList = document.createElement('div');
    fallbackList.className = 'stack-2';
    const fallbacks = Array.isArray(role.fallbacks) ? role.fallbacks : [];
    if (!fallbacks.length) {
      const empty = document.createElement('p');
      empty.className = 'field-hint';
      empty.textContent = '未配置备用；主路由失败时该角色会失败并阻断本轮新交易。';
      fallbackList.append(empty);
    } else {
      fallbacks.forEach((route, index) => appendTeamFallback(fallbackList, roleId, index, route, fallbacks.length));
    }
    body.append(readiness, capacity, overrideLabel, primaryFields, fallbackHeader, fallbackList);
    details.append(summary, body);
    list.append(details);
  }
  const status = $('team-model-config-status');
  if (status) {
    if (teamModelConfigError) {
      status.textContent = '角色设置暂时无法读取；实际调用能力未核验。请刷新页面后再检查。';
    } else if (teamModelDraftDirty) {
      status.textContent = '角色配置有未保存更改；保存不会检查实际调用能力或启动研究。';
    } else {
      const saved = config?.team_model_config_saved === true;
      status.textContent = `角色路由${saved ? '已保存' : '沿用本账户默认'}；上方逐角色显示配置状态。默认模型连接检查不等于角色调用能力核验。`;
    }
  }
}

function markTeamModelDraftDirty() {
  teamModelDraftDirty = true;
  modelDraftDirty = true;
  modelDraftRevision += 1;
  updateTeamModelDraftReadiness();
  invalidateModelChecks('模型配置有未保存更改；保存后再检查已保存的默认模型。');
  updateModelActionControls();
}

function readTeamModelConfigFromForm() {
  const list = $('team-model-role-list');
  const defaults = globalDefaultTeamRoute();
  const roles = TEAM_MODEL_ROLES.map(([roleId]) => {
    const card = list?.querySelector(`[data-team-model-role-card="${roleId}"]`);
    const overrideEnabled = card?.querySelector(`[data-team-model-override="${roleId}"]`)?.checked === true;
    const routeFields = (kind, index) => Object.fromEntries(TEAM_ROUTE_FIELDS.map(([field]) => {
      const control = card?.querySelector(`[data-team-model-role="${roleId}"][data-team-model-route-kind="${kind}"][data-team-model-route-index="${index}"][data-team-model-field="${field}"]`);
      return [field, String(control?.value || '').trim()];
    }));
    const saveRouteCapacity = (route, boundModelId) => {
      const value = route.capacity_context_tokens;
      delete route.capacity_context_tokens;
      const capacity = {};
      if (value) {
        const contextTokens = Number(value);
        if (Number.isSafeInteger(contextTokens) && contextTokens >= 1) {
          Object.assign(capacity, {
            capacity_context_tokens: contextTokens,
            capacity_context_source: 'MANUAL_DECLARED',
            capacity_context_source_ref: 'USER_SETTINGS',
            capacity_context_observed_at: new Date().toISOString(),
            capacity_context_model_id: String(boundModelId || route.model_id || '').trim() || null,
          });
        }
      }
      const priceValue = route.manual_price_per_million_usd;
      delete route.manual_price_per_million_usd;
      if (priceValue !== '') {
        const price = Number(priceValue);
        if (Number.isFinite(price) && price >= 0 && price <= 1000000) {
          route.manual_price_per_million_usd = price;
        } else {
          route.manual_price_per_million_usd = priceValue;
        }
      }
      return { ...route, ...capacity };
    };
    const desiredPrimary = routeFields('primary', 0);
    let override = null;
    if (overrideEnabled) {
      const partial = {};
      TEAM_ROUTE_FIELDS.forEach(([field]) => {
        const value = desiredPrimary[field];
        if (field === 'manual_price_per_million_usd' && value !== '') partial[field] = value;
        else if (value && value !== String(defaults[field] || '')) partial[field] = value;
      });
      if (Object.keys(partial).length) override = saveRouteCapacity(partial, desiredPrimary.model_id);
    }
    const fallbackCards = [...(card?.querySelectorAll(`[data-team-model-fallback="${roleId}"]`) || [])];
    const fallbacks = fallbackCards.map((_fallback, index) => {
      const route = routeFields('fallback', index);
      return saveRouteCapacity(route, route.model_id);
    });
    return { role_id: roleId, override, fallbacks };
  });
  const result = { schema: TEAM_MODEL_CONFIG_SCHEMA, roles };
  if (teamFallbackPolicyDirty || Object.hasOwn(teamModelConfigDraft || {}, 'fallback_policy')) {
    const cap = String($('model-fallback-price-cap')?.value || '').trim();
    result.fallback_policy = {
      mode: $('model-fallback-mode')?.value === 'RESTRICTED' ? 'RESTRICTED' : 'AUTO',
      allowed_models: String($('model-fallback-allowlist')?.value || '')
        .split(/[\r\n]+/).map((item) => item.trim()).filter(Boolean),
      max_price_per_million_usd: cap === '' ? null : Number(cap),
    };
  }
  return result;
}

function teamModelConfigFromBackendError(error) {
  const message = String(error?.message || '');
  return /MODEL_SETTINGS_REQUEST_INVALID|TEAM_MODEL_CONFIG|MODEL_SETTINGS_API_UNSUPPORTED/i.test(message);
}

function fillModel(config, force = false) {
  if (modelDraftDirty && !force) return;
  if (!config) return;
  const fingerprint = modelConfigFingerprint(config);
  if (!force && fingerprint && fingerprint === filledModelFingerprint) {
    savedModelConfig = { ...config };
    renderTeamModelConfig(config);
    return;
  }
  invalidateModelChecks();
  savedModelConfig = { ...config };
  modelReasoningDrafts.clear();
  const values = {
    'model-service': serviceForConfig(config),
    'model-display-name': config.display_name || '', 'model-deep-model': config.deep_model || '',
    'model-quick-model': config.quick_model || '', 'model-base-url': config.base_url || '',
    'model-api-key-ref': config.api_key_ref || 'AQN_MODEL_API_KEY',
    'model-timeout': config.timeout ?? 30, 'model-retries': config.max_retries ?? 0,
    'model-output': config.max_output_tokens ?? 512,
  };
  for (const [id, value] of Object.entries(values)) { const el = $(id); if (el) el.value = value; }
  setSelectPreserving('model-protocol', config.protocol || 'openai-chat-completions', MODEL_PROTOCOL_LABELS);
  setSelectPreserving('model-deployment', config.deployment || 'USER_CONFIGURED_LOCAL', MODEL_DEPLOYMENT_LABELS);
  $('model-enabled').checked = config.enabled === true;
  modelInputBytes = Number.isSafeInteger(config.max_input_bytes) && config.max_input_bytes > 0 ? config.max_input_bytes : 64000;
  $('model-input-bytes').value = String(modelInputBytes);
  $('model-context-tokens').value = Number.isSafeInteger(config.capacity_context_tokens)
    && config.capacity_context_tokens > 0 ? String(config.capacity_context_tokens) : '';
  modelCapacitySource = ['MANUAL_DECLARED', 'PROVIDER_REPORTED'].includes(config.capacity_context_source)
    ? config.capacity_context_source : 'UNKNOWN';
  modelCapacitySourceRef = config.capacity_context_source_ref || null;
  modelCapacityObservedAt = config.capacity_context_observed_at || null;
  modelCapacityModelId = config.capacity_context_model_id || null;
  if (modelCapacitySource !== 'UNKNOWN' && modelCapacityModelId !== String(config.quick_model || '')) {
    resetModelCapacity();
  }
  $('model-api-key').value = '';
  modelDeploymentTouched = false;
  const separate = Boolean(config.deep_model && config.quick_model && config.deep_model !== config.quick_model);
  $('model-separate-deep').checked = separate;
  addressEditing = false;
  addressWasEdited = false;
  lastDraftIdentity = connectionIdentity();
  renderModelAddress();
  updateDeepModelVisibility();
  invalidateModelDirectory('配置已读取；正在自动探测模型上下文。');
  updateModelContext();
  filledModelFingerprint = fingerprint;
  if (canAutomaticallyDiscover()) scheduleModelDirectory();
  else void fetchModelDirectory({ manual: false });
  renderTeamModelConfig(config, { force });
}

function modelPayload() {
  const connection = connectionDraft();
  const separate = $('model-separate-deep').checked === true;
  const quickModel = $('model-quick-model').value.trim();
  const deepModel = separate ? ($('model-deep-model').value.trim() || quickModel) : quickModel;
  setSelectPreserving('model-deployment', connection.deployment, MODEL_DEPLOYMENT_LABELS);
  const payload = {
    provider_type: connection.provider_type, display_name: $('model-display-name').value.trim(),
    deep_model: deepModel, quick_model: quickModel,
    base_url: connection.base_url, protocol: connection.protocol,
    compatibility_profile: connection.compatibility_profile,
    deployment: connection.deployment, api_key_ref: $('model-api-key-ref').value.trim(),
    reasoning_effort: selectedModelReasoning() || null, timeout: Number($('model-timeout').value),
    max_retries: Number($('model-retries').value), max_output_tokens: Number($('model-output').value),
    max_input_bytes: modelInputBytes,
    capacity_context_tokens: modelCapacitySource === 'UNKNOWN'
      ? null : Number($('model-context-tokens').value),
    capacity_context_source: modelCapacitySource,
    capacity_context_source_ref: modelCapacitySource === 'UNKNOWN' ? null : modelCapacitySourceRef,
    capacity_context_observed_at: modelCapacitySource === 'UNKNOWN' ? null : modelCapacityObservedAt,
    capacity_context_model_id: modelCapacitySource === 'UNKNOWN' ? null : modelCapacityModelId,
    enabled: $('model-enabled').checked, api_key: $('model-api-key').value,
  };
  if (Object.hasOwn(savedModelConfig || {}, 'service_preset')) {
    const preset = $('model-service').value;
    payload.service_preset = connection.provider_type === 'openai-compatible'
      && connection.deployment === 'USER_CONFIGURED_LOCAL' && isLocalModelServicePreset(preset)
      ? preset : null;
  }
  if (teamModelDraftDirty || savedModelConfig?.team_model_config_saved === true) {
    payload.team_model_config = readTeamModelConfigFromForm();
  }
  return payload;
}

function validModelSnapshot(config) {
  return !!config && typeof config === 'object' && !Array.isArray(config)
    && ['provider_type', 'quick_model', 'deep_model', 'base_url', 'protocol', 'deployment', 'api_key_ref']
      .every((key) => typeof config[key] === 'string')
    && typeof config.enabled === 'boolean' && typeof config.api_key_set === 'boolean';
}

function settingsAccountIdentity(state) {
  return JSON.stringify([
    state.account_setup?.account?.account_id ?? state.runtime?.ledger?.account_id
      ?? state.profile_restore?.account_id ?? null,
  ]);
}

function invalidateModelChecks(message = '') {
  modelConnectionRequest += 1;
  modelInferenceRequest += 1;
  for (const id of ['model-connection-status', 'model-inference-status']) {
    if ($(id)) $(id).textContent = message;
  }
}

function updateModelActionControls() {
  const unavailable = !validModelSnapshot(savedModelConfig);
  if ($('model-form')) $('model-form').inert = unavailable;
  if ($('model-config-loading')) $('model-config-loading').hidden = !unavailable;
  if ($('save-model')) $('save-model').disabled = modelSaveInFlight || unavailable;
  if ($('reload-model')) $('reload-model').disabled = modelSaveInFlight;
  for (const id of ['test-model', 'infer-model']) {
    if ($(id)) $(id).disabled = modelSaveInFlight || unavailable || modelDraftDirty;
  }
}

function syncModelAccountContext(state) {
  if (!state) return; // A failed same-account read must not erase its draft.
  const identity = settingsAccountIdentity(state);
  if (identity === modelAccountContext) return;
  modelAccountContext = identity;
  namedModelRequest += 1;
  namedModelLoaded = false;
  namedModelServices = [];
  if ($('named-model-service')) {
    $('named-model-service').replaceChildren(option('', '新建连接'));
    renderNamedModelService('');
    $('save-named-model').disabled = true;
    $('named-model-form').inert = true;
    if ($('named-model-services').open) void loadNamedModelServices();
  }
  modelAccountGeneration += 1;
  modelSaveRequest += 1;
  modelDraftRevision += 1;
  modelSaveInFlight = false;
  modelDraftDirty = false;
  teamModelDraftDirty = false;
  teamFallbackPolicyDirty = false;
  teamModelConfigDraft = null;
  teamModelConfigError = '';
  savedModelConfig = null;
  modelReasoningDrafts.clear();
  filledModelFingerprint = '';
  lastDraftIdentity = '';
  invalidateModelChecks();
  invalidateModelDirectory('账户已切换；正在读取此账户的模型配置。');
  for (const id of ['model-service', 'model-display-name', 'model-deep-model', 'model-quick-model',
    'model-base-url', 'model-api-key-ref', 'model-api-key', 'model-reasoning', 'model-reasoning-mode', 'model-timeout',
    'model-retries', 'model-output', 'model-input-bytes', 'model-context-tokens',
    'model-protocol', 'model-deployment']) {
    if ($(id)) $(id).value = '';
  }
  for (const id of ['model-enabled', 'model-separate-deep']) {
    if ($(id)) $(id).checked = false;
  }
  resetModelCapacity();
  renderTeamModelConfig({team_model_config: defaultTeamModelConfig()}, {force: true});
  if ($('model-save-status')) $('model-save-status').textContent = validModelSnapshot(state.model_settings)
    ? '' : '此账户的模型配置尚未读取，确认后才能保存或检查。';
  updateModelActionControls();
}

function confirmedModelSave(response) {
  const config = response?.config;
  if (response?.status !== 'SAVED' || !validModelSnapshot(config)) {
    throw new Error('MODEL_SETTINGS_SAVE_UNCONFIRMED');
  }
  return config;
}

// Saving a connection does not rebind the account: the Paper configuration
// keeps the model route it was assembled with, and start() rejects a mismatch
// with PAPER_MODEL_ROUTE_NOT_READY. Ask the backend right after a save so the
// user learns that here instead of at the next start.
async function reportModelAccountBinding(isCurrent) {
  let binding;
  try {
    binding = await fetchModelAccountBinding(newCommandKey());
  } catch {
    return; // A read-only verdict must never invalidate a confirmed save.
  }
  if (!isCurrent() || !binding || binding.schema !== 'AQN-MODEL-ACCOUNT-BINDING/1') return;
  if (binding.matches === true && binding.auto_run_eligible === true) return;
  const reasons = Array.isArray(binding.reason_codes) ? binding.reason_codes : [];
  const detail = binding.matches === false
    ? `已保存的连接与账户装配时的模型路线不一致（账户 ${binding.account_model || '未记录'}，连接 ${binding.connection_model || '未填写'}）；下次启动会被拒绝，需要重新装配账户。`
    : binding.matches === null
      ? '当前没有已配置的账户；这条连接会在账户装配时被固定下来。'
      : '';
  const status = $('model-save-status');
  if (!status) return;
  status.textContent = [status.textContent, detail, reasons.length ? `自动模拟资格：未通过（${reasons.join('、')}）。` : '']
    .filter(Boolean).join(' ');
}

$('model-form')?.addEventListener('submit', async (event) => {
  event.preventDefault();
  if (modelSaveInFlight) return;
  if (!validModelSnapshot(savedModelConfig)) {
    $('model-save-status').textContent = '此账户的模型配置尚未读取，请先重新读取后再保存。';
    return;
  }
  let payload;
  try {
    payload = modelPayload();
  } catch {
    $('model-save-status').textContent = '请检查模型及角色设置后重试；当前表单草稿仍保留。';
    return;
  }
  if (savedModelConfig?.api_key_set && connectionIdentity(payload) !== connectionIdentity(savedModelConfig) && !payload.api_key) {
    $('model-save-status').textContent = '目标服务已更改；请重新填写 API Key 后再保存。原配置和密钥仍保持不变。';
    return;
  }
  const revision = modelDraftRevision;
  const generation = modelAccountGeneration;
  const request = ++modelSaveRequest;
  const isCurrent = () => generation === modelAccountGeneration && request === modelSaveRequest;
  invalidateModelDirectory('保存配置不会请求模型目录。');
  const button = $('save-model'); button.disabled = true;
  if ($('reload-model')) $('reload-model').disabled = true;
  modelSaveInFlight = true;
  modelDraftDirty = true;
  updateModelActionControls();
  let saveConfirmed = false;
  try {
    const response = await saveModelSettings(payload, newCommandKey());
    if (!isCurrent()) return;
    const result = confirmedModelSave(response);
    if (Object.hasOwn(payload, 'service_preset') && result.service_preset !== payload.service_preset) {
      throw new Error('MODEL_SETTINGS_SAVE_UNCONFIRMED');
    }
    saveConfirmed = true;
    announceModelCapabilitiesChanged();
    savedModelConfig = { ...result };
    if (revision === modelDraftRevision) {
      modelDraftDirty = false;
      teamModelDraftDirty = false;
      teamFallbackPolicyDirty = false;
      fillModel(result, true);
      $('model-save-status').textContent = `当前账户模型设置已保存；默认模型 ${result.quick_model || payload.quick_model}。凭据状态：${result.api_key_set ? '已保护' : '未配置'}。保存不会启动研究或核验五个角色。`;
      void reportModelAccountBinding(isCurrent);
    } else {
      $('model-save-status').textContent = '当前账户模型设置已保存；保存期间的新修改仍保留在表单中。';
    }
  } catch (err) {
    if (!isCurrent()) return;
    const rejected = Number.isInteger(err?.status) && err.status >= 400
      && err.status < 500 && err.status !== 408;
    $('model-save-status').textContent = teamModelDraftDirty && teamModelConfigFromBackendError(err)
      ? '角色路由保存未完成：当前设置服务不接受角色配置字段，已保存配置保持不变。'
      : rejected
        ? '服务未接受设置；请检查输入并重试。当前表单草稿仍保留。'
        : '保存结果未确认；请刷新账户状态后核对已保存配置，再决定是否重试。当前表单草稿仍保留。';
  }
  finally {
    if (isCurrent()) {
      modelSaveInFlight = false;
      updateModelActionControls();
      if (saveConfirmed) void window.aqnRefreshWorkbench?.({afterMutation: true});
    }
  }
});

$('reload-model')?.addEventListener('click', async () => {
  if (modelSaveInFlight) return;
  const revision = modelDraftRevision;
  const generation = modelAccountGeneration;
  const request = ++modelSaveRequest;
  const isCurrent = () => generation === modelAccountGeneration && request === modelSaveRequest;
  modelSaveInFlight = true;
  $('reload-model').disabled = true;
  $('save-model').disabled = true;
  $('model-save-status').textContent = '正在重新读取已保存的模型配置…';
  try {
    const state = await window.aqnRefreshWorkbench?.({afterMutation: true});
    if (!isCurrent()) return;
    if (!state || settingsAccountIdentity(state) !== modelAccountContext) throw new Error('MODEL_ACCOUNT_CHANGED');
    if (!validModelSnapshot(state?.model_settings)) throw new Error('MODEL_SETTINGS_SNAPSHOT_INVALID');
    savedModelConfig = {...state.model_settings};
    if (revision !== modelDraftRevision) {
      $('model-save-status').textContent = '已读取保存状态；读取期间的新修改仍保留，请完成编辑或再次读取。';
      return;
    }
    modelDraftDirty = false;
    teamModelDraftDirty = false;
    teamFallbackPolicyDirty = false;
    fillModel(state.model_settings, true);
    $('model-save-status').textContent = '已重新读取服务器保存的配置；表单已更新，未提交新的保存。';
  } catch {
    if (!isCurrent()) return;
    $('model-save-status').textContent = '已保存配置读取失败；当前草稿仍保留，请稍后重试。';
  } finally {
    if (isCurrent()) {
      modelSaveInFlight = false;
      updateModelActionControls();
    }
  }
});
const MODEL_CONNECTION_LABELS = {
  CONNECTED: '服务已连接',
  CONNECTED_NO_MODEL_DIRECTORY: '服务已连接，但没有可用模型目录',
  AUTH_FAILED: '身份验证未通过',
  MODEL_NOT_FOUND: '未确认所选模型可用',
  TIMEOUT: '等待服务响应超时',
  UNREACHABLE: '无法连接模型服务',
  REDIRECT_REJECTED: '服务地址安全检查未通过',
  OFFLINE_DEMO_PROVIDER: '当前为离线演示，未连接真实模型',
};
function modelConnectionTarget(config) {
  try {
    const url = new URL(config?.base_url);
    if (url.protocol === 'http:' || url.protocol === 'https:') {
      return `${url.hostname}:${url.port || (url.protocol === 'https:' ? '443' : '80')}`;
    }
  } catch {
    // A missing or invalid address should not replace the connection status.
  }
  return '';
}
function defaultModelConnectionMessage(result, config) {
  const status = typeof result?.status === 'string' ? result.status : '';
  const label = Object.prototype.hasOwnProperty.call(MODEL_CONNECTION_LABELS, status)
    ? MODEL_CONNECTION_LABELS[status] : '连接状态未知';
  let guidance = '';
  if (status === 'UNREACHABLE' || status === 'TIMEOUT') {
    const target = modelConnectionTarget(config);
    const address = target ? `目标 ${target}。` : '';
    const check = config?.deployment === 'USER_CONFIGURED_LOCAL'
      ? '请确认本机模型服务已启动并监听所填端口'
      : '请检查网络和服务地址';
    guidance = `${address}${check}，再点击「连接测试」。`;
  }
  return `本账户默认模型连接检查：${label}。${guidance}此检查不验证五个角色的调用能力或Paper运行资格。`;
}
function defaultModelInferenceMessage(result) {
  if (result?.status === 'INFERENCE_COMPLETED') {
    return '本账户默认模型单次推理已返回；这不代表五个角色均可调用，也不代表Paper运行已就绪。';
  }
  if (result?.status === 'OFFLINE_DEMO_PROVIDER') {
    return '当前是离线演示，未执行真实模型推理；五个角色调用能力仍未核验。';
  }
  return '本账户默认模型推理结果未知或未完成；五个角色调用能力仍未核验。';
}
$('test-model')?.addEventListener('click', async () => {
  if (modelSaveInFlight || !validModelSnapshot(savedModelConfig) || modelDraftDirty) {
    $('model-connection-status').textContent = '请先读取并保存本账户模型配置，再检查已保存的默认模型。';
    return;
  }
  const generation = modelAccountGeneration;
  const revision = modelDraftRevision;
  const config = savedModelConfig;
  const request = ++modelConnectionRequest;
  const isCurrent = () => generation === modelAccountGeneration && revision === modelDraftRevision
    && request === modelConnectionRequest;
  $('model-connection-status').textContent = '正在检查本账户默认模型连接…';
  try {
    const model = $('model-quick-model').value.trim();
    const result = await testModelSettings(model, newCommandKey());
    announceModelCapabilitiesChanged();
    if (!isCurrent()) return;
    $('model-connection-status').textContent = defaultModelConnectionMessage(result, config);
    try {
      const capability = await readSettingModelCapability('default', model, result);
      if (!isCurrent() || !capability) return;
      const index = modelDetails.findIndex(item => modelIdOf(item) === model);
      const detail = { ...(index < 0 ? {} : modelDetails[index]), id: model,
        reasoning_effort_status: capability.reasoning_effort_status ?? 'UNKNOWN',
        supported_reasoning_efforts: capability.supported_reasoning_efforts ?? capability.reasoning_levels };
      for (const field of ['context_window', 'context_source', 'input_token_limit', 'loaded_context_tokens',
        'reasoning_control', 'reasoning_effort_source']) {
        if (Object.hasOwn(capability, field)) detail[field] = capability[field];
        else delete detail[field];
      }
      if (index < 0) modelDetails.push(detail);
      else modelDetails[index] = detail;
      updateModelContext();
    } catch {
      // Keep the connection result visible if reading capabilities fails.
    }
  } catch (error) {
    if (!isCurrent()) return;
    const status = error?.code;
    $('model-connection-status').textContent = Object.prototype.hasOwnProperty.call(MODEL_CONNECTION_LABELS, status)
      ? defaultModelConnectionMessage({ status }, config)
      : '本账户模型连接检查未完成；请检查本账户模型设置。五个角色调用能力仍未核验。';
  }
});
$('infer-model')?.addEventListener('click', async () => {
  if (modelSaveInFlight || !validModelSnapshot(savedModelConfig) || modelDraftDirty) {
    $('model-inference-status').textContent = '请先读取并保存本账户模型配置，再检查已保存的默认模型。';
    return;
  }
  const generation = modelAccountGeneration;
  const revision = modelDraftRevision;
  const request = ++modelInferenceRequest;
  const isCurrent = () => generation === modelAccountGeneration && revision === modelDraftRevision
    && request === modelInferenceRequest;
  $('model-inference-status').textContent = '正在检查本账户默认模型的单次推理…';
  try {
    const result = await inferenceTestModel(newCommandKey(), $('model-quick-model').value.trim());
    if (!isCurrent()) return;
    $('model-inference-status').textContent = defaultModelInferenceMessage(result);
  } catch (_error) {
    if (!isCurrent()) return;
    $('model-inference-status').textContent = '本账户模型单次推理未完成；请检查本账户模型设置。五个角色调用能力仍未核验。';
  }
});

const teamModelRoleList = $('team-model-role-list');
teamModelRoleList?.addEventListener('input', (event) => {
  if (event.target?.dataset?.teamModelField) markTeamModelDraftDirty();
});
teamModelRoleList?.addEventListener('change', (event) => {
  const roleId = event.target?.dataset?.teamModelOverride;
  if (!roleId) return;
  const card = teamModelRoleList.querySelector(`[data-team-model-role-card="${roleId}"]`);
  const primary = card?.querySelector('fieldset');
  if (primary) primary.disabled = event.target.checked !== true;
  markTeamModelDraftDirty();
});
teamModelRoleList?.addEventListener('click', (event) => {
  const button = event.target?.closest?.('[data-team-model-action]');
  if (!button) return;
  const roleId = button.dataset.teamModelRole;
  const action = button.dataset.teamModelAction;
  const routeIndex = Number(button.dataset.teamModelRouteIndex);
  const current = readTeamModelConfigFromForm();
  const role = current.roles.find((item) => item.role_id === roleId);
  if (!role) return;
  if (action === 'add') {
    if (role.fallbacks.length >= 8) {
      const status = $('team-model-config-status');
      if (status) status.textContent = '每个角色最多保存 8 个按序备用；请检查主路由后再重试。';
      return;
    }
    role.fallbacks.push({ ...globalDefaultTeamRoute(), model_id: '' });
  } else if (action === 'remove' && Number.isInteger(routeIndex)) {
    role.fallbacks.splice(routeIndex, 1);
  } else if ((action === 'up' || action === 'down') && Number.isInteger(routeIndex)) {
    const next = routeIndex + (action === 'up' ? -1 : 1);
    if (routeIndex < 0 || next < 0 || next >= role.fallbacks.length) return;
    [role.fallbacks[routeIndex], role.fallbacks[next]] = [role.fallbacks[next], role.fallbacks[routeIndex]];
  } else {
    return;
  }
  teamModelConfigDraft = current;
  markTeamModelDraftDirty();
  renderTeamModelConfig({
    team_model_config: current,
    team_model_config_saved: true,
  }, { force: true });
});
for (const eventName of ['input', 'change']) {
  $('model-form')?.addEventListener(eventName, (event) => {
    if (event.target?.dataset?.teamModelField || teamModelDraftDirty) return;
    renderTeamModelConfig({
      team_model_config: teamModelConfigDraft || defaultTeamModelConfig(),
      team_model_config_saved: savedModelConfig?.team_model_config_saved === true,
    }, { force: true });
  });
}
for (const policyId of ['model-fallback-mode', 'model-fallback-price-cap', 'model-fallback-allowlist']) {
  for (const eventName of ['input', 'change']) {
    $(policyId)?.addEventListener(eventName, () => {
      teamFallbackPolicyDirty = true;
      markTeamModelDraftDirty();
    });
  }
}

// The one model-directory request is read-only and is the only automatic probe
// in this form.  It neither saves settings nor tests chat/responses inference.
function modelIdOf(item) { return typeof item === 'string' ? item : String(item?.id || ''); }

const MODEL_REASONING_LABELS = {
  '': '不发送 reasoning 参数',
  none: '关闭（none）',
  disabled: '关闭（disabled）',
  enabled: '开启（enabled）',
  minimal: '最低（minimal）',
  low: '低（low）',
  medium: '中（medium）',
  high: '高（high）',
  xhigh: '极高（xhigh）',
  max: '极致（max）',
  ultra: '极限（ultra）',
};

function modelReasoningDetail(detail) {
  if (!detail || typeof detail !== 'object') return { status: 'UNKNOWN', levels: [] };
  if (detail.reasoning_effort_status === 'UNKNOWN') return { status: 'UNKNOWN', levels: [] };
  if (detail.reasoning_effort_status === 'PROVIDER_REPORTED' || detail.reasoning_effort_status === 'PRESET'
      || Array.isArray(detail.supported_reasoning_efforts)) {
    const raw = detail.supported_reasoning_efforts ?? detail.reasoning_levels ?? [];
    const levels = Array.isArray(raw)
      ? [...new Set(raw.filter(item => typeof item === 'string' && /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/.test(item)))]
      : [];
    return { status: detail.reasoning_effort_status === 'PRESET' || detail.reasoning_effort_source === 'model_catalog'
      ? 'PRESET' : 'PROVIDER_REPORTED', levels };
  }
  return { status: 'UNKNOWN', levels: [] };
}

function modelReasoningLabel(level) {
  return Object.prototype.hasOwnProperty.call(MODEL_REASONING_LABELS, level)
    ? MODEL_REASONING_LABELS[level] : level;
}

function modelReasoningGroups(levels) {
  const modes = levels.filter(level => ['none', 'enabled', 'disabled'].includes(level));
  const depth = levels.filter(level => !modes.includes(level));
  const switches = modes.filter(level => level !== 'none');
  return { depth, modes, switches, includesNone: modes.includes('none') };
}

export function renderSettingReasoningStatus(detail) {
  const info = modelReasoningDetail(detail);
  if (info.status === 'PRESET') {
    const { depth } = modelReasoningGroups(info.levels);
    if (depth.length) return `模型规格目录中的思考深度：${depth.join(' / ')}。`;
    return detail.reasoning_control === 'budget' ? '模型规格目录标明使用思考 Token 预算。'
      : detail.reasoning_control === 'switch' ? '模型规格目录标明仅支持思考开关。' : '该模型的规格目录未列出可调深度。';
  }
  if (info.status === 'PROVIDER_REPORTED') {
    if (!info.levels.length) {
      return '服务端明确声明该模型不支持可调思考档位（supported_reasoning_efforts 为空），默认不发送 reasoning 参数。';
    }
    const { depth, switches, includesNone } = modelReasoningGroups(info.levels);
    return [
      depth.length ? `服务端已声明可调思考档位：${depth.join(' / ')}。` : '服务端未声明可调思考深度。',
      switches.length ? `思考开关：${switches.join(' / ')}。` : '',
      includesNone ? '关闭模式：none。' : '',
    ].join('');
  }
  return detail
    ? '思考档位能力未知（服务端返回 UNKNOWN，不按型号猜测）；没有可选深度，按服务默认或已保存值运行。'
    : '尚未从目录读到该模型的思考档位声明（未知，不按型号猜测）；没有可选深度，按服务默认或已保存值运行。';
}

function modelReasoningScope(config = connectionDraft(), model = $('model-quick-model')?.value.trim() || '') {
  return JSON.stringify([connectionIdentity(config), model]);
}

function selectedModelReasoning() {
  const scope = modelReasoningScope();
  if (modelReasoningDrafts.has(scope)) return modelReasoningDrafts.get(scope);
  return savedModelConfig && scope === modelReasoningScope(savedModelConfig, savedModelConfig.quick_model)
    ? savedModelConfig.reasoning_effort || '' : '';
}

function currentReasoningDetail() {
  const quick = $('model-quick-model')?.value.trim() || '';
  return modelDetails.find(item => modelIdOf(item) === quick) || null;
}

function syncModelReasoningControl(detail) {
  const { depth, modes } = modelReasoningGroups(modelReasoningDetail(detail).levels);
  const selected = selectedModelReasoning();
  for (const [id, levels] of [['model-reasoning', depth], ['model-reasoning-mode', modes]]) {
    const select = $(id);
    if (!select) continue;
    const choices = levels.map(level => {
      const savable = Object.hasOwn(MODEL_REASONING_LABELS, level);
      const item = option(level, modelReasoningLabel(level) + (savable ? '' : '（当前配置协议不支持保存）'));
      item.disabled = !savable;
      return item;
    });
    select.replaceChildren(option('', '服务默认'), ...choices);
    select.value = levels.includes(selected) ? selected : '';
    select.disabled = !choices.some(item => !item.disabled);
  }
  const hasRetainedValue = Boolean(selected && !depth.includes(selected) && !modes.includes(selected));
  const retained = $('model-reasoning-retained');
  if (retained) {
    retained.hidden = !hasRetainedValue;
    retained.textContent = hasRetainedValue ? '已保留当前模型的配置 ' + selected + '，目录未将它列为可选项。' : '';
  }
  const reset = $('model-reasoning-reset');
  if (reset) reset.hidden = !hasRetainedValue;
  const status = renderSettingReasoningStatus(detail);
  const statusNode = $('model-reasoning-status');
  if (statusNode) statusNode.textContent = status;
  const overview = $('model-reasoning-overview');
  if (overview) overview.textContent = status;
  const modelName = $('model-reasoning-model');
  if (modelName) modelName.textContent = $('model-quick-model')?.value.trim() || '未选择模型';
}

function updateModelContext() {
  const status = $('model-context-status');
  const quick = $('model-quick-model')?.value.trim() || '';
  syncModelReasoningControl(currentReasoningDetail());
  if (!status) return;
  const deep = $('model-separate-deep')?.checked ? ($('model-deep-model')?.value.trim() || quick) : quick;
  const selected = [['默认模型', quick]];
  if (deep !== quick) selected.push(['深度模型', deep]);
  const configuredSource = modelCapacityModelId === quick ? modelCapacitySource : 'UNKNOWN';
  const capacitySourceText = configuredSource === 'PROVIDER_REPORTED' ? '已应用模型目录报告'
    : configuredSource === 'MANUAL_DECLARED' ? '手动声明'
      : '未知';
  const boundedOutput = Math.min(
    Number.isSafeInteger(Number($('model-output')?.value)) ? Number($('model-output').value) : 512,
    512,
  );
  const detailText = selected.map(([label, model]) => {
    const detail = modelDetails.find((item) => modelIdOf(item) === model);
    const count = (value) => Number.isSafeInteger(value) && value > 0
      ? `${value.toLocaleString('zh-CN')} tokens` : '未知';
    const context = Number.isSafeInteger(detail?.context_window) && detail.context_window > 0
      ? `${detail.context_window.toLocaleString('zh-CN')} tokens` : '未知';
    const output = count(detail?.max_output_tokens);
    const thinking = detail?.thinking === true ? '支持' : detail?.thinking === false ? '不支持' : '未知';
    const reasoningInfo = modelReasoningDetail(detail);
    const { depth, switches, includesNone } = modelReasoningGroups(reasoningInfo.levels);
    const reasoningSummary = reasoningInfo.status === 'PROVIDER_REPORTED'
      ? (depth.length ? `接口声明（${depth.join(' / ')}）` : '接口声明不支持')
      : reasoningInfo.status === 'PRESET' ? (depth.length ? `规格目录（${depth.join(' / ')}）` : '规格目录未列深度')
      : '未知';
    const reasoningModes = [
      switches.length ? `思考开关 ${switches.join(' / ')}` : '',
      includesNone ? '关闭模式 none' : '',
    ].filter(Boolean).map((mode) => `；${mode}`).join('');
    const generation = detail?.generate_content === true ? '支持'
      : detail?.generate_content === false ? '不支持' : '未知';
    const price = detail?.pricing && typeof detail.pricing === 'object' ? '接口报告' : '未知';
    const source = detail?.context_source === 'xiaomi_official_model_catalog_2026-09-22'
      ? 'Xiaomi 官方目录规格' : detail?.context_source === 'model_catalog' ? '内置模型规格目录'
        : detail ? '接口报告' : '目录未读';
    return `${label}${model ? ` ${model}` : ''} · ${source}；上下文 ${context}；最大输入/输出 ${detail ? count(detail.input_token_limit) : '未知'}/${output}；Token 单价 ${price}；思考能力 ${thinking}；思考档位 ${reasoningSummary}${reasoningModes}；GenerateContent ${generation}`;
  }).join('；');
  status.textContent = `${detailText}。容量来源：${capacitySourceText}${modelCapacitySourceRef ? `（${modelCapacitySourceRef}）` : ''}；Paper 有界估算方法：请求最多 ${Math.min(modelInputBytes, 64000).toLocaleString('zh-CN')} 字节、输出 ${boundedOutput} Token、响应 2 MiB；不做字节到 Token 的换算，未获审计资格。`;
}

function resetModelCapacity() {
  const input = $('model-context-tokens');
  if (input) input.value = '';
  modelCapacitySource = 'UNKNOWN';
  modelCapacitySourceRef = null;
  modelCapacityObservedAt = null;
  modelCapacityModelId = null;
  updateModelContext();
}

function applyDirectoryCapacity() {
  const model = $('model-quick-model')?.value.trim() || '';
  const detail = modelDetails.find((item) => modelIdOf(item) === model);
  const reported = Number.isSafeInteger(detail?.input_token_limit) && detail.input_token_limit > 0
    ? detail.input_token_limit
    : Number.isSafeInteger(detail?.context_window) && detail.context_window > 0
      ? detail.context_window : null;
  if (!model || reported == null) {
    $('model-list-status').textContent = '当前目录没有该模型的输入 Token 上限；保留手填值或按未知容量处理。';
    return;
  }
  $('model-context-tokens').value = String(reported);
  modelCapacitySource = 'PROVIDER_REPORTED';
  modelCapacitySourceRef = `provider-model-directory:${detail.context_source || 'input_token_limit'}`;
  modelCapacityObservedAt = new Date().toISOString();
  modelCapacityModelId = model;
  modelDraftDirty = true;
  modelDraftRevision += 1;
  invalidateModelChecks('模型配置有未保存更改；保存后再检查已保存的默认模型。');
  updateModelActionControls();
  updateModelContext();
}

function renderModelDirectory(models) {
  modelDetails = (Array.isArray(models) ? models : []).filter((item) => modelIdOf(item));
  const select = $('model-model-choice');
  const options = [option('', modelDetails.length ? '选择目录中的模型' : '目录中没有可选模型')];
  for (const item of modelDetails) options.push(option(modelIdOf(item), modelIdOf(item)));
  select.replaceChildren(...options);
  const quick = $('model-quick-model');
  if (!quick.value.trim() && modelDetails.length === 1) {
    quick.value = modelIdOf(modelDetails[0]);
    modelDraftDirty = true;
    modelDraftRevision += 1;
    invalidateModelChecks('目录已填入尚未保存的模型；保存后再检查已保存的默认模型。');
    updateModelActionControls();
  }
  select.value = modelDetails.some((item) => modelIdOf(item) === quick.value.trim()) ? quick.value.trim() : '';
  updateModelContext();
}

function invalidateModelDirectory(message = '设置已更改；旧目录结果已清除。') {
  directoryRequest += 1;
  if (directoryController) directoryController.abort();
  directoryController = null;
  clearTimeout(directoryTimer);
  directoryTimer = null;
  renderModelDirectory([]);
  $('fetch-models').disabled = false;
  $('model-list-status').textContent = message;
}

function canAutomaticallyDiscover() {
  const draft = connectionDraft();
  if (!draft.base_url || draft.provider_type === 'offline-demo') return false;
  if (draft.deployment === 'USER_CONFIGURED_LOCAL' || $('model-api-key').value.trim()) return true;
  return Boolean(savedModelConfig?.api_key_set && connectionIdentity(draft) === connectionIdentity(savedModelConfig));
}

function directoryFailureMessage(err, apiKey, timedOut) {
  if (timedOut) return '模型目录读取超时（10 秒）；可以手动填写模型 ID 并保存。';
  let message = String(err?.message || '请求未成功');
  if (apiKey) message = message.split(apiKey).join('[已隐藏]');
  const upper = message.toUpperCase();
  if (/401|UNAUTHORIZED|AUTHENTICATION/.test(upper)) return '模型目录认证失败（HTTP 401）；请检查 API Key。';
  if (/404|MODEL_NOT_FOUND|MODELS_NOT_EXPOSED/.test(upper)) return '接口未提供模型目录（HTTP 404）；可手动填写模型 ID。';
  if (/TLS|SSL|CERTIFICATE/.test(upper)) return '模型目录 TLS 连接失败；可手动填写模型 ID。';
  if (/TIMEOUT|ABORT/.test(upper)) return '模型目录读取超时；可手动填写模型 ID。';
  return '模型目录读取失败；可手动填写模型 ID。';
}

async function fetchModelDirectory({ manual = true } = {}) {
  clearTimeout(directoryTimer);
  directoryTimer = null;
  if (!connectionDraft().base_url || connectionDraft().provider_type === 'offline-demo') {
    $('model-list-status').textContent = '当前服务不支持模型目录；可直接填写默认模型。';
    return;
  }
  if (!manual && !canAutomaticallyDiscover()) {
    $('model-list-status').textContent = '云端目录需先填写 API Key，或回到原有密钥绑定地址；也可以手动填写模型 ID。';
    return;
  }
  if (directoryController) directoryController.abort();
  const controller = new AbortController();
  directoryController = controller;
  const request = ++directoryRequest;
  const apiKey = $('model-api-key').value;
  const timeout = Number($('model-timeout').value) || 30;
  $('fetch-models').disabled = true;
  $('model-list-status').textContent = '正在读取模型目录；这不会测试推理能力。';
  renderModelDirectory([]);
  let timedOut = false;
  const timeoutId = setTimeout(() => { timedOut = true; controller.abort(); }, 10000);
  try {
    const draft = connectionDraft();
    const result = await listProviderModels({
      provider_type: draft.provider_type, base_url: draft.base_url,
      deployment: draft.deployment, protocol: draft.protocol,
      timeout: Math.min(timeout, 10), api_key: apiKey,
    }, { signal: controller.signal });
    if (request !== directoryRequest) return;
    const models = result.model_details || result.models || [];
    renderModelDirectory(models);
    if (result.status === 'MODELS_LISTED') announceModelCapabilitiesChanged();
    $('model-list-status').textContent = result.status === 'MODELS_LISTED'
      ? `发现 ${result.count} 个模型；目录可读不代表推理可用或运行已就绪。`
      : '接口未提供模型目录或目录为空；可手动填写模型 ID 并保存。';
  } catch (err) {
    if (request !== directoryRequest) return;
    renderModelDirectory([]);
    $('model-list-status').textContent = directoryFailureMessage(err, apiKey, timedOut);
  } finally {
    clearTimeout(timeoutId);
    if (request === directoryRequest) {
      directoryController = null;
      $('fetch-models').disabled = false;
    }
  }
}

function scheduleModelDirectory() {
  clearTimeout(directoryTimer);
  directoryTimer = setTimeout(() => { void fetchModelDirectory({ manual: false }); }, 700);
}

function modelConnectionChanged({ serviceChanged = false } = {}) {
  modelDraftRevision += 1;
  modelDraftDirty = true;
  if (serviceChanged) {
    const service = $('model-service').value;
    const preset = MODEL_PRESETS[service];
    const localPreset = Object.hasOwn(LOCAL_MODEL_SERVICE_PRESETS, service);
    const serviceProtocol = preset?.protocol || (service === 'anthropic' ? 'anthropic-messages'
      : service === 'google-gemini' ? 'google-gemini-generate-content'
        : preset ? 'openai-chat-completions' : null);
    const currentProtocol = $('model-protocol')?.value || '';
    if (serviceProtocol) $('model-protocol').value = serviceProtocol;
    else if (['anthropic-messages', 'google-gemini-generate-content'].includes(currentProtocol)) {
      $('model-protocol').value = 'openai-chat-completions';
    }
    if (preset || service === 'local-openai') {
      $('model-base-url').value = preset?.url || '';
      if (preset?.deployment) {
        $('model-deployment').value = preset.deployment;
        modelDeploymentTouched = true;
      } else if (localPreset) {
        $('model-deployment').value = 'USER_CONFIGURED_LOCAL';
        modelDeploymentTouched = true;
      } else {
        modelDeploymentTouched = false;
      }
      if (localPreset) {
        const address = $('model-address-options');
        if (address) address.open = true;
      }
      addressEditing = false;
      addressWasEdited = false;
    }
    renderModelAddress();
  }
  const nextIdentity = connectionIdentity();
  const changedTarget = Boolean(lastDraftIdentity && nextIdentity !== lastDraftIdentity);
  if (changedTarget) {
    $('model-api-key').value = '';
    resetModelCapacity();
  }
  lastDraftIdentity = nextIdentity;
  invalidateModelDirectory(changedTarget
    ? '服务目标已更改；旧 API Key 已清除，请为新目标重新填写。'
    : '连接设置已更改；旧目录结果已清除。');
  if (serviceChanged || $('model-base-url').value) scheduleModelDirectory();

}

$('fetch-models')?.addEventListener('click', () => fetchModelDirectory({ manual: true }));
$('model-apply-directory-capacity')?.addEventListener('click', applyDirectoryCapacity);
$('model-context-tokens')?.addEventListener('input', () => {
  const raw = $('model-context-tokens').value.trim();
  const context = raw ? Number(raw) : null;
  if (Number.isSafeInteger(context) && context > 0) {
    modelCapacitySource = 'MANUAL_DECLARED';
    modelCapacitySourceRef = 'USER_SETTINGS';
    modelCapacityObservedAt = new Date().toISOString();
    modelCapacityModelId = $('model-quick-model')?.value.trim() || null;
  } else if (!raw) {
    modelCapacitySource = 'UNKNOWN';
    modelCapacitySourceRef = null;
    modelCapacityObservedAt = null;
    modelCapacityModelId = null;
  }
  updateModelContext();
});
$('model-service')?.addEventListener('change', () => modelConnectionChanged({ serviceChanged: true }));
$('model-edit-address')?.addEventListener('click', () => {
  const service = $('model-service').value;
  if (addressWasEdited && MODEL_PRESETS[service]) {
    $('model-base-url').value = MODEL_PRESETS[service].url;
    addressWasEdited = false;
    modelConnectionChanged();
    return;
  } else addressEditing = true;
  renderModelAddress();
});
for (const id of ['model-base-url', 'model-api-key', 'model-protocol', 'model-deployment']) {
  $(id)?.addEventListener('input', () => {
    if (id === 'model-protocol') {
      const targetService = $('model-protocol').value === 'anthropic-messages' ? 'anthropic'
        : $('model-protocol').value === 'google-gemini-generate-content' ? 'google-gemini' : null;
      if (targetService && $('model-service').value !== targetService) {
        $('model-service').value = targetService;
        modelConnectionChanged({ serviceChanged: true });
        return;
      }
      if (!targetService && ['anthropic', 'google-gemini'].includes($('model-service').value)) {
        $('model-service').value = 'custom-openai';
        modelConnectionChanged({ serviceChanged: true });
        return;
      }
    }
    if (id === 'model-deployment') modelDeploymentTouched = true;
    if (id === 'model-base-url' && MODEL_PRESETS[$('model-service').value]) addressWasEdited = true;
    if (id === 'model-base-url' || id === 'model-deployment') renderModelAddress();
    modelConnectionChanged();
  });
  $(id)?.addEventListener('change', () => {
    if (id === 'model-protocol') {
      const targetService = $('model-protocol').value === 'anthropic-messages' ? 'anthropic'
        : $('model-protocol').value === 'google-gemini-generate-content' ? 'google-gemini' : null;
      if (targetService && $('model-service').value !== targetService) {
        $('model-service').value = targetService;
        modelConnectionChanged({ serviceChanged: true });
        return;
      }
      if (!targetService && ['anthropic', 'google-gemini'].includes($('model-service').value)) {
        $('model-service').value = 'custom-openai';
        modelConnectionChanged({ serviceChanged: true });
        return;
      }
    }
    if (id === 'model-deployment') modelDeploymentTouched = true;
    if (id === 'model-base-url' && MODEL_PRESETS[$('model-service').value]) addressWasEdited = true;
    if (id === 'model-base-url' || id === 'model-deployment') renderModelAddress();
    modelConnectionChanged();
  });
}
function markModelDraftDirty() {
  modelDraftDirty = true;
  modelDraftRevision += 1;
  updateTeamModelDraftReadiness();
  invalidateModelChecks('模型配置有未保存更改；保存后再检查已保存的默认模型。');
  updateModelActionControls();
}

$('model-form')?.addEventListener('input', markModelDraftDirty);
$('model-form')?.addEventListener('change', markModelDraftDirty);
for (const id of ['model-reasoning', 'model-reasoning-mode']) {
  $(id)?.addEventListener('change', (event) => {
    const select = event.target;
    if (select.disabled || !Array.from(select.options).some(option => !option.disabled && option.value === select.value)) return;
    modelReasoningDrafts.set(modelReasoningScope(), select.value);
    syncModelReasoningControl(currentReasoningDetail());
  });
}
$('model-reasoning-reset')?.addEventListener('click', () => {
  modelReasoningDrafts.set(modelReasoningScope(), '');
  syncModelReasoningControl(currentReasoningDetail());
  markModelDraftDirty();
});
$('model-separate-deep')?.addEventListener('change', () => {
  if ($('model-separate-deep').checked) $('model-deep-model').value = $('model-quick-model').value;
  updateDeepModelVisibility();
  updateModelContext();
});
$('model-model-choice')?.addEventListener('change', () => {
  if ($('model-model-choice').value) {
    const nextModel = $('model-model-choice').value;
    $('model-quick-model').value = nextModel;
    if (modelCapacitySource !== 'UNKNOWN' && modelCapacityModelId !== nextModel) resetModelCapacity();
  }
  modelDraftDirty = true; modelDraftRevision += 1; updateModelContext();
});
$('model-quick-model')?.addEventListener('input', () => {
  if (modelCapacitySource !== 'UNKNOWN'
      && modelCapacityModelId !== $('model-quick-model')?.value.trim()) resetModelCapacity();
  updateModelContext();
});
$('model-deep-model')?.addEventListener('input', () => { updateModelContext(); });
function renderModelDataStatus(status, state = null) {
  const target = $('model-data-status');
  if (!target) return;
  const current = $('model-current');
  const qualification = $('settings-account-run-readiness');
  if (qualification) qualification.textContent = accountRunReadinessText(state) + '。';
  const saved = state?.model_settings;
  if (current) current.textContent = saved?.quick_model
    ? `${saved.quick_model} · ${status?.model?.configuration_status === 'CONFIGURED'
      ? saved.enabled === true ? '配置完整，已启用' : '配置完整，未确认启用'
      : '预设，未验证配置'}`
    : '未读取到模型服务预设。';
  const usage = budgetUsageTextForState(state);
  if (!status || status.scope !== 'LOCAL_CONFIGURATION_SNAPSHOT') {
    target.textContent = `本机配置状态暂不可用。连接验证以本页测试回执为准。用量状态：${usage}`;
    return;
  }
  const model = status.model || {};
  const data = status.data || {};
  const modelConfig = ({
    CONFIGURED: '配置字段完整',
    INCOMPLETE: '配置字段不完整',
    NOT_CONFIGURED: '未配置',
    UNKNOWN: '未知',
  })[model.configuration_status] || '未知';
  const enabled = model.enabled === true ? '是' : model.enabled === false ? '否' : '未知';
  const credential = model.credential_present === true ? '已配置' : model.credential_present === false ? '未配置' : '未知';
  const count = (value) => Number.isSafeInteger(value) && value >= 0 ? String(value) : '未知';
  const truncationNote = ({
    TRUNCATED: '（仅显示前 32 项，来源列表不完整）',
    UNKNOWN: '（来源列表是否完整未知）',
  })[data.truncation_status] || '';

  const dataMeta = data.snapshot_status === 'PRESENT'
    ? `${count(data.provider_count)} 项来源元数据，其中 ${count(data.configuration_present_count)} 项带本地配置字段`
    : '来源快照未知';
  target.textContent = `模型配置：${modelConfig}；启用：${enabled}；凭据配置：${credential}。数据源：${dataMeta}${truncationNote}。此快照仅包含配置；连接验证见下方测试回执。来源列表也包含内置预设。用量状态：${usage}`;
}

function renderGaps(state) {
  const gaps = state?.resource_gaps || [];
  const list = $('settings-gap-list');
  const count = $('settings-gap-count');
  if (count) count.textContent = `${gaps.length} 项`;
  if (!list) return;
  list.replaceChildren(
    ...(gaps.length ? gaps : ['无已知缺口（仍不代表用户验收通过）']).map((gap) => {
      const li = document.createElement('li');
      li.textContent = gap;
      return li;
    })
  );
}


function dataSourceElement(tag, className = '', text = '') {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text) node.textContent = text;
  return node;
}

function dataSourceName(source) {
  if (source?.provider_id === 'HITHINK_FINANCE_API' || source?.upstream === 'HITHINK_FUYAO') {
    return '同花顺扶摇（HiThink）';
  }
  return String(source?.display_name || source?.provider_id || '未知来源');
}

function orderedDataSources(sources) {
  const seen = new Set();
  return (Array.isArray(sources) ? sources : [])
    .filter((source) => source && typeof source === 'object'
      && typeof source.provider_id === 'string' && source.provider_id
      && !seen.has(source.provider_id) && seen.add(source.provider_id))
    .slice()
    .sort((left, right) => {
      const leftPriority = DATA_SOURCE_PRIORITY.get(left.provider_id) ?? 100;
      const rightPriority = DATA_SOURCE_PRIORITY.get(right.provider_id) ?? 100;
      if (leftPriority !== rightPriority) return leftPriority - rightPriority;
      return dataSourceName(left).localeCompare(dataSourceName(right), 'zh-CN');
    });
}

function dataSourceCode(value) {
  return typeof value === 'string' && DATA_SOURCE_STATUS_CODES.has(value) ? value : 'UNKNOWN';
}

function dataSourceStatusLabel(status) {
  return ({
    DATA_AVAILABLE: '本次探测收到样例数据',
    NO_DATA: '接口响应，但本次没有有效记录',
    HTTP_REACHABLE: '接口可达，业务字段尚未适配',
    CREDENTIAL_REQUIRED: '尚无可用凭据',
    FILE_AVAILABLE: '文件存在，字段尚未验证',
    FILE_NOT_CONFIGURED: '尚未选择文件',
    SDK_AVAILABLE: 'SDK 已安装，账号权限未验证',
    SDK_NOT_INSTALLED: '本机 SDK 未安装',
    AUTH_FAILED: '认证失败',
    AUTH_INVALID: 'Key 认证失败',
    ACCESS_DENIED: '服务拒绝请求（账号权限/用途授权未知）',
    RATE_LIMITED: '请求频率受限（未自动重试）',
    REDIRECT_BLOCKED: '重定向已阻止',
    ENDPOINT_NOT_FOUND: '接口路径未找到',
    REQUEST_REJECTED: '请求被拒绝',
    RESPONSE_TOO_LARGE: '响应超过本地上限',
    PROVIDER_RESPONSE_INVALID: '行情响应格式无效',
    ACCOUNT_NOT_INITIALIZED: '当前账户身份未确认',
    SOURCE_REVISION_REQUIRED: '来源修订身份未确认',
    HTTP_ERROR: '请求返回错误',
    PROVIDER_ERROR: '供应商业务校验失败',
    CONNECTION_FAILED: '连接检查失败',
    REQUEST_FAILED: '请求未完成',
    NOT_READY: '尚未就绪',
  })[status] || '探测状态未知';
}

function dataSourceAdapterLabel(status) {
  return ({
    RESEARCH_ADAPTER_READY: '适配器模块已列入目录；仅模块存在状态，依赖与运行未验证',
    RESEARCH_ADAPTER_PENDING: '适配器待实现',
    ADAPTER_REQUIRED: '尚无业务适配器',
    RESEARCH_ONLY: '仅研究输入标记',
    LOCAL_REPLAY: '本地回放来源',
    SDK_CONFIGURED: 'SDK 配置标记',
  })[status] || '适配器状态未知';
}

function dataSourceCapabilityText(source) {
  const values = Array.isArray(source?.data_domains) ? source.data_domains
    : Array.isArray(source?.capabilities) ? source.capabilities : [];
  const labels = {
    daily_ohlcv_raw: '日线 OHLCV（原始）',
    daily_ohlcv_adjusted: '日线 OHLCV（调整口径）',
    daily_ohlcv: '日线行情',
    realtime_quotes: '盘中报价（不含分钟 K 线）',
    intraday_1m: '1 分钟 K 线',
    intraday_5m: '5 分钟 K 线',
    intraday_15m: '15 分钟 K 线',
    intraday_30m: '30 分钟 K 线',
    intraday_60m: '60 分钟 K 线',
    snapshot: '行情快照',
    financials: '财务',
    calendar: '交易日历',
    valuation: '估值',
    dataset_revision: '数据集版本',
    paper_shadow: '本地 Paper/Shadow 回放',
  };
  const list = values.map((value) => labels[value] || String(value)).join('、') || '未声明具体数据域';
  return '目录声明的数据域：' + list + '；' + dataSourceAdapterLabel(source?.adapter_status);
}

function dataSourceDelayText(source) {
  const delay = source?.delay_label;
  return ({
    UNKNOWN: '未知；来源未声明可用时间或延迟',
    HISTORICAL_POST_CLOSE: '收盘后历史数据；不代表实时行情',
    DELAYED_30_MIN: '延迟约 30 分钟的研究行情',
    HISTORICAL_DAILY_NO_PER_SYMBOL_LIVE_TIME: '历史日线；无逐标的实时可用时间',
  })[delay] || (delay ? '来源标记：' + String(delay) : '未知；来源未声明时效');
}

function dataSourceResearchText(source) {
  if (source?.authority === 'PAPER_SHADOW_REPLAY' || source?.provider_id === 'LOCAL_REPLAY') {
    return '仅本地回放/演示；不代表外部研究源权限。';
  }
  if (source?.adapter_status === 'RESEARCH_ADAPTER_READY') {
    return '目录标为研究/展示适配路径；模块、依赖、运行、本账号权限和覆盖范围均未验证。';
  }
  if (source?.authority === 'RESEARCH_INPUT_ONLY') {
    return '目录标记为研究输入；适配器及账号权限分别核验。';
  }
  return '研究用途或权限未知；不推断已接入。';
}

function dataSourcePaperText(source) {
  if (source?.paper_data_eligible === false || source?.paper_eligibility === 'NOT_QUALIFIED') {
    return '未获 Paper 数据资格；页面不会授予撮合或交易权限。';
  }
  if (source?.paper_data_eligible === true && source?.paper_eligibility === 'QUALIFIED') {
    return '后端标记为已评估；此页仍不授予订单或交易权限。';
  }
  return '资格未知/未证明；按未获 Paper 资格处理。';
}

function dataSourceCredentialText(source) {
  if (source?.configuration_error) return '本机配置无法读取；已保存凭据状态未知。';
  const fields = Array.isArray(source?.credential_fields) ? source.credential_fields : [];
  const configured = source?.credential_configured;
  if (configured && typeof configured === 'object'
      && Object.values(configured).some((value) => value === true)) {
    return '本机已配置凭据（仅显示状态，不回显内容）。';
  }
  if (fields.length === 0 && ['none', 'sdk_env'].includes(source?.auth_mode)) {
    return '当前认证方式不要求直接输入凭据。';
  }
  if (fields.length) return '未检测到已保存凭据；环境变量和值不会在此回显。';
  return '凭据状态未知。';
}

function dataSourceProbeText(source) {
  if (source?.configuration_error) return '本机配置读取失败；连接状态未知。';
  const result = dataSourceProbeResults.get(source?.provider_id);
  if (!result) {
    return dataSourceDraftDirty && source?.provider_id === dataSourceSelectedId
      ? '存在未保存更改；当前草稿尚未检查。'
      : '未检查。';
  }
  const status = dataSourceCode(result.status);
  if (source?.provider_id === 'CNINFO' && status === 'NOT_READY'
      && result.code === 'CNINFO_PRODUCTION_REGISTRATION_REQUIRED') {
    return '尚未就绪（NOT_READY）；需由当前宿主核验公告接入、来源证据和模型使用权'
      + '（诊断码：CNINFO_PRODUCTION_REGISTRATION_REQUIRED）。本次未请求外部公告数据。';
  }
  const rows = Number.isSafeInteger(result.row_count) && result.row_count >= 0
    ? '；样例行数 ' + result.row_count : '';
  const latency = Number.isFinite(result.latency_ms) && result.latency_ms >= 0
    ? '；本次请求 ' + Math.round(result.latency_ms) + ' ms' : '';
  if (source?.provider_id === 'PINGAN_SKILL' && typeof result.message === 'string') {
    const prefix = status === 'DATA_AVAILABLE' ? '✓ ' : '✗ ';
    const suffix = status === 'DATA_AVAILABLE' ? ' · 首页与沙盒优先调用已生效' : '';
    return prefix + result.message + latency + suffix;
  }
  const summary = dataSourceStatusLabel(status) + '（' + status + '）' + rows + latency;
  if (source?.provider_id !== 'TICKFLOW' || !Array.isArray(result.quotes)) return summary;
  const quoteSummary = result.quotes.map((row) => {
    if (!row || typeof row !== 'object' || typeof row.symbol !== 'string') return '标的状态未知';
    const price = typeof row.price === 'number' && Number.isFinite(row.price) ? row.price : '未知';
    const volume = typeof row.volume === 'number' && Number.isFinite(row.volume) ? row.volume : '未知';
    const amount = typeof row.amount === 'number' && Number.isFinite(row.amount) ? row.amount : '未知';
    const quoteTime = typeof row.quote_time === 'string' ? row.quote_time : 'UNKNOWN';
    const received = typeof row.first_received === 'string' ? row.first_received : 'UNKNOWN';
    const session = typeof row.market_session === 'string' ? row.market_session : 'UNKNOWN';
    const rowStatus = typeof row.status === 'string' ? row.status : 'UNKNOWN';
    return `${row.symbol}: ${rowStatus}, RAW, 价 ${price}（单位未知）, 量 ${volume}（单位未知）, 额 ${amount}（单位未知）, 来源时刻 ${quoteTime}, 首次收到 ${received}, session ${session}, 盘后语义未知, 盘口 ${row.depth_status || 'UNKNOWN'}/${row.depth_authorization || 'UNKNOWN'}, 用途授权 ${row.purpose_authorization || 'UNKNOWN'}`;
  });
  const revision = typeof result.source_revision === 'string' ? result.source_revision : 'UNKNOWN';
  return summary + '；来源修订 ' + revision + '；' + quoteSummary.join('；')
    + '；本次检查不调用模型，不产生 Paper 或账簿资格。';
}

function tickflowLocalModelStatus() {
  const state = getWorkbench();
  const provider = state?.application?.account_configuration?.model_provider_id
    || state?.model_settings?.provider_type;
  if (provider === 'llama-cpp' || provider === 'local-openai') {
    return '已识别本机模型配置；行情检查不会调用模型或发送行情到模型。';
  }
  return '本机模型身份未知；行情检查不会调用模型或发送行情到模型。';
}

function sourceInfoLine(label, value) {
  return dataSourceElement('p', 'field-hint', label + '：' + value);
}

function syncConfiguredHistoryAccount(state) {
  const ids = [state?.account_setup?.account?.account_id, state?.runtime?.ledger?.account_id,
    state?.profile_restore?.account_id].filter(value => value !== undefined && value !== null);
  const accountId = ids.length && ids.every(value => typeof value === 'string'
    && value.trim() && value === ids[0]) ? ids[0] : null;
  configuredHistoryPanel?.setAccountContext?.({ accountId, generation: dataSourceContextGeneration });
}

function syncDataSourceContext(state) {
  if (!state) {
    // Keep unsaved source settings, but no read failure confirms the active
    // account for displaying or starting an external history request.
    syncConfiguredHistoryAccount(null);
    return;
  }
  const config = state.account_configuration?.configuration;
  savedAccountSourceId = state.account_configuration?.status === 'CONFIGURED'
    && typeof config?.data_binding_id === 'string' ? config.data_binding_id : '';
  const identity = settingsAccountIdentity(state);
  if (identity === dataSourceContext) {
    syncConfiguredHistoryAccount(state);
    return;
  }
  dataSourceContext = identity;
  dataSourceContextGeneration += 1;
  syncConfiguredHistoryAccount(state);
  dataSourceSaveRequest += 1;
  dataSourceReadback = null;
  dataSourceTestRequest += 1;
  dataSourceTestController?.abort();
  dataSourceTestController = null;
  dataSourceSaveInFlight = false;
  dataSourceDraftDirty = false;
  dataSourceDraftSource = null;
  dataSourceSelectedId = '';
  dataSourceRecords = [];
  dataSourceCatalogReady = false;
  dataSourceProbeResults.clear();
  for (const control of dataSourceCredentialControls) {
    const input = $(control.id);
    if (input) input.value = '';
  }
  $('data-source-config-fields')?.replaceChildren();
  $('data-source-history-fallbacks')?.replaceChildren();
  dataSourceCredentialControls = [];
  dataSourceEditableControls = [];
  historyFallbackControls = [];
  historyFallbackButtons = [];
  for (const id of ['data-source-save-status', 'data-source-test-status']) {
    if ($(id)) $(id).textContent = '';
  }
}

function validHistoryFallbacks(primary, values) {
  const allowed = HISTORY_FALLBACKS[primary];
  return !!allowed && Array.isArray(values) && new Set(values).size === values.length
    && values.every(value => typeof value === 'string' && allowed.includes(value));
}

function ifindHistoryProtocols(source) {
  return Object.hasOwn(source, 'history_protocols') ? source.history_protocols : [IFIND_DEFAULT_HISTORY_PROTOCOL];
}

function savedIfindHistoryProtocol(source) {
  return Object.hasOwn(source, 'history_protocol') ? source.history_protocol : IFIND_DEFAULT_HISTORY_PROTOCOL;
}

function validIfindHistoryConfig(source) {
  const values = ifindHistoryProtocols(source);
  const selected = savedIfindHistoryProtocol(source);
  return Array.isArray(values) && values.length > 0 && new Set(values).size === values.length
    && values.every(value => typeof value === 'string' && Object.hasOwn(IFIND_HISTORY_PROTOCOL_LABELS, value))
    && typeof selected === 'string' && values.includes(selected);
}

function savedResearchPolicyMode(source) {
  return Object.hasOwn(source, 'research_policy_mode') ? source.research_policy_mode : 'STRICT';
}

function validResearchPolicyMode(mode) {
  return typeof mode === 'string' && Object.hasOwn(DATA_SOURCE_RESEARCH_POLICY_LABELS, mode);
}

function researchPolicyLabel(source) {
  const mode = savedResearchPolicyMode(source);
  return validResearchPolicyMode(mode) ? DATA_SOURCE_RESEARCH_POLICY_LABELS[mode] : '模式配置未知；请重新读取来源设置';
}

function savedDisclosureSelection(source) {
  return {
    disclosure_enabled: Object.hasOwn(source, 'disclosure_enabled') ? source.disclosure_enabled : false,
    disclosure_registration_id: Object.hasOwn(source, 'disclosure_registration_id') ? source.disclosure_registration_id : '',
  };
}

function validDisclosureSelection(value) {
  const id = value.disclosure_registration_id;
  return typeof value.disclosure_enabled === 'boolean'
    && typeof id === 'string'
    && (id === '' || (id.length <= 160 && /^[A-Za-z0-9]/.test(id) && !/[^A-Za-z0-9_.:-]/.test(id)));
}

function disclosureSelectionSummary(source) {
  const saved = savedDisclosureSelection(source);
  if (!validDisclosureSelection(saved)) return '已保存公告配置无效；请重新读取后再保存。';
  return (saved.disclosure_enabled ? '已选用' : '未选用') + '；宿主登记 ID：'
    + (saved.disclosure_registration_id || '未指定') + '；登记与使用权仍需宿主核验。';
}

function renderDisclosureFields(container, source, draft) {
  container.append(sourceInfoLine('已保存公告来源选择', disclosureSelectionSummary(source)));
  container.append(dataSourceElement('p', 'field-hint', '选择当前宿主已登记的 CNINFO 公告来源。启用和保存仅记录来源选择，不授予模型使用权，也不证明公告覆盖或 Paper 资格。登记 ID 由宿主配置提供；留空表示尚未指定。'));
  const saved = savedDisclosureSelection(source);
  if (!validDisclosureSelection(saved)) return;
  const selection = savedDisclosureSelection(draft);
  const label = dataSourceElement('label', 'check');
  const enabled = document.createElement('input');
  enabled.id = 'data-source-disclosure-enabled';
  enabled.type = 'checkbox';
  enabled.checked = selection.disclosure_enabled;
  enabled.addEventListener('change', markDataSourceDraftDirty);
  label.append(enabled, dataSourceElement('span', '', '选用此宿主公告来源（待核验）'));
  container.append(label);
  dataSourceEditableControls.push(enabled);
  const registration = addDataSourceField(container, {
    id: 'data-source-disclosure-registration-id', label: '宿主登记 ID',
    value: selection.disclosure_registration_id,
  });
  registration.maxLength = 160;
  registration.pattern = '[A-Za-z0-9][A-Za-z0-9_.:\\-]{0,159}';
  registration.placeholder = '由宿主配置提供；可留空';
  container.append(dataSourceElement('p', 'field-hint', '登记 ID 最多 160 个字符，以英文字母或数字开头，其余可含英文字母、数字、下划线、点、冒号和连字符。此处不接受回调地址或授权声明。'));
}

function readDataSourcesAfterSave(generation, saveRequest) {
  if (typeof window.aqnRefreshWorkbench !== 'function') return;
  const request = {generation, saveRequest};
  dataSourceReadback = request;
  const finish = (state, error = null) => {
    if (dataSourceReadback !== request) return;
    dataSourceReadback = null;
    if (generation !== dataSourceContextGeneration || saveRequest !== dataSourceSaveRequest) return;
    renderDataSources(state?.data_sources, error || (!state ? new Error('DATA_SOURCE_READBACK_UNCONFIRMED') : null));
  };
  // Keep pre-save polls from repainting the accepted order. A new read starts
  // after any older workbench request finishes; editing remains available.
  try {
    Promise.resolve(window.aqnRefreshWorkbench({afterMutation: true}))
      .then(state => finish(state), error => finish(null, error));
  } catch (error) { finish(null, error); }
}

function savedHistoryFallbacks(source) {
  return Object.hasOwn(source, 'history_fallback_sources') ? source.history_fallback_sources : [];
}

function historyFallbackSummary(source) {
  const values = savedHistoryFallbacks(source);
  if (!validHistoryFallbacks(source.provider_id, values)) return '原备用序列无效；请重新读取后再保存。';
  return values.length ? values.join(' → ') : '无备用';
}

function historyFallbackOptionLabel(providerId) {
  const candidate = dataSourceRecords.find(item => item.provider_id === providerId);
  if (!candidate) return providerId + '（未在当前目录，可用性未确认）';
  if (candidate.configuration_error) return dataSourceName(candidate) + '（配置不可读取）';
  const required = credentialFieldsFor(candidate.auth_mode, candidate);
  if (required.some(field => candidate.credential_configured?.[field] !== true)) {
    return dataSourceName(candidate) + '（凭据未配置）';
  }
  return dataSourceName(candidate) + '（可用性未验证）';
}

function updateHistoryFallbackControls() {
  const values = historyFallbackControls.map(control => control.value);
  for (const [index, control] of historyFallbackControls.entries()) {
    control.disabled = dataSourceSaveInFlight;
    for (const item of Array.from(control.options)) {
      item.disabled = Boolean(item.value && values.some((value, other) => other !== index && value === item.value));
    }
  }
  for (const {button, index, direction} of historyFallbackButtons) {
    button.disabled = dataSourceSaveInFlight || !values[index]
      || (direction === -1 && index === 0)
      || (direction === 1 && index === values.length - 1);
  }
}

function renderHistoryFallbackFields(source, draft) {
  const container = $('data-source-history-fallbacks');
  historyFallbackControls = [];
  historyFallbackButtons = [];
  if (!container) return;
  container.replaceChildren();
  const allowed = HISTORY_FALLBACKS[source.provider_id];
  container.hidden = !allowed;
  const disclosure = $('data-source-history-fallback-editor');
  if (disclosure) disclosure.hidden = !allowed;
  if (!allowed) return;
  container.append(dataSourceElement('h4', 'card-title', '历史日线备用顺序（仅此主来源）'));
  container.append(sourceInfoLine('已保存次序', historyFallbackSummary(source)));
  container.append(dataSourceElement('p', 'field-hint', '主来源失败或缺失时，按下列次序尝试历史日线备用。留空表示无该项备用。选择和保存只记录顺序；备用仍需自己的配置、凭据及实际数据覆盖，不代表可用，也不改变 Paper 交易资格。'));
  const values = draft.history_fallback_sources ?? savedHistoryFallbacks(source);
  if (!validHistoryFallbacks(source.provider_id, values)) {
    container.append(dataSourceElement('p', 'field-hint', '原备用序列无法确认，暂不允许覆盖；请重新读取来源配置。'));
    return;
  }
  for (let index = 0; index < allowed.length; index += 1) {
    const row = dataSourceElement('div', 'field');
    const label = dataSourceElement('label', '', `第 ${index + 1} 备用`);
    const select = document.createElement('select');
    select.id = `data-source-history-fallback-${index}`;
    select.className = 'select';
    label.htmlFor = select.id;
    select.append(option('', '不设置'), ...allowed.map(id => option(id, historyFallbackOptionLabel(id))));
    select.value = values[index] || '';
    select.addEventListener('change', () => { markDataSourceDraftDirty(); updateHistoryFallbackControls(); });
    historyFallbackControls.push(select);
    row.append(label, select);
    const actions = dataSourceElement('div', 'button-row');
    for (const [action, text, direction] of [['up', '上移', -1], ['down', '下移', 1], ['remove', '移除', 0]]) {
      const button = dataSourceElement('button', 'btn', text);
      button.type = 'button';
      button.id = `data-source-history-fallback-${action}-${index}`;
      button.addEventListener('click', () => {
        if (button.disabled || dataSourceSaveInFlight) return;
        const selected = historyFallbackControls.map(control => control.value);
        if (direction) [selected[index], selected[index + direction]] = [selected[index + direction], selected[index]];
        else selected.splice(index, 1);
        historyFallbackControls.forEach((control, position) => { control.value = selected[position] || ''; });
        markDataSourceDraftDirty();
      });
      historyFallbackButtons.push({button, index, direction});
      actions.append(button);
    }
    row.append(actions);
    container.append(row);
  }
  updateHistoryFallbackControls();
}

function renderDataSourceCards() {
  const list = $('data-source-list');
  if (!list) return;
  if (!dataSourceRecords.length) {
    const text = dataSourceCatalogReady
      ? '后端返回的来源目录为空；没有推断任何来源已接入。'
      : dataSourceCatalogMessage;
    list.replaceChildren(dataSourceElement('p', 'empty-state', text));
    return;
  }
  const cards = dataSourceRecords.map((source) => {
    const article = dataSourceElement('article', 'card');
    const header = dataSourceElement('div', 'card-header');
    const titleWrap = dataSourceElement('div');
    const title = dataSourceElement('h4', 'card-title', dataSourceName(source));
    const identity = dataSourceElement('p', 'field-hint', String(source.provider_id));
    const probe = dataSourceProbeResults.get(source.provider_id);
    const badgeText = source.configuration_error ? '配置状态未知'
      : probe ? dataSourceCode(probe.status) : '未检查';
    const badgeClass = probe?.status === 'DATA_AVAILABLE' ? 'pill pill-positive' : 'pill pill-neutral';
    const badge = dataSourceElement('span', badgeClass, badgeText);
    titleWrap.append(title, identity);
    header.append(titleWrap, badge);
    article.append(
      header,
      sourceInfoLine('连接状态', dataSourceProbeText(source)),
        sourceInfoLine('目录声明的数据域 / 适配器状态', dataSourceCapabilityText(source)),
        sourceInfoLine('已验证能力', '未提供独立的运行能力验证；目录声明不等于实际覆盖或可用。'),
      sourceInfoLine('数据时效', dataSourceDelayText(source)),
      sourceInfoLine('研究用途', dataSourceResearchText(source)),
      sourceInfoLine('已保存研究模式', researchPolicyLabel(source)),
      sourceInfoLine('凭据状态', dataSourceCredentialText(source)),
      sourceInfoLine('Paper 资格', dataSourcePaperText(source)),
    );
    if (source.provider_contract_id) {
      article.append(sourceInfoLine('适配器合同', String(source.provider_contract_id)));
    }
    if (HISTORY_FALLBACKS[source.provider_id]) {
      article.append(sourceInfoLine('已保存历史日线备用顺序', historyFallbackSummary(source)));
    }
    if (source.provider_id === 'CNINFO') {
      article.append(sourceInfoLine('已保存公告来源选择', disclosureSelectionSummary(source)));
    }
    if (source.provider_id === 'IFIND') {
      article.append(sourceInfoLine('已保存历史行情协议', validIfindHistoryConfig(source)
        ? IFIND_HISTORY_PROTOCOL_LABELS[savedIfindHistoryProtocol(source)] : '协议配置未确认'));
    }
    return article;
  });
  if (!dataSourceCatalogReady) {
    cards.unshift(dataSourceElement('p', 'field-hint', dataSourceCatalogMessage
      + '保留最近一次读取的目录和未保存草稿；目录恢复前不能保存或检查。'));
  }
  list.replaceChildren(...cards);
}

function selectedDataSource() {
  return dataSourceRecords.find((source) => source.provider_id === dataSourceSelectedId)
    || (dataSourceDraftSource?.provider_id === dataSourceSelectedId ? dataSourceDraftSource : null);
}

function dataSourceNeedsInitialSave(source = selectedDataSource()) {
  return source?.source_revision_status === 'UNSAVED' && source.provider_id !== 'TICKFLOW';
}

function renderDataSourceOptions() {
  const select = $('data-source-provider');
  if (!select) return;
  const options = dataSourceRecords.slice();
  if (dataSourceDraftDirty && dataSourceDraftSource
      && !options.some((source) => source.provider_id === dataSourceDraftSource.provider_id)) {
    options.push(dataSourceDraftSource);
  }
  select.replaceChildren(...orderedDataSources(options).map((source) => option(
    source.provider_id,
    dataSourceName(source) + (dataSourceRecords.some((item) => item.provider_id === source.provider_id)
      ? '' : '（已不在最新目录）'),
  )));
  if (options.some((source) => source.provider_id === dataSourceSelectedId)) {
    select.value = dataSourceSelectedId;
  }
}

function markDataSourceDraftDirty() {
  if (dataSourceSaveInFlight) return;
  const source = selectedDataSource();
  if (!source) return;
  dataSourceDraftDirty = true;
  dataSourceDraftSource = source;
  dataSourceProbeResults.delete(source.provider_id);
  if (dataSourceTestController) cancelDataSourceTest('配置有改动，已取消本页等待');
  const saveStatus = $('data-source-save-status');
  if (saveStatus) saveStatus.textContent = '有未保存更改；连接检查需在保存后对已保存配置执行。';
  renderDataSourceCards();
  updateDataSourceButtons();
}

function readDataSourceDraft(source = selectedDataSource()) {
  if (!source) return null;
  return {
    provider_id: source.provider_id,
    research_policy_mode: $('data-source-research-policy-mode')?.value ?? savedResearchPolicyMode(source),
    base_url: $('data-source-base-url')?.value ?? source.base_url ?? '',
    auth_env: $('data-source-auth-env')?.value ?? source.auth_env ?? '',
    connection_mode: source.connection_mode || '',
    auth_mode: $('data-source-auth-mode')?.value ?? source.auth_mode ?? 'none',
    auth_header: $('data-source-auth-header')?.value ?? source.auth_header ?? 'X-API-Key',
    timeout: $('data-source-timeout')?.value ?? source.timeout ?? 20,
    file_path: $('data-source-file-path')?.value ?? source.file_path ?? '',
    ...(source.provider_id === 'IFIND' ? {
      history_protocol: $('data-source-history-protocol')?.value ?? savedIfindHistoryProtocol(source),
    } : {}),
    ...(HISTORY_FALLBACKS[source.provider_id] ? {
      history_fallback_sources: historyFallbackControls.map(control => control.value).filter(Boolean),
    } : {}),
    ...(source.provider_id === 'CNINFO' ? {
      disclosure_enabled: $('data-source-disclosure-enabled')?.checked ?? savedDisclosureSelection(source).disclosure_enabled,
      disclosure_registration_id: $('data-source-disclosure-registration-id')?.value ?? savedDisclosureSelection(source).disclosure_registration_id,
    } : {}),
  };
}

function addDataSourceField(container, { id, label, value = '', type = 'text', required = false, min, max, step, secret = false, readOnly = false }) {
  const wrapper = dataSourceElement('div', 'field');
  const labelNode = dataSourceElement('label', '', label);
  labelNode.htmlFor = id;
  const input = document.createElement('input');
  input.id = id;
  input.className = 'input';
  input.type = type;
  input.required = required;
  input.readOnly = readOnly;
  if (min != null) input.min = String(min);
  if (max != null) input.max = String(max);
  if (step != null) input.step = String(step);
  input.maxLength = secret ? 4096 : 2048;
  input.autocomplete = secret ? 'new-password' : 'off';
  input.value = secret ? '' : String(value ?? '');
  input.addEventListener('input', markDataSourceDraftDirty);
  input.addEventListener('change', markDataSourceDraftDirty);
  dataSourceEditableControls.push(input);
  if (secret) {
    const field = id.slice('data-source-credential-'.length);
    dataSourceCredentialControls.push({ id, field });
  }
  wrapper.append(labelNode, input);
  container.append(wrapper);
  return input;
}

function addDataSourceSelect(container, { id, label, values, selected, labels = DATA_SOURCE_AUTH_LABELS }) {
  const wrapper = dataSourceElement('div', 'field');
  const labelNode = dataSourceElement('label', '', label);
  labelNode.htmlFor = id;
  const select = document.createElement('select');
  select.id = id;
  select.className = 'select';
  select.replaceChildren(...values.map((value) => option(
    value,
    labels[value] || value,
  )));
  select.value = selected;
  wrapper.append(labelNode, select);
  container.append(wrapper);
  dataSourceEditableControls.push(select);
  return select;
}

function credentialFieldsFor(mode, source) {
  const fields = DATA_SOURCE_CREDENTIAL_FIELDS[mode];
  if (fields) return fields;
  if (mode === source?.auth_mode && Array.isArray(source?.credential_fields)) {
    return source.credential_fields.filter((field) => typeof field === 'string'
      && /^[a-z][a-z0-9_]{0,63}$/.test(field));
  }
  return [];
}

const FREE_HISTORY_SOURCES = new Set(['AKSHARE', 'EFINANCE', 'BAOSTOCK']);
const CREDENTIAL_DOC_HOSTS = {
  IFIND: 'ftwc.51ifind.com', TUSHARE: 'tushare.pro', PINGAN_SKILL: 'stock.pingan.com',
};

function isFreeHistorySource(source) {
  return FREE_HISTORY_SOURCES.has(source?.provider_id) && source.auth_mode === 'none';
}

function pinganVerificationHintText(source) {
  if (source?.provider_id !== 'PINGAN_SKILL') return '';
  if (source.verified === true) {
    const sample = source.verified_sample;
    const sampleText = sample?.name && sample?.price != null ? `（${sample.name} 现价 ${sample.price} 元）` : '';
    return `✓ 已保存 API Key 并通过连通性验证${sampleText}。首页与沙盒将优先调用平安证券 API（日线 / 实时快照 / 主力资金 / 研报资讯）；分钟 K 线由内置公开分钟源提供并叠加平安实时快照。`;
  }
  if (source.credential_configured?.api_key === true) {
    return '已保存 API Key（不回显），尚未通过连通性验证；请点击下方「检查已保存配置」或重新输入 Key 保存并验证，通过后自动优先调用。';
  }
  return '';
}

function renderDataSourceFields(source, draft = source) {
  const container = $('data-source-config-fields');
  if (!container || !source) return;
  container.replaceChildren();
  const credentialNote = $('data-source-credential-note');
  if (credentialNote) credentialNote.hidden = true;
  dataSourceEditableControls = [];
  dataSourceCredentialControls = [];
  const policySettings = document.createElement('details');
  policySettings.className = 'advanced-config';
  policySettings.append(dataSourceElement('summary', '', '高级研究用途设置'));
  policySettings.append(sourceInfoLine('已保存研究模式', researchPolicyLabel(source)));
  if (validResearchPolicyMode(savedResearchPolicyMode(source))) {
    const policy = addDataSourceSelect(policySettings, {
      id: 'data-source-research-policy-mode', label: '此来源的研究模式',
      values: Object.keys(DATA_SOURCE_RESEARCH_POLICY_LABELS),
      selected: savedResearchPolicyMode(draft), labels: DATA_SOURCE_RESEARCH_POLICY_LABELS,
    });
    policy.addEventListener('change', markDataSourceDraftDirty);
  }
  policySettings.append(dataSourceElement('p', 'field-hint', '严格模式沿用原资格核验；旧配置未保存模式时为严格模式。个人模式仅用于本机非商业研究、本地 Qwen 与模拟盘，禁止向云端模型发送或向云端分发数据；第三方权利仍为 UNKNOWN。明确禁止的上游（东财、新浪）仍排除。保存此选择不代表来源已接通、获得授权或交易已启动，也不自动切换模型与账户。'));
  container.append(policySettings);
  const connectionMode = source.connection_mode || 'unknown';
  const isTickflow = source.provider_id === 'TICKFLOW';
  const isPingan = source.provider_id === 'PINGAN_SKILL';
  const checkOptions = $('data-source-check-options');
  if (isPingan && checkOptions) checkOptions.open = true;
  const tickflowCheckNote = $('tickflow-save-check-contract');
  if (tickflowCheckNote) tickflowCheckNote.hidden = !isTickflow;
  const freeHistory = isFreeHistorySource(source);
  const connectionFields = document.createElement('details');
  connectionFields.className = 'advanced-config';
  connectionFields.append(dataSourceElement('summary', '', '高级连接参数'));
  const basic = source.provider_id === 'CUSTOM_REST' ? container : connectionFields;
  if (basic === connectionFields) container.append(connectionFields);
  if (freeHistory) container.append(dataSourceElement('p', 'field-hint', '内置历史日线，无需 Key。'));
  basic.append(sourceInfoLine('连接方式', ({
    http: 'HTTPS 接口', sdk: '本机 SDK', file: '本地文件',
  })[connectionMode] || String(connectionMode)));
  const address = addDataSourceField(basic, {
    id: 'data-source-base-url', label: '服务地址 / 本地标识',
    value: draft.base_url ?? source.base_url ?? '', required: true,
  });
  if (source.provider_id === 'CNINFO' || isTickflow || isPingan) address.readOnly = true;
  else {
    addDataSourceField(basic, {
      id: 'data-source-auth-env', label: '环境变量引用（只填变量名）',
      value: draft.auth_env ?? source.auth_env ?? '',
    });
  }
  const timeout = addDataSourceField(basic, {
    id: 'data-source-timeout', label: '请求超时（秒）',
    value: draft.timeout ?? source.timeout ?? 20, type: 'number',
    min: 1, max: 60, step: 1, required: true,
  });
  timeout.readOnly = isTickflow;
  if (source.provider_id === 'IFIND') {
    if (validIfindHistoryConfig(source)) {
      const protocol = addDataSourceSelect(container, {
        id: 'data-source-history-protocol', label: '历史行情协议',
        values: ifindHistoryProtocols(source), selected: savedIfindHistoryProtocol(draft),
        labels: IFIND_HISTORY_PROTOCOL_LABELS,
      });
      protocol.addEventListener('change', markDataSourceDraftDirty);
    } else {
      container.append(dataSourceElement('p', 'field-hint', '历史行情协议配置无法确认；请刷新来源目录后重试。'));
    }
    container.append(dataSourceElement('p', 'field-hint', '此选择只保存历史行情接口格式，不代表回测数据已可用；量额定义及北交所映射未核实，仍为 NOT_STORED。同一地址和认证配置下切换协议，无需重填已保存凭据。'));
  }
  if (source.provider_id === 'CNINFO') {
    renderDisclosureFields(container, source, draft);
    renderHistoryFallbackFields(source, draft);
    return;
  }
  if (connectionMode === 'file') {
    addDataSourceField(container, {
      id: 'data-source-file-path', label: '本地数据文件',
      value: draft.file_path ?? source.file_path ?? '',
    });
  }
  const authModes = Array.isArray(source.auth_modes) && source.auth_modes.length
    ? source.auth_modes : [source.auth_mode || 'none'];
  const selectedAuthMode = authModes.includes(draft.auth_mode)
    ? draft.auth_mode : (source.auth_mode || authModes[0]);
  const authSelect = isTickflow || isPingan ? null : addDataSourceSelect(basic, {
    id: 'data-source-auth-mode', label: '认证方式',
    values: authModes, selected: selectedAuthMode,
  });
  if (selectedAuthMode === 'api_key_header') {
    const header = addDataSourceField(basic, {
      id: 'data-source-auth-header', label: 'API Key Header',
      value: draft.auth_header ?? source.auth_header ?? 'X-API-Key',
    });
    if (isTickflow || isPingan) header.readOnly = true;
  }
  const credentialFields = credentialFieldsFor(selectedAuthMode, source);
  if (credentialNote) credentialNote.hidden = credentialFields.length === 0;
  if (credentialFields.length) {
    const officialHost = CREDENTIAL_DOC_HOSTS[source.provider_id];
    if (officialHost && source.docs_url) {
      let docs;
      try { docs = new URL(source.docs_url); } catch { /* Omit malformed catalog links. */ }
      if (docs?.protocol === 'https:' && docs.hostname === officialHost && !docs.username && !docs.password) {
        const link = dataSourceElement('a', 'btn btn-sm data-source-credentials-doc', '官方凭据说明');
        link.href = docs.href;
        link.target = '_blank';
        link.rel = 'noopener noreferrer';
        container.append(link);
      }
    }
    for (const field of credentialFields) {
      const input = addDataSourceField(container, {
        id: 'data-source-credential-' + field,
        label: ({
          api_key: 'API Key（新输入）', token: 'Token（新输入）',
          access_token: 'Access Token（新输入）',
          refresh_token: 'Refresh Token（新输入）',
        })[field] || (field + '（新输入）'),
        type: 'password', secret: true,
      });
      if (isPingan) {
        const verifyHint = dataSourceElement('p', 'field-hint', pinganVerificationHintText(source));
        verifyHint.id = 'data-source-pingan-verify-hint';
        verifyHint.hidden = !verifyHint.textContent;
        container.append(verifyHint);
        container.append(dataSourceElement('p', 'field-hint',
          '请从平安 AI Skill 开放平台获取 PINGAN_SKILL_APIKEY。输入新 Key 后点击「保存并验证连通性」将立刻检查并生效。仅用于展示、投研及只读查询。'));
        if (source.credential_configured?.api_key === true) {
          const label = dataSourceElement('label', 'check');
          const clear = document.createElement('input');
          clear.id = 'data-source-clear-pingan-key';
          clear.type = 'checkbox';
          clear.addEventListener('change', () => {
            input.readOnly = clear.checked;
            if (clear.checked) input.value = '';
            markDataSourceDraftDirty();
          });
          dataSourceEditableControls.push(clear);
          label.append(clear, document.createTextNode(' 清除已保存的 API Key'));
          container.append(label);
        }
      }
    }
  } else if (!freeHistory) {
    container.append(dataSourceElement('p', 'field-hint', '当前认证方式无需输入凭据。'));
  }
  authSelect?.addEventListener('change', () => {
    const updated = readDataSourceDraft(source);
    updated.auth_mode = authSelect.value;
    markDataSourceDraftDirty();
    renderDataSourceFields(source, updated);
  });
  renderHistoryFallbackFields(source, draft);
}

function sourceConfigurationFingerprint(source) {
  if (!source) return '';
  try {
    return JSON.stringify([
      source.base_url, source.auth_env, source.connection_mode, source.auth_mode,
      source.auth_header, source.timeout, source.file_path, source.credential_configured,
      source.configuration_error, source.history_fallback_sources,
      source.provider_id === 'PINGAN_SKILL' ? source.source_revision : null,
      source.disclosure_enabled, source.disclosure_registration_id,
      source.history_protocol, source.history_protocols,
      savedResearchPolicyMode(source),
    ]);
  } catch {
    return '';
  }
}

function updateDataSourceButtons() {
  const source = selectedDataSource();
  const selection = $('data-source-selection');
  if (selection) {
    const saved = source?.source_revision_status === 'TRACKED' ? '配置已保存'
      : source?.source_revision_status === 'UNSAVED' ? '配置尚未保存' : '配置保存状态待核对';
    selection.textContent = source
      ? `当前选择：${dataSourceName(source)} · ${saved}${dataSourceDraftDirty ? ' · 有未保存更改' : ''}`
      : '';
  }
  const inCurrentCatalog = Boolean(source
    && dataSourceRecords.some((item) => item.provider_id === source.provider_id));
  const sourceWritable = dataSourceCatalogReady && inCurrentCatalog && !source?.configuration_error
    && (source.provider_id !== 'CNINFO' || validDisclosureSelection(savedDisclosureSelection(source)))
    && (source.provider_id !== 'IFIND' || validIfindHistoryConfig(source))
    && (!HISTORY_FALLBACKS[source.provider_id] || validHistoryFallbacks(source.provider_id, savedHistoryFallbacks(source)));
  const save = $('save-data-source');
  const saveAndCheck = $('save-and-check-tickflow');
  const test = $('test-data-source');
  const cancel = $('cancel-data-source');
  const needsInitialSave = dataSourceNeedsInitialSave(source);
  const cancelTest = $('cancel-data-source-test');
  if (save) {
    save.hidden = false;
    const isPinganNewKey = source?.provider_id === 'PINGAN_SKILL'
      && !$('data-source-clear-pingan-key')?.checked
      && Boolean($('data-source-credential-api_key')?.value);
    save.textContent = isPinganNewKey ? '保存并验证连通性' : '保存来源设置';
    save.disabled = !sourceWritable || (!dataSourceDraftDirty && !needsInitialSave)
      || dataSourceSaveInFlight || Boolean(dataSourceTestController);
  }
  if (saveAndCheck) {
    saveAndCheck.hidden = source?.provider_id !== 'TICKFLOW';
    saveAndCheck.disabled = !sourceWritable || !dataSourceDraftDirty
      || dataSourceSaveInFlight || Boolean(dataSourceTestController);
  }
  if (test) test.disabled = !sourceWritable || dataSourceDraftDirty || needsInitialSave
    || dataSourceSaveInFlight || Boolean(dataSourceTestController);
  const readTickflow = $('read-tickflow-sample');
  if (readTickflow) {
    readTickflow.hidden = source?.provider_id !== 'TICKFLOW';
    readTickflow.disabled = !sourceWritable || dataSourceDraftDirty || dataSourceSaveInFlight
      || Boolean(dataSourceTestController) || source?.credential_configured?.api_key !== true;
  }
  const openHistory = $('open-source-history');
  if (openHistory) openHistory.hidden = setupDataSourceSurface || !isFreeHistorySource(source);
  if (cancel) cancel.disabled = !dataSourceDraftDirty || dataSourceSaveInFlight;
  if (cancelTest) {
    cancelTest.hidden = !dataSourceTestController;
    cancelTest.disabled = !dataSourceTestController;
  }
  for (const control of dataSourceEditableControls) control.disabled = dataSourceSaveInFlight;
  const provider = $('data-source-provider');
  if (provider) provider.disabled = dataSourceSaveInFlight;
  updateHistoryFallbackControls();
}

function renderDataSourcePanel({ rebuildForm = false } = {}) {
  const badge = $('data-source-badge');
  if (badge) {
    badge.className = 'pill pill-neutral';
    badge.textContent = dataSourceCatalogReady
      ? (dataSourceRecords.length ? '目录已读取' : '目录为空')
      : (dataSourceCatalogMessage.includes('失败') ? '读取失败' : '等待目录');
  }
  const current = $('data-source-current');
  const bound = dataSourceRecords.find(item => item.provider_id === savedAccountSourceId);
  if (current) current.textContent = !dataSourceCatalogReady
    ? '当前行情来源与用途状态待确认。'
    : bound
      ? `账户已绑定：${dataSourceName(bound)} · 配置：${bound.source_revision_status === 'TRACKED' ? '已保存' : '待核对'} · 连接验证：${dataSourceProbeText(bound)} · ${dataSourcePaperText(bound)}`
      : savedAccountSourceId ? `账户已绑定来源 ${savedAccountSourceId}，目录未返回对应记录。`
        : !backgroundWorkbenchError && backgroundWorkbenchState?.account_configuration?.status === 'UNCONFIGURED'
          ? '当前账户尚未绑定行情来源。' : '当前账户行情来源绑定待核对。';
  renderDataSourceOptions();
  renderDataSourceCards();
  const form = $('data-source-form');
  const source = selectedDataSource();
  if (form) form.hidden = !source;
  const tickflowTools = $('tickflow-source-tools');
  if (tickflowTools) tickflowTools.hidden = source?.provider_id !== 'TICKFLOW';
  const localModelStatus = $('tickflow-local-model-status');
  if (localModelStatus && source?.provider_id === 'TICKFLOW') {
    localModelStatus.textContent = tickflowLocalModelStatus();
  }
  if (!source) {
    $('data-source-config-fields')?.replaceChildren();
    dataSourceEditableControls = [];
    dataSourceCredentialControls = [];
    historyFallbackControls = [];
    historyFallbackButtons = [];
    $('data-source-history-fallbacks')?.replaceChildren();
    if ($('data-source-history-fallbacks')) $('data-source-history-fallbacks').hidden = true;
    const disclosure = $('data-source-history-fallback-editor');
    if (disclosure) disclosure.hidden = true;
  } else if (rebuildForm) {
    dataSourceDraftSource = source;
    renderDataSourceFields(source, source);
  }
  updateDataSourceButtons();
}

function renderDataSources(sources, error) {
  let focusTickflowCredential = false;
  if (error) {
    dataSourceCatalogReady = false;
    dataSourceCatalogMessage = '读取来源目录失败；不会把当前状态当作无配置。';
  } else if (!Array.isArray(sources)) {
    dataSourceCatalogReady = false;
    dataSourceCatalogMessage = '尚未收到来源目录；连接与配置状态未知。';
  } else {
    const previous = new Map(dataSourceRecords.map((source) => [
      source.provider_id, sourceConfigurationFingerprint(source),
    ]));
    dataSourceRecords = orderedDataSources(sources);
    for (const source of dataSourceRecords) {
      if (previous.has(source.provider_id)
          && previous.get(source.provider_id) !== sourceConfigurationFingerprint(source)) {
        dataSourceProbeResults.delete(source.provider_id);
        if (source.provider_id === dataSourceSelectedId && dataSourceTestController) {
          cancelDataSourceTest('来源配置已变化，已取消旧配置检查。');
        }
      }
    }
    dataSourceCatalogReady = true;
    dataSourceCatalogMessage = dataSourceRecords.length
      ? '已读取本机来源目录快照。'
      : '后端返回的来源目录为空；没有推断任何来源已接入。';
    if (!dataSourceDraftDirty) {
      if (tickflowDeepLinkPending && dataSourceRecords.some((source) => source.provider_id === 'TICKFLOW')) {
        dataSourceSelectedId = 'TICKFLOW';
        tickflowDeepLinkPending = false;
        focusTickflowCredential = true;
      } else if (!dataSourceRecords.some((source) => source.provider_id === dataSourceSelectedId)) {
        dataSourceSelectedId = savedAccountSourceId
          || dataSourceRecords.find(source => source.provider_id === 'AKSHARE')?.provider_id
          || dataSourceRecords[0]?.provider_id || '';
      }
      dataSourceDraftSource = selectedDataSource();
    }
  }
  renderDataSourcePanel({ rebuildForm: !dataSourceDraftDirty });
  if (focusTickflowCredential) {
    const editor = $('data-source-editor');
    if (editor) editor.open = true;
    const credential = $('data-source-credential-api_key');
    const active = document.activeElement;
    if (credential && (!active || active === document.body || active === document.documentElement)) {
      credential.focus({ preventScroll: true });
      credential.scrollIntoView?.({ block: 'center', inline: 'nearest' });
    }
  }
  configuredHistoryPanel?.updateSources(dataSourceRecords, dataSourceCatalogReady);
  renderDataSourcePriorityCard(backgroundWorkbenchState);
}

const PRIORITY_SOURCE_LABELS = {
  PINGAN_SKILL: '平安证券 AI Skill',
  AKSHARE: 'AKShare（新浪/腾讯）',
  EFINANCE: '东财（EFinance）',
  TENCENT_MINUTE: '腾讯分钟',
};

let minuteOrderSaving = false;
let minuteOrderBound = false;

function formatPriorityChain(list) {
  if (!Array.isArray(list) || !list.length) return '未配置';
  return list.map((key) => PRIORITY_SOURCE_LABELS[key] || key).join(' → ');
}

function renderDataSourcePriorityCard(state) {
  const card = $('data-source-priority-card');
  if (!card) return;
  const prio = state?.data_source_priority;
  const pinganSource = (Array.isArray(state?.data_sources) ? state.data_sources : dataSourceRecords)
    .find((row) => row?.provider_id === 'PINGAN_SKILL');
  const pinganVerified = prio ? Boolean(prio.pingan_verified) : Boolean(pinganSource?.verified === true);
  const dailyChain = Array.isArray(prio?.daily_priority)
    ? prio.daily_priority
    : (pinganVerified ? ['PINGAN_SKILL', 'AKSHARE', 'EFINANCE'] : ['AKSHARE', 'EFINANCE']);
  const minuteOrder = Array.isArray(prio?.minute_source_order) && prio.minute_source_order.length
    ? prio.minute_source_order
    : ['AKSHARE', 'EFINANCE', 'TENCENT_MINUTE'];
  const badge = $('data-source-priority-pingan-badge');
  if (badge) {
    badge.className = pinganVerified ? 'pill pill-positive' : 'pill pill-neutral';
    badge.textContent = pinganVerified ? '平安优先已生效' : '内置公开源自动路由';
  }
  const dailyEl = $('priority-daily-chain');
  if (dailyEl) dailyEl.textContent = formatPriorityChain(dailyChain);
  const rtEl = $('priority-realtime-overlay');
  if (rtEl) rtEl.textContent = pinganVerified ? '平安证券 AI Skill（实时快照 + 主力资金流，仅展示与投研）' : '未启用平安验证（暂不叠加实时资金流）';
  const minEl = $('priority-minute-chain');
  if (minEl) minEl.textContent = formatPriorityChain(minuteOrder);
  const sel = $('minute-source-order-select');
  if (sel && !minuteOrderSaving) {
    const joined = minuteOrder.join(',');
    const hasOption = [...sel.options].some((opt) => opt.value === joined);
    if (!hasOption) {
      const opt = document.createElement('option');
      opt.value = joined;
      opt.textContent = formatPriorityChain(minuteOrder);
      sel.append(opt);
    }
    sel.value = joined;
  }
  if (!minuteOrderBound) {
    minuteOrderBound = true;
    $('save-minute-source-order')?.addEventListener('click', async () => {
      const selectEl = $('minute-source-order-select');
      const statusEl = $('minute-source-order-status');
      const btn = $('save-minute-source-order');
      if (!selectEl || minuteOrderSaving) return;
      const order = String(selectEl.value || '').split(',').map((s) => s.trim()).filter(Boolean);
      if (!order.length) return;
      minuteOrderSaving = true;
      if (btn) btn.disabled = true;
      if (statusEl) statusEl.textContent = '正在保存分钟盘故障转移顺序…';
      try {
        const res = await saveDataSourcePriority(order, newCommandKey());
        if (backgroundWorkbenchState && res) {
          backgroundWorkbenchState = { ...backgroundWorkbenchState, data_source_priority: res };
        }
        renderDataSourcePriorityCard(backgroundWorkbenchState || { data_source_priority: res });
        if (statusEl) statusEl.textContent = `已保存分钟盘顺序：${formatPriorityChain(res?.minute_source_order || order)}。`;
      } catch (err) {
        if (statusEl) statusEl.textContent = `保存失败：${err?.message || '请求未完成'}。`;
      } finally {
        minuteOrderSaving = false;
        if (btn) btn.disabled = false;
      }
    });
  }
}

function cancelDataSourceTest(notice = '本次检查已取消。') {
  if (!dataSourceTestController) return;
  const controller = dataSourceTestController;
  dataSourceTestRequest += 1;
  dataSourceTestController = null;
  controller.abort();
  const status = $('data-source-test-status');
  if (status) status.textContent = notice
    + '已提交的请求可能仍由本机服务完成；其结果将被忽略。';
  renderDataSourceCards();
  updateDataSourceButtons();
}

function cancelDataSourceDraft() {
  if (!dataSourceDraftDirty || dataSourceSaveInFlight) return;
  if (dataSourceTestController) cancelDataSourceTest();
  dataSourceDraftDirty = false;
  const source = dataSourceRecords.find((item) => item.provider_id === dataSourceSelectedId) || null;
  dataSourceDraftSource = source;
  if (source) renderDataSourceFields(source, source);
  const saveStatus = $('data-source-save-status');
  if (saveStatus) saveStatus.textContent = '未保存更改已取消，表单已恢复到最近一次读取的配置。';
  const testStatus = $('data-source-test-status');
  if (testStatus) testStatus.textContent = '';
  renderDataSourcePanel();
}

function validateDataSourceDraft(source, draft) {
  if (!dataSourceCatalogReady) return '来源目录未确认；请刷新后再保存。';
  if (!dataSourceRecords.some((item) => item.provider_id === source.provider_id)) {
    return '此来源已不在当前目录；取消草稿后重新选择。';
  }
  if (source.configuration_error) return '本机已有配置无法读取；为保护旧配置，暂不允许覆盖。';
  if (!validResearchPolicyMode(savedResearchPolicyMode(source)) || !validResearchPolicyMode(draft.research_policy_mode)) {
    return '研究模式未知或无效；请重新读取来源设置后选择严格或个人本机研究模式。';
  }
  if (source.provider_id === 'IFIND'
      && (!validIfindHistoryConfig(source) || typeof draft.history_protocol !== 'string'
        || !ifindHistoryProtocols(source).includes(draft.history_protocol))) {
    return '历史行情协议未确认或不在当前来源支持的选项中；请刷新目录并重新选择。';
  }
  if (source.provider_id === 'CNINFO') {
    if (!validDisclosureSelection(savedDisclosureSelection(source))) return '已保存公告配置无效；请重新读取后再保存。';
    if (!validDisclosureSelection(draft)) return '公告启用项须为布尔值；宿主登记 ID 可留空，否则须以英文字母或数字开头，仅含英文字母、数字、下划线、点、冒号和连字符，最多 160 个字符。';
    if (draft.base_url !== CNINFO_BASE_URL || draft.auth_env) return 'CNINFO 仅选择宿主已登记来源；服务地址固定，不能设置认证环境变量。';
  }
  if (HISTORY_FALLBACKS[source.provider_id]
      && (!validHistoryFallbacks(source.provider_id, savedHistoryFallbacks(source))
        || !validHistoryFallbacks(source.provider_id, draft.history_fallback_sources))) {
    return '备用来源须属于当前主来源支持的列表，且不能包含主来源或重复项；请检查顺序后重试。';
  }
  if (!String(draft.base_url || '').trim()) return '请填写服务地址或本地标识。';
  const timeout = Number(draft.timeout);
  if (!Number.isInteger(timeout) || timeout < 1 || timeout > 60) return '请求超时必须为 1–60 秒的整数。';
  if (draft.auth_env && !/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(String(draft.auth_env).trim())) {
    return '环境变量引用格式无效；只填写变量名。';
  }
  return '';
}

async function saveDataSourceDraft(event) {
  event?.preventDefault?.();
  const source = selectedDataSource();
  if (dataSourceSaveInFlight || dataSourceTestController
      || (!dataSourceDraftDirty && !dataSourceNeedsInitialSave(source))) return false;
  const draft = readDataSourceDraft(source);
  if (!source || !draft) return false;
  const validation = validateDataSourceDraft(source, draft);
  if (validation) {
    const status = $('data-source-save-status');
    if (status) status.textContent = validation;
    return false;
  }
  const payload = {
    provider_id: source.provider_id,
    research_policy_mode: draft.research_policy_mode,
    base_url: String(draft.base_url).trim(),
    auth_env: String(draft.auth_env || '').trim(),
    connection_mode: source.connection_mode,
    auth_mode: draft.auth_mode,
    auth_header: String(draft.auth_header || source.auth_header || 'X-API-Key').trim(),
    timeout: Number(draft.timeout),
  };
  if (source.connection_mode === 'file') payload.file_path = String(draft.file_path || '').trim();
  if (source.provider_id === 'IFIND') payload.history_protocol = draft.history_protocol;
  if (HISTORY_FALLBACKS[source.provider_id]) payload.history_fallback_sources = [...draft.history_fallback_sources];
  if (source.provider_id === 'CNINFO') {
    payload.disclosure_enabled = draft.disclosure_enabled;
    payload.disclosure_registration_id = draft.disclosure_registration_id;
  }
  const credentials = {};
  for (const control of dataSourceCredentialControls) {
    const value = $(control.id)?.value;
    if (typeof value === 'string' && value !== '') credentials[control.field] = value;
  }
  if (source.provider_id === 'PINGAN_SKILL' && $('data-source-clear-pingan-key')?.checked) {
    payload.clear_credentials = true;
  } else if (Object.keys(credentials).length) {
    payload.credentials = credentials;
  }
  dataSourceSaveInFlight = true;
  const generation = dataSourceContextGeneration;
  const requestId = ++dataSourceSaveRequest;
  const isCurrent = () => generation === dataSourceContextGeneration && requestId === dataSourceSaveRequest;
  const saveStatus = $('data-source-save-status');
  if (saveStatus) saveStatus.textContent = '正在保存来源设置…';
  updateDataSourceButtons();
  try {
    const result = await saveDataSource(payload, newCommandKey());
    if (!isCurrent()) return false;
    const next = orderedDataSources(result?.data_sources);
    const savedSource = next.find(item => item.provider_id === source.provider_id);
    if (result?.status !== 'SAVED'
        || !Array.isArray(result?.data_sources)
        || !savedSource
        || !Object.hasOwn(savedSource, 'research_policy_mode')
        || savedSource.research_policy_mode !== payload.research_policy_mode
        || (source.provider_id === 'IFIND'
          && (!Object.hasOwn(savedSource, 'history_protocol') || !validIfindHistoryConfig(savedSource)
            || savedSource.history_protocol !== payload.history_protocol))
        || (source.provider_id === 'CNINFO'
          && (!validDisclosureSelection(savedSource)
            || savedSource.disclosure_enabled !== payload.disclosure_enabled
            || savedSource.disclosure_registration_id !== payload.disclosure_registration_id))
        || (HISTORY_FALLBACKS[source.provider_id]
          && (!validHistoryFallbacks(source.provider_id, savedSource.history_fallback_sources)
            || JSON.stringify(savedSource.history_fallback_sources) !== JSON.stringify(payload.history_fallback_sources)))) {
      dataSourceCatalogReady = false;
      dataSourceCatalogMessage = '保存响应不完整；保存结果未确认，请刷新目录。';
      if (saveStatus) saveStatus.textContent = dataSourceCatalogMessage;
      renderDataSourcePanel();
      return false;
    }
    dataSourceRecords = next;
    dataSourceCatalogReady = true;
    dataSourceCatalogMessage = '已读取本机来源目录快照。';
    dataSourceSelectedId = source.provider_id;
    dataSourceDraftDirty = false;
    dataSourceDraftSource = dataSourceRecords.find((item) => item.provider_id === source.provider_id);
    configuredHistoryPanel?.updateSources(dataSourceRecords, true);
    dataSourceProbeResults.delete(source.provider_id);
    const shouldAutoVerifyPingan = source.provider_id === 'PINGAN_SKILL'
      && Boolean(payload.credentials?.api_key) && payload.clear_credentials !== true;
    if (saveStatus) saveStatus.textContent = shouldAutoVerifyPingan
      ? 'API Key 已保存，正在向平安证券验证连通性…'
      : ['TICKFLOW', 'PINGAN_SKILL'].includes(source.provider_id)
      ? savedSource.credential_configured?.api_key === true
        ? '来源设置及凭据已保存。尚未读取行情；首次读取会返回报价或明确错误。'
        : '来源设置已保存；尚未配置 Key。'
      : source.provider_id === 'CNINFO'
        ? '公告来源选择已保存；宿主登记与模型使用权尚待核验，Paper 资格未改变。'
        : '来源设置已保存。以实际取数回执确认数据；Paper 资格未改变。';
    const testStatus = $('data-source-test-status');
    if (testStatus) testStatus.textContent = '';
    renderDataSourcePanel({ rebuildForm: true });
    if (shouldAutoVerifyPingan) {
      dataSourceSaveInFlight = false;
      updateDataSourceButtons();
      await testSavedDataSource();
      const probeResult = dataSourceProbeResults.get('PINGAN_SKILL');
      if (isCurrent() && saveStatus && probeResult) {
        saveStatus.textContent = probeResult.status === 'DATA_AVAILABLE'
          ? '✓ API Key 已保存并通过验证；首页与沙盒将优先调用平安证券 API（实时快照与日线），分钟盘自动搭配内置公开分钟线。'
          : 'API Key 已保存，但连通性验证未通过；请查看下方返回结果并核对 Key 后重新保存。';
      }
      if (isCurrent()) readDataSourcesAfterSave(generation, requestId);
      return true;
    }
    readDataSourcesAfterSave(generation, requestId);
    return true;
  } catch (error) {
    if (!isCurrent()) return false;
    dataSourceCatalogReady = false;
    const rejected = Number.isInteger(error?.status) && error.status >= 400
      && error.status < 500 && error.status !== 408;
    dataSourceCatalogMessage = rejected
      ? '服务未接受保存；请刷新目录后确认当前配置。'
      : '保存结果未确认；请刷新目录后再操作。';
    if (saveStatus) saveStatus.textContent = rejected
      ? '保存未被接受：' + safeDataSourceError(error) + '。表单草稿已保留，请刷新目录确认当前配置。'
      : '保存结果未确认：' + safeDataSourceError(error)
        + '。表单草稿已保留，请刷新目录后再确认状态。';
    renderDataSourcePanel();
    return false;
  } finally {
    if (isCurrent()) {
      dataSourceSaveInFlight = false;
      updateDataSourceButtons();
    }
  }
}

async function saveAndCheckTickflow(event) {
  event?.preventDefault?.();
  if (selectedDataSource()?.provider_id !== 'TICKFLOW') return;
  const saved = await saveDataSourceDraft(event);
  if (!saved) return;
  await testSavedDataSource();
  const result = dataSourceProbeResults.get('TICKFLOW');
  const status = $('data-source-test-status');
  if (!result || !status) return;
  const detail = status.textContent || '本次检查结果未知';
  status.textContent = result.status === 'DATA_AVAILABLE'
    ? `Key 已保存；${detail}。这只表示本次接口返回，不代表用途授权或 Paper 资格。`
    : `Key 已保存，但本次检查未通过或未确认；${detail}。Key 仍在本机受保护存储中且当前未验证。请核对 Key/账号权限，输入替换值后再次点击“保存 Key 后检查一次”；无 Paper 资格。`;
}

async function openTickflowRegistration(event) {
  event?.preventDefault?.();
  if (selectedDataSource()?.provider_id !== 'TICKFLOW') return;
  const opener = $('open-tickflow-registration');
  tickflowReturnFocusId = document.activeElement?.id || opener?.id || '';
  const status = $('tickflow-registration-status');
  if (status) status.textContent = '正在请求系统浏览器打开固定的 TickFlow 注册页…';
  try {
    const result = await post('/api/workbench/open_tickflow_registration', {
      command_key: newCommandKey(),
    });
    if (result?.status === 'OPENED'
        && result.registration_url === 'https://tickflow.org/auth/register/') {
      if (status) status.textContent = '已请求系统浏览器打开官网注册页；返回此窗口后会恢复焦点，草稿仍保留。';
    } else if (status) {
      status.textContent = '系统浏览器未确认打开；草稿保留，请使用显示的官网地址。';
    }
  } catch (error) {
    if (status) status.textContent = '未能打开官网页面；草稿保留（'
      + safeDataSourceError(error) + '）。';
  }
}

function restoreTickflowRegistrationFocus() {
  if (!tickflowReturnFocusId) return;
  const target = $(tickflowReturnFocusId);
  tickflowReturnFocusId = '';
  if (target && typeof target.focus === 'function') {
    try { target.focus({ preventScroll: true }); } catch { target.focus(); }
  }
}

function safeDataSourceError(error) {
  const rawCode = error?.code || error?.body?.error_code || error?.body?.error || error?.body?.code
    || error?.message;
  const code = typeof rawCode === 'string' && /^[A-Z][A-Z0-9_]{2,100}$/.test(rawCode)
    ? rawCode : '';
  const labels = {
    DATA_SOURCE_REQUEST_INVALID: '来源设置请求格式不正确',
    DATA_SOURCE_MODE_INVALID: '连接方式无效',
    DATA_SOURCE_TIMEOUT_INVALID: '连接超时时间无效',
    DATA_SOURCE_URL_INVALID: '服务地址或文件路径格式无效',
    DATA_SOURCE_HTTPS_REQUIRED: '云端来源必须使用 HTTPS',
    DATA_SOURCE_LOCAL_URL_REQUIRED: '本地来源地址不符合要求',
    DATA_SOURCE_ENV_INVALID: '认证环境变量名称无效',
    DATA_SOURCE_HEADER_INVALID: '认证请求头无效',
    DATA_SOURCE_PATH_INVALID: '数据文件路径无效',
    DATA_SOURCE_STORAGE_INVALID: '来源配置无法保存在本机',
    DATA_SOURCE_NOT_FOUND: '所选来源不在当前目录中',
    DATA_SOURCE_CREDENTIAL_INVALID: '凭据无法保存或配置引用无效',
    DATA_SOURCE_HISTORY_FALLBACK_INVALID: '历史备用来源或顺序无效',
    DISCLOSURE_CONFIGURATION_INVALID: '公告启用设置无效',
    DISCLOSURE_REGISTRATION_ID_INVALID: '宿主公告登记 ID 格式无效',
    CNINFO_REGISTRATION_BINDING_REQUIRED: 'CNINFO 仅允许选择宿主已登记来源，地址与认证由宿主管理',
    CUSTOM_HTTP_CONFIGURATION_UNAVAILABLE: '自定义接口配置不完整',
    CONFIGURED_HISTORY_PROVIDER_INVALID: '所选历史数据适配器无法验证',
    CONFIGURED_HISTORY_PROVIDER_UNAVAILABLE: '所选历史数据适配器暂不可用',
    CONFIGURED_HISTORY_CONFIGURATION_INVALID: '历史数据配置无法验证',
  };
  if (code && labels[code]) return `${labels[code]}（诊断码：${code}）`;
  if (/^(DATA_SOURCE|CUSTOM_HTTP|CONFIGURED_HISTORY)_/.test(code)) {
    return `来源服务未接受请求（诊断码：${code}）`;
  }
  if (error?.name === 'TimeoutError' || code === 'REQUEST_TIMEOUT_UNKNOWN'
      || error?.status === 408) return '请求超时；保存结果仍需刷新目录确认';
  if (Number.isInteger(error?.status)) {
    return error.status >= 400 && error.status < 500
      ? `服务未接受当前设置（HTTP ${error.status}）`
      : `本机服务暂时不可用（HTTP ${error.status}）`;
  }
  return '本机服务暂时不可用';
}

function isHostPreferenceRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function normalizeHostPreferenceSnapshot(value) {
  const keys = HOST_PREFERENCE_FIELDS.map(([key]) => key).sort();
  const exactBooleanMap = (candidate) => isHostPreferenceRecord(candidate)
    && Object.keys(candidate).sort().join('|') === keys.join('|')
    && keys.every((key) => typeof candidate[key] === 'boolean');
  const exactKeys = (candidate, expected) => isHostPreferenceRecord(candidate)
    && Object.keys(candidate).sort().join('|') === expected.slice().sort().join('|');
  const nullableText = (candidate) => candidate === null
    || (typeof candidate === 'string' && candidate.length <= 256);
  const runtimeStates = new Set(['applied', 'disabled', 'not_applied', 'unsupported', 'error']);
  const runtimeValid = (candidate) => exactKeys(candidate, [...keys, 'closed'])
    && typeof candidate.closed === 'boolean'
    && keys.every((key) => exactKeys(candidate[key], ['desired', 'state', 'error'])
      && typeof candidate[key].desired === 'boolean'
      && runtimeStates.has(candidate[key].state)
      && nullableText(candidate[key].error));
  const cursorValid = (candidate) => exactKeys(candidate, ['generation', 'event_id'])
    && (candidate.generation === null
      || (typeof candidate.generation === 'string' && candidate.generation.length > 0
        && candidate.generation.length <= 128))
    && Number.isSafeInteger(candidate.event_id) && candidate.event_id >= 0;
  const notificationStreamValid = (candidate) => exactKeys(candidate, ['state', 'error'])
    && typeof candidate.state === 'string' && candidate.state.length <= 64
    && nullableText(candidate.error);
  if (!exactKeys(value, [
    'schema', 'desired', 'persisted', 'runtime', 'notification_cursor',
    'notification_stream', 'start_error', 'apply_error', 'closed',
  ]) || value.schema !== 'AQN-HOST-PREFERENCES/1'
      || !exactBooleanMap(value.desired)
      || typeof value.persisted !== 'boolean'
      || !runtimeValid(value.runtime)
      || !cursorValid(value.notification_cursor)
      || !notificationStreamValid(value.notification_stream)
      || !nullableText(value.start_error) || !nullableText(value.apply_error)
      || typeof value.closed !== 'boolean') {
    throw new Error('HOST_PREFERENCES_RESPONSE_INVALID');
  }
  return {
    schema: value.schema,
    desired: { ...value.desired },
    runtime: Object.fromEntries(keys.map((key) => [key, { ...value.runtime[key] }])),
    closed: value.closed,
    persisted: value.persisted,
    notification_cursor: { ...value.notification_cursor },
    notification_stream: { ...value.notification_stream },
    start_error: value.start_error,
    apply_error: value.apply_error,
  };
}

function readHostPreferenceDraft() {
  return Object.fromEntries(HOST_PREFERENCE_FIELDS.map(([key]) => [
    key, $(`host-pref-${key.replaceAll('_', '-')}`)?.checked === true,
  ]));
}

function hostPreferenceDraftDirty() {
  if (!hostPreferencesSaved) return false;
  const draft = readHostPreferenceDraft();
  return HOST_PREFERENCE_FIELDS.some(([key]) => draft[key] !== hostPreferencesSaved[key]);
}

function updateHostPreferenceControls() {
  const locked = !hostPreferencesReady || hostPreferencesNeedsRefresh || hostPreferencesBusy
    || hostPreferencesSnapshot?.closed === true;
  for (const [key] of HOST_PREFERENCE_FIELDS) {
    const input = $(`host-pref-${key.replaceAll('_', '-')}`);
    if (input) input.disabled = locked;
  }
  const dirty = hostPreferenceDraftDirty();
  const save = $('save-host-preferences');
  const reset = $('reset-host-preferences');
  const refresh = $('refresh-host-preferences');
  if (save) save.disabled = locked || !dirty;
  if (reset) reset.disabled = locked || !dirty;
  if (refresh) refresh.disabled = hostPreferencesBusy || (dirty && !hostPreferencesNeedsRefresh);
}

function renderHostPreferenceApplied(snapshot) {
  for (const [key, label] of HOST_PREFERENCE_FIELDS) {
    const element = document.querySelector(`[data-host-pref-applied="${key}"]`);
    if (!element) continue;
    if (!snapshot) {
      element.textContent = `${label}：实际状态未确认。`;
      continue;
    }
    const desired = snapshot.desired[key];
    const runtime = snapshot.runtime[key];
    let status;
    if (snapshot.closed) status = '后台系统服务已关闭，实际状态未确认。';
    else if (snapshot.start_error || snapshot.apply_error) status = '后台系统服务未能确认应用状态；请重新读取。';
    else if (runtime.state === 'unsupported') status = '当前 Windows 环境不支持此设置。';
    else if (runtime.error || runtime.state === 'error') status = 'Windows 未能确认此设置已应用；请重新读取状态。';
    else if (runtime.state === 'not_applied') status = 'Windows 尚未返回实际生效状态。';
    else if (desired && runtime.state === 'applied') status = '已生效。';
    else if (!desired && runtime.state === 'disabled') status = '已关闭。';
    else if (runtime.state === 'applied') status = '当前仍处于开启状态；关闭请求尚未生效。';
    else if (runtime.state === 'disabled') status = '当前处于关闭状态；开启请求尚未生效。';
    else status = '实际状态未确认；请重新读取。';
    element.textContent = `${label}：${status}`;
  }
}

function hostPreferenceRuntimeMatches(snapshot, key) {
  const state = snapshot.runtime[key].state;
  return !snapshot.closed && !snapshot.start_error && !snapshot.apply_error
    && ((snapshot.desired[key] && state === 'applied')
      || (!snapshot.desired[key] && state === 'disabled'));
}

function applyHostPreferenceSnapshot(snapshot) {
  hostPreferencesSnapshot = snapshot;
  hostPreferencesSaved = { ...snapshot.desired };
  hostPreferencesReady = true;
  hostPreferencesNeedsRefresh = false;
  for (const [key] of HOST_PREFERENCE_FIELDS) {
    const input = $(`host-pref-${key.replaceAll('_', '-')}`);
    if (input) input.checked = snapshot.desired[key];
  }
  renderHostPreferenceApplied(snapshot);
  updateHostPreferenceControls();
}

async function loadHostPreferences() {
  if (hostPreferencesBusy || (hostPreferenceDraftDirty() && !hostPreferencesNeedsRefresh)) return;
  const recoveringUnknownSave = hostPreferencesNeedsRefresh;
  hostPreferencesBusy = true;
  const loadStatus = $('host-preferences-load-status');
  const saveStatus = $('host-preferences-save-status');
  if (loadStatus) loadStatus.textContent = '正在读取已保存的后台偏好…';
  if (saveStatus && hostPreferencesNeedsRefresh) {
    saveStatus.textContent = '上次保存结果未确认；正在重新读取，不会自动重试保存。';
  }
  updateHostPreferenceControls();
  try {
    const response = normalizeHostPreferenceSnapshot(await getHostPreferences());
    applyHostPreferenceSnapshot(response);
    if (loadStatus) loadStatus.textContent = response.closed
      ? '已读取本机偏好；后台系统服务已关闭，不能修改设置。'
      : response.persisted
        ? '已读取本机已保存偏好。'
        : '当前使用默认值：保持唤醒开启，登录自启和 Windows 通知关闭。尚未保存偏好文件。';
    if (recoveringUnknownSave && saveStatus) saveStatus.textContent = '状态已重新读取；请核对当前偏好与实际生效状态。';
  } catch {
    hostPreferencesSnapshot = null;
    hostPreferencesSaved = null;
    hostPreferencesReady = false;
    hostPreferencesNeedsRefresh = true;
    renderHostPreferenceApplied(null);
    if (loadStatus) loadStatus.textContent = '无法确认本机偏好和系统生效状态；可重新读取后再保存。';
  } finally {
    hostPreferencesBusy = false;
    updateHostPreferenceControls();
  }
}

async function saveHostPreferenceDraft() {
  if (hostPreferencesBusy || !hostPreferencesReady || hostPreferencesNeedsRefresh) return;
  const draft = readHostPreferenceDraft();
  if (!HOST_PREFERENCE_FIELDS.some(([key]) => draft[key] !== hostPreferencesSaved[key])) return;
  hostPreferencesBusy = true;
  const saveStatus = $('host-preferences-save-status');
  if (saveStatus) saveStatus.textContent = '正在保存偏好；系统是否支持和实际生效状态会分别返回…';
  updateHostPreferenceControls();
  try {
    const response = normalizeHostPreferenceSnapshot(await saveHostPreferences(draft));
    if (!response.persisted || HOST_PREFERENCE_FIELDS.some(([key]) => response.desired[key] !== draft[key])) {
      throw new Error('HOST_PREFERENCES_SAVE_UNCONFIRMED');
    }
    applyHostPreferenceSnapshot(response);
    const loadStatus = $('host-preferences-load-status');
    if (loadStatus) loadStatus.textContent = '本机偏好已保存；当前系统状态见下方。';
    const differs = HOST_PREFERENCE_FIELDS.some(([key]) => !hostPreferenceRuntimeMatches(response, key));
    if (saveStatus) saveStatus.textContent = differs
      ? '偏好已保存；部分设置尚未生效或当前不支持，请查看各项实际状态。'
      : '偏好已保存；实际状态与当前选择一致。';
  } catch (error) {
    if (error?.status && error.status >= 400 && error.status < 500 && error.status !== 408) {
      if (saveStatus) saveStatus.textContent = '本机服务未接受这些更改；请核对选择后重试。';
    } else {
      hostPreferencesReady = false;
      hostPreferencesNeedsRefresh = true;
      hostPreferencesSnapshot = null;
      hostPreferencesSaved = null;
      renderHostPreferenceApplied(null);
      if (saveStatus) saveStatus.textContent = '保存结果未确认；请先重新读取偏好。不会自动重试，也不代表 Windows 已应用更改。';
    }
  } finally {
    hostPreferencesBusy = false;
    updateHostPreferenceControls();
  }
}

function resetHostPreferenceDraft() {
  if (!hostPreferencesReady || hostPreferencesBusy || !hostPreferencesSaved) return;
  for (const [key] of HOST_PREFERENCE_FIELDS) {
    const input = $(`host-pref-${key.replaceAll('_', '-')}`);
    if (input) input.checked = hostPreferencesSaved[key];
  }
  const saveStatus = $('host-preferences-save-status');
  if (saveStatus) saveStatus.textContent = '已还原到最近一次读取或确认保存的选择。';
  updateHostPreferenceControls();
}

function bindHostPreferenceControls() {
  for (const [key] of HOST_PREFERENCE_FIELDS) {
    $(`host-pref-${key.replaceAll('_', '-')}`)?.addEventListener('change', () => {
      const status = $('host-preferences-save-status');
      if (status) status.textContent = hostPreferenceDraftDirty()
        ? '有未保存更改；当前系统仍按最近一次确认状态运行。'
        : '';
      updateHostPreferenceControls();
    });
  }
  $('save-host-preferences')?.addEventListener('click', () => { void saveHostPreferenceDraft(); });
  $('reset-host-preferences')?.addEventListener('click', resetHostPreferenceDraft);
  $('refresh-host-preferences')?.addEventListener('click', () => { void loadHostPreferences(); });
}

function bindSandboxPreferences() {
  const developer = $('aqn-developer-mode');
  if (developer) {
    try {
      developer.checked = typeof localStorage !== 'undefined' && localStorage.getItem('aqn_developer_mode') === 'true';
    } catch {
      developer.checked = false;
    }
    developer.addEventListener('change', () => {
      try {
        if (typeof localStorage !== 'undefined') localStorage.setItem('aqn_developer_mode', String(developer.checked));
      } catch {}
      document.documentElement?.classList?.toggle('aqn-developer', developer.checked);
    });
  }
  const select = $('sandbox-cloud-model');
  if (!select) return;
  const enabled = $('sandbox-cloud-enabled');
  const save = $('sandbox-cloud-save');
  const notice = $('sandbox-cloud-status');
  const list = $('sandbox-cloud-grant-list');
  const weixinStatus = $('sandbox-cloud-weixin-status');
  const sections = $('settings-sections');
  const sameModel = (a, b) => ['model', 'connection_id', 'service_id'].every(key => a?.[key] === b?.[key]);
  const label = row => [row.service_label || row.service_id, row.model].join(' · ');
  let models = [], grants = [], pending = false;
  const selectedModel = () => models[Number(select.value)];
  const selectGrant = () => {
    const current = selectedModel();
    enabled.checked = Boolean(current && grants.some(grant => sameModel(current, grant)));
  };
  async function update(body = {}) {
    if (pending) return;
    const selected = selectedModel();
    pending = true;
    save.disabled = select.disabled = enabled.disabled = true;
    try {
      const result = await post('/api/local-sandbox/cloud-grant', body);
      models = result.models || [];
      grants = Array.isArray(result.grants) ? result.grants : result.grant?.model ? [result.grant] : [];
      select.replaceChildren(...models.map((row, i) => new Option(label(row), String(i))));
      select.value = String(Math.max(0, models.findIndex(row => sameModel(row, selected))));
      selectGrant();
      list?.replaceChildren?.(...grants.map(row => {
        const item = document.createElement('li');
        item.textContent = label(models.find(model => sameModel(model, row)) || row);
        return item;
      }));
      const summary = grants.length ? `沙盒已授权 ${grants.length} 个云模型。` : '沙盒尚未授权云模型。';
      const mode = result.execution_quote_mode === 'STRICT_AUTHORIZED_BRIDGE_ONLY' ? '仅授权盘口' : '公开五档演练';
      if (notice) notice.textContent = (models.length ? (body.enabled === undefined ? summary : `授权设置已保存。${summary}`) : '请先在模型与连接中保存云模型。') + `当前盘口模式为${mode}。`;
      if (weixinStatus) weixinStatus.textContent = summary;
    } catch {
      if (notice) notice.textContent = '无法读取或保存云模型授权，请重新打开模型与连接后再试。';
      if (weixinStatus) weixinStatus.textContent = '暂时无法读取沙盒云模型授权。';
    } finally {
      pending = false;
      select.disabled = enabled.disabled = save.disabled = !models.length;
    }
  }
  select.addEventListener('change', selectGrant);
  save.addEventListener('click', () => {
    const current = selectedModel();
    if (current) {
      const { model, service_id, connection_id } = current;
      return update({ model, service_id, connection_id, enabled: enabled.checked, weixin: enabled.checked });
    }
  });
  const active = tab => ['models', 'weixin', 'all'].includes(tab);
  const currentTab = () => sections?.getAttribute?.('data-active-settings-tab') ?? sections?.dataset?.activeSettingsTab;
  sections?.addEventListener?.('settings-tab-changed', ({ detail }) => {
    if (active(detail)) void update();
  });
  window.addEventListener?.('model-capabilities-changed', () => {
    if (active(currentTab())) void update();
  });
  if (active(currentTab())) void update();
}

function bindPersonalWeixinSettings() {
  if (!$('personal-weixin')) return;
  const control = (name) => $(`personal-weixin-${name}`);
  const notifications = control('notifications');
  const enable = control('enable');
  const save = control('save');
  const disable = control('disable');
  const refresh = control('refresh');
  const testNotification = control('test-notification');
  const qrStart = control('qr-start');
  const qrForm = control('qr-form');
  const qrCode = control('qr-code');
  const qrImage = control('qr-image');
  const pairAgain = control('pair-again');
  const qrActiveStates = new Set(['PREPARING', 'STARTING', 'QR_READY', 'VERIFY_CODE', 'SCANNED']);
  const qrMessages = {
    PREPARING: '正在准备微信连接。首次会下载组件并启动专用本机网关，需要联网。你可以取消后重试。',
    STARTING: '正在向腾讯微信请求登录二维码。',
    QR_READY: '请打开手机微信「扫一扫」，扫描二维码并确认登录。二维码过期时，此处会更新。',
    VERIFY_CODE: '请在下方输入手机微信显示的数字验证码。',
    SCANNED: '微信已扫码，请在手机上确认登录。',
    CONNECTED: '微信已登录。请在微信私聊中发送此页显示的绑定命令，再刷新微信状态。',
    FAILED: '微信扫码登录失败，请重试。',
    CANCELLED: '扫码登录已取消。',
  };
  const qrErrors = {
    PERSONAL_WEIXIN_OPENCLAW_MISSING: '微信连接组件未就绪，请点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_CHANNEL_MISSING: '腾讯官方微信渠道未就绪，请点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_SETUP_DOWNLOAD_FAILED: '下载微信连接组件失败，请检查网络后点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_SETUP_INTEGRITY_FAILED: '下载的微信连接组件未通过完整性校验，请点击「生成绑定二维码」重新下载。',
    PERSONAL_WEIXIN_SETUP_INSTALL_FAILED: '准备微信连接组件失败，请检查本机磁盘空间后点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_GATEWAY_FAILED: '专用本机网关未就绪，请重新扫码登录。',
    PERSONAL_WEIXIN_GATEWAY_NOT_READY: '专用本机网关尚未就绪，请重新扫码登录。',
    PERSONAL_WEIXIN_GATEWAY_START_FAILED: '无法启动专用本机网关，请重新扫码登录。',
    PERSONAL_WEIXIN_GATEWAY_EXITED: '专用本机网关已退出，请重新扫码登录。',
    PERSONAL_WEIXIN_GATEWAY_CONFIG_INVALID: '专用本机网关未能加载微信配置，请重新扫码登录。',
    PERSONAL_WEIXIN_QR_PREPARE_TIMEOUT: '准备微信连接超时，请检查网络后点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_QR_PREPARE_FAILED: '准备微信连接失败，请点击「生成绑定二维码」重试。',
    PERSONAL_WEIXIN_QR_TIMEOUT: '扫码会话已过期，请重新获取登录二维码。',
    PERSONAL_WEIXIN_QR_START_FAILED: '无法启动微信扫码登录。请检查本机微信连接组件。',
    PERSONAL_WEIXIN_QR_FAILED: '微信扫码登录失败，请检查网络后重试。',
    PERSONAL_WEIXIN_QR_SAVE_FAILED: '未能确认微信登录。请使用原来绑定的微信重新扫码。',
    PERSONAL_WEIXIN_QR_INVALID_CODE: '验证码无效，请核对手机微信显示的数字后重试。',
    PERSONAL_WEIXIN_QR_SESSION_MISMATCH: '扫码会话已变化，请关闭此提示并重新打开扫码入口。',
    PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED: '模拟账户已切换。请刷新微信状态，再点击「生成绑定二维码」绑定当前沙盒账户。',
  };
  let snapshot = null;
  let pairingCode = '';
  let pairingExpiry = null;
  let pairingTimer = null;
  let pending = false;
  let dirty = false;
  let qr = null;
  let qrTimer = null;
  let qrGeneration = 0;
  let qrStarting = null;
  let qrVerifying = false;
  let qrCancelling = false;

  function render() {
    const enabled = snapshot?.enabled === true;
    const accountChanged = snapshot?.account_changed === true;
    const bound = enabled && snapshot.bound === true;
    const setText = (name, value) => {
      const target = control(name);
      if (target && target.textContent !== value) target.textContent = value;
    };
    if (snapshot) {
      const connection = bound ? '微信已绑定' : enabled ? '连接已启用，等待绑定' : '微信连接未启用';
      const preference = snapshot.notifications_enabled === true ? '开启' : '关闭';
      if (accountChanged) {
        setText('state', '模拟账户已切换。请点击「生成绑定二维码」，扫码后按页面提示绑定当前沙盒账户。');
      } else {
        const gateway = snapshot.gateway_state;
        const gatewayStatus = gateway === 'STARTING' ? '专用本机网关正在启动。'
          : ['FAILED', 'CLOSED', 'IDLE'].includes(gateway)
            ? qrErrors[snapshot.gateway_error] || qrErrors.PERSONAL_WEIXIN_GATEWAY_NOT_READY : '';
        setText('state', `${connection}。${gatewayStatus}微信通知设置：${preference}。`);
      }
    } else if (!pending) {
      setText('state', '微信连接状态未知。');
    }

    const file = enabled && typeof snapshot.connection_file === 'string' ? snapshot.connection_file : '';
    control('path').hidden = !file;
    setText('connection-file', file);
    const showPairing = pairingCode && (!qr || qr.state === 'CONNECTED');
    control('pairing').hidden = !showPairing;
    setText('pairing-command', showPairing ? `绑定 ${pairingCode}` : '');
    const delivery = snapshot?.last_delivery;
    const deliveryStatus = delivery?.ok === false
      ? '发送失败。请先在微信私聊中发送「看看我的自选」。如无法恢复会话，请重新扫码登录'
      : delivery?.ok === true ? '已发送' : '暂无发送记录';
    control('delivery').hidden = !bound;
    setText('delivery', bound ? `最近通知：${deliveryStatus}。` : '');

    if (!dirty) notifications.checked = snapshot?.notifications_enabled === true;
    notifications.disabled = pending || !snapshot;
    control('legacy').hidden = !enabled || Boolean(qr);
    enable.hidden = bound;
    enable.disabled = !snapshot;
    setText('enable', '生成新绑定码');
    pairAgain.hidden = bound || qr?.state !== 'CONNECTED';
    pairAgain.disabled = pending;
    save.hidden = !bound;
    save.disabled = !dirty;
    if (testNotification) testNotification.disabled = pending;
    setText('notifications-hint', bound && snapshot.notifications_enabled !== true
      ? '勾选「接收微信通知」并保存通知设置，随后可发送一条测试通知。'
      : '保存关闭设置会清空待发通知队列。重新开启后只发送之后的新通知。');
    disable.hidden = !enabled;
    disable.disabled = !enabled;
    for (const button of [enable, save, disable, refresh]) {
      button.ariaDisabled = String(pending || button.disabled);
    }

    const qrActive = qrActiveStates.has(qr?.state);
    qrStart.hidden = qr?.state === 'CONNECTED';
    qrStart.disabled = !snapshot || pending || qrActive || qrCancelling;
    qrStart.ariaExpanded = String(Boolean(qr));
    setText('qr-start', bound ? '重新扫码登录' : '生成绑定二维码');
    control('qr-panel').hidden = !qr;
    const checkingBinding = '微信已登录，正在检查绑定状态。';
    const missingCode = '微信已登录。请生成新绑定码，再在微信私聊中完成绑定。';
    setText('qr-state', qr?.state === 'CONNECTED' && !showPairing
      ? (pending ? checkingBinding : missingCode) : qrErrors[qr?.error] || qrMessages[qr?.state] || '');
    const imageUrl = qr?.state === 'QR_READY' && /^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(qr.qr_data_url || '')
      ? qr.qr_data_url : '';
    qrImage.hidden = !imageUrl;
    if (imageUrl && qrImage.src !== imageUrl) qrImage.src = imageUrl;
    if (!imageUrl && qrImage.src) qrImage.removeAttribute('src');
    qrForm.hidden = qr?.state !== 'VERIFY_CODE';
    control('qr-verify').disabled = qrVerifying;
    control('qr-cancel').hidden = qr?.state === 'CONNECTED';
    setText('qr-cancel', qrActive ? '取消扫码' : '关闭扫码面板');
  }

  function clearPairing() {
    clearTimeout(pairingTimer);
    pairingCode = '';
    pairingExpiry = null;
  }

  function showPairingCode(result) {
    if (!/^[a-f0-9]{8}$/i.test(result.pairing_code || '')) return;
    const remaining = result.pairing_expires_at * 1000 - Date.now();
    if (!(remaining > 0)) return;
    clearPairing();
    pairingCode = result.pairing_code;
    pairingExpiry = result.pairing_expires_at;
    pairingTimer = setTimeout(() => {
      clearPairing();
      render();
    }, remaining);
  }

  async function request(action, { keepQr = false, exposePairing = true, generation = qrGeneration } = {}) {
    if (pending) return;
    const payload = action === 'enable' ? { notifications_enabled: notifications.checked } : {};
    pending = true;
    control('error').textContent = '';
    const testStatus = control('test-status');
    if (testStatus) testStatus.textContent = '';
    render();
    try {
      const result = await post(`/api/personal-weixin/${action}`, payload, { timeoutMs: 15_000 });
      if (typeof result?.enabled !== 'boolean') throw new Error('PERSONAL_WEIXIN_STATUS_INVALID');
      const bindingConfirmed = result.bound === true && (snapshot?.bound !== true || qr?.state === 'CONNECTED');
      if (qr && !keepQr && (!result.enabled || bindingConfirmed || result.account_changed)) void closeQr();
      snapshot = result;
      if (action !== 'status' && action !== 'test-notification') dirty = false;
      if (action === 'test-notification') {
        if (result.test_notification !== 'QUEUED') throw new Error('PERSONAL_WEIXIN_TEST_NOTIFICATION_UNCONFIRMED');
        testStatus.textContent = '测试通知已加入发送队列，请在微信私聊中查看。';
      }
      const expiresAt = result.pairing_expires_at;
      if (!result.enabled || result.bound || result.account_changed || expiresAt !== pairingExpiry) clearPairing();
      if (exposePairing && generation === qrGeneration && action === 'enable' && !result.bound) {
        showPairingCode(result);
      }
      return true;
    } catch (error) {
      if (action === 'test-notification') {
        const code = error?.code || error?.body?.error;
        testStatus.textContent = ({
          PERSONAL_WEIXIN_BIND_REQUIRED: '请先扫码，并按提示在微信私聊中完成绑定。',
          PERSONAL_WEIXIN_NOTIFICATIONS_DISABLED: '请勾选「接收微信通知」并保存，再发送测试通知。',
        })[code] || '测试通知未确认。请刷新微信状态并检查连接后重试。';
        return;
      }
      const label = { status: '读取微信状态', enable: '保存微信连接设置', disable: '撤销微信连接' }[action];
      const status = Number.isInteger(error?.status) ? `（HTTP ${error.status}）` : '';
      control('error').textContent = `${label}失败${status}。请刷新微信状态后重试。`;
    } finally {
      pending = false;
      render();
    }
  }

  async function submitQr(action, payload, generation) {
    clearTimeout(qrTimer);
    try {
      const response = post(`/api/personal-weixin/qr-${action}`, payload, { timeoutMs: 15_000 });
      if (action === 'start') qrStarting = response;
      const result = await response;
      if (generation !== qrGeneration) return;
      if (result?.state === 'IDLE' || !qrMessages[result?.state]) throw new Error('QR_STATE_INVALID');
      if (qr.session_id && result.session_id !== qr.session_id) {
        qr = { state: 'FAILED', error: 'PERSONAL_WEIXIN_QR_SESSION_MISMATCH' };
      } else {
        qr = result;
      }
    } catch (error) {
      if (generation !== qrGeneration) return;
      qr = { state: 'FAILED', error: error?.code, session_id: qr.session_id };
    }
    if (generation !== qrGeneration) return;
    if (action === 'start') qrStarting = null;
    qrVerifying = false;
    if (qr.state !== 'VERIFY_CODE') qrCode.value = '';
    render();
    if (qrActiveStates.has(qr.state)) {
      qrTimer = setTimeout(() => void submitQr('status', {}, generation), 1500);
    } else if (qr.state === 'CONNECTED') {
      const login = qr;
      const checked = await request('status');
      if (checked && generation === qrGeneration && snapshot.enabled && !snapshot.bound && !pairingCode) {
        if (snapshot.pairing_expires_at === login.pairing_expires_at) showPairingCode(login);
        render();
      }
    }
  }

  async function startQr() {
    if (qrStart.disabled || qrStart.hidden) return;
    const generation = ++qrGeneration;
    clearPairing();
    qr = { state: 'PREPARING' };
    render();
    if (snapshot.account_changed) {
      const enabled = await request('enable', { keepQr: true, exposePairing: false });
      if (generation !== qrGeneration) return;
      if (!enabled) {
        qr = null;
        render();
        return;
      }
    }
    await submitQr('start', {}, generation);
  }

  async function closeQr() {
    if (!qr) return;
    const starting = qrStarting;
    const sessionId = qr.state !== 'CONNECTED' ? qr.session_id : null;
    if (qr.state === 'CONNECTED') clearPairing();
    ++qrGeneration;
    clearTimeout(qrTimer);
    qr = null;
    qrStarting = null;
    qrVerifying = false;
    qrCode.value = '';
    qrCancelling = Boolean(sessionId || starting);
    render();
    try {
      const result = starting ? await starting : null;
      const id = sessionId || result?.session_id;
      if (id && result?.state !== 'CONNECTED') {
        await post('/api/personal-weixin/qr-cancel', { session_id: id }, { timeoutMs: 15_000 });
      }
    } catch {
      // The server expires abandoned sessions. Clear the local panel on any failure.
    } finally {
      qrCancelling = false;
      render();
    }
  }

  notifications.addEventListener('change', () => {
    dirty = notifications.checked !== (snapshot?.notifications_enabled === true);
    render();
  });
  enable.addEventListener('click', () => request('enable'));
  pairAgain.addEventListener('click', () => request('enable', { keepQr: true }));
  save.addEventListener('click', () => request('enable'));
  disable.addEventListener('click', () => {
    if (pending) return;
    clearPairing();
    void closeQr();
    return request('disable');
  });
  refresh.addEventListener('click', () => request('status'));
  testNotification?.addEventListener('click', () => {
    if (pending) return;
    const testStatus = control('test-status');
    if (!snapshot?.enabled || !snapshot?.bound) {
      testStatus.textContent = '请先扫码，并按提示在微信私聊中完成绑定。';
    } else if (snapshot.notifications_enabled !== true) {
      testStatus.textContent = '请勾选「接收微信通知」并保存，再发送测试通知。';
    } else {
      return request('test-notification');
    }
  });
  qrStart.addEventListener('click', startQr);
  control('qr-cancel').addEventListener('click', closeQr);
  qrForm.addEventListener('submit', (event) => {
    event.preventDefault();
    if (qr?.state !== 'VERIFY_CODE' || qrVerifying || !qr.session_id) return;
    const code = qrCode.value.trim();
    if (!/^[0-9]{1,16}$/.test(code)) return;
    qrCode.value = '';
    qrVerifying = true;
    render();
    return submitQr('verify', { session_id: qr.session_id, code }, ++qrGeneration);
  });
  const sections = $('settings-sections');
  const active = tab => tab === 'weixin' || tab === 'all';
  sections?.addEventListener('settings-tab-changed', ({ detail }) => {
    if (!active(detail)) void closeQr();
    else if (!snapshot) void request('status');
  });
  window.addEventListener?.('pagehide', () => void closeQr());
  if (active(sections?.getAttribute?.('data-active-settings-tab'))) void request('status');
}

function renderBackgroundRuntimePanel(state = backgroundWorkbenchState, error = backgroundWorkbenchError) {
  const runtime = $('background-runtime-status');
  const guidance = $('background-lifecycle-guidance');
  if (runtime) {
    runtime.innerHTML = !state && !error && backgroundWorkbenchRefreshedAt === null
      ? '<p class="empty-state">正在读取后台状态。</p>'
      : renderRuntimeStatus(state, {
        error,
        refreshedAt: backgroundWorkbenchRefreshedAt,
        activity: backgroundActivity,
        activityError: backgroundActivityError,
        activityRefreshedAt: backgroundActivityRefreshedAt,
      });
  }
  if (guidance) guidance.innerHTML = renderBackgroundLifecycleGuidance();
}

let backgroundActivityInFlight = false;
async function refreshBackgroundActivity() {
  if (backgroundActivityInFlight || document.hidden) return;
  backgroundActivityInFlight = true;
  const request = ++backgroundActivityRequest;
  try {
    const activity = await fetchRuntimeActivity();
    if (request !== backgroundActivityRequest) return;
    backgroundActivity = activity;
    backgroundActivityError = null;
    backgroundActivityRefreshedAt = Date.now();
  } catch (error) {
    if (request !== backgroundActivityRequest) return;
    backgroundActivity = null;
    backgroundActivityError = error;
    backgroundActivityRefreshedAt = null;
  } finally {
    if (request === backgroundActivityRequest) {
      backgroundActivityInFlight = false;
      renderBackgroundRuntimePanel();
    }
  }
}

function bindBackgroundRuntimeStatus() {
  renderBackgroundRuntimePanel();
  void refreshBackgroundActivity();
  window.setInterval?.(() => { void refreshBackgroundActivity(); }, 5000);
  window.addEventListener?.('focus', () => { void refreshBackgroundActivity(); });
  document.addEventListener?.('visibilitychange', () => {
    if (document.visibilityState === 'visible') void refreshBackgroundActivity();
  });
}

async function testSavedDataSource() {
  if (dataSourceTestController || dataSourceSaveInFlight) return;
  const source = selectedDataSource();
  if (!source || !dataSourceCatalogReady || dataSourceDraftDirty
      || source.configuration_error
      || !dataSourceRecords.some((item) => item.provider_id === source.provider_id)) {
    const status = $('data-source-test-status');
    if (status) status.textContent = dataSourceDraftDirty
      ? '当前有未保存更改；请先保存，再检查已保存配置。'
      : '来源目录或配置状态未确认，暂不能执行检查。';
    return;
  }
  const controller = new AbortController();
  const requestId = ++dataSourceTestRequest;
  const providerId = source.provider_id;
  dataSourceTestController = controller;
  const status = $('data-source-test-status');
  if (status) status.textContent = '正在检查已保存配置；连接成功也不会授予 Paper 资格…';
  updateDataSourceButtons();
  try {
    const result = await post('/api/workbench/test_data_source', {
      command_key: newCommandKey(),
      provider_id: providerId,
    }, { signal: controller.signal });
    if (requestId !== dataSourceTestRequest) return;
    if (!result || typeof result.status !== 'string') {
      throw new Error('DATA_SOURCE_TEST_RESPONSE_INVALID');
    }
    dataSourceProbeResults.set(providerId, result);
    if (providerId === 'PINGAN_SKILL') {
      const target = dataSourceRecords.find(item => item.provider_id === 'PINGAN_SKILL');
      if (target) {
        if (result.status === 'DATA_AVAILABLE' || result.verified === true) {
          target.verified = true;
          if (Array.isArray(result.quotes) && result.quotes[0]) target.verified_sample = result.quotes[0];
        } else if (['AUTH_INVALID', 'ACCESS_DENIED', 'CREDENTIAL_REQUIRED'].includes(result.status)) {
          target.verified = false;
          target.verified_sample = null;
        }
      }
      const verifyHint = $('data-source-pingan-verify-hint');
      if (verifyHint && target) {
        const hintText = pinganVerificationHintText(target);
        verifyHint.textContent = hintText;
        verifyHint.hidden = !hintText;
      }
    }
    if (status) status.textContent = dataSourceProbeText({ provider_id: providerId });
    renderDataSourceCards();
  } catch (error) {
    if (requestId !== dataSourceTestRequest) return;
    if (controller.signal.aborted || error?.name === 'AbortError') {
      if (status) status.textContent = '本次检查已取消；已提交请求可能仍由本机服务完成，结果将被忽略。';
    } else {
      const failure = { status: 'REQUEST_FAILED', message: safeDataSourceError(error) };
      dataSourceProbeResults.set(providerId, failure);
      if (status) status.textContent = '检查未完成：' + safeDataSourceError(error)
        + '。Paper 资格仍未获得。';
      renderDataSourceCards();
    }
  } finally {
    if (requestId === dataSourceTestRequest) {
      dataSourceTestController = null;
      updateDataSourceButtons();
    }
  }
}

function bindDataSourceSettingsControls() {
  const dataSourceProviderSelect = $('data-source-provider');
  dataSourceProviderSelect?.addEventListener('change', () => {
    if (dataSourceDraftDirty || dataSourceSaveInFlight) {
      dataSourceProviderSelect.value = dataSourceSelectedId;
      const status = $('data-source-save-status');
      if (status) status.textContent = '请先保存或取消当前草稿，再切换来源。';
      return;
    }
    if (dataSourceTestController) cancelDataSourceTest('已切换来源，已取消本页等待');
    dataSourceSelectedId = dataSourceProviderSelect.value;
    const source = dataSourceRecords.find((item) => item.provider_id === dataSourceSelectedId) || null;
    dataSourceDraftSource = source;
    dataSourceProbeResults.delete(dataSourceSelectedId);
    const saveStatus = $('data-source-save-status');
    const testStatus = $('data-source-test-status');
    if (saveStatus) saveStatus.textContent = '';
    if (testStatus) testStatus.textContent = '';
    if (source) renderDataSourceFields(source, source);
    renderDataSourcePanel();
  });
  $('data-source-form')?.addEventListener('submit', saveDataSourceDraft);
  $('save-and-check-tickflow')?.addEventListener('click', saveAndCheckTickflow);
  $('cancel-data-source')?.addEventListener('click', cancelDataSourceDraft);
  $('test-data-source')?.addEventListener('click', testSavedDataSource);
  $('read-tickflow-sample')?.addEventListener('click', testSavedDataSource);
  $('open-source-history')?.addEventListener('click', () => {
    const source = selectedDataSource();
    if (isFreeHistorySource(source)) configuredHistoryPanel?.selectProvider?.(source.provider_id);
  });
  $('open-tickflow-registration')?.addEventListener('click', openTickflowRegistration);
  $('cancel-data-source-test')?.addEventListener('click', () => cancelDataSourceTest());
  configuredHistoryPanel = bindConfiguredHistory();
  configuredHistoryPanel?.updateSources(dataSourceRecords, dataSourceCatalogReady);
  window.addEventListener?.('focus', restoreTickflowRegistrationFocus);
}

export function cleanupEmbeddedDataSourceSettings() {
  if (!setupDataSourceSurface) return;
  if (!dataSourceSaveInFlight) {
    dataSourceSelectedId = '';
    dataSourceDraftDirty = false;
    dataSourceDraftSource = null;
  }
  if (dataSourceTestController) cancelDataSourceTest('已返回设置向导，已取消本页等待。');
  for (const control of dataSourceCredentialControls) {
    if (control?.field) control.field.value = '';
  }
}

if (setupDataSourceSurface) {
  bindDataSourceSettingsControls();
  const initialWorkbenchState = getWorkbench();
  syncDataSourceContext(initialWorkbenchState);
  backgroundWorkbenchState = initialWorkbenchState;
  backgroundWorkbenchError = null;
  backgroundWorkbenchRefreshedAt = initialWorkbenchState ? Date.now() : null;
  renderDataSources(initialWorkbenchState?.data_sources, null);
  onWorkbenchRefresh((state, error) => {
    syncDataSourceContext(state);
    backgroundWorkbenchState = state;
    backgroundWorkbenchError = error || null;
    backgroundWorkbenchRefreshedAt = state ? Date.now() : null;
    if (!dataSourceSaveInFlight && !dataSourceReadback) renderDataSources(state?.data_sources, error);
  });
} else {
  $('settings-theme')?.addEventListener('click', () => {
    const current = document.documentElement.getAttribute('data-theme') || 'light';
    setTheme(current === 'light' ? 'dark' : 'light');
  });

  $('refresh-workbench')?.addEventListener('click', () => window.aqnRefreshWorkbench?.({ announce: true }));
  bindDataSourceSettingsControls();

  onWorkbenchRefresh((state, error) => {
    syncModelAccountContext(state);
    syncDataSourceContext(state);
    updateDataPluginContext(state);
    backgroundWorkbenchState = state;
    backgroundWorkbenchError = error || null;
    backgroundWorkbenchRefreshedAt = state ? Date.now() : null;
    renderBackgroundRuntimePanel(state, error);
    renderBindings(state, error);
    renderModelDataStatus(state?.model_data_status, state);
    if (!dataSourceSaveInFlight && !dataSourceReadback) renderDataSources(state?.data_sources, error);
    if (state) {
      renderGaps(state);
      if (state.model_settings && !modelSaveInFlight) savedModelConfig = { ...state.model_settings };
      if (!modelSaveInFlight) fillModel(state.model_settings);
      updateModelActionControls();
      const badge = $('model-config-badge');
      if (badge && state.model_settings) { badge.className = 'pill pill-neutral'; badge.textContent = state.model_settings.enabled ? '预设已启用' : '预设未启用'; }
    }
    if (state && $('model-graph-status')) $('model-graph-status').textContent = `Graph 任务能力：${state.graph_research?.enabled ? '已接入' : '未接入'}；Paper 可执行资格仍由数据、时钟、政策和 Risk/PreTrade 独立决定。`;
  });

  const initialWorkbenchState = getWorkbench();
  syncModelAccountContext(initialWorkbenchState);
  if (initialWorkbenchState?.model_settings) fillModel(initialWorkbenchState.model_settings);
  updateModelActionControls();
  syncDataSourceContext(initialWorkbenchState);
  updateDataPluginContext(initialWorkbenchState);
  backgroundWorkbenchState = initialWorkbenchState;
  backgroundWorkbenchRefreshedAt = initialWorkbenchState ? Date.now() : null;
  renderBindings(initialWorkbenchState, null);
  renderModelDataStatus(initialWorkbenchState?.model_data_status, initialWorkbenchState);
  renderDataSources(initialWorkbenchState?.data_sources, null);
  if (initialWorkbenchState) renderGaps(initialWorkbenchState);
  bindBackgroundRuntimeStatus();
  bindSandboxPreferences();
  bindPersonalWeixinSettings();
  bindHostPreferenceControls();
  if (typeof bindDataPlugins === 'function') bindDataPlugins();
  if (typeof bindMcpData === 'function') bindMcpData();
  if (typeof bindCustomHttpData === 'function') bindCustomHttpData();
  void loadHostPreferences();
}

// Links from account settings and old bookmarks open the relevant editor.
function revealSetting({focusTarget = true} = {}) {
  const id = window.location?.hash?.slice(1);
  const source = id === 'data-source-title' || id === 'configured-history-panel' || id === 'configured-history-title';
  const personalChat = id === 'named-model-services';
  const sandboxGrants = id === 'sandbox-cloud-grants';
  const editor = source ? $('data-source-editor')
    : id === 'model-config-title' ? $('model-service-editor') : null;
  const sections = $('settings-sections');
  const view = (id === 'model-config-title' || personalChat || sandboxGrants) ? 'model'
    : source || (isTickflowSettingsLink && id !== 'personal-weixin') ? 'sources' : '';
  if (sections?.dataset) sections.dataset.editor = view;
  const title = $('settings-view-title');
  if (title) title.textContent = view === 'sources' ? '行情来源' : view === 'model' ? '模型服务' : '设置';
  const target = id && $(id);
  if (editor) editor.open = true;
  if (!target) return;
  for (let section = target.closest?.('details'); section; section = section.parentElement.closest('details')) {
    section.open = true;
  }
  if (!focusTarget) return;
  const focus = (id === 'data-source-title' ? $('data-source-provider')
    : personalChat ? $('named-model-service') : id === 'model-config-title' ? $('model-service') : null) || target;
  if (focus === target && !target.hasAttribute?.('tabindex')) target.setAttribute?.('tabindex', '-1');
  focus.focus?.({preventScroll:true});
  focus.scrollIntoView?.({block:'nearest'});
}
$('model-form')?.addEventListener('invalid', event => {
  for (let section = event.target.closest?.('details'); section; section = section.parentElement.closest('details')) {
    section.open = true;
  }
}, true);
if (document.getElementById('named-model-services')) bindNamedModelServices();
bindSettingsFocusTabs();
const initialSettingsHash = window.location?.hash;
if (initialSettingsHash && document.readyState !== 'complete') {
  // Chromium performs the initial native fragment navigation after deferred
  // modules, clearing focus from any control selected before the load event.
  revealSetting({focusTarget: false});
  const interaction = new AbortController();
  const cancelInitialFocus = () => interaction.abort();
  for (const type of ['pointerdown', 'keydown', 'hashchange']) {
    window.addEventListener(type, cancelInitialFocus, {capture: true, signal: interaction.signal});
  }
  window.addEventListener('load', () => {
    const untouched = !interaction.signal.aborted;
    interaction.abort();
    if (untouched && window.location.hash === initialSettingsHash
        && (document.activeElement === document.body || document.activeElement === document.documentElement)) {
      revealSetting();
    }
  }, {once: true});
} else {
  revealSetting();
}
window.addEventListener?.('hashchange', () => revealSetting());

function bindSettingsFocusTabs() {
  const tabsHost = document.getElementById('settings-focus-tabs');
  const sectionsHost = document.getElementById('settings-sections');
  if (!tabsHost || !sectionsHost) return;
  const applyTab = (tabId) => {
    const valid = ['models', 'market', 'weixin', 'preferences', 'advanced', 'all'].includes(tabId) ? tabId : 'models';
    sectionsHost.setAttribute('data-active-settings-tab', valid);
    sectionsHost.dispatchEvent?.(new CustomEvent('settings-tab-changed', { detail: valid }));
    for (const btn of tabsHost.querySelectorAll?.('[data-settings-tab]') || []) {
      btn.setAttribute('aria-selected', String(btn.getAttribute('data-settings-tab') === valid));
    }
    if (valid === 'advanced') {
      const adv = document.getElementById('advanced-services');
      if (adv) adv.open = true;
    }
  };
  const syncFromHash = () => {
    const h = String(window.location?.hash || '').replace(/^#/, '');
    if (h === 'model-config-title' || h === 'named-model-services' || h === 'sandbox-cloud-grants') {
      applyTab('models');
    } else if (h === 'data-source-title' || h === 'configured-history-panel' || h === 'configured-history-title'
        || (isTickflowSettingsLink && h !== 'personal-weixin')) {
      applyTab('market');
    } else if (h === 'personal-weixin') {
      applyTab('weixin');
    } else if (h === 'personal-preferences' || h === 'settings-theme') {
      applyTab('preferences');
    } else if (h === 'advanced-services' || h === 'aqn-developer-mode' || h === 'settings-gap-list'
        || h.startsWith('profile-backup') || h.startsWith('mcp-') || h.startsWith('custom-http')) {
      applyTab('advanced');
    }
  };
  tabsHost.addEventListener?.('click', (event) => {
    const btn = event.target?.closest?.('[data-settings-tab]');
    if (!btn) return;
    if (sectionsHost.dataset) sectionsHost.dataset.editor = '';
    const title = $('settings-view-title');
    if (title) title.textContent = '设置';
    applyTab(btn.getAttribute('data-settings-tab'));
  });
  window.addEventListener?.('hashchange', syncFromHash);
  syncFromHash();
}
